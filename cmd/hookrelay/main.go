package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Kaleidoscope-code/hookrelay/internal/api"
	"github.com/Kaleidoscope-code/hookrelay/internal/batcher"
	"github.com/Kaleidoscope-code/hookrelay/internal/breaker"
	"github.com/Kaleidoscope-code/hookrelay/internal/cache"
	"github.com/Kaleidoscope-code/hookrelay/internal/config"
	"github.com/Kaleidoscope-code/hookrelay/internal/dispatcher"
	"github.com/Kaleidoscope-code/hookrelay/internal/mq"
	"github.com/Kaleidoscope-code/hookrelay/internal/repo"
	"github.com/Kaleidoscope-code/hookrelay/internal/scheduler"
	"github.com/Kaleidoscope-code/hookrelay/pkg/metrics"
)

func main() {
	cfgPath := flag.String("config", "", "optional yaml config path")
	flag.Parse()

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		panic("load config: " + err.Error())
	}

	var handler slog.Handler
	if cfg.App.LogJSON {
		handler = slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo})
	} else {
		handler = slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo})
	}
	log := slog.New(handler)

	store, err := repo.Open(cfg.DB)
	if err != nil {
		log.Error("open db failed", "err", err)
		os.Exit(1)
	}

	reg := metrics.New()

	var (
		rdb        *redis.Client
		delayQueue scheduler.DelayQueue
	)
	if cfg.Redis.Enabled && cfg.Redis.Addr != "" {
		rdb = redis.NewClient(&redis.Options{
			Addr:     cfg.Redis.Addr,
			Password: cfg.Redis.Password,
			DB:       cfg.Redis.DB,
		})
		pingCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		if err := rdb.Ping(pingCtx).Err(); err != nil {
			log.Warn("redis unavailable, falling back to in-memory delay queue & L1 cache", "err", err)
			_ = rdb.Close()
			rdb = nil
		}
		cancel()
	}
	if rdb != nil {
		delayQueue = scheduler.NewRedisDelayQueue(rdb, "hookrelay:retry:zset")
	} else {
		delayQueue = scheduler.NewMemoryDelayQueue()
	}

	var taskQueue mq.TaskQueue
	if cfg.Kafka.Enabled {
		taskQueue = mq.NewKafkaTaskQueue(cfg.Kafka.Brokers, cfg.Kafka.Topic, cfg.Kafka.GroupID, log)
	} else {
		taskQueue = mq.NewChannelTaskQueue(cfg.Dispatcher.QueueBuffer)
	}

	epCache := cache.NewEndpointCache(rdb, cfg.Redis.L1TTL, cfg.Redis.L2TTL, reg)
	cb := breaker.NewManager(cfg.Breaker.FailureThreshold, cfg.Breaker.OpenTimeout)
	egress := dispatcher.NewEgressLimiter(rdb)
	logBatcher := batcher.NewLogBatcher(
		cfg.Batcher.BufferSize,
		cfg.Batcher.BatchSize,
		cfg.Batcher.FlushInterval,
		store.InsertAttemptsBatch,
		reg,
		log,
	)

	pool := dispatcher.NewPool(dispatcher.Options{
		Workers:             cfg.Dispatcher.Workers,
		DefaultTimeout:      cfg.Dispatcher.DefaultTimeout,
		BaseRetryDelay:      cfg.Dispatcher.BaseRetryDelay,
		MaxRetryDelay:       cfg.Dispatcher.MaxRetryDelay,
		DefaultMaxRetries:   cfg.Dispatcher.MaxRetries,
		LeaseDuration:       cfg.Dispatcher.LeaseDuration,
		SweeperInterval:     cfg.Dispatcher.SweeperInterval,
		DefaultMaxInFlight:  cfg.Dispatcher.DefaultMaxInFlight,
		AllowPrivateNet:     cfg.Dispatcher.AllowPrivateNet,
		MaxIdleConns:        cfg.Dispatcher.MaxIdleConns,
		MaxIdleConnsPerHost: cfg.Dispatcher.MaxIdleConnsPerHost,
	}, taskQueue, delayQueue, store, cb, egress, logBatcher, reg, log)

	router := api.NewRouter(api.Deps{
		Store:           store,
		EpCache:         epCache,
		TriggerSweep:    pool.SweepOnce,
		Breaker:         cb,
		Metrics:         reg,
		AdminToken:      cfg.App.AdminToken,
		AllowPrivateNet: cfg.Dispatcher.AllowPrivateNet,
		EnablePprof:     cfg.App.EnablePprof,
		Logger:          log,
	})

	httpSrv := &http.Server{
		Addr:              cfg.App.HTTPAddr,
		Handler:           router,
		ReadHeaderTimeout: 5 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pool.Start(ctx)
	var bgWG sync.WaitGroup
	bgWG.Add(2)
	go func() {
		defer bgWG.Done()
		scheduler.RunPoller(ctx, delayQueue, taskQueue.Enqueue, cfg.Dispatcher.DelayPollInterval, 10*time.Second, log)
	}()
	go func() {
		defer bgWG.Done()
		pool.RunLeaseSweeper(ctx)
	}()

	go func() {
		log.Info("hookrelay server listening", "addr", cfg.App.HTTPAddr, "workers", cfg.Dispatcher.Workers, "allow_private_net", cfg.Dispatcher.AllowPrivateNet)
		if err := httpSrv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("http server error", "err", err)
			stop()
		}
	}()

	<-ctx.Done()
	log.Info("hookrelay shutting down gracefully: draining HTTP, workers, and audit log batcher")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.App.ShutdownGracePeriod)
	defer cancel()
	_ = httpSrv.Shutdown(shutdownCtx)
	bgWG.Wait()
	pool.Wait()
	droppedAuditLogs := logBatcher.Close()
	_ = taskQueue.Close()
	if rdb != nil {
		_ = rdb.Close()
	}
	log.Info("hookrelay stopped", "dropped_audit_log_rows", droppedAuditLogs, "failed_audit_flushes", reg.BatchFailedFlushes.Load())
}
