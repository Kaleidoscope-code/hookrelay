package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Kaleidoscope-code/hookrelay/internal/batcher"
	"github.com/Kaleidoscope-code/hookrelay/internal/breaker"
	"github.com/Kaleidoscope-code/hookrelay/internal/config"
	"github.com/Kaleidoscope-code/hookrelay/internal/dispatcher"
	"github.com/Kaleidoscope-code/hookrelay/internal/model"
	"github.com/Kaleidoscope-code/hookrelay/internal/mq"
	"github.com/Kaleidoscope-code/hookrelay/internal/repo"
	"github.com/Kaleidoscope-code/hookrelay/internal/scheduler"
	"github.com/Kaleidoscope-code/hookrelay/pkg/metrics"
)

type benchResult struct {
	Mode           string
	Tasks          int
	Elapsed        time.Duration
	ThroughputPerS float64
	TotalAllocKB   uint64
	HeapAllocs     uint64
	DBFlushOps     int64
	DeliveredOK    int64
}

// perf-bench runs:
// 1. Decomposed 4-way benchmark isolating HTTP keep-alive connection pooling vs async Channel Batch Insert.
// 2. Healthy vs Slow downstream isolation benchmark comparing shared workers WITHOUT vs WITH per-endpoint bulkhead cap.
func main() {
	mode := flag.String("mode", "all", "benchmark mode: decompose | isolation | all")
	driver := flag.String("driver", "sqlite", "db driver: mysql | sqlite")
	dsn := flag.String("dsn", "", "database DSN (required for mysql)")
	tasks := flag.Int("tasks", 1000, "number of deliveries per decomposed run")
	workers := flag.Int("workers", 32, "worker pool concurrency")
	downstreamMs := flag.Int("downstream-ms", 1, "simulated downstream handler latency (ms)")
	profileDir := flag.String("profile-dir", "", "optional directory to save v1/v2 cpu & heap pprof profiles")
	flag.Parse()

	if *profileDir != "" {
		_ = os.MkdirAll(*profileDir, 0o755)
	}

	if *mode == "decompose" || *mode == "all" {
		runDecomposedBenchmark(*driver, *dsn, *tasks, *workers, *downstreamMs, *profileDir)
	}
	if *mode == "isolation" || *mode == "all" {
		runIsolationBenchmark()
	}
}

func runDecomposedBenchmark(driver, dsn string, tasks, workers, downstreamMs int, profileDir string) {
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if downstreamMs > 0 {
			time.Sleep(time.Duration(downstreamMs) * time.Millisecond)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer target.Close()

	v1 := runPass("V1-Baseline   (NoKeepAlive + SingleInsert)", driver, dsn, true, true, tasks, workers, target.URL, profileDir, "v1")
	v15a := runPass("V1.5a-ConnPool (KeepAlive   + SingleInsert)", driver, dsn, false, true, tasks, workers, target.URL, "", "v15a")
	v15b := runPass("V1.5b-BatchLog (NoKeepAlive + BatchInsert )", driver, dsn, true, false, tasks, workers, target.URL, "", "v15b")
	v2 := runPass("V2-Optimized  (KeepAlive   + BatchInsert )", driver, dsn, false, false, tasks, workers, target.URL, profileDir, "v2")

	fmt.Printf("\n================ HookRelay 4-Way Decomposed Benchmark (%s) ================\n", driver)
	fmt.Printf("Tasks=%d | Workers=%d | Downstream=%dms\n\n", tasks, workers, downstreamMs)
	for _, r := range []benchResult{v1, v15a, v15b, v2} {
		fmt.Printf("%-44s | %6v | %8.1f/s | %6d KB | %4d DB ops | OK %d/%d\n",
			r.Mode, r.Elapsed.Round(time.Millisecond), r.ThroughputPerS, r.TotalAllocKB, r.DBFlushOps, r.DeliveredOK, r.Tasks)
	}
	fmt.Printf("\nConnPool-only speedup : %.2fx\n", v15a.ThroughputPerS/v1.ThroughputPerS)
	fmt.Printf("BatchLog-only speedup : %.2fx\n", v15b.ThroughputPerS/v1.ThroughputPerS)
	fmt.Printf("Combined V2 speedup   : %.2fx (%.2fx less allocs)\n",
		v2.ThroughputPerS/v1.ThroughputPerS, float64(v1.TotalAllocKB)/float64(maxU64(v2.TotalAllocKB, 1)))
}

func runPass(label, driver, dsn string, disableKeepAlive, syncSingleInsert bool, totalTasks, workers int, targetURL, profileDir, tag string) benchResult {
	dbCfg := config.DBConfig{Driver: driver, DSN: dsn, MaxOpenConns: 50, MaxIdleConns: 15, ConnMaxLifetime: 5 * time.Minute}
	if driver == "sqlite" || dsn == "" {
		dbPath := filepath.Join(os.TempDir(), fmt.Sprintf("hookrelay_bench_%s_%d.db", tag, time.Now().UnixNano()))
		defer os.Remove(dbPath)
		dbCfg.Driver = "sqlite"
		dbCfg.DSN = dbPath
	}

	store, err := repo.Open(dbCfg)
	if err != nil {
		panic(err)
	}
	if dbCfg.Driver == "mysql" {
		_ = store.DB().Exec("TRUNCATE TABLE delivery_attempts").Error
	}

	reg := metrics.New()
	queue := mq.NewChannelTaskQueue(totalTasks + 128)
	dq := scheduler.NewMemoryDelayQueue()
	cb := breaker.NewManager(1000, 10*time.Second)
	discardLog := slog.New(slog.NewTextHandler(io.Discard, nil))

	var logBatcher *batcher.LogBatcher
	if !syncSingleInsert {
		logBatcher = batcher.NewLogBatcher(totalTasks+128, 100, 50*time.Millisecond, store.InsertAttemptsBatch, reg, discardLog)
	}

	pool := dispatcher.NewPool(dispatcher.Options{
		Workers:              workers,
		DefaultTimeout:       5 * time.Second,
		DefaultMaxRetries:    2,
		DefaultMaxInFlight:   0,
		AllowPrivateNet:      true,
		MaxIdleConns:         workers * 4,
		MaxIdleConnsPerHost:  workers * 2,
		DisableKeepAlive:     disableKeepAlive,
		SyncSingleInsert:     syncSingleInsert,
		SkipTaskStateUpdates: true,
	}, queue, dq, store, cb, nil, logBatcher, reg, discardLog)

	runtime.GC()
	var memBefore, memAfter runtime.MemStats
	runtime.ReadMemStats(&memBefore)

	var cpuFile *os.File
	if profileDir != "" {
		cpuFile, err = os.Create(filepath.Join(profileDir, tag+"_cpu.prof"))
		if err == nil {
			_ = pprof.StartCPUProfile(cpuFile)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	start := time.Now()
	pool.Start(ctx)

	payload := `{"order_no":"ORD-BENCH","amount_cents":2900,"status":"PAID"}`
	for i := 0; i < totalTasks; i++ {
		_ = queue.Enqueue(ctx, model.DeliveryTask{
			TaskID:      fmt.Sprintf("tsk-%s-%d", tag, i),
			AppID:       1,
			EventID:     fmt.Sprintf("evt-%s-%d", tag, i),
			EventType:   "order.paid",
			EndpointID:  1,
			EndpointURL: targetURL,
			Secret:      "bench-secret",
			Payload:     payload,
			MaxRetries:  2,
			TimeoutMs:   5000,
		})
	}

	for reg.DeliveredSuccess.Load()+reg.DeliveredFailed.Load() < int64(totalTasks) {
		time.Sleep(5 * time.Millisecond)
	}

	cancel()
	pool.Wait()
	if logBatcher != nil {
		logBatcher.Close()
	}
	elapsed := time.Since(start)
	_ = queue.Close()

	if cpuFile != nil {
		pprof.StopCPUProfile()
		_ = cpuFile.Close()
		if heapFile, hErr := os.Create(filepath.Join(profileDir, tag+"_heap.prof")); hErr == nil {
			_ = pprof.WriteHeapProfile(heapFile)
			_ = heapFile.Close()
		}
	}

	runtime.ReadMemStats(&memAfter)
	snap := reg.Snapshot()
	dbOps := snap.BatchFlushOps
	if syncSingleInsert {
		dbOps = int64(totalTasks)
	}
	return benchResult{
		Mode:           label,
		Tasks:          totalTasks,
		Elapsed:        elapsed,
		ThroughputPerS: float64(totalTasks) / elapsed.Seconds(),
		TotalAllocKB:   (memAfter.TotalAlloc - memBefore.TotalAlloc) / 1024,
		HeapAllocs:     memAfter.Mallocs - memBefore.Mallocs,
		DBFlushOps:     dbOps,
		DeliveredOK:    snap.DeliveredSuccess,
	}
}

// runIsolationBenchmark pits a fast healthy endpoint (1ms) against a slow 200ms endpoint
// sharing an 8-worker pool, comparing healthy end-to-end P95 latency WITHOUT vs WITH per-endpoint bulkhead cap.
func runIsolationBenchmark() {
	const (
		workers      = 8
		slowTasks    = 40
		healthyTasks = 80
	)
	fmt.Println("\n============= Healthy vs Slow Downstream Isolation Benchmark =============")
	fmt.Printf("Shared Workers=%d | Slow Endpoint=200ms (%d tasks) | Healthy Endpoint=1ms (%d tasks)\n\n", workers, slowTasks, healthyTasks)

	for _, cfg := range []struct {
		name         string
		maxInFlight  int
	}{
		{"No Bulkhead Cap (shared pool starvation)", 0},
		{"Per-Endpoint Bulkhead (max_in_flight=3)", 3},
	} {
		var (
			mu            sync.Mutex
			healthyLats   []time.Duration
			healthyDone   atomic.Int64
			enqueuedTimes sync.Map
		)

		healthySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			time.Sleep(time.Millisecond)
			tid := r.Header.Get("X-Hook-Task-ID")
			if v, ok := enqueuedTimes.Load(tid); ok {
				mu.Lock()
				healthyLats = append(healthyLats, time.Since(v.(time.Time)))
				mu.Unlock()
			}
			healthyDone.Add(1)
			w.WriteHeader(http.StatusOK)
		}))
		slowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			time.Sleep(200 * time.Millisecond)
			w.WriteHeader(http.StatusOK)
		}))

		reg := metrics.New()
		queue := mq.NewChannelTaskQueue(512)
		dq := scheduler.NewMemoryDelayQueue()
		cb := breaker.NewManager(100, 10*time.Second)
		discard := slog.New(slog.NewTextHandler(io.Discard, nil))

		pool := dispatcher.NewPool(dispatcher.Options{
			Workers:              workers,
			DefaultTimeout:       2 * time.Second,
			DefaultMaxRetries:    2,
			DefaultMaxInFlight:   cfg.maxInFlight,
			AllowPrivateNet:      true,
			SkipTaskStateUpdates: true,
		}, queue, dq, nil, cb, nil, nil, reg, discard)

		ctx, cancel := context.WithCancel(context.Background())
		pool.Start(ctx)
		go scheduler.RunPoller(ctx, dq, queue.Enqueue, 50*time.Millisecond, 2*time.Second, discard)

		// Flood slow tasks first, immediately followed by healthy tasks.
		for i := 0; i < slowTasks; i++ {
			_ = queue.Enqueue(ctx, model.DeliveryTask{
				TaskID: fmt.Sprintf("slow-%d", i), EndpointID: 10, EndpointURL: slowSrv.URL,
				Secret: "s", Payload: `{}`, MaxRetries: 2, TimeoutMs: 2000, MaxInFlight: cfg.maxInFlight,
			})
		}
		time.Sleep(15 * time.Millisecond)
		for i := 0; i < healthyTasks; i++ {
			tid := fmt.Sprintf("fast-%d", i)
			enqueuedTimes.Store(tid, time.Now())
			_ = queue.Enqueue(ctx, model.DeliveryTask{
				TaskID: tid, EndpointID: 20, EndpointURL: healthySrv.URL,
				Secret: "s", Payload: `{}`, MaxRetries: 2, TimeoutMs: 2000, MaxInFlight: 0,
			})
		}

		deadline := time.Now().Add(10 * time.Second)
		for healthyDone.Load() < healthyTasks && time.Now().Before(deadline) {
			time.Sleep(10 * time.Millisecond)
		}

		cancel()
		pool.Wait()
		_ = queue.Close()
		healthySrv.Close()
		slowSrv.Close()

		sort.Slice(healthyLats, func(i, j int) bool { return healthyLats[i] < healthyLats[j] })
		p50 := percentile(healthyLats, 0.50)
		p95 := percentile(healthyLats, 0.95)
		fmt.Printf("[%s]\n  Healthy P50=%v | Healthy P95=%v | Slow Peak In-Flight=%d | Bulkhead Deferred=%d\n",
			cfg.name, p50.Round(time.Millisecond), p95.Round(time.Millisecond),
			pool.Bulkhead().PeakInFlight(10), reg.BulkheadDeferred.Load())
	}
}

func percentile(d []time.Duration, p float64) time.Duration {
	if len(d) == 0 {
		return 0
	}
	idx := int(float64(len(d)-1) * p)
	return d[idx]
}

func maxU64(a, b uint64) uint64 {
	if a > b {
		return a
	}
	return b
}
