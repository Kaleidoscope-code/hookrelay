package config

import (
	"strings"
	"time"

	"github.com/spf13/viper"
)

type Config struct {
	App        AppConfig        `mapstructure:"app"`
	DB         DBConfig         `mapstructure:"db"`
	Redis      RedisConfig      `mapstructure:"redis"`
	Kafka      KafkaConfig      `mapstructure:"kafka"`
	Dispatcher DispatcherConfig `mapstructure:"dispatcher"`
	Breaker    BreakerConfig    `mapstructure:"breaker"`
	Batcher    BatcherConfig    `mapstructure:"batcher"`
}

type AppConfig struct {
	HTTPAddr            string        `mapstructure:"http_addr"`
	AdminToken          string        `mapstructure:"admin_token"`
	LogLevel            string        `mapstructure:"log_level"`
	LogJSON             bool          `mapstructure:"log_json"`
	EnablePprof         bool          `mapstructure:"enable_pprof"`
	ShutdownGracePeriod time.Duration `mapstructure:"shutdown_grace_period"`
}

type DBConfig struct {
	Driver          string        `mapstructure:"driver"` // mysql | sqlite
	DSN             string        `mapstructure:"dsn"`
	MaxOpenConns    int           `mapstructure:"max_open_conns"`
	MaxIdleConns    int           `mapstructure:"max_idle_conns"`
	ConnMaxLifetime time.Duration `mapstructure:"conn_max_lifetime"`
}

type RedisConfig struct {
	Enabled  bool          `mapstructure:"enabled"`
	Addr     string        `mapstructure:"addr"`
	Password string        `mapstructure:"password"`
	DB       int           `mapstructure:"db"`
	L1TTL    time.Duration `mapstructure:"l1_ttl"`
	L2TTL    time.Duration `mapstructure:"l2_ttl"`
}

type KafkaConfig struct {
	Enabled bool     `mapstructure:"enabled"`
	Brokers []string `mapstructure:"brokers"`
	Topic   string   `mapstructure:"topic"`
	GroupID string   `mapstructure:"group_id"`
}

type DispatcherConfig struct {
	Workers             int           `mapstructure:"workers"`
	QueueBuffer         int           `mapstructure:"queue_buffer"`
	DefaultTimeout      time.Duration `mapstructure:"default_timeout"`
	BaseRetryDelay      time.Duration `mapstructure:"base_retry_delay"`
	MaxRetryDelay       time.Duration `mapstructure:"max_retry_delay"`
	MaxRetries          int           `mapstructure:"max_retries"`
	DelayPollInterval   time.Duration `mapstructure:"delay_poll_interval"`
	SweeperInterval     time.Duration `mapstructure:"sweeper_interval"`
	LeaseDuration       time.Duration `mapstructure:"lease_duration"`
	DefaultMaxInFlight  int           `mapstructure:"default_max_in_flight"`
	AllowPrivateNet     bool          `mapstructure:"allow_private_net"`
	MaxIdleConns        int           `mapstructure:"max_idle_conns"`
	MaxIdleConnsPerHost int           `mapstructure:"max_idle_conns_per_host"`
}

type BreakerConfig struct {
	FailureThreshold int           `mapstructure:"failure_threshold"`
	OpenTimeout      time.Duration `mapstructure:"open_timeout"`
}

type BatcherConfig struct {
	BufferSize    int           `mapstructure:"buffer_size"`
	BatchSize     int           `mapstructure:"batch_size"`
	FlushInterval time.Duration `mapstructure:"flush_interval"`
}

func Load(configPath string) (*Config, error) {
	v := viper.New()
	setDefaults(v)
	v.SetEnvPrefix("HOOKRELAY")
	v.SetEnvKeyReplacer(strings.NewReplacer(".", "_"))
	v.AutomaticEnv()

	if configPath != "" {
		v.SetConfigFile(configPath)
		if err := v.ReadInConfig(); err != nil {
			return nil, err
		}
	}

	var cfg Config
	if err := v.Unmarshal(&cfg); err != nil {
		return nil, err
	}
	return &cfg, nil
}

func setDefaults(v *viper.Viper) {
	v.SetDefault("app.http_addr", ":8090")
	v.SetDefault("app.admin_token", "hookrelay-admin-secret-change-me")
	v.SetDefault("app.log_level", "info")
	v.SetDefault("app.log_json", true)
	v.SetDefault("app.enable_pprof", true)
	v.SetDefault("app.shutdown_grace_period", 10*time.Second)

	v.SetDefault("db.driver", "mysql")
	v.SetDefault("db.dsn", "root:root1234@tcp(127.0.0.1:3306)/hookrelay?charset=utf8mb4&parseTime=True&loc=Local")
	v.SetDefault("db.max_open_conns", 50)
	v.SetDefault("db.max_idle_conns", 15)
	v.SetDefault("db.conn_max_lifetime", 30*time.Minute)

	v.SetDefault("redis.enabled", true)
	v.SetDefault("redis.addr", "127.0.0.1:6379")
	v.SetDefault("redis.password", "")
	v.SetDefault("redis.db", 1)
	v.SetDefault("redis.l1_ttl", 5*time.Second)
	v.SetDefault("redis.l2_ttl", 2*time.Minute)

	v.SetDefault("kafka.enabled", true)
	v.SetDefault("kafka.brokers", []string{"127.0.0.1:9092"})
	v.SetDefault("kafka.topic", "hookrelay.deliveries")
	v.SetDefault("kafka.group_id", "hookrelay-dispatcher")

	v.SetDefault("dispatcher.workers", 32)
	v.SetDefault("dispatcher.queue_buffer", 4096)
	v.SetDefault("dispatcher.default_timeout", 3*time.Second)
	v.SetDefault("dispatcher.base_retry_delay", 2*time.Second)
	v.SetDefault("dispatcher.max_retry_delay", 60*time.Second)
	v.SetDefault("dispatcher.max_retries", 4)
	v.SetDefault("dispatcher.delay_poll_interval", 250*time.Millisecond)
	v.SetDefault("dispatcher.sweeper_interval", 500*time.Millisecond)
	v.SetDefault("dispatcher.lease_duration", 30*time.Second)
	v.SetDefault("dispatcher.default_max_in_flight", 8)
	v.SetDefault("dispatcher.allow_private_net", false)
	v.SetDefault("dispatcher.max_idle_conns", 256)
	v.SetDefault("dispatcher.max_idle_conns_per_host", 64)

	v.SetDefault("breaker.failure_threshold", 5)
	v.SetDefault("breaker.open_timeout", 15*time.Second)

	v.SetDefault("batcher.buffer_size", 4096)
	v.SetDefault("batcher.batch_size", 100)
	v.SetDefault("batcher.flush_interval", 150*time.Millisecond)
}
