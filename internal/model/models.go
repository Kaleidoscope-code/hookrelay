package model

import (
	"strings"
	"time"
)

const (
	TaskStatusPending    = "PENDING"
	TaskStatusDispatched = "DISPATCHED"
	TaskStatusRetryWait  = "RETRY_WAIT"
	TaskStatusSucceeded  = "SUCCEEDED"
	TaskStatusDead       = "DEAD"

	DeliveryStatusSuccess     = "SUCCESS"
	DeliveryStatusRetrying    = "RETRYING"
	DeliveryStatusCircuitOpen = "CIRCUIT_OPEN"
	DeliveryStatusDeferred    = "DEFERRED"
	DeliveryStatusDead        = "DEAD"

	DLQStatusDead     = "DEAD"
	DLQStatusReplayed = "REPLAYED"
)

type Application struct {
	ID        int64     `gorm:"primaryKey;autoIncrement" json:"id"`
	AppUID    string    `gorm:"size:64;uniqueIndex;not null" json:"app_uid"`
	Name      string    `gorm:"size:128;not null" json:"name"`
	APIKey    string    `gorm:"size:128;uniqueIndex;not null" json:"-"`
	CreatedAt time.Time `json:"created_at"`
}

type Endpoint struct {
	ID                      int64      `gorm:"primaryKey;autoIncrement" json:"id"`
	AppID                   int64      `gorm:"not null;index" json:"app_id"`
	URL                     string     `gorm:"size:512;not null" json:"url"`
	Secret                  string     `gorm:"size:128;not null" json:"-"`
	PreviousSecret          string     `gorm:"size:128" json:"-"`
	PreviousSecretExpiresAt *time.Time `json:"previous_secret_expires_at,omitempty"`
	EventTypes              string     `gorm:"size:256;not null;default:*" json:"event_types"` // "*", "order.*", or comma-separated exact types
	Enabled                 bool       `gorm:"not null;default:true" json:"enabled"`
	TimeoutMs               int        `gorm:"not null;default:3000" json:"timeout_ms"`
	MaxRetries              int        `gorm:"not null;default:4" json:"max_retries"`
	RateLimitPerSec         int        `gorm:"not null;default:0" json:"rate_limit_per_sec"` // 0 = unlimited
	MaxInFlight             int        `gorm:"not null;default:0" json:"max_in_flight"`      // 0 = use global default bulkhead
	CreatedAt               time.Time  `json:"created_at"`
	UpdatedAt               time.Time  `json:"updated_at"`
}

// MatchesEventType supports exact match, "*", and prefix wildcards such as "order.*".
func (e Endpoint) MatchesEventType(eventType string) bool {
	if !e.Enabled {
		return false
	}
	if e.EventTypes == "" || e.EventTypes == "*" {
		return true
	}
	for _, raw := range strings.Split(e.EventTypes, ",") {
		pat := strings.TrimSpace(raw)
		if pat == "" {
			continue
		}
		if pat == "*" || pat == eventType {
			return true
		}
		if strings.HasSuffix(pat, ".*") {
			prefix := strings.TrimSuffix(pat, "*")
			if strings.HasPrefix(eventType, prefix) {
				return true
			}
		}
	}
	return false
}

// Event enforces per-app event_id idempotency via unique index (app_id, event_id).
type Event struct {
	ID        int64     `gorm:"primaryKey;autoIncrement" json:"id"`
	AppID     int64     `gorm:"not null;uniqueIndex:uk_app_event,priority:1" json:"app_id"`
	EventID   string    `gorm:"size:128;not null;uniqueIndex:uk_app_event,priority:2" json:"event_id"`
	EventType string    `gorm:"size:64;not null;index" json:"event_type"`
	Payload   string    `gorm:"type:text;not null" json:"payload"`
	CreatedAt time.Time `json:"created_at"`
}

// DeliveryTaskRecord is the durable transactional source of truth for every per-endpoint delivery.
// Persisted atomically alongside Event so partial fan-out failures and process crashes NEVER lose tasks.
type DeliveryTaskRecord struct {
	ID                      int64      `gorm:"primaryKey;autoIncrement" json:"id"`
	TaskID                  string     `gorm:"size:64;uniqueIndex;not null" json:"task_id"`
	AppID                   int64      `gorm:"not null;uniqueIndex:uk_app_event_ep,priority:1;index" json:"app_id"`
	EventID                 string     `gorm:"size:128;not null;uniqueIndex:uk_app_event_ep,priority:2;index" json:"event_id"`
	EndpointID              int64      `gorm:"not null;uniqueIndex:uk_app_event_ep,priority:3;index" json:"endpoint_id"`
	EventType               string     `gorm:"size:64;not null" json:"event_type"`
	EndpointURL             string     `gorm:"size:512;not null" json:"endpoint_url"`
	Secret                  string     `gorm:"size:128;not null" json:"-"`
	PreviousSecret          string     `gorm:"size:128" json:"-"`
	PreviousSecretExpiresAt *time.Time `json:"-"`
	Payload                 string     `gorm:"type:text;not null" json:"payload"`
	Status                  string     `gorm:"size:24;not null;index:idx_task_status_next,priority:1;index:idx_task_status_lease,priority:1" json:"status"`
	Attempt                 int        `gorm:"not null;default:0" json:"attempt"`
	MaxRetries              int        `gorm:"not null;default:4" json:"max_retries"`
	TimeoutMs               int        `gorm:"not null;default:3000" json:"timeout_ms"`
	RateLimitPerSec         int        `gorm:"not null;default:0" json:"rate_limit_per_sec"`
	MaxInFlight             int        `gorm:"not null;default:0" json:"max_in_flight"`
	NextRunAt               time.Time  `gorm:"not null;index:idx_task_status_next,priority:2" json:"next_run_at"`
	LeaseUntil              *time.Time `gorm:"index:idx_task_status_lease,priority:2" json:"lease_until,omitempty"`
	LastError               string     `gorm:"size:512" json:"last_error,omitempty"`
	CreatedAt               time.Time  `json:"created_at"`
	UpdatedAt               time.Time  `json:"updated_at"`
}

func (r DeliveryTaskRecord) ToQueueTask() DeliveryTask {
	return DeliveryTask{
		TaskID:                  r.TaskID,
		AppID:                   r.AppID,
		EventID:                 r.EventID,
		EventType:               r.EventType,
		EndpointID:              r.EndpointID,
		EndpointURL:             r.EndpointURL,
		Secret:                  r.Secret,
		PreviousSecret:          r.PreviousSecret,
		PreviousSecretExpiresAt: r.PreviousSecretExpiresAt,
		Payload:                 r.Payload,
		Attempt:                 r.Attempt,
		MaxRetries:              r.MaxRetries,
		TimeoutMs:               r.TimeoutMs,
		RateLimitPerSec:         r.RateLimitPerSec,
		MaxInFlight:             r.MaxInFlight,
	}
}

type DeliveryAttempt struct {
	ID          int64     `gorm:"primaryKey;autoIncrement" json:"id"`
	TaskID      string    `gorm:"size:64;not null;index" json:"task_id"`
	AppID       int64     `gorm:"not null;index" json:"app_id"`
	EventID     string    `gorm:"size:128;not null;index" json:"event_id"`
	EndpointID  int64     `gorm:"not null;index" json:"endpoint_id"`
	EndpointURL string    `gorm:"size:512;not null" json:"endpoint_url"`
	Attempt     int       `gorm:"not null" json:"attempt"`
	Status      string    `gorm:"size:24;not null;index" json:"status"`
	HTTPStatus  int       `gorm:"not null" json:"http_status"`
	LatencyMs   int64     `gorm:"not null" json:"latency_ms"`
	ErrorMsg    string    `gorm:"size:512" json:"error_msg,omitempty"`
	CreatedAt   time.Time `gorm:"not null;index" json:"created_at"`
}

type DeadLetter struct {
	ID            int64     `gorm:"primaryKey;autoIncrement" json:"id"`
	TaskID        string    `gorm:"size:64;uniqueIndex;not null" json:"task_id"`
	AppID         int64     `gorm:"not null;index" json:"app_id"`
	EventID       string    `gorm:"size:128;not null;index" json:"event_id"`
	EndpointID    int64     `gorm:"not null;index" json:"endpoint_id"`
	EndpointURL   string    `gorm:"size:512;not null" json:"endpoint_url"`
	Secret        string    `gorm:"size:128;not null" json:"-"`
	EventType     string    `gorm:"size:64;not null" json:"event_type"`
	Payload       string    `gorm:"type:text;not null" json:"payload"`
	Attempts      int       `gorm:"not null" json:"attempts"`
	MaxRetries    int       `gorm:"not null" json:"max_retries"`
	TimeoutMs     int       `gorm:"not null" json:"timeout_ms"`
	LastError     string    `gorm:"size:512" json:"last_error"`
	Status        string    `gorm:"size:24;not null;index" json:"status"`
	ReplayedCount int       `gorm:"not null;default:0" json:"replayed_count"`
	CreatedAt     time.Time `json:"created_at"`
	UpdatedAt     time.Time `json:"updated_at"`
}

// DeliveryTask is the message payload flowing through Kafka / Channel / Redis delay queue.
type DeliveryTask struct {
	TaskID                  string     `json:"task_id"`
	AppID                   int64      `json:"app_id"`
	EventID                 string     `json:"event_id"`
	EventType               string     `json:"event_type"`
	EndpointID              int64      `json:"endpoint_id"`
	EndpointURL             string     `json:"endpoint_url"`
	Secret                  string     `json:"secret"`
	PreviousSecret          string     `json:"previous_secret,omitempty"`
	PreviousSecretExpiresAt *time.Time `json:"previous_secret_expires_at,omitempty"`
	Payload                 string     `json:"payload"`
	Attempt                 int        `json:"attempt"`
	MaxRetries              int        `json:"max_retries"`
	TimeoutMs               int        `json:"timeout_ms"`
	RateLimitPerSec         int        `json:"rate_limit_per_sec,omitempty"`
	MaxInFlight             int        `json:"max_in_flight,omitempty"`
}
