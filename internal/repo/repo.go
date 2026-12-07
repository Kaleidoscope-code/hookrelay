package repo

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/glebarez/sqlite"
	"github.com/google/uuid"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"

	"github.com/Kaleidoscope-code/hookrelay/internal/config"
	"github.com/Kaleidoscope-code/hookrelay/internal/model"
)

type Store struct {
	db *gorm.DB
}

func Open(cfg config.DBConfig) (*Store, error) {
	gormCfg := &gorm.Config{
		Logger:         logger.Default.LogMode(logger.Silent),
		TranslateError: true,
	}

	var dialector gorm.Dialector
	switch strings.ToLower(cfg.Driver) {
	case "sqlite", "sqlite3":
		dialector = sqlite.Open(cfg.DSN)
	case "mysql", "":
		dialector = mysql.Open(cfg.DSN)
	default:
		return nil, fmt.Errorf("unsupported db driver: %s", cfg.Driver)
	}

	db, err := gorm.Open(dialector, gormCfg)
	if err != nil {
		return nil, err
	}
	sqlDB, err := db.DB()
	if err != nil {
		return nil, err
	}
	if strings.EqualFold(cfg.Driver, "sqlite") || strings.EqualFold(cfg.Driver, "sqlite3") {
		sqlDB.SetMaxOpenConns(1)
		sqlDB.SetMaxIdleConns(1)
		_ = db.Exec("PRAGMA busy_timeout = 5000;").Error
	} else {
		if cfg.MaxOpenConns > 0 {
			sqlDB.SetMaxOpenConns(cfg.MaxOpenConns)
		}
		if cfg.MaxIdleConns > 0 {
			sqlDB.SetMaxIdleConns(cfg.MaxIdleConns)
		}
		if cfg.ConnMaxLifetime > 0 {
			sqlDB.SetConnMaxLifetime(cfg.ConnMaxLifetime)
		}
	}

	if err := db.AutoMigrate(
		&model.Application{},
		&model.Endpoint{},
		&model.Event{},
		&model.DeliveryTaskRecord{},
		&model.DeliveryAttempt{},
		&model.DeadLetter{},
	); err != nil {
		return nil, err
	}
	return &Store{db: db}, nil
}

func (s *Store) DB() *gorm.DB { return s.db }

func (s *Store) CreateApp(ctx context.Context, app *model.Application) error {
	return s.db.WithContext(ctx).Create(app).Error
}

func (s *Store) GetAppByAPIKey(ctx context.Context, apiKey string) (*model.Application, error) {
	var app model.Application
	if err := s.db.WithContext(ctx).Where("api_key = ?", apiKey).First(&app).Error; err != nil {
		return nil, err
	}
	return &app, nil
}

func (s *Store) GetAppByUID(ctx context.Context, appUID string) (*model.Application, error) {
	var app model.Application
	if err := s.db.WithContext(ctx).Where("app_uid = ?", appUID).First(&app).Error; err != nil {
		return nil, err
	}
	return &app, nil
}

func (s *Store) ListApps(ctx context.Context) ([]model.Application, error) {
	var apps []model.Application
	err := s.db.WithContext(ctx).Order("id DESC").Find(&apps).Error
	return apps, err
}

func (s *Store) CreateEndpoint(ctx context.Context, ep *model.Endpoint) error {
	return s.db.WithContext(ctx).Create(ep).Error
}

func (s *Store) ListEndpointsByAppID(ctx context.Context, appID int64) ([]model.Endpoint, error) {
	var eps []model.Endpoint
	err := s.db.WithContext(ctx).Where("app_id = ? AND enabled = ?", appID, true).Order("id ASC").Find(&eps).Error
	return eps, err
}

func (s *Store) DeleteEndpoint(ctx context.Context, appID, endpointID int64) (bool, error) {
	res := s.db.WithContext(ctx).Where("id = ? AND app_id = ?", endpointID, appID).Delete(&model.Endpoint{})
	return res.RowsAffected > 0, res.Error
}

// RotateEndpointSecret transitions current secret into previous_secret for graceWindow, enabling zero-downtime rotation.
func (s *Store) RotateEndpointSecret(ctx context.Context, appID, endpointID int64, newSecret string, graceWindow time.Duration) (*model.Endpoint, error) {
	if graceWindow <= 0 {
		graceWindow = 24 * time.Hour
	}
	var ep model.Endpoint
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Where("id = ? AND app_id = ?", endpointID, appID).First(&ep).Error; err != nil {
			return err
		}
		exp := time.Now().UTC().Add(graceWindow)
		if err := tx.Model(&ep).Updates(map[string]any{
			"previous_secret":            ep.Secret,
			"previous_secret_expires_at": &exp,
			"secret":                     newSecret,
			"updated_at":                 time.Now().UTC(),
		}).Error; err != nil {
			return err
		}
		ep.PreviousSecret = ep.Secret
		ep.PreviousSecretExpiresAt = &exp
		ep.Secret = newSecret
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &ep, nil
}

// CreateEventAndTasksAtomic persists the inbound Event and all matched per-endpoint DeliveryTaskRecords
// inside ONE database transaction. Duplicate event_id replays return the original task set idempotently.
func (s *Store) CreateEventAndTasksAtomic(
	ctx context.Context,
	ev *model.Event,
	matchedEndpoints []model.Endpoint,
) ([]model.DeliveryTaskRecord, bool, error) {
	var (
		records []model.DeliveryTaskRecord
		created bool
	)

	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if err := tx.Create(ev).Error; err != nil {
			if isUniqueErr(err) {
				if qErr := tx.Where("app_id = ? AND event_id = ?", ev.AppID, ev.EventID).
					Order("id ASC").Find(&records).Error; qErr != nil {
					return qErr
				}
				created = false
				return nil
			}
			return err
		}

		now := time.Now().UTC()
		records = make([]model.DeliveryTaskRecord, 0, len(matchedEndpoints))
		for _, ep := range matchedEndpoints {
			records = append(records, model.DeliveryTaskRecord{
				TaskID:                  "tsk_" + uuid.NewString(),
				AppID:                   ev.AppID,
				EventID:                 ev.EventID,
				EndpointID:              ep.ID,
				EventType:               ev.EventType,
				EndpointURL:             ep.URL,
				Secret:                  ep.Secret,
				PreviousSecret:          ep.PreviousSecret,
				PreviousSecretExpiresAt: ep.PreviousSecretExpiresAt,
				Payload:                 ev.Payload,
				Status:                  model.TaskStatusPending,
				Attempt:                 0,
				MaxRetries:              ep.MaxRetries,
				TimeoutMs:               ep.TimeoutMs,
				RateLimitPerSec:         ep.RateLimitPerSec,
				MaxInFlight:             ep.MaxInFlight,
				NextRunAt:               now,
			})
		}
		if len(records) > 0 {
			if err := tx.Create(&records).Error; err != nil {
				return err
			}
		}
		created = true
		return nil
	})
	return records, created, err
}

func (s *Store) GetTaskByIDForTenant(ctx context.Context, appID int64, taskID string) (*model.DeliveryTaskRecord, error) {
	var rec model.DeliveryTaskRecord
	if err := s.db.WithContext(ctx).Where("task_id = ? AND app_id = ?", taskID, appID).First(&rec).Error; err != nil {
		return nil, err
	}
	return &rec, nil
}

func (s *Store) GetTaskByID(ctx context.Context, taskID string) (*model.DeliveryTaskRecord, error) {
	var rec model.DeliveryTaskRecord
	if err := s.db.WithContext(ctx).Where("task_id = ?", taskID).First(&rec).Error; err != nil {
		return nil, err
	}
	return &rec, nil
}

func (s *Store) ListTasksByEventForTenant(ctx context.Context, appID int64, eventID string) ([]model.DeliveryTaskRecord, error) {
	var list []model.DeliveryTaskRecord
	err := s.db.WithContext(ctx).Where("app_id = ? AND event_id = ?", appID, eventID).Order("id ASC").Find(&list).Error
	return list, err
}

// ClaimDueTasks atomically leases PENDING tasks, due RETRY_WAIT tasks, and lease-expired DISPATCHED tasks
// (recovering tasks abandoned by a crashed worker or interrupted fan-out publish).
func (s *Store) ClaimDueTasks(ctx context.Context, now time.Time, leaseDuration time.Duration, limit int) ([]model.DeliveryTaskRecord, error) {
	if limit <= 0 {
		limit = 50
	}
	if leaseDuration <= 0 {
		leaseDuration = 30 * time.Second
	}
	var claimed []model.DeliveryTaskRecord
	leaseUntil := now.Add(leaseDuration)

	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var candidates []model.DeliveryTaskRecord
		if err := tx.Where(
			"(status IN ? AND next_run_at <= ?) OR (status = ? AND lease_until IS NOT NULL AND lease_until <= ?)",
			[]string{model.TaskStatusPending, model.TaskStatusRetryWait}, now,
			model.TaskStatusDispatched, now,
		).Order("next_run_at ASC, id ASC").Limit(limit).Find(&candidates).Error; err != nil {
			return err
		}

		for _, c := range candidates {
			upd := tx.Model(&model.DeliveryTaskRecord{}).
				Where("id = ? AND status = ?", c.ID, c.Status).
				Updates(map[string]any{
					"status":      model.TaskStatusDispatched,
					"lease_until": &leaseUntil,
					"updated_at":  now,
				})
			if upd.Error != nil {
				return upd.Error
			}
			if upd.RowsAffected > 0 {
				c.Status = model.TaskStatusDispatched
				c.LeaseUntil = &leaseUntil
				claimed = append(claimed, c)
			}
		}
		return nil
	})
	return claimed, err
}

// ReleaseTaskLease reverts a DISPATCHED task back to PENDING when enqueueing to Kafka/queue fails transiently.
func (s *Store) ReleaseTaskLease(ctx context.Context, taskID string) error {
	now := time.Now().UTC()
	return s.db.WithContext(ctx).Model(&model.DeliveryTaskRecord{}).
		Where("task_id = ? AND status = ?", taskID, model.TaskStatusDispatched).
		Updates(map[string]any{
			"status":      model.TaskStatusPending,
			"next_run_at": now,
			"lease_until": nil,
			"updated_at":  now,
		}).Error
}

func (s *Store) MarkTaskSucceeded(ctx context.Context, taskID string, attempt int) error {
	now := time.Now().UTC()
	return s.db.WithContext(ctx).Model(&model.DeliveryTaskRecord{}).
		Where("task_id = ?", taskID).
		Updates(map[string]any{
			"status":      model.TaskStatusSucceeded,
			"attempt":     attempt,
			"lease_until": nil,
			"last_error":  "",
			"updated_at":  now,
		}).Error
}

func (s *Store) MarkTaskRetryWait(ctx context.Context, taskID string, attempt int, nextRunAt time.Time, lastErr string) error {
	if len(lastErr) > 500 {
		lastErr = lastErr[:500]
	}
	now := time.Now().UTC()
	return s.db.WithContext(ctx).Model(&model.DeliveryTaskRecord{}).
		Where("task_id = ?", taskID).
		Updates(map[string]any{
			"status":      model.TaskStatusRetryWait,
			"attempt":     attempt,
			"next_run_at": nextRunAt,
			"lease_until": nil,
			"last_error":  lastErr,
			"updated_at":  now,
		}).Error
}

// MarkTaskDeadWithDLQ atomically writes the DeadLetter row AND transitions delivery_tasks to DEAD.
func (s *Store) MarkTaskDeadWithDLQ(ctx context.Context, dl *model.DeadLetter) error {
	now := time.Now().UTC()
	return s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var existing model.DeadLetter
		err := tx.Where("task_id = ?", dl.TaskID).First(&existing).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			if cErr := tx.Create(dl).Error; cErr != nil {
				return cErr
			}
		} else if err != nil {
			return err
		} else {
			if uErr := tx.Model(&existing).Updates(map[string]any{
				"attempts":   dl.Attempts,
				"last_error": dl.LastError,
				"status":     model.DLQStatusDead,
				"updated_at": now,
			}).Error; uErr != nil {
				return uErr
			}
		}

		return tx.Model(&model.DeliveryTaskRecord{}).
			Where("task_id = ?", dl.TaskID).
			Updates(map[string]any{
				"status":      model.TaskStatusDead,
				"attempt":     dl.Attempts,
				"lease_until": nil,
				"last_error":  dl.LastError,
				"updated_at":  now,
			}).Error
	})
}

func (s *Store) InsertAttemptSingle(ctx context.Context, attempt *model.DeliveryAttempt) error {
	return s.db.WithContext(ctx).Create(attempt).Error
}

func (s *Store) InsertAttemptsBatch(ctx context.Context, attempts []model.DeliveryAttempt) error {
	if len(attempts) == 0 {
		return nil
	}
	return s.db.WithContext(ctx).CreateInBatches(attempts, len(attempts)).Error
}

func (s *Store) ListRecentAttemptsForTenant(ctx context.Context, appID int64, limit int) ([]model.DeliveryAttempt, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	var rows []model.DeliveryAttempt
	err := s.db.WithContext(ctx).Where("app_id = ?", appID).Order("id DESC").Limit(limit).Find(&rows).Error
	return rows, err
}

func (s *Store) ListDeadLettersForTenant(ctx context.Context, appID int64, status string, limit int) ([]model.DeadLetter, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	q := s.db.WithContext(ctx).Where("app_id = ?", appID)
	if status != "" {
		q = q.Where("status = ?", status)
	}
	var list []model.DeadLetter
	err := q.Order("id DESC").Limit(limit).Find(&list).Error
	return list, err
}

// ReplayDeadLetterForTenant atomically resets the task to PENDING (attempt=0) and marks DLQ REPLAYED.
func (s *Store) ReplayDeadLetterForTenant(ctx context.Context, appID int64, taskID string) (*model.DeliveryTaskRecord, error) {
	var rec model.DeliveryTaskRecord
	now := time.Now().UTC()
	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var dl model.DeadLetter
		if err := tx.Where("task_id = ? AND app_id = ?", taskID, appID).First(&dl).Error; err != nil {
			return err
		}
		if err := tx.Model(&dl).Updates(map[string]any{
			"status":         model.DLQStatusReplayed,
			"replayed_count": gorm.Expr("replayed_count + 1"),
			"updated_at":     now,
		}).Error; err != nil {
			return err
		}
		if err := tx.Where("task_id = ? AND app_id = ?", taskID, appID).First(&rec).Error; err != nil {
			return err
		}
		if err := tx.Model(&rec).Updates(map[string]any{
			"status":      model.TaskStatusPending,
			"attempt":     0,
			"next_run_at": now,
			"lease_until": nil,
			"last_error":  "",
			"updated_at":  now,
		}).Error; err != nil {
			return err
		}
		rec.Status = model.TaskStatusPending
		rec.Attempt = 0
		rec.NextRunAt = now
		rec.LeaseUntil = nil
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &rec, nil
}

// BatchReplayDeadLettersForTenant atomically resets up to limit DEAD tasks for appID (optionally filtered by endpointID).
func (s *Store) BatchReplayDeadLettersForTenant(ctx context.Context, appID, endpointID int64, limit int) ([]string, error) {
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	var dls []model.DeadLetter
	q := s.db.WithContext(ctx).Where("app_id = ? AND status = ?", appID, model.DLQStatusDead)
	if endpointID > 0 {
		q = q.Where("endpoint_id = ?", endpointID)
	}
	if err := q.Order("id ASC").Limit(limit).Find(&dls).Error; err != nil {
		return nil, err
	}
	replayed := make([]string, 0, len(dls))
	for _, dl := range dls {
		if _, err := s.ReplayDeadLetterForTenant(ctx, appID, dl.TaskID); err == nil {
			replayed = append(replayed, dl.TaskID)
		}
	}
	return replayed, nil
}

func isUniqueErr(err error) bool {
	if errors.Is(err, gorm.ErrDuplicatedKey) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "duplicate entry") ||
		strings.Contains(msg, "error 1062") ||
		strings.Contains(msg, "unique constraint failed")
}
