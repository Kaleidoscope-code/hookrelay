-- HookRelay MySQL 8 Schema (V2: Atomic Delivery Tasks + Secret Rotation + Bulkhead)

CREATE TABLE IF NOT EXISTS applications (
  id BIGINT AUTO_INCREMENT PRIMARY KEY,
  app_uid VARCHAR(64) NOT NULL,
  name VARCHAR(128) NOT NULL,
  api_key VARCHAR(128) NOT NULL,
  created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  UNIQUE KEY uk_app_uid (app_uid),
  UNIQUE KEY uk_api_key (api_key)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS endpoints (
  id BIGINT AUTO_INCREMENT PRIMARY KEY,
  app_id BIGINT NOT NULL,
  url VARCHAR(512) NOT NULL,
  secret VARCHAR(128) NOT NULL,
  previous_secret VARCHAR(128) DEFAULT '',
  previous_secret_expires_at DATETIME(6) NULL,
  event_types VARCHAR(256) NOT NULL DEFAULT '*',
  enabled TINYINT(1) NOT NULL DEFAULT 1,
  timeout_ms INT NOT NULL DEFAULT 3000,
  max_retries INT NOT NULL DEFAULT 4,
  rate_limit_per_sec INT NOT NULL DEFAULT 0,
  max_in_flight INT NOT NULL DEFAULT 0,
  created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
  KEY idx_endpoints_app_id (app_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS events (
  id BIGINT AUTO_INCREMENT PRIMARY KEY,
  app_id BIGINT NOT NULL,
  event_id VARCHAR(128) NOT NULL,
  event_type VARCHAR(64) NOT NULL,
  payload TEXT NOT NULL,
  created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  UNIQUE KEY uk_app_event (app_id, event_id),
  KEY idx_events_type (event_type)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS delivery_task_records (
  id BIGINT AUTO_INCREMENT PRIMARY KEY,
  task_id VARCHAR(64) NOT NULL,
  app_id BIGINT NOT NULL,
  event_id VARCHAR(128) NOT NULL,
  endpoint_id BIGINT NOT NULL,
  event_type VARCHAR(64) NOT NULL,
  endpoint_url VARCHAR(512) NOT NULL,
  secret VARCHAR(128) NOT NULL,
  previous_secret VARCHAR(128) DEFAULT '',
  previous_secret_expires_at DATETIME(6) NULL,
  payload TEXT NOT NULL,
  status VARCHAR(24) NOT NULL,
  attempt INT NOT NULL DEFAULT 0,
  max_retries INT NOT NULL DEFAULT 4,
  timeout_ms INT NOT NULL DEFAULT 3000,
  rate_limit_per_sec INT NOT NULL DEFAULT 0,
  max_in_flight INT NOT NULL DEFAULT 0,
  next_run_at DATETIME(6) NOT NULL,
  lease_until DATETIME(6) NULL,
  last_error VARCHAR(512) DEFAULT '',
  created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
  UNIQUE KEY uk_task_id (task_id),
  UNIQUE KEY uk_app_event_ep (app_id, event_id, endpoint_id),
  KEY idx_task_status_next (status, next_run_at),
  KEY idx_task_status_lease (status, lease_until)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS delivery_attempts (
  id BIGINT AUTO_INCREMENT PRIMARY KEY,
  task_id VARCHAR(64) NOT NULL,
  app_id BIGINT NOT NULL,
  event_id VARCHAR(128) NOT NULL,
  endpoint_id BIGINT NOT NULL,
  endpoint_url VARCHAR(512) NOT NULL,
  attempt INT NOT NULL,
  status VARCHAR(24) NOT NULL,
  http_status INT NOT NULL DEFAULT 0,
  latency_ms BIGINT NOT NULL DEFAULT 0,
  error_msg VARCHAR(512) DEFAULT '',
  created_at DATETIME(6) NOT NULL,
  KEY idx_del_task_id (task_id),
  KEY idx_del_event_id (event_id),
  KEY idx_del_ep_created (endpoint_id, created_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS dead_letters (
  id BIGINT AUTO_INCREMENT PRIMARY KEY,
  task_id VARCHAR(64) NOT NULL,
  app_id BIGINT NOT NULL,
  event_id VARCHAR(128) NOT NULL,
  endpoint_id BIGINT NOT NULL,
  endpoint_url VARCHAR(512) NOT NULL,
  secret VARCHAR(128) NOT NULL,
  event_type VARCHAR(64) NOT NULL,
  payload TEXT NOT NULL,
  attempts INT NOT NULL,
  max_retries INT NOT NULL,
  timeout_ms INT NOT NULL,
  last_error VARCHAR(512) DEFAULT '',
  status VARCHAR(24) NOT NULL,
  replayed_count INT NOT NULL DEFAULT 0,
  created_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
  updated_at DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
  UNIQUE KEY uk_dlq_task_id (task_id),
  KEY idx_dlq_status (status)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
