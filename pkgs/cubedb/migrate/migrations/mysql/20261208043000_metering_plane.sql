-- Copyright (c) 2026 Corevelos.
-- SPDX-License-Identifier: Apache-2.0

-- +goose NO TRANSACTION
-- +goose Up
CALL cubemaster_acquire_migration_lock('cubemaster_migration_20261208043000_metering_plane', 60);

CREATE TABLE IF NOT EXISTS t_cube_metering_event (
  seq bigint unsigned NOT NULL AUTO_INCREMENT PRIMARY KEY,
  event_id varchar(191) NOT NULL,
  event_type varchar(128) NOT NULL,
  source varchar(191) NOT NULL,
  subject varchar(191) NOT NULL DEFAULT '',
  tenant_id varchar(191) NOT NULL DEFAULT '',
  project_id varchar(191) NOT NULL DEFAULT '',
  sandbox_id varchar(128) NOT NULL DEFAULT '',
  resource_type varchar(64) NOT NULL DEFAULT '',
  resource_id varchar(191) NOT NULL DEFAULT '',
  occurred_at datetime(6) NOT NULL,
  payload_json longtext NOT NULL,
  created_at datetime(6) NOT NULL,
  UNIQUE KEY uk_metering_event_id (event_id),
  KEY idx_metering_event_subject_seq (subject, seq),
  KEY idx_metering_event_tenant_seq (tenant_id, seq),
  KEY idx_metering_event_sandbox_seq (sandbox_id, seq),
  KEY idx_metering_event_type_seq (event_type, seq),
  KEY idx_metering_event_occurred_at (occurred_at)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS t_cube_metering_sandbox_state (
  sandbox_id varchar(128) NOT NULL PRIMARY KEY,
  subject varchar(191) NOT NULL DEFAULT '',
  tenant_id varchar(191) NOT NULL DEFAULT '',
  project_id varchar(191) NOT NULL DEFAULT '',
  unattributed tinyint(1) NOT NULL DEFAULT 0,
  template_id varchar(128) NOT NULL DEFAULT '',
  instance_type varchar(64) NOT NULL DEFAULT '',
  node_id varchar(128) NOT NULL DEFAULT '',
  node_ip varchar(64) NOT NULL DEFAULT '',
  state varchar(32) NOT NULL DEFAULT 'running',
  cpu_milli int NOT NULL DEFAULT 0,
  memory_mb int NOT NULL DEFAULT 0,
  disk_size_mb int NOT NULL DEFAULT 0,
  created_at datetime(6) NOT NULL,
  started_at datetime(6) NOT NULL,
  paused_at datetime(6) NULL,
  resumed_at datetime(6) NULL,
  terminated_at datetime(6) NULL,
  last_transition_at datetime(6) NOT NULL,
  termination_reason varchar(128) NOT NULL DEFAULT '',
  hard_max_lifetime_seconds int NOT NULL DEFAULT 0,
  hard_deadline_at datetime(6) NULL,
  pause_locked tinyint(1) NOT NULL DEFAULT 0,
  pause_lock_reason varchar(255) NOT NULL DEFAULT '',
  pause_locked_at datetime(6) NULL,
  metadata_json longtext NOT NULL,
  updated_at datetime(6) NOT NULL,
  KEY idx_metering_sb_state_updated (state, updated_at),
  KEY idx_metering_sb_tenant_state (tenant_id, state),
  KEY idx_metering_sb_project_state (project_id, state),
  KEY idx_metering_sb_hard_deadline (hard_deadline_at),
  KEY idx_metering_sb_pause_locked (pause_locked)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS t_cube_metering_enforcement_policy (
  policy_key varchar(255) NOT NULL PRIMARY KEY,
  scope_type varchar(32) NOT NULL,
  scope_id varchar(191) NOT NULL,
  freeze_new_creates tinyint(1) NOT NULL DEFAULT 0,
  freeze_resumes tinyint(1) NOT NULL DEFAULT 0,
  hard_max_lifetime_seconds int NOT NULL DEFAULT 0,
  reason varchar(255) NOT NULL DEFAULT '',
  expires_at datetime(6) NULL,
  created_at datetime(6) NOT NULL,
  updated_at datetime(6) NOT NULL,
  KEY idx_metering_policy_scope (scope_type, scope_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

CREATE TABLE IF NOT EXISTS t_cube_metering_webhook_subscription (
  id varchar(128) NOT NULL PRIMARY KEY,
  name varchar(191) NOT NULL DEFAULT '',
  url varchar(2048) NOT NULL,
  format varchar(32) NOT NULL DEFAULT 'cloudevents',
  secret varchar(255) NOT NULL DEFAULT '',
  event_types_json text NOT NULL,
  headers_json text NOT NULL,
  enabled tinyint(1) NOT NULL DEFAULT 1,
  last_acked_seq bigint unsigned NOT NULL DEFAULT 0,
  last_error varchar(512) NOT NULL DEFAULT '',
  last_delivered_at datetime(6) NULL,
  created_at datetime(6) NOT NULL,
  updated_at datetime(6) NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

SELECT RELEASE_LOCK('cubemaster_migration_20261208043000_metering_plane');

-- +goose Down
CALL cubemaster_acquire_migration_lock('cubemaster_migration_20261208043000_metering_plane', 60);

DROP TABLE IF EXISTS t_cube_metering_webhook_subscription;
DROP TABLE IF EXISTS t_cube_metering_enforcement_policy;
DROP TABLE IF EXISTS t_cube_metering_sandbox_state;
DROP TABLE IF EXISTS t_cube_metering_event;

SELECT RELEASE_LOCK('cubemaster_migration_20261208043000_metering_plane');
