-- Copyright (c) 2026 Corevelos.
-- SPDX-License-Identifier: Apache-2.0

-- +goose NO TRANSACTION
-- +goose Up
SELECT cubemaster_acquire_migration_lock('cubemaster_migration_20261208043000_metering_plane', 60);

CREATE TABLE IF NOT EXISTS t_cube_metering_event (
  seq bigserial PRIMARY KEY,
  event_id varchar(191) NOT NULL,
  event_type varchar(128) NOT NULL,
  source varchar(191) NOT NULL,
  subject varchar(191) NOT NULL DEFAULT '',
  tenant_id varchar(191) NOT NULL DEFAULT '',
  project_id varchar(191) NOT NULL DEFAULT '',
  sandbox_id varchar(128) NOT NULL DEFAULT '',
  resource_type varchar(64) NOT NULL DEFAULT '',
  resource_id varchar(191) NOT NULL DEFAULT '',
  occurred_at timestamptz NOT NULL,
  payload_json text NOT NULL,
  created_at timestamptz NOT NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS uk_metering_event_id ON t_cube_metering_event (event_id);
CREATE INDEX IF NOT EXISTS idx_metering_event_subject_seq ON t_cube_metering_event (subject, seq);
CREATE INDEX IF NOT EXISTS idx_metering_event_tenant_seq ON t_cube_metering_event (tenant_id, seq);
CREATE INDEX IF NOT EXISTS idx_metering_event_sandbox_seq ON t_cube_metering_event (sandbox_id, seq);
CREATE INDEX IF NOT EXISTS idx_metering_event_type_seq ON t_cube_metering_event (event_type, seq);
CREATE INDEX IF NOT EXISTS idx_metering_event_occurred_at ON t_cube_metering_event (occurred_at);

CREATE TABLE IF NOT EXISTS t_cube_metering_sandbox_state (
  sandbox_id varchar(128) PRIMARY KEY,
  subject varchar(191) NOT NULL DEFAULT '',
  tenant_id varchar(191) NOT NULL DEFAULT '',
  project_id varchar(191) NOT NULL DEFAULT '',
  unattributed boolean NOT NULL DEFAULT false,
  template_id varchar(128) NOT NULL DEFAULT '',
  instance_type varchar(64) NOT NULL DEFAULT '',
  node_id varchar(128) NOT NULL DEFAULT '',
  node_ip varchar(64) NOT NULL DEFAULT '',
  state varchar(32) NOT NULL DEFAULT 'running',
  cpu_milli integer NOT NULL DEFAULT 0,
  memory_mb integer NOT NULL DEFAULT 0,
  disk_size_mb integer NOT NULL DEFAULT 0,
  created_at timestamptz NOT NULL,
  started_at timestamptz NOT NULL,
  paused_at timestamptz NULL,
  resumed_at timestamptz NULL,
  terminated_at timestamptz NULL,
  last_transition_at timestamptz NOT NULL,
  termination_reason varchar(128) NOT NULL DEFAULT '',
  hard_max_lifetime_seconds integer NOT NULL DEFAULT 0,
  hard_deadline_at timestamptz NULL,
  pause_locked boolean NOT NULL DEFAULT false,
  pause_lock_reason varchar(255) NOT NULL DEFAULT '',
  pause_locked_at timestamptz NULL,
  metadata_json text NOT NULL,
  updated_at timestamptz NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_metering_sb_state_updated ON t_cube_metering_sandbox_state (state, updated_at);
CREATE INDEX IF NOT EXISTS idx_metering_sb_tenant_state ON t_cube_metering_sandbox_state (tenant_id, state);
CREATE INDEX IF NOT EXISTS idx_metering_sb_project_state ON t_cube_metering_sandbox_state (project_id, state);
CREATE INDEX IF NOT EXISTS idx_metering_sb_hard_deadline ON t_cube_metering_sandbox_state (hard_deadline_at);
CREATE INDEX IF NOT EXISTS idx_metering_sb_pause_locked ON t_cube_metering_sandbox_state (pause_locked);

CREATE TABLE IF NOT EXISTS t_cube_metering_enforcement_policy (
  policy_key varchar(255) PRIMARY KEY,
  scope_type varchar(32) NOT NULL,
  scope_id varchar(191) NOT NULL,
  freeze_new_creates boolean NOT NULL DEFAULT false,
  freeze_resumes boolean NOT NULL DEFAULT false,
  hard_max_lifetime_seconds integer NOT NULL DEFAULT 0,
  reason varchar(255) NOT NULL DEFAULT '',
  expires_at timestamptz NULL,
  created_at timestamptz NOT NULL,
  updated_at timestamptz NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_metering_policy_scope ON t_cube_metering_enforcement_policy (scope_type, scope_id);

CREATE TABLE IF NOT EXISTS t_cube_metering_webhook_subscription (
  id varchar(128) PRIMARY KEY,
  name varchar(191) NOT NULL DEFAULT '',
  url varchar(2048) NOT NULL,
  format varchar(32) NOT NULL DEFAULT 'cloudevents',
  secret varchar(255) NOT NULL DEFAULT '',
  event_types_json text NOT NULL,
  headers_json text NOT NULL,
  enabled boolean NOT NULL DEFAULT true,
  last_acked_seq bigint NOT NULL DEFAULT 0,
  last_error varchar(512) NOT NULL DEFAULT '',
  last_delivered_at timestamptz NULL,
  created_at timestamptz NOT NULL,
  updated_at timestamptz NOT NULL
);

SELECT pg_advisory_unlock(hashtext('cubemaster_migration_20261208043000_metering_plane'));

-- +goose Down
SELECT cubemaster_acquire_migration_lock('cubemaster_migration_20261208043000_metering_plane', 60);

DROP TABLE IF EXISTS t_cube_metering_webhook_subscription;
DROP TABLE IF EXISTS t_cube_metering_enforcement_policy;
DROP TABLE IF EXISTS t_cube_metering_sandbox_state;
DROP TABLE IF EXISTS t_cube_metering_event;

SELECT pg_advisory_unlock(hashtext('cubemaster_migration_20261208043000_metering_plane'));
