-- Copyright (c) 2026 Corevelos.
-- SPDX-License-Identifier: Apache-2.0

-- +goose NO TRANSACTION
-- +goose Up
SELECT cubemaster_acquire_migration_lock('cubemaster_migration_20261210020000_metering_durable_cursors', 60);

ALTER TABLE t_cube_metering_sandbox_state
  ADD COLUMN IF NOT EXISTS last_compute_sampled_at timestamptz NULL,
  ADD COLUMN IF NOT EXISTS last_host_cpu_usage_ns bigint NOT NULL DEFAULT 0,
  ADD COLUMN IF NOT EXISTS has_host_cpu_cursor boolean NOT NULL DEFAULT false,
  ADD COLUMN IF NOT EXISTS last_guest_cpu_usage_ns bigint NOT NULL DEFAULT 0,
  ADD COLUMN IF NOT EXISTS last_guest_epoch_gen bigint NOT NULL DEFAULT 0,
  ADD COLUMN IF NOT EXISTS last_guest_epoch_started_at timestamptz NULL,
  ADD COLUMN IF NOT EXISTS has_guest_cpu_cursor boolean NOT NULL DEFAULT false,
  ADD COLUMN IF NOT EXISTS last_storage_sampled_at timestamptz NULL,
  ADD COLUMN IF NOT EXISTS last_network_sampled_at timestamptz NULL,
  ADD COLUMN IF NOT EXISTS last_network_ingress_bytes bigint NOT NULL DEFAULT 0,
  ADD COLUMN IF NOT EXISTS last_network_egress_bytes bigint NOT NULL DEFAULT 0,
  ADD COLUMN IF NOT EXISTS has_network_cursor boolean NOT NULL DEFAULT false;

SELECT pg_advisory_unlock(hashtext('cubemaster_migration_20261210020000_metering_durable_cursors'));

-- +goose Down
SELECT cubemaster_acquire_migration_lock('cubemaster_migration_20261210020000_metering_durable_cursors', 60);

ALTER TABLE t_cube_metering_sandbox_state
  DROP COLUMN IF EXISTS has_network_cursor,
  DROP COLUMN IF EXISTS last_network_egress_bytes,
  DROP COLUMN IF EXISTS last_network_ingress_bytes,
  DROP COLUMN IF EXISTS last_network_sampled_at,
  DROP COLUMN IF EXISTS last_storage_sampled_at,
  DROP COLUMN IF EXISTS has_guest_cpu_cursor,
  DROP COLUMN IF EXISTS last_guest_epoch_started_at,
  DROP COLUMN IF EXISTS last_guest_epoch_gen,
  DROP COLUMN IF EXISTS last_guest_cpu_usage_ns,
  DROP COLUMN IF EXISTS has_host_cpu_cursor,
  DROP COLUMN IF EXISTS last_host_cpu_usage_ns,
  DROP COLUMN IF EXISTS last_compute_sampled_at;

SELECT pg_advisory_unlock(hashtext('cubemaster_migration_20261210020000_metering_durable_cursors'));
