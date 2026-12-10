-- Copyright (c) 2026 Corevelos.
-- SPDX-License-Identifier: Apache-2.0

-- +goose NO TRANSACTION
-- +goose Up
CALL cubemaster_acquire_migration_lock('cubemaster_migration_20261210020000_metering_durable_cursors', 60);

ALTER TABLE t_cube_metering_sandbox_state
  ADD COLUMN last_compute_sampled_at datetime(6) NULL,
  ADD COLUMN last_host_cpu_usage_ns bigint unsigned NOT NULL DEFAULT 0,
  ADD COLUMN has_host_cpu_cursor tinyint(1) NOT NULL DEFAULT 0,
  ADD COLUMN last_guest_cpu_usage_ns bigint unsigned NOT NULL DEFAULT 0,
  ADD COLUMN last_guest_epoch_gen bigint unsigned NOT NULL DEFAULT 0,
  ADD COLUMN last_guest_epoch_started_at datetime(6) NULL,
  ADD COLUMN has_guest_cpu_cursor tinyint(1) NOT NULL DEFAULT 0,
  ADD COLUMN last_storage_sampled_at datetime(6) NULL,
  ADD COLUMN last_network_sampled_at datetime(6) NULL,
  ADD COLUMN last_network_ingress_bytes bigint unsigned NOT NULL DEFAULT 0,
  ADD COLUMN last_network_egress_bytes bigint unsigned NOT NULL DEFAULT 0,
  ADD COLUMN has_network_cursor tinyint(1) NOT NULL DEFAULT 0;

SELECT RELEASE_LOCK('cubemaster_migration_20261210020000_metering_durable_cursors');

-- +goose Down
CALL cubemaster_acquire_migration_lock('cubemaster_migration_20261210020000_metering_durable_cursors', 60);

ALTER TABLE t_cube_metering_sandbox_state
  DROP COLUMN has_network_cursor,
  DROP COLUMN last_network_egress_bytes,
  DROP COLUMN last_network_ingress_bytes,
  DROP COLUMN last_network_sampled_at,
  DROP COLUMN last_storage_sampled_at,
  DROP COLUMN has_guest_cpu_cursor,
  DROP COLUMN last_guest_epoch_started_at,
  DROP COLUMN last_guest_epoch_gen,
  DROP COLUMN last_guest_cpu_usage_ns,
  DROP COLUMN has_host_cpu_cursor,
  DROP COLUMN last_host_cpu_usage_ns,
  DROP COLUMN last_compute_sampled_at;

SELECT RELEASE_LOCK('cubemaster_migration_20261210020000_metering_durable_cursors');
