-- Copyright (C) 2024-present ScyllaDB
--
-- SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.0 and Apache-2.0)

-- Multi-Tenancy System Tables
-- These tables store tenant metadata, quotas, and usage tracking

-- Main tenant metadata table
CREATE TABLE IF NOT EXISTS system.tenants (
    tenant_id uuid PRIMARY KEY,
    tenant_name text,
    tier_name text,

    -- Quotas
    cpu_shares int,
    memory_bytes bigint,
    storage_bytes bigint,
    read_iops int,
    write_iops int,
    read_bandwidth_bytes_per_sec bigint,
    write_bandwidth_bytes_per_sec bigint,
    max_connections int,
    max_concurrent_queries int,
    query_timeout_ms int,

    -- Priority
    priority int,

    -- Current usage (cached values, updated periodically)
    current_memory_bytes bigint,
    current_storage_bytes bigint,
    current_connections int,

    -- Billing
    created_at timestamp,
    updated_at timestamp,
    billing_enabled boolean,

    -- Metadata
    metadata map<text, text>
) WITH comment = 'Tenant metadata and resource quotas';

-- Usage tracking table (time-series data)
CREATE TABLE IF NOT EXISTS system.tenant_usage_history (
    tenant_id uuid,
    bucket_time timestamp,  -- Hour boundary for aggregation

    -- Aggregated metrics for the hour
    total_reads bigint,
    total_writes bigint,
    bytes_read bigint,
    bytes_written bigint,

    -- Peak usage during the hour
    peak_memory_bytes bigint,
    peak_storage_bytes bigint,
    peak_connections int,
    peak_concurrent_queries int,

    -- CPU time (nanoseconds)
    cpu_time_ns bigint,

    -- Cost calculation (optional, computed)
    estimated_cost double,

    PRIMARY KEY (tenant_id, bucket_time)
) WITH CLUSTERING ORDER BY (bucket_time DESC)
  AND default_time_to_live = 7776000  -- 90 days retention
  AND comment = 'Tenant resource usage history for billing and monitoring';

-- Tenant to role mapping
CREATE TABLE IF NOT EXISTS system.tenant_roles (
    tenant_id uuid,
    role_name text,

    -- Mapping metadata
    granted_at timestamp,
    granted_by text,

    PRIMARY KEY (tenant_id, role_name)
) WITH comment = 'Mapping of tenants to authorized roles';

-- Tenant to keyspace mapping (for logical isolation)
CREATE TABLE IF NOT EXISTS system.tenant_keyspaces (
    tenant_id uuid,
    keyspace_name text,

    -- Ownership metadata
    created_at timestamp,
    is_primary boolean,  -- Primary keyspace for the tenant

    -- Per-keyspace usage
    storage_bytes bigint,

    PRIMARY KEY (tenant_id, keyspace_name)
) WITH comment = 'Mapping of tenants to their keyspaces';

-- Reverse index: keyspace to tenant
CREATE TABLE IF NOT EXISTS system.keyspace_tenants (
    keyspace_name text PRIMARY KEY,
    tenant_id uuid,
    created_at timestamp
) WITH comment = 'Reverse index from keyspace to tenant for quick lookup';

-- Tenant service level assignments
CREATE TABLE IF NOT EXISTS system.tenant_service_levels (
    tenant_id uuid PRIMARY KEY,
    service_level_name text,
    assigned_at timestamp,
    assigned_by text
) WITH comment = 'Mapping of tenants to service levels for QoS';

-- Tenant billing events (for detailed audit trail)
CREATE TABLE IF NOT EXISTS system.tenant_billing_events (
    tenant_id uuid,
    event_time timestamp,
    event_id timeuuid,

    -- Event details
    event_type text,  -- 'quota_exceeded', 'tier_changed', 'usage_spike', etc.
    resource_type text,  -- 'cpu', 'memory', 'storage', 'io'

    -- Event data
    value bigint,
    threshold bigint,

    -- Metadata
    details map<text, text>,

    PRIMARY KEY (tenant_id, event_time, event_id)
) WITH CLUSTERING ORDER BY (event_time DESC, event_id DESC)
  AND default_time_to_live = 2592000  -- 30 days retention
  AND comment = 'Audit trail of tenant billing and quota events';
