/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

/*
 * This module provides exactly-once semantics for CDC (Change Data Capture) operations.
 * It ensures that CDC entries are written idempotently, preventing duplicates even in
 * the presence of retries or failures.
 *
 * Key features:
 * - Globally unique entry IDs for deduplication
 * - Per-partition monotonic sequence numbers
 * - Optional cluster-wide global sequence numbers (Raft-coordinated)
 * - Idempotency token support for external deduplication
 */

#pragma once

#include <optional>
#include <seastar/core/future.hh>
#include <seastar/core/sstring.hh>
#include "bytes.hh"
#include "utils/UUID.hh"
#include "mutation/mutation.hh"
#include "schema/schema_fwd.hh"

namespace cql3 {
    class query_processor;
    class untyped_result_set;
}

namespace db {
    enum class consistency_level : uint8_t;
}

namespace cdc {

// Metadata for CDC entries enabling exactly-once semantics
struct cdc_entry_metadata {
    // Globally unique entry ID (primary means of deduplication)
    utils::UUID entry_id;

    // Monotonic per-partition sequence number
    // Increases for each CDC entry within a partition
    uint64_t partition_sequence;

    // Cluster-wide global sequence number (optional, requires Raft coordination)
    // Used for total ordering across all partitions
    uint64_t global_sequence;

    // Optional idempotency token from client
    // Allows clients to provide their own deduplication token
    std::optional<bytes> idempotency_token;

    cdc_entry_metadata()
        : entry_id(utils::UUID_gen::get_time_UUID())
        , partition_sequence(0)
        , global_sequence(0)
        , idempotency_token(std::nullopt) {}

    cdc_entry_metadata(utils::UUID id, uint64_t part_seq, uint64_t global_seq,
                       std::optional<bytes> token = std::nullopt)
        : entry_id(id)
        , partition_sequence(part_seq)
        , global_sequence(global_seq)
        , idempotency_token(std::move(token)) {}
};

// Writer for CDC entries with exactly-once semantics
// Provides idempotent writes to CDC log tables
class exactly_once_cdc_writer {
    cql3::query_processor& _qp;
    schema_ptr _dedup_schema;

    // TTL for deduplication entries (default: 7 days)
    std::chrono::seconds _dedup_ttl;

    // Whether exactly-once mode is enabled
    bool _enabled;

public:
    exactly_once_cdc_writer(cql3::query_processor& qp,
                           schema_ptr dedup_schema,
                           std::chrono::seconds dedup_ttl = std::chrono::hours(24 * 7),
                           bool enabled = true);

    // Write a CDC entry with idempotency guarantees
    // Returns true if the entry was written, false if it was a duplicate
    future<bool> write_cdc_entry_idempotent(
        const mutation& base_mutation,
        const cdc_entry_metadata& metadata,
        db::consistency_level cl);

    // Check if an entry with the given ID has already been written
    future<bool> is_duplicate(utils::UUID entry_id);

    // Generate the next partition sequence number for a given partition
    future<uint64_t> next_partition_sequence(const bytes& partition_key);

    // Generate the next global sequence number (requires Raft coordination)
    // This is optional and may be disabled for performance reasons
    future<uint64_t> next_global_sequence();

    // Clean up old deduplication entries (should be called periodically)
    // Returns the number of entries cleaned up
    future<size_t> cleanup_old_entries(std::chrono::seconds older_than);

    bool is_enabled() const { return _enabled; }
    void set_enabled(bool enabled) { _enabled = enabled; }

private:
    // Write to both CDC log and deduplication table atomically
    future<> write_with_dedup_tracking(
        const mutation& cdc_mutation,
        const cdc_entry_metadata& metadata,
        db::consistency_level cl);

    // Generate CDC mutation with metadata
    mutation generate_cdc_mutation_with_metadata(
        const mutation& base_mutation,
        const cdc_entry_metadata& metadata);
};

// Utility functions for sequence number generation

// Generate a new unique entry ID based on current timestamp
utils::UUID generate_entry_id();

// Extract timestamp from entry ID
api::timestamp_type extract_timestamp_from_entry_id(const utils::UUID& entry_id);

} // namespace cdc
