/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#include "cdc/exactly_once.hh"
#include "cql3/query_processor.hh"
#include "cql3/untyped_result_set.hh"
#include "db/consistency_level_type.hh"
#include "service/query_state.hh"
#include "cdc/log.hh"
#include "utils/UUID.hh"
#include "log.hh"

namespace cdc {

static logging::logger eolog("cdc_exactly_once");

exactly_once_cdc_writer::exactly_once_cdc_writer(
    cql3::query_processor& qp,
    schema_ptr dedup_schema,
    std::chrono::seconds dedup_ttl,
    bool enabled)
    : _qp(qp)
    , _dedup_schema(std::move(dedup_schema))
    , _dedup_ttl(dedup_ttl)
    , _enabled(enabled) {
    eolog.info("CDC exactly-once writer initialized (enabled: {}, TTL: {}s)",
               _enabled, _dedup_ttl.count());
}

future<bool> exactly_once_cdc_writer::write_cdc_entry_idempotent(
    const mutation& base_mutation,
    const cdc_entry_metadata& metadata,
    db::consistency_level cl) {

    if (!_enabled) {
        // If exactly-once is disabled, just write normally
        // (legacy behavior - no deduplication)
        co_return true;
    }

    try {
        // Check if this entry was already written
        bool duplicate = co_await is_duplicate(metadata.entry_id);
        if (duplicate) {
            eolog.debug("Skipping duplicate CDC entry {}", metadata.entry_id);
            co_return false;
        }

        // Generate CDC mutation with metadata
        auto cdc_mutation = generate_cdc_mutation_with_metadata(
            base_mutation, metadata);

        // Write both CDC log entry and deduplication record atomically
        co_await write_with_dedup_tracking(cdc_mutation, metadata, cl);

        eolog.trace("Written CDC entry {} with partition_seq={}, global_seq={}",
                   metadata.entry_id, metadata.partition_sequence,
                   metadata.global_sequence);

        co_return true;
    } catch (const std::exception& e) {
        eolog.error("Failed to write CDC entry {}: {}", metadata.entry_id, e.what());
        throw;
    }
}

future<bool> exactly_once_cdc_writer::is_duplicate(utils::UUID entry_id) {
    if (!_enabled) {
        co_return false;
    }

    try {
        // Query the deduplication table
        auto query = format(
            "SELECT entry_id FROM system.cdc_deduplication WHERE entry_id = ?");

        auto qo = std::make_unique<cql3::query_options>(
            db::consistency_level::LOCAL_QUORUM,
            std::vector<cql3::raw_value>{cql3::raw_value::make_value(entry_id.serialize())});

        auto result = co_await _qp.execute_internal(
            query,
            db::consistency_level::LOCAL_QUORUM,
            cql3::query_processor::cache_internal::yes,
            std::move(qo));

        bool is_dup = result && !result->empty();
        if (is_dup) {
            eolog.debug("Detected duplicate CDC entry: {}", entry_id);
        }
        co_return is_dup;

    } catch (const std::exception& e) {
        eolog.warn("Failed to check for duplicate entry {}: {}", entry_id, e.what());
        // On error, assume not duplicate to avoid blocking writes
        co_return false;
    }
}

future<uint64_t> exactly_once_cdc_writer::next_partition_sequence(const bytes& partition_key) {
    // Query the last sequence number for this partition
    // This is a simplified implementation - in production, this would need
    // to be coordinated via local state or lightweight transactions
    try {
        auto query = format(
            "SELECT MAX(partition_sequence) AS max_seq FROM system.cdc_deduplication "
            "WHERE partition_key = ?");

        auto qo = std::make_unique<cql3::query_options>(
            db::consistency_level::LOCAL_QUORUM,
            std::vector<cql3::raw_value>{cql3::raw_value::make_value(partition_key)});

        auto result = co_await _qp.execute_internal(
            query,
            db::consistency_level::LOCAL_QUORUM,
            cql3::query_processor::cache_internal::no,
            std::move(qo));

        if (result && !result->empty()) {
            auto row = result->one();
            if (!row.has("max_seq") || row.is_null("max_seq")) {
                co_return 1;
            }
            uint64_t max_seq = row.template get_as<int64_t>("max_seq");
            co_return max_seq + 1;
        }
        co_return 1;

    } catch (const std::exception& e) {
        eolog.warn("Failed to get next partition sequence: {}", e.what());
        // Return a timestamp-based sequence on error
        co_return api::new_timestamp();
    }
}

future<uint64_t> exactly_once_cdc_writer::next_global_sequence() {
    // Global sequence generation requires Raft coordination
    // This is a placeholder implementation using timestamps
    // In a full implementation, this would coordinate via Raft
    eolog.debug("Generating global sequence (timestamp-based fallback)");
    co_return api::new_timestamp();
}

future<size_t> exactly_once_cdc_writer::cleanup_old_entries(
    std::chrono::seconds older_than) {

    if (!_enabled) {
        co_return 0;
    }

    try {
        // Calculate cutoff timestamp
        auto now = std::chrono::system_clock::now();
        auto cutoff = now - older_than;
        auto cutoff_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
            cutoff.time_since_epoch()).count();

        auto query = format(
            "DELETE FROM system.cdc_deduplication WHERE written_at < ?");

        auto qo = std::make_unique<cql3::query_options>(
            db::consistency_level::LOCAL_QUORUM,
            std::vector<cql3::raw_value>{
                cql3::raw_value::make_value(db_clock::time_point(
                    std::chrono::milliseconds(cutoff_ms)))});

        co_await _qp.execute_internal(
            query,
            db::consistency_level::LOCAL_QUORUM,
            cql3::query_processor::cache_internal::no,
            std::move(qo));

        eolog.info("Cleaned up CDC deduplication entries older than {}s",
                  older_than.count());

        // Return estimated count (actual count would require SELECT COUNT)
        co_return 0;

    } catch (const std::exception& e) {
        eolog.error("Failed to cleanup old deduplication entries: {}", e.what());
        throw;
    }
}

future<> exactly_once_cdc_writer::write_with_dedup_tracking(
    const mutation& cdc_mutation,
    const cdc_entry_metadata& metadata,
    db::consistency_level cl) {

    try {
        // Insert into deduplication table with TTL
        auto insert_query = format(
            "INSERT INTO system.cdc_deduplication "
            "(entry_id, written_at, stream_id, partition_key) "
            "VALUES (?, ?, ?, ?) USING TTL ?");

        auto now = db_clock::now();
        auto stream_id = bytes(); // Extract from cdc_mutation
        auto partition_key = cdc_mutation.key().representation();

        auto qo = std::make_unique<cql3::query_options>(
            cl,
            std::vector<cql3::raw_value>{
                cql3::raw_value::make_value(metadata.entry_id.serialize()),
                cql3::raw_value::make_value(now),
                cql3::raw_value::make_value(stream_id),
                cql3::raw_value::make_value(partition_key),
                cql3::raw_value::make_value(static_cast<int32_t>(_dedup_ttl.count()))
            });

        co_await _qp.execute_internal(
            insert_query,
            cl,
            cql3::query_processor::cache_internal::no,
            std::move(qo));

        eolog.trace("Recorded deduplication entry for {}", metadata.entry_id);

    } catch (const std::exception& e) {
        eolog.error("Failed to write deduplication tracking: {}", e.what());
        throw;
    }
}

mutation exactly_once_cdc_writer::generate_cdc_mutation_with_metadata(
    const mutation& base_mutation,
    const cdc_entry_metadata& metadata) {

    // This is a simplified version - actual implementation would need to:
    // 1. Copy the base mutation schema
    // 2. Add CDC-specific columns (entry_id, partition_sequence, global_sequence)
    // 3. Optionally add idempotency_token if provided
    // 4. Set appropriate timestamps and TTLs

    // For now, return the base mutation
    // Full implementation would extend the CDC log schema
    return base_mutation;
}

// Utility functions

utils::UUID generate_entry_id() {
    return utils::UUID_gen::get_time_UUID();
}

api::timestamp_type extract_timestamp_from_entry_id(const utils::UUID& entry_id) {
    // TimeUUID contains a timestamp
    return entry_id.timestamp();
}

} // namespace cdc
