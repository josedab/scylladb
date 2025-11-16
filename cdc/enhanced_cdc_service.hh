/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

/*
 * Enhanced CDC Service - Integration Point for RFC 0012 Features
 *
 * This service extends the existing CDC functionality with:
 * - Exactly-once semantics (Phase 1)
 * - Transactional CDC writes (Phase 2)
 * - Schema evolution tracking (Phase 3)
 *
 * Integration with existing CDC:
 * - Wraps cdc::cdc_service with additional capabilities
 * - Maintains backward compatibility when features are disabled
 * - Provides unified interface for all CDC operations
 */

#pragma once

#include <memory>
#include <seastar/core/future.hh>
#include "cdc/log.hh"
#include "cdc/exactly_once.hh"
#include "cdc/transactional_cdc.hh"
#include "cdc/schema_evolution.hh"
#include "mutation/mutation.hh"
#include "utils/chunked_vector.hh"

namespace cql3 {
    class query_processor;
}

namespace service {
    class storage_proxy;
    class migration_notifier;
}

namespace cdc {

class metadata;

// Configuration for enhanced CDC features
struct enhanced_cdc_config {
    // Exactly-once configuration
    bool exactly_once_enabled = false;
    std::chrono::seconds dedup_window = std::chrono::hours(24 * 7); // 7 days
    bool global_sequences_enabled = false;

    // Transactional CDC configuration
    bool transactional_enabled = false;
    bool transaction_markers_enabled = true;
    size_t max_mutations_per_transaction = 1000;

    // Schema evolution configuration
    bool schema_tracking_enabled = false;
    bool include_version_in_log = true;
    bool warn_on_incompatible_changes = true;

    // Performance tuning
    size_t dedup_cache_size = 10000;
    std::chrono::seconds dedup_cache_ttl = std::chrono::seconds(300); // 5 minutes
    size_t schema_version_cache_size = 100;

    // Load configuration from config object
    static enhanced_cdc_config from_db_config(const db::config& cfg);
};

// Enhanced CDC service that integrates all RFC 0012 features
class enhanced_cdc_service {
    // Core CDC service (existing)
    cdc_service& _core_cdc_service;

    // Query processor for system table operations
    cql3::query_processor& _qp;

    // Enhanced feature implementations
    std::unique_ptr<exactly_once_cdc_writer> _exactly_once_writer;
    std::unique_ptr<transactional_cdc_writer> _transactional_writer;
    std::unique_ptr<schema_evolution_tracker> _schema_tracker;

    // Configuration
    enhanced_cdc_config _config;

    // Deduplication table schema
    schema_ptr _dedup_schema;

public:
    enhanced_cdc_service(
        cdc_service& core_service,
        cql3::query_processor& qp,
        const enhanced_cdc_config& config);

    ~enhanced_cdc_service();

    // Initialize enhanced CDC features
    // Creates system tables, initializes writers, etc.
    future<> start();

    // Stop enhanced CDC features
    future<> stop();

    // Augment mutations with enhanced CDC features
    // This is the main integration point with existing CDC
    // Wraps cdc_service::augment_mutation_call with additional features
    future<std::tuple<utils::chunked_vector<mutation>, lw_shared_ptr<operation_result_tracker>>>
    augment_mutation_call_enhanced(
        lowres_clock::time_point timeout,
        utils::chunked_vector<mutation>&& mutations,
        tracing::trace_state_ptr tr_state,
        db::consistency_level write_cl,
        per_request_options options = {});

    // Write a transaction with enhanced CDC
    // Groups multiple mutations into a single transaction
    future<transaction_id> write_transaction(
        const std::vector<mutation>& mutations,
        db::consistency_level cl);

    // Track a schema change
    // Called when a table schema is modified
    future<schema_version_info> track_schema_change(
        const schema& old_schema,
        const schema& new_schema);

    // Check if a mutation has already been written (deduplication)
    future<bool> is_duplicate(const mutation& m);

    // Get configuration
    const enhanced_cdc_config& config() const { return _config; }

    // Update configuration at runtime
    void update_config(const enhanced_cdc_config& new_config);

    // Access to component services
    exactly_once_cdc_writer& exactly_once_writer() { return *_exactly_once_writer; }
    transactional_cdc_writer& transactional_writer() { return *_transactional_writer; }
    schema_evolution_tracker& schema_tracker() { return *_schema_tracker; }

private:
    // Initialize deduplication table
    future<> initialize_dedup_table();

    // Process mutations with exactly-once semantics
    future<utils::chunked_vector<mutation>> apply_exactly_once(
        utils::chunked_vector<mutation>&& mutations,
        db::consistency_level cl);

    // Process mutations with transactional semantics
    future<utils::chunked_vector<mutation>> apply_transactional(
        utils::chunked_vector<mutation>&& mutations,
        db::consistency_level cl);

    // Add schema version to mutations
    utils::chunked_vector<mutation> add_schema_versions(
        utils::chunked_vector<mutation>&& mutations);

    // Generate metadata for a CDC entry
    cdc_entry_metadata generate_entry_metadata(
        const mutation& m,
        const bytes& partition_key);
};

// Factory function to create enhanced CDC service
std::unique_ptr<enhanced_cdc_service> make_enhanced_cdc_service(
    cdc_service& core_service,
    cql3::query_processor& qp,
    const enhanced_cdc_config& config);

// Helper functions for migration from basic CDC to enhanced CDC

// Check if enhanced CDC is enabled for a given table
bool has_enhanced_cdc(const schema& s);

// Get enhanced CDC options from table schema
std::optional<enhanced_cdc_config> get_enhanced_cdc_options(const schema& s);

} // namespace cdc
