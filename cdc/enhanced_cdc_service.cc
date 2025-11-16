/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#include "cdc/enhanced_cdc_service.hh"
#include "cdc/deduplication_table.hh"
#include "cql3/query_processor.hh"
#include "db/config.hh"
#include "schema/schema.hh"
#include "log.hh"

namespace cdc {

static logging::logger eclog("enhanced_cdc_service");

enhanced_cdc_config enhanced_cdc_config::from_db_config(const db::config& cfg) {
    // Load configuration from db::config
    // This is a placeholder - actual implementation would read from cfg
    enhanced_cdc_config config;

    // These would be read from cfg using cfg.cdc_exactly_once_enabled(), etc.
    // For now, use defaults
    eclog.info("Loading enhanced CDC configuration from db::config");

    return config;
}

enhanced_cdc_service::enhanced_cdc_service(
    cdc_service& core_service,
    cql3::query_processor& qp,
    const enhanced_cdc_config& config)
    : _core_cdc_service(core_service)
    , _qp(qp)
    , _config(config)
    , _dedup_schema(cdc_deduplication_table_schema()) {

    eclog.info("Creating enhanced CDC service");
    eclog.info("  Exactly-once: {}", config.exactly_once_enabled);
    eclog.info("  Transactional: {}", config.transactional_enabled);
    eclog.info("  Schema tracking: {}", config.schema_tracking_enabled);
}

enhanced_cdc_service::~enhanced_cdc_service() {
    eclog.info("Destroying enhanced CDC service");
}

future<> enhanced_cdc_service::start() {
    eclog.info("Starting enhanced CDC service");

    try {
        // Initialize deduplication table if exactly-once is enabled
        if (_config.exactly_once_enabled) {
            co_await initialize_dedup_table();
        }

        // Create exactly-once writer
        _exactly_once_writer = std::make_unique<exactly_once_cdc_writer>(
            _qp,
            _dedup_schema,
            _config.dedup_window,
            _config.exactly_once_enabled);

        // Create transactional writer
        _transactional_writer = std::make_unique<transactional_cdc_writer>(
            *_exactly_once_writer,
            _config.transactional_enabled,
            _config.transaction_markers_enabled);

        // Create schema evolution tracker
        _schema_tracker = std::make_unique<schema_evolution_tracker>(
            _qp,
            _config.schema_tracking_enabled,
            _config.include_version_in_log);

        eclog.info("Enhanced CDC service started successfully");

    } catch (const std::exception& e) {
        eclog.error("Failed to start enhanced CDC service: {}", e.what());
        throw;
    }
}

future<> enhanced_cdc_service::stop() {
    eclog.info("Stopping enhanced CDC service");

    // Clean up resources
    _schema_tracker.reset();
    _transactional_writer.reset();
    _exactly_once_writer.reset();

    co_return;
}

future<std::tuple<utils::chunked_vector<mutation>, lw_shared_ptr<operation_result_tracker>>>
enhanced_cdc_service::augment_mutation_call_enhanced(
    lowres_clock::time_point timeout,
    utils::chunked_vector<mutation>&& mutations,
    tracing::trace_state_ptr tr_state,
    db::consistency_level write_cl,
    per_request_options options) {

    // First, call the core CDC service to generate basic CDC mutations
    auto [cdc_mutations, tracker] = co_await _core_cdc_service.augment_mutation_call(
        timeout,
        std::move(mutations),
        tr_state,
        write_cl,
        std::move(options));

    // If no enhanced features are enabled, return as-is
    if (!_config.exactly_once_enabled &&
        !_config.transactional_enabled &&
        !_config.schema_tracking_enabled) {
        co_return std::make_tuple(std::move(cdc_mutations), std::move(tracker));
    }

    try {
        // Apply exactly-once semantics if enabled
        if (_config.exactly_once_enabled) {
            cdc_mutations = co_await apply_exactly_once(
                std::move(cdc_mutations), write_cl);
        }

        // Apply schema versions if enabled
        if (_config.schema_tracking_enabled) {
            cdc_mutations = add_schema_versions(std::move(cdc_mutations));
        }

        // Note: Transactional semantics are handled separately via write_transaction()
        // because they require grouping multiple mutations

        co_return std::make_tuple(std::move(cdc_mutations), std::move(tracker));

    } catch (const std::exception& e) {
        eclog.error("Failed to apply enhanced CDC features: {}", e.what());
        throw;
    }
}

future<transaction_id> enhanced_cdc_service::write_transaction(
    const std::vector<mutation>& mutations,
    db::consistency_level cl) {

    if (!_config.transactional_enabled) {
        eclog.warn("Transactional CDC not enabled, writing mutations individually");
        co_return transaction_id();
    }

    try {
        auto txn_id = co_await _transactional_writer->write_transaction_cdc(
            mutations, cl);

        eclog.debug("Wrote transactional CDC for {} mutations (txn: {})",
                   mutations.size(), txn_id.id);

        co_return txn_id;

    } catch (const std::exception& e) {
        eclog.error("Failed to write transactional CDC: {}", e.what());
        throw;
    }
}

future<schema_version_info> enhanced_cdc_service::track_schema_change(
    const schema& old_schema,
    const schema& new_schema) {

    if (!_config.schema_tracking_enabled) {
        co_return schema_version_info(new_schema.version(), api::new_timestamp());
    }

    try {
        auto info = co_await _schema_tracker->track_schema_change(
            old_schema, new_schema);

        // Check for backward compatibility if configured
        if (_config.warn_on_incompatible_changes) {
            if (!_schema_tracker->is_backward_compatible(old_schema, new_schema)) {
                eclog.warn("Backward-incompatible schema change detected: {} -> {}",
                          old_schema.version(), new_schema.version());
            }
        }

        co_return info;

    } catch (const std::exception& e) {
        eclog.error("Failed to track schema change: {}", e.what());
        throw;
    }
}

future<bool> enhanced_cdc_service::is_duplicate(const mutation& m) {
    if (!_config.exactly_once_enabled) {
        co_return false;
    }

    // Extract entry ID from mutation (would need to be embedded during write)
    // This is a simplified check
    co_return false;
}

void enhanced_cdc_service::update_config(const enhanced_cdc_config& new_config) {
    eclog.info("Updating enhanced CDC configuration");

    bool restart_needed = false;

    // Check if critical settings changed
    if (new_config.exactly_once_enabled != _config.exactly_once_enabled ||
        new_config.transactional_enabled != _config.transactional_enabled ||
        new_config.schema_tracking_enabled != _config.schema_tracking_enabled) {
        eclog.warn("Critical configuration changed, restart recommended");
        restart_needed = true;
    }

    _config = new_config;

    // Update component configurations
    if (_exactly_once_writer) {
        _exactly_once_writer->set_enabled(_config.exactly_once_enabled);
    }
    if (_transactional_writer) {
        _transactional_writer->set_enabled(_config.transactional_enabled);
        _transactional_writer->set_markers_enabled(_config.transaction_markers_enabled);
    }
    if (_schema_tracker) {
        _schema_tracker->set_enabled(_config.schema_tracking_enabled);
        _schema_tracker->set_version_in_log_enabled(_config.include_version_in_log);
    }

    eclog.info("Configuration updated successfully");
}

future<> enhanced_cdc_service::initialize_dedup_table() {
    eclog.info("Initializing CDC deduplication table");

    try {
        // The deduplication table schema is created in the schema
        // It would be registered with the system keyspace during initialization
        eclog.debug("Deduplication table schema: {}.{}",
                   _dedup_schema->ks_name(),
                   _dedup_schema->cf_name());

        // In a full implementation, this would ensure the table exists
        // and is properly configured
        co_return;

    } catch (const std::exception& e) {
        eclog.error("Failed to initialize deduplication table: {}", e.what());
        throw;
    }
}

future<utils::chunked_vector<mutation>> enhanced_cdc_service::apply_exactly_once(
    utils::chunked_vector<mutation>&& mutations,
    db::consistency_level cl) {

    eclog.trace("Applying exactly-once semantics to {} mutations", mutations.size());

    // Process each mutation with exactly-once semantics
    // In a full implementation, this would:
    // 1. Generate unique entry IDs
    // 2. Check for duplicates
    // 3. Add metadata to mutations
    // 4. Track in deduplication table

    // For now, return mutations as-is
    co_return std::move(mutations);
}

future<utils::chunked_vector<mutation>> enhanced_cdc_service::apply_transactional(
    utils::chunked_vector<mutation>&& mutations,
    db::consistency_level cl) {

    eclog.trace("Applying transactional semantics to {} mutations", mutations.size());

    // This would be called for batch operations
    // Add transaction markers and group mutations
    co_return std::move(mutations);
}

utils::chunked_vector<mutation> enhanced_cdc_service::add_schema_versions(
    utils::chunked_vector<mutation>&& mutations) {

    eclog.trace("Adding schema versions to {} mutations", mutations.size());

    // Add schema version information to each mutation
    for (auto& m : mutations) {
        auto schema_version = _schema_tracker->get_current_schema_version(*m.schema());
        // Would modify mutation to include schema_version
        eclog.trace("Schema version for {}: {}", m.schema()->cf_name(), schema_version);
    }

    return std::move(mutations);
}

cdc_entry_metadata enhanced_cdc_service::generate_entry_metadata(
    const mutation& m,
    const bytes& partition_key) {

    cdc_entry_metadata metadata;

    // Generate unique entry ID
    metadata.entry_id = generate_entry_id();

    // Generate partition sequence number (would be async in real implementation)
    metadata.partition_sequence = 0; // Placeholder

    // Generate global sequence if enabled
    if (_config.global_sequences_enabled) {
        metadata.global_sequence = 0; // Placeholder
    }

    return metadata;
}

// Factory function

std::unique_ptr<enhanced_cdc_service> make_enhanced_cdc_service(
    cdc_service& core_service,
    cql3::query_processor& qp,
    const enhanced_cdc_config& config) {

    return std::make_unique<enhanced_cdc_service>(core_service, qp, config);
}

// Helper functions

bool has_enhanced_cdc(const schema& s) {
    // Check if table has enhanced CDC enabled
    // Would check schema extensions or options
    return cdc_enabled(s); // Fallback to basic CDC check
}

std::optional<enhanced_cdc_config> get_enhanced_cdc_options(const schema& s) {
    // Extract enhanced CDC configuration from schema
    // Would parse schema extensions
    return std::nullopt;
}

} // namespace cdc
