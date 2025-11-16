/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

/*
 * This module provides schema evolution support for CDC, allowing consumers
 * to handle schema changes gracefully without manual intervention.
 *
 * Key features:
 * - Schema version tracking in CDC log entries
 * - Backward compatibility support
 * - Column addition/removal detection
 * - Type change tracking
 * - Schema history maintenance
 */

#pragma once

#include <optional>
#include <unordered_map>
#include <seastar/core/future.hh>
#include "utils/UUID.hh"
#include "schema/schema_fwd.hh"
#include "mutation/mutation.hh"

namespace cql3 {
    class query_processor;
}

namespace cdc {

// Schema change type
enum class schema_change_type : int8_t {
    column_added = 0,
    column_removed = 1,
    column_renamed = 2,
    type_changed = 3,
    table_altered = 4,
};

// Schema version information
struct schema_version_info {
    utils::UUID version_id;         // Schema version UUID (from system_schema.tables)
    api::timestamp_type created_at; // When this version was created
    std::optional<utils::UUID> previous_version; // Previous schema version
    schema_change_type change_type; // Type of change from previous version

    schema_version_info()
        : version_id(utils::UUID_gen::get_time_UUID())
        , created_at(api::new_timestamp())
        , previous_version(std::nullopt)
        , change_type(schema_change_type::table_altered) {}

    schema_version_info(utils::UUID version, api::timestamp_type ts,
                       std::optional<utils::UUID> prev = std::nullopt,
                       schema_change_type type = schema_change_type::table_altered)
        : version_id(version)
        , created_at(ts)
        , previous_version(prev)
        , change_type(type) {}
};

// Column change information
struct column_change_info {
    sstring column_name;
    schema_change_type change_type;
    std::optional<sstring> old_type;  // For type changes
    std::optional<sstring> new_type;  // For type changes

    column_change_info(sstring name, schema_change_type type)
        : column_name(std::move(name))
        , change_type(type)
        , old_type(std::nullopt)
        , new_type(std::nullopt) {}

    column_change_info(sstring name, sstring old_t, sstring new_t)
        : column_name(std::move(name))
        , change_type(schema_change_type::type_changed)
        , old_type(std::move(old_t))
        , new_type(std::move(new_t)) {}
};

// Schema evolution tracker
class schema_evolution_tracker {
    cql3::query_processor& _qp;
    bool _enabled;
    bool _include_version_in_log;

    // Cache of schema versions
    // Maps version UUID -> schema_version_info
    std::unordered_map<utils::UUID, schema_version_info> _version_cache;

public:
    schema_evolution_tracker(cql3::query_processor& qp,
                            bool enabled = true,
                            bool include_version_in_log = true);

    // Track a schema change
    future<schema_version_info> track_schema_change(
        const schema& old_schema,
        const schema& new_schema);

    // Get schema version information
    future<std::optional<schema_version_info>> get_schema_version_info(
        const utils::UUID& version_id);

    // Detect changes between two schema versions
    std::vector<column_change_info> detect_changes(
        const schema& old_schema,
        const schema& new_schema);

    // Check if a schema change is backward compatible
    bool is_backward_compatible(
        const schema& old_schema,
        const schema& new_schema);

    // Add schema version to CDC log mutation
    mutation add_schema_version_to_cdc_mutation(
        mutation cdc_mutation,
        const utils::UUID& schema_version);

    // Get current schema version from base table
    utils::UUID get_current_schema_version(const schema& s) const;

    bool is_enabled() const { return _enabled; }
    void set_enabled(bool enabled) { _enabled = enabled; }

    bool version_in_log_enabled() const { return _include_version_in_log; }
    void set_version_in_log_enabled(bool enabled) { _include_version_in_log = enabled; }

private:
    // Store schema version information
    future<> store_schema_version_info(const schema_version_info& info);

    // Load schema version information from system tables
    future<std::optional<schema_version_info>> load_schema_version_info(
        const utils::UUID& version_id);

    // Detect column additions
    std::vector<column_change_info> detect_column_additions(
        const schema& old_schema,
        const schema& new_schema);

    // Detect column removals
    std::vector<column_change_info> detect_column_removals(
        const schema& old_schema,
        const schema& new_schema);

    // Detect column type changes
    std::vector<column_change_info> detect_type_changes(
        const schema& old_schema,
        const schema& new_schema);
};

// Utility functions

// Convert schema change type to string
const char* schema_change_type_to_string(schema_change_type type);

// Parse schema change type from integer
schema_change_type parse_schema_change_type(int8_t value);

// Get schema version from schema metadata
utils::UUID extract_schema_version(const schema& s);

} // namespace cdc
