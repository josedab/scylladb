/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#include "cdc/schema_evolution.hh"
#include "cql3/query_processor.hh"
#include "schema/schema.hh"
#include "log.hh"
#include <algorithm>

namespace cdc {

static logging::logger selog("cdc_schema_evolution");

schema_evolution_tracker::schema_evolution_tracker(
    cql3::query_processor& qp,
    bool enabled,
    bool include_version_in_log)
    : _qp(qp)
    , _enabled(enabled)
    , _include_version_in_log(include_version_in_log) {
    selog.info("CDC schema evolution tracker initialized (enabled: {}, version_in_log: {})",
               _enabled, _include_version_in_log);
}

future<schema_version_info> schema_evolution_tracker::track_schema_change(
    const schema& old_schema,
    const schema& new_schema) {

    if (!_enabled) {
        // Schema evolution disabled, return basic info
        co_return schema_version_info(
            new_schema.version(),
            api::new_timestamp());
    }

    try {
        // Detect changes between schemas
        auto changes = detect_changes(old_schema, new_schema);

        // Determine primary change type
        schema_change_type primary_change = schema_change_type::table_altered;
        if (!changes.empty()) {
            primary_change = changes[0].change_type;
        }

        // Create version info
        schema_version_info info(
            new_schema.version(),
            api::new_timestamp(),
            old_schema.version(),
            primary_change);

        // Store in cache and database
        _version_cache[info.version_id] = info;
        co_await store_schema_version_info(info);

        selog.info("Tracked schema change: {} -> {} ({} changes, type: {})",
                  old_schema.version(),
                  new_schema.version(),
                  changes.size(),
                  schema_change_type_to_string(primary_change));

        co_return info;

    } catch (const std::exception& e) {
        selog.error("Failed to track schema change: {}", e.what());
        throw;
    }
}

future<std::optional<schema_version_info>> schema_evolution_tracker::get_schema_version_info(
    const utils::UUID& version_id) {

    // Check cache first
    auto it = _version_cache.find(version_id);
    if (it != _version_cache.end()) {
        co_return it->second;
    }

    // Load from database
    auto info = co_await load_schema_version_info(version_id);
    if (info) {
        _version_cache[version_id] = *info;
    }

    co_return info;
}

std::vector<column_change_info> schema_evolution_tracker::detect_changes(
    const schema& old_schema,
    const schema& new_schema) {

    std::vector<column_change_info> changes;

    // Detect column additions
    auto additions = detect_column_additions(old_schema, new_schema);
    changes.insert(changes.end(), additions.begin(), additions.end());

    // Detect column removals
    auto removals = detect_column_removals(old_schema, new_schema);
    changes.insert(changes.end(), removals.begin(), removals.end());

    // Detect type changes
    auto type_changes = detect_type_changes(old_schema, new_schema);
    changes.insert(changes.end(), type_changes.begin(), type_changes.end());

    selog.debug("Detected {} schema changes between versions {} and {}",
               changes.size(), old_schema.version(), new_schema.version());

    return changes;
}

bool schema_evolution_tracker::is_backward_compatible(
    const schema& old_schema,
    const schema& new_schema) {

    auto changes = detect_changes(old_schema, new_schema);

    // Check for incompatible changes
    for (const auto& change : changes) {
        switch (change.change_type) {
            case schema_change_type::column_removed:
                // Column removal is backward incompatible
                selog.warn("Backward incompatible change: column {} removed",
                          change.column_name);
                return false;

            case schema_change_type::type_changed:
                // Type changes are generally backward incompatible
                selog.warn("Backward incompatible change: column {} type changed from {} to {}",
                          change.column_name,
                          change.old_type.value_or("unknown"),
                          change.new_type.value_or("unknown"));
                return false;

            case schema_change_type::column_added:
            case schema_change_type::column_renamed:
            case schema_change_type::table_altered:
                // These changes are generally backward compatible
                break;
        }
    }

    return true;
}

mutation schema_evolution_tracker::add_schema_version_to_cdc_mutation(
    mutation cdc_mutation,
    const utils::UUID& schema_version) {

    if (!_include_version_in_log) {
        return cdc_mutation;
    }

    // In a full implementation, this would add a schema_version column
    // to the CDC log mutation
    selog.trace("Adding schema version {} to CDC mutation", schema_version);

    // For now, return the mutation unmodified
    // Full implementation would add schema_version as a column
    return cdc_mutation;
}

utils::UUID schema_evolution_tracker::get_current_schema_version(const schema& s) const {
    return s.version();
}

future<> schema_evolution_tracker::store_schema_version_info(
    const schema_version_info& info) {

    // Store schema version information in a system table
    // This would be similar to system_schema.columns or system_schema.tables
    selog.debug("Storing schema version info for {}", info.version_id);

    // Placeholder: would actually write to a system table
    co_return;
}

future<std::optional<schema_version_info>> schema_evolution_tracker::load_schema_version_info(
    const utils::UUID& version_id) {

    // Load schema version information from system table
    selog.debug("Loading schema version info for {}", version_id);

    // Placeholder: would actually read from a system table
    co_return std::nullopt;
}

std::vector<column_change_info> schema_evolution_tracker::detect_column_additions(
    const schema& old_schema,
    const schema& new_schema) {

    std::vector<column_change_info> additions;

    // Check all columns in new schema
    for (const auto& new_col : new_schema.all_columns()) {
        bool found = false;
        for (const auto& old_col : old_schema.all_columns()) {
            if (new_col.name_as_text() == old_col.name_as_text()) {
                found = true;
                break;
            }
        }

        if (!found) {
            additions.emplace_back(
                new_col.name_as_text(),
                schema_change_type::column_added);
            selog.debug("Detected column addition: {}", new_col.name_as_text());
        }
    }

    return additions;
}

std::vector<column_change_info> schema_evolution_tracker::detect_column_removals(
    const schema& old_schema,
    const schema& new_schema) {

    std::vector<column_change_info> removals;

    // Check all columns in old schema
    for (const auto& old_col : old_schema.all_columns()) {
        bool found = false;
        for (const auto& new_col : new_schema.all_columns()) {
            if (old_col.name_as_text() == new_col.name_as_text()) {
                found = true;
                break;
            }
        }

        if (!found) {
            removals.emplace_back(
                old_col.name_as_text(),
                schema_change_type::column_removed);
            selog.debug("Detected column removal: {}", old_col.name_as_text());
        }
    }

    return removals;
}

std::vector<column_change_info> schema_evolution_tracker::detect_type_changes(
    const schema& old_schema,
    const schema& new_schema) {

    std::vector<column_change_info> type_changes;

    // Check columns that exist in both schemas
    for (const auto& old_col : old_schema.all_columns()) {
        for (const auto& new_col : new_schema.all_columns()) {
            if (old_col.name_as_text() == new_col.name_as_text()) {
                // Check if type changed
                if (old_col.type->name() != new_col.type->name()) {
                    type_changes.emplace_back(
                        old_col.name_as_text(),
                        old_col.type->name(),
                        new_col.type->name());
                    selog.debug("Detected type change: {} ({} -> {})",
                               old_col.name_as_text(),
                               old_col.type->name(),
                               new_col.type->name());
                }
                break;
            }
        }
    }

    return type_changes;
}

// Utility functions

const char* schema_change_type_to_string(schema_change_type type) {
    switch (type) {
        case schema_change_type::column_added:
            return "COLUMN_ADDED";
        case schema_change_type::column_removed:
            return "COLUMN_REMOVED";
        case schema_change_type::column_renamed:
            return "COLUMN_RENAMED";
        case schema_change_type::type_changed:
            return "TYPE_CHANGED";
        case schema_change_type::table_altered:
            return "TABLE_ALTERED";
        default:
            return "UNKNOWN";
    }
}

schema_change_type parse_schema_change_type(int8_t value) {
    switch (value) {
        case 0:
            return schema_change_type::column_added;
        case 1:
            return schema_change_type::column_removed;
        case 2:
            return schema_change_type::column_renamed;
        case 3:
            return schema_change_type::type_changed;
        case 4:
            return schema_change_type::table_altered;
        default:
            throw std::invalid_argument(
                format("Invalid schema change type: {}", value));
    }
}

utils::UUID extract_schema_version(const schema& s) {
    return s.version();
}

} // namespace cdc
