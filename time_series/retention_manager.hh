/*
 * Copyright (C) 2024-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#pragma once

#include <seastar/core/future.hh>
#include <seastar/core/shared_ptr.hh>
#include <chrono>
#include <vector>
#include "schema/schema_fwd.hh"

using namespace seastar;

namespace replica {
    class database;
}

namespace sstables {
    class sstable;
}

namespace time_series {

struct rollup_retention {
    table_id rollup_table;
    std::chrono::hours retention;
};

struct retention_config {
    table_id table;
    std::chrono::hours raw_retention;
    std::vector<rollup_retention> rollup_retentions;
};

class retention_manager {
    replica::database& _db;
    std::vector<retention_config> _configs;

public:
    explicit retention_manager(replica::database& db) : _db(db) {}

    // Add retention configuration for a table
    void add_retention_config(const retention_config& config) {
        _configs.push_back(config);
    }

    // Remove retention configuration
    void remove_retention_config(table_id table) {
        _configs.erase(
            std::remove_if(_configs.begin(), _configs.end(),
                [table](const retention_config& config) {
                    return config.table == table;
                }),
            _configs.end()
        );
    }

    // Periodic cleanup (runs daily)
    future<> enforce_retention_policies();

private:
    future<> enforce_table_retention(const retention_config& config);

    future<> enforce_rollup_retention(
        const rollup_retention& rollup,
        std::chrono::system_clock::time_point now);

    std::vector<lw_shared_ptr<sstables::sstable>> find_expired_sstables(
        const replica::table& tbl,
        std::chrono::system_clock::time_point cutoff);

    std::chrono::system_clock::time_point timestamp_to_time_point(int64_t timestamp_micros) {
        return std::chrono::system_clock::time_point(
            std::chrono::microseconds(timestamp_micros));
    }
};

} // namespace time_series
