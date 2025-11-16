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
#include <unordered_map>
#include "schema/schema_fwd.hh"
#include "db/system_keyspace.hh"

using namespace seastar;

namespace replica {
    class database;
}

namespace time_series {

enum class aggregation_type {
    min,
    max,
    avg,
    sum,
    count
};

struct aggregates {
    double min = std::numeric_limits<double>::max();
    double max = std::numeric_limits<double>::lowest();
    double sum = 0.0;
    uint64_t count = 0;

    void update(double value) {
        min = std::min(min, value);
        max = std::max(max, value);
        sum += value;
        count++;
    }

    double avg() const {
        return count > 0 ? sum / count : 0.0;
    }
};

struct rollup_config {
    table_id base_table;
    table_id rollup_table;
    std::chrono::seconds interval;
    std::vector<aggregation_type> aggregations;
    sstring timestamp_column;
    sstring value_column;
};

class rollup_task {
public:
    table_id base_table;
    table_id rollup_table;
    std::chrono::seconds interval;
    std::vector<aggregation_type> aggregations;
    std::chrono::system_clock::time_point last_processed;
    sstring timestamp_column;
    sstring value_column;

    rollup_task(const rollup_config& config)
        : base_table(config.base_table)
        , rollup_table(config.rollup_table)
        , interval(config.interval)
        , aggregations(config.aggregations)
        , last_processed(std::chrono::system_clock::now() - interval * 2)
        , timestamp_column(config.timestamp_column)
        , value_column(config.value_column)
    {}
};

class downsampling_engine {
    replica::database& _db;
    std::vector<rollup_task> _tasks;

public:
    explicit downsampling_engine(replica::database& db) : _db(db) {}

    // Add a new rollup task
    void add_rollup_task(const rollup_config& config) {
        _tasks.emplace_back(config);
    }

    // Remove a rollup task
    void remove_rollup_task(table_id base_table) {
        _tasks.erase(
            std::remove_if(_tasks.begin(), _tasks.end(),
                [base_table](const rollup_task& task) {
                    return task.base_table == base_table;
                }),
            _tasks.end()
        );
    }

    // Periodic rollup processing
    future<> process_pending_rollups();

private:
    future<> process_rollup_task(rollup_task& task);

    future<> process_interval(
        rollup_task& task,
        std::chrono::system_clock::time_point start,
        std::chrono::system_clock::time_point end);
};

} // namespace time_series
