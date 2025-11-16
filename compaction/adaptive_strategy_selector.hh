/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#pragma once

#include "workload_characterizer.hh"
#include "compaction_strategy_type.hh"
#include "compaction_group_view.hh"

namespace compaction {

class adaptive_strategy_selector {
public:
    struct strategy_cost {
        double io_cost = 0.0;           // Total I/O (read + write amp)
        double space_cost = 0.0;        // Storage overhead
        double latency_cost = 0.0;      // Impact on P99 latency
        double transition_cost = 0.0;   // Cost to switch from current

        double total_cost() const {
            return io_cost + space_cost + latency_cost + transition_cost;
        }
    };

private:
    workload_characterizer& _workload;

    // Cost estimation methods
    strategy_cost calculate_strategy_cost(
        const compaction_group_view& table_s,
        compaction_strategy_type type,
        workload_type workload) const;

    strategy_cost calculate_adaptive_strategy_cost(
        const compaction_group_view& table_s,
        workload_type workload,
        workload_pattern pattern) const;

    // I/O estimation for each strategy
    double estimate_stcs_io(
        const compaction_group_view& table_s,
        workload_type workload) const;

    double estimate_lcs_io(
        const compaction_group_view& table_s,
        workload_type workload) const;

    double estimate_twcs_io(
        const compaction_group_view& table_s,
        workload_type workload) const;

    bool has_ttl(const compaction_group_view& table_s) const;

public:
    explicit adaptive_strategy_selector(workload_characterizer& workload)
        : _workload(workload) {}

    // Select best strategy for current workload
    compaction_strategy_type select_strategy(const compaction_group_view& table_s) const;
};

} // namespace compaction
