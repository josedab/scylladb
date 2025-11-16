/*
 * Copyright (C) 2024-present ScyllaDB
 *
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.0 and Apache-2.0)
 */

#pragma once

#include <chrono>
#include <vector>

#include <seastar/core/future.hh>
#include <seastar/core/sstring.hh>

#include "seastarx.hh"
#include "auth/tenant.hh"

using namespace seastar;

namespace service {

class tenant_metering_service {
public:
    struct usage_snapshot {
        auth::tenant_id tenant;
        std::chrono::system_clock::time_point timestamp;

        // Resource usage
        uint64_t cpu_time_ns;
        uint64_t memory_byte_seconds;  // Integral of memory over time
        uint64_t storage_byte_seconds;
        uint64_t read_operations;
        uint64_t write_operations;
        uint64_t bytes_read;
        uint64_t bytes_written;
    };

    // Pricing model
    struct pricing {
        double cpu_cost_per_core_hour = 0.05;           // $0.05 per core-hour
        double memory_cost_per_gb_hour = 0.01;          // $0.01 per GB-hour
        double storage_cost_per_gb_month = 0.10;        // $0.10 per GB-month
        double read_cost_per_million = 0.001;           // $0.001 per 1M reads
        double write_cost_per_million = 0.002;          // $0.002 per 1M writes
        double network_cost_per_gb = 0.01;              // $0.01 per GB
    };

    struct usage_report {
        auth::tenant_id tenant;
        std::chrono::system_clock::time_point period_start;
        std::chrono::system_clock::time_point period_end;

        std::vector<usage_snapshot> snapshots;
        double total_cost = 0.0;

        // Breakdown by resource
        double cpu_cost = 0.0;
        double memory_cost = 0.0;
        double storage_cost = 0.0;
        double operation_cost = 0.0;
        double network_cost = 0.0;
    };

private:
    pricing _pricing;

public:
    tenant_metering_service() = default;

    explicit tenant_metering_service(pricing p)
        : _pricing(std::move(p))
    {}

    // Set pricing model
    void set_pricing(pricing p) {
        _pricing = std::move(p);
    }

    const pricing& get_pricing() const {
        return _pricing;
    }

    // Calculate cost for usage snapshot
    double calculate_cost(const usage_snapshot& snapshot) const {
        double total_cost = 0.0;

        // CPU cost
        auto cpu_hours = snapshot.cpu_time_ns /
                        (3600.0 * 1e9);  // ns to hours
        auto cpu_cost = cpu_hours * _pricing.cpu_cost_per_core_hour;
        total_cost += cpu_cost;

        // Memory cost
        auto memory_gb_hours = snapshot.memory_byte_seconds /
                              (1024.0 * 1024.0 * 1024.0 * 3600.0);
        auto memory_cost = memory_gb_hours * _pricing.memory_cost_per_gb_hour;
        total_cost += memory_cost;

        // Storage cost (prorated to hourly)
        auto storage_gb_hours = snapshot.storage_byte_seconds /
                               (1024.0 * 1024.0 * 1024.0 * 3600.0);
        auto storage_gb_month = storage_gb_hours / 730.0;  // Avg hours/month
        auto storage_cost = storage_gb_month * _pricing.storage_cost_per_gb_month;
        total_cost += storage_cost;

        // Operation costs
        auto operation_cost = (snapshot.read_operations / 1e6) *
                     _pricing.read_cost_per_million;
        operation_cost += (snapshot.write_operations / 1e6) *
                     _pricing.write_cost_per_million;
        total_cost += operation_cost;

        // Network costs
        auto network_gb = (snapshot.bytes_read + snapshot.bytes_written) /
                         (1024.0 * 1024.0 * 1024.0);
        auto network_cost = network_gb * _pricing.network_cost_per_gb;
        total_cost += network_cost;

        return total_cost;
    }

    // Calculate detailed cost breakdown for usage snapshot
    struct cost_breakdown {
        double cpu_cost;
        double memory_cost;
        double storage_cost;
        double operation_cost;
        double network_cost;
        double total_cost;
    };

    cost_breakdown calculate_cost_breakdown(const usage_snapshot& snapshot) const {
        cost_breakdown breakdown{};

        // CPU cost
        auto cpu_hours = snapshot.cpu_time_ns / (3600.0 * 1e9);
        breakdown.cpu_cost = cpu_hours * _pricing.cpu_cost_per_core_hour;

        // Memory cost
        auto memory_gb_hours = snapshot.memory_byte_seconds /
                              (1024.0 * 1024.0 * 1024.0 * 3600.0);
        breakdown.memory_cost = memory_gb_hours * _pricing.memory_cost_per_gb_hour;

        // Storage cost
        auto storage_gb_hours = snapshot.storage_byte_seconds /
                               (1024.0 * 1024.0 * 1024.0 * 3600.0);
        auto storage_gb_month = storage_gb_hours / 730.0;
        breakdown.storage_cost = storage_gb_month * _pricing.storage_cost_per_gb_month;

        // Operation costs
        breakdown.operation_cost = (snapshot.read_operations / 1e6) *
                                  _pricing.read_cost_per_million;
        breakdown.operation_cost += (snapshot.write_operations / 1e6) *
                                   _pricing.write_cost_per_million;

        // Network costs
        auto network_gb = (snapshot.bytes_read + snapshot.bytes_written) /
                         (1024.0 * 1024.0 * 1024.0);
        breakdown.network_cost = network_gb * _pricing.network_cost_per_gb;

        // Total
        breakdown.total_cost = breakdown.cpu_cost + breakdown.memory_cost +
                              breakdown.storage_cost + breakdown.operation_cost +
                              breakdown.network_cost;

        return breakdown;
    }

    // Generate usage report
    // Note: In a real implementation, this would query system.tenant_usage_history
    future<usage_report> generate_report(
        auth::tenant_id id,
        std::chrono::system_clock::time_point start,
        std::chrono::system_clock::time_point end) {

        usage_report report{
            .tenant = id,
            .period_start = start,
            .period_end = end,
        };

        // In a real implementation, this would query the system table:
        // auto query = format(
        //     "SELECT * FROM system.tenant_usage_history "
        //     "WHERE tenant_id = ? AND bucket_time >= ? AND bucket_time < ?");
        //
        // auto results = co_await execute_internal(query, {id, start, end});
        //
        // for (auto& row : results) {
        //     usage_snapshot snapshot = parse_row(row);
        //     auto breakdown = calculate_cost_breakdown(snapshot);
        //
        //     report.snapshots.push_back(snapshot);
        //     report.total_cost += breakdown.total_cost;
        //     report.cpu_cost += breakdown.cpu_cost;
        //     report.memory_cost += breakdown.memory_cost;
        //     report.storage_cost += breakdown.storage_cost;
        //     report.operation_cost += breakdown.operation_cost;
        //     report.network_cost += breakdown.network_cost;
        // }

        co_return report;
    }

    // Create usage snapshot from current state
    usage_snapshot create_snapshot(
        auth::tenant_id tenant_id,
        uint64_t cpu_time_ns,
        uint64_t memory_byte_seconds,
        uint64_t storage_byte_seconds,
        uint64_t read_operations,
        uint64_t write_operations,
        uint64_t bytes_read,
        uint64_t bytes_written) {

        return usage_snapshot{
            .tenant = tenant_id,
            .timestamp = std::chrono::system_clock::now(),
            .cpu_time_ns = cpu_time_ns,
            .memory_byte_seconds = memory_byte_seconds,
            .storage_byte_seconds = storage_byte_seconds,
            .read_operations = read_operations,
            .write_operations = write_operations,
            .bytes_read = bytes_read,
            .bytes_written = bytes_written,
        };
    }

    // Store usage snapshot (would write to system.tenant_usage_history)
    future<> store_snapshot(const usage_snapshot& snapshot) {
        // In a real implementation, this would insert into system table:
        // auto query = format(
        //     "INSERT INTO system.tenant_usage_history "
        //     "(tenant_id, bucket_time, total_reads, total_writes, "
        //     " bytes_read, bytes_written, peak_memory_bytes, peak_storage_bytes) "
        //     "VALUES (?, ?, ?, ?, ?, ?, ?, ?)");
        //
        // co_await execute_internal(query, {...});

        co_return;
    }
};

} // namespace service
