/*
 * Copyright (C) 2024-present ScyllaDB
 *
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.0 and Apache-2.0)
 */

#pragma once

#include <unordered_map>
#include <chrono>
#include <atomic>

#include <seastar/core/future.hh>
#include <seastar/core/sleep.hh>

#include "seastarx.hh"
#include "auth/tenant.hh"

using namespace seastar;
using namespace std::chrono_literals;

namespace service {

class tenant_io_controller {
public:
    struct tenant_io_context {
        auth::tenant_id tenant;

        // I/O quotas
        uint32_t read_iops_limit;
        uint32_t write_iops_limit;
        uint64_t read_bw_limit_bytes_per_sec;
        uint64_t write_bw_limit_bytes_per_sec;

        // Token bucket for rate limiting
        struct token_bucket {
            std::atomic<double> tokens{0};
            double rate;  // Tokens per second
            double capacity;  // Max tokens
            std::chrono::steady_clock::time_point last_update;
            seastar::spinlock lock;

            token_bucket(double r, double cap)
                : rate(r)
                , capacity(cap)
                , last_update(std::chrono::steady_clock::now())
            {
                tokens.store(cap, std::memory_order_relaxed);
            }

            bool try_consume(double amount) {
                std::lock_guard<seastar::spinlock> guard(lock);

                auto now = std::chrono::steady_clock::now();
                auto elapsed = std::chrono::duration_cast<
                    std::chrono::milliseconds>(
                        now - last_update).count() / 1000.0;

                // Refill tokens
                auto new_tokens = std::min(
                    tokens.load(std::memory_order_relaxed) + (rate * elapsed),
                    capacity);
                tokens.store(new_tokens, std::memory_order_relaxed);
                last_update = now;

                // Try to consume
                if (new_tokens >= amount) {
                    tokens.fetch_sub(amount, std::memory_order_relaxed);
                    return true;
                }
                return false;
            }
        };

        token_bucket read_iops_bucket;
        token_bucket write_iops_bucket;
        token_bucket read_bw_bucket;
        token_bucket write_bw_bucket;

        tenant_io_context(auth::tenant_id id,
                         uint32_t read_iops,
                         uint32_t write_iops,
                         uint64_t read_bw,
                         uint64_t write_bw)
            : tenant(id)
            , read_iops_limit(read_iops)
            , write_iops_limit(write_iops)
            , read_bw_limit_bytes_per_sec(read_bw)
            , write_bw_limit_bytes_per_sec(write_bw)
            , read_iops_bucket(static_cast<double>(read_iops), static_cast<double>(read_iops))
            , write_iops_bucket(static_cast<double>(write_iops), static_cast<double>(write_iops))
            , read_bw_bucket(static_cast<double>(read_bw), static_cast<double>(read_bw))
            , write_bw_bucket(static_cast<double>(write_bw), static_cast<double>(write_bw))
        {}
    };

private:
    std::unordered_map<auth::tenant_id, tenant_io_context> _contexts;

public:
    // Register tenant I/O context
    future<> register_tenant(
        auth::tenant_id id,
        uint32_t read_iops_limit,
        uint32_t write_iops_limit,
        uint64_t read_bw_limit_bytes_per_sec,
        uint64_t write_bw_limit_bytes_per_sec) {

        _contexts.emplace(std::piecewise_construct,
            std::forward_as_tuple(id),
            std::forward_as_tuple(id, read_iops_limit, write_iops_limit,
                                 read_bw_limit_bytes_per_sec, write_bw_limit_bytes_per_sec));
        co_return;
    }

    // Unregister tenant
    future<> unregister_tenant(auth::tenant_id id) {
        _contexts.erase(id);
        co_return;
    }

    // Throttle I/O read operation
    future<> throttle_read(
        auth::tenant_id id,
        uint64_t bytes) {

        auto it = _contexts.find(id);
        if (it == _contexts.end()) {
            // Unknown tenant, no throttling
            co_return;
        }

        auto& ctx = it->second;

        // Check IOPS limit
        while (!ctx.read_iops_bucket.try_consume(1.0)) {
            // Rate limited, wait
            co_await seastar::sleep(1ms);
        }

        // Check bandwidth limit
        while (!ctx.read_bw_bucket.try_consume(
            static_cast<double>(bytes))) {
            co_await seastar::sleep(1ms);
        }
    }

    // Throttle I/O write operation
    future<> throttle_write(
        auth::tenant_id id,
        uint64_t bytes) {

        auto it = _contexts.find(id);
        if (it == _contexts.end()) {
            // Unknown tenant, no throttling
            co_return;
        }

        auto& ctx = it->second;

        // Check IOPS limit
        while (!ctx.write_iops_bucket.try_consume(1.0)) {
            // Rate limited, wait
            co_await seastar::sleep(1ms);
        }

        // Check bandwidth limit
        while (!ctx.write_bw_bucket.try_consume(
            static_cast<double>(bytes))) {
            co_await seastar::sleep(1ms);
        }
    }

    // Update I/O limits for a tenant
    future<> update_limits(
        auth::tenant_id id,
        std::optional<uint32_t> read_iops_limit = std::nullopt,
        std::optional<uint32_t> write_iops_limit = std::nullopt,
        std::optional<uint64_t> read_bw_limit = std::nullopt,
        std::optional<uint64_t> write_bw_limit = std::nullopt) {

        auto it = _contexts.find(id);
        if (it == _contexts.end()) {
            co_return;
        }

        auto& ctx = it->second;

        if (read_iops_limit) {
            ctx.read_iops_limit = *read_iops_limit;
            ctx.read_iops_bucket.rate = static_cast<double>(*read_iops_limit);
            ctx.read_iops_bucket.capacity = static_cast<double>(*read_iops_limit);
        }

        if (write_iops_limit) {
            ctx.write_iops_limit = *write_iops_limit;
            ctx.write_iops_bucket.rate = static_cast<double>(*write_iops_limit);
            ctx.write_iops_bucket.capacity = static_cast<double>(*write_iops_limit);
        }

        if (read_bw_limit) {
            ctx.read_bw_limit_bytes_per_sec = *read_bw_limit;
            ctx.read_bw_bucket.rate = static_cast<double>(*read_bw_limit);
            ctx.read_bw_bucket.capacity = static_cast<double>(*read_bw_limit);
        }

        if (write_bw_limit) {
            ctx.write_bw_limit_bytes_per_sec = *write_bw_limit;
            ctx.write_bw_bucket.rate = static_cast<double>(*write_bw_limit);
            ctx.write_bw_bucket.capacity = static_cast<double>(*write_bw_limit);
        }

        co_return;
    }

    // Get I/O statistics
    struct io_stats {
        uint32_t read_iops_limit;
        uint32_t write_iops_limit;
        uint64_t read_bw_limit_bytes_per_sec;
        uint64_t write_bw_limit_bytes_per_sec;
        double read_iops_tokens_available;
        double write_iops_tokens_available;
        double read_bw_tokens_available;
        double write_bw_tokens_available;
    };

    io_stats get_stats(auth::tenant_id id) const {
        auto it = _contexts.find(id);
        if (it == _contexts.end()) {
            return io_stats{};
        }

        const auto& ctx = it->second;
        return io_stats{
            .read_iops_limit = ctx.read_iops_limit,
            .write_iops_limit = ctx.write_iops_limit,
            .read_bw_limit_bytes_per_sec = ctx.read_bw_limit_bytes_per_sec,
            .write_bw_limit_bytes_per_sec = ctx.write_bw_limit_bytes_per_sec,
            .read_iops_tokens_available = ctx.read_iops_bucket.tokens.load(std::memory_order_relaxed),
            .write_iops_tokens_available = ctx.write_iops_bucket.tokens.load(std::memory_order_relaxed),
            .read_bw_tokens_available = ctx.read_bw_bucket.tokens.load(std::memory_order_relaxed),
            .write_bw_tokens_available = ctx.write_bw_bucket.tokens.load(std::memory_order_relaxed),
        };
    }
};

} // namespace service
