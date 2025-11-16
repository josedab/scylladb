/*
 * Copyright (C) 2024-present ScyllaDB
 *
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.0 and Apache-2.0)
 */

#pragma once

#include <unordered_map>
#include <atomic>

#include <seastar/core/future.hh>
#include <seastar/core/semaphore.hh>

#include "seastarx.hh"
#include "auth/tenant.hh"
#include "utils/log.hh"

using namespace seastar;

namespace replica {

enum class memory_category {
    memtable,
    cache,
    query,
    compaction,
    streaming,
};

class tenant_memory_controller {
public:
    struct tenant_memory_pool {
        auth::tenant_id tenant;

        // Quota
        uint64_t limit_bytes;

        // Current usage
        std::atomic<uint64_t> allocated_bytes{0};

        // Breakdown by category
        std::atomic<uint64_t> memtable_bytes{0};
        std::atomic<uint64_t> cache_bytes{0};
        std::atomic<uint64_t> query_bytes{0};
        std::atomic<uint64_t> compaction_bytes{0};
        std::atomic<uint64_t> streaming_bytes{0};

        // Semaphores for admission control
        semaphore read_semaphore;
        semaphore write_semaphore;

        tenant_memory_pool(auth::tenant_id id, uint64_t limit,
                          uint32_t max_read_concurrency, uint32_t max_write_concurrency)
            : tenant(id)
            , limit_bytes(limit)
            , read_semaphore(max_read_concurrency)
            , write_semaphore(max_write_concurrency)
        {}
    };

private:
    std::unordered_map<auth::tenant_id, tenant_memory_pool> _pools;
    logging::logger& _logger;

public:
    tenant_memory_controller()
        : _logger(logging::logger("tenant_memory_controller"))
    {}

    // Register a tenant memory pool
    future<> register_tenant(
        auth::tenant_id id,
        uint64_t limit_bytes,
        uint32_t max_read_concurrency = 100,
        uint32_t max_write_concurrency = 100) {

        _pools.emplace(std::piecewise_construct,
            std::forward_as_tuple(id),
            std::forward_as_tuple(id, limit_bytes, max_read_concurrency, max_write_concurrency));
        co_return;
    }

    // Unregister a tenant
    future<> unregister_tenant(auth::tenant_id id) {
        _pools.erase(id);
        co_return;
    }

    // Allocate memory for tenant
    bool try_allocate(
        auth::tenant_id id,
        uint64_t bytes,
        memory_category category) {

        auto it = _pools.find(id);
        if (it == _pools.end()) {
            _logger.warn("Attempt to allocate memory for unknown tenant: {}", id);
            return false;
        }

        auto& pool = it->second;

        // Check quota
        auto current = pool.allocated_bytes.load(std::memory_order_relaxed);
        if (current + bytes > pool.limit_bytes) {
            // Quota exceeded
            _logger.warn("Tenant {} exceeded memory quota: {} + {} > {}",
                     id, current, bytes, pool.limit_bytes);
            return false;
        }

        // Account allocation
        pool.allocated_bytes.fetch_add(bytes, std::memory_order_relaxed);

        // Update category-specific counter
        switch (category) {
        case memory_category::memtable:
            pool.memtable_bytes.fetch_add(bytes, std::memory_order_relaxed);
            break;
        case memory_category::cache:
            pool.cache_bytes.fetch_add(bytes, std::memory_order_relaxed);
            break;
        case memory_category::query:
            pool.query_bytes.fetch_add(bytes, std::memory_order_relaxed);
            break;
        case memory_category::compaction:
            pool.compaction_bytes.fetch_add(bytes, std::memory_order_relaxed);
            break;
        case memory_category::streaming:
            pool.streaming_bytes.fetch_add(bytes, std::memory_order_relaxed);
            break;
        }

        return true;
    }

    // Deallocate memory
    void deallocate(
        auth::tenant_id id,
        uint64_t bytes,
        memory_category category) {

        auto it = _pools.find(id);
        if (it == _pools.end()) {
            _logger.warn("Attempt to deallocate memory for unknown tenant: {}", id);
            return;
        }

        auto& pool = it->second;
        pool.allocated_bytes.fetch_sub(bytes, std::memory_order_relaxed);

        // Update category-specific counter
        switch (category) {
        case memory_category::memtable:
            pool.memtable_bytes.fetch_sub(bytes, std::memory_order_relaxed);
            break;
        case memory_category::cache:
            pool.cache_bytes.fetch_sub(bytes, std::memory_order_relaxed);
            break;
        case memory_category::query:
            pool.query_bytes.fetch_sub(bytes, std::memory_order_relaxed);
            break;
        case memory_category::compaction:
            pool.compaction_bytes.fetch_sub(bytes, std::memory_order_relaxed);
            break;
        case memory_category::streaming:
            pool.streaming_bytes.fetch_sub(bytes, std::memory_order_relaxed);
            break;
        }
    }

    // Obtain read permit with tenant quota check
    future<semaphore_units<>> obtain_read_permit(
        auth::tenant_id id,
        db::timeout_clock::time_point timeout) {

        auto it = _pools.find(id);
        if (it == _pools.end()) {
            return make_exception_future<semaphore_units<>>(
                std::runtime_error("Unknown tenant"));
        }

        auto& pool = it->second;

        // Acquire semaphore (limits concurrent reads)
        co_return co_await get_units(pool.read_semaphore, 1, timeout);
    }

    // Obtain write permit with tenant quota check
    future<semaphore_units<>> obtain_write_permit(
        auth::tenant_id id,
        db::timeout_clock::time_point timeout) {

        auto it = _pools.find(id);
        if (it == _pools.end()) {
            return make_exception_future<semaphore_units<>>(
                std::runtime_error("Unknown tenant"));
        }

        auto& pool = it->second;

        // Acquire semaphore (limits concurrent writes)
        co_return co_await get_units(pool.write_semaphore, 1, timeout);
    }

    // Get memory usage statistics
    struct memory_stats {
        uint64_t allocated_bytes;
        uint64_t limit_bytes;
        uint64_t memtable_bytes;
        uint64_t cache_bytes;
        uint64_t query_bytes;
        uint64_t compaction_bytes;
        uint64_t streaming_bytes;
    };

    memory_stats get_stats(auth::tenant_id id) const {
        auto it = _pools.find(id);
        if (it == _pools.end()) {
            return memory_stats{};
        }

        const auto& pool = it->second;
        return memory_stats{
            .allocated_bytes = pool.allocated_bytes.load(std::memory_order_relaxed),
            .limit_bytes = pool.limit_bytes,
            .memtable_bytes = pool.memtable_bytes.load(std::memory_order_relaxed),
            .cache_bytes = pool.cache_bytes.load(std::memory_order_relaxed),
            .query_bytes = pool.query_bytes.load(std::memory_order_relaxed),
            .compaction_bytes = pool.compaction_bytes.load(std::memory_order_relaxed),
            .streaming_bytes = pool.streaming_bytes.load(std::memory_order_relaxed),
        };
    }

    // Update memory limit for a tenant
    future<> update_limit(auth::tenant_id id, uint64_t new_limit_bytes) {
        auto it = _pools.find(id);
        if (it != _pools.end()) {
            it->second.limit_bytes = new_limit_bytes;
        }
        co_return;
    }
};

} // namespace replica
