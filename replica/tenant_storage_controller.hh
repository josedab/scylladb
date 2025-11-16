/*
 * Copyright (C) 2024-present ScyllaDB
 *
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.0 and Apache-2.0)
 */

#pragma once

#include <unordered_map>
#include <atomic>

#include <seastar/core/future.hh>
#include <seastar/core/sstring.hh>

#include "seastarx.hh"
#include "auth/tenant.hh"
#include "utils/log.hh"

using namespace seastar;

namespace replica {

class tenant_storage_controller {
public:
    struct tenant_storage {
        auth::tenant_id tenant;
        uint64_t quota_bytes;
        std::atomic<uint64_t> used_bytes{0};

        // Per-keyspace usage
        std::unordered_map<sstring, uint64_t> keyspace_usage;

        tenant_storage(auth::tenant_id id, uint64_t quota)
            : tenant(id), quota_bytes(quota)
        {}
    };

private:
    std::unordered_map<auth::tenant_id, tenant_storage> _storage;
    logging::logger& _logger;

public:
    tenant_storage_controller()
        : _logger(logging::logger("tenant_storage_controller"))
    {}

    // Register tenant storage quota
    future<> register_tenant(auth::tenant_id id, uint64_t quota_bytes) {
        _storage.emplace(std::piecewise_construct,
            std::forward_as_tuple(id),
            std::forward_as_tuple(id, quota_bytes));
        co_return;
    }

    // Unregister tenant
    future<> unregister_tenant(auth::tenant_id id) {
        _storage.erase(id);
        co_return;
    }

    // Check if write allowed
    bool can_write(
        auth::tenant_id id,
        uint64_t bytes) {

        auto it = _storage.find(id);
        if (it == _storage.end()) {
            _logger.warn("Unknown tenant for storage check: {}", id);
            return false;
        }

        auto& ts = it->second;
        return ts.used_bytes.load(std::memory_order_relaxed) + bytes <= ts.quota_bytes;
    }

    // Account for storage allocation
    future<> account_allocation(
        auth::tenant_id id,
        uint64_t bytes,
        const sstring& keyspace_name) {

        auto it = _storage.find(id);
        if (it == _storage.end()) {
            return make_exception_future<>(
                std::runtime_error(format("Unknown tenant: {}", id)));
        }

        auto& ts = it->second;

        // Check quota
        if (!can_write(id, bytes)) {
            return make_exception_future<>(
                std::runtime_error(
                    format("Tenant {} storage quota exceeded: {} + {} > {}",
                           id, ts.used_bytes.load(std::memory_order_relaxed),
                           bytes, ts.quota_bytes)));
        }

        // Update total usage
        ts.used_bytes.fetch_add(bytes, std::memory_order_relaxed);

        // Update per-keyspace usage
        ts.keyspace_usage[keyspace_name] += bytes;

        co_return;
    }

    // Account for storage deallocation
    future<> account_deallocation(
        auth::tenant_id id,
        uint64_t bytes,
        const sstring& keyspace_name) {

        auto it = _storage.find(id);
        if (it != _storage.end()) {
            auto& ts = it->second;
            ts.used_bytes.fetch_sub(bytes, std::memory_order_relaxed);

            // Update per-keyspace usage
            if (ts.keyspace_usage[keyspace_name] >= bytes) {
                ts.keyspace_usage[keyspace_name] -= bytes;
            } else {
                ts.keyspace_usage[keyspace_name] = 0;
            }
        }

        co_return;
    }

    // Get storage usage statistics
    struct storage_stats {
        uint64_t used_bytes;
        uint64_t quota_bytes;
        std::unordered_map<sstring, uint64_t> keyspace_usage;
    };

    storage_stats get_stats(auth::tenant_id id) const {
        auto it = _storage.find(id);
        if (it == _storage.end()) {
            return storage_stats{};
        }

        const auto& ts = it->second;
        return storage_stats{
            .used_bytes = ts.used_bytes.load(std::memory_order_relaxed),
            .quota_bytes = ts.quota_bytes,
            .keyspace_usage = ts.keyspace_usage,
        };
    }

    // Update storage quota for a tenant
    future<> update_quota(auth::tenant_id id, uint64_t new_quota_bytes) {
        auto it = _storage.find(id);
        if (it != _storage.end()) {
            it->second.quota_bytes = new_quota_bytes;
        }
        co_return;
    }

    // Get current usage for a tenant
    uint64_t get_usage(auth::tenant_id id) const {
        auto it = _storage.find(id);
        if (it == _storage.end()) {
            return 0;
        }
        return it->second.used_bytes.load(std::memory_order_relaxed);
    }

    // Get current quota for a tenant
    uint64_t get_quota(auth::tenant_id id) const {
        auto it = _storage.find(id);
        if (it == _storage.end()) {
            return 0;
        }
        return it->second.quota_bytes;
    }
};

} // namespace replica
