/*
 * Copyright (C) 2024-present ScyllaDB
 *
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.0 and Apache-2.0)
 */

#pragma once

#include <unordered_map>
#include <vector>
#include <chrono>
#include <atomic>

#include <seastar/core/sstring.hh>
#include <seastar/core/future.hh>
#include <seastar/core/shared_ptr.hh>

#include "seastarx.hh"
#include "utils/UUID.hh"

using namespace seastar;

namespace auth {

struct tenant_id {
    utils::UUID id;

    bool operator==(const tenant_id& other) const {
        return id == other.id;
    }

    bool operator!=(const tenant_id& other) const {
        return !(*this == other);
    }
};

struct tenant_tier {
    sstring name;  // e.g., "free", "standard", "premium", "enterprise"

    // Resource quotas
    struct quotas {
        // CPU (shares, not hard limit to allow bursting)
        uint32_t cpu_shares = 100;

        // Memory (hard limit)
        uint64_t memory_bytes = 1024 * 1024 * 1024;  // 1GB default

        // Storage (hard limit)
        uint64_t storage_bytes = 10ULL * 1024 * 1024 * 1024;  // 10GB

        // I/O limits
        uint32_t read_iops = 1000;
        uint32_t write_iops = 1000;
        uint64_t read_bandwidth_bytes_per_sec = 10 * 1024 * 1024;  // 10MB/s
        uint64_t write_bandwidth_bytes_per_sec = 10 * 1024 * 1024;

        // Connection limits
        uint32_t max_connections = 100;

        // Query limits
        uint32_t max_concurrent_queries = 50;
        std::chrono::milliseconds query_timeout{30000};  // 30s
    } quotas;

    // Priority (higher = more resources during contention)
    uint8_t priority = 5;  // 1-10 scale
};

class tenant {
public:
    // Current resource usage
    struct usage {
        std::atomic<uint64_t> memory_bytes{0};
        std::atomic<uint64_t> storage_bytes{0};
        std::atomic<uint64_t> total_reads{0};
        std::atomic<uint64_t> total_writes{0};
        std::atomic<uint32_t> active_connections{0};
    };

private:
    tenant_id _id;
    sstring _name;
    tenant_tier _tier;
    usage _usage;

public:
    tenant(tenant_id id, sstring name, tenant_tier tier)
        : _id(id), _name(std::move(name)), _tier(std::move(tier)) {}

    tenant_id id() const { return _id; }
    const sstring& name() const { return _name; }
    const tenant_tier& tier() const { return _tier; }
    const usage& current_usage() const { return _usage; }

    // Check if operation allowed under quota
    bool can_allocate_memory(uint64_t bytes) const {
        return _usage.memory_bytes.load(std::memory_order_relaxed) + bytes <=
               _tier.quotas.memory_bytes;
    }

    bool can_allocate_storage(uint64_t bytes) const {
        return _usage.storage_bytes.load(std::memory_order_relaxed) + bytes <=
               _tier.quotas.storage_bytes;
    }

    bool can_accept_connection() const {
        return _usage.active_connections.load(std::memory_order_relaxed) <
               _tier.quotas.max_connections;
    }

    // Update usage
    void account_memory(int64_t delta) {
        _usage.memory_bytes.fetch_add(delta, std::memory_order_relaxed);
    }

    void account_storage(int64_t delta) {
        _usage.storage_bytes.fetch_add(delta, std::memory_order_relaxed);
    }

    void account_read() {
        _usage.total_reads.fetch_add(1, std::memory_order_relaxed);
    }

    void account_write() {
        _usage.total_writes.fetch_add(1, std::memory_order_relaxed);
    }

    void account_connection(int32_t delta) {
        if (delta > 0) {
            _usage.active_connections.fetch_add(delta, std::memory_order_relaxed);
        } else {
            _usage.active_connections.fetch_sub(-delta, std::memory_order_relaxed);
        }
    }

    // Update tier (for tier upgrades/downgrades)
    void update_tier(tenant_tier new_tier) {
        _tier = std::move(new_tier);
    }
};

class tenant_registry {
    std::unordered_map<tenant_id, lw_shared_ptr<tenant>> _tenants;

public:
    // Register new tenant
    future<> register_tenant(
        tenant_id id,
        sstring name,
        tenant_tier tier) {

        _tenants[id] = make_lw_shared<tenant>(id, std::move(name), std::move(tier));
        co_return;
    }

    // Unregister tenant
    future<> unregister_tenant(tenant_id id) {
        _tenants.erase(id);
        co_return;
    }

    // Look up tenant
    lw_shared_ptr<tenant> get_tenant(tenant_id id) const {
        auto it = _tenants.find(id);
        if (it == _tenants.end()) {
            return nullptr;
        }
        return it->second;
    }

    // Check if tenant exists
    bool has_tenant(tenant_id id) const {
        return _tenants.find(id) != _tenants.end();
    }

    // List all tenants
    std::vector<lw_shared_ptr<tenant>> all_tenants() const {
        std::vector<lw_shared_ptr<tenant>> result;
        result.reserve(_tenants.size());
        for (const auto& [id, t] : _tenants) {
            result.push_back(t);
        }
        return result;
    }

    // Update tenant tier
    future<> update_tenant_tier(tenant_id id, tenant_tier new_tier) {
        auto it = _tenants.find(id);
        if (it != _tenants.end()) {
            it->second->update_tier(std::move(new_tier));
        }
        co_return;
    }
};

} // namespace auth

// Hash function for tenant_id
namespace std {
template <>
struct hash<auth::tenant_id> {
    size_t operator()(const auth::tenant_id& tid) const {
        return std::hash<utils::UUID>()(tid.id);
    }
};
} // namespace std

// Formatter for tenant_id
template <>
struct fmt::formatter<auth::tenant_id> : fmt::formatter<string_view> {
    template <typename FormatContext>
    auto format(const auth::tenant_id& tid, FormatContext& ctx) const {
        return fmt::format_to(ctx.out(), "{}", tid.id);
    }
};
