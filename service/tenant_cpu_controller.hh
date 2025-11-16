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
#include <seastar/core/scheduling.hh>
#include <seastar/core/with_scheduling_group.hh>

#include "seastarx.hh"
#include "auth/tenant.hh"

using namespace seastar;

namespace service {

class tenant_cpu_controller {
public:
    struct tenant_scheduling_context {
        auth::tenant_id tenant;
        scheduling_group sg;
        uint32_t shares;

        // Statistics
        std::atomic<uint64_t> cpu_time_ns{0};
        std::atomic<uint64_t> operations{0};
    };

private:
    std::unordered_map<auth::tenant_id, tenant_scheduling_context> _contexts;

public:
    // Create scheduling group for tenant
    future<> register_tenant(
        auth::tenant_id id,
        uint32_t shares) {

        auto sg = co_await seastar::create_scheduling_group(
            format("tenant_{}", id.id),
            static_cast<float>(shares));

        _contexts[id] = tenant_scheduling_context{
            .tenant = id,
            .sg = sg,
            .shares = shares,
        };
    }

    // Unregister tenant and destroy scheduling group
    future<> unregister_tenant(auth::tenant_id id) {
        auto it = _contexts.find(id);
        if (it != _contexts.end()) {
            co_await it->second.sg.destroy();
            _contexts.erase(it);
        }
    }

    // Get tenant scheduling group
    std::optional<scheduling_group> get_scheduling_group(auth::tenant_id id) const {
        auto it = _contexts.find(id);
        if (it == _contexts.end()) {
            return std::nullopt;
        }
        return it->second.sg;
    }

    // Execute operation in tenant's scheduling group
    template<typename Func>
    auto with_tenant_scheduling(auth::tenant_id id, Func&& func) {
        auto it = _contexts.find(id);
        if (it == _contexts.end()) {
            return make_exception_future<typename futurize<std::invoke_result_t<Func>>::value_type>(
                std::runtime_error(format("Unknown tenant: {}", id.id)));
        }

        auto& ctx = it->second;

        // Switch to tenant's scheduling group
        return seastar::with_scheduling_group(ctx.sg, [&ctx, func = std::move(func)] () mutable {
            // Track CPU time
            auto start = std::chrono::steady_clock::now();

            // Execute the function and handle both future and non-future return types
            return futurize_invoke(std::move(func)).then([&ctx, start] (auto result) {
                auto elapsed = std::chrono::steady_clock::now() - start;
                ctx.cpu_time_ns.fetch_add(
                    std::chrono::duration_cast<std::chrono::nanoseconds>(
                        elapsed).count(),
                    std::memory_order_relaxed);
                ctx.operations.fetch_add(1, std::memory_order_relaxed);

                return result;
            });
        });
    }

    // Update shares dynamically
    future<> update_shares(auth::tenant_id id, uint32_t new_shares) {
        auto it = _contexts.find(id);
        if (it == _contexts.end()) {
            co_return;
        }

        it->second.shares = new_shares;
        // Note: Seastar scheduling_group doesn't expose set_shares() in all versions
        // This would need to be implemented or handled via destroy/recreate
        // For now, we just update the local record
    }

    // Get CPU statistics for tenant
    struct cpu_stats {
        uint64_t cpu_time_ns;
        uint64_t operations;
    };

    cpu_stats get_stats(auth::tenant_id id) const {
        auto it = _contexts.find(id);
        if (it == _contexts.end()) {
            return cpu_stats{0, 0};
        }

        const auto& ctx = it->second;
        return cpu_stats{
            .cpu_time_ns = ctx.cpu_time_ns.load(std::memory_order_relaxed),
            .operations = ctx.operations.load(std::memory_order_relaxed),
        };
    }

    // List all registered tenants
    std::vector<auth::tenant_id> all_tenants() const {
        std::vector<auth::tenant_id> result;
        result.reserve(_contexts.size());
        for (const auto& [id, _] : _contexts) {
            result.push_back(id);
        }
        return result;
    }
};

} // namespace service
