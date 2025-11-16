/*
 * Copyright (C) 2024-present ScyllaDB
 *
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.0 and Apache-2.0)
 */

#pragma once

#include <unordered_map>
#include <vector>
#include <deque>

#include <seastar/core/future.hh>

#include "seastarx.hh"
#include "auth/tenant.hh"

using namespace seastar;

namespace compaction {

// Forward declaration
class compaction_task_executor;

class tenant_compaction_manager {
public:
    struct tenant_compaction_queue {
        auth::tenant_id tenant;

        // Separate queue per tenant
        std::deque<compaction_task_executor*> pending_tasks;

        // Resource allocation
        uint32_t max_concurrent_compactions = 2;
        uint32_t active_compactions = 0;

        // Priority (higher value = higher priority)
        uint8_t priority = 5;

        tenant_compaction_queue(auth::tenant_id id, uint8_t prio = 5, uint32_t max_concurrent = 2)
            : tenant(id), max_concurrent_compactions(max_concurrent), priority(prio)
        {}
    };

private:
    std::unordered_map<auth::tenant_id, tenant_compaction_queue> _queues;

public:
    // Register tenant compaction queue
    future<> register_tenant(
        auth::tenant_id id,
        uint8_t priority = 5,
        uint32_t max_concurrent_compactions = 2) {

        _queues.emplace(std::piecewise_construct,
            std::forward_as_tuple(id),
            std::forward_as_tuple(id, priority, max_concurrent_compactions));
        co_return;
    }

    // Unregister tenant
    future<> unregister_tenant(auth::tenant_id id) {
        _queues.erase(id);
        co_return;
    }

    // Schedule compaction for tenant
    future<> schedule_compaction(
        auth::tenant_id id,
        compaction_task_executor* task) {

        auto it = _queues.find(id);
        if (it == _queues.end()) {
            // Unknown tenant, create default queue
            co_await register_tenant(id);
            it = _queues.find(id);
        }

        auto& queue = it->second;
        queue.pending_tasks.push_back(task);

        // Try to start task if capacity available
        co_await try_start_next_task(id);
    }

    // Check if tenant can schedule more compactions
    bool can_schedule(auth::tenant_id id) const {
        auto it = _queues.find(id);
        if (it == _queues.end()) {
            return false;
        }

        const auto& queue = it->second;
        return queue.active_compactions < queue.max_concurrent_compactions;
    }

    // Get queue statistics
    struct queue_stats {
        uint32_t pending_tasks;
        uint32_t active_compactions;
        uint32_t max_concurrent_compactions;
        uint8_t priority;
    };

    queue_stats get_stats(auth::tenant_id id) const {
        auto it = _queues.find(id);
        if (it == _queues.end()) {
            return queue_stats{};
        }

        const auto& queue = it->second;
        return queue_stats{
            .pending_tasks = static_cast<uint32_t>(queue.pending_tasks.size()),
            .active_compactions = queue.active_compactions,
            .max_concurrent_compactions = queue.max_concurrent_compactions,
            .priority = queue.priority,
        };
    }

    // Update tenant priority
    future<> update_priority(auth::tenant_id id, uint8_t new_priority) {
        auto it = _queues.find(id);
        if (it != _queues.end()) {
            it->second.priority = new_priority;
        }
        co_return;
    }

    // Update max concurrent compactions
    future<> update_max_concurrent(auth::tenant_id id, uint32_t max_concurrent) {
        auto it = _queues.find(id);
        if (it != _queues.end()) {
            it->second.max_concurrent_compactions = max_concurrent;
        }
        co_return;
    }

private:
    // Try to start next task for a tenant
    future<> try_start_next_task(auth::tenant_id id) {
        auto it = _queues.find(id);
        if (it == _queues.end()) {
            co_return;
        }

        auto& queue = it->second;

        if (queue.active_compactions >= queue.max_concurrent_compactions) {
            co_return;  // At capacity
        }

        if (queue.pending_tasks.empty()) {
            co_return;  // Nothing to do
        }

        // Select next task (FIFO for now)
        auto task = queue.pending_tasks.front();
        queue.pending_tasks.pop_front();

        queue.active_compactions++;

        // Note: Actual task execution would be done here
        // For now, we just track the state
        // In a real implementation, this would call task->perform()
        // and handle completion to decrement active_compactions

        // Placeholder for task execution - would need actual integration
        // co_await task->perform().finally([&queue] {
        //     queue.active_compactions--;
        // });

        co_return;
    }

public:
    // Fair scheduling across tenants (priority-based round-robin)
    future<> schedule_next_compaction() {
        // Collect candidates
        std::vector<auth::tenant_id> candidates;
        for (auto& [id, queue] : _queues) {
            if (!queue.pending_tasks.empty() &&
                queue.active_compactions < queue.max_concurrent_compactions) {
                candidates.push_back(id);
            }
        }

        if (candidates.empty()) {
            co_return;
        }

        // Sort by priority (highest first)
        std::sort(candidates.begin(), candidates.end(),
            [this](const auth::tenant_id& a, const auth::tenant_id& b) {
                return _queues.at(a).priority > _queues.at(b).priority;
            });

        // Start task for highest priority tenant
        co_await try_start_next_task(candidates[0]);
    }

    // Mark task as completed (to be called when task finishes)
    future<> mark_task_completed(auth::tenant_id id) {
        auto it = _queues.find(id);
        if (it != _queues.end()) {
            if (it->second.active_compactions > 0) {
                it->second.active_compactions--;
            }

            // Try to start next task
            co_await try_start_next_task(id);
        }
    }

    // Get all tenants with pending work
    std::vector<auth::tenant_id> get_active_tenants() const {
        std::vector<auth::tenant_id> result;
        for (const auto& [id, queue] : _queues) {
            if (!queue.pending_tasks.empty() || queue.active_compactions > 0) {
                result.push_back(id);
            }
        }
        return result;
    }
};

} // namespace compaction
