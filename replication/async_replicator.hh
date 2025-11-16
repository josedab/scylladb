/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#pragma once

#include <vector>
#include <memory>
#include <chrono>
#include <seastar/core/future.hh>
#include <seastar/core/sstring.hh>
#include "gms/inet_address.hh"
#include "utils/UUID.hh"

namespace cql3 {
class query_processor;
}

namespace service {
class storage_proxy;
}

namespace cdc {
class metadata;
}

namespace db {

class config;

namespace replication {

/**
 * Async cluster replicator - implements CDC-based cross-cluster replication.
 *
 * This component enables disaster recovery by continuously replicating data
 * changes from a primary cluster to one or more secondary (replica) clusters.
 * It uses CDC (Change Data Capture) to capture all changes and applies them
 * asynchronously to the target clusters.
 *
 * Key features:
 * - Asynchronous replication with configurable lag tolerance
 * - Conflict resolution using last-write-wins (LWW)
 * - Automatic failover support
 * - Replication lag monitoring
 */
class async_cluster_replicator {
public:
    struct config {
        bool enabled = false;
        int lag_tolerance_seconds = 300;  // 5 minutes

        static config from_db_config(const db::config&);
    };

    struct replication_target {
        sstring cluster_name;
        std::vector<gms::inet_address> contact_points;
        sstring username;
        sstring password;

        // Replication state
        std::chrono::system_clock::time_point last_replicated_time;
        size_t mutations_replicated = 0;
        bool is_healthy = true;

        bool operator==(const replication_target&) const noexcept = default;
    };

    struct replication_stats {
        size_t total_mutations_replicated = 0;
        size_t replication_errors = 0;
        std::chrono::milliseconds average_lag{0};
        std::chrono::system_clock::time_point last_successful_replication;
    };

    struct cdc_stream_state {
        sstring table_name;
        utils::UUID stream_id;
        std::chrono::system_clock::time_point last_processed_time;
        size_t entries_processed = 0;
    };

private:
    config _config;
    service::storage_proxy& _source_proxy;
    std::shared_ptr<cdc::metadata> _cdc_metadata;

    std::vector<replication_target> _targets;
    replication_stats _stats;

    // Per-table CDC stream state
    std::unordered_map<sstring, cdc_stream_state> _stream_states;

    future<> replicate_stream(const sstring& table_name, replication_target& target);
    future<> apply_to_target(replication_target& target, const std::vector<mutation>& mutations);

public:
    async_cluster_replicator(
        config cfg,
        service::storage_proxy& source_proxy,
        std::shared_ptr<cdc::metadata> cdc_metadata);

    /**
     * Add a replication target cluster.
     *
     * @param target The target cluster configuration
     * @return A future that completes when the target is added and validated
     */
    future<> add_target(replication_target target);

    /**
     * Remove a replication target cluster.
     *
     * @param cluster_name The name of the cluster to remove
     * @return A future that completes when the target is removed
     */
    future<> remove_target(const sstring& cluster_name);

    /**
     * Start continuous replication to all targets.
     *
     * This continuously polls CDC logs and replicates changes to all
     * configured target clusters.
     *
     * @return A future that completes when replication is stopped
     */
    future<> start_replication();

    /**
     * Stop replication.
     *
     * @return A future that completes when replication has stopped
     */
    future<> stop_replication();

    /**
     * Perform a single replication cycle.
     *
     * This reads CDC logs since the last replication and applies changes
     * to all target clusters.
     *
     * @return A future that completes when the cycle is finished
     */
    future<> replicate_changes();

    /**
     * Get replication statistics.
     *
     * @return Current replication stats
     */
    const replication_stats& get_stats() const {
        return _stats;
    }

    /**
     * Get the replication lag for a specific target.
     *
     * @param cluster_name The target cluster name
     * @return The current replication lag in milliseconds
     */
    future<std::chrono::milliseconds> get_replication_lag(const sstring& cluster_name);

    /**
     * Perform manual failover to a target cluster.
     *
     * This promotes a replica cluster to primary and redirects
     * application traffic.
     *
     * @param cluster_name The target cluster to fail over to
     * @return A future that completes when failover is complete
     */
    future<> failover_to_target(const sstring& cluster_name);

    /**
     * Health check for all replication targets.
     *
     * @return A future that completes when all targets have been checked
     */
    future<> check_target_health();

    /**
     * Load replication state from persistent storage.
     *
     * This restores the last replicated positions for all streams.
     *
     * @return A future that completes when state is loaded
     */
    future<> load_replication_state();

    /**
     * Save replication state to persistent storage.
     *
     * @return A future that completes when state is saved
     */
    future<> save_replication_state();

    bool is_enabled() const {
        return _config.enabled;
    }

    const std::vector<replication_target>& get_targets() const {
        return _targets;
    }
};

} // namespace replication
} // namespace db
