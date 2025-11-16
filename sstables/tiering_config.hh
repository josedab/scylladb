/*
 * Copyright (C) 2025-present ScyllaDB
 *
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#pragma once

#include <seastar/core/sstring.hh>
#include <chrono>
#include <optional>

namespace sstables {

/**
 * Cloud provider enumeration
 */
enum class cloud_provider {
    s3,
    gcs,
    azure,
};

/**
 * S3-specific configuration
 */
struct s3_tiering_config {
    sstring region = "us-east-1";
    sstring bucket;
    sstring access_key;
    sstring secret_key;
    sstring endpoint;  // Optional for S3-compatible services
    sstring storage_class = "GLACIER_IR";  // STANDARD, IA, GLACIER_IR, etc.
    uint32_t max_concurrent_requests = 100;
    uint32_t timeout_ms = 30000;
    bool use_https = true;

    bool is_valid() const {
        return !bucket.empty();
    }
};

/**
 * GCS-specific configuration
 */
struct gcs_tiering_config {
    sstring project_id;
    sstring bucket;
    sstring service_account_key;  // Path to JSON key file
    sstring storage_class = "ARCHIVE";  // STANDARD, NEARLINE, COLDLINE, ARCHIVE
    uint32_t max_concurrent_requests = 100;
    uint32_t timeout_ms = 30000;

    bool is_valid() const {
        return !project_id.empty() && !bucket.empty();
    }
};

/**
 * Azure-specific configuration
 */
struct azure_tiering_config {
    sstring account_name;
    sstring account_key;
    sstring container_name;
    sstring access_tier = "Archive";  // Hot, Cool, Archive
    sstring endpoint_suffix = "core.windows.net";
    uint32_t max_concurrent_requests = 100;
    uint32_t timeout_ms = 30000;
    bool use_https = true;

    bool is_valid() const {
        return !account_name.empty() && !container_name.empty();
    }
};

/**
 * Cloud storage configuration
 */
struct cloud_storage_config {
    cloud_provider provider = cloud_provider::s3;
    std::optional<s3_tiering_config> s3;
    std::optional<gcs_tiering_config> gcs;
    std::optional<azure_tiering_config> azure;

    bool is_valid() const {
        switch (provider) {
            case cloud_provider::s3:
                return s3.has_value() && s3->is_valid();
            case cloud_provider::gcs:
                return gcs.has_value() && gcs->is_valid();
            case cloud_provider::azure:
                return azure.has_value() && azure->is_valid();
        }
        return false;
    }
};

/**
 * Time-based policy configuration
 */
struct time_based_policy_config {
    bool enabled = true;
    uint32_t age_threshold_days = 30;

    std::chrono::hours age_threshold() const {
        return std::chrono::hours(age_threshold_days * 24);
    }
};

/**
 * Access frequency-based policy configuration
 */
struct access_frequency_policy_config {
    bool enabled = false;
    double reads_per_day_threshold = 0.1;
};

/**
 * Size-based policy configuration
 */
struct size_based_policy_config {
    bool enabled = false;
    uint64_t min_size_mb = 1024;  // 1GB default
};

/**
 * Tiering policy configuration
 */
struct tiering_policy_config {
    time_based_policy_config time_based;
    access_frequency_policy_config access_frequency;
    size_based_policy_config size_based;
    bool combine_with_and = true;  // If true, all enabled policies must agree

    bool has_any_enabled() const {
        return time_based.enabled ||
               access_frequency.enabled ||
               size_based.enabled;
    }
};

/**
 * Migration settings configuration
 */
struct migration_config {
    uint32_t max_concurrent = 2;
    uint32_t max_bandwidth_mb_s = 100;
    sstring schedule = "0 2 * * *";  // Cron-style schedule
    bool auto_migration_enabled = true;

    uint64_t max_bandwidth_bytes_per_sec() const {
        return static_cast<uint64_t>(max_bandwidth_mb_s) * 1024 * 1024;
    }
};

/**
 * Cold tier cache configuration
 */
struct cache_config {
    bool enabled = true;
    uint32_t size_mb = 10240;  // 10GB default
    uint32_t ttl_seconds = 3600;  // 1 hour default

    uint64_t size_bytes() const {
        return static_cast<uint64_t>(size_mb) * 1024 * 1024;
    }

    std::chrono::seconds ttl() const {
        return std::chrono::seconds(ttl_seconds);
    }
};

/**
 * Complete tiered storage configuration
 */
struct tiered_storage_config {
    bool enabled = false;
    cloud_storage_config cloud;
    tiering_policy_config policy;
    migration_config migration;
    cache_config cache;

    bool is_valid() const {
        if (!enabled) {
            return true;  // Valid to be disabled
        }

        return cloud.is_valid() && policy.has_any_enabled();
    }

    sstring validation_error() const {
        if (!enabled) {
            return "";
        }

        if (!cloud.is_valid()) {
            return "Invalid cloud storage configuration";
        }

        if (!policy.has_any_enabled()) {
            return "No tiering policies enabled";
        }

        return "";
    }
};

/**
 * Parse cloud provider from string
 */
inline cloud_provider parse_cloud_provider(const sstring& str) {
    if (str == "s3" || str == "S3") {
        return cloud_provider::s3;
    } else if (str == "gcs" || str == "GCS") {
        return cloud_provider::gcs;
    } else if (str == "azure" || str == "Azure") {
        return cloud_provider::azure;
    }

    throw std::invalid_argument(
        format("Unknown cloud provider: {}", str));
}

/**
 * Convert cloud provider to string
 */
inline sstring to_string(cloud_provider provider) {
    switch (provider) {
        case cloud_provider::s3:
            return "s3";
        case cloud_provider::gcs:
            return "gcs";
        case cloud_provider::azure:
            return "azure";
    }
    return "unknown";
}

} // namespace sstables
