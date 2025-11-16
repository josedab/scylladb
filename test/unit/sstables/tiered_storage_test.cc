/*
 * Copyright (C) 2025-present ScyllaDB
 *
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#include <seastar/testing/test_case.hh>
#include <seastar/core/temporary_buffer.hh>
#include "sstables/storage_backend.hh"
#include "sstables/local_storage_backend.hh"
#include "sstables/cold_tier_cache.hh"
#include "sstables/tiering_policy.hh"
#include "sstables/tiering_config.hh"
#include <filesystem>

using namespace sstables;

SEASTAR_TEST_CASE(test_local_storage_backend) {
    auto temp_dir = std::filesystem::temp_directory_path() / "scylla_test_local_backend";
    std::filesystem::create_directories(temp_dir);

    auto backend = std::make_shared<local_storage_backend>(temp_dir);

    // Test write
    temporary_buffer<char> write_data(1024);
    std::fill(write_data.get_write(), write_data.get_write() + 1024, 'A');

    co_await backend->write("test_file.txt", write_data);

    // Test exists
    auto exists = co_await backend->exists("test_file.txt");
    BOOST_REQUIRE(exists);

    // Test size
    auto size = co_await backend->size("test_file.txt");
    BOOST_REQUIRE_EQUAL(size, 1024);

    // Test read
    auto read_data = co_await backend->read("test_file.txt", 0, 1024);
    BOOST_REQUIRE_EQUAL(read_data.size(), 1024);
    BOOST_REQUIRE(std::all_of(read_data.get(), read_data.get() + 1024,
                             [](char c) { return c == 'A'; }));

    // Test partial read
    auto partial_data = co_await backend->read("test_file.txt", 100, 200);
    BOOST_REQUIRE_EQUAL(partial_data.size(), 200);

    // Test remove
    co_await backend->remove("test_file.txt");
    exists = co_await backend->exists("test_file.txt");
    BOOST_REQUIRE(!exists);

    // Cleanup
    std::filesystem::remove_all(temp_dir);

    co_return;
}

SEASTAR_TEST_CASE(test_cold_tier_cache_basic) {
    cold_tier_cache::config cfg;
    cfg.max_size_bytes = 1024 * 1024;  // 1MB
    cfg.ttl = std::chrono::seconds(60);

    cold_tier_cache cache(cfg);

    // Test cache miss
    auto result = co_await cache.get("sstable1", component_type::Data);
    BOOST_REQUIRE(!result.has_value());

    // Test cache put and hit
    temporary_buffer<char> data(1024);
    std::fill(data.get_write(), data.get_write() + 1024, 'B');

    co_await cache.put("sstable1", component_type::Data, std::move(data));

    result = co_await cache.get("sstable1", component_type::Data);
    BOOST_REQUIRE(result.has_value());
    BOOST_REQUIRE_EQUAL(result->size(), 1024);

    // Check stats
    auto stats = cache.get_stats();
    BOOST_REQUIRE_EQUAL(stats.hits, 1);
    BOOST_REQUIRE_EQUAL(stats.misses, 1);
    BOOST_REQUIRE_EQUAL(stats.current_entries, 1);
    BOOST_REQUIRE_EQUAL(stats.current_size_bytes, 1024);

    co_return;
}

SEASTAR_TEST_CASE(test_cold_tier_cache_eviction) {
    cold_tier_cache::config cfg;
    cfg.max_size_bytes = 2048;  // Only 2KB
    cfg.ttl = std::chrono::seconds(0);  // No TTL

    cold_tier_cache cache(cfg);

    // Fill cache
    temporary_buffer<char> data1(1024);
    std::fill(data1.get_write(), data1.get_write() + 1024, 'A');
    co_await cache.put("sstable1", component_type::Data, std::move(data1));

    temporary_buffer<char> data2(1024);
    std::fill(data2.get_write(), data2.get_write() + 1024, 'B');
    co_await cache.put("sstable2", component_type::Data, std::move(data2));

    // Cache should be full
    auto stats = cache.get_stats();
    BOOST_REQUIRE_EQUAL(stats.current_entries, 2);

    // Adding another entry should evict the LRU (sstable1)
    temporary_buffer<char> data3(1024);
    std::fill(data3.get_write(), data3.get_write() + 1024, 'C');
    co_await cache.put("sstable3", component_type::Data, std::move(data3));

    // sstable1 should be evicted
    auto result1 = co_await cache.get("sstable1", component_type::Data);
    BOOST_REQUIRE(!result1.has_value());

    // sstable2 and sstable3 should still be present
    auto result2 = co_await cache.get("sstable2", component_type::Data);
    BOOST_REQUIRE(result2.has_value());

    auto result3 = co_await cache.get("sstable3", component_type::Data);
    BOOST_REQUIRE(result3.has_value());

    stats = cache.get_stats();
    BOOST_REQUIRE_EQUAL(stats.evictions, 1);

    co_return;
}

SEASTAR_TEST_CASE(test_time_based_tiering_policy) {
    // Create a time-based policy with 30-day threshold
    auto policy = std::make_shared<time_based_tiering_policy>(
        std::chrono::hours(30 * 24));

    BOOST_REQUIRE_EQUAL(policy->description(), "Time-based (age > 720 hours)");

    // Note: Testing should_tier_to_cold() requires a valid shared_sstable
    // which would need full SSTable infrastructure. For now, this tests
    // that the policy can be created and has the correct threshold.

    BOOST_REQUIRE_EQUAL(policy->threshold().count(), 720);

    co_return;
}

SEASTAR_TEST_CASE(test_composite_tiering_policy) {
    // Create composite policy with multiple sub-policies
    auto time_policy = std::make_shared<time_based_tiering_policy>(
        std::chrono::hours(24 * 30));

    auto size_policy = std::make_shared<size_based_tiering_policy>(1024);

    std::vector<std::shared_ptr<tiering_policy>> policies;
    policies.push_back(time_policy);
    policies.push_back(size_policy);

    // Test AND mode
    auto composite_and = std::make_shared<composite_tiering_policy>(
        policies, composite_tiering_policy::mode::all);

    BOOST_REQUIRE_EQUAL(composite_and->policies().size(), 2);
    BOOST_REQUIRE(composite_and->description().find("All of:") != sstring::npos);

    // Test OR mode
    auto composite_or = std::make_shared<composite_tiering_policy>(
        policies, composite_tiering_policy::mode::any);

    BOOST_REQUIRE(composite_or->description().find("Any of:") != sstring::npos);

    co_return;
}

SEASTAR_TEST_CASE(test_tiering_config) {
    // Test S3 config
    tiered_storage_config config;
    config.enabled = true;
    config.cloud.provider = cloud_provider::s3;

    s3_tiering_config s3_cfg;
    s3_cfg.bucket = "test-bucket";
    s3_cfg.region = "us-east-1";
    config.cloud.s3 = s3_cfg;

    config.policy.time_based.enabled = true;
    config.policy.time_based.age_threshold_days = 30;

    BOOST_REQUIRE(config.is_valid());
    BOOST_REQUIRE_EQUAL(config.validation_error(), "");

    // Test invalid config (no bucket)
    tiered_storage_config invalid_config;
    invalid_config.enabled = true;
    invalid_config.cloud.provider = cloud_provider::s3;

    s3_tiering_config invalid_s3;
    invalid_s3.bucket = "";  // Invalid
    invalid_config.cloud.s3 = invalid_s3;

    BOOST_REQUIRE(!invalid_config.is_valid());
    BOOST_REQUIRE_NE(invalid_config.validation_error(), "");

    co_return;
}

SEASTAR_TEST_CASE(test_cloud_provider_parsing) {
    BOOST_REQUIRE_EQUAL(parse_cloud_provider("s3"), cloud_provider::s3);
    BOOST_REQUIRE_EQUAL(parse_cloud_provider("S3"), cloud_provider::s3);
    BOOST_REQUIRE_EQUAL(parse_cloud_provider("gcs"), cloud_provider::gcs);
    BOOST_REQUIRE_EQUAL(parse_cloud_provider("azure"), cloud_provider::azure);

    BOOST_REQUIRE_EQUAL(to_string(cloud_provider::s3), "s3");
    BOOST_REQUIRE_EQUAL(to_string(cloud_provider::gcs), "gcs");
    BOOST_REQUIRE_EQUAL(to_string(cloud_provider::azure), "azure");

    // Test invalid provider
    BOOST_REQUIRE_THROW(parse_cloud_provider("invalid"), std::invalid_argument);

    co_return;
}

SEASTAR_TEST_CASE(test_cache_clear) {
    cold_tier_cache cache;

    // Add some entries
    for (int i = 0; i < 10; ++i) {
        temporary_buffer<char> data(100);
        co_await cache.put(format("sstable{}", i), component_type::Data, std::move(data));
    }

    auto stats = cache.get_stats();
    BOOST_REQUIRE_EQUAL(stats.current_entries, 10);

    // Clear cache
    co_await cache.clear();

    stats = cache.get_stats();
    BOOST_REQUIRE_EQUAL(stats.current_entries, 0);
    BOOST_REQUIRE_EQUAL(stats.current_size_bytes, 0);

    co_return;
}
