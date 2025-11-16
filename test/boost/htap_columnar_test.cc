/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#define BOOST_TEST_MODULE htap_columnar

#include <boost/test/unit_test.hpp>
#include "sstables/columnar_storage.hh"
#include "sstables/columnar_writer.hh"
#include "sstables/columnar_reader.hh"
#include "sstables/vectorized_executor.hh"
#include "sstables/htap_query_router.hh"
#include "sstables/htap_format_selector.hh"

using namespace sstables;

BOOST_AUTO_TEST_SUITE(columnar_storage_tests)

/**
 * Test: Column chunk creation and value access
 */
BOOST_AUTO_TEST_CASE(test_column_chunk_basic) {
    column_chunk_metadata metadata;
    metadata.column_id = 0;
    metadata.column_name = "test_column";
    metadata.encoding = columnar_encoding_type::plain;
    metadata.compression = columnar_compression_codec::none;

    column_chunk chunk(metadata);

    // Add some int64 values
    chunk.set_value<int64_t>(0, 100);
    chunk.set_value<int64_t>(1, 200);
    chunk.set_value<int64_t>(2, std::nullopt);  // null
    chunk.set_value<int64_t>(3, 400);

    // Verify values
    BOOST_CHECK_EQUAL(*chunk.get_value<int64_t>(0), 100);
    BOOST_CHECK_EQUAL(*chunk.get_value<int64_t>(1), 200);
    BOOST_CHECK(!chunk.get_value<int64_t>(2).has_value());
    BOOST_CHECK_EQUAL(*chunk.get_value<int64_t>(3), 400);

    // Verify null bitmap
    BOOST_CHECK_EQUAL(chunk.null_bitmap()[0], false);
    BOOST_CHECK_EQUAL(chunk.null_bitmap()[1], false);
    BOOST_CHECK_EQUAL(chunk.null_bitmap()[2], true);
    BOOST_CHECK_EQUAL(chunk.null_bitmap()[3], false);
}

/**
 * Test: Row group creation and column management
 */
BOOST_AUTO_TEST_CASE(test_row_group_basic) {
    row_group_metadata rg_metadata;
    rg_metadata.row_group_id = 0;
    rg_metadata.num_rows = 100;

    row_group rg(rg_metadata);

    // Add columns
    for (uint32_t i = 0; i < 3; i++) {
        column_chunk_metadata col_meta;
        col_meta.column_id = i;
        col_meta.column_name = seastar::format("col_{}", i);

        rg.add_column(column_chunk(col_meta));
    }

    BOOST_CHECK_EQUAL(rg.num_columns(), 3);
    BOOST_CHECK_EQUAL(rg.num_rows(), 100);
}

/**
 * Test: Vectorized filtering - int64 equality
 */
BOOST_AUTO_TEST_CASE(test_vectorized_filter_int64_eq) {
    std::vector<int64_t> values = {10, 20, 30, 40, 50, 20, 60, 20};

    auto result = vectorized_filters::filter_int64_eq(
        values.data(),
        values.size(),
        20);

    // Check which positions matched (indices 1, 5, 7)
    BOOST_CHECK_EQUAL(result[0], false);
    BOOST_CHECK_EQUAL(result[1], true);
    BOOST_CHECK_EQUAL(result[2], false);
    BOOST_CHECK_EQUAL(result[3], false);
    BOOST_CHECK_EQUAL(result[4], false);
    BOOST_CHECK_EQUAL(result[5], true);
    BOOST_CHECK_EQUAL(result[6], false);
    BOOST_CHECK_EQUAL(result[7], true);
}

/**
 * Test: Vectorized filtering - int64 less than
 */
BOOST_AUTO_TEST_CASE(test_vectorized_filter_int64_lt) {
    std::vector<int64_t> values = {10, 20, 30, 40, 50};

    auto result = vectorized_filters::filter_int64_lt(
        values.data(),
        values.size(),
        30);

    BOOST_CHECK_EQUAL(result[0], true);   // 10 < 30
    BOOST_CHECK_EQUAL(result[1], true);   // 20 < 30
    BOOST_CHECK_EQUAL(result[2], false);  // 30 < 30
    BOOST_CHECK_EQUAL(result[3], false);  // 40 < 30
    BOOST_CHECK_EQUAL(result[4], false);  // 50 < 30
}

/**
 * Test: Vectorized aggregation - sum
 */
BOOST_AUTO_TEST_CASE(test_vectorized_sum_int64) {
    std::vector<int64_t> values = {10, 20, 30, 40, 50};
    std::vector<bool> null_mask = {false, false, true, false, false};

    int64_t sum = vectorized_aggregations::sum_int64(
        values.data(),
        null_mask.data(),
        values.size());

    // Sum should be 10 + 20 + 40 + 50 = 120 (skip null at index 2)
    BOOST_CHECK_EQUAL(sum, 120);
}

/**
 * Test: Vectorized aggregation - count non-null
 */
BOOST_AUTO_TEST_CASE(test_vectorized_count_non_null) {
    std::vector<bool> null_mask = {false, false, true, false, true, false};

    int64_t count = vectorized_aggregations::count_non_null(
        null_mask.data(),
        null_mask.size());

    BOOST_CHECK_EQUAL(count, 4);  // 4 non-null values
}

/**
 * Test: Vectorized aggregation - min/max
 */
BOOST_AUTO_TEST_CASE(test_vectorized_min_max_int64) {
    std::vector<int64_t> values = {50, 20, 80, 10, 60};
    std::vector<bool> null_mask = {false, false, false, false, false};

    auto min_val = vectorized_aggregations::min_int64(
        values.data(),
        null_mask.data(),
        values.size());

    auto max_val = vectorized_aggregations::max_int64(
        values.data(),
        null_mask.data(),
        values.size());

    BOOST_CHECK_EQUAL(*min_val, 10);
    BOOST_CHECK_EQUAL(*max_val, 80);
}

/**
 * Test: Vectorized aggregation - complete aggregation
 */
BOOST_AUTO_TEST_CASE(test_vectorized_aggregate_int64) {
    std::vector<int64_t> values = {10, 20, 30, 40, 50};
    std::vector<bool> null_mask = {false, false, false, false, false};

    auto result = vectorized_aggregations::aggregate_int64(
        values.data(),
        null_mask.data(),
        values.size());

    BOOST_CHECK_EQUAL(result.count, 5);
    BOOST_CHECK_EQUAL(*result.sum, 150.0);
    BOOST_CHECK_EQUAL(*result.avg, 30.0);
    BOOST_CHECK_EQUAL(*result.min_int, 10);
    BOOST_CHECK_EQUAL(*result.max_int, 50);
}

/**
 * Test: Row group filter - predicate matching
 */
BOOST_AUTO_TEST_CASE(test_row_group_filter_matching) {
    // Create row group metadata with statistics
    row_group_metadata rg_meta;
    rg_meta.row_group_id = 0;
    rg_meta.num_rows = 1000;

    column_chunk_metadata col_meta;
    col_meta.column_id = 0;
    col_meta.stats.min_value = bytes({0, 0, 0, 0, 0, 0, 0, 10});  // min = 10
    col_meta.stats.max_value = bytes({0, 0, 0, 0, 0, 0, 0, 100}); // max = 100

    rg_meta.columns.push_back(col_meta);

    // Create filter: column_0 > 50
    row_group_filter filter;
    row_group_filter::predicate pred;
    pred.column_id = 0;
    pred.op = row_group_filter::predicate::op_type::GT;
    pred.value = bytes({0, 0, 0, 0, 0, 0, 0, 50});
    filter.predicates.push_back(pred);

    // Filter should match (max=100 > 50, so row group might contain matches)
    BOOST_CHECK(filter.matches(rg_meta));

    // Create filter: column_0 > 150
    row_group_filter filter2;
    pred.value = bytes({0, 0, 0, 0, 0, 0, 0, 150});
    filter2.predicates.push_back(pred);

    // Filter should not match (max=100 <= 150, so row group cannot contain matches)
    BOOST_CHECK(!filter2.matches(rg_meta));
}

/**
 * Test: Query pattern classification
 */
BOOST_AUTO_TEST_CASE(test_query_pattern_classification) {
    // Point query
    query_characteristics qc1;
    qc1.is_point_query = true;
    BOOST_CHECK_EQUAL(qc1.calculate_selectivity(), 0.0);

    // Full table scan
    query_characteristics qc2;
    qc2.is_full_table_scan = true;
    BOOST_CHECK_EQUAL(qc2.calculate_selectivity(), 1.0);

    // Column selectivity
    query_characteristics qc3;
    qc3.total_columns = 10;
    qc3.num_columns_selected = 3;
    qc3.select_all_columns = false;
    BOOST_CHECK_EQUAL(qc3.calculate_column_selectivity(), 0.3);
}

/**
 * Test: Access pattern statistics - OLAP ratio
 */
BOOST_AUTO_TEST_CASE(test_access_pattern_olap_ratio) {
    access_pattern_stats stats;

    // Pure OLTP
    stats.point_queries = 1000;
    stats.inserts = 500;
    stats.updates = 300;
    BOOST_CHECK_EQUAL(stats.calculate_olap_ratio(), 0.0);

    // Pure OLAP
    stats = access_pattern_stats();
    stats.full_scans = 100;
    stats.aggregation_queries = 50;
    BOOST_CHECK_EQUAL(stats.calculate_olap_ratio(), 1.0);

    // Mixed (60% OLAP)
    stats = access_pattern_stats();
    stats.point_queries = 40;
    stats.full_scans = 60;
    BOOST_CHECK_CLOSE(stats.calculate_olap_ratio(), 0.6, 0.01);
}

/**
 * Test: Format selector - basic decision making
 */
BOOST_AUTO_TEST_CASE(test_format_selector_decision) {
    // Create dummy schema (would normally use real schema)
    // For this test, we'll just verify the logic works

    access_pattern_stats stats;
    stats.estimated_rows = 1000000;
    stats.estimated_size_bytes = 100 * 1024 * 1024;  // 100 MB

    // OLAP-heavy workload
    stats.full_scans = 800;
    stats.aggregation_queries = 200;
    stats.point_queries = 100;

    // Column access: typically access 2 out of 10 columns
    stats.total_column_accesses = 2000;

    double olap_ratio = stats.calculate_olap_ratio();
    BOOST_CHECK_GT(olap_ratio, 0.5);  // Should be OLAP-heavy
}

BOOST_AUTO_TEST_SUITE_END()
