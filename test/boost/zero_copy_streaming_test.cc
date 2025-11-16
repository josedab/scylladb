/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.0 and Apache-2.0)
 */

#define BOOST_TEST_MODULE zero_copy_streaming

#include <boost/test/unit_test.hpp>
#include "streaming/stream_protocol.hh"
#include "streaming/columnar_wire_format.hh"
#include "streaming/io_uring_stream.hh"
#include "streaming/zero_copy_integration.hh"

using namespace streaming;

BOOST_AUTO_TEST_CASE(test_stream_chunk_header) {
    stream_chunk_header header;

    BOOST_CHECK_EQUAL(header.magic, stream_chunk_header::MAGIC);
    BOOST_CHECK_EQUAL(header.version, stream_chunk_header::PROTOCOL_VERSION);
    BOOST_CHECK_EQUAL(header.flags, 0);

    // Test flag setters
    header.set_compressed(true);
    BOOST_CHECK(header.is_compressed());

    header.set_zero_copy(true);
    BOOST_CHECK(header.is_zero_copy());

    header.set_last_chunk(true);
    BOOST_CHECK(header.is_last_chunk());

    // Verify size
    BOOST_CHECK_EQUAL(sizeof(stream_chunk_header), 56);
}

BOOST_AUTO_TEST_CASE(test_stream_config) {
    stream_config config;

    // Check defaults
    BOOST_CHECK(config.zero_copy_enabled);
    BOOST_CHECK(config.use_sendfile);
    BOOST_CHECK(config.use_io_uring);
    BOOST_CHECK(!config.rdma_enabled);  // RDMA off by default
    BOOST_CHECK(config.columnar_format);

    BOOST_CHECK_EQUAL(config.chunk_size, 1024 * 1024);  // 1MB
    BOOST_CHECK_EQUAL(config.pipeline_depth, 32);
    BOOST_CHECK_EQUAL(config.io_uring_queue_depth, 128);
}

BOOST_AUTO_TEST_CASE(test_zero_copy_capabilities) {
    // Test capability detection
    bool has_sendfile = zero_copy_capabilities::has_sendfile();
    bool has_io_uring = zero_copy_capabilities::has_io_uring();
    bool has_rdma = zero_copy_capabilities::has_rdma();

    // On Linux, sendfile should be available
#ifdef __linux__
    BOOST_CHECK(has_sendfile);
#endif

    // RDMA is typically not available in test environments
    BOOST_CHECK(!has_rdma);

    // Get kernel version
    auto kernel_version = zero_copy_capabilities::get_kernel_version();
    BOOST_CHECK(!kernel_version.empty());
}

BOOST_AUTO_TEST_CASE(test_recommended_config) {
    auto config = zero_copy_capabilities::get_recommended_config();

    // Should auto-detect capabilities
    BOOST_CHECK(config.zero_copy_enabled);
    BOOST_CHECK_EQUAL(config.use_sendfile, zero_copy_capabilities::has_sendfile());
    BOOST_CHECK_EQUAL(config.use_io_uring, zero_copy_capabilities::has_io_uring());
}

BOOST_AUTO_TEST_CASE(test_rdma_capabilities) {
    // Test RDMA capability detection
    bool is_available = rdma_capabilities::is_rdma_available();

    // In most test environments, RDMA won't be available
    BOOST_CHECK(!is_available);

    auto devices = rdma_capabilities::list_rdma_devices();
    // Devices list should be empty if RDMA not available
    if (!is_available) {
        BOOST_CHECK(devices.empty());
    }
}

BOOST_AUTO_TEST_CASE(test_columnar_batch_structure) {
    columnar_batch batch;

    batch.row_count = 100;
    batch.column_count = 5;

    // Add some columns
    for (uint32_t i = 0; i < batch.column_count; i++) {
        column_batch col;
        col.column_name = bytes(fmt::format("col_{}", i));
        col.value_count = batch.row_count;
        batch.columns.push_back(std::move(col));
    }

    BOOST_CHECK_EQUAL(batch.columns.size(), 5);
    BOOST_CHECK_EQUAL(batch.row_count, 100);
}

BOOST_AUTO_TEST_CASE(test_zero_copy_streaming_adapter) {
    zero_copy_streaming_adapter adapter;

    // Test capabilities report
    auto report = adapter.get_capabilities_report();
    BOOST_CHECK(!report.empty());
    BOOST_CHECK(report.find("Zero-copy streaming") != std::string::npos);

    // Check configuration
    const auto& config = adapter.config();
    BOOST_CHECK(config.zero_copy_enabled);
}

BOOST_AUTO_TEST_CASE(test_rdma_transfer_descriptor_size) {
    // Verify descriptor is tightly packed
    rdma_transfer_descriptor desc;
    desc.remote_addr = 0x1234567890ABCDEF;
    desc.rkey = 0x12345678;
    desc.length = 1024 * 1024;
    desc.offset = 0;

    BOOST_CHECK_EQUAL(sizeof(rdma_transfer_descriptor), 24);
}
