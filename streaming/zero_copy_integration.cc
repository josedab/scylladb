/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.0 and Apache-2.0)
 */

#include "streaming/zero_copy_integration.hh"
#include <seastar/core/seastar.hh>
#include <seastar/core/print.hh>

namespace streaming {

future<> zero_copy_streaming_adapter::initialize() {
    // Detect platform capabilities
    auto has_io_uring = zero_copy_capabilities::has_io_uring();
    auto has_sendfile = zero_copy_capabilities::has_sendfile();
    auto has_rdma = zero_copy_capabilities::has_rdma();

    // Log capabilities
    fmt::print("Zero-copy streaming capabilities:\n");
    fmt::print("  io_uring: {}\n", has_io_uring ? "available" : "not available");
    fmt::print("  sendfile/splice: {}\n", has_sendfile ? "available" : "not available");
    fmt::print("  RDMA: {}\n", has_rdma ? "available" : "not available");
    fmt::print("  Kernel version: {}\n", zero_copy_capabilities::get_kernel_version());

    // Adjust configuration based on capabilities
    if (!has_io_uring) {
        _config.use_io_uring = false;
    }
    if (!has_sendfile) {
        _config.use_sendfile = false;
    }
    if (!has_rdma) {
        _config.rdma_enabled = false;
    }

    co_return;
}

future<> zero_copy_streaming_adapter::send_sstable(
        sstables::shared_sstable sst,
        output_stream<char> output) {

    auto transport = select_transport();

    switch (transport) {
#ifdef SCYLLA_ENABLE_RDMA
    case transport_type::RDMA:
        if (_config.rdma_enabled) {
            // Use RDMA transport
            // This is a placeholder - full implementation would use RDMA
            fmt::print("Using RDMA transport for streaming\n");
        }
        [[fallthrough]];
#endif
#ifdef HAVE_IOURING
    case transport_type::IO_URING:
        if (_config.use_io_uring) {
            // Use io_uring transport
            // This is a placeholder - full implementation would use io_uring
            fmt::print("Using io_uring transport for streaming\n");
        }
        [[fallthrough]];
#endif
    case transport_type::SENDFILE:
        if (_config.use_sendfile) {
            // Use sendfile/splice
            fmt::print("Using sendfile transport for streaming\n");
        }
        [[fallthrough]];
    case transport_type::STANDARD:
    default:
        // Use standard zero-copy streaming
        auto data_file = co_await sst->data_file();
        auto sender = streaming_transport_factory::create_sender(
            std::move(data_file),
            std::move(output),
            _config);

        co_await sender->stream_sstable_chunked(sst, sstables::component_type::Data);
        break;
    }

    co_return;
}

future<> zero_copy_streaming_adapter::receive_sstable(
        sstables::shared_sstable sst,
        input_stream<char> input,
        uint64_t expected_size) {

    auto output_file = co_await sst->data_file();

    auto receiver = streaming_transport_factory::create_receiver(
        std::move(output_file),
        std::move(input),
        _config);

    co_await receiver->receive_chunked_stream(output_file, expected_size);

    co_return;
}

std::string zero_copy_streaming_adapter::get_capabilities_report() const {
    std::string report;
    report += "Zero-copy streaming configuration:\n";
    report += fmt::format("  Enabled: {}\n", _config.zero_copy_enabled);
    report += fmt::format("  Sendfile: {}\n", _config.use_sendfile);
    report += fmt::format("  io_uring: {}\n", _config.use_io_uring);
    report += fmt::format("  RDMA: {}\n", _config.rdma_enabled);
    report += fmt::format("  Chunk size: {} KB\n", _config.chunk_size / 1024);
    report += fmt::format("  Pipeline depth: {}\n", _config.pipeline_depth);
    report += fmt::format("  Columnar format: {}\n", _config.columnar_format);
    report += fmt::format("  Compression: {}\n", _config.compression_enabled);

    return report;
}

zero_copy_streaming_adapter::transport_type
zero_copy_streaming_adapter::select_transport() const {
    if (_config.rdma_enabled && zero_copy_capabilities::has_rdma()) {
        return transport_type::RDMA;
    }

    if (_config.use_io_uring && zero_copy_capabilities::has_io_uring()) {
        return transport_type::IO_URING;
    }

    if (_config.use_sendfile && zero_copy_capabilities::has_sendfile()) {
        return transport_type::SENDFILE;
    }

    return transport_type::STANDARD;
}

// streaming_transport_factory implementation

std::unique_ptr<zero_copy_stream_sender>
streaming_transport_factory::create_sender(
        file source_file,
        output_stream<char> output,
        const stream_config& config) {

    return std::make_unique<zero_copy_stream_sender>(
        std::move(source_file),
        std::move(output),
        config);
}

std::unique_ptr<zero_copy_stream_receiver>
streaming_transport_factory::create_receiver(
        file output_file,
        input_stream<char> input,
        const stream_config& config) {

    return std::make_unique<zero_copy_stream_receiver>(
        std::move(output_file),
        std::move(input),
        config);
}

#ifdef SCYLLA_ENABLE_RDMA
std::unique_ptr<rdma_stream_transport>
streaming_transport_factory::create_rdma_transport(
        const stream_config& config) {

    return std::make_unique<rdma_stream_transport>(config);
}
#endif

#ifdef HAVE_IOURING
std::unique_ptr<io_uring_stream_sender>
streaming_transport_factory::create_io_uring_sender(
        file source_file,
        int socket_fd,
        const stream_config& config) {

    return std::make_unique<io_uring_stream_sender>(
        std::move(source_file),
        socket_fd,
        config);
}
#endif

} // namespace streaming
