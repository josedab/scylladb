/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.0 and Apache-2.0)
 */

#pragma once

#include "streaming/stream_protocol.hh"
#include "streaming/zero_copy_stream_sender.hh"
#include "streaming/zero_copy_stream_receiver.hh"
#include "streaming/io_uring_stream.hh"
#include "streaming/rdma_stream_transport.hh"
#include "streaming/columnar_wire_format.hh"
#include "sstables/sstables.hh"
#include <seastar/core/future.hh>

namespace streaming {

using namespace seastar;

/**
 * Zero-copy streaming integration adapter
 *
 * Provides a unified interface for zero-copy streaming that
 * automatically selects the best available transport mechanism
 * based on platform capabilities and configuration.
 */
class zero_copy_streaming_adapter {
    stream_config _config;

public:
    zero_copy_streaming_adapter()
        : _config(zero_copy_capabilities::get_recommended_config())
    {}

    explicit zero_copy_streaming_adapter(stream_config config)
        : _config(std::move(config))
    {}

    /**
     * Initialize streaming infrastructure
     *
     * Detects available capabilities and configures optimizations
     */
    future<> initialize();

    /**
     * Send SSTable using optimal zero-copy mechanism
     *
     * Automatically selects:
     * - RDMA if available and enabled
     * - io_uring if available and enabled
     * - sendfile/splice if available
     * - Standard streaming as fallback
     *
     * @param sst SSTable to send
     * @param output Output stream
     * @return Future that completes when send is done
     */
    future<> send_sstable(
        sstables::shared_sstable sst,
        output_stream<char> output);

    /**
     * Receive SSTable using optimal zero-copy mechanism
     *
     * @param sst SSTable to receive into
     * @param input Input stream
     * @param expected_size Expected transfer size
     * @return Future that completes when receive is done
     */
    future<> receive_sstable(
        sstables::shared_sstable sst,
        input_stream<char> input,
        uint64_t expected_size);

    /**
     * Get current configuration
     */
    const stream_config& config() const { return _config; }

    /**
     * Update configuration
     */
    void update_config(stream_config config) {
        _config = std::move(config);
    }

    /**
     * Get platform capabilities report
     */
    std::string get_capabilities_report() const;

private:
    /**
     * Select best transport for current platform
     */
    enum class transport_type {
        STANDARD,
        SENDFILE,
        IO_URING,
        RDMA
    };

    transport_type select_transport() const;
};

/**
 * Factory for creating streaming transports
 */
class streaming_transport_factory {
public:
    /**
     * Create sender based on configuration
     */
    static std::unique_ptr<zero_copy_stream_sender> create_sender(
        file source_file,
        output_stream<char> output,
        const stream_config& config);

    /**
     * Create receiver based on configuration
     */
    static std::unique_ptr<zero_copy_stream_receiver> create_receiver(
        file output_file,
        input_stream<char> input,
        const stream_config& config);

#ifdef SCYLLA_ENABLE_RDMA
    /**
     * Create RDMA transport if available
     */
    static std::unique_ptr<rdma_stream_transport> create_rdma_transport(
        const stream_config& config);
#endif

#ifdef HAVE_IOURING
    /**
     * Create io_uring sender if available
     */
    static std::unique_ptr<io_uring_stream_sender> create_io_uring_sender(
        file source_file,
        int socket_fd,
        const stream_config& config);
#endif
};

} // namespace streaming
