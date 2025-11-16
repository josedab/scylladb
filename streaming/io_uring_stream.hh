/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.0 and Apache-2.0)
 */

#pragma once

#include <seastar/core/file.hh>
#include <seastar/core/future.hh>
#include "streaming/stream_protocol.hh"

#ifdef HAVE_IOURING
#include <liburing.h>
#endif

namespace streaming {

using namespace seastar;

#ifdef HAVE_IOURING

/**
 * io_uring-based stream sender for high-performance I/O
 *
 * Uses Linux io_uring for batched async I/O operations,
 * significantly reducing syscall overhead and improving
 * throughput on modern kernels (5.1+).
 */
class io_uring_stream_sender {
    io_uring _ring;
    file _source_file;
    int _socket_fd;
    stream_config _config;

    // Statistics
    uint64_t _operations_submitted = 0;
    uint64_t _operations_completed = 0;
    uint64_t _bytes_transferred = 0;

public:
    /**
     * Initialize io_uring stream sender
     *
     * @param source Source file descriptor
     * @param socket_fd Socket file descriptor
     * @param config Stream configuration
     * @param queue_depth io_uring queue depth (default 128)
     */
    io_uring_stream_sender(
        file source,
        int socket_fd,
        stream_config config,
        unsigned queue_depth = 128);

    ~io_uring_stream_sender();

    /**
     * Stream data using io_uring batch operations
     *
     * @param offset Starting offset in source file
     * @param length Number of bytes to stream
     * @return Future that completes when streaming is done
     */
    future<> stream_with_io_uring(
        uint64_t offset,
        uint64_t length);

    /**
     * Get streaming statistics
     */
    uint64_t operations_submitted() const { return _operations_submitted; }
    uint64_t operations_completed() const { return _operations_completed; }
    uint64_t bytes_transferred() const { return _bytes_transferred; }

private:
    /**
     * Submit batch of splice operations to io_uring
     */
    future<> submit_splice_batch(
        uint64_t offset,
        size_t count);

    /**
     * Wait for io_uring completions
     */
    future<> wait_for_completions(size_t count);

    /**
     * Prepare splice operation in submission queue
     */
    void prep_splice_operation(
        io_uring_sqe* sqe,
        uint64_t offset,
        size_t length,
        uint64_t user_data);

    /**
     * Get next work request ID
     */
    uint64_t next_wr_id() {
        static uint64_t id = 0;
        return id++;
    }
};

/**
 * io_uring-based stream receiver
 *
 * Uses io_uring for efficient receives and writes
 */
class io_uring_stream_receiver {
    io_uring _ring;
    file _output_file;
    int _socket_fd;
    stream_config _config;

public:
    io_uring_stream_receiver(
        file output,
        int socket_fd,
        stream_config config,
        unsigned queue_depth = 128);

    ~io_uring_stream_receiver();

    /**
     * Receive data using io_uring
     */
    future<> receive_with_io_uring(uint64_t expected_size);

private:
    /**
     * Submit batch of read operations
     */
    future<> submit_read_batch(size_t count);

    /**
     * Submit batch of write operations
     */
    future<> submit_write_batch(
        const std::vector<temporary_buffer<char>>& buffers,
        uint64_t start_offset);
};

#endif // HAVE_IOURING

/**
 * Platform detection and capability check
 */
class zero_copy_capabilities {
public:
    /**
     * Check if io_uring is available
     */
    static bool has_io_uring();

    /**
     * Check if sendfile/splice is available
     */
    static bool has_sendfile();

    /**
     * Check if RDMA is available
     */
    static bool has_rdma();

    /**
     * Get recommended configuration for current platform
     */
    static stream_config get_recommended_config();

    /**
     * Get kernel version
     */
    static std::string get_kernel_version();
};

} // namespace streaming
