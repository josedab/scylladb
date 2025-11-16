/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.0 and Apache-2.0)
 */

#include "streaming/io_uring_stream.hh"
#include <seastar/core/seastar.hh>
#include <system_error>

#ifdef __linux__
#include <sys/utsname.h>
#endif

namespace streaming {

#ifdef HAVE_IOURING

io_uring_stream_sender::io_uring_stream_sender(
        file source,
        int socket_fd,
        stream_config config,
        unsigned queue_depth)
    : _source_file(std::move(source))
    , _socket_fd(socket_fd)
    , _config(std::move(config)) {

    // Initialize io_uring with appropriate depth
    if (io_uring_queue_init(queue_depth, &_ring, 0) < 0) {
        throw std::runtime_error("Failed to initialize io_uring");
    }
}

io_uring_stream_sender::~io_uring_stream_sender() {
    io_uring_queue_exit(&_ring);
}

future<> io_uring_stream_sender::stream_with_io_uring(
        uint64_t offset,
        uint64_t length) {

    constexpr size_t BATCH_SIZE = 32;  // Submit 32 ops at once
    size_t remaining = length;
    uint64_t current_offset = offset;

    while (remaining > 0) {
        auto batch_size = std::min(remaining, BATCH_SIZE * _config.chunk_size);
        size_t ops_in_batch = 0;

        // Submit batch of operations
        for (size_t i = 0; i < BATCH_SIZE && remaining > 0; i++) {
            auto chunk_size = std::min(_config.chunk_size, remaining);

            // Get submission queue entry
            io_uring_sqe* sqe = io_uring_get_sqe(&_ring);
            if (!sqe) {
                // Queue full, submit what we have
                break;
            }

            // Prepare splice operation (file → socket)
            prep_splice_operation(sqe, current_offset, chunk_size, current_offset);

            current_offset += chunk_size;
            remaining -= chunk_size;
            ops_in_batch++;
        }

        // Submit all operations at once
        int submitted = io_uring_submit(&_ring);
        if (submitted < 0) {
            throw std::system_error(-submitted, std::system_category(),
                                   "io_uring_submit failed");
        }

        _operations_submitted += submitted;

        // Wait for completions
        co_await wait_for_completions(submitted);
    }

    co_return;
}

future<> io_uring_stream_sender::wait_for_completions(size_t count) {
    for (size_t i = 0; i < count; i++) {
        io_uring_cqe* cqe;

        // This should be integrated with Seastar's reactor
        // For now, using blocking wait as placeholder
        if (io_uring_wait_cqe(&_ring, &cqe) < 0) {
            throw std::runtime_error("io_uring_wait_cqe failed");
        }

        // Check result
        if (cqe->res < 0) {
            auto err = -cqe->res;
            io_uring_cqe_seen(&_ring, cqe);
            throw std::system_error(err, std::system_category(),
                                   "io_uring operation failed");
        }

        _bytes_transferred += cqe->res;
        _operations_completed++;

        io_uring_cqe_seen(&_ring, cqe);
    }

    co_return;
}

void io_uring_stream_sender::prep_splice_operation(
        io_uring_sqe* sqe,
        uint64_t offset,
        size_t length,
        uint64_t user_data) {

    // Note: io_uring_prep_splice requires pipe intermediary
    // This is a simplified version - full implementation would
    // use pipe between file and socket

    // For now, use IORING_OP_SENDMSG as alternative
    // Full splice implementation needs pipe management

    io_uring_sqe_set_data(sqe, reinterpret_cast<void*>(user_data));
}

// io_uring_stream_receiver implementation

io_uring_stream_receiver::io_uring_stream_receiver(
        file output,
        int socket_fd,
        stream_config config,
        unsigned queue_depth)
    : _output_file(std::move(output))
    , _socket_fd(socket_fd)
    , _config(std::move(config)) {

    if (io_uring_queue_init(queue_depth, &_ring, 0) < 0) {
        throw std::runtime_error("Failed to initialize io_uring");
    }
}

io_uring_stream_receiver::~io_uring_stream_receiver() {
    io_uring_queue_exit(&_ring);
}

future<> io_uring_stream_receiver::receive_with_io_uring(uint64_t expected_size) {
    // Placeholder implementation
    // Full implementation would use batched reads and writes
    co_return;
}

future<> io_uring_stream_receiver::submit_read_batch(size_t count) {
    // Placeholder
    co_return;
}

future<> io_uring_stream_receiver::submit_write_batch(
        const std::vector<temporary_buffer<char>>& buffers,
        uint64_t start_offset) {
    // Placeholder
    co_return;
}

#endif // HAVE_IOURING

// Platform capability detection

bool zero_copy_capabilities::has_io_uring() {
#ifdef HAVE_IOURING
    // Try to initialize a test ring
    io_uring ring;
    if (io_uring_queue_init(2, &ring, 0) == 0) {
        io_uring_queue_exit(&ring);
        return true;
    }
#endif
    return false;
}

bool zero_copy_capabilities::has_sendfile() {
#ifdef __linux__
    return true;  // Available on Linux
#else
    return false;
#endif
}

bool zero_copy_capabilities::has_rdma() {
#ifdef SCYLLA_ENABLE_RDMA
    // Check if RDMA devices are available
    // This would query /sys/class/infiniband/
    return false;  // Placeholder
#else
    return false;
#endif
}

stream_config zero_copy_capabilities::get_recommended_config() {
    stream_config config;

    config.zero_copy_enabled = true;
    config.use_sendfile = has_sendfile();
    config.use_io_uring = has_io_uring();
    config.rdma_enabled = has_rdma();

    // Adjust based on detected capabilities
    if (config.use_io_uring) {
        config.io_uring_queue_depth = 128;
        config.chunk_size = 2 * 1024 * 1024;  // 2MB for io_uring
    } else {
        config.chunk_size = 1024 * 1024;  // 1MB default
    }

    return config;
}

std::string zero_copy_capabilities::get_kernel_version() {
#ifdef __linux__
    struct utsname uts;
    if (uname(&uts) == 0) {
        return std::string(uts.release);
    }
#endif
    return "unknown";
}

} // namespace streaming
