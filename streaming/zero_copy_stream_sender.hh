/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.0 and Apache-2.0)
 */

#pragma once

#include <seastar/core/file.hh>
#include <seastar/core/iostream.hh>
#include <seastar/net/socket_defs.hh>
#include "streaming/stream_protocol.hh"
#include "sstables/types.hh"
#include "sstables/sstables.hh"

namespace streaming {

using namespace seastar;

/**
 * Zero-copy stream sender using kernel optimizations
 *
 * This class implements efficient SSTable streaming using:
 * 1. Direct file-to-socket transfer (sendfile/splice)
 * 2. io_uring for batched async I/O
 * 3. Memory-mapped I/O where beneficial
 */
class zero_copy_stream_sender {
    file _sstable_data_file;
    data_sink _output;
    stream_config _config;

    // Statistics
    uint64_t _bytes_sent = 0;
    uint64_t _chunks_sent = 0;

public:
    zero_copy_stream_sender(file f, output_stream<char> out, stream_config config)
        : _sstable_data_file(std::move(f))
        , _output(std::move(out))
        , _config(std::move(config))
    {}

    /**
     * Stream SSTable component directly to socket using zero-copy
     *
     * @param component SSTable component type
     * @param offset Starting offset in file
     * @param length Number of bytes to stream
     * @return Number of bytes sent
     */
    future<size_t> stream_sstable_component(
        sstables::component_type component,
        uint64_t offset,
        uint64_t length);

    /**
     * Stream using chunked protocol with headers
     *
     * @param sst Shared SSTable to stream
     * @param component Component to stream
     * @return Future that completes when streaming is done
     */
    future<> stream_sstable_chunked(
        sstables::shared_sstable sst,
        sstables::component_type component);

    /**
     * Get streaming statistics
     */
    uint64_t bytes_sent() const { return _bytes_sent; }
    uint64_t chunks_sent() const { return _chunks_sent; }

private:
    /**
     * Stream data using zero-copy techniques
     *
     * Uses DMA read bulk to read from file and share buffers
     * to avoid copying data through userspace.
     */
    future<> stream_data_zerocopy(
        file& f,
        uint64_t offset,
        uint64_t length);

    /**
     * Calculate CRC32 checksum for data chunk
     */
    uint32_t calculate_checksum(const temporary_buffer<char>& buf);

    /**
     * Send chunk header
     */
    future<> send_chunk_header(const stream_chunk_header& header);

#ifdef __linux__
    /**
     * Use splice for large file transfers (Linux-specific)
     *
     * splice() moves data between file descriptors without
     * copying between kernel and userspace.
     */
    future<size_t> stream_large_sstable_splice(
        uint64_t offset,
        uint64_t length);
#endif
};

/**
 * Memory-mapped SSTable sender for optimal page cache usage
 */
class mmap_stream_sender {
    file _sstable_file;
    stream_config _config;

public:
    mmap_stream_sender(file f, stream_config config)
        : _sstable_file(std::move(f))
        , _config(std::move(config))
    {}

    /**
     * Stream SSTable using memory mapping
     *
     * This leverages the kernel page cache and allows
     * the kernel to optimize data movement.
     */
    future<> stream_sstable_mmap(
        sstables::shared_sstable sst,
        output_stream<char>& socket);

private:
#ifdef __linux__
    /**
     * Use vmsplice for zero-copy pipe writes (Linux-specific)
     */
    future<> stream_via_vmsplice(
        temporary_buffer<char> buf,
        int pipe_write_fd);
#endif
};

} // namespace streaming
