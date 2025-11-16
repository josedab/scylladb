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
#include "sstables/sstables.hh"

namespace streaming {

using namespace seastar;

/**
 * Zero-copy stream receiver with direct-to-disk writes
 *
 * Receives streamed data and writes directly to disk,
 * minimizing memory copies and CPU overhead.
 */
class zero_copy_stream_receiver {
    file _output_file;
    input_stream<char> _input;
    stream_config _config;

    // Statistics
    uint64_t _bytes_received = 0;
    uint64_t _chunks_received = 0;
    uint64_t _checksum_errors = 0;

public:
    zero_copy_stream_receiver(file f, input_stream<char> in, stream_config config)
        : _output_file(std::move(f))
        , _input(std::move(in))
        , _config(std::move(config))
    {}

    /**
     * Receive SSTable using zero-copy protocol
     *
     * @param sst SSTable to write to
     * @param expected_size Expected total size
     * @return Future that completes when receive is done
     */
    future<> receive_sstable_zerocopy(
        sstables::shared_sstable sst,
        uint64_t expected_size);

    /**
     * Receive chunked stream with protocol headers
     *
     * @param output_file File to write to
     * @param expected_size Expected total size
     * @return Future that completes when receive is done
     */
    future<> receive_chunked_stream(
        file output_file,
        uint64_t expected_size);

    /**
     * Get receiving statistics
     */
    uint64_t bytes_received() const { return _bytes_received; }
    uint64_t chunks_received() const { return _chunks_received; }
    uint64_t checksum_errors() const { return _checksum_errors; }

private:
    /**
     * Receive chunk header
     */
    future<stream_chunk_header> receive_chunk_header();

    /**
     * Receive chunk data directly to file
     *
     * Avoids intermediate buffering by writing directly to disk
     */
    future<> receive_chunk_direct(
        uint32_t length,
        uint64_t file_offset);

    /**
     * Send acknowledgment for received chunk
     */
    future<> send_chunk_ack(uint64_t chunk_id);

    /**
     * Verify checksum of received data
     */
    bool verify_checksum(const temporary_buffer<char>& buf, uint32_t expected_checksum);

    /**
     * Calculate CRC32 checksum
     */
    uint32_t calculate_checksum(const temporary_buffer<char>& buf);
};

/**
 * Pipelined stream receiver for high-throughput scenarios
 *
 * Overlaps I/O operations to maximize throughput
 */
class pipelined_stream_receiver {
    file _output_file;
    input_stream<char> _input;
    stream_config _config;

    // Pipelining state
    std::vector<future<>> _pending_writes;
    semaphore _write_limiter;

public:
    pipelined_stream_receiver(file f, input_stream<char> in, stream_config config)
        : _output_file(std::move(f))
        , _input(std::move(in))
        , _config(std::move(config))
        , _write_limiter(config.pipeline_depth)
    {}

    /**
     * Receive stream with pipelined I/O
     *
     * Receives and writes chunks concurrently to maximize throughput
     */
    future<> receive_pipelined(uint64_t expected_size);

private:
    /**
     * Process single chunk with pipelining
     */
    future<> process_chunk_pipelined(
        stream_chunk_header header,
        temporary_buffer<char> data);
};

} // namespace streaming
