/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.0 and Apache-2.0)
 */

#include "streaming/zero_copy_stream_receiver.hh"
#include <seastar/core/seastar.hh>
#include <seastar/core/file.hh>
#include <boost/crc.hpp>

namespace streaming {

future<> zero_copy_stream_receiver::receive_sstable_zerocopy(
        sstables::shared_sstable sst,
        uint64_t expected_size) {

    // Pre-allocate file space to avoid fragmentation
    co_await _output_file.allocate(0, expected_size);

    uint64_t bytes_received = 0;

    while (bytes_received < expected_size) {
        // Receive chunk header
        auto header = co_await receive_chunk_header();

        // Receive chunk data directly to file
        co_await receive_chunk_direct(header.data_length, bytes_received);

        bytes_received += header.data_length;
        _chunks_received++;

        // Send ACK (pipelining: don't wait for disk)
        co_await send_chunk_ack(header.chunk_id);

        if (header.is_last_chunk()) {
            break;
        }
    }

    // Flush and close
    co_await _output_file.flush();
    co_await _output_file.close();
}

future<> zero_copy_stream_receiver::receive_chunked_stream(
        file output_file,
        uint64_t expected_size) {

    _output_file = std::move(output_file);

    // Pre-allocate file
    co_await _output_file.allocate(0, expected_size);

    bool done = false;
    uint64_t file_offset = 0;

    while (!done) {
        // Receive header
        auto header = co_await receive_chunk_header();

        // Validate header
        if (header.magic != stream_chunk_header::MAGIC) {
            throw std::runtime_error("Invalid chunk header magic");
        }

        // Receive data
        auto buf = co_await _input.read_exactly(header.data_length);

        // Verify checksum
        if (!verify_checksum(buf, header.checksum)) {
            _checksum_errors++;
            throw std::runtime_error("Chunk checksum mismatch");
        }

        // Write to file (DMA write)
        co_await _output_file.dma_write(file_offset, buf.get(), buf.size());

        file_offset += buf.size();
        _bytes_received += buf.size();
        _chunks_received++;

        done = header.is_last_chunk();
    }

    co_await _output_file.flush();
    co_await _output_file.close();
}

future<stream_chunk_header> zero_copy_stream_receiver::receive_chunk_header() {
    auto buf = co_await _input.read_exactly(sizeof(stream_chunk_header));

    stream_chunk_header header;
    std::memcpy(&header, buf.get(), sizeof(stream_chunk_header));

    co_return header;
}

future<> zero_copy_stream_receiver::receive_chunk_direct(
        uint32_t length,
        uint64_t file_offset) {

    // Receive directly into buffer
    auto buf = co_await _input.read_exactly(length);

    // Write buffer to file (DMA if possible)
    co_await _output_file.dma_write(file_offset, buf.get(), buf.size());

    _bytes_received += buf.size();
}

future<> zero_copy_stream_receiver::send_chunk_ack(uint64_t chunk_id) {
    // ACK protocol - send simple acknowledgment
    // This would be implemented based on the streaming protocol
    co_return;
}

bool zero_copy_stream_receiver::verify_checksum(
        const temporary_buffer<char>& buf,
        uint32_t expected_checksum) {

    uint32_t actual = calculate_checksum(buf);
    return actual == expected_checksum;
}

uint32_t zero_copy_stream_receiver::calculate_checksum(const temporary_buffer<char>& buf) {
    boost::crc_32_type crc;
    crc.process_bytes(buf.get(), buf.size());
    return crc.checksum();
}

// pipelined_stream_receiver implementation

future<> pipelined_stream_receiver::receive_pipelined(uint64_t expected_size) {
    // Pre-allocate file
    co_await _output_file.allocate(0, expected_size);

    bool done = false;

    while (!done) {
        // Wait for pipeline slot
        auto units = co_await get_units(_write_limiter, 1);

        // Receive header
        auto header_buf = co_await _input.read_exactly(sizeof(stream_chunk_header));

        stream_chunk_header header;
        std::memcpy(&header, header_buf.get(), sizeof(stream_chunk_header));

        // Receive data
        auto data = co_await _input.read_exactly(header.data_length);

        // Process chunk in background (pipelined)
        _pending_writes.push_back(
            process_chunk_pipelined(header, std::move(data)).finally([units = std::move(units)] {})
        );

        done = header.is_last_chunk();
    }

    // Wait for all pending writes
    co_await when_all(_pending_writes.begin(), _pending_writes.end());

    co_await _output_file.flush();
    co_await _output_file.close();
}

future<> pipelined_stream_receiver::process_chunk_pipelined(
        stream_chunk_header header,
        temporary_buffer<char> data) {

    // Verify checksum
    boost::crc_32_type crc;
    crc.process_bytes(data.get(), data.size());
    if (crc.checksum() != header.checksum) {
        throw std::runtime_error("Checksum mismatch in pipelined receive");
    }

    // Write to file
    uint64_t offset = header.chunk_id * _config.chunk_size;
    co_await _output_file.dma_write(offset, data.get(), data.size());
}

} // namespace streaming
