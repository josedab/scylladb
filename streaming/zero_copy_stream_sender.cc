/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.0 and Apache-2.0)
 */

#include "streaming/zero_copy_stream_sender.hh"
#include <seastar/core/seastar.hh>
#include <seastar/core/file.hh>
#include <boost/crc.hpp>

#ifdef __linux__
#include <sys/uio.h>
#include <fcntl.h>
#include <unistd.h>
#endif

namespace streaming {

future<size_t> zero_copy_stream_sender::stream_sstable_component(
        sstables::component_type component,
        uint64_t offset,
        uint64_t length) {

    if (!_config.zero_copy_enabled) {
        // Fallback to regular streaming
        co_return co_await stream_data_zerocopy(_sstable_data_file, offset, length);
    }

#ifdef __linux__
    if (_config.use_sendfile && length > _config.chunk_size * 10) {
        // Use splice for large transfers
        co_return co_await stream_large_sstable_splice(offset, length);
    }
#endif

    // Use DMA read bulk for zero-copy
    co_return co_await stream_data_zerocopy(_sstable_data_file, offset, length);
}

future<> zero_copy_stream_sender::stream_sstable_chunked(
        sstables::shared_sstable sst,
        sstables::component_type component) {

    auto data_file = co_await sst->data_file();
    auto size = co_await data_file.size();

    uint64_t chunks = (size + _config.chunk_size - 1) / _config.chunk_size;

    for (uint64_t i = 0; i < chunks; i++) {
        auto offset = i * _config.chunk_size;
        auto length = std::min(_config.chunk_size, size - offset);

        // Read chunk data
        auto buf = co_await data_file.dma_read<char>(offset, length);

        // Prepare header
        stream_chunk_header header{};
        header.chunk_id = i;
        header.total_chunks = chunks;
        header.data_length = static_cast<uint32_t>(buf.size());
        header.checksum = calculate_checksum(buf);
        header.table_id = sst->get_schema()->id();
        header.generation = sst->generation();
        header.component = component;

        if (i == chunks - 1) {
            header.set_last_chunk(true);
        }

        // Send header
        co_await send_chunk_header(header);

        // Send data
        co_await _output(buf.share());

        _bytes_sent += buf.size();
        _chunks_sent++;
    }

    co_await _output.flush();
}

future<> zero_copy_stream_sender::stream_data_zerocopy(
        file& f,
        uint64_t offset,
        uint64_t length) {

    size_t remaining = length;
    uint64_t current_offset = offset;

    while (remaining > 0) {
        size_t chunk_size = std::min(_config.chunk_size, remaining);

        // DMA read creates buffers backed by page cache
        auto buf = co_await f.dma_read<char>(current_offset, chunk_size);

        // share() allows buffer to be written without copying
        co_await _output(buf.share());

        current_offset += chunk_size;
        remaining -= chunk_size;
        _bytes_sent += chunk_size;
    }

    co_await _output.flush();
    co_return;
}

uint32_t zero_copy_stream_sender::calculate_checksum(const temporary_buffer<char>& buf) {
    boost::crc_32_type crc;
    crc.process_bytes(buf.get(), buf.size());
    return crc.checksum();
}

future<> zero_copy_stream_sender::send_chunk_header(const stream_chunk_header& header) {
    temporary_buffer<char> header_buf(sizeof(stream_chunk_header));
    std::memcpy(header_buf.get_write(), &header, sizeof(stream_chunk_header));
    co_await _output(std::move(header_buf));
}

#ifdef __linux__
future<size_t> zero_copy_stream_sender::stream_large_sstable_splice(
        uint64_t offset,
        uint64_t length) {

    // Note: splice() requires special handling in Seastar
    // This is a placeholder for the Linux splice implementation
    // Full implementation would integrate with Seastar's reactor

    // For now, fall back to DMA read
    co_return co_await stream_data_zerocopy(_sstable_data_file, offset, length);
}
#endif

// mmap_stream_sender implementation

future<> mmap_stream_sender::stream_sstable_mmap(
        sstables::shared_sstable sst,
        output_stream<char>& socket) {

    auto data_file = co_await sst->data_file();
    auto size = co_await data_file.size();

    // Read entire file using DMA (backed by page cache)
    size_t offset = 0;
    while (offset < size) {
        size_t chunk_size = std::min(_config.chunk_size, size - offset);

        auto buf = co_await data_file.dma_read<char>(offset, chunk_size);

        // Buffer is backed by page cache, no additional copy
        co_await socket.write(buf.share());

        offset += chunk_size;
    }

    co_await socket.flush();
}

#ifdef __linux__
future<> mmap_stream_sender::stream_via_vmsplice(
        temporary_buffer<char> buf,
        int pipe_write_fd) {

    // vmsplice moves pages from userspace to pipe without copying
    // This is a Linux-specific optimization

    iovec iov{};
    iov.iov_base = buf.get_write();
    iov.iov_len = buf.size();

    // Note: This is a blocking syscall and should be wrapped
    // in thread pool execution for Seastar
    // Placeholder implementation

    co_return;
}
#endif

} // namespace streaming
