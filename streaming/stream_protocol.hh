/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.0 and Apache-2.0)
 */

#pragma once

#include <cstdint>
#include <seastar/core/future.hh>
#include <seastar/core/temporary_buffer.hh>
#include "sstables/types.hh"
#include "schema/schema_fwd.hh"
#include "utils/UUID.hh"

namespace streaming {

using namespace seastar;

/**
 * Stream chunk header for zero-copy streaming protocol
 *
 * This header precedes each data chunk in the streaming protocol,
 * providing metadata for chunk validation and reassembly.
 */
struct stream_chunk_header {
    static constexpr uint32_t MAGIC = 0x5343594C;  // 'SCYL'
    static constexpr uint16_t PROTOCOL_VERSION = 1;

    uint32_t magic = MAGIC;
    uint16_t version = PROTOCOL_VERSION;
    uint16_t flags = 0;

    uint64_t chunk_id;           // Sequential chunk ID
    uint64_t total_chunks;       // Total chunks in stream

    uint32_t data_length;        // Payload length in bytes
    uint32_t checksum;           // CRC32 of payload

    // Metadata for stream reassembly
    utils::UUID table_id;
    sstables::generation_type generation;
    sstables::component_type component;

    // Flags
    enum flags_t : uint16_t {
        FLAG_COMPRESSED = 0x0001,    // Data is compressed
        FLAG_ZERO_COPY  = 0x0002,    // Zero-copy transfer
        FLAG_RDMA       = 0x0004,    // RDMA transfer
        FLAG_LAST_CHUNK = 0x0008,    // Last chunk in sequence
    };

    bool is_compressed() const { return flags & FLAG_COMPRESSED; }
    bool is_zero_copy() const { return flags & FLAG_ZERO_COPY; }
    bool is_rdma() const { return flags & FLAG_RDMA; }
    bool is_last_chunk() const { return flags & FLAG_LAST_CHUNK; }

    void set_compressed(bool val) {
        flags = val ? (flags | FLAG_COMPRESSED) : (flags & ~FLAG_COMPRESSED);
    }
    void set_zero_copy(bool val) {
        flags = val ? (flags | FLAG_ZERO_COPY) : (flags & ~FLAG_ZERO_COPY);
    }
    void set_rdma(bool val) {
        flags = val ? (flags | FLAG_RDMA) : (flags & ~FLAG_RDMA);
    }
    void set_last_chunk(bool val) {
        flags = val ? (flags | FLAG_LAST_CHUNK) : (flags & ~FLAG_LAST_CHUNK);
    }
} __attribute__((packed));

static_assert(sizeof(stream_chunk_header) == 56,
              "stream_chunk_header must be tightly packed");

/**
 * RDMA transfer descriptor
 *
 * Describes remote memory region for RDMA read operations.
 */
struct rdma_transfer_descriptor {
    uint64_t remote_addr;    // Remote memory address
    uint32_t rkey;           // Remote key for RDMA access
    uint64_t length;         // Transfer length
    uint64_t offset;         // Offset within SSTable
} __attribute__((packed));

/**
 * Stream configuration
 */
struct stream_config {
    bool zero_copy_enabled = true;
    bool use_sendfile = true;
    bool use_io_uring = true;
    bool rdma_enabled = false;
    bool columnar_format = true;

    size_t chunk_size = 1024 * 1024;  // 1MB default
    size_t pipeline_depth = 32;
    size_t io_uring_queue_depth = 128;

    // Compression settings
    bool compression_enabled = true;
    std::string compression_algorithm = "lz4";
    int compression_level = 1;

    // RDMA settings
    std::string rdma_device = "mlx5_0";
    uint16_t rdma_port = 1;
    size_t max_send_wr = 512;
    size_t max_recv_wr = 512;
};

} // namespace streaming
