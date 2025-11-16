/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#pragma once

#include <vector>
#include <cstdint>
#include <memory>
#include <seastar/core/sstring.hh>
#include <seastar/core/future.hh>
#include "types/types.hh"
#include "compress.hh"

namespace sstables {

/**
 * RFC 0008: HTAP Capabilities with Columnar Storage
 *
 * This file implements the core data structures for columnar storage format
 * optimized for analytical queries (OLAP workloads).
 *
 * Key Features:
 * - Column-oriented storage for better compression and scan performance
 * - Vectorized processing support (SIMD-friendly layout)
 * - Efficient column pruning (read only needed columns)
 * - Advanced compression per column type
 */

/**
 * Compression codec types for columnar data
 */
enum class columnar_compression_codec {
    none,
    lz4,           // Fast compression, good for mixed workloads
    zstd,          // Better compression ratio
    snappy,        // Fast decompression
    delta,         // Delta encoding for numeric sequences
    rle,           // Run-length encoding for repeated values
    dictionary,    // Dictionary encoding for low-cardinality columns
    bitpacked,     // Bit-packing for small integers
};

/**
 * Encoding type for column data
 */
enum class columnar_encoding_type {
    plain,         // Raw values
    dictionary,    // Dictionary-encoded
    delta,         // Delta-encoded
    rle,          // Run-length encoded
    bitpacked,    // Bit-packed
};

/**
 * Statistics for a column chunk (used for predicate pushdown)
 */
struct column_statistics {
    int64_t num_values{0};
    int64_t null_count{0};
    int64_t distinct_count{0};
    bytes min_value;
    bytes max_value;
    bool has_null{false};

    // For numeric columns
    std::optional<double> sum;
    std::optional<double> avg;
};

/**
 * Metadata for a single column in a column chunk
 */
struct column_chunk_metadata {
    uint32_t column_id;                          // Column ordinal in schema
    seastar::sstring column_name;                // Column name
    data_type column_type;                       // Column data type
    columnar_encoding_type encoding;             // Encoding used
    columnar_compression_codec compression;      // Compression codec
    uint64_t file_offset;                        // Offset in ColumnData file
    uint64_t compressed_size;                    // Compressed data size
    uint64_t uncompressed_size;                  // Uncompressed data size
    column_statistics stats;                     // Column statistics
    bytes codec_metadata;                        // Codec-specific metadata (e.g., dictionary)
};

/**
 * Metadata for a row group (batch of rows stored columnar)
 */
struct row_group_metadata {
    uint64_t row_group_id;                       // Unique row group ID
    uint64_t num_rows;                           // Number of rows in this group
    uint64_t file_offset;                        // Offset in ColumnData file
    uint64_t total_compressed_size;              // Total compressed size
    uint64_t total_uncompressed_size;            // Total uncompressed size
    std::vector<column_chunk_metadata> columns;  // Per-column metadata

    // Key range for this row group (for filtering)
    bytes first_key;
    bytes last_key;
};

/**
 * Complete metadata for a columnar SSTable
 */
struct columnar_metadata {
    uint32_t version{1};                         // Format version
    uint32_t row_group_size{10000};              // Default: 10K rows per group
    uint64_t total_rows{0};                      // Total rows in SSTable
    std::vector<row_group_metadata> row_groups;  // All row groups
    schema_ptr schema;                           // Table schema

    // Sorting information
    bool is_sorted{false};
    std::vector<uint32_t> sort_column_ids;

    // Created timestamp
    uint64_t created_timestamp{0};
};

/**
 * In-memory representation of a column chunk
 */
class column_chunk {
private:
    column_chunk_metadata _metadata;
    bytes _data;  // Uncompressed column data
    std::vector<bool> _null_bitmap;  // Null indicator bitmap

public:
    column_chunk(column_chunk_metadata metadata)
        : _metadata(std::move(metadata)) {}

    const column_chunk_metadata& metadata() const { return _metadata; }
    const bytes& data() const { return _data; }
    bytes& data() { return _data; }
    const std::vector<bool>& null_bitmap() const { return _null_bitmap; }
    std::vector<bool>& null_bitmap() { return _null_bitmap; }

    size_t size() const { return _data.size(); }

    /**
     * Get value at index (requires type casting by caller)
     */
    template<typename T>
    std::optional<T> get_value(size_t index) const {
        if (index < _null_bitmap.size() && _null_bitmap[index]) {
            return std::nullopt;
        }
        size_t offset = index * sizeof(T);
        if (offset + sizeof(T) > _data.size()) {
            throw std::out_of_range("Column chunk index out of range");
        }
        T value;
        std::memcpy(&value, _data.data() + offset, sizeof(T));
        return value;
    }

    /**
     * Set value at index
     */
    template<typename T>
    void set_value(size_t index, const std::optional<T>& value) {
        if (_null_bitmap.size() <= index) {
            _null_bitmap.resize(index + 1, false);
        }

        size_t required_size = (index + 1) * sizeof(T);
        if (_data.size() < required_size) {
            _data.resize(required_size, 0);
        }

        if (!value) {
            _null_bitmap[index] = true;
            return;
        }

        _null_bitmap[index] = false;
        size_t offset = index * sizeof(T);
        std::memcpy(_data.data() + offset, &(*value), sizeof(T));
    }
};

/**
 * In-memory representation of a row group
 */
class row_group {
private:
    row_group_metadata _metadata;
    std::vector<column_chunk> _columns;

public:
    row_group(row_group_metadata metadata)
        : _metadata(std::move(metadata)) {}

    const row_group_metadata& metadata() const { return _metadata; }
    const std::vector<column_chunk>& columns() const { return _columns; }
    std::vector<column_chunk>& columns() { return _columns; }

    void add_column(column_chunk chunk) {
        _columns.push_back(std::move(chunk));
    }

    size_t num_columns() const { return _columns.size(); }
    size_t num_rows() const { return _metadata.num_rows; }
};

/**
 * Columnar storage configuration options
 */
struct columnar_config {
    uint32_t row_group_size = 10000;              // Rows per row group (tune for workload)
    columnar_compression_codec default_compression = columnar_compression_codec::zstd;
    bool enable_statistics = true;                // Collect column statistics
    bool enable_dictionary_encoding = true;       // Auto-detect dict encoding opportunities
    uint32_t dictionary_threshold = 1000;         // Max distinct values for dict encoding
    bool enable_delta_encoding = true;            // Enable delta encoding for sequences
    bool enable_bitpacking = true;                // Enable bit-packing for small integers

    // SIMD and vectorization
    bool enable_vectorized_scan = true;           // Use SIMD for scans
    uint32_t vector_size = 256;                   // Vector batch size (power of 2)

    // Performance tuning
    bool enable_parallel_column_read = true;      // Read columns in parallel
    uint32_t max_parallel_columns = 8;            // Max columns to read in parallel
};

} // namespace sstables
