/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#pragma once

#include "columnar_storage.hh"
#include "writer.hh"
#include "sstables.hh"
#include "compress.hh"
#include <seastar/core/file.hh>
#include <seastar/core/iostream.hh>
#include <vector>
#include <memory>

namespace sstables {

/**
 * Columnar SSTable Writer
 *
 * Converts row-oriented mutation fragments into columnar format.
 * Buffers rows in memory until row group is full, then writes
 * columns to disk.
 */
class columnar_writer {
private:
    schema_ptr _schema;
    columnar_config _config;
    columnar_metadata _metadata;

    // Current row group being built
    std::unique_ptr<row_group> _current_row_group;
    size_t _current_row_count{0};

    // File handles
    seastar::file _column_data_file;
    seastar::file _column_index_file;
    seastar::file _column_metadata_file;

    // Output streams
    seastar::output_stream<char> _data_stream;
    seastar::output_stream<char> _index_stream;

    // Statistics tracking
    uint64_t _total_rows_written{0};
    uint64_t _current_file_offset{0};

    /**
     * Initialize a new row group
     */
    void init_row_group();

    /**
     * Flush current row group to disk
     */
    seastar::future<> flush_row_group();

    /**
     * Compress a column chunk
     */
    bytes compress_column(const column_chunk& chunk, columnar_compression_codec codec);

    /**
     * Apply encoding to column data
     */
    bytes encode_column(const column_chunk& chunk, columnar_encoding_type encoding);

    /**
     * Collect statistics for a column chunk
     */
    column_statistics collect_statistics(const column_chunk& chunk);

    /**
     * Choose best compression codec for column
     */
    columnar_compression_codec choose_compression(const column_chunk& chunk);

    /**
     * Choose best encoding for column
     */
    columnar_encoding_type choose_encoding(const column_chunk& chunk);

    /**
     * Write metadata to file
     */
    seastar::future<> write_metadata();

public:
    columnar_writer(
        schema_ptr schema,
        const columnar_config& config = columnar_config())
        : _schema(std::move(schema))
        , _config(config) {
        _metadata.schema = _schema;
        _metadata.row_group_size = _config.row_group_size;
        init_row_group();
    }

    /**
     * Open output files for writing
     */
    seastar::future<> open(
        const seastar::sstring& data_file,
        const seastar::sstring& index_file,
        const seastar::sstring& metadata_file);

    /**
     * Consume a row and add to current row group
     */
    seastar::future<> consume_row(
        const clustering_row& row,
        const schema& s);

    /**
     * Consume partition start
     */
    seastar::future<> consume_partition_start(
        const partition_key& key,
        const schema& s);

    /**
     * Consume partition end
     */
    seastar::future<> consume_partition_end();

    /**
     * Finalize writing and close files
     */
    seastar::future<> close();

    /**
     * Get final metadata
     */
    const columnar_metadata& metadata() const { return _metadata; }

    /**
     * Get total rows written
     */
    uint64_t total_rows() const { return _total_rows_written; }
};

/**
 * Implementation of columnar_writer methods
 */

inline void columnar_writer::init_row_group() {
    row_group_metadata rg_metadata;
    rg_metadata.row_group_id = _metadata.row_groups.size();
    rg_metadata.num_rows = 0;
    rg_metadata.file_offset = _current_file_offset;

    _current_row_group = std::make_unique<row_group>(std::move(rg_metadata));
    _current_row_count = 0;

    // Initialize column chunks for all columns in schema
    for (const auto& col : _schema->all_columns()) {
        column_chunk_metadata col_metadata;
        col_metadata.column_id = col.id;
        col_metadata.column_name = col.name_as_text();
        col_metadata.column_type = col.type;
        col_metadata.encoding = columnar_encoding_type::plain;
        col_metadata.compression = _config.default_compression;

        _current_row_group->add_column(column_chunk(std::move(col_metadata)));
    }
}

inline columnar_compression_codec columnar_writer::choose_compression(
    const column_chunk& chunk) {

    if (!_config.enable_statistics) {
        return _config.default_compression;
    }

    // Heuristics for compression selection:
    // 1. Small chunks: LZ4 (fast)
    // 2. Numeric columns with low variance: Delta + ZSTD
    // 3. Low cardinality: Dictionary
    // 4. Default: ZSTD

    if (chunk.size() < 4096) {
        return columnar_compression_codec::lz4;
    }

    // For now, use default
    return _config.default_compression;
}

inline columnar_encoding_type columnar_writer::choose_encoding(
    const column_chunk& chunk) {

    if (!_config.enable_statistics) {
        return columnar_encoding_type::plain;
    }

    // Encoding selection heuristics
    // Will be enhanced with actual analysis

    return columnar_encoding_type::plain;
}

inline column_statistics columnar_writer::collect_statistics(
    const column_chunk& chunk) {

    column_statistics stats;
    stats.num_values = _current_row_count;
    stats.null_count = 0;
    stats.has_null = false;

    // Count nulls
    for (bool is_null : chunk.null_bitmap()) {
        if (is_null) {
            stats.null_count++;
            stats.has_null = true;
        }
    }

    // TODO: Collect min/max/sum/avg for numeric types
    // TODO: Collect distinct count estimation

    return stats;
}

inline bytes columnar_writer::encode_column(
    const column_chunk& chunk,
    columnar_encoding_type encoding) {

    // For now, only support plain encoding
    // TODO: Implement dictionary, delta, RLE, bitpacking

    switch (encoding) {
    case columnar_encoding_type::plain:
        return chunk.data();
    default:
        return chunk.data();
    }
}

inline bytes columnar_writer::compress_column(
    const column_chunk& chunk,
    columnar_compression_codec codec) {

    bytes uncompressed = chunk.data();

    // For now, return uncompressed (TODO: integrate with sstables compression)
    // Will use existing compression infrastructure in compress.hh

    switch (codec) {
    case columnar_compression_codec::none:
        return uncompressed;
    default:
        // TODO: Integrate with ScyllaDB compression
        return uncompressed;
    }
}

} // namespace sstables
