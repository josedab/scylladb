/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#pragma once

#include "columnar_storage.hh"
#include "sstables.hh"
#include "compress.hh"
#include <seastar/core/file.hh>
#include <seastar/core/iostream.hh>
#include <vector>
#include <memory>
#include <optional>

namespace sstables {

/**
 * Column projection - specifies which columns to read
 */
struct column_projection {
    std::vector<uint32_t> column_ids;  // Column IDs to read
    bool is_full_projection{false};     // Read all columns

    static column_projection all_columns() {
        column_projection proj;
        proj.is_full_projection = true;
        return proj;
    }

    static column_projection specific_columns(std::vector<uint32_t> ids) {
        column_projection proj;
        proj.column_ids = std::move(ids);
        proj.is_full_projection = false;
        return proj;
    }
};

/**
 * Row group filter - predicate pushdown to skip row groups
 */
struct row_group_filter {
    struct predicate {
        uint32_t column_id;
        enum class op_type { EQ, NE, LT, LE, GT, GE, IN, NOT_IN } op;
        bytes value;
        std::vector<bytes> values;  // For IN/NOT_IN
    };

    std::vector<predicate> predicates;

    /**
     * Evaluate if a row group matches the filter
     */
    bool matches(const row_group_metadata& rg_meta) const;
};

/**
 * Columnar SSTable Reader
 *
 * Reads columnar SSTables with support for:
 * - Column projection (read only needed columns)
 * - Row group filtering (skip row groups via statistics)
 * - Vectorized batch reading
 */
class columnar_reader {
private:
    schema_ptr _schema;
    columnar_config _config;
    columnar_metadata _metadata;

    // File handles
    seastar::file _column_data_file;
    seastar::file _column_index_file;
    seastar::file _column_metadata_file;

    // Input streams
    seastar::input_stream<char> _data_stream;

    // Current read state
    size_t _current_row_group_idx{0};
    std::unique_ptr<row_group> _current_row_group;

    // Projection and filtering
    column_projection _projection;
    std::optional<row_group_filter> _filter;

    /**
     * Load metadata from file
     */
    seastar::future<> load_metadata();

    /**
     * Load a specific row group
     */
    seastar::future<std::unique_ptr<row_group>> load_row_group(size_t index);

    /**
     * Load a specific column chunk from row group
     */
    seastar::future<column_chunk> load_column_chunk(
        const row_group_metadata& rg_meta,
        const column_chunk_metadata& col_meta);

    /**
     * Decompress a column chunk
     */
    bytes decompress_column(
        const bytes& compressed,
        columnar_compression_codec codec,
        size_t uncompressed_size);

    /**
     * Decode a column chunk
     */
    bytes decode_column(
        const bytes& encoded,
        columnar_encoding_type encoding);

    /**
     * Check if row group should be skipped based on filter
     */
    bool should_skip_row_group(const row_group_metadata& rg_meta) const;

public:
    columnar_reader(
        schema_ptr schema,
        const columnar_config& config = columnar_config())
        : _schema(std::move(schema))
        , _config(config) {
        _metadata.schema = _schema;
    }

    /**
     * Open SSTable files for reading
     */
    seastar::future<> open(
        const seastar::sstring& data_file,
        const seastar::sstring& index_file,
        const seastar::sstring& metadata_file);

    /**
     * Set column projection (which columns to read)
     */
    void set_projection(column_projection projection) {
        _projection = std::move(projection);
    }

    /**
     * Set row group filter for predicate pushdown
     */
    void set_filter(row_group_filter filter) {
        _filter = std::move(filter);
    }

    /**
     * Read next batch of rows
     *
     * Returns a row group containing only projected columns.
     * Returns nullptr when no more data.
     */
    seastar::future<std::unique_ptr<row_group>> read_next_batch();

    /**
     * Seek to a specific row group
     */
    seastar::future<> seek_to_row_group(size_t index);

    /**
     * Close files and cleanup
     */
    seastar::future<> close();

    /**
     * Get metadata
     */
    const columnar_metadata& metadata() const { return _metadata; }

    /**
     * Get total number of row groups
     */
    size_t num_row_groups() const { return _metadata.row_groups.size(); }

    /**
     * Get total rows in SSTable
     */
    uint64_t total_rows() const { return _metadata.total_rows; }
};

/**
 * Implementation of columnar_reader methods
 */

inline bool row_group_filter::matches(const row_group_metadata& rg_meta) const {
    // For each predicate, check if row group can be skipped

    for (const auto& pred : predicates) {
        // Find column metadata
        auto it = std::find_if(
            rg_meta.columns.begin(),
            rg_meta.columns.end(),
            [&](const column_chunk_metadata& col) {
                return col.column_id == pred.column_id;
            });

        if (it == rg_meta.columns.end()) {
            continue;  // Column not in this row group (shouldn't happen)
        }

        const auto& stats = it->stats;

        // Use min/max statistics for filtering
        switch (pred.op) {
        case predicate::op_type::EQ:
            // If value is outside [min, max], skip
            if (!stats.min_value.empty() && pred.value < stats.min_value) {
                return false;
            }
            if (!stats.max_value.empty() && pred.value > stats.max_value) {
                return false;
            }
            break;

        case predicate::op_type::LT:
            // If min >= value, skip
            if (!stats.min_value.empty() && stats.min_value >= pred.value) {
                return false;
            }
            break;

        case predicate::op_type::GT:
            // If max <= value, skip
            if (!stats.max_value.empty() && stats.max_value <= pred.value) {
                return false;
            }
            break;

        case predicate::op_type::LE:
            // If min > value, skip
            if (!stats.min_value.empty() && stats.min_value > pred.value) {
                return false;
            }
            break;

        case predicate::op_type::GE:
            // If max < value, skip
            if (!stats.max_value.empty() && stats.max_value < pred.value) {
                return false;
            }
            break;

        default:
            // Cannot filter other predicates with min/max
            break;
        }
    }

    return true;  // Row group might contain matching rows
}

inline bool columnar_reader::should_skip_row_group(
    const row_group_metadata& rg_meta) const {

    if (!_filter) {
        return false;  // No filter, don't skip
    }

    return !_filter->matches(rg_meta);
}

inline bytes columnar_reader::decompress_column(
    const bytes& compressed,
    columnar_compression_codec codec,
    size_t uncompressed_size) {

    // For now, assume no compression
    // TODO: Integrate with ScyllaDB decompression

    switch (codec) {
    case columnar_compression_codec::none:
        return compressed;
    default:
        // TODO: Implement decompression
        return compressed;
    }
}

inline bytes columnar_reader::decode_column(
    const bytes& encoded,
    columnar_encoding_type encoding) {

    // For now, only support plain encoding
    // TODO: Implement dictionary, delta, RLE, bitpacking decoding

    switch (encoding) {
    case columnar_encoding_type::plain:
        return encoded;
    default:
        return encoded;
    }
}

} // namespace sstables
