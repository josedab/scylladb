/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.0 and Apache-2.0)
 */

#pragma once

#include <vector>
#include <cstdint>
#include "bytes.hh"
#include "schema/schema_fwd.hh"
#include "mutation/mutation_fragment.hh"
#include "utils/UUID.hh"

namespace streaming {

/**
 * Columnar batch format for efficient streaming
 *
 * Groups same columns together to improve compression ratios
 * and reduce serialization overhead. This is particularly effective
 * for sequential data where column values follow patterns.
 */
struct column_batch {
    bytes column_name;
    uint32_t value_count = 0;

    // Presence bitmap (1 bit per row indicating if value is present)
    std::vector<bool> present;

    // Actual values (only for present rows, length-prefixed)
    bytes values;

    // Statistics for compression optimization
    uint64_t total_size = 0;
    uint64_t compressed_size = 0;
};

struct columnar_batch {
    uint32_t row_count = 0;

    // Schema metadata
    utils::UUID table_id;
    uint32_t column_count = 0;

    // Column data arrays
    std::vector<column_batch> columns;

    // Metadata
    uint64_t uncompressed_size = 0;
    uint64_t compressed_size = 0;
};

/**
 * Serializer for converting row-oriented data to columnar format
 */
class columnar_serializer {
public:
    /**
     * Serialize a batch of clustering rows into columnar format
     *
     * @param rows Vector of clustering rows to serialize
     * @param schema Schema for the table
     * @return Columnar batch ready for transmission
     */
    columnar_batch serialize_batch(
        const std::vector<mutation_fragment>& fragments,
        schema_ptr schema);

    /**
     * Deserialize columnar batch back to row format
     *
     * @param batch Columnar batch to deserialize
     * @param schema Schema for reconstruction
     * @return Vector of mutation fragments
     */
    std::vector<mutation_fragment> deserialize_batch(
        const columnar_batch& batch,
        schema_ptr schema);

    /**
     * Estimate compression ratio for a batch
     *
     * @param batch Batch to analyze
     * @return Estimated compression ratio (>1 means compression benefit)
     */
    float estimate_compression_ratio(const columnar_batch& batch) const;

private:
    /**
     * Serialize a single column across all rows
     */
    column_batch serialize_column(
        const std::vector<mutation_fragment>& fragments,
        const column_definition& col_def);

    /**
     * Write variable-length integer to output stream
     */
    void write_vint(bytes::iterator& out, uint64_t value);

    /**
     * Read variable-length integer from input stream
     */
    uint64_t read_vint(bytes::const_iterator& in);
};

/**
 * Chunk-based streaming with columnar format
 */
class columnar_stream_chunk {
    static constexpr size_t CHUNK_SIZE = 1024 * 1024;  // 1MB chunks
    static constexpr size_t MAX_BATCH_ROWS = 1000;     // Max rows per batch

public:
    /**
     * Create streaming chunks from columnar batches
     *
     * @param batch Columnar batch to chunk
     * @return Vector of chunks ready for transmission
     */
    std::vector<bytes> create_chunks(const columnar_batch& batch);

    /**
     * Reassemble chunks into columnar batch
     *
     * @param chunks Vector of received chunks
     * @return Reconstructed columnar batch
     */
    columnar_batch reassemble_chunks(const std::vector<bytes>& chunks);
};

} // namespace streaming
