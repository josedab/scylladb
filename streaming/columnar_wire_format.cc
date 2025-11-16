/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: (LicenseRef-ScyllaDB-Source-Available-1.0 and Apache-2.0)
 */

#include "streaming/columnar_wire_format.hh"
#include "schema/schema.hh"
#include "mutation/mutation_fragment.hh"
#include "bytes_ostream.hh"
#include <seastar/core/print.hh>

namespace streaming {

columnar_batch columnar_serializer::serialize_batch(
        const std::vector<mutation_fragment>& fragments,
        schema_ptr schema) {

    columnar_batch batch;
    batch.row_count = static_cast<uint32_t>(fragments.size());
    batch.table_id = schema->id();
    batch.column_count = static_cast<uint32_t>(schema->all_columns().size());

    // For each column in the schema
    for (const auto& col_def : schema->all_columns()) {
        column_batch col_batch;
        col_batch.column_name = to_bytes(col_def.name_as_text());
        col_batch.present.reserve(fragments.size());

        bytes_ostream values_stream;

        // Gather values from all fragments
        for (const auto& fragment : fragments) {
            if (!fragment.is_clustering_row()) {
                col_batch.present.push_back(false);
                continue;
            }

            auto& row = fragment.as_clustering_row();
            const auto* cell = row.cells().find_cell(col_def.id);

            if (cell && cell->is_live(*schema, col_def, row.timestamp())) {
                col_batch.present.push_back(true);
                col_batch.value_count++;

                // Serialize value with length prefix
                auto value = cell->value().linearize();
                write_vint(values_stream.write_place_holder(0), value.size());
                values_stream.write(value);
                col_batch.total_size += value.size();
            } else {
                col_batch.present.push_back(false);
            }
        }

        col_batch.values = values_stream.linearize();
        batch.uncompressed_size += col_batch.total_size;
        batch.columns.push_back(std::move(col_batch));
    }

    return batch;
}

std::vector<mutation_fragment> columnar_serializer::deserialize_batch(
        const columnar_batch& batch,
        schema_ptr schema) {

    std::vector<mutation_fragment> fragments;
    fragments.reserve(batch.row_count);

    // This is a simplified implementation
    // Full implementation would reconstruct mutation_fragments from columnar data
    // For now, we'll throw as this requires more complex schema reconstruction

    throw std::runtime_error("Columnar deserialization not yet fully implemented");
}

float columnar_serializer::estimate_compression_ratio(const columnar_batch& batch) const {
    if (batch.compressed_size == 0 || batch.uncompressed_size == 0) {
        return 1.0f;
    }
    return static_cast<float>(batch.uncompressed_size) / static_cast<float>(batch.compressed_size);
}

column_batch columnar_serializer::serialize_column(
        const std::vector<mutation_fragment>& fragments,
        const column_definition& col_def) {

    column_batch col_batch;
    col_batch.column_name = to_bytes(col_def.name_as_text());
    col_batch.present.reserve(fragments.size());

    bytes_ostream values_stream;

    for (const auto& fragment : fragments) {
        if (!fragment.is_clustering_row()) {
            col_batch.present.push_back(false);
            continue;
        }

        auto& row = fragment.as_clustering_row();
        // Simplified cell access
        col_batch.present.push_back(false);
    }

    col_batch.values = values_stream.linearize();
    return col_batch;
}

void columnar_serializer::write_vint(bytes::iterator& out, uint64_t value) {
    // Variable-length integer encoding (similar to protobuf varint)
    while (value >= 0x80) {
        *out++ = static_cast<uint8_t>((value & 0x7F) | 0x80);
        value >>= 7;
    }
    *out++ = static_cast<uint8_t>(value);
}

uint64_t columnar_serializer::read_vint(bytes::const_iterator& in) {
    uint64_t value = 0;
    int shift = 0;
    uint8_t byte;

    do {
        byte = *in++;
        value |= static_cast<uint64_t>(byte & 0x7F) << shift;
        shift += 7;
    } while (byte & 0x80);

    return value;
}

std::vector<bytes> columnar_stream_chunk::create_chunks(const columnar_batch& batch) {
    std::vector<bytes> chunks;

    // Serialize batch header
    bytes_ostream header_stream;
    // Write batch metadata
    // This is simplified - full implementation would write complete header

    // Chunk the column data
    for (const auto& col : batch.columns) {
        if (col.values.size() <= CHUNK_SIZE) {
            chunks.push_back(col.values);
        } else {
            // Split large columns into chunks
            size_t offset = 0;
            while (offset < col.values.size()) {
                size_t chunk_size = std::min(CHUNK_SIZE, col.values.size() - offset);
                chunks.push_back(bytes(col.values.begin() + offset,
                                      col.values.begin() + offset + chunk_size));
                offset += chunk_size;
            }
        }
    }

    return chunks;
}

columnar_batch columnar_stream_chunk::reassemble_chunks(const std::vector<bytes>& chunks) {
    columnar_batch batch;

    // Simplified reassembly
    // Full implementation would parse headers and reconstruct complete batch

    return batch;
}

} // namespace streaming
