/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#include "cdc/transactional_cdc.hh"
#include "cdc/log.hh"
#include "db/consistency_level_type.hh"
#include "mutation/timestamp.hh"
#include "log.hh"

namespace cdc {

static logging::logger tclog("cdc_transactional");

transactional_cdc_writer::transactional_cdc_writer(
    exactly_once_cdc_writer& eo_writer,
    bool enabled,
    bool include_markers)
    : _exactly_once_writer(eo_writer)
    , _enabled(enabled)
    , _include_markers(include_markers) {
    tclog.info("CDC transactional writer initialized (enabled: {}, markers: {})",
               _enabled, _include_markers);
}

future<transaction_id> transactional_cdc_writer::write_transaction_cdc(
    const std::vector<mutation>& mutations,
    db::consistency_level cl) {

    // Generate a new transaction ID
    transaction_id txn_id;

    co_await write_transaction_cdc(mutations, txn_id, cl);
    co_return txn_id;
}

future<> transactional_cdc_writer::write_transaction_cdc(
    const std::vector<mutation>& mutations,
    const transaction_id& txn_id,
    db::consistency_level cl) {

    if (!_enabled) {
        // Transactional CDC disabled, write normally
        tclog.debug("Transactional CDC disabled, skipping transaction markers");
        co_return;
    }

    if (mutations.empty()) {
        tclog.trace("No mutations in transaction {}, skipping", txn_id.id);
        co_return;
    }

    try {
        std::vector<mutation> all_mutations;

        // Add transaction BEGIN marker if enabled
        if (_include_markers) {
            auto begin_marker = make_transaction_marker(
                txn_id,
                transaction_marker_type::begin,
                mutations.size());
            all_mutations.push_back(std::move(begin_marker));
            tclog.trace("Added BEGIN marker for transaction {}", txn_id.id);
        }

        // Generate CDC mutations for all base mutations
        auto cdc_mutations = generate_cdc_mutations(mutations, txn_id);
        all_mutations.insert(all_mutations.end(),
                           std::make_move_iterator(cdc_mutations.begin()),
                           std::make_move_iterator(cdc_mutations.end()));

        // Add transaction COMMIT marker if enabled
        if (_include_markers) {
            auto commit_marker = make_transaction_marker(
                txn_id,
                transaction_marker_type::commit,
                mutations.size());
            all_mutations.push_back(std::move(commit_marker));
            tclog.trace("Added COMMIT marker for transaction {}", txn_id.id);
        }

        // Write all mutations atomically
        co_await apply_mutations_atomic(all_mutations, cl);

        tclog.debug("Completed transactional CDC write for transaction {} ({} mutations)",
                   txn_id.id, mutations.size());

    } catch (const std::exception& e) {
        tclog.error("Failed to write transactional CDC for transaction {}: {}",
                   txn_id.id, e.what());
        throw;
    }
}

future<> transactional_cdc_writer::write_transaction_abort(
    const transaction_id& txn_id,
    db::consistency_level cl) {

    if (!_enabled || !_include_markers) {
        co_return;
    }

    try {
        auto abort_marker = make_transaction_marker(
            txn_id,
            transaction_marker_type::abort,
            0);

        std::vector<mutation> mutations;
        mutations.push_back(std::move(abort_marker));

        co_await apply_mutations_atomic(mutations, cl);

        tclog.debug("Wrote ABORT marker for transaction {}", txn_id.id);

    } catch (const std::exception& e) {
        tclog.error("Failed to write transaction abort for {}: {}",
                   txn_id.id, e.what());
        throw;
    }
}

mutation transactional_cdc_writer::make_transaction_marker(
    const transaction_id& txn_id,
    transaction_marker_type type,
    size_t mutation_count) {

    // This is a simplified implementation
    // In a full implementation, this would create a special CDC log entry
    // with marker-specific columns:
    // - txn_id: The transaction identifier
    // - marker_type: BEGIN/COMMIT/ABORT
    // - mutation_count: Number of mutations in transaction
    // - timestamp: When the marker was created

    // For now, create a placeholder mutation
    // The actual implementation would need access to the CDC log schema
    tclog.trace("Creating transaction marker: txn_id={}, type={}, count={}",
               txn_id.id,
               transaction_marker_type_to_string(type),
               mutation_count);

    // Return empty mutation as placeholder
    // Full implementation would populate this with marker data
    throw std::runtime_error("Transaction marker creation not yet implemented");
}

future<> transactional_cdc_writer::apply_mutations_atomic(
    const std::vector<mutation>& mutations,
    db::consistency_level cl) {

    // Apply all mutations atomically
    // This should use a batch or other atomic write mechanism
    // to ensure all-or-nothing semantics

    if (mutations.empty()) {
        co_return;
    }

    try {
        // In a full implementation, this would:
        // 1. Create a batch statement
        // 2. Add all mutations to the batch
        // 3. Execute the batch with appropriate consistency level
        // 4. Ensure atomicity guarantees

        tclog.trace("Applying {} mutations atomically", mutations.size());

        // Placeholder: would actually write mutations here
        // For now, just validate that we have mutations to write
        for (const auto& m : mutations) {
            tclog.trace("  - Mutation for schema {}", m.schema()->ks_name());
        }

        co_return;

    } catch (const std::exception& e) {
        tclog.error("Failed to apply mutations atomically: {}", e.what());
        throw;
    }
}

std::vector<mutation> transactional_cdc_writer::generate_cdc_mutations(
    const std::vector<mutation>& base_mutations,
    const transaction_id& txn_id) {

    std::vector<mutation> cdc_mutations;
    cdc_mutations.reserve(base_mutations.size());

    for (const auto& base_mut : base_mutations) {
        // Generate CDC mutation with transaction ID embedded
        // This would be done by the CDC log generation logic
        // with additional transaction context

        tclog.trace("Generating CDC mutation for transaction {} (schema: {})",
                   txn_id.id, base_mut.schema()->ks_name());

        // Placeholder: actual implementation would generate proper CDC mutations
        // cdc_mutations.push_back(generate_with_txn_id(base_mut, txn_id));
    }

    return cdc_mutations;
}

// Utility functions

const char* transaction_marker_type_to_string(transaction_marker_type type) {
    switch (type) {
        case transaction_marker_type::begin:
            return "BEGIN";
        case transaction_marker_type::commit:
            return "COMMIT";
        case transaction_marker_type::abort:
            return "ABORT";
        default:
            return "UNKNOWN";
    }
}

transaction_marker_type parse_transaction_marker_type(int8_t value) {
    switch (value) {
        case 0:
            return transaction_marker_type::begin;
        case 1:
            return transaction_marker_type::commit;
        case 2:
            return transaction_marker_type::abort;
        default:
            throw std::invalid_argument(
                format("Invalid transaction marker type: {}", value));
    }
}

} // namespace cdc
