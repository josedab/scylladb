/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

/*
 * This module provides transactional CDC capabilities, allowing multiple CDC entries
 * to be grouped together as part of a single transaction. This ensures that consumers
 * can process related changes atomically.
 *
 * Key features:
 * - Transaction markers (BEGIN, COMMIT, ABORT) in CDC log
 * - Atomic batch writes for all mutations in a transaction
 * - Transaction ID tracking for correlation
 * - Consumer library support for transactional processing
 */

#pragma once

#include <vector>
#include <seastar/core/future.hh>
#include "mutation/mutation.hh"
#include "utils/UUID.hh"
#include "cdc/exactly_once.hh"

namespace db {
    enum class consistency_level : uint8_t;
}

namespace cdc {

// Type of transaction marker
enum class transaction_marker_type : int8_t {
    begin = 0,      // Transaction start marker
    commit = 1,     // Transaction commit marker
    abort = 2,      // Transaction abort/rollback marker
};

// Transaction identifier
struct transaction_id {
    utils::UUID id;
    api::timestamp_type timestamp;

    transaction_id()
        : id(utils::UUID_gen::get_time_UUID())
        , timestamp(api::new_timestamp()) {}

    explicit transaction_id(utils::UUID txn_id)
        : id(txn_id)
        , timestamp(api::new_timestamp()) {}

    transaction_id(utils::UUID txn_id, api::timestamp_type ts)
        : id(txn_id)
        , timestamp(ts) {}

    bool operator==(const transaction_id& other) const {
        return id == other.id;
    }

    bool operator!=(const transaction_id& other) const {
        return !(*this == other);
    }
};

// Transaction marker data
struct transaction_marker {
    transaction_id txn_id;
    transaction_marker_type type;
    size_t mutation_count;  // Number of mutations in this transaction
    api::timestamp_type created_at;

    transaction_marker(transaction_id id, transaction_marker_type t, size_t count = 0)
        : txn_id(id)
        , type(t)
        , mutation_count(count)
        , created_at(api::new_timestamp()) {}
};

// Writer for transactional CDC entries
class transactional_cdc_writer {
    exactly_once_cdc_writer& _exactly_once_writer;
    bool _enabled;
    bool _include_markers;

public:
    transactional_cdc_writer(exactly_once_cdc_writer& eo_writer,
                            bool enabled = true,
                            bool include_markers = true);

    // Write CDC entries for all mutations in a transaction
    // Returns the transaction ID used
    future<transaction_id> write_transaction_cdc(
        const std::vector<mutation>& mutations,
        db::consistency_level cl);

    // Write CDC entries for a transaction with explicit transaction ID
    // Useful for distributed transactions
    future<> write_transaction_cdc(
        const std::vector<mutation>& mutations,
        const transaction_id& txn_id,
        db::consistency_level cl);

    // Write a transaction abort marker
    // Called when a transaction is rolled back
    future<> write_transaction_abort(
        const transaction_id& txn_id,
        db::consistency_level cl);

    // Check if transactional CDC is enabled
    bool is_enabled() const { return _enabled; }
    void set_enabled(bool enabled) { _enabled = enabled; }

    bool markers_enabled() const { return _include_markers; }
    void set_markers_enabled(bool enabled) { _include_markers = enabled; }

private:
    // Create a transaction marker mutation
    mutation make_transaction_marker(
        const transaction_id& txn_id,
        transaction_marker_type type,
        size_t mutation_count = 0);

    // Write all mutations and markers atomically
    future<> apply_mutations_atomic(
        const std::vector<mutation>& mutations,
        db::consistency_level cl);

    // Generate CDC mutations for all base mutations
    std::vector<mutation> generate_cdc_mutations(
        const std::vector<mutation>& base_mutations,
        const transaction_id& txn_id);
};

// Utility functions

// Convert transaction marker type to string
const char* transaction_marker_type_to_string(transaction_marker_type type);

// Parse transaction marker type from integer
transaction_marker_type parse_transaction_marker_type(int8_t value);

} // namespace cdc

// Hash support for transaction_id
namespace std {
    template<>
    struct hash<cdc::transaction_id> {
        size_t operator()(const cdc::transaction_id& txn_id) const {
            return std::hash<utils::UUID>{}(txn_id.id);
        }
    };
}
