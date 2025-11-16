/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#include "cdc/deduplication_table.hh"
#include "schema/schema_builder.hh"
#include "types/types.hh"
#include "db/system_keyspace.hh"

namespace cdc {

schema_ptr cdc_deduplication_table_schema() {
    static thread_local auto schema = [] {
        schema_builder builder(
            generate_legacy_id(db::system_keyspace::NAME, CDC_DEDUPLICATION_TABLE),
            db::system_keyspace::NAME,
            CDC_DEDUPLICATION_TABLE,
            // partition key
            {{"entry_id", uuid_type}},
            // clustering key
            {},
            // regular columns
            {
                {"written_at", timestamp_type},
                {"stream_id", bytes_type},
                {"partition_key", bytes_type}
            },
            // static columns
            {},
            // regular column name type
            utf8_type,
            // comment
            "CDC deduplication tracking table for exactly-once semantics"
        );

        // Set default TTL to 7 days (604800 seconds)
        // This can be overridden via configuration
        builder.set_default_time_to_live(std::chrono::seconds(604800));

        // Use LeveledCompactionStrategy for good read performance
        // since we'll be querying this table frequently
        builder.set_compaction_strategy(sstables::compaction_strategy_type::leveled);

        // Set gc_grace_seconds to match TTL
        builder.set_gc_grace_seconds(604800);

        // Enable caching for better read performance
        builder.set_caching_options(caching_options::get_disabled_caching_options()
            .set_keys_cache(cache_temperature::HOT)
            .set_rows_cache(cache_temperature::HOT));

        return builder.build();
    }();

    return schema;
}

} // namespace cdc
