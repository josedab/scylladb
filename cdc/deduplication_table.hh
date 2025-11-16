/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

/*
 * Schema definition for the CDC deduplication system table.
 * This table tracks CDC entries to prevent duplicates and ensure exactly-once semantics.
 */

#pragma once

#include "schema/schema_fwd.hh"

namespace cdc {

// Returns the schema for the CDC deduplication table
// This table stores entry IDs to detect and prevent duplicate CDC writes
schema_ptr cdc_deduplication_table_schema();

// Table name constant
inline constexpr const char* CDC_DEDUPLICATION_TABLE = "cdc_deduplication";

} // namespace cdc
