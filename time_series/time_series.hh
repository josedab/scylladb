/*
 * Copyright (C) 2024-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#pragma once

// Main header for time-series optimizations
// This header provides a convenient single include for all time-series features

#include "time_series/downsampling_engine.hh"
#include "time_series/retention_manager.hh"
#include "time_series/enhanced_twcs.hh"
#include "time_series/query_optimizer.hh"
#include "time_series/functions.hh"
#include "time_series/table_metadata.hh"

namespace time_series {

// Version information
constexpr int MAJOR_VERSION = 1;
constexpr int MINOR_VERSION = 0;
constexpr int PATCH_VERSION = 0;

} // namespace time_series
