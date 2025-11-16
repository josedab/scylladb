# RFC 0010: Cost-Based Query Optimization - Implementation Guide

## Overview

This document describes the initial implementation of the cost-based query optimization framework for ScyllaDB, as specified in RFC 0010.

## Implementation Status

**Phase**: Foundation (Phase 1 - Statistics Infrastructure)

The current implementation provides the foundational components for cost-based query optimization:

1. **Statistics Framework** - Data structures for storing table and column statistics
2. **Statistics Collection** - Infrastructure for collecting query optimization statistics
3. **Cost Model** - Framework for estimating query execution costs
4. **Configuration** - Runtime configuration options for query optimization features

## Architecture

### Core Components

#### 1. Statistics Framework (`query/statistics.hh`)

Defines data structures for storing statistics:

- `histogram_bucket` - Stores value distribution in histogram buckets
- `column_statistics` - Per-column statistics including:
  - Distinct count (cardinality)
  - Null ratio
  - Min/max values
  - Histogram for value distribution
- `table_statistics` - Per-table statistics including:
  - Row count
  - Total size in bytes
  - Per-column statistics map
  - Last update timestamp
- `statistics_store` - Central store for all table statistics

#### 2. Statistics Collector (`query/statistics_collector.hh`)

Provides infrastructure for collecting statistics:

- `statistics_collector` - Main collector class
  - Samples rows from tables
  - Computes column cardinality estimates
  - Builds histograms for value distributions
  - Tracks null ratios
  - Estimates total row counts

Configuration via `statistics_collection_config`:
- Sample size (default: 100,000 rows)
- Histogram bucket count (default: 100 buckets)
- Auto-update settings

#### 3. Cost Model (`query/cost_model.hh`)

Framework for estimating query costs:

- `cost_model` - Cost estimation class
  - Estimates scan costs (table and index)
  - Estimates join costs (nested loop, hash, merge)
  - Estimates filter selectivity
  - Computes result cardinality

Cost components:
- I/O cost (page reads/writes)
- CPU cost (row processing)
- Memory cost (buffering)
- Network cost (distributed queries)

Supported operations:
- Table scans with filters
- Index scans
- Joins (nested loop, hash, merge, index)
- Filter selectivity estimation

### Configuration Options

New configuration options in `scylla.yaml`:

```yaml
# Enable query optimization features
query_optimization_enabled: false

# Statistics collection
query_statistics_enabled: false
query_statistics_auto_update: false
query_statistics_update_interval_hours: 24
query_statistics_sample_size: 100000

# Cost-based optimization
cost_based_optimization_enabled: false
join_reordering_enabled: false
index_selection_enabled: false

# Adaptive execution
adaptive_execution_enabled: false
adaptive_execution_reoptimize_threshold: 2.0
```

## Usage

### Enabling Statistics Collection

To enable statistics collection, add to `scylla.yaml`:

```yaml
query_optimization_enabled: true
query_statistics_enabled: true
query_statistics_auto_update: true
```

### Programmatic Usage

#### Collecting Statistics

```cpp
#include "query/statistics_collector.hh"

// Create collector
query::statistics_collection_config config{
    .enabled = true,
    .sample_size = 100000,
    .histogram_buckets = 100
};
query::statistics_collector collector(db, config);

// Collect statistics for a table
auto stats = co_await collector.collect_table_stats(table_id);

// Update statistics store
co_await collector.update_table_stats(table_id);

// Access statistics
const auto* table_stats = collector.get_stats_store().get_table_stats(table_id);
if (table_stats) {
    std::cout << "Row count: " << table_stats->row_count << "\n";
}
```

#### Using the Cost Model

```cpp
#include "query/cost_model.hh"

query::cost_model cost_model;

// Estimate table scan cost
std::vector<query::filter_expression> filters;
filters.push_back(query::filter_expression{
    .column_name = "user_id",
    .op = query::filter_op::eq
});

auto scan_cost = cost_model.estimate_scan_cost(table_stats, filters);
std::cout << "Scan cost: " << scan_cost.total() << "\n";

// Estimate selectivity
auto selectivity = cost_model.estimate_selectivity(filters, table_stats);
std::cout << "Selectivity: " << selectivity << "\n";

// Estimate result cardinality
auto cardinality = cost_model.estimate_result_cardinality(table_stats, filters);
std::cout << "Expected rows: " << cardinality << "\n";
```

## File Organization

### New Files

**Headers:**
- `query/statistics.hh` - Statistics data structures
- `query/statistics_collector.hh` - Statistics collection interface
- `query/cost_model.hh` - Cost estimation interface

**Implementation:**
- `query/statistics_collector.cc` - Statistics collector implementation
- `query/cost_model.cc` - Cost model implementation

**Configuration:**
- `db/config.hh` - Configuration option declarations
- `db/config.cc` - Configuration option definitions

**Build:**
- `CMakeLists.txt` - Build system integration

## Current Limitations

This is a foundational implementation with the following limitations:

1. **Statistics Collection** - Placeholder implementation:
   - Actual row sampling not yet implemented
   - HyperLogLog cardinality estimation not yet implemented
   - Integration with storage layer pending

2. **Cost Model** - Basic implementation:
   - Simple cost formulas (can be tuned)
   - No network cost estimation for distributed queries
   - No index-specific cost modeling

3. **Query Optimizer** - Not yet implemented:
   - Logical plan generation pending
   - Physical plan enumeration pending
   - Join reordering pending
   - Index selection pending

4. **Adaptive Execution** - Not yet implemented:
   - Runtime statistics collection pending
   - Plan re-optimization pending

## Next Steps (Future Phases)

### Phase 2: Enhanced Statistics (Months 5-8)
- Implement actual row sampling using reservoir sampling
- Integrate HyperLogLog for cardinality estimation
- Connect to storage layer for real table access
- Add index selectivity statistics
- Implement statistics persistence

### Phase 3: Query Optimizer (Months 9-14)
- Logical plan representation
- Logical optimization rules (predicate pushdown, projection pruning)
- Physical plan enumeration
- Join reordering using dynamic programming
- Index selection heuristics
- Plan caching

### Phase 4: Adaptive Execution (Months 15-20)
- Runtime statistics collection
- Cardinality feedback loop
- Plan re-optimization on estimation errors
- Performance monitoring and tuning

## Testing

### Unit Tests (To be implemented)

```cpp
// Test statistics collection
BOOST_AUTO_TEST_CASE(test_statistics_collection) {
    // Test histogram building
    // Test cardinality estimation
    // Test selectivity estimation
}

// Test cost model
BOOST_AUTO_TEST_CASE(test_cost_estimation) {
    // Test scan cost estimation
    // Test join cost estimation
    // Test selectivity estimation
}
```

### Integration Tests (To be implemented)

- End-to-end statistics collection
- Cost estimation accuracy validation
- Query plan selection validation
- Performance regression tests

## Performance Impact

**Current**: Minimal - features disabled by default

**Expected** (when fully implemented):
- Statistics collection: ~1-2% overhead during collection
- Query planning: ~5-10ms additional latency for complex queries
- Query execution: 10-100x improvement for complex analytical queries

## References

- [RFC 0010](./0010-cost-based-query-optimization.md) - Full RFC specification
- [PostgreSQL Cost Model](https://www.postgresql.org/docs/current/planner-stats.html)
- [Apache Calcite](https://calcite.apache.org/)

## Contributing

To extend this implementation:

1. Start with the TODO items in the implementation files
2. Add unit tests for new functionality
3. Update this documentation
4. Follow the existing code patterns and style
5. Ensure backward compatibility (features are opt-in)

## Questions and Support

For questions about this implementation:
- Review the RFC: `rfcs/0010-cost-based-query-optimization.md`
- Check the implementation files for TODO comments
- Consult the ScyllaDB architecture documentation
