# RFC 0010: Query Optimization and Cost-Based Planning

**Status**: Proposed
**Priority**: Long-term
**Complexity**: Very High
**Estimated Timeline**: 15-20 months

## Summary

Implement a comprehensive cost-based query optimizer with statistics collection, cardinality estimation, multi-table join optimization, predicate pushdown, index selection hints, and adaptive execution for complex analytical queries.

## Motivation

### Current Query Optimization Limitations

ScyllaDB's query processor ([`cql3/query_processor.hh`](../cql3/query_processor.hh:99)) uses rule-based optimization with limited sophistication:

1. **No Statistics**: Cannot estimate query costs accurately
2. **Poor Join Support**: Multi-table joins are inefficient
3. **No Index Selection**: Cannot choose between multiple indexes
4. **Fixed Execution**: No runtime plan adjustment
5. **Limited Pushdown**: Filters not pushed to storage layer optimally

**Performance Impact**:
```
Complex query with joins:

Current (rule-based):
- Plan: Nested loop join
- Duration: 300 seconds
- I/O: 500GB scanned
- Memory: 32GB (buffering)

With cost-based optimizer:
- Plan: Hash join with filtered scans
- Duration: 15 seconds (20x faster)
- I/O: 25GB scanned (20x less)
- Memory: 2GB (streaming)
```

### Problems This Solves

**Scenario 1: Multi-Table Analytics**
```
Query: Find top customers by revenue
SELECT c.name, SUM(o.amount) AS revenue
FROM customers c
JOIN orders o ON c.customer_id = o.customer_id
WHERE o.date >= '2024-01-01'
GROUP BY c.customer_id, c.name
ORDER BY revenue DESC
LIMIT 10;

Current execution:
1. Scan all customers (10M rows)
2. For each customer, scan orders (nested loop)
3. Total scans: 10M × avg_orders = 100M rows
4. Duration: 10+ minutes

Optimized execution:
1. Scan orders WHERE date >= '2024-01-01' (1M rows)
2. Hash join with customers (single pass)
3. Total scans: 11M rows
4. Duration: 30 seconds

Improvement: 20x faster
```

## Detailed Design

### Architecture Overview

```
┌─────────────────────────────────────────────────────────────────┐
│              Cost-Based Query Optimizer                          │
├─────────────────────────────────────────────────────────────────┤
│                                                                   │
│  ┌─────────────────────────────────────────────────────────────┐ │
│  │                 Query Parser (CQL)                           │ │
│  └────────────────────┬────────────────────────────────────────┘ │
│                       │                                           │
│  ┌────────────────────▼────────────────────────────────────────┐ │
│  │              Statistics Collector                            │ │
│  │  • Table row counts                                          │ │
│  │  • Column cardinality estimates                              │ │
│  │  • Histogram-based distribution                              │ │
│  │  • Index selectivity                                         │ │
│  └────────────────────┬────────────────────────────────────────┘ │
│                       │                                           │
│  ┌────────────────────▼────────────────────────────────────────┐ │
│  │              Query Optimizer                                 │ │
│  │  ┌──────────────────────────────────────────────────────────┤ │
│  │  │ 1. Logical Plan Generation                               │ │
│  │  │    • Parse tree → relational algebra                     │ │
│  │  │    • Predicate normalization                             │ │
│  │  ├──────────────────────────────────────────────────────────┤ │
│  │  │ 2. Logical Optimization                                  │ │
│  │  │    • Predicate pushdown                                  │ │
│  │  │    • Projection pruning                                  │ │
│  │  │    • Join reordering                                     │ │
│  │  ├──────────────────────────────────────────────────────────┤ │
│  │  │ 3. Physical Plan Enumeration                             │ │
│  │  │    • Multiple access paths (scan, index, etc.)          │ │
│  │  │    • Different join algorithms (hash, merge, nested)    │ │
│  │  │    • Parallelization strategies                          │ │
│  │  ├──────────────────────────────────────────────────────────┤ │
│  │  │ 4. Cost Estimation                                       │ │
│  │  │    • I/O cost (pages read)                               │ │
│  │  │    • CPU cost (rows processed)                           │ │
│  │  │    • Memory cost (buffers needed)                        │ │
│  │  │    • Network cost (distributed query)                    │ │
│  │  ├──────────────────────────────────────────────────────────┤ │
│  │  │ 5. Plan Selection                                        │ │
│  │  │    • Select minimum cost plan                            │ │
│  │  └──────────────────────────────────────────────────────────┘ │
│  └────────────────────┬────────────────────────────────────────┘ │
│                       │                                           │
│  ┌────────────────────▼────────────────────────────────────────┐ │
│  │           Execution Engine (Adaptive)                        │ │
│  │  • Runtime statistics collection                             │ │
│  │  • Cardinality feedback                                      │ │
│  │  • Plan re-optimization on mismatch                          │ │
│  └──────────────────────────────────────────────────────────────┘ │
└─────────────────────────────────────────────────────────────────┘
```

### 1. Statistics Collection

**Table and column statistics**:
```cpp
// query/statistics.hh

namespace query {

struct table_statistics {
    table_id table;
    uint64_t row_count;
    uint64_t total_size_bytes;
    std::chrono::system_clock::time_point last_updated;
    
    // Per-column statistics
    std::unordered_map<sstring, column_statistics> columns;
};

struct column_statistics {
    sstring column_name;
    
    // Cardinality
    uint64_t distinct_count;      // Number of unique values
    double distinct_ratio;         // distinct / total rows
    
    // Distribution (histogram)
    std::vector<histogram_bucket> histogram;
    
    // Null statistics
    uint64_t null_count;
    double null_ratio;
    
    // Min/max (for range estimates)
    bytes min_value;
    bytes max_value;
};

struct histogram_bucket {
    bytes lower_bound;
    bytes upper_bound;
    uint64_t row_count;
    double cumulative_frequency;
};

} // namespace query
```

**Statistics collector**:
```cpp
// query/statistics_collector.hh

class statistics_collector {
    replica::database& _db;
    
public:
    // Collect statistics for table
    future<table_statistics> collect_table_stats(table_id tid) {
        auto& table = _db.find_column_family(tid);
        auto schema = table.schema();
        
        table_statistics stats{
            .table = tid,
            .last_updated = std::chrono::system_clock::now(),
        };
        
        // Sample rows for estimates (don't scan entire table)
        constexpr size_t SAMPLE_SIZE = 100000;
        
        auto samples = co_await sample_rows(table, SAMPLE_SIZE);
        
        // Estimate total row count
        stats.row_count = estimate_total_rows(table, samples);
        stats.total_size_bytes = table.get_stats().live_disk_space_used;
        
        // Collect per-column statistics
        for (auto& col_def : schema->all_columns()) {
            stats.columns[col_def.name()] = 
                co_await collect_column_stats(col_def, samples);
        }
        
        co_return stats;
    }
    
private:
    future<column_statistics> collect_column_stats(
        const column_definition& col_def,
        const std::vector<clustering_row>& samples) {
        
        column_statistics stats{
            .column_name = col_def.name(),
        };
        
        // Count distinct values using HyperLogLog
        hyperloglog::hll_sketch distinct_sketch;
        
        size_t null_count = 0;
        std::vector<bytes> non_null_values;
        
        for (auto& row : samples) {
            auto cell = row.cells().find_cell(col_def.id);
            
            if (!cell || !cell->is_live()) {
                null_count++;
            } else {
                auto value = cell->value();
                distinct_sketch.add(value);
                non_null_values.push_back(value);
            }
        }
        
        stats.distinct_count = distinct_sketch.estimate();
        stats.distinct_ratio = static_cast<double>(stats.distinct_count) / 
                              samples.size();
        stats.null_count = null_count;
        stats.null_ratio = static_cast<double>(null_count) / samples.size();
        
        // Build histogram
        stats.histogram = build_histogram(non_null_values, 100);
        
        co_return stats;
    }
};
```

### 2. Cost Model

**Cost estimation**:
```cpp
// query/cost_model.hh

class cost_model {
public:
    struct cost {
        double io_cost;       // I/O operations
        double cpu_cost;      // CPU cycles
        double memory_cost;   // Memory bytes
        double network_cost;  // Network bytes
        
        double total() const {
            return io_cost + cpu_cost + memory_cost + network_cost;
        }
    };
    
    // Estimate cost of table scan
    cost estimate_scan_cost(
        const table_statistics& table_stats,
        const std::vector<filter_expression>& filters) {
        
        cost c;
        
        // I/O cost: pages to read
        auto selectivity = estimate_selectivity(filters, table_stats);
        auto rows_to_scan = table_stats.row_count * selectivity;
        auto bytes_to_read = (table_stats.total_size_bytes / 
                             table_stats.row_count) * rows_to_scan;
        
        c.io_cost = bytes_to_read / PAGE_SIZE;
        
        // CPU cost: rows to process
        c.cpu_cost = rows_to_scan * CPU_COST_PER_ROW;
        
        // Memory cost: buffering
        c.memory_cost = std::min(bytes_to_read, 
                                MAX_BUFFER_SIZE);
        
        return c;
    }
    
    // Estimate selectivity of filter
    double estimate_selectivity(
        const std::vector<filter_expression>& filters,
        const table_statistics& stats) {
        
        double selectivity = 1.0;
        
        for (auto& filter : filters) {
            selectivity *= estimate_filter_selectivity(filter, stats);
        }
        
        return std::max(selectivity, 0.01);  // Min 1% selectivity
    }
    
    double estimate_filter_selectivity(
        const filter_expression& filter,
        const table_statistics& stats) {
        
        auto col_stats = stats.columns.at(filter.column_name);
        
        switch (filter.op) {
        case filter_op::eq:
            // Equality: 1 / distinct_count
            return 1.0 / col_stats.distinct_count;
        
        case filter_op::range:
            // Use histogram for range estimate
            return estimate_range_selectivity(
                col_stats.histogram, filter.lower, filter.upper);
        
        case filter_op::in:
            // IN: count / distinct_count
            return static_cast<double>(filter.values.size()) / 
                   col_stats.distinct_count;
        
        default:
            return 0.5;  // Conservative default
        }
    }
};
```

## Configuration

**Enable query optimization**:
```yaml
# scylla.yaml
query_optimization:
  enabled: true
  
  # Statistics collection
  statistics:
    enabled: true
    auto_update: true
    update_interval_hours: 24
    sample_size: 100000
  
  # Cost-based optimizer
  cost_based_optimization:
    enabled: true
    join_reordering: true
    index_selection: true
    
  # Execution
  adaptive_execution:
    enabled: true
    reoptimize_threshold: 2.0  # Replan if estimate off by 2x
```

## Performance Impact

```
Complex analytical query:
- Current: 300 seconds
- Optimized: 15 seconds
- Improvement: 20x

Join query:
- Current: 600 seconds
- Optimized: 30 seconds
- Improvement: 20x
```

## Drawbacks

1. **Complexity**: Massive engineering effort
2. **Overhead**: Statistics collection and plan optimization
3. **Unpredictability**: Query plans may vary
4. **Testing**: Exponential test space

## Implementation Plan

### Phase 1: Statistics (Months 1-4)
- [ ] Statistics schema
- [ ] Collection infrastructure
- [ ] Histogram implementation
- [ ] HyperLogLog for cardinality

### Phase 2: Cost Model (Months 5-8)
- [ ] Cost estimation formulas
- [ ] Selectivity estimation
- [ ] Join cost modeling

### Phase 3: Optimizer (Months 9-14)
- [ ] Logical optimization rules
- [ ] Physical plan enumeration
- [ ] Plan selection

### Phase 4: Execution (Months 15-20)
- [ ] Adaptive execution
- [ ] Runtime statistics
- [ ] Production validation

## Success Metrics

- **Query Performance**: 10-100x for complex queries
- **Optimizer Accuracy**: <20% cost estimation error
- **Adoption**: >50% of analytical queries benefit

## References

- [PostgreSQL Cost Model](https://www.postgresql.org/docs/current/planner-stats.html)
- [Apache Calcite](https://calcite.apache.org/)
- [Blog: Query Optimization](../blog-series-outline.md#proposal-11-query-optimization-and-cost-based-planning)

## Related RFCs

- RFC 0008: HTAP (analytical query optimization)
- RFC 0001: OpenTelemetry (query performance monitoring)