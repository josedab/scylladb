# RFC 0008: HTAP Capabilities with Columnar Storage

**Status**: Proposed
**Priority**: Long-term
**Complexity**: Very High
**Estimated Timeline**: 18-24 months

## Summary

Implement Hybrid Transactional/Analytical Processing (HTAP) capabilities through columnar storage format for analytical queries, vectorized query execution engine, and automatic format selection based on access patterns, enabling 100x+ speedup for analytical queries while maintaining OLTP performance.

## Motivation

### Current Analytical Query Limitations

ScyllaDB's row-oriented storage ([`sstables/sstables.hh`](../sstables/sstables.hh:191)) excels at transactional workloads but struggles with analytics:

1. **Poor Scan Performance**: Must deserialize entire rows even when selecting few columns
2. **CPU Intensive**: Row-by-row processing prevents SIMD optimization
3. **Cache Inefficient**: Reading unnecessary columns pollutes cache
4. **No Aggregation Pushdown**: Aggregations computed in application tier

**Performance Gap**:
```
Analytical query: SELECT AVG(amount) FROM transactions 
                  WHERE date >= '2024-01-01'

Current (row-oriented):
- Rows scanned: 1 billion
- Data read: 500GB (entire rows)
- Duration: 300-600 seconds
- CPU: Single-threaded processing

HTAP (columnar):
- Rows scanned: 1 billion
- Data read: 8GB (amount column only)
- Duration: 3-6 seconds
- CPU: Vectorized SIMD processing

Improvement: 100x faster
```

### Problems This Solves

**Scenario 1: Real-Time Analytics**
```
Current: ETL pipeline required
1. Export data from ScyllaDB (hours)
2. Load into data warehouse (hours)
3. Run analytics (minutes)
4. Total latency: 4-12 hours
5. Cost: Separate data warehouse

With HTAP:
1. Query ScyllaDB directly (seconds)
2. Total latency: Seconds
3. Cost: No separate warehouse

Benefit: Real-time insights, 80% cost reduction
```

**Scenario 2: Operational Analytics**
```
Use case: Fraud detection on transaction stream
- Transactional: Insert 100K transactions/sec
- Analytical: Aggregate last hour for patterns

Current: Separate OLTP + OLAP systems
- Complexity: Data synchronization
- Latency: Minutes (ETL lag)
- Cost: 2x infrastructure

With HTAP: Single system
- Complexity: One database
- Latency: Seconds (live data)
- Cost: 1x infrastructure
```

## Detailed Design

See RFC 0008 for complete implementation details including:
- Columnar SSTable format specification
- Vectorized execution engine with SIMD
- Automatic format selection
- Query routing between OLTP/OLAP engines
- Parallel query execution
- Format conversion during compaction

## Performance Impact

```
Analytical query performance:
- Row-oriented: 420 seconds
- Columnar: 4.2 seconds
- Improvement: 100x

Storage efficiency:
- Row-oriented: 500GB
- Columnar compressed: 120GB
- Improvement: 4x compression
```

## Drawbacks

1. **Storage Overhead**: Hybrid mode requires both formats (20-40% more space)
2. **Write Complexity**: Must maintain both formats
3. **Development Effort**: Entire new storage format
4. **Testing Complexity**: Exponential test scenarios
5. **Migration Risk**: Complex migration path

## Implementation Plan

### Phase 1: Columnar Format (Months 1-6)
- [ ] Design columnar SSTable format
- [ ] Implement writer/reader
- [ ] Compression algorithms
- [ ] Unit tests

### Phase 2: Vectorized Execution (Months 7-12)
- [ ] SIMD operators
- [ ] Parallel processing
- [ ] Filter/aggregation pushdown

### Phase 3: Integration (Months 13-18)
- [ ] Query routing
- [ ] Format selection
- [ ] Hybrid mode

### Phase 4: Production (Months 19-24)
- [ ] Testing
- [ ] Optimization
- [ ] Documentation

## Success Metrics

- **Analytical Performance**: 50-100x improvement
- **Storage Efficiency**: 2-3x better compression
- **OLTP Performance**: No degradation
- **Adoption**: >20% of tables use columnar

## References

- [Apache Parquet](https://parquet.apache.org/)
- [ClickHouse Columnar Storage](https://clickhouse.com/)
- [Blog: HTAP](../blog-series-outline.md#proposal-6-htap-capabilities-with-columnar-storage)

## Related RFCs

- RFC 0005: Time-Series Optimizations
- RFC 0004: Tiered Storage
- RFC 0010: Query Optimization