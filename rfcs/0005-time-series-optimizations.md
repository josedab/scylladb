# RFC 0005: Built-In Time-Series Optimizations

**Status**: Proposed
**Priority**: Medium
**Complexity**: Medium-High
**Estimated Timeline**: 6-9 months

## Summary

Enhance ScyllaDB with first-class time-series support including automatic data retention policies, built-in downsampling and rollup capabilities, optimized storage for timestamp-ordered data, and improvements to Time-Window Compaction Strategy (TWCS) to compete directly with specialized time-series databases.

## Motivation

### Current Time-Series Limitations

While ScyllaDB supports time-series workloads through TWCS ([`compaction/compaction_strategy.hh`](../compaction/compaction_strategy.hh:92)), several gaps exist:

1. **Manual Retention Management**: Users must implement TTL logic in application code
2. **No Downsampling**: Cannot automatically aggregate old data to save space
3. **Out-of-Order Writes**: TWCS struggles with late-arriving data
4. **Limited Analytics**: No built-in rollup or aggregation support
5. **Generic Storage**: Not optimized for monotonic timestamp patterns

**Market Opportunity**:
```
Time-series database market: $2.5B (2024), growing 30% YoY
Competitors: InfluxDB, TimescaleDB, Prometheus

ScyllaDB advantages:
- Higher throughput (10x+ vs. specialized TSDB)
- Lower latency (sub-ms vs. 10-50ms)
- Better scalability (proven at PB scale)

Missing features preventing adoption:
- Automatic downsampling
- Continuous aggregates
- Time-series specific functions
```

### Problems This Solves

**Scenario 1: IoT Sensor Data**
```
Current approach:
- Store raw data: 1TB/day
- Retention: 90 days = 90TB
- Queries on old data: Slow (scanning billions of rows)

With time-series optimizations:
- Day 1-7: Raw data (1KB per point) = 7TB
- Day 8-30: 1-minute rollups (100x reduction) = 230GB
- Day 31-90: 1-hour rollups (6000x reduction) = 10GB
- Total: 7.24TB (92% reduction)
- Queries: Fast (pre-aggregated)
```

**Scenario 2: Application Metrics**
```
Current: Custom aggregation in application
- Complexity: High (maintain aggregation logic)
- Consistency: Risk of drift between raw and aggregated
- Performance: Additional load on application tier

With built-in rollups:
- Complexity: Low (declarative configuration)
- Consistency: Guaranteed (automatic maintenance)
- Performance: Offloaded to database
```

## Detailed Design

### Architecture Overview

```
┌─────────────────────────────────────────────────────────────────┐
│           Time-Series Optimization Architecture                  │
├─────────────────────────────────────────────────────────────────┤
│                                                                   │
│  ┌─────────────────────────────────────────────────────────────┐ │
│  │              Time-Series Table                               │ │
│  │  CREATE TABLE sensor_data (                                 │ │
│  │    sensor_id uuid,                                           │ │
│  │    timestamp timestamp,                                      │ │
│  │    value double,                                             │ │
│  │    PRIMARY KEY (sensor_id, timestamp)                       │ │
│  │  ) WITH time_series = {                                      │ │
│  │    'enabled': true,                                          │ │
│  │    'timestamp_column': 'timestamp'                           │ │
│  │  };                                                           │ │
│  └───────────────────────┬─────────────────────────────────────┘ │
│                          │                                         │
│  ┌───────────────────────▼─────────────────────────────────────┐ │
│  │          Time-Series Engine                                  │ │
│  ├──────────────────────────────────────────────────────────────┤ │
│  │                                                               │ │
│  │  Retention Manager                                           │ │
│  │  • Automatic TTL based on age                                │ │
│  │  • Configurable retention tiers                              │ │
│  │                                                               │ │
│  │  Downsampling Engine                                         │ │
│  │  • Automatic rollups (1min, 1hour, 1day)                    │ │
│  │  • Configurable aggregation functions                        │ │
│  │  • Incremental maintenance                                   │ │
│  │                                                               │ │
│  │  Enhanced TWCS                                               │ │
│  │  • Out-of-order write handling                               │ │
│  │  • Parallel window compaction                                │ │
│  │  • Efficient late arrival integration                        │ │
│  │                                                               │ │
│  │  Query Optimizer                                             │ │
│  │  • Automatic rollup selection                                │ │
│  │  • Time-range partitioning                                   │ │
│  └──────────────────────────────────────────────────────────────┘ │
└─────────────────────────────────────────────────────────────────┘
```

### 1. Time-Series Table Schema

**DDL Extensions**:
```cql
-- Define time-series table with automatic features
CREATE TABLE sensor_data (
    sensor_id uuid,
    timestamp timestamp,
    value double,
    metadata map<text, text>,
    PRIMARY KEY (sensor_id, timestamp)
) WITH CLUSTERING ORDER BY (timestamp DESC)
  AND time_series = {
    'enabled': true,
    'timestamp_column': 'timestamp',
    
    -- Automatic retention tiers
    'retention': {
      'raw_data_days': 7,      -- Keep raw for 7 days
      'rollup_1min_days': 30,  -- 1-min aggregates for 30 days
      'rollup_1hour_days': 90, -- 1-hour aggregates for 90 days
      'rollup_1day_days': 365  -- 1-day aggregates for 1 year
    },
    
    -- Downsampling configuration
    'downsampling': {
      'enabled': true,
      'intervals': [
        {
          'name': 'rollup_1min',
          'interval': '1 minute',
          'aggregations': ['min', 'max', 'avg', 'sum', 'count']
        },
        {
          'name': 'rollup_1hour',
          'interval': '1 hour',
          'aggregations': ['min', 'max', 'avg', 'sum', 'count']
        },
        {
          'name': 'rollup_1day',
          'interval': '1 day',
          'aggregations': ['min', 'max', 'avg', 'sum', 'count']
        }
      ]
    },
    
    -- Out-of-order handling
    'late_arrival_window': '1 hour'
  }
  AND compaction = {
    'class': 'TimeWindowCompactionStrategy',
    'compaction_window_unit': 'HOURS',
    'compaction_window_size': 1
  };
```

**Auto-generated rollup tables**:
```cql
-- Automatically created by ScyllaDB
CREATE TABLE sensor_data_rollup_1min (
    sensor_id uuid,
    timestamp timestamp,  -- Rounded to minute boundary
    value_min double,
    value_max double,
    value_avg double,
    value_sum double,
    value_count bigint,
    PRIMARY KEY (sensor_id, timestamp)
) WITH default_time_to_live = 2592000;  -- 30 days

CREATE TABLE sensor_data_rollup_1hour (
    sensor_id uuid,
    timestamp timestamp,  -- Rounded to hour boundary
    value_min double,
    value_max double,
    value_avg double,
    value_sum double,
    value_count bigint,
    PRIMARY KEY (sensor_id, timestamp)
) WITH default_time_to_live = 7776000;  -- 90 days
```

### 2. Downsampling Engine

**Incremental rollup maintenance**:
```cpp
// time_series/downsampling_engine.hh

namespace time_series {

class downsampling_engine {
    replica::database& _db;
    
    struct rollup_task {
        table_id base_table;
        table_id rollup_table;
        std::chrono::seconds interval;
        std::vector<aggregation_type> aggregations;
        std::chrono::system_clock::time_point last_processed;
    };
    
    std::vector<rollup_task> _tasks;
    
public:
    // Periodic rollup processing
    future<> process_pending_rollups() {
        for (auto& task : _tasks) {
            co_await process_rollup_task(task);
        }
    }
    
private:
    future<> process_rollup_task(rollup_task& task) {
        auto base_table = _db.find_column_family(task.base_table);
        auto rollup_table = _db.find_column_family(task.rollup_table);
        
        auto now = std::chrono::system_clock::now();
        auto start_time = task.last_processed;
        auto end_time = now - task.interval;  // Process complete intervals
        
        if (end_time <= start_time) {
            co_return;  // No complete intervals yet
        }
        
        // Process each complete interval
        for (auto t = start_time; t < end_time; t += task.interval) {
            co_await process_interval(task, t, t + task.interval);
        }
        
        task.last_processed = end_time;
    }
    
    future<> process_interval(
        rollup_task& task,
        std::chrono::system_clock::time_point start,
        std::chrono::system_clock::time_point end) {
        
        // Read raw data for interval
        auto query = format(
            "SELECT sensor_id, value FROM {} "
            "WHERE timestamp >= ? AND timestamp < ?",
            task.base_table.cf_name());
        
        auto results = co_await execute_query(query, {start, end});
        
        // Group by partition key and aggregate
        std::unordered_map<partition_key, aggregates> by_partition;
        
        for (auto& row : results) {
            auto pk = row.get_partition_key();
            auto value = row.get_double("value");
            
            by_partition[pk].update(value);
        }
        
        // Write rollup entries
        for (auto& [pk, agg] : by_partition) {
            auto rollup_mutation = make_rollup_mutation(
                task.rollup_table,
                pk,
                start,  // Interval boundary
                agg);
            
            co_await _db.apply(rollup_mutation);
        }
    }
};

struct aggregates {
    double min = std::numeric_limits<double>::max();
    double max = std::numeric_limits<double>::lowest();
    double sum = 0.0;
    uint64_t count = 0;
    
    void update(double value) {
        min = std::min(min, value);
        max = std::max(max, value);
        sum += value;
        count++;
    }
    
    double avg() const {
        return count > 0 ? sum / count : 0.0;
    }
};

} // namespace time_series
```

### 3. Enhanced Time-Window Compaction

**Out-of-order write handling**:
```cpp
// compaction/time_window_compaction_strategy.cc

class enhanced_time_window_compaction_strategy 
    : public time_window_compaction_strategy {
    
    // NEW: Grace period for late arrivals
    std::chrono::seconds _late_arrival_grace_period;
    
    // NEW: Active window tracking
    struct active_window {
        int64_t window_id;
        std::chrono::system_clock::time_point window_start;
        std::chrono::system_clock::time_point window_end;
        bool accepting_writes;  // False after grace period
    };
    
    std::unordered_map<int64_t, active_window> _active_windows;
    
public:
    future<compaction_descriptor> get_sstables_for_compaction(
        compaction_group_view& table_s,
        strategy_control& control) override {
        
        auto candidates = co_await get_candidates(table_s);
        
        // Group by time window
        std::map<int64_t, std::vector<shared_sstable>> windows;
        
        for (auto& sst : candidates) {
            auto max_ts = sst->get_stats_metadata().max_timestamp;
            int64_t window_id = max_ts / window_duration().count();
            
            windows[window_id].push_back(sst);
        }
        
        // Priority 1: Compact windows past grace period
        for (auto& [window_id, sstables] : windows) {
            auto window_age = get_window_age(window_id);
            
            if (window_age > _late_arrival_grace_period) {
                // Window closed, safe to compact
                if (sstables.size() >= min_threshold) {
                    co_return create_compaction_job(sstables);
                }
            }
        }
        
        // Priority 2: Compact active windows with many SSTables
        for (auto& [window_id, sstables] : windows) {
            if (sstables.size() >= max_threshold) {
                // Too many SSTables, compact anyway
                co_return create_compaction_job(sstables);
            }
        }
        
        co_return compaction_descriptor{};
    }
    
    // NEW: Parallel window compaction
    future<std::vector<compaction_descriptor>> get_parallel_compactions(
        compaction_group_view& table_s) {
        
        auto candidates = co_await get_candidates(table_s);
        std::map<int64_t, std::vector<shared_sstable>> windows;
        
        // Group by window
        for (auto& sst : candidates) {
            auto window_id = calculate_window_id(sst);
            windows[window_id].push_back(sst);
        }
        
        std::vector<compaction_descriptor> jobs;
        
        // Create independent compaction jobs per window
        for (auto& [window_id, sstables] : windows) {
            if (sstables.size() >= min_threshold) {
                jobs.push_back(create_compaction_job(sstables));
            }
        }
        
        // Can run in parallel (non-overlapping data)
        co_return jobs;
    }
};
```

### 4. Time-Series Query Optimizer

**Automatic rollup selection**:
```cpp
// cql3/time_series_optimizer.hh

namespace cql3 {

class time_series_query_optimizer {
public:
    // Rewrite query to use appropriate rollup table
    statements::select_statement::parameters optimize_query(
        const statements::select_statement& stmt,
        const query_options& options) {
        
        // Extract time range from WHERE clause
        auto time_range = extract_time_range(stmt);
        if (!time_range) {
            return stmt.get_parameters();  // Not a time-range query
        }
        
        auto table = stmt.table();
        if (!table->is_time_series_enabled()) {
            return stmt.get_parameters();
        }
        
        // Select appropriate rollup based on query span
        auto span = time_range->end - time_range->start;
        
        auto rollup = select_rollup_table(table, span);
        if (!rollup) {
            return stmt.get_parameters();  // Use base table
        }
        
        // Rewrite query to use rollup table
        return rewrite_for_rollup(stmt, rollup);
    }
    
private:
    std::optional<table*> select_rollup_table(
        table* base_table,
        std::chrono::seconds span) {
        
        // Rules for rollup selection:
        // - Span < 1 hour → use raw data
        // - Span 1 hour - 1 day → use 1-min rollup
        // - Span 1 day - 7 days → use 1-hour rollup
        // - Span > 7 days → use 1-day rollup
        
        if (span < 1h) {
            return std::nullopt;  // Raw data
        } else if (span < 24h) {
            return base_table->get_rollup_table("rollup_1min");
        } else if (span < 7 * 24h) {
            return base_table->get_rollup_table("rollup_1hour");
        } else {
            return base_table->get_rollup_table("rollup_1day");
        }
    }
};

} // namespace cql3
```

**Query example**:
```cql
-- User writes:
SELECT AVG(value) FROM sensor_data
WHERE sensor_id = ? 
  AND timestamp >= '2024-01-01' 
  AND timestamp < '2024-02-01';
-- Span: 31 days

-- Optimizer rewrites to:
SELECT value_avg FROM sensor_data_rollup_1day
WHERE sensor_id = ?
  AND timestamp >= '2024-01-01'
  AND timestamp < '2024-02-01';
-- Result: 31 rows instead of 2.6M rows (100,000x reduction)
```

### 5. Time-Series Functions

**Built-in aggregation functions**:
```cpp
// cql3/functions/time_series_functions.hh

namespace cql3 {
namespace functions {

// Time-bucket function for grouping
class time_bucket_function : public scalar_function {
public:
    bytes_opt execute(std::span<const bytes_opt> parameters) override {
        // time_bucket(interval, timestamp) -> rounded timestamp
        
        auto interval = parse_interval(parameters[0]);
        auto timestamp = parse_timestamp(parameters[1]);
        
        // Round down to interval boundary
        auto epoch = timestamp.time_since_epoch();
        auto rounded = (epoch / interval) * interval;
        
        return serialize_timestamp(
            std::chrono::system_clock::time_point(rounded));
    }
};

// Downsample function for in-query aggregation
class downsample_function : public aggregate_function {
    struct state {
        double min = std::numeric_limits<double>::max();
        double max = std::numeric_limits<double>::lowest();
        double sum = 0.0;
        uint64_t count = 0;
    };
    
    state _state;
    
public:
    void add_input(std::span<const bytes_opt> parameters) override {
        auto value = deserialize_double(parameters[0]);
        
        _state.min = std::min(_state.min, value);
        _state.max = std::max(_state.max, value);
        _state.sum += value;
        _state.count++;
    }
    
    bytes_opt compute() override {
        // Return composite type with all aggregates
        return serialize_aggregates(_state);
    }
};

// Register functions
void register_time_series_functions(functions& funcs) {
    funcs.add(make_shared<time_bucket_function>("time_bucket"));
    funcs.add(make_shared<downsample_function>("downsample"));
    
    // Additional functions
    funcs.add(make_shared<rate_function>("rate"));        // Change rate
    funcs.add(make_shared<derivative_function>("deriv")); // Derivative
    funcs.add(make_shared<moving_avg_function>("mavg"));  // Moving average
}

} // namespace functions
} // namespace cql3
```

**Usage examples**:
```cql
-- Time bucketing for custom aggregation
SELECT time_bucket('5 minutes', timestamp) AS bucket,
       AVG(value) AS avg_value
FROM sensor_data
WHERE sensor_id = ?
  AND timestamp >= ?
  AND timestamp < ?
GROUP BY bucket;

-- Calculate rate of change
SELECT timestamp,
       rate(value, timestamp) AS value_rate
FROM sensor_data
WHERE sensor_id = ?
  AND timestamp >= ?
  AND timestamp < ?;

-- Moving average
SELECT timestamp,
       mavg(value, 10) OVER (ORDER BY timestamp) AS moving_avg_10
FROM sensor_data
WHERE sensor_id = ?
  AND timestamp >= ?
  AND timestamp < ?;
```

### 6. Retention Manager

**Automatic data lifecycle**:
```cpp
// time_series/retention_manager.hh

namespace time_series {

class retention_manager {
    replica::database& _db;
    
    struct retention_config {
        table_id table;
        std::chrono::hours raw_retention;
        std::vector<rollup_retention> rollup_retentions;
    };
    
    struct rollup_retention {
        table_id rollup_table;
        std::chrono::hours retention;
    };
    
    std::vector<retention_config> _configs;
    
public:
    // Periodic cleanup (runs daily)
    future<> enforce_retention_policies() {
        for (auto& config : _configs) {
            co_await enforce_table_retention(config);
        }
    }
    
private:
    future<> enforce_table_retention(const retention_config& config) {
        auto table = _db.find_column_family(config.table);
        auto now = std::chrono::system_clock::now();
        
        // For TWCS tables, drop expired windows
        if (table->get_compaction_strategy().type() == 
            compaction_strategy_type::time_window) {
            
            auto expired_sstables = find_expired_sstables(
                table, now - config.raw_retention);
            
            // Drop expired SSTables atomically
            for (auto& sst : expired_sstables) {
                co_await table->remove_sstable(sst);
            }
        }
        
        // Enforce retention on rollup tables
        for (auto& rollup : config.rollup_retentions) {
            co_await enforce_rollup_retention(rollup, now);
        }
    }
    
    std::vector<shared_sstable> find_expired_sstables(
        table* tbl,
        std::chrono::system_clock::time_point cutoff) {
        
        std::vector<shared_sstable> expired;
        
        for (auto& sst : tbl->get_sstables()) {
            auto max_ts = sst->get_stats_metadata().max_timestamp;
            auto sst_time = timestamp_to_time_point(max_ts);
            
            if (sst_time < cutoff) {
                expired.push_back(sst);
            }
        }
        
        return expired;
    }
};

} // namespace time_series
```

## Configuration

**Table-level configuration**:
```cql
-- Enable time-series features
ALTER TABLE sensor_data WITH time_series = {
    'enabled': true,
    'timestamp_column': 'timestamp',
    'retention': {
        'raw_data_days': 7,
        'rollup_1min_days': 30,
        'rollup_1hour_days': 90
    },
    'downsampling': {
        'enabled': true,
        'intervals': ['1 minute', '1 hour', '1 day']
    }
};

-- Query rollup tables explicitly
SELECT * FROM sensor_data_rollup_1hour
WHERE sensor_id = ? AND timestamp >= ? AND timestamp < ?;

-- Or let optimizer choose automatically
SELECT AVG(value) FROM sensor_data
WHERE sensor_id = ? AND timestamp >= ? AND timestamp < ?;
-- Optimizer selects appropriate rollup based on time span
```

## Performance Impact

### Storage Reduction

```
Raw sensor data: 1 billion points/day, 1KB each
- Daily volume: 1TB
- 90-day retention: 90TB

With downsampling:
- Days 1-7 (raw): 7TB
- Days 8-30 (1-min): 23 days × 1440 points/day × 100 bytes = 3.3GB
- Days 31-90 (1-hour): 60 days × 24 points/day × 100 bytes = 144MB
- Total: 7.0034TB (92% reduction)

Savings: 82.996TB storage
```

### Query Performance

```
Query: Average temperature for last 30 days

Without optimization:
- Scan: 30TB raw data
- Rows: 30 billion
- Duration: 5-10 minutes
- CPU: High (aggregation)

With 1-hour rollups:
- Scan: 720 pre-aggregated rows (30 days × 24 hours)
- Duration: 50-100ms
- CPU: Minimal

Improvement: 3000-6000x faster
```

## Drawbacks

1. **Storage Overhead**: Rollup tables consume additional space (offset by raw data expiration)
2. **Write Amplification**: Downsampling adds background write load
3. **Eventual Consistency**: Rollups updated asynchronously (eventual accuracy)
4. **Schema Complexity**: Auto-generated tables can confuse users
5. **Query Complexity**: Optimizer must understand time-series patterns

## Alternatives

### Alternative 1: Application-Level Aggregation

**Pros**: Full control, no database changes
**Cons**: High complexity, consistency risks, operational burden

### Alternative 2: External Time-Series DB

**Pros**: Purpose-built features
**Cons**: Data duplication, operational overhead, eventual consistency

## Unresolved Questions

1. **Aggregation Accuracy**: How to handle out-of-order writes in rollups?
2. **Backfill**: How to backfill rollups for existing data?
3. **Schema Evolution**: How to handle rollup schema changes?
4. **Multi-DC**: How to coordinate rollups across datacenters?

## Implementation Plan

### Phase 1: Foundation (Months 1-2)
- [ ] Time-series table metadata
- [ ] Automatic rollup table creation
- [ ] Basic retention manager
- [ ] Unit tests

### Phase 2: Downsampling (Months 3-4)
- [ ] Incremental rollup engine
- [ ] Aggregation functions
- [ ] Background scheduler
- [ ] Integration tests

### Phase 3: TWCS Enhancements (Months 5-6)
- [ ] Out-of-order handling
- [ ] Parallel window compaction
- [ ] Grace period implementation
- [ ] Performance testing

### Phase 4: Query Optimization (Months 7-9)
- [ ] Rollup selection optimizer
- [ ] Time-series functions
- [ ] Query rewriting
- [ ] Production validation

## Success Metrics

- **Storage Reduction**: 50% for typical time-series workloads
- **Query Performance**: 100-1000x for aggregation queries
- **Operational Simplification**: Zero manual rollup management
- **Adoption**: >30% of tables use time-series features

## References

- [TWCS Documentation](https://opensource.docs.scylladb.com/stable/cql/time-window-compaction-strategy/)
- [Compaction Strategy Implementation](../compaction/compaction_strategy.hh)
- [Blog: Time-Series Optimizations](../blog-series-outline.md#proposal-8-built-in-time-series-optimizations)
- [InfluxDB Continuous Queries](https://docs.influxdata.com/influxdb/v1.8/query_language/continuous_queries/)

## Related RFCs

- RFC 0004: Tiered Storage (archival for old rollups)
- RFC 0006: Adaptive Compaction (time-aware compaction scheduling)