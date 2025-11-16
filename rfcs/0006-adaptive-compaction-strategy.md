# RFC 0006: Intelligent Adaptive Compaction Strategy

**Status**: Proposed
**Priority**: Medium
**Complexity**: Very High
**Estimated Timeline**: 12-18 months

## Summary

Implement an intelligent adaptive compaction strategy that automatically adjusts based on workload characteristics, optimizes for mixed read/write patterns, and uses machine learning to predict optimal compaction scheduling, eliminating the need for manual strategy selection and reducing write amplification by 20-30%.

## Motivation

### Current Compaction Strategy Selection Problem

ScyllaDB currently requires manual selection between compaction strategies ([`compaction/compaction_strategy.hh`](../compaction/compaction_strategy.hh:33)):

1. **STCS**: Good for writes, poor for reads
2. **LCS**: Good for reads, poor for writes (30-50x write amplification)
3. **TWCS**: Good for time-series with TTL only
4. **Manual Selection**: Requires deep expertise, often wrong initially

**Common Problems**:
```
Wrong strategy selection:

Scenario 1: E-commerce catalog (read-heavy) with STCS
- Result: P99 latency degradation (5ms → 200ms over months)
- Fix: Manual migration to LCS (operational burden)

Scenario 2: Event logging (write-heavy) with LCS
- Result: Write amplification kills SSDs, high costs
- Fix: Switch to STCS (lost months of SSD life)

Scenario 3: Mixed workload
- No optimal strategy exists
- Trade-off: Choose least-bad option
```

### Dynamic Workload Challenges

Many workloads change over time:
```
Daily pattern (e-commerce):
- 00:00-06:00: Write-heavy (batch processing, ETL)
- 06:00-20:00: Read-heavy (customer queries)
- 20:00-24:00: Mixed (reporting + updates)

Current approach: Choose compromise strategy (LCS)
- Write amp during batch: 50x (wasteful)
- Read amp during queries: Optimal
- Overall: Suboptimal for 25% of day

Adaptive approach: Switch strategies dynamically
- Night: STCS for batch processing
- Day: LCS for customer queries
- Result: 30% reduction in total I/O
```

## Detailed Design

### Architecture Overview

```
┌─────────────────────────────────────────────────────────────────┐
│          Adaptive Compaction Strategy Architecture               │
├─────────────────────────────────────────────────────────────────┤
│                                                                   │
│  ┌─────────────────────────────────────────────────────────────┐ │
│  │           Workload Characterization Module                   │ │
│  ├──────────────────────────────────────────────────────────────┤ │
│  │ • Read/write ratio tracking (1-min, 5-min, 1-hour windows)  │ │
│  │ • Temporal pattern detection (hourly, daily, weekly)        │ │
│  │ • Hot/cold data identification (access frequency)           │ │
│  │ • Update vs. insert classification                           │ │
│  └────────────────────┬─────────────────────────────────────────┘ │
│                       │                                            │
│  ┌────────────────────▼────────────────────────────────────────┐  │
│  │          Strategy Selection Engine (ML-based)                │  │
│  ├──────────────────────────────────────────────────────────────┤  │
│  │ • Feature extraction from workload metrics                   │  │
│  │ • Cost model for each strategy (I/O, latency, space)        │  │
│  │ • Predictive model for workload evolution                   │  │
│  │ • Multi-objective optimization (read, write, space)          │  │
│  └────────────────────┬─────────────────────────────────────────┘  │
│                       │                                            │
│  ┌────────────────────▼────────────────────────────────────────┐  │
│  │            Hybrid Strategy Executor                          │  │
│  ├──────────────────────────────────────────────────────────────┤  │
│  │ • Per-compaction-group strategy assignment                   │  │
│  │ • Gradual migration between strategies                       │  │
│  │ • Mixed strategy support (STCS + LCS hybrid)                │  │
│  └──────────────────────────────────────────────────────────────┘  │
│                                                                   │
│  ┌─────────────────────────────────────────────────────────────┐ │
│  │              Feedback Loop & Learning                        │ │
│  ├──────────────────────────────────────────────────────────────┤ │
│  │ • Continuous performance monitoring                          │ │
│  │ • Strategy effectiveness measurement                         │ │
│  │ • Model retraining based on actual outcomes                  │ │
│  └──────────────────────────────────────────────────────────────┘ │
└─────────────────────────────────────────────────────────────────┘
```

### 1. Workload Characterization

**Real-time metrics collection**:
```cpp
// compaction/workload_characterizer.hh

namespace compaction {

class workload_characterizer {
    struct workload_snapshot {
        std::chrono::system_clock::time_point timestamp;
        
        // Operation counts
        uint64_t reads;
        uint64_t writes;
        uint64_t updates;
        uint64_t deletes;
        
        // I/O metrics
        uint64_t bytes_read;
        uint64_t bytes_written;
        
        // Latency metrics
        double read_latency_p99;
        double write_latency_p99;
        
        // Storage metrics
        uint64_t sstable_count;
        uint64_t total_size;
        double read_amplification;
        
        // Derived metrics
        double read_ratio() const {
            return static_cast<double>(reads) / (reads + writes);
        }
        
        double update_ratio() const {
            return static_cast<double>(updates) / writes;
        }
    };
    
    // Rolling window of snapshots
    std::deque<workload_snapshot> _history;
    std::chrono::minutes _window_size{60};  // 1 hour
    
public:
    // Collect current workload snapshot
    future<workload_snapshot> collect_snapshot(
        compaction_group_view& table_s) {
        
        auto stats = table_s.table().get_stats();
        
        workload_snapshot snapshot{
            .timestamp = std::chrono::system_clock::now(),
            .reads = stats.reads.count(),
            .writes = stats.writes.count(),
            .updates = stats.updates.count(),
            .deletes = stats.deletes.count(),
            .bytes_read = stats.bytes_read(),
            .bytes_written = stats.bytes_written(),
            .read_latency_p99 = stats.read_latency_p99(),
            .write_latency_p99 = stats.write_latency_p99(),
            .sstable_count = table_s.sstables_count(),
            .total_size = table_s.total_size(),
        };
        
        // Calculate read amplification
        snapshot.read_amplification = 
            estimate_read_amplification(table_s);
        
        // Update history
        _history.push_back(snapshot);
        
        // Trim old snapshots
        auto cutoff = snapshot.timestamp - _window_size;
        while (!_history.empty() && 
               _history.front().timestamp < cutoff) {
            _history.pop_front();
        }
        
        co_return snapshot;
    }
    
    // Detect temporal patterns
    workload_pattern detect_pattern() const {
        if (_history.size() < 10) {
            return workload_pattern::insufficient_data;
        }
        
        // Analyze hourly pattern
        auto hourly_variance = calculate_hourly_variance();
        if (hourly_variance > 0.5) {
            return workload_pattern::hourly_cyclic;
        }
        
        // Analyze daily pattern
        auto daily_variance = calculate_daily_variance();
        if (daily_variance > 0.5) {
            return workload_pattern::daily_cyclic;
        }
        
        // Check for monotonic trends
        auto trend = calculate_trend();
        if (std::abs(trend) > 0.1) {
            return trend > 0 
                ? workload_pattern::increasing_load
                : workload_pattern::decreasing_load;
        }
        
        return workload_pattern::stable;
    }
    
    // Classify current workload type
    workload_type classify_current_workload() const {
        if (_history.empty()) {
            return workload_type::unknown;
        }
        
        auto& latest = _history.back();
        auto read_ratio = latest.read_ratio();
        auto update_ratio = latest.update_ratio();
        
        if (read_ratio > 0.8) {
            return workload_type::read_heavy;
        } else if (read_ratio < 0.2) {
            if (update_ratio > 0.5) {
                return workload_type::update_heavy;
            } else {
                return workload_type::write_heavy;
            }
        } else {
            return workload_type::mixed;
        }
    }
};

enum class workload_pattern {
    insufficient_data,
    stable,
    hourly_cyclic,
    daily_cyclic,
    weekly_cyclic,
    increasing_load,
    decreasing_load,
};

enum class workload_type {
    unknown,
    read_heavy,      // >80% reads
    write_heavy,     // >80% writes (mostly inserts)
    update_heavy,    // >80% writes (mostly updates)
    mixed,           // Balanced read/write
};

} // namespace compaction
```

### 2. Strategy Selection Engine

**Cost model for strategy selection**:
```cpp
// compaction/adaptive_strategy_selector.hh

namespace compaction {

class adaptive_strategy_selector {
    workload_characterizer& _workload;
    
    struct strategy_cost {
        double io_cost;           // Total I/O (read + write amp)
        double space_cost;        // Storage overhead
        double latency_cost;      // Impact on P99 latency
        double transition_cost;   // Cost to switch from current
        
        double total_cost() const {
            return io_cost + space_cost + latency_cost + transition_cost;
        }
    };
    
public:
    // Select best strategy for current workload
    compaction_strategy_type select_strategy(
        compaction_group_view& table_s) {
        
        auto workload_type = _workload.classify_current_workload();
        auto pattern = _workload.detect_pattern();
        
        // Calculate cost for each strategy
        auto stcs_cost = calculate_strategy_cost(
            table_s, compaction_strategy_type::size_tiered, 
            workload_type);
        
        auto lcs_cost = calculate_strategy_cost(
            table_s, compaction_strategy_type::leveled,
            workload_type);
        
        auto twcs_cost = calculate_strategy_cost(
            table_s, compaction_strategy_type::time_window,
            workload_type);
        
        auto adaptive_cost = calculate_adaptive_strategy_cost(
            table_s, workload_type, pattern);
        
        // Select minimum cost strategy
        auto min_cost = std::min({
            stcs_cost, lcs_cost, twcs_cost, adaptive_cost
        });
        
        if (min_cost == adaptive_cost) {
            return compaction_strategy_type::adaptive;
        } else if (min_cost == lcs_cost) {
            return compaction_strategy_type::leveled;
        } else if (min_cost == twcs_cost) {
            return compaction_strategy_type::time_window;
        } else {
            return compaction_strategy_type::size_tiered;
        }
    }
    
private:
    strategy_cost calculate_strategy_cost(
        compaction_group_view& table_s,
        compaction_strategy_type type,
        workload_type workload) {
        
        strategy_cost cost;
        
        switch (type) {
        case compaction_strategy_type::size_tiered:
            cost.io_cost = estimate_stcs_io(table_s, workload);
            cost.space_cost = 2.0;  // 2x space amplification
            cost.latency_cost = workload == workload_type::read_heavy 
                ? 10.0  // High read latency with many SSTables
                : 1.0;   // Low write latency
            break;
        
        case compaction_strategy_type::leveled:
            cost.io_cost = estimate_lcs_io(table_s, workload);
            cost.space_cost = 0.1;  // 1.1x space amplification
            cost.latency_cost = workload == workload_type::write_heavy
                ? 10.0  // High write latency
                : 1.0;   // Low read latency
            break;
        
        case compaction_strategy_type::time_window:
            cost.io_cost = estimate_twcs_io(table_s, workload);
            cost.space_cost = 1.5;  // 1.5x space amplification
            cost.latency_cost = has_ttl(table_s) ? 1.0 : 10.0;
            break;
        }
        
        // Cost to switch from current strategy
        auto current = table_s.get_compaction_strategy().type();
        cost.transition_cost = (current == type) ? 0.0 : 5.0;
        
        return cost;
    }
    
    double estimate_stcs_io(
        compaction_group_view& table_s,
        workload_type workload) {
        
        // STCS I/O model: Write amp = log₂(N) where N = SSTable count
        auto sstable_count = table_s.sstables_count();
        auto write_amp = std::log2(std::max(sstable_count, 1UL));
        
        // Read amp = SSTable count × bloom filter FP rate
        auto read_amp = sstable_count * 0.01;  // 1% FP rate
        
        auto snapshot = _workload._history.back();
        auto read_weight = snapshot.read_ratio();
        auto write_weight = 1.0 - read_weight;
        
        return (read_amp * read_weight) + (write_amp * write_weight);
    }
};

} // namespace compaction
```

### 3. Adaptive Compaction Strategy Implementation

**Hybrid strategy that adapts**:
```cpp
// compaction/adaptive_compaction_strategy.hh

namespace compaction {

class adaptive_compaction_strategy : public compaction_strategy {
    workload_characterizer _workload;
    adaptive_strategy_selector _selector;
    
    // Current active sub-strategy per compaction group
    std::unordered_map<compaction_group_id, 
                      std::unique_ptr<compaction_strategy>> _active_strategies;
    
    // Historical performance tracking
    struct strategy_performance {
        compaction_strategy_type type;
        std::chrono::system_clock::time_point applied_at;
        double observed_io_cost;
        double observed_latency_impact;
    };
    
    std::vector<strategy_performance> _performance_history;
    
public:
    future<compaction_descriptor> get_sstables_for_compaction(
        compaction_group_view& table_s,
        strategy_control& control) override {
        
        // 1. Collect current workload snapshot
        auto snapshot = co_await _workload.collect_snapshot(table_s);
        
        // 2. Determine optimal strategy for current workload
        auto optimal_strategy = _selector.select_strategy(table_s);
        
        // 3. Get or create strategy instance
        auto& active_strategy = get_or_create_strategy(
            table_s.id(), optimal_strategy);
        
        // 4. Check if strategy switch is beneficial
        if (should_switch_strategy(table_s, optimal_strategy)) {
            co_await perform_strategy_migration(
                table_s, optimal_strategy);
        }
        
        // 5. Delegate to active strategy
        auto descriptor = co_await active_strategy->get_sstables_for_compaction(
            table_s, control);
        
        // 6. Record performance for learning
        record_compaction_performance(table_s, descriptor);
        
        co_return descriptor;
    }
    
private:
    bool should_switch_strategy(
        compaction_group_view& table_s,
        compaction_strategy_type new_type) {
        
        auto current = _active_strategies[table_s.id()]->type();
        
        if (current == new_type) {
            return false;
        }
        
        // Calculate benefit of switching
        auto current_cost = estimate_current_cost(table_s);
        auto new_cost = estimate_new_strategy_cost(table_s, new_type);
        auto switch_cost = estimate_migration_cost(table_s);
        
        // Switch if long-term benefit > transition cost
        auto benefit = current_cost - new_cost;
        
        return benefit > switch_cost * 1.5;  // 50% margin
    }
    
    future<> perform_strategy_migration(
        compaction_group_view& table_s,
        compaction_strategy_type new_type) {
        
        log.info("Migrating compaction strategy for table {}",
                 table_s.table().schema()->cf_name(),
                 "from", current_strategy_name(),
                 "to", strategy_name(new_type));
        
        // Create new strategy instance
        auto new_strategy = make_compaction_strategy(new_type);
        
        // Gradual migration: reshape SSTables over time
        // Don't force major compaction (too expensive)
        
        // Replace active strategy
        _active_strategies[table_s.id()] = std::move(new_strategy);
        
        co_return;
    }
};

} // namespace compaction
```

### 4. Machine Learning Integration

**Workload prediction model**:
```cpp
// compaction/ml/workload_predictor.hh

namespace compaction {
namespace ml {

class workload_predictor {
    // Simple feed-forward neural network
    struct network {
        std::vector<std::vector<double>> weights_input_hidden;
        std::vector<std::vector<double>> weights_hidden_output;
        std::vector<double> bias_hidden;
        std::vector<double> bias_output;
    };
    
    network _model;
    
    static constexpr size_t INPUT_FEATURES = 20;
    static constexpr size_t HIDDEN_NEURONS = 32;
    static constexpr size_t OUTPUT_CLASSES = 4;  // STCS, LCS, TWCS, Adaptive
    
public:
    // Extract features from workload history
    std::vector<double> extract_features(
        const std::deque<workload_snapshot>& history) {
        
        if (history.size() < 10) {
            return std::vector<double>(INPUT_FEATURES, 0.0);
        }
        
        std::vector<double> features;
        
        // Statistical features
        features.push_back(calculate_mean_read_ratio(history));
        features.push_back(calculate_stddev_read_ratio(history));
        features.push_back(calculate_mean_update_ratio(history));
        features.push_back(calculate_trend_read_ratio(history));
        
        // Temporal features
        features.push_back(detect_hourly_periodicity(history));
        features.push_back(detect_daily_periodicity(history));
        
        // Storage features
        features.push_back(normalize_sstable_count(history.back()));
        features.push_back(normalize_total_size(history.back()));
        features.push_back(history.back().read_amplification);
        
        // Performance features
        features.push_back(history.back().read_latency_p99);
        features.push_back(history.back().write_latency_p99);
        
        // ... add more features up to INPUT_FEATURES
        
        return features;
    }
    
    // Predict best strategy
    compaction_strategy_type predict(
        const std::vector<double>& features) {
        
        // Forward pass through neural network
        auto hidden = forward_layer(
            features, 
            _model.weights_input_hidden,
            _model.bias_hidden,
            activation::relu);
        
        auto output = forward_layer(
            hidden,
            _model.weights_hidden_output,
            _model.bias_output,
            activation::softmax);
        
        // Select class with highest probability
        auto max_idx = std::max_element(output.begin(), output.end()) 
                      - output.begin();
        
        return static_cast<compaction_strategy_type>(max_idx);
    }
    
    // Train model on historical performance data
    future<> train(
        const std::vector<training_example>& examples) {
        
        // Simple gradient descent
        constexpr double learning_rate = 0.01;
        constexpr size_t epochs = 100;
        constexpr size_t batch_size = 32;
        
        for (size_t epoch = 0; epoch < epochs; epoch++) {
            for (size_t i = 0; i < examples.size(); i += batch_size) {
                auto batch = get_batch(examples, i, batch_size);
                
                // Forward pass + backward pass
                auto gradients = compute_gradients(batch);
                
                // Update weights
                apply_gradients(gradients, learning_rate);
                
                // Yield to allow other operations
                if (i % 100 == 0) {
                    co_await seastar::yield();
                }
            }
        }
    }
    
private:
    std::vector<double> forward_layer(
        const std::vector<double>& input,
        const std::vector<std::vector<double>>& weights,
        const std::vector<double>& bias,
        activation_function activation) {
        
        std::vector<double> output(bias.size());
        
        for (size_t i = 0; i < output.size(); i++) {
            output[i] = bias[i];
            
            for (size_t j = 0; j < input.size(); j++) {
                output[i] += input[j] * weights[j][i];
            }
            
            output[i] = activation(output[i]);
        }
        
        return output;
    }
};

} // namespace ml
} // namespace compaction
```

### 5. Hybrid Strategy Executor

**Per-SSTable strategy assignment**:
```cpp
// compaction/hybrid_compaction_executor.hh

namespace compaction {

class hybrid_compaction_executor {
    // Assign different strategies to different SSTable groups
    
    struct sstable_group {
        std::vector<shared_sstable> sstables;
        compaction_strategy_type strategy;
        std::chrono::system_clock::time_point created_at;
    };
    
public:
    // Group SSTables by characteristics
    std::vector<sstable_group> group_sstables(
        compaction_group_view& table_s) {
        
        std::vector<sstable_group> groups;
        
        auto sstables = table_s.get_sstables();
        
        // Group 1: Recent SSTables (hot data) → STCS
        sstable_group recent_group{
            .strategy = compaction_strategy_type::size_tiered
        };
        
        // Group 2: Old SSTables (cold data) → LCS
        sstable_group old_group{
            .strategy = compaction_strategy_type::leveled
        };
        
        auto now = std::chrono::system_clock::now();
        auto threshold = now - std::chrono::hours(24);
        
        for (auto& sst : sstables) {
            auto created = get_creation_time(sst);
            
            if (created > threshold) {
                recent_group.sstables.push_back(sst);
            } else {
                old_group.sstables.push_back(sst);
            }
        }
        
        if (!recent_group.sstables.empty()) {
            groups.push_back(std::move(recent_group));
        }
        if (!old_group.sstables.empty()) {
            groups.push_back(std::move(old_group));
        }
        
        return groups;
    }
    
    // Execute compaction with appropriate strategy per group
    future<> execute_hybrid_compaction(
        const std::vector<sstable_group>& groups,
        compaction_group_view& table_s) {
        
        for (auto& group : groups) {
            auto strategy = make_compaction_strategy(group.strategy);
            
            auto descriptor = co_await strategy->get_sstables_for_compaction(
                table_s, control);
            
            if (descriptor.sstables.empty()) {
                continue;
            }
            
            co_await perform_compaction(descriptor);
        }
    }
};

} // namespace compaction
```

## Configuration

**Enable adaptive compaction**:
```cql
-- Table-level configuration
ALTER TABLE my_table WITH compaction = {
    'class': 'AdaptiveCompactionStrategy',
    
    -- Learning parameters
    'learning': {
        'enabled': true,
        'training_interval_hours': 24,
        'history_window_hours': 168  -- 7 days
    },
    
    -- Strategy switching constraints
    'switching': {
        'min_stability_hours': 6,  -- Don't switch too frequently
        'cost_improvement_threshold': 0.2  -- 20% improvement needed
    },
    
    -- Allowed strategies (can restrict subset)
    'allowed_strategies': ['STCS', 'LCS', 'TWCS'],
    
    -- Fallback if ML fails
    'fallback_strategy': 'STCS'
};

-- Monitor adaptive compaction decisions
SELECT table_name, 
       active_strategy,
       strategy_changes_last_24h,
       predicted_io_savings
FROM system.adaptive_compaction_status;
```

**Global configuration**:
```yaml
# scylla.yaml
adaptive_compaction:
  enabled: true
  
  # ML model settings
  model:
    training_enabled: true
    training_interval_hours: 24
    model_path: /var/lib/scylla/ml_models/compaction/
    
  # Feature collection
  metrics_collection_interval_seconds: 60
  
  # Resource limits for training
  training_cpu_shares: 10  # Low priority
  training_memory_limit_mb: 512
```

## Performance Impact

### Expected Improvements

```
Workload: Mixed (50% read, 50% write) with daily cycles

Current (fixed LCS):
- Write amplification: 45x
- Read amplification: 10x
- Total I/O: 55x user writes

Adaptive (STCS night, LCS day):
- Write amplification: 25x (45% reduction)
- Read amplification: 8x (20% reduction)
- Total I/O: 33x user writes (40% reduction)

Benefit: 40% less I/O = longer SSD life, lower costs
```

### ML Overhead

```
Model training:
- Frequency: Once per 24 hours
- Duration: 5-10 minutes
- CPU: 10% of one core
- Impact: Negligible (background priority)

Prediction:
- Frequency: Every compaction decision (~1/minute)
- Duration: <1ms
- CPU: <0.1%
- Impact: Negligible
```

## Drawbacks

1. **Complexity**: Significantly more complex than fixed strategies
2. **ML Dependency**: Requires training infrastructure and data
3. **Unpredictability**: Strategy may change unexpectedly
4. **Debugging**: Harder to reason about compaction decisions
5. **Training Data**: Requires weeks of operational data for accurate models

## Alternatives

### Alternative 1: Rule-Based Adaptive Strategy

Use expert rules instead of ML.

**Pros**: Simpler, more predictable
**Cons**: Less optimal, can't learn from data

### Alternative 2: Per-Compaction-Group Strategy

Allow different strategies per compaction group manually.

**Pros**: User control, simpler
**Cons**: Manual configuration, no adaptation

## Unresolved Questions

1. **Model Update Frequency**: How often to retrain model?
2. **Cold Start**: What strategy to use before sufficient training data?
3. **Multi-Table Learning**: Can model learn across similar tables?
4. **Explainability**: How to explain strategy decisions to users?

## Implementation Plan

### Phase 1: Workload Characterization (Months 1-3)
- [ ] Metrics collection infrastructure
- [ ] Workload pattern detection
- [ ] Historical data storage
- [ ] Unit tests

### Phase 2: Cost Models (Months 4-6)
- [ ] I/O cost estimation for each strategy
- [ ] Performance impact modeling
- [ ] Transition cost calculation
- [ ] Validation against real workloads

### Phase 3: ML Integration (Months 7-10)
- [ ] Feature engineering
- [ ] Neural network implementation
- [ ] Training pipeline
- [ ] Model persistence
- [ ] Online learning

### Phase 4: Adaptive Strategy (Months 11-14)
- [ ] Strategy selection logic
- [ ] Gradual migration implementation
- [ ] Hybrid executor
- [ ] Performance monitoring

### Phase 5: Production Readiness (Months 15-18)
- [ ] Extensive testing
- [ ] Fallback mechanisms
- [ ] Documentation
- [ ] User controls and overrides
- [ ] Production validation

## Success Metrics

- **I/O Reduction**: 20-30% for mixed workloads
- **Automation**: >90% of tables use adaptive strategy
- **Correctness**: Zero data loss from strategy switches
- **User Satisfaction**: >80% prefer adaptive over manual

## References

- [Compaction Strategies](../compaction/compaction_strategy.hh)
- [Blog: Adaptive Compaction](../blog-series-outline.md#proposal-2-intelligent-adaptive-compaction-strategy)
- [RocksDB Universal Compaction](https://github.com/facebook/rocksdb/wiki/Universal-Compaction)

## Related RFCs

- RFC 0005: Time-Series Optimizations (time-aware strategy selection)
- RFC 0001: OpenTelemetry (workload metrics collection)