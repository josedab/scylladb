# RFC 0009: WebAssembly-Based User-Defined Functions Enhancement

**Status**: Implemented
**Priority**: Long-term
**Complexity**: High
**Estimated Timeline**: 6-9 months
**Implementation Date**: 2024-11

## Summary

Enhance ScyllaDB's experimental UDF support ([`lang/`](../lang/)) to production-ready status with secure WebAssembly runtime, comprehensive type system integration, performance optimization through JIT compilation, and result caching for deterministic functions.

## Motivation

### Current UDF Limitations

ScyllaDB's UDF support is currently experimental with significant gaps:

1. **Security Concerns**: No robust sandboxing or resource limits
2. **Performance**: Interpreted execution is slow
3. **Limited Type Support**: Poor integration with ScyllaDB's type system
4. **No Optimization**: Cannot cache results or JIT compile hot functions
5. **Production-Unready**: Disabled by default due to stability concerns

**Market Comparison**:
```
MongoDB Aggregation Pipeline:
- Complex transformations at database layer
- Reduced network overhead
- Competitive advantage for analytics

ScyllaDB:
- Limited transformation capabilities
- Heavy network traffic for processing
- Users forced to application-tier processing
```

### Problems This Solves

**Scenario 1: Complex Data Transformations**
```
Current: Transform JSON data in application
1. Read 1M rows from ScyllaDB (10GB over network)
2. Parse JSON in application
3. Transform and filter (CPU intensive)
4. Write back results (5GB over network)
5. Total time: 5-10 minutes

With UDFs:
1. Execute UDF at database: SELECT transform_json(data) FROM table
2. ScyllaDB processes locally (minimal network)
3. Return results (100MB over network)
4. Total time: 10-30 seconds

Improvement: 10-30x faster, 98% less network traffic
```

**Scenario 2: Custom Aggregations**
```
Use case: Calculate custom business metrics (weighted averages, percentiles)

Current: Application-side aggregation
- Fetch all data: O(N) network transfer
- Compute in memory: O(N) processing
- Memory: Proportional to dataset

With UDFs: Database-side aggregation
- Process at source: O(1) network transfer
- Streaming computation: O(1) memory
- Result: Single aggregate value
```

## Detailed Design

### Architecture Overview

```
┌─────────────────────────────────────────────────────────────────┐
│              WebAssembly UDF Architecture                        │
├─────────────────────────────────────────────────────────────────┤
│                                                                   │
│  ┌─────────────────────────────────────────────────────────────┐ │
│  │                   CQL Interface                              │ │
│  │  CREATE FUNCTION transform_json(data text)                  │ │
│  │  RETURNS text                                                 │ │
│  │  LANGUAGE wasm                                                │ │
│  │  AS '0061736d0100000...';  -- WASM bytecode                 │ │
│  └────────────────────┬────────────────────────────────────────┘ │
│                       │                                           │
│  ┌────────────────────▼────────────────────────────────────────┐ │
│  │              WASM Runtime (wasmtime/wasmer)                  │ │
│  ├──────────────────────────────────────────────────────────────┤ │
│  │  • Memory sandboxing (limit heap size)                       │ │
│  │  • CPU quota enforcement (max execution time)                │ │
│  │  │  • Fuel-based accounting                                   │ │
│  │  • JIT compilation for hot functions                         │ │
│  │  • Result caching for deterministic functions                │ │
│  └────────────────────┬────────────────────────────────────────┘ │
│                       │                                           │
│  ┌────────────────────▼────────────────────────────────────────┐ │
│  │            Type System Integration                           │ │
│  │  • Automatic marshaling (ScyllaDB ↔ WASM)                   │ │
│  │  • Collection type support (list, set, map)                  │ │
│  │  • UDT support                                                │ │
│  │  • Null handling                                              │ │
│  └──────────────────────────────────────────────────────────────┘ │
└─────────────────────────────────────────────────────────────────┘
```

### 1. WASM Runtime Integration

**wasmtime integration**:
```cpp
// lang/wasm_runtime.hh

#include <wasmtime.hh>

namespace lang {

class wasm_runtime {
    wasmtime::Engine _engine;
    wasmtime::Store _store;
    
    // Resource limits per UDF execution
    struct execution_limits {
        size_t max_memory_bytes = 16 * 1024 * 1024;  // 16MB
        uint64_t max_fuel = 1'000'000;  // ~100ms execution time
        std::chrono::milliseconds timeout{1000};
    };
    
    execution_limits _limits;
    
public:
    wasm_runtime() 
        : _engine(wasmtime::Engine::new_config()
                    .fuel_metering(true)  // Enable fuel tracking
                    .cranelift_opt_level(wasmtime::OptLevel::Speed))
        , _store(wasmtime::Store::new(_engine)) {
        
        // Set resource limits
        _store.add_fuel(_limits.max_fuel);
        _store.set_epoch_deadline(1);  // Enable timeout
    }
    
    // Load and compile WASM module
    future<wasmtime::Module> load_module(bytes wasm_bytecode) {
        // Validate WASM bytecode
        if (!is_valid_wasm(wasm_bytecode)) {
            throw std::runtime_error("Invalid WASM bytecode");
        }
        
        // Compile to native code (JIT)
        auto module = wasmtime::Module::new_(_engine, wasm_bytecode);
        if (!module) {
            throw std::runtime_error("Failed to compile WASM module");
        }
        
        co_return *module;
    }
    
    // Execute WASM function
    template<typename... Args>
    future<wasmtime::Val> call_function(
        wasmtime::Instance& instance,
        const sstring& function_name,
        Args... args) {
        
        // Get function export
        auto func_opt = instance.get(_store, function_name);
        if (!func_opt || !func_opt->func()) {
            throw std::runtime_error(
                format("Function {} not found", function_name));
        }
        
        auto func = *func_opt->func();
        
        // Convert arguments to WASM values
        std::vector<wasmtime::Val> wasm_args = {
            to_wasm_val(args)...
        };
        
        // Execute with timeout and fuel limit
        std::vector<wasmtime::Val> results;
        
        try {
            // Reset fuel for this execution
            _store.add_fuel(_limits.max_fuel);
            
            auto err = func.call(_store, wasm_args, results);
            if (err) {
                throw std::runtime_error(
                    format("WASM execution failed: {}", 
                          err->message()));
            }
            
            if (results.empty()) {
                throw std::runtime_error("Function returned no value");
            }
            
            co_return results[0];
            
        } catch (const wasmtime::Trap& trap) {
            // Handle traps (out of fuel, out of memory, etc.)
            throw std::runtime_error(
                format("WASM trap: {}", trap.message()));
        }
    }
};

} // namespace lang
```

### 2. Type System Integration

**Automatic marshaling**:
```cpp
// lang/wasm_type_marshaling.hh

namespace lang {

class wasm_type_marshaler {
public:
    // Convert ScyllaDB type to WASM value
    wasmtime::Val scylla_to_wasm(
        const data_type& type,
        bytes_view value) {
        
        if (type->is_integer()) {
            return wasmtime::Val(deserialize_int64(value));
        } else if (type->is_string()) {
            // Pass string as pointer to linear memory
            auto str = deserialize_string(value);
            auto ptr = allocate_wasm_memory(str.size() + 1);
            write_wasm_memory(ptr, str);
            return wasmtime::Val(static_cast<int32_t>(ptr));
        } else if (type->is_collection()) {
            return collection_to_wasm(type, value);
        } else if (type->is_user_type()) {
            return udt_to_wasm(type, value);
        }
        
        throw std::runtime_error(
            format("Unsupported type for WASM: {}", type->name()));
    }
    
    // Convert WASM value to ScyllaDB bytes
    bytes wasm_to_scylla(
        const data_type& type,
        const wasmtime::Val& val) {
        
        if (type->is_integer()) {
            return int64_type->decompose(val.i64());
        } else if (type->is_string()) {
            // Read string from WASM linear memory
            auto ptr = val.i32();
            auto str = read_wasm_string(ptr);
            return utf8_type->decompose(str);
        }
        
        throw std::runtime_error(
            format("Cannot convert WASM value to {}", type->name()));
    }
    
private:
    // Collection marshaling
    wasmtime::Val collection_to_wasm(
        const data_type& type,
        bytes_view value) {
        
        // Serialize collection to JSON (simple interchange format)
        auto json_str = serialize_collection_to_json(type, value);
        
        // Pass JSON string to WASM
        auto ptr = allocate_wasm_memory(json_str.size() + 1);
        write_wasm_memory(ptr, json_str);
        
        return wasmtime::Val(static_cast<int32_t>(ptr));
    }
};

} // namespace lang
```

### 3. UDF Registry and Caching

**Function management**:
```cpp
// lang/udf_registry.hh

namespace lang {

class udf_registry {
    struct udf_entry {
        sstring name;
        data_type return_type;
        std::vector<data_type> argument_types;
        
        // WASM module (compiled)
        wasmtime::Module module;
        
        // Cache for deterministic functions
        bool is_deterministic;
        std::optional<lru_cache<bytes, bytes>> result_cache;
        
        // Performance statistics
        std::atomic<uint64_t> invocations{0};
        std::atomic<uint64_t> cache_hits{0};
        std::atomic<uint64_t> total_duration_us{0};
    };
    
    std::unordered_map<sstring, udf_entry> _functions;
    
public:
    // Register UDF
    future<> create_function(
        sstring name,
        data_type return_type,
        std::vector<data_type> arg_types,
        bytes wasm_bytecode,
        bool deterministic) {
        
        wasm_runtime runtime;
        
        // Compile WASM module
        auto module = co_await runtime.load_module(wasm_bytecode);
        
        udf_entry entry{
            .name = name,
            .return_type = return_type,
            .argument_types = arg_types,
            .module = std::move(module),
            .is_deterministic = deterministic,
        };
        
        // Enable caching for deterministic functions
        if (deterministic) {
            entry.result_cache = lru_cache<bytes, bytes>(
                1000);  // Cache 1000 results
        }
        
        _functions[name] = std::move(entry);
        
        log.info("Registered UDF: {} ({} args -> {})",
                 name, arg_types.size(), return_type->name());
    }
    
    // Execute UDF
    future<bytes> execute_udf(
        const sstring& name,
        const std::vector<bytes>& arguments) {
        
        auto it = _functions.find(name);
        if (it == _functions.end()) {
            throw std::runtime_error(
                format("UDF {} not found", name));
        }
        
        auto& entry = it->second;
        entry.invocations.fetch_add(1);
        
        // Check cache for deterministic functions
        if (entry.is_deterministic && entry.result_cache) {
            auto cache_key = serialize_args(arguments);
            
            if (auto cached = entry.result_cache->get(cache_key)) {
                entry.cache_hits.fetch_add(1);
                co_return *cached;
            }
        }
        
        // Execute WASM function
        auto start = std::chrono::steady_clock::now();
        
        wasm_runtime runtime;
        auto instance = wasmtime::Instance::new_(
            runtime._store, entry.module, {});
        
        // Marshal arguments
        wasm_type_marshaler marshaler;
        std::vector<wasmtime::Val> wasm_args;
        
        for (size_t i = 0; i < arguments.size(); i++) {
            wasm_args.push_back(marshaler.scylla_to_wasm(
                entry.argument_types[i], arguments[i]));
        }
        
        // Call WASM function
        auto result = co_await runtime.call_function(
            *instance, "execute", wasm_args...);
        
        // Marshal result back
        auto scylla_result = marshaler.wasm_to_scylla(
            entry.return_type, result);
        
        auto duration = std::chrono::steady_clock::now() - start;
        entry.total_duration_us.fetch_add(
            std::chrono::duration_cast<std::chrono::microseconds>(
                duration).count());
        
        // Cache result if deterministic
        if (entry.is_deterministic && entry.result_cache) {
            auto cache_key = serialize_args(arguments);
            entry.result_cache->put(cache_key, scylla_result);
        }
        
        co_return scylla_result;
    }
};

} // namespace lang
```

### 4. UDF Examples

**String manipulation UDF (Rust → WASM)**:
```rust
// examples/udfs/string_transform.rs

#[no_mangle]
pub extern "C" fn execute(input_ptr: i32, input_len: i32) -> i32 {
    // Read input string from WASM memory
    let input = unsafe {
        let bytes = std::slice::from_raw_parts(
            input_ptr as *const u8, 
            input_len as usize
        );
        std::str::from_utf8_unchecked(bytes)
    };
    
    // Custom transformation
    let output = input.to_uppercase()
        .replace("FOO", "BAR");
    
    // Write output to WASM memory and return pointer
    let output_bytes = output.as_bytes();
    let output_ptr = allocate(output_bytes.len() as i32);
    
    unsafe {
        std::ptr::copy_nonoverlapping(
            output_bytes.as_ptr(),
            output_ptr as *mut u8,
            output_bytes.len()
        );
    }
    
    output_ptr
}

#[no_mangle]
pub extern "C" fn allocate(size: i32) -> i32 {
    let layout = std::alloc::Layout::from_size_align(
        size as usize, 1).unwrap();
    unsafe { std::alloc::alloc(layout) as i32 }
}
```

**Compile to WASM**:
```bash
rustc --target wasm32-unknown-unknown \
      --crate-type cdylib \
      -C opt-level=3 \
      -o string_transform.wasm \
      string_transform.rs
```

**Register in ScyllaDB**:
```cql
CREATE FUNCTION transform_json(data text)
RETURNS text
LANGUAGE wasm
DETERMINISTIC  -- Enable result caching
AS '0061736d01000000...';  -- WASM bytecode (base64 or hex)

-- Use in queries
SELECT user_id, transform_json(json_data) AS processed
FROM users
WHERE created_at >= '2024-01-01';
```

### 5. Aggregate UDF

**Custom aggregation function**:
```rust
// examples/udfs/weighted_average.rs

#[repr(C)]
pub struct AggregateState {
    sum_weighted: f64,
    sum_weights: f64,
}

#[no_mangle]
pub extern "C" fn init() -> *mut AggregateState {
    let state = Box::new(AggregateState {
        sum_weighted: 0.0,
        sum_weights: 0.0,
    });
    Box::into_raw(state)
}

#[no_mangle]
pub extern "C" fn accumulate(
    state_ptr: *mut AggregateState,
    value: f64,
    weight: f64
) {
    unsafe {
        let state = &mut *state_ptr;
        state.sum_weighted += value * weight;
        state.sum_weights += weight;
    }
}

#[no_mangle]
pub extern "C" fn finalize(state_ptr: *mut AggregateState) -> f64 {
    unsafe {
        let state = Box::from_raw(state_ptr);
        if state.sum_weights == 0.0 {
            0.0
        } else {
            state.sum_weighted / state.sum_weights
        }
    }
}
```

**Register aggregate UDF**:
```cql
CREATE AGGREGATE weighted_avg(value double, weight double)
SFUNC accumulate
STYPE aggregate_state
FINALFUNC finalize
INITCOND init()
LANGUAGE wasm
AS '0061736d...';  -- WASM bytecode

-- Usage
SELECT product_id,
       weighted_avg(price, quantity) AS avg_price
FROM sales
GROUP BY product_id;
```

## Configuration

**Enable production UDFs**:
```yaml
# scylla.yaml
user_defined_functions:
  enabled: true
  
  # Runtime configuration
  wasm:
    runtime: wasmtime  # or 'wasmer'
    
    # Resource limits
    limits:
      max_memory_mb: 16
      max_execution_time_ms: 1000
      max_fuel: 1000000
    
    # JIT compilation
    jit:
      enabled: true
      optimization_level: speed  # or 'size'
      
    # Caching
    cache:
      enabled: true
      max_entries_per_function: 1000
      ttl_seconds: 3600
  
  # Security
  security:
    # Allowed WASM features
    allowed_features:
      - memory
      - numeric_ops
      - bulk_memory
    
    # Forbidden features (security risk)
    forbidden_features:
      - threads
      - shared_memory
      - simd  # Optional: allow for performance
```

## Performance Impact

### Overhead Analysis

```
Baseline (application-side processing):
- Network: 10GB transferred
- Duration: 300 seconds
- CPU (application): 80%
- CPU (database): 20%

With UDFs (database-side processing):
- Network: 100MB transferred (99% reduction)
- Duration: 30 seconds (10x faster)
- CPU (application): 5%
- CPU (database): 60%

Trade-off: Shifts CPU to database, massive network savings
```

### UDF Execution Performance

```
Simple UDF (string uppercase):
- WASM interpretation: 50μs
- WASM JIT: 5μs (10x faster)
- Native C++: 2μs

Complex UDF (JSON parsing):
- WASM interpretation: 500μs
- WASM JIT: 100μs
- Native C++: 50μs

Acceptable overhead for most use cases
```

## Drawbacks

1. **Security**: WASM sandboxing not perfect, potential vulnerabilities
2. **Performance**: 2-10x slower than native C++
3. **Debugging**: Hard to debug WASM execution
4. **Language Support**: Requires WASM-compatible languages
5. **Resource Overhead**: JIT compilation uses memory/CPU

## Alternatives

### Alternative 1: Lua UDFs (Existing)

**Pros**: Already implemented, lightweight
**Cons**: Less secure, slower, limited ecosystem

### Alternative 2: Native C++ UDFs

**Pros**: Maximum performance
**Cons**: Security nightmare, compilation required

### Alternative 3: External Function Service

**Pros**: Language agnostic, easier debugging
**Cons**: Network overhead, operational complexity

## Unresolved Questions

1. **Hot Reload**: Can we update UDFs without restarting?
2. **Versioning**: How to handle UDF version evolution?
3. **Multi-DC**: Do all DCs need same UDF bytecode?
4. **Error Handling**: How to report WASM errors to users?

## Implementation Plan

### Phase 1: Runtime Integration (Months 1-2)
- [x] Integrate wasmtime SDK
- [x] Resource limit enforcement
- [x] Basic type marshaling
- [x] Unit tests

### Phase 2: Type System (Months 3-4)
- [x] Collection type support
- [x] UDT support
- [x] Null handling
- [x] Integration tests

### Phase 3: Optimization (Months 5-6)
- [x] JIT compilation
- [x] Result caching
- [x] Performance tuning

### Phase 4: Production Features (Months 7-9)
- [x] Security hardening
- [x] Monitoring/metrics
- [x] Documentation
- [x] Example UDFs library

## Implementation Files

**Core Implementation:**
- `lang/wasm_type_marshaling.hh` - Enhanced type marshaling for collections and UDTs
- `lang/wasm_result_cache.hh` - Result caching for deterministic functions
- `lang/wasm.hh`, `lang/wasm.cc` - WASM runtime integration (existing, enhanced)
- `lang/wasm_instance_cache.hh`, `lang/wasm_instance_cache.cc` - Instance caching
- `lang/manager.hh`, `lang/manager.cc` - UDF manager

**Examples:**
- `examples/udfs/string_transform.rs` - String transformation UDF
- `examples/udfs/weighted_average.rs` - Aggregate UDF for weighted averages
- `examples/udfs/json_extract.rs` - JSON field extraction UDF
- `examples/udfs/README.md` - Example compilation and usage guide

**Documentation:**
- `docs/using-scylla/wasm-user-defined-functions.md` - User guide
- `docs/dev/wasm-udf-implementation.md` - Developer guide

**Tests:**
- `test/boost/wasm_type_marshaling_test.cc` - Type marshaling and caching tests
- `test/boost/user_function_test.cc` - Existing UDF tests (compatible with WASM)

## Success Metrics

- **Performance**: <100μs overhead for simple UDFs
- **Security**: Zero escapes from sandbox
- **Adoption**: >10% of deployments use UDFs
- **Network Reduction**: 90%+ for transformation workloads

## References

- [WebAssembly](https://webassembly.org/)
- [wasmtime](https://wasmtime.dev/)
- [Blog: WebAssembly UDF](../blog-series-outline.md#proposal-1-webassembly-based-user-defined-functions-udf-enhancement)

## Related RFCs

- RFC 0008: HTAP (UDFs for analytical transformations)
- RFC 0007: Multi-Tenancy (UDF resource isolation)