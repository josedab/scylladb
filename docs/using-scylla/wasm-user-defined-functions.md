# WebAssembly User-Defined Functions (UDFs)

ScyllaDB supports user-defined functions (UDFs) written in WebAssembly (WASM), enabling high-performance custom data transformations and aggregations at the database layer.

## Overview

WebAssembly UDFs provide:

- **Performance**: Near-native execution speed through JIT compilation
- **Security**: Sandboxed execution with resource limits
- **Language Flexibility**: Write UDFs in any language that compiles to WASM (Rust, C, C++, AssemblyScript, etc.)
- **Result Caching**: Automatic caching of deterministic function results
- **Type Safety**: Full integration with ScyllaDB's type system

## Benefits

### Reduced Network Traffic

Process data at the source instead of transferring it to the application:

```cql
-- Without UDFs: Transfer 1GB of data to application for processing
SELECT * FROM large_table;

-- With UDFs: Process at database, return only results
SELECT id, transform_data(raw_data) FROM large_table;
```

**Result**: 90%+ reduction in network traffic for transformation workloads.

### Custom Aggregations

Implement complex business metrics directly in the database:

```cql
SELECT product_id,
       weighted_avg(price, quantity) AS avg_price,
       custom_percentile(values, 0.95) AS p95
FROM sales
GROUP BY product_id;
```

### JSON Processing

Extract and transform JSON data without application-side parsing:

```cql
SELECT user_id,
       json_extract(metadata, 'email') AS email,
       json_transform(settings, 'theme') AS theme
FROM users;
```

## Enabling WASM UDFs

### Configuration

Add to `scylla.yaml`:

```yaml
# Enable user-defined functions
enable_user_defined_functions: true

# Enable UDF experimental feature
experimental_features:
  - udf

# WASM-specific configuration
wasm_udf_memory_limit: 16777216  # 16MB per UDF invocation
wasm_udf_yield_fuel: 100000      # Fuel before yielding
wasm_udf_total_fuel: 100000000   # Total fuel limit (prevents infinite loops)

# Instance caching
wasm_cache_memory_fraction: 0.01  # 1% of shard memory for instance cache
wasm_cache_timeout_in_ms: 5000    # Cache timeout
wasm_cache_instance_size_limit: 1048576  # 1MB instance size limit
```

### Restart ScyllaDB

```bash
sudo systemctl restart scylla-server
```

## Creating WASM UDFs

### 1. Write the Function

Example in Rust (`uppercase.rs`):

```rust
#![no_std]
#![no_main]

use core::slice;
use core::str;

extern crate alloc;
use alloc::string::String;

// Required: Export ABI version
#[no_mangle]
pub extern "C" fn _scylla_abi() -> u32 {
    2
}

// Required: Memory allocation
#[no_mangle]
pub extern "C" fn _scylla_malloc(size: i32) -> i32 {
    // Allocate memory (implementation depends on your allocator)
    unimplemented!()
}

// Required: Memory deallocation
#[no_mangle]
pub extern "C" fn _scylla_free(ptr: i32) {
    // Free memory
}

// Your UDF function
// Takes packed i64: high 32 bits = size, low 32 bits = pointer
// Returns packed i64 with same format
#[no_mangle]
pub extern "C" fn execute(input_packed: i64) -> i64 {
    let input_size = (input_packed >> 32) as i32;
    let input_ptr = (input_packed & 0xffffffff) as i32;

    // Handle null
    if input_size == -1 {
        return -1i64 << 32;
    }

    // Read input
    let input = unsafe {
        let bytes = slice::from_raw_parts(
            input_ptr as *const u8,
            input_size as usize
        );
        str::from_utf8_unchecked(bytes)
    };

    // Transform
    let output = input.to_uppercase();

    // Allocate and return
    let output_bytes = output.as_bytes();
    let output_ptr = _scylla_malloc(output_bytes.len() as i32);

    unsafe {
        core::ptr::copy_nonoverlapping(
            output_bytes.as_ptr(),
            output_ptr as *mut u8,
            output_bytes.len()
        );
    }

    ((output_bytes.len() as i64) << 32) | (output_ptr as i64)
}
```

### 2. Compile to WASM

```bash
rustc --target wasm32-unknown-unknown \
      --crate-type cdylib \
      -C opt-level=3 \
      -o uppercase.wasm \
      uppercase.rs
```

### 3. Convert to Hex

```bash
xxd -p uppercase.wasm | tr -d '\n' > uppercase.hex
```

### 4. Register in ScyllaDB

```cql
CREATE FUNCTION uppercase(input text)
RETURNS text
LANGUAGE wasm
DETERMINISTIC  -- Enable result caching
AS '0061736d0100...';  -- Paste hex content
```

## Using WASM UDFs

### Scalar Functions

```cql
-- Use in SELECT
SELECT id, uppercase(name) FROM users;

-- Use in WHERE
SELECT * FROM products WHERE uppercase(category) = 'ELECTRONICS';

-- Use in INSERT
INSERT INTO logs (id, message) VALUES (1, uppercase('hello'));
```

### Aggregate Functions

```cql
CREATE AGGREGATE my_sum(value int)
SFUNC accumulate
STYPE int
FINALFUNC finalize
INITCOND 0
LANGUAGE wasm;

SELECT category, my_sum(price) FROM products GROUP BY category;
```

### Deterministic vs Non-Deterministic

**Deterministic** functions always return the same result for the same input:

```cql
-- Enable caching
CREATE FUNCTION hash_value(input text)
RETURNS text
LANGUAGE wasm
DETERMINISTIC
AS '...';
```

**Non-deterministic** functions may return different results:

```cql
-- No caching
CREATE FUNCTION add_timestamp(input text)
RETURNS text
LANGUAGE wasm
AS '...';
```

## Type System Support

### Primitive Types

| CQL Type | WASM Type | Notes |
|----------|-----------|-------|
| boolean  | i32       | 0 = false, 1 = true |
| tinyint  | i32       | Signed 8-bit |
| smallint | i32       | Signed 16-bit |
| int      | i32       | Signed 32-bit |
| bigint   | i64       | Signed 64-bit |
| float    | f32       | IEEE 754 single |
| double   | f64       | IEEE 754 double |
| text     | i64       | Packed (size, pointer) |
| blob     | i64       | Packed (size, pointer) |

### Collection Types

Collections are serialized as JSON:

```rust
// List<int>: [1, 2, 3]
// Set<text>: ["a", "b", "c"]
// Map<text, int>: {"key1": 1, "key2": 2}
```

### User Defined Types (UDTs)

UDTs are serialized as JSON objects:

```cql
CREATE TYPE address (
    street text,
    city text,
    zipcode int
);

-- JSON representation:
-- {"street": "123 Main St", "city": "NYC", "zipcode": 10001}
```

## Performance

### JIT Compilation

ScyllaDB uses Wasmtime's JIT compiler for near-native performance:

- First call: Compilation overhead (~1-10ms)
- Subsequent calls: Near-native speed (~microseconds)
- Instance pooling amortizes compilation cost

### Result Caching

Deterministic functions benefit from automatic result caching:

```
Without cache:     With cache:
Query 1: 10ms      Query 1: 10ms (cache miss)
Query 2: 10ms      Query 2: 0.1ms (cache hit)
Query 3: 10ms      Query 3: 0.1ms (cache hit)
```

Cache size controlled by `wasm_cache_memory_fraction`.

### Performance Tips

1. **Mark functions as DETERMINISTIC** when applicable
2. **Minimize memory allocations** inside hot loops
3. **Use efficient algorithms** - WASM is ~2-5x slower than native C++
4. **Batch process** when possible
5. **Monitor metrics** to identify slow functions

## Resource Limits

WASM UDFs are subject to strict resource limits for security:

| Resource | Limit | Configuration |
|----------|-------|---------------|
| Memory   | 16MB  | `wasm_udf_memory_limit` |
| Execution time | Based on fuel | `wasm_udf_total_fuel` |
| Stack size | 512KB | Fixed |

### Fuel Metering

Fuel is a virtual resource that limits execution:

- Each WASM instruction consumes fuel
- When fuel is exhausted, execution terminates
- Prevents infinite loops and DoS attacks

```yaml
wasm_udf_yield_fuel: 100000      # Yield to scheduler after this much fuel
wasm_udf_total_fuel: 100000000   # Total fuel before termination
```

## Monitoring

### Metrics

ScyllaDB exposes metrics for WASM UDFs:

```bash
# Instance cache metrics
wasm_instance_cache_hits
wasm_instance_cache_misses
wasm_instance_cache_size

# Result cache metrics
wasm_result_cache_hits
wasm_result_cache_misses
wasm_result_cache_hit_rate

# Execution metrics
wasm_function_invocations
wasm_function_duration_us
```

### Query Metrics

```cql
-- View UDF performance
SELECT * FROM system.metrics WHERE name LIKE 'wasm%';
```

## Security

### Sandboxing

WASM UDFs run in a sandboxed environment:

- **Memory isolation**: Cannot access ScyllaDB's memory
- **No system calls**: Cannot access file system or network
- **No threads**: Single-threaded execution only
- **CPU quotas**: Fuel-based execution limits

### Best Practices

1. **Review UDF code** before deployment
2. **Test with malicious inputs** (SQL injection, buffer overflows)
3. **Set conservative resource limits**
4. **Monitor for unusual execution times**
5. **Use DETERMINISTIC only when truly deterministic**

## Troubleshooting

### Compilation Errors

```
Error: Failed to compile WASM module
```

**Solutions**:
- Validate WASM: `wasm-validate your.wasm`
- Ensure exports: `_scylla_abi`, `_scylla_malloc`, `_scylla_free`, `execute`
- Check ABI version (must be 2)

### Execution Timeouts

```
Error: WASM trap: out of fuel
```

**Solutions**:
- Optimize your function (reduce loop iterations)
- Increase `wasm_udf_total_fuel`
- Check for infinite loops

### Out of Memory

```
Error: WASM trap: out of memory
```

**Solutions**:
- Reduce memory allocations in your function
- Increase `wasm_udf_memory_limit`
- Process data in smaller chunks

### Cache Misses

Low cache hit rate for deterministic functions:

**Solutions**:
- Verify function is truly deterministic
- Increase `wasm_cache_memory_fraction`
- Check if arguments are being properly serialized

## Examples

See [`examples/udfs/`](../examples/udfs/) for complete examples:

- **string_transform.rs**: String manipulation
- **weighted_average.rs**: Custom aggregation
- **json_extract.rs**: JSON processing

## Limitations

1. **No external dependencies**: Cannot call external libraries or services
2. **Single-threaded**: No parallel execution within UDF
3. **Limited memory**: 16MB default limit
4. **No floating-point exceptions**: Follows WebAssembly spec
5. **No SIMD (yet)**: SIMD support planned for future

## Migration from Lua UDFs

Existing Lua UDFs can be migrated to WASM for better performance:

**Before (Lua)**:
```cql
CREATE FUNCTION uppercase_lua(input text)
RETURNS text
LANGUAGE lua
AS 'return string.upper(input)';
```

**After (WASM)**:
```cql
CREATE FUNCTION uppercase_wasm(input text)
RETURNS text
LANGUAGE wasm
DETERMINISTIC
AS '0061736d...';
```

**Performance improvement**: 5-10x faster execution

## Future Enhancements

Planned improvements for WASM UDFs:

- **SIMD support**: Vectorized operations
- **Hot reload**: Update UDFs without restart
- **Multi-version**: Support multiple UDF versions
- **Better debugging**: Source maps and stack traces
- **More languages**: Official support for C++, AssemblyScript

## Resources

- [WebAssembly Specification](https://webassembly.org/)
- [Rust WASM Guide](https://rustwasm.github.io/docs/book/)
- [Wasmtime Documentation](https://docs.wasmtime.dev/)
- [RFC 0009: WASM UDFs](../rfcs/0009-wasm-user-defined-functions.md)
- [Example UDFs](../examples/udfs/)

## Support

For issues and questions:

- [ScyllaDB GitHub Issues](https://github.com/scylladb/scylladb/issues)
- [ScyllaDB Community Forum](https://forum.scylladb.com/)
- [ScyllaDB Slack](https://scylladb-users.slack.com/)
