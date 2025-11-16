# ScyllaDB WASM User-Defined Functions Examples

This directory contains example WASM UDF implementations demonstrating various use cases for ScyllaDB's WebAssembly-based user-defined functions.

## Examples

### 1. String Transformation (`string_transform.rs`)

A simple UDF that transforms strings by converting to uppercase and replacing patterns.

**Use Case**: Data normalization, text processing

**Compile**:
```bash
rustc --target wasm32-unknown-unknown \
      --crate-type cdylib \
      -C opt-level=3 \
      -o string_transform.wasm \
      string_transform.rs
```

**Register in ScyllaDB**:
```cql
CREATE FUNCTION transform_string(input text)
RETURNS text
LANGUAGE wasm
DETERMINISTIC
AS '0061736d...';  -- WASM bytecode (hex or base64-encoded)
```

**Usage**:
```cql
SELECT user_id, transform_string(username) AS normalized_username
FROM users;
```

### 2. Weighted Average Aggregate (`weighted_average.rs`)

An aggregate UDF that computes weighted averages.

**Use Case**: Analytics, business metrics calculation

**Compile**:
```bash
rustc --target wasm32-unknown-unknown \
      --crate-type cdylib \
      -C opt-level=3 \
      -o weighted_average.wasm \
      weighted_average.rs
```

**Register in ScyllaDB**:
```cql
CREATE AGGREGATE weighted_avg(value double, weight double)
SFUNC accumulate
STYPE frozen<tuple<double, double>>
FINALFUNC finalize
INITCOND (0.0, 0.0)
LANGUAGE wasm;
```

**Usage**:
```cql
SELECT product_id,
       weighted_avg(price, quantity) AS avg_weighted_price
FROM sales
GROUP BY product_id;
```

### 3. JSON Field Extraction (`json_extract.rs`)

A UDF that extracts specific fields from JSON text.

**Use Case**: JSON data processing, avoiding application-side parsing

**Compile**:
```bash
rustc --target wasm32-unknown-unknown \
      --crate-type cdylib \
      -C opt-level=3 \
      -o json_extract.wasm \
      json_extract.rs
```

**Register in ScyllaDB**:
```cql
CREATE FUNCTION json_extract(json_text text, field_name text)
RETURNS text
LANGUAGE wasm
DETERMINISTIC
AS '0061736d...';
```

**Usage**:
```cql
SELECT user_id,
       json_extract(metadata, 'email') AS email,
       json_extract(metadata, 'phone') AS phone
FROM users;
```

## Prerequisites

To compile these examples, you need:

1. **Rust toolchain** with WASM target:
   ```bash
   rustup target add wasm32-unknown-unknown
   ```

2. **wasm-tools** (optional, for inspection and optimization):
   ```bash
   cargo install wasm-tools
   ```

## Compilation Steps

1. Install Rust and WASM target (if not already installed):
   ```bash
   curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
   rustup target add wasm32-unknown-unknown
   ```

2. Compile the UDF:
   ```bash
   rustc --target wasm32-unknown-unknown \
         --crate-type cdylib \
         -C opt-level=3 \
         -o output.wasm \
         input.rs
   ```

3. (Optional) Optimize the WASM binary:
   ```bash
   wasm-opt -O3 output.wasm -o output_optimized.wasm
   ```

4. Convert to hex or base64 for ScyllaDB:
   ```bash
   # Hex encoding
   xxd -p output.wasm | tr -d '\n' > output.hex

   # Base64 encoding
   base64 output.wasm | tr -d '\n' > output.b64
   ```

5. Register in ScyllaDB using the hex or base64-encoded bytecode.

## ScyllaDB Configuration

To use WASM UDFs, ensure your ScyllaDB configuration (`scylla.yaml`) has UDFs enabled:

```yaml
enable_user_defined_functions: true
experimental_features:
  - udf

# WASM-specific configuration
wasm_udf_memory_limit: 16777216  # 16MB
wasm_udf_yield_fuel: 100000
wasm_udf_total_fuel: 100000000
wasm_cache_memory_fraction: 0.01
```

## WASM UDF Best Practices

1. **Keep functions deterministic**: Mark functions as `DETERMINISTIC` when they always return the same result for the same input. This enables result caching.

2. **Limit memory usage**: WASM UDFs have memory limits. Avoid allocating large amounts of memory.

3. **Use efficient algorithms**: WASM execution is slightly slower than native code. Choose efficient algorithms.

4. **Handle nulls properly**: Use `CALLED ON NULL INPUT` if your function handles nulls, or `RETURNS NULL ON NULL INPUT` if it doesn't.

5. **Test thoroughly**: Test your UDFs with various inputs before deploying to production.

6. **Monitor performance**: Use ScyllaDB metrics to monitor UDF execution time and cache hit rates:
   ```cql
   SELECT * FROM system.metrics WHERE name LIKE 'wasm%';
   ```

## Performance Considerations

- **JIT Compilation**: ScyllaDB uses Wasmtime's JIT compiler for fast execution
- **Result Caching**: Deterministic functions benefit from automatic result caching
- **Instance Pooling**: WASM instances are pooled and reused to amortize compilation cost
- **Fuel Metering**: Functions are limited by "fuel" to prevent infinite loops

## Security

WASM UDFs run in a sandboxed environment with:
- Memory isolation
- CPU quota enforcement (fuel-based)
- No access to file system or network
- No access to system calls

## Troubleshooting

**Problem**: Function compilation fails
- Ensure WASM binary is valid: `wasm-validate output.wasm`
- Check ABI compatibility (should export `_scylla_abi`)

**Problem**: Function execution times out
- Reduce `wasm_udf_total_fuel` or optimize your function
- Check for infinite loops

**Problem**: Out of memory errors
- Reduce memory allocation in your function
- Increase `wasm_udf_memory_limit` in configuration

## Resources

- [WebAssembly Documentation](https://webassembly.org/)
- [Rust and WebAssembly Guide](https://rustwasm.github.io/docs/book/)
- [Wasmtime Documentation](https://docs.wasmtime.dev/)
- [ScyllaDB UDF Documentation](https://docs.scylladb.com/)

## Contributing

To add more examples:
1. Create a new `.rs` file in this directory
2. Follow the existing code structure (ABI version 2, proper exports)
3. Add compilation and usage instructions to this README
4. Test thoroughly with ScyllaDB
