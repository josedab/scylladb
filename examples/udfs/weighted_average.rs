/*
 * Copyright (C) 2024-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

//! Example WASM UDF: Weighted Average Aggregate
//!
//! This example demonstrates a WASM user-defined aggregate function
//! that computes a weighted average.
//!
//! Compile with:
//! ```bash
//! rustc --target wasm32-unknown-unknown \
//!       --crate-type cdylib \
//!       -C opt-level=3 \
//!       -o weighted_average.wasm \
//!       weighted_average.rs
//! ```
//!
//! Use in ScyllaDB:
//! ```cql
//! CREATE AGGREGATE weighted_avg(value double, weight double)
//! SFUNC accumulate
//! STYPE frozen<tuple<double, double>>
//! FINALFUNC finalize
//! INITCOND (0.0, 0.0)
//! LANGUAGE wasm;
//! ```

#![no_std]
#![no_main]

use core::panic::PanicInfo;

// ABI version 2
#[no_mangle]
pub extern "C" fn _scylla_abi() -> u32 {
    2
}

// Aggregate state: (sum_weighted, sum_weights)
#[repr(C)]
pub struct AggregateState {
    sum_weighted: f64,
    sum_weights: f64,
}

// Initialize aggregate state
#[no_mangle]
pub extern "C" fn init() -> i64 {
    // Return a packed i64 representing the initial state (0.0, 0.0)
    // In a real implementation, this would allocate and return a pointer
    // For simplicity, we'll use inline state
    0
}

// Accumulate function: takes current state, value, and weight
// state_packed contains the state as (sum_weighted, sum_weights)
// Returns updated state
#[no_mangle]
pub extern "C" fn accumulate(
    state_packed: i64,
    value: f64,
    weight: f64
) -> i64 {
    // Extract state from packed value
    let sum_weighted = f64::from_bits((state_packed >> 32) as u64);
    let sum_weights = f64::from_bits((state_packed & 0xffffffff) as u64);

    // Update state
    let new_sum_weighted = sum_weighted + (value * weight);
    let new_sum_weights = sum_weights + weight;

    // Pack updated state
    ((new_sum_weighted.to_bits() as i64) << 32) | (new_sum_weights.to_bits() as i64)
}

// Finalize function: compute final weighted average
#[no_mangle]
pub extern "C" fn finalize(state_packed: i64) -> f64 {
    // Extract state
    let sum_weighted = f64::from_bits((state_packed >> 32) as u64);
    let sum_weights = f64::from_bits((state_packed & 0xffffffff) as u64);

    // Compute weighted average
    if sum_weights == 0.0 {
        0.0
    } else {
        sum_weighted / sum_weights
    }
}

#[panic_handler]
fn panic(_info: &PanicInfo) -> ! {
    loop {}
}
