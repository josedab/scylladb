/*
 * Copyright (C) 2024-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

//! Example WASM UDF: String Transformation
//!
//! This example demonstrates a simple WASM user-defined function that
//! transforms strings by converting them to uppercase and replacing patterns.
//!
//! Compile with:
//! ```bash
//! rustc --target wasm32-unknown-unknown \
//!       --crate-type cdylib \
//!       -C opt-level=3 \
//!       -o string_transform.wasm \
//!       string_transform.rs
//! ```
//!
//! Use in ScyllaDB:
//! ```cql
//! CREATE FUNCTION transform_string(input text)
//! RETURNS text
//! LANGUAGE wasm
//! DETERMINISTIC
//! AS '0061736d...';  -- WASM bytecode (hex-encoded)
//! ```

#![no_std]
#![no_main]

use core::panic::PanicInfo;
use core::slice;
use core::str;

extern crate alloc;
use alloc::string::String;
use alloc::vec::Vec;
use alloc::alloc::{alloc, dealloc, Layout};

// ABI version 2 exports
#[no_mangle]
pub extern "C" fn _scylla_abi() -> u32 {
    2
}

// Memory allocation function required by ScyllaDB
#[no_mangle]
pub extern "C" fn _scylla_malloc(size: i32) -> i32 {
    unsafe {
        let layout = Layout::from_size_align_unchecked(size as usize, 1);
        alloc(layout) as i32
    }
}

// Memory deallocation function required by ScyllaDB
#[no_mangle]
pub extern "C" fn _scylla_free(ptr: i32) {
    // In a real implementation, you'd need to track allocation sizes
    // For simplicity, we're not implementing proper deallocation here
    // ScyllaDB manages the WASM instance lifecycle
}

// Main UDF function
// Takes a packed i64 with size in high 32 bits and pointer in low 32 bits
// Returns a packed i64 with the same format
#[no_mangle]
pub extern "C" fn execute(input_packed: i64) -> i64 {
    let input_size = (input_packed >> 32) as i32;
    let input_ptr = (input_packed & 0xffffffff) as i32;

    // Handle null input
    if input_size == -1 {
        return -1i64 << 32; // Return null
    }

    // Read input string from WASM memory
    let input_str = unsafe {
        let bytes = slice::from_raw_parts(
            input_ptr as *const u8,
            input_size as usize
        );
        str::from_utf8_unchecked(bytes)
    };

    // Custom transformation: uppercase and replace FOO with BAR
    let mut output = String::from(input_str);
    output = output.to_uppercase();
    output = output.replace("FOO", "BAR");

    // Allocate memory for output
    let output_bytes = output.as_bytes();
    let output_ptr = _scylla_malloc(output_bytes.len() as i32);

    // Copy output to WASM memory
    unsafe {
        core::ptr::copy_nonoverlapping(
            output_bytes.as_ptr(),
            output_ptr as *mut u8,
            output_bytes.len()
        );
    }

    // Pack size and pointer into i64
    ((output_bytes.len() as i64) << 32) | (output_ptr as i64)
}

#[panic_handler]
fn panic(_info: &PanicInfo) -> ! {
    loop {}
}

// Required for no_std with alloc
#[global_allocator]
static ALLOCATOR: WasmAllocator = WasmAllocator;

struct WasmAllocator;

unsafe impl core::alloc::GlobalAlloc for WasmAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let size = layout.size();
        let align = layout.align();
        let layout = Layout::from_size_align_unchecked(size, align);
        alloc::alloc::alloc(layout)
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        alloc::alloc::dealloc(ptr, layout);
    }
}
