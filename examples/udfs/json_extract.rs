/*
 * Copyright (C) 2024-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

//! Example WASM UDF: JSON Field Extraction
//!
//! This example demonstrates a WASM UDF that extracts a field from a JSON string.
//! This is useful for processing JSON data stored in text columns.
//!
//! Compile with:
//! ```bash
//! rustc --target wasm32-unknown-unknown \
//!       --crate-type cdylib \
//!       -C opt-level=3 \
//!       -o json_extract.wasm \
//!       json_extract.rs
//! ```
//!
//! Use in ScyllaDB:
//! ```cql
//! CREATE FUNCTION json_extract(json_text text, field_name text)
//! RETURNS text
//! LANGUAGE wasm
//! DETERMINISTIC
//! AS '0061736d...';
//!
//! -- Example usage:
//! SELECT user_id, json_extract(metadata, 'email') AS email
//! FROM users;
//! ```

#![no_std]
#![no_main]

use core::panic::PanicInfo;
use core::slice;
use core::str;

extern crate alloc;
use alloc::string::String;
use alloc::vec::Vec;
use alloc::alloc::{alloc, Layout};

// ABI version 2
#[no_mangle]
pub extern "C" fn _scylla_abi() -> u32 {
    2
}

#[no_mangle]
pub extern "C" fn _scylla_malloc(size: i32) -> i32 {
    unsafe {
        let layout = Layout::from_size_align_unchecked(size as usize, 1);
        alloc(layout) as i32
    }
}

#[no_mangle]
pub extern "C" fn _scylla_free(_ptr: i32) {
    // Simplified - not implementing proper deallocation
}

// Main UDF function: extract field from JSON
// Takes two packed i64 arguments (json_text and field_name)
#[no_mangle]
pub extern "C" fn execute(json_packed: i64, field_packed: i64) -> i64 {
    // Parse JSON argument
    let json_size = (json_packed >> 32) as i32;
    let json_ptr = (json_packed & 0xffffffff) as i32;

    if json_size == -1 {
        return -1i64 << 32; // Return null if input is null
    }

    let json_str = unsafe {
        let bytes = slice::from_raw_parts(json_ptr as *const u8, json_size as usize);
        str::from_utf8_unchecked(bytes)
    };

    // Parse field name argument
    let field_size = (field_packed >> 32) as i32;
    let field_ptr = (field_packed & 0xffffffff) as i32;

    if field_size == -1 {
        return -1i64 << 32; // Return null if field name is null
    }

    let field_name = unsafe {
        let bytes = slice::from_raw_parts(field_ptr as *const u8, field_size as usize);
        str::from_utf8_unchecked(bytes)
    };

    // Simple JSON field extraction (naive implementation)
    // In production, use a proper JSON parser
    let result = extract_field_simple(json_str, field_name);

    if result.is_empty() {
        return -1i64 << 32; // Return null if field not found
    }

    // Allocate and copy result
    let result_bytes = result.as_bytes();
    let result_ptr = _scylla_malloc(result_bytes.len() as i32);

    unsafe {
        core::ptr::copy_nonoverlapping(
            result_bytes.as_ptr(),
            result_ptr as *mut u8,
            result_bytes.len()
        );
    }

    ((result_bytes.len() as i64) << 32) | (result_ptr as i64)
}

// Simple JSON field extraction (for demonstration purposes)
// In production, use a proper JSON parser like serde_json
fn extract_field_simple(json: &str, field: &str) -> String {
    // Look for "field":"value" pattern
    let search_pattern = format!("\"{}\":", field);

    if let Some(start_idx) = json.find(&search_pattern) {
        let value_start = start_idx + search_pattern.len();
        let remaining = &json[value_start..];

        // Skip whitespace
        let remaining = remaining.trim_start();

        if remaining.starts_with('"') {
            // String value
            if let Some(end_idx) = remaining[1..].find('"') {
                return String::from(&remaining[1..end_idx + 1]);
            }
        } else {
            // Number, boolean, or null
            let end_idx = remaining
                .find(|c: char| c == ',' || c == '}' || c == ']')
                .unwrap_or(remaining.len());
            return String::from(remaining[..end_idx].trim());
        }
    }

    String::new()
}

#[panic_handler]
fn panic(_info: &PanicInfo) -> ! {
    loop {}
}

#[global_allocator]
static ALLOCATOR: WasmAllocator = WasmAllocator;

struct WasmAllocator;

unsafe impl core::alloc::GlobalAlloc for WasmAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        alloc::alloc::alloc(layout)
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        alloc::alloc::dealloc(ptr, layout);
    }
}
