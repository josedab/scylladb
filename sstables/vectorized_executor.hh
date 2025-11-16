/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#pragma once

#include "columnar_storage.hh"
#include "columnar_reader.hh"
#include <vector>
#include <cstdint>
#include <memory>
#include <optional>
#include <seastar/core/future.hh>

// SIMD intrinsics (x86_64)
#if defined(__x86_64__) || defined(_M_X64)
#include <immintrin.h>
#define SCYLLA_HAS_AVX2
#endif

#if defined(__aarch64__) || defined(_M_ARM64)
#include <arm_neon.h>
#define SCYLLA_HAS_NEON
#endif

namespace sstables {

/**
 * Vectorized Execution Engine for Analytical Queries
 *
 * Provides SIMD-accelerated operators for:
 * - Filtering (WHERE clauses)
 * - Aggregation (SUM, AVG, COUNT, MIN, MAX)
 * - Projection
 * - Sorting
 *
 * Operates on columnar data in batches for maximum SIMD efficiency.
 */

/**
 * Vector batch - fixed-size batch of values for vectorized processing
 */
template<typename T>
struct vector_batch {
    static constexpr size_t BATCH_SIZE = 256;  // Tune for cache line

    std::array<T, BATCH_SIZE> values;
    std::array<bool, BATCH_SIZE> null_mask;
    size_t count{0};  // Actual number of valid values

    void clear() {
        count = 0;
        null_mask.fill(false);
    }

    bool is_full() const { return count >= BATCH_SIZE; }

    void add(const std::optional<T>& value) {
        if (count >= BATCH_SIZE) {
            throw std::runtime_error("Batch full");
        }
        if (value) {
            values[count] = *value;
            null_mask[count] = false;
        } else {
            null_mask[count] = true;
        }
        count++;
    }
};

/**
 * Aggregation result
 */
struct aggregation_result {
    int64_t count{0};
    std::optional<double> sum;
    std::optional<double> avg;
    std::optional<int64_t> min_int;
    std::optional<int64_t> max_int;
    std::optional<double> min_double;
    std::optional<double> max_double;
};

/**
 * Filter predicate for vectorized execution
 */
struct vectorized_filter {
    enum class op_type { EQ, NE, LT, LE, GT, GE };

    uint32_t column_id;
    op_type op;
    bytes value;

    /**
     * Apply filter to a batch and return selection vector
     */
    template<typename T>
    std::vector<bool> apply(const vector_batch<T>& batch) const;
};

/**
 * Vectorized filter operations
 */
class vectorized_filters {
public:
    /**
     * Filter int64 values using AVX2 (if available)
     */
    static std::vector<bool> filter_int64_eq(
        const int64_t* values,
        size_t count,
        int64_t target);

    static std::vector<bool> filter_int64_lt(
        const int64_t* values,
        size_t count,
        int64_t target);

    static std::vector<bool> filter_int64_gt(
        const int64_t* values,
        size_t count,
        int64_t target);

    /**
     * Filter double values
     */
    static std::vector<bool> filter_double_eq(
        const double* values,
        size_t count,
        double target);

    static std::vector<bool> filter_double_lt(
        const double* values,
        size_t count,
        double target);

    static std::vector<bool> filter_double_gt(
        const double* values,
        size_t count,
        double target);

private:
    // SIMD implementations
#ifdef SCYLLA_HAS_AVX2
    static std::vector<bool> filter_int64_eq_avx2(
        const int64_t* values,
        size_t count,
        int64_t target);
#endif

    // Scalar fallback
    static std::vector<bool> filter_int64_eq_scalar(
        const int64_t* values,
        size_t count,
        int64_t target);
};

/**
 * Vectorized aggregation operations
 */
class vectorized_aggregations {
public:
    /**
     * Sum int64 values using SIMD
     */
    static int64_t sum_int64(
        const int64_t* values,
        const bool* null_mask,
        size_t count);

    /**
     * Sum double values using SIMD
     */
    static double sum_double(
        const double* values,
        const bool* null_mask,
        size_t count);

    /**
     * Count non-null values
     */
    static int64_t count_non_null(
        const bool* null_mask,
        size_t count);

    /**
     * Min/Max for int64
     */
    static std::optional<int64_t> min_int64(
        const int64_t* values,
        const bool* null_mask,
        size_t count);

    static std::optional<int64_t> max_int64(
        const int64_t* values,
        const bool* null_mask,
        size_t count);

    /**
     * Min/Max for double
     */
    static std::optional<double> min_double(
        const double* values,
        const bool* null_mask,
        size_t count);

    static std::optional<double> max_double(
        const double* values,
        const bool* null_mask,
        size_t count);

    /**
     * Complete aggregation (all stats at once)
     */
    static aggregation_result aggregate_int64(
        const int64_t* values,
        const bool* null_mask,
        size_t count);

    static aggregation_result aggregate_double(
        const double* values,
        const bool* null_mask,
        size_t count);

private:
    // SIMD implementations
#ifdef SCYLLA_HAS_AVX2
    static int64_t sum_int64_avx2(
        const int64_t* values,
        const bool* null_mask,
        size_t count);
#endif

    // Scalar fallback
    static int64_t sum_int64_scalar(
        const int64_t* values,
        const bool* null_mask,
        size_t count);
};

/**
 * Vectorized executor - orchestrates vectorized query execution
 */
class vectorized_executor {
private:
    columnar_reader& _reader;
    const columnar_config& _config;

public:
    vectorized_executor(
        columnar_reader& reader,
        const columnar_config& config)
        : _reader(reader)
        , _config(config) {}

    /**
     * Execute a scan with optional filter
     *
     * Returns selected rows (as row groups)
     */
    seastar::future<std::vector<std::unique_ptr<row_group>>> scan(
        const column_projection& projection,
        const std::optional<row_group_filter>& filter = std::nullopt);

    /**
     * Execute aggregation query
     *
     * Example: SELECT SUM(amount), AVG(amount) FROM table WHERE date > X
     */
    seastar::future<aggregation_result> aggregate(
        uint32_t column_id,
        const std::optional<row_group_filter>& filter = std::nullopt);

    /**
     * Execute COUNT(*)
     */
    seastar::future<int64_t> count(
        const std::optional<row_group_filter>& filter = std::nullopt);

    /**
     * Execute COUNT(column) - counts non-null values
     */
    seastar::future<int64_t> count_column(
        uint32_t column_id,
        const std::optional<row_group_filter>& filter = std::nullopt);
};

/**
 * Implementation of vectorized filter operations
 */

inline std::vector<bool> vectorized_filters::filter_int64_eq(
    const int64_t* values,
    size_t count,
    int64_t target) {

#ifdef SCYLLA_HAS_AVX2
    return filter_int64_eq_avx2(values, count, target);
#else
    return filter_int64_eq_scalar(values, count, target);
#endif
}

inline std::vector<bool> vectorized_filters::filter_int64_eq_scalar(
    const int64_t* values,
    size_t count,
    int64_t target) {

    std::vector<bool> result(count);
    for (size_t i = 0; i < count; i++) {
        result[i] = (values[i] == target);
    }
    return result;
}

#ifdef SCYLLA_HAS_AVX2
inline std::vector<bool> vectorized_filters::filter_int64_eq_avx2(
    const int64_t* values,
    size_t count,
    int64_t target) {

    std::vector<bool> result(count);
    __m256i target_vec = _mm256_set1_epi64x(target);

    size_t i = 0;
    // Process 4 int64s at a time
    for (; i + 4 <= count; i += 4) {
        __m256i data = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(values + i));
        __m256i cmp = _mm256_cmpeq_epi64(data, target_vec);

        // Extract comparison results
        int mask = _mm256_movemask_epi8(cmp);
        result[i + 0] = (mask & 0x000000FF) != 0;
        result[i + 1] = (mask & 0x0000FF00) != 0;
        result[i + 2] = (mask & 0x00FF0000) != 0;
        result[i + 3] = (mask & 0xFF000000) != 0;
    }

    // Handle remainder
    for (; i < count; i++) {
        result[i] = (values[i] == target);
    }

    return result;
}
#endif

inline std::vector<bool> vectorized_filters::filter_int64_lt(
    const int64_t* values,
    size_t count,
    int64_t target) {

    // Scalar implementation (SIMD comparison for LT is more complex)
    std::vector<bool> result(count);
    for (size_t i = 0; i < count; i++) {
        result[i] = (values[i] < target);
    }
    return result;
}

inline std::vector<bool> vectorized_filters::filter_int64_gt(
    const int64_t* values,
    size_t count,
    int64_t target) {

    std::vector<bool> result(count);
    for (size_t i = 0; i < count; i++) {
        result[i] = (values[i] > target);
    }
    return result;
}

/**
 * Implementation of vectorized aggregation operations
 */

inline int64_t vectorized_aggregations::sum_int64(
    const int64_t* values,
    const bool* null_mask,
    size_t count) {

#ifdef SCYLLA_HAS_AVX2
    return sum_int64_avx2(values, null_mask, count);
#else
    return sum_int64_scalar(values, null_mask, count);
#endif
}

inline int64_t vectorized_aggregations::sum_int64_scalar(
    const int64_t* values,
    const bool* null_mask,
    size_t count) {

    int64_t sum = 0;
    for (size_t i = 0; i < count; i++) {
        if (!null_mask[i]) {
            sum += values[i];
        }
    }
    return sum;
}

#ifdef SCYLLA_HAS_AVX2
inline int64_t vectorized_aggregations::sum_int64_avx2(
    const int64_t* values,
    const bool* null_mask,
    size_t count) {

    __m256i sum_vec = _mm256_setzero_si256();

    size_t i = 0;
    // Process 4 int64s at a time
    for (; i + 4 <= count; i += 4) {
        // Check if all 4 values are non-null
        bool all_non_null = !null_mask[i] && !null_mask[i+1] &&
                           !null_mask[i+2] && !null_mask[i+3];

        if (all_non_null) {
            __m256i data = _mm256_loadu_si256(reinterpret_cast<const __m256i*>(values + i));
            sum_vec = _mm256_add_epi64(sum_vec, data);
        } else {
            // Fallback to scalar for this batch
            for (size_t j = i; j < i + 4; j++) {
                if (!null_mask[j]) {
                    // Extract and add individual value
                    int64_t val = values[j];
                    __m256i val_vec = _mm256_set1_epi64x(val);
                    sum_vec = _mm256_add_epi64(sum_vec, val_vec);
                }
            }
        }
    }

    // Horizontal sum of vector
    int64_t result[4];
    _mm256_storeu_si256(reinterpret_cast<__m256i*>(result), sum_vec);
    int64_t sum = result[0] + result[1] + result[2] + result[3];

    // Handle remainder
    for (; i < count; i++) {
        if (!null_mask[i]) {
            sum += values[i];
        }
    }

    return sum;
}
#endif

inline int64_t vectorized_aggregations::count_non_null(
    const bool* null_mask,
    size_t count) {

    int64_t non_null_count = 0;
    for (size_t i = 0; i < count; i++) {
        if (!null_mask[i]) {
            non_null_count++;
        }
    }
    return non_null_count;
}

inline aggregation_result vectorized_aggregations::aggregate_int64(
    const int64_t* values,
    const bool* null_mask,
    size_t count) {

    aggregation_result result;
    result.count = count_non_null(null_mask, count);

    if (result.count == 0) {
        return result;
    }

    result.sum = static_cast<double>(sum_int64(values, null_mask, count));
    result.avg = *result.sum / result.count;
    result.min_int = min_int64(values, null_mask, count);
    result.max_int = max_int64(values, null_mask, count);

    return result;
}

inline std::optional<int64_t> vectorized_aggregations::min_int64(
    const int64_t* values,
    const bool* null_mask,
    size_t count) {

    std::optional<int64_t> min_val;

    for (size_t i = 0; i < count; i++) {
        if (!null_mask[i]) {
            if (!min_val || values[i] < *min_val) {
                min_val = values[i];
            }
        }
    }

    return min_val;
}

inline std::optional<int64_t> vectorized_aggregations::max_int64(
    const int64_t* values,
    const bool* null_mask,
    size_t count) {

    std::optional<int64_t> max_val;

    for (size_t i = 0; i < count; i++) {
        if (!null_mask[i]) {
            if (!max_val || values[i] > *max_val) {
                max_val = values[i];
            }
        }
    }

    return max_val;
}

} // namespace sstables
