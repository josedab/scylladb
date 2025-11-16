/*
 * Copyright (C) 2024-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#pragma once

#include <seastar/core/sstring.hh>
#include <chrono>
#include <vector>
#include <cmath>
#include "bytes.hh"

namespace time_series {
namespace functions {

// Time-bucket function for grouping timestamps into intervals
class time_bucket {
public:
    // Round timestamp down to interval boundary
    static std::chrono::system_clock::time_point bucket(
        std::chrono::seconds interval,
        std::chrono::system_clock::time_point timestamp) {

        auto epoch = timestamp.time_since_epoch();
        auto seconds = std::chrono::duration_cast<std::chrono::seconds>(epoch);
        auto rounded = (seconds.count() / interval.count()) * interval.count();

        return std::chrono::system_clock::time_point(std::chrono::seconds(rounded));
    }

    // Convenience overload for common intervals
    static std::chrono::system_clock::time_point bucket_1min(
        std::chrono::system_clock::time_point timestamp) {
        return bucket(std::chrono::seconds(60), timestamp);
    }

    static std::chrono::system_clock::time_point bucket_1hour(
        std::chrono::system_clock::time_point timestamp) {
        return bucket(std::chrono::seconds(3600), timestamp);
    }

    static std::chrono::system_clock::time_point bucket_1day(
        std::chrono::system_clock::time_point timestamp) {
        return bucket(std::chrono::seconds(86400), timestamp);
    }
};

// Rate calculation function
class rate_calculator {
public:
    // Calculate rate of change between two points
    static double calculate_rate(
        double value1, std::chrono::system_clock::time_point time1,
        double value2, std::chrono::system_clock::time_point time2) {

        auto time_diff = std::chrono::duration_cast<std::chrono::seconds>(
            time2 - time1).count();

        if (time_diff == 0) {
            return 0.0;
        }

        return (value2 - value1) / time_diff;
    }

    // Calculate rate from a series of values
    static std::vector<double> calculate_rate_series(
        const std::vector<std::pair<std::chrono::system_clock::time_point, double>>& data) {

        std::vector<double> rates;
        if (data.size() < 2) {
            return rates;
        }

        for (size_t i = 1; i < data.size(); ++i) {
            auto rate = calculate_rate(
                data[i-1].second, data[i-1].first,
                data[i].second, data[i].first);
            rates.push_back(rate);
        }

        return rates;
    }
};

// Derivative function
class derivative_calculator {
public:
    // Calculate first derivative
    static double derivative(
        double value1, std::chrono::system_clock::time_point time1,
        double value2, std::chrono::system_clock::time_point time2) {

        // For time-series, derivative is essentially the same as rate
        return rate_calculator::calculate_rate(value1, time1, value2, time2);
    }
};

// Moving average calculator
class moving_average {
public:
    // Simple moving average
    static std::vector<double> calculate_sma(
        const std::vector<double>& values,
        size_t window_size) {

        std::vector<double> result;
        if (values.size() < window_size) {
            return result;
        }

        double sum = 0.0;
        for (size_t i = 0; i < window_size; ++i) {
            sum += values[i];
        }
        result.push_back(sum / window_size);

        for (size_t i = window_size; i < values.size(); ++i) {
            sum = sum - values[i - window_size] + values[i];
            result.push_back(sum / window_size);
        }

        return result;
    }

    // Exponential moving average
    static std::vector<double> calculate_ema(
        const std::vector<double>& values,
        double alpha = 0.5) {

        std::vector<double> result;
        if (values.empty()) {
            return result;
        }

        result.push_back(values[0]);
        for (size_t i = 1; i < values.size(); ++i) {
            double ema = alpha * values[i] + (1 - alpha) * result[i - 1];
            result.push_back(ema);
        }

        return result;
    }
};

// Downsample aggregator
class downsample_aggregator {
public:
    struct aggregated_value {
        double min;
        double max;
        double avg;
        double sum;
        uint64_t count;

        aggregated_value()
            : min(std::numeric_limits<double>::max())
            , max(std::numeric_limits<double>::lowest())
            , avg(0.0)
            , sum(0.0)
            , count(0)
        {}

        void add(double value) {
            min = std::min(min, value);
            max = std::max(max, value);
            sum += value;
            count++;
            avg = sum / count;
        }
    };

    // Aggregate values within a time bucket
    static aggregated_value aggregate(const std::vector<double>& values) {
        aggregated_value result;

        for (double value : values) {
            result.add(value);
        }

        return result;
    }
};

// Statistical functions for time-series
class statistics {
public:
    static double percentile(std::vector<double> values, double p) {
        if (values.empty()) {
            return 0.0;
        }

        std::sort(values.begin(), values.end());
        size_t index = static_cast<size_t>(p * (values.size() - 1));
        return values[index];
    }

    static double median(const std::vector<double>& values) {
        return percentile(std::vector<double>(values), 0.5);
    }

    static double stddev(const std::vector<double>& values) {
        if (values.empty()) {
            return 0.0;
        }

        double sum = 0.0;
        for (double v : values) {
            sum += v;
        }
        double mean = sum / values.size();

        double variance = 0.0;
        for (double v : values) {
            variance += (v - mean) * (v - mean);
        }
        variance /= values.size();

        return std::sqrt(variance);
    }
};

} // namespace functions
} // namespace time_series
