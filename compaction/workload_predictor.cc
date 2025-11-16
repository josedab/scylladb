/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#include "workload_predictor.hh"
#include <seastar/core/coroutine.hh>
#include <cmath>
#include <algorithm>
#include <numeric>
#include <random>

namespace compaction {
namespace ml {

workload_predictor::workload_predictor() {
    initialize_default_weights();
}

void workload_predictor::initialize_default_weights() {
    // Initialize with small random weights
    std::random_device rd;
    std::mt19937 gen(rd());
    std::uniform_real_distribution<> dis(-0.1, 0.1);

    _model.weights_input_hidden.resize(INPUT_FEATURES);
    for (auto& row : _model.weights_input_hidden) {
        row.resize(HIDDEN_NEURONS);
        for (auto& weight : row) {
            weight = dis(gen);
        }
    }

    _model.weights_hidden_output.resize(HIDDEN_NEURONS);
    for (auto& row : _model.weights_hidden_output) {
        row.resize(OUTPUT_CLASSES);
        for (auto& weight : row) {
            weight = dis(gen);
        }
    }

    _model.bias_hidden.resize(HIDDEN_NEURONS, 0.0);
    _model.bias_output.resize(OUTPUT_CLASSES, 0.0);
}

std::vector<double> workload_predictor::extract_features(
    const std::deque<workload_characterizer::workload_snapshot>& history) const {

    std::vector<double> features(INPUT_FEATURES, 0.0);

    if (history.size() < 10) {
        return features;
    }

    size_t idx = 0;

    // Statistical features
    features[idx++] = calculate_mean_read_ratio(history);
    features[idx++] = calculate_stddev_read_ratio(history);
    features[idx++] = calculate_mean_update_ratio(history);
    features[idx++] = calculate_trend_read_ratio(history);

    // Temporal features
    features[idx++] = detect_hourly_periodicity(history);
    features[idx++] = detect_daily_periodicity(history);

    // Storage features
    features[idx++] = normalize_sstable_count(history.back());
    features[idx++] = normalize_total_size(history.back());
    features[idx++] = history.back().read_amplification;

    // Performance features
    features[idx++] = history.back().read_latency_p99;
    features[idx++] = history.back().write_latency_p99;

    // Fill remaining features with zeros or additional metrics
    while (idx < INPUT_FEATURES) {
        features[idx++] = 0.0;
    }

    return features;
}

compaction_strategy_type workload_predictor::predict(const std::vector<double>& features) const {
    if (features.size() != INPUT_FEATURES) {
        return compaction_strategy_type::size_tiered;  // Fallback
    }

    // Forward pass through neural network
    auto hidden = forward_layer(
        features,
        _model.weights_input_hidden,
        _model.bias_hidden,
        activation_function::relu);

    auto output = forward_layer(
        hidden,
        _model.weights_hidden_output,
        _model.bias_output,
        activation_function::softmax);

    // Select class with highest probability
    auto max_it = std::max_element(output.begin(), output.end());
    size_t max_idx = std::distance(output.begin(), max_it);

    // Map to strategy type
    switch (max_idx) {
    case 0:
        return compaction_strategy_type::size_tiered;
    case 1:
        return compaction_strategy_type::leveled;
    case 2:
        return compaction_strategy_type::time_window;
    case 3:
        return compaction_strategy_type::adaptive;
    default:
        return compaction_strategy_type::size_tiered;
    }
}

future<> workload_predictor::train(const std::vector<training_example>& examples) {
    // Simplified training: just a placeholder
    // Real implementation would do gradient descent
    constexpr double learning_rate = 0.01;
    constexpr size_t epochs = 10;
    constexpr size_t batch_size = 32;

    for (size_t epoch = 0; epoch < epochs; epoch++) {
        for (size_t i = 0; i < examples.size(); i += batch_size) {
            // Yield to allow other operations
            if (i % 100 == 0) {
                co_await seastar::yield();
            }

            // Training logic would go here
            // For now, this is a placeholder
        }
    }

    co_return;
}

std::vector<double> workload_predictor::forward_layer(
    const std::vector<double>& input,
    const std::vector<std::vector<double>>& weights,
    const std::vector<double>& bias,
    activation_function activation) const {

    std::vector<double> output(bias.size());

    for (size_t i = 0; i < output.size(); i++) {
        output[i] = bias[i];

        for (size_t j = 0; j < input.size(); j++) {
            output[i] += input[j] * weights[j][i];
        }

        output[i] = apply_activation(output[i], activation);
    }

    if (activation == activation_function::softmax) {
        return apply_softmax(output);
    }

    return output;
}

double workload_predictor::apply_activation(double x, activation_function activation) const {
    switch (activation) {
    case activation_function::relu:
        return std::max(0.0, x);
    case activation_function::softmax:
        return x;  // Softmax is applied to the whole vector
    default:
        return x;
    }
}

std::vector<double> workload_predictor::apply_softmax(const std::vector<double>& input) const {
    std::vector<double> output(input.size());
    double max_val = *std::max_element(input.begin(), input.end());
    double sum = 0.0;

    // Subtract max for numerical stability
    for (size_t i = 0; i < input.size(); i++) {
        output[i] = std::exp(input[i] - max_val);
        sum += output[i];
    }

    // Normalize
    for (auto& val : output) {
        val /= sum;
    }

    return output;
}

double workload_predictor::calculate_mean_read_ratio(
    const std::deque<workload_characterizer::workload_snapshot>& history) const {

    if (history.empty()) {
        return 0.0;
    }

    double sum = 0.0;
    for (const auto& snapshot : history) {
        sum += snapshot.read_ratio();
    }

    return sum / history.size();
}

double workload_predictor::calculate_stddev_read_ratio(
    const std::deque<workload_characterizer::workload_snapshot>& history) const {

    if (history.size() < 2) {
        return 0.0;
    }

    double mean = calculate_mean_read_ratio(history);
    double variance = 0.0;

    for (const auto& snapshot : history) {
        double diff = snapshot.read_ratio() - mean;
        variance += diff * diff;
    }

    return std::sqrt(variance / history.size());
}

double workload_predictor::calculate_mean_update_ratio(
    const std::deque<workload_characterizer::workload_snapshot>& history) const {

    if (history.empty()) {
        return 0.0;
    }

    double sum = 0.0;
    for (const auto& snapshot : history) {
        sum += snapshot.update_ratio();
    }

    return sum / history.size();
}

double workload_predictor::calculate_trend_read_ratio(
    const std::deque<workload_characterizer::workload_snapshot>& history) const {

    if (history.size() < 2) {
        return 0.0;
    }

    // Simple linear regression
    double sum_x = 0.0, sum_y = 0.0, sum_xy = 0.0, sum_x2 = 0.0;
    size_t n = history.size();

    for (size_t i = 0; i < n; i++) {
        double x = static_cast<double>(i);
        double y = history[i].read_ratio();

        sum_x += x;
        sum_y += y;
        sum_xy += x * y;
        sum_x2 += x * x;
    }

    if (n * sum_x2 - sum_x * sum_x == 0.0) {
        return 0.0;
    }

    double slope = (n * sum_xy - sum_x * sum_y) / (n * sum_x2 - sum_x * sum_x);
    return slope;
}

double workload_predictor::detect_hourly_periodicity(
    const std::deque<workload_characterizer::workload_snapshot>& history) const {

    // Simplified: return 0 for now
    // Real implementation would use FFT or autocorrelation
    return 0.0;
}

double workload_predictor::detect_daily_periodicity(
    const std::deque<workload_characterizer::workload_snapshot>& history) const {

    // Simplified: return 0 for now
    return 0.0;
}

double workload_predictor::normalize_sstable_count(
    const workload_characterizer::workload_snapshot& snapshot) const {

    // Normalize using log scale
    return std::log10(std::max(snapshot.sstable_count, uint64_t(1)));
}

double workload_predictor::normalize_total_size(
    const workload_characterizer::workload_snapshot& snapshot) const {

    // Normalize to GB scale
    return static_cast<double>(snapshot.total_size) / (1024.0 * 1024.0 * 1024.0);
}

std::vector<workload_predictor::training_example> workload_predictor::get_batch(
    const std::vector<training_example>& examples,
    size_t start,
    size_t batch_size) const {

    std::vector<training_example> batch;
    size_t end = std::min(start + batch_size, examples.size());

    for (size_t i = start; i < end; i++) {
        batch.push_back(examples[i]);
    }

    return batch;
}

std::vector<double> workload_predictor::compute_gradients(const std::vector<training_example>& batch) {
    // Placeholder for gradient computation
    return std::vector<double>();
}

void workload_predictor::apply_gradients(const std::vector<double>& gradients, double learning_rate) {
    // Placeholder for gradient application
}

} // namespace ml
} // namespace compaction
