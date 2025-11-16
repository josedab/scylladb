/*
 * Copyright (C) 2025-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#pragma once

#include <vector>
#include <deque>
#include <cmath>
#include "workload_characterizer.hh"
#include "compaction_strategy_type.hh"
#include <seastar/core/future.hh>

namespace compaction {
namespace ml {

using namespace seastar;

enum class activation_function {
    relu,
    softmax
};

class workload_predictor {
public:
    // Simple feed-forward neural network
    struct network {
        std::vector<std::vector<double>> weights_input_hidden;
        std::vector<std::vector<double>> weights_hidden_output;
        std::vector<double> bias_hidden;
        std::vector<double> bias_output;
    };

    struct training_example {
        std::vector<double> features;
        compaction_strategy_type optimal_strategy;
        double performance_score;
    };

    static constexpr size_t INPUT_FEATURES = 20;
    static constexpr size_t HIDDEN_NEURONS = 32;
    static constexpr size_t OUTPUT_CLASSES = 4;  // STCS, LCS, TWCS, Adaptive

private:
    network _model;

    // Feature extraction helpers
    double calculate_mean_read_ratio(const std::deque<workload_characterizer::workload_snapshot>& history) const;
    double calculate_stddev_read_ratio(const std::deque<workload_characterizer::workload_snapshot>& history) const;
    double calculate_mean_update_ratio(const std::deque<workload_characterizer::workload_snapshot>& history) const;
    double calculate_trend_read_ratio(const std::deque<workload_characterizer::workload_snapshot>& history) const;
    double detect_hourly_periodicity(const std::deque<workload_characterizer::workload_snapshot>& history) const;
    double detect_daily_periodicity(const std::deque<workload_characterizer::workload_snapshot>& history) const;
    double normalize_sstable_count(const workload_characterizer::workload_snapshot& snapshot) const;
    double normalize_total_size(const workload_characterizer::workload_snapshot& snapshot) const;

    // Neural network operations
    std::vector<double> forward_layer(
        const std::vector<double>& input,
        const std::vector<std::vector<double>>& weights,
        const std::vector<double>& bias,
        activation_function activation) const;

    double apply_activation(double x, activation_function activation) const;
    std::vector<double> apply_softmax(const std::vector<double>& input) const;

    // Training helpers
    std::vector<training_example> get_batch(
        const std::vector<training_example>& examples,
        size_t start,
        size_t batch_size) const;

    std::vector<double> compute_gradients(const std::vector<training_example>& batch);
    void apply_gradients(const std::vector<double>& gradients, double learning_rate);

public:
    workload_predictor();

    // Extract features from workload history
    std::vector<double> extract_features(
        const std::deque<workload_characterizer::workload_snapshot>& history) const;

    // Predict best strategy
    compaction_strategy_type predict(const std::vector<double>& features) const;

    // Train model on historical performance data
    future<> train(const std::vector<training_example>& examples);

    // Initialize with default weights
    void initialize_default_weights();
};

} // namespace ml
} // namespace compaction
