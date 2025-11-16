/*
 * Copyright (C) 2024-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#pragma once

#include <unordered_map>
#include <list>
#include <optional>
#include "types/types.hh"
#include "db/functions/function_name.hh"
#include <seastar/core/metrics_registration.hh>
#include <seastar/util/log.hh>

namespace wasm {

extern logging::logger wasm_logger;

/**
 * LRU cache for WASM UDF results
 *
 * Caches results of deterministic WASM functions to avoid re-execution
 * with the same arguments. Uses an LRU eviction policy to limit memory usage.
 */
class result_cache {
public:
    struct stats {
        uint64_t hits = 0;
        uint64_t misses = 0;
        uint64_t evictions = 0;
        uint64_t size = 0;
    };

private:
    struct cache_key {
        db::functions::function_name function_name;
        std::vector<bytes_opt> arguments;

        bool operator==(const cache_key& other) const {
            return function_name == other.function_name &&
                   arguments == other.arguments;
        }
    };

    struct cache_key_hash {
        size_t operator()(const cache_key& key) const {
            size_t hash = std::hash<sstring>()(key.function_name.name);
            hash ^= std::hash<sstring>()(key.function_name.keyspace) << 1;

            for (const auto& arg : key.arguments) {
                if (arg) {
                    // Hash the bytes content
                    size_t arg_hash = 0;
                    for (auto byte : *arg) {
                        arg_hash = (arg_hash * 31) ^ byte;
                    }
                    hash ^= arg_hash + 0x9e3779b9 + (hash << 6) + (hash >> 2);
                } else {
                    // Hash for null value
                    hash ^= 0;
                }
            }

            return hash;
        }
    };

    struct cache_entry {
        bytes_opt result;
        typename std::list<cache_key>::iterator lru_iter;
    };

    std::unordered_map<cache_key, cache_entry, cache_key_hash> _cache;
    std::list<cache_key> _lru_list;  // Most recently used at front
    size_t _max_entries;
    stats _stats;
    seastar::metrics::metric_groups _metrics;

public:
    explicit result_cache(size_t max_entries)
        : _max_entries(max_entries) {
        setup_metrics();
    }

    /**
     * Get a cached result if it exists
     *
     * @param fname Function name
     * @param args Function arguments
     * @return Cached result if found, std::nullopt otherwise
     */
    std::optional<bytes_opt> get(const db::functions::function_name& fname,
                                  const std::vector<bytes_opt>& args) {
        cache_key key{fname, args};

        auto it = _cache.find(key);
        if (it == _cache.end()) {
            _stats.misses++;
            return std::nullopt;
        }

        // Move to front of LRU list (most recently used)
        _lru_list.erase(it->second.lru_iter);
        _lru_list.push_front(key);
        it->second.lru_iter = _lru_list.begin();

        _stats.hits++;
        wasm_logger.trace("Result cache hit for function {}", fname.name);

        return it->second.result;
    }

    /**
     * Put a result into the cache
     *
     * @param fname Function name
     * @param args Function arguments
     * @param result Function result to cache
     */
    void put(const db::functions::function_name& fname,
             const std::vector<bytes_opt>& args,
             const bytes_opt& result) {
        cache_key key{fname, args};

        // Check if key already exists
        auto it = _cache.find(key);
        if (it != _cache.end()) {
            // Update existing entry and move to front
            it->second.result = result;
            _lru_list.erase(it->second.lru_iter);
            _lru_list.push_front(key);
            it->second.lru_iter = _lru_list.begin();
            return;
        }

        // Evict LRU entry if cache is full
        if (_cache.size() >= _max_entries) {
            evict_lru();
        }

        // Add new entry
        _lru_list.push_front(key);
        _cache[key] = cache_entry{result, _lru_list.begin()};
        _stats.size = _cache.size();

        wasm_logger.trace("Cached result for function {} (cache size: {})",
                          fname.name, _cache.size());
    }

    /**
     * Clear all entries for a specific function
     *
     * Called when a function is dropped or modified
     */
    void clear_function(const db::functions::function_name& fname) {
        auto it = _cache.begin();
        while (it != _cache.end()) {
            if (it->first.function_name == fname) {
                _lru_list.erase(it->second.lru_iter);
                it = _cache.erase(it);
                _stats.evictions++;
            } else {
                ++it;
            }
        }
        _stats.size = _cache.size();

        wasm_logger.debug("Cleared result cache for function {}", fname.name);
    }

    /**
     * Clear all cached results
     */
    void clear() {
        _cache.clear();
        _lru_list.clear();
        _stats.size = 0;

        wasm_logger.debug("Cleared all result cache entries");
    }

    /**
     * Get cache statistics
     */
    const stats& get_stats() const {
        return _stats;
    }

    /**
     * Get current cache size
     */
    size_t size() const {
        return _cache.size();
    }

    /**
     * Get maximum cache size
     */
    size_t max_size() const {
        return _max_entries;
    }

    /**
     * Get cache hit rate (0.0 to 1.0)
     */
    double hit_rate() const {
        uint64_t total = _stats.hits + _stats.misses;
        if (total == 0) {
            return 0.0;
        }
        return static_cast<double>(_stats.hits) / total;
    }

private:
    void evict_lru() {
        if (_lru_list.empty()) {
            return;
        }

        // Remove least recently used entry (back of list)
        const cache_key& lru_key = _lru_list.back();
        _cache.erase(lru_key);
        _lru_list.pop_back();
        _stats.evictions++;
        _stats.size = _cache.size();

        wasm_logger.trace("Evicted LRU entry from result cache");
    }

    void setup_metrics() {
        namespace sm = seastar::metrics;

        _metrics.add_group("wasm_result_cache", {
            sm::make_counter("hits", _stats.hits,
                sm::description("Number of result cache hits")),
            sm::make_counter("misses", _stats.misses,
                sm::description("Number of result cache misses")),
            sm::make_counter("evictions", _stats.evictions,
                sm::description("Number of result cache evictions")),
            sm::make_gauge("size", [this] { return _cache.size(); },
                sm::description("Current number of cached results")),
            sm::make_gauge("hit_rate", [this] { return hit_rate(); },
                sm::description("Result cache hit rate (0.0 to 1.0)")),
        });
    }
};

/**
 * Per-function result cache manager
 *
 * Manages result caches for multiple functions, allowing different
 * cache sizes per function and automatic cleanup when functions are dropped.
 */
class function_result_cache_manager {
private:
    struct function_cache_info {
        std::unique_ptr<result_cache> cache;
        bool is_deterministic;
    };

    std::unordered_map<db::functions::function_name, function_cache_info> _function_caches;
    size_t _default_cache_size;

public:
    explicit function_result_cache_manager(size_t default_cache_size = 1000)
        : _default_cache_size(default_cache_size) {
    }

    /**
     * Register a function for result caching
     *
     * @param fname Function name
     * @param is_deterministic Whether the function is deterministic
     * @param cache_size Maximum number of results to cache (uses default if 0)
     */
    void register_function(const db::functions::function_name& fname,
                          bool is_deterministic,
                          size_t cache_size = 0) {
        if (!is_deterministic) {
            wasm_logger.debug("Function {} is not deterministic, skipping cache registration",
                             fname.name);
            return;
        }

        size_t actual_size = cache_size > 0 ? cache_size : _default_cache_size;
        _function_caches[fname] = function_cache_info{
            std::make_unique<result_cache>(actual_size),
            is_deterministic
        };

        wasm_logger.info("Registered result cache for function {} (max entries: {})",
                        fname.name, actual_size);
    }

    /**
     * Unregister a function and clear its cache
     */
    void unregister_function(const db::functions::function_name& fname) {
        _function_caches.erase(fname);
        wasm_logger.debug("Unregistered result cache for function {}", fname.name);
    }

    /**
     * Get cached result for a function
     */
    std::optional<bytes_opt> get(const db::functions::function_name& fname,
                                  const std::vector<bytes_opt>& args) {
        auto it = _function_caches.find(fname);
        if (it == _function_caches.end() || !it->second.cache) {
            return std::nullopt;
        }

        return it->second.cache->get(fname, args);
    }

    /**
     * Put result into cache for a function
     */
    void put(const db::functions::function_name& fname,
             const std::vector<bytes_opt>& args,
             const bytes_opt& result) {
        auto it = _function_caches.find(fname);
        if (it == _function_caches.end() || !it->second.cache) {
            return;
        }

        it->second.cache->put(fname, args, result);
    }

    /**
     * Check if a function has caching enabled
     */
    bool has_cache(const db::functions::function_name& fname) const {
        auto it = _function_caches.find(fname);
        return it != _function_caches.end() && it->second.cache != nullptr;
    }

    /**
     * Clear all caches
     */
    void clear_all() {
        for (auto& [fname, cache_info] : _function_caches) {
            if (cache_info.cache) {
                cache_info.cache->clear();
            }
        }
        wasm_logger.debug("Cleared all function result caches");
    }

    /**
     * Get statistics for all function caches
     */
    std::unordered_map<sstring, result_cache::stats> get_all_stats() const {
        std::unordered_map<sstring, result_cache::stats> all_stats;

        for (const auto& [fname, cache_info] : _function_caches) {
            if (cache_info.cache) {
                all_stats[fname.name] = cache_info.cache->get_stats();
            }
        }

        return all_stats;
    }
};

} // namespace wasm
