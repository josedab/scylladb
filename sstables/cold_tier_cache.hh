/*
 * Copyright (C) 2025-present ScyllaDB
 *
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#pragma once

#include "sstables/component_type.hh"
#include "sstables/generation_type.hh"
#include <seastar/core/future.hh>
#include <seastar/core/sstring.hh>
#include <seastar/core/temporary_buffer.hh>
#include <seastar/core/shared_ptr.hh>
#include <unordered_map>
#include <list>
#include <chrono>
#include <optional>

namespace sstables {

/**
 * LRU cache for cold tier SSTable components
 *
 * Caches frequently accessed data from cloud storage to reduce latency
 * and costs. Uses an LRU eviction policy to keep the cache size bounded.
 */
class cold_tier_cache {
public:
    /**
     * Configuration for cold tier cache
     */
    struct config {
        size_t max_size_bytes = 10ULL * 1024 * 1024 * 1024;  // 10GB default
        std::chrono::seconds ttl = std::chrono::hours(1);     // 1 hour TTL
        bool enabled = true;
    };

    /**
     * Statistics for cache performance
     */
    struct stats {
        uint64_t hits = 0;
        uint64_t misses = 0;
        uint64_t evictions = 0;
        uint64_t inserts = 0;
        size_t current_size_bytes = 0;
        size_t current_entries = 0;

        double hit_rate() const {
            auto total = hits + misses;
            return total > 0 ? static_cast<double>(hits) / total : 0.0;
        }
    };

private:
    /**
     * Cache entry metadata
     */
    struct cache_entry {
        sstring key;
        temporary_buffer<char> data;
        std::chrono::steady_clock::time_point last_access;
        std::chrono::steady_clock::time_point inserted_at;
        size_t access_count = 0;
        size_t size_bytes;

        cache_entry(sstring k,
                   temporary_buffer<char> d,
                   std::chrono::steady_clock::time_point now)
            : key(std::move(k))
            , data(std::move(d))
            , last_access(now)
            , inserted_at(now)
            , access_count(1)
            , size_bytes(data.size()) {
        }
    };

    // LRU list: most recently used at front
    using lru_list = std::list<cache_entry>;
    using lru_iterator = lru_list::iterator;

    // Hash map for O(1) lookup
    std::unordered_map<sstring, lru_iterator> _cache_map;
    lru_list _lru_list;

    config _config;
    stats _stats;

    /**
     * Build cache key from SSTable name and component
     */
    static sstring build_key(const sstring& sstable_name,
                            component_type component) {
        return format("{}:{}", sstable_name, static_cast<int>(component));
    }

    /**
     * Check if an entry has expired based on TTL
     */
    bool is_expired(const cache_entry& entry) const {
        if (_config.ttl.count() == 0) {
            return false;  // TTL disabled
        }

        auto now = std::chrono::steady_clock::now();
        auto age = std::chrono::duration_cast<std::chrono::seconds>(
            now - entry.inserted_at);

        return age > _config.ttl;
    }

    /**
     * Evict least recently used entry
     */
    void evict_lru() {
        if (_lru_list.empty()) {
            return;
        }

        // Remove from back (least recently used)
        auto& entry = _lru_list.back();
        _stats.current_size_bytes -= entry.size_bytes;
        _stats.current_entries--;
        _stats.evictions++;

        _cache_map.erase(entry.key);
        _lru_list.pop_back();
    }

    /**
     * Make room for a new entry of given size
     */
    void make_room(size_t required_bytes) {
        while (_stats.current_size_bytes + required_bytes > _config.max_size_bytes &&
               !_lru_list.empty()) {
            evict_lru();
        }
    }

    /**
     * Move entry to front of LRU list (most recently used)
     */
    void touch_entry(lru_iterator it) {
        auto& entry = *it;
        entry.last_access = std::chrono::steady_clock::now();
        entry.access_count++;

        // Move to front
        _lru_list.splice(_lru_list.begin(), _lru_list, it);
    }

public:
    explicit cold_tier_cache(config cfg = {})
        : _config(std::move(cfg)) {
    }

    /**
     * Get data from cache
     *
     * @param sstable_name Name/identifier of the SSTable
     * @param component SSTable component type (Data, Index, etc.)
     * @return Cached data if found, empty optional otherwise
     */
    future<std::optional<temporary_buffer<char>>> get(
        const sstring& sstable_name,
        component_type component) {

        if (!_config.enabled) {
            co_return std::nullopt;
        }

        auto key = build_key(sstable_name, component);
        auto it = _cache_map.find(key);

        if (it == _cache_map.end()) {
            // Cache miss
            _stats.misses++;
            co_return std::nullopt;
        }

        auto entry_it = it->second;
        auto& entry = *entry_it;

        // Check if expired
        if (is_expired(entry)) {
            // Remove expired entry
            _stats.current_size_bytes -= entry.size_bytes;
            _stats.current_entries--;
            _lru_list.erase(entry_it);
            _cache_map.erase(it);

            _stats.misses++;
            co_return std::nullopt;
        }

        // Cache hit
        _stats.hits++;
        touch_entry(entry_it);

        // Return a copy of the data
        temporary_buffer<char> data_copy(entry.data.size());
        std::copy(entry.data.get(), entry.data.get() + entry.data.size(),
                 data_copy.get_write());

        co_return data_copy;
    }

    /**
     * Put data into cache
     *
     * @param sstable_name Name/identifier of the SSTable
     * @param component SSTable component type
     * @param data Data to cache
     */
    future<> put(
        const sstring& sstable_name,
        component_type component,
        temporary_buffer<char> data) {

        if (!_config.enabled) {
            co_return;
        }

        auto key = build_key(sstable_name, component);
        auto size = data.size();

        // Check if entry already exists
        auto it = _cache_map.find(key);
        if (it != _cache_map.end()) {
            // Update existing entry
            auto entry_it = it->second;
            auto& entry = *entry_it;

            _stats.current_size_bytes -= entry.size_bytes;
            entry.data = std::move(data);
            entry.size_bytes = size;
            _stats.current_size_bytes += size;

            touch_entry(entry_it);
            co_return;
        }

        // Make room for new entry
        make_room(size);

        // If entry is too large for cache, don't cache it
        if (size > _config.max_size_bytes) {
            co_return;
        }

        // Insert new entry at front (most recently used)
        auto now = std::chrono::steady_clock::now();
        _lru_list.emplace_front(key, std::move(data), now);
        _cache_map[key] = _lru_list.begin();

        _stats.current_size_bytes += size;
        _stats.current_entries++;
        _stats.inserts++;
    }

    /**
     * Invalidate a specific cache entry
     */
    future<> invalidate(const sstring& sstable_name, component_type component) {
        auto key = build_key(sstable_name, component);
        auto it = _cache_map.find(key);

        if (it != _cache_map.end()) {
            auto entry_it = it->second;
            auto& entry = *entry_it;

            _stats.current_size_bytes -= entry.size_bytes;
            _stats.current_entries--;

            _lru_list.erase(entry_it);
            _cache_map.erase(it);
        }

        co_return;
    }

    /**
     * Clear the entire cache
     */
    future<> clear() {
        _lru_list.clear();
        _cache_map.clear();
        _stats.current_size_bytes = 0;
        _stats.current_entries = 0;
        co_return;
    }

    /**
     * Get cache statistics
     */
    const stats& get_stats() const {
        return _stats;
    }

    /**
     * Get cache configuration
     */
    const config& get_config() const {
        return _config;
    }

    /**
     * Update cache configuration
     */
    void update_config(config new_config) {
        _config = std::move(new_config);

        // If cache is disabled, clear it
        if (!_config.enabled) {
            _lru_list.clear();
            _cache_map.clear();
            _stats.current_size_bytes = 0;
            _stats.current_entries = 0;
        }

        // If max size decreased, evict entries
        while (_stats.current_size_bytes > _config.max_size_bytes &&
               !_lru_list.empty()) {
            evict_lru();
        }
    }

    /**
     * Get current cache size in bytes
     */
    size_t size_bytes() const {
        return _stats.current_size_bytes;
    }

    /**
     * Get number of entries in cache
     */
    size_t entry_count() const {
        return _stats.current_entries;
    }
};

} // namespace sstables
