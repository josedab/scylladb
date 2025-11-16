/*
 * Copyright (C) 2025-present ScyllaDB
 *
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#pragma once

#include "sstables/storage_backend.hh"
#include <seastar/core/future.hh>
#include <seastar/core/sstring.hh>
#include <seastar/http/client.hh>
#include <seastar/http/request.hh>
#include <seastar/http/reply.hh>
#include <boost/algorithm/string.hpp>
#include <optional>

namespace sstables {
namespace cloud {

/**
 * S3 storage backend configuration
 */
struct s3_config {
    sstring region;
    sstring bucket;
    sstring access_key;
    sstring secret_key;
    sstring endpoint;  // Optional custom endpoint for S3-compatible services
    sstring storage_class = "GLACIER_IR";  // Default to Glacier Instant Retrieval
    uint32_t max_concurrent_requests = 100;
    uint32_t timeout_ms = 30000;
    bool use_https = true;
};

/**
 * Amazon S3 storage backend
 *
 * Implements storage_backend interface for Amazon S3 and S3-compatible
 * object stores. Provides cost-effective cold tier storage with support
 * for various S3 storage classes (Standard, IA, Glacier IR, etc.).
 *
 * Note: This is a simplified implementation. Production use would require
 * the AWS SDK or a robust S3 client library.
 */
class s3_storage_backend : public storage_backend {
private:
    s3_config _config;
    sstring _key_prefix;
    storage_backend_stats _stats;
    seastar::semaphore _request_limiter;

    /**
     * Build S3 object key with prefix
     */
    sstring build_key(const sstring& path) const {
        if (_key_prefix.empty()) {
            return path;
        }
        return _key_prefix + "/" + path;
    }

    /**
     * Sign S3 request (AWS Signature Version 4)
     * This is a placeholder - real implementation would use AWS SDK
     */
    sstring sign_request(const sstring& method,
                        const sstring& key,
                        const std::map<sstring, sstring>& headers) const {
        // TODO: Implement proper AWS SigV4 signing
        // For now, this is a placeholder that assumes IAM role or public bucket
        return "";
    }

    /**
     * Build S3 endpoint URL
     */
    sstring build_url(const sstring& key) const {
        if (!_config.endpoint.empty()) {
            return format("{}://{}/{}/{}",
                         _config.use_https ? "https" : "http",
                         _config.endpoint,
                         _config.bucket,
                         key);
        }

        return format("https://{}.s3.{}.amazonaws.com/{}",
                     _config.bucket,
                     _config.region,
                     key);
    }

public:
    /**
     * Create an S3 storage backend
     *
     * @param config S3 configuration
     * @param key_prefix Optional prefix for all object keys
     */
    s3_storage_backend(s3_config config, sstring key_prefix = "")
        : _config(std::move(config))
        , _key_prefix(std::move(key_prefix))
        , _request_limiter(_config.max_concurrent_requests) {
    }

    future<temporary_buffer<char>> read(
        const sstring& path,
        uint64_t offset,
        uint64_t length) override {

        auto start_time = std::chrono::steady_clock::now();

        try {
            auto permit = co_await seastar::get_units(_request_limiter, 1);

            auto key = build_key(path);
            auto url = build_url(key);

            // S3 GetObject with Range header
            // NOTE: This is a simplified implementation
            // Production would use AWS SDK or seastar's HTTP client more robustly

            seastar::http::experimental::client client(url);

            seastar::http::request req;
            req.set_method(seastar::http::GET);
            req.set_url(format("/{}/{}", _config.bucket, key));

            // Add Range header for partial read
            auto range_header = format("bytes={}-{}", offset, offset + length - 1);
            req.add_header("Range", range_header);

            // Add authorization if credentials are provided
            if (!_config.access_key.empty()) {
                auto auth_sig = sign_request("GET", key, {{"Range", range_header}});
                req.add_header("Authorization", auth_sig);
            }

            auto response = co_await client.make_request(std::move(req));

            if (response->get_reply().status != seastar::http::reply::status_type::ok &&
                response->get_reply().status != seastar::http::reply::status_type::partial_content) {
                throw std::runtime_error(
                    format("S3 GetObject failed with status: {}",
                          static_cast<int>(response->get_reply().status)));
            }

            // Read response body
            temporary_buffer<char> buffer(length);
            auto bytes_read = co_await response->read_body(buffer.get_write(), length);
            buffer.trim(bytes_read);

            co_await client.close();

            _stats.read_count++;
            _stats.read_bytes += bytes_read;

            auto end_time = std::chrono::steady_clock::now();
            auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(
                end_time - start_time);
            _stats.total_read_latency += duration;

            co_return std::move(buffer);

        } catch (...) {
            _stats.error_count++;
            throw;
        }
    }

    future<file> open_file(
        const sstring& path,
        open_flags flags) override {

        // S3 doesn't support traditional file handles
        // This would need to be implemented as a virtual file abstraction
        throw std::runtime_error(
            "open_file not supported for S3 backend - use read/write methods");
    }

    future<> write(
        const sstring& path,
        const temporary_buffer<char>& data) override {

        auto start_time = std::chrono::steady_clock::now();

        try {
            auto permit = co_await seastar::get_units(_request_limiter, 1);

            auto key = build_key(path);
            auto url = build_url(key);

            // S3 PutObject
            seastar::http::experimental::client client(url);

            seastar::http::request req;
            req.set_method(seastar::http::PUT);
            req.set_url(format("/{}/{}", _config.bucket, key));
            req.add_header("Content-Length", format("{}", data.size()));
            req.add_header("x-amz-storage-class", _config.storage_class);

            if (!_config.access_key.empty()) {
                auto auth_sig = sign_request("PUT", key, {});
                req.add_header("Authorization", auth_sig);
            }

            req.write_body(data.get(), data.size());

            auto response = co_await client.make_request(std::move(req));

            if (response->get_reply().status != seastar::http::reply::status_type::ok) {
                throw std::runtime_error(
                    format("S3 PutObject failed with status: {}",
                          static_cast<int>(response->get_reply().status)));
            }

            co_await client.close();

            _stats.write_count++;
            _stats.write_bytes += data.size();

            auto end_time = std::chrono::steady_clock::now();
            auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(
                end_time - start_time);
            _stats.total_write_latency += duration;

        } catch (...) {
            _stats.error_count++;
            throw;
        }
    }

    future<> write_file(
        const sstring& path,
        file source) override {

        // For large files, this should use S3 multipart upload
        // For simplicity, we'll read the entire file and use regular write

        auto size = co_await source.size();
        temporary_buffer<char> buffer(size);

        auto bytes_read = co_await source.dma_read(0, buffer.get_write(), size);
        buffer.trim(bytes_read);

        co_await write(path, buffer);
    }

    future<bool> exists(const sstring& path) override {
        try {
            auto permit = co_await seastar::get_units(_request_limiter, 1);

            auto key = build_key(path);
            auto url = build_url(key);

            // S3 HeadObject
            seastar::http::experimental::client client(url);

            seastar::http::request req;
            req.set_method(seastar::http::HEAD);
            req.set_url(format("/{}/{}", _config.bucket, key));

            if (!_config.access_key.empty()) {
                auto auth_sig = sign_request("HEAD", key, {});
                req.add_header("Authorization", auth_sig);
            }

            auto response = co_await client.make_request(std::move(req));
            co_await client.close();

            co_return response->get_reply().status == seastar::http::reply::status_type::ok;

        } catch (...) {
            co_return false;
        }
    }

    future<uint64_t> size(const sstring& path) override {
        auto permit = co_await seastar::get_units(_request_limiter, 1);

        auto key = build_key(path);
        auto url = build_url(key);

        // S3 HeadObject
        seastar::http::experimental::client client(url);

        seastar::http::request req;
        req.set_method(seastar::http::HEAD);
        req.set_url(format("/{}/{}", _config.bucket, key));

        if (!_config.access_key.empty()) {
            auto auth_sig = sign_request("HEAD", key, {});
            req.add_header("Authorization", auth_sig);
        }

        auto response = co_await client.make_request(std::move(req));

        if (response->get_reply().status != seastar::http::reply::status_type::ok) {
            throw std::runtime_error(
                format("S3 HeadObject failed: object not found: {}", path));
        }

        auto content_length = response->get_reply().get_header("Content-Length");
        co_await client.close();

        co_return std::stoull(content_length);
    }

    future<> remove(const sstring& path) override {
        auto permit = co_await seastar::get_units(_request_limiter, 1);

        auto key = build_key(path);
        auto url = build_url(key);

        // S3 DeleteObject
        seastar::http::experimental::client client(url);

        seastar::http::request req;
        req.set_method(seastar::http::DELETE);
        req.set_url(format("/{}/{}", _config.bucket, key));

        if (!_config.access_key.empty()) {
            auto auth_sig = sign_request("DELETE", key, {});
            req.add_header("Authorization", auth_sig);
        }

        auto response = co_await client.make_request(std::move(req));
        co_await client.close();

        if (response->get_reply().status != seastar::http::reply::status_type::no_content &&
            response->get_reply().status != seastar::http::reply::status_type::ok) {
            throw std::runtime_error(
                format("S3 DeleteObject failed with status: {}",
                      static_cast<int>(response->get_reply().status)));
        }
    }

    future<> sync() override {
        // S3 writes are immediately durable
        co_return;
    }

    future<> close() override {
        // Cleanup any resources
        co_return;
    }

    storage_tier tier() const override {
        return storage_tier::cold;
    }

    sstring description() const override {
        return format("Amazon S3 ({}, {}, {})",
                     _config.region,
                     _config.bucket,
                     _config.storage_class);
    }

    const storage_backend_stats& stats() const {
        return _stats;
    }
};

} // namespace cloud
} // namespace sstables
