/*
 * Copyright (C) 2024-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#include <boost/test/unit_test.hpp>
#include "lang/wasm_type_marshaling.hh"
#include "lang/wasm_result_cache.hh"
#include "types/list.hh"
#include "types/set.hh"
#include "types/map.hh"
#include "types/user.hh"
#include "test/lib/scylla_test_case.hh"

BOOST_AUTO_TEST_SUITE(wasm_type_marshaling_test)

using namespace wasm;

// Test list serialization to JSON
BOOST_AUTO_TEST_CASE(test_list_to_json) {
    auto list_type = list_type_impl::get_instance(int32_type, true);

    std::vector<data_value> elements;
    elements.push_back(int32_type->decompose(1));
    elements.push_back(int32_type->decompose(2));
    elements.push_back(int32_type->decompose(3));

    auto list_value = make_list_value(list_type, std::move(elements));
    auto serialized = list_type->decompose(list_value);

    auto json = type_marshaler::serialize_collection_to_json(list_type, bytes_view(serialized));

    BOOST_CHECK_EQUAL(json, "[1,2,3]");
}

// Test set serialization to JSON
BOOST_AUTO_TEST_CASE(test_set_to_json) {
    auto set_type = set_type_impl::get_instance(utf8_type, true);

    std::vector<data_value> elements;
    elements.push_back(utf8_type->decompose(sstring("apple")));
    elements.push_back(utf8_type->decompose(sstring("banana")));
    elements.push_back(utf8_type->decompose(sstring("cherry")));

    auto set_value = make_set_value(set_type, std::move(elements));
    auto serialized = set_type->decompose(set_value);

    auto json = type_marshaler::serialize_collection_to_json(set_type, bytes_view(serialized));

    // JSON should contain all elements (order may vary)
    BOOST_CHECK(json.find("\"apple\"") != sstring::npos);
    BOOST_CHECK(json.find("\"banana\"") != sstring::npos);
    BOOST_CHECK(json.find("\"cherry\"") != sstring::npos);
}

// Test map serialization to JSON
BOOST_AUTO_TEST_CASE(test_map_to_json) {
    auto map_type = map_type_impl::get_instance(utf8_type, int32_type, true);

    std::vector<std::pair<data_value, data_value>> entries;
    entries.emplace_back(
        utf8_type->decompose(sstring("one")),
        int32_type->decompose(1)
    );
    entries.emplace_back(
        utf8_type->decompose(sstring("two")),
        int32_type->decompose(2)
    );

    auto map_value = make_map_value(map_type, std::move(entries));
    auto serialized = map_type->decompose(map_value);

    auto json = type_marshaler::serialize_collection_to_json(map_type, bytes_view(serialized));

    BOOST_CHECK(json.find("\"one\"") != sstring::npos);
    BOOST_CHECK(json.find("\"two\"") != sstring::npos);
    BOOST_CHECK(json.find("1") != sstring::npos);
    BOOST_CHECK(json.find("2") != sstring::npos);
}

// Test list deserialization from JSON
BOOST_AUTO_TEST_CASE(test_list_from_json) {
    auto list_type = list_type_impl::get_instance(int32_type, true);

    sstring json = "[1,2,3]";
    auto deserialized = type_marshaler::deserialize_collection_from_json(list_type, json);

    auto list_value = list_type->deserialize(bytes_view(deserialized));
    auto native_list = value_cast<list_type_impl::native_type>(list_value);

    BOOST_REQUIRE_EQUAL(native_list.size(), 3);
    BOOST_CHECK_EQUAL(value_cast<int32_t>(*native_list[0]), 1);
    BOOST_CHECK_EQUAL(value_cast<int32_t>(*native_list[1]), 2);
    BOOST_CHECK_EQUAL(value_cast<int32_t>(*native_list[2]), 3);
}

// Test UDT serialization to JSON
BOOST_AUTO_TEST_CASE(test_udt_to_json) {
    // Create UDT: address { street text, city text, zipcode int }
    std::vector<bytes> field_names = {
        utf8_type->decompose(sstring("street")),
        utf8_type->decompose(sstring("city")),
        utf8_type->decompose(sstring("zipcode"))
    };

    std::vector<data_type> field_types = {
        utf8_type,
        utf8_type,
        int32_type
    };

    auto udt = user_type_impl::get_instance(
        utf8_type->decompose(sstring("test_keyspace")),
        utf8_type->decompose(sstring("address")),
        field_names,
        field_types,
        true
    );

    std::vector<data_value> field_values;
    field_values.push_back(utf8_type->decompose(sstring("123 Main St")));
    field_values.push_back(utf8_type->decompose(sstring("NYC")));
    field_values.push_back(int32_type->decompose(10001));

    auto tuple_value = make_tuple_value(udt, std::move(field_values));
    auto serialized = udt->decompose(tuple_value);

    auto json = type_marshaler::serialize_udt_to_json(udt.get(), bytes_view(serialized));

    BOOST_CHECK(json.find("\"street\"") != sstring::npos);
    BOOST_CHECK(json.find("\"123 Main St\"") != sstring::npos);
    BOOST_CHECK(json.find("\"city\"") != sstring::npos);
    BOOST_CHECK(json.find("\"NYC\"") != sstring::npos);
    BOOST_CHECK(json.find("\"zipcode\"") != sstring::npos);
    BOOST_CHECK(json.find("10001") != sstring::npos);
}

BOOST_AUTO_TEST_SUITE_END()

BOOST_AUTO_TEST_SUITE(wasm_result_cache_test)

// Test basic cache operations
BOOST_AUTO_TEST_CASE(test_cache_basic) {
    result_cache cache(10);  // Max 10 entries

    db::functions::function_name fname{"test_ks", "test_fn"};
    std::vector<bytes_opt> args = {int32_type->decompose(42)};
    bytes_opt result = utf8_type->decompose(sstring("result"));

    // First get should be a miss
    auto cached = cache.get(fname, args);
    BOOST_CHECK(!cached.has_value());
    BOOST_CHECK_EQUAL(cache.get_stats().misses, 1);

    // Put into cache
    cache.put(fname, args, result);
    BOOST_CHECK_EQUAL(cache.size(), 1);

    // Second get should be a hit
    cached = cache.get(fname, args);
    BOOST_REQUIRE(cached.has_value());
    BOOST_CHECK_EQUAL(*cached, result);
    BOOST_CHECK_EQUAL(cache.get_stats().hits, 1);
}

// Test LRU eviction
BOOST_AUTO_TEST_CASE(test_cache_lru_eviction) {
    result_cache cache(3);  // Max 3 entries

    db::functions::function_name fname{"test_ks", "test_fn"};

    // Fill cache with 3 entries
    for (int i = 0; i < 3; i++) {
        std::vector<bytes_opt> args = {int32_type->decompose(i)};
        bytes_opt result = utf8_type->decompose(format("result_{}", i));
        cache.put(fname, args, result);
    }

    BOOST_CHECK_EQUAL(cache.size(), 3);

    // Add 4th entry, should evict LRU
    std::vector<bytes_opt> args = {int32_type->decompose(3)};
    bytes_opt result = utf8_type->decompose(sstring("result_3"));
    cache.put(fname, args, result);

    BOOST_CHECK_EQUAL(cache.size(), 3);
    BOOST_CHECK_EQUAL(cache.get_stats().evictions, 1);

    // First entry should be evicted
    std::vector<bytes_opt> first_args = {int32_type->decompose(0)};
    auto cached = cache.get(fname, first_args);
    BOOST_CHECK(!cached.has_value());
}

// Test cache clear
BOOST_AUTO_TEST_CASE(test_cache_clear) {
    result_cache cache(10);

    db::functions::function_name fname{"test_ks", "test_fn"};

    // Add some entries
    for (int i = 0; i < 5; i++) {
        std::vector<bytes_opt> args = {int32_type->decompose(i)};
        bytes_opt result = utf8_type->decompose(format("result_{}", i));
        cache.put(fname, args, result);
    }

    BOOST_CHECK_EQUAL(cache.size(), 5);

    // Clear cache
    cache.clear();
    BOOST_CHECK_EQUAL(cache.size(), 0);
}

// Test function-specific cache manager
BOOST_AUTO_TEST_CASE(test_function_cache_manager) {
    function_result_cache_manager manager(10);

    db::functions::function_name fname1{"test_ks", "func1"};
    db::functions::function_name fname2{"test_ks", "func2"};

    // Register deterministic function
    manager.register_function(fname1, true, 5);
    BOOST_CHECK(manager.has_cache(fname1));

    // Register non-deterministic function (should not create cache)
    manager.register_function(fname2, false, 5);
    BOOST_CHECK(!manager.has_cache(fname2));

    // Test caching for func1
    std::vector<bytes_opt> args = {int32_type->decompose(42)};
    bytes_opt result = utf8_type->decompose(sstring("result"));

    auto cached = manager.get(fname1, args);
    BOOST_CHECK(!cached.has_value());

    manager.put(fname1, args, result);

    cached = manager.get(fname1, args);
    BOOST_REQUIRE(cached.has_value());
    BOOST_CHECK_EQUAL(*cached, result);

    // Unregister function
    manager.unregister_function(fname1);
    BOOST_CHECK(!manager.has_cache(fname1));
}

BOOST_AUTO_TEST_SUITE_END()
