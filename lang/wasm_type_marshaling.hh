/*
 * Copyright (C) 2024-present ScyllaDB
 */

/*
 * SPDX-License-Identifier: LicenseRef-ScyllaDB-Source-Available-1.0
 */

#pragma once

#include "types/types.hh"
#include "types/collection.hh"
#include "types/user.hh"
#include "rust/wasmtime_bindings.hh"
#include <seastar/core/sstring.hh>
#include <seastar/util/log.hh>
#include "utils/rjson.hh"

namespace wasm {

extern logging::logger wasm_logger;

/**
 * Enhanced type marshaling for WASM UDFs
 *
 * Provides comprehensive support for:
 * - Primitive types (int, float, text, etc.)
 * - Collection types (list, set, map)
 * - User Defined Types (UDTs)
 * - Null handling
 *
 * Collections and UDTs are serialized to JSON for interchange with WASM.
 */
class type_marshaler {
public:
    /**
     * Serialize a collection to JSON format
     *
     * Lists and Sets are serialized as JSON arrays: [elem1, elem2, ...]
     * Maps are serialized as JSON objects: {"key1": value1, "key2": value2, ...}
     */
    static sstring serialize_collection_to_json(const data_type& type, bytes_view value) {
        using namespace rjson;

        if (auto list_type = dynamic_cast<const list_type_impl*>(type.get())) {
            return serialize_list_to_json(list_type, value);
        } else if (auto set_type = dynamic_cast<const set_type_impl*>(type.get())) {
            return serialize_set_to_json(set_type, value);
        } else if (auto map_type = dynamic_cast<const map_type_impl*>(type.get())) {
            return serialize_map_to_json(map_type, value);
        }

        throw std::runtime_error(format("Unsupported collection type: {}", type->name()));
    }

    /**
     * Deserialize a collection from JSON format
     */
    static bytes deserialize_collection_from_json(const data_type& type, const sstring& json_str) {
        using namespace rjson;

        rjson::document doc;
        doc.Parse(json_str.c_str());

        if (doc.HasParseError()) {
            throw std::runtime_error(format("Failed to parse JSON: {}", json_str));
        }

        if (auto list_type = dynamic_cast<const list_type_impl*>(type.get())) {
            return deserialize_list_from_json(list_type, doc);
        } else if (auto set_type = dynamic_cast<const set_type_impl*>(type.get())) {
            return deserialize_set_from_json(set_type, doc);
        } else if (auto map_type = dynamic_cast<const map_type_impl*>(type.get())) {
            return deserialize_map_from_json(map_type, doc);
        }

        throw std::runtime_error(format("Unsupported collection type: {}", type->name()));
    }

    /**
     * Serialize a User Defined Type to JSON format
     *
     * UDTs are serialized as JSON objects with field names as keys:
     * {"field1": value1, "field2": value2, ...}
     */
    static sstring serialize_udt_to_json(const user_type_impl* udt, bytes_view value) {
        using namespace rjson;

        rjson::document doc;
        doc.SetObject();
        auto& allocator = doc.GetAllocator();

        auto deserialized = udt->deserialize(value);
        auto tuple_val = value_cast<tuple_type_impl::native_type>(deserialized);

        for (size_t i = 0; i < udt->size(); i++) {
            const sstring& field_name = udt->field_name(i);
            const data_type& field_type = udt->type(i);

            rjson::value key(field_name.c_str(), allocator);

            if (tuple_val[i].has_value()) {
                auto field_bytes = field_type->decompose(*tuple_val[i]);
                rjson::value val = serialize_value_to_json(field_type, bytes_view(field_bytes), allocator);
                doc.AddMember(key, val, allocator);
            } else {
                doc.AddMember(key, rjson::value(), allocator);
            }
        }

        rjson::string_buffer buffer;
        rjson::writer<rjson::string_buffer> writer(buffer);
        doc.Accept(writer);

        return sstring(buffer.GetString());
    }

    /**
     * Deserialize a User Defined Type from JSON format
     */
    static bytes deserialize_udt_from_json(const user_type_impl* udt, const sstring& json_str) {
        using namespace rjson;

        rjson::document doc;
        doc.Parse(json_str.c_str());

        if (doc.HasParseError() || !doc.IsObject()) {
            throw std::runtime_error(format("Failed to parse UDT JSON: {}", json_str));
        }

        std::vector<data_value> field_values;
        field_values.reserve(udt->size());

        for (size_t i = 0; i < udt->size(); i++) {
            const sstring& field_name = udt->field_name(i);
            const data_type& field_type = udt->type(i);

            if (doc.HasMember(field_name.c_str())) {
                const rjson::value& json_val = doc[field_name.c_str()];

                if (json_val.IsNull()) {
                    field_values.push_back(data_value::make_null(field_type));
                } else {
                    auto field_bytes = deserialize_value_from_json(field_type, json_val);
                    field_values.push_back(field_type->deserialize(bytes_view(field_bytes)));
                }
            } else {
                field_values.push_back(data_value::make_null(field_type));
            }
        }

        return udt->decompose(make_tuple_value(udt, std::move(field_values)));
    }

private:
    static sstring serialize_list_to_json(const list_type_impl* list_type, bytes_view value) {
        using namespace rjson;

        rjson::document doc;
        doc.SetArray();
        auto& allocator = doc.GetAllocator();

        auto deserialized = list_type->deserialize(value);
        auto list_val = value_cast<list_type_impl::native_type>(deserialized);
        auto element_type = list_type->get_elements_type();

        for (const auto& elem : list_val) {
            if (elem.has_value()) {
                auto elem_bytes = element_type->decompose(*elem);
                rjson::value json_elem = serialize_value_to_json(element_type, bytes_view(elem_bytes), allocator);
                doc.PushBack(json_elem, allocator);
            } else {
                doc.PushBack(rjson::value(), allocator);
            }
        }

        rjson::string_buffer buffer;
        rjson::writer<rjson::string_buffer> writer(buffer);
        doc.Accept(writer);

        return sstring(buffer.GetString());
    }

    static sstring serialize_set_to_json(const set_type_impl* set_type, bytes_view value) {
        using namespace rjson;

        rjson::document doc;
        doc.SetArray();
        auto& allocator = doc.GetAllocator();

        auto deserialized = set_type->deserialize(value);
        auto set_val = value_cast<set_type_impl::native_type>(deserialized);
        auto element_type = set_type->get_elements_type();

        for (const auto& elem : set_val) {
            if (elem.has_value()) {
                auto elem_bytes = element_type->decompose(*elem);
                rjson::value json_elem = serialize_value_to_json(element_type, bytes_view(elem_bytes), allocator);
                doc.PushBack(json_elem, allocator);
            } else {
                doc.PushBack(rjson::value(), allocator);
            }
        }

        rjson::string_buffer buffer;
        rjson::writer<rjson::string_buffer> writer(buffer);
        doc.Accept(writer);

        return sstring(buffer.GetString());
    }

    static sstring serialize_map_to_json(const map_type_impl* map_type, bytes_view value) {
        using namespace rjson;

        rjson::document doc;
        doc.SetObject();
        auto& allocator = doc.GetAllocator();

        auto deserialized = map_type->deserialize(value);
        auto map_val = value_cast<map_type_impl::native_type>(deserialized);
        auto key_type = map_type->get_keys_type();
        auto value_type = map_type->get_values_type();

        for (const auto& [k, v] : map_val) {
            if (k.has_value()) {
                auto key_bytes = key_type->decompose(*k);
                sstring key_str = serialize_primitive_to_string(key_type, bytes_view(key_bytes));

                rjson::value json_key(key_str.c_str(), allocator);

                if (v.has_value()) {
                    auto val_bytes = value_type->decompose(*v);
                    rjson::value json_val = serialize_value_to_json(value_type, bytes_view(val_bytes), allocator);
                    doc.AddMember(json_key, json_val, allocator);
                } else {
                    doc.AddMember(json_key, rjson::value(), allocator);
                }
            }
        }

        rjson::string_buffer buffer;
        rjson::writer<rjson::string_buffer> writer(buffer);
        doc.Accept(writer);

        return sstring(buffer.GetString());
    }

    static rjson::value serialize_value_to_json(const data_type& type, bytes_view value, rjson::allocator& allocator) {
        using namespace rjson;

        if (type->is_counter()) {
            auto deserialized = type->deserialize(value);
            int64_t counter_val = value_cast<int64_t>(deserialized);
            return rjson::value(counter_val);
        } else if (dynamic_cast<const boolean_type_impl*>(type.get())) {
            auto deserialized = boolean_type->deserialize(value);
            return rjson::value(value_cast<bool>(deserialized));
        } else if (dynamic_cast<const byte_type_impl*>(type.get())) {
            auto deserialized = byte_type->deserialize(value);
            return rjson::value(static_cast<int>(value_cast<int8_t>(deserialized)));
        } else if (dynamic_cast<const short_type_impl*>(type.get())) {
            auto deserialized = short_type->deserialize(value);
            return rjson::value(static_cast<int>(value_cast<int16_t>(deserialized)));
        } else if (dynamic_cast<const int32_type_impl*>(type.get())) {
            auto deserialized = int32_type->deserialize(value);
            return rjson::value(value_cast<int32_t>(deserialized));
        } else if (dynamic_cast<const long_type_impl*>(type.get())) {
            auto deserialized = long_type->deserialize(value);
            return rjson::value(value_cast<int64_t>(deserialized));
        } else if (dynamic_cast<const float_type_impl*>(type.get())) {
            auto deserialized = float_type->deserialize(value);
            return rjson::value(value_cast<float>(deserialized));
        } else if (dynamic_cast<const double_type_impl*>(type.get())) {
            auto deserialized = double_type->deserialize(value);
            return rjson::value(value_cast<double>(deserialized));
        } else if (dynamic_cast<const string_type_impl*>(type.get()) ||
                   dynamic_cast<const utf8_type_impl*>(type.get()) ||
                   dynamic_cast<const ascii_type_impl*>(type.get())) {
            auto deserialized = type->deserialize(value);
            sstring str = value_cast<sstring>(deserialized);
            return rjson::value(str.c_str(), allocator);
        } else if (auto list_type = dynamic_cast<const list_type_impl*>(type.get())) {
            sstring json = serialize_list_to_json(list_type, value);
            rjson::document subdoc;
            subdoc.Parse(json.c_str());
            return rjson::value(subdoc, allocator);
        } else if (auto set_type = dynamic_cast<const set_type_impl*>(type.get())) {
            sstring json = serialize_set_to_json(set_type, value);
            rjson::document subdoc;
            subdoc.Parse(json.c_str());
            return rjson::value(subdoc, allocator);
        } else if (auto map_type = dynamic_cast<const map_type_impl*>(type.get())) {
            sstring json = serialize_map_to_json(map_type, value);
            rjson::document subdoc;
            subdoc.Parse(json.c_str());
            return rjson::value(subdoc, allocator);
        } else if (auto udt = dynamic_cast<const user_type_impl*>(type.get())) {
            sstring json = serialize_udt_to_json(udt, value);
            rjson::document subdoc;
            subdoc.Parse(json.c_str());
            return rjson::value(subdoc, allocator);
        }

        throw std::runtime_error(format("Unsupported type for JSON serialization: {}", type->name()));
    }

    static sstring serialize_primitive_to_string(const data_type& type, bytes_view value) {
        auto deserialized = type->deserialize(value);

        if (dynamic_cast<const string_type_impl*>(type.get()) ||
            dynamic_cast<const utf8_type_impl*>(type.get()) ||
            dynamic_cast<const ascii_type_impl*>(type.get())) {
            return value_cast<sstring>(deserialized);
        } else if (dynamic_cast<const int32_type_impl*>(type.get())) {
            return format("{}", value_cast<int32_t>(deserialized));
        } else if (dynamic_cast<const long_type_impl*>(type.get())) {
            return format("{}", value_cast<int64_t>(deserialized));
        }

        // Fallback: use type's string representation
        return type->to_string(value);
    }

    static bytes deserialize_list_from_json(const list_type_impl* list_type, const rjson::document& doc) {
        if (!doc.IsArray()) {
            throw std::runtime_error("Expected JSON array for list type");
        }

        auto element_type = list_type->get_elements_type();
        std::vector<data_value> elements;
        elements.reserve(doc.Size());

        for (const auto& elem : doc.GetArray()) {
            if (elem.IsNull()) {
                elements.push_back(data_value::make_null(element_type));
            } else {
                auto elem_bytes = deserialize_value_from_json(element_type, elem);
                elements.push_back(element_type->deserialize(bytes_view(elem_bytes)));
            }
        }

        return list_type->decompose(make_list_value(list_type, std::move(elements)));
    }

    static bytes deserialize_set_from_json(const set_type_impl* set_type, const rjson::document& doc) {
        if (!doc.IsArray()) {
            throw std::runtime_error("Expected JSON array for set type");
        }

        auto element_type = set_type->get_elements_type();
        std::vector<data_value> elements;
        elements.reserve(doc.Size());

        for (const auto& elem : doc.GetArray()) {
            if (elem.IsNull()) {
                elements.push_back(data_value::make_null(element_type));
            } else {
                auto elem_bytes = deserialize_value_from_json(element_type, elem);
                elements.push_back(element_type->deserialize(bytes_view(elem_bytes)));
            }
        }

        return set_type->decompose(make_set_value(set_type, std::move(elements)));
    }

    static bytes deserialize_map_from_json(const map_type_impl* map_type, const rjson::document& doc) {
        if (!doc.IsObject()) {
            throw std::runtime_error("Expected JSON object for map type");
        }

        auto key_type = map_type->get_keys_type();
        auto value_type = map_type->get_values_type();
        std::vector<std::pair<data_value, data_value>> entries;

        for (auto it = doc.MemberBegin(); it != doc.MemberEnd(); ++it) {
            sstring key_str(it->name.GetString());
            auto key_bytes = deserialize_primitive_from_string(key_type, key_str);
            auto key_val = key_type->deserialize(bytes_view(key_bytes));

            if (it->value.IsNull()) {
                entries.emplace_back(std::move(key_val), data_value::make_null(value_type));
            } else {
                auto val_bytes = deserialize_value_from_json(value_type, it->value);
                auto val = value_type->deserialize(bytes_view(val_bytes));
                entries.emplace_back(std::move(key_val), std::move(val));
            }
        }

        return map_type->decompose(make_map_value(map_type, std::move(entries)));
    }

    static bytes deserialize_value_from_json(const data_type& type, const rjson::value& json_val) {
        if (dynamic_cast<const boolean_type_impl*>(type.get())) {
            if (!json_val.IsBool()) {
                throw std::runtime_error("Expected boolean value");
            }
            return boolean_type->decompose(json_val.GetBool());
        } else if (dynamic_cast<const int32_type_impl*>(type.get())) {
            if (!json_val.IsInt()) {
                throw std::runtime_error("Expected int32 value");
            }
            return int32_type->decompose(json_val.GetInt());
        } else if (dynamic_cast<const long_type_impl*>(type.get())) {
            if (!json_val.IsInt64()) {
                throw std::runtime_error("Expected int64 value");
            }
            return long_type->decompose(json_val.GetInt64());
        } else if (dynamic_cast<const float_type_impl*>(type.get())) {
            if (!json_val.IsFloat()) {
                throw std::runtime_error("Expected float value");
            }
            return float_type->decompose(json_val.GetFloat());
        } else if (dynamic_cast<const double_type_impl*>(type.get())) {
            if (!json_val.IsDouble()) {
                throw std::runtime_error("Expected double value");
            }
            return double_type->decompose(json_val.GetDouble());
        } else if (dynamic_cast<const string_type_impl*>(type.get()) ||
                   dynamic_cast<const utf8_type_impl*>(type.get()) ||
                   dynamic_cast<const ascii_type_impl*>(type.get())) {
            if (!json_val.IsString()) {
                throw std::runtime_error("Expected string value");
            }
            return type->decompose(sstring(json_val.GetString()));
        }

        throw std::runtime_error(format("Unsupported type for JSON deserialization: {}", type->name()));
    }

    static bytes deserialize_primitive_from_string(const data_type& type, const sstring& str) {
        if (dynamic_cast<const string_type_impl*>(type.get()) ||
            dynamic_cast<const utf8_type_impl*>(type.get()) ||
            dynamic_cast<const ascii_type_impl*>(type.get())) {
            return type->decompose(str);
        } else if (dynamic_cast<const int32_type_impl*>(type.get())) {
            return int32_type->decompose(std::stoi(str.c_str()));
        } else if (dynamic_cast<const long_type_impl*>(type.get())) {
            return long_type->decompose(std::stoll(str.c_str()));
        }

        // Fallback: use type's from_string
        return type->from_string(str);
    }
};

} // namespace wasm
