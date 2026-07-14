// config.hpp
// Minimal JSON config loader for QuantFeed. No external dependencies.
#pragma once

#include "qfeed/logger.hpp"  // for LogLevel
#include "qfeed/types.hpp"

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <map>
#include <optional>
#include <sstream>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

namespace qfeed {

struct ServerConfig {
    std::string bind_address = "0.0.0.0";
    uint16_t    port = 9000;
    std::chrono::milliseconds tick_interval{100};
    // Market simulator settings (copied to MarketSimulator)
    double                    initial_price = 100.0;
    std::vector<std::string>  symbols;
    std::unordered_map<std::string, double> volatilities;
    std::string                 server_name{"QuantFeed"};
    std::string                 version{"0.1.0"};
    bool                        background_accept{true};
};

struct MarketSimConfig {
    std::chrono::milliseconds tick_interval{100};
    double                    initial_price = 100.0;
    std::vector<std::string>  symbols;
    std::unordered_map<std::string, double> volatilities;
};

struct LoggingConfig {
    std::string level = "info";  // info, warning, error
};

struct Config {
    ServerConfig      server;
    MarketSimConfig   market_sim;
    LoggingConfig     logging;
};

// Simple JSON value type for our limited needs
class JsonValue {
public:
    enum class Type { Null, Bool, Number, String, Array, Object };

    JsonValue() : type_(Type::Null) {}
    JsonValue(bool v) : type_(Type::Bool), bool_val_(v) {}
    JsonValue(double v) : type_(Type::Number), num_val_(v) {}
    JsonValue(int v) : type_(Type::Number), num_val_(v) {}
    JsonValue(const std::string& v) : type_(Type::String), str_val_(v) {}
    JsonValue(std::string&& v) : type_(Type::String), str_val_(std::move(v)) {}
    JsonValue(const char* v) : type_(Type::String), str_val_(v) {}

    // Array constructor
    JsonValue(const std::vector<JsonValue>& v) : type_(Type::Array), arr_val_(v) {}

    // Object constructor
    JsonValue(const std::map<std::string, JsonValue>& v) : type_(Type::Object), obj_val_(v) {}

    Type type() const { return type_; }

    bool as_bool() const { return bool_val_; }
    double as_number() const { return num_val_; }
    const std::string& as_string() const { return str_val_; }
    const std::vector<JsonValue>& as_array() const { return arr_val_; }
    const std::map<std::string, JsonValue>& as_object() const { return obj_val_; }

    bool has_key(const std::string& key) const {
        return type_ == Type::Object && obj_val_.find(key) != obj_val_.end();
    }

    const JsonValue& operator[](const std::string& key) const {
        static const JsonValue null_val;
        auto it = obj_val_.find(key);
        return it != obj_val_.end() ? it->second : null_val;
    }

private:
    Type type_;
    bool bool_val_{false};
    double num_val_{0.0};
    std::string str_val_;
    std::vector<JsonValue> arr_val_;
    std::map<std::string, JsonValue> obj_val_;
};

// Minimal JSON parser - handles our config format
class JsonParser {
public:
    explicit JsonParser(std::string_view input) : input_(input), pos_(0) {}

    JsonValue parse() {
        skip_whitespace();
        return parse_value();
    }

private:
    std::string_view input_;
    size_t pos_;

    void skip_whitespace() {
        while (pos_ < input_.size() && std::isspace(static_cast<unsigned char>(input_[pos_]))) {
            ++pos_;
        }
    }

    JsonValue parse_value() {
        skip_whitespace();
        if (pos_ >= input_.size()) return JsonValue();

        char c = input_[pos_];
        if (c == '{') return parse_object();
        if (c == '[') return parse_array();
        if (c == '"') return parse_string();
        if (c == 't' || c == 'f') return parse_bool();
        if (c == 'n') return parse_null();
        return parse_number();
    }

    JsonValue parse_object() {
        std::map<std::string, JsonValue> obj;
        ++pos_; // skip '{'
        skip_whitespace();

        if (pos_ < input_.size() && input_[pos_] == '}') {
            ++pos_;
            return JsonValue(obj);
        }

        while (true) {
            skip_whitespace();
            std::string key = parse_string().as_string();
            skip_whitespace();
            if (pos_ >= input_.size() || input_[pos_] != ':') break;
            ++pos_; // skip ':'
            JsonValue value = parse_value();
            obj.emplace(std::move(key), std::move(value));
            skip_whitespace();
            if (pos_ >= input_.size()) break;
            if (input_[pos_] == '}') { ++pos_; break; }
            if (input_[pos_] == ',') { ++pos_; continue; }
            break;
        }
        return JsonValue(obj);
    }

    JsonValue parse_array() {
        std::vector<JsonValue> arr;
        ++pos_; // skip '['
        skip_whitespace();

        if (pos_ < input_.size() && input_[pos_] == ']') {
            ++pos_;
            return JsonValue(arr);
        }

        while (true) {
            arr.push_back(parse_value());
            skip_whitespace();
            if (pos_ >= input_.size()) break;
            if (input_[pos_] == ']') { ++pos_; break; }
            if (input_[pos_] == ',') { ++pos_; continue; }
            break;
        }
        return JsonValue(arr);
    }

    JsonValue parse_string() {
        ++pos_; // skip opening quote
        size_t start = pos_;
        while (pos_ < input_.size() && input_[pos_] != '"') {
            if (input_[pos_] == '\\') ++pos_; // skip escaped char
            ++pos_;
        }
        std::string_view str(input_.data() + start, pos_ - start);
        if (pos_ < input_.size()) ++pos_; // skip closing quote
        return JsonValue(std::string(str));
    }

    JsonValue parse_number() {
        size_t start = pos_;
        bool has_dot = false;
        if (pos_ < input_.size() && input_[pos_] == '-') ++pos_;
        while (pos_ < input_.size()) {
            char c = input_[pos_];
            if (std::isdigit(static_cast<unsigned char>(c))) { ++pos_; continue; }
            if (c == '.' && !has_dot) { has_dot = true; ++pos_; continue; }
            break;
        }
        std::string_view num_str(input_.data() + start, pos_ - start);
        double val = std::stod(std::string(num_str));
        return JsonValue(val);
    }

    JsonValue parse_bool() {
        if (input_.compare(pos_, 4, "true") == 0) {
            pos_ += 4;
            return JsonValue(true);
        }
        if (input_.compare(pos_, 5, "false") == 0) {
            pos_ += 5;
            return JsonValue(false);
        }
        return JsonValue();
    }

    JsonValue parse_null() {
        if (input_.compare(pos_, 4, "null") == 0) {
            pos_ += 4;
            return JsonValue();
        }
        return JsonValue();
    }
};

// Load config from file
std::optional<Config> load_config(const std::filesystem::path& path);

// Convert config log level string to LogLevel enum
LogLevel config_log_level(const std::string& level_str);

}  // namespace qfeed