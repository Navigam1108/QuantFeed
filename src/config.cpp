#include "qfeed/config.hpp"
#include "qfeed/logger.hpp"

#include <fstream>
#include <sstream>

namespace qfeed {

std::optional<Config> load_config(const std::filesystem::path& path) {
    std::ifstream file(path);
    if (!file) {
        LOG_WARN("Config file not found: " << path.string() << ", using defaults");
        return std::nullopt;
    }

    std::stringstream buffer;
    buffer << file.rdbuf();
    std::string content = buffer.str();

    JsonParser parser(content);
    JsonValue root = parser.parse();

    if (root.type() != JsonValue::Type::Object) {
        LOG_WARN("Invalid config format, using defaults");
        return std::nullopt;
    }

    Config config;

    if (root.has_key("server")) {
        const auto& server_obj = root["server"].as_object();
        if (server_obj.count("bind_address")) config.server.bind_address = server_obj.at("bind_address").as_string();
        if (server_obj.count("port")) config.server.port = static_cast<uint16_t>(server_obj.at("port").as_number());
    }

    if (root.has_key("market_simulator")) {
        const auto& ms_obj = root["market_simulator"].as_object();
        if (ms_obj.count("tick_interval_ms"))
            config.market_sim.tick_interval = std::chrono::milliseconds(static_cast<int>(ms_obj.at("tick_interval_ms").as_number()));
        if (ms_obj.count("initial_price"))
            config.market_sim.initial_price = ms_obj.at("initial_price").as_number();
        if (ms_obj.count("symbols")) {
            for (const auto& v : ms_obj.at("symbols").as_array()) {
                config.market_sim.symbols.push_back(v.as_string());
            }
        }
        if (ms_obj.count("volatilities")) {
            for (const auto& [key, val] : ms_obj.at("volatilities").as_object()) {
                config.market_sim.volatilities[key] = val.as_number();
            }
        }
    }

    if (root.has_key("logging")) {
        const auto& log_obj = root["logging"].as_object();
        if (log_obj.count("level")) config.logging.level = log_obj.at("level").as_string();
    }

    return config;
}

LogLevel config_log_level(const std::string& level_str) {
    if (level_str == "error") return LogLevel::Error;
    if (level_str == "warning" || level_str == "warn") return LogLevel::Warning;
    return LogLevel::Info;
}

}  // namespace qfeed