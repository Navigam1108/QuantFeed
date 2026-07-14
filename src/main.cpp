// main.cpp -- server entry point.
//
// Usage:
//   qfeed_server [--config=<path>] [port] [--bind=<addr>] [--tick=<ms>]
//
// Defaults: 0.0.0.0:9000, 100ms tick interval.
#include "qfeed/config.hpp"
#include "qfeed/logger.hpp"
#include "qfeed/server.hpp"

#include <atomic>
#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <iostream>
#include <string>
#include <thread>

namespace {

std::atomic<qfeed::Server*> g_server{nullptr};

void on_signal(int) {
    auto* s = g_server.load();
    if (s) s->stop();
}

}  // namespace

int main(int argc, char** argv) {
    // Default config path
    std::string config_path = "configs/config.json";

    // Parse CLI args for config path
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a.rfind("--config=", 0) == 0) {
            config_path = a.substr(9);
        }
    }

    // Load config from file
    auto opt_config = qfeed::load_config(config_path);
    qfeed::Config config = opt_config.value_or(qfeed::Config{});

    // Override with CLI args
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a.rfind("--bind=", 0) == 0) {
            config.server.bind_address = a.substr(7);
        } else if (a.rfind("--tick=", 0) == 0) {
            config.market_sim.tick_interval = std::chrono::milliseconds{
                static_cast<long>(std::stoi(a.substr(7)))};
        } else if (a.rfind("--port=", 0) == 0) {
            config.server.port = static_cast<std::uint16_t>(std::stoi(a.substr(7)));
        } else if (a.rfind("--config=", 0) != 0) {
            // Positional = port (for convenience).
            try { config.server.port = static_cast<std::uint16_t>(std::stoi(a)); }
            catch (...) {
                std::cerr << "unrecognized argument: " << a << "\n";
                return 2;
            }
        }
    }

    // Apply log level
    qfeed::Logger::instance().set_level(qfeed::config_log_level(config.logging.level));

    // Build server config
    qfeed::ServerConfig server_cfg;
    server_cfg.bind_address = config.server.bind_address;
    server_cfg.port = config.server.port;
    server_cfg.tick_interval = config.market_sim.tick_interval;
    server_cfg.initial_price = config.market_sim.initial_price;
    server_cfg.symbols = config.market_sim.symbols;
    server_cfg.volatilities = config.market_sim.volatilities;

    qfeed::Server server(server_cfg);
    g_server.store(&server);
    std::signal(SIGINT,  on_signal);
    std::signal(SIGTERM, on_signal);
#ifndef _WIN32
    std::signal(SIGPIPE, SIG_IGN);  // don't die if a client goes away
#endif

    if (!server.bind()) return 1;

    LOG_INFO("QuantFeed 0.1.0 starting on "
             << config.server.bind_address << ':' << config.server.port);
    server.run_foreground();
    LOG_INFO("QuantFeed exiting");
    return 0;
}
