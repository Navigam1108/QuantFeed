// main.cpp -- server entry point.
//
// Usage:
//   qfeed_server [port] [--bind=<addr>] [--tick=<ms>]
//
// Defaults: 0.0.0.0:9000, 100ms tick interval.
#include "qfeed/logger.hpp"
#include "qfeed/server.hpp"

#include <atomic>
#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <cstring>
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
    qfeed::ServerConfig cfg;
    cfg.bind_address = "0.0.0.0";
    cfg.port         = 9000;
    cfg.tick_interval = std::chrono::milliseconds{100};

    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        if (a.rfind("--bind=", 0) == 0) {
            cfg.bind_address = a.substr(7);
        } else if (a.rfind("--tick=", 0) == 0) {
            cfg.tick_interval = std::chrono::milliseconds{
                static_cast<long>(std::stoi(a.substr(7)))};
        } else if (a.rfind("--port=", 0) == 0) {
            cfg.port = static_cast<std::uint16_t>(std::stoi(a.substr(7)));
        } else {
            // Positional = port (for convenience).
            try { cfg.port = static_cast<std::uint16_t>(std::stoi(a)); }
            catch (...) {
                std::cerr << "unrecognized argument: " << a << "\n";
                return 2;
            }
        }
    }

    qfeed::Server server(cfg);
    g_server.store(&server);
    std::signal(SIGINT,  on_signal);
    std::signal(SIGTERM, on_signal);
#ifndef _WIN32
    std::signal(SIGPIPE, SIG_IGN);  // don't die if a client goes away
#endif

    if (!server.bind()) return 1;

    LOG_INFO("QuantFeed 0.1.0 starting on "
             << cfg.bind_address << ':' << cfg.port);
    server.run_foreground();
    LOG_INFO("QuantFeed exiting");
    return 0;
}
