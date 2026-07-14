// server.hpp
// Top-level orchestrator. Owns the listening socket, the threads that
// run the simulator, publisher, and command loop, and the registry of
// live client sessions.
#pragma once

#include "qfeed/client_session.hpp"
#include "qfeed/config.hpp"
#include "qfeed/market_simulator.hpp"
#include "qfeed/publisher.hpp"
#include "qfeed/subscription_manager.hpp"
#include "qfeed/thread_safe_queue.hpp"
#include "qfeed/types.hpp"

#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>

namespace qfeed {

class Server {
public:
    explicit Server(ServerConfig config = {});
    ~Server();

    Server(const Server&) = delete;
    Server& operator=(const Server&) = delete;

    // Bind the listening socket. Returns false on failure (with a
    // logged error).
    bool bind();

    // Start the simulator, publisher, and command loop. Idempotent.
    void start();

    // Stop all threads, close listening socket, and close every session.
    // Safe to call from any thread.
    void stop();

    // Block until stop() is called. Useful when background_accept is
    // false and the caller wants to own the main thread.
    void run_until_stopped();

    // For tests / shell entry: bind, start, and (if non-blocking) join
    // all worker threads.
    void run_foreground();

    std::uint16_t port() const noexcept { return config_.port; }
    std::size_t client_count() const;

private:
    void accept_loop();
    void command_loop();

    void handle_command(ClientSession& session, const Command& cmd);
    void register_session(ClientSession::Ptr session);
    void drop_session(std::uint64_t id);

    ServerConfig                              config_;
    socket_t                                  listen_socket_;

    ThreadSafeQueue<MarketUpdate>             update_queue_;
    SubscriptionManager                       subs_;
    std::unique_ptr<MarketSimulator>          simulator_;
    std::unique_ptr<Publisher>                publisher_;

    mutable std::mutex                        sessions_mutex_;
    std::unordered_map<std::uint64_t,
                       ClientSession::Ptr>   sessions_;

    std::thread                               accept_thread_;
    std::thread                               command_thread_;

    std::atomic<bool>                         running_{false};
    std::atomic<std::uint64_t>                next_client_id_{1};
};

}  // namespace qfeed
