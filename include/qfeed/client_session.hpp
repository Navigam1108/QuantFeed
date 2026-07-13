// client_session.hpp
// One connected client. Owns the socket, a per-session send mutex, and
// a back-channel for inbound commands.
//
// The session is constructed by Server after accept() returns a
// connected fd, and is run on its own reader thread. Outbound data is
// pushed onto the session by the Publisher from the publisher thread;
// the send side is mutex-guarded because write()/send() to a TCP socket
// is not thread-safe across two concurrent senders.
//
// A small inbound command queue lets the reader thread hand parsed
// commands to the server / subscription manager without contending on a
// shared data structure.
#pragma once

#include "qfeed/protocol.hpp"
#include "qfeed/thread_safe_queue.hpp"
#include "qfeed/types.hpp"

#include <atomic>
#include <cstdint>
#include <memory>
#include <string>
#include <thread>

namespace qfeed {

class ClientSession : public std::enable_shared_from_this<ClientSession> {
public:
    using Ptr = std::shared_ptr<ClientSession>;

    // `cmd_queue` is owned by the caller (typically the Server). The
    // reader thread pushes parsed commands there for the server's
    // command-loop thread to consume. Pass an unbounded queue -- the
    // reader is rate-limited by the client's own typing speed.
    static Ptr create(socket_t socket,
                      std::uint64_t id,
                      const std::string& peer);

    ~ClientSession();

    ClientSession(const ClientSession&) = delete;
    ClientSession& operator=(const ClientSession&) = delete;

    // Start the reader thread. Idempotent.
    void start();

    // Send a fully-formatted line (must end in '\n'). Thread-safe.
    void send(const std::string& line);

    // Ask the reader thread to exit. Safe to call from any thread.
    void close();

    std::uint64_t id() const noexcept { return id_; }
    const std::string& peer() const noexcept { return peer_; }
    bool is_alive() const noexcept { return alive_.load(); }

    // Exposed for the Server's command loop to pop parsed commands off.
    ThreadSafeQueue<Command>& command_queue() { return command_queue_; }

private:
    ClientSession(socket_t socket, std::uint64_t id, std::string peer);

    void reader_loop();
    void cleanup_socket();

    socket_t              socket_;
    std::uint64_t         id_;
    std::string           peer_;
    std::thread           thread_;
    std::atomic<bool>     alive_{false};
    std::atomic<bool>     closing_{false};

    // Inbound command queue, drained by the server's command loop.
    ThreadSafeQueue<Command> command_queue_;

    // Send-side serialization.
    std::mutex             send_mutex_;

    // Per-session buffer for partial-line reads.
    std::string           read_buffer_;
};

}  // namespace qfeed
