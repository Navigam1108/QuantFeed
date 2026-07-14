// server.cpp
#include "qfeed/server.hpp"

#include "qfeed/logger.hpp"
#include "qfeed/metrics.hpp"
#include "qfeed/protocol.hpp"

#include <array>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <sstream>
#include <string>
#include <utility>

#ifndef QFEED_WINDOWS
    #include <fcntl.h>
#endif

#ifdef QFEED_WINDOWS
    #include <ws2tcpip.h>
    // sockaddr_in / htons / htonl / ntohs come from winsock2.h, which is
    // already pulled in by types.hpp.
#else
    #include <arpa/inet.h>
    #include <netinet/in.h>
    #include <sys/socket.h>
    #include <unistd.h>
#endif

namespace qfeed {

namespace {

// WinSock lifecycle helpers. On Linux/macOS these are no-ops.
struct WsaScope {
    WsaScope() {
#ifdef QFEED_WINDOWS
        WSADATA data;
        int rc = ::WSAStartup(MAKEWORD(2, 2), &data);
        if (rc != 0) {
            std::fprintf(stderr, "WSAStartup failed: %d\n", rc);
            std::exit(1);
        }
#endif
    }
    ~WsaScope() {
#ifdef QFEED_WINDOWS
        ::WSACleanup();
#endif
    }
};

bool resolve_bind_address(const std::string& host,
                          const std::uint16_t port,
                          sockaddr_in& out) {
    std::memset(&out, 0, sizeof(out));
    out.sin_family = AF_INET;
    out.sin_port   = htons(port);
    if (host.empty() || host == "0.0.0.0") {
        out.sin_addr.s_addr = htonl(INADDR_ANY);
        return true;
    }
#ifdef QFEED_WINDOWS
    return ::inet_pton(AF_INET, host.c_str(), &out.sin_addr) == 1;
#else
    return ::inet_pton(AF_INET, host.c_str(), &out.sin_addr) == 1;
#endif
}

std::string peer_to_string(const sockaddr_in& addr) {
    char ip[INET_ADDRSTRLEN] = {0};
#ifdef QFEED_WINDOWS
    ::InetNtopA(AF_INET, const_cast<in_addr*>(&addr.sin_addr), ip, sizeof(ip));
#else
    ::inet_ntop(AF_INET, &addr.sin_addr, ip, sizeof(ip));
#endif
    std::ostringstream os;
    os << ip << ':' << ntohs(addr.sin_port);
    return os.str();
}

void close_listen_socket(socket_t s) {
#ifdef QFEED_WINDOWS
    if (s != kInvalidSocket) ::closesocket(s);
#else
    if (s >= 0) ::close(s);
#endif
}

// Configure a client socket for high-throughput:
//   - Disable Nagle (TCP_NODELAY) so small updates are sent immediately
//   - Large send buffer (256 KB) to absorb short-term spikes
//   - Non-blocking mode so one slow client never blocks the publisher
void tune_client_socket(socket_t fd) {
    if (fd == kInvalidSocket) return;

#ifdef QFEED_WINDOWS
    // TCP_NODELAY
    int yes = 1;
    ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY,
                 reinterpret_cast<const char*>(&yes), sizeof(yes));

    // Large send buffer
    int sndbuf = 256 * 1024;
    ::setsockopt(fd, SOL_SOCKET, SO_SNDBUF,
                 reinterpret_cast<const char*>(&sndbuf), sizeof(sndbuf));

    // Non-blocking
    unsigned long nonblock = 1;
    ::ioctlsocket(fd, FIONBIO, &nonblock);
#else
    int yes = 1;
    ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &yes, sizeof(yes));

    int sndbuf = 256 * 1024;
    ::setsockopt(fd, SOL_SOCKET, SO_SNDBUF, &sndbuf, sizeof(sndbuf));

    int flags = ::fcntl(fd, F_GETFL, 0);
    if (flags != -1) ::fcntl(fd, F_SETFL, flags | O_NONBLOCK);
#endif
}

}  // namespace

Server::Server(ServerConfig config)
    : config_(std::move(config)),
      listen_socket_(kInvalidSocket),
      simulator_(std::make_unique<MarketSimulator>(update_queue_, [&] {
          MarketSimulator::Config ms_config;
          ms_config.tick_interval = config_.tick_interval;
          ms_config.initial_price = config_.initial_price;
          ms_config.symbols = config_.symbols;
          ms_config.volatilities = config_.volatilities;
          return ms_config;
      }())),
      publisher_(std::make_unique<Publisher>(update_queue_, subs_)) {}

Server::~Server() { stop(); }

bool Server::bind() {
    static WsaScope wsa;  // process-wide Winsock init (no-op on POSIX)

    listen_socket_ = ::socket(AF_INET, SOCK_STREAM, 0);
    if (listen_socket_ == kInvalidSocket) {
        LOG_ERROR("socket() failed");
        return false;
    }

    int yes = 1;
#ifdef QFEED_WINDOWS
    ::setsockopt(listen_socket_, SOL_SOCKET, SO_REUSEADDR,
                 reinterpret_cast<const char*>(&yes), sizeof(yes));
#else
    ::setsockopt(listen_socket_, SOL_SOCKET, SO_REUSEADDR,
                 &yes, sizeof(yes));
#endif

    sockaddr_in addr{};
    if (!resolve_bind_address(config_.bind_address, config_.port, addr)) {
        LOG_ERROR("invalid bind address: " << config_.bind_address);
        close_listen_socket(listen_socket_);
        listen_socket_ = kInvalidSocket;
        return false;
    }

    if (::bind(listen_socket_,
               reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        LOG_ERROR("bind(" << config_.bind_address << ':' << config_.port
                   << ") failed");
        close_listen_socket(listen_socket_);
        listen_socket_ = kInvalidSocket;
        return false;
    }

    if (::listen(listen_socket_, 64) < 0) {
        LOG_ERROR("listen() failed");
        close_listen_socket(listen_socket_);
        listen_socket_ = kInvalidSocket;
        return false;
    }

    LOG_INFO("server bound to " << config_.bind_address << ':'
             << config_.port);
    return true;
}

void Server::start() {
    bool expected = false;
    if (!running_.compare_exchange_strong(expected, true)) return;

    simulator_->start();
    publisher_->start();
    command_thread_ = std::thread([this] { command_loop(); });
    if (config_.background_accept) {
        accept_thread_ = std::thread([this] { accept_loop(); });
    }
    LOG_INFO("server started (" << config_.server_name << ' '
             << config_.version << ')');
}

void Server::stop() {
    if (!running_.exchange(false)) return;

    // Closing the listening socket unblocks accept() with an error.
    if (listen_socket_ != kInvalidSocket) {
        close_listen_socket(listen_socket_);
        listen_socket_ = kInvalidSocket;
    }

    if (accept_thread_.joinable())  accept_thread_.join();
    if (command_thread_.joinable()) command_thread_.join();
    publisher_->stop();
    simulator_->stop();

    // Drop every active session. Take a snapshot under the lock so we
    // can call close() outside it (close() may block briefly on socket
    // teardown).
    std::vector<ClientSession::Ptr> snapshot;
    {
        std::lock_guard<std::mutex> lock(sessions_mutex_);
        snapshot.reserve(sessions_.size());
        for (auto& kv : sessions_) snapshot.push_back(kv.second);
        sessions_.clear();
    }
    for (auto& s : snapshot) s->close();

    LOG_INFO("server stopped");
}

void Server::run_until_stopped() {
    // Used when the caller wants the main thread to do the accept.
    if (config_.background_accept) return;
    accept_loop();
}

void Server::run_foreground() {
    start();
    if (config_.background_accept) {
        // Block until stop() flips running_ to false.
        while (running_.load(std::memory_order_relaxed)) {
            std::this_thread::sleep_for(std::chrono::milliseconds{100});
        }
    } else {
        run_until_stopped();
    }
    stop();
}

std::size_t Server::client_count() const {
    std::lock_guard<std::mutex> lock(sessions_mutex_);
    return sessions_.size();
}

void Server::register_session(ClientSession::Ptr session) {
    {
        std::lock_guard<std::mutex> lock(sessions_mutex_);
        sessions_.emplace(session->id(), session);
    }
    publisher_->register_session(session);
    global_metrics().increment_clients_connected();
}

void Server::drop_session(std::uint64_t id) {
    ClientSession::Ptr session;
    {
        std::lock_guard<std::mutex> lock(sessions_mutex_);
        auto it = sessions_.find(id);
        if (it == sessions_.end()) return;
        session = it->second;
        sessions_.erase(it);
    }
    publisher_->unregister_session(id);
    subs_.remove_client(id);
    if (session) session->close();
    global_metrics().increment_clients_disconnected();
}

void Server::accept_loop() {
    LOG_INFO("accept loop running");
    while (running_.load(std::memory_order_relaxed)) {
        sockaddr_in peer{};
#ifdef QFEED_WINDOWS
        int         len = sizeof(peer);
        socket_t    fd  = ::accept(listen_socket_,
                                   reinterpret_cast<sockaddr*>(&peer), &len);
#else
        socklen_t   len = sizeof(peer);
        socket_t    fd  = ::accept(listen_socket_,
                                   reinterpret_cast<sockaddr*>(&peer), &len);
#endif
        if (!running_.load()) break;
        if (fd == kInvalidSocket) {
#ifdef QFEED_WINDOWS
            int e = ::WSAGetLastError();
            if (e == WSAEINTR || e == WSAEINVAL || e == WSAENOTSOCK) break;
            LOG_WARN("accept() failed: " << e);
            continue;
#else
            if (errno == EINTR) continue;
            if (errno == EINVAL || errno == EBADF) break;
            LOG_WARN("accept() failed: " << errno);
            continue;
#endif
        }

        // Tune socket for low-latency, high-throughput delivery
        tune_client_socket(fd);

        std::uint64_t id = next_client_id_.fetch_add(1);
        std::string   peer_str = peer_to_string(peer);
        auto          session = ClientSession::create(fd, id, peer_str);

        register_session(session);
        session->start();

        // Greet. WELCOME is sent immediately, before any client command
        // is read, so the client knows the server is alive.
        session->send(make_welcome(config_.server_name, config_.version));
    }
    LOG_INFO("accept loop exiting");
}

void Server::command_loop() {
    // The command loop polls every session's inbound queue. Polling is
    // cheap here because the queues block on pop and we round-robin
    // quickly. A single condition variable across all sessions would be
    // more efficient; this is the simple, correct version.
    std::vector<ClientSession::Ptr> snapshot;
    while (running_.load(std::memory_order_relaxed)) {
        {
            std::lock_guard<std::mutex> lock(sessions_mutex_);
            snapshot.clear();
            snapshot.reserve(sessions_.size());
            for (auto& kv : sessions_) snapshot.push_back(kv.second);
        }
        for (auto& session : snapshot) {
            auto opt = session->command_queue().try_pop();
            while (opt) {
                handle_command(*session, *opt);
                opt = session->command_queue().try_pop();
            }
            // Reader thread sets alive_=false on disconnect or socket
            // error. Reap the session here.
            if (!session->is_alive()) {
                drop_session(session->id());
            }
        }
        // Avoid pegging a core when there are no clients.
        if (snapshot.empty()) {
            std::this_thread::sleep_for(std::chrono::milliseconds{5});
        } else {
            std::this_thread::sleep_for(std::chrono::milliseconds{1});
        }
    }
    LOG_INFO("command loop exiting");
}

void Server::handle_command(ClientSession& session, const Command& cmd) {
    switch (cmd.kind) {
        case CommandKind::Connect: {
            session.send(make_ack("connected"));
            std::string all;
            for (const char* s : default_symbols()) {
                if (!all.empty()) all.push_back(',');
                all.append(s);
            }
            session.send(make_symbols(all));
            break;
        }
        case CommandKind::Subscribe: {
            if (cmd.argument.empty()) {
                session.send(make_error("SUBSCRIBE requires a symbol"));
                break;
            }
            bool added = subs_.subscribe(session.id(), cmd.argument);
            if (added) {
                session.send(make_ack("subscribed to " + cmd.argument));
                LOG_INFO("client " << session.id()
                         << " subscribed to " << cmd.argument);
            } else {
                session.send(make_ack("already subscribed to "
                                      + cmd.argument));
            }
            break;
        }
        case CommandKind::Unsubscribe: {
            if (cmd.argument.empty()) {
                session.send(make_error("UNSUBSCRIBE requires a symbol"));
                break;
            }
            bool removed = subs_.unsubscribe(session.id(), cmd.argument);
            if (removed) {
                session.send(make_ack("unsubscribed from " + cmd.argument));
                LOG_INFO("client " << session.id()
                         << " unsubscribed from " << cmd.argument);
            } else {
                session.send(make_error("not subscribed to "
                                        + cmd.argument));
            }
            break;
        }
        case CommandKind::List: {
            auto syms = subs_.subscriptions_of(session.id());
            std::string all;
            for (const auto& s : syms) {
                if (!all.empty()) all.push_back(',');
                all.append(s);
            }
            if (all.empty()) all = "(none)";
            session.send(make_symbols(all));
            break;
        }
        case CommandKind::Ping: {
            session.send(make_pong());
            break;
        }
        case CommandKind::Metrics: {
            session.send(make_metrics(global_metrics().to_json()));
            break;
        }
        case CommandKind::Quit: {
            session.send(make_ack("bye"));
            drop_session(session.id());
            break;
        }
        case CommandKind::Unknown: {
            session.send(make_error("unknown command: " + cmd.raw));
            break;
        }
    }
}

}  // namespace qfeed
