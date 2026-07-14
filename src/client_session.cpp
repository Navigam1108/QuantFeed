// client_session.cpp
#include "qfeed/client_session.hpp"

#include "qfeed/logger.hpp"
#include "qfeed/metrics.hpp"

#include <cerrno>
#include <cstring>

namespace qfeed {

namespace {

// Portable close: Winsock uses closesocket(), POSIX uses ::close().
void close_socket(socket_t s) {
#ifdef QFEED_WINDOWS
    if (s != kInvalidSocket) ::closesocket(s);
#else
    if (s >= 0) ::close(s);
#endif
}

int last_error() {
#ifdef QFEED_WINDOWS
    return ::WSAGetLastError();
#else
    return errno;
#endif
}

}  // namespace

ClientSession::Ptr ClientSession::create(socket_t socket,
                                         std::uint64_t id,
                                         const std::string& peer) {
    return Ptr(new ClientSession(socket, id, peer));
}

ClientSession::ClientSession(socket_t socket,
                             std::uint64_t id,
                             std::string peer)
    : socket_(socket), id_(id), peer_(std::move(peer)) {}

ClientSession::~ClientSession() {
    close();
    if (thread_.joinable()) thread_.join();
    cleanup_socket();
}

void ClientSession::start() {
    bool expected = false;
    if (!alive_.compare_exchange_strong(expected, true)) return;
    thread_ = std::thread([self = shared_from_this()] { self->reader_loop(); });
}

void ClientSession::close() {
    closing_.store(true);
    command_queue_.close();   // wake any waiters on the inbound side
    // Hold the send lock while we tear the socket down so an in-flight
    // send() either sees the closed fd or finishes cleanly.
    {
        std::lock_guard<std::mutex> lock(send_mutex_);
        if (socket_ != kInvalidSocket) {
            // Half-close to unblock the reader's recv() with a
            // well-defined error rather than a raw close() race.
#ifdef QFEED_WINDOWS
            ::shutdown(socket_, SD_BOTH);
#else
            ::shutdown(socket_, SHUT_RDWR);
#endif
        }
    }
    cleanup_socket();
}

void ClientSession::cleanup_socket() {
    if (socket_ != kInvalidSocket) {
        close_socket(socket_);
        socket_ = kInvalidSocket;
    }
}

void ClientSession::send(const std::string& line) {
    if (line.empty()) return;
    if (closing_.load() || socket_ == kInvalidSocket) return;

    std::lock_guard<std::mutex> lock(send_mutex_);
    if (closing_.load() || socket_ == kInvalidSocket) return;

    const char* data = line.data();
    std::size_t remaining = line.size();
    while (remaining > 0) {
#ifdef QFEED_WINDOWS
        int n = ::send(socket_, data,
                       static_cast<int>(remaining), 0);
#else
        ssize_t n = ::send(socket_, data, remaining, 0);
#endif
        if (n < 0) {
            int e = last_error();
#ifdef QFEED_WINDOWS
            if (e == WSAEINTR || e == WSAEWOULDBLOCK) continue;
#else
            if (e == EINTR) continue;
            if (e == EAGAIN || e == EWOULDBLOCK) continue;
#endif
            LOG_WARN("send to client " << id_ << " failed: " << e);
            global_metrics().increment_send_errors();
            close();
            return;
        }
        if (n == 0) {
            close();
            return;
        }
        data      += n;
        remaining -= static_cast<std::size_t>(n);
    }
}

void ClientSession::reader_loop() {
    LOG_INFO("client " << id_ << " connected from " << peer_);

    constexpr std::size_t kBufSize = 1024;
    char buf[kBufSize];

    while (!closing_.load()) {
#ifdef QFEED_WINDOWS
        int n = ::recv(socket_, buf, static_cast<int>(kBufSize), 0);
#else
        ssize_t n = ::recv(socket_, buf, kBufSize, 0);
#endif
        if (n == 0) {
            // Peer closed the connection.
            break;
        }
        if (n < 0) {
            int e = last_error();
#ifdef QFEED_WINDOWS
            if (e == WSAEINTR) continue;
#else
            if (e == EINTR) continue;
#endif
            LOG_WARN("recv from client " << id_ << " failed: " << e);
            break;
        }

        read_buffer_.append(buf, static_cast<std::size_t>(n));
        global_metrics().add_bytes_received(static_cast<std::size_t>(n));

        // Drain complete lines from the buffer. We tolerate \r\n and
        // bare \n terminators.
        std::size_t start = 0;
        while (true) {
            auto nl = read_buffer_.find('\n', start);
            if (nl == std::string::npos) break;
            std::string line = read_buffer_.substr(start, nl - start);
            read_buffer_.erase(0, nl + 1);
            start = 0;
            if (!line.empty() && line.back() == '\r') line.pop_back();
            if (line.empty()) continue;
            Command cmd = parse_command(line);
            if (cmd.kind != CommandKind::Unknown) {
                global_metrics().increment_commands_parsed();
            } else {
                global_metrics().increment_parse_errors();
            }
            global_metrics().increment_messages_received();
            command_queue_.push(std::move(cmd));
        }
    }

    alive_.store(false);
    LOG_INFO("client " << id_ << " disconnected");
    closing_.store(true);
    command_queue_.close();
}

}  // namespace qfeed
