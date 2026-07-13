// client_main.cpp -- minimal interactive demo client.
//
// Usage:
//   qfeed_client [host] [port]
//
// Reads lines from stdin and writes them to the server. Lines received
// from the server are printed to stdout. Press Ctrl+D / Ctrl+C to quit.
#include "qfeed/logger.hpp"
#include "qfeed/protocol.hpp"
#include "qfeed/types.hpp"

#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <iostream>
#include <string>
#include <thread>

#ifdef _WIN32
    #include <winsock2.h>
    #include <ws2tcpip.h>
#else
    #include <arpa/inet.h>
    #include <netinet/in.h>
    #include <sys/socket.h>
    #include <unistd.h>
#endif

namespace {

struct WsaGuard {
    WsaGuard() {
#ifdef _WIN32
        WSADATA d;
        if (::WSAStartup(MAKEWORD(2, 2), &d) != 0) {
            std::fprintf(stderr, "WSAStartup failed\n");
            std::exit(1);
        }
#endif
    }
    ~WsaGuard() {
#ifdef _WIN32
        ::WSACleanup();
#endif
    }
};

int connect_to(const std::string& host, std::uint16_t port) {
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) {
        std::perror("socket");
        return -1;
    }
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port   = htons(port);
    if (::inet_pton(AF_INET, host.c_str(), &addr.sin_addr) != 1) {
        std::cerr << "invalid host: " << host << "\n";
#ifdef _WIN32
        ::closesocket(fd);
#else
        ::close(fd);
#endif
        return -1;
    }
    if (::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        std::perror("connect");
#ifdef _WIN32
        ::closesocket(fd);
#else
        ::close(fd);
#endif
        return -1;
    }
    return fd;
}

}  // namespace

int main(int argc, char** argv) {
    WsaGuard wsa;

    std::string host = "127.0.0.1";
    std::uint16_t port = 9000;
    if (argc >= 2) host = argv[1];
    if (argc >= 3) port = static_cast<std::uint16_t>(std::stoi(argv[2]));

    int fd = connect_to(host, port);
    if (fd < 0) return 1;

    std::cerr << "connected to " << host << ':' << port << "\n";

    // Reader thread: print everything the server sends to stdout.
    std::atomic<bool> done{false};
    std::thread reader([fd, &done] {
        std::string buf;
        char chunk[1024];
        while (!done.load()) {
#ifdef _WIN32
            int n = ::recv(fd, chunk, sizeof(chunk), 0);
#else
            ssize_t n = ::recv(fd, chunk, sizeof(chunk), 0);
#endif
            if (n <= 0) break;
            buf.append(chunk, static_cast<std::size_t>(n));
            auto nl = buf.find('\n');
            while (nl != std::string::npos) {
                std::string line = buf.substr(0, nl);
                if (!line.empty() && line.back() == '\r') line.pop_back();
                std::cout << line << '\n';
                buf.erase(0, nl + 1);
                nl = buf.find('\n');
            }
        }
    });

    // Main thread: forward stdin to the socket.
    std::string line;
    while (std::getline(std::cin, line)) {
        if (line.empty()) continue;
        line.push_back('\n');
#ifdef _WIN32
        int n = ::send(fd, line.data(), static_cast<int>(line.size()), 0);
#else
        ssize_t n = ::send(fd, line.data(), line.size(), 0);
#endif
        if (n < 0) break;
        if (line == "QUIT\n") break;
    }

    done.store(true);
#ifdef _WIN32
    ::shutdown(fd, SD_BOTH);
    ::closesocket(fd);
#else
    ::shutdown(fd, SHUT_RDWR);
    ::close(fd);
#endif
    if (reader.joinable()) reader.join();
    return 0;
}
