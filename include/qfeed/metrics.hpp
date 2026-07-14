// metrics.hpp
// High-performance thread-safe metrics collection for QuantFeed.
//
// Optimizations:
//   - Cache-line padded atomic groups to eliminate false sharing
//   - Batch update methods (add_broadcast, add_message) reduce atomic ops on hot paths
//   - Lock-free SPSC ring buffer for RTT samples (no heap allocation on hot path)
//   - Cached JSON serialization with TTL (avoids recomputing on frequent METRICS polls)
//   - Throughput calculation wired into output methods
//   - ostringstream replaced with manual string formatting for speed
#pragma once

#include "qfeed/types.hpp"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <string>
#include <vector>

namespace qfeed {

namespace detail {

constexpr std::size_t kCacheLine = 64;

// Fixed-size RTT ring buffer entry (no heap allocation per sample)
struct RttEntry {
    std::chrono::steady_clock::time_point send_time;
    std::chrono::steady_clock::time_point recv_time;
    char symbol[8];  // fixed-size, zero-terminated
};

constexpr std::size_t kMaxRttSamples = 1024;

// Compile-time integer-to-string for printf-free formatting lookup
template <std::size_t N>
constexpr auto make_pow10() {
    std::array<std::uint64_t, N> a{};
    a[0] = 1;
    for (std::size_t i = 1; i < N; ++i) a[i] = a[i-1] * 10;
    return a;
}

constexpr auto kPow10 = make_pow10<20>();

}  // namespace detail

class Metrics {
public:
    // Counter snapshot (monotonically increasing)
    struct Counters {
        std::uint64_t clients_connected{0};
        std::uint64_t clients_disconnected{0};
        std::uint64_t updates_broadcast{0};
        std::uint64_t bytes_sent{0};
        std::uint64_t bytes_received{0};
        std::uint64_t messages_received{0};
        std::uint64_t commands_parsed{0};
        std::uint64_t parse_errors{0};
        std::uint64_t send_errors{0};
    };

    // Gauge snapshot (current values)
    struct Gauges {
        std::uint64_t active_clients{0};
        std::uint64_t subscribed_symbols{0};
        double        msgs_per_sec{0.0};
    };

    // RTT samples
    struct RttSample {
        std::chrono::steady_clock::time_point send_time;
        std::chrono::steady_clock::time_point recv_time;
        std::string symbol;
    };

    // RTT statistics
    struct RttStats {
        double min_ms{0};
        double max_ms{0};
        double avg_ms{0};
        double p50_ms{0};
        double p95_ms{0};
        double p99_ms{0};
        std::size_t count{0};
    };

    Metrics()
        : last_throughput_update_(std::chrono::steady_clock::now())
        , json_cached_at_(std::chrono::steady_clock::time_point::min())
    {}

    Metrics(const Metrics&) = delete;
    Metrics& operator=(const Metrics&) = delete;

    // ---- Individual counter increment methods (preserved API) ----
    void increment_clients_connected() { server_.clients_connected.fetch_add(1, std::memory_order_relaxed); }
    void increment_clients_disconnected() { server_.clients_disconnected.fetch_add(1, std::memory_order_relaxed); }
    void increment_updates_broadcast() { pub_.updates_broadcast.fetch_add(1, std::memory_order_relaxed); }
    void add_bytes_sent(std::uint64_t n) { pub_.bytes_sent.fetch_add(n, std::memory_order_relaxed); }
    void add_bytes_received(std::uint64_t n) { reader_.bytes_received.fetch_add(n, std::memory_order_relaxed); }
    void increment_messages_received() { reader_.messages_received.fetch_add(1, std::memory_order_relaxed); }
    void increment_commands_parsed() { reader_.commands_parsed.fetch_add(1, std::memory_order_relaxed); }
    void increment_parse_errors() { reader_.parse_errors.fetch_add(1, std::memory_order_relaxed); }
    void increment_send_errors() { reader_.send_errors.fetch_add(1, std::memory_order_relaxed); }

    // ---- Batch updates for hot paths (fewer function calls, same thread writes same cache line) ----
    void add_broadcast(std::uint64_t bytes) {
        pub_.updates_broadcast.fetch_add(1, std::memory_order_relaxed);
        pub_.bytes_sent.fetch_add(bytes, std::memory_order_relaxed);
    }

    void add_message(bool parsed_ok) {
        reader_.messages_received.fetch_add(1, std::memory_order_relaxed);
        if (parsed_ok)
            reader_.commands_parsed.fetch_add(1, std::memory_order_relaxed);
        else
            reader_.parse_errors.fetch_add(1, std::memory_order_relaxed);
    }

    // ---- Gauges ----
    void set_active_clients(std::uint64_t n) { server_.active_clients.store(n, std::memory_order_relaxed); }
    void set_subscribed_symbols(std::uint64_t n) { server_.subscribed_symbols.store(n, std::memory_order_relaxed); }

    // ---- RTT recording (lock-free SPSC ring buffer) ----
    void record_rtt(std::chrono::steady_clock::time_point send_time,
                    std::chrono::steady_clock::time_point recv_time,
                    const std::string& symbol) {
        auto head = rtt_head_.load(std::memory_order_relaxed);
        auto tail = rtt_tail_.load(std::memory_order_acquire);
        if (head - tail >= detail::kMaxRttSamples) return; // buffer full, drop
        auto idx = head & (detail::kMaxRttSamples - 1);
        auto& entry = rtt_buffer_[idx];
        entry.send_time = send_time;
        entry.recv_time = recv_time;
        std::size_t n = std::min(symbol.size(), sizeof(entry.symbol) - 1);
        std::memcpy(entry.symbol, symbol.data(), n);
        entry.symbol[n] = '\0';
        rtt_head_.store(head + 1, std::memory_order_release);
    }

    // ---- Snapshot accessors ----
    Counters get_counters() const {
        return {
            server_.clients_connected.load(std::memory_order_relaxed),
            server_.clients_disconnected.load(std::memory_order_relaxed),
            pub_.updates_broadcast.load(std::memory_order_relaxed),
            pub_.bytes_sent.load(std::memory_order_relaxed),
            reader_.bytes_received.load(std::memory_order_relaxed),
            reader_.messages_received.load(std::memory_order_relaxed),
            reader_.commands_parsed.load(std::memory_order_relaxed),
            reader_.parse_errors.load(std::memory_order_relaxed),
            reader_.send_errors.load(std::memory_order_relaxed)
        };
    }

    Gauges get_gauges() const {
        return {
            server_.active_clients.load(std::memory_order_relaxed),
            server_.subscribed_symbols.load(std::memory_order_relaxed),
            server_.msgs_per_sec.load(std::memory_order_relaxed)
        };
    }

    // Compute messages per second over last window
    void update_throughput() {
        auto now = std::chrono::steady_clock::now();
        auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
            now - last_throughput_update_).count();
        if (elapsed >= 1000) {
            auto msgs = reader_.messages_received.load(std::memory_order_relaxed);
            auto prev = last_message_count_.load(std::memory_order_relaxed);
            auto diff = msgs - prev;
            auto rate = diff * 1000.0 / elapsed;
            server_.msgs_per_sec.store(rate, std::memory_order_relaxed);
            last_message_count_.store(msgs, std::memory_order_relaxed);
            last_throughput_update_ = now;
        }
    }

    // RTT statistics
    RttStats get_rtt_stats() const {
        auto head = rtt_head_.load(std::memory_order_acquire);
        auto tail = rtt_tail_.load(std::memory_order_relaxed);
        RttStats stats;
        if (tail == head) return stats;

        std::vector<double> latencies;
        latencies.reserve(static_cast<std::size_t>(head - tail));
        for (auto i = tail; i < head; ++i) {
            auto& entry = rtt_buffer_[i & (detail::kMaxRttSamples - 1)];
            auto dur = std::chrono::duration_cast<std::chrono::microseconds>(
                entry.recv_time - entry.send_time);
            latencies.push_back(dur.count() / 1000.0);
        }

        std::sort(latencies.begin(), latencies.end());
        stats.count = latencies.size();
        stats.min_ms = latencies.front();
        stats.max_ms = latencies.back();
        double sum = 0;
        for (auto v : latencies) sum += v;
        stats.avg_ms = sum / latencies.size();
        stats.p50_ms = latencies[latencies.size() * 50 / 100];
        stats.p95_ms = latencies[latencies.size() * 95 / 100];
        stats.p99_ms = latencies[latencies.size() * 99 / 100];

        rtt_tail_.store(head, std::memory_order_release);
        return stats;
    }

    // ---- Output formatting (with JSON caching) ----
    std::string to_string() {
        update_throughput();
        auto c = get_counters();
        auto g = get_gauges();
        auto r = get_rtt_stats();

        std::string s;
        s.reserve(384);
        s += "=== QuantFeed Metrics ===\n"
             "Clients:       connected="; append_uint64(s, c.clients_connected);
        s += " disconnected="; append_uint64(s, c.clients_disconnected);
        s += " active="; append_uint64(s, g.active_clients); s += '\n';
        s += "Updates:       broadcast="; append_uint64(s, c.updates_broadcast); s += '\n';
        s += "Bytes:         sent="; append_uint64(s, c.bytes_sent);
        s += " received="; append_uint64(s, c.bytes_received); s += '\n';
        s += "Messages:      received="; append_uint64(s, c.messages_received);
        s += " parsed="; append_uint64(s, c.commands_parsed);
        s += " parse_errors="; append_uint64(s, c.parse_errors); s += '\n';
        s += "Throughput:    "; append_double(s, g.msgs_per_sec); s += " msg/s\n";
        s += "RTT (ms):      min="; append_double(s, r.min_ms);
        s += " avg="; append_double(s, r.avg_ms);
        s += " p50="; append_double(s, r.p50_ms);
        s += " p95="; append_double(s, r.p95_ms);
        s += " p99="; append_double(s, r.p99_ms);
        s += " samples="; append_uint64(s, r.count); s += '\n';
        s += "Subscribed:    symbols="; append_uint64(s, g.subscribed_symbols);
        return s;
    }

    std::string to_json() {
        update_throughput();
        auto now = std::chrono::steady_clock::now();
        if (now - json_cached_at_ < std::chrono::milliseconds{200} && !cached_json_.empty()) {
            return cached_json_;
        }
        cached_json_ = build_json();
        json_cached_at_ = now;
        return cached_json_;
    }

private:
    // Cache-line padded counter groups to prevent false sharing.
    // Threads that write the same group are the same thread, or different
    // threads that never contend on the same cache line.
    struct alignas(detail::kCacheLine) PublisherGroup {
        std::atomic<std::uint64_t> updates_broadcast{0};
        std::atomic<std::uint64_t> bytes_sent{0};
    };
    PublisherGroup pub_;

    struct alignas(detail::kCacheLine) ReaderGroup {
        std::atomic<std::uint64_t> bytes_received{0};
        std::atomic<std::uint64_t> messages_received{0};
        std::atomic<std::uint64_t> commands_parsed{0};
        std::atomic<std::uint64_t> parse_errors{0};
        std::atomic<std::uint64_t> send_errors{0};
    };
    ReaderGroup reader_;

    struct alignas(detail::kCacheLine) ServerGroup {
        std::atomic<std::uint64_t> clients_connected{0};
        std::atomic<std::uint64_t> clients_disconnected{0};
        std::atomic<std::uint64_t> active_clients{0};
        std::atomic<std::uint64_t> subscribed_symbols{0};
        std::atomic<double> msgs_per_sec{0.0};
    };
    ServerGroup server_;

    // Lock-free SPSC RTT ring buffer (power-of-2 size for cheap modulo)
    alignas(detail::kCacheLine) std::atomic<std::uint64_t> rtt_head_{0};
    alignas(detail::kCacheLine) mutable std::atomic<std::uint64_t> rtt_tail_{0};
    detail::RttEntry rtt_buffer_[detail::kMaxRttSamples];

    // Throughput tracking
    std::atomic<std::uint64_t> last_message_count_{0};
    std::chrono::steady_clock::time_point last_throughput_update_;

    // Cached JSON output
    mutable std::string cached_json_;
    mutable std::chrono::steady_clock::time_point json_cached_at_;

    // ---- Fast formatting helpers (avoid ostringstream overhead) ----
    static void append_uint64(std::string& s, std::uint64_t v) {
        if (v == 0) { s += '0'; return; }
        char buf[20];
        char* p = buf + 20;
        while (v > 0) {
            *--p = static_cast<char>('0' + (v % 10));
            v /= 10;
        }
        s.append(p, static_cast<std::size_t>(buf + 20 - p));
    }

    static void append_double(std::string& s, double v) {
        if (std::isnan(v)) { s += "0.0"; return; }
        if (v < 0) { s += '-'; v = -v; }
        // Round to 3 decimal places
        v += 0.0005;
        auto int_part = static_cast<std::uint64_t>(v);
        append_uint64(s, int_part);
        auto frac = static_cast<std::uint64_t>((v - static_cast<double>(int_part)) * 1000.0);
        if (frac > 0) {
            s += '.';
            if (frac < 10) s += "00";
            else if (frac < 100) s += '0';
            append_uint64(s, frac);
            // Trim trailing zeros
            if (s.size() >= 2 && s.back() == '0') {
                s.pop_back();
                if (s.back() == '0') s.pop_back();
            }
        }
    }

    std::string build_json() const {
        auto c = get_counters();
        auto g = get_gauges();
        auto r = get_rtt_stats();

        std::string s;
        s.reserve(384);
        s += "{\"clients\":{\"connected\":";
        append_uint64(s, c.clients_connected);
        s += ",\"disconnected\":";
        append_uint64(s, c.clients_disconnected);
        s += ",\"active\":";
        append_uint64(s, g.active_clients);
        s += "},\"updates_broadcast\":";
        append_uint64(s, c.updates_broadcast);
        s += ",\"bytes\":{\"sent\":";
        append_uint64(s, c.bytes_sent);
        s += ",\"received\":";
        append_uint64(s, c.bytes_received);
        s += "},\"messages\":{\"received\":";
        append_uint64(s, c.messages_received);
        s += ",\"parsed\":";
        append_uint64(s, c.commands_parsed);
        s += ",\"parse_errors\":";
        append_uint64(s, c.parse_errors);
        s += "},\"throughput_msg_per_sec\":";
        append_double(s, g.msgs_per_sec);
        s += ",\"rtt_ms\":{\"min\":";
        append_double(s, r.min_ms);
        s += ",\"avg\":";
        append_double(s, r.avg_ms);
        s += ",\"p50\":";
        append_double(s, r.p50_ms);
        s += ",\"p95\":";
        append_double(s, r.p95_ms);
        s += ",\"p99\":";
        append_double(s, r.p99_ms);
        s += ",\"samples\":";
        append_uint64(s, r.count);
        s += "},\"subscribed_symbols\":";
        append_uint64(s, g.subscribed_symbols);
        s += '}';
        return s;
    }
};

// Global metrics instance
inline Metrics& global_metrics() {
    static Metrics instance;
    return instance;
}

}  // namespace qfeed
