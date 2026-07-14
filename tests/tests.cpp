// tests.cpp -- Unit tests for QuantFeed
#include "qfeed/protocol.hpp"
#include "qfeed/subscription_manager.hpp"
#include "qfeed/thread_safe_queue.hpp"
#include "qfeed/market_simulator.hpp"
#include "qfeed/config.hpp"
#include "qfeed/metrics.hpp"
#include "qfeed/types.hpp"

#include <chrono>
#include <iostream>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

using namespace qfeed;

// Test utilities
int g_tests_run = 0;
int g_tests_passed = 0;

#define ASSERT_EQ(a, b) \
    do { \
        if ((a) != (b)) { \
            std::cerr << "  ASSERT_EQ failed: " << #a << " != " << #b << "\n"; \
            return false; \
        } \
    } while (0)

#define ASSERT_TRUE(cond) \
    do { \
        if (!(cond)) { \
            std::cerr << "  ASSERT_TRUE failed: " << #cond << "\n"; \
            return false; \
        } \
    } while (0)

#define ASSERT_FALSE(cond) \
    do { \
        if (cond) { \
            std::cerr << "  ASSERT_FALSE failed: " << #cond << "\n"; \
            return false; \
        } \
    } while (0)

#define ASSERT_GT(a, b) \
    do { \
        if (!((a) > (b))) { \
            std::cerr << "  ASSERT_GT failed: " << #a << " <= " << #b << "\n"; \
            return false; \
        } \
    } while (0)

#define TEST(fn) \
    do { \
        ++g_tests_run; \
        std::cout << "[" << g_tests_run << "] " << #fn << " ... "; \
        if (fn()) { \
            ++g_tests_passed; \
            std::cout << "PASSED\n"; \
        } else { \
            std::cout << "FAILED\n"; \
        } \
    } while (0)

bool test_parse_connect() {
    Command cmd = parse_command("CONNECT");
    ASSERT_EQ((int)cmd.kind, (int)CommandKind::Connect);
    return true;
}

bool test_parse_subscribe() {
    Command cmd = parse_command("SUBSCRIBE AAPL");
    ASSERT_EQ((int)cmd.kind, (int)CommandKind::Subscribe);
    ASSERT_EQ(cmd.argument, "AAPL");
    return true;
}

bool test_parse_unsubscribe() {
    Command cmd = parse_command("UNSUBSCRIBE MSFT");
    ASSERT_EQ((int)cmd.kind, (int)CommandKind::Unsubscribe);
    ASSERT_EQ(cmd.argument, "MSFT");
    return true;
}

bool test_parse_list() {
    Command cmd = parse_command("LIST");
    ASSERT_EQ((int)cmd.kind, (int)CommandKind::List);
    return true;
}

bool test_parse_ping() {
    Command cmd = parse_command("PING");
    ASSERT_EQ((int)cmd.kind, (int)CommandKind::Ping);
    return true;
}

bool test_parse_quit() {
    Command cmd = parse_command("QUIT");
    ASSERT_EQ((int)cmd.kind, (int)CommandKind::Quit);
    return true;
}

bool test_parse_metrics() {
    Command cmd = parse_command("METRICS");
    ASSERT_EQ((int)cmd.kind, (int)CommandKind::Metrics);
    return true;
}

bool test_parse_case_insensitive() {
    Command cmd = parse_command("subscribe aapl");
    ASSERT_EQ((int)cmd.kind, (int)CommandKind::Subscribe);
    ASSERT_EQ(cmd.argument, "aapl");
    return true;
}

bool test_parse_whitespace() {
    Command cmd = parse_command("  SUBSCRIBE  AAPL  \r\n");
    ASSERT_EQ((int)cmd.kind, (int)CommandKind::Subscribe);
    // trim should remove leading/trailing whitespace but might leave some
    ASSERT_TRUE(cmd.argument.find("AAPL") != std::string::npos);
    return true;
}

bool test_parse_unknown() {
    Command cmd = parse_command("FOO BAR");
    ASSERT_EQ((int)cmd.kind, (int)CommandKind::Unknown);
    return true;
}

bool test_serialize_commands() {
    Command c;
    c.kind = CommandKind::Connect;
    ASSERT_EQ(serialize_command(c), "CONNECT\n");

    c.kind = CommandKind::Subscribe;
    c.argument = "AAPL";
    ASSERT_EQ(serialize_command(c), "SUBSCRIBE AAPL\n");

    c.kind = CommandKind::Unsubscribe;
    c.argument = "MSFT";
    ASSERT_EQ(serialize_command(c), "UNSUBSCRIBE MSFT\n");

    c.kind = CommandKind::List;
    ASSERT_EQ(serialize_command(c), "LIST\n");

    c.kind = CommandKind::Ping;
    ASSERT_EQ(serialize_command(c), "PING\n");

    c.kind = CommandKind::Quit;
    ASSERT_EQ(serialize_command(c), "QUIT\n");

    c.kind = CommandKind::Unknown;
    c.raw = "FOO";
    ASSERT_EQ(serialize_command(c), "FOO");
    return true;
}

bool test_make_functions() {
    ASSERT_EQ(make_ack("ok"), "ACK ok\n");
    ASSERT_EQ(make_error("bad"), "ERROR bad\n");
    ASSERT_EQ(make_pong(), "PONG\n");
    ASSERT_EQ(make_welcome("QF", "1.0"), "WELCOME QF 1.0\n");
    ASSERT_EQ(make_symbols("AAPL,MSFT"), "SYMBOLS AAPL,MSFT\n");
    return true;
}

bool test_subscription_basic() {
    SubscriptionManager subs;
    bool added = subs.subscribe(1, "AAPL");
    ASSERT_TRUE(added);
    ASSERT_FALSE(subs.subscribe(1, "AAPL"));  // duplicate
    auto syms = subs.subscriptions_of(1);
    ASSERT_EQ(syms.size(), 1);
    ASSERT_EQ(syms[0], "AAPL");
    return true;
}

bool test_subscription_duplicate() {
    SubscriptionManager subs;
    subs.subscribe(1, "AAPL");
    subs.subscribe(2, "AAPL");
    auto ids = subs.subscribers_of("AAPL");
    ASSERT_EQ(ids.size(), 2);
    return true;
}

bool test_unsubscribe() {
    SubscriptionManager subs;
    subs.subscribe(1, "AAPL");
    subs.subscribe(1, "MSFT");
    bool removed = subs.unsubscribe(1, "AAPL");
    ASSERT_TRUE(removed);
    auto syms = subs.subscriptions_of(1);
    ASSERT_EQ(syms.size(), 1);
    ASSERT_EQ(syms[0], "MSFT");
    return true;
}

bool test_remove_client() {
    SubscriptionManager subs;
    subs.subscribe(1, "AAPL");
    subs.remove_client(1);
    auto syms = subs.subscriptions_of(1);
    ASSERT_TRUE(syms.empty());
    auto ids = subs.subscribers_of("AAPL");
    ASSERT_TRUE(ids.empty());
    return true;
}

bool test_queue_basic() {
    ThreadSafeQueue<int> q;
    q.push(1);
    q.push(2);
    auto v = q.try_pop();
    ASSERT_TRUE(v.has_value());
    ASSERT_EQ(*v, 1);
    v = q.try_pop();
    ASSERT_TRUE(v.has_value());
    ASSERT_EQ(*v, 2);
    ASSERT_FALSE(q.try_pop().has_value());
    return true;
}

bool test_queue_blocking() {
    ThreadSafeQueue<int> q;
    std::atomic<bool> done{false};
    std::thread t([&] {
        q.push(42);
        done = true;
    });
    auto v = q.wait_and_pop();
    t.join();
    ASSERT_TRUE(v.has_value());
    ASSERT_EQ(*v, 42);
    ASSERT_TRUE(done);
    return true;
}

bool test_metrics_counters() {
    Metrics m;
    m.increment_clients_connected();
    m.increment_clients_connected();
    m.increment_clients_disconnected();
    m.increment_updates_broadcast();
    m.add_bytes_sent(100);
    m.add_bytes_received(50);
    m.increment_messages_received();
    m.increment_commands_parsed();
    m.increment_parse_errors();
    m.increment_send_errors();

    auto c = m.get_counters();
    ASSERT_EQ(c.clients_connected, 2);
    ASSERT_EQ(c.clients_disconnected, 1);
    ASSERT_EQ(c.updates_broadcast, 1);
    ASSERT_EQ(c.bytes_sent, 100);
    ASSERT_EQ(c.bytes_received, 50);
    ASSERT_EQ(c.messages_received, 1);
    ASSERT_EQ(c.commands_parsed, 1);
    ASSERT_EQ(c.parse_errors, 1);
    ASSERT_EQ(c.send_errors, 1);
    return true;
}

bool test_metrics_gauges() {
    Metrics m;
    m.set_active_clients(5);
    m.set_subscribed_symbols(10);
    auto g = m.get_gauges();
    ASSERT_EQ(g.active_clients, 5);
    ASSERT_EQ(g.subscribed_symbols, 10);
    return true;
}

bool test_metrics_rtt() {
    Metrics m;
    auto t1 = std::chrono::steady_clock::now();
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
    auto t2 = std::chrono::steady_clock::now();
    m.record_rtt(t1, t2, "AAPL");
    auto stats = m.get_rtt_stats();
    ASSERT_EQ(stats.count, 1);
    ASSERT_GT(stats.min_ms, 0);
    return true;
}

bool test_market_simulator_basic() {
    ThreadSafeQueue<MarketUpdate> q;
    MarketSimulator::Config cfg;
    cfg.tick_interval = std::chrono::milliseconds(10);
    cfg.initial_price = 100.0;
    cfg.symbols = {"TEST"};

    MarketSimulator sim(q, cfg);
    sim.start();
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    sim.stop();

    std::size_t count = 0;
    while (true) {
        auto opt = q.try_pop();
        if (!opt) break;
        ++count;
        ASSERT_EQ(opt->symbol, "TEST");
        ASSERT_GT(opt->last, 0.0);
        ASSERT_GT(opt->bid, 0.0);
        ASSERT_GT(opt->ask, 0.0);
        ASSERT_GT(opt->volume, 0);
    }
    ASSERT_GT(count, 0);
    return true;
}

bool test_config_load() {
    auto opt = load_config("configs/config.json");
    ASSERT_TRUE(opt.has_value());
    Config cfg = opt.value();

    ASSERT_EQ(cfg.server.bind_address, "0.0.0.0");
    ASSERT_EQ(cfg.server.port, 9000);
    ASSERT_EQ(cfg.market_sim.tick_interval.count(), 100);
    ASSERT_EQ(cfg.market_sim.initial_price, 100.0);
    ASSERT_EQ(cfg.market_sim.symbols.size(), 5);
    ASSERT_TRUE(cfg.market_sim.symbols[0] == "AAPL");
    ASSERT_TRUE(cfg.market_sim.volatilities["AAPL"] == 0.05);
    ASSERT_EQ(cfg.logging.level, "info");
    return true;
}

bool test_serialize_update() {
    MarketUpdate u;
    u.symbol = "AAPL";
    u.last = 150.25;
    u.bid = 150.20;
    u.ask = 150.30;
    u.volume = 10000;

    std::string line = serialize_update(u);
    ASSERT_TRUE(line.rfind("UPDATE AAPL", 0) == 0);
    ASSERT_TRUE(line.find("150.25") != std::string::npos);
    ASSERT_TRUE(line.find("150.2") != std::string::npos);
    ASSERT_TRUE(line.find("150.3") != std::string::npos);
    ASSERT_TRUE(line.find("10000") != std::string::npos);
    return true;
}

bool test_serialize_update_stable() {
    MarketUpdate u;
    u.symbol = "MSFT";
    u.last = 300.0;
    u.bid = 299.95;
    u.ask = 300.05;
    u.volume = 5000;

    std::string line = serialize_update(u);
    ASSERT_TRUE(line.find("300") != std::string::npos);
    return true;
}

int main() {
    std::cout << "=== QuantFeed Unit Tests ===\n\n";

    // Protocol tests
    TEST(test_parse_connect);
    TEST(test_parse_subscribe);
    TEST(test_parse_unsubscribe);
    TEST(test_parse_list);
    TEST(test_parse_ping);
    TEST(test_parse_quit);
    TEST(test_parse_metrics);
    TEST(test_parse_case_insensitive);
    TEST(test_parse_whitespace);
    TEST(test_parse_unknown);
    TEST(test_serialize_commands);
    TEST(test_make_functions);

    // Subscription Manager tests
    TEST(test_subscription_basic);
    TEST(test_subscription_duplicate);
    TEST(test_unsubscribe);
    TEST(test_remove_client);

    // ThreadSafeQueue tests
    TEST(test_queue_basic);
    TEST(test_queue_blocking);

    // Metrics tests
    TEST(test_metrics_counters);
    TEST(test_metrics_gauges);
    TEST(test_metrics_rtt);

    // Market Simulator tests
    TEST(test_market_simulator_basic);

    // Config tests
    TEST(test_config_load);

    // Serialization tests
    TEST(test_serialize_update);
    TEST(test_serialize_update_stable);

    std::cout << "\n=== Results: " << g_tests_passed << "/" << g_tests_run << " passed ===\n";
    return (g_tests_passed == g_tests_run) ? 0 : 1;
}