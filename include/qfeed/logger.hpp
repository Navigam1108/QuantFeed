// logger.hpp
// Thread-safe line-oriented logger. One global instance with a mutex so
// concurrent producers and consumers (simulator, publisher, accept loop)
// don't interleave output.
#pragma once

#include <iostream>
#include <mutex>
#include <sstream>
#include <string>
#include <string_view>

namespace qfeed {

enum class LogLevel { Info, Warning, Error };

class Logger {
public:
    static Logger& instance();

    // Set the minimum level. Messages below this level are dropped.
    void set_level(LogLevel level) noexcept;

    // Tagged log helpers. Each locks the mutex, formats a line, and writes
    // to std::cerr. The newline is appended by the logger.
    void info(std::string_view msg);
    void warn(std::string_view msg);
    void error(std::string_view msg);

private:
    Logger() = default;

    std::mutex      mutex_;
    LogLevel        level_{LogLevel::Info};

    friend class LogStream;
    void log(LogLevel level, std::string_view msg);
};

// Convenience: a tiny ostringstream-style builder so call sites stay on
// one line:   LOG_INFO("client " << id << " subscribed to " << sym);
class LogStream {
public:
    LogStream(LogLevel level, Logger& logger)
        : level_(level), logger_(logger) {}
    ~LogStream() { logger_.log(level_, stream_.str()); }

    template <typename T>
    LogStream& operator<<(const T& value) {
        stream_ << value;
        return *this;
    }

private:
    LogLevel        level_;
    Logger&         logger_;
    std::ostringstream stream_;
};

#define LOG_INFO(msg)  ::qfeed::LogStream(::qfeed::LogLevel::Info,    ::qfeed::Logger::instance()) << msg
#define LOG_WARN(msg)  ::qfeed::LogStream(::qfeed::LogLevel::Warning, ::qfeed::Logger::instance()) << msg
#define LOG_ERROR(msg) ::qfeed::LogStream(::qfeed::LogLevel::Error,   ::qfeed::Logger::instance()) << msg

}  // namespace qfeed
