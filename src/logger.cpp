// logger.cpp
#include "qfeed/logger.hpp"

namespace qfeed {

Logger& Logger::instance() {
    static Logger logger;
    return logger;
}

void Logger::set_level(LogLevel level) noexcept {
    std::lock_guard<std::mutex> lock(mutex_);
    level_ = level;
}

static const char* level_tag(LogLevel level) {
    switch (level) {
        case LogLevel::Info:    return "INFO";
        case LogLevel::Warning: return "WARN";
        case LogLevel::Error:   return "ERROR";
    }
    return "?";
}

void Logger::log(LogLevel level, std::string_view msg) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (static_cast<int>(level) < static_cast<int>(level_)) {
        return;
    }
    std::cerr << '[' << level_tag(level) << "] " << msg << '\n';
}

void Logger::info(std::string_view msg)  { log(LogLevel::Info, msg); }
void Logger::warn(std::string_view msg)  { log(LogLevel::Warning, msg); }
void Logger::error(std::string_view msg) { log(LogLevel::Error, msg); }

}  // namespace qfeed
