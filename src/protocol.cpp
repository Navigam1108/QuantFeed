// protocol.cpp
#include "qfeed/protocol.hpp"

#include <algorithm>
#include <cctype>
#include <sstream>
#include <utility>

namespace qfeed {

namespace {

// Lowercase ASCII copy, used for case-insensitive command matching.
std::string to_lower(std::string_view s) {
    std::string out;
    out.reserve(s.size());
    for (char c : s) {
        out.push_back(static_cast<char>(std::tolower(static_cast<unsigned char>(c))));
    }
    return out;
}

bool iequals(std::string_view a, std::string_view b) {
    if (a.size() != b.size()) return false;
    for (std::size_t i = 0; i < a.size(); ++i) {
        if (std::tolower(static_cast<unsigned char>(a[i])) !=
            std::tolower(static_cast<unsigned char>(b[i]))) {
            return false;
        }
    }
    return true;
}

}  // namespace

std::string_view trim(std::string_view s) {
    auto is_ws = [](unsigned char c) { return c == ' ' || c == '\t' || c == '\r'; };
    while (!s.empty() && is_ws(s.front())) s.remove_prefix(1);
    while (!s.empty() && is_ws(s.back()))  s.remove_suffix(1);
    return s;
}

Command parse_command(std::string_view line) {
    Command cmd;
    cmd.raw = std::string{line};

    std::string_view trimmed = trim(line);
    if (trimmed.empty()) {
        cmd.kind = CommandKind::Unknown;
        return cmd;
    }

    // Split into verb + rest on first whitespace.
    auto sp = trimmed.find(' ');
    std::string_view verb = trimmed.substr(0, sp);
    std::string_view rest = (sp == std::string_view::npos)
                                ? std::string_view{}
                                : trim(trimmed.substr(sp + 1));

    if (iequals(verb, "CONNECT")) {
        cmd.kind = CommandKind::Connect;
    } else if (iequals(verb, "SUBSCRIBE")) {
        cmd.kind = CommandKind::Subscribe;
        cmd.argument = std::string{rest};
    } else if (iequals(verb, "UNSUBSCRIBE")) {
        cmd.kind = CommandKind::Unsubscribe;
        cmd.argument = std::string{rest};
    } else if (iequals(verb, "LIST")) {
        cmd.kind = CommandKind::List;
    } else if (iequals(verb, "PING")) {
        cmd.kind = CommandKind::Ping;
    } else if (iequals(verb, "QUIT") || iequals(verb, "DISCONNECT") || iequals(verb, "EXIT")) {
        cmd.kind = CommandKind::Quit;
    } else if (iequals(verb, "METRICS")) {
        cmd.kind = CommandKind::Metrics;
    } else {
        cmd.kind = CommandKind::Unknown;
    }
    return cmd;
}

std::string serialize_command(const Command& cmd) {
    switch (cmd.kind) {
        case CommandKind::Connect:     return "CONNECT\n";
        case CommandKind::Subscribe:   return "SUBSCRIBE " + cmd.argument + "\n";
        case CommandKind::Unsubscribe: return "UNSUBSCRIBE " + cmd.argument + "\n";
        case CommandKind::List:        return "LIST\n";
        case CommandKind::Ping:        return "PING\n";
        case CommandKind::Quit:        return "QUIT\n";
        case CommandKind::Unknown:     return std::string{cmd.raw};
    }
    return std::string{cmd.raw};
}

namespace {

// format helpers using std::to_string for stable, locale-independent
// numeric output -- the protocol must be unambiguous regardless of the
// server's locale.
template <typename T>
std::string fmt(T value) {
    return std::to_string(value);
}

}  // namespace

std::string serialize_update(const MarketUpdate& u) {
    std::ostringstream os;
    os << "UPDATE " << u.symbol << ' '
       << fmt(u.last) << ' '
       << fmt(u.bid)  << ' '
       << fmt(u.ask)  << ' '
       << fmt(u.volume) << '\n';
    return os.str();
}

std::string make_ack(std::string_view message) {
    std::string out = "ACK ";
    out.append(message);
    out.push_back('\n');
    return out;
}

std::string make_error(std::string_view message) {
    std::string out = "ERROR ";
    out.append(message);
    out.push_back('\n');
    return out;
}

std::string make_pong() { return "PONG\n"; }

std::string make_welcome(std::string_view server_name, std::string_view version) {
    std::string out = "WELCOME ";
    out.append(server_name);
    out.push_back(' ');
    out.append(version);
    out.push_back('\n');
    return out;
}

std::string make_symbols(std::string_view comma_separated) {
    std::string out = "SYMBOLS ";
    out.append(comma_separated);
    out.push_back('\n');
    return out;
}

std::string make_metrics(std::string_view json) {
    std::string out = "METRICS ";
    out.append(json);
    out.push_back('\n');
    return out;
}

}  // namespace qfeed
