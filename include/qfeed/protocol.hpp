// protocol.hpp
// Text-based request/response protocol.
//
// Wire format (one line, '\n'-terminated):
//   CONNECT
//   SUBSCRIBE AAPL
//   UNSUBSCRIBE AAPL
//   LIST
//   PING
//   QUIT
//   METRICS
//
// Server -> client responses:
//   ACK <message>
//   ERROR <message>
//   PONG
//   WELCOME QuantFeed 0.1
//   SYMBOLS AAPL,MSFT,NVDA,GOOG,TSLA
//   UPDATE <symbol> <last> <bid> <ask> <volume>
//   METRICS <json>
//
// The protocol is intentionally human-readable so the project stays
// easy to demo with `nc` and so the unit-style tests can reason about
// exact byte sequences.
#pragma once

#include "qfeed/types.hpp"

#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace qfeed {

// Parse a single line of input. The parser is forgiving of leading /
// trailing whitespace and is case-insensitive for the command verb.
Command parse_command(std::string_view line);

// Serialize a Command back into its wire form. Round-trips with
// parse_command() for any well-formed command.
std::string serialize_command(const Command& cmd);

// Serialize a market update for broadcast.
std::string serialize_update(const MarketUpdate& u);

// Serialize a simple ACK / ERROR / PONG / WELCOME line. `message` may
// contain spaces but not newlines (callers are expected to sanitize).
std::string make_ack(std::string_view message);
std::string make_error(std::string_view message);
std::string make_pong();
std::string make_welcome(std::string_view server_name,
                         std::string_view version);
std::string make_symbols(std::string_view comma_separated);
std::string make_metrics(std::string_view json);

// Strip trailing CR (so we cope with \r\n terminators) and any leading /
// trailing whitespace.
std::string_view trim(std::string_view s);

}  // namespace qfeed
