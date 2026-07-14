cmake_minimum_required(VERSION 3.10)
project(QuantFeed
    VERSION 0.1.0
    DESCRIPTION "A miniature market-data feed distribution system"
    LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE Release)
endif()

# Warning flags -- be loud about anything suspicious.
if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    add_compile_options(-Wall -Wextra -Wpedantic -Wshadow)
endif()

# ----- socket shim -----
# QuantFeed speaks raw POSIX sockets. On Windows we pull in Winsock.
if(WIN32)
    add_compile_definitions(QFEED_WINDOWS NOMINMAX)
    set(_qfeed_net_libs ws2_32)
else()
    add_compile_definitions(QFEED_POSIX)
    set(_qfeed_net_libs pthread)
endif()

# ----- core library -----
add_library(qfeed_core STATIC
    src/logger.cpp
    src/protocol.cpp
    src/market_simulator.cpp
    src/subscription_manager.cpp
    src/thread_safe_queue.cpp
    src/publisher.cpp
    src/client_session.cpp
    src/server.cpp
    src/config.cpp
    src/metrics.cpp
)
target_include_directories(qfeed_core PUBLIC include)
target_link_libraries(qfeed_core PUBLIC ${_qfeed_net_libs})

# ----- server binary -----
add_executable(qfeed_server src/main.cpp)
target_link_libraries(qfeed_server PRIVATE qfeed_core)

# ----- demo client -----
add_executable(qfeed_client src/client_main.cpp)
target_link_libraries(qfeed_client PRIVATE qfeed_core)

# ----- tests -----
add_executable(qfeed_tests tests/tests.cpp)
target_link_libraries(qfeed_tests PRIVATE qfeed_core)
add_test(NAME quantfeed_tests COMMAND qfeed_tests)

# ----- install -----
install(TARGETS qfeed_server qfeed_client RUNTIME DESTINATION bin)
