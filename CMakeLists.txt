cmake_minimum_required(VERSION 3.14)
project(EdgeGateway LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 14)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

# ---------------------------------------------------------------------------
# Dependencies
# ---------------------------------------------------------------------------

find_package(Boost REQUIRED COMPONENTS system)
find_package(Threads REQUIRED)

# jsoncpp — try config mode first, fall back to pkg-config
find_package(PkgConfig QUIET)
if(PkgConfig_FOUND)
    pkg_check_modules(JSONCPP IMPORTED_TARGET jsoncpp)
endif()
if(NOT JSONCPP_FOUND)
    find_package(jsoncpp REQUIRED)
endif()

# Eclipse Paho MQTT C++ — uses the CMake config installed by paho.mqtt.cpp
# Provides imported targets: PahoMqttCpp::PahoMqttCpp
find_package(PahoMqttCpp REQUIRED)

# SQLite3
find_package(SQLite3 REQUIRED)

# ---------------------------------------------------------------------------
# Target
# ---------------------------------------------------------------------------

add_executable(edge_gateway
    src/main.cpp
    src/GatewayEngine.cpp
    src/ModbusClient.cpp
    src/MqttPublisher.cpp
    src/SqliteManager.cpp
)

target_include_directories(edge_gateway PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/include
    ${Boost_INCLUDE_DIRS}
    ${SQLite3_INCLUDE_DIRS}
)

target_link_libraries(edge_gateway PRIVATE
    Boost::system
    Threads::Threads
    PahoMqttCpp::paho-mqttpp3
    SQLite::SQLite3
    $<IF:$<TARGET_EXISTS:PkgConfig::JSONCPP>,PkgConfig::JSONCPP,jsoncpp>
)

# ---------------------------------------------------------------------------
# Compiler warnings
# ---------------------------------------------------------------------------

target_compile_options(edge_gateway PRIVATE
    $<$<CXX_COMPILER_ID:GNU,Clang>:-Wall -Wextra -Wpedantic>
)
