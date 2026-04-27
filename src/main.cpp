#include "GatewayEngine.h"
#include "ModbusClient.h"
#include "MqttPublisher.h"
#include "SqliteManager.h"

#include <boost/asio.hpp>
#include <csignal>
#include <iostream>
#include <memory>

// Shared io_context pointer for signal handler
static boost::asio::io_context* g_ioc = nullptr;

static void OnSignal(int /*sig*/) {
    if (g_ioc) g_ioc->stop();
}

int main() {
    boost::asio::io_context ioc;
    g_ioc = &ioc;
    std::signal(SIGINT,  OnSignal);
    std::signal(SIGTERM, OnSignal);

    // --- Build dependencies ---
    auto modbus = std::make_shared<gateway::ModbusClient>(
        ioc,
        /*connect_timeout_ms=*/ 3000,
        /*read_timeout_ms=*/    2000,
        /*reconnect_delay_ms=*/ 5000);

    auto mqtt = std::make_unique<gateway::MqttPublisher>(
        "tcp://127.0.0.1:1883",
        "edge-gateway-01",
        /*qos=*/ 1);

    auto sqlite = std::make_unique<gateway::SqliteManager>("offline.db");

    // --- Configure the engine ---
    gateway::GatewayEngine::Config cfg;
    cfg.modbus_ip          = "192.168.1.10";
    cfg.modbus_port        = 502;
    cfg.modbus_start_reg   = 0;
    cfg.modbus_reg_count   = 8;
    cfg.deadband           = 5;
    cfg.device_id          = "plc-line-01";
    cfg.mqtt_topic_prefix  = "gateway";
    cfg.backlog_flush_limit = 20;

    // --- Start ---
    auto engine = std::make_shared<gateway::GatewayEngine>(
        ioc, cfg,
        std::move(modbus),
        std::move(mqtt),
        std::move(sqlite));

    engine->Start();

    std::cout << "[Main] Gateway running. Press Ctrl+C to stop.\n";
    ioc.run();   // blocks; all async work happens here on this thread

    engine->Stop();
    std::cout << "[Main] Shutdown complete.\n";
    return 0;
}
