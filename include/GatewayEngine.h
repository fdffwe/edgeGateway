#pragma once

#include "ModbusClient.h"
#include "MqttPublisher.h"
#include "SqliteManager.h"

#include <boost/asio.hpp>
#include <boost/asio/steady_timer.hpp>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

namespace gateway {

// GatewayEngine orchestrates the full data pipeline:
//   ModbusClient (poll) → dead-band filter → MqttPublisher (online)
//                                           → SqliteManager  (offline)
//                                           → FlushBacklog   (on reconnect)
//
// Must be heap-allocated via std::make_shared<GatewayEngine>(...).
class GatewayEngine : public std::enable_shared_from_this<GatewayEngine> {
public:
    struct Config {
        std::string modbus_ip;
        uint16_t    modbus_port         = 502;
        uint16_t    modbus_start_reg    = 0;
        uint16_t    modbus_reg_count    = 8;
        uint16_t    deadband            = 5;    // abs(new-old) must exceed this
        std::string device_id           = "plc-line-01";
        std::string mqtt_topic_prefix   = "gateway";
        int         backlog_flush_limit = 20;   // SQLite rows flushed per tick
    };

    // io_context is owned externally (main); GatewayEngine borrows it.
    GatewayEngine(boost::asio::io_context&        ioc,
                  Config                           cfg,
                  std::shared_ptr<ModbusClient>    modbus,
                  std::unique_ptr<MqttPublisher>   mqtt,
                  std::unique_ptr<SqliteManager>   sqlite);

    ~GatewayEngine() = default;

    GatewayEngine(const GatewayEngine&)            = delete;
    GatewayEngine& operator=(const GatewayEngine&) = delete;

    // Start MQTT, connect Modbus, arm the 1-second poll timer.
    void Start();

    // Cancel the timer. Does NOT stop io_context.
    void Stop();

private:
    void ScheduleNextTick();
    void OnTick(const boost::system::error_code& ec);
    void OnRegistersRead(std::vector<uint16_t> regs,
                         boost::system::error_code ec);

    // Returns indices of registers that exceeded the dead-band.
    // Updates prev_values_ for those indices.
    std::vector<std::size_t> ApplyDeadband(const std::vector<uint16_t>& regs);

    // Build compact JSON payload containing only the changed registers.
    std::string BuildPayload(const std::vector<uint16_t>&    regs,
                             const std::vector<std::size_t>& changed) const;

    // Publish if online; store to SQLite otherwise.
    void Dispatch(const std::string& payload);

    // Drain SQLite backlog to MQTT (called each tick when online).
    void FlushBacklog();

    boost::asio::io_context&       ioc_;
    Config                         cfg_;
    std::shared_ptr<ModbusClient>  modbus_;
    std::unique_ptr<MqttPublisher> mqtt_;
    std::unique_ptr<SqliteManager> sqlite_;

    boost::asio::steady_timer      poll_timer_;
    std::vector<uint16_t>          prev_values_;  // dead-band state
    bool                           running_ = false;
};

} // namespace gateway
