#include "GatewayEngine.h"

#include <json/json.h>

#include <chrono>
#include <cstdlib>   // std::abs
#include <ctime>
#include <iomanip>
#include <iostream>
#include <sstream>

namespace gateway {

namespace asio = boost::asio;
using error_code = boost::system::error_code;

// ---------------------------------------------------------------------------
// Internal helper
// ---------------------------------------------------------------------------

static std::string UtcNow() {
    auto now = std::chrono::system_clock::now();
    auto tt  = std::chrono::system_clock::to_time_t(now);
    std::ostringstream oss;
    oss << std::put_time(std::gmtime(&tt), "%FT%TZ");
    return oss.str();
}

// ---------------------------------------------------------------------------
// Construction
// ---------------------------------------------------------------------------

GatewayEngine::GatewayEngine(asio::io_context&              ioc,
                             Config                          cfg,
                             std::shared_ptr<ModbusClient>   modbus,
                             std::unique_ptr<MqttPublisher>  mqtt,
                             std::unique_ptr<SqliteManager>  sqlite)
    : ioc_(ioc)
    , cfg_(std::move(cfg))
    , modbus_(std::move(modbus))
    , mqtt_(std::move(mqtt))
    , sqlite_(std::move(sqlite))
    , poll_timer_(ioc)
    , prev_values_(cfg_.modbus_reg_count, 0)   // init to 0 → first tick always publishes
{}

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

void GatewayEngine::Start() {
    running_ = true;
    mqtt_->Start();
    modbus_->Connect(cfg_.modbus_ip, cfg_.modbus_port);
    ScheduleNextTick();
}

void GatewayEngine::Stop() {
    running_ = false;
    error_code ec;
    poll_timer_.cancel(ec);
    mqtt_->Stop();
    modbus_->Disconnect();
}

// ---------------------------------------------------------------------------
// Timer
// ---------------------------------------------------------------------------

void GatewayEngine::ScheduleNextTick() {
    poll_timer_.expires_after(std::chrono::milliseconds(1000));
    poll_timer_.async_wait(
        [self = shared_from_this()](const error_code& ec) {
            self->OnTick(ec);
        });
}

void GatewayEngine::OnTick(const error_code& ec) {
    if (ec || !running_) return;  // cancelled or stopped

    // Drain any offline backlog first — if we just came back online,
    // historical data is sent before new readings arrive.
    if (mqtt_->IsOnline()) {
        FlushBacklog();
    }

    modbus_->AsyncReadRegisters(
        cfg_.modbus_start_reg,
        cfg_.modbus_reg_count,
        [self = shared_from_this()](std::vector<uint16_t> regs, error_code read_ec) {
            self->OnRegistersRead(std::move(regs), read_ec);
        });
    // Timer is re-armed inside OnRegistersRead, not here.
    // This prevents a second read from being queued before the first completes.
}

// ---------------------------------------------------------------------------
// Core pipeline
// ---------------------------------------------------------------------------

void GatewayEngine::OnRegistersRead(std::vector<uint16_t> regs, error_code ec) {
    // Always re-arm — even on error we keep polling
    if (running_) ScheduleNextTick();

    if (ec) {
        std::cerr << "[Engine] Modbus read error: " << ec.message() << "\n";
        return;  // ModbusClient handles reconnect internally
    }

    if (regs.size() != cfg_.modbus_reg_count) {
        std::cerr << "[Engine] Unexpected register count: " << regs.size() << "\n";
        return;
    }

    auto changed = ApplyDeadband(regs);
    if (changed.empty()) return;  // all values within dead-band — nothing to do

    std::string payload = BuildPayload(regs, changed);
    Dispatch(payload);
}

// ---------------------------------------------------------------------------
// Dead-band filter
// ---------------------------------------------------------------------------

std::vector<std::size_t>
GatewayEngine::ApplyDeadband(const std::vector<uint16_t>& regs) {
    std::vector<std::size_t> changed;
    for (std::size_t i = 0; i < regs.size(); ++i) {
        // Use int32_t to avoid uint16_t wrap-around (e.g. 1 - 65535 = 2, not -65534)
        int32_t delta = static_cast<int32_t>(regs[i])
                      - static_cast<int32_t>(prev_values_[i]);
        if (std::abs(delta) > static_cast<int32_t>(cfg_.deadband)) {
            changed.push_back(i);
            prev_values_[i] = regs[i];  // update state only for changed registers
        }
    }
    return changed;
}

// ---------------------------------------------------------------------------
// JSON serialization
// ---------------------------------------------------------------------------

std::string GatewayEngine::BuildPayload(const std::vector<uint16_t>&    regs,
                                         const std::vector<std::size_t>& changed) const {
    Json::Value root;
    root["device_id"] = cfg_.device_id;
    root["timestamp"] = UtcNow();

    Json::Value arr(Json::arrayValue);
    for (std::size_t idx : changed) {
        Json::Value entry;
        entry["reg"]   = static_cast<int>(cfg_.modbus_start_reg + idx);
        entry["value"] = static_cast<int>(regs[idx]);
        arr.append(entry);
    }
    root["registers"] = arr;

    Json::StreamWriterBuilder writer;
    writer["indentation"] = "";  // compact, no whitespace
    return Json::writeString(writer, root);
}

// ---------------------------------------------------------------------------
// Store-and-forward dispatch
// ---------------------------------------------------------------------------

void GatewayEngine::Dispatch(const std::string& payload) {
    const std::string topic = cfg_.mqtt_topic_prefix + "/"
                            + cfg_.device_id + "/registers";
    if (mqtt_->IsOnline()) {
        if (!mqtt_->Publish(topic, payload)) {
            // Publish returned false despite IsOnline() — TOCTOU race with
            // Paho's disconnect callback. Store so nothing is lost.
            sqlite_->InsertData(payload);
        }
    } else {
        sqlite_->InsertData(payload);
    }
}

// ---------------------------------------------------------------------------
// Backlog flush
// ---------------------------------------------------------------------------

void GatewayEngine::FlushBacklog() {
    auto records = sqlite_->GetAndRemoveOldestData(cfg_.backlog_flush_limit);
    if (records.empty()) return;

    const std::string topic = cfg_.mqtt_topic_prefix + "/"
                            + cfg_.device_id + "/registers";

    for (std::size_t i = 0; i < records.size(); ++i) {
        if (!mqtt_->Publish(topic, records[i].payload)) {
            // Connection dropped mid-flush — re-insert this and all remaining records.
            for (std::size_t j = i; j < records.size(); ++j) {
                sqlite_->InsertData(records[j].payload);
            }
            break;
        }
    }
}

} // namespace gateway
