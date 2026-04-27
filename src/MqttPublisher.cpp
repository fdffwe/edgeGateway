#include "MqttPublisher.h"

#include <iostream>

namespace gateway {

// ---------------------------------------------------------------------------
// Construction
// ---------------------------------------------------------------------------

MqttPublisher::MqttPublisher(const std::string& broker_uri,
                             const std::string& client_id,
                             int                qos,
                             int                keep_alive_s)
    : client_(broker_uri, client_id)
    , qos_(qos)
{
    // Build persistent-session connect options
    conn_opts_.set_clean_session(false);
    conn_opts_.set_keep_alive_interval(keep_alive_s);
    conn_opts_.set_automatic_reconnect(true);   // Paho handles TCP-level reconnect
    conn_opts_.set_connect_timeout(std::chrono::seconds(5));

    // Register this object as the callback handler
    client_.set_callback(*this);
}

MqttPublisher::~MqttPublisher() {
    Stop();
}

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

void MqttPublisher::Start() {
    stop_.store(false, std::memory_order_release);
    DoConnect();
}

void MqttPublisher::Stop() {
    stop_.store(true, std::memory_order_release);
    if (client_.is_connected()) {
        try {
            client_.disconnect()->wait();
        } catch (const mqtt::exception& e) {
            std::cerr << "[MQTT] Disconnect error: " << e.what() << "\n";
        }
    }
    online_.store(false, std::memory_order_release);
}

bool MqttPublisher::Publish(const std::string& topic, const std::string& json_payload) {
    if (!IsOnline()) {
        std::cerr << "[MQTT] Publish skipped — broker offline\n";
        return false;
    }
    try {
        auto msg = mqtt::make_message(topic, json_payload, qos_, false /*retained*/);
        client_.publish(msg);   // async, non-blocking
        return true;
    } catch (const mqtt::exception& e) {
        std::cerr << "[MQTT] Publish error: " << e.what() << "\n";
        return false;
    }
}

// ---------------------------------------------------------------------------
// Private helpers
// ---------------------------------------------------------------------------

void MqttPublisher::DoConnect() {
    try {
        // Pass *this as iaction_listener so on_success/on_failure fire
        client_.connect(conn_opts_, nullptr, *this);
    } catch (const mqtt::exception& e) {
        std::cerr << "[MQTT] Connect error: " << e.what() << "\n";
    }
}

// ---------------------------------------------------------------------------
// mqtt::callback overrides
// ---------------------------------------------------------------------------

void MqttPublisher::connected(const std::string& /*cause*/) {
    online_.store(true, std::memory_order_release);
    std::cout << "[MQTT] Connected — status: online\n";
}

void MqttPublisher::connection_lost(const std::string& cause) {
    online_.store(false, std::memory_order_release);
    std::cerr << "[MQTT] Connection lost: "
              << (cause.empty() ? "(unknown)" : cause)
              << " — status: offline\n";
    // Paho's automatic_reconnect will handle the retry loop;
    // connected() will fire again once the session is restored.
}

void MqttPublisher::message_arrived(mqtt::const_message_ptr /*msg*/) {
    // Publisher-only role — no subscriptions expected
}

void MqttPublisher::delivery_complete(mqtt::delivery_token_ptr /*token*/) {
    // QoS 1/2 delivery confirmation — no action needed here
}

// ---------------------------------------------------------------------------
// mqtt::iaction_listener overrides  (initial connect attempt)
// ---------------------------------------------------------------------------

void MqttPublisher::on_success(const mqtt::token& /*tok*/) {
    // connected() will be called by Paho right after; nothing extra needed
}

void MqttPublisher::on_failure(const mqtt::token& tok) {
    std::cerr << "[MQTT] Initial connect failed"
              << (tok.get_reason_code() != 0
                      ? " (rc=" + std::to_string(tok.get_reason_code()) + ")"
                      : "")
              << "\n";
    // automatic_reconnect is enabled, so Paho will keep retrying
}

} // namespace gateway
