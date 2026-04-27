#pragma once

#include <mqtt/async_client.h>
#include <atomic>
#include <chrono>
#include <string>

namespace gateway {

// Eclipse Paho MQTT C++ async publisher with auto-reconnect.
//
// Thread-safety: Publish() and IsOnline() may be called from any thread.
// The Paho callbacks run on an internal Paho thread.
class MqttPublisher : private mqtt::callback,
                      private mqtt::iaction_listener {
public:
    // broker_uri  : e.g. "tcp://127.0.0.1:1883"
    // client_id   : unique string per device
    // qos         : 0 / 1 / 2  (default 1)
    // keep_alive_s: MQTT keep-alive interval in seconds
    explicit MqttPublisher(const std::string& broker_uri  = "tcp://127.0.0.1:1883",
                           const std::string& client_id   = "edge-gateway-pub",
                           int                qos         = 1,
                           int                keep_alive_s = 60);

    ~MqttPublisher();

    // Non-copyable
    MqttPublisher(const MqttPublisher&)            = delete;
    MqttPublisher& operator=(const MqttPublisher&) = delete;

    // Initiate async connection (non-blocking).
    void Start();

    // Graceful disconnect.
    void Stop();

    // Publish a JSON string to the given topic.
    // Returns false if currently offline (message is dropped).
    bool Publish(const std::string& topic, const std::string& json_payload);

    // True when the MQTT session is established.
    bool IsOnline() const { return online_.load(std::memory_order_acquire); }

private:
    // --- mqtt::callback overrides ---
    void connected(const std::string& cause) override;
    void connection_lost(const std::string& cause) override;
    void message_arrived(mqtt::const_message_ptr msg) override;
    void delivery_complete(mqtt::delivery_token_ptr token) override;

    // --- mqtt::iaction_listener overrides (for connect token) ---
    void on_success(const mqtt::token& tok) override;
    void on_failure(const mqtt::token& tok) override;

    void DoConnect();

    mqtt::async_client          client_;
    mqtt::connect_options       conn_opts_;
    int                         qos_;
    std::atomic<bool>           online_{false};
    std::atomic<bool>           stop_{false};
};

} // namespace gateway
