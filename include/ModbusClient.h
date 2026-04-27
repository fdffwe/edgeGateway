#pragma once

#include <boost/asio.hpp>
#include <boost/asio/steady_timer.hpp>
#include <cstdint>
#include <functional>
#include <memory>
#include <queue>
#include <string>
#include <vector>

namespace gateway {

// Modbus TCP ADU: MBAP Header (6 bytes) + PDU
// MBAP: Transaction ID (2) + Protocol ID (2) + Length (2) + Unit ID (1)
// PDU:  Function Code (1) + Data (N)
// Read Holding Registers request total = 12 bytes

class ModbusClient : public std::enable_shared_from_this<ModbusClient> {
public:
    using ReadCallback = std::function<void(std::vector<uint16_t>, boost::system::error_code)>;

    // connect_timeout_ms : TCP connect timeout
    // read_timeout_ms    : per-request response timeout
    // reconnect_delay_ms : delay before reconnect attempt
    explicit ModbusClient(boost::asio::io_context& ioc,
                          uint32_t connect_timeout_ms = 3000,
                          uint32_t read_timeout_ms    = 2000,
                          uint32_t reconnect_delay_ms = 5000);

    ~ModbusClient();

    // Non-copyable
    ModbusClient(const ModbusClient&)            = delete;
    ModbusClient& operator=(const ModbusClient&) = delete;

    // Initiate async connection; safe to call multiple times (idempotent while connected)
    void Connect(const std::string& ip, uint16_t port);

    // Disconnect and stop reconnect loop
    void Disconnect();

    // Queue an async read-holding-registers request (FC03)
    // start_addr : first register address (0-based)
    // count      : number of registers (1-125)
    // callback   : invoked on completion or error
    void AsyncReadRegisters(uint16_t start_addr, uint16_t count, ReadCallback callback);

private:
    // ---- internal state ----
    enum class State { kDisconnected, kConnecting, kConnected };

    struct PendingRequest {
        std::vector<uint8_t> frame;   // full 12-byte Modbus TCP request
        uint16_t             transaction_id;
        uint16_t             expected_registers;
        ReadCallback         callback;
    };

    void DoConnect();
    void OnConnect(const boost::system::error_code& ec,
                   boost::asio::ip::tcp::resolver::results_type::iterator endpoint_iter);
    void ScheduleReconnect();

    void SendNextRequest();
    void OnWriteDone(const boost::system::error_code& ec, std::size_t bytes);

    void ReadMbapHeader();
    void OnMbapHeader(const boost::system::error_code& ec, std::size_t bytes);
    void ReadPdu(uint16_t pdu_length);
    void OnPdu(const boost::system::error_code& ec, std::size_t bytes, uint16_t pdu_length);

    void StartReadTimeout();
    void CancelReadTimeout();

    void FailCurrentRequest(const boost::system::error_code& ec);
    void FailAllPending(const boost::system::error_code& ec);

    std::vector<uint8_t> BuildReadRequest(uint16_t transaction_id,
                                          uint16_t start_addr,
                                          uint16_t count) const;

    // ---- members ----
    boost::asio::io_context&                    ioc_;
    boost::asio::ip::tcp::socket                socket_;
    boost::asio::ip::tcp::resolver              resolver_;
    boost::asio::steady_timer                   connect_timer_;
    boost::asio::steady_timer                   read_timer_;
    boost::asio::steady_timer                   reconnect_timer_;

    std::string  host_;
    uint16_t     port_         = 502;
    State        state_        = State::kDisconnected;
    bool         stop_         = false;
    uint16_t     next_tid_     = 1;   // transaction ID counter

    std::queue<PendingRequest>  pending_;
    bool                        sending_ = false;

    // receive buffers
    std::array<uint8_t, 6>      mbap_buf_;   // MBAP header
    std::vector<uint8_t>        pdu_buf_;    // PDU body

    uint32_t connect_timeout_ms_;
    uint32_t read_timeout_ms_;
    uint32_t reconnect_delay_ms_;
};

} // namespace gateway
