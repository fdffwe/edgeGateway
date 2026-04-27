#include "ModbusClient.h"

#include <cassert>
#include <iostream>

namespace gateway {

namespace asio = boost::asio;
using tcp      = asio::ip::tcp;
using error_code = boost::system::error_code;

// ---------------------------------------------------------------------------
// Construction / Destruction
// ---------------------------------------------------------------------------

ModbusClient::ModbusClient(asio::io_context& ioc,
                           uint32_t connect_timeout_ms,
                           uint32_t read_timeout_ms,
                           uint32_t reconnect_delay_ms)
    : ioc_(ioc)
    , socket_(ioc)
    , resolver_(ioc)
    , connect_timer_(ioc)
    , read_timer_(ioc)
    , reconnect_timer_(ioc)
    , connect_timeout_ms_(connect_timeout_ms)
    , read_timeout_ms_(read_timeout_ms)
    , reconnect_delay_ms_(reconnect_delay_ms)
{}

ModbusClient::~ModbusClient() {
    Disconnect();
}

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

void ModbusClient::Connect(const std::string& ip, uint16_t port) {
    if (state_ != State::kDisconnected) return;
    stop_ = false;
    host_ = ip;
    port_ = port;
    DoConnect();
}

void ModbusClient::Disconnect() {
    stop_ = true;
    error_code ec;
    connect_timer_.cancel(ec);
    read_timer_.cancel(ec);
    reconnect_timer_.cancel(ec);
    resolver_.cancel();
    socket_.close(ec);
    state_ = State::kDisconnected;
    FailAllPending(asio::error::operation_aborted);
}

void ModbusClient::AsyncReadRegisters(uint16_t start_addr, uint16_t count, ReadCallback callback) {
    assert(count >= 1 && count <= 125);

    uint16_t tid = next_tid_++;
    if (next_tid_ == 0) next_tid_ = 1; // wrap, avoid 0

    PendingRequest req;
    req.frame              = BuildReadRequest(tid, start_addr, count);
    req.transaction_id     = tid;
    req.expected_registers = count;
    req.callback           = std::move(callback);

    pending_.push(std::move(req));

    if (state_ == State::kConnected && !sending_) {
        SendNextRequest();
    }
}

// ---------------------------------------------------------------------------
// Connection logic
// ---------------------------------------------------------------------------

void ModbusClient::DoConnect() {
    state_ = State::kConnecting;

    // Arm connect timeout
    connect_timer_.expires_after(std::chrono::milliseconds(connect_timeout_ms_));
    connect_timer_.async_wait([self = shared_from_this()](const error_code& ec) {
        if (!ec) { // timer fired (not cancelled)
            error_code close_ec;
            self->socket_.close(close_ec);
        }
    });

    auto self = shared_from_this();
    resolver_.async_resolve(host_, std::to_string(port_),
        [self](const error_code& ec, tcp::resolver::results_type results) {
            if (ec) {
                self->connect_timer_.cancel();
                if (!self->stop_) {
                    std::cerr << "[Modbus] Resolve failed: " << ec.message() << "\n";
                    self->state_ = State::kDisconnected;
                    self->ScheduleReconnect();
                }
                return;
            }
            auto iter = results.begin();
            self->socket_.async_connect(*iter,
                [self, iter](const error_code& ec2) {
                    self->OnConnect(ec2, iter);
                });
        });
}

void ModbusClient::OnConnect(const error_code& ec,
                              tcp::resolver::results_type::iterator /*iter*/) {
    connect_timer_.cancel();

    if (ec) {
        if (!stop_) {
            std::cerr << "[Modbus] Connect failed: " << ec.message() << "\n";
            state_ = State::kDisconnected;
            ScheduleReconnect();
        }
        return;
    }

    // TCP 心跳保活
    socket_.set_option(asio::socket_base::keep_alive(true));
    // 警用 Nagle 算法,  小包直接发送, 不累积
    socket_.set_option(tcp::no_delay(true));

    state_ = State::kConnected;
    std::cout << "[Modbus] Connected to " << host_ << ":" << port_ << "\n";

    // Flush any queued requests
    if (!pending_.empty() && !sending_) {
        SendNextRequest();
    }
}

void ModbusClient::ScheduleReconnect() {
    if (stop_) return;
    std::cout << "[Modbus] Reconnecting in " << reconnect_delay_ms_ << " ms...\n";
    reconnect_timer_.expires_after(std::chrono::milliseconds(reconnect_delay_ms_));
    reconnect_timer_.async_wait([self = shared_from_this()](const error_code& ec) {
        if (!ec && !self->stop_) {
            self->DoConnect();
        }
    });
}

// ---------------------------------------------------------------------------
// Send path
// ---------------------------------------------------------------------------

void ModbusClient::SendNextRequest() {
    if (pending_.empty() || state_ != State::kConnected) return;

    sending_ = true;
    auto& req = pending_.front();

    asio::async_write(socket_,
        asio::buffer(req.frame),
        [self = shared_from_this()](const error_code& ec, std::size_t bytes) {
            self->OnWriteDone(ec, bytes);
        });
}

void ModbusClient::OnWriteDone(const error_code& ec, std::size_t /*bytes*/) {
    if (ec) {
        std::cerr << "[Modbus] Write error: " << ec.message() << "\n";
        FailCurrentRequest(ec);
        error_code close_ec;
        socket_.close(close_ec);
        state_ = State::kDisconnected;
        sending_ = false;
        ScheduleReconnect();
        return;
    }
    // 向 PLC 发送一个我要读的请求, 我才开能去 读取数据
    StartReadTimeout();
    ReadMbapHeader();
}

// ---------------------------------------------------------------------------
// Receive path
// ---------------------------------------------------------------------------

void ModbusClient::ReadMbapHeader() {
    asio::async_read(socket_,
        asio::buffer(mbap_buf_),
        [self = shared_from_this()](const error_code& ec, std::size_t bytes) {
            self->OnMbapHeader(ec, bytes);
        });
}

void ModbusClient::OnMbapHeader(const error_code& ec, std::size_t /*bytes*/) {
    if (ec) {
        CancelReadTimeout();
        std::cerr << "[Modbus] Read MBAP error: " << ec.message() << "\n";
        FailCurrentRequest(ec);
        error_code close_ec;
        socket_.close(close_ec);
        state_ = State::kDisconnected;
        sending_ = false;
        ScheduleReconnect();
        return;
    }

    // MBAP layout: [TID_H][TID_L][PID_H][PID_L][LEN_H][LEN_L]
    // Length field = remaining bytes after MBAP (Unit ID + PDU)
    uint16_t length = (static_cast<uint16_t>(mbap_buf_[4]) << 8) | mbap_buf_[5];

    if (length < 2 || length > 256) { // sanity check
        CancelReadTimeout();
        FailCurrentRequest(asio::error::message_size);
        error_code close_ec;
        socket_.close(close_ec);
        state_ = State::kDisconnected;
        sending_ = false;
        ScheduleReconnect();
        return;
    }

    ReadPdu(length);
}

void ModbusClient::ReadPdu(uint16_t pdu_length) {
    pdu_buf_.resize(pdu_length);
    asio::async_read(socket_,
        asio::buffer(pdu_buf_),
        [self = shared_from_this(), pdu_length](const error_code& ec, std::size_t bytes) {
            self->OnPdu(ec, bytes, pdu_length);
        });
}

void ModbusClient::OnPdu(const error_code& ec, std::size_t /*bytes*/, uint16_t /*pdu_length*/) {
    CancelReadTimeout();

    if (pending_.empty()) return; // shouldn't happen
    auto& req = pending_.front();

    if (ec) {
        std::cerr << "[Modbus] Read PDU error: " << ec.message() << "\n";
        FailCurrentRequest(ec);
        error_code close_ec;
        socket_.close(close_ec);
        state_ = State::kDisconnected;
        sending_ = false;
        ScheduleReconnect();
        return;
    }

    // pdu_buf_ = [Unit ID (1)] [FC (1)] [Byte Count (1)] [Data...]
    // Minimum valid response: Unit(1) + FC(1) + ByteCount(1) + 2*N bytes
    if (pdu_buf_.size() < 3) {
        req.callback({}, asio::error::message_size);
        pending_.pop();
        sending_ = false;
        SendNextRequest();
        return;
    }

    uint8_t unit_id    = pdu_buf_[0];
    uint8_t fc         = pdu_buf_[1];
    (void)unit_id;

    // Check for Modbus exception response (FC has high bit set)
    if (fc & 0x80) {
        uint8_t exception_code = (pdu_buf_.size() >= 3) ? pdu_buf_[2] : 0;
        std::cerr << "[Modbus] Exception response FC=0x" << std::hex << (int)fc
                  << " code=" << (int)exception_code << std::dec << "\n";
        // Map to a generic error; real code could define custom error_category
        req.callback({}, asio::error::invalid_argument);
        pending_.pop();
        sending_ = false;
        SendNextRequest();
        return;
    }

    if (fc != 0x03) {
        req.callback({}, asio::error::invalid_argument);
        pending_.pop();
        sending_ = false;
        SendNextRequest();
        return;
    }

    uint8_t byte_count = pdu_buf_[2];
    if (pdu_buf_.size() < static_cast<size_t>(3 + byte_count) || byte_count % 2 != 0) {
        req.callback({}, asio::error::message_size);
        pending_.pop();
        sending_ = false;
        SendNextRequest();
        return;
    }

    uint16_t reg_count = byte_count / 2;
    std::vector<uint16_t> registers;
    registers.reserve(reg_count);
    for (uint16_t i = 0; i < reg_count; ++i) {
        uint16_t val = (static_cast<uint16_t>(pdu_buf_[3 + i * 2]) << 8)
                     |  static_cast<uint16_t>(pdu_buf_[4 + i * 2]);
        registers.push_back(val);
    }

    req.callback(std::move(registers), {});
    pending_.pop();
    sending_ = false;
    SendNextRequest();
}

// ---------------------------------------------------------------------------
// Timeout helpers
// ---------------------------------------------------------------------------

void ModbusClient::StartReadTimeout() {
    read_timer_.expires_after(std::chrono::milliseconds(read_timeout_ms_));
    read_timer_.async_wait([self = shared_from_this()](const error_code& ec) {
        if (!ec) {
            std::cerr << "[Modbus] Read timeout\n";
            error_code close_ec;
            self->socket_.close(close_ec); // will abort pending async_read
        }
    });
}

void ModbusClient::CancelReadTimeout() {
    error_code ec;
    read_timer_.cancel(ec);
}

// ---------------------------------------------------------------------------
// Error helpers
// ---------------------------------------------------------------------------

void ModbusClient::FailCurrentRequest(const error_code& ec) {
    if (!pending_.empty()) {
        pending_.front().callback({}, ec);
        pending_.pop();
    }
}

void ModbusClient::FailAllPending(const error_code& ec) {
    while (!pending_.empty()) {
        pending_.front().callback({}, ec);
        pending_.pop();
    }
    sending_ = false;
}

// ---------------------------------------------------------------------------
// Frame builder
// ---------------------------------------------------------------------------

std::vector<uint8_t> ModbusClient::BuildReadRequest(uint16_t transaction_id,
                                                     uint16_t start_addr,
                                                     uint16_t count) const {
    // Modbus TCP Read Holding Registers (FC03) — 12 bytes total
    // [TID_H][TID_L][PID_H][PID_L][LEN_H][LEN_L][UNIT][FC][ADDR_H][ADDR_L][CNT_H][CNT_L]
    std::vector<uint8_t> frame(12);
    frame[0]  = (transaction_id >> 8) & 0xFF; // Transaction ID high
    frame[1]  =  transaction_id       & 0xFF; // Transaction ID low
    frame[2]  = 0x00;                          // Protocol ID high (always 0)
    frame[3]  = 0x00;                          // Protocol ID low  (always 0)
    frame[4]  = 0x00;                          // Length high: remaining = 6
    frame[5]  = 0x06;                          // Length low
    frame[6]  = 0x01;                          // Unit ID (slave address, 1 by default)
    frame[7]  = 0x03;                          // Function Code: Read Holding Registers
    frame[8]  = (start_addr >> 8) & 0xFF;      // Starting address high
    frame[9]  =  start_addr       & 0xFF;      // Starting address low
    frame[10] = (count >> 8) & 0xFF;           // Quantity high
    frame[11] =  count       & 0xFF;           // Quantity low
    return frame;
}

} // namespace gateway
