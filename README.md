Edge Gateway
Edge Gateway 是一个面向工业物联网（IIoT）的边缘数据采集网关，负责从 Modbus TCP 设备（如 PLC）周期性读取寄存器数据，经过死区过滤后，通过 MQTT 协议实时上报至云端或本地 broker。当网络中断时，数据自动存入 SQLite 本地数据库，待连接恢复后按时间顺序补传（store‑and‑forward），保证数据不丢失。

特性
🔌 Modbus TCP 主站 —— 异步读取保持寄存器（FC03），支持自动重连与请求排队。

📶 MQTT 发布者 —— 基于 Eclipse Paho C++ 的异步客户端，启用自动重连，QoS 可配置。

🎯 死区过滤（Dead‑band） —— 仅上报变化超过设定阈值的寄存器，有效降低网络流量。

💾 离线缓存 —— 网络中断时数据写入 SQLite（WAL 模式），恢复后批量补传。

⏱️ 精确的 UTC 时间戳 —— 每条消息均携带 ISO 8601 时间戳。

🧵 单线程异步模型 —— 基于 Boost.Asio，所有 I/O 在一个 io_context 线程中高效运行。

🛡️ 健壮性 —— 完善的超时、异常处理及资源清理，避免内存泄漏和死锁。

🔩 模块化设计 —— 各组件解耦，易于替换或扩展。

架构概览



![alt text](mermaid_20260427_fc9eaf.png)






GatewayEngine 是核心调度器，以 1 Hz 的频率通过 ModbusClient 读取寄存器，经死区过滤后生成 JSON 报文。若 MqttPublisher 处于在线状态则直接发送；否则报文暂存至 SqliteManager。每次定时任务开始时，若在线则先尝试清空本地积压数据。

依赖组件	说明	版本要求
C++17	编译器支持（GCC 7.5+ / Clang 5+）	
Boost	Asio、Timer 等异步组件	1.70+
Eclipse Paho C++	MQTT 异步客户端	1.2.0+
jsoncpp	JSON 序列化/反序列化	1.9.0+
SQLite3	离线数据存储	3.25.0+
CMake	构建系统	3.12+
 
构建与安装
ba sh
# 克隆仓库
git clone https://github.com/your-org/edge-gateway.git
cd edge-gateway

# 配置并构建
mkdir build && cd build
cmake .. -DCMAKE_BUILD_TYPE=Release
make -j$(nproc)

# 运行
./edge-gateway
安装依赖（Ubuntu/Debian 示例）
bash
sudo apt install build-essential cmake \
    libboost-all-dev libpaho-mqtt-dev libpaho-mqttpp-dev \
    libjsoncpp-dev libsqlite3-dev
配置
所有运行时参数在 main.cpp 中通过 GatewayEngine::Config 结构体设置，可根据实际环境修改：

cpp
gateway::GatewayEngine::Config cfg;
cfg.modbus_ip          = "192.168.1.10";   // Modbus 设备 IP
cfg.modbus_port        = 502;              // Modbus TCP 端口
cfg.modbus_start_reg   = 0;                // 起始寄存器地址
cfg.modbus_reg_count   = 8;                // 每次读取的寄存器数量
cfg.deadband           = 5;                // 死区阈值（绝对值变化超过该值才上报）
cfg.device_id          = "plc-line-01";    // 设备标识
cfg.mqtt_topic_prefix  = "gateway";        // MQTT 主题前缀
cfg.backlog_flush_limit = 20;              // 每次定时器的最大积压发送条数
此外，MQTT 连接参数通过 MqttPublisher 构造函数传入：

cpp
auto mqtt = std::make_unique<gateway::MqttPublisher>(
    "tcp://localhost:1883",                 // broker URI
    "edge-gateway-01",                      // client ID
    1);                                     // QoS
Modbus 客户端的超时及重连参数：

cpp
auto modbus = std::make_shared<gateway::ModbusClient>(
    ioc,
    3000,   // TCP 连接超时（毫秒）
    2000,   // 单次读请求超时（毫秒）
    5000);  // 重连间隔（毫秒）

运行启动后，网关会：

连接 Modbus 设备并尝试连接 MQTT Broker。

每秒一次读取指定寄存器区域的数值。

将变化超过死区阈值的寄存器打包为 JSON，发送到主题 {mqtt_topic_prefix}/{device_id}/registers。

若 MQTT 离线，数据写入本地 offline.db；上线后按时间顺序回传。

示例输出
JSON 报文格式（紧凑型）：

json
{
  "device_id": "plc-line-01",
  "timestamp": "2025-03-24T08:30:01Z",
  "registers": [
    {"reg": 0, "value": 1234},
    {"reg": 3, "value": 567}
  ]
}
日志示例：

text
[MQTT] Connected — status: online
[Modbus] Connected to 192.168.1.10:502
[Main] Gateway running. Press Ctrl+C to stop.
[MQTT] Connection lost: ... — status: offline
...
[MQTT] Connected — status: online
[Engine] flushing 5 offline records…
停止网关
按 Ctrl+C 发送 SIGINT 信号，网关将优雅关闭定时器、断开网络连接并退出。

离线与补传机制
当 MqttPublisher::IsOnline() 返回 false 时，数据通过 SqliteManager::InsertData() 写入本地 SQLite 数据库，每条记录包含 UTC 时间戳和完整的 JSON 字符串。

每次定时循环开始时，若检测到在线，则调用 FlushBacklog() 读取最旧的 backlog_flush_limit 条记录，按顺序调用 Publish() 发送。

若发送过程中再次掉线，则未发送的记录重新插入数据库，等待下次机会。这种设计保证了先入先出的顺序，且不会因为一条消息失败而丢弃整批数据。

死区过滤原理
网关上电后首次读取的所有寄存器均被上报（因为初始存储值为 0，几乎总能触发阈值）。

之后每次读取，用当前值与上次存储值做差，绝对值大于 deadband 的寄存器被标记为变化。

仅变化寄存器的索引和值被序列化为 JSON，未变化的寄存器不会出现在报文中，极大压缩带宽。

项目结构
text
edge-gateway/
├── CMakeLists.txt
├── src/
│   ├── main.cpp                # 入口，组装组件
│   ├── GatewayEngine.h/cpp     # 核心引擎
│   ├── ModbusClient.h/cpp      # Modbus TCP 异步客户端
│   ├── MqttPublisher.h/cpp     # MQTT 发布者
│   └── SqliteManager.h/cpp     # SQLite 离线存储
└── README.md