# UDP Sink 迁移设计

日期：2026-12-02  
状态：已确认，待写实现计划  
来源：`wp-connectors` 的 `src/udp/`  
目标：`wp-core-connectors` 的 `src/sinks/udp.rs`（按 TCP sink 的组织方式）

## 目标

把 `wp-connectors` 里的纯 UDP sink 迁到 `wp-core-connectors`。对外行为和配置与源实现对齐，代码结构对齐本仓库现有的 TCP sink（`SinkFactory` + `SinkDefProvider` + `builtin` 目录）。本次不改 `wp-connectors`。

## 非目标

- framing、TLS、codec、LinkRecovery、限速
- OML / `sink_records_with_meta`
- 改动 `NetWriter::connect_udp` 或 syslog 的 UDP 传输
- 从 `wp-connectors` 删除或改为 re-export
- 单独新增 `tests/` 集成测试目录

## 架构

| 项 | 决定 |
|------|----------|
| 文件 | 新增单文件 `src/sinks/udp.rs`（形状仿 `tcp.rs`，复杂度不跟） |
| 导出 | `src/sinks/mod.rs` 增加 `pub mod udp` |
| 规格 | `UdpSinkSpec::from_resolved(&ResolvedSinkSpec)` |
| 运行时 | `UdpSink` 持有独立 `tokio::net::UdpSocket`（不走 `NetWriter`） |
| 工厂 | `UdpFactory`：`kind = "udp"`，`build` 返回 `SinkHandle` |
| 目录 | builtin id 为 `udp_sink`；`SinkDefProvider` 使用 `builtin::sink_def("udp_sink")` |
| 注册 | 由调用方 `register_sink_factory(UdpFactory)`（与 `TcpFactory` 相同）；README 示例补一行 |

传输层不复用 `NetWriter`，这样 `send_buffer_size` 可配置，且不会改到 syslog UDP 现有的 4MB 硬编码缓冲。

## 组件

### `UdpSinkSpec`

- 字段：`addr: String`、`port: u16`、`send_buffer_size: usize`
- 解析规则：
  - `addr`：必填字符串
  - `port`：可选，默认 `514`；若填写必须在 `1..=65535`
  - `send_buffer_size`：可选，默认 `65536`
- 辅助方法：`target_addr()` → `"{addr}:{port}"`

### `UdpSink`

- 字段：`socket`、`target`、`sent_cnt`
- `connect`：
  1. bind 临时地址 `0.0.0.0:0`
  2. `socket2::SockRef::set_send_buffer_size(send_buffer_size)`
  3. `connect(target)`
- 实现的 trait：
  - `AsyncCtrl`：`stop` / `reconnect` 为空操作
  - `AsyncRecordSink`：`Raw::fmt_record` 后走 `sink_str`；batch 按记录循环
  - `AsyncRawDataSink`：每次 `sink_str` / `sink_bytes` 发一个 datagram；batch 按条循环
- 日志：connect 成功打 target；首次发送打 preview（字符串截断 64 字符）

### `UdpFactory`

- `validate_spec` / `build` 走 `UdpSinkSpec::from_resolved` + `UdpSink::connect`
- 忽略 `SinkBuildCtx.rate_limit_rps`（与源实现一致）
- `sink_def()` → builtin `udp_sink`

### Builtin `udp_sink`

```text
id: udp_sink
kind: udp
origin: builtin:udp_sink
default_params:
  addr = "127.0.0.1"
  port = 514
  send_buffer_size = 65536
allow_override:
  addr, port, send_buffer_size, protocol
```

`protocol` 只是为了满足现有约束：每个 sink def 都必须允许覆盖 `protocol`。UDP 本身不读取、不解释该字段。

## 数据流

```text
TOML type=udp
  → UdpFactory::build
  → UdpSinkSpec::from_resolved
  → UdpSink::connect
  → SinkHandle

运行时：
  sink_record  → Raw 格式化 → sink_str → socket.send（1 个 datagram）
  sink_str / sink_bytes → socket.send（1 个 datagram）
  *_batch → 每条发送一次
```

## 错误处理

| 场景 | 处理 |
|------|----------|
| 配置缺失或非法 | `SinkReason::core_conf()`，附 detail |
| bind / 设缓冲 / connect / send I/O 失败 | `.source_err(SinkReason::Sink, "...")` |
| 控制面 | `stop` / `reconnect` 返回 `Ok(())` |

不标记 broken socket，也不做重连退避（无连接语义的 UDP）。

## 测试

在 `udp.rs` 内写 `#[cfg(test)]`，builtin 侧可补一条小断言：

1. Spec 默认值与校验（port 默认 514、自定义 port、缺 addr、非法 port、send buffer 默认/自定义）
2. Factory `kind == "udp"`
3. 本机 UDP echo：str / bytes / batch → 一条消息一个 datagram
4. Builtin：能查到 `udp_sink`；`allow_override` 包含 `addr`、`port`、`send_buffer_size`、`protocol`

## 改动文件

- `src/sinks/udp.rs`（新增）
- `src/sinks/mod.rs`（导出）
- `src/builtin.rs`（`udp_sink` 定义 + 可选测试）
- `README.md`（示例里注册 `UdpFactory`）
- `Cargo.toml`：不新增依赖（`socket2` 已有）

## 完成标准

- 配置与发送语义与 `wp-connectors` 的 UDP sink 对齐
- 工厂 / builtin 注册方式对齐本仓库 TCP sink
- 上述单元测试通过
- 不改 `wp-connectors`
