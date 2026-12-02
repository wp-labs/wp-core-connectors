# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project aims to follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.13.0] - 2026-12-02

### Added

- **UDP sink**：从 `wp-connectors` 迁入纯 UDP 输出（`kind = "udp"` / builtin `udp_sink`），与 `tcp` 一样作为内建 sink 处理。配置 `addr`（必填，支持 IPv4/IPv6 字面量与域名）、`port`（默认 514）、`fmt`（默认 `raw`，可选 `json` / `csv` / `show` / `kv` / `proto` / `proto-text`）、`send_buffer_size`（默认 65536，合法范围 1..=64MiB）。每条消息一个独立 datagram，无 framing / TLS / 重连。`UdpFactory` 与 `TcpFactory` 一样需要调用方注册（wparse/wp-motor 的内建 factories 已包含）。
- UDP sink 实现 `sink_records_with_meta()`：把 `oml_name` 作为 `wp_oml_name` 字段追加，与 `tcp` / `syslog` / `file` sink 行为一致。

### Changed

- UDP sink 复用 `NetWriter::connect_udp_with()`：按目标地址族选本地绑定地址（IPv4 `0.0.0.0` / IPv6 `[::]`），并记录 peer/local 便于排障；`send_buffer_size` 改为尽力而为设置，平台拒绝时告警而不是构建失败。
- UDP 发送失败的错误文本带上 OS 原因（如 `udp send error: Message too long`），便于区分对端不可达与报文超长。

## [0.12.0] - 2026-11-26

### Added

- **TCP/TLS sink 新增 `max_connection_age_secs`**（wp-core-connectors#25）：连接存活超过指定秒数后，在下一次写入前先重建连接再写；重建走现有重连路径，会重新读取 `tls.cert` / `tls.key` / `tls.ca`，因此客户端证书轮换后无需重启进程。**TLS sink 不写时默认 24 小时（86400），纯文本默认关闭**；显式写 `0` 对两者都表示关闭；负数 / 非整数为配置错误。超龄重连带按寿命 10%、最多 5 分钟的随机抖动（避免多实例同步重连），重连前的优雅关闭有 2s 超时（避免对端不读时挂住发送路径）。仅对文本 `tcp` sink 生效，`protocol = "arrow"` 不适用。

## [0.11.5] - 2026-11-14

### Changed

- 适配新版 clippy 的 `needless_bool` 检查，无行为变化。

## [0.11.4] - 2026-11-14

### Fixed

- **TCP/TLS sink 在对端重启后不会自动重连**（warp-parse#374）：`NetWriter` 写失败（`tcp send error` / `tls send error`）后旧 socket 已不可用，但 `TcpSink` 之前只在外部维护线程调用 `reconnect()` 时才重建连接；`drop_when_error = true` 时 wp-motor 不会触发该路径，发送端会持续报错并累计丢弃，直到进程重启。现在 `TcpSink` 在传输层写失败后进入退避重连状态（1s 起、指数退避至 30s），下一次发送前自动重建 TCP/TLS 连接（含 codec），恢复后无需重启发送端；重连建连（含 TLS 握手）有 5s 超时，避免网络黑洞把发送路径挂住；链路已坏时 `stop()` 直接释放，不再因 close_notify / 排空失败而报错。新增 `NetWriter::is_broken()`，用于区分连接错误与 codec 编码错误（UDP 无连接语义，不置位）。
- **`syslog` TCP sink 无法恢复断链**：`SyslogSink::reconnect()` 之前是空实现，`syslog` + TCP + `drop_when_error` 同样会永久失败。现与 `TcpSink` 共用 `LinkRecovery`（退避重连 / 5s 建连超时 / 失效后 `stop()` 直接释放），UDP 保持无连接语义不变。
- **TCP/TLS 连接开启 keepalive**：空闲 30s 开始探测、间隔 10s，接收端异常消失（半开连接）时由内核探测失败促使后续读写报错，缩短发送端发现链路失效的窗口。

## [0.11.3] - 2026-10-28

### Fixed

- **`max_size` 字符串写法被模板默认值拦住**：内置文件型 connector 不再在 `default_params` 里给 `max_size = 0` / `roll_compress = "none"`，只保留在 `allow_override`。`merge_params` 要求覆盖值类型与默认值一致，默认成整数后 `max_size = "10MB"`（文档推荐写法）会被判为类型错误。不配默认值等价于不滚动。

## [0.11.2] - 2026-10-28

### Changed

- **升级 `wp-connector-utils 0.5.1`**：`zstd` 随之升到 0.14.3 / `zstd-safe` 8.2.0，修复 `RUSTSEC-2026-0391` / `0398` / `0403`（流复用、seekable 越界、旧格式解压未初始化内存）。codec 配置与行为不变。

## [0.11.1] - 2026-10-28

### Changed

- **`zip` 依赖 8.6 → 9.1**：滚动归档的 zip 写入改用已修复 `ZipArchive::extract` 相关公告（RUSTSEC-2026-0367 / 0368 / 0369）的 9.x，并且只启用 `deflate-flate2`（不再引入 zopfli）。本项目只用写入 API，但升级后下游 `cargo audit` 不再因此报警。

## [0.11.0] - 2026-10-28

### Added

- **文件 Sink 支持按容量滚动**：新增 `max_size`（单文件最大字节数，支持 `10MB` / `1GiB` 这类写法，`0` = 不限容量）与 `max_rolls`（保留的历史文件个数，默认 `3`）。写入前检查容量，超限时先滚动再写，历史文件依次为 `out.dat.1` / `.2` / `.3`，超出保留个数的最旧文件自动删除。滚动时会收尾压缩/加密流并为新文件重建编码器，因此每个历史文件都能独立解压解密。目前仅支持 `protocol = "txt"`（默认）。
- **滚动归档压缩**：新增 `roll_compress`（`none` / `gzip` / `zip`，默认 `none`，`true` 等价 `gzip`）。历史文件可归档为可直接解压的 `out.dat.1.gz` 或标准 `out.dat.1.zip`；压缩在阻塞线程执行，失败时自动回退为不压缩归档，不丢数据。
- 内置 `file_json_sink` / `file_proto_text_sink` / `file_proto_sink` / `file_kv_sink` / `file_raw_sink` 的默认参数新增 `max_size = 0` / `roll_compress = "none"`，并允许覆盖 `max_size` / `max_rolls` / `roll_compress`。

### Note

- 自建 connector 需把 `max_size` / `max_rolls` / `roll_compress` 加入 `allow_override` 才能覆盖。

## [0.10.2] - 2026-10-14

### Fixed

- **一条连接的半帧/长记录不再阻塞其它连接**（修复 TCP 源队头阻塞）：连接读取改为「非阻塞轮询 + 并发阻塞读」两路，某条连接上的半帧只挂起它自己。
- **有界读真正生效**：单次读按 `MAX_READ_BYTES` 夹取，避免大 backlog 下单次读把缓冲吹大（此前的容量守卫实际未生效）。
- **错误隔离 + 熔断**：单连接读/codec 错误只断开该连接、不影响其它连接；长期「只错不成」时熔断并上报，避免系统性故障被静默。
- **长度前缀更稳健**：`Len` 框架下超长/非法前缀立即断开；长度解析改用 checked 运算（32 位平台不溢出），并加单帧上限兜底。
- **EOF 尾行不丢**：`Line` 及 `Auto`（非长度前缀残余）在连接结束时交付末尾无换行的最后一条记录。
- **acceptor 不再被慢握手阻塞**：TLS 握手与分发移出 accept 循环（独立任务 + 并发上限），新连接即时接入、停止信号不被延迟。
- 多实例下 `close()` 只回收本实例的连接登记，不再清空共享 registry。

## [0.10.1] - 2026-10-12

### Fixed

- **补齐 `wf-connector-api` 0.3 → 0.4**：0.10.0 的 orion-error 0.9 世代升级漏掉了这条依赖（仍写 `^0.3`）。`wf-connector-api` 的 0.9 对齐是以 0.4 发布的，`^0.3` 消费方取不到，于是 `BatchSource` 边界会同时出现 0.8 与 0.9 两个 `StructError` 类型。本次对齐到 `^0.4`。

## [0.10.0] - 2026-10-12

### Changed
- **升级到 orion-error 0.9 世代**：`orion-error` 0.8 → 0.9、`orion_conf` 0.7 → 0.8（公共 API 兼容）。
- 依赖升级：`wp-connector-api` 0.13 → 0.14、`wp-connector-utils` 0.4 → 0.5、`wp-conf-base` 0.6 → 0.7、`wp-log` 0.4 → 0.5。消费方须一同升级以避免跨版本类型冲突。

## [0.9.3] - 2026-09-26

### Added

- **`tcp_src` 支持压缩/加密解码（`compression` / `encryption`）**：与 sink 侧对称，source 侧用 `build_decoder`（先解密后解压）把 codec 帧还原成明文再按 framing 分帧。新增 `StreamDecoder`（`src/sources/tcp/codec.rs`）：按 `magic + length` 边界切帧，半帧留在缓冲等下次读（`Decoder::decode` 只接受完整帧）；带 64 MiB 单帧上限防异常长度声明。
- 补充 source 侧 codec 单元测试（分帧边界/超限/坏头、SM4/AES/gzip/zstd/加密-only/压缩-only 往返、多帧、错误路径）与 sink↔source 端到端测试。

### Changed

- `CodecConfig` 新增 `build_decoder()`，与 `build_encoder()` 对称。
- `TcpSourceSpec` / `TcpSource` / `TcpConnection` / `BatchBuilder` 贯穿 codec 配置；`drain_messages` 在分帧前先解码。
- `tcp_src` 的 connector 定义新增 `compression` / `encryption` 可覆盖字段。

## [0.9.2] - 2026-09-25

### Added

- **tcp / file sink 压缩与加密（`compression` / `encryption`）**：`tcp`（含 `arrow`）与 `file` sink 新增两个子配置，复用 `wp-connector-utils` 的 `codec`（先压缩后加密、自描述帧头、GCM 认证）：
  - `[params.compression] enabled = true, algo = "gzip"|"zstd", level = 3`
  - `[params.encryption] enabled = true, algo = "aes-256-gcm"|"sm4-gcm", key = "<hex>"`
  写入路径在底层传输前 `encode`，关闭时 `finish` 冲刷压缩尾块（< 64KiB 的末段数据不丢）。

### Changed

- `NetWriter` 增加可选 `codec`（`with_codec`），并在 `shutdown` 前冲刷 codec 尾块。
- `tcp` / `file` 的 connector 定义新增 `compression` / `encryption` 可覆盖字段。

### Dependencies

- 升级 `wp-connector-utils` `0.4` → `0.4.1`（补齐 `Encoder`/`Decoder` 的 `Sync` 上界，使 codec 可被持有在 `Send + Sync` 的 sink 结构体里）。

## [0.9.1] - 2026-09-23

### Added

- **TCP 安全传输（TLS）**：主 `tcp` source（server）与 `tcp` sink（client，含 `arrow`）支持 `tls = { enabled, cert, key, ca, server_name, insecure }` 子配置；基于 `rustls` + `tokio-rustls`（ring），支持双向认证（`ca`）与跳过校验（`insecure`）。客户端 `ca` 缺省时回落**系统原生信任库**（`rustls-native-certs`），公网/公共 CA 场景无需显式配 `ca`。TLS 握手带 10s 超时，避免慢客户端阻塞 accept 循环。关联 wp-labs/wp-core-connectors#23。

### Changed

- `syslog` source/sink 适配新增的 `Transport::Tls` 分支，行为不变（syslog 的 TLS 后续单独接入）。
- 客户端 `tls` 子配置现在严格拒绝未知字段（如 `cert_`/`insecuree` 拼写错误直接报错，不再静默忽略）。

### Fixed

- 修复客户端 `insecure = true` + `cert`/`key`（mTLS）时客户端证书被静默丢弃的问题：现在两条路径都会应用客户端证书；`cert`/`key` 只给其一（直接构造）也会报错而非静默降级。

### Documentation

- README 增加 TCP TLS 配置说明（中英）。

### Dependencies

- `rustls`：`0.23`（新增，ring / std / tls12）
- `tokio-rustls`：`0.26`（新增，ring / tls12）
- `rustls-native-certs`：`0.8`（新增，客户端缺省信任库）
- `rcgen`：`0.13`（dev-dependency，新增，测试自签证书）

## [0.9.0] - 2026-09-19

### ⚠️ BREAKING CHANGES

- 依赖 `arrow` 59 → 60：arrow 类型在本 crate 的公开 API 里（`decode_arrow_ipc_batches(...) -> SourceResult<Vec<RecordBatch>>` 等），Cargo 把「公开 API 中出现的依赖大版本」视为公开 API 的一部分 —— 消费方必须**同一次**一起升到 arrow 60，否则依赖图里两份 arrow 会让 `RecordBatch` 变成两个不同类型、编译期直接失败。
- 依赖 `wp-model-core` 0.9 → 0.10：上游把整数类型正名（`Value::Digit` → `Value::Int`、`DataType::Digit` → `DataType::Int`、`from_digit` → `from_int`、serde 名 `"digit"` → `"int"`）。本 crate 不直接匹配 `model::Value` 变体，但 `RawData` / `DataRecord` 等公开签名里的类型来自该 crate，故对消费方仍是破坏性的。
- 依赖升级连带：`wp-connector-api` 0.12 → 0.13、`wp-connector-utils` 0.2 → 0.3、`wf-connector-api` 0.2 → 0.3、`wp-conf-base` 0.5 → 0.6、`wp-data-fmt` 0.9 → 0.10、`base64` 0.22 → 0.23。
- 版本 `0.8.4` → `0.9.0`。

### Changed

- **JSON sink 输出变化（来自 `wp-data-fmt` 0.10）**：JSON 格式化中 **Obj 内嵌**的语义类型（`Email` / `Url` / `IpNet` / `Domain` / `IdCard` / `MobilePhone` / `Hex` / `Symbol` / `Ignore`）此前被输出为 `null`，现在按其 `Display` 输出为字符串。这是修复（原先静默丢值），但走 JSON sink、且记录里有对象字段内含这些语义类型时输出内容会变 —— 下游若有对拍/快照解析需同步。
- README 补齐徽章：crates.io / CI / codecov / crates.io 下载量 / License / Rust Edition。

### Fixed

- 测试代码两处 `Field::from_digit(...)` → `Field::from_int(...)`（`src/sinks/tcp.rs`），适配 `wp-model-core` 0.10 的改名；lib 本体无需改动。

### Dependencies

- `arrow`：`59` → `60`
- `wp-model-core`：`0.9` → `0.10`
- `wp-connector-api`：`0.12` → `0.13`
- `wp-connector-utils`：`0.2` → `0.3`
- `wf-connector-api`：`0.2` → `0.3`
- `wp-conf-base`：`0.5` → `0.6`
- `wp-data-fmt`：`0.9` → `0.10`
- `base64`：`0.22` → `0.23`

## [0.8.4] - 2026-09-07

### Fixed

- **TCP Source**: 修复 v0.8.3“有界读”改用 staging buffer + 拷贝导致的 TCP 高吞吐回退。
  v0.8.2 直读 `try_read_buf` 到连接级 BytesMut（零拷贝）在 parse_to_blackhole 压测约
  50.6万/s；v0.8.3 改为 256KiB staging + `extend_from_slice` 后跌到约 19.4万/s
  （CPU 不降反升）。现改为**有界直读**：读前保证 ≥256KiB 空闲容量再 `try_read_buf`，
  既保留“buffer 不涨到 GB 级”（见 [0.8.3] EINVAL 防护）又恢复零拷贝热路径，
  复测回到约 50.6万/s（CPU ~161%）。新增回归测试
  `direct_bounded_read_no_loss_order_and_buffer_ceiling`：大 backlog 跨批切分下
  无丢失、顺序保持、buffer 峰值 < 全量积压。

## [0.8.3] - 2026-08-15

### Fixed

- **TCP Source**: 修复 macOS 下 `read()` EINVAL (os error 22) 导致连接中断的问题。
  `try_read_buf` 无界读入 BytesMut——下游处理慢（规则重负载）时 source 被背压拖住、
  socket 积压，一次读入数 GB → buffer 涨到 1.4GB → macOS `read()` 对超大 buffer 返回
  EINVAL → 连接断开。`try_read_batch`/`read_batch` 改为**有界读**（每次 ≤256KB，
  `MAX_READ_BYTES` staging buffer + `extend_from_slice`），buffer 不再无界增长。
  修复前小帧（200KiB）+ 慢规则场景 100M 事件 0 送达；修复后完整处理（Q2 200KiB 帧
  EPS ~4.5M）。新增回归测试 `bounded_read_keeps_buffer_bounded_under_backlog_burst`
  （首次读有界 + 无丢失 + buffer 不占满 backlog）。

## [0.8.2] - 2026-08-11

### Fixed

- **TCP Source**: 修复连接 EOF 时丢弃缓冲区内未处理帧的问题。`try_read_batch`/`read_batch`
  在 socket EOF 时直接返回 `Closed`，但 `drain_messages` 会因 batch 字节/容量上限提前 break，
  把连接尾部帧（大帧后面的较小帧）留在 buffer——关闭时这些事件被静默丢弃，
  持续流（sustain）输入丢 ~5-6%。现在 EOF 时先把剩余缓冲帧与 pending 事件 drain 成
  batch 返回 `Produced`，下一轮读到空才关闭。实测 sustain 1M 事件从 94% 送达（~97s）
  提升到 100%（~32s）。

## [0.8.0] - 2026-08-04

### ⚠️ BREAKING CHANGES

- 依赖升级：`wp-model-core` 0.8 → 0.9（上游新增 `Value::BigUint` / `DataType::BigInt` 变体）、`wp-connector-api` 0.11 → 0.12、`wp-connector-utils` 0.1 → 0.2、`wp-data-fmt` 0.2 → 0.9

### Changed

- **TCP Source**: 移除 `ConnectionGuard` drop 时的噪音 requeue 警告日志（断线重连不再刷无关 warn）
- **TCP Sink**: 修复 clippy 警告

## [0.7.0] - 2026-06-26

### Added

- 依赖 `wp-connector-utils` v0.1.0：Arrow IPC 编解码、WireFormat、NDJSON 转换、BatchMeta 处理等共享逻辑统一移入
- `AsyncRecordSink::sink_records_with_meta` 实现：`TcpArrowSink` 用 `oml_name` 作 frame tag，`FormattedFileSink`/`TcpSink`/`SyslogSink` 注入 `wp_oml_name` 字段
- `ArrowFileSink` framed 模式支持从 `BatchMeta.oml_name` 更新输出 tag

### Changed

- **arrow_conv 模块迁移至 `wp-connector-utils::arrow`**：
  - `encode_batch_ipc_stream` / `encode_ipc_frame` / `encode_ipc_frame_multi` → 委托到共享 crate
  - `infer_arrow_schema` / `infer_schema_from_record` → 重导出
  - `data_record_to_batch` / `data_records_to_batch` → 重导出
  - 删除本地 `batch.rs` / `schema.rs`
- **`sources/batch/arrow.rs`**：`WireFormat` 重导出 + decode 薄 wrapper
- **`sources/batch/ndjson.rs`**：重导出自 `wp_connector_utils::ndjson`

### Documentation

- CHANGELOG 补全 v0.5.7~v0.7.0 条目

## [0.5.7] - 2026-06-26

### Fixed

- Box `ArrowFileWriter::Stream` 变体，修复 clippy `large_enum_variant` 警告

### Changed

- TCP sink 实现 `reconnect` 并支持可配置输出格式

## [0.5.5] - 2026-06-21

### Changed

- `TcpArrowSink` 暴露 `encode_batch_payload`、`send_payload` 为 `pub`，新增 `encode_batch_payload_with_tag` 方法支持多流 tag 复用同一连接

## [0.5.4] - 2026-06-19


## [0.5.3] - 2026-06-18

### Added

- Sink 支持 `data_format` 参数（`arrow_ipc` / `arrow_framed`）：`TcpArrowSink`、`ArrowFileSink` 均接入，`TcpFactory`、`FileFactory` 严格校验未知值
- `encode_ipc_frame` / `encode_ipc_frame_multi` 共享编码函数集中到 `sinks/arrow_conv/mod.rs`，TCP 和 File Arrow sink 共用
- `ArrowFileSink::with_format` 构造器：framed 模式下 batch 缓存在内存，`stop()` 时编码为单个 wp_arrow frame 原子写入
- `ArrowFileWriter` 内部枚举分派 stream / framed 两种写入模式
- `encode_batch_ipc_stream` 移入 `arrow_conv` 模块，`TcpArrowSink::encode_batch_payload` 统一按格式分派

### Changed

- `ArrowFileSink` 重构：`ensure_writer` → `ensure_schema` + `write_stream_batch` 辅助方法
- `stop()` 中 framed 路径统一使用 `encode_ipc_frame_multi`，消除空/非空分支重复
- `TcpArrowSink` 中本地 `encode_ipc_frame` / `encode_batch_ipc_stream` 移入共享 `arrow_conv` 模块

### Fixed

- `ArrowFileSink::stop()` framed 模式空 batches 不执行 `fsync` 的问题

### Documentation

- `ArrowFileSink::with_format` 文档标注 framed 模式数据仅在 `stop()` 时写盘，进程崩溃可能丢数据

## [0.5.2] - 2026-06-18

### Documentation

- README（中英双语）与 `TCP_SOURCE_DESIGN.md` 完善 `data_format` 使用文档（WireFormat 变体映射、校验、共享解码层、TOML 配置示例）

## [0.5.1] - 2026-06-18

### Added

- Source 支持 `data_format` 参数（`ndjson` / `arrow_ipc` / `arrow_framed`）：`FileSourceSpec`、`TcpSourceSpec`、builtin 定义（`file_src`/`tcp_src`）均接入，严格校验未知值
- `WireFormat` 枚举集中到 `sources/batch/arrow.rs`，TCP/File batch source 共享解码逻辑；移除了此前重复的 `payload_to_bytes`
- `BinaryFileSource`（生产）与 `SimpleBinaryFileSource`（测试）：整文件二进制读取，支持 Arrow IPC / framed 格式文件
- `decode_arrow_ipc_batches` / `decode_arrow_framed_batches`：Arrow 字节 → `RecordBatch`
- `ArrowFramed` 解码：`TcpBatchSource` 从仅支持 NDJSON/ArrowStream 扩展为支持三种格式

### Changed

- `TcpBatchSource` / `FileBatchSource::convert_batch` 按 `WireFormat` 分派解码路径
- `FileSourceFactory::build` 非 NDJSON 格式自动路由到 `BinaryFileSource`；Arrow 文件不做文件内字节范围分片（`instances` 不生效）

### Documentation

- README（中英双语）新增 "Source 数据格式（`data_format`）" 章节（含 `WireFormat` 变体映射、严格校验、共享解码层、schema 处理、TOML 配置示例）
- `TCP_SOURCE_DESIGN.md` 补充 `data_format` 解码说明与配置示例

## [0.5.0] - 2026-06-13

### Added

- Arrow 类型映射全覆盖：35 个 DataType 变体全部显式映射（Port→Int32, Hex/Base64→Binary, 其余→Utf8）
- `format_utf8_value`：Obj/Array 序列化为 JSON
- `to_raw_bytes`：Hex 值提取原始字节用于 Binary 列
- `infer_schema_from_record` 过滤 Ignore 字段
- Arrow source 测试：typed columns roundtrip、empty stream

### Changed

- `arrow_conv.rs` 拆分为 `arrow_conv/{mod,schema,batch}.rs`

## [0.4.1] - 2026-06-19

### Fixed

- Syslog UDP sink `sink_str_batch` 修复：UDP 每条消息必须是独立数据报，先前合并多消息为一次 `send()` 超过 65535 字节导致 `EMSGSIZE` 错误；现按传输类型分叉——TCP 保持合并 buffer 一次 `write()`，UDP 逐条 `send()`


## [0.4.0] - 2026-06-19

### Added

- Syslog TCP source 支持 `instances` 多实例：`SyslogSourceSpec` 新增 `instances` 字段（默认 1，范围 [1, 16]）；factory TCP 分支改为循环建 N 个 `TcpSyslogSource` reader，共享 `connection_registry`，acceptor 传 N 个 `reg_tx` 实现连接 round-robin 分发
- Syslog source builtin def 增加 `instances` 参数（默认 `1`）到 `default_params` 和 `allow_override`

### Changed

- Migrate all sink constructor and config-parsing functions from `anyhow::Result` to
  `SinkResult` (`StructError<SinkReason>`), eliminating `anyhow::Error` from sink
  production code paths
- Enable `orion-error`'s `anyhow` feature so `anyhow::Error` implements
  `UnstructuredSource`, allowing `.source_err()` on `anyhow::Result<T>` directly
- Replace `SinkReason::resource_error().to_err().with_detail(e.to_string())` with
  `.source_err(SinkReason::Sink, "...")` (for `anyhow`/`io` errors) or
  `.source_raw_err(SinkReason::Sink, "...")` (for third-party `StdError` types),
  preserving original error sources instead of stringifying them
- Replace `anyhow::bail!`/`anyhow::anyhow!` in config validation functions
  (`from_resolved`, `parse_fields_from_params`, `parse_target`,
  `syslog_conf_from_spec`) with `SinkReason::core_conf().to_err().with_detail(...)`,
  returning structured config errors directly
- Remove redundant `.map_err(|e| SinkReason::core_conf().to_err().with_detail(...))`
  wrappers from factory `validate_spec`/`build` methods now that parsing functions
  return `SinkResult` natively

### Removed

- Remove `type AnyResult<T> = anyhow::Result<T>` type aliases from all sink modules

## [0.3.6] - 2026-06-13

### Added

- Arrow sink 支持类型化字段：schema 从 DataRecord 自动推断真实类型（Bool→Boolean, Digit→Int64, Float→Float64, Time→Timestamp, 其余→Utf8）

## [0.3.5] - 2026-06-13

### Changed

- Arrow sink 不再依赖外部传入 `fields`，schema 从首条 DataRecord 自动推断

## [0.3.4] - 2026-06-13

### Changed

- 所有 sink def 的 `allow_override` 增加 `"protocol"` 参数

## [0.3.3] - 2026-06-12

### Added

- Arrow output for file and TCP sinks via `protocol = "arrow"` parameter in `FileFactory` and `TcpFactory`.
- Arrow file sinks support append mode and optional `sync` fsync for durability.
- Arrow TCP sink supports automatic reconnect with exponential backoff.

### Changed

- Arrow sink configuration consolidated under `protocol` dispatch (`"arrow"` / `"txt"`).

### Fixed

- Invalid `protocol` values now produce a clear configuration error instead of silently defaulting to text mode.

### Removed

- `arrow-file`, `arrow-file-std`, and `arrow-ipc` factory kinds. Use `kind = "file"` or `kind = "tcp"` with `protocol = "arrow"` instead.

## [0.3.2] - 2026-06-11

### Added

- Add `wf-connector-api` dependency for Arrow-native `BatchSource` trait support
- Add `sources/batch/` module with `BatchSource` implementations for CEP engines:
  - `FileBatchSource` — wraps any `wp_connector_api::DataSource` and converts NDJSON output to Arrow `RecordBatch`
  - `TcpBatchSource` — supports both NDJSON and Arrow IPC wire formats
  - `ndjson_to_record_batch()` — NDJSON → Arrow columnar conversion (Utf8 / Int64 / Float64 / Boolean / Timestamp)
  - `decode_arrow_ipc()` — Arrow IPC stream decoder
  - Shared `payload_to_string/bytes` extractors and `wp_error_to_wf` error mapping
- Add `SimpleFileSource` — lightweight line-by-line file reader implementing `DataSource`
- Add comprehensive tests (13 cases): NDJSON type handling, file lifecycle, TCP Arrow IPC round-trip, empty/null/missing/invalid inputs

## [0.2.0] - 2026-04-30

### Added

- Add built-in `file`, `syslog`, and `tcp` source connector implementations under `src/sources`
- Add source-side unit coverage for file wildcard ordering, syslog header handling, and TCP source lifecycle/framing behavior

### Changed

- Expand the crate boundary from sink-only runtimes to core connector runtimes for both sources and sinks
- Keep builtin source definitions and source factory registration in the same crate as the concrete source implementations
- Migrate from deprecated `orion_conf::ErrorOwe` to `ErrorOweBase` with explicit
  reason types; replace `ErrorWith::with()`/`want()` with `with_context()`/`doing()`
- Fix `ErrorOweBase` and `ToStructError` import paths for orion-error 0.7.2
- Bump orion-error to 0.7, orion_conf to 0.6, wp-connector-api to 0.9

## [0.1.3] - 2026-03-29

### Changed

- Lower the default TCP reader batch queue capacity from `64` to `32` so reader-side backpressure is applied earlier under sustained input load

### Fixed

- Bound per-connection TCP pending backlog by bytes to stop reader-side buffered messages from growing without limit under downstream backpressure
- Add TCP regression coverage for pending-byte capped draining behavior

## [0.1.1] - 2026-03-10

### Added

- Add `arrow-file-std` sink support for writing standard Arrow IPC files readable by Arrow `FileReader`
- Add builtin connector definition `arrow_file_std_sink`
- Add test coverage for standard Arrow file writing and multi-batch round trips
- Add README configuration examples for both framed and standard Arrow file sinks

### Changed

- Clarify in README that `arrow-file` is the existing custom length-prefixed framed Arrow IPC format
- Keep `arrow-file` backward compatible while introducing `arrow-file-std` for standards-based file exchange

### Fixed

- Box the large `NetWriter` field in `arrow_ipc` connection state to satisfy `cargo clippy --all-targets --all-features -- -D warnings`

## [0.1.0] - 2026-03-10

### Added

- Add `README.md` with crate overview, module layout, builtin connector coverage, and minimal usage guidance
- Add `CHANGELOG.md` to track future project changes
- Add `LICENSE` with the Apache License 2.0 text
- Add standalone crate package metadata and explicit dependency versions in `Cargo.toml` so the crate can build outside the `wp-motor` workspace
- Add regression tests for syslog sink spec parsing, covering default `port`/`protocol`, `app_name` fallback, and invalid parameter validation
- Add registry tests to lock duplicate source and sink factory registration behavior

### Changed

- Decouple `wp-core-connectors` from `wp-conf` by using connector definitions and provider traits directly from `wp-connector-api`
- Replace the syslog sink's dependency on `wp-conf` config models with local runtime spec parsing from `ResolvedSinkSpec`
- Keep connector runtime registration and builtin definitions self-contained for external consumers

### Fixed

- Return explicit errors for `arrow-ipc` sends during disconnect/backoff windows instead of silently reporting success
- Reject unsupported raw input paths on Arrow sinks rather than dropping data silently
- Resolve file and arrow-file output paths against `SinkBuildCtx.work_root` and shard filenames for multi-replica builds
- Preserve the first registered factory for duplicate connector kinds and emit diagnostics instead of silently overriding
- Handle raw byte payloads in TCP and syslog sinks consistently with string payload handling


[Unreleased]: https://github.com/wp-labs/wp-core-connectors/compare/v0.9.0...HEAD
[0.9.0]: https://github.com/wp-labs/wp-core-connectors/compare/v0.8.4...v0.9.0
[0.8.4]: https://github.com/wp-labs/wp-core-connectors/compare/v0.8.3...v0.8.4
[0.8.3]: https://github.com/wp-labs/wp-core-connectors/compare/v0.8.2...v0.8.3
[0.8.2]: https://github.com/wp-labs/wp-core-connectors/compare/v0.8.0...v0.8.2
[0.8.0]: https://github.com/wp-labs/wp-core-connectors/compare/v0.7.1...v0.8.0
[0.7.0]: https://github.com/wp-labs/wp-core-connectors/compare/v0.5.7...v0.7.0
[0.5.7]: https://github.com/wp-labs/wp-core-connectors/compare/v0.5.5...v0.5.7
[0.5.5]: https://github.com/wp-labs/wp-core-connectors/compare/v0.5.4...v0.5.5
[0.5.4]: https://github.com/wp-labs/wp-core-connectors/compare/v0.5.3...v0.5.4
[0.5.3]: https://github.com/wp-labs/wp-core-connectors/compare/v0.5.2...v0.5.3
[0.5.2]: https://github.com/wp-labs/wp-core-connectors/compare/v0.5.1...v0.5.2
[0.5.1]: https://github.com/wp-labs/wp-core-connectors/compare/v0.5.0...v0.5.1
[0.5.0]: https://github.com/wp-labs/wp-core-connectors/compare/v0.3.6...v0.5.0
[0.4.1]: https://github.com/wp-labs/wp-core-connectors/compare/v0.4.0...v0.4.1
[0.4.0]: https://github.com/wp-labs/wp-core-connectors/compare/v0.2.0...v0.4.0
[0.3.6]: https://github.com/wp-labs/wp-core-connectors/compare/v0.3.5...v0.3.6
[0.3.5]: https://github.com/wp-labs/wp-core-connectors/compare/v0.3.4...v0.3.5
[0.3.4]: https://github.com/wp-labs/wp-core-connectors/compare/v0.3.3...v0.3.4
[0.3.3]: https://github.com/wp-labs/wp-core-connectors/compare/v0.3.2...v0.3.3
[0.3.2]: https://github.com/wp-labs/wp-core-connectors/compare/v0.3.0...v0.3.2
[0.3.0]: https://github.com/wp-labs/wp-core-connectors/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/wp-labs/wp-core-connectors/releases/tag/v0.2.0
[0.1.3]: https://github.com/wp-labs/wp-core-connectors/releases/tag/v0.1.3
[0.1.1]: https://github.com/wp-labs/wp-core-connectors/releases/tag/v0.1.1
[0.1.0]: https://github.com/wp-labs/wp-core-connectors/releases/tag/v0.1.0
