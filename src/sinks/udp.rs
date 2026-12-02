use std::net::{IpAddr, SocketAddr};

use async_trait::async_trait;
use orion_error::conversion::{SourceErr, ToStructError};
use wp_connector_api::{
    AsyncCtrl, AsyncRawDataSink, AsyncRecordSink, BatchMeta, ConnectorDef, SinkBuildCtx,
    SinkDefProvider, SinkFactory, SinkHandle, SinkReason, SinkResult, SinkSpec as ResolvedSinkSpec,
};
use wp_data_fmt::{FormatType, RecordFormatter};
use wp_model_core::model::fmt_def::TextFmt;

use crate::builtin;
use crate::net::transport::NetWriter;

/// `send_buffer_size` 默认值（字节）。
const DEFAULT_SEND_BUFFER_SIZE: usize = 65536;
/// `send_buffer_size` 上限：超出平台 `SO_SNDBUF` 能力会让 setsockopt 直接 EINVAL，
/// 这里先按配置错误挡掉，避免构建期拿到不可读的 OS 错误。
const MAX_SEND_BUFFER_SIZE: usize = 64 * 1024 * 1024;
/// 允许的文本输出格式，与 `tcp` / `file` sink 的 `fmt` 取值保持一致。
const TEXT_FMTS: &[&str] = &["json", "csv", "show", "kv", "raw", "proto", "proto-text"];

#[derive(Clone, Debug)]
struct UdpSinkSpec {
    addr: String,
    port: u16,
    send_buffer_size: usize,
    fmt: TextFmt,
}

impl UdpSinkSpec {
    fn from_resolved(spec: &ResolvedSinkSpec) -> SinkResult<Self> {
        let addr = spec
            .params
            .get("addr")
            .and_then(|v| v.as_str())
            .ok_or_else(|| {
                SinkReason::core_conf()
                    .to_err()
                    .with_detail("udp.addr must be a string")
            })?;
        if let Some(i) = spec.params.get("port").and_then(|v| v.as_i64())
            && !(1..=65535).contains(&i)
        {
            return Err(SinkReason::core_conf()
                .to_err()
                .with_detail("udp.port must be in 1..=65535"));
        }
        let port = spec
            .params
            .get("port")
            .and_then(|v| v.as_i64())
            .unwrap_or(514) as u16;
        // 只接受正整数：`as usize` 会把负数变成天文数字，交给 setsockopt 只会得到
        // 一个不可读的 OS 错误；0 同样会被平台拒绝。
        let send_buffer_size = match spec.params.get("send_buffer_size") {
            None => DEFAULT_SEND_BUFFER_SIZE,
            Some(v) => match v.as_u64() {
                Some(n) if (1..=MAX_SEND_BUFFER_SIZE as u64).contains(&n) => n as usize,
                _ => {
                    return Err(SinkReason::core_conf().to_err().with_detail(format!(
                        "udp.send_buffer_size must be an integer in 1..={MAX_SEND_BUFFER_SIZE}"
                    )));
                }
            },
        };
        let fmt = match spec.params.get("fmt") {
            None => TextFmt::Raw,
            Some(v) => {
                let raw = v.as_str().ok_or_else(|| {
                    SinkReason::core_conf()
                        .to_err()
                        .with_detail("udp.fmt must be a string")
                })?;
                if !TEXT_FMTS.contains(&raw) {
                    return Err(SinkReason::core_conf().to_err().with_detail(format!(
                        "udp.fmt must be one of {TEXT_FMTS:?} (got '{raw}')"
                    )));
                }
                TextFmt::from(raw)
            }
        };
        Ok(Self {
            addr: addr.to_string(),
            port,
            send_buffer_size,
            fmt,
        })
    }

    fn target_addr(&self) -> String {
        match self.addr.parse::<IpAddr>() {
            Ok(IpAddr::V6(_)) => format!("[{}]:{}", self.addr, self.port),
            _ => format!("{}:{}", self.addr, self.port),
        }
    }

    /// 解析目标地址：支持 IPv4/IPv6 字面量与域名，取首个可用地址。
    ///
    /// 由调用方先解析成 `SocketAddr`，再交给 [`NetWriter`]，这样地址族（`0.0.0.0` /
    /// `[::]`）交给传输层决定，避免 IPv4 socket 连 IPv6 目标时拿到 EINVAL。
    async fn resolve_target(&self) -> SinkResult<SocketAddr> {
        let target = self.target_addr();
        let mut addrs = tokio::net::lookup_host((self.addr.as_str(), self.port))
            .await
            .source_err(SinkReason::Sink, format!("udp sink resolve {target}"))?;
        addrs.next().ok_or_else(|| {
            SinkReason::Sink
                .to_err()
                .with_detail(format!("udp sink target resolved to no address: {target}"))
        })
    }
}

pub struct UdpSink {
    writer: NetWriter,
    target: String,
    fmt: TextFmt,
    sent_cnt: u64,
}

impl UdpSink {
    async fn connect(spec: &UdpSinkSpec) -> SinkResult<Self> {
        let target = spec.target_addr();
        let peer = spec.resolve_target().await?;
        let writer = NetWriter::connect_udp_with(&peer.to_string(), Some(spec.send_buffer_size))
            .await
            .source_err(SinkReason::Sink, format!("udp sink connect {target}"))?;
        log::info!(
            "udp sink connected: target={} peer={} send_buffer_size={}",
            target,
            peer,
            spec.send_buffer_size
        );
        Ok(Self {
            writer,
            target,
            fmt: spec.fmt,
            sent_cnt: 0,
        })
    }
}

#[async_trait]
impl AsyncCtrl for UdpSink {
    async fn stop(&mut self) -> SinkResult<()> {
        // UDP 无连接语义，也没有需要冲刷的编码器尾部，直接释放即可。
        Ok(())
    }

    async fn reconnect(&mut self) -> SinkResult<()> {
        // UDP 无连接语义：报文发送错误按瞬时错误处理（如对端未监听时的
        // ECONNREFUSED 会被内核消费掉，下一次发送即可成功），不需要重建 socket。
        Ok(())
    }
}

#[async_trait]
impl AsyncRecordSink for UdpSink {
    async fn sink_record(&mut self, data: &wp_model_core::model::DataRecord) -> SinkResult<()> {
        let output = FormatType::from(&self.fmt).fmt_record(data);
        AsyncRawDataSink::sink_str(self, output.as_str()).await
    }

    async fn sink_records(
        &mut self,
        data: Vec<std::sync::Arc<wp_model_core::model::DataRecord>>,
    ) -> SinkResult<()> {
        for record in data {
            self.sink_record(&record).await?;
        }
        Ok(())
    }

    async fn sink_records_with_meta(
        &mut self,
        meta: BatchMeta,
        data: Vec<std::sync::Arc<wp_model_core::model::DataRecord>>,
    ) -> SinkResult<()> {
        let data = wp_connector_utils::batch::inject_oml_name(&meta, data);
        self.sink_records(data).await
    }
}

#[async_trait]
impl AsyncRawDataSink for UdpSink {
    async fn sink_str(&mut self, data: &str) -> SinkResult<()> {
        let payload = data.as_bytes();
        if self.sent_cnt == 0 {
            log::info!(
                "udp sink first-send: target={} fmt={} msg_len={} preview='{}'",
                self.target,
                self.fmt,
                payload.len(),
                data.chars().take(64).collect::<String>()
            );
        }
        self.writer.write(payload).await?;
        self.sent_cnt = self.sent_cnt.saturating_add(1);
        Ok(())
    }

    async fn sink_bytes(&mut self, data: &[u8]) -> SinkResult<()> {
        if self.sent_cnt == 0 {
            log::info!(
                "udp sink first-send(bytes): target={} msg_len={}",
                self.target,
                data.len(),
            );
        }
        self.writer.write(data).await?;
        self.sent_cnt = self.sent_cnt.saturating_add(1);
        Ok(())
    }

    async fn sink_str_batch(&mut self, data: Vec<&str>) -> SinkResult<()> {
        for s in data {
            self.sink_str(s).await?;
        }
        Ok(())
    }

    async fn sink_bytes_batch(&mut self, data: Vec<&[u8]>) -> SinkResult<()> {
        for bytes in data {
            self.sink_bytes(bytes).await?;
        }
        Ok(())
    }
}

pub struct UdpFactory;

#[async_trait]
impl SinkFactory for UdpFactory {
    fn kind(&self) -> &'static str {
        "udp"
    }

    fn validate_spec(&self, spec: &ResolvedSinkSpec) -> SinkResult<()> {
        UdpSinkSpec::from_resolved(spec)?;
        Ok(())
    }

    async fn build(&self, spec: &ResolvedSinkSpec, _ctx: &SinkBuildCtx) -> SinkResult<SinkHandle> {
        let conf = UdpSinkSpec::from_resolved(spec)?;
        log::info!(
            "udp sink build: target={} fmt={}",
            conf.target_addr(),
            conf.fmt
        );
        let sink = UdpSink::connect(&conf).await?;
        Ok(SinkHandle::new(Box::new(sink)))
    }
}

impl SinkDefProvider for UdpFactory {
    fn sink_def(&self) -> ConnectorDef {
        builtin::sink_def("udp_sink").expect("builtin sink def missing: udp_sink")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::sync::Arc;
    use std::time::Duration;
    use wp_connector_api::{AsyncCtrl, AsyncRawDataSink, ParamMap};
    use wp_model_core::model::{DataRecord, Field, FieldStorage};

    fn mk_spec(params: &[(&str, serde_json::Value)]) -> ResolvedSinkSpec {
        let mut map = ParamMap::new();
        for (k, v) in params {
            map.insert((*k).to_string(), v.clone());
        }
        ResolvedSinkSpec {
            group: "g".into(),
            name: "udp_demo".into(),
            kind: "udp".into(),
            connector_id: "udp_sink".into(),
            params: map,
            filter: None,
        }
    }

    fn mk_record() -> DataRecord {
        DataRecord::from(vec![FieldStorage::from(Field::from_chars("name", "alice"))])
    }

    async fn recv_datagram(sock: &tokio::net::UdpSocket) -> Vec<u8> {
        let mut buf = [0u8; 2048];
        let n = tokio::time::timeout(Duration::from_secs(2), sock.recv(&mut buf))
            .await
            .expect("recv timed out")
            .expect("recv failed");
        buf[..n].to_vec()
    }

    #[test]
    fn udp_conf_defaults_to_port_514() {
        let conf = UdpSinkSpec::from_resolved(&mk_spec(&[("addr", json!("192.168.1.1"))])).unwrap();
        assert_eq!(conf.addr, "192.168.1.1");
        assert_eq!(conf.port, 514);
        assert_eq!(conf.send_buffer_size, DEFAULT_SEND_BUFFER_SIZE);
        assert_eq!(conf.fmt, TextFmt::Raw);
    }

    #[test]
    fn udp_conf_accepts_custom_port() {
        let conf = UdpSinkSpec::from_resolved(&mk_spec(&[
            ("addr", json!("10.0.0.1")),
            ("port", json!(1514)),
        ]))
        .unwrap();
        assert_eq!(conf.addr, "10.0.0.1");
        assert_eq!(conf.port, 1514);
        assert_eq!(conf.target_addr(), "10.0.0.1:1514");
    }

    #[test]
    fn udp_conf_formats_ipv6_target_with_brackets() {
        let conf =
            UdpSinkSpec::from_resolved(&mk_spec(&[("addr", json!("::1")), ("port", json!(5514))]))
                .unwrap();
        assert_eq!(conf.target_addr(), "[::1]:5514");
    }

    #[test]
    fn udp_conf_rejects_missing_addr() {
        let err = UdpSinkSpec::from_resolved(&mk_spec(&[])).unwrap_err();
        assert!(err.to_string().contains("udp.addr"));
    }

    #[test]
    fn udp_conf_rejects_invalid_port() {
        let err = UdpSinkSpec::from_resolved(&mk_spec(&[
            ("addr", json!("127.0.0.1")),
            ("port", json!(70000)),
        ]))
        .unwrap_err();
        assert!(err.to_string().contains("udp.port"));
    }

    #[test]
    fn udp_conf_send_buffer_size_default_and_custom() {
        let conf = UdpSinkSpec::from_resolved(&mk_spec(&[("addr", json!("1.1.1.1"))])).unwrap();
        assert_eq!(conf.send_buffer_size, 65536);

        let conf = UdpSinkSpec::from_resolved(&mk_spec(&[
            ("addr", json!("1.1.1.1")),
            ("send_buffer_size", json!(32768)),
        ]))
        .unwrap();
        assert_eq!(conf.send_buffer_size, 32768);
    }

    /// 负数 / 0 / 超上限 / 非整数都必须是配置错误，而不是构建期的 OS 错误。
    #[test]
    fn udp_conf_rejects_invalid_send_buffer_size() {
        for bad in [
            json!(-1),
            json!(0),
            json!(MAX_SEND_BUFFER_SIZE as i64 + 1),
            json!("65536"),
        ] {
            let err = UdpSinkSpec::from_resolved(&mk_spec(&[
                ("addr", json!("127.0.0.1")),
                ("send_buffer_size", bad.clone()),
            ]))
            .unwrap_err();
            assert!(
                err.to_string().contains("udp.send_buffer_size"),
                "unexpected error for {bad}: {err}"
            );
        }
    }

    #[test]
    fn udp_conf_accepts_known_fmt_and_rejects_unknown() {
        let conf = UdpSinkSpec::from_resolved(&mk_spec(&[
            ("addr", json!("127.0.0.1")),
            ("fmt", json!("json")),
        ]))
        .unwrap();
        assert_eq!(conf.fmt, TextFmt::Json);

        for bad in [json!("JSON"), json!(1)] {
            let err = UdpSinkSpec::from_resolved(&mk_spec(&[
                ("addr", json!("127.0.0.1")),
                ("fmt", bad.clone()),
            ]))
            .unwrap_err();
            assert!(
                err.to_string().contains("udp.fmt"),
                "unexpected error for {bad}: {err}"
            );
        }
    }

    #[test]
    fn factory_kind_is_udp() {
        assert_eq!(UdpFactory.kind(), "udp");
    }

    #[tokio::test]
    async fn sink_send_and_recv() {
        let recv = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let port = recv.local_addr().unwrap().port();
        let spec = UdpSinkSpec::from_resolved(&mk_spec(&[
            ("addr", json!("127.0.0.1")),
            ("port", json!(port)),
        ]))
        .unwrap();
        let mut sink = UdpSink::connect(&spec).await.unwrap();

        sink.sink_str("hello").await.unwrap();
        assert_eq!(recv_datagram(&recv).await, b"hello");

        sink.sink_bytes(b"binary").await.unwrap();
        assert_eq!(recv_datagram(&recv).await, b"binary");

        sink.sink_str_batch(vec!["a", "b"]).await.unwrap();
        for expected in [b"a".as_slice(), b"b".as_slice()] {
            assert_eq!(recv_datagram(&recv).await, expected);
        }

        sink.sink_bytes_batch(vec![b"x".as_slice(), b"y".as_slice()])
            .await
            .unwrap();
        for expected in [b"x".as_slice(), b"y".as_slice()] {
            assert_eq!(recv_datagram(&recv).await, expected);
        }
    }

    /// 走 `UdpFactory::build` 的完整路径：`fmt = json` 时按 JSON 输出记录。
    #[tokio::test]
    async fn factory_build_sends_json_record() {
        let recv = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let port = recv.local_addr().unwrap().port();
        let spec = mk_spec(&[
            ("addr", json!("127.0.0.1")),
            ("port", json!(port)),
            ("fmt", json!("json")),
        ]);
        let ctx = SinkBuildCtx::new(std::env::current_dir().unwrap());
        let mut handle = UdpFactory.build(&spec, &ctx).await.unwrap();
        handle
            .sink
            .as_mut()
            .sink_record(&mk_record())
            .await
            .unwrap();

        let text = String::from_utf8(recv_datagram(&recv).await).unwrap();
        assert!(text.starts_with('{'), "json output expected: {text}");
        assert!(text.contains("\"name\":\"alice\""), "json output: {text}");
    }

    /// `oml_name` 与 `tcp` / `syslog` / `file` sink 保持一致：追加为 `wp_oml_name` 字段。
    #[tokio::test]
    async fn sink_records_with_meta_appends_oml_name() {
        let recv = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let port = recv.local_addr().unwrap().port();
        let spec = UdpSinkSpec::from_resolved(&mk_spec(&[
            ("addr", json!("127.0.0.1")),
            ("port", json!(port)),
            ("fmt", json!("json")),
        ]))
        .unwrap();
        let mut sink = UdpSink::connect(&spec).await.unwrap();
        sink.sink_records_with_meta(
            BatchMeta::with_oml_name("oml_demo"),
            vec![Arc::new(mk_record())],
        )
        .await
        .unwrap();

        let text = String::from_utf8(recv_datagram(&recv).await).unwrap();
        assert!(
            text.contains("\"wp_oml_name\":\"oml_demo\""),
            "output: {text}"
        );
    }

    /// `BatchMeta` 没有 `oml_name` 时，输出保持原样（不追加字段）。
    #[tokio::test]
    async fn meta_without_name_keeps_record_unchanged() {
        let recv = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let port = recv.local_addr().unwrap().port();
        let spec = UdpSinkSpec::from_resolved(&mk_spec(&[
            ("addr", json!("127.0.0.1")),
            ("port", json!(port)),
            ("fmt", json!("json")),
        ]))
        .unwrap();
        let mut sink = UdpSink::connect(&spec).await.unwrap();
        sink.sink_records_with_meta(BatchMeta::default(), vec![Arc::new(mk_record())])
            .await
            .unwrap();

        let text = String::from_utf8(recv_datagram(&recv).await).unwrap();
        assert!(text.contains("\"alice\""), "output: {text}");
        assert!(!text.contains("wp_oml_name"), "output: {text}");
    }

    /// `wp_oml_name` 被 group 配置禁用时，即使带 `oml_name` 也不追加。
    #[tokio::test]
    async fn meta_respects_output_disabled() {
        let recv = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let port = recv.local_addr().unwrap().port();
        let spec = UdpSinkSpec::from_resolved(&mk_spec(&[
            ("addr", json!("127.0.0.1")),
            ("port", json!(port)),
            ("fmt", json!("json")),
        ]))
        .unwrap();
        let mut sink = UdpSink::connect(&spec).await.unwrap();
        let meta = BatchMeta {
            oml_name: Some("oml_demo".into()),
            output_disabled: vec!["wp_oml_name".into()],
        };
        sink.sink_records_with_meta(meta, vec![Arc::new(mk_record())])
            .await
            .unwrap();

        let text = String::from_utf8(recv_datagram(&recv).await).unwrap();
        assert!(!text.contains("wp_oml_name"), "output: {text}");
    }

    /// 批量记录接口逐条发送：N 条记录就是 N 个独立数据报。
    #[tokio::test]
    async fn sink_records_sends_one_datagram_per_record() {
        let recv = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let port = recv.local_addr().unwrap().port();
        let spec = UdpSinkSpec::from_resolved(&mk_spec(&[
            ("addr", json!("127.0.0.1")),
            ("port", json!(port)),
        ]))
        .unwrap();
        let mut sink = UdpSink::connect(&spec).await.unwrap();
        sink.sink_records(vec![Arc::new(mk_record()), Arc::new(mk_record())])
            .await
            .unwrap();

        for _ in 0..2 {
            assert_eq!(recv_datagram(&recv).await, b"alice");
        }
    }

    /// 空批次不发任何数据报，也不影响后续发送。
    #[tokio::test]
    async fn empty_batches_send_nothing() {
        let recv = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let port = recv.local_addr().unwrap().port();
        let spec = UdpSinkSpec::from_resolved(&mk_spec(&[
            ("addr", json!("127.0.0.1")),
            ("port", json!(port)),
        ]))
        .unwrap();
        let mut sink = UdpSink::connect(&spec).await.unwrap();

        sink.sink_str_batch(Vec::new()).await.unwrap();
        sink.sink_bytes_batch(Vec::new()).await.unwrap();
        sink.sink_str("after-empty").await.unwrap();
        assert_eq!(recv_datagram(&recv).await, b"after-empty");

        let mut buf = [0u8; 64];
        let extra = tokio::time::timeout(Duration::from_millis(100), recv.recv(&mut buf)).await;
        assert!(extra.is_err(), "empty batch must not send a datagram");
    }

    /// `stop` / `reconnect` 对 UDP 是空操作：不报错，且之后仍可继续发送。
    #[tokio::test]
    async fn control_ops_are_noops() {
        let recv = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let port = recv.local_addr().unwrap().port();
        let spec = UdpSinkSpec::from_resolved(&mk_spec(&[
            ("addr", json!("127.0.0.1")),
            ("port", json!(port)),
        ]))
        .unwrap();
        let mut sink = UdpSink::connect(&spec).await.unwrap();

        AsyncCtrl::stop(&mut sink).await.unwrap();
        sink.sink_str("after-stop").await.unwrap();
        assert_eq!(recv_datagram(&recv).await, b"after-stop");

        AsyncCtrl::reconnect(&mut sink).await.unwrap();
        sink.sink_str("after-reconnect").await.unwrap();
        assert_eq!(recv_datagram(&recv).await, b"after-reconnect");
    }

    /// `fmt = kv` 按键值对输出（验证 `fmt` 确实作用在记录路径上）。
    #[tokio::test]
    async fn fmt_kv_renders_key_value_pairs() {
        let recv = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let port = recv.local_addr().unwrap().port();
        let spec = UdpSinkSpec::from_resolved(&mk_spec(&[
            ("addr", json!("127.0.0.1")),
            ("port", json!(port)),
            ("fmt", json!("kv")),
        ]))
        .unwrap();
        let mut sink = UdpSink::connect(&spec).await.unwrap();
        sink.sink_record(&mk_record()).await.unwrap();

        assert_eq!(recv_datagram(&recv).await, b"name: \"alice\"");
    }

    /// `TEXT_FMTS` 里列出的取值都必须能被解析，避免文档与实现再次跑偏。
    #[test]
    fn every_documented_fmt_is_accepted() {
        for fmt in TEXT_FMTS {
            let conf = UdpSinkSpec::from_resolved(&mk_spec(&[
                ("addr", json!("127.0.0.1")),
                ("fmt", json!(fmt)),
            ]))
            .unwrap_or_else(|e| panic!("fmt '{fmt}' rejected: {e}"));
            assert_eq!(conf.fmt, TextFmt::from(*fmt));
        }
    }

    /// `wp-config` 的 `plugin_validate_with` 走的就是 factory 层的 `validate_spec`。
    #[test]
    fn factory_validate_spec_rejects_bad_params() {
        let bad = [
            vec![],
            vec![("addr", json!("127.0.0.1")), ("port", json!(0))],
            vec![("addr", json!("127.0.0.1")), ("port", json!(70000))],
            vec![("addr", json!("127.0.0.1")), ("send_buffer_size", json!(0))],
            vec![("addr", json!("127.0.0.1")), ("fmt", json!("yaml"))],
        ];
        for params in bad {
            let spec = mk_spec(&params);
            assert!(
                UdpFactory.validate_spec(&spec).is_err(),
                "should be rejected: {params:?}"
            );
        }
        assert!(
            UdpFactory
                .validate_spec(&mk_spec(&[("addr", json!("127.0.0.1"))]))
                .is_ok()
        );
    }

    /// IPv6 loopback 端到端（无 IPv6 的环境直接跳过）。
    #[tokio::test]
    async fn ipv6_loopback_send() {
        let recv = match tokio::net::UdpSocket::bind("[::1]:0").await {
            Ok(s) => s,
            Err(_) => return,
        };
        let port = recv.local_addr().unwrap().port();
        let spec =
            UdpSinkSpec::from_resolved(&mk_spec(&[("addr", json!("::1")), ("port", json!(port))]))
                .unwrap();
        let mut sink = UdpSink::connect(&spec).await.unwrap();
        sink.sink_str("v6-hello").await.unwrap();
        assert_eq!(recv_datagram(&recv).await, b"v6-hello");
    }

    /// 超出单报文上限时报错，且 socket 之后仍可继续使用。
    #[tokio::test]
    async fn oversized_datagram_is_reported_and_socket_stays_usable() {
        let recv = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let port = recv.local_addr().unwrap().port();
        let spec = UdpSinkSpec::from_resolved(&mk_spec(&[
            ("addr", json!("127.0.0.1")),
            ("port", json!(port)),
        ]))
        .unwrap();
        let mut sink = UdpSink::connect(&spec).await.unwrap();

        // 100KB 超过所有平台的 UDP 单报文上限（Linux 65507 / macOS 9216）。
        let err = sink.sink_bytes(&vec![b'x'; 100_000]).await.unwrap_err();
        let msg = err.to_string().to_lowercase();
        assert!(msg.contains("udp send error"), "unexpected error: {err}");
        // OS 原因（Message too long）必须能从错误文本里看到，便于运维定位。
        assert!(msg.contains("too long"), "missing OS cause: {err}");

        sink.sink_str("after-oversize").await.unwrap();
        assert_eq!(recv_datagram(&recv).await, b"after-oversize");
    }
}
