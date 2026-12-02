use async_trait::async_trait;
use orion_error::conversion::{SourceErr, ToStructError};
use wp_connector_api::{
    AsyncCtrl, AsyncRawDataSink, AsyncRecordSink, ConnectorDef, SinkBuildCtx, SinkDefProvider,
    SinkFactory, SinkHandle, SinkReason, SinkResult, SinkSpec as ResolvedSinkSpec,
};
use wp_data_fmt::RecordFormatter;

use crate::builtin;

#[derive(Clone, Debug)]
struct UdpSinkSpec {
    addr: String,
    port: u16,
    send_buffer_size: usize,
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
        let send_buffer_size = spec
            .params
            .get("send_buffer_size")
            .and_then(|v| v.as_i64())
            .unwrap_or(65536) as usize;
        Ok(Self {
            addr: addr.to_string(),
            port,
            send_buffer_size,
        })
    }

    fn target_addr(&self) -> String {
        format!("{}:{}", self.addr, self.port)
    }
}

pub struct UdpSink {
    socket: tokio::net::UdpSocket,
    target: String,
    sent_cnt: u64,
}

impl UdpSink {
    async fn connect(spec: &UdpSinkSpec) -> SinkResult<Self> {
        let target = spec.target_addr();
        let socket = tokio::net::UdpSocket::bind("0.0.0.0:0")
            .await
            .source_err(SinkReason::Sink, "udp sink bind")?;
        socket2::SockRef::from(&socket)
            .set_send_buffer_size(spec.send_buffer_size)
            .source_err(SinkReason::Sink, "udp sink set send buffer")?;
        socket
            .connect(&target)
            .await
            .source_err(SinkReason::Sink, "udp sink connect")?;
        log::info!("udp sink connected: target={}", target);
        Ok(Self {
            socket,
            target,
            sent_cnt: 0,
        })
    }
}

#[async_trait]
impl AsyncCtrl for UdpSink {
    async fn stop(&mut self) -> SinkResult<()> {
        Ok(())
    }
    async fn reconnect(&mut self) -> SinkResult<()> {
        Ok(())
    }
}

#[async_trait]
impl AsyncRecordSink for UdpSink {
    async fn sink_record(&mut self, data: &wp_model_core::model::DataRecord) -> SinkResult<()> {
        let raw = wp_data_fmt::Raw::new().fmt_record(data);
        AsyncRawDataSink::sink_str(self, raw.as_str()).await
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
}

#[async_trait]
impl AsyncRawDataSink for UdpSink {
    async fn sink_str(&mut self, data: &str) -> SinkResult<()> {
        let payload = data.as_bytes();
        if self.sent_cnt == 0 {
            log::info!(
                "udp sink first-send: target={} msg_len={} preview='{}'",
                self.target,
                payload.len(),
                data.chars().take(64).collect::<String>()
            );
        }
        self.socket
            .send(payload)
            .await
            .source_err(SinkReason::Sink, "udp sink send")?;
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
        self.socket
            .send(data)
            .await
            .source_err(SinkReason::Sink, "udp sink send")?;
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
        log::info!("udp sink build: target={}", conf.target_addr());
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
    use wp_connector_api::{AsyncRawDataSink, ParamMap};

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

    #[test]
    fn udp_conf_defaults_to_port_514() {
        let conf = UdpSinkSpec::from_resolved(&mk_spec(&[("addr", json!("192.168.1.1"))])).unwrap();
        assert_eq!(conf.addr, "192.168.1.1");
        assert_eq!(conf.port, 514);
        assert_eq!(conf.send_buffer_size, 65536);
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
        let mut buf = [0u8; 64];

        sink.sink_str("hello").await.unwrap();
        let n = recv.recv(&mut buf).await.unwrap();
        assert_eq!(&buf[..n], b"hello");

        sink.sink_bytes(b"binary").await.unwrap();
        let n = recv.recv(&mut buf).await.unwrap();
        assert_eq!(&buf[..n], b"binary");

        sink.sink_str_batch(vec!["a", "b"]).await.unwrap();
        for expected in [b"a", b"b"] {
            let n = recv.recv(&mut buf).await.unwrap();
            assert_eq!(&buf[..n], expected);
        }

        sink.sink_bytes_batch(vec![b"x".as_slice(), b"y".as_slice()])
            .await
            .unwrap();
        for expected in [b"x", b"y"] {
            let n = recv.recv(&mut buf).await.unwrap();
            assert_eq!(&buf[..n], expected);
        }
    }
}
