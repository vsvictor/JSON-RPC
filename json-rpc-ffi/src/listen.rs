//! One listener on the existing [`json_rpc::listen`] plan.
//!
//! A blank broker string does not start a broker. The four sockets are
//! `127.0.0.1:0`. This module does not read an address from the environment.

use std::net::{Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::bind::BindingError;

/// Listeners started by one [`json_rpc::listen`] call, and the runtime they use.
#[derive(uniffi::Object)]
pub struct FfiListener {
    handle: Mutex<Option<json_rpc::ListenHandle>>,
    runtime: tokio::runtime::Runtime,
    tcp: String,
    udp: String,
    tls: String,
    quic: String,
}

#[uniffi::export]
impl FfiListener {
    /// Bind TCP, UDP, TLS, and QUIC, then start a broker only for a real URL.
    ///
    /// `None`, an empty string, and whitespace leave that broker unset.
    /// A set URL keeps the other fields of [`json_rpc::MqttConfig::default`] or
    /// [`json_rpc::AmqpConfig::default`].
    ///
    /// # Errors
    ///
    /// [`BindingError`] when the PEM is rejected, a socket does not bind, or
    /// the broker refuses the URL. The refusal text does not include the URL.
    #[uniffi::constructor]
    pub fn listen(
        cert_pem: String,
        key_pem: String,
        mqtt_url: Option<String>,
        amqp_url: Option<String>,
    ) -> Result<Arc<Self>, BindingError> {
        let mqtt = present_url(mqtt_url);
        let amqp = present_url(amqp_url);
        let hidden = [mqtt.clone(), amqp.clone()];
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_io()
            .enable_time()
            .build()
            .map_err(|error| BindingError::FfiError(error.to_string()))?;
        let started = runtime.block_on(async move {
            let crypto = json_rpc::prepare_pem(cert_pem.as_bytes(), key_pem.as_bytes())
                .map_err(|error| error.to_string())?;
            let server = Arc::new(json_rpc::RpcServer::new());
            json_rpc::listen(server, listen_plan(mqtt, amqp), crypto)
                .await
                .map_err(|error| error.to_string())
        });
        let handle = match started {
            Ok(handle) => handle,
            Err(message) => return Err(BindingError::FfiError(hide_urls(message, &hidden))),
        };
        Ok(Arc::new(Self {
            tcp: handle.tcp_addr().to_string(),
            udp: handle.udp_addr().to_string(),
            tls: handle.tls_addr().to_string(),
            quic: handle.quic_addr().to_string(),
            handle: Mutex::new(Some(handle)),
            runtime,
        }))
    }

    /// Local TCP address. The plan port was 0, so this port is the one the OS chose.
    pub fn tcp_addr(&self) -> String {
        self.tcp.clone()
    }

    /// Local UDP address. The plan port was 0, so this port is the one the OS chose.
    pub fn udp_addr(&self) -> String {
        self.udp.clone()
    }

    /// Local TLS address. The plan port was 0, so this port is the one the OS chose.
    pub fn tls_addr(&self) -> String {
        self.tls.clone()
    }

    /// Local QUIC address. The plan port was 0, so this port is the one the OS chose.
    pub fn quic_addr(&self) -> String {
        self.quic.clone()
    }

    /// Stop the listeners on the runtime that started them.
    ///
    /// The first call is [`json_rpc::ListenHandle::close`]. A later call finds
    /// the handle already taken.
    pub fn close(&self) {
        self.shutdown();
    }
}

impl FfiListener {
    fn shutdown(&self) {
        let handle = match self.handle.lock() {
            Ok(mut slot) => slot.take(),
            Err(poisoned) => poisoned.into_inner().take(),
        };
        if let Some(handle) = handle {
            self.runtime.block_on(handle.close());
        }
    }
}

impl Drop for FfiListener {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn present_url(value: Option<String>) -> Option<String> {
    let value = value?;
    let trimmed = value.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(trimmed.to_owned())
    }
}

fn listen_plan(mqtt: Option<String>, amqp: Option<String>) -> json_rpc::ListenPlan {
    let socket = SocketAddr::from((Ipv4Addr::new(127, 0, 0, 1), 0));
    json_rpc::ListenPlan {
        tcp: socket,
        udp: socket,
        tls: socket,
        quic: socket,
        extras: Vec::new(),
        srt_passphrase: None,
        shutdown_deadline: Duration::from_secs(5),
        mqtt: mqtt.map(mqtt_config),
        amqp: amqp.map(amqp_config),
    }
}

fn mqtt_config(broker_url: String) -> json_rpc::MqttConfig {
    json_rpc::MqttConfig {
        broker_url,
        ..json_rpc::MqttConfig::default()
    }
}

fn amqp_config(broker_url: String) -> json_rpc::AmqpConfig {
    json_rpc::AmqpConfig {
        broker_url,
        ..json_rpc::AmqpConfig::default()
    }
}

fn hide_urls(message: String, urls: &[Option<String>]) -> String {
    let mut message = message;
    for url in urls.iter().flatten() {
        if !url.is_empty() {
            message = message.replace(url, "<redacted>");
        }
    }
    message
}

#[cfg(test)]
mod tests {
    use std::net::{Ipv4Addr, SocketAddr};

    use super::*;

    fn pem() -> (String, String) {
        let identity =
            rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).expect("pem");
        (identity.cert.pem(), identity.key_pair.serialize_pem())
    }

    fn opened(text: &str) -> SocketAddr {
        let address: SocketAddr = text.parse().expect("local address");
        assert_eq!(address.ip(), Ipv4Addr::new(127, 0, 0, 1));
        assert_ne!(address.port(), 0);
        address
    }

    #[test]
    fn blank_urls_stay_unset_and_the_plan_ports_are_zero() {
        assert!(present_url(None).is_none());
        assert!(present_url(Some(String::new())).is_none());
        assert!(present_url(Some(" \n\t".to_owned())).is_none());
        let plan = listen_plan(None, None);
        assert_eq!(plan.tcp.port(), 0);
        assert_eq!(plan.udp.port(), 0);
        assert_eq!(plan.tls.port(), 0);
        assert_eq!(plan.quic.port(), 0);
        assert!(plan.extras.is_empty());
        assert!(plan.srt_passphrase.is_none());
        assert_eq!(plan.shutdown_deadline, Duration::from_secs(5));
        assert!(plan.mqtt.is_none());
        assert!(plan.amqp.is_none());
        let mqtt = mqtt_config("mqtt://broker.example:1883".to_owned());
        assert_eq!(mqtt.broker_url, "mqtt://broker.example:1883");
        assert_eq!(mqtt.request_topic, "json-rpc/requests");
        assert_ne!(mqtt.broker_url, json_rpc::MqttConfig::default().broker_url);
        let amqp = amqp_config("amqp://caller:secret@broker.example:5672/%2f".to_owned());
        assert_eq!(
            amqp.broker_url,
            "amqp://caller:secret@broker.example:5672/%2f"
        );
        assert_eq!(amqp.request_queue, "json-rpc.requests");
        assert_ne!(amqp.broker_url, json_rpc::AmqpConfig::default().broker_url);
    }

    #[test]
    fn absent_broker_url_binds_four_sockets_and_closes() {
        for urls in [
            (None, None),
            (Some(String::new()), Some(String::new())),
            (Some("  ".to_owned()), Some(" \t".to_owned())),
        ] {
            let (cert, key) = pem();
            let listener = FfiListener::listen(cert, key, urls.0, urls.1).expect("listen");
            let tcp = opened(&listener.tcp_addr());
            opened(&listener.udp_addr());
            opened(&listener.tls_addr());
            opened(&listener.quic_addr());
            listener.close();
            std::net::TcpListener::bind(tcp).expect("tcp port stayed open");
        }
    }

    #[test]
    fn mqtt_url_without_the_feature_is_the_unlinked_text() {
        let (cert, key) = pem();
        let url = "mqtt://127.0.0.1:9".to_owned();
        let error = match FfiListener::listen(cert, key, Some(url.clone()), None) {
            Ok(listener) => {
                listener.close();
                panic!("mqtt feature off still returned listeners");
            }
            Err(error) => error.to_string(),
        };
        assert_eq!(error, json_rpc::MQTT_NOT_LINKED);
        assert!(!error.contains("gateway"));
        assert!(!error.contains(&url));
    }

    #[test]
    fn amqp_url_without_the_feature_is_the_unlinked_text() {
        let (cert, key) = pem();
        let url = "amqp://127.0.0.1:9".to_owned();
        let error = match FfiListener::listen(cert, key, None, Some(url.clone())) {
            Ok(listener) => {
                listener.close();
                panic!("amqp feature off still returned listeners");
            }
            Err(error) => error.to_string(),
        };
        assert_eq!(error, json_rpc::AMQP_NOT_LINKED);
        assert!(!error.contains("gateway"));
        assert!(!error.contains(&url));
    }
}
