//! One `echo` on MQTT and one on AMQP.
//!
//! `JSON_RPC_MQTT_URL` and `JSON_RPC_AMQP_URL` name the brokers. When either
//! variable is absent the test prints that name and returns before a socket.

#![cfg(all(feature = "mqtt", feature = "amqp"))]

use std::{sync::Arc, time::Duration};

use bytes::Bytes;
use json_rpc::{CancellationToken, RpcClientTransport, RpcServer};
use json_rpc_iot::{
    AmqpClientTransport, AmqpConfig, MqttClientTransport, MqttConfig, serve_amqp, serve_mqtt,
};
use serde_json::{Value, json};
use tokio::sync::mpsc;

#[tokio::test]
async fn mqtt_and_amqp_echo_when_the_broker_urls_are_set() {
    let mqtt = std::env::var("JSON_RPC_MQTT_URL");
    let amqp = std::env::var("JSON_RPC_AMQP_URL");
    if mqtt.is_err() || amqp.is_err() {
        if mqtt.is_err() {
            eprintln!("JSON_RPC_MQTT_URL is required");
        }
        if amqp.is_err() {
            eprintln!("JSON_RPC_AMQP_URL is required");
        }
        return;
    }
    let server = Arc::new(echo_server());
    let mqtt_url = mqtt.unwrap();
    let amqp_url = amqp.unwrap();
    let mqtt_server = serve_mqtt(
        MqttConfig {
            broker_url: mqtt_url.clone(),
            ..MqttConfig::default()
        },
        Arc::clone(&server),
    )
    .await
    .expect("mqtt server");
    let amqp_server = serve_amqp(
        AmqpConfig {
            broker_url: amqp_url.clone(),
            ..AmqpConfig::default()
        },
        Arc::clone(&server),
    )
    .await
    .expect("amqp server");
    echo_mqtt(&mqtt_url).await;
    echo_amqp(&amqp_url).await;
    drop(mqtt_server);
    drop(amqp_server);
}

fn echo_server() -> RpcServer {
    RpcServer::builder()
        .register("echo", |params| async move { Ok(params) })
        .unwrap()
        .build()
}

async fn echo_mqtt(url: &str) {
    let client = MqttClientTransport::connect_with_config(MqttConfig {
        broker_url: url.to_owned(),
        ..MqttConfig::default()
    })
    .await
    .unwrap_or_else(|error| panic!("mqtt client: {error}"));
    let request =
        Bytes::from_static(br#"{"jsonrpc":"2.0","method":"echo","params":["ok"],"id":1}"#);
    let mut frames =
        RpcClientTransport::open_exchange(&client, request, CancellationToken::new(), 4)
            .await
            .unwrap_or_else(|error| panic!("mqtt exchange: {error}"));
    let frame = next_frame(&mut frames).await;
    let value: Value = serde_json::from_slice(&frame).unwrap();
    assert_eq!(value["result"], json!(["ok"]));
    RpcClientTransport::close(&client)
        .await
        .unwrap_or_else(|error| panic!("mqtt close: {error}"));
}

async fn echo_amqp(url: &str) {
    let client = AmqpClientTransport::connect_with_config(AmqpConfig {
        broker_url: url.to_owned(),
        ..AmqpConfig::default()
    })
    .await
    .unwrap_or_else(|error| panic!("amqp client: {error}"));
    let request =
        Bytes::from_static(br#"{"jsonrpc":"2.0","method":"echo","params":["ok"],"id":1}"#);
    let mut frames = tokio::time::timeout(
        Duration::from_secs(20),
        RpcClientTransport::open_exchange(&client, request, CancellationToken::new(), 4),
    )
    .await
    .expect("amqp exchange timed out")
    .unwrap_or_else(|error| panic!("amqp exchange: {error}"));
    let frame = tokio::time::timeout(Duration::from_secs(20), next_frame(&mut frames))
        .await
        .expect("amqp frame timed out");
    let value: Value = serde_json::from_slice(&frame).unwrap();
    assert_eq!(value["result"], json!(["ok"]));
    RpcClientTransport::close(&client)
        .await
        .unwrap_or_else(|error| panic!("amqp close: {error}"));
}

async fn next_frame(frames: &mut mpsc::Receiver<Result<Bytes, json_rpc::TransportError>>) -> Bytes {
    frames
        .recv()
        .await
        .expect("exchange closed")
        .expect("frame")
}
