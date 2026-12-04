//! Holds `serve_mqtt` and `serve_amqp` until the process is killed.
//!
//! `JSON_RPC_MQTT_URL` and `JSON_RPC_AMQP_URL` name the brokers. The process
//! prints `ready` after both servers are subscribed. `json-rpc-cli server`
//! does not turn `mqtt` or `amqp` into one of these URLs.
//!
//! ```text
//! cargo run -p json-rpc --example broker_hold --features mqtt,amqp
//! ```

use std::io::Write;
use std::sync::Arc;

use json_rpc::RpcServer;
use json_rpc_iot::{AmqpConfig, MqttConfig, serve_amqp, serve_mqtt};

#[tokio::main]
async fn main() {
    let mqtt_url = std::env::var("JSON_RPC_MQTT_URL").expect("JSON_RPC_MQTT_URL");
    let amqp_url = std::env::var("JSON_RPC_AMQP_URL").expect("JSON_RPC_AMQP_URL");
    let server = Arc::new(
        RpcServer::builder()
            .register("echo", |params| async move { Ok(params) })
            .expect("echo")
            .build(),
    );
    let mqtt = serve_mqtt(
        MqttConfig {
            broker_url: mqtt_url,
            ..MqttConfig::default()
        },
        Arc::clone(&server),
    )
    .await
    .expect("mqtt server");
    let amqp = serve_amqp(
        AmqpConfig {
            broker_url: amqp_url,
            ..AmqpConfig::default()
        },
        server,
    )
    .await
    .expect("amqp server");
    println!("ready");
    let _ = std::io::stdout().flush();
    std::future::pending::<()>().await;
    drop(mqtt);
    drop(amqp);
}
