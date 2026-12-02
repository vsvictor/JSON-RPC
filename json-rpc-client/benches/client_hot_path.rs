//! One unary call on an in-memory transport.

use std::hint::black_box;

use bytes::Bytes;
use criterion::{Criterion, criterion_group, criterion_main};
use json_rpc_client::{ClientTransportFuture, RpcClient, RpcClientTransport, TransportError};
use serde_json::{Value, json};

/// Echoes the request `params` and `id`. `message_flow` stays the default `Unary`.
struct Memory;

impl RpcClientTransport for Memory {
    fn send<'a>(&'a self, message: Bytes) -> ClientTransportFuture<'a> {
        Box::pin(async move {
            let request: Value = serde_json::from_slice(&message)
                .map_err(|error| TransportError::new(error.to_string()))?;
            let result = request.get("params").cloned().unwrap_or(Value::Null);
            let id = request.get("id").cloned().unwrap_or(Value::Null);
            let reply = json!({
                "jsonrpc": "2.0",
                "result": result,
                "id": id,
            });
            let encoded = serde_json::to_vec(&reply)
                .map_err(|error| TransportError::new(error.to_string()))?;
            Ok(Some(Bytes::from(encoded)))
        })
    }
}

fn client_unary_call(c: &mut Criterion) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .expect("runtime");
    // `RpcClient::new` calls `tokio::spawn`, which needs this runtime entered.
    let _entered = runtime.enter();
    let client = RpcClient::new(Memory);
    let params = json!({"bench": true});

    c.bench_function("client_unary_call", |b| {
        b.iter(|| {
            let value = runtime.block_on(client.request_value("echo", Some(params.clone())));
            black_box(value)
        });
    });
}

criterion_group!(benches, client_unary_call);
criterion_main!(benches);
