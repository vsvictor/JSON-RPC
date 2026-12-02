//! One call through the dispatcher of a single registered method.

use std::hint::black_box;

use criterion::{Criterion, criterion_group, criterion_main};
use json_rpc_server::RpcServer;

fn server_single_call(c: &mut Criterion) {
    let server = RpcServer::builder()
        .register("echo", |params| async move { Ok(params) })
        .expect("echo")
        .build();
    let document = br#"{"jsonrpc":"2.0","method":"echo","params":{"value":42},"id":1}"#;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("runtime");

    c.bench_function("server_single_call", |b| {
        b.iter(|| {
            let response = runtime.block_on(server.handle_bytes(document));
            let response = response.expect("response");
            black_box(response)
        });
    });
}

criterion_group!(benches, server_single_call);
criterion_main!(benches);
