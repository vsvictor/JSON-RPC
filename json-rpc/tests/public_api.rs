//! Compile-time checks for facade paths.

use json_rpc::{ClientLimits, ServerLimits};

#[test]
fn limits_keep_distinct_types_and_legacy_aliases() {
    let client: json_rpc::client::TransportLimits = ClientLimits::default();
    let server: json_rpc::server::TransportLimits = ServerLimits::default();
    let _: ClientLimits = client;
    let _: ServerLimits = server;
}

#[test]
fn server_and_client_remain_available_through_the_facade() {
    fn accepts_protocol(_: &dyn json_rpc::JsonRpcProtocol) {}
    accepts_protocol(&json_rpc::RpcServer::new());
    let _ = std::any::type_name::<json_rpc::RpcClientConfig>();
    let _ = std::any::type_name::<json_rpc::CallEvent>();
    let _ = std::any::type_name::<json_rpc::ClientMetricsSnapshot>();
    let _ = std::any::type_name::<json_rpc::DialectPreference>();
    let _ = std::any::type_name::<json_rpc::Progress>();
    let _ = std::any::type_name::<dyn json_rpc::RpcClientTransport>();
}

#[allow(dead_code)]
fn observed_method_is_on_the_facade<T: json_rpc::RpcClientTransport>(
    client: &json_rpc::RpcClient<T>,
) {
    let _ = client.request_observed("echo", None, None);
    let _ = client.request_value("echo", None);
}
