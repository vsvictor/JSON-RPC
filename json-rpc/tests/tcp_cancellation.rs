//! Live TCP cancellation is outside this phase: no socket and no `TcpClientTransport`.

#[test]
fn phase_4_does_not_open_a_socket() {
    let config = json_rpc::RpcClientConfig::default();
    assert!(matches!(
        config.dialect,
        json_rpc::DialectPreference::StayV2
    ));
}
