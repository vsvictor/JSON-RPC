#[cfg(not(feature = "full"))]
#[test]
fn default_build_leaves_mqtt_amqp_srt_and_full_off() {
    assert!(!cfg!(feature = "mqtt"));
    assert!(!cfg!(feature = "amqp"));
    assert!(!cfg!(feature = "srt"));
    assert!(!cfg!(feature = "full"));
    assert!(!cfg!(feature = "srt-bonding"));
}

#[cfg(feature = "full")]
#[test]
fn full_turns_on_mqtt_amqp_and_srt() {
    assert!(cfg!(feature = "mqtt"));
    assert!(cfg!(feature = "amqp"));
    assert!(cfg!(feature = "srt"));
    assert!(!cfg!(feature = "srt-bonding"));
}
