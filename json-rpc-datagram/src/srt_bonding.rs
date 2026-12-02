#[test]
fn bonding_flag_follows_the_feature() {
    assert_eq!(libsrt_sys::SRT_BONDING, cfg!(feature = "srt-bonding"));
}
