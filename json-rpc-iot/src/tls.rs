//! One ring provider for `mqtts://` and `amqps://`. Plain URLs do not call this.

use std::sync::Once;

pub(crate) fn install_ring() {
    static ONCE: Once = Once::new();
    ONCE.call_once(|| {
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}
