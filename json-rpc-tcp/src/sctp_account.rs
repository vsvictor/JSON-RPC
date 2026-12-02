//! Management counters and IPFIX refusal.
//!
//! RFC 3873 reads the kernel text. RFC 6526 export is not a JSON-RPC
//! document. Neither path is the association reader or writer. IPsec policy
//! stays with the operating system. This module does not write it.

use std::{fs, io, path::Path};

/// Linux proc text that publishes the SCTP MIB counters.
pub const SCTP_MIB_PROC_PATH: &str = "/proc/net/sctp/snmp";

/// Returned when the proc text cannot be read. A JSON-RPC session stays up.
pub const SCTP_MIB_UNAVAILABLE: &str = "SCTP MIB is not available";

/// Returned before any send when export is requested on the JSON-RPC session.
pub const IPFIX_EXPORT_REFUSED: &str = "IPFIX export is not a JSON-RPC document";

/// Counter names published by the kernel. The third name keeps its space.
pub const SCTP_MIB_COUNTERS: [&str; 17] = [
    "SctpCurrEstab",
    "SctpActiveEstabs",
    "Sctp passiveEstabs",
    "SctpAborteds",
    "SctpShutdowns",
    "SctpOutOfBlues",
    "SctpChecksumErrors",
    "SctpOutCtrlChunks",
    "SctpOutOrderChunks",
    "SctpOutUnorderChunks",
    "SctpInCtrlChunks",
    "SctpInOrderChunks",
    "SctpInUnorderChunks",
    "SctpFragUsrMsgs",
    "SctpReasmUsrMsgs",
    "SctpOutSCTPPacks",
    "SctpInSCTPPacks",
];

/// Counters that were present in the proc text.
///
/// A missing name stays [`None`]. It is not stored as a zero reading.
/// Unknown lines are dropped. This crate does not increment the counters.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SctpMibSnapshot {
    values: [Option<u64>; SCTP_MIB_COUNTERS.len()],
}

impl SctpMibSnapshot {
    /// The reading for `name`, or [`None`] when that name was not in the text.
    ///
    /// An unknown name is also [`None`]. A stored zero is a value the file
    /// published.
    pub fn counter(&self, name: &str) -> Option<u64> {
        let index = counter_index(name)?;
        self.values[index]
    }
}

/// Parse `text` from `/proc/net/sctp/snmp`. This function does not read a file.
pub fn parse_sctp_mib(text: &str) -> SctpMibSnapshot {
    let mut snapshot = SctpMibSnapshot::default();
    for line in text.lines() {
        let Some((name, value)) = split_counter(line) else {
            continue;
        };
        let Some(index) = counter_index(name) else {
            continue;
        };
        snapshot.values[index] = Some(value);
    }
    snapshot
}

/// Read `path` and parse it.
///
/// An empty path, a missing file, or an unreadable directory returns
/// [`SCTP_MIB_UNAVAILABLE`]. The caller keeps the JSON-RPC session open.
///
/// # Errors
///
/// [`std::io::Error`] with [`SCTP_MIB_UNAVAILABLE`] when the text cannot be read.
pub fn read_sctp_mib(path: &Path) -> io::Result<SctpMibSnapshot> {
    if path.as_os_str().is_empty() {
        return Err(mib_unavailable());
    }
    match fs::read_to_string(path) {
        Ok(text) => Ok(parse_sctp_mib(&text)),
        Err(_) => Err(mib_unavailable()),
    }
}

/// Refuse an IPFIX export on the JSON-RPC session before any send.
///
/// RFC 6526 is not a document on stream 0. This function does not open a
/// socket and does not encode an IPFIX message.
///
/// # Errors
///
/// Always [`IPFIX_EXPORT_REFUSED`].
pub fn refuse_ipfix_export() -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::InvalidInput,
        IPFIX_EXPORT_REFUSED,
    ))
}

fn mib_unavailable() -> io::Error {
    io::Error::new(io::ErrorKind::Unsupported, SCTP_MIB_UNAVAILABLE)
}

fn counter_index(name: &str) -> Option<usize> {
    SCTP_MIB_COUNTERS.iter().position(|known| *known == name)
}

fn split_counter(line: &str) -> Option<(&str, u64)> {
    let line = line.trim();
    let (name, raw) = line.rsplit_once(|c: char| c.is_whitespace())?;
    let name = name.trim();
    if name.is_empty() {
        return None;
    }
    let value = raw.trim().parse::<u64>().ok()?;
    Some((name, value))
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::{
        IPFIX_EXPORT_REFUSED, SCTP_MIB_COUNTERS, SCTP_MIB_UNAVAILABLE, parse_sctp_mib,
        read_sctp_mib, refuse_ipfix_export,
    };

    const SAMPLE: &str = "\
SctpCurrEstab                   4
SctpActiveEstabs\t1
Sctp passiveEstabs              0
SctpAborteds                    2
SctpOutOfBlues                  3
SctpChecksumErrors              5
SctpOutCtrlChunks               6
SctpOutOrderChunks              7
SctpOutUnorderChunks            8
SctpInCtrlChunks                9
SctpInOrderChunks               10
SctpInUnorderChunks             11
SctpFragUsrMsgs                 12
SctpReasmUsrMsgs                13
SctpOutSCTPPacks                14
SctpInSCTPPacks                 15
SctpNotInTheMib                 99

not a counter
";

    #[test]
    fn snapshot_reads_known_names_and_skips_the_rest() {
        let snapshot = parse_sctp_mib(SAMPLE);
        assert_eq!(snapshot, parse_sctp_mib(SAMPLE));
        assert_eq!(snapshot.counter("SctpCurrEstab"), Some(4));
        assert_eq!(snapshot.counter("SctpActiveEstabs"), Some(1));
        assert_eq!(snapshot.counter("Sctp passiveEstabs"), Some(0));
        assert_eq!(snapshot.counter("SctpAborteds"), Some(2));
        assert_eq!(snapshot.counter("SctpShutdowns"), None);
        assert_eq!(snapshot.counter("SctpOutOfBlues"), Some(3));
        assert_eq!(snapshot.counter("SctpChecksumErrors"), Some(5));
        assert_eq!(snapshot.counter("SctpOutCtrlChunks"), Some(6));
        assert_eq!(snapshot.counter("SctpOutOrderChunks"), Some(7));
        assert_eq!(snapshot.counter("SctpOutUnorderChunks"), Some(8));
        assert_eq!(snapshot.counter("SctpInCtrlChunks"), Some(9));
        assert_eq!(snapshot.counter("SctpInOrderChunks"), Some(10));
        assert_eq!(snapshot.counter("SctpInUnorderChunks"), Some(11));
        assert_eq!(snapshot.counter("SctpFragUsrMsgs"), Some(12));
        assert_eq!(snapshot.counter("SctpReasmUsrMsgs"), Some(13));
        assert_eq!(snapshot.counter("SctpOutSCTPPacks"), Some(14));
        assert_eq!(snapshot.counter("SctpInSCTPPacks"), Some(15));
        assert_eq!(snapshot.counter("SctpNotInTheMib"), None);
        assert_eq!(snapshot.counter("SctpPassiveEstabs"), None);
        assert!(snapshot.values.iter().all(|value| *value != Some(99)));
        assert_eq!(SCTP_MIB_COUNTERS.len(), 17);
        assert!(SCTP_MIB_COUNTERS.contains(&"Sctp passiveEstabs"));
    }

    #[test]
    fn unknown_line_does_not_fill_zeros() {
        let snapshot = parse_sctp_mib("SctpNotInTheMib 4\n\n");
        assert_eq!(snapshot, super::SctpMibSnapshot::default());
        for name in SCTP_MIB_COUNTERS {
            assert_eq!(snapshot.counter(name), None, "{name}");
        }
    }

    #[test]
    fn empty_path_and_missing_file_are_unavailable() {
        let empty = read_sctp_mib(Path::new("")).expect_err("empty path");
        assert_eq!(empty.to_string(), SCTP_MIB_UNAVAILABLE);
        let missing = read_sctp_mib(Path::new("/no/such/sctp-mib-snapshot")).expect_err("missing");
        assert_eq!(missing.to_string(), SCTP_MIB_UNAVAILABLE);
        let directory = read_sctp_mib(Path::new("/")).expect_err("directory");
        assert_eq!(directory.to_string(), SCTP_MIB_UNAVAILABLE);
        assert_ne!(missing.to_string(), "SCTP is not available");
        let proc_path = Path::new(super::SCTP_MIB_PROC_PATH);
        if proc_path.is_file() {
            let snapshot = read_sctp_mib(proc_path).expect("proc");
            assert!(snapshot.counter("SctpCurrEstab").is_some());
            assert_eq!(snapshot.counter("SctpNotInTheMib"), None);
            assert_eq!(snapshot.counter("SctpT1InitExpireds"), None);
        } else {
            let proc_file = read_sctp_mib(proc_path).expect_err("proc");
            assert_eq!(proc_file.to_string(), SCTP_MIB_UNAVAILABLE);
        }
    }

    #[test]
    fn readable_file_uses_the_parser() {
        let path = std::env::temp_dir().join(format!("json-rpc-sctp-mib-{}", std::process::id()));
        fs_write(&path);
        let snapshot = read_sctp_mib(&path).expect("temp file");
        let _ = std::fs::remove_file(&path);
        assert_eq!(snapshot.counter("SctpCurrEstab"), Some(8));
        assert_eq!(snapshot.counter("SctpShutdowns"), None);
    }

    fn fs_write(path: &Path) {
        std::fs::write(path, "SctpCurrEstab 8\nSctpNotInTheMib 1\n").expect("write");
    }

    #[test]
    fn document_path_does_not_read_the_mib() {
        let reader = include_str!("sctp.rs");
        assert!(!reader.contains("read_sctp_mib"));
        assert!(!reader.contains("parse_sctp_mib"));
        assert!(!reader.contains("refuse_ipfix_export"));
        let framing = include_str!("duplex.rs");
        assert!(!framing.contains("read_sctp_mib"));
        assert!(!framing.contains("refuse_ipfix_export"));
    }

    #[test]
    fn ipfix_export_is_refused_before_a_send() {
        let error = refuse_ipfix_export().expect_err("refused");
        assert_eq!(error.to_string(), IPFIX_EXPORT_REFUSED);
        assert_ne!(error.to_string(), "SCTP is not available");
        let production = strip_cfg_test(include_str!("sctp_account.rs"));
        assert!(!production.contains("IpfixExporter"));
        assert!(!production.contains("0x000a"));
    }

    #[test]
    fn session_does_not_call_the_exporter() {
        let reader = include_str!("sctp.rs");
        let framing = include_str!("duplex.rs");
        for source in [reader, framing] {
            assert!(!source.to_ascii_lowercase().contains("ipfix"));
            assert!(!source.contains("IpfixExporter"));
        }
        let encoder = include_str!("ipfix.rs");
        assert!(!encoder.contains("SctpStream"));
        assert!(!encoder.contains("SctpListener"));
        assert!(!encoder.contains("Socket::new"));
        assert!(!encoder.contains("UdpSocket"));
        assert!(!encoder.contains("TcpStream"));
    }

    #[test]
    fn crate_does_not_call_ipsec_policy() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR"));
        let mut files = vec![root.join("Cargo.toml"), root.join("build.rs")];
        collect(&root.join("src"), &mut files);
        let needles = ["IP_IPSEC_POLICY", "IPV6_IPSEC_POLICY", "XFRM"];
        for path in files {
            let text = std::fs::read_to_string(&path).expect("read");
            let production = if path.extension().is_some_and(|ext| ext == "rs") {
                strip_cfg_test(&text)
            } else {
                text
            };
            for needle in needles {
                assert!(
                    !production.contains(needle),
                    "{needle} in {}",
                    path.display()
                );
            }
            assert!(
                !production.contains("SCTP_ACCEPT_ZERO_CHECKSUM ="),
                "option number assigned in {}",
                path.display()
            );
            assert!(
                !production.contains("const SCTP_ACCEPT_ZERO_CHECKSUM"),
                "option number assigned in {}",
                path.display()
            );
        }
    }

    fn collect(dir: &Path, files: &mut Vec<std::path::PathBuf>) {
        let entries = std::fs::read_dir(dir).expect("dir");
        for entry in entries {
            let path = entry.expect("entry").path();
            if path.is_dir() {
                collect(&path, files);
            } else {
                files.push(path);
            }
        }
    }

    fn strip_cfg_test(text: &str) -> String {
        let mut production = String::new();
        let mut rest = text;
        while let Some(index) = rest.find("#[cfg(test)]") {
            production.push_str(&rest[..index]);
            rest = skip_item(&rest[index + "#[cfg(test)]".len()..]);
        }
        production.push_str(rest);
        production
    }

    fn skip_item(text: &str) -> &str {
        let mut start = None;
        for (index, ch) in text.char_indices() {
            if ch == '{' {
                start = Some(index);
                break;
            }
            if ch == ';' {
                return &text[index + 1..];
            }
        }
        let Some(start) = start else {
            return "";
        };
        let mut depth = 0;
        for (index, ch) in text[start..].char_indices() {
            match ch {
                '{' => depth += 1,
                '}' => {
                    depth -= 1;
                    if depth == 0 {
                        return &text[start + index + 1..];
                    }
                }
                _ => {}
            }
        }
        ""
    }
}
