//! Reassembly before a datagram session sees a frame.
//!
//! Dialect 4.0 releases on the JSON `seq` field. The client session treats
//! `seq` greater than the next expected value as a gap, so [`Reorder`] holds
//! `seq` 1 until `seq` 0 arrives. Dialect 3.0 has no `seq`. [`PacketOrder`]
//! releases those frames on the packet number the header already stores. A
//! hole stays open until that number arrives. Giving up on the hole emits one
//! `-32603` with `data.reason = "stream_gap"`.

use std::collections::{BTreeMap, HashMap, HashSet};

use json_rpc_core::RpcId;
use serde_json::Value;

const HELD_MAX: usize = 1024;

#[derive(Debug, Default)]
pub(crate) struct Reorder {
    next: HashMap<RpcId, u64>,
    held: HashMap<RpcId, BTreeMap<u64, Vec<u8>>>,
    finished: HashSet<RpcId>,
}

impl Reorder {
    pub(crate) fn reset(&mut self, id: &RpcId) {
        self.next.insert(id.clone(), 0);
        self.held.remove(id);
        self.finished.remove(id);
    }

    pub(crate) fn drop_id(&mut self, id: &RpcId) {
        self.next.remove(id);
        self.held.remove(id);
        self.finished.remove(id);
    }

    /// Releases every frame that can leave in order, including frames that
    /// were waiting on `document`.
    pub(crate) fn push(&mut self, document: Vec<u8>) -> Vec<Vec<u8>> {
        let Some(id) = document_id(&document) else {
            return vec![document];
        };
        if self.finished.contains(&id) {
            return Vec::new();
        }
        let Some(seq) = document_seq(&document) else {
            if is_terminal(&document) {
                self.finish(id);
            }
            return vec![document];
        };
        let expected = self.next.get(&id).copied().unwrap_or(0);
        if seq < expected {
            return Vec::new();
        }
        if seq > expected {
            let bucket = self.held.entry(id).or_default();
            if bucket.len() >= HELD_MAX && !bucket.contains_key(&seq) {
                return Vec::new();
            }
            bucket.entry(seq).or_insert(document);
            return Vec::new();
        }
        let mut out = vec![document];
        let mut terminal = is_terminal(out.last().map(Vec::as_slice).unwrap_or_default());
        let mut expected = expected.saturating_add(1);
        while !terminal {
            let Some(next) = self
                .held
                .get_mut(&id)
                .and_then(|bucket| bucket.remove(&expected))
            else {
                break;
            };
            terminal = is_terminal(&next);
            out.push(next);
            expected = expected.saturating_add(1);
        }
        if self.held.get(&id).is_some_and(|bucket| bucket.is_empty()) {
            self.held.remove(&id);
        }
        if terminal {
            self.finish(id);
        } else {
            self.next.insert(id, expected);
        }
        out
    }

    fn finish(&mut self, id: RpcId) {
        self.next.remove(&id);
        self.held.remove(&id);
        self.finished.insert(id);
    }
}

/// Packet-number order for one association.
///
/// `None` as the origin means the carrier has no number (DCCP). Those
/// documents leave in the order they arrived. Any other origin is the first
/// data packet number `encode_packet` writes on that wire.
#[derive(Debug)]
pub(crate) struct PacketOrder {
    next: Option<u64>,
    held: BTreeMap<u64, Option<Vec<u8>>>,
}

impl PacketOrder {
    pub(crate) fn new(origin: Option<u64>) -> Self {
        Self {
            next: origin,
            held: BTreeMap::new(),
        }
    }

    /// Releases documents that are now contiguous from the next expected number.
    ///
    /// `body` is `None` when the packet consumes a number and carries no JSON
    /// document. A number below `next` was already delivered; a repeat of it
    /// is dropped and is not `stream_gap`.
    pub(crate) fn push(&mut self, order: Option<u64>, body: Option<Vec<u8>>) -> Vec<Vec<u8>> {
        let Some(expected) = self.next else {
            return body.into_iter().collect();
        };
        let Some(order) = order else {
            return body.into_iter().collect();
        };
        if order < expected {
            return Vec::new();
        }
        if order > expected {
            if self.held.len() >= HELD_MAX && !self.held.contains_key(&order) {
                return Vec::new();
            }
            self.held.insert(order, body);
            return Vec::new();
        }
        let mut ready = Vec::new();
        self.take(body, &mut ready);
        while let Some(at) = self.next {
            let Some(next) = self.held.remove(&at) else {
                break;
            };
            self.take(next, &mut ready);
        }
        ready
    }

    /// Ends every call that still has a hole with one `stream_gap` document.
    pub(crate) fn give_up(&mut self) -> Vec<Vec<u8>> {
        let held = std::mem::take(&mut self.held);
        let mut seen = HashSet::new();
        let mut gaps = Vec::new();
        for body in held.into_values() {
            let Some(document) = body else {
                continue;
            };
            let Some(id) = document_id(&document) else {
                continue;
            };
            if !seen.insert(id) {
                continue;
            }
            if let Some(gap) = stream_gap_document(&document) {
                gaps.push(gap);
            }
        }
        gaps
    }

    fn take(&mut self, body: Option<Vec<u8>>, ready: &mut Vec<Vec<u8>>) {
        if let Some(document) = body {
            ready.push(document);
        }
        if let Some(next) = self.next {
            self.next = Some(next.saturating_add(1));
        }
    }
}

fn stream_gap_document(sample: &[u8]) -> Option<Vec<u8>> {
    let id = document_id(sample)?;
    let version = json_version(sample);
    let mut error = serde_json::Map::new();
    error.insert("code".to_owned(), serde_json::json!(-32603));
    error.insert("message".to_owned(), serde_json::json!("Internal error"));
    if version == "3.0" {
        error.insert("title".to_owned(), serde_json::json!("Internal error"));
    }
    error.insert(
        "data".to_owned(),
        serde_json::json!({ "reason": "stream_gap" }),
    );
    let value = serde_json::json!({
        "jsonrpc": version,
        "error": Value::Object(error),
        "id": id,
    });
    Some(serde_json::to_vec(&value).unwrap_or_else(|_| {
        br#"{"jsonrpc":"3.0","error":{"code":-32603,"message":"Internal error","title":"Internal error","data":{"reason":"stream_gap"}},"id":null}"#
            .to_vec()
    }))
}

fn json_version(bytes: &[u8]) -> String {
    let Ok(value) = serde_json::from_slice::<Value>(bytes) else {
        return "3.0".to_owned();
    };
    match value.get("jsonrpc").and_then(Value::as_str) {
        Some("4.0") => "4.0".to_owned(),
        _ => "3.0".to_owned(),
    }
}

pub(crate) fn document_id(bytes: &[u8]) -> Option<RpcId> {
    let value: Value = serde_json::from_slice(bytes).ok()?;
    let id = value.get("id").or_else(|| value.get("stream")?.get("id"))?;
    serde_json::from_value(id.clone()).ok()
}

pub(crate) fn document_seq(bytes: &[u8]) -> Option<u64> {
    let value: Value = serde_json::from_slice(bytes).ok()?;
    let seq = value
        .get("seq")
        .or_else(|| value.get("stream")?.get("seq"))?;
    seq.as_u64()
}

pub(crate) fn is_terminal(bytes: &[u8]) -> bool {
    let Ok(value) = serde_json::from_slice::<Value>(bytes) else {
        return false;
    };
    value.get("result").is_some() || value.get("error").is_some()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(seq: u64, data: &str) -> Vec<u8> {
        serde_json::to_vec(&serde_json::json!({
            "jsonrpc": "4.0",
            "stream": { "id": 1, "seq": seq, "data": data }
        }))
        .unwrap()
    }

    fn terminal(seq: u64) -> Vec<u8> {
        serde_json::to_vec(&serde_json::json!({
            "jsonrpc": "4.0",
            "stream": { "id": 1, "seq": seq },
            "result": "done"
        }))
        .unwrap()
    }

    #[test]
    fn seq_one_before_seq_zero_reassembles() {
        let mut reorder = Reorder::default();
        assert!(reorder.push(frame(1, "b")).is_empty());
        let ready = reorder.push(frame(0, "a"));
        assert_eq!(ready.len(), 2);
        assert_eq!(document_seq(&ready[0]), Some(0));
        assert_eq!(document_seq(&ready[1]), Some(1));
        let end = reorder.push(terminal(2));
        assert_eq!(end.len(), 1);
        assert!(is_terminal(&end[0]));
        assert!(reorder.push(frame(3, "late")).is_empty());
    }

    fn v3(body: &str) -> Vec<u8> {
        body.as_bytes().to_vec()
    }

    #[test]
    fn a_filled_packet_hole_is_not_stream_gap() {
        let mut packets = PacketOrder::new(Some(0));
        let chunk = v3(r#"{"jsonrpc":"3.0","stream":{"id":7,"data":"one"}}"#);
        assert!(packets.push(Some(1), Some(chunk.clone())).is_empty());
        let ack = v3(r#"{"jsonrpc":"3.0","ack":{},"id":7}"#);
        let ready = packets.push(Some(0), Some(ack.clone()));
        assert_eq!(ready, vec![ack, chunk]);
        assert!(packets.push(Some(0), Some(v3("{}"))).is_empty());
        assert!(packets.give_up().is_empty());
    }

    #[test]
    fn an_abandoned_packet_hole_is_one_stream_gap() {
        let mut packets = PacketOrder::new(Some(0));
        let end = v3(r#"{"jsonrpc":"3.0","stream":{"id":7},"result":"done"}"#);
        assert!(packets.push(Some(2), Some(end)).is_empty());
        let gaps = packets.give_up();
        assert_eq!(gaps.len(), 1);
        let value: Value = serde_json::from_slice(&gaps[0]).unwrap();
        assert_eq!(value["jsonrpc"], "3.0");
        assert_eq!(value["id"], 7);
        assert_eq!(value["error"]["code"], -32603);
        assert_eq!(value["error"]["data"]["reason"], "stream_gap");
        assert!(value.get("result").is_none());
        assert!(packets.give_up().is_empty());
    }

    #[test]
    fn dccp_releases_a_stream_in_receive_order() {
        let mut packets = PacketOrder::new(None);
        let first = v3(r#"{"jsonrpc":"3.0","ack":{},"id":7}"#);
        let second = v3(r#"{"jsonrpc":"3.0","stream":{"id":7,"data":"one"}}"#);
        assert_eq!(packets.push(None, Some(first.clone())), vec![first]);
        assert_eq!(packets.push(None, Some(second.clone())), vec![second]);
    }
}
