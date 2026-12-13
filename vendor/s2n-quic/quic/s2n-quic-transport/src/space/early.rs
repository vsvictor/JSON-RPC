// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

//! One early STREAM, kept beside the packet spaces.
//!
//! The bytes are encrypted with the 0-RTT key rustls already hands to
//! `on_zero_rtt_keys`. The server reads that stream before the handshake
//! is confirmed.

use bytes::Bytes;
use core::task::{Context, Poll, Waker};

/// Packet protection and header protection for one 0-RTT epoch.
pub struct ZeroRttCrypto<Key, HeaderKey> {
    pub key: Key,
    pub header_key: HeaderKey,
}

/// Application bytes that travel in one 0-RTT STREAM.
///
/// The type is queried by `TypeId` from outside this crate, so it stays
/// free of the endpoint's generic parameters.
#[derive(Debug)]
pub struct EarlyData {
    outbound: Option<Bytes>,
    /// Payload already handed to the 0-RTT sealer.
    sent: bool,
    sent_len: Option<u64>,
    /// Packet numbers consumed by 0-RTT, so 1-RTT does not reuse them.
    packets_sent: u64,
    pn_skipped: bool,
    /// Decrypted STREAM payload waiting for `accept_bi`.
    inbound: Option<Bytes>,
    inbound_taken: bool,
    /// Same payload, replayed into the stream manager once 1-RTT keys exist.
    replay: Option<Bytes>,
    local_opened: bool,
    keys_ready: bool,
    /// The client dropped the 0-RTT sealer when 1-RTT keys were installed.
    keys_discarded: bool,
    /// Hold the first client flight until the application queues a STREAM
    /// or decides the buffer waits for confirmation.
    client_hold: bool,
    hold_released: bool,
    confirmed: bool,
    /// The peer refused 0-RTT. The queued document is written again on 1-RTT.
    rejected: bool,
    confirm_waker: Option<Waker>,
    inbound_waker: Option<Waker>,
}

impl Default for EarlyData {
    fn default() -> Self {
        Self {
            outbound: None,
            sent: false,
            sent_len: None,
            packets_sent: 0,
            pn_skipped: false,
            inbound: None,
            inbound_taken: false,
            replay: None,
            local_opened: false,
            keys_ready: false,
            keys_discarded: false,
            client_hold: false,
            hold_released: false,
            confirmed: false,
            rejected: false,
            confirm_waker: None,
            inbound_waker: None,
        }
    }
}

impl EarlyData {
    pub fn keys_ready(&self) -> bool {
        self.keys_ready
    }

    pub fn mark_keys_ready(&mut self, client: bool) {
        self.keys_ready = true;
        if client && !self.sent {
            self.client_hold = true;
        }
    }

    pub fn mark_keys_discarded(&mut self) {
        self.keys_discarded = true;
    }

    /// The first client datagram stays buffered until early bytes are queued
    /// or the application releases the hold.
    pub fn hold_handshake(&self) -> bool {
        self.client_hold && !self.hold_released && self.outbound.is_none() && !self.sent
    }

    pub fn release_hold(&mut self) {
        self.hold_released = true;
    }

    pub fn can_queue(&self) -> bool {
        self.keys_ready && !self.sent && !self.keys_discarded
    }

    pub fn needs_transmit(&self) -> bool {
        self.outbound.is_some()
    }

    /// Queue one STREAM. Returns false once the 0-RTT sealer is gone.
    pub fn queue_outbound(&mut self, bytes: Bytes) -> bool {
        if self.sent || self.keys_discarded || bytes.is_empty() {
            return false;
        }
        self.outbound = Some(bytes);
        self.hold_released = true;
        true
    }

    pub(crate) fn take_outbound(&mut self) -> Option<Bytes> {
        if self.sent {
            return None;
        }
        self.outbound.take()
    }

    pub(crate) fn restore_outbound(&mut self, bytes: Bytes) {
        if !self.sent {
            self.outbound = Some(bytes);
        }
    }

    pub(crate) fn mark_sent(&mut self, bytes: Bytes) {
        self.sent = true;
        self.sent_len = Some(bytes.len() as u64);
        self.packets_sent = self.packets_sent.saturating_add(1);
        self.hold_released = true;
        // The sealed bytes stay out of `replay`. Replaying them would deliver
        // the client's own request on its receive path.
        let _kept = bytes;
    }

    pub(crate) fn sent_len(&self) -> Option<u64> {
        self.sent_len
    }

    pub(crate) fn packets_sent(&self) -> u64 {
        self.packets_sent
    }

    pub(crate) fn take_pn_skip(&mut self) -> bool {
        if self.pn_skipped || self.packets_sent == 0 {
            return false;
        }
        self.pn_skipped = true;
        true
    }

    pub(crate) fn take_local_open(&mut self) -> Option<u64> {
        if self.local_opened {
            return None;
        }
        let len = self.sent_len?;
        self.local_opened = true;
        Some(len)
    }

    pub fn deliver_inbound(&mut self, bytes: Bytes) {
        if self.inbound_taken || self.inbound.is_some() {
            return;
        }
        self.replay = Some(bytes.clone());
        self.inbound = Some(bytes);
        if let Some(waker) = self.inbound_waker.take() {
            waker.wake();
        }
    }

    /// `Ready(Some)` is the one early STREAM. `Pending` means it may still arrive.
    pub fn poll_inbound(&mut self, cx: &mut Context<'_>) -> Poll<Option<Bytes>> {
        if let Some(bytes) = self.take_inbound() {
            return Poll::Ready(Some(bytes));
        }
        self.inbound_waker = Some(cx.waker().clone());
        Poll::Pending
    }

    pub fn take_inbound(&mut self) -> Option<Bytes> {
        if self.inbound_taken {
            return None;
        }
        let bytes = self.inbound.take()?;
        self.inbound_taken = true;
        Some(bytes)
    }

    pub(crate) fn take_replay(&mut self) -> Option<Bytes> {
        self.replay.take()
    }

    pub fn poll_confirmed(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        if self.confirmed {
            return Poll::Ready(());
        }
        self.confirm_waker = Some(cx.waker().clone());
        Poll::Pending
    }

    pub fn confirm(&mut self) {
        if self.confirmed {
            return;
        }
        self.confirmed = true;
        if let Some(waker) = self.confirm_waker.take() {
            waker.wake();
        }
    }

    /// The handshake finished and the peer did not accept early data.
    pub fn reject(&mut self) {
        self.rejected = true;
        self.confirm();
    }

    pub fn was_rejected(&self) -> bool {
        self.rejected
    }
}

/// STREAM id 0, offset 0, with an explicit length so the following
/// `0x00` bytes are PADDING and not stream data.
pub(crate) fn parse_early_stream(payload: &[u8]) -> Option<Vec<u8>> {
    let mut index = 0;
    while index < payload.len() && payload[index] == 0x00 {
        index += 1;
    }
    if index >= payload.len() {
        return None;
    }
    let tag = payload[index];
    if !(0x08..=0x0f).contains(&tag) {
        return None;
    }
    index += 1;
    let (stream_id, used) = read_varint(&payload[index..])?;
    if stream_id != 0 {
        return None;
    }
    index += used;
    if tag & 0x04 != 0 {
        let (_, used) = read_varint(&payload[index..])?;
        index += used;
    }
    if tag & 0x02 != 0 {
        let (len, used) = read_varint(&payload[index..])?;
        index += used;
        let len = usize::try_from(len).ok()?;
        let end = index.checked_add(len)?;
        if end > payload.len() {
            return None;
        }
        return Some(payload[index..end].to_vec());
    }
    Some(payload[index..].to_vec())
}

fn read_varint(input: &[u8]) -> Option<(u64, usize)> {
    let first = *input.first()?;
    let len = 1usize << (first >> 6);
    if input.len() < len {
        return None;
    }
    let mut value = u64::from(first & 0x3f);
    for byte in &input[1..len] {
        value = (value << 8) | u64::from(*byte);
    }
    Some((value, len))
}
