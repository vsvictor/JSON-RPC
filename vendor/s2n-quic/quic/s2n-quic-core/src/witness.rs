// Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.
// SPDX-License-Identifier: Apache-2.0

//! Test-facing observations for the in-tree path scheduler.
//!
//! Production transmit checks one atomic and returns. The mutex is taken only
//! while a test has armed observation, and never across an `.await`.

use core::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::cell::Cell;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::{Condvar, Mutex};
use std::time::Duration;

static OFFSET_US: AtomicU64 = AtomicU64::new(0);
static HOLD_ENTRIES: AtomicU64 = AtomicU64::new(0);
/// Test-only. Zero means the estimator's own latest sample stands.
static PIN_PATH0_RTT_US: AtomicU64 = AtomicU64::new(0);
/// Production sends from the path address. A test on one bound socket turns this off.
static SEND_PATH_SOURCE: AtomicBool = AtomicBool::new(true);
static HOLD_ARMED: AtomicBool = AtomicBool::new(false);
static RECORD: AtomicBool = AtomicBool::new(false);
static OBSERVE: AtomicBool = AtomicBool::new(false);
static DEFER_SAMPLE: AtomicBool = AtomicBool::new(false);
static SCAN_EMPTY: AtomicBool = AtomicBool::new(false);
static WITHHOLD: AtomicBool = AtomicBool::new(false);
static ABANDON: AtomicBool = AtomicBool::new(false);
static SERVER_OPENED: AtomicBool = AtomicBool::new(false);

struct HoldGate {
    armed: bool,
    held: u64,
    waker: Option<std::task::Waker>,
}

static HOLD: Mutex<HoldGate> = Mutex::new(HoldGate {
    armed: false,
    held: 0,
    waker: None,
});
static HOLD_CV: Condvar = Condvar::new();

static CALLER: Mutex<Option<SocketAddr>> = Mutex::new(None);

#[derive(Clone, Debug, Default)]
pub struct Status {
    pub opened: bool,
    pub validated: bool,
    pub abandoned: bool,
    pub scanned: bool,
    pub refused_equal: bool,
    pub local_known: bool,
    pub server_opened: bool,
    pub path0_cid: Vec<u8>,
    pub path1_cid: Vec<u8>,
    pub path0_local: Option<SocketAddr>,
    pub path1_local: Option<SocketAddr>,
    pub path0_remote: Option<SocketAddr>,
    pub path0_rtt_us: u64,
    pub path1_rtt_us: u64,
}

#[derive(Clone, Debug)]
pub struct Sent {
    pub path_id: u8,
    pub local: SocketAddr,
    pub remote: SocketAddr,
    pub dcid: Vec<u8>,
    pub len: usize,
    pub has_stream: bool,
}

/// Sender address and a short prefix of one datagram the server socket received.
#[derive(Clone, Debug)]
pub struct Received {
    pub remote: SocketAddr,
    pub payload: Vec<u8>,
}

struct State {
    status: Status,
    sent: Vec<Sent>,
    received: Vec<Received>,
    abandon: Vec<u8>,
    ack_frequency: Vec<u8>,
}

impl Default for State {
    fn default() -> Self {
        Self {
            status: Status::default(),
            sent: Vec::new(),
            received: Vec::new(),
            abandon: Vec::new(),
            ack_frequency: Vec::new(),
        }
    }
}

static STATE: Mutex<State> = Mutex::new(State {
    status: Status {
        opened: false,
        validated: false,
        abandoned: false,
        scanned: false,
        refused_equal: false,
        local_known: false,
        server_opened: false,
        path0_cid: Vec::new(),
        path1_cid: Vec::new(),
        path0_local: None,
        path1_local: None,
        path0_remote: None,
        path0_rtt_us: 0,
        path1_rtt_us: 0,
    },
    sent: Vec::new(),
    received: Vec::new(),
    abandon: Vec::new(),
    ack_frequency: Vec::new(),
});

std::thread_local! {
    static STREAM_FRAME: Cell<bool> = const { Cell::new(false) };
    /// One-shot server version list. `true` offers version 2. `take` restores `true`.
    static SERVER_OFFERS_V2: Cell<bool> = const { Cell::new(true) };
    /// One-shot ACK frequency. `true` advertises `min_ack_delay`. `take` restores `false`.
    static ACK_FREQUENCY: Cell<bool> = const { Cell::new(false) };
    /// One-shot server `initial_max_path_id`. `true` sends parameter `0x3e`. `take` restores `true`.
    static SERVER_MULTIPATH: Cell<bool> = const { Cell::new(true) };
    /// The endpoint constructed on this thread copies path-test controls.
    static ENGAGED: Cell<bool> = const { Cell::new(false) };
    /// Receive on this thread may append to the shared datagram log.
    static RECORD_SCOPE: Cell<bool> = const { Cell::new(false) };
}

static ISOLATE_HELD: Mutex<bool> = Mutex::new(false);
static ISOLATE_CV: Condvar = Condvar::new();

/// Holds the process-wide path witness for one test.
///
/// The guard is `Send`, so an async test can keep it across `.await`.
/// A second test waits in [`isolate`] until this guard drops. The mutex
/// itself is taken only while entering and leaving.
pub struct Isolate;

impl Isolate {
    fn enter() -> Self {
        let mut held = ISOLATE_HELD.lock().expect("isolate");
        while *held {
            held = ISOLATE_CV.wait(held).expect("isolate wait");
        }
        *held = true;
        Self
    }
}

impl Drop for Isolate {
    fn drop(&mut self) {
        let mut held = ISOLATE_HELD.lock().expect("isolate");
        *held = false;
        drop(held);
        ISOLATE_CV.notify_one();
    }
}

/// One path test at a time owns the shared status, clock, and hold.
pub fn isolate() -> Isolate {
    Isolate::enter()
}

/// Endpoints created on this thread while `on` is set copy the path-test controls.
pub fn engage(on: bool) {
    ENGAGED.with(|cell| cell.set(on));
}

pub fn engaged() -> bool {
    ENGAGED.with(|cell| cell.get())
}

/// Marks receive on this thread as belonging to a path-test endpoint.
pub fn set_record_scope(on: bool) {
    RECORD_SCOPE.with(|cell| cell.set(on));
}

fn record_scope() -> bool {
    RECORD_SCOPE.with(|cell| cell.get())
}

/// The next server endpoint on this thread sends `initial_max_path_id` when `on` is set.
///
/// `take_server_multipath` reads the flag once and restores the typical `true`.
pub fn set_server_multipath(on: bool) {
    SERVER_MULTIPATH.with(|cell| cell.set(on));
}

pub fn take_server_multipath() -> bool {
    SERVER_MULTIPATH.with(|cell| {
        let on = cell.get();
        cell.set(true);
        on
    })
}

pub fn reset() {
    OFFSET_US.store(0, Ordering::Release);
    HOLD_ENTRIES.store(0, Ordering::Release);
    PIN_PATH0_RTT_US.store(0, Ordering::Release);
    SEND_PATH_SOURCE.store(true, Ordering::Release);
    HOLD_ARMED.store(false, Ordering::Release);
    RECORD.store(false, Ordering::Release);
    OBSERVE.store(false, Ordering::Release);
    DEFER_SAMPLE.store(false, Ordering::Release);
    SCAN_EMPTY.store(false, Ordering::Release);
    WITHHOLD.store(false, Ordering::Release);
    ABANDON.store(false, Ordering::Release);
    SERVER_OPENED.store(false, Ordering::Release);
    *CALLER.lock().expect("caller") = None;
    *STATE.lock().expect("state") = State::default();
    let waker = {
        let mut hold = HOLD.lock().expect("hold");
        hold.armed = false;
        hold.held = 0;
        HOLD_CV.notify_all();
        hold.waker.take()
    };
    if let Some(waker) = waker {
        waker.wake();
    }
    STREAM_FRAME.with(|cell| cell.set(false));
    SERVER_OFFERS_V2.with(|cell| cell.set(true));
    ACK_FREQUENCY.with(|cell| cell.set(false));
    SERVER_MULTIPATH.with(|cell| cell.set(true));
}

/// The next server endpoint on this thread offers `0x6b3343cf` when `on` is set.
///
/// `take_server_offers_v2` reads the flag once and restores the typical `true`.
pub fn set_server_offers_v2(on: bool) {
    SERVER_OFFERS_V2.with(|cell| cell.set(on));
}

/// Reads the one-shot server offer and restores the typical `true`.
pub fn take_server_offers_v2() -> bool {
    SERVER_OFFERS_V2.with(|cell| {
        let on = cell.get();
        cell.set(true);
        on
    })
}

/// The next endpoint created on this thread advertises `min_ack_delay` when `on` is set.
///
/// `take_ack_frequency` reads the flag once inside `Endpoint::new` and restores `false`.
pub fn set_ack_frequency(on: bool) {
    ACK_FREQUENCY.with(|cell| cell.set(on));
}

/// Reads the one-shot ACK frequency flag and restores the typical `false`.
pub fn take_ack_frequency() -> bool {
    ACK_FREQUENCY.with(|cell| {
        let on = cell.get();
        cell.set(false);
        on
    })
}

pub fn clock_offset() -> Duration {
    Duration::from_micros(OFFSET_US.load(Ordering::Acquire))
}

pub fn add_clock_us(micros: u64) {
    OFFSET_US.fetch_add(micros, Ordering::Release);
}

pub fn set_pin_path0_rtt_us(micros: Option<u64>) {
    PIN_PATH0_RTT_US.store(micros.unwrap_or(0), Ordering::Release);
}

pub fn pin_path0_rtt_us() -> Option<u64> {
    match PIN_PATH0_RTT_US.load(Ordering::Acquire) {
        0 => None,
        micros => Some(micros),
    }
}

pub fn set_send_path_source(on: bool) {
    SEND_PATH_SOURCE.store(on, Ordering::Release);
}

pub fn send_path_source() -> bool {
    SEND_PATH_SOURCE.load(Ordering::Acquire)
}

pub fn observe(on: bool) {
    OBSERVE.store(on, Ordering::Release);
}

pub fn record(on: bool) {
    RECORD.store(on, Ordering::Release);
}

pub fn set_defer_extra_sample(on: bool) {
    DEFER_SAMPLE.store(on, Ordering::Release);
}

pub fn defer_extra_sample() -> bool {
    DEFER_SAMPLE.load(Ordering::Acquire)
}

pub fn set_withhold_local(on: bool) {
    WITHHOLD.store(on, Ordering::Release);
}

pub fn withhold_local() -> bool {
    WITHHOLD.load(Ordering::Acquire)
}

pub fn set_scan_empty(on: bool) {
    SCAN_EMPTY.store(on, Ordering::Release);
}

pub fn scan_empty() -> bool {
    SCAN_EMPTY.load(Ordering::Acquire)
}

pub fn set_caller(addr: Option<SocketAddr>) {
    *CALLER.lock().expect("caller") = addr;
}

pub fn caller() -> Option<SocketAddr> {
    *CALLER.lock().expect("caller")
}

pub fn request_abandon() {
    ABANDON.store(true, Ordering::Release);
}

pub fn abandon_requested() -> bool {
    ABANDON.load(Ordering::Acquire)
}

pub fn note_server_opened() {
    SERVER_OPENED.store(true, Ordering::Release);
}

pub fn arm_hold() {
    let mut hold = HOLD.lock().expect("hold");
    hold.armed = true;
    hold.held = 0;
    hold.waker = None;
    HOLD_ARMED.store(true, Ordering::Release);
}

pub fn hold_entries() -> u64 {
    HOLD_ENTRIES.load(Ordering::Acquire)
}

/// Server packet processing waits here until [`release_hold`].
///
/// The task yields, so receive and the client transmit keep the path-1 probe
/// moving. Production is the atomic load.
pub fn poll_server_hold(cx: &mut std::task::Context<'_>) -> std::task::Poll<()> {
    if !HOLD_ARMED.load(Ordering::Acquire) {
        return std::task::Poll::Ready(());
    }
    let mut hold = HOLD.lock().expect("hold");
    if !hold.armed {
        return std::task::Poll::Ready(());
    }
    if hold.held == 0 {
        hold.held = 1;
        HOLD_ENTRIES.fetch_add(1, Ordering::Release);
        HOLD_CV.notify_all();
    }
    hold.waker = Some(cx.waker().clone());
    std::task::Poll::Pending
}

pub fn wait_held() {
    let mut hold = HOLD.lock().expect("hold");
    while hold.armed && hold.held == 0 {
        hold = HOLD_CV.wait(hold).expect("wait held");
    }
}

pub fn release_hold() {
    HOLD_ARMED.store(false, Ordering::Release);
    let waker = {
        let mut hold = HOLD.lock().expect("hold");
        hold.armed = false;
        HOLD_CV.notify_all();
        hold.waker.take()
    };
    if let Some(waker) = waker {
        waker.wake();
    }
}

pub fn note_stream_frame() {
    if !RECORD.load(Ordering::Relaxed) {
        return;
    }
    STREAM_FRAME.with(|cell| cell.set(true));
}

fn take_stream_frame() -> bool {
    STREAM_FRAME.with(|cell| cell.replace(false))
}

/// Drops a stream mark that belongs to a connection outside the path test.
pub fn discard_stream_mark() {
    STREAM_FRAME.with(|cell| cell.set(false));
}

pub fn record_sent(path_id: u8, local: SocketAddr, remote: SocketAddr, dcid: &[u8], len: usize) {
    if !RECORD.load(Ordering::Relaxed) {
        return;
    }
    let has_stream = take_stream_frame();
    let mut state = STATE.lock().expect("state");
    if state.sent.len() == 64 {
        state.sent.remove(0);
    }
    state.sent.push(Sent {
        path_id,
        local,
        remote,
        dcid: dcid.to_vec(),
        len,
        has_stream,
    });
}

pub fn note_abandon_wire(path_id: u64, error_code: u64) {
    if !RECORD.load(Ordering::Relaxed) {
        return;
    }
    let mut bytes = vec![0x7e, 0x75];
    push_varint(&mut bytes, path_id);
    push_varint(&mut bytes, error_code);
    STATE.lock().expect("state").abandon.extend(bytes);
}

/// Eight-byte varint of transport parameter id `0xff04de1b`.
pub fn note_ack_frequency_parameter() {
    if !RECORD.load(Ordering::Relaxed) {
        return;
    }
    STATE.lock().expect("state").ack_frequency.extend_from_slice(&[
        0xc0, 0x00, 0x00, 0x00, 0xff, 0x04, 0xde, 0x1b,
    ]);
}

/// `ACK_FREQUENCY` type `0xaf` as the two-byte varint `40 af`, then the four fields.
pub fn note_ack_frequency_frame(sequence: u64, threshold: u64, request_max: u64, reorder: u64) {
    if !RECORD.load(Ordering::Relaxed) {
        return;
    }
    let mut bytes = vec![0x40, 0xaf];
    push_varint(&mut bytes, sequence);
    push_varint(&mut bytes, threshold);
    push_varint(&mut bytes, request_max);
    push_varint(&mut bytes, reorder);
    STATE.lock().expect("state").ack_frequency.extend(bytes);
}

fn push_varint(out: &mut Vec<u8>, value: u64) {
    if value < 64 {
        out.push(value as u8);
        return;
    }
    out.push(0x40 | ((value >> 8) as u8));
    out.push((value & 0xff) as u8);
}

pub fn sent() -> Vec<Sent> {
    STATE.lock().expect("state").sent.clone()
}

pub fn record_received(remote: SocketAddr, payload: &[u8]) {
    if !RECORD.load(Ordering::Relaxed) || !record_scope() {
        return;
    }
    let n = payload.len().min(64);
    let mut state = STATE.lock().expect("state");
    if state.received.len() == 64 {
        state.received.remove(0);
    }
    state.received.push(Received {
        remote,
        payload: payload[..n].to_vec(),
    });
}

pub fn received() -> Vec<Received> {
    STATE.lock().expect("state").received.clone()
}

pub fn clear_sent() {
    let mut state = STATE.lock().expect("state");
    state.sent.clear();
    state.received.clear();
    state.abandon.clear();
    state.ack_frequency.clear();
    STREAM_FRAME.with(|cell| cell.set(false));
}

pub fn abandon_wire() -> Vec<u8> {
    STATE.lock().expect("state").abandon.clone()
}

pub fn ack_frequency_wire() -> Vec<u8> {
    STATE.lock().expect("state").ack_frequency.clone()
}

pub fn status() -> Status {
    let mut status = STATE.lock().expect("state").status.clone();
    status.server_opened = SERVER_OPENED.load(Ordering::Acquire);
    status
}

pub struct PublishedPath {
    pub cid: Vec<u8>,
    pub local: Option<SocketAddr>,
    pub remote: Option<SocketAddr>,
    pub rtt_us: u64,
}

pub struct Published {
    pub opened: bool,
    pub validated: bool,
    pub abandoned: bool,
    pub scanned: bool,
    pub refused_equal: bool,
    pub local_known: bool,
    pub path0: PublishedPath,
    pub path1: Option<PublishedPath>,
}

pub fn publish(published: Published) {
    if !OBSERVE.load(Ordering::Relaxed) {
        return;
    }
    let mut state = STATE.lock().expect("state");
    state.status.opened = published.opened;
    state.status.validated = published.validated;
    state.status.abandoned = published.abandoned;
    state.status.scanned = published.scanned;
    state.status.refused_equal = published.refused_equal;
    state.status.local_known = published.local_known;
    state.status.path0_cid = published.path0.cid;
    state.status.path0_local = published.path0.local;
    state.status.path0_remote = published.path0.remote;
    state.status.path0_rtt_us = published.path0.rtt_us;
    if let Some(path1) = published.path1 {
        state.status.path1_cid = path1.cid;
        state.status.path1_local = path1.local;
        state.status.path1_rtt_us = path1.rtt_us;
    }
}

struct HostAddr {
    ip: IpAddr,
    up: bool,
    loopback: bool,
    link_local: bool,
    usable: bool,
}

fn usable(ip: IpAddr) -> bool {
    if ip.is_unspecified() || ip.is_multicast() {
        return false;
    }
    if let IpAddr::V4(v4) = ip {
        if v4.is_broadcast() {
            return false;
        }
    }
    true
}

fn link_local(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => v4.is_link_local(),
        IpAddr::V6(v6) => (v6.segments()[0] & 0xffc0) == 0xfe80,
    }
}

pub fn host_owns(ip: IpAddr) -> bool {
    list_host().iter().any(|addr| addr.up && addr.ip == ip)
}

pub fn second_from(path0: IpAddr) -> Option<IpAddr> {
    let addrs = list_host();
    if let Some(addr) = addrs.iter().find(|addr| {
        addr.up && addr.usable && !addr.loopback && !addr.link_local && addr.ip != path0
    }) {
        return Some(addr.ip);
    }
    addrs
        .into_iter()
        .find(|addr| addr.up && addr.usable && (addr.loopback || addr.link_local) && addr.ip != path0)
        .map(|addr| addr.ip)
}

pub fn second_host_v4(path0: IpAddr) -> Option<Ipv4Addr> {
    let addrs = list_host();
    let v4 = addrs
        .into_iter()
        .filter(|addr| addr.up && addr.usable && addr.ip != path0)
        .filter_map(|addr| match addr.ip {
            IpAddr::V4(v4) => Some((v4, addr.loopback)),
            IpAddr::V6(_) => None,
        });
    let v4: Vec<_> = v4.collect();
    if let Some((ip, _)) = v4.iter().find(|(_, loopback)| !*loopback) {
        return Some(*ip);
    }
    v4.into_iter().find(|(_, loopback)| *loopback).map(|(ip, _)| ip)
}

#[cfg(unix)]
fn list_host() -> Vec<HostAddr> {
    #[repr(C)]
    struct IfAddrs {
        next: *mut IfAddrs,
        _name: *mut libc_char,
        flags: u32,
        _pad: u32,
        addr: *const u8,
    }
    enum libc_char {}

    extern "C" {
        fn getifaddrs(ifap: *mut *mut IfAddrs) -> i32;
        fn freeifaddrs(ifa: *mut IfAddrs);
    }

    const IFF_UP: u32 = 0x1;
    const IFF_LOOPBACK: u32 = 0x8;
    let mut head = core::ptr::null_mut();
    let rc = unsafe { getifaddrs(&mut head) };
    if rc != 0 || head.is_null() {
        return Vec::new();
    }
    let mut out = Vec::new();
    let mut cursor = head;
    while !cursor.is_null() {
        let node = unsafe { &*cursor };
        if let Some(ip) = read_addr(node.addr) {
            let up = node.flags & IFF_UP != 0;
            let loopback = node.flags & IFF_LOOPBACK != 0 || ip.is_loopback();
            out.push(HostAddr {
                ip,
                up,
                loopback,
                link_local: link_local(ip),
                usable: usable(ip),
            });
        }
        cursor = node.next;
    }
    unsafe { freeifaddrs(head) };
    out
}

#[cfg(unix)]
fn read_addr(addr: *const u8) -> Option<IpAddr> {
    if addr.is_null() {
        return None;
    }
    let family = unsafe { *addr.add(1) };
    if family == 2 {
        let octets = unsafe { core::ptr::read_unaligned(addr.add(4) as *const [u8; 4]) };
        return Some(IpAddr::V4(Ipv4Addr::new(octets[0], octets[1], octets[2], octets[3])));
    }
    if family == 10 || family == 30 {
        let octets = unsafe { core::ptr::read_unaligned(addr.add(8) as *const [u8; 16]) };
        return Some(IpAddr::V6(std::net::Ipv6Addr::from(octets)));
    }
    None
}

#[cfg(not(unix))]
fn list_host() -> Vec<HostAddr> {
    Vec::new()
}
