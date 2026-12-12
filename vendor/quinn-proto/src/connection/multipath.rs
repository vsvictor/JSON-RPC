//! RFC 10069 path automaton.
//!
//! The automaton runs only after both peers advertise `initial_max_path_id`.
//! Path 0 keeps Quinn's existing Data-space loss and congestion state. Every
//! other path id gets its own number space, starting at 0, and its own copy of
//! Quinn's congestion controller and MTU discovery. This module does not bind
//! a socket. The local address is the one the caller supplied, or the one a
//! datagram already carried. It is never invented here.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::net::{IpAddr, SocketAddr};

use crate::config::TransportConfig;
use crate::connection::RttEstimator;
use crate::connection::mtud::MtuDiscovery;
use crate::frame::StreamMeta;
use crate::packet::SpaceId;
use crate::range_set::ArrayRangeSet;
use crate::token::ResetToken;
use crate::{ConnectionId, Duration, Instant, TransportError, VarInt, congestion};

/// A datagram of this size is what RFC 9000 requires before a path is usable.
pub(super) const MIN_PATH_DATAGRAM: usize = 1200;

/// RFC 10069 state for one connection. Inactive until both limits are known.
pub(super) struct Multipath {
    negotiated: bool,
    local_limit: u32,
    peer_limit: u32,
    paths: BTreeMap<u32, Path>,
    abandon_queue: VecDeque<(u32, u64)>,
    local_cids: HashMap<ConnectionId, u32>,
    /// PATH_NEW_CONNECTION_ID frames waiting for a path-0 1-RTT packet.
    new_cids: VecDeque<QueuedPathCid>,
    #[cfg_attr(not(test), allow(dead_code))]
    paths_blocked: Option<u64>,
    /// Non-probing packet from a new address, applied after the frames are known.
    migration_candidate: Option<(u32, SocketAddr, usize)>,
    /// STREAM frames a PATH_ACK just retired or lost. The connection applies them.
    acked_streams: Vec<StreamMeta>,
    lost_streams: Vec<StreamMeta>,
}

pub(super) struct QueuedPathCid {
    pub(super) path_id: u32,
    pub(super) sequence: u64,
    pub(super) id: ConnectionId,
    pub(super) reset_token: ResetToken,
}

/// One datagram for a path id above 0. The address is the one a datagram already carried.
pub(super) struct OutboundPath {
    pub(super) path_id: u32,
    pub(super) remote: SocketAddr,
    pub(super) dst_cid: ConnectionId,
    pub(super) challenge: Option<u64>,
    pub(super) response: Option<u64>,
    pub(super) acks: ArrayRangeSet,
    pub(super) abandons: Vec<(u32, u64)>,
}

fn send_budget(path: &Path) -> usize {
    if path.abandoned {
        return 0;
    }
    if !path.amplify_limited || path.validated {
        usize::MAX
    } else {
        path.bytes_recv
            .saturating_mul(3)
            .saturating_sub(path.bytes_sent)
    }
}

struct Path {
    next_packet_number: u64,
    largest_acked: Option<u64>,
    sent: BTreeMap<u64, Sent>,
    abandoned: bool,
    abandon_sent: bool,
    reply_queued: bool,
    status_seq: Option<u64>,
    #[cfg_attr(not(test), allow(dead_code))]
    backup: bool,
    local_has_cid: bool,
    peer_has_cid: bool,
    next_local_seq: u64,
    retired_peer_below: u64,
    peer_cid: Option<ConnectionId>,
    peer_cid_seq: Option<u64>,
    /// Address taken from a datagram, or the path-0 peer when this endpoint opens the path.
    remote: Option<SocketAddr>,
    /// Local address the caller named, or the second address of this host.
    local: Option<SocketAddr>,
    /// Last measured sample. `None` until the validation probe or a PATH_ACK.
    last_rtt: Option<Duration>,
    /// Instant the PATH_CHALLENGE left. The response turns it into `last_rtt`.
    probe_sent: Option<Instant>,
    /// Largest packet number received on this path. Zero until the first packet.
    rx_packet: u64,
    received: ArrayRangeSet,
    pending_acks: ArrayRangeSet,
    /// A new ack-eliciting packet has arrived since the last PATH_ACK we sent.
    /// Ranges themselves stay until the peer acknowledges the packet that carried them.
    ack_pending: bool,
    /// PATH_RESPONSE token owed on this path. It is not written on the path-0 socket.
    response: Option<u64>,
    validation_deadline: Option<Instant>,
    validated: bool,
    challenge: Option<u64>,
    /// The token is still owed on the wire. It stays stored after a send so PATH_RESPONSE can match.
    challenge_pending: bool,
    /// A challenge already left in a datagram shorter than 1200. The padded one waits for budget.
    challenge_short_sent: bool,
    /// The client that opens a path may send before it has received anything.
    /// A path learned from the peer is limited to three times the bytes received.
    amplify_limited: bool,
    opened_by_us: bool,
    bytes_recv: usize,
    bytes_sent: usize,
    #[cfg_attr(not(test), allow(dead_code))]
    mtu_ok: bool,
    books: Option<PathBooks>,
    #[cfg_attr(not(test), allow(dead_code))]
    cids_blocked_at: Option<u64>,
}

struct Sent {
    time: Instant,
    size: u16,
    /// Largest received number this packet acknowledged. `None` when it carried no PATH_ACK.
    largest_acked: Option<u64>,
    /// STREAM frames this packet carried. Empty for a challenge or an ack.
    streams: Vec<StreamMeta>,
}

struct PathBooks {
    congestion: Box<dyn congestion::Controller>,
    mtud: MtuDiscovery,
    rtt: RttEstimator,
    in_flight: u64,
}

impl PathBooks {
    fn new(now: Instant, config: &TransportConfig, allow_mtud: bool) -> Self {
        let congestion = config
            .congestion_controller_factory
            .clone()
            .build(now, config.get_initial_mtu());
        let mtud = match config.mtu_discovery_config.as_ref() {
            Some(mtud_config) if allow_mtud => MtuDiscovery::new(
                config.get_initial_mtu(),
                config.min_mtu,
                None,
                mtud_config.clone(),
            ),
            _ => MtuDiscovery::disabled(config.get_initial_mtu(), config.min_mtu),
        };
        Self {
            congestion,
            mtud,
            rtt: RttEstimator::new(config.initial_rtt),
            in_flight: 0,
        }
    }
}

impl Path {
    fn fresh() -> Self {
        Self {
            next_packet_number: 0,
            largest_acked: None,
            sent: BTreeMap::new(),
            abandoned: false,
            abandon_sent: false,
            reply_queued: false,
            status_seq: None,
            backup: false,
            local_has_cid: false,
            peer_has_cid: false,
            next_local_seq: 0,
            retired_peer_below: 0,
            peer_cid: None,
            peer_cid_seq: None,
            remote: None,
            local: None,
            last_rtt: None,
            probe_sent: None,
            rx_packet: 0,
            received: ArrayRangeSet::new(),
            pending_acks: ArrayRangeSet::new(),
            ack_pending: false,
            response: None,
            validation_deadline: None,
            validated: false,
            challenge: None,
            challenge_pending: false,
            challenge_short_sent: false,
            amplify_limited: false,
            opened_by_us: false,
            bytes_recv: 0,
            bytes_sent: 0,
            mtu_ok: false,
            books: None,
            cids_blocked_at: None,
        }
    }
}

impl Multipath {
    pub(super) fn inactive() -> Self {
        Self {
            negotiated: false,
            local_limit: 0,
            peer_limit: 0,
            paths: BTreeMap::new(),
            abandon_queue: VecDeque::new(),
            local_cids: HashMap::new(),
            new_cids: VecDeque::new(),
            paths_blocked: None,
            migration_candidate: None,
            acked_streams: Vec::new(),
            lost_streams: Vec::new(),
        }
    }

    pub(super) fn active(&self) -> bool {
        self.negotiated
    }

    /// Both `Some` values turn the automaton on. One side, or neither, leaves it off.
    /// A value above `2^32 - 1` is `TRANSPORT_PARAMETER_ERROR`. A zero-length CID is
    /// legal until both sides advertise the parameter, and then it is `PROTOCOL_VIOLATION`.
    pub(super) fn negotiate(
        local_cid_len: usize,
        remote_cid_len: usize,
        local: Option<VarInt>,
        peer: Option<VarInt>,
    ) -> Result<Option<(u32, u32)>, TransportError> {
        let (Some(local), Some(peer)) = (local, peer) else {
            return Ok(None);
        };
        if local.into_inner() > u64::from(u32::MAX) || peer.into_inner() > u64::from(u32::MAX) {
            return Err(TransportError::TRANSPORT_PARAMETER_ERROR(
                "initial_max_path_id",
            ));
        }
        if local_cid_len == 0 || remote_cid_len == 0 {
            return Err(TransportError::PROTOCOL_VIOLATION(
                "initial_max_path_id with a zero-length connection ID",
            ));
        }
        Ok(Some((local.into_inner() as u32, peer.into_inner() as u32)))
    }

    /// Record the negotiated limits and path 0. Path 0 is already validated by the
    /// handshake. Path 1 stays closed, and no socket is bound.
    pub(super) fn activate(
        &mut self,
        local_limit: u32,
        peer_limit: u32,
        local_cid: ConnectionId,
        remote_cid: ConnectionId,
    ) {
        self.negotiated = true;
        self.local_limit = local_limit;
        self.peer_limit = peer_limit;
        let mut path = Path::fresh();
        path.local_has_cid = true;
        path.peer_has_cid = true;
        path.peer_cid = Some(remote_cid);
        path.peer_cid_seq = Some(0);
        path.validated = true;
        // The handshake CID occupies sequence 0 on path 0.
        path.next_local_seq = 1;
        self.paths.insert(0, path);
        if !local_cid.is_empty() {
            self.local_cids.insert(local_cid, 0);
        }
    }

    pub(super) fn path_of_local_cid(&self, cid: ConnectionId) -> Option<u32> {
        self.local_cids.get(&cid).copied()
    }

    fn max_id(&self) -> u32 {
        self.local_limit.min(self.peer_limit)
    }

    fn in_limit(&self, path_id: u64) -> Result<u32, TransportError> {
        if path_id > u64::from(u32::MAX) || path_id > u64::from(self.max_id()) {
            return Err(TransportError::PROTOCOL_VIOLATION(
                "path id above the announced maximum",
            ));
        }
        Ok(path_id as u32)
    }

    /// Client only. Both sides must already hold a CID for this unused path id.
    /// The challenge is the caller's token. No address is accepted or bound.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(super) fn open_path(
        &mut self,
        is_client: bool,
        path_id: u32,
        challenge: u64,
        now: Instant,
        config: &TransportConfig,
        allow_mtud: bool,
    ) -> Result<(), OpenPathError> {
        if !is_client {
            return Err(OpenPathError::ServerDoesNotOpen);
        }
        if !self.negotiated {
            return Err(OpenPathError::NotNegotiated);
        }
        if path_id == 0 {
            return Err(OpenPathError::AlreadyUsed);
        }
        if path_id > self.max_id() {
            return Err(OpenPathError::AboveLimit);
        }
        let Some(path) = self.paths.get_mut(&path_id) else {
            return Err(OpenPathError::MissingCid);
        };
        if path.abandoned {
            return Err(OpenPathError::Abandoned);
        }
        if path.opened_by_us || path.books.is_some() {
            return Err(OpenPathError::AlreadyUsed);
        }
        if !path.local_has_cid || !path.peer_has_cid {
            return Err(OpenPathError::MissingCid);
        }
        path.opened_by_us = true;
        path.validated = false;
        path.challenge = Some(challenge);
        path.challenge_pending = true;
        path.challenge_short_sent = false;
        path.amplify_limited = false;
        path.books = Some(PathBooks::new(now, config, allow_mtud));
        Ok(())
    }

    /// A packet arrived on a CID this endpoint issued for `path_id`.
    /// The address is the datagram's source. It is stored once and never invented.
    /// Until PATH_RESPONSE, the RFC 9000 anti-amplification limit applies.
    pub(super) fn observe_peer_path(
        &mut self,
        path_id: u32,
        remote: SocketAddr,
        now: Instant,
        config: &TransportConfig,
        allow_mtud: bool,
    ) {
        if !self.negotiated || path_id == 0 {
            return;
        }
        let Some(path) = self.paths.get_mut(&path_id) else {
            return;
        };
        // Keep the first datagram address even when this endpoint already opened the path.
        if path.remote.is_none() {
            path.remote = Some(remote);
        }
        if path.abandoned || path.validated || path.opened_by_us {
            return;
        }
        path.amplify_limited = true;
        if path.books.is_none() {
            path.books = Some(PathBooks::new(now, config, allow_mtud));
        }
    }

    /// `true` when this path id is already in use at a different address.
    /// The first datagram, where `remote` is empty, is an opening, not a migration.
    pub(super) fn remote_differs(&self, path_id: u32, remote: SocketAddr) -> bool {
        self.paths.get(&path_id).is_some_and(|path| {
            !path.abandoned && path.remote.is_some_and(|current| current != remote)
        })
    }

    pub(super) fn clear_migration_candidate(&mut self) {
        self.migration_candidate = None;
    }

    pub(super) fn set_migration_candidate(&mut self, path_id: u32, remote: SocketAddr, len: usize) {
        self.migration_candidate = Some((path_id, remote, len));
    }

    pub(super) fn take_migration_candidate(&mut self) -> Option<(u32, SocketAddr, usize)> {
        self.migration_candidate.take()
    }

    /// Move an active path id onto `remote`. CIDs stay on this path id. Path 0 is untouched.
    /// Bytes already sent on the previous address do not count toward the new anti-amplification limit.
    pub(super) fn migrate_active_path(
        &mut self,
        path_id: u32,
        remote: SocketAddr,
        challenge: u64,
        len: usize,
        now: Instant,
        config: &TransportConfig,
        allow_mtud: bool,
    ) {
        if path_id == 0 {
            return;
        }
        let Some(path) = self.paths.get_mut(&path_id) else {
            return;
        };
        if path.abandoned || path.remote.is_none() {
            return;
        }
        path.remote = Some(remote);
        path.validated = false;
        path.challenge = Some(challenge);
        path.challenge_pending = true;
        path.challenge_short_sent = false;
        path.amplify_limited = true;
        path.bytes_recv = len;
        path.bytes_sent = 0;
        path.validation_deadline = None;
        path.mtu_ok = len >= MIN_PATH_DATAGRAM;
        if path.books.is_none() {
            path.books = Some(PathBooks::new(now, config, allow_mtud));
        }
    }

    /// `padded` means the datagram was at least 1200 bytes. A shorter one stays pending
    /// until the anti-amplification budget can carry the padded challenge.
    pub(super) fn note_challenge_sent(&mut self, path_id: u32, padded: bool, now: Instant) {
        let Some(path) = self.paths.get_mut(&path_id) else {
            return;
        };
        path.probe_sent = Some(now);
        if padded {
            path.challenge_pending = false;
            path.challenge_short_sent = false;
        } else {
            path.challenge_pending = true;
            path.challenge_short_sent = true;
        }
    }

    /// `true` only when `token` matches the challenge stored for this path id.
    /// A stored probe becomes this path's last RTT.
    pub(super) fn on_path_response(&mut self, path_id: u32, token: u64, now: Instant) -> bool {
        let Some(path) = self.paths.get_mut(&path_id) else {
            return false;
        };
        if path.abandoned {
            return false;
        }
        if path.validated {
            return false;
        }
        if path.challenge == Some(token) {
            if let Some(sent) = path.probe_sent {
                path.last_rtt = Some(now.checked_duration_since(sent).unwrap_or(Duration::ZERO));
            }
            path.validated = true;
            path.challenge = None;
            path.challenge_pending = false;
            path.challenge_short_sent = false;
            path.amplify_limited = false;
            path.validation_deadline = None;
            true
        } else {
            false
        }
    }

    /// A failed check consumes the path id and queues PATH_ABANDON with error 0.
    pub(super) fn fail_validation(&mut self, path_id: u32) {
        if !self.negotiated || path_id == 0 || path_id > self.max_id() {
            return;
        }
        self.mark_abandoned(path_id, 0);
    }

    pub(super) fn on_abandon(&mut self, path_id: u64, error_code: u64) -> Result<(), TransportError> {
        if !self.negotiated {
            return Ok(());
        }
        let path_id = self.in_limit(path_id)?;
        self.mark_abandoned(path_id, error_code);
        Ok(())
    }

    fn mark_abandoned(&mut self, path_id: u32, error_code: u64) {
        let path = self.paths.entry(path_id).or_insert_with(Path::fresh);
        path.abandoned = true;
        path.validated = false;
        path.local_has_cid = false;
        path.peer_has_cid = false;
        path.peer_cid = None;
        path.peer_cid_seq = None;
        path.challenge = None;
        path.challenge_pending = false;
        path.challenge_short_sent = false;
        path.response = None;
        path.validation_deadline = None;
        path.opened_by_us = false;
        self.local_cids.retain(|_, owner| *owner != path_id);
        if !path.abandon_sent && !path.reply_queued {
            path.reply_queued = true;
            self.abandon_queue.push_back((path_id, error_code));
        }
    }

    pub(super) fn has_pending_abandon(&self) -> bool {
        !self.abandon_queue.is_empty()
    }

    pub(super) fn take_pending_abandons(&mut self) -> Vec<(u32, u64)> {
        self.abandon_queue.drain(..).collect()
    }

    pub(super) fn requeue_abandon(&mut self, path_id: u32, error_code: u64) {
        self.abandon_queue.push_front((path_id, error_code));
    }

    pub(super) fn mark_abandon_sent(&mut self, path_id: u32) {
        if let Some(path) = self.paths.get_mut(&path_id) {
            path.abandon_sent = true;
        }
    }

    /// Shared sequence space for PATH_STATUS_AVAILABLE and PATH_STATUS_BACKUP.
    /// An equal or smaller sequence does not replace a newer state.
    pub(super) fn on_status(
        &mut self,
        path_id: u64,
        sequence: u64,
        backup: bool,
    ) -> Result<(), TransportError> {
        if !self.negotiated {
            return Ok(());
        }
        let path_id = self.in_limit(path_id)?;
        let path = self.paths.entry(path_id).or_insert_with(Path::fresh);
        if path.abandoned || path.status_seq.is_some_and(|current| sequence <= current) {
            return Ok(());
        }
        path.status_seq = Some(sequence);
        path.backup = backup;
        Ok(())
    }

    /// MAX_PATH_ID only raises the peer limit. A smaller or equal value is ignored.
    pub(super) fn raise_peer_limit(&mut self, value: u64) -> Result<(), TransportError> {
        if !self.negotiated {
            return Ok(());
        }
        if value > u64::from(u32::MAX) {
            return Err(TransportError::PROTOCOL_VIOLATION("MAX_PATH_ID"));
        }
        let value = value as u32;
        if value > self.peer_limit {
            self.peer_limit = value;
        }
        Ok(())
    }

    /// Informational. Does not change either limit.
    pub(super) fn on_paths_blocked(&mut self, limit: u64) -> Result<(), TransportError> {
        if !self.negotiated {
            return Ok(());
        }
        if limit > u64::from(self.local_limit) {
            return Err(TransportError::PROTOCOL_VIOLATION("PATHS_BLOCKED"));
        }
        self.paths_blocked = Some(limit);
        Ok(())
    }

    /// Informational. Does not change the CID limit. A next sequence past the
    /// next CID this endpoint would issue is `PROTOCOL_VIOLATION`.
    pub(super) fn on_path_cids_blocked(
        &mut self,
        path_id: u64,
        next_sequence: u64,
    ) -> Result<(), TransportError> {
        if !self.negotiated {
            return Ok(());
        }
        let path_id = self.in_limit(path_id)?;
        let path = self.paths.entry(path_id).or_insert_with(Path::fresh);
        if path.abandoned {
            return Ok(());
        }
        if next_sequence > path.next_local_seq {
            return Err(TransportError::PROTOCOL_VIOLATION("PATH_CIDS_BLOCKED"));
        }
        path.cids_blocked_at = Some(next_sequence);
        Ok(())
    }

    /// Issues one local CID and returns the path-local sequence, starting at 0.
    pub(super) fn grant_local_cid(
        &mut self,
        path_id: u32,
        cid: ConnectionId,
    ) -> Result<u64, TransportError> {
        if !self.negotiated {
            return Err(TransportError::PROTOCOL_VIOLATION(
                "multipath is not negotiated",
            ));
        }
        let path_id = self.in_limit(u64::from(path_id))?;
        let path = self.paths.entry(path_id).or_insert_with(Path::fresh);
        if path.abandoned {
            return Err(TransportError::PROTOCOL_VIOLATION("path id is abandoned"));
        }
        let sequence = path.next_local_seq;
        path.local_has_cid = true;
        path.next_local_seq = sequence.saturating_add(1);
        self.local_cids.insert(cid, path_id);
        Ok(sequence)
    }

    pub(super) fn grant_peer_cid(
        &mut self,
        path_id: u64,
        sequence: u64,
        retire_prior_to: u64,
        id: ConnectionId,
    ) -> Result<(), TransportError> {
        if !self.negotiated {
            return Ok(());
        }
        if retire_prior_to > sequence {
            return Err(TransportError::PROTOCOL_VIOLATION(
                "PATH_NEW_CONNECTION_ID retiring unissued CIDs",
            ));
        }
        let path_id = self.in_limit(path_id)?;
        let path = self.paths.entry(path_id).or_insert_with(Path::fresh);
        if path.abandoned || sequence < path.retired_peer_below {
            return Ok(());
        }
        // A smaller retire_prior_to must not drop a floor a PATH_RETIRE already raised.
        if retire_prior_to > path.retired_peer_below {
            path.retired_peer_below = retire_prior_to;
        }
        path.peer_has_cid = sequence >= retire_prior_to;
        if path.peer_has_cid && path.peer_cid_seq.is_none_or(|current| sequence >= current) {
            path.peer_cid = Some(id);
            path.peer_cid_seq = Some(sequence);
        }
        Ok(())
    }

    pub(super) fn retire_peer_cid(
        &mut self,
        path_id: u64,
        sequence: u64,
    ) -> Result<(), TransportError> {
        if !self.negotiated {
            return Ok(());
        }
        let path_id = self.in_limit(path_id)?;
        let Some(path) = self.paths.get_mut(&path_id) else {
            return Ok(());
        };
        if path.abandoned {
            return Ok(());
        }
        match path.peer_cid_seq {
            Some(current) if sequence == current => {
                let retired_through = sequence.saturating_add(1);
                if retired_through > path.retired_peer_below {
                    path.retired_peer_below = retired_through;
                }
                path.peer_has_cid = false;
                path.peer_cid = None;
                path.peer_cid_seq = None;
            }
            Some(current) if sequence < current => {
                // An older sequence must not retire the CID that replaced it.
                if sequence > path.retired_peer_below {
                    path.retired_peer_below = sequence;
                }
            }
            _ => {
                if path.peer_cid_seq.is_none() && sequence > path.retired_peer_below {
                    path.retired_peer_below = sequence;
                }
            }
        }
        Ok(())
    }

    /// NEW_CONNECTION_ID stays the path-0 CID. Inactive connections ignore it.
    pub(super) fn note_path0_peer_cid(&mut self, sequence: u64, id: ConnectionId) {
        if !self.negotiated {
            return;
        }
        let Some(path) = self.paths.get_mut(&0) else {
            return;
        };
        if sequence < path.retired_peer_below {
            return;
        }
        if path.peer_cid_seq.is_some_and(|current| sequence < current) {
            return;
        }
        path.peer_has_cid = true;
        path.peer_cid = Some(id);
        path.peer_cid_seq = Some(sequence);
    }

    pub(super) fn admit_send(&mut self, path_id: u32, bytes: usize) -> bool {
        let Some(path) = self.paths.get_mut(&path_id) else {
            return false;
        };
        if path.abandoned {
            return false;
        }
        if path.amplify_limited && !path.validated {
            let budget = path.bytes_recv.saturating_mul(3);
            if path.bytes_sent.saturating_add(bytes) > budget {
                return false;
            }
        }
        path.bytes_sent = path.bytes_sent.saturating_add(bytes);
        true
    }

    pub(super) fn record_recv(&mut self, path_id: u32, len: usize) {
        if let Some(path) = self.paths.get_mut(&path_id) {
            path.bytes_recv = path.bytes_recv.saturating_add(len);
        }
    }

    pub(super) fn note_datagram(&mut self, path_id: u32, len: usize) {
        if len >= MIN_PATH_DATAGRAM {
            if let Some(path) = self.paths.get_mut(&path_id) {
                path.mtu_ok = true;
            }
        }
    }

    /// Packet numbers for path id 0 stay in the Data space. Other path ids start at 0.
    pub(super) fn allocate_packet_number(&mut self, path_id: u32) -> Result<u64, OpenPathError> {
        if path_id == 0 {
            return Err(OpenPathError::AlreadyUsed);
        }
        let Some(path) = self.paths.get_mut(&path_id) else {
            return Err(OpenPathError::NotNegotiated);
        };
        if path.abandoned {
            return Err(OpenPathError::Abandoned);
        }
        if path.books.is_none() {
            return Err(OpenPathError::NotNegotiated);
        }
        let number = path.next_packet_number;
        path.next_packet_number = number.saturating_add(1);
        Ok(number)
    }

    pub(super) fn note_sent(
        &mut self,
        path_id: u32,
        pn: u64,
        now: Instant,
        size: u16,
        largest_acked: Option<u64>,
        streams: Vec<StreamMeta>,
    ) {
        let Some(path) = self.paths.get_mut(&path_id) else {
            return;
        };
        let Some(books) = path.books.as_mut() else {
            return;
        };
        path.sent.insert(
            pn,
            Sent {
                time: now,
                size,
                largest_acked,
                streams,
            },
        );
        let bytes = u64::from(size);
        books.in_flight = books.in_flight.saturating_add(bytes);
        books.congestion.on_sent(now, bytes, pn);
    }

    /// PATH_ACK for a path id other than 0. Path 0 is applied by the caller to the
    /// Data space, so this method does not keep a second controller for it.
    pub(super) fn on_path_ack(
        &mut self,
        path_id: u32,
        ack: &crate::frame::Ack,
        now: Instant,
        packet_threshold: u64,
    ) -> Result<(), TransportError> {
        if !self.negotiated || path_id == 0 {
            return Ok(());
        }
        if path_id > self.max_id() {
            return Err(TransportError::PROTOCOL_VIOLATION(
                "path id above the announced maximum",
            ));
        }
        let Some(path) = self.paths.get_mut(&path_id) else {
            return Ok(());
        };
        if path.abandoned || path.books.is_none() {
            return Ok(());
        }
        if ack.largest >= path.next_packet_number {
            return Err(TransportError::PROTOCOL_VIOLATION("unsent packet acked"));
        }

        let mut acked = Vec::new();
        for range in ack.iter() {
            for (&pn, sent) in path.sent.range(range.clone()) {
                acked.push((
                    pn,
                    sent.time,
                    sent.size,
                    sent.largest_acked,
                    sent.streams.clone(),
                ));
            }
        }

        let mut acked_frames = Vec::new();
        let mut lost_frames = Vec::new();
        let mut books = path.books.take().expect("books checked");
        let mut newest: Option<(u64, Instant)> = None;
        for (pn, sent_at, size, covered, streams) in acked {
            path.sent.remove(&pn);
            acked_frames.extend(streams);
            // The peer has the ranges this packet carried. A packet that carried
            // none does not cut them. Loss does not either: that entry is dropped below.
            if let Some(covered) = covered {
                path.pending_acks.remove(0..(covered + 1));
            }
            let bytes = u64::from(size);
            books.in_flight = books.in_flight.saturating_sub(bytes);
            let rtt = books.rtt;
            books
                .congestion
                .on_ack(now, sent_at, bytes, false, &rtt);
            if books.mtud.on_acked(SpaceId::Data, pn, size) {
                let mtu = books.mtud.current_mtu();
                books.congestion.on_mtu_update(mtu);
            }
            if path.largest_acked.is_none_or(|largest| pn > largest) {
                path.largest_acked = Some(pn);
            }
            if newest.is_none_or(|(best, _)| pn > best) {
                newest = Some((pn, sent_at));
            }
        }
        if let Some((_, sent_at)) = newest {
            let rtt = now.checked_duration_since(sent_at).unwrap_or(Duration::ZERO);
            books.rtt.update(Duration::ZERO, rtt);
            path.last_rtt = books.rtt.latest_sample();
        }

        let largest = ack.largest;
        let lost: Vec<u64> = path
            .sent
            .range(..largest)
            .filter_map(|(&pn, _)| {
                if largest >= pn.saturating_add(packet_threshold) {
                    Some(pn)
                } else {
                    None
                }
            })
            .collect();
        let mut lost_bytes = 0u64;
        let mut lost_at = None;
        for pn in lost {
            if let Some(sent) = path.sent.remove(&pn) {
                lost_frames.extend(sent.streams);
                lost_bytes = lost_bytes.saturating_add(u64::from(sent.size));
                books.in_flight = books.in_flight.saturating_sub(u64::from(sent.size));
                lost_at = Some(sent.time);
            }
        }
        if let Some(sent_at) = lost_at {
            books
                .congestion
                .on_congestion_event(now, sent_at, false, lost_bytes);
        }
        let largest_acked = path.largest_acked;
        books
            .congestion
            .on_end_acks(now, books.in_flight, false, largest_acked);
        path.books = Some(books);
        self.acked_streams.append(&mut acked_frames);
        self.lost_streams.append(&mut lost_frames);
        Ok(())
    }

    pub(super) fn take_stream_effects(&mut self) -> (Vec<StreamMeta>, Vec<StreamMeta>) {
        (
            std::mem::take(&mut self.acked_streams),
            std::mem::take(&mut self.lost_streams),
        )
    }

    pub(super) fn next_packet_number(&self, path_id: u32) -> u64 {
        self.paths
            .get(&path_id)
            .map(|path| path.next_packet_number)
            .unwrap_or(0)
    }

    #[cfg(test)]
    pub(super) fn congestion_window(&self, path_id: u32) -> Option<u64> {
        self.paths
            .get(&path_id)
            .and_then(|path| path.books.as_ref().map(|books| books.congestion.window()))
    }

    #[cfg(test)]
    pub(super) fn is_validated(&self, path_id: u32) -> bool {
        self.paths
            .get(&path_id)
            .is_some_and(|path| path.validated)
    }

    pub(super) fn mtu_ok(&self, path_id: u32) -> bool {
        self.paths.get(&path_id).is_some_and(|path| path.mtu_ok)
    }

    pub(super) fn is_abandoned(&self, path_id: u32) -> bool {
        self.paths
            .get(&path_id)
            .is_some_and(|path| path.abandoned)
    }

    #[cfg(test)]
    pub(super) fn peer_limit(&self) -> u32 {
        self.peer_limit
    }

    #[cfg(test)]
    pub(super) fn local_limit(&self) -> u32 {
        self.local_limit
    }

    #[cfg(test)]
    pub(super) fn status(&self, path_id: u32) -> Option<(u64, bool)> {
        let path = self.paths.get(&path_id)?;
        Some((path.status_seq?, path.backup))
    }

    #[cfg(test)]
    pub(super) fn has_sent(&self, path_id: u32, pn: u64) -> bool {
        self.paths
            .get(&path_id)
            .is_some_and(|path| path.sent.contains_key(&pn))
    }

    /// Largest packet number received on `path_id`. Zero until one arrives.
    pub(super) fn rx_packet(&self, path_id: u32) -> u64 {
        self.paths
            .get(&path_id)
            .map(|path| path.rx_packet)
            .unwrap_or(0)
    }

    /// Records `pn` for this path id. `false` means it was already received.
    pub(super) fn note_received(&mut self, path_id: u32, pn: u64) -> bool {
        let Some(path) = self.paths.get_mut(&path_id) else {
            return false;
        };
        if path.received.contains(pn) {
            return false;
        }
        path.received.insert_one(pn);
        path.pending_acks.insert_one(pn);
        if pn >= path.rx_packet {
            path.rx_packet = pn;
        }
        if path.received.len() > 32 {
            let end = path.received.iter().next().map(|range| range.end);
            if let Some(end) = end {
                path.received.remove(0..end);
            }
        }
        true
    }

    /// An ack-eliciting packet is a reason to send PATH_ACK. The ranges stay either way.
    pub(super) fn note_ack_eliciting(&mut self, path_id: u32) {
        if let Some(path) = self.paths.get_mut(&path_id) {
            if !path.abandoned {
                path.ack_pending = true;
            }
        }
    }

    /// A PATH_ACK left in a packet. Further dedicated frames wait for a new reason.
    pub(super) fn acks_sent(&mut self, path_id: u32) {
        if let Some(path) = self.paths.get_mut(&path_id) {
            path.ack_pending = false;
        }
    }

    /// Bytes still allowed before validation. `usize::MAX` when the limit does not apply.
    pub(super) fn allowance(&self, path_id: u32) -> usize {
        self.paths.get(&path_id).map(send_budget).unwrap_or(0)
    }

    pub(super) fn queue_response(&mut self, path_id: u32, token: u64) {
        let Some(path) = self.paths.get_mut(&path_id) else {
            return;
        };
        if !path.abandoned {
            path.response = Some(token);
        }
    }

    pub(super) fn queue_path_cid(
        &mut self,
        path_id: u32,
        sequence: u64,
        id: ConnectionId,
        reset_token: ResetToken,
    ) {
        self.new_cids.push_back(QueuedPathCid {
            path_id,
            sequence,
            id,
            reset_token,
        });
    }

    pub(super) fn has_pending_path_cid(&self) -> bool {
        !self.new_cids.is_empty()
    }

    pub(super) fn take_path_cids(&mut self) -> Vec<QueuedPathCid> {
        self.new_cids.drain(..).collect()
    }

    pub(super) fn requeue_path_cid(&mut self, cid: QueuedPathCid) {
        self.new_cids.push_front(cid);
    }

    pub(super) fn arm_validation(&mut self, path_id: u32, deadline: Instant) {
        let Some(path) = self.paths.get_mut(&path_id) else {
            return;
        };
        if path_id > 0 && !path.validated && !path.abandoned && path.validation_deadline.is_none() {
            path.validation_deadline = Some(deadline);
        }
    }

    pub(super) fn next_validation_deadline(&self) -> Option<Instant> {
        self.paths
            .iter()
            .filter(|(id, path)| **id > 0 && !path.validated && !path.abandoned)
            .filter_map(|(_, path)| path.validation_deadline)
            .min()
    }

    /// Path ids above 0 whose validation deadline has passed.
    pub(super) fn expire_validation(&self, now: Instant) -> Vec<u32> {
        self.paths
            .iter()
            .filter(|(id, path)| {
                **id > 0
                    && !path.validated
                    && !path.abandoned
                    && path.validation_deadline.is_some_and(|deadline| deadline <= now)
            })
            .map(|(id, _)| *id)
            .collect()
    }

    /// Lowest path id above 0 that has an address and something to send.
    /// `send_abandons` is set only when path 0 itself is abandoned.
    pub(super) fn prepare_send(&mut self, send_abandons: bool) -> Option<OutboundPath> {
        let send_abandons = send_abandons && !self.abandon_queue.is_empty();
        let path_id = self.paths.iter().find_map(|(id, path)| {
            if *id == 0 || path.abandoned || path.remote.is_none() || path.peer_cid.is_none() {
                return None;
            }
            if path.books.is_none() {
                return None;
            }
            let budget = send_budget(path);
            let challenge_due = path.challenge_pending
                && path.challenge.is_some()
                && (!path.challenge_short_sent || budget >= MIN_PATH_DATAGRAM);
            let other = challenge_due || path.response.is_some() || send_abandons;
            // Ranges that are still live are not themselves a reason to send.
            let dedicated_ack = path.ack_pending && path.pending_acks.len() != 0;
            if (!other && !dedicated_ack) || budget == 0 {
                return None;
            }
            Some(*id)
        })?;
        let path = self.paths.get_mut(&path_id)?;
        let remote = path.remote?;
        let dst_cid = path.peer_cid?;
        let budget = send_budget(path);
        let challenge_due = path.challenge_pending
            && path.challenge.is_some()
            && (!path.challenge_short_sent || budget >= MIN_PATH_DATAGRAM);
        // Leave the token stored. PATH_RESPONSE has to match it after the datagram is gone.
        let challenge = if challenge_due { path.challenge } else { None };
        let response = path.response.take();
        let piggyback = challenge.is_some() || response.is_some() || send_abandons;
        let acks = if path.pending_acks.len() != 0 && (path.ack_pending || piggyback) {
            path.pending_acks.clone()
        } else {
            ArrayRangeSet::new()
        };
        let abandons = if send_abandons {
            self.abandon_queue.drain(..).collect()
        } else {
            Vec::new()
        };
        Some(OutboundPath {
            path_id,
            remote,
            dst_cid,
            challenge,
            response,
            acks,
            abandons,
        })
    }

    pub(super) fn restore_send(&mut self, taken: OutboundPath) {
        if let Some(path) = self.paths.get_mut(&taken.path_id) {
            if path.challenge.is_none() {
                path.challenge = taken.challenge;
            }
            if path.response.is_none() {
                path.response = taken.response;
            }
        }
        for item in taken.abandons.into_iter().rev() {
            self.abandon_queue.push_front(item);
        }
    }

    pub(super) fn allows_extra_path(&self) -> bool {
        self.negotiated && self.max_id() >= 1
    }

    pub(super) fn both_cids(&self, path_id: u32) -> bool {
        self.paths.get(&path_id).is_some_and(|path| {
            path.local_has_cid && path.peer_has_cid && !path.abandoned
        })
    }

    /// Store the path-0 peer and the local address. An address a datagram already
    /// brought is kept. This does not bind a socket.
    pub(super) fn bind_known(&mut self, path_id: u32, remote: SocketAddr, local: SocketAddr) {
        let Some(path) = self.paths.get_mut(&path_id) else {
            return;
        };
        if path.remote.is_none() {
            path.remote = Some(remote);
        }
        if path.local.is_none() {
            path.local = Some(local);
        }
    }

    pub(super) fn local_ip(&self, path_id: u32) -> Option<IpAddr> {
        self.paths
            .get(&path_id)
            .and_then(|path| path.local.map(|addr| addr.ip()))
    }

    pub(super) fn send_target(&self, path_id: u32) -> Option<(SocketAddr, ConnectionId)> {
        let path = self.paths.get(&path_id)?;
        Some((path.remote?, path.peer_cid?))
    }

    /// Validated, not abandoned, and already probed. Path 0 is not in this list.
    pub(super) fn carries_document(&self, path_id: u32) -> bool {
        let Some(path) = self.paths.get(&path_id) else {
            return false;
        };
        path_id > 0
            && path.validated
            && !path.abandoned
            && path.last_rtt.is_some()
            && path.remote.is_some()
            && path.peer_cid.is_some()
            && path.books.is_some()
    }

    pub(super) fn document_rtts(&self) -> Vec<(u32, Duration)> {
        self.paths
            .iter()
            .filter_map(|(&id, path)| {
                if id == 0
                    || !path.validated
                    || path.abandoned
                    || path.remote.is_none()
                    || path.peer_cid.is_none()
                    || path.books.is_none()
                {
                    return None;
                }
                path.last_rtt.map(|rtt| (id, rtt))
            })
            .collect()
    }

    /// Last raw sample. Production reads the field through `document_rtts`.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(super) fn last_rtt(&self, path_id: u32) -> Option<Duration> {
        self.paths.get(&path_id).and_then(|path| path.last_rtt)
    }

    #[cfg(test)]
    pub(super) fn local_cid(&self, path_id: u32) -> Option<ConnectionId> {
        self.local_cids
            .iter()
            .find(|(_, owner)| **owner == path_id)
            .map(|(cid, _)| *cid)
    }

    #[cfg(test)]
    pub(super) fn peer_cid_at(&self, path_id: u32) -> Option<ConnectionId> {
        self.paths.get(&path_id).and_then(|path| path.peer_cid)
    }

    #[cfg(test)]
    pub(super) fn remote_at(&self, path_id: u32) -> Option<SocketAddr> {
        self.paths.get(&path_id).and_then(|path| path.remote)
    }

    #[cfg(test)]
    pub(super) fn challenge_at(&self, path_id: u32) -> Option<u64> {
        self.paths.get(&path_id).and_then(|path| path.challenge)
    }

    #[cfg(test)]
    pub(super) fn retired_peer_below(&self, path_id: u32) -> Option<u64> {
        self.paths
            .get(&path_id)
            .map(|path| path.retired_peer_below)
    }

    #[cfg(test)]
    fn test_ready(&mut self, path_id: u32) {
        let local = ConnectionId::new(&[1, 2, 3, 4, path_id as u8]);
        let remote = ConnectionId::new(&[5, 6, 7, 8, path_id as u8]);
        self.grant_local_cid(path_id, local).expect("local cid");
        self.grant_peer_cid(u64::from(path_id), 0, 0, remote)
            .expect("peer cid");
    }
}

/// Why [`Multipath::open_path`] refused to open a path id.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OpenPathError {
    ServerDoesNotOpen,
    NotNegotiated,
    AboveLimit,
    MissingCid,
    AlreadyUsed,
    Abandoned,
}

impl std::fmt::Display for OpenPathError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::ServerDoesNotOpen => "server does not open a path",
            Self::NotNegotiated => "multipath is not negotiated",
            Self::AboveLimit => "path id is above the announced maximum",
            Self::MissingCid => "path id has no connection ID on both sides",
            Self::AlreadyUsed => "path id is already open",
            Self::Abandoned => "path id is abandoned",
        })
    }
}

impl std::error::Error for OpenPathError {}

/// 1-RTT after a negotiated parameter is PATH_ACK. Initial, Handshake, and a
/// connection that did not negotiate the parameter stay on ACK.
pub(super) fn wire_ack_is_path_ack(negotiated: bool, data_space: bool) -> bool {
    negotiated && data_space
}

/// Values RFC 9000 already forbids caching, plus `initial_max_path_id`.
/// RFC 10069 §2.1: the parameter is not remembered for 0-RTT.
pub(super) fn peer_params_from_ticket(
    params: crate::transport_parameters::TransportParameters,
) -> crate::transport_parameters::TransportParameters {
    use crate::transport_parameters::TransportParameters;
    TransportParameters {
        initial_src_cid: None,
        original_dst_cid: None,
        preferred_address: None,
        retry_src_cid: None,
        stateless_reset_token: None,
        min_ack_delay: None,
        ack_delay_exponent: TransportParameters::default().ack_delay_exponent,
        max_ack_delay: TransportParameters::default().max_ack_delay,
        initial_max_path_id: None,
        version_information: None,
        ..params
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coding::BufMutExt;
    use crate::frame::Ack;
    use crate::transport_parameters::TransportParameters;
    use bytes::Bytes;

    fn negotiated() -> Multipath {
        let mut mp = Multipath::inactive();
        let limits = Multipath::negotiate(
            8,
            8,
            Some(VarInt::from_u32(1)),
            Some(VarInt::from_u32(1)),
        )
        .expect("limits");
        let (local, peer) = limits.expect("both sides");
        mp.activate(
            local,
            peer,
            ConnectionId::new(&[9, 9, 9, 9]),
            ConnectionId::new(&[8, 8, 8, 8]),
        );
        mp
    }

    fn ack_one(pn: u64) -> Ack {
        let mut additional = Vec::new();
        additional.write_var(0);
        Ack {
            largest: pn,
            delay: 0,
            additional: Bytes::from(additional),
            ecn: None,
        }
    }

    #[test]
    fn path_ack_is_sent_only_for_1rtt_after_the_parameter_is_negotiated() {
        assert!(wire_ack_is_path_ack(true, true));
        assert!(!wire_ack_is_path_ack(true, false));
        assert!(!wire_ack_is_path_ack(false, true));
        assert!(!wire_ack_is_path_ack(false, false));
    }

    #[test]
    fn a_ticket_does_not_restore_initial_max_path_id() {
        let params = TransportParameters {
            initial_max_data: VarInt::from_u32(999),
            initial_max_path_id: Some(VarInt::from_u32(1)),
            ack_delay_exponent: VarInt::from_u32(7),
            ..TransportParameters::default()
        };
        let restored = peer_params_from_ticket(params);
        assert!(restored.initial_max_path_id.is_none());
        assert_eq!(restored.initial_max_data, VarInt::from_u32(999));
        assert_eq!(
            restored.ack_delay_exponent,
            TransportParameters::default().ack_delay_exponent
        );
        assert!(restored.version_information.is_none());
    }

    #[test]
    fn initial_max_path_id_with_a_zero_length_cid_is_a_protocol_violation() {
        let err = Multipath::negotiate(0, 8, Some(VarInt::from_u32(1)), Some(VarInt::from_u32(1)))
            .expect_err("zero local cid");
        assert_eq!(err.code, crate::TransportErrorCode::PROTOCOL_VIOLATION);
        assert!(err.reason.contains("zero-length connection ID"));

        let err = Multipath::negotiate(8, 0, Some(VarInt::from_u32(1)), Some(VarInt::from_u32(1)))
            .expect_err("zero remote cid");
        assert_eq!(err.code, crate::TransportErrorCode::PROTOCOL_VIOLATION);

        // A zero-length CID is legal when the parameter is not on both sides.
        assert!(
            Multipath::negotiate(0, 0, None, Some(VarInt::from_u32(1)))
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn a_parameter_from_only_one_side_leaves_the_automaton_inactive() {
        assert!(
            Multipath::negotiate(8, 8, Some(VarInt::from_u32(1)), None)
                .unwrap()
                .is_none()
        );
        assert!(
            Multipath::negotiate(8, 8, None, Some(VarInt::from_u32(1)))
                .unwrap()
                .is_none()
        );
        assert!(Multipath::negotiate(8, 8, None, None).unwrap().is_none());
    }

    #[test]
    fn initial_max_path_id_above_u32_max_is_a_transport_parameter_error() {
        let too_big = VarInt::from_u64(1 << 32).unwrap();
        let err = Multipath::negotiate(8, 8, Some(too_big), Some(VarInt::from_u32(1)))
            .expect_err("local overflow");
        assert_eq!(
            err.code,
            crate::TransportErrorCode::TRANSPORT_PARAMETER_ERROR
        );
    }

    #[test]
    fn server_does_not_open_a_path() {
        let mut mp = negotiated();
        mp.test_ready(1);
        let err = mp
            .open_path(
                false,
                1,
                7,
                Instant::now(),
                &TransportConfig::default(),
                false,
            )
            .expect_err("server");
        assert_eq!(err, OpenPathError::ServerDoesNotOpen);
        assert!(mp.congestion_window(1).is_none());
        assert!(!mp.is_abandoned(1));
    }

    #[test]
    fn open_path_takes_no_address_and_stays_unvalidated_without_the_matching_response() {
        let mut mp = negotiated();
        mp.test_ready(1);
        let now = Instant::now();
        let config = TransportConfig::default();
        mp.open_path(true, 1, 0x1111_2222_3333_4444, now, &config, false)
            .expect("open");
        assert!(!mp.is_validated(1));
        assert!(mp.is_validated(0));
        assert!(!mp.on_path_response(1, 1, now));
        assert!(!mp.is_validated(1));
        // A response for a different path id does not validate path 1.
        assert!(!mp.on_path_response(0, 0x1111_2222_3333_4444, now));
        assert!(!mp.is_validated(1));
        assert!(mp.on_path_response(1, 0x1111_2222_3333_4444, now));
        assert!(mp.is_validated(1));

        // The client may send the challenge before any byte has come back.
        assert!(mp.admit_send(1, 1200));
    }

    #[test]
    fn a_1199_byte_datagram_does_not_mark_mtu_ok() {
        let mut mp = negotiated();
        mp.test_ready(1);
        mp.open_path(true, 1, 1, Instant::now(), &TransportConfig::default(), false)
            .unwrap();
        mp.note_datagram(1, 1199);
        assert!(!mp.mtu_ok(1));
        mp.note_datagram(1, 1200);
        assert!(mp.mtu_ok(1));
        assert!(!mp.is_validated(1));
    }

    #[test]
    fn unvalidated_peer_path_sends_at_most_three_times_what_it_received() {
        let mut mp = negotiated();
        mp.test_ready(1);
        let now = Instant::now();
        let config = TransportConfig::default();
        mp.observe_peer_path(
            1,
            std::net::SocketAddr::from(([203, 0, 113, 9], 443)),
            now,
            &config,
            false,
        );
        assert!(!mp.admit_send(1, 1));
        mp.record_recv(1, 100);
        assert!(mp.admit_send(1, 300));
        assert!(!mp.admit_send(1, 1));
        assert!(!mp.is_validated(1));
    }

    #[test]
    fn path_abandon_closes_the_path_and_consumes_the_id() {
        let mut mp = negotiated();
        mp.test_ready(1);
        mp.open_path(true, 1, 9, Instant::now(), &TransportConfig::default(), false)
            .unwrap();
        mp.fail_validation(1);
        assert!(mp.is_abandoned(1));
        assert!(!mp.is_validated(1));
        assert_eq!(mp.take_pending_abandons(), vec![(1, 0)]);
        let err = mp
            .open_path(true, 1, 9, Instant::now(), &TransportConfig::default(), false)
            .expect_err("consumed");
        assert_eq!(err, OpenPathError::Abandoned);

        let mut mp = negotiated();
        mp.on_abandon(1, 0x3e).unwrap();
        assert!(mp.is_abandoned(1));
        assert_eq!(mp.take_pending_abandons(), vec![(1, 0x3e)]);
        // A second copy is not queued once the reply has been sent.
        mp.mark_abandon_sent(1);
        mp.on_abandon(1, 0x3e).unwrap();
        assert!(mp.take_pending_abandons().is_empty());

        let mut mp = negotiated();
        let err = mp.on_abandon(2, 0).expect_err("above the announced max");
        assert_eq!(err.code, crate::TransportErrorCode::PROTOCOL_VIOLATION);
    }

    #[test]
    fn max_path_id_does_not_lower_the_limit() {
        let mut mp = negotiated();
        assert_eq!(mp.peer_limit(), 1);
        mp.raise_peer_limit(1).unwrap();
        assert_eq!(mp.peer_limit(), 1);
        mp.raise_peer_limit(0).unwrap();
        assert_eq!(mp.peer_limit(), 1);
        mp.raise_peer_limit(4).unwrap();
        assert_eq!(mp.peer_limit(), 4);
        let err = mp.raise_peer_limit(1 << 32).expect_err("overflow");
        assert_eq!(err.code, crate::TransportErrorCode::PROTOCOL_VIOLATION);
        assert_eq!(mp.peer_limit(), 4);
        assert_eq!(mp.local_limit(), 1);
    }

    #[test]
    fn an_older_path_status_does_not_replace_a_newer_one() {
        let mut mp = negotiated();
        mp.on_status(1, 2, true).unwrap();
        assert_eq!(mp.status(1), Some((2, true)));
        mp.on_status(1, 2, false).unwrap();
        assert_eq!(mp.status(1), Some((2, true)));
        mp.on_status(1, 1, false).unwrap();
        assert_eq!(mp.status(1), Some((2, true)));
        mp.on_status(1, 3, false).unwrap();
        assert_eq!(mp.status(1), Some((3, false)));
    }

    #[test]
    fn blocked_frames_do_not_change_the_limit() {
        let mut mp = negotiated();
        mp.on_paths_blocked(1).unwrap();
        mp.on_paths_blocked(0).unwrap();
        assert_eq!(mp.local_limit(), 1);
        assert_eq!(mp.peer_limit(), 1);
        let err = mp.on_paths_blocked(2).expect_err("above the local max");
        assert_eq!(err.code, crate::TransportErrorCode::PROTOCOL_VIOLATION);
        assert_eq!(mp.local_limit(), 1);

        mp.on_path_cids_blocked(1, 0).unwrap();
        assert_eq!(mp.local_limit(), 1);
        assert_eq!(mp.peer_limit(), 1);
        let err = mp
            .on_path_cids_blocked(1, 1)
            .expect_err("past the next issued sequence");
        assert_eq!(err.code, crate::TransportErrorCode::PROTOCOL_VIOLATION);
        assert_eq!(mp.peer_limit(), 1);
    }

    #[test]
    fn path_1_packet_numbers_start_at_zero() {
        let mut mp = negotiated();
        mp.test_ready(1);
        mp.open_path(true, 1, 1, Instant::now(), &TransportConfig::default(), false)
            .unwrap();
        assert_eq!(mp.allocate_packet_number(1).unwrap(), 0);
        assert_eq!(mp.allocate_packet_number(1).unwrap(), 1);
        assert_eq!(mp.next_packet_number(0), 0);
        assert_eq!(
            mp.allocate_packet_number(0).unwrap_err(),
            OpenPathError::AlreadyUsed
        );
    }

    #[test]
    fn path_1_keeps_its_own_congestion_window() {
        let mut mp = negotiated();
        mp.test_ready(1);
        let now = Instant::now();
        mp.open_path(true, 1, 1, now, &TransportConfig::default(), false)
            .unwrap();
        let before = mp.congestion_window(1).expect("path 1 controller");
        assert!(mp.congestion_window(0).is_none());
        let pn = mp.allocate_packet_number(1).unwrap();
        assert_eq!(pn, 0);
        mp.note_sent(1, pn, now, 1200, None, Vec::new());
        mp.on_path_ack(1, &ack_one(0), now, 3).unwrap();
        assert!(mp.congestion_window(1).unwrap() > before);
        assert!(mp.congestion_window(0).is_none());
        assert_eq!(mp.next_packet_number(0), 0);

        // Packet 0 on path 1 is not packet 0 on path 0, and an unsent number is an error.
        let err = mp
            .on_path_ack(1, &ack_one(5), now, 3)
            .expect_err("unsent");
        assert_eq!(err.code, crate::TransportErrorCode::PROTOCOL_VIOLATION);
    }

    #[test]
    fn a_packet_threshold_loss_stays_on_that_path() {
        let mut mp = negotiated();
        mp.test_ready(1);
        let now = Instant::now();
        mp.open_path(true, 1, 1, now, &TransportConfig::default(), false)
            .unwrap();
        for pn in 0..4 {
            assert_eq!(mp.allocate_packet_number(1).unwrap(), pn);
            mp.note_sent(1, pn, now, 100, None, Vec::new());
        }
        mp.on_path_ack(1, &ack_one(3), now, 3).unwrap();
        assert!(!mp.has_sent(1, 3));
        assert!(!mp.has_sent(1, 0));
        assert!(mp.has_sent(1, 1));
        assert_eq!(mp.next_packet_number(0), 0);
    }

    #[test]
    fn an_older_retire_keeps_the_newer_cid() {
        let mut mp = negotiated();
        let older = ConnectionId::new(&[1, 1, 1, 1]);
        let newer = ConnectionId::new(&[2, 2, 2, 2]);
        mp.grant_peer_cid(1, 1, 0, older).unwrap();
        mp.grant_peer_cid(1, 4, 0, newer).unwrap();
        mp.retire_peer_cid(1, 1).unwrap();
        assert_eq!(mp.peer_cid_at(1), Some(newer));
        mp.retire_peer_cid(1, 4).unwrap();
        assert!(mp.peer_cid_at(1).is_none());
    }

    #[test]
    fn a_smaller_retire_prior_to_does_not_lower_the_floor() {
        let mut mp = negotiated();
        let first = ConnectionId::new(&[1, 1, 1, 1]);
        let kept = ConnectionId::new(&[2, 2, 2, 2]);
        let below = ConnectionId::new(&[3, 3, 3, 3]);
        mp.grant_peer_cid(1, 4, 0, first).unwrap();
        mp.retire_peer_cid(1, 4).unwrap();
        assert!(mp.peer_cid_at(1).is_none());
        // Retiring the current sequence raises the floor to sequence + 1.
        assert_eq!(mp.retired_peer_below(1), Some(5));
        // retire_prior_to 0 is below the floor the retire just raised.
        mp.grant_peer_cid(1, 6, 0, kept).unwrap();
        assert_eq!(mp.retired_peer_below(1), Some(5));
        assert_eq!(mp.peer_cid_at(1), Some(kept));
        mp.grant_peer_cid(1, 4, 0, below).unwrap();
        assert_eq!(mp.retired_peer_below(1), Some(5));
        assert_eq!(mp.peer_cid_at(1), Some(kept));
    }
}
