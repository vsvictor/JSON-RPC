//! Kernel SCTP. One-to-one is `SOCK_STREAM`. One-to-many is `SOCK_SEQPACKET`.
//!
//! One `send` or `sendmsg` with `MSG_EOR` is one user record. The reader
//! collects fragments until `MSG_EOR`. Notifications are not JSON documents.
//! SACK, CRC32c, HMAC, and chunks stay in the kernel. JSON-RPC stays on
//! stream 0 with PPID 0. [`crate::apply_sctp_profile`] runs before `listen`
//! and `connect`. This path does not call [`crate::apply_tcp_profile`].
//! RFC 3873 counters and RFC 6526 export are not called from this path.

use std::io;

const UNAVAILABLE: &str = "SCTP is not available";
const MANY_UNAVAILABLE: &str = "SCTP one-to-many is not available";

/// Flags for an explicit association send.
///
/// The JSON-RPC document path does not set these. Closing the writer does
/// not send `ABORT`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SctpSendFlags {
    /// `SCTP_UNORDERED`.
    pub unordered: bool,
    /// `SCTP_ABORT`.
    pub abort: bool,
    /// `SCTP_EOF` (`MSG_FIN`). Starts a graceful shutdown of this association.
    pub eof: bool,
    /// `SCTP_ADDR_OVER`.
    pub addr_over: bool,
}

/// `Some` when `socket` with `IPPROTO_SCTP` does not open.
///
/// The text is [`UNAVAILABLE`]. `None` means the kernel accepted the socket.
/// This probe stays one-to-one. It does not try `SOCK_SEQPACKET`.
pub fn sctp_unavailable() -> Option<&'static str> {
    platform::probe()
}

fn not_available() -> io::Error {
    io::Error::new(io::ErrorKind::Unsupported, UNAVAILABLE)
}

fn many_not_available() -> io::Error {
    io::Error::new(io::ErrorKind::Unsupported, MANY_UNAVAILABLE)
}

/// A live association id from a notification or `SCTP_GET_ASSOC_ID_LIST`.
///
/// `0` is `SCTP_FUTURE_ASSOC` and is never an association. Kernels that
/// allocated ids before `1` and `2` were reserved for `SCTP_CURRENT_ASSOC`
/// and `SCTP_ALL_ASSOC` assign those two values to the first associations.
/// Current Linux starts at `3`. A negative value is not an id.
fn association_present(id: i32) -> bool {
    id > 0
}

fn too_long() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "SCTP record exceeds MAX_MESSAGE_BYTES",
    )
}

fn truncated() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "SCTP record truncated")
}

fn incomplete() -> io::Error {
    io::Error::new(io::ErrorKind::UnexpectedEof, "incomplete SCTP record")
}

fn record_aborted() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "SCTP record aborted")
}

#[cfg(unix)]
mod platform {
    use std::{
        collections::HashMap,
        io,
        net::SocketAddr,
        os::fd::{AsRawFd, FromRawFd, RawFd},
        sync::{
            Arc, Mutex,
            atomic::{AtomicBool, AtomicI32, AtomicU16, AtomicUsize, Ordering},
        },
        task::{Context, Poll},
    };

    use json_rpc_core::MAX_MESSAGE_BYTES;
    use socket2::{Domain, Protocol, Socket, Type};
    use tokio::{
        io::unix::AsyncFd,
        sync::{Notify, mpsc},
    };

    use super::{
        SctpSendFlags, incomplete, many_not_available, not_available, record_aborted, too_long,
        truncated,
    };
    use crate::sctp_profile::{
        CMSG_DSTADDRV4, CMSG_DSTADDRV6, CMSG_PRINFO, CMSG_RCVINFO, CMSG_SNDINFO, MSG_NOTIFICATION,
        PrInfo, SCTP_ABORT, SCTP_ADDR_OVER, SCTP_ADDR_POTENTIALLY_FAILED, SCTP_ASSOC_CHANGE,
        SCTP_CANT_STR_ASSOC, SCTP_COMM_LOST, SCTP_COMM_UP, SCTP_EOF_FLAG,
        SCTP_PARTIAL_DELIVERY_ABORTED, SCTP_PARTIAL_DELIVERY_EVENT, SCTP_PEER_ADDR_CHANGE,
        SCTP_RESTART, SCTP_SEND_FAILED, SCTP_SEND_FAILED_EVENT, SCTP_SHUTDOWN_COMP,
        SCTP_SHUTDOWN_EVENT, SCTP_STREAM_CHANGE_EVENT, SCTP_UNORDERED, SctpAssocStatus,
        SctpAuthKey, SctpExtension, SctpManyDelivery, SctpPeerPath, SctpProfile, SctpSocketEnd,
        SctpSocketReport, SctpSocketStyle, SndInfo, add_streams, apply_sctp_profile, bindx_remove,
        enable_explicit_eor, ensure_many_peel_off, gate_sctp_profile, peel_off_fd, pr_policy_for,
        read_assoc_ids, read_local_addrs, read_max_burst, read_peer_addr_info, read_peer_addrs,
        read_status, reset_association, reset_streams, set_peer_primary, set_primary,
        tune_accepted_association,
    };

    pub(super) fn probe() -> Option<&'static str> {
        match open_socket(&SocketAddr::from(([127, 0, 0, 1], 0))) {
            Ok(socket) => {
                drop(socket);
                None
            }
            Err(_) => Some(super::UNAVAILABLE),
        }
    }

    /// Listening SCTP socket.
    pub struct SctpListener {
        local_addr: SocketAddr,
        kind: ListenerKind,
    }

    enum ListenerKind {
        One(OneListener),
        Many(ManyListener),
    }

    struct OneListener {
        fd: AsyncFd<Socket>,
        report: SctpSocketReport,
        pr_policy: u16,
        pr_value: u32,
    }

    struct ManyListener {
        interest: Interest,
        incoming: tokio::sync::Mutex<mpsc::UnboundedReceiver<io::Result<SctpStream>>>,
        started: AtomicBool,
        sender: Mutex<Option<mpsc::UnboundedSender<io::Result<SctpStream>>>>,
    }

    impl SctpListener {
        /// Bind a non-blocking one-to-one listener with the default profile.
        ///
        /// # Errors
        ///
        /// Returns [`super::UNAVAILABLE`] when the kernel rejects `IPPROTO_SCTP`.
        pub fn bind(address: SocketAddr) -> io::Result<Self> {
            Self::bind_with(&[address], &SctpProfile::default(), None)
        }

        /// Bind `addresses` with `profile` before `listen`.
        ///
        /// One-to-one opens `SOCK_STREAM`. One-to-many opens `SOCK_SEQPACKET`
        /// and does not fall back to `SOCK_STREAM`.
        ///
        /// # Errors
        ///
        /// Returns [`super::UNAVAILABLE`] when one-to-one `IPPROTO_SCTP` is
        /// rejected. One-to-many without `SOCK_SEQPACKET` returns
        /// [`super::MANY_UNAVAILABLE`] before a session.
        pub fn bind_with(
            addresses: &[SocketAddr],
            profile: &SctpProfile,
            key: Option<&SctpAuthKey>,
        ) -> io::Result<Self> {
            gate_sctp_profile(profile, addresses, key)?;
            let Some(first) = addresses.first().copied() else {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "SCTP address list is empty",
                ));
            };
            let socket = open_style(&first, profile.style)?;
            prepare_bound(&socket, first)?;
            let report =
                apply_sctp_profile(&socket, profile, SctpSocketEnd::Listener, addresses, key)?;
            // RFC 6458 §8.1.28, once, before accept. A refusal leaves MSG_EOR on send.
            enable_explicit_eor(socket.as_raw_fd());
            socket.listen(128)?;
            let local_addr = socket.local_addr()?.as_socket().ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::AddrNotAvailable,
                    "SCTP listener has no address",
                )
            })?;
            let (pr_policy, pr_value) = pr_policy_for(profile);
            let kind = match profile.style {
                SctpSocketStyle::OneToOne => ListenerKind::One(OneListener {
                    fd: register(socket)?,
                    report,
                    pr_policy,
                    pr_value,
                }),
                SctpSocketStyle::OneToMany => ListenerKind::Many(many_listener(
                    socket, report, profile, pr_policy, pr_value, false,
                )?),
            };
            Ok(Self { local_addr, kind })
        }

        /// Address the listener is bound to.
        pub fn local_addr(&self) -> SocketAddr {
            self.local_addr
        }

        /// Options read back from the listening socket.
        pub fn socket_report(&self) -> SctpSocketReport {
            match &self.kind {
                ListenerKind::One(one) => one.report.clone(),
                ListenerKind::Many(many) => lock_report(&many.interest.many.report),
            }
        }

        /// Accept one one-to-one association.
        ///
        /// One-to-many does not use the system `accept`. Call
        /// [`Self::accept_association`] or [`Self::accept_session`].
        ///
        /// # Errors
        ///
        /// Returns an OS error when `accept` fails for a reason other than
        /// would-block. One-to-many returns before a second session.
        pub async fn accept(&self) -> io::Result<SctpStream> {
            let ListenerKind::One(one) = &self.kind else {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "SCTP one-to-many associations arrive on recvmsg",
                ));
            };
            loop {
                let mut guard = one.fd.readable().await?;
                match guard.try_io(|inner| inner.get_ref().accept()) {
                    Ok(Ok((socket, _peer))) => {
                        socket.set_nonblocking(true)?;
                        // RFC 6458 §8.1.28 on this one-to-one fd. A refusal still returns the stream.
                        enable_explicit_eor(socket.as_raw_fd());
                        tune_accepted_association(
                            &socket,
                            one.report.no_delay(),
                            one.report.interleaving(),
                        );
                        return owned_stream(
                            socket,
                            one.report.clone(),
                            false,
                            one.pr_policy,
                            one.pr_value,
                        );
                    }
                    Ok(Err(error)) => return Err(error),
                    Err(_would_block) => continue,
                }
            }
        }

        /// Accept the next association for this listener's style.
        ///
        /// One-to-one calls [`Self::accept`]. One-to-many reads `recvmsg`.
        ///
        /// # Errors
        ///
        /// Returns the style-specific accept error.
        pub async fn accept_session(&self) -> io::Result<SctpStream> {
            match &self.kind {
                ListenerKind::One(_) => self.accept().await,
                ListenerKind::Many(_) => self.accept_association().await,
            }
        }

        /// Next one-to-many association from `recvmsg`.
        ///
        /// `SCTP_COMM_UP` is not returned as a record. Peel-off hands the
        /// new descriptor to a one-to-one [`SctpStream`]. A peel-off refusal
        /// keeps that association on the shared socket.
        ///
        /// # Errors
        ///
        /// One-to-one returns before any syscall. A closed listener returns
        /// an end-of-file error.
        pub async fn accept_association(&self) -> io::Result<SctpStream> {
            let ListenerKind::Many(many) = &self.kind else {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "SCTP accept_association requires one-to-many",
                ));
            };
            many.ensure_reader();
            let mut incoming = many.incoming.lock().await;
            match incoming.recv().await {
                Some(result) => result,
                None => Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "SCTP listener closed",
                )),
            }
        }
    }

    fn prepare_bound(socket: &Socket, first: SocketAddr) -> io::Result<()> {
        socket.set_nonblocking(true)?;
        if first.is_ipv6() {
            socket.set_only_v6(true)?;
        }
        socket.set_reuse_address(true)?;
        socket.bind(&first.into())?;
        Ok(())
    }

    fn many_listener(
        socket: Socket,
        report: SctpSocketReport,
        profile: &SctpProfile,
        pr_policy: u16,
        pr_value: u32,
        client: bool,
    ) -> io::Result<ManyListener> {
        let (sender, incoming) = mpsc::unbounded_channel();
        let shared = Arc::new(ManyShared {
            fd: register(socket)?,
            send: Mutex::new(()),
            assocs: Mutex::new(HashMap::new()),
            report: Mutex::new(report),
            interest: AtomicUsize::new(0),
            idle: Notify::new(),
            no_delay: profile.no_delay,
            interleaving: profile.interleaving,
            delivery: profile.delivery,
            client,
            pr_policy,
            pr_value,
        });
        Ok(ManyListener {
            interest: Interest::new(shared),
            incoming: tokio::sync::Mutex::new(incoming),
            started: AtomicBool::new(false),
            sender: Mutex::new(Some(sender)),
        })
    }

    impl ManyListener {
        fn ensure_reader(&self) {
            if self.started.swap(true, Ordering::AcqRel) {
                return;
            }
            let sender = lock_mutex(&self.sender).take();
            let Some(sender) = sender else {
                return;
            };
            let many = Arc::clone(&self.interest.many);
            tokio::spawn(async move {
                many_read_loop(many, sender).await;
            });
        }
    }

    struct ManyShared {
        fd: AsyncFd<Socket>,
        send: Mutex<()>,
        assocs: Mutex<HashMap<i32, AssocSlot>>,
        report: Mutex<SctpSocketReport>,
        interest: AtomicUsize,
        idle: Notify,
        no_delay: bool,
        interleaving: bool,
        delivery: SctpManyDelivery,
        /// Client connect reports an association that never came up.
        /// A listener ignores that notification and waits for the next one.
        client: bool,
        pr_policy: u16,
        pr_value: u32,
    }

    struct AssocSlot {
        tx: mpsc::UnboundedSender<ReadItem>,
        partial: Vec<u8>,
        writes_open: bool,
        inbound: u16,
        outbound: u16,
    }

    enum ReadItem {
        Record(Vec<u8>),
        End,
        Failed(io::Error),
    }

    struct Interest {
        many: Arc<ManyShared>,
    }

    impl Interest {
        fn new(many: Arc<ManyShared>) -> Self {
            many.interest.fetch_add(1, Ordering::AcqRel);
            Self { many }
        }

        fn another(&self) -> Self {
            Self::new(Arc::clone(&self.many))
        }
    }

    impl Drop for Interest {
        fn drop(&mut self) {
            if self.many.interest.fetch_sub(1, Ordering::AcqRel) == 1 {
                self.many.idle.notify_one();
            }
        }
    }

    async fn many_read_loop(
        many: Arc<ManyShared>,
        tx: mpsc::UnboundedSender<io::Result<SctpStream>>,
    ) {
        let mut buffer = vec![0_u8; MAX_MESSAGE_BYTES];
        loop {
            if many.interest.load(Ordering::Acquire) == 0 {
                break;
            }
            let notified = many.idle.notified();
            tokio::pin!(notified);
            tokio::select! {
                biased;
                _ = &mut notified => continue,
                ready = many.fd.readable() => {
                    let mut guard = match ready {
                        Ok(guard) => guard,
                        Err(_) => break,
                    };
                    let outcome = guard.try_io(|inner| {
                        recv_message(inner.get_ref().as_raw_fd(), &mut buffer)
                    });
                    drop(guard);
                    match outcome {
                        Ok(Ok(message)) if message.eof => break,
                        Ok(Ok(message)) => dispatch(&many, &buffer, &message, &tx),
                        Ok(Err(_)) => break,
                        Err(_would_block) => continue,
                    }
                }
            }
        }
    }

    fn dispatch(
        many: &Arc<ManyShared>,
        buffer: &[u8],
        message: &Recv,
        tx: &mpsc::UnboundedSender<io::Result<SctpStream>>,
    ) {
        if message.truncated {
            if let Some(assoc) = message.assoc_id {
                fail_assoc(many, assoc, truncated());
            }
            return;
        }
        if message.notification {
            let bytes = buffer.get(..message.len).unwrap_or(&[]);
            apply_note(many, classify(bytes), tx);
            return;
        }
        let Some(assoc) = message.assoc_id else {
            return;
        };
        let payload = buffer.get(..message.len).unwrap_or(&[]);
        push_payload(many, assoc, payload, message.eor);
    }

    fn apply_note(
        many: &Arc<ManyShared>,
        note: Note,
        tx: &mpsc::UnboundedSender<io::Result<SctpStream>>,
    ) {
        match note {
            Note::Up {
                assoc,
                outbound,
                inbound,
            } => open_association(many, assoc, outbound, inbound, tx),
            Note::Restart {
                assoc,
                outbound,
                inbound,
            } => set_counts(many, assoc, inbound, outbound),
            Note::Down { assoc } => {
                if !close_assoc(many, assoc) && many.client {
                    let _ = tx.send(Err(io::Error::new(
                        io::ErrorKind::ConnectionRefused,
                        "SCTP association was not established",
                    )));
                }
            }
            Note::StopWrites { assoc } => stop_writes(many, assoc),
            Note::Finish { assoc } => finish_assoc(many, assoc),
            Note::Counts {
                assoc,
                inbound,
                outbound,
            } => set_counts(many, assoc, inbound, outbound),
            Note::Ignore => {}
        }
    }

    fn open_association(
        many: &Arc<ManyShared>,
        assoc: i32,
        outbound: u16,
        inbound: u16,
        tx: &mpsc::UnboundedSender<io::Result<SctpStream>>,
    ) {
        if !super::association_present(assoc) {
            return;
        }
        if many.delivery == SctpManyDelivery::PeelOff {
            match peel_owned(many, assoc) {
                Ok(stream) => {
                    if tx.send(Ok(stream)).is_err() {
                        // The listener is gone. The peeled socket drops with the stream.
                    }
                    return;
                }
                Err(_) => {
                    lock_report_mut(&many.report).push(SctpExtension::PeelOff);
                }
            }
        }
        if lock_mutex(&many.assocs).contains_key(&assoc) {
            set_counts(many, assoc, inbound, outbound);
            return;
        }
        let (slot_tx, slot_rx) = mpsc::unbounded_channel();
        lock_mutex(&many.assocs).insert(
            assoc,
            AssocSlot {
                tx: slot_tx,
                partial: Vec::new(),
                writes_open: true,
                inbound,
                outbound,
            },
        );
        let stream = SctpStream {
            io: StreamIo::Shared {
                interest: Interest::new(Arc::clone(many)),
                assoc_id: assoc,
                rx: Some(slot_rx),
            },
        };
        if tx.send(Ok(stream)).is_err() {
            lock_mutex(&many.assocs).remove(&assoc);
        }
    }

    async fn connect_many(
        socket: Socket,
        report: SctpSocketReport,
        profile: &SctpProfile,
        pr_policy: u16,
        pr_value: u32,
    ) -> io::Result<SctpStream> {
        let many = many_listener(socket, report, profile, pr_policy, pr_value, true)?;
        wait_socket_connected(&many.interest.many.fd).await?;
        many.ensure_reader();
        let mut incoming = many.incoming.lock().await;
        match incoming.recv().await {
            Some(result) => result,
            None => Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "SCTP association was not established",
            )),
        }
    }

    async fn wait_socket_connected(fd: &AsyncFd<Socket>) -> io::Result<()> {
        loop {
            let mut guard = fd.writable().await?;
            match guard.try_io(|inner| match inner.get_ref().take_error()? {
                Some(error) => Err(error),
                None => Ok(()),
            }) {
                Ok(result) => return result,
                Err(_would_block) => continue,
            }
        }
    }

    fn peel_owned(many: &ManyShared, assoc: i32) -> io::Result<SctpStream> {
        let sd = peel_off_fd(many.fd.get_ref().as_raw_fd(), assoc)?;
        let report = lock_report(&many.report).peeled();
        // SAFETY: `peel_off_fd` installed this descriptor and returned its only
        // owner. `Socket` closes it.
        let socket = unsafe { Socket::from_raw_fd(sd) };
        socket.set_nonblocking(true)?;
        // RFC 6458 §8.1.28 on the peeled fd. A refusal still returns the stream.
        enable_explicit_eor(socket.as_raw_fd());
        tune_accepted_association(&socket, many.no_delay, many.interleaving);
        owned_stream(socket, report, false, many.pr_policy, many.pr_value)
    }

    fn peel_owned_socket(owned: &OwnedShared) -> io::Result<SctpStream> {
        let assoc = owned_assoc_id(owned)?;
        let sd = peel_off_fd(owned.fd.get_ref().as_raw_fd(), assoc)?;
        let report = lock_report(&owned.report).peeled();
        // SAFETY: `peel_off_fd` installed this descriptor and returned its only
        // owner. `Socket` closes it.
        let socket = unsafe { Socket::from_raw_fd(sd) };
        socket.set_nonblocking(true)?;
        // RFC 6458 §8.1.28 on the peeled fd. A refusal still returns the stream.
        enable_explicit_eor(socket.as_raw_fd());
        tune_accepted_association(&socket, report.no_delay(), report.interleaving());
        owned_stream(socket, report, false, owned.pr_policy, owned.pr_value)
    }

    fn owned_assoc_id(owned: &OwnedShared) -> io::Result<i32> {
        let current = owned.assoc_id.load(Ordering::Relaxed);
        if super::association_present(current) {
            return Ok(current);
        }
        let fd = owned.fd.get_ref().as_raw_fd();
        if let Ok(ids) = read_assoc_ids(fd)
            && let Some(id) = ids.into_iter().find(|id| super::association_present(*id))
        {
            owned.assoc_id.store(id, Ordering::Relaxed);
            return Ok(id);
        }
        Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "SCTP association id is not available",
        ))
    }

    fn push_payload(many: &ManyShared, assoc: i32, payload: &[u8], eor: bool) {
        let mut assocs = lock_mutex(&many.assocs);
        let Some(slot) = assocs.get_mut(&assoc) else {
            return;
        };
        if slot.partial.len().saturating_add(payload.len()) > MAX_MESSAGE_BYTES {
            let _ = slot.tx.send(ReadItem::Failed(too_long()));
            slot.partial.clear();
            return;
        }
        slot.partial.extend_from_slice(payload);
        if eor {
            let record = std::mem::take(&mut slot.partial);
            if !record.is_empty() {
                let _ = slot.tx.send(ReadItem::Record(record));
            }
        }
    }

    fn finish_assoc(many: &ManyShared, assoc: i32) {
        let mut assocs = lock_mutex(&many.assocs);
        let Some(slot) = assocs.get_mut(&assoc) else {
            return;
        };
        slot.partial.clear();
        let _ = slot.tx.send(ReadItem::Failed(record_aborted()));
    }

    fn close_assoc(many: &ManyShared, assoc: i32) -> bool {
        let Some(mut slot) = lock_mutex(&many.assocs).remove(&assoc) else {
            return false;
        };
        if slot.partial.is_empty() {
            let _ = slot.tx.send(ReadItem::End);
        } else {
            slot.partial.clear();
            let _ = slot.tx.send(ReadItem::Failed(incomplete()));
        }
        true
    }

    fn stop_writes(many: &ManyShared, assoc: i32) {
        if let Some(slot) = lock_mutex(&many.assocs).get_mut(&assoc) {
            slot.writes_open = false;
        }
    }

    fn fail_assoc(many: &ManyShared, assoc: i32, error: io::Error) {
        if let Some(slot) = lock_mutex(&many.assocs).get_mut(&assoc) {
            slot.partial.clear();
            let _ = slot.tx.send(ReadItem::Failed(error));
        }
    }

    fn set_counts(many: &ManyShared, assoc: i32, inbound: u16, outbound: u16) {
        if let Some(slot) = lock_mutex(&many.assocs).get_mut(&assoc) {
            slot.inbound = inbound;
            slot.outbound = outbound;
        }
    }

    enum Note {
        Up {
            assoc: i32,
            outbound: u16,
            inbound: u16,
        },
        Restart {
            assoc: i32,
            outbound: u16,
            inbound: u16,
        },
        Down {
            assoc: i32,
        },
        StopWrites {
            assoc: i32,
        },
        Finish {
            assoc: i32,
        },
        Counts {
            assoc: i32,
            inbound: u16,
            outbound: u16,
        },
        Ignore,
    }

    fn classify(bytes: &[u8]) -> Note {
        let Some(kind) = u16_ne(bytes, 0) else {
            return Note::Ignore;
        };
        match kind {
            SCTP_ASSOC_CHANGE => classify_assoc(bytes),
            SCTP_PEER_ADDR_CHANGE => {
                // RFC 7829 potentially-failed is a path event at `spc_state`.
                // It does not close the association. Other address events stay open too.
                let state = i32_ne(bytes, 136);
                let _potentially_failed = state == Some(SCTP_ADDR_POTENTIALLY_FAILED);
                Note::Ignore
            }
            SCTP_SHUTDOWN_EVENT => i32_ne(bytes, 8)
                .map(|assoc| Note::StopWrites { assoc })
                .unwrap_or(Note::Ignore),
            SCTP_SEND_FAILED => i32_ne(bytes, 44)
                .map(|assoc| Note::Finish { assoc })
                .unwrap_or(Note::Ignore),
            SCTP_SEND_FAILED_EVENT => i32_ne(bytes, 28)
                .map(|assoc| Note::Finish { assoc })
                .unwrap_or(Note::Ignore),
            SCTP_PARTIAL_DELIVERY_EVENT => {
                if u32_ne(bytes, 8) != Some(SCTP_PARTIAL_DELIVERY_ABORTED) {
                    return Note::Ignore;
                }
                i32_ne(bytes, 12)
                    .map(|assoc| Note::Finish { assoc })
                    .unwrap_or(Note::Ignore)
            }
            SCTP_STREAM_CHANGE_EVENT => {
                let Some(assoc) = i32_ne(bytes, 8) else {
                    return Note::Ignore;
                };
                Note::Counts {
                    assoc,
                    inbound: u16_ne(bytes, 12).unwrap_or(0),
                    outbound: u16_ne(bytes, 14).unwrap_or(0),
                }
            }
            _ => Note::Ignore,
        }
    }

    fn classify_assoc(bytes: &[u8]) -> Note {
        let Some(state) = u16_ne(bytes, 8) else {
            return Note::Ignore;
        };
        let Some(assoc) = i32_ne(bytes, 16) else {
            return Note::Ignore;
        };
        let outbound = u16_ne(bytes, 12).unwrap_or(0);
        let inbound = u16_ne(bytes, 14).unwrap_or(0);
        match state {
            SCTP_COMM_UP => Note::Up {
                assoc,
                outbound,
                inbound,
            },
            SCTP_RESTART => Note::Restart {
                assoc,
                outbound,
                inbound,
            },
            SCTP_COMM_LOST | SCTP_SHUTDOWN_COMP | SCTP_CANT_STR_ASSOC => Note::Down { assoc },
            _ => Note::Ignore,
        }
    }

    /// One connected SCTP association, or one association on a shared socket.
    pub struct SctpStream {
        io: StreamIo,
    }

    enum StreamIo {
        Owned(Arc<OwnedShared>),
        Shared {
            interest: Interest,
            assoc_id: i32,
            rx: Option<mpsc::UnboundedReceiver<ReadItem>>,
        },
    }

    struct OwnedShared {
        fd: AsyncFd<Socket>,
        report: Mutex<SctpSocketReport>,
        plain_send: AtomicBool,
        writes_open: AtomicBool,
        assoc_id: AtomicI32,
        many: bool,
        pr_policy: u16,
        pr_value: u32,
        inbound: AtomicU16,
        outbound: AtomicU16,
    }

    impl SctpStream {
        /// Connect a non-blocking one-to-one association with the default profile.
        ///
        /// # Errors
        ///
        /// Returns [`super::UNAVAILABLE`] when the kernel rejects `IPPROTO_SCTP`.
        pub async fn connect(address: SocketAddr) -> io::Result<Self> {
            Self::connect_with(&[address], &SctpProfile::default(), None).await
        }

        /// Connect `addresses` with `profile` before the handshake.
        ///
        /// # Errors
        ///
        /// Returns [`super::UNAVAILABLE`] when one-to-one `IPPROTO_SCTP` is
        /// rejected. One-to-many without `SOCK_SEQPACKET` returns
        /// [`super::MANY_UNAVAILABLE`] before a session. `PeelOff` returns the
        /// peeled one-to-one association. `Shared` returns it on this socket.
        pub async fn connect_with(
            addresses: &[SocketAddr],
            profile: &SctpProfile,
            key: Option<&SctpAuthKey>,
        ) -> io::Result<Self> {
            gate_sctp_profile(profile, addresses, key)?;
            let Some(first) = addresses.first().copied() else {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "SCTP address list is empty",
                ));
            };
            let socket = open_style(&first, profile.style)?;
            socket.set_nonblocking(true)?;
            let report =
                apply_sctp_profile(&socket, profile, SctpSocketEnd::Client, addresses, key)?;
            // RFC 6458 §8.1.28 before the handshake. A refusal still returns the association.
            enable_explicit_eor(socket.as_raw_fd());
            if !report.handshake_started() {
                match socket.connect(&first.into()) {
                    Ok(()) => {}
                    Err(error) if in_progress(&error) => {}
                    Err(error) => return Err(error),
                }
            }
            let (pr_policy, pr_value) = pr_policy_for(profile);
            if profile.style == SctpSocketStyle::OneToMany {
                return connect_many(socket, report, profile, pr_policy, pr_value).await;
            }
            let stream = owned_stream(socket, report, false, pr_policy, pr_value)?;
            stream.wait_connected().await?;
            Ok(stream)
        }

        /// Options read back from this association.
        pub fn socket_report(&self) -> SctpSocketReport {
            match &self.io {
                StreamIo::Owned(owned) => lock_report(&owned.report),
                StreamIo::Shared { interest, .. } => lock_report(&interest.many.report),
            }
        }

        /// Split the association into a reader and a writer.
        ///
        /// Both halves of a peeled or one-to-one association own the same
        /// descriptor. A shared association keeps one reader on the socket.
        /// The mutex covers only the send syscall.
        pub fn into_split(self) -> (SctpRead, SctpWrite) {
            match self.io {
                StreamIo::Owned(shared) => (
                    SctpRead {
                        source: ReadSource::Owned {
                            shared: Arc::clone(&shared),
                            incoming: Vec::new(),
                            filled: 0,
                        },
                    },
                    SctpWrite {
                        source: WriteSource::Owned(shared),
                    },
                ),
                StreamIo::Shared {
                    interest,
                    assoc_id,
                    rx,
                } => {
                    let write_interest = interest.another();
                    (
                        SctpRead {
                            source: ReadSource::Shared {
                                _interest: interest,
                                rx: rx.unwrap_or_else(|| mpsc::unbounded_channel().1),
                            },
                        },
                        SctpWrite {
                            source: WriteSource::Shared {
                                interest: write_interest,
                                assoc_id,
                            },
                        },
                    )
                }
            }
        }

        /// Peel this association off a one-to-many socket.
        ///
        /// One-to-one returns before a syscall and before another session.
        ///
        /// # Errors
        ///
        /// Returns [`std::io::ErrorKind::InvalidInput`] for one-to-one. A
        /// missing peel-off option returns the kernel error and leaves this
        /// association on the shared socket.
        pub fn peel_off(&self) -> io::Result<SctpStream> {
            ensure_many_peel_off(self.socket_report().style())?;
            match &self.io {
                StreamIo::Owned(owned) => peel_owned_socket(owned),
                StreamIo::Shared {
                    interest, assoc_id, ..
                } => {
                    let stream = peel_owned(&interest.many, *assoc_id)?;
                    if let Some(slot) = lock_mutex(&interest.many.assocs).remove(assoc_id) {
                        let _ = slot.tx.send(ReadItem::End);
                    }
                    Ok(stream)
                }
            }
        }

        /// Send one record with explicit SCTP flags.
        ///
        /// This is not the JSON-RPC document path. `peer` is the
        /// `SCTP_ADDR_OVER` destination. Partial reliability from the profile
        /// is attached as `sctp_prinfo`.
        ///
        /// # Errors
        ///
        /// Returns the kernel error. The association stays open.
        pub fn send_with_flags(
            &self,
            bytes: &[u8],
            flags: SctpSendFlags,
            peer: Option<SocketAddr>,
        ) -> io::Result<()> {
            if bytes.len() > MAX_MESSAGE_BYTES {
                return Err(too_long());
            }
            let (fd, assoc, policy, value) = self.send_target()?;
            send_explicit(fd, bytes, assoc, flags, peer, policy, value)
        }

        /// `SCTP_RESET_STREAMS`. An empty list resets every stream.
        ///
        /// # Errors
        ///
        /// A missing option is returned to the caller. The session stays open.
        pub fn reset_streams(
            &self,
            incoming: bool,
            outgoing: bool,
            streams: &[u16],
        ) -> io::Result<()> {
            let (fd, assoc) = self.fd_assoc()?;
            reset_streams(fd, assoc, incoming, outgoing, streams)
        }

        /// `SCTP_RESET_ASSOC`.
        ///
        /// # Errors
        ///
        /// A missing option is returned to the caller. The session stays open.
        pub fn reset_association(&self) -> io::Result<()> {
            let (fd, assoc) = self.fd_assoc()?;
            reset_association(fd, assoc)
        }

        /// `SCTP_ADD_STREAMS`.
        ///
        /// # Errors
        ///
        /// A missing option is returned to the caller. The session stays open.
        pub fn add_streams(&self, inbound: u16, outbound: u16) -> io::Result<()> {
            let (fd, assoc) = self.fd_assoc()?;
            add_streams(fd, assoc, inbound, outbound)
        }

        /// `SCTP_SOCKOPT_BINDX_REM`. Not called while addresses are `Off`.
        ///
        /// # Errors
        ///
        /// Returns the kernel error. The session stays open.
        pub fn remove_addresses(&self, addresses: &[SocketAddr]) -> io::Result<()> {
            let (fd, _) = self.fd_assoc()?;
            bindx_remove(fd, addresses)
        }

        /// `SCTP_PRIMARY_ADDR`.
        ///
        /// # Errors
        ///
        /// Returns the kernel error. The session stays open.
        pub fn set_primary(&self, address: SocketAddr) -> io::Result<()> {
            let (fd, assoc) = self.fd_assoc()?;
            set_primary(fd, assoc, address)
        }

        /// `SCTP_SET_PEER_PRIMARY_ADDR`.
        ///
        /// # Errors
        ///
        /// Returns the kernel error. The session stays open.
        pub fn set_peer_primary(&self, address: SocketAddr) -> io::Result<()> {
            let (fd, assoc) = self.fd_assoc()?;
            set_peer_primary(fd, assoc, address)
        }

        /// `SCTP_STATUS`.
        ///
        /// # Errors
        ///
        /// Returns the kernel error. The session stays open.
        pub fn status(&self) -> io::Result<SctpAssocStatus> {
            let (fd, assoc) = self.fd_assoc()?;
            read_status(fd, assoc)
        }

        /// `SCTP_GET_PEER_ADDR_INFO`.
        ///
        /// # Errors
        ///
        /// Returns the kernel error. The session stays open.
        pub fn peer_addr_info(&self, address: SocketAddr) -> io::Result<SctpPeerPath> {
            let (fd, assoc) = self.fd_assoc()?;
            read_peer_addr_info(fd, assoc, address)
        }

        /// `SCTP_GET_PEER_ADDRS`.
        ///
        /// # Errors
        ///
        /// Returns the kernel error. The session stays open.
        pub fn peer_addresses(&self) -> io::Result<Vec<SocketAddr>> {
            let (fd, assoc) = self.fd_assoc()?;
            read_peer_addrs(fd, assoc)
        }

        /// `SCTP_GET_LOCAL_ADDRS`.
        ///
        /// # Errors
        ///
        /// Returns the kernel error. The session stays open.
        pub fn local_addresses(&self) -> io::Result<Vec<SocketAddr>> {
            let (fd, assoc) = self.fd_assoc()?;
            read_local_addrs(fd, assoc)
        }

        /// `SCTP_GET_ASSOC_ID_LIST` for a one-to-many socket.
        ///
        /// # Errors
        ///
        /// One-to-one returns the kernel error. The session stays open.
        pub fn association_ids(&self) -> io::Result<Vec<i32>> {
            let (fd, _) = self.fd_assoc()?;
            read_assoc_ids(fd)
        }

        /// `SCTP_MAX_BURST`, read only.
        ///
        /// # Errors
        ///
        /// Returns the kernel error. The value is not written.
        pub fn max_burst(&self) -> io::Result<u32> {
            let (fd, assoc) = self.fd_assoc()?;
            read_max_burst(fd, assoc)
        }

        /// Stream counts from RFC 6525 notifications. JSON-RPC `seq` is untouched.
        pub fn stream_counts(&self) -> (u16, u16) {
            match &self.io {
                StreamIo::Owned(owned) => (
                    owned.inbound.load(Ordering::Relaxed),
                    owned.outbound.load(Ordering::Relaxed),
                ),
                StreamIo::Shared {
                    interest, assoc_id, ..
                } => lock_mutex(&interest.many.assocs)
                    .get(assoc_id)
                    .map(|slot| (slot.inbound, slot.outbound))
                    .unwrap_or((0, 0)),
            }
        }

        async fn wait_connected(&self) -> io::Result<()> {
            let StreamIo::Owned(owned) = &self.io else {
                return Ok(());
            };
            wait_socket_connected(&owned.fd).await
        }

        fn fd_assoc(&self) -> io::Result<(RawFd, i32)> {
            match &self.io {
                StreamIo::Owned(owned) => {
                    Ok((owned.fd.get_ref().as_raw_fd(), assoc_for_send(owned)))
                }
                StreamIo::Shared {
                    interest, assoc_id, ..
                } => Ok((interest.many.fd.get_ref().as_raw_fd(), *assoc_id)),
            }
        }

        fn send_target(&self) -> io::Result<(RawFd, i32, u16, u32)> {
            match &self.io {
                StreamIo::Owned(owned) => Ok((
                    owned.fd.get_ref().as_raw_fd(),
                    assoc_for_send(owned),
                    owned.pr_policy,
                    owned.pr_value,
                )),
                StreamIo::Shared {
                    interest, assoc_id, ..
                } => {
                    if !writes_open(&interest.many, *assoc_id) {
                        return Err(shutting_down());
                    }
                    Ok((
                        interest.many.fd.get_ref().as_raw_fd(),
                        *assoc_id,
                        interest.many.pr_policy,
                        interest.many.pr_value,
                    ))
                }
            }
        }
    }

    fn owned_stream(
        socket: Socket,
        report: SctpSocketReport,
        many: bool,
        pr_policy: u16,
        pr_value: u32,
    ) -> io::Result<SctpStream> {
        let inbound = report.inbound_streams();
        let outbound = report.outbound_streams();
        Ok(SctpStream {
            io: StreamIo::Owned(Arc::new(OwnedShared {
                fd: register(socket)?,
                report: Mutex::new(report),
                plain_send: AtomicBool::new(false),
                writes_open: AtomicBool::new(true),
                assoc_id: AtomicI32::new(0),
                many,
                pr_policy,
                pr_value,
                inbound: AtomicU16::new(inbound),
                outbound: AtomicU16::new(outbound),
            })),
        })
    }

    fn writes_open(many: &ManyShared, assoc: i32) -> bool {
        lock_mutex(&many.assocs)
            .get(&assoc)
            .is_none_or(|slot| slot.writes_open)
    }

    fn shutting_down() -> io::Error {
        io::Error::new(
            io::ErrorKind::BrokenPipe,
            "SCTP association is shutting down",
        )
    }

    /// Read half of one association.
    pub struct SctpRead {
        source: ReadSource,
    }

    enum ReadSource {
        Owned {
            shared: Arc<OwnedShared>,
            incoming: Vec<u8>,
            filled: usize,
        },
        Shared {
            // Keeps the shared reader alive for this read half.
            _interest: Interest,
            rx: mpsc::UnboundedReceiver<ReadItem>,
        },
    }

    impl SctpRead {
        /// Next user record, or `None` when the association is closed.
        ///
        /// Notifications are consumed here and never returned.
        ///
        /// # Errors
        ///
        /// `MSG_TRUNC` and a record longer than [`MAX_MESSAGE_BYTES`] are errors.
        pub fn poll_record(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<Option<Vec<u8>>>> {
            match &mut self.source {
                ReadSource::Owned { .. } => self.poll_owned(cx),
                ReadSource::Shared { rx, .. } => poll_shared(rx, cx),
            }
        }

        fn poll_owned(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<Option<Vec<u8>>>> {
            let ReadSource::Owned {
                shared,
                incoming,
                filled,
            } = &mut self.source
            else {
                return Poll::Ready(Ok(None));
            };
            if incoming.len() < MAX_MESSAGE_BYTES {
                incoming.resize(MAX_MESSAGE_BYTES, 0);
            }
            loop {
                if *filled >= MAX_MESSAGE_BYTES {
                    return Poll::Ready(Err(too_long()));
                }
                let shared = Arc::clone(shared);
                let mut guard = std::task::ready!(shared.fd.poll_read_ready(cx))?;
                let start = *filled;
                let outcome = guard.try_io(|inner| {
                    recv_message(inner.get_ref().as_raw_fd(), &mut incoming[start..])
                });
                drop(guard);
                match outcome {
                    Ok(Ok(message)) if message.eof => {
                        if *filled == 0 {
                            return Poll::Ready(Ok(None));
                        }
                        return Poll::Ready(Err(incomplete()));
                    }
                    Ok(Ok(message)) if message.truncated => {
                        return Poll::Ready(Err(truncated()));
                    }
                    Ok(Ok(message)) if message.notification => {
                        let end = start.saturating_add(message.len).min(incoming.len());
                        match classify(&incoming[start..end]) {
                            Note::Finish { .. } => {
                                *filled = 0;
                                return Poll::Ready(Err(record_aborted()));
                            }
                            Note::Down { .. } => {
                                if *filled == 0 {
                                    return Poll::Ready(Ok(None));
                                }
                                return Poll::Ready(Err(incomplete()));
                            }
                            note => remember_owned(&shared, note),
                        }
                        continue;
                    }
                    Ok(Ok(message)) => {
                        if let Some(assoc) = message.assoc_id
                            && super::association_present(assoc)
                        {
                            shared.assoc_id.store(assoc, Ordering::Relaxed);
                        }
                        let end = start.saturating_add(message.len);
                        if end > MAX_MESSAGE_BYTES {
                            return Poll::Ready(Err(too_long()));
                        }
                        *filled = end;
                        if message.eor {
                            let record = incoming[..*filled].to_vec();
                            *filled = 0;
                            if record.is_empty() {
                                continue;
                            }
                            return Poll::Ready(Ok(Some(record)));
                        }
                    }
                    Ok(Err(error)) => return Poll::Ready(Err(error)),
                    Err(_would_block) => continue,
                }
            }
        }
    }

    fn remember_owned(shared: &OwnedShared, note: Note) {
        match note {
            Note::Up {
                assoc,
                outbound,
                inbound,
            }
            | Note::Restart {
                assoc,
                outbound,
                inbound,
            } => {
                if super::association_present(assoc) {
                    shared.assoc_id.store(assoc, Ordering::Relaxed);
                }
                shared.inbound.store(inbound, Ordering::Relaxed);
                shared.outbound.store(outbound, Ordering::Relaxed);
            }
            Note::Counts {
                inbound, outbound, ..
            } => {
                shared.inbound.store(inbound, Ordering::Relaxed);
                shared.outbound.store(outbound, Ordering::Relaxed);
            }
            Note::StopWrites { .. } => {
                shared.writes_open.store(false, Ordering::Relaxed);
            }
            Note::Down { .. } | Note::Finish { .. } | Note::Ignore => {}
        }
    }

    fn poll_shared(
        rx: &mut mpsc::UnboundedReceiver<ReadItem>,
        cx: &mut Context<'_>,
    ) -> Poll<io::Result<Option<Vec<u8>>>> {
        loop {
            match std::task::ready!(rx.poll_recv(cx)) {
                None | Some(ReadItem::End) => return Poll::Ready(Ok(None)),
                Some(ReadItem::Failed(error)) => return Poll::Ready(Err(error)),
                Some(ReadItem::Record(record)) if record.is_empty() => continue,
                Some(ReadItem::Record(record)) => return Poll::Ready(Ok(Some(record))),
            }
        }
    }

    /// Write half of one association. Each buffer is one user record.
    pub struct SctpWrite {
        source: WriteSource,
    }

    enum WriteSource {
        Owned(Arc<OwnedShared>),
        Shared { interest: Interest, assoc_id: i32 },
    }

    impl SctpWrite {
        /// Send `bytes` as one ordered record on stream 0 with PPID 0.
        ///
        /// One-to-one tries `sendmsg` with `SCTP_SNDINFO` and falls back to
        /// `send` when the ancillary data is rejected. Would-block is not a
        /// rejection. The record sets `SCTP_SACK_IMMEDIATELY` when the
        /// platform header names it. `SCTP_UNORDERED`, `SCTP_ABORT`, and
        /// `SCTP_EOF` stay clear. A missing name leaves the flag at 0, and
        /// a rejected ancillary `sendmsg` still falls back to `send`.
        ///
        /// # Errors
        ///
        /// A short send is an error. It is not retried as a second record.
        pub fn poll_record(&mut self, cx: &mut Context<'_>, bytes: &[u8]) -> Poll<io::Result<()>> {
            if bytes.len() > MAX_MESSAGE_BYTES {
                return Poll::Ready(Err(too_long()));
            }
            if bytes.is_empty() {
                return Poll::Ready(Ok(()));
            }
            match &self.source {
                WriteSource::Owned(shared) => poll_owned_send(shared, cx, bytes),
                WriteSource::Shared { interest, assoc_id } => {
                    poll_shared_send(&interest.many, *assoc_id, cx, bytes)
                }
            }
        }

        /// Explicit association send. See [`SctpStream::send_with_flags`].
        ///
        /// # Errors
        ///
        /// Returns the kernel error. The association stays open.
        pub fn send_with_flags(
            &self,
            bytes: &[u8],
            flags: SctpSendFlags,
            peer: Option<SocketAddr>,
        ) -> io::Result<()> {
            if bytes.len() > MAX_MESSAGE_BYTES {
                return Err(too_long());
            }
            match &self.source {
                WriteSource::Owned(owned) => send_explicit(
                    owned.fd.get_ref().as_raw_fd(),
                    bytes,
                    assoc_for_send(owned),
                    flags,
                    peer,
                    owned.pr_policy,
                    owned.pr_value,
                ),
                WriteSource::Shared { interest, assoc_id } => {
                    if !writes_open(&interest.many, *assoc_id) {
                        return Err(shutting_down());
                    }
                    let _guard = lock_mutex(&interest.many.send);
                    send_explicit(
                        interest.many.fd.get_ref().as_raw_fd(),
                        bytes,
                        *assoc_id,
                        flags,
                        peer,
                        interest.many.pr_policy,
                        interest.many.pr_value,
                    )
                }
            }
        }
    }

    fn poll_owned_send(
        shared: &Arc<OwnedShared>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<()>> {
        loop {
            let mut guard = std::task::ready!(shared.fd.poll_write_ready(cx))?;
            match guard.try_io(|inner| send_document(shared, inner.get_ref().as_raw_fd(), bytes)) {
                Ok(result) => return Poll::Ready(result),
                Err(_would_block) => continue,
            }
        }
    }

    fn poll_shared_send(
        many: &Arc<ManyShared>,
        assoc: i32,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<()>> {
        if !writes_open(many, assoc) {
            return Poll::Ready(Err(shutting_down()));
        }
        loop {
            let mut guard = std::task::ready!(many.fd.poll_write_ready(cx))?;
            let outcome = guard.try_io(|inner| {
                let _send = lock_mutex(&many.send);
                send_document_info(inner.get_ref().as_raw_fd(), bytes, assoc, &many.report)
            });
            drop(guard);
            match outcome {
                Ok(result) => return Poll::Ready(result),
                Err(_would_block) => continue,
            }
        }
    }

    fn send_document(shared: &OwnedShared, fd: RawFd, payload: &[u8]) -> io::Result<()> {
        if !shared.writes_open.load(Ordering::Relaxed) {
            return Err(shutting_down());
        }
        if !shared.plain_send.load(Ordering::Relaxed) {
            match send_document_info(fd, payload, assoc_for_send(shared), &shared.report) {
                Ok(()) => return Ok(()),
                Err(error) if ancillary_rejected(&error) => {
                    shared.plain_send.store(true, Ordering::Relaxed);
                    lock_report_mut(&shared.report).push(SctpExtension::AncillaryData);
                }
                Err(error) => return Err(error),
            }
        }
        send_plain(fd, payload)
    }

    /// `SCTP_SACK_IMMEDIATELY` from the platform header, or 0 when it has no name.
    ///
    /// Linux and Android `linux/sctp.h` define the flag as `1 << 3`. libc 0.2.191
    /// keeps that constant in a crate-private uapi module, so the header value
    /// is copied here. FreeBSD exports the name as `0x4000`; the kernel maps
    /// that bit onto the DATA I bit. Every other target leaves the flag at 0.
    fn sack_immediately() -> u16 {
        #[cfg(any(target_os = "linux", target_os = "android"))]
        {
            1 << 3
        }
        #[cfg(target_os = "freebsd")]
        {
            libc::SCTP_SACK_IMMEDIATELY as u16
        }
        #[cfg(not(any(
            target_os = "linux",
            target_os = "android",
            target_os = "freebsd"
        )))]
        {
            0
        }
    }

    fn send_document_info(
        fd: RawFd,
        payload: &[u8],
        assoc: i32,
        report: &Mutex<SctpSocketReport>,
    ) -> io::Result<()> {
        let info = SndInfo {
            sid: 0,
            flags: sack_immediately(),
            ppid: 0,
            context: 0,
            assoc_id: assoc,
        };
        match sendmsg_parts(fd, payload, &info, None, None) {
            Ok(()) => Ok(()),
            Err(error) if ancillary_rejected(&error) => {
                lock_report_mut(report).push(SctpExtension::AncillaryData);
                Err(error)
            }
            Err(error) => Err(error),
        }
    }

    fn send_explicit(
        fd: RawFd,
        payload: &[u8],
        assoc: i32,
        flags: SctpSendFlags,
        peer: Option<SocketAddr>,
        policy: u16,
        value: u32,
    ) -> io::Result<()> {
        let info = SndInfo {
            sid: 0,
            flags: snd_flags(flags),
            ppid: 0,
            context: 0,
            assoc_id: assoc,
        };
        let pr = PrInfo {
            policy,
            pad: 0,
            value,
        };
        sendmsg_parts(fd, payload, &info, Some(&pr), peer)
    }

    fn snd_flags(flags: SctpSendFlags) -> u16 {
        let mut value = 0;
        if flags.unordered {
            value |= SCTP_UNORDERED;
        }
        if flags.addr_over {
            value |= SCTP_ADDR_OVER;
        }
        if flags.abort {
            value |= SCTP_ABORT;
        }
        if flags.eof {
            value |= SCTP_EOF_FLAG;
        }
        value
    }

    fn assoc_for_send(shared: &OwnedShared) -> i32 {
        if !shared.many {
            return 0;
        }
        let current = shared.assoc_id.load(Ordering::Relaxed);
        if super::association_present(current) {
            return current;
        }
        let fd = shared.fd.get_ref().as_raw_fd();
        if let Ok(ids) = read_assoc_ids(fd)
            && let Some(id) = ids.into_iter().find(|id| super::association_present(*id))
        {
            shared.assoc_id.store(id, Ordering::Relaxed);
            return id;
        }
        current
    }

    fn ancillary_rejected(error: &io::Error) -> bool {
        matches!(
            error.raw_os_error(),
            Some(libc::ENOPROTOOPT | libc::EOPNOTSUPP | libc::EINVAL | libc::EPROTONOSUPPORT)
        )
    }

    struct Recv {
        len: usize,
        eor: bool,
        notification: bool,
        truncated: bool,
        assoc_id: Option<i32>,
        eof: bool,
    }

    fn recv_message(fd: RawFd, buffer: &mut [u8]) -> io::Result<Recv> {
        if buffer.is_empty() {
            return Err(too_long());
        }
        let mut control = vec![0_usize; 32];
        let control_len = control.len() * std::mem::size_of::<usize>();
        // SAFETY: `buffer` is writable for this `recvmsg`. `control` is
        // writable ancillary storage. The zeroed `msghdr` points at one
        // `iovec` that points at `buffer`. `fd` stays open in the `AsyncFd`.
        let (read, flags, used) = unsafe {
            let mut iov = libc::iovec {
                iov_base: buffer.as_mut_ptr().cast(),
                iov_len: buffer.len(),
            };
            let mut header: libc::msghdr = std::mem::zeroed();
            header.msg_iov = &mut iov;
            header.msg_iovlen = 1;
            header.msg_control = control.as_mut_ptr().cast();
            header.msg_controllen = control_len as _;
            let read = libc::recvmsg(fd, &mut header, 0);
            (read, header.msg_flags, header.msg_controllen as usize)
        };
        if read < 0 {
            let error = io::Error::last_os_error();
            if error.kind() == io::ErrorKind::Interrupted {
                return recv_message(fd, buffer);
            }
            return Err(error);
        }
        let notification = flags & MSG_NOTIFICATION != 0;
        let eor = flags & libc::MSG_EOR != 0;
        let Ok(read) = usize::try_from(read) else {
            return Err(io::Error::other("SCTP recv returned a negative size"));
        };
        if read == 0 && !eor && !notification {
            return Ok(Recv {
                len: 0,
                eor: false,
                notification: false,
                truncated: false,
                assoc_id: None,
                eof: true,
            });
        }
        let control_bytes = control_view(&control, used.min(control_len));
        Ok(Recv {
            len: read,
            eor,
            notification,
            truncated: flags & libc::MSG_TRUNC != 0,
            assoc_id: assoc_from_control(control_bytes),
            eof: false,
        })
    }

    fn control_view(words: &[usize], len: usize) -> &[u8] {
        let bytes = unsafe {
            // SAFETY: `words` is the ancillary buffer just filled by `recvmsg`.
            // The view is borrowed for the rest of this call and is not written.
            std::slice::from_raw_parts(words.as_ptr().cast::<u8>(), std::mem::size_of_val(words))
        };
        bytes.get(..len).unwrap_or(&[])
    }

    fn assoc_from_control(control: &[u8]) -> Option<i32> {
        let header = std::mem::size_of::<libc::cmsghdr>();
        let mut offset = 0;
        while offset + header <= control.len() {
            let len = read_size(control, offset)?;
            if len < header {
                break;
            }
            let level = read_i32(control, offset + std::mem::size_of::<usize>())?;
            let kind = read_i32(control, offset + std::mem::size_of::<usize>() + 4)?;
            if level == libc::IPPROTO_SCTP && kind == CMSG_RCVINFO {
                let data = offset + cmsg_align(header);
                return i32_ne(control, data + 24);
            }
            let next = cmsg_align(offset + len);
            if next <= offset {
                break;
            }
            offset = next;
        }
        None
    }

    fn send_plain(fd: RawFd, payload: &[u8]) -> io::Result<()> {
        // SAFETY: `payload` is initialized for this `send`. `MSG_EOR` ends one
        // user record. `MSG_NOSIGNAL` keeps a closed association from raising
        // `SIGPIPE`. The descriptor stays open in the `AsyncFd`.
        let written = unsafe {
            libc::send(
                fd,
                payload.as_ptr().cast(),
                payload.len(),
                libc::MSG_EOR | libc::MSG_NOSIGNAL,
            )
        };
        finish_send(written, payload.len(), |retry| {
            if retry {
                send_plain(fd, payload)
            } else {
                Err(io::Error::last_os_error())
            }
        })
    }

    fn sendmsg_parts(
        fd: RawFd,
        payload: &[u8],
        info: &SndInfo,
        pr: Option<&PrInfo>,
        peer: Option<SocketAddr>,
    ) -> io::Result<()> {
        let snd = snd_bytes(info);
        let pr_bytes = pr.map(pr_bytes);
        let peer_bytes = peer.map(peer_bytes);
        let mut parts = vec![OutCmsg {
            kind: CMSG_SNDINFO,
            data: &snd,
        }];
        if let Some(bytes) = pr_bytes.as_ref() {
            parts.push(OutCmsg {
                kind: CMSG_PRINFO,
                data: bytes,
            });
        }
        if let Some((kind, bytes)) = peer_bytes.as_ref() {
            parts.push(OutCmsg {
                kind: *kind,
                data: bytes,
            });
        }
        let (mut control, used) = build_control(&parts);
        // SAFETY: `payload` is initialized and is only read. `control` holds
        // the `SCTP_SNDINFO` ancillary data, and `sctp_prinfo` or a destination
        // address when the explicit send asked for them. `MSG_EOR` ends one
        // user record. `MSG_NOSIGNAL` suppresses `SIGPIPE`. `fd` stays open.
        let written = unsafe {
            let mut iov = libc::iovec {
                iov_base: payload.as_ptr().cast_mut().cast(),
                iov_len: payload.len(),
            };
            let mut header: libc::msghdr = std::mem::zeroed();
            header.msg_iov = &mut iov;
            header.msg_iovlen = 1;
            header.msg_control = control.as_mut_ptr().cast();
            header.msg_controllen = used as _;
            libc::sendmsg(fd, &header, libc::MSG_EOR | libc::MSG_NOSIGNAL)
        };
        finish_send(written, payload.len(), |retry| {
            if retry {
                sendmsg_parts(fd, payload, info, pr, peer)
            } else {
                Err(io::Error::last_os_error())
            }
        })
    }

    fn finish_send(
        written: isize,
        expected: usize,
        retry: impl FnOnce(bool) -> io::Result<()>,
    ) -> io::Result<()> {
        if written < 0 {
            let error = io::Error::last_os_error();
            if error.kind() == io::ErrorKind::Interrupted {
                return retry(true);
            }
            return Err(error);
        }
        let Ok(written) = usize::try_from(written) else {
            return Err(io::Error::other("SCTP send returned a negative size"));
        };
        if written != expected {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "partial SCTP record",
            ));
        }
        Ok(())
    }

    struct OutCmsg<'a> {
        kind: i32,
        data: &'a [u8],
    }

    fn build_control(parts: &[OutCmsg<'_>]) -> (Vec<usize>, usize) {
        let need: usize = parts.iter().map(|part| cmsg_space(part.data.len())).sum();
        let mut words = vec![0_usize; need.div_ceil(std::mem::size_of::<usize>()).max(1)];
        let capacity = words.len() * std::mem::size_of::<usize>();
        let mut offset = 0;
        {
            let bytes = unsafe {
                // SAFETY: `words` is uniquely borrowed as a byte buffer while
                // the cmsg headers are written. It is aligned for `usize`.
                std::slice::from_raw_parts_mut(words.as_mut_ptr().cast::<u8>(), capacity)
            };
            for part in parts {
                let header = cmsg_align(std::mem::size_of::<libc::cmsghdr>());
                let len = header + part.data.len();
                if offset + cmsg_space(part.data.len()) > bytes.len() {
                    break;
                }
                write_size(bytes, offset, len);
                write_i32(
                    bytes,
                    offset + std::mem::size_of::<usize>(),
                    libc::IPPROTO_SCTP,
                );
                write_i32(bytes, offset + std::mem::size_of::<usize>() + 4, part.kind);
                let data_at = offset + header;
                bytes[data_at..data_at + part.data.len()].copy_from_slice(part.data);
                offset += cmsg_space(part.data.len());
            }
        }
        (words, offset)
    }

    fn cmsg_align(len: usize) -> usize {
        let align = std::mem::size_of::<usize>();
        len.div_ceil(align) * align
    }

    fn cmsg_space(len: usize) -> usize {
        cmsg_align(std::mem::size_of::<libc::cmsghdr>()) + cmsg_align(len)
    }

    fn snd_bytes(info: &SndInfo) -> [u8; 16] {
        let mut bytes = [0_u8; 16];
        bytes[..2].copy_from_slice(&info.sid.to_ne_bytes());
        bytes[2..4].copy_from_slice(&info.flags.to_ne_bytes());
        bytes[4..8].copy_from_slice(&info.ppid.to_ne_bytes());
        bytes[8..12].copy_from_slice(&info.context.to_ne_bytes());
        bytes[12..16].copy_from_slice(&info.assoc_id.to_ne_bytes());
        bytes
    }

    fn pr_bytes(info: &PrInfo) -> [u8; 8] {
        let mut bytes = [0_u8; 8];
        bytes[..2].copy_from_slice(&info.policy.to_ne_bytes());
        bytes[4..8].copy_from_slice(&info.value.to_ne_bytes());
        bytes
    }

    fn peer_bytes(address: SocketAddr) -> (i32, Vec<u8>) {
        match address {
            SocketAddr::V4(v4) => (CMSG_DSTADDRV4, v4.ip().octets().to_vec()),
            SocketAddr::V6(v6) => (CMSG_DSTADDRV6, v6.ip().octets().to_vec()),
        }
    }

    fn write_size(bytes: &mut [u8], at: usize, value: usize) {
        let width = std::mem::size_of::<usize>();
        if width == 8 {
            let raw = u64::try_from(value).unwrap_or(0).to_ne_bytes();
            if let Some(slot) = bytes.get_mut(at..at + 8) {
                slot.copy_from_slice(&raw);
            }
        } else {
            let raw = u32::try_from(value).unwrap_or(0).to_ne_bytes();
            if let Some(slot) = bytes.get_mut(at..at + 4) {
                slot.copy_from_slice(&raw);
            }
        }
    }

    fn write_i32(bytes: &mut [u8], at: usize, value: i32) {
        if let Some(slot) = bytes.get_mut(at..at + 4) {
            slot.copy_from_slice(&value.to_ne_bytes());
        }
    }

    fn read_size(bytes: &[u8], at: usize) -> Option<usize> {
        let width = std::mem::size_of::<usize>();
        if width == 8 {
            let slice = bytes.get(at..at + 8)?;
            let mut raw = [0_u8; 8];
            raw.copy_from_slice(slice);
            usize::try_from(u64::from_ne_bytes(raw)).ok()
        } else {
            let slice = bytes.get(at..at + 4)?;
            let mut raw = [0_u8; 4];
            raw.copy_from_slice(slice);
            usize::try_from(u32::from_ne_bytes(raw)).ok()
        }
    }

    fn read_i32(bytes: &[u8], at: usize) -> Option<i32> {
        i32_ne(bytes, at)
    }

    fn u16_ne(bytes: &[u8], at: usize) -> Option<u16> {
        let slice = bytes.get(at..at + 2)?;
        let mut raw = [0_u8; 2];
        raw.copy_from_slice(slice);
        Some(u16::from_ne_bytes(raw))
    }

    fn u32_ne(bytes: &[u8], at: usize) -> Option<u32> {
        let slice = bytes.get(at..at + 4)?;
        let mut raw = [0_u8; 4];
        raw.copy_from_slice(slice);
        Some(u32::from_ne_bytes(raw))
    }

    fn i32_ne(bytes: &[u8], at: usize) -> Option<i32> {
        let slice = bytes.get(at..at + 4)?;
        let mut raw = [0_u8; 4];
        raw.copy_from_slice(slice);
        Some(i32::from_ne_bytes(raw))
    }

    fn open_style(address: &SocketAddr, style: SctpSocketStyle) -> io::Result<Socket> {
        match style {
            SctpSocketStyle::OneToOne => open_socket(address),
            SctpSocketStyle::OneToMany => open_seqpacket(address),
        }
    }

    fn open_socket(address: &SocketAddr) -> io::Result<Socket> {
        match Socket::new(
            Domain::for_address(*address),
            Type::STREAM,
            Some(Protocol::from(libc::IPPROTO_SCTP)),
        ) {
            Ok(socket) => Ok(socket),
            Err(_) => Err(not_available()),
        }
    }

    fn open_seqpacket(address: &SocketAddr) -> io::Result<Socket> {
        match Socket::new(
            Domain::for_address(*address),
            Type::SEQPACKET,
            Some(Protocol::from(libc::IPPROTO_SCTP)),
        ) {
            Ok(socket) => Ok(socket),
            Err(_) => Err(many_not_available()),
        }
    }

    fn register(socket: Socket) -> io::Result<AsyncFd<Socket>> {
        // SAFETY: `socket` owns this descriptor. `AsyncFd` keeps it open and
        // unchanged until the association is dropped.
        unsafe { AsyncFd::register(socket) }.map_err(io::Error::from)
    }

    fn in_progress(error: &io::Error) -> bool {
        error.kind() == io::ErrorKind::WouldBlock
            || matches!(
                error.raw_os_error(),
                Some(libc::EINPROGRESS) | Some(libc::EALREADY)
            )
    }

    fn lock_mutex<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
        mutex.lock().unwrap_or_else(|error| error.into_inner())
    }

    fn lock_report(report: &Mutex<SctpSocketReport>) -> SctpSocketReport {
        lock_mutex(report).clone()
    }

    fn lock_report_mut(
        report: &Mutex<SctpSocketReport>,
    ) -> std::sync::MutexGuard<'_, SctpSocketReport> {
        lock_mutex(report)
    }
}

#[cfg(not(unix))]
mod platform {
    use std::{
        io,
        net::SocketAddr,
        task::{Context, Poll},
    };

    use super::{SctpSendFlags, many_not_available, not_available};
    use crate::sctp_profile::{
        SctpAssocStatus, SctpAuthKey, SctpPeerPath, SctpProfile, SctpSocketReport, SctpSocketStyle,
        ensure_many_peel_off, gate_sctp_profile,
    };

    pub(super) fn probe() -> Option<&'static str> {
        Some(super::UNAVAILABLE)
    }

    pub struct SctpListener {
        report: SctpSocketReport,
    }

    impl SctpListener {
        pub fn bind(address: SocketAddr) -> io::Result<Self> {
            Self::bind_with(&[address], &SctpProfile::default(), None)
        }

        pub fn bind_with(
            addresses: &[SocketAddr],
            profile: &SctpProfile,
            key: Option<&SctpAuthKey>,
        ) -> io::Result<Self> {
            gate_sctp_profile(profile, addresses, key)?;
            if profile.style == SctpSocketStyle::OneToMany {
                return Err(many_not_available());
            }
            Err(not_available())
        }

        pub fn local_addr(&self) -> SocketAddr {
            SocketAddr::from(([0, 0, 0, 0], 0))
        }

        pub fn socket_report(&self) -> SctpSocketReport {
            self.report.clone()
        }

        pub async fn accept(&self) -> io::Result<SctpStream> {
            Err(not_available())
        }

        pub async fn accept_session(&self) -> io::Result<SctpStream> {
            Err(not_available())
        }

        pub async fn accept_association(&self) -> io::Result<SctpStream> {
            Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "SCTP accept_association requires one-to-many",
            ))
        }
    }

    pub struct SctpStream {
        report: SctpSocketReport,
    }

    impl SctpStream {
        pub async fn connect(address: SocketAddr) -> io::Result<Self> {
            Self::connect_with(&[address], &SctpProfile::default(), None).await
        }

        pub async fn connect_with(
            addresses: &[SocketAddr],
            profile: &SctpProfile,
            key: Option<&SctpAuthKey>,
        ) -> io::Result<Self> {
            gate_sctp_profile(profile, addresses, key)?;
            if profile.style == SctpSocketStyle::OneToMany {
                return Err(many_not_available());
            }
            Err(not_available())
        }

        pub fn socket_report(&self) -> SctpSocketReport {
            self.report.clone()
        }

        pub fn into_split(self) -> (SctpRead, SctpWrite) {
            (SctpRead, SctpWrite)
        }

        pub fn peel_off(&self) -> io::Result<SctpStream> {
            ensure_many_peel_off(SctpSocketStyle::OneToOne)?;
            Err(not_available())
        }

        pub fn send_with_flags(
            &self,
            _bytes: &[u8],
            _flags: SctpSendFlags,
            _peer: Option<SocketAddr>,
        ) -> io::Result<()> {
            Err(not_available())
        }

        pub fn reset_streams(
            &self,
            _incoming: bool,
            _outgoing: bool,
            _streams: &[u16],
        ) -> io::Result<()> {
            Err(not_available())
        }

        pub fn reset_association(&self) -> io::Result<()> {
            Err(not_available())
        }

        pub fn add_streams(&self, _inbound: u16, _outbound: u16) -> io::Result<()> {
            Err(not_available())
        }

        pub fn remove_addresses(&self, _addresses: &[SocketAddr]) -> io::Result<()> {
            Err(not_available())
        }

        pub fn set_primary(&self, _address: SocketAddr) -> io::Result<()> {
            Err(not_available())
        }

        pub fn set_peer_primary(&self, _address: SocketAddr) -> io::Result<()> {
            Err(not_available())
        }

        pub fn status(&self) -> io::Result<SctpAssocStatus> {
            Err(not_available())
        }

        pub fn peer_addr_info(&self, _address: SocketAddr) -> io::Result<SctpPeerPath> {
            Err(not_available())
        }

        pub fn peer_addresses(&self) -> io::Result<Vec<SocketAddr>> {
            Err(not_available())
        }

        pub fn local_addresses(&self) -> io::Result<Vec<SocketAddr>> {
            Err(not_available())
        }

        pub fn association_ids(&self) -> io::Result<Vec<i32>> {
            Err(not_available())
        }

        pub fn max_burst(&self) -> io::Result<u32> {
            Err(not_available())
        }

        pub fn stream_counts(&self) -> (u16, u16) {
            (0, 0)
        }
    }

    pub struct SctpRead;

    impl SctpRead {
        pub fn poll_record(&mut self, _cx: &mut Context<'_>) -> Poll<io::Result<Option<Vec<u8>>>> {
            Poll::Ready(Err(not_available()))
        }
    }

    pub struct SctpWrite;

    impl SctpWrite {
        pub fn poll_record(
            &mut self,
            _cx: &mut Context<'_>,
            _bytes: &[u8],
        ) -> Poll<io::Result<()>> {
            Poll::Ready(Err(not_available()))
        }

        pub fn send_with_flags(
            &self,
            _bytes: &[u8],
            _flags: SctpSendFlags,
            _peer: Option<SocketAddr>,
        ) -> io::Result<()> {
            Err(not_available())
        }
    }
}

pub use platform::{SctpListener, SctpRead, SctpStream, SctpWrite};

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;

    use crate::sctp_profile::{SctpManyDelivery, SctpProfile, SctpSocketStyle};

    #[test]
    fn sctp_association_ids_one_and_two_stay_live() {
        assert!(!super::association_present(0));
        assert!(!super::association_present(-1));
        assert!(super::association_present(1));
        assert!(super::association_present(2));
        assert!(super::association_present(3));
    }

    #[test]
    fn unavailable_sctp_names_the_reason() {
        if let Some(reason) = super::sctp_unavailable() {
            assert_eq!(reason, "SCTP is not available");
        }
    }

    #[test]
    fn zero_checksum_over_dtls_without_the_option_fails_before_the_socket() {
        use crate::sctp_profile::{
            SctpLowerLayer, ZERO_CHECKSUM_OPTION_ABSENT, accept_zero_checksum_option,
        };
        let profile = SctpProfile {
            zero_checksum: true,
            lower_layer: SctpLowerLayer::Dtls,
            ..SctpProfile::default()
        };
        let address = SocketAddr::from(([127, 0, 0, 1], 9));
        if accept_zero_checksum_option().is_some() {
            return;
        }
        let error = match block_on(super::SctpStream::connect_with(&[address], &profile, None)) {
            Ok(_stream) => panic!("zero checksum opened a socket"),
            Err(error) => error,
        };
        assert_eq!(error.to_string(), ZERO_CHECKSUM_OPTION_ABSENT);
        assert_ne!(error.to_string(), "SCTP is not available");
        assert_ne!(error.to_string(), "SCTP one-to-many is not available");
    }

    #[test]
    fn dtls_without_zero_checksum_reaches_the_socket_gate() {
        use crate::sctp_profile::{
            SctpLowerLayer, ZERO_CHECKSUM_NEEDS_LOWER_LAYER, ZERO_CHECKSUM_OPTION_ABSENT,
        };
        let profile = SctpProfile {
            zero_checksum: false,
            lower_layer: SctpLowerLayer::Dtls,
            ..SctpProfile::default()
        };
        let address = SocketAddr::from(([127, 0, 0, 1], 9));
        if super::sctp_unavailable().is_none() {
            return;
        }
        let error = match block_on(super::SctpStream::connect_with(&[address], &profile, None)) {
            Ok(_stream) => panic!("DTLS without zero checksum opened a socket"),
            Err(error) => error,
        };
        assert_eq!(error.to_string(), "SCTP is not available");
        assert_ne!(error.to_string(), ZERO_CHECKSUM_NEEDS_LOWER_LAYER);
        assert_ne!(error.to_string(), ZERO_CHECKSUM_OPTION_ABSENT);
    }

    fn block_on<T>(future: impl std::future::Future<Output = T>) -> T {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("runtime")
            .block_on(future)
    }

    #[test]
    fn sctp_one_to_many_without_seqpacket_names_the_reason() {
        // The success path binds a real `SOCK_SEQPACKET` socket. `AsyncFd`
        // reads the current reactor, so the bind runs inside one.
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_io()
            .build()
            .expect("runtime");
        let _entered = runtime.enter();
        let address = SocketAddr::from(([127, 0, 0, 1], 0));
        for delivery in [SctpManyDelivery::PeelOff, SctpManyDelivery::Shared] {
            let profile = SctpProfile {
                style: SctpSocketStyle::OneToMany,
                delivery,
                ..SctpProfile::default()
            };
            match super::SctpListener::bind_with(&[address], &profile, None) {
                Ok(listener) => drop(listener),
                Err(error) => {
                    assert_eq!(error.to_string(), "SCTP one-to-many is not available");
                    assert_ne!(error.to_string(), "SCTP is not available");
                }
            }
        }
        if let Some(reason) = super::sctp_unavailable() {
            assert_eq!(reason, "SCTP is not available");
        }
    }

    #[test]
    fn explicit_eor_uses_the_libc_constant() {
        let listener = strip_cfg_test(include_str!("sctp.rs"));
        let profile = strip_cfg_test(include_str!("sctp_profile.rs"));
        let option = format!("{}{}", "SCTP_EXPLICIT", "_EOR");
        let libc_option = format!("libc::{option}");
        let flags = format!("{} | {}", "libc::MSG_EOR", "libc::MSG_NOSIGNAL");

        for name in ["send_plain", "sendmsg_parts"] {
            let body = sole_body(&listener, name);
            assert!(body.contains(&flags), "{name}");
        }

        let arms = items_named(&profile, "enable_explicit_eor");
        assert_eq!(arms.len(), 2);
        let freebsd = arms
            .iter()
            .find(|item| {
                item.prelude.contains("target_os = \"freebsd\"") && !item.prelude.contains("not(")
            })
            .expect("freebsd arm");
        assert!(freebsd.body.contains(&libc_option));
        assert!(freebsd.body.contains(", 1)"));
        for literal in ["130", "27", "0x1b", "0x00000001b"] {
            assert!(!freebsd.body.contains(literal), "{literal}");
        }
        let other = arms
            .iter()
            .find(|item| item.prelude.contains("not(target_os = \"freebsd\")"))
            .expect("other arm");
        assert!(!other.body.contains("setsockopt"));
        assert!(!other.body.contains(&option));

        let binds = items_named(&listener, "bind_with");
        assert_eq!(binds.len(), 2);
        let listening = binds
            .iter()
            .find(|item| item.body.contains("socket.listen"))
            .expect("listening bind");
        let call = listening
            .body
            .find("enable_explicit_eor")
            .expect("bind calls the option");
        let listen = listening.body.find("socket.listen").expect("listen");
        assert!(call < listen);
        let closed = binds
            .iter()
            .find(|item| !item.body.contains("socket.listen"))
            .expect("non-unix bind");
        assert!(!closed.body.contains("enable_explicit_eor"));

        let accepts = items_named(&listener, "accept");
        assert_eq!(accepts.len(), 2);
        let accepted = accepts
            .iter()
            .find(|item| item.body.contains("tune_accepted_association"))
            .expect("accepted fd");
        assert!(accepted.body.contains("enable_explicit_eor"));
        let closed_accept = accepts
            .iter()
            .find(|item| !item.body.contains("tune_accepted_association"))
            .expect("non-unix accept");
        assert!(!closed_accept.body.contains("enable_explicit_eor"));

        let apply = sole_body(&profile, "apply_options");
        assert!(!apply.contains(&option));
        let connects = items_named(&listener, "connect_with");
        assert_eq!(connects.len(), 2);
        let connecting = connects
            .iter()
            .find(|item| item.body.contains("socket.connect"))
            .expect("unix connect");
        let call = connecting
            .body
            .find("enable_explicit_eor")
            .expect("connect calls the option");
        let connect = connecting.body.find("socket.connect").expect("connect");
        assert!(call < connect);
        let closed_connect = connects
            .iter()
            .find(|item| !item.body.contains("socket.connect"))
            .expect("non-unix connect");
        assert!(!closed_connect.body.contains("enable_explicit_eor"));
        for item in &connects {
            assert!(!item.body.contains(&option));
        }
        for name in ["peel_owned", "peel_owned_socket"] {
            let body = sole_body(&listener, name);
            let ready = body.find("set_nonblocking").expect(name);
            let call = body.find("enable_explicit_eor").expect(name);
            let tune = body.find("tune_accepted_association").expect(name);
            assert!(ready < call && call < tune, "{name}");
            assert!(!body.contains(&option), "{name}");
        }
        let tuned = items_named(&profile, "tune_accepted_association");
        assert_eq!(tuned.len(), 2);
        for item in &tuned {
            assert!(!item.body.contains(&option));
        }

        let typed = format!("const {option}: i32 =");
        let hex = format!("{option} = 0x");
        for source in [&listener, &profile] {
            assert!(!source.contains(&typed));
            assert!(!source.contains(&hex));
        }
    }

    struct Item<'a> {
        prelude: &'a str,
        body: &'a str,
    }

    fn sole_body<'a>(source: &'a str, name: &str) -> &'a str {
        let items = items_named(source, name);
        assert_eq!(items.len(), 1, "{name}");
        items[0].body
    }

    fn items_named<'a>(source: &'a str, fn_name: &str) -> Vec<Item<'a>> {
        let needle = format!("fn {fn_name}");
        let mut search_from = 0;
        let mut items = Vec::new();
        while let Some(rel) = source[search_from..].find(&needle) {
            let index = search_from + rel;
            let after_name = index + needle.len();
            let boundary = source[after_name..].chars().next();
            if boundary.is_some_and(|ch| ch.is_ascii_alphanumeric() || ch == '_') {
                search_from = after_name;
                continue;
            }
            let Some(open) = source[after_name..].find('{') else {
                break;
            };
            let open_abs = after_name + open;
            let Some(close_rel) = matching_close(&source[open_abs..]) else {
                break;
            };
            let close_abs = open_abs + close_rel;
            let prelude_start = source[..index].rfind("#[").unwrap_or(index);
            items.push(Item {
                prelude: &source[prelude_start..index],
                body: &source[open_abs + 1..close_abs],
            });
            search_from = close_abs + 1;
        }
        items
    }

    fn matching_close(text: &str) -> Option<usize> {
        let mut depth = 0_i32;
        for (index, ch) in text.char_indices() {
            match ch {
                '{' => depth += 1,
                '}' => {
                    depth -= 1;
                    if depth == 0 {
                        return Some(index);
                    }
                }
                _ => {}
            }
        }
        None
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
        let mut depth = 0_i32;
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
