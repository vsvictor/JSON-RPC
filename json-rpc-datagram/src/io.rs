//! UDP sockets, plus UDP-Lite and DCCP.
//!
//! UDP, RTP, and RUDP share one Tokio UDP socket. On Linux and Android,
//! UDP-Lite and DCCP use the kernel protocol numbers. A kernel that refuses
//! that socket returns [`UDP_LITE_UNAVAILABLE`] or [`DCCP_UNAVAILABLE`].
//! Android `EACCES` on a DCCP socket is that same DCCP refusal. UDP and
//! UDP-Lite keep the raw error. Elsewhere, UDP-Lite rides in a UDP datagram
//! under an RFC 3828 header that this module strips before the pump, and
//! DCCP is a connected UDP socket with no extra header.

use std::{
    io,
    net::{Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::Arc,
};

use json_rpc_transport::TransportError;
use tokio::net::UdpSocket;

use crate::codec::UdpLiteConfig;

/// Skip reason when the kernel refuses a UDP-Lite socket.
pub const UDP_LITE_UNAVAILABLE: &str = "UDP-Lite is not available";

/// Skip reason when the kernel refuses a DCCP socket.
pub const DCCP_UNAVAILABLE: &str = "DCCP is not available";

const DATAGRAM_BUFFER: usize = 65_535;

pub(crate) enum Socket {
    Udp(UdpMode),
    #[cfg(any(target_os = "linux", target_os = "android"))]
    Polled(Polled),
    /// UDP-Lite over a UDP socket. The pump never sees the RFC 3828 header.
    #[cfg(not(any(target_os = "linux", target_os = "android")))]
    Lite(portable::Lite),
}

pub(crate) enum UdpMode {
    Connected {
        socket: Arc<UdpSocket>,
        peer: SocketAddr,
    },
    Bound(Arc<UdpSocket>),
}

impl Socket {
    pub(crate) fn local_addr(&self) -> io::Result<SocketAddr> {
        match self {
            Self::Udp(UdpMode::Connected { socket, .. }) => socket.local_addr(),
            Self::Udp(UdpMode::Bound(socket)) => socket.local_addr(),
            #[cfg(any(target_os = "linux", target_os = "android"))]
            Self::Polled(polled) => polled.local_addr(),
            #[cfg(not(any(target_os = "linux", target_os = "android")))]
            Self::Lite(lite) => lite.local_addr(),
        }
    }

    pub(crate) async fn recv(&self) -> io::Result<(Vec<u8>, SocketAddr)> {
        match self {
            Self::Udp(UdpMode::Connected { socket, peer }) => recv_connected(socket, *peer).await,
            Self::Udp(UdpMode::Bound(socket)) => recv_bound(socket).await,
            #[cfg(any(target_os = "linux", target_os = "android"))]
            Self::Polled(polled) => polled.recv().await,
            #[cfg(not(any(target_os = "linux", target_os = "android")))]
            Self::Lite(lite) => lite.recv().await,
        }
    }

    pub(crate) async fn send(&self, peer: SocketAddr, bytes: &[u8]) -> io::Result<()> {
        match self {
            Self::Udp(UdpMode::Connected { socket, .. }) => {
                let sent = socket.send(bytes).await?;
                full_write(sent, bytes.len())
            }
            Self::Udp(UdpMode::Bound(socket)) => {
                let sent = socket.send_to(bytes, peer).await?;
                full_write(sent, bytes.len())
            }
            #[cfg(any(target_os = "linux", target_os = "android"))]
            Self::Polled(polled) => polled.send(peer, bytes).await,
            #[cfg(not(any(target_os = "linux", target_os = "android")))]
            Self::Lite(lite) => lite.send(peer, bytes).await,
        }
    }
}

pub(crate) async fn udp_bound(addr: SocketAddr) -> Result<Socket, TransportError> {
    let socket = UdpSocket::bind(addr).await.map_err(io_error)?;
    Ok(Socket::Udp(UdpMode::Bound(Arc::new(socket))))
}

pub(crate) async fn udp_connected(peer: SocketAddr) -> Result<Socket, TransportError> {
    let socket = UdpSocket::bind(unspecified(peer)).await.map_err(io_error)?;
    socket.connect(peer).await.map_err(io_error)?;
    Ok(Socket::Udp(UdpMode::Connected {
        socket: Arc::new(socket),
        peer,
    }))
}

pub(crate) async fn open_udplite(
    addr: SocketAddr,
    config: &UdpLiteConfig,
    connect: bool,
) -> Result<Socket, TransportError> {
    // Coverage 1..=7 never reaches a socket. The sentence is the one
    // `UdpLiteConfig::validate` already uses.
    config.validate()?;
    #[cfg(any(target_os = "linux", target_os = "android"))]
    {
        open_udplite_linux(addr, config, connect).await
    }
    #[cfg(not(any(target_os = "linux", target_os = "android")))]
    {
        portable::open_udplite(addr, config, connect).await
    }
}

pub(crate) async fn open_dccp_client(peer: SocketAddr) -> Result<Socket, TransportError> {
    #[cfg(any(target_os = "linux", target_os = "android"))]
    {
        open_dccp_client_linux(peer).await
    }
    #[cfg(not(any(target_os = "linux", target_os = "android")))]
    {
        portable::open_dccp_client(peer).await
    }
}

#[cfg(not(any(target_os = "linux", target_os = "android")))]
pub(crate) async fn open_dccp_listener(addr: SocketAddr) -> Result<Socket, TransportError> {
    portable::open_dccp_listener(addr).await
}

pub(crate) fn io_error(error: io::Error) -> TransportError {
    TransportError::new(error.to_string())
}

/// Failure of `socket`, `bind`, or `connect` on a DCCP socket.
///
/// Os error 13 (`EACCES`) is the Android refusal. That code stays out of
/// `protocol_missing`, because UDP-Lite uses the same check and must keep
/// [`io_error`]. Linux and Android call this from the kernel open. The macOS
/// test calls the same function.
#[cfg(any(test, target_os = "linux", target_os = "android"))]
pub(crate) fn dccp_open_error(error: io::Error) -> TransportError {
    if error.raw_os_error() == Some(libc::EACCES) {
        return TransportError::new(DCCP_UNAVAILABLE);
    }
    #[cfg(any(target_os = "linux", target_os = "android"))]
    if linux::protocol_missing(&error) {
        return TransportError::new(DCCP_UNAVAILABLE);
    }
    io_error(error)
}

fn unspecified(peer: SocketAddr) -> SocketAddr {
    match peer {
        SocketAddr::V4(_) => SocketAddr::from((Ipv4Addr::UNSPECIFIED, 0)),
        SocketAddr::V6(_) => SocketAddr::from((Ipv6Addr::UNSPECIFIED, 0)),
    }
}

async fn recv_connected(socket: &UdpSocket, peer: SocketAddr) -> io::Result<(Vec<u8>, SocketAddr)> {
    let mut buf = vec![0_u8; DATAGRAM_BUFFER];
    let read = socket.recv(&mut buf).await?;
    buf.truncate(read);
    Ok((buf, peer))
}

async fn recv_bound(socket: &UdpSocket) -> io::Result<(Vec<u8>, SocketAddr)> {
    let mut buf = vec![0_u8; DATAGRAM_BUFFER];
    let (read, peer) = socket.recv_from(&mut buf).await?;
    buf.truncate(read);
    Ok((buf, peer))
}

fn full_write(sent: usize, expected: usize) -> io::Result<()> {
    if sent == expected {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::WriteZero,
            "partial datagram write",
        ))
    }
}

#[cfg(any(target_os = "linux", target_os = "android"))]
mod linux {
    use std::{
        io, mem,
        net::SocketAddr,
        os::fd::{AsRawFd, FromRawFd, IntoRawFd, OwnedFd},
    };

    use json_rpc_transport::TransportError;
    use socket2::{Domain, Protocol, SockAddr, SockRef, Socket, Type};
    use tokio::io::unix::AsyncFd;

    use super::{UDP_LITE_UNAVAILABLE, full_write, io_error};
    use crate::codec::UdpLiteConfig;

    const UDPLITE_SEND_CSCOV: libc::c_int = 10;
    const UDPLITE_RECV_CSCOV: libc::c_int = 11;
    const LISTEN_BACKLOG: i32 = 128;

    pub(super) struct Polled {
        fd: AsyncFd<OwnedFd>,
        mode: Mode,
    }

    #[derive(Clone, Copy)]
    enum Mode {
        Connected(SocketAddr),
        Bound,
    }

    impl Polled {
        pub(super) fn local_addr(&self) -> io::Result<SocketAddr> {
            socket_addr(SockRef::from(self.fd.get_ref()).local_addr()?)
        }

        pub(super) async fn recv(&self) -> io::Result<(Vec<u8>, SocketAddr)> {
            let mut buf = vec![0_u8; super::DATAGRAM_BUFFER];
            loop {
                let mut guard = self.fd.readable().await?;
                let polled = guard.try_io(|fd| match self.mode {
                    Mode::Connected(peer) => {
                        recv_connected(fd.get_ref(), &mut buf).map(|read| (read, peer))
                    }
                    Mode::Bound => recv_bound(fd.get_ref(), &mut buf),
                });
                match polled {
                    Ok(Ok((read, peer))) => {
                        if read == 0 && matches!(self.mode, Mode::Connected(_)) {
                            return Err(io::Error::new(
                                io::ErrorKind::UnexpectedEof,
                                "datagram connection closed",
                            ));
                        }
                        buf.truncate(read);
                        return Ok((buf, peer));
                    }
                    Ok(Err(error)) => return Err(error),
                    Err(_would_block) => continue,
                }
            }
        }

        pub(super) async fn send(&self, peer: SocketAddr, bytes: &[u8]) -> io::Result<()> {
            loop {
                let mut guard = self.fd.writable().await?;
                let polled = guard.try_io(|fd| match self.mode {
                    Mode::Connected(_) => send_connected(fd.get_ref(), bytes),
                    Mode::Bound => send_bound(fd.get_ref(), peer, bytes),
                });
                match polled {
                    Ok(result) => return result,
                    Err(_would_block) => continue,
                }
            }
        }
    }

    pub(crate) struct DccpListener {
        fd: AsyncFd<OwnedFd>,
        local_addr: SocketAddr,
    }

    impl DccpListener {
        pub(crate) fn local_addr(&self) -> SocketAddr {
            self.local_addr
        }

        pub(crate) async fn accept(&self) -> io::Result<super::Socket> {
            loop {
                let mut guard = self.fd.readable().await?;
                let accepted = guard.try_io(|fd| SockRef::from(fd.get_ref()).accept());
                match accepted {
                    Ok(Ok((socket, addr))) => {
                        let peer = socket_addr(addr)?;
                        socket.set_nonblocking(true)?;
                        let polled = into_polled(socket, Mode::Connected(peer))?;
                        return Ok(super::Socket::Polled(polled));
                    }
                    Ok(Err(error)) => return Err(error),
                    Err(_would_block) => continue,
                }
            }
        }
    }

    pub(super) async fn open_udplite_linux(
        addr: SocketAddr,
        config: &UdpLiteConfig,
        connect: bool,
    ) -> Result<super::Socket, TransportError> {
        let socket = match datagram_socket(addr, libc::IPPROTO_UDPLITE) {
            Ok(socket) => socket,
            Err(error) if protocol_missing(&error) => {
                return Err(TransportError::new(UDP_LITE_UNAVAILABLE));
            }
            Err(error) => return Err(io_error(error)),
        };
        if let Err(error) = apply_coverage(socket.as_raw_fd(), config) {
            if protocol_missing(&error) || option_missing(&error) {
                return Err(TransportError::new(UDP_LITE_UNAVAILABLE));
            }
            return Err(io_error(error));
        }
        let mode = if connect {
            connect_socket(&socket, addr).map_err(io_error)?;
            Mode::Connected(addr)
        } else {
            bind_socket(&socket, addr).map_err(io_error)?;
            Mode::Bound
        };
        into_polled(socket, mode)
            .map(super::Socket::Polled)
            .map_err(io_error)
    }

    pub(super) async fn open_dccp_client_linux(
        peer: SocketAddr,
    ) -> Result<super::Socket, TransportError> {
        let socket = stream_socket(peer, libc::SOCK_DCCP, libc::IPPROTO_DCCP)
            .map_err(super::dccp_open_error)?;
        connect_in_progress(&socket, peer).map_err(super::dccp_open_error)?;
        let polled = into_polled(socket, Mode::Connected(peer)).map_err(io_error)?;
        wait_connected(&polled)
            .await
            .map_err(super::dccp_open_error)?;
        Ok(super::Socket::Polled(polled))
    }

    pub(super) fn bind_dccp(addr: SocketAddr) -> Result<DccpListener, TransportError> {
        let socket = stream_socket(addr, libc::SOCK_DCCP, libc::IPPROTO_DCCP)
            .map_err(super::dccp_open_error)?;
        bind_socket(&socket, addr).map_err(super::dccp_open_error)?;
        socket.listen(LISTEN_BACKLOG).map_err(io_error)?;
        let local_addr = socket_addr(socket.local_addr().map_err(io_error)?).map_err(io_error)?;
        let polled = into_polled(socket, Mode::Bound).map_err(io_error)?;
        Ok(DccpListener {
            fd: polled.fd,
            local_addr,
        })
    }

    fn datagram_socket(addr: SocketAddr, protocol: libc::c_int) -> io::Result<Socket> {
        let socket = Socket::new(
            Domain::for_address(addr),
            Type::DGRAM,
            Some(Protocol::from(protocol)),
        )?;
        prepare(addr, &socket)?;
        Ok(socket)
    }

    fn stream_socket(
        addr: SocketAddr,
        kind: libc::c_int,
        protocol: libc::c_int,
    ) -> io::Result<Socket> {
        let socket = Socket::new(
            Domain::for_address(addr),
            Type::from(kind),
            Some(Protocol::from(protocol)),
        )?;
        prepare(addr, &socket)?;
        Ok(socket)
    }

    fn prepare(addr: SocketAddr, socket: &Socket) -> io::Result<()> {
        if addr.is_ipv6() {
            socket.set_only_v6(true)?;
        }
        socket.set_nonblocking(true)?;
        Ok(())
    }

    fn bind_socket(socket: &Socket, addr: SocketAddr) -> io::Result<()> {
        socket.set_reuse_address(true)?;
        socket.bind(&SockAddr::from(addr))?;
        Ok(())
    }

    fn connect_socket(socket: &Socket, addr: SocketAddr) -> io::Result<()> {
        match socket.connect(&SockAddr::from(addr)) {
            Ok(()) => Ok(()),
            Err(error) if in_progress(&error) => Ok(()),
            Err(error) => Err(error),
        }
    }

    fn connect_in_progress(socket: &Socket, addr: SocketAddr) -> io::Result<()> {
        connect_socket(socket, addr)
    }

    fn in_progress(error: &io::Error) -> bool {
        matches!(
            error.raw_os_error(),
            Some(code) if code == libc::EINPROGRESS || code == libc::EALREADY || code == libc::EWOULDBLOCK
        ) || error.kind() == io::ErrorKind::WouldBlock
    }

    async fn wait_connected(polled: &Polled) -> io::Result<()> {
        loop {
            let mut guard = polled.fd.writable().await?;
            let polled = guard.try_io(|fd| match SockRef::from(fd.get_ref()).take_error()? {
                Some(error) => Err(error),
                None => Ok(()),
            });
            match polled {
                Ok(result) => return result,
                Err(_would_block) => continue,
            }
        }
    }

    fn apply_coverage(fd: std::os::fd::RawFd, config: &UdpLiteConfig) -> io::Result<()> {
        set_coverage(fd, UDPLITE_SEND_CSCOV, config.send_checksum_coverage)?;
        set_coverage(fd, UDPLITE_RECV_CSCOV, config.recv_checksum_coverage)?;
        Ok(())
    }

    fn set_coverage(fd: std::os::fd::RawFd, name: libc::c_int, coverage: u16) -> io::Result<()> {
        let value = libc::c_int::from(coverage);
        // SAFETY: `fd` is the UDP-Lite socket opened just above and still owned
        // by `Socket`. `value` lives for the call. `setsockopt` copies the
        // integer and does not keep the pointer.
        let result = unsafe {
            libc::setsockopt(
                fd,
                libc::IPPROTO_UDPLITE,
                name,
                (&raw const value).cast(),
                mem::size_of::<libc::c_int>() as libc::socklen_t,
            )
        };
        if result == -1 {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        }
    }

    fn into_polled(socket: Socket, mode: Mode) -> io::Result<Polled> {
        let fd = socket.into_raw_fd();
        // SAFETY: `into_raw_fd` transfers ownership of this open socket.
        // `OwnedFd` closes it, and no other owner keeps the descriptor.
        let owned = unsafe { OwnedFd::from_raw_fd(fd) };
        // SAFETY: `owned` is the only owner. `AsyncFd` registers that
        // descriptor and does not close it before `OwnedFd` drops.
        let fd = unsafe { AsyncFd::register(owned)? };
        Ok(Polled { fd, mode })
    }

    fn recv_connected(fd: &OwnedFd, buf: &mut [u8]) -> io::Result<usize> {
        let read = recv_fd(fd, buf)?;
        Ok(read)
    }

    fn recv_bound(fd: &OwnedFd, buf: &mut [u8]) -> io::Result<(usize, SocketAddr)> {
        let socket = SockRef::from(fd);
        let mut raw = vec![std::mem::MaybeUninit::new(0_u8); buf.len()];
        let (read, addr) = socket.recv_from(&mut raw)?;
        copy_init(buf, &raw, read);
        Ok((read, socket_addr(addr)?))
    }

    fn recv_fd(fd: &OwnedFd, buf: &mut [u8]) -> io::Result<usize> {
        let socket = SockRef::from(fd);
        let mut raw = vec![std::mem::MaybeUninit::new(0_u8); buf.len()];
        let read = socket.recv(&mut raw)?;
        copy_init(buf, &raw, read);
        Ok(read)
    }

    fn copy_init(buf: &mut [u8], raw: &[std::mem::MaybeUninit<u8>], read: usize) {
        for (dst, src) in buf.iter_mut().zip(raw.iter().take(read)) {
            // SAFETY: every element was `MaybeUninit::new(0)` before `recv`.
            // The first `read` bytes were written by the socket call.
            *dst = unsafe { src.assume_init() };
        }
    }

    fn send_connected(fd: &OwnedFd, bytes: &[u8]) -> io::Result<()> {
        let sent = SockRef::from(fd).send(bytes)?;
        full_write(sent, bytes.len())
    }

    fn send_bound(fd: &OwnedFd, peer: SocketAddr, bytes: &[u8]) -> io::Result<()> {
        let sent = SockRef::from(fd).send_to(bytes, &SockAddr::from(peer))?;
        full_write(sent, bytes.len())
    }

    fn socket_addr(addr: SockAddr) -> io::Result<SocketAddr> {
        addr.as_socket().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::AddrNotAvailable,
                "datagram socket has no socket address",
            )
        })
    }

    pub(super) fn protocol_missing(error: &io::Error) -> bool {
        matches!(
            error.raw_os_error(),
            Some(
                libc::EPROTONOSUPPORT
                    | libc::ESOCKTNOSUPPORT
                    | libc::EPFNOSUPPORT
                    | libc::EAFNOSUPPORT
            )
        ) || error.kind() == io::ErrorKind::Unsupported
    }

    fn option_missing(error: &io::Error) -> bool {
        let code = error.raw_os_error();
        code == Some(libc::ENOPROTOOPT)
            || code == Some(libc::EOPNOTSUPP)
            || code == Some(libc::ENOTSUP)
    }
}

#[cfg(any(target_os = "linux", target_os = "android"))]
use linux::{Polled, bind_dccp, open_dccp_client_linux, open_udplite_linux};

#[cfg(any(target_os = "linux", target_os = "android"))]
pub(crate) use linux::DccpListener as Listener;

#[cfg(any(target_os = "linux", target_os = "android"))]
pub(crate) fn bind_dccp_listener(addr: SocketAddr) -> Result<Listener, TransportError> {
    bind_dccp(addr)
}

/// UDP-Lite and DCCP where the kernel has neither socket.
///
/// Built for macOS and Windows. No `libc` and no `AsyncFd`: both carriers
/// use a Tokio UDP socket. UDP-Lite adds the RFC 3828 header on send and
/// removes it before `recv` returns, so the pump still reads `JRP2`. DCCP
/// connects two local peers and does not add a header.
#[cfg(not(any(target_os = "linux", target_os = "android")))]
mod portable {
    use std::{
        io,
        net::{IpAddr, SocketAddr},
        sync::Arc,
    };

    use json_rpc_transport::TransportError;
    use tokio::net::UdpSocket;

    use crate::codec::UdpLiteConfig;

    const IPPROTO_UDPLITE: u8 = 136;
    const UDP_LITE_HEADER: usize = 8;

    pub(crate) struct Lite {
        udp: super::UdpMode,
        send_coverage: u16,
        recv_coverage: u16,
    }

    impl Lite {
        pub(super) fn local_addr(&self) -> io::Result<SocketAddr> {
            match &self.udp {
                super::UdpMode::Connected { socket, .. } => socket.local_addr(),
                super::UdpMode::Bound(socket) => socket.local_addr(),
            }
        }

        pub(super) async fn recv(&self) -> io::Result<(Vec<u8>, SocketAddr)> {
            loop {
                let (packet, peer) = match &self.udp {
                    super::UdpMode::Connected { socket, peer } => {
                        super::recv_connected(socket, *peer).await?
                    }
                    super::UdpMode::Bound(socket) => super::recv_bound(socket).await?,
                };
                let local = concrete(self.local_addr()?, peer);
                // A damaged or illegal UDP-Lite datagram is discarded. The
                // next one is still delivered, in the order it arrived.
                if let Some(payload) = strip(peer, local, &packet, self.recv_coverage) {
                    return Ok((payload, peer));
                }
            }
        }

        pub(super) async fn send(&self, peer: SocketAddr, bytes: &[u8]) -> io::Result<()> {
            let dest = match &self.udp {
                super::UdpMode::Connected { peer, .. } => *peer,
                super::UdpMode::Bound(_) => peer,
            };
            let local = concrete(self.local_addr()?, dest);
            let packet = wrap(local, dest, bytes, self.send_coverage)?;
            match &self.udp {
                super::UdpMode::Connected { socket, .. } => {
                    let sent = socket.send(&packet).await?;
                    super::full_write(sent, packet.len())
                }
                super::UdpMode::Bound(socket) => {
                    let sent = socket.send_to(&packet, dest).await?;
                    super::full_write(sent, packet.len())
                }
            }
        }
    }

    pub(super) async fn open_udplite(
        addr: SocketAddr,
        config: &UdpLiteConfig,
        connect: bool,
    ) -> Result<super::Socket, TransportError> {
        let udp = if connect {
            let socket = bind_near(addr).await?;
            socket.connect(addr).await.map_err(super::io_error)?;
            super::UdpMode::Connected {
                socket: Arc::new(socket),
                peer: addr,
            }
        } else {
            let socket = UdpSocket::bind(addr).await.map_err(super::io_error)?;
            super::UdpMode::Bound(Arc::new(socket))
        };
        Ok(super::Socket::Lite(Lite {
            udp,
            send_coverage: config.send_checksum_coverage,
            recv_coverage: config.recv_checksum_coverage,
        }))
    }

    pub(super) async fn open_dccp_client(
        peer: SocketAddr,
    ) -> Result<super::Socket, TransportError> {
        super::udp_connected(peer).await
    }

    pub(super) async fn open_dccp_listener(
        addr: SocketAddr,
    ) -> Result<super::Socket, TransportError> {
        super::udp_bound(addr).await
    }

    async fn bind_near(peer: SocketAddr) -> Result<UdpSocket, TransportError> {
        match UdpSocket::bind(SocketAddr::new(peer.ip(), 0)).await {
            Ok(socket) => Ok(socket),
            Err(_) => UdpSocket::bind(super::unspecified(peer))
                .await
                .map_err(super::io_error),
        }
    }

    /// `0.0.0.0` and `::` are not the address the peer checksums against.
    /// On a local peer, the other end's address is the one the kernel uses.
    fn concrete(local: SocketAddr, other: SocketAddr) -> SocketAddr {
        if local.ip().is_unspecified() {
            SocketAddr::new(other.ip(), local.port())
        } else {
            local
        }
    }

    fn wrap(
        src: SocketAddr,
        dst: SocketAddr,
        payload: &[u8],
        send_coverage: u16,
    ) -> io::Result<Vec<u8>> {
        let len = udp_lite_len(payload.len())?;
        let field = coverage_field(send_coverage, len);
        let mut packet = Vec::with_capacity(usize::from(len));
        packet.extend(src.port().to_be_bytes());
        packet.extend(dst.port().to_be_bytes());
        packet.extend(field.to_be_bytes());
        packet.extend(0_u16.to_be_bytes());
        packet.extend(payload);
        let covered = if field == 0 {
            packet.len()
        } else {
            usize::from(field)
        };
        let sum = checksum(src, dst, &packet, covered)?;
        packet[6..8].copy_from_slice(&sum.to_be_bytes());
        Ok(packet)
    }

    fn strip(
        src: SocketAddr,
        dst: SocketAddr,
        packet: &[u8],
        recv_coverage: u16,
    ) -> Option<Vec<u8>> {
        if packet.len() < UDP_LITE_HEADER || u16::try_from(packet.len()).is_err() {
            return None;
        }
        let field = u16::from_be_bytes([packet[4], packet[5]]);
        let stored = u16::from_be_bytes([packet[6], packet[7]]);
        // RFC 3828: a transmitted checksum of zero is illegal.
        if stored == 0 {
            return None;
        }
        let covered = covered_octets(field, packet.len())?;
        if !admits(recv_coverage, covered, packet.len()) {
            return None;
        }
        let matches = checksum_matches(src, dst, packet, covered).ok()?;
        if !matches {
            return None;
        }
        Some(packet[UDP_LITE_HEADER..].to_vec())
    }

    fn coverage_field(send_coverage: u16, packet_len: u16) -> u16 {
        if send_coverage == 0 || send_coverage >= packet_len {
            0
        } else {
            send_coverage
        }
    }

    fn covered_octets(field: u16, packet_len: usize) -> Option<usize> {
        if field != 0 && field < 8 {
            return None;
        }
        let covered = if field == 0 {
            packet_len
        } else {
            usize::from(field)
        };
        if covered > packet_len {
            None
        } else {
            Some(covered)
        }
    }

    /// `0` requires full coverage. Any other minimum drops a smaller one.
    /// A coverage field of zero is the whole packet, so it meets every minimum.
    fn admits(min: u16, covered: usize, packet_len: usize) -> bool {
        if min == 0 {
            covered == packet_len
        } else {
            covered >= usize::from(min)
        }
    }

    fn udp_lite_len(payload_len: usize) -> io::Result<u16> {
        u16::try_from(UDP_LITE_HEADER + payload_len).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "UDP-Lite packet exceeds 65535 bytes",
            )
        })
    }

    fn checksum(
        src: SocketAddr,
        dst: SocketAddr,
        packet: &[u8],
        covered: usize,
    ) -> io::Result<u16> {
        if covered < UDP_LITE_HEADER || covered > packet.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "UDP-Lite coverage is outside the packet",
            ));
        }
        let len = u16::try_from(packet.len()).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "UDP-Lite packet exceeds 65535 bytes",
            )
        })?;
        let pseudo = pseudo_header(src.ip(), dst.ip(), len)?;
        let mut body = packet[..covered].to_vec();
        body[6] = 0;
        body[7] = 0;
        let folded = fold_sum(internet_sum(internet_sum(0, &pseudo), &body));
        let value = !folded;
        Ok(if value == 0 { 0xffff } else { value })
    }

    fn checksum_matches(
        src: SocketAddr,
        dst: SocketAddr,
        packet: &[u8],
        covered: usize,
    ) -> io::Result<bool> {
        if covered < UDP_LITE_HEADER || covered > packet.len() {
            return Ok(false);
        }
        let len = u16::try_from(packet.len()).map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "UDP-Lite packet exceeds 65535 bytes",
            )
        })?;
        let pseudo = pseudo_header(src.ip(), dst.ip(), len)?;
        let folded = fold_sum(internet_sum(internet_sum(0, &pseudo), &packet[..covered]));
        Ok(folded == 0xffff)
    }

    fn pseudo_header(src: IpAddr, dst: IpAddr, packet_len: u16) -> io::Result<Vec<u8>> {
        match (src, dst) {
            (IpAddr::V4(src), IpAddr::V4(dst)) => {
                let mut bytes = Vec::with_capacity(12);
                bytes.extend(src.octets());
                bytes.extend(dst.octets());
                bytes.push(0);
                bytes.push(IPPROTO_UDPLITE);
                bytes.extend(packet_len.to_be_bytes());
                Ok(bytes)
            }
            (IpAddr::V6(src), IpAddr::V6(dst)) => {
                let mut bytes = Vec::with_capacity(40);
                bytes.extend(src.octets());
                bytes.extend(dst.octets());
                bytes.extend(u32::from(packet_len).to_be_bytes());
                bytes.extend([0, 0, 0, IPPROTO_UDPLITE]);
                Ok(bytes)
            }
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "UDP-Lite peers differ in IP version",
            )),
        }
    }

    fn internet_sum(mut sum: u32, data: &[u8]) -> u32 {
        let (words, tail) = data.as_chunks::<2>();
        for word in words {
            sum += u32::from(u16::from_be_bytes(*word));
        }
        if let Some(&byte) = tail.first() {
            sum += u32::from(u16::from_be_bytes([byte, 0]));
        }
        sum
    }

    fn fold_sum(mut sum: u32) -> u16 {
        while sum > 0xffff {
            sum = (sum & 0xffff) + (sum >> 16);
        }
        // The loop leaves `sum` in `0..=0xffff`.
        u16::try_from(sum).unwrap_or(0xffff)
    }

    #[cfg(test)]
    mod tests {
        use std::time::Duration;

        use super::{open_dccp_client, open_udplite, strip, wrap};
        use crate::codec::UdpLiteConfig;

        const JRP2: &[u8] = &[
            b'J', b'R', b'P', b'2', 1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 2, b'{', b'}',
        ];

        #[test]
        fn rfc3828_checksum_covers_the_pseudo_header_and_the_whole_packet() {
            let src = addr("127.0.0.1:1");
            let dst = addr("127.0.0.1:2");
            let payload = [0x10, 0x20];
            let packet = wrap(src, dst, &payload, 0).unwrap();
            assert_eq!(packet.len(), 10);
            assert_eq!(&packet[0..6], &[0, 1, 0, 2, 0, 0]);
            assert_eq!(&packet[6..8], &0xf147_u16.to_be_bytes());
            assert_eq!(&packet[8..], &payload);
            assert_eq!(
                strip(src, dst, &packet, 0).as_deref(),
                Some(payload.as_slice())
            );
        }

        #[test]
        fn partial_coverage_ignores_bytes_past_the_checksum() {
            let src = addr("10.0.0.1:9");
            let dst = addr("10.0.0.2:8");
            let payload = [1, 2, 3];
            let mut packet = wrap(src, dst, &payload, 8).unwrap();
            assert_eq!(&packet[4..6], &8_u16.to_be_bytes());
            assert_eq!(&packet[6..8], &0xeb50_u16.to_be_bytes());
            packet[10] ^= 0xff;
            assert_eq!(
                strip(src, dst, &packet, 8).as_deref(),
                Some(&[1, 2, 0xfc][..])
            );
            assert!(strip(src, dst, &packet, 0).is_none());
            packet[10] ^= 0xff;
            packet[0] ^= 0x01;
            assert!(strip(src, dst, &packet, 8).is_none());
        }

        #[test]
        fn illegal_coverage_and_a_zero_checksum_are_discarded() {
            let src = addr("127.0.0.1:1");
            let dst = addr("127.0.0.1:2");
            let mut packet = wrap(src, dst, &[0x10, 0x20], 0).unwrap();
            packet[4..6].copy_from_slice(&7_u16.to_be_bytes());
            assert!(strip(src, dst, &packet, 8).is_none());
            packet[4..6].copy_from_slice(&0_u16.to_be_bytes());
            packet[6] = 0;
            packet[7] = 0;
            assert!(strip(src, dst, &packet, 0).is_none());
            let short = [0_u8; 7];
            assert!(strip(src, dst, &short, 8).is_none());
        }

        #[test]
        fn ipv6_full_coverage_roundtrips() {
            let src = addr("[::1]:1");
            let dst = addr("[::1]:2");
            let packet = wrap(src, dst, b"abc", 0).unwrap();
            assert_eq!(
                strip(src, dst, &packet, 0).as_deref(),
                Some(b"abc".as_slice())
            );
            assert!(wrap(addr("127.0.0.1:1"), dst, b"a", 0).is_err());
        }

        #[tokio::test]
        async fn udplite_header_is_removed_before_the_pump_bytes() {
            let server = open_udplite(addr("127.0.0.1:0"), &UdpLiteConfig::default(), false)
                .await
                .unwrap();
            let peer = server.local_addr().unwrap();
            let client = open_udplite(peer, &UdpLiteConfig::default(), true)
                .await
                .unwrap();
            let raw = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let from = raw.local_addr().unwrap();
            // Checksum zero is illegal. The following datagram is the one
            // the pump is allowed to see, and it is still `JRP2`.
            raw.send_to(&[0_u8; 8], peer).await.unwrap();
            let wrapped = wrap(from, peer, JRP2, 8).unwrap();
            raw.send_to(&wrapped, peer).await.unwrap();
            let (got, _) = tokio::time::timeout(Duration::from_secs(2), server.recv())
                .await
                .expect("udplite recv")
                .unwrap();
            assert_eq!(got, JRP2);
            client.send(peer, b"back-probe").await.unwrap();
            let (from_client, from) = tokio::time::timeout(Duration::from_secs(2), server.recv())
                .await
                .expect("udplite client")
                .unwrap();
            assert_eq!(from_client, b"back-probe");
            server.send(from, b"back").await.unwrap();
            let (back, _) = tokio::time::timeout(Duration::from_secs(2), client.recv())
                .await
                .expect("udplite reply")
                .unwrap();
            assert_eq!(back, b"back");

            let capture = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let capture_addr = capture.local_addr().unwrap();
            let sender = open_udplite(capture_addr, &UdpLiteConfig::default(), true)
                .await
                .unwrap();
            sender.send(capture_addr, JRP2).await.unwrap();
            let mut buf = vec![0_u8; 64];
            let (n, _) = capture.recv_from(&mut buf).await.unwrap();
            assert_ne!(&buf[..4], b"JRP2");
            assert_eq!(&buf[4..6], &8_u16.to_be_bytes());
            assert_eq!(&buf[8..n], JRP2);
        }

        #[tokio::test]
        async fn full_coverage_roundtrips_when_both_sides_ask_for_it() {
            let config = UdpLiteConfig {
                send_checksum_coverage: 0,
                recv_checksum_coverage: 0,
            };
            let server = open_udplite(addr("127.0.0.1:0"), &config, false)
                .await
                .unwrap();
            let peer = server.local_addr().unwrap();
            let client = open_udplite(peer, &config, true).await.unwrap();
            client.send(peer, b"whole").await.unwrap();
            let (got, _) = server.recv().await.unwrap();
            assert_eq!(got, b"whole");
        }

        #[tokio::test]
        async fn dccp_delivers_the_bare_document_in_receive_order() {
            let raw = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let peer = raw.local_addr().unwrap();
            let client = open_dccp_client(peer).await.unwrap();
            let first = br#"{"jsonrpc":"2.0","id":1}"#;
            let second = br#"{"jsonrpc":"3.0","id":2}"#;
            client.send(peer, first).await.unwrap();
            client.send(peer, second).await.unwrap();
            let mut buf = vec![0_u8; 128];
            let (n, from) = raw.recv_from(&mut buf).await.unwrap();
            assert_eq!(&buf[..n], first);
            let (n, _) = raw.recv_from(&mut buf).await.unwrap();
            assert_eq!(&buf[..n], second);
            raw.send_to(br#"{"result":["ok"]}"#, from).await.unwrap();
            let (back, _) = client.recv().await.unwrap();
            assert_eq!(back, br#"{"result":["ok"]}"#);
        }

        fn addr(text: &str) -> std::net::SocketAddr {
            text.parse().unwrap()
        }
    }
}

#[cfg(test)]
mod dccp_refusal_tests {
    use std::io;

    use super::{DCCP_UNAVAILABLE, dccp_open_error, io_error};

    #[test]
    fn eacces_on_dccp_open_is_unavailable_and_udp_keeps_the_io_text() {
        let dccp = dccp_open_error(io::Error::from_raw_os_error(13));
        assert_eq!(dccp.to_string(), DCCP_UNAVAILABLE);
        let udp = io_error(io::Error::from_raw_os_error(13));
        assert_ne!(udp.to_string(), DCCP_UNAVAILABLE);
        let other = dccp_open_error(io::Error::from_raw_os_error(1));
        assert_ne!(other.to_string(), DCCP_UNAVAILABLE);
    }
}
