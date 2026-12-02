//! UDP sockets, plus UDP-Lite and DCCP.
//!
//! UDP, RTP, and RUDP share one Tokio UDP socket. On Linux and Android,
//! UDP-Lite and DCCP use the kernel protocol numbers. A kernel that refuses
//! that socket returns [`UDP_LITE_UNAVAILABLE`] or [`DCCP_UNAVAILABLE`].
//! Android `EACCES` on a DCCP socket is that same DCCP refusal. UDP and
//! UDP-Lite keep the raw error. Elsewhere those four names return the same
//! two refusals and do not open a socket.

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
        }
    }

    pub(crate) async fn recv(&self) -> io::Result<(Vec<u8>, SocketAddr)> {
        match self {
            Self::Udp(UdpMode::Connected { socket, peer }) => recv_connected(socket, *peer).await,
            Self::Udp(UdpMode::Bound(socket)) => recv_bound(socket).await,
            #[cfg(any(target_os = "linux", target_os = "android"))]
            Self::Polled(polled) => polled.recv().await,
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

/// UDP-Lite and DCCP where the kernel socket is absent.
///
/// macOS and Windows return the refusal before any socket is opened.
#[cfg(not(any(target_os = "linux", target_os = "android")))]
mod portable {
    use std::net::SocketAddr;

    use json_rpc_transport::TransportError;

    use crate::codec::UdpLiteConfig;

    pub(super) async fn open_udplite(
        _addr: SocketAddr,
        _config: &UdpLiteConfig,
        _connect: bool,
    ) -> Result<super::Socket, TransportError> {
        Err(TransportError::new(super::UDP_LITE_UNAVAILABLE))
    }

    pub(super) async fn open_dccp_client(
        _peer: SocketAddr,
    ) -> Result<super::Socket, TransportError> {
        Err(TransportError::new(super::DCCP_UNAVAILABLE))
    }

    pub(super) async fn open_dccp_listener(
        _addr: SocketAddr,
    ) -> Result<super::Socket, TransportError> {
        Err(TransportError::new(super::DCCP_UNAVAILABLE))
    }

    #[cfg(test)]
    mod tests {
        use std::{sync::Arc, time::Duration};

        use json_rpc_transport::{
            Egress, JsonRpcProtocol, ProtocolFuture, SessionFuture, SessionProtocol,
            TransportContext, TransportError,
        };
        use tokio::net::UdpSocket;

        use super::{open_dccp_client, open_dccp_listener, open_udplite};
        use crate::codec::UdpLiteConfig;
        use crate::{
            DCCP_UNAVAILABLE, DccpClientTransport, UDP_LITE_UNAVAILABLE, UdpLiteClientTransport,
            WsDccpClientTransport, WsUdpLiteClientTransport, serve_dccp, serve_udplite,
            serve_ws_dccp, serve_ws_udplite,
        };

        struct Idle;

        impl SessionProtocol for Idle {
            fn on_message<'a>(
                &'a self,
                _input: &'a [u8],
                _egress: &'a Egress,
                _context: &'a TransportContext,
            ) -> SessionFuture<'a> {
                Box::pin(async { Ok(None) })
            }
        }

        impl JsonRpcProtocol for Idle {
            fn handle_message<'a>(&'a self, _input: &'a [u8]) -> ProtocolFuture<'a> {
                Box::pin(async { None })
            }
        }

        fn refused<T>(result: Result<T, TransportError>) -> String {
            match result {
                Ok(_) => panic!("a socket opened"),
                Err(error) => error.to_string(),
            }
        }

        #[tokio::test]
        async fn names_refuse_before_a_datagram() {
            let capture = UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let peer = capture.local_addr().unwrap();
            let config = UdpLiteConfig::default();

            assert_eq!(
                refused(open_udplite(peer, &config, true).await),
                UDP_LITE_UNAVAILABLE
            );
            assert_eq!(refused(open_dccp_client(peer).await), DCCP_UNAVAILABLE);
            assert_eq!(refused(open_dccp_listener(peer).await), DCCP_UNAVAILABLE);

            assert_eq!(
                refused(UdpLiteClientTransport::connect(peer).await),
                UDP_LITE_UNAVAILABLE
            );
            assert_eq!(
                refused(WsUdpLiteClientTransport::connect(peer).await),
                UDP_LITE_UNAVAILABLE
            );
            assert_eq!(
                refused(DccpClientTransport::connect(peer).await),
                DCCP_UNAVAILABLE
            );
            assert_eq!(
                refused(WsDccpClientTransport::connect(peer).await),
                DCCP_UNAVAILABLE
            );

            let protocol = Arc::new(Idle);
            assert_eq!(
                refused(serve_udplite(peer, Arc::clone(&protocol)).await),
                UDP_LITE_UNAVAILABLE
            );
            assert_eq!(
                refused(serve_ws_udplite(peer, Arc::clone(&protocol)).await),
                UDP_LITE_UNAVAILABLE
            );
            assert_eq!(
                refused(serve_dccp(peer, Arc::clone(&protocol)).await),
                DCCP_UNAVAILABLE
            );
            assert_eq!(
                refused(serve_ws_dccp(peer, protocol).await),
                DCCP_UNAVAILABLE
            );

            let mut buf = [0_u8; 64];
            let received =
                tokio::time::timeout(Duration::from_millis(50), capture.recv_from(&mut buf)).await;
            assert!(received.is_err());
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
