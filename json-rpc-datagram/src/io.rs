//! UDP sockets.
//!
//! UDP, RTP, and RUDP share one Tokio UDP socket.

use std::{
    io,
    net::{Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::Arc,
};

use json_rpc_transport::TransportError;
use tokio::net::UdpSocket;

const DATAGRAM_BUFFER: usize = 65_535;

pub(crate) enum Socket {
    Udp(UdpMode),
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
        }
    }

    pub(crate) async fn recv(&self) -> io::Result<(Vec<u8>, SocketAddr)> {
        match self {
            Self::Udp(UdpMode::Connected { socket, peer }) => recv_connected(socket, *peer).await,
            Self::Udp(UdpMode::Bound(socket)) => recv_bound(socket).await,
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

pub(crate) fn io_error(error: io::Error) -> TransportError {
    TransportError::new(error.to_string())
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
