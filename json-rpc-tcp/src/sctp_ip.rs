//! `IPPROTO_SCTP` for one userspace client association.
//!
//! The Linux kernel listener accepts protocol 132, not a UDP body. This
//! socket sends the same chunks as [`crate::sctp_udp`] and copies the
//! State Cookie from INIT-ACK into COOKIE-ECHO. It is not the catalog
//! path. A packet socket reads the reply before prerouting. The kernel
//! leaves that CRC at zero and sets `TP_STATUS_CSUMNOTREADY`; the pipe
//! writes CRC32c before the parser. An `nft` drop on that ephemeral port
//! keeps `sctp_rcv` from answering the reply with ABORT. The table is
//! removed when the pipe drops.

use std::{
    io,
    net::{Ipv4Addr, SocketAddr},
    os::fd::{AsRawFd, FromRawFd, OwnedFd},
    process::{Command, Stdio},
};

use tokio::{io::unix::AsyncFd, io::Interest, net::UdpSocket};

use crate::sctp_udp::{self, PacketPipe};

const NOT_OPEN: &str = "SCTP raw socket was not opened";
const NOT_HELD: &str = "SCTP kernel delivery was not held";

/// `linux/socket.h` and `linux/if_packet.h` on the laboratory kernel.
const SOL_PACKET: libc::c_int = 263;
const PACKET_AUXDATA: libc::c_int = 8;
const TP_STATUS_CSUMNOTREADY: u32 = 1 << 3;
const TP_STATUS_CSUM_VALID: u32 = 1 << 7;

pub struct KernelPipe {
    raw: AsyncFd<OwnedFd>,
    packet: AsyncFd<OwnedFd>,
    local_port: u16,
    peer_port: u16,
    _port: UdpSocket,
    _hold: NftDrop,
}

impl KernelPipe {
    /// Open the raw socket, the packet socket, and the port drop.
    ///
    /// # Errors
    ///
    /// [`io::Error`] when the address is not `127.0.0.1`, the raw socket is
    /// refused, or the port drop is not installed. The text is not
    /// `SCTP is not available`.
    pub async fn open(addr: SocketAddr) -> io::Result<Self> {
        let SocketAddr::V4(peer) = addr else {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "SCTP IPPROTO_SCTP crate path takes an IPv4 address",
            ));
        };
        if !peer.ip().is_loopback() || peer.port() == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "SCTP IPPROTO_SCTP crate path takes 127.0.0.1 and a port",
            ));
        }
        let port_socket = UdpSocket::bind(SocketAddr::from((Ipv4Addr::LOCALHOST, 0))).await?;
        let local_port = port_socket.local_addr()?.port();
        let raw = watch(open_raw(*peer.ip())?)?;
        let packet = watch(open_packet()?)?;
        let hold = install_drop(local_port)?;
        Ok(Self {
            raw,
            packet,
            local_port,
            peer_port: peer.port(),
            _port: port_socket,
            _hold: hold,
        })
    }

    pub fn local_port(&self) -> u16 {
        self.local_port
    }
}

impl PacketPipe for KernelPipe {
    async fn push(&self, bytes: &[u8], _dest: Option<SocketAddr>) -> io::Result<()> {
        let n = self
            .raw
            .async_io(Interest::WRITABLE, |fd| sys_send(fd.as_raw_fd(), bytes))
            .await?;
        if n != bytes.len() {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                "short SCTP datagram",
            ));
        }
        Ok(())
    }

    async fn pull(&self, buf: &mut [u8], _dest: Option<SocketAddr>) -> io::Result<Option<usize>> {
        let (n, offload) = self
            .packet
            .async_io(Interest::READABLE, |fd| sys_recv(fd.as_raw_fd(), buf))
            .await?;
        let Some((start, end)) = sctp_udp::ipv4_sctp_range(&buf[..n]) else {
            return Ok(None);
        };
        if buf[12..16] != [127, 0, 0, 1] || buf[16..20] != [127, 0, 0, 1] {
            return Ok(None);
        }
        if end - start < 12 {
            return Ok(None);
        }
        let src = u16::from_be_bytes([buf[start], buf[start + 1]]);
        let dst = u16::from_be_bytes([buf[start + 2], buf[start + 3]]);
        if dst != self.local_port || src != self.peer_port {
            return Ok(None);
        }
        buf.copy_within(start..end, 0);
        let len = end - start;
        if !sctp_udp::checksum_matches(&buf[..len]) {
            if !offload {
                return Ok(None);
            }
            sctp_udp::fill_checksum(&mut buf[..len]);
        }
        Ok(Some(len))
    }
}

struct NftDrop {
    table: String,
}

impl Drop for NftDrop {
    fn drop(&mut self) {
        let _ = Command::new(nft_path())
            .args(["delete", "table", "ip", &self.table])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
}

fn install_drop(port: u16) -> io::Result<NftDrop> {
    let table = format!("jrpcsctp{port}");
    let _ = Command::new(nft_path())
        .args(["delete", "table", "ip", &table])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
    nft_ok(&["add", "table", "ip", &table])?;
    let hold = NftDrop { table: table.clone() };
    let spec = "{ type filter hook prerouting priority -300; policy accept; }";
    if let Err(error) = nft_ok(&["add", "chain", "ip", &table, "pre", spec]) {
        drop(hold);
        return Err(error);
    }
    let port_text = port.to_string();
    if let Err(error) = nft_ok(&[
        "add", "rule", "ip", &table, "pre", "iifname", "lo", "meta", "l4proto", "sctp", "th",
        "dport", &port_text, "drop",
    ]) {
        drop(hold);
        return Err(error);
    }
    Ok(hold)
}

fn nft_ok(args: &[&str]) -> io::Result<()> {
    let output = Command::new(nft_path())
        .args(args)
        .stdin(Stdio::null())
        .output()
        .map_err(|error| io::Error::new(io::ErrorKind::NotFound, format!("{NOT_HELD}: {error}")))?;
    if output.status.success() {
        return Ok(());
    }
    let detail = String::from_utf8_lossy(&output.stderr);
    let detail = detail.trim();
    let detail = if detail.len() > 180 {
        &detail[..180]
    } else {
        detail
    };
    Err(io::Error::new(
        io::ErrorKind::PermissionDenied,
        format!("{NOT_HELD}: {detail}"),
    ))
}

fn nft_path() -> &'static str {
    if std::path::Path::new("/usr/sbin/nft").is_file() {
        "/usr/sbin/nft"
    } else if std::path::Path::new("/sbin/nft").is_file() {
        "/sbin/nft"
    } else {
        "nft"
    }
}

fn watch(fd: OwnedFd) -> io::Result<AsyncFd<OwnedFd>> {
    // SAFETY: `OwnedFd` owns this descriptor and keeps it open until `AsyncFd`
    // drops it. `as_raw_fd` returns that same descriptor.
    unsafe { AsyncFd::register(fd) }.map_err(io::Error::from)
}

fn open_raw(peer: Ipv4Addr) -> io::Result<OwnedFd> {
    let fd = unsafe {
        libc::socket(
            libc::AF_INET,
            libc::SOCK_RAW | libc::SOCK_CLOEXEC,
            libc::IPPROTO_SCTP,
        )
    };
    if fd < 0 {
        return Err(opened(io::Error::last_os_error()));
    }
    let owned = unsafe { OwnedFd::from_raw_fd(fd) };
    set_nonblock(owned.as_raw_fd())?;
    let local = sockaddr_v4(Ipv4Addr::LOCALHOST);
    let peer = sockaddr_v4(peer);
    let len = std::mem::size_of::<libc::sockaddr_in>() as libc::socklen_t;
    let bound = unsafe {
        libc::bind(
            owned.as_raw_fd(),
            (&local as *const libc::sockaddr_in).cast(),
            len,
        )
    };
    if bound < 0 {
        return Err(opened(io::Error::last_os_error()));
    }
    let connected = unsafe {
        libc::connect(
            owned.as_raw_fd(),
            (&peer as *const libc::sockaddr_in).cast(),
            len,
        )
    };
    if connected < 0 {
        return Err(opened(io::Error::last_os_error()));
    }
    Ok(owned)
}

fn open_packet() -> io::Result<OwnedFd> {
    let name = std::ffi::CString::new("lo").map_err(|error| {
        io::Error::new(io::ErrorKind::InvalidInput, error.to_string())
    })?;
    let index = unsafe { libc::if_nametoindex(name.as_ptr()) };
    if index == 0 {
        return Err(opened(io::Error::last_os_error()));
    }
    let protocol = libc::c_int::from((libc::ETH_P_IP as u16).to_be());
    let fd = unsafe {
        libc::socket(
            libc::AF_PACKET,
            libc::SOCK_DGRAM | libc::SOCK_CLOEXEC,
            protocol,
        )
    };
    if fd < 0 {
        return Err(opened(io::Error::last_os_error()));
    }
    let owned = unsafe { OwnedFd::from_raw_fd(fd) };
    set_nonblock(owned.as_raw_fd())?;
    let mut addr: libc::sockaddr_ll = unsafe { std::mem::zeroed() };
    addr.sll_family = libc::AF_PACKET as libc::sa_family_t;
    addr.sll_protocol = (libc::ETH_P_IP as u16).to_be();
    addr.sll_ifindex = index as i32;
    let bound = unsafe {
        libc::bind(
            owned.as_raw_fd(),
            (&addr as *const libc::sockaddr_ll).cast(),
            std::mem::size_of::<libc::sockaddr_ll>() as libc::socklen_t,
        )
    };
    if bound < 0 {
        return Err(opened(io::Error::last_os_error()));
    }
    let one: libc::c_int = 1;
    let aux = unsafe {
        libc::setsockopt(
            owned.as_raw_fd(),
            SOL_PACKET,
            PACKET_AUXDATA,
            (&one as *const libc::c_int).cast(),
            std::mem::size_of::<libc::c_int>() as libc::socklen_t,
        )
    };
    if aux < 0 {
        return Err(opened(io::Error::last_os_error()));
    }
    Ok(owned)
}

fn sockaddr_v4(ip: Ipv4Addr) -> libc::sockaddr_in {
    libc::sockaddr_in {
        sin_family: libc::AF_INET as libc::sa_family_t,
        sin_port: 0,
        sin_addr: libc::in_addr {
            s_addr: u32::from(ip).to_be(),
        },
        sin_zero: [0; 8],
    }
}

fn set_nonblock(fd: libc::c_int) -> io::Result<()> {
    let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
    if flags < 0 {
        return Err(opened(io::Error::last_os_error()));
    }
    let rc = unsafe { libc::fcntl(fd, libc::F_SETFL, flags | libc::O_NONBLOCK) };
    if rc < 0 {
        return Err(opened(io::Error::last_os_error()));
    }
    Ok(())
}

fn sys_send(fd: libc::c_int, bytes: &[u8]) -> io::Result<usize> {
    loop {
        let n = unsafe { libc::send(fd, bytes.as_ptr().cast(), bytes.len(), 0) };
        if n >= 0 {
            return Ok(n as usize);
        }
        let error = io::Error::last_os_error();
        if error.kind() == io::ErrorKind::Interrupted {
            continue;
        }
        return Err(error);
    }
}

fn sys_recv(fd: libc::c_int, buf: &mut [u8]) -> io::Result<(usize, bool)> {
    loop {
        let mut iov = libc::iovec {
            iov_base: buf.as_mut_ptr().cast(),
            iov_len: buf.len(),
        };
        let mut control = [0_u8; 128];
        let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
        msg.msg_iov = &mut iov;
        msg.msg_iovlen = 1;
        msg.msg_control = control.as_mut_ptr().cast();
        msg.msg_controllen = control.len();
        let n = unsafe { libc::recvmsg(fd, &mut msg, 0) };
        if n >= 0 {
            let offload = csum_offloaded(&control, msg.msg_controllen as usize);
            return Ok((n as usize, offload));
        }
        let error = io::Error::last_os_error();
        if error.kind() == io::ErrorKind::Interrupted {
            continue;
        }
        return Err(error);
    }
}

/// `true` when the kernel left the SCTP CRC unwritten.
fn csum_offloaded(control: &[u8], controllen: usize) -> bool {
    let mut off = 0_usize;
    let len = controllen.min(control.len());
    while off + 16 <= len {
        let cmsg_len = usize::try_from(u64::from_ne_bytes(
            control[off..off + 8].try_into().unwrap_or([0; 8]),
        ))
        .unwrap_or(0);
        if cmsg_len < 16 || off + cmsg_len > len {
            break;
        }
        let level = i32::from_ne_bytes(control[off + 8..off + 12].try_into().unwrap_or([0; 4]));
        let kind = i32::from_ne_bytes(control[off + 12..off + 16].try_into().unwrap_or([0; 4]));
        if level == SOL_PACKET && kind == PACKET_AUXDATA && cmsg_len >= 20 {
            let status =
                u32::from_ne_bytes(control[off + 16..off + 20].try_into().unwrap_or([0; 4]));
            return status & (TP_STATUS_CSUMNOTREADY | TP_STATUS_CSUM_VALID) != 0;
        }
        let step = cmsg_len.next_multiple_of(8);
        if step == 0 {
            break;
        }
        off += step;
    }
    false
}

fn opened(error: io::Error) -> io::Error {
    io::Error::new(error.kind(), format!("{NOT_OPEN}: {error}"))
}
