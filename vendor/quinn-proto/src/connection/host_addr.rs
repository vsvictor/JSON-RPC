//! A second unicast address of this host for path 1.
//!
//! Loopback and link-local stay out of the choice when another address is
//! present. The function does not invent an address that this host does not
//! hold, and it does not bind a socket. A caller-supplied address never reaches
//! this module.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};

pub(super) struct HostAddr {
    pub(super) ip: IpAddr,
    pub(super) up: bool,
    pub(super) loopback: bool,
}

/// The first up global unicast other than `path0`. `None` when this host has no
/// second address. That result closes the search; path 1 stays shut.
pub(super) fn second_global(path0: Option<IpAddr>) -> Option<SocketAddr> {
    second_from(path0, &list_host())
}

/// Another up IPv4 address of this host. Never `path0`.
#[cfg(test)]
pub(super) fn second_up_v4(path0: IpAddr) -> Option<std::net::Ipv4Addr> {
    let addrs = list_host();
    let pick = |loopback: bool| {
        addrs.iter().find_map(|addr| {
            let IpAddr::V4(ip) = addr.ip else {
                return None;
            };
            if !addr.up || !usable(addr.ip) || IpAddr::V4(ip) == path0 || addr.loopback != loopback
            {
                return None;
            }
            Some(ip)
        })
    };
    pick(false).or_else(|| pick(true))
}

pub(super) fn second_from(path0: Option<IpAddr>, addrs: &[HostAddr]) -> Option<SocketAddr> {
    let mut fallback = None;
    for addr in addrs {
        if !addr.up || !usable(addr.ip) || path0 == Some(addr.ip) {
            continue;
        }
        if addr.loopback || link_local(addr.ip) {
            if fallback.is_none() {
                fallback = Some(addr.ip);
            }
            continue;
        }
        return Some(SocketAddr::new(addr.ip, 0));
    }
    // Loopback and link-local enter only when no other global address exists.
    fallback.map(|ip| SocketAddr::new(ip, 0))
}

fn usable(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => {
            !ip.is_unspecified() && !ip.is_multicast() && !ip.is_broadcast()
        }
        IpAddr::V6(ip) => !ip.is_unspecified() && !ip.is_multicast(),
    }
}

fn link_local(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => ip.is_link_local(),
        IpAddr::V6(ip) => (ip.segments()[0] & 0xffc0) == 0xfe80,
    }
}

#[cfg(unix)]
fn list_host() -> Vec<HostAddr> {
    unsafe {
        let mut head: *mut IfAddrs = std::ptr::null_mut();
        if getifaddrs(&mut head) != 0 || head.is_null() {
            return Vec::new();
        }
        let mut out = Vec::new();
        let mut cur = head;
        while !cur.is_null() {
            let flags = (*cur).ifa_flags;
            if let Some(ip) = read_ip((*cur).ifa_addr) {
                out.push(HostAddr {
                    ip,
                    up: flags & IFF_UP != 0,
                    loopback: flags & IFF_LOOPBACK != 0,
                });
            }
            cur = (*cur).ifa_next;
        }
        freeifaddrs(head);
        out
    }
}

#[cfg(not(unix))]
fn list_host() -> Vec<HostAddr> {
    Vec::new()
}

const IFF_UP: u32 = 0x1;
const IFF_LOOPBACK: u32 = 0x8;

#[cfg(unix)]
#[repr(C)]
struct IfAddrs {
    ifa_next: *mut IfAddrs,
    _ifa_name: *mut i8,
    ifa_flags: u32,
    ifa_addr: *mut u8,
}

#[cfg(unix)]
unsafe extern "C" {
    fn getifaddrs(ifap: *mut *mut IfAddrs) -> i32;
    fn freeifaddrs(ifa: *mut IfAddrs);
}

#[cfg(unix)]
fn read_ip(sa: *const u8) -> Option<IpAddr> {
    if sa.is_null() {
        return None;
    }
    let family = family_of(sa);
    if family == 2 {
        let mut octets = [0u8; 4];
        unsafe {
            std::ptr::copy_nonoverlapping(sa.add(4), octets.as_mut_ptr(), 4);
        }
        return Some(IpAddr::V4(Ipv4Addr::from(octets)));
    }
    // Linux AF_INET6 is 10. Darwin and the BSDs use 30.
    if family == 10 || family == 30 {
        let mut octets = [0u8; 16];
        unsafe {
            std::ptr::copy_nonoverlapping(sa.add(8), octets.as_mut_ptr(), 16);
        }
        return Some(IpAddr::V6(Ipv6Addr::from(octets)));
    }
    None
}

#[cfg(all(unix, any(target_os = "linux", target_os = "android")))]
fn family_of(sa: *const u8) -> u16 {
    unsafe { (sa as *const u16).read_unaligned() }
}

#[cfg(all(unix, not(any(target_os = "linux", target_os = "android"))))]
fn family_of(sa: *const u8) -> u16 {
    unsafe { *sa.add(1) as u16 }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn addr(ip: IpAddr, up: bool, loopback: bool) -> HostAddr {
        HostAddr { ip, up, loopback }
    }

    #[test]
    fn a_global_address_wins_over_loopback_and_link_local() {
        let path0 = IpAddr::V4(Ipv4Addr::new(203, 0, 113, 1));
        let addrs = [
            addr(IpAddr::V4(Ipv4Addr::LOCALHOST), true, true),
            addr(IpAddr::V4(Ipv4Addr::new(169, 254, 1, 1)), true, false),
            addr(IpAddr::V6(Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 1)), true, false),
            addr(path0, true, false),
            addr(IpAddr::V4(Ipv4Addr::new(198, 51, 100, 8)), true, false),
        ];
        assert_eq!(
            second_from(Some(path0), &addrs),
            Some(SocketAddr::from((Ipv4Addr::new(198, 51, 100, 8), 0)))
        );
    }

    #[test]
    fn loopback_is_used_only_when_nothing_else_is_up() {
        let path0 = IpAddr::V4(Ipv4Addr::LOCALHOST);
        let only_path0 = [addr(path0, true, true)];
        assert_eq!(second_from(Some(path0), &only_path0), None);
        let second = [
            addr(path0, true, true),
            addr(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2)), true, true),
        ];
        assert_eq!(
            second_from(Some(path0), &second),
            Some(SocketAddr::from((Ipv4Addr::new(127, 0, 0, 2), 0)))
        );
        let down = [addr(IpAddr::V4(Ipv4Addr::new(198, 51, 100, 9)), false, false)];
        assert_eq!(second_from(None, &down), None);
    }

    #[test]
    fn the_path_0_address_is_not_reused_when_it_is_the_only_global() {
        let path0 = IpAddr::V4(Ipv4Addr::new(198, 51, 100, 8));
        let addrs = [
            addr(IpAddr::V4(Ipv4Addr::LOCALHOST), true, true),
            addr(path0, true, false),
        ];
        assert_eq!(
            second_from(None, &addrs),
            Some(SocketAddr::from((Ipv4Addr::new(198, 51, 100, 8), 0)))
        );
        assert_eq!(
            second_from(Some(path0), &addrs),
            Some(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
        );
        assert_eq!(second_from(Some(path0), &[addr(path0, true, false)]), None);
    }
}
