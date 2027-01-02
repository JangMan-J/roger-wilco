//! One-shot DNS-SD slot lookup (§1). A hint is only an endpoint: no phrase,
//! key, roster, or admission is obtained through discovery. A bare join sends
//! the same SRV question by local multicast and to online Tailscale neighbors.
use super::Node;
use crate::link::{Reject, unavailable};
use roger_wire::wire::now_unix_ms;
use simple_dns::{
    CLASS, Name, Packet, PacketFlag, QCLASS, Question, ResourceRecord, TYPE,
    rdata::{RData, SRV},
};
use socket2::{Domain, Socket, Type};
use std::{
    collections::HashMap,
    io,
    net::{Ipv4Addr, SocketAddr, SocketAddrV4},
    sync::Arc,
    time::Duration,
};
use tokio::{
    net::UdpSocket,
    process::Command,
    time::{Instant, timeout, timeout_at},
};

const MDNS: SocketAddrV4 = SocketAddrV4::new(Ipv4Addr::new(224, 0, 0, 251), 5353);
const SUFFIX: &str = "._roger._udp.local";
fn tail(ip: Ipv4Addr) -> bool {
    let [a, b, ..] = ip.octets();
    a == 100 && (64..128).contains(&b)
}
fn local(ip: Ipv4Addr) -> bool {
    ip.is_loopback() || ip.is_private() || ip.is_link_local() || tail(ip)
}
fn socket(bind: Ipv4Addr, port: u16) -> io::Result<UdpSocket> {
    let s = Socket::new(Domain::IPV4, Type::DGRAM, None)?;
    s.set_nonblocking(true)?;
    if port != 0 {
        s.set_reuse_address(true)?;
    }
    s.bind(&SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, port).into())?;
    if !tail(bind) {
        if port != 0 {
            s.join_multicast_v4(MDNS.ip(), &bind)?;
        }
        s.set_multicast_if_v4(&bind)?;
    }
    UdpSocket::from_std(s.into())
}

pub(super) fn listen(node: &Arc<Node>) -> io::Result<()> {
    let SocketAddr::V4(bind) = node.local_addr() else {
        return Ok(());
    };
    if !bind.ip().is_unspecified() && !local(*bind.ip()) {
        return Ok(());
    }
    let s = socket(*bind.ip(), MDNS.port())?;
    let node = node.clone();
    tokio::spawn(async move {
        let mut buf = [0; 512];
        while let Ok((n, SocketAddr::V4(source))) = s.recv_from(&mut buf).await {
            if !local(*source.ip())
                || (!bind.ip().is_unspecified()
                    && (bind.ip().is_loopback() != source.ip().is_loopback()
                        || tail(*bind.ip()) != tail(*source.ip())))
            {
                continue;
            }
            let Ok(query) = Packet::parse(&buf[..n]) else {
                continue;
            };
            let [q] = query.questions.as_slice() else {
                continue;
            };
            if query.has_flags(PacketFlag::RESPONSE)
                || q.qtype != TYPE::SRV.into()
                || q.qclass != QCLASS::CLASS(CLASS::IN)
            {
                continue;
            }
            let name = q.qname.to_string();
            let Some(slot) = name
                .strip_suffix(SUFFIX)
                .and_then(|label| label.strip_prefix("slot-"))
                .and_then(|x| x.parse::<u64>().ok())
            else {
                continue;
            };
            let Ok(now) = now_unix_ms() else { continue };
            if !node
                .slots
                .lock()
                .unwrap()
                .get(&slot)
                .is_some_and(|s| s.remaining > 0 && now < s.expires_ms)
            {
                continue;
            }
            let target = format!("roger-{}.local", &node.id32()[..32]);
            let mut reply = Packet::new_reply(query.id());
            reply.set_flags(PacketFlag::AUTHORITATIVE_ANSWER);
            reply.answers.push(ResourceRecord::new(
                q.qname.clone(),
                CLASS::IN,
                1,
                RData::SRV(SRV {
                    priority: 0,
                    weight: 0,
                    port: bind.port(),
                    target: Name::new_unchecked(&target),
                }),
            ));
            if let Ok(bytes) = reply.build_bytes_vec() {
                let _ = s.send_to(&bytes, source).await;
            }
        }
    });
    Ok(())
}

async fn tailnet() -> Option<serde_json::Value> {
    let mut cmd = Command::new("tailscale");
    let output = timeout(
        Duration::from_secs(2),
        cmd.args(["status", "--json"]).kill_on_drop(true).output(),
    )
    .await
    .ok()?
    .ok()?;
    if !output.status.success() {
        return None;
    }
    serde_json::from_slice(&output.stdout).ok()
}

pub(super) async fn host_name(addr: SocketAddr) -> Option<String> {
    if let std::net::IpAddr::V4(ip) = addr.ip()
        && !tail(ip)
    {
        return None;
    }
    let status = tailnet().await?;
    let ip = addr.ip().to_string();
    let peer = status["Peer"].as_object()?.values().find(|p| {
        p["TailscaleIPs"]
            .as_array()
            .is_some_and(|ips| ips.iter().any(|v| v == &ip))
    })?;
    peer["HostName"]
        .as_str()
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

async fn neighbors() -> Option<Vec<Ipv4Addr>> {
    let status = tailnet().await?;
    Some(
        status["Peer"]
            .as_object()?
            .values()
            .filter(|p| p["Online"] == true && p["Expired"] != true)
            .filter_map(|p| {
                p["TailscaleIPs"]
                    .as_array()?
                    .iter()
                    .find_map(|ip| ip.as_str()?.parse().ok().filter(|ip| tail(*ip)))
            })
            .take(256)
            .collect(),
    )
}

fn select(found: HashMap<String, SocketAddrV4>) -> Result<SocketAddrV4, Reject> {
    let mut hits = found.into_values();
    let peer = hits
        .next()
        .ok_or_else(|| unavailable("no neighbor advertises this slot; use the rpp:// URI"))?;
    if hits.next().is_some() {
        return Err(unavailable("ambiguous pass slot; use the rpp:// URI"));
    }
    Ok(peer)
}

pub(super) async fn resolve(node: &Node, slot: u64) -> Result<SocketAddrV4, Reject> {
    let SocketAddr::V4(bind) = node.local_addr() else {
        return Err(unavailable("use an rpp:// URI on IPv6"));
    };
    let s = socket(*bind.ip(), 0)?;
    let name = format!("slot-{slot}{SUFFIX}");
    let mut query = Packet::new_query(0);
    query.questions.push(Question::new(
        Name::new_unchecked(&name),
        TYPE::SRV.into(),
        QCLASS::CLASS(CLASS::IN),
        true,
    ));
    let bytes = query.build_bytes_vec().map_err(io::Error::other)?;
    if !tail(*bind.ip()) {
        let _ = s.send_to(&bytes, MDNS).await;
    }
    if bind.ip().is_unspecified() || tail(*bind.ip()) {
        for ip in neighbors().await.unwrap_or_default() {
            let _ = s.send_to(&bytes, SocketAddrV4::new(ip, MDNS.port())).await;
        }
    }
    let deadline = Instant::now() + Duration::from_millis(800);
    let mut buf = [0; 512];
    let mut found = HashMap::new();
    let own = format!("roger-{}.local", &node.id32()[..32]);
    while let Ok(Ok((n, SocketAddr::V4(addr)))) = timeout_at(deadline, s.recv_from(&mut buf)).await
    {
        if addr.port() != MDNS.port() || !local(*addr.ip()) {
            continue;
        }
        let Ok(reply) = Packet::parse(&buf[..n]) else {
            continue;
        };
        if !reply.has_flags(PacketFlag::RESPONSE) {
            continue;
        }
        for rr in reply.answers {
            if let RData::SRV(service) = rr.rdata
                && rr.name.to_string() == name
                && service.port != 0
                && service.target.to_string() != own
            {
                found.insert(
                    service.target.to_string(),
                    SocketAddrV4::new(*addr.ip(), service.port),
                );
                if found.len() > 1 {
                    return select(found);
                }
            }
        }
    }
    select(found)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn ambiguous_slots_charge_no_neighbor() {
        let mut found = HashMap::new();
        assert!(select(found.clone()).is_err());
        let addr = SocketAddrV4::new(Ipv4Addr::LOCALHOST, 9420);
        found.insert("first".into(), addr);
        assert_eq!(select(found.clone()).unwrap(), addr);
        found.insert(
            "second".into(),
            SocketAddrV4::new(Ipv4Addr::LOCALHOST, 9421),
        );
        assert!(select(found).is_err());
    }
}
