//! A name server for the tests: A, AAAA, CNAME and SRV records over UDP and TCP, and `NXDOMAIN` for a name it does not
//! have.

#![allow(dead_code)]

use std::io::{Read, Write};
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener, UdpSocket};
use std::sync::{Arc, Mutex};

use simple_dns::rdata::{RData, A, AAAA, CNAME, SRV};
use simple_dns::{Name, Packet, PacketFlag, ResourceRecord, CLASS, QTYPE, RCODE};

enum Data {
    A(Ipv4Addr),
    Aaaa(Ipv6Addr),
    Cname(String),
    Srv(u16, u16, String),
}

/// The records, by the name they are asked for under.
#[derive(Default)]
pub struct Zone(Vec<(String, Data)>);

impl Zone {
    pub fn new() -> Zone {
        Zone::default()
    }

    pub fn a(mut self, host: &str, address: Ipv4Addr) -> Zone {
        self.0.push((host.into(), Data::A(address)));
        self
    }

    pub fn aaaa(mut self, host: &str, address: Ipv6Addr) -> Zone {
        self.0.push((host.into(), Data::Aaaa(address)));
        self
    }

    pub fn cname(mut self, alias: &str, host: &str) -> Zone {
        self.0.push((alias.into(), Data::Cname(host.into())));
        self
    }

    pub fn srv(self, query: &str, port: u16, target: &str) -> Zone {
        self.srv_at(10, query, port, target)
    }

    /// [`srv`](Self::srv) with a priority of the caller's.
    pub fn srv_at(mut self, priority: u16, query: &str, port: u16, target: &str) -> Zone {
        self.0.push((query.into(), Data::Srv(priority, port, target.into())));
        self
    }

    /// The answer to `request`, cut to nothing and marked truncated where it is longer than `limit`.
    fn answer(&self, request: &[u8], limit: usize) -> Option<Vec<u8>> {
        let request = Packet::parse(request).ok()?;
        let question = request.questions.first()?;
        let name = question.qname.to_string();
        let mut answer = Packet::new_reply(request.id());
        answer.questions.push(question.clone());
        if !self.0.iter().any(|(n, _)| *n == name) {
            *answer.rcode_mut() = RCODE::NameError;
        }
        // a CNAME is followed, as a recursive server does: its record, then those of the name it stands for
        let mut owner = name.as_str();
        for _ in 0..8 {
            let mut next = None;
            for (_, data) in self.0.iter().filter(|(n, _)| n == owner) {
                let rdata = match data {
                    Data::A(address) => RData::A(A::from(*address)),
                    Data::Aaaa(address) => RData::AAAA(AAAA::from(*address)),
                    Data::Cname(host) => {
                        next = Some(host.as_str());
                        RData::CNAME(CNAME(Name::new(host).ok()?))
                    }
                    Data::Srv(priority, port, target) => RData::SRV(SRV {
                        priority: *priority,
                        weight: 100,
                        port: *port,
                        target: Name::new(target).ok()?,
                    }),
                };
                if next.is_some() || QTYPE::TYPE(rdata.type_code()) == question.qtype {
                    answer.answers.push(ResourceRecord::new(Name::new(owner).ok()?, CLASS::IN, 0, rdata));
                }
            }
            match next {
                Some(host) => owner = host,
                None => break,
            }
        }
        let bytes = answer.build_bytes_vec_compressed().ok()?;
        if bytes.len() <= limit {
            return Some(bytes);
        }
        answer.answers.clear();
        answer.set_flags(PacketFlag::TRUNCATION);
        answer.build_bytes_vec().ok()
    }
}

/// Serves `zone` on a loopback port for as long as the process runs; records can be added to what it returns.
pub fn serve(zone: Zone) -> (SocketAddr, Arc<Mutex<Zone>>) {
    // the same port for both, which the system may have given away for one of them
    let (tcp, udp) = (0..100)
        .find_map(|_| {
            let tcp = TcpListener::bind("127.0.0.1:0").ok()?;
            let udp = UdpSocket::bind(tcp.local_addr().ok()?).ok()?;
            Some((tcp, udp))
        })
        .expect("a port free for both");
    let address = udp.local_addr().unwrap();
    let zone = Arc::new(Mutex::new(zone));
    let served = zone.clone();
    std::thread::spawn(move || {
        let mut buffer = [0u8; 1500];
        loop {
            let Ok((read, from)) = udp.recv_from(&mut buffer) else { return };
            let answer = served.lock().unwrap().answer(&buffer[..read], 512);
            if let Some(answer) = answer {
                let _ = udp.send_to(&answer, from);
            }
        }
    });
    let served = zone.clone();
    std::thread::spawn(move || {
        for stream in tcp.incoming() {
            let Ok(mut stream) = stream else { return };
            let mut length = [0u8; 2];
            if stream.read_exact(&mut length).is_err() {
                continue;
            }
            let mut request = vec![0u8; usize::from(u16::from_be_bytes(length))];
            if stream.read_exact(&mut request).is_err() {
                continue;
            }
            let answer = served.lock().unwrap().answer(&request, usize::from(u16::MAX));
            if let Some(answer) = answer {
                let length = (answer.len() as u16).to_be_bytes();
                let _ = stream.write_all(&[&length[..], &answer].concat());
            }
        }
    });
    (address, zone)
}
