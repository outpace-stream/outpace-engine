//! In-process BEP-44 storage nodes for tests, here and in dependent crates (the
//! `test-support` feature). Each node answers `get` and `put` on a loopback UDP socket and
//! checks a `put` the way a BEP-44 storage node does, independently of [`MutableItem`]. A
//! [`Swarm`] of them is reached through [`Swarm::start`]. Never enabled in a build.

use super::{dict_value_span, immutable_target, MutableItem, Nodes};
use ace_wire::bencode::Bencode;
use ed25519_dalek::{Signature, VerifyingKey};
use std::collections::{BTreeMap, HashMap};
use std::net::{SocketAddr, SocketAddrV4};
use std::sync::{Arc, Mutex};
use tokio::net::UdpSocket;

/// What a test node returns for a target: the raw fields, so a test can plant forged items.
#[derive(Clone)]
pub struct Stored {
    pub k: Option<Vec<u8>>,
    pub seq: Option<i64>,
    pub sig: Option<Vec<u8>>,
    pub v: Vec<u8>,
}

pub fn stored_from(item: &MutableItem) -> Stored {
    Stored {
        k: Some(item.key.to_vec()),
        seq: Some(item.seq),
        sig: Some(item.sig.to_vec()),
        v: item.value.clone(),
    }
}

#[derive(Default)]
pub struct NodeState {
    pub items: HashMap<[u8; 20], Stored>,
    pub puts: usize,
}

/// A `get` reply with `stored`'s item (its `v` spliced in raw, as a real node sends it).
pub fn get_reply(
    txid: &[u8],
    id: &[u8; 20],
    stored: Option<&Stored>,
    floor: Option<i64>,
) -> Vec<u8> {
    let mut r: BTreeMap<Vec<u8>, Bencode> = BTreeMap::new();
    r.insert(b"id".to_vec(), Bencode::Bytes(id.to_vec()));
    r.insert(b"token".to_vec(), Bencode::Bytes(b"tok".to_vec()));
    let mut v = None;
    if let Some(stored) = stored {
        let newer = match (stored.seq, floor) {
            (Some(seq), Some(floor)) => seq > floor,
            _ => true,
        };
        if let Some(k) = &stored.k {
            r.insert(b"k".to_vec(), Bencode::Bytes(k.clone()));
        }
        if let Some(seq) = stored.seq {
            r.insert(b"seq".to_vec(), Bencode::Int(seq));
        }
        if newer {
            if let Some(sig) = &stored.sig {
                r.insert(b"sig".to_vec(), Bencode::Bytes(sig.clone()));
            }
            v = Some(stored.v.as_slice());
        }
    }
    let mut r = Bencode::Dict(r).encode();
    if let Some(v) = v {
        r.pop();
        r.extend_from_slice(b"1:v");
        r.extend_from_slice(v);
        r.push(b'e');
    }
    let mut out = b"d1:r".to_vec();
    out.extend_from_slice(&r);
    out.extend_from_slice(format!("1:t{}:", txid.len()).as_bytes());
    out.extend_from_slice(txid);
    out.extend_from_slice(b"1:y1:re");
    out
}

pub fn ok_reply(txid: &[u8], id: &[u8; 20]) -> Vec<u8> {
    let mut r = BTreeMap::new();
    r.insert(b"id".to_vec(), Bencode::Bytes(id.to_vec()));
    let mut top = BTreeMap::new();
    top.insert(b"r".to_vec(), Bencode::Dict(r));
    top.insert(b"t".to_vec(), Bencode::Bytes(txid.to_vec()));
    top.insert(b"y".to_vec(), Bencode::Bytes(b"r".to_vec()));
    Bencode::Dict(top).encode()
}

pub fn error_reply(txid: &[u8], code: i64) -> Vec<u8> {
    let mut top = BTreeMap::new();
    top.insert(
        b"e".to_vec(),
        Bencode::List(vec![
            Bencode::Int(code),
            Bencode::Bytes(b"refused".to_vec()),
        ]),
    );
    top.insert(b"t".to_vec(), Bencode::Bytes(txid.to_vec()));
    top.insert(b"y".to_vec(), Bencode::Bytes(b"e".to_vec()));
    Bencode::Dict(top).encode()
}

/// Check a `put` the way a BEP-44 storage node does, independently of [`MutableItem`]:
/// token, size, signature over hand-built signing bytes, `cas`, then `seq`. Returns the
/// target and what to store, or the KRPC error code.
pub fn accept_put(
    a: &Bencode,
    raw_v: &[u8],
    items: &HashMap<[u8; 20], Stored>,
) -> Result<([u8; 20], Stored), i64> {
    if a.get(b"token").and_then(Bencode::as_bytes) != Some(b"tok") {
        return Err(203);
    }
    if raw_v.len() > 1000 {
        return Err(205);
    }
    let Some(k) = a.get(b"k").and_then(Bencode::as_bytes) else {
        let target = immutable_target(raw_v);
        return Ok((
            target,
            Stored {
                k: None,
                seq: None,
                sig: None,
                v: raw_v.to_vec(),
            },
        ));
    };
    let salt = a
        .get(b"salt")
        .and_then(Bencode::as_bytes)
        .unwrap_or_default();
    let seq = a.get(b"seq").and_then(Bencode::as_int).ok_or(203)?;
    let sig = a.get(b"sig").and_then(Bencode::as_bytes).ok_or(203)?;
    let mut signed = Vec::new();
    if !salt.is_empty() {
        signed.extend_from_slice(format!("4:salt{}:", salt.len()).as_bytes());
        signed.extend_from_slice(salt);
    }
    signed.extend_from_slice(format!("3:seqi{seq}e1:v").as_bytes());
    signed.extend_from_slice(raw_v);
    let key = VerifyingKey::from_bytes(&k.try_into().map_err(|_| 203)?).map_err(|_| 206)?;
    let sig = Signature::from_bytes(&sig.try_into().map_err(|_| 203)?);
    key.verify_strict(&signed, &sig).map_err(|_| 206)?;
    let mut target_input = k.to_vec();
    target_input.extend_from_slice(salt);
    let target = immutable_target(&target_input);
    let held = items.get(&target).filter(|s| s.seq.is_some());
    if let (Some(held), Some(cas)) = (held, a.get(b"cas").and_then(Bencode::as_int)) {
        // BEP-44: with no current value, `cas` is ignored.
        if held.seq != Some(cas) {
            return Err(301);
        }
    }
    if let Some(held) = held {
        let held_seq = held.seq.unwrap_or_default();
        // A lower `seq`, or another value under the held `seq`, never overwrites; the same
        // value again is a refresh.
        if seq < held_seq || (seq == held_seq && held.v != raw_v) {
            return Err(302);
        }
    }
    Ok((
        target,
        Stored {
            k: Some(k.to_vec()),
            seq: Some(seq),
            sig: Some(sig.to_bytes().to_vec()),
            v: raw_v.to_vec(),
        },
    ))
}

/// Serve BEP-44 `get` and `put` on `sock` from `state` until aborted.
pub fn spawn_node(
    sock: UdpSocket,
    id: [u8; 20],
    state: Arc<Mutex<NodeState>>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut buf = [0u8; 2048];
        loop {
            let Ok((n, from)) = sock.recv_from(&mut buf).await else {
                continue;
            };
            let msg = &buf[..n];
            let Ok(q) = Bencode::parse(msg) else { continue };
            let txid = q
                .get(b"t")
                .and_then(Bencode::as_bytes)
                .unwrap_or_default()
                .to_vec();
            let a = q.get(b"a").cloned().unwrap_or(Bencode::Int(0));
            let reply = match q.get(b"q").and_then(Bencode::as_bytes) {
                Some(b"get") => {
                    let target: [u8; 20] = a
                        .get(b"target")
                        .and_then(Bencode::as_bytes)
                        .and_then(|t| t.try_into().ok())
                        .unwrap();
                    let floor = a.get(b"seq").and_then(Bencode::as_int);
                    let state = state.lock().unwrap();
                    get_reply(&txid, &id, state.items.get(&target), floor)
                }
                Some(b"put") => {
                    let raw_v = dict_value_span(msg, b"a")
                        .and_then(|a| dict_value_span(a, b"v"))
                        .unwrap()
                        .to_vec();
                    let mut state = state.lock().unwrap();
                    state.puts += 1;
                    match accept_put(&a, &raw_v, &state.items) {
                        Ok((target, stored)) => {
                            state.items.insert(target, stored);
                            ok_reply(&txid, &id)
                        }
                        Err(code) => error_reply(&txid, code),
                    }
                }
                _ => continue,
            };
            let _ = sock.send_to(&reply, from).await;
        }
    })
}

pub struct Swarm {
    pub seeds: Vec<SocketAddrV4>,
    states: Vec<Arc<Mutex<NodeState>>>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl Swarm {
    pub async fn new(n: usize) -> Self {
        let mut swarm = Swarm {
            seeds: Vec::new(),
            states: Vec::new(),
            tasks: Vec::new(),
        };
        for i in 0..n {
            let sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
            let SocketAddr::V4(addr) = sock.local_addr().unwrap() else {
                panic!("test socket must be IPv4");
            };
            let state = Arc::new(Mutex::new(NodeState::default()));
            swarm.seeds.push(addr);
            swarm.states.push(state.clone());
            swarm.tasks.push(spawn_node(sock, [i as u8 + 1; 20], state));
        }
        swarm
    }

    pub fn start(&self) -> Nodes {
        Nodes::Seeds(self.seeds.clone())
    }

    pub fn plant(&self, node: usize, target: [u8; 20], stored: Stored) {
        self.states[node]
            .lock()
            .unwrap()
            .items
            .insert(target, stored);
    }

    pub fn held_seq(&self, node: usize, target: &[u8; 20]) -> Option<i64> {
        self.states[node]
            .lock()
            .unwrap()
            .items
            .get(target)
            .and_then(|s| s.seq)
    }

    pub fn puts(&self) -> usize {
        self.states.iter().map(|s| s.lock().unwrap().puts).sum()
    }
}

impl Drop for Swarm {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}
