//! Mainline DHT (BEP-5) `get_peers` — discover swarm peers for an infohash without a
//! tracker. Acestream populates the swarm on the public DHT, so an iterative `get_peers`
//! lookup toward the infohash returns the same peers the official engine connects to.
//!
//! This is a focused, time-bounded *lookup client* (not a full routing-table node): it
//! bootstraps off the well-known routers, walks closer to the target collecting `nodes`,
//! and harvests any `values` (peers) it's handed along the way. The same walk also drives
//! BEP-44 `get`/`put` for mutable and immutable items ([`item`]); being a client only,
//! outpace never stores items for other nodes.

use crate::resolver::Resolver;
use acestream_wire::bencode::Bencode;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::sync::atomic::{AtomicU64, AtomicU8, AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::net::UdpSocket;

/// Well-known DHT bootstrap routers.
const BOOTSTRAP: &[&str] = &[
    "router.bittorrent.com:6881",
    "router.utorrent.com:6881",
    "dht.transmissionbt.com:6881",
    "dht.libtorrent.org:25401",
];
/// Enough peers to start racing TCP connects. Waiting for a much larger DHT harvest delays
/// first byte even though the engine only needs one good upstream.
const DHT_PEER_TARGET: usize = 8;

/// How long an inflight `(source, txid)` query stays eligible to be answered. Long enough to
/// admit a genuine reply that lands after its slot was handed to another query, short enough that a stale entry can't
/// be matched by an unrelated packet arriving much later in the walk.
const INFLIGHT_TTL: Duration = Duration::from_secs(3);

/// How many `get_peers` queries the walk keeps outstanding at once.
const MAX_ACTIVE: usize = 8;

/// How long an unanswered query holds one of the [`MAX_ACTIVE`] slots before the walk sends
/// a replacement. Shorter than [`INFLIGHT_TTL`]: public DHT nodes are often silent, so a slot
/// waiting out the full TTL would halve the query rate on a sparse frontier. The query stays
/// correlatable until the TTL, so a late reply is still accepted.
const SLOT_TIMEOUT: Duration = Duration::from_millis(1500);

/// The most lookup `get_peers` queries one walk sends (#384). Refilling slots as replies
/// arrive lets a walk query at network speed, so the budget alone no longer bounds its
/// traffic: a peerless swarm, or responders that keep referring fresh node ids, could
/// otherwise be asked thousands of times in one budget. Live walks that reach the peer
/// target ask 20 to 40 nodes, and the libraries compared in #44 sent 236 and 552
/// datagrams, so this leaves the normal path untouched. The one recovery round adds at
/// most [`MAX_ACTIVE`] on top, so a walk sends at most `MAX_QUERIES + MAX_ACTIVE` queries.
const MAX_QUERIES: usize = 256;

/// How many IPv4 addresses the walk seeds from one bootstrap hostname. Some routers sit
/// behind several addresses (round-robin DNS), and a walk that only ever asks the first
/// one loses that router whenever that single address drops its query.
const MAX_BOOTSTRAP_ADDRS_PER_HOST: usize = 2;

/// How many recently answering nodes the process remembers for the dead-end recovery round.
const NODE_CACHE_CAP: usize = 32;

/// How long a remembered node stays eligible. Public DHT nodes churn within hours; pymdht
/// refreshes its routing table every 15 minutes, so a node older than that is not trusted.
const NODE_CACHE_MAX_AGE: Duration = Duration::from_secs(15 * 60);

/// How many answering nodes one walk adds to the cache, and the most the recovery round
/// takes from it, so a single walk cannot crowd out what earlier walks learned.
const NODE_CACHE_PER_WALK: usize = 8;

/// The client version tag the official engine's DHT (pymdht `NEXTSHARE_VERSION`) puts in
/// every KRPC message's `v` key.
pub const CLIENT_VERSION: &[u8] = b"NS\x01\x18";

/// Our DHT node id: one random id for the whole process, like the engine's, so the
/// tokens a `get_peers` walk collects are valid for the announces that follow it.
pub fn session_node_id() -> [u8; 20] {
    static ID: std::sync::OnceLock<[u8; 20]> = std::sync::OnceLock::new();
    *ID.get_or_init(rand::random)
}

/// Build a `get_peers` KRPC query for `infohash` from our `node_id`.
pub fn build_get_peers(node_id: &[u8; 20], infohash: &[u8; 20], txid: &[u8]) -> Vec<u8> {
    let mut a: BTreeMap<Vec<u8>, Bencode> = BTreeMap::new();
    a.insert(b"id".to_vec(), Bencode::Bytes(node_id.to_vec()));
    a.insert(b"info_hash".to_vec(), Bencode::Bytes(infohash.to_vec()));
    let mut d: BTreeMap<Vec<u8>, Bencode> = BTreeMap::new();
    d.insert(b"a".to_vec(), Bencode::Dict(a));
    d.insert(b"q".to_vec(), Bencode::Bytes(b"get_peers".to_vec()));
    d.insert(b"t".to_vec(), Bencode::Bytes(txid.to_vec()));
    d.insert(b"v".to_vec(), Bencode::Bytes(CLIENT_VERSION.to_vec()));
    d.insert(b"y".to_vec(), Bencode::Bytes(b"q".to_vec()));
    Bencode::Dict(d).encode()
}

/// Build a `find_node` KRPC query for `target` from our `node_id`. The walk only sends it
/// to a bootstrap router that already answered, during the dead-end recovery round: a
/// random target makes the router return nodes from another part of its table, which
/// gives a frontier whose first referrals were all silent somewhere new to start from.
pub fn build_find_node(node_id: &[u8; 20], target: &[u8; 20], txid: &[u8]) -> Vec<u8> {
    let mut a: BTreeMap<Vec<u8>, Bencode> = BTreeMap::new();
    a.insert(b"id".to_vec(), Bencode::Bytes(node_id.to_vec()));
    a.insert(b"target".to_vec(), Bencode::Bytes(target.to_vec()));
    let mut d: BTreeMap<Vec<u8>, Bencode> = BTreeMap::new();
    d.insert(b"a".to_vec(), Bencode::Dict(a));
    d.insert(b"q".to_vec(), Bencode::Bytes(b"find_node".to_vec()));
    d.insert(b"t".to_vec(), Bencode::Bytes(txid.to_vec()));
    d.insert(b"v".to_vec(), Bencode::Bytes(CLIENT_VERSION.to_vec()));
    d.insert(b"y".to_vec(), Bencode::Bytes(b"q".to_vec()));
    Bencode::Dict(d).encode()
}

/// Build an `announce_peer` KRPC query (BEP-5) — the DHT half of "make ourselves
/// discoverable as a peer for `infohash`". Must carry the opaque `token` a node handed us in
/// its own `get_peers` response (anti-spoofing: a node only accepts an announce echoing a
/// token it issued). An explicit `port` advertises our real listening port; like the engine
/// we send no `implied_port`, which BEP-5 treats as 0.
pub fn build_announce_peer(
    node_id: &[u8; 20],
    infohash: &[u8; 20],
    port: u16,
    token: &[u8],
    txid: &[u8],
) -> Vec<u8> {
    let mut a: BTreeMap<Vec<u8>, Bencode> = BTreeMap::new();
    a.insert(b"id".to_vec(), Bencode::Bytes(node_id.to_vec()));
    a.insert(b"info_hash".to_vec(), Bencode::Bytes(infohash.to_vec()));
    a.insert(b"port".to_vec(), Bencode::Int(port as i64));
    a.insert(b"token".to_vec(), Bencode::Bytes(token.to_vec()));
    let mut d: BTreeMap<Vec<u8>, Bencode> = BTreeMap::new();
    d.insert(b"a".to_vec(), Bencode::Dict(a));
    d.insert(b"q".to_vec(), Bencode::Bytes(b"announce_peer".to_vec()));
    d.insert(b"t".to_vec(), Bencode::Bytes(txid.to_vec()));
    d.insert(b"v".to_vec(), Bencode::Bytes(CLIENT_VERSION.to_vec()));
    d.insert(b"y".to_vec(), Bencode::Bytes(b"q".to_vec()));
    Bencode::Dict(d).encode()
}

/// Parsed `get_peers` response: any peers handed to us, closer nodes to continue from, and
/// the opaque `token` (if present) needed to `announce_peer` back to this same node.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct GetPeersResponse {
    pub peers: Vec<SocketAddrV4>,
    pub nodes: Vec<([u8; 20], SocketAddrV4)>,
    pub token: Option<Vec<u8>>,
    /// The KRPC transaction id (`t`) this reply echoes, used to correlate it against the
    /// outbound query it answers. Empty if the response omitted `t`.
    pub txid: Vec<u8>,
    /// The responding node's id (`r.id`), when it is 20 bytes. A BEP-44 `put` uses it to
    /// pick the nodes closest to the item's target.
    pub id: Option<[u8; 20]>,
    /// A BEP-44 item (`r.v`, with `k`, `seq` and `sig` for a mutable item), unverified.
    /// Only `get` replies carry one; [`item`] checks it before use.
    pub item: Option<item::ItemReply>,
}

/// Parse a KRPC response, extracting `r.values` (peers), `r.nodes` (compact nodes), and
/// `r.token` (needed to `announce_peer` back to whichever node sent this response).
pub fn parse_response(buf: &[u8]) -> Option<GetPeersResponse> {
    let v = Bencode::parse(buf).ok()?;
    // A KRPC *response* is the message type `y == "r"` (BEP-5). On untrusted public UDP a
    // hostile packet can smuggle an `r` dict under a query (`y == "q"`) or error
    // (`y == "e"`) type, or omit `y` entirely; gate on the type before mining `r` for
    // peers/nodes/tokens so those never come from a non-response.
    if v.get(b"y").and_then(Bencode::as_bytes) != Some(b"r".as_slice()) {
        return None;
    }
    // `r` must be a dict; a response whose `r` is any other shape is malformed, not empty.
    let r = v.get(b"r")?;
    if !matches!(r, Bencode::Dict(_)) {
        return None;
    }
    let mut out = GetPeersResponse::default();
    if let Some(Bencode::List(vals)) = r.get(b"values") {
        for e in vals {
            if let Some(b) = e.as_bytes() {
                if let Some(p) = compact_peer(b) {
                    out.peers.push(p);
                }
            }
        }
    }
    if let Some(nb) = r.get(b"nodes").and_then(Bencode::as_bytes) {
        for c in nb.as_chunks::<26>().0 {
            let mut id = [0u8; 20];
            id.copy_from_slice(&c[0..20]);
            if let Some(addr) = compact_peer(&c[20..26]) {
                out.nodes.push((id, addr));
            }
        }
    }
    out.token = r
        .get(b"token")
        .and_then(Bencode::as_bytes)
        .map(|b| b.to_vec());
    out.id = r
        .get(b"id")
        .and_then(Bencode::as_bytes)
        .and_then(|b| <[u8; 20]>::try_from(b).ok());
    if r.get(b"v").is_some() {
        out.item = item::ItemReply::from_response(buf, r);
    }
    // Transaction id lives at the top level (`t`), alongside `r`/`y` — capture it so the walk
    // can correlate this reply against the query it answers.
    out.txid = v
        .get(b"t")
        .and_then(Bencode::as_bytes)
        .map(|b| b.to_vec())
        .unwrap_or_default();
    Some(out)
}

/// The transaction id of a rejected datagram that is a well-formed KRPC error (`y == "e"`),
/// or `None` if it is unparseable or the wrong shape. Separates a node that answered with an
/// error from genuinely malformed/hostile traffic, and lets a correlated error close its
/// query. An error without a usable `t` yields an empty id, which never matches a query.
/// BEP-5 requires `e` to be `[code, message]`; an error type without that payload is
/// malformed and must not close a query.
fn krpc_error_txid(buf: &[u8]) -> Option<Vec<u8>> {
    let v = Bencode::parse(buf).ok()?;
    if v.get(b"y").and_then(Bencode::as_bytes) != Some(b"e".as_slice()) {
        return None;
    }
    match v.get(b"e") {
        Some(Bencode::List(e)) if matches!(e.as_slice(), [Bencode::Int(_), Bencode::Bytes(_)]) => {}
        _ => return None,
    }
    Some(
        v.get(b"t")
            .and_then(Bencode::as_bytes)
            .map(<[u8]>::to_vec)
            .unwrap_or_default(),
    )
}

/// Per-walk diagnostics for a single iterative lookup. A raw peer count hides the failure
/// modes that matter when comparing the custom DHT against a candidate crate (#43): silence,
/// malformed traffic, KRPC errors, uncorrelated packets, and frontier exhaustion. Logged once
/// at the end of a walk and returned so tests can assert on it; not part of the public API.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
struct DhtWalkMetrics {
    /// Bootstrap/seed nodes placed in the initial frontier.
    bootstrap_seeded: usize,
    /// `get_peers` queries sent (one per not-yet-queried node).
    nodes_queried: usize,
    /// Datagrams accepted as correlated `get_peers` responses.
    valid_responses: usize,
    /// Peer records harvested from accepted responses (`r.values`).
    peers_discovered: usize,
    /// Compact node records harvested from accepted responses (`r.nodes`).
    nodes_discovered: usize,
    /// Accepted responses that carried a BEP-44 item (`r.v`), before it is verified.
    /// Diagnostic only: an unverified item is no progress.
    items_discovered: usize,
    /// Items the walk's callback accepted ([`WalkStep::accepted`]). An item walk counts
    /// only these as progress when deciding on the dead-end recovery round.
    items_accepted: usize,
    /// Datagrams that failed to parse as a well-formed `get_peers` response and were not
    /// recognizable KRPC errors.
    malformed_responses: usize,
    /// Datagrams that were well-formed KRPC error messages (`y == "e"`).
    krpc_errors: usize,
    /// Datagrams that parsed as a response but matched no inflight `(source, txid)` query —
    /// late, replayed, or spoofed traffic rejected by correlation (#40).
    uncorrelated_responses: usize,
    /// Queries whose slot timeout elapsed without any datagram at all from that node.
    timeouts: usize,
    /// Queries sent by the one dead-end recovery round (#494), which runs only when the
    /// frontier runs dry before any peer was found: a fresh `get_peers` to each bootstrap
    /// router that never answered, and a random-target `find_node` to each that did.
    recovery_queries: usize,
    /// Peer records harvested after the recovery round started.
    recovery_peers: usize,
    /// The walk ran out of new frontier nodes before exhausting its time budget.
    frontier_exhausted: bool,
    /// The walk sent its [`MAX_QUERIES`] lookup queries and stopped asking new nodes.
    query_cap_reached: bool,
}

/// 6-byte compact endpoint: 4-byte IPv4 + 2-byte big-endian port.
fn compact_peer(b: &[u8]) -> Option<SocketAddrV4> {
    if b.len() != 6 {
        return None;
    }
    let port = u16::from_be_bytes([b[4], b[5]]);
    if port == 0 {
        return None;
    }
    Some(SocketAddrV4::new(
        Ipv4Addr::new(b[0], b[1], b[2], b[3]),
        port,
    ))
}

/// XOR distance between a node id and the target (BTreeSet-orderable key).
fn distance(id: &[u8; 20], target: &[u8; 20]) -> [u8; 20] {
    let mut d = [0u8; 20];
    for i in 0..20 {
        d[i] = id[i] ^ target[i];
    }
    d
}

/// What a walk asks each node. Every kind returns closer `nodes` and a write `token`, so
/// one walk implementation serves peer discovery and BEP-44 items alike.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LookupQuery {
    /// BEP-5 `get_peers` for the target infohash.
    GetPeers,
    /// BEP-44 `get` for the target item; `seq` asks nodes to omit an item that is not newer.
    GetItem { seq: Option<i64> },
}

/// What a walk callback reports about one correlated reply. A callback returning `bool`
/// reports only whether to stop.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct WalkStep {
    /// End the walk now.
    stop: bool,
    /// The reply carried an item the operation verified and kept.
    accepted: bool,
}

impl From<bool> for WalkStep {
    fn from(stop: bool) -> Self {
        WalkStep {
            stop,
            accepted: false,
        }
    }
}

impl LookupQuery {
    fn build(self, node_id: &[u8; 20], target: &[u8; 20], txid: &[u8]) -> Vec<u8> {
        match self {
            LookupQuery::GetPeers => build_get_peers(node_id, target, txid),
            LookupQuery::GetItem { seq } => item::build_get(node_id, target, seq, txid),
        }
    }
}

/// Iterative `get_peers` walk toward `infohash`, used by `dht_get_peers` to harvest peers
/// (`dht_announce_peer` runs the same walk through [`item::walk`]). Seeds the frontier from
/// bootstrap routers, keeps queries outstanding to the closest not-yet-queried nodes, and calls
/// `on_response` for each reply — which returns `true` to stop the walk early (e.g. "enough
/// peers"). Bounded by `budget` regardless.
async fn dht_walk(
    infohash: &[u8; 20],
    budget: Duration,
    sock: &UdpSocket,
    on_response: impl FnMut(SocketAddrV4, &GetPeersResponse) -> bool,
) -> DhtWalkMetrics {
    dht_walk_with_bootstraps(
        infohash,
        budget,
        sock,
        BOOTSTRAP,
        Resolver::global(),
        Some(NodeCache::global()),
        on_response,
    )
    .await
}

async fn dht_walk_with_bootstraps(
    infohash: &[u8; 20],
    budget: Duration,
    sock: &UdpSocket,
    bootstraps: &[&str],
    resolver: Resolver,
    cache: Option<&NodeCache>,
    on_response: impl FnMut(SocketAddrV4, &GetPeersResponse) -> bool,
) -> DhtWalkMetrics {
    dht_query_walk_with_bootstraps(
        LookupQuery::GetPeers,
        infohash,
        budget,
        sock,
        bootstraps,
        resolver,
        cache,
        true,
        on_response,
    )
    .await
}

/// `filter_non_global` drops the non-global nodes and peers of every reply. Every mainline
/// walk sets it: a public node must not steer our traffic into a private network.
#[allow(clippy::too_many_arguments)]
async fn dht_query_walk_with_bootstraps<R: Into<WalkStep>>(
    query: LookupQuery,
    infohash: &[u8; 20],
    budget: Duration,
    sock: &UdpSocket,
    bootstraps: &[&str],
    resolver: Resolver,
    cache: Option<&NodeCache>,
    filter_non_global: bool,
    on_response: impl FnMut(SocketAddrV4, &GetPeersResponse) -> R,
) -> DhtWalkMetrics {
    let deadline = tokio::time::Instant::now() + budget;
    let mut lookups = tokio::task::JoinSet::new();
    for (i, host) in bootstraps.iter().take(BOOTSTRAP.len()).enumerate() {
        let resolver = resolver.clone();
        let host = host.to_string();
        lookups.spawn(async move { (i, resolve_bootstrap(host, resolver, deadline).await) });
    }
    dht_walk_owned(
        infohash,
        deadline.into_std(),
        sock,
        BTreeMap::new(),
        Vec::new(),
        lookups,
        cache,
        MAX_QUERIES,
        query,
        filter_non_global,
        on_response,
    )
    .await
}

/// Resolve one bootstrap hostname to at most [`MAX_BOOTSTRAP_ADDRS_PER_HOST`] distinct IPv4
/// addresses, in resolver order. Empty if the lookup fails or misses `deadline`.
pub(crate) async fn resolve_bootstrap(
    host: String,
    resolver: Resolver,
    deadline: tokio::time::Instant,
) -> Vec<SocketAddrV4> {
    let Ok(Ok(addresses)) = tokio::time::timeout_at(deadline, resolver.lookup(&host)).await else {
        return Vec::new();
    };
    let mut out: Vec<SocketAddrV4> = Vec::with_capacity(MAX_BOOTSTRAP_ADDRS_PER_HOST);
    for addr in addresses {
        if let SocketAddr::V4(v4) = addr {
            if !out.contains(&v4) {
                out.push(v4);
                if out.len() == MAX_BOOTSTRAP_ADDRS_PER_HOST {
                    break;
                }
            }
        }
    }
    out
}

#[cfg(test)]
async fn dht_walk_from_seeds(
    infohash: &[u8; 20],
    budget: Duration,
    sock: &UdpSocket,
    seeds: Vec<SocketAddrV4>,
    on_response: impl FnMut(SocketAddrV4, &GetPeersResponse) -> bool,
) -> DhtWalkMetrics {
    let mut frontier: BTreeMap<[u8; 20], SocketAddrV4> = BTreeMap::new();
    for (i, seed) in seeds.into_iter().enumerate() {
        let mut key = [0xffu8; 20];
        key[19] = i as u8;
        frontier.insert(key, seed);
    }
    dht_walk_frontier(infohash, budget, sock, frontier, on_response).await
}

/// Like [`dht_walk_from_seeds`], but the seeds stand in for resolved bootstrap routers, so
/// they are eligible for the dead-end recovery round.
#[cfg(test)]
async fn dht_walk_from_bootstrap_seeds(
    infohash: &[u8; 20],
    budget: Duration,
    sock: &UdpSocket,
    seeds: Vec<SocketAddrV4>,
    cache: Option<&NodeCache>,
    on_response: impl FnMut(SocketAddrV4, &GetPeersResponse) -> bool,
) -> DhtWalkMetrics {
    let mut frontier: BTreeMap<[u8; 20], SocketAddrV4> = BTreeMap::new();
    let mut bootstraps = Vec::new();
    for (i, seed) in seeds.into_iter().enumerate() {
        let mut key = [0xffu8; 20];
        key[19] = i as u8;
        frontier.insert(key, seed);
        bootstraps.push(BootstrapNode {
            addr: seed,
            answered: false,
        });
    }
    dht_walk_owned(
        infohash,
        Instant::now() + budget,
        sock,
        frontier,
        bootstraps,
        tokio::task::JoinSet::new(),
        cache,
        MAX_QUERIES,
        LookupQuery::GetPeers,
        false,
        on_response,
    )
    .await
}

#[cfg(test)]
async fn dht_walk_frontier(
    infohash: &[u8; 20],
    budget: Duration,
    sock: &UdpSocket,
    frontier: BTreeMap<[u8; 20], SocketAddrV4>,
    on_response: impl FnMut(SocketAddrV4, &GetPeersResponse) -> bool,
) -> DhtWalkMetrics {
    dht_walk_owned(
        infohash,
        Instant::now() + budget,
        sock,
        frontier,
        Vec::new(),
        tokio::task::JoinSet::new(),
        None,
        MAX_QUERIES,
        LookupQuery::GetPeers,
        false,
        on_response,
    )
    .await
}

/// A resolved bootstrap router address. Kept apart from the frontier, whose 64-entry cap
/// evicts the far-away bootstrap keys first, so the recovery round can still reach it.
struct BootstrapNode {
    addr: SocketAddrV4,
    /// Whether a correlated, well-formed response came back from this address.
    answered: bool,
}

type BootstrapLookups = tokio::task::JoinSet<(usize, Vec<SocketAddrV4>)>;

fn add_bootstrap(
    result: Result<(usize, Vec<SocketAddrV4>), tokio::task::JoinError>,
    frontier: &mut BTreeMap<[u8; 20], SocketAddrV4>,
    bootstraps: &mut Vec<BootstrapNode>,
    responded: &HashSet<SocketAddrV4>,
    metrics: &mut DhtWalkMetrics,
) {
    let Ok((i, addrs)) = result else {
        return;
    };
    for (j, addr) in addrs.into_iter().enumerate() {
        if bootstraps.iter().any(|node| node.addr == addr) {
            continue;
        }
        // One key per (host, address), still in the farthest-possible key range.
        let mut key = [0xff; 20];
        key[18] = i as u8;
        key[19] = j as u8;
        frontier.insert(key, addr);
        // A router can be referred to, asked and answer before its own lookup finishes;
        // it still counts as answered, so recovery widens it with `find_node`.
        bootstraps.push(BootstrapNode {
            addr,
            answered: responded.contains(&addr),
        });
        metrics.bootstrap_seeded += 1;
    }
    while frontier.len() > 64 {
        let key = *frontier.keys().next_back().unwrap();
        frontier.remove(&key);
    }
}
/// One outstanding query. A node has at most one live query at a time, so the destination
/// alone identifies it; the transaction id is checked on every reply. Only the recovery
/// round asks a node twice, and its fresh query replaces the released first one.
struct Inflight {
    txid: [u8; 2],
    /// When the query stops holding one of the [`MAX_ACTIVE`] slots. A reply after this is
    /// still accepted until `expires`; it just no longer blocks a replacement query.
    release: Instant,
    /// When the query is abandoned and its `(source, txid)` can no longer be matched.
    expires: Instant,
    /// Whether the query still holds a slot (no correlated reply, `release` not reached).
    active: bool,
    /// Whether any datagram at all arrived from this node.
    heard: bool,
}

impl Inflight {
    /// A query just sent at `sent_at`: holding a slot, nothing heard back yet.
    fn sent(txid: [u8; 2], sent_at: Instant) -> Self {
        Inflight {
            txid,
            release: sent_at + SLOT_TIMEOUT,
            expires: sent_at + INFLIGHT_TTL,
            active: true,
            heard: false,
        }
    }
}

/// Nodes that recently gave a correlated, well-formed reply (#522), newest first. Only the
/// dead-end recovery round reads it, next to the bootstrap routers, so a walk that never
/// dead-ends is not slowed by stale entries (the startup cost that ruled out #42). Bounded
/// at [`NODE_CACHE_CAP`] entries and kept in memory only.
pub(crate) struct NodeCache {
    nodes: std::sync::Mutex<VecDeque<(SocketAddrV4, Instant)>>,
    /// Status counters for the walks that share this cache: the global cache's are the
    /// process's mainline DHT status, a test's local cache keeps its own.
    stats: DhtStats,
}

impl NodeCache {
    pub(crate) const fn new() -> Self {
        Self {
            nodes: std::sync::Mutex::new(VecDeque::new()),
            stats: DhtStats::new(),
        }
    }

    /// How many remembered nodes are still younger than [`NODE_CACHE_MAX_AGE`] at `now`.
    /// Read-only: expired entries are left for the walk's own [`NodeCache::fresh`] to drop.
    fn fresh_len(&self, now: Instant) -> usize {
        let nodes = self.nodes.lock().unwrap_or_else(|e| e.into_inner());
        nodes
            .iter()
            .filter(|(_, seen)| now.saturating_duration_since(*seen) < NODE_CACHE_MAX_AGE)
            .count()
    }

    /// The process-wide cache the real walks share.
    fn global() -> &'static Self {
        static CACHE: NodeCache = NodeCache::new();
        &CACHE
    }

    /// Remember each `(address, answered at)` pair, keeping the time the node actually
    /// answered so its age is never understated. The cache stays ordered by reply time,
    /// newest first; among equal times the first entry goes in front.
    fn record_answered(&self, entries: &[(SocketAddrV4, Instant)]) {
        let mut nodes = self.nodes.lock().unwrap_or_else(|e| e.into_inner());
        for (addr, seen) in entries.iter().rev() {
            // Overlapping walks can report the same node out of order. A strictly older reply
            // changes nothing: the entry keeps its newer time and its place.
            if let Some(pos) = nodes.iter().position(|(known, _)| known == addr) {
                if nodes[pos].1 > *seen {
                    continue;
                }
                nodes.remove(pos);
            }
            // Keep the whole cache ordered by reply time, newest first, whichever walk
            // finishes first: ahead of every entry no newer than this reply.
            let at = nodes
                .iter()
                .position(|(_, other)| *other <= *seen)
                .unwrap_or(nodes.len());
            nodes.insert(at, (*addr, *seen));
        }
        nodes.truncate(NODE_CACHE_CAP);
    }

    /// Remember `addrs` as all answering at `now`, the first one at the front.
    #[cfg(test)]
    fn record(&self, addrs: &[SocketAddrV4], now: Instant) {
        let entries: Vec<(SocketAddrV4, Instant)> = addrs.iter().map(|a| (*a, now)).collect();
        self.record_answered(&entries);
    }

    /// Up to `limit` remembered nodes still younger than [`NODE_CACHE_MAX_AGE`] at `now`,
    /// newest first, skipping any `skip` rejects. Expired entries are dropped.
    fn fresh(
        &self,
        now: Instant,
        limit: usize,
        skip: impl Fn(&SocketAddrV4) -> bool,
    ) -> Vec<SocketAddrV4> {
        let mut nodes = self.nodes.lock().unwrap_or_else(|e| e.into_inner());
        nodes.retain(|(_, seen)| now.saturating_duration_since(*seen) < NODE_CACHE_MAX_AGE);
        nodes
            .iter()
            .map(|(addr, _)| *addr)
            .filter(|addr| !skip(addr))
            .take(limit)
            .collect()
    }
}

/// How the most recent decisive walk fared with the bootstrap routers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BootstrapState {
    /// No mainline walk has reached a verdict yet.
    Pending,
    /// A bootstrap router answered.
    Ok,
    /// Routers resolved, but none answered before the walk ended.
    Unanswered,
    /// No router hostname resolved before the walk ended.
    Unresolved,
}

impl BootstrapState {
    pub fn as_str(self) -> &'static str {
        match self {
            BootstrapState::Pending => "pending",
            BootstrapState::Ok => "ok",
            BootstrapState::Unanswered => "unanswered",
            BootstrapState::Unresolved => "unresolved",
        }
    }

    fn from_u8(value: u8) -> Self {
        match value {
            1 => BootstrapState::Ok,
            2 => BootstrapState::Unanswered,
            3 => BootstrapState::Unresolved,
            _ => BootstrapState::Pending,
        }
    }

    fn as_u8(self) -> u8 {
        match self {
            BootstrapState::Pending => 0,
            BootstrapState::Ok => 1,
            BootstrapState::Unanswered => 2,
            BootstrapState::Unresolved => 3,
        }
    }
}

/// Mainline DHT status counters. Walks update them with relaxed atomic stores at most once
/// per correlated reply; status reads only load them.
pub(crate) struct DhtStats {
    lookups_started: AtomicU64,
    lookups_in_flight: AtomicUsize,
    bootstrap: AtomicU8,
    /// Unix seconds of the last correlated reply; `0` for never.
    last_response_unix: AtomicU64,
    /// Unix seconds of the last reply that carried peers or an accepted item; `0` for never.
    last_success_unix: AtomicU64,
}

impl DhtStats {
    const fn new() -> Self {
        Self {
            lookups_started: AtomicU64::new(0),
            lookups_in_flight: AtomicUsize::new(0),
            bootstrap: AtomicU8::new(0),
            last_response_unix: AtomicU64::new(0),
            last_success_unix: AtomicU64::new(0),
        }
    }

    /// Count a walk as started and in flight until the guard drops, so a walk whose future
    /// is cancelled mid-way still leaves the in-flight count.
    fn begin(&self) -> LookupGuard<'_> {
        self.lookups_started.fetch_add(1, Ordering::Relaxed);
        self.lookups_in_flight.fetch_add(1, Ordering::Relaxed);
        LookupGuard { stats: self }
    }

    fn set_bootstrap(&self, state: BootstrapState) {
        self.bootstrap.store(state.as_u8(), Ordering::Relaxed);
    }

    fn note_response(&self, success: bool) {
        let now = unix_now();
        self.last_response_unix.store(now, Ordering::Relaxed);
        if success {
            self.last_success_unix.store(now, Ordering::Relaxed);
        }
    }

    fn snapshot(&self, cached_nodes: usize) -> DhtStatus {
        let unix = |value: u64| (value != 0).then_some(value);
        DhtStatus {
            lookups_started: self.lookups_started.load(Ordering::Relaxed),
            lookups_in_flight: self.lookups_in_flight.load(Ordering::Relaxed),
            bootstrap: BootstrapState::from_u8(self.bootstrap.load(Ordering::Relaxed)),
            last_response_unix: unix(self.last_response_unix.load(Ordering::Relaxed)),
            last_success_unix: unix(self.last_success_unix.load(Ordering::Relaxed)),
            cached_nodes,
        }
    }
}

struct LookupGuard<'a> {
    stats: &'a DhtStats,
}

impl Drop for LookupGuard<'_> {
    fn drop(&mut self) {
        self.stats.lookups_in_flight.fetch_sub(1, Ordering::Relaxed);
    }
}

fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs().max(1))
}

/// A snapshot of the process's mainline DHT activity. Outpace is a lookup client with no
/// routing table, so the closest thing to one is [`DhtStatus::cached_nodes`]: recently
/// answering nodes kept for the dead-end recovery round.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DhtStatus {
    /// Mainline walks (peer lookups, announces, BEP-44 items) started since launch.
    pub lookups_started: u64,
    /// Mainline walks running right now.
    pub lookups_in_flight: usize,
    pub bootstrap: BootstrapState,
    /// Unix seconds of the last correlated reply from any node.
    pub last_response_unix: Option<u64>,
    /// Unix seconds of the last reply that carried peers or an accepted BEP-44 item.
    pub last_success_unix: Option<u64>,
    /// Recently answering nodes kept as a fallback: up to 8 per walk, at most 32, from the
    /// last 15 minutes, routers excluded. Not a count of every node that answered.
    pub cached_nodes: usize,
}

/// The process's mainline DHT status. Cheap: a few atomic loads and a brief lock on the
/// 32-entry node cache, which walks touch only at their end and in the recovery round.
pub fn status() -> DhtStatus {
    let cache = NodeCache::global();
    cache.stats.snapshot(cache.fresh_len(Instant::now()))
}

/// The answering nodes one walk hands to the [`NodeCache`]: those that returned peers first,
/// as they sit in a populated part of the DHT, then the rest. Bootstrap routers are left out,
/// since the recovery round asks them anyway.
/// How many answering nodes of each kind one walk keeps as cache candidates: the per-walk
/// limit plus every bootstrap address a walk can seed.
const ANSWERED_CANDIDATES: usize =
    NODE_CACHE_PER_WALK + BOOTSTRAP.len() * MAX_BOOTSTRAP_ADDRS_PER_HOST;

/// Each node keeps the time its reply arrived, not the time the walk ended.
#[derive(Default)]
struct Answered {
    with_peers: Vec<(SocketAddrV4, Instant)>,
    without_peers: Vec<(SocketAddrV4, Instant)>,
}

impl Answered {
    fn note(&mut self, addr: SocketAddrV4, had_peers: bool, at: Instant) {
        let list = if had_peers {
            &mut self.with_peers
        } else {
            &mut self.without_peers
        };
        // Room for every bootstrap address on top of the per-walk limit: a router can be
        // noted here before its own lookup finishes, and is filtered out only at the end.
        if list.len() < ANSWERED_CANDIDATES && !list.iter().any(|(known, _)| *known == addr) {
            list.push((addr, at));
        }
    }

    /// Up to [`NODE_CACHE_PER_WALK`] candidates, those with peers first, after dropping any
    /// `skip` rejects, so a filtered-out router never costs a real responder its place.
    fn into_preferred_first(
        self,
        skip: impl Fn(&SocketAddrV4) -> bool,
    ) -> Vec<(SocketAddrV4, Instant)> {
        let mut out: Vec<(SocketAddrV4, Instant)> = Vec::with_capacity(NODE_CACHE_PER_WALK);
        for (addr, at) in self.with_peers.into_iter().chain(self.without_peers) {
            if out.len() == NODE_CACHE_PER_WALK {
                break;
            }
            if !skip(&addr) && !out.iter().any(|(known, _)| *known == addr) {
                out.push((addr, at));
            }
        }
        out
    }
}

/// Which addresses the recovery round asks, at most [`MAX_ACTIVE`]. Every bootstrap router
/// is asked exactly as in the #494 round, in the same order; remembered nodes only take
/// the slots the routers leave free, so a stale entry can never displace a router.
fn recovery_targets(
    bootstraps: &[BootstrapNode],
    cached: Vec<SocketAddrV4>,
) -> Vec<(SocketAddrV4, RecoveryQuery)> {
    let mut out: Vec<(SocketAddrV4, RecoveryQuery)> = bootstraps
        .iter()
        .take(MAX_ACTIVE)
        .map(|node| {
            let query = if node.answered {
                RecoveryQuery::FindNode
            } else {
                RecoveryQuery::GetPeers
            };
            (node.addr, query)
        })
        .collect();
    for addr in cached {
        if out.len() == MAX_ACTIVE {
            break;
        }
        if !out.iter().any(|(known, _)| *known == addr) {
            out.push((addr, RecoveryQuery::GetPeers));
        }
    }
    out
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RecoveryQuery {
    GetPeers,
    FindNode,
}

#[allow(clippy::too_many_arguments)]
async fn dht_walk_owned<R: Into<WalkStep>>(
    infohash: &[u8; 20],
    deadline: Instant,
    sock: &UdpSocket,
    mut frontier: BTreeMap<[u8; 20], SocketAddrV4>,
    mut bootstraps: Vec<BootstrapNode>,
    mut lookups: BootstrapLookups,
    cache: Option<&NodeCache>,
    max_queries: usize,
    lookup: LookupQuery,
    filter_non_global: bool,
    mut on_response: impl FnMut(SocketAddrV4, &GetPeersResponse) -> R,
) -> DhtWalkMetrics {
    let node_id = session_node_id();
    let mut answered = Answered::default();
    let mut metrics = DhtWalkMetrics {
        bootstrap_seeded: frontier.len(),
        ..Default::default()
    };
    // Peers harvested when the recovery round started; `None` until it runs. One round per
    // walk bounds its extra traffic to one datagram per bootstrap address.
    let mut recovery_started_at: Option<usize> = None;

    let mut queried: HashSet<SocketAddrV4> = HashSet::new();
    // Every source of a correlated, well-formed reply, bounded by the queries sent.
    let mut responded: HashSet<SocketAddrV4> = HashSet::new();
    // Public DHT UDP is untrusted, so a reply is only trusted if it arrives from the exact node
    // we asked and echoes the exact transaction id we generated for that query.
    let mut inflight: HashMap<SocketAddrV4, Inflight> = HashMap::new();
    // Monotonic per-walk counter → a distinct 2-byte transaction id for every outbound query.
    let mut next_txid: u16 = 0;
    let mut buf = [0u8; 2048];
    let tokio_deadline = tokio::time::Instant::from_std(deadline);
    let stats = cache.map(|cache| &cache.stats);
    let _lookup = stats.map(DhtStats::begin);
    crate::alog!("[dht] seeded {} bootstrap node(s)", frontier.len());

    // Paced by responses (#384): keep up to MAX_ACTIVE queries outstanding, sending the next
    // closest node as soon as a correlated reply or a slot timeout frees a slot, instead of
    // waiting out a fixed window per batch. A `fallback` proxy switch mid-walk stops it:
    // nothing more goes out directly.
    'walk: while Instant::now() < deadline && crate::proxy::active().is_none() {
        while let Some(result) = lookups.try_join_next() {
            add_bootstrap(
                result,
                &mut frontier,
                &mut bootstraps,
                &responded,
                &mut metrics,
            );
        }
        let now = Instant::now();
        for query in inflight.values_mut() {
            if query.active && query.release <= now {
                query.active = false;
                if !query.heard {
                    metrics.timeouts += 1;
                }
            }
        }
        // Drop expired entries so a stale (source, txid) can't be matched by a much later
        // packet: an unanswered query is abandoned, not left open for the whole walk.
        inflight.retain(|_, query| query.expires > now);

        let mut active = inflight.values().filter(|query| query.active).count();
        while active < MAX_ACTIVE {
            if metrics.nodes_queried - metrics.recovery_queries >= max_queries {
                metrics.query_cap_reached = true;
                break;
            }
            let Some(addr) = frontier
                .values()
                .find(|addr| !queried.contains(*addr))
                .copied()
            else {
                break;
            };
            queried.insert(addr);
            let txid = next_txid.to_be_bytes();
            next_txid = next_txid.wrapping_add(1);
            let query = lookup.build(&node_id, infohash, &txid);
            let sent =
                tokio::time::timeout_at(tokio_deadline, sock.send_to(&query, SocketAddr::V4(addr)))
                    .await
                    .is_ok_and(|sent| sent.is_ok());
            if sent {
                metrics.nodes_queried += 1;
                let sent_at = Instant::now();
                inflight.insert(addr, Inflight::sent(txid, sent_at));
                active += 1;
            }
        }

        if active == 0
            && lookups.is_empty()
            && !metrics.query_cap_reached
            && recovery_started_at.is_none()
            && match lookup {
                LookupQuery::GetPeers => metrics.peers_discovered == 0,
                LookupQuery::GetItem { .. } => metrics.items_accepted == 0,
            }
        {
            // The frontier ran dry inside the budget without a single peer, usually because
            // the routers' first referrals were all silent (#494). Once per walk, ask every
            // bootstrap address again: a fresh `get_peers` where the first query got no
            // answer, and a random-target `find_node` where it did, for a different set of
            // nodes. A walk that already holds peers ends as before: on a sparse swarm the
            // round found nothing new and only made the walk longer. `peers_discovered` only
            // counts correlated replies, so spoofed traffic can neither start nor suppress
            // the round. `dht_announce_peer` walks follow the same rule; they run in the
            // background, so the extra round costs them nothing visible. A BEP-44 item walk
            // counts items its callback verified and kept instead of peers: an unverified
            // `r.v` is no progress, so it cannot suppress the round either.
            //
            // Nodes that answered earlier walks (#522) join the round, so a network where
            // the routers are slow or unreachable still has somewhere live to restart from.
            // Nodes this walk already asked are skipped: their answer led here.
            recovery_started_at = Some(metrics.peers_discovered);
            let queried_before = queried.len();
            let cached = cache.map_or_else(Vec::new, |cache| {
                cache.fresh(Instant::now(), NODE_CACHE_PER_WALK, |addr| {
                    queried.contains(addr) || bootstraps.iter().any(|node| node.addr == *addr)
                })
            });
            for (addr, kind) in recovery_targets(&bootstraps, cached) {
                if Instant::now() >= deadline {
                    break;
                }
                let txid = next_txid.to_be_bytes();
                next_txid = next_txid.wrapping_add(1);
                let query = match kind {
                    RecoveryQuery::FindNode => build_find_node(&node_id, &rand::random(), &txid),
                    RecoveryQuery::GetPeers => lookup.build(&node_id, infohash, &txid),
                };
                let sent = tokio::time::timeout_at(
                    tokio_deadline,
                    sock.send_to(&query, SocketAddr::V4(addr)),
                )
                .await
                .is_ok_and(|sent| sent.is_ok());
                if sent {
                    metrics.nodes_queried += 1;
                    metrics.recovery_queries += 1;
                    queried.insert(addr);
                    let sent_at = Instant::now();
                    // Replaces the first query's entry, whose slot was already released: a
                    // late reply to the old txid is now uncorrelated, and only the fresh txid
                    // from this exact address is accepted.
                    inflight.insert(addr, Inflight::sent(txid, sent_at));
                    active += 1;
                }
            }
            if active > 0 {
                crate::alog!(
                    "[dht] frontier dry with no peers after queried={}: recovery round sent {}",
                    queried_before,
                    metrics.recovery_queries
                );
            }
        }
        if active == 0 && metrics.query_cap_reached {
            // The query cap is spent and every slot has been answered or released: nothing
            // more will go out, so a pending bootstrap lookup cannot help either.
            crate::alog!("[dht] query cap reached: queried={}", queried.len());
            break;
        }
        if active == 0 && lookups.is_empty() {
            // Nothing left to ask and nothing outstanding that could add to the frontier.
            metrics.frontier_exhausted = true;
            crate::alog!("[dht] frontier exhausted: queried={}", queried.len());
            break;
        }
        // Wake for the next slot release so a silent node can't hold its slot past it.
        let wake = inflight
            .values()
            .filter(|query| query.active)
            .map(|query| query.release)
            .min()
            .map_or(deadline, |release| release.min(deadline));

        let received = tokio::select! {
            result = lookups.join_next(), if !lookups.is_empty() => {
                if let Some(result) = result {
                    add_bootstrap(
                result,
                &mut frontier,
                &mut bootstraps,
                &responded,
                &mut metrics,
            );
                }
                continue;
            }
            received = sock.recv_from(&mut buf) => received,
            _ = tokio::time::sleep_until(tokio::time::Instant::from_std(wake)) => continue,
        };
        // A receive error (e.g. an ICMP reset some platforms surface on unconnected UDP)
        // consumes one event and the walk carries on.
        let Ok((n, SocketAddr::V4(src))) = received else {
            continue;
        };
        let Some(mut resp) = parse_response(&buf[..n]) else {
            // Rejected before correlation: either a node's KRPC error or genuinely
            // malformed/hostile traffic. Bucket the two apart for diagnostics.
            let error_txid = krpc_error_txid(&buf[..n]);
            if let Some(query) = inflight.get_mut(&src) {
                query.heard = true;
                // A KRPC error that echoes this query's transaction is the node's final word:
                // close the query so it no longer holds a slot. Anything else from this source
                // (malformed, or an error for another transaction) could be spoofed, so the
                // query stays open for a genuine reply.
                if error_txid.as_deref() == Some(query.txid.as_slice())
                    && query.expires > Instant::now()
                {
                    inflight.remove(&src);
                }
            }
            if error_txid.is_some() {
                metrics.krpc_errors += 1;
            } else {
                metrics.malformed_responses += 1;
            }
            continue;
        };
        // Correlate: only accept a reply whose (source, txid) matches an outstanding query.
        // Removing the entry also means a duplicate/replayed packet for the same query is not
        // processed twice. Unmatched packets never free a slot, so spoofed traffic can't
        // speed the walk up or cut it short.
        // The expiry is re-checked here because `retain` only runs when the loop wakes, and a
        // packet can land after `expires` but before the next wake.
        match inflight.get_mut(&src) {
            Some(query) if resp.txid == query.txid && query.expires > Instant::now() => {
                inflight.remove(&src);
            }
            Some(query) => {
                query.heard = true;
                metrics.uncorrelated_responses += 1;
                continue;
            }
            None => {
                metrics.uncorrelated_responses += 1;
                continue;
            }
        }
        metrics.valid_responses += 1;
        responded.insert(src);
        if filter_non_global {
            // Before anything reads the reply: an address that is never used must neither
            // count as a result, which would skip the recovery round, nor keep an announce
            // waiting for a closer node.
            let allowed = |addr: &SocketAddrV4| {
                crate::live_session::warm_peers::endpoint_allowed(*addr, false)
            };
            resp.nodes.retain(|(_, addr)| allowed(addr));
            resp.peers.retain(allowed);
        }
        if let Some(node) = bootstraps.iter_mut().find(|node| node.addr == src) {
            node.answered = true;
            if let Some(stats) = stats {
                stats.set_bootstrap(BootstrapState::Ok);
            }
        } else {
            answered.note(src, !resp.peers.is_empty(), Instant::now());
        }
        metrics.peers_discovered += resp.peers.len();
        metrics.nodes_discovered += resp.nodes.len();
        metrics.items_discovered += usize::from(resp.item.is_some());
        for (id, addr) in &resp.nodes {
            frontier.entry(distance(id, infohash)).or_insert(*addr);
        }
        // Cap frontier growth: keep the 64 closest.
        while frontier.len() > 64 {
            let last = *frontier.keys().next_back().unwrap();
            frontier.remove(&last);
        }
        let step: WalkStep = on_response(src, &resp).into();
        metrics.items_accepted += usize::from(step.accepted);
        if let Some(stats) = stats {
            stats.note_response(!resp.peers.is_empty() || step.accepted);
        }
        if step.stop {
            break 'walk;
        }
    }

    if let Some(before) = recovery_started_at {
        metrics.recovery_peers = metrics.peers_discovered - before;
    }
    // A walk the proxy cut short says nothing about the routers.
    if let Some(stats) = stats.filter(|_| crate::proxy::active().is_none()) {
        // A walk that ran to its end gives the verdict; a router answer already set `Ok`.
        if !bootstraps.iter().any(|node| node.answered) {
            stats.set_bootstrap(if metrics.bootstrap_seeded == 0 {
                BootstrapState::Unresolved
            } else {
                BootstrapState::Unanswered
            });
        }
    }
    if let Some(cache) = cache {
        // A router can answer as a referral before its own lookup finishes and be noted
        // here; the recovery round asks routers anyway, so it takes no cache slot.
        let entries =
            answered.into_preferred_first(|addr| bootstraps.iter().any(|node| node.addr == *addr));
        cache.record_answered(&entries);
    }
    crate::alog!(
        "[dht] walk done: seeded={} queried={} valid={} peers={} nodes={} items={} malformed={} \
         krpc_err={} uncorrelated={} timeouts={} recovery_queries={} recovery_peers={} \
         frontier_exhausted={} query_cap_reached={}",
        metrics.bootstrap_seeded,
        metrics.nodes_queried,
        metrics.valid_responses,
        metrics.peers_discovered,
        metrics.nodes_discovered,
        metrics.items_discovered,
        metrics.malformed_responses,
        metrics.krpc_errors,
        metrics.uncorrelated_responses,
        metrics.timeouts,
        metrics.recovery_queries,
        metrics.recovery_peers,
        metrics.frontier_exhausted,
        metrics.query_cap_reached,
    );
    metrics
}

/// Iterative `get_peers` toward `infohash`, bounded by `budget`. Returns discovered peers.
pub async fn dht_get_peers(infohash: &[u8; 20], budget: Duration) -> Vec<SocketAddrV4> {
    dht_get_peers_with_target(infohash, budget, DHT_PEER_TARGET).await
}

pub async fn dht_get_peers_with_target(
    infohash: &[u8; 20],
    budget: Duration,
    peer_target: usize,
) -> Vec<SocketAddrV4> {
    dht_get_peers_incremental(infohash, budget, peer_target, |_| true).await
}

/// Publish each unique peer immediately after its source/transaction correlation succeeds.
/// Returning false from the observer cancels further harvesting. The complete set remains
/// available to aggregate callers; at most 1024 addresses are retained per walk.
pub async fn dht_get_peers_incremental(
    infohash: &[u8; 20],
    budget: Duration,
    peer_target: usize,
    mut on_peer: impl FnMut(SocketAddrV4) -> bool,
) -> Vec<SocketAddrV4> {
    // No proxied DHT transport: skip rather than leak lookups around the proxy.
    if crate::proxy::skip_dht() {
        return Vec::new();
    }
    let Ok(sock) = UdpSocket::bind("0.0.0.0:0").await else {
        return Vec::new();
    };
    let mut peers = BTreeSet::new();
    dht_walk(infohash, budget, &sock, |_src, response| {
        collect_response_peers(response, &mut peers, peer_target, &mut on_peer)
    })
    .await;
    peers.into_iter().collect()
}

fn collect_response_peers(
    response: &GetPeersResponse,
    peers: &mut BTreeSet<SocketAddrV4>,
    target: usize,
    on_peer: &mut impl FnMut(SocketAddrV4) -> bool,
) -> bool {
    for &peer in &response.peers {
        if peers.len() >= 1024 {
            return true;
        }
        if peers.insert(peer) && !on_peer(peer) {
            return true;
        }
    }
    peers.len() >= target.max(1)
}

#[cfg(test)]
async fn dht_get_peers_from_seeds(
    infohash: &[u8; 20],
    budget: Duration,
    target: usize,
    seeds: Vec<SocketAddrV4>,
) -> Vec<SocketAddrV4> {
    dht_peers_from_seeds_with_observer(infohash, budget, target, seeds, |_| true).await
}

#[cfg(test)]
async fn dht_peers_from_seeds_with_observer(
    infohash: &[u8; 20],
    budget: Duration,
    target: usize,
    seeds: Vec<SocketAddrV4>,
    mut observer: impl FnMut(SocketAddrV4) -> bool,
) -> Vec<SocketAddrV4> {
    let Ok(socket) = UdpSocket::bind("0.0.0.0:0").await else {
        return Vec::new();
    };
    let mut peers = BTreeSet::new();
    dht_walk_from_seeds(infohash, budget, &socket, seeds, |_, response| {
        collect_response_peers(response, &mut peers, target, &mut observer)
    })
    .await;
    peers.into_iter().collect()
}

#[cfg(test)]
async fn dht_stream_from_seeds(
    infohash: &[u8; 20],
    budget: Duration,
    target: usize,
    seeds: Vec<SocketAddrV4>,
    peers: tokio::sync::mpsc::Sender<SocketAddrV4>,
) {
    dht_peers_from_seeds_with_observer(infohash, budget, target, seeds, |peer| {
        peers.try_send(peer).is_ok()
    })
    .await;
}

/// How many nodes a self-announce writes to: the BEP-5 bucket size. A searcher's `get_peers`
/// lookup ends at the nodes closest to the infohash, so those are the ones that must store us.
const ANNOUNCE_FANOUT: usize = 8;

/// Referred nodes an announce walk remembers as possibly closer than its current
/// [`ANNOUNCE_FANOUT`] closest, matching the walk's 64-node frontier.
const ANNOUNCE_PENDING_CAP: usize = 64;

/// The nodes a self-announce writes to, gathered over a converging `get_peers` walk: the
/// [`ANNOUNCE_FANOUT`] closest responders that handed out a token, by XOR distance of their
/// node id (`r.id`) to the infohash, and the referred nodes not yet heard from that could
/// still displace one of them.
/// A referred node: its distance from the target and the endpoint it was referred at. A reply
/// discharges a referral only from that endpoint, so a node claiming another's id cannot.
type Referral = ([u8; 20], SocketAddrV4);

struct AnnounceTargets {
    target: [u8; 20],
    closest: BTreeMap<[u8; 20], (SocketAddrV4, Vec<u8>)>,
    /// Nodes referred in `r.nodes` that have not answered yet, the closest
    /// [`ANNOUNCE_PENDING_CAP`] of them.
    pending: BTreeSet<Referral>,
    /// Referrals the cap pushed out of `pending`, the closest [`ANNOUNCE_PENDING_CAP`] of them.
    /// An eviction cannot prove a node won't answer, so each stays until that node answers.
    evicted: BTreeSet<Referral>,
    /// Lower bound on referrals pushed out of `evicted` too; kept for the rest of the walk.
    evicted_floor: Option<[u8; 20]>,
    /// Nodes that answered; bounded by the walk's query cap.
    answered: HashSet<Referral>,
}

impl AnnounceTargets {
    fn new(target: [u8; 20]) -> Self {
        AnnounceTargets {
            target,
            closest: BTreeMap::new(),
            pending: BTreeSet::new(),
            evicted: BTreeSet::new(),
            evicted_floor: None,
            answered: HashSet::new(),
        }
    }

    /// Note one correlated reply. Returns `true` once the closest set is settled: it holds
    /// [`ANNOUNCE_FANOUT`] token holders and no referred node closer than the farthest of
    /// them is still unanswered, so no reply still to come can change it. A closer node that
    /// stays silent keeps the walk going until its frontier runs dry, its query cap or its
    /// budget, the same end a BEP-44 `put` walk has.
    fn note(&mut self, src: SocketAddrV4, resp: &GetPeersResponse) -> bool {
        if let Some(id) = resp.id {
            let d = distance(&id, &self.target);
            let referral = (d, src);
            self.answered.insert(referral);
            self.pending.remove(&referral);
            self.evicted.remove(&referral);
            if let Some(token) = &resp.token {
                self.closest
                    .entry(d)
                    .or_insert_with(|| (src, token.clone()));
                while self.closest.len() > ANNOUNCE_FANOUT {
                    self.closest.pop_last();
                }
            }
        }
        for &(id, addr) in &resp.nodes {
            let referral = (distance(&id, &self.target), addr);
            if !self.answered.contains(&referral) {
                self.pending.insert(referral);
            }
        }
        self.trim_pending();
        self.settled()
    }

    fn trim_pending(&mut self) {
        while self.pending.len() > ANNOUNCE_PENDING_CAP {
            let evicted = self.pending.pop_last().expect("pending exceeds its cap");
            self.evicted.insert(evicted);
        }
        while self.evicted.len() > ANNOUNCE_PENDING_CAP {
            let (d, _) = self.evicted.pop_last().expect("evicted exceeds its cap");
            self.evicted_floor = Some(self.evicted_floor.map_or(d, |floor| floor.min(d)));
        }
    }

    fn settled(&self) -> bool {
        if self.closest.len() < ANNOUNCE_FANOUT {
            return false;
        }
        let Some(farthest) = self.closest.keys().next_back() else {
            return false;
        };
        let beyond = |set: &BTreeSet<Referral>| set.first().is_none_or(|(d, _)| d > farthest);
        beyond(&self.pending)
            && beyond(&self.evicted)
            && self
                .evicted_floor
                .as_ref()
                .is_none_or(|floor| floor > farthest)
    }
}

/// The DHT half of self-announcement (BEP-5's `announce_peer`). Walks toward `infohash` like
/// `dht_get_peers`, but lets the lookup converge instead of stopping at the first nodes that
/// answer: it keeps the 8 (`ANNOUNCE_FANOUT`) closest nodes, by XOR distance, that handed us a
/// `get_peers` token (required, since a node only accepts an announce echoing a token it
/// issued), and sends each of them `announce_peer` for our `peer_port`. Those are the nodes a
/// searcher's lookup ends at; nodes that merely answered early, near the bootstrap routers,
/// are rarely asked by anyone looking for the infohash. Makes outpace discoverable via the
/// DHT, not just via trackers (`announce_seeder`).
///
/// Best-effort and fire-and-forget by nature (DHT is UDP): returns how many `announce_peer`
/// queries were sent, not a delivery/propagation guarantee.
pub async fn dht_announce_peer(infohash: &[u8; 20], peer_port: u16, budget: Duration) -> usize {
    dht_announce_peer_if(infohash, peer_port, budget, || true).await
}

/// Like [`dht_announce_peer`], but rechecks `still_current` immediately before sending
/// `announce_peer` packets after the `get_peers` walk finishes, skipping sends when the
/// advertised peer port changed or was withdrawn mid-walk (#856).
pub async fn dht_announce_peer_if<F>(
    infohash: &[u8; 20],
    peer_port: u16,
    budget: Duration,
    still_current: F,
) -> usize
where
    F: Fn() -> bool,
{
    announce_peer_from(
        item::Nodes::Mainline,
        infohash,
        peer_port,
        budget,
        still_current,
    )
    .await
}

async fn announce_peer_from<F>(
    start: item::Nodes,
    infohash: &[u8; 20],
    peer_port: u16,
    budget: Duration,
    still_current: F,
) -> usize
where
    F: Fn() -> bool,
{
    if crate::proxy::skip_dht() || !still_current() {
        return 0;
    }
    let sock = match UdpSocket::bind("0.0.0.0:0").await {
        Ok(s) => s,
        Err(_) => return 0,
    };

    // Harvest (node, token) pairs during the walk; the actual announce send happens after,
    // back in async context (the walk's per-response callback is synchronous).
    let mut targets = AnnounceTargets::new(*infohash);
    item::walk(
        start,
        LookupQuery::GetPeers,
        infohash,
        budget,
        &sock,
        |src, resp| targets.note(src, resp).into(),
    )
    .await;
    if crate::proxy::active().is_some() || !still_current() {
        return 0;
    }

    let node_id = session_node_id();
    let mut announced = 0usize;
    for (i, (addr, token)) in targets.closest.values().enumerate() {
        if !still_current() {
            break;
        }
        let txid = (i as u16).to_be_bytes();
        let q = build_announce_peer(&node_id, infohash, peer_port, token, &txid);
        if sock.send_to(&q, SocketAddr::V4(*addr)).await.is_ok() {
            announced += 1;
        }
    }
    announced
}

#[cfg(test)]
mod tests;

#[cfg(all(test, target_os = "linux"))]
mod comparison;

pub mod item;
