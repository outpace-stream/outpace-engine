//! Shared in-memory fixtures for `SeederSession` serve tests.

use super::{SeederSession, ServeCoordinator};
use crate::store::PieceStore;
use ace_peer::session::PeerSession;
use ace_peer::Result;
use ace_wire::identity::Identity;
use std::future::Future;
use std::sync::Arc;
use tokio::io::DuplexStream;
use tokio::sync::Mutex;

/// Duplex capacity used by the live serve tests.
const LIVE_DUPLEX_CAPACITY: usize = 64 * 1024;

/// A `SeederSession::serve` run over one end of an in-memory duplex.
pub(super) struct ServeDuplex {
    pub(super) capacity: usize,
    pub(super) store: Option<Arc<Mutex<PieceStore>>>,
    pub(super) metadata: Option<Arc<Vec<u8>>>,
    pub(super) identity: Identity,
    pub(super) peer_ip: [u8; 4],
    pub(super) coordinator: Option<Arc<ServeCoordinator>>,
    /// Persisted piece a resumed broadcast advertises while its store is still empty.
    pub(super) broadcast_start: Option<u64>,
}

impl ServeDuplex {
    /// A live seeder serving `store` from `127.0.0.1` without a coordinator.
    pub(super) fn live(store: Arc<Mutex<PieceStore>>) -> Self {
        Self::new(Some(store))
    }

    /// The live defaults with an optional store, for storeless legacy serve tests.
    pub(super) fn new(store: Option<Arc<Mutex<PieceStore>>>) -> Self {
        Self {
            capacity: LIVE_DUPLEX_CAPACITY,
            store,
            metadata: None,
            identity: Identity::generate(),
            peer_ip: [127, 0, 0, 1],
            coordinator: None,
            broadcast_start: None,
        }
    }

    /// Open the duplex and return the client end plus the unspawned serve loop, so each test
    /// keeps control over task spawn order and how it waits for or aborts the loop.
    pub(super) fn open(
        self,
    ) -> (
        DuplexStream,
        impl Future<Output = Result<()>> + Send + 'static,
    ) {
        let (client, server) = tokio::io::duplex(self.capacity);
        let serve = async move {
            let mut session = PeerSession::new(server);
            SeederSession::serve_with_start(
                &mut session,
                self.store,
                self.metadata,
                self.broadcast_start,
                [0u8; 8],
                &self.identity,
                self.peer_ip,
                self.coordinator,
            )
            .await
        };
        (client, serve)
    }
}
