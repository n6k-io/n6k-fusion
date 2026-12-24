//! A server in this process, joined to without a network.

use std::sync::Arc;

use async_trait::async_trait;
use n6k_fusion_crossing::connection::Connection;
use n6k_fusion_crossing::served::Served;
use n6k_fusion_protocol::provider::Provider;
use n6k_fusion_provider_n6k::{Dial, N6kProvider, Remote, Wire};
use n6k_fusion_scan::Scanned;
use n6k_fusion_testing::contract;
use n6k_fusion_testing::memory::{Memory, Row, everything};
use n6k_fusion_testing::serving;
use tokio::runtime::Handle;
use tokio::sync::mpsc::unbounded_channel;

pub struct Here(pub Arc<Served>);

#[async_trait]
impl Dial for Here {
    async fn dial(&self) -> Result<Wire, String> {
        let (send, mut inbound) = unbounded_channel::<Vec<u8>>();
        let (replies, receive) = unbounded_channel();
        let (outbound, mut later) = unbounded_channel();
        let mut connection = Connection::new(Arc::clone(&self.0), Default::default(), Handle::current(), outbound);
        tokio::spawn(async move {
            loop {
                let frames = tokio::select! {
                    frame = inbound.recv() => match frame.map(|frame| connection.receive(&frame)) {
                        Some(Ok(frames)) => frames,
                        Some(Err(_)) | None => return,
                    },
                    Some(sent) = later.recv() => vec![sent.bytes.clone()],
                };
                for frame in frames {
                    let _ = replies.send(Ok(frame));
                }
            }
        });
        Ok(Wire { send, receive })
    }
}

/// Nothing of which is granted here.
pub async fn opened(served: Arc<Served>, catalog: &str) -> Arc<N6kProvider> {
    Arc::new(N6kProvider::open(&Remote::new(Here(served), ""), catalog).await.unwrap())
}

/// All that the remote shows.
pub async fn open_to_all(served: Arc<Served>, catalog: &str) -> Arc<N6kProvider> {
    let provider = opened(served, catalog).await;
    assert_eq!(provider.set_grants(everything()).await.unwrap(), []);
    provider
}

pub struct OfRemote(Arc<Memory>);

impl contract::Provider for OfRemote {
    const VERBS: &[&str] = &["select", "insert", "update", "delete"];

    async fn make(rows: &[Row]) -> Self {
        Self(Arc::new(Memory::new(rows)))
    }

    /// The remote's.
    fn provider(&self) -> Arc<dyn Provider> {
        Arc::new(Scanned::new(Arc::clone(&self.0) as _))
    }

    fn served(&self, provider: Arc<dyn Provider>) -> Arc<dyn Provider> {
        let opening = open_to_all(serving([("remote", provider)]), "remote");
        tokio::task::block_in_place(|| Handle::current().block_on(opening))
    }

    async fn stored(&self) -> Vec<Row> {
        self.0.stored()
    }
}
