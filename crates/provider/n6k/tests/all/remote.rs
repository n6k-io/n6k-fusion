//! A server in this process, joined to without a network.

use std::sync::Arc;

use async_trait::async_trait;
use n6k_fusion_core::context::Context;
use n6k_fusion_core::database::Database;
use n6k_fusion_crossing::connection::Connection;
use n6k_fusion_crossing::served::Served;
use n6k_fusion_provider_n6k::{Dial, N6kDatabase, Remote, Wire};
use n6k_fusion_testing::contract::Provider;
use n6k_fusion_testing::memory::{Memory, Row};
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
        let mut connection = Connection::new(Arc::clone(&self.0), Context::default(), Handle::current(), outbound);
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

pub async fn opened(served: Arc<Served>, catalog: &str) -> Arc<N6kDatabase> {
    Arc::new(N6kDatabase::open(&Remote::new(Here(served), ""), catalog).await.unwrap().0)
}

pub struct OfRemote {
    memory: Arc<Memory>,
    here: Arc<N6kDatabase>,
}

impl Provider for OfRemote {
    async fn make(rows: &[Row]) -> Self {
        let memory = Arc::new(Memory::new(rows));
        let here = opened(serving([("remote", Arc::clone(&memory) as _)]), "remote").await;
        Self { memory, here }
    }

    fn database(&self) -> Arc<dyn Database> {
        Arc::clone(&self.here) as _
    }

    async fn stored(&self) -> Vec<Row> {
        self.memory.stored()
    }
}
