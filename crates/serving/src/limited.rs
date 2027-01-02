//! A provider whose statements are limited.

use std::sync::Arc;

use async_trait::async_trait;
use n6k_fusion_protocol::limits::{DatabaseLimits, distinct};
use n6k_fusion_protocol::provider::{
    Commits, Context, Error, GrantSpec, Problems, Provider, RpcSignature, Supported, Supports, Table, Transaction,
    Unbound, Unservable,
};

/// `of`, and what is bound or opened again of it, under `limits` too.
pub struct Limited {
    pub of: Arc<dyn Provider>,
    pub limits: Arc<DatabaseLimits>,
}

impl Limited {
    fn over(&self, of: Arc<dyn Provider>) -> Arc<dyn Provider> {
        Arc::new(Self { of, limits: Arc::clone(&self.limits) })
    }
}

#[async_trait]
impl Provider for Limited {
    fn tables(&self) -> Vec<Table> {
        self.of.tables()
    }

    fn unservable(&self) -> Vec<Unservable> {
        self.of.unservable()
    }

    async fn set_grants(&self, grants: Vec<GrantSpec>) -> Result<Problems, Error> {
        self.of.set_grants(grants).await
    }

    fn rpcs(&self) -> Vec<RpcSignature> {
        self.of.rpcs()
    }

    async fn supports(&self, asked: &Supports) -> Supported {
        self.of.supports(asked).await
    }

    fn commits(&self) -> Commits {
        self.of.commits()
    }

    fn limits(&self) -> Vec<Arc<DatabaseLimits>> {
        distinct([Arc::clone(&self.limits)].into_iter().chain(self.of.limits()))
    }

    fn bind(&self, context: &Context) -> Result<Option<Arc<dyn Provider>>, Unbound> {
        Ok(self.of.bind(context)?.map(|bound| self.over(bound)))
    }

    async fn reopened(&self) -> Result<Option<(Arc<dyn Provider>, Problems)>, Error> {
        Ok(self.of.reopened().await?.map(|(now, problems)| (self.over(now), problems)))
    }

    async fn begin(&self, single_read: bool) -> Result<Box<dyn Transaction>, Error> {
        self.of.begin(single_read).await
    }
}
