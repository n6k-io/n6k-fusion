//! A provider whose transactions a test puts something of its own around.

use std::sync::Arc;

use async_trait::async_trait;
use n6k_fusion_protocol::limits::DatabaseLimits;
use n6k_fusion_protocol::provider::{
    Commits, Context, Error, GrantSpec, Problems, Provider, RpcSignature, Supported, Supports, Table, Transaction,
    Unbound, Unservable,
};

/// `inner`, each transaction of which is what `over` makes of it.
pub struct Wrapped<F> {
    pub inner: Arc<dyn Provider>,
    pub commits: Commits,
    pub over: Arc<F>,
    /// Relations, functions and types it answers no to, whatever `inner` does.
    pub lacks: &'static [&'static str],
}

impl<F: Fn(Box<dyn Transaction>) -> Box<dyn Transaction> + Send + Sync + 'static> Wrapped<F> {
    pub fn provider(inner: Arc<dyn Provider>, commits: Commits, over: F) -> Arc<dyn Provider> {
        Self::lacking(inner, commits, &[], over)
    }

    pub fn lacking(
        inner: Arc<dyn Provider>,
        commits: Commits,
        lacks: &'static [&'static str],
        over: F,
    ) -> Arc<dyn Provider> {
        Arc::new(Self { inner, commits, over: Arc::new(over), lacks })
    }
}

#[async_trait]
impl<F: Fn(Box<dyn Transaction>) -> Box<dyn Transaction> + Send + Sync + 'static> Provider for Wrapped<F> {
    fn tables(&self) -> Vec<Table> {
        self.inner.tables()
    }

    fn unservable(&self) -> Vec<Unservable> {
        self.inner.unservable()
    }

    async fn set_grants(&self, grants: Vec<GrantSpec>) -> Result<Problems, Error> {
        self.inner.set_grants(grants).await
    }

    fn rpcs(&self) -> Vec<RpcSignature> {
        self.inner.rpcs()
    }

    async fn supports(&self, asked: &Supports) -> Supported {
        let mut supported = self.inner.supports(asked).await;
        let Supported { relations, functions, types } = &mut supported;
        for (asked, answers) in [(&asked.relations, relations), (&asked.functions, functions), (&asked.types, types)] {
            for (name, answer) in asked.iter().zip(answers) {
                *answer &= !self.lacks.contains(&name.as_str());
            }
        }
        supported
    }

    fn commits(&self) -> Commits {
        self.commits
    }

    fn limits(&self) -> Vec<Arc<DatabaseLimits>> {
        self.inner.limits()
    }

    fn bind(&self, context: &Context) -> Result<Option<Arc<dyn Provider>>, Unbound> {
        let (commits, over, lacks) = (self.commits, Arc::clone(&self.over), self.lacks);
        Ok(self.inner.bind(context)?.map(|inner| Arc::new(Self { inner, commits, over, lacks }) as _))
    }

    async fn reopened(&self) -> Result<Option<(Arc<dyn Provider>, Problems)>, Error> {
        Ok(None)
    }

    async fn begin(&self, single_read: bool) -> Result<Box<dyn Transaction>, Error> {
        Ok((self.over)(self.inner.begin(single_read).await?))
    }
}
