use std::fmt::{self, Debug, Display};
use std::ops::Range;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt;
use futures::stream::{self, BoxStream};
use object_store::path::Path;
use object_store::{
    CopyOptions, Error, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};

/// Files reached over a network, only read.
#[async_trait]
pub trait Remote: Debug + Send + Sync + 'static {
    const NAME: &'static str;

    async fn head(&self, location: &Path) -> Result<ObjectMeta>;

    /// The bytes of `range`, or all of them.
    async fn fetch(&self, location: &Path, range: Option<Range<u64>>) -> Result<Bytes>;

    /// The files under `prefix`, at any depth if `deep`; and if not, the directories right under it.
    async fn list(&self, prefix: &Path, deep: bool) -> Result<(Vec<ObjectMeta>, Vec<Path>)>;
}

/// With its causes, which reqwest does not display: a blocked network is one.
pub fn generic<E: std::error::Error + Send + Sync + 'static>(store: &'static str, error: E) -> Error {
    let mut said = error.to_string();
    let mut cause = error.source();
    while let Some(of) = cause {
        said = format!("{said}: {of}");
        cause = of.source();
    }
    Error::Generic { store, source: said.into() }
}

#[derive(Debug)]
pub struct ReadOnly<R>(pub Arc<R>);

impl<R: Remote> Display for ReadOnly<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(R::NAME)
    }
}

fn refused() -> Error {
    Error::NotSupported { source: "files are only read".into() }
}

#[async_trait]
impl<R: Remote> ObjectStore for ReadOnly<R> {
    async fn put_opts(&self, _: &Path, _: PutPayload, _: PutOptions) -> Result<PutResult> {
        Err(refused())
    }

    async fn put_multipart_opts(&self, _: &Path, _: PutMultipartOptions) -> Result<Box<dyn MultipartUpload>> {
        Err(refused())
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        let meta = self.0.head(location).await?;
        let range =
            options.range.map(|range| range.as_range(meta.size)).transpose().map_err(|e| generic(R::NAME, e))?;
        let bytes = if options.head { Bytes::new() } else { self.0.fetch(location, range.clone()).await? };
        let range = range.unwrap_or(0..meta.size);
        Ok(GetResult {
            payload: GetResultPayload::Stream(stream::once(async move { Ok(bytes) }).boxed()),
            meta,
            range,
            attributes: Default::default(),
            extensions: Default::default(),
        })
    }

    fn delete_stream(&self, locations: BoxStream<'static, Result<Path>>) -> BoxStream<'static, Result<Path>> {
        locations.map(|_| Err(refused())).boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        let (remote, prefix) = (Arc::clone(&self.0), prefix.cloned().unwrap_or_default());
        let listed = async move { remote.list(&prefix, true).await };
        stream::once(listed)
            .flat_map(|listed| match listed {
                Ok((files, _)) => stream::iter(files.into_iter().map(Ok)).boxed(),
                Err(error) => stream::once(async move { Err(error) }).boxed(),
            })
            .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        let (objects, common_prefixes) = self.0.list(&prefix.cloned().unwrap_or_default(), false).await?;
        Ok(ListResult { common_prefixes, objects, extensions: Default::default() })
    }

    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> Result<()> {
        Err(refused())
    }
}
