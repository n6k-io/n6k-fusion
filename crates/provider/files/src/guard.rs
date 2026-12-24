//! HTTP that does not reach blocked networks. A name is checked as it resolves, an address in a URL before each
//! request and redirect. No proxy is used: it would resolve the name itself.

use std::sync::Arc;

use async_trait::async_trait;
use n6k_fusion_common::net::BlockNetworks;
use object_store::ClientOptions;
use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest, HttpResponse, HttpService,
};
use reqwest::Client;
use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use reqwest::redirect::Policy;
use url::{Host, Url};

const REDIRECTS: usize = 10;

pub fn client(block: &BlockNetworks) -> Result<Client, String> {
    if block.is_empty() {
        return Ok(Client::new());
    }
    let checked = block.clone();
    let redirects = Policy::custom(move |attempt| {
        if attempt.previous().len() >= REDIRECTS {
            return attempt.error("too many redirects");
        }
        match check(&checked, attempt.url()) {
            Ok(()) => attempt.follow(),
            Err(why) => attempt.error(why),
        }
    });
    let builder = Client::builder().no_proxy().dns_resolver(Arc::new(Resolver(block.clone()))).redirect(redirects);
    builder.build().map_err(|e| e.to_string())
}

/// An address in `url`; a name is for the resolver.
pub fn check(block: &BlockNetworks, url: &Url) -> Result<(), String> {
    match url.host() {
        Some(Host::Ipv4(ip)) => block.check(ip.into()),
        Some(Host::Ipv6(ip)) => block.check(ip.into()),
        _ => Ok(()),
    }
}

struct Resolver(BlockNetworks);

impl Resolve for Resolver {
    fn resolve(&self, name: Name) -> Resolving {
        let block = self.0.clone();
        let host = name.as_str().to_owned();
        Box::pin(async move {
            let found = block.resolve(&host, 0).await?;
            Ok(Box::new(found.into_iter()) as Addrs)
        })
    }
}

/// For object_store, whose own client would reach any address. `ClientOptions` are not taken.
#[derive(Debug)]
pub struct Connector(pub BlockNetworks);

impl HttpConnector for Connector {
    fn connect(&self, _: &ClientOptions) -> object_store::Result<HttpClient> {
        let client = client(&self.0).map_err(|why| object_store::Error::Generic { store: "S3", source: why.into() })?;
        Ok(HttpClient::new(Guarded { client, block: self.0.clone() }))
    }
}

#[derive(Debug)]
struct Guarded {
    client: Client,
    block: BlockNetworks,
}

#[async_trait]
impl HttpService for Guarded {
    async fn call(&self, req: HttpRequest) -> Result<HttpResponse, HttpError> {
        let url = Url::parse(&req.uri().to_string()).map_err(|e| HttpError::new(HttpErrorKind::InvalidRequest, e))?;
        check(&self.block, &url)
            .map_err(|why| HttpError::new(HttpErrorKind::InvalidRequest, std::io::Error::other(why)))?;
        self.client.call(req).await
    }
}
