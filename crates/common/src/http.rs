//! HTTP that does not reach blocked networks. A name is checked as it resolves, an address in a URL before each
//! request and redirect. No proxy is used: it would resolve the name itself.

use std::sync::Arc;

use reqwest::Client;
use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use reqwest::redirect::Policy;
use url::{Host, Url};

use crate::net::BlockNetworks;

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
