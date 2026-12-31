use async_trait::async_trait;
use n6k_fusion_common::http::{check, client};
use n6k_fusion_common::net::BlockNetworks;
use object_store::ClientOptions;
use object_store::client::{
    HttpClient, HttpConnector, HttpError, HttpErrorKind, HttpRequest, HttpResponse, HttpService,
};
use reqwest::Client;
use url::Url;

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
