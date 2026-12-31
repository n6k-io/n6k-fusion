use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::Arc;

use datafusion::datasource::listing::ListingTableUrl;
use datafusion::execution::runtime_env::RuntimeEnv;
use n6k_fusion_common::http;
use n6k_fusion_common::net::BlockNetworks;
use object_store::ObjectStore;
use object_store::aws::{AmazonS3Builder, AmazonS3ConfigKey};
use object_store::path::Path;
use url::Url;

use crate::TableSpec;
use crate::dropbox::{Dropbox, DropboxAuth};
use crate::guard;
use crate::http::HttpFiles;
use crate::remote::ReadOnly;

/// What a `s3:` block gives; each field given is taken before the standard places.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct S3Settings {
    pub profile: Option<String>,
    pub region: Option<String>,
    pub endpoint: Option<String>,
    pub access_key_id: Option<String>,
    pub secret_access_key: Option<String>,
    pub session_token: Option<String>,
}

/// What a `dropbox:` block gives; each field given is taken before the environment.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DropboxSettings {
    pub app_key: Option<String>,
    pub app_secret: Option<String>,
    pub refresh_token: Option<String>,
    pub access_token: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Settings {
    pub s3: S3Settings,
    pub dropbox: DropboxSettings,
    pub block_local_files: bool,
    pub block_networks: BlockNetworks,
    /// Read in place of the process's environment.
    pub env: Option<HashMap<String, String>>,
}

impl Settings {
    pub(crate) fn var(&self, name: &str) -> Option<String> {
        match &self.env {
            Some(env) => env.get(name).cloned(),
            None => std::env::var(name).ok(),
        }
    }
}

const GLOB_START: [char; 3] = ['*', '?', '['];

/// `path` as DataFusion lists it. A URL's glob is split off as DataFusion does only for a local path, and a Dropbox
/// share link is made one to the file itself.
pub fn listing_url(path: &str) -> Result<ListingTableUrl, String> {
    let explain = |e: datafusion::error::DataFusionError| e.to_string();
    let remote = Url::parse(path).ok().filter(|url| ["s3", "http", "https", "dropbox"].contains(&url.scheme()));
    let Some(mut url) = remote else {
        return ListingTableUrl::parse(path).map_err(explain);
    };
    if is_dropbox_link(&url) {
        let rest: Vec<(String, String)> =
            url.query_pairs().filter(|(k, _)| k != "dl").map(|(k, v)| (k.into(), v.into())).collect();
        url.query_pairs_mut().clear().extend_pairs(rest).append_pair("dl", "1");
    }
    let whole = url.path().to_owned();
    let Some(at) = whole.find(GLOB_START) else {
        return ListingTableUrl::try_new(url, None).map_err(explain);
    };
    let split = whole[..at].rfind('/').map_or(0, |slash| slash + 1);
    let glob = percent_decoded(&whole[split..])?;
    let glob = glob::Pattern::new(&glob).map_err(|e| format!("its glob: {e}"))?;
    url.set_path(&whole[..split]);
    ListingTableUrl::try_new(url, Some(glob)).map_err(explain)
}

fn percent_decoded(text: &str) -> Result<String, String> {
    let decoded = percent_encoding::percent_decode_str(text).decode_utf8();
    decoded.map(String::from).map_err(|_| format!("{text:?} is not UTF-8"))
}

fn is_dropbox_link(url: &Url) -> bool {
    matches!(url.host_str(), Some("www.dropbox.com" | "dropbox.com")) && url.query_pairs().any(|(k, _)| k == "dl")
}

/// The stores of every table's files but local ones, which DataFusion reaches without.
#[derive(Debug, Default)]
pub struct Origins {
    stores: Vec<(Url, Arc<dyn ObjectStore>)>,
}

impl Origins {
    /// A table whose origin cannot be reached is named, with why.
    pub fn new(settings: &Settings, asked: &[TableSpec]) -> (Self, Vec<(usize, String)>) {
        let mut stores: BTreeMap<String, Result<Arc<dyn ObjectStore>, String>> = BTreeMap::new();
        let mut files: BTreeMap<String, Vec<(Path, Url)>> = BTreeMap::new();
        let mut failed = Vec::new();
        let client = http::client(&settings.block_networks);
        for (at, spec) in asked.iter().enumerate() {
            let Ok(listed) = listing_url(&spec.path) else { continue };
            let url = listed.get_url();
            if settings.block_local_files && url.scheme() == "file" {
                failed.push((at, "local files are blocked".to_owned()));
                continue;
            }
            if let Err(why) = http::check(&settings.block_networks, url) {
                failed.push((at, why));
                continue;
            }
            let key = base_of(url);
            match url.scheme() {
                "http" | "https" => files.entry(key).or_default().push((listed.prefix().clone(), url.clone())),
                "s3" => {
                    let store = stores.entry(key).or_insert_with(|| s3(settings, url).map(|s3| Arc::new(s3) as _));
                    if let Err(why) = store {
                        failed.push((at, why.clone()));
                    }
                }
                "dropbox" => {
                    let store = stores.entry(key).or_insert_with(|| {
                        let client = client.clone()?;
                        DropboxAuth::of(settings)
                            .map(|auth| Arc::new(ReadOnly(Arc::new(Dropbox::new(auth, client)))) as _)
                    });
                    if let Err(why) = store {
                        failed.push((at, why.clone()));
                    }
                }
                _ => {}
            }
        }
        let mut origins = Self::default();
        for (key, store) in stores {
            if let Ok(store) = store {
                origins.stores.push((Url::parse(&key).expect("a base URL"), store));
            }
        }
        for (key, files) in files {
            let Ok(client) = client.clone() else { continue };
            let base = Url::parse(&key).expect("a base URL");
            let files = HttpFiles::new(files.into_iter().collect(), client);
            origins.stores.push((base, Arc::new(ReadOnly(Arc::new(files)))));
        }
        (origins, failed)
    }

    pub fn register(&self, runtime: &RuntimeEnv) {
        for (url, store) in &self.stores {
            runtime.register_object_store(url, Arc::clone(store));
        }
    }
}

/// What DataFusion finds a URL's store by.
fn base_of(url: &Url) -> String {
    format!("{}://{}", url.scheme(), &url[url::Position::BeforeHost..url::Position::AfterPort])
}

fn s3(settings: &Settings, url: &Url) -> Result<object_store::aws::AmazonS3, String> {
    let given = &settings.s3;
    let bucket = url.host_str().ok_or("an s3:// path names its bucket, as s3://bucket/path")?;
    let from_profile = if settings.block_local_files {
        if given.profile.is_some() {
            return Err("an AWS profile is read from local files, which are blocked".to_owned());
        }
        Vec::new()
    } else {
        let profile = given.profile.clone().or_else(|| settings.var("AWS_PROFILE"));
        let from_profile = profile_values(aws_files(settings), profile.as_deref().unwrap_or("default"));
        if let Some(profile) = &given.profile
            && from_profile.is_empty()
        {
            return Err(format!("there is no AWS profile {profile:?} in ~/.aws/credentials or ~/.aws/config"));
        }
        from_profile
    };
    let mut builder = match &settings.env {
        None => AmazonS3Builder::from_env(),
        Some(env) => env
            .iter()
            .filter(|(key, _)| key.starts_with("AWS_"))
            .filter_map(|(key, value)| Some((key.to_ascii_lowercase().parse::<AmazonS3ConfigKey>().ok()?, value)))
            .fold(AmazonS3Builder::new(), |builder, (key, value)| builder.with_config(key, value)),
    };
    if !settings.block_networks.is_empty() {
        builder = builder.with_http_connector(guard::Connector(settings.block_networks.clone()));
    }
    // A profile the block names is taken before the environment, and the default one after.
    for (key, value) in from_profile {
        if given.profile.is_some() || builder.get_config_value(&key).is_none() {
            builder = builder.with_config(key, value);
        }
    }
    let block = [
        (AmazonS3ConfigKey::Region, &given.region),
        (AmazonS3ConfigKey::Endpoint, &given.endpoint),
        (AmazonS3ConfigKey::AccessKeyId, &given.access_key_id),
        (AmazonS3ConfigKey::SecretAccessKey, &given.secret_access_key),
        (AmazonS3ConfigKey::Token, &given.session_token),
    ];
    for (key, value) in block {
        if let Some(value) = value {
            builder = builder.with_config(key, value);
        }
    }
    if builder.get_config_value(&AmazonS3ConfigKey::Endpoint).is_some_and(|endpoint| endpoint.starts_with("http://")) {
        builder = builder.with_allow_http(true);
    }
    builder.with_bucket_name(bucket).build().map_err(|e| e.to_string())
}

/// `~/.aws/credentials` and `~/.aws/config`, or where `AWS_SHARED_CREDENTIALS_FILE` and `AWS_CONFIG_FILE` say.
fn aws_files(settings: &Settings) -> (PathBuf, PathBuf) {
    let home = std::env::var_os("HOME").map(PathBuf::from).unwrap_or_default();
    let file =
        |variable: &str, name: &str| settings.var(variable).map_or_else(|| home.join(".aws").join(name), PathBuf::from);
    (file("AWS_SHARED_CREDENTIALS_FILE", "credentials"), file("AWS_CONFIG_FILE", "config"))
}

fn profile_values((credentials, config): (PathBuf, PathBuf), profile: &str) -> Vec<(AmazonS3ConfigKey, String)> {
    let section = |path: PathBuf, name: &str| {
        let ini = ini::Ini::load_from_file(path).ok()?;
        ini.section(Some(name)).map(|props| props.iter().map(|(k, v)| (k.to_owned(), v.to_owned())).collect::<Vec<_>>())
    };
    let config_name = if profile == "default" { "default".to_owned() } else { format!("profile {profile}") };
    let mut values = section(credentials, profile).unwrap_or_default();
    values.extend(section(config, &config_name).unwrap_or_default());
    let key = |name: &str| match name {
        "aws_access_key_id" => Some(AmazonS3ConfigKey::AccessKeyId),
        "aws_secret_access_key" => Some(AmazonS3ConfigKey::SecretAccessKey),
        "aws_session_token" => Some(AmazonS3ConfigKey::Token),
        "region" => Some(AmazonS3ConfigKey::Region),
        "endpoint_url" => Some(AmazonS3ConfigKey::Endpoint),
        _ => None,
    };
    values.into_iter().filter_map(|(name, value)| key(&name).map(|key| (key, value))).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn listed(path: &str) -> (String, Option<String>) {
        let url = listing_url(path).unwrap();
        (url.get_url().to_string(), url.get_glob().as_ref().map(|glob| glob.as_str().to_owned()))
    }

    #[test]
    fn a_url_glob_is_of_the_file_name() {
        assert_eq!(listed("s3://b/orders/*.parquet"), ("s3://b/orders/".to_owned(), Some("*.parquet".to_owned())));
        assert_eq!(listed("s3://b/a%20b/x.csv"), ("s3://b/a%20b/x.csv".to_owned(), None));
        assert_eq!(listed("dropbox:///F/*.csv"), ("dropbox:///F/".to_owned(), Some("*.csv".to_owned())));
    }

    #[test]
    fn a_dropbox_share_link_is_of_its_file() {
        let (url, _) = listed("https://www.dropbox.com/scl/fi/abc/t.csv?rlkey=k&dl=0");
        assert_eq!(url, "https://www.dropbox.com/scl/fi/abc/t.csv?rlkey=k&dl=1");
        let (url, _) = listed("https://example.com/t.csv?dl=0");
        assert_eq!(url, "https://example.com/t.csv?dl=0");
    }

    #[test]
    fn a_profile_is_of_both_files() {
        let directory = tempfile::tempdir().unwrap();
        let (credentials, config) = (directory.path().join("credentials"), directory.path().join("config"));
        std::fs::write(&credentials, "[default]\naws_access_key_id = d\n[prod]\naws_access_key_id = p\n").unwrap();
        std::fs::write(&config, "[default]\nregion = r1\n[profile prod]\nregion = r2\nendpoint_url = http://e\n")
            .unwrap();
        let files = || (credentials.clone(), config.clone());
        let values = |profile| profile_values(files(), profile);
        assert_eq!(
            values("default"),
            [(AmazonS3ConfigKey::AccessKeyId, "d".to_owned()), (AmazonS3ConfigKey::Region, "r1".to_owned())]
        );
        assert_eq!(
            values("prod"),
            [
                (AmazonS3ConfigKey::AccessKeyId, "p".to_owned()),
                (AmazonS3ConfigKey::Region, "r2".to_owned()),
                (AmazonS3ConfigKey::Endpoint, "http://e".to_owned())
            ]
        );
        assert_eq!(values("none"), []);
    }
}
