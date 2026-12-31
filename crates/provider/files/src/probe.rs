use std::collections::BTreeSet;
use std::sync::Arc;

use datafusion::arrow::array::{BooleanArray, Scalar, StringArray};
use datafusion::arrow::compute::kernels::comparison::like;
use datafusion::datasource::listing::ListingTableUrl;
use futures::TryStreamExt;
use n6k_fusion_common::http;
use n6k_fusion_common::probe::{self, Failed, Failure, Found};
use object_store::{ObjectStore, ObjectStoreExt};

use crate::origin::{Origins, listing_url};
use crate::{Settings, TableSpec, session};

/// Whether each of `paths` has a file.
pub async fn check(settings: &Settings, paths: &[String]) -> Result<(), Failed> {
    probe::within(async {
        for path in paths {
            let (url, store) = store_of(settings, path)?;
            let prefix = url.prefix();
            let is_one_file = !url.as_str().ends_with('/') && !url.is_collection() && url.get_glob().is_none();
            let reached = match is_one_file {
                true => store.head(prefix).await.map(drop),
                false => match store.list(Some(prefix)).try_next().await {
                    Ok(Some(_)) => Ok(()),
                    Ok(None) => Err(object_store::Error::NotFound {
                        path: prefix.to_string(),
                        source: "no file is there".into(),
                    }),
                    Err(error) => Err(error),
                },
            };
            reached.map_err(|error| (kind_of(&error), format!("{path}: {error}")))?;
        }
        Ok(())
    })
    .await
}

/// The files under `root`, and the folders they are in, whose path from `root` is `like`, by that path.
pub async fn search(
    settings: &Settings,
    root: &str,
    like_this: &str,
    limit: usize,
) -> Result<Vec<(Found, String)>, Failed> {
    let (url, store) = store_of(settings, root)?;
    if matches!(url.scheme(), "http" | "https") {
        return Err((Failure::Other, format!("{root}: a folder cannot be listed over HTTP")));
    }
    let prefix = url.prefix().clone();
    let listed = probe::within(async {
        store.list(Some(&prefix)).try_collect::<Vec<_>>().await.map_err(|e| (kind_of(&e), format!("{root}: {e}")))
    })
    .await?;
    let mut found = BTreeSet::new();
    for meta in listed {
        let Some(parts) = meta.location.prefix_match(&prefix) else { continue };
        let parts: Vec<String> = parts.map(|part| part.as_ref().to_owned()).collect();
        for depth in 1..parts.len() {
            found.insert((parts[..depth].join("/"), Found::Folder));
        }
        found.insert((parts.join("/"), Found::File));
    }
    let names = StringArray::from_iter_values(found.iter().map(|(name, _)| name));
    let matched: BooleanArray =
        like(&names, &Scalar::new(StringArray::from(vec![like_this]))).map_err(|e| (Failure::Other, e.to_string()))?;
    let found = found.into_iter().zip(matched.iter()).filter(|(_, is)| *is == Some(true));
    Ok(found.map(|((name, kind), _)| (kind, name)).take(limit).collect())
}

fn store_of(settings: &Settings, path: &str) -> Result<(ListingTableUrl, Arc<dyn ObjectStore>), Failed> {
    let url = listing_url(path).map_err(|why| (Failure::Other, why))?;
    if settings.block_local_files && url.scheme() == "file" {
        return Err((Failure::Blocked, format!("{path}: local files are blocked")));
    }
    http::check(&settings.block_networks, url.get_url()).map_err(|why| (Failure::Blocked, format!("{path}: {why}")))?;
    let (origins, unreached) = Origins::new(settings, &[TableSpec::new("", "", path)]);
    if let Some((_, why)) = unreached.into_iter().next() {
        return Err((Failure::Other, format!("{path}: {why}")));
    }
    let state = session(&origins).map_err(|e| (Failure::Other, e.to_string()))?;
    let store = state.runtime_env().object_store(url.object_store()).map_err(|e| (Failure::Other, e.to_string()))?;
    Ok((url, store))
}

fn kind_of(error: &object_store::Error) -> Failure {
    match error {
        object_store::Error::NotFound { .. } => Failure::NotFound,
        object_store::Error::PermissionDenied { .. } | object_store::Error::Unauthenticated { .. } => Failure::Auth,
        _ => Failure::Unreachable,
    }
}
