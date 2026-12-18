use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::datasource::TableProvider;
use datafusion::datasource::file_format::FileFormat;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl};
use datafusion::execution::SessionState;
use futures::TryStreamExt;
use n6k_fusion_core::database::TableInfo;
use n6k_fusion_core::types::{Columns, Type};

const PARQUET: &str = "parquet";

fn format_of(extension: &str) -> Result<Arc<dyn FileFormat>, String> {
    match extension {
        PARQUET => Ok(Arc::new(ParquetFormat::default().with_force_view_types(false))),
        other => Err(format!("files of extension {other:?} are not served: only {PARQUET:?} is")),
    }
}

pub struct Table {
    pub info: TableInfo,
    pub files: ListingTable,
}

impl Table {
    pub async fn open(state: &SessionState, schema: &str, name: &str, path: &str) -> Result<Self, String> {
        let explain = |e: datafusion::error::DataFusionError| e.to_string();
        let url = ListingTableUrl::parse(path).map_err(explain)?;
        if url.scheme() != "file" {
            return Err(format!("{path}: only local files are served, not {}://", url.scheme()));
        }
        // DataFusion matches a glob against the file's name alone, and would leave the rest out without a word.
        if url.get_glob().as_ref().is_some_and(|glob| glob.as_str().contains('/')) {
            return Err(format!(
                "{path}: a glob may only be of the file name; files in name=value directories are found without one"
            ));
        }
        let extension = match path.rsplit('/').next().and_then(|file| file.rsplit_once('.')) {
            _ if url.is_folder() && url.get_glob().is_none() => PARQUET,
            Some((_, extension)) => extension,
            None => return Err(format!("{path}: which format it is of is told by an extension, such as .{PARQUET}")),
        };
        let format = format_of(extension)?;
        let options = ListingOptions::new(format).with_file_extension(format!(".{extension}"));
        let partitions = partitions(state, &url, &options.file_extension).await.map_err(|e| format!("{path}: {e}"))?;
        // VARCHAR, since another type would be a guess from the values there are now.
        let partitions = partitions.into_iter().map(|name| (name, DataType::Utf8)).collect();
        let options = options.with_table_partition_cols(partitions);
        let config = ListingTableConfig::new(url).with_listing_options(options);
        let files = ListingTable::try_new(config.infer_schema(state).await.map_err(explain)?).map_err(explain)?;

        let held = files.schema();
        if held.fields().is_empty() {
            return Err(format!("{path}: its files have no columns"));
        }
        let info = TableInfo {
            schema: schema.to_owned(),
            name: name.to_owned(),
            columns: Columns::of_table(&held),
            primary_keys: Vec::new(),
            unique_keys: Vec::new(),
            row_ids: false,
            verbs: vec!["select"],
        };
        Ok(Self { info, files })
    }

    /// Whether a value may not fit the type its column is served as.
    pub fn reading_can_fail(&self) -> bool {
        self.files.schema().fields().iter().zip(self.info.columns.arrow().fields()).any(|(held, served)| {
            let lossless = matches!(Type::try_from(served.as_ref()), Ok(Type::Text | Type::Binary));
            held.data_type() != served.data_type() && !lossless
        })
    }
}

/// The names of the `name=value` directories every file is in. DataFusion's own `infer_partitions` looks at ten files,
/// and a scan leaves out those that differ.
async fn partitions(state: &SessionState, url: &ListingTableUrl, extension: &str) -> Result<Vec<String>, String> {
    let store = state.runtime_env().object_store(url).map_err(|e| e.to_string())?;
    let files = url.list_all_files(state, store.as_ref(), extension).await.map_err(|e| e.to_string())?;
    let files: Vec<_> = files.try_collect().await.map_err(|e| e.to_string())?;
    let mut found: Option<Vec<String>> = None;
    for file in &files {
        let mut parts: Vec<&str> = url.strip_prefix(&file.location).into_iter().flatten().collect();
        parts.pop();
        let names: Vec<String> = parts.iter().filter_map(|p| p.split_once('=')).map(|(n, _)| n.to_owned()).collect();
        if names.len() < parts.len() || found.as_ref().is_some_and(|found| *found != names) {
            return Err(format!("{} is not in the same name=value directories as the others", file.location));
        }
        found = Some(names);
    }
    found.ok_or_else(|| "no files found".to_owned())
}
