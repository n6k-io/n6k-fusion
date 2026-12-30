use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion::datasource::TableProvider;
use datafusion::datasource::file_format::FileFormat;
use datafusion::datasource::file_format::csv::CsvFormat;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl};
use datafusion::execution::SessionState;
use futures::TryStreamExt;
use n6k_fusion_common::types::{Cast, Column, Columns, Type};
use n6k_fusion_scan::SourceTable;
use object_store::ObjectStoreExt;

use crate::origin::listing_url;
use crate::{TableSpec, xlsx};

const PARQUET: &str = "parquet";
const CSV: &str = "csv";
const XLSX: &str = "xlsx";

fn format_of(extension: &str) -> Result<Arc<dyn FileFormat>, String> {
    match extension {
        PARQUET => Ok(Arc::new(ParquetFormat::default().with_force_view_types(false))),
        CSV => Ok(Arc::new(CsvFormat::default().with_has_header(true))),
        other => {
            Err(format!("files of extension {other:?} are not served: only {PARQUET:?}, {CSV:?} and {XLSX:?} are"))
        }
    }
}

pub struct Table {
    pub info: SourceTable,
    pub files: Arc<dyn TableProvider>,
}

impl Table {
    pub async fn open(state: &SessionState, spec: &TableSpec) -> Result<Self, String> {
        let TableSpec { schema, name, path, sheet, columns } = spec;
        let explain = |e: datafusion::error::DataFusionError| e.to_string();
        let url = listing_url(path).map_err(|e| format!("{path}: {e}"))?;
        if !["file", "s3", "http", "https", "dropbox"].contains(&url.scheme()) {
            return Err(format!(
                "{path}: files are served from s3://, https://, dropbox:// or local paths, not {}://",
                url.scheme()
            ));
        }
        let remote_http = ["http", "https"].contains(&url.scheme());
        if remote_http && (url.is_collection() || url.get_glob().is_some()) {
            return Err(format!("{path}: files over HTTP cannot be listed: name one file"));
        }
        // DataFusion matches a glob against the file's name alone, and would leave the rest out without a word.
        if url.get_glob().as_ref().is_some_and(|glob| glob.as_str().contains('/')) {
            return Err(format!(
                "{path}: a glob may only be of the file name; files in name=value directories are found without one"
            ));
        }
        let named = format!("{}{}", url.get_url().path(), url.get_glob().as_ref().map_or("", |glob| glob.as_str()));
        let extension = match named.rsplit('/').next().and_then(|file| file.rsplit_once('.')) {
            _ if url.is_folder() && url.get_glob().is_none() => PARQUET,
            Some((_, extension)) => extension,
            None => return Err(format!("{path}: which format it is of is told by an extension, such as .{PARQUET}")),
        };
        let files: Arc<dyn TableProvider> = if extension == XLSX {
            if url.is_folder() || url.get_glob().is_some() {
                return Err(format!("{path}: an {XLSX} table is of one file"));
            }
            let store = state.runtime_env().object_store(&url).map_err(explain)?;
            let got = store.get(url.prefix()).await.map_err(|e| format!("{path}: {e}"))?;
            let bytes = got.bytes().await.map_err(|e| format!("{path}: {e}"))?;
            Arc::new(xlsx::read(bytes, sheet.as_deref()).map_err(|e| format!("{path}: {e}"))?)
        } else if let Some(sheet) = sheet {
            return Err(format!("{path}: only an {XLSX} file has sheets, such as {sheet:?}"));
        } else {
            Arc::new(Self::listed(state, url, extension).await.map_err(|e| format!("{path}: {e}"))?)
        };
        let held = files.schema();
        if held.fields().is_empty() {
            return Err(format!("{path}: its files have no columns"));
        }
        let served = served(&held, columns).map_err(|e| format!("{path}: {e}"))?;
        let reading_can_fail = reading_can_fail(&held, &served);
        let info = SourceTable {
            schema: schema.clone(),
            name: name.clone(),
            columns: served,
            primary_keys: Vec::new(),
            unique_keys: Vec::new(),
            row_ids: false,
            verbs: vec!["select".to_owned()],
            reading_can_fail,
            comment: None,
        };
        Ok(Self { info, files })
    }

    async fn listed(state: &SessionState, url: ListingTableUrl, extension: &str) -> Result<ListingTable, String> {
        let explain = |e: datafusion::error::DataFusionError| e.to_string();
        let format = format_of(extension)?;
        let options = ListingOptions::new(format).with_file_extension(format!(".{extension}"));
        let partitions = partitions(state, &url, &options.file_extension).await?;
        // VARCHAR, since another type would be a guess from the values there are now.
        let partitions = partitions.into_iter().map(|name| (name, DataType::Utf8)).collect();
        let options = options.with_table_partition_cols(partitions);
        let config = ListingTableConfig::new(url.clone()).with_listing_options(options);
        let config = if extension == CSV {
            config.with_schema(csv_schema(state, &url).await?)
        } else {
            config.infer_schema(state).await.map_err(explain)?
        };
        ListingTable::try_new(config).map_err(explain)
    }
}

/// Whether a value may not fit the type its column is served as.
fn reading_can_fail(held: &Schema, served: &Columns) -> bool {
    held.fields().iter().zip(served.arrow().fields()).any(|(held, served)| {
        let lossless = matches!(Type::try_from(served.as_ref()), Ok(Type::Text | Type::Binary));
        held.data_type() != served.data_type() && !lossless
    })
}

/// The columns as `held`, but those named in `given` as the type given; a value that does not fit is an error of the
/// read.
fn served(held: &Schema, given: &[(String, Type)]) -> Result<Columns, String> {
    let columns = Columns::of_table(held);
    if let Some((unknown, _)) = given.iter().find(|(name, _)| held.field_with_name(name).is_err()) {
        return Err(format!("it has no column {unknown:?}"));
    }
    let columns = columns.iter().zip(held.fields()).map(|(column, field)| {
        let Some((_, to)) = given.iter().find(|(name, _)| *name == column.name) else {
            return Ok(column.clone());
        };
        let from = Type::try_from(field.as_ref()).map_err(|e| format!("column {:?}: {e}", column.name))?;
        Cast::new(&from, to).map_err(|e| format!("column {:?}: {e}", column.name))?;
        Ok(Column::new(&column.name, to.clone(), column.nullable))
    });
    Ok(Columns::new(columns.collect::<Result<_, String>>()?))
}

/// Of the types each file's values are of: a column of none is a `VARCHAR`, and of an integer and a float a `DOUBLE`.
/// DataFusion's own refuses files whose columns it takes to be of different types.
async fn csv_schema(state: &SessionState, url: &ListingTableUrl) -> Result<SchemaRef, String> {
    let explain = |e: datafusion::error::DataFusionError| e.to_string();
    let store = state.runtime_env().object_store(url).map_err(explain)?;
    let files = url.list_all_files(state, store.as_ref(), CSV).await.map_err(explain)?;
    let files: Vec<_> = files.try_collect().await.map_err(explain)?;
    let format = format_of(CSV)?;
    let mut found: Vec<(String, Vec<DataType>)> = Vec::new();
    for file in files {
        let schema = format.infer_schema(state, &store, std::slice::from_ref(&file)).await.map_err(explain)?;
        for field in schema.fields() {
            let at = found.iter().position(|(name, _)| name == field.name()).unwrap_or_else(|| {
                found.push((field.name().clone(), Vec::new()));
                found.len() - 1
            });
            let types = &mut found[at].1;
            if *field.data_type() != DataType::Null && !types.contains(field.data_type()) {
                types.push(field.data_type().clone());
            }
        }
    }
    let field = |(name, types): (String, Vec<DataType>)| {
        let of = match types.as_slice() {
            [one] => one.clone(),
            [DataType::Int64, DataType::Float64] | [DataType::Float64, DataType::Int64] => DataType::Float64,
            _ => DataType::Utf8,
        };
        Field::new(name, of, true)
    };
    Ok(Arc::new(Schema::new(found.into_iter().map(field).collect::<Vec<_>>())))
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
