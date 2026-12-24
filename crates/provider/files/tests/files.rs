use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use datafusion::parquet::arrow::ArrowWriter;
use n6k_fusion_common::types::Type;
use n6k_fusion_protocol::provider::{self, GrantSpec, Provider as _};
use n6k_fusion_provider_files::{FilesProvider, Settings, TableSpec};
use n6k_fusion_testing::client::Client;
use n6k_fusion_testing::contract::Provider;
use n6k_fusion_testing::memory::{Row, SECRET, batch, everything, row, rows};
use n6k_fusion_testing::{plans, run, serving};
use tempfile::TempDir;

fn write(path: &Path, rows: &[Row]) {
    let rows = batch(rows);
    let mut writer = ArrowWriter::try_new(File::create(path).unwrap(), rows.schema(), None).unwrap();
    writer.write(&rows).unwrap();
    writer.close().unwrap();
}

/// `provider`, under `grants`.
async fn governed(provider: Arc<FilesProvider>, grants: Vec<GrantSpec>) -> Arc<dyn provider::Provider> {
    assert_eq!(provider.set_grants(grants).await.unwrap(), []);
    provider
}

/// All of it granted.
async fn open(settings: Settings, tables: Vec<TableSpec>) -> Result<FilesProvider, String> {
    let provider = FilesProvider::open(settings, tables).await?;
    assert_eq!(provider.set_grants(everything()).await.unwrap(), []);
    Ok(provider)
}

async fn opened(name: &str, path: String) -> Result<FilesProvider, String> {
    open(Settings::default(), vec![TableSpec::new("main", name, path)]).await
}

struct Files {
    _directory: TempDir,
    database: Arc<FilesProvider>,
    rows: Vec<Row>,
}

impl Provider for Files {
    const VERBS: &[&str] = &["select"];

    async fn make(rows: &[Row]) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let at = |name: &str| directory.path().join(name);
        std::fs::create_dir(at("items")).unwrap();
        for (n, half) in rows.chunks(rows.len().div_ceil(2).max(1)).enumerate() {
            write(&at(&format!("items/{n}.parquet")), half);
        }
        write(&at("hidden.parquet"), &[row(1, SECRET, 1.0, "x")]);
        let table = |name: &str, path: &str| TableSpec::new("main", name, at(path).display().to_string());
        let tables = vec![table("items", "items/*.parquet"), table("hidden", "hidden.parquet")];
        let database = Arc::new(open(Settings::default(), tables).await.unwrap());
        Self { _directory: directory, database, rows: rows.to_vec() }
    }

    fn provider(&self) -> Arc<dyn provider::Provider> {
        Arc::clone(&self.database) as _
    }

    async fn stored(&self) -> Vec<Row> {
        self.rows.clone()
    }
}

n6k_fusion_testing::provider_contract!(Files:
    reads, select_filter_hides_rows, errors_of_a_read_do_not_tell_of_hidden_rows,
    ungranted_table_is_unreachable, missing_context_refuses_the_open, clients_at_the_same_time_stay_apart,
    undeclared_function_in_a_read_is_refused, undeclared_types_of_a_declared_function_are_refused,
    integers_are_summed,
);

#[test]
fn each_client_reaches_its_own_rows() {
    run(async {
        const HOSTILE: &str = "x' OR '1'='1";
        let held = [row(1, "ann", 1.0, "x"), row(2, "bob", 1.0, "x"), row(3, HOSTILE, 1.0, "x")];
        let files = Files::make(&held).await;
        let grants = vec![GrantSpec::new("main", "items", "select", Some("name = $sub"))];
        let served = serving([("d", governed(Arc::clone(&files.database), grants).await)]);
        for (who, own) in ["ann", "bob", HOSTILE].into_iter().zip(&held) {
            let context = Arc::new([("sub".to_owned(), who.into())].into());
            let mut client = Client::with_context(&served, context, &["d"]).await;
            let found = client.alone(1, &plans::all_of(&["d", "main", "items"])).await.unwrap();
            assert_eq!(rows(&found), std::slice::from_ref(own));
        }
    });
}

#[test]
fn what_cannot_be_served_is_refused() {
    run(async {
        let directory = tempfile::tempdir().unwrap();
        let at = |path: &str| format!("{}/{path}", directory.path().display());
        for inside in ["mixed/a=1", "mixed/b=1", "late/a=1", "plain/old", "empty"] {
            std::fs::create_dir_all(at(inside)).unwrap();
        }
        // More than the ten files DataFusion looks at.
        for n in 0..12 {
            write(Path::new(&at(&format!("late/a=1/{n}.parquet"))), &[row(1, "a", 1.0, "x")]);
        }
        for path in ["mixed/a=1/0.parquet", "mixed/b=1/0.parquet", "late/z.parquet", "plain/0.parquet"] {
            write(Path::new(&at(path)), &[row(1, "a", 1.0, "x")]);
        }
        File::create(at("empty/0.parquet")).unwrap();
        for (path, why) in [
            (at("none/*.parquet"), "no files"),
            (at("plain/*.orc"), "orc"),
            (at("plain/*"), "extension"),
            ("gs://bucket/*.parquet".to_owned(), "not gs://"),
            (at("mixed/"), "directories"),
            (at("late/"), "directories"),
            (at("late/a=*/*.parquet"), "file name"),
            (at("**/*.parquet"), "file name"),
            (at("empty/"), "no columns"),
        ] {
            let error = opened("t", path.clone()).await.err().unwrap_or_else(|| panic!("{path} was served"));
            assert!(error.starts_with("main.t: ") && error.contains(why), "{path}: {error}");
        }
        opened("t", at("plain/")).await.unwrap();
    });
}

fn names(database: &dyn provider::Provider) -> Vec<String> {
    database.tables().into_iter().map(|t| t.name).collect()
}

#[test]
fn reopened_is_as_the_files_are_now() {
    run(async {
        let files = Files::make(&[row(1, "ann", 1.0, "x")]).await;
        let hidden = files._directory.path().join("hidden.parquet");
        let ids = batch(&[row(1, "ann", 1.0, "x")]).project(&[0]).unwrap();
        let mut writer = ArrowWriter::try_new(File::create(&hidden).unwrap(), ids.schema(), None).unwrap();
        writer.write(&ids).unwrap();
        writer.close().unwrap();
        let (changed, problems) = files.provider().reopened().await.unwrap().unwrap();
        assert_eq!(changed.tables().iter().find(|table| table.name == "hidden").unwrap().columns.fields().len(), 1);
        assert_eq!(problems, []);

        std::fs::remove_file(&hidden).unwrap();
        let (gone, problems) = changed.reopened().await.unwrap().unwrap();
        // Clients knew it: what reads it is told why it cannot be.
        assert_eq!(names(&*gone), ["items", "hidden"]);
        assert!(
            gone.unservable().iter().any(|of| of.name == "hidden" && of.told.contains("files")),
            "{:?}",
            gone.unservable()
        );
        assert!(problems[0].0 == "main.hidden" && problems[0].1.contains("no files"), "{problems:?}");

        write(&hidden, &[row(1, SECRET, 1.0, "x")]);
        let (back, problems) = gone.reopened().await.unwrap().unwrap();
        assert_eq!((names(&*back), problems), (names(&*files.provider()), vec![]));
    });
}

#[test]
fn added_table_is_there_beside_the_rest() {
    run(async {
        let files = Files::make(&[row(1, "ann", 1.0, "x")]).await;
        let path = files._directory.path().join("hidden.parquet").display().to_string();
        let add = |name: &str, path: &str| TableSpec::new("main", name, path);
        let more = files.database.with_table(add("more", &path)).await.unwrap();
        assert_eq!(names(&more), ["items", "hidden", "more"]);
        let (again, _) = more.reopened().await.unwrap().unwrap();
        assert_eq!(names(&*again), ["items", "hidden", "more"]);
        for (bad, why) in [(add("more", &path), "already"), (add("none", "/none/*.parquet"), "no files")] {
            let error = more.with_table(bad).await.err().expect(why);
            assert!(error.contains(why), "{error}");
        }
    });
}

fn write_csv(path: &Path, rows: &[Row]) {
    let mut writer = datafusion::arrow::csv::Writer::new(File::create(path).unwrap());
    writer.write(&batch(rows)).unwrap();
}

/// Each of `sheets`, `(name, rows)`, has a first row of names; `None` is an empty cell.
fn write_xlsx(path: &Path, sheets: &[(&str, Vec<Vec<Option<Cell>>>)]) {
    let mut book = rust_xlsxwriter::Workbook::new();
    for (name, rows) in sheets {
        let sheet = book.add_worksheet().set_name(*name).unwrap();
        for (r, cells) in rows.iter().enumerate() {
            for (c, cell) in cells.iter().enumerate() {
                let (r, c) = (u32::try_from(r).unwrap(), u16::try_from(c).unwrap());
                match cell {
                    None => {}
                    Some(Cell::Text(text)) => {
                        sheet.write_string(r, c, text).unwrap();
                    }
                    Some(Cell::Number(number)) => {
                        sheet.write_number(r, c, *number).unwrap();
                    }
                    Some(Cell::Bool(value)) => {
                        sheet.write_boolean(r, c, *value).unwrap();
                    }
                    Some(Cell::Date(y, m, d, h)) => {
                        let at = rust_xlsxwriter::ExcelDateTime::from_ymd(*y, *m, *d).unwrap();
                        let at = at.and_hms(*h, 0, 0).unwrap();
                        let format = rust_xlsxwriter::Format::new().set_num_format("yyyy-mm-dd hh:mm");
                        sheet.write_datetime_with_format(r, c, &at, &format).unwrap();
                    }
                }
            }
        }
    }
    book.save(path).unwrap();
}

#[derive(Clone)]
enum Cell {
    Text(String),
    Number(f64),
    Bool(bool),
    Date(u16, u8, u8, u16),
}

fn text(value: &str) -> Option<Cell> {
    Some(Cell::Text(value.to_owned()))
}

fn number(value: f64) -> Option<Cell> {
    Some(Cell::Number(value))
}

fn items_sheet(rows: &[Row]) -> Vec<Vec<Option<Cell>>> {
    let header = ["id", "name", "price", "cat"].into_iter().map(text).collect();
    let cells = rows.iter().map(|(id, name, price, cat)| {
        #[allow(clippy::cast_precision_loss)]
        let id = number(*id as f64);
        vec![id, name.as_deref().and_then(text), price.and_then(number), cat.as_deref().and_then(text)]
    });
    std::iter::once(header).chain(cells).collect()
}

struct Csv(Files);

impl Provider for Csv {
    const VERBS: &[&str] = &["select"];

    async fn make(rows: &[Row]) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let at = |name: &str| directory.path().join(name);
        std::fs::create_dir(at("items")).unwrap();
        for (n, half) in rows.chunks(rows.len().div_ceil(2).max(1)).enumerate() {
            write_csv(&at(&format!("items/{n}.csv")), half);
        }
        write_csv(&at("hidden.csv"), &[row(1, SECRET, 1.0, "x")]);
        let table = |name: &str, path: &str| TableSpec::new("main", name, at(path).display().to_string());
        let tables = vec![table("items", "items/*.csv"), table("hidden", "hidden.csv")];
        let database = Arc::new(open(Settings::default(), tables).await.unwrap());
        Self(Files { _directory: directory, database, rows: rows.to_vec() })
    }

    fn provider(&self) -> Arc<dyn provider::Provider> {
        self.0.provider()
    }

    async fn stored(&self) -> Vec<Row> {
        self.0.rows.clone()
    }
}

struct Xlsx(Files);

impl Provider for Xlsx {
    const VERBS: &[&str] = &["select"];

    async fn make(rows: &[Row]) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let at = |name: &str| directory.path().join(name);
        write_xlsx(&at("book.xlsx"), &[("other", vec![]), ("items", items_sheet(rows))]);
        write_xlsx(&at("hidden.xlsx"), &[("hidden", items_sheet(&[row(1, SECRET, 1.0, "x")]))]);
        let table = |name: &str, path: &str| TableSpec {
            columns: vec![("price".to_owned(), "DOUBLE".parse().unwrap())],
            ..TableSpec::new("main", name, at(path).display().to_string())
        };
        let items = TableSpec { sheet: Some("items".to_owned()), ..table("items", "book.xlsx") };
        let database = Arc::new(open(Settings::default(), vec![items, table("hidden", "hidden.xlsx")]).await.unwrap());
        Self(Files { _directory: directory, database, rows: rows.to_vec() })
    }

    fn provider(&self) -> Arc<dyn provider::Provider> {
        self.0.provider()
    }

    async fn stored(&self) -> Vec<Row> {
        self.0.rows.clone()
    }
}

mod csv {
    use super::Csv;

    n6k_fusion_testing::provider_contract!(Csv:
        reads, select_filter_hides_rows, errors_of_a_read_do_not_tell_of_hidden_rows,
        ungranted_table_is_unreachable, missing_context_refuses_the_open, clients_at_the_same_time_stay_apart,
    );
}

mod xlsx {
    use super::Xlsx;

    n6k_fusion_testing::provider_contract!(Xlsx:
        reads, select_filter_hides_rows, errors_of_a_read_do_not_tell_of_hidden_rows,
        ungranted_table_is_unreachable, missing_context_refuses_the_open, clients_at_the_same_time_stay_apart,
    );
}

fn types_of(database: &dyn provider::Provider, name: &str) -> Vec<(String, String)> {
    let table = database.tables().into_iter().find(|table| table.name == name).unwrap();
    let field = |field: &Arc<arrow::datatypes::Field>| {
        (field.name().clone(), Type::try_from(field.as_ref()).map_or_else(|e| e.to_string(), |of| of.to_string()))
    };
    table.columns.fields().iter().map(field).collect()
}

fn pairs(of: &[(&str, &str)]) -> Vec<(String, String)> {
    of.iter().map(|(a, b)| ((*a).to_owned(), (*b).to_owned())).collect()
}

#[test]
fn types_of_a_sheet_are_of_its_values() {
    run(async {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("t.xlsx");
        let date = |d| Some(Cell::Date(2026, 1, d, 0));
        let header = ["ints", "floats", "mixed", "bools", "dates", "moments", "blank"].map(text).to_vec();
        let rows = vec![
            header,
            vec![
                number(1.0),
                number(1.5),
                number(1.0),
                Some(Cell::Bool(true)),
                date(1),
                Some(Cell::Date(2026, 1, 1, 9)),
                None,
            ],
            vec![None, number(2.0), text("x"), Some(Cell::Bool(false)), None, date(2), None],
        ];
        write_xlsx(&path, &[("s", rows)]);
        let database = opened("t", path.display().to_string()).await.unwrap();
        let expected = [
            ("ints", "BIGINT"),
            ("floats", "DOUBLE"),
            ("mixed", "VARCHAR"),
            ("bools", "BOOLEAN"),
            ("dates", "DATE"),
            ("moments", "TIMESTAMP"),
            ("blank", "VARCHAR"),
        ];
        assert_eq!(types_of(&database, "t"), pairs(&expected));
    });
}

#[test]
fn types_of_a_csv_file_are_of_its_values() {
    run(async {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("t.csv");
        std::fs::write(&path, "ints,floats,mixed,blank\n1,1.5,1,\n,2,x,\n").unwrap();
        let database = opened("t", path.display().to_string()).await.unwrap();
        let expected = [("ints", "BIGINT"), ("floats", "DOUBLE"), ("mixed", "VARCHAR"), ("blank", "VARCHAR")];
        assert_eq!(types_of(&database, "t"), pairs(&expected));
    });
}

#[test]
fn columns_are_served_as_the_types_given() {
    run(async {
        let directory = tempfile::tempdir().unwrap();
        let at = |name: &str| directory.path().join(name).display().to_string();
        std::fs::write(at("t.csv"), "year,target,note\n2026,100,x\n").unwrap();
        std::fs::write(at("bad.csv"), "id,name,price,cat\n1,a,1.5,c\n2,b,x,c\n").unwrap();
        let typed = |path: &str, columns: &[(&str, &str)]| TableSpec {
            columns: columns.iter().map(|(name, of)| ((*name).to_owned(), of.parse::<Type>().unwrap())).collect(),
            ..TableSpec::new("main", "t", at(path))
        };
        let database = open(Settings::default(), vec![typed("t.csv", &[("year", "INTEGER"), ("target", "BIGINT")])]);
        let database = database.await.unwrap();
        assert_eq!(types_of(&database, "t"), pairs(&[("year", "INTEGER"), ("target", "BIGINT"), ("note", "VARCHAR")]));

        let error = open(Settings::default(), vec![typed("t.csv", &[("none", "INTEGER")])]).await.err().unwrap();
        assert!(error.contains("no column \"none\""), "{error}");

        let bad = Arc::new(open(Settings::default(), vec![typed("bad.csv", &[("price", "DOUBLE")])]).await.unwrap());
        let served = serving([("d", governed(bad, vec![GrantSpec::new("main", "t", "select", None)]).await)]);
        let mut client = Client::with_context(&served, Arc::new([].into()), &["d"]).await;
        let error = client.alone(1, &plans::all_of(&["d", "main", "t"])).await.expect_err("x is not a DOUBLE");
        assert!(error.to_string().contains("DOUBLE"), "{error}");
    });
}

#[test]
fn values_that_do_not_fit_fail_only_where_seen() {
    run(async {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("bad.csv");
        std::fs::write(&path, "id,name,price,cat\n1,a,1.5,c\n2,b,x,c\n").unwrap();
        let spec = TableSpec {
            columns: vec![("price".to_owned(), "DOUBLE".parse().unwrap())],
            ..TableSpec::new("main", "t", path.display().to_string())
        };
        let hiding = || vec![GrantSpec::new("main", "t", "select", Some("name <> 'b'"))];
        let files = Arc::new(open(Settings::default(), vec![spec.clone()]).await.unwrap());
        assert!(files.tables()[0].reading_can_fail);
        let seen = async |served| {
            let mut client = Client::with_context(&served, Arc::new([].into()), &["d"]).await;
            let found = client.alone(1, &plans::all_of(&["d", "main", "t"])).await.unwrap();
            found.iter().map(|batch| batch.num_rows()).sum::<usize>()
        };

        let own = serving([("d", governed(Arc::clone(&files), hiding()).await)]);
        assert_eq!(seen(own).await, 1);

        let held: Arc<dyn provider::Provider> = Arc::new(open(Settings::default(), vec![spec]).await.unwrap());
        let catalog = n6k_fusion_provider_narrowed::Narrowed::new(held);
        assert_eq!(catalog.set_grants(hiding()).await.unwrap(), []);
        assert_eq!(seen(serving([("d", Arc::new(catalog) as _)])).await, 1);
    });
}

#[test]
fn what_cannot_be_served_of_a_sheet_is_refused() {
    run(async {
        let directory = tempfile::tempdir().unwrap();
        let at = |name: &str| directory.path().join(name).display().to_string();
        write_xlsx(
            Path::new(&at("t.xlsx")),
            &[("s", vec![vec![text("a"), None, text("a")], vec![number(1.0), number(2.0), number(3.0)]])],
        );
        write_xlsx(Path::new(&at("dup.xlsx")), &[("s", vec![vec![text("a"), text("a")]])]);
        write_xlsx(Path::new(&at("empty.xlsx")), &[("s", vec![])]);
        std::fs::write(at("t.csv"), "a\n1\n").unwrap();
        let sheet = |path: &str, sheet: &str| TableSpec {
            sheet: Some(sheet.to_owned()),
            ..TableSpec::new("main", "t", at(path))
        };
        for (spec, why) in [
            (TableSpec::new("main", "t", at("*.xlsx")), "one file"),
            (sheet("t.xlsx", "none"), "no sheet \"none\""),
            (TableSpec::new("main", "t", at("t.xlsx")), "no name"),
            (TableSpec::new("main", "t", at("dup.xlsx")), "two columns"),
            (TableSpec::new("main", "t", at("empty.xlsx")), "empty"),
            (sheet("t.csv", "s"), "only an xlsx file has sheets"),
        ] {
            let path = spec.path.clone();
            let error =
                open(Settings::default(), vec![spec]).await.err().unwrap_or_else(|| panic!("{path} was served"));
            assert!(error.contains(why), "{path}: {error}");
        }
    });
}

/// Serves `directory`'s files to a request with `?key=k`, a part of one for a `Range`.
async fn http_server(directory: std::path::PathBuf) -> String {
    use axum::extract::{Path as Asked, Query};
    use axum::http::{HeaderMap, StatusCode};
    use axum::response::IntoResponse;

    let serve = move |Asked(path): Asked<String>, Query(query): Query<Vec<(String, String)>>, headers: HeaderMap| {
        let file = directory.join(path);
        async move {
            if !query.contains(&("key".to_owned(), "k".to_owned())) {
                return StatusCode::FORBIDDEN.into_response();
            }
            let Ok(body) = std::fs::read(file) else { return StatusCode::NOT_FOUND.into_response() };
            let Some(range) = headers.get("range") else { return body.into_response() };
            let (start, end) = range.to_str().unwrap().trim_start_matches("bytes=").split_once('-').unwrap();
            let (start, end): (usize, usize) = (start.parse().unwrap(), end.parse().unwrap());
            (StatusCode::PARTIAL_CONTENT, body[start..=end.min(body.len() - 1)].to_vec()).into_response()
        }
    };
    let router = axum::Router::new().route("/{*path}", axum::routing::get(serve));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let at = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
    at
}

#[test]
fn files_are_read_over_http() {
    run(async {
        let directory = tempfile::tempdir().unwrap();
        let held = [row(1, "ann", 1.5, "x"), row(2, "bob", 2.5, "y")];
        write(&directory.path().join("items.parquet"), &held);
        write_csv(&directory.path().join("items.csv"), &held);
        write_xlsx(&directory.path().join("items.xlsx"), &[("s", items_sheet(&held))]);
        let at = http_server(directory.path().to_owned()).await;

        for file in ["items.parquet", "items.csv", "items.xlsx"] {
            let spec = TableSpec::new("main", "items", format!("{at}/{file}?key=k"));
            let database = Arc::new(open(Settings::default(), vec![spec]).await.unwrap());
            let grants = vec![GrantSpec::new("main", "items", "select", None)];
            let served = serving([("d", governed(database, grants).await)]);
            let mut client = Client::with_context(&served, Arc::new([].into()), &["d"]).await;
            let found = client.alone(1, &plans::all_of(&["d", "main", "items"])).await.unwrap();
            assert_eq!(rows(&found), held, "{file}");
        }
        for (path, why) in [
            (format!("{at}/*.csv?key=k"), "name one file"),
            (format!("{at}/dir/?key=k"), "name one file"),
            (format!("{at}/items.csv"), "403"),
            (format!("{at}/none.csv?key=k"), "no files"),
        ] {
            let error = opened("t", path.clone()).await.err().unwrap_or_else(|| panic!("{path} was served"));
            assert!(error.contains(why), "{path}: {error}");
        }
    });
}

/// Against an S3 at `N6K_TEST_S3`, such as MinIO, of user and password `minioadmin`, with a bucket `n6k-test`.
#[test]
fn files_are_read_from_s3() {
    use object_store::ObjectStoreExt;

    let Ok(endpoint) = std::env::var("N6K_TEST_S3") else {
        eprintln!("N6K_TEST_S3 is not set: skipped");
        return;
    };
    run(async {
        let s3 = n6k_fusion_provider_files::S3Settings {
            region: Some("us-east-1".to_owned()),
            endpoint: Some(endpoint.clone()),
            access_key_id: Some("minioadmin".to_owned()),
            secret_access_key: Some("minioadmin".to_owned()),
            ..Default::default()
        };
        let bucket = object_store::aws::AmazonS3Builder::new()
            .with_bucket_name("n6k-test")
            .with_region("us-east-1")
            .with_endpoint(&endpoint)
            .with_allow_http(true)
            .with_access_key_id("minioadmin")
            .with_secret_access_key("minioadmin")
            .build()
            .unwrap();
        let directory = tempfile::tempdir().unwrap();
        let held = [row(1, "ann", 1.5, "x"), row(2, "bob", 2.5, "y")];
        write(&directory.path().join("a.parquet"), &held[..1]);
        write(&directory.path().join("b.parquet"), &held[1..]);
        write_csv(&directory.path().join("items.csv"), &held);
        write_xlsx(&directory.path().join("items.xlsx"), &[("s", items_sheet(&held))]);
        for (file, at) in [
            ("a.parquet", "orders/a.parquet"),
            ("b.parquet", "orders/b.parquet"),
            ("items.csv", "items.csv"),
            ("items.xlsx", "items.xlsx"),
        ] {
            let bytes = std::fs::read(directory.path().join(file)).unwrap();
            bucket.put(&object_store::path::Path::from(at), bytes.into()).await.unwrap();
        }

        let settings = Settings { s3, ..Default::default() };
        for path in ["s3://n6k-test/items.csv", "s3://n6k-test/items.xlsx", "s3://n6k-test/orders/*.parquet"] {
            let spec = TableSpec::new("main", "items", path);
            let database = Arc::new(open(settings.clone(), vec![spec]).await.unwrap());
            let grants = vec![GrantSpec::new("main", "items", "select", None)];
            let served = serving([("d", governed(database, grants).await)]);
            let mut client = Client::with_context(&served, Arc::new([].into()), &["d"]).await;
            let found = client.alone(1, &plans::all_of(&["d", "main", "items"])).await.unwrap();
            let mut found = rows(&found);
            found.sort_by_key(|row| row.0);
            assert_eq!(found, held, "{path}");
        }
        let none = TableSpec::new("main", "t", "s3://n6k-test/none/*.csv");
        let error = open(settings, vec![none]).await.err().unwrap();
        assert!(error.contains("no files"), "{error}");
    });
}

/// Against the Dropbox of `DROPBOX_ACCESS_TOKEN`, or of `DROPBOX_REFRESH_TOKEN` and `DROPBOX_APP_KEY`, which holds
/// `/test/parquet/{a,b}.parquet` and `/test/csv/{a,b}.csv` of rows 1 to 3, and `/targets.xlsx`.
#[test]
fn files_are_read_from_dropbox() {
    if std::env::var("DROPBOX_ACCESS_TOKEN").is_err() && std::env::var("DROPBOX_REFRESH_TOKEN").is_err() {
        eprintln!("no Dropbox credentials: skipped");
        return;
    }
    run(async {
        let held = [row(1, "ann", 1.5, "x"), row(2, "bob", 2.5, "y"), row(3, "cy", 3.5, "z")];
        for path in ["dropbox:///test/parquet/*.parquet", "dropbox:///test/csv/*.csv"] {
            let spec = TableSpec::new("main", "items", path);
            let database = Arc::new(open(Settings::default(), vec![spec]).await.unwrap());
            let grants = vec![GrantSpec::new("main", "items", "select", None)];
            let served = serving([("d", governed(database, grants).await)]);
            let mut client = Client::with_context(&served, Arc::new([].into()), &["d"]).await;
            let found = client.alone(1, &plans::all_of(&["d", "main", "items"])).await.unwrap();
            let mut found = rows(&found);
            found.sort_by_key(|row| row.0);
            assert_eq!(found, held, "{path}");
        }
        let sheet = opened("t", "dropbox:///targets.xlsx".to_owned()).await.unwrap();
        assert_eq!(types_of(&sheet, "t"), pairs(&[("region", "VARCHAR"), ("year", "BIGINT"), ("target", "BIGINT")]));
        let error = opened("t", "dropbox:///none/*.csv".to_owned()).await.err().unwrap();
        assert!(error.contains("no files"), "{error}");
    });
}

fn blocking() -> Settings {
    Settings {
        block_local_files: true,
        block_networks: n6k_fusion_common::net::BlockNetworks::sandbox(),
        env: Some(Default::default()),
        ..Default::default()
    }
}

#[test]
fn local_files_are_blocked() {
    run(async {
        let directory = tempfile::tempdir().unwrap();
        write(&directory.path().join("items.parquet"), &[row(1, "ann", 1.5, "x")]);
        let at = directory.path().display();
        for path in [format!("{at}/items.parquet"), format!("{at}/*.parquet"), format!("file://{at}/items.parquet")] {
            let spec = TableSpec::new("main", "t", path.clone());
            let error = open(blocking(), vec![spec]).await.err().unwrap_or_else(|| panic!("{path}"));
            assert!(error.contains("local files are blocked"), "{path}: {error}");
        }
    });
}

#[test]
fn blocked_networks_are_not_reached() {
    run(async {
        let directory = tempfile::tempdir().unwrap();
        write(&directory.path().join("items.parquet"), &[row(1, "ann", 1.5, "x")]);
        let at = http_server(directory.path().to_owned()).await;
        let port = at.rsplit(':').next().unwrap();
        for path in [format!("{at}/items.parquet?key=k"), format!("http://localhost:{port}/items.parquet?key=k")] {
            let spec = TableSpec::new("main", "t", path.clone());
            let error = open(blocking(), vec![spec]).await.err().unwrap_or_else(|| panic!("{path}"));
            assert!(error.contains("blocked network"), "{path}: {error}");
        }
    });
}

#[test]
fn redirects_into_blocked_networks_are_not_followed() {
    use axum::response::Redirect;

    run(async {
        let router = axum::Router::new().route(
            "/items.parquet",
            axum::routing::get(|| async { Redirect::temporary("http://[::1]:1/items.parquet") }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let redirecting = format!("http://{}/items.parquet", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });

        let settings = Settings {
            block_networks: n6k_fusion_common::net::BlockNetworks::parse(&["::1/128"]).unwrap(),
            ..Default::default()
        };
        let spec = TableSpec::new("main", "t", redirecting.clone());
        let error = open(settings, vec![spec]).await.err().unwrap_or_else(|| panic!("{redirecting}"));
        assert!(error.contains("blocked network"), "{error}");
    });
}

#[test]
fn dropbox_credentials_come_from_env_when_given() {
    run(async {
        let spec = TableSpec::new("main", "t", "dropbox:///none.csv");
        let error = open(blocking(), vec![spec]).await.err().unwrap();
        assert!(error.contains("there are no Dropbox credentials"), "{error}");
    });
}
