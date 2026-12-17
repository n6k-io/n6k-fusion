use std::fs::File;
use std::path::Path;
use std::sync::Arc;

use datafusion::common::ScalarValue;
use datafusion::parquet::arrow::ArrowWriter;
use n6k_fusion_core::database::Database;
use n6k_fusion_core::grants::{Governed, GrantSpec};
use n6k_fusion_provider_files::FilesDatabase;
use n6k_fusion_testing::client::Client;
use n6k_fusion_testing::contract::Provider;
use n6k_fusion_testing::memory::{Row, SECRET, batch, row, rows};
use n6k_fusion_testing::{plans, run, serving};
use tempfile::TempDir;

fn write(path: &Path, rows: &[Row]) {
    let rows = batch(rows);
    let mut writer = ArrowWriter::try_new(File::create(path).unwrap(), rows.schema(), None).unwrap();
    writer.write(&rows).unwrap();
    writer.close().unwrap();
}

async fn opened(name: &str, path: String) -> Result<FilesDatabase, String> {
    FilesDatabase::open(vec![("main".to_owned(), name.to_owned(), path)]).await
}

struct Files {
    _directory: TempDir,
    database: Arc<FilesDatabase>,
    rows: Vec<Row>,
}

impl Provider for Files {
    async fn make(rows: &[Row]) -> Self {
        let directory = tempfile::tempdir().unwrap();
        let at = |name: &str| directory.path().join(name);
        std::fs::create_dir(at("items")).unwrap();
        for (n, half) in rows.chunks(rows.len().div_ceil(2).max(1)).enumerate() {
            write(&at(&format!("items/{n}.parquet")), half);
        }
        write(&at("hidden.parquet"), &[row(1, SECRET, 1.0, "x")]);
        let table = |name: &str, path: &str| ("main".to_owned(), name.to_owned(), at(path).display().to_string());
        let tables = vec![table("items", "items/*.parquet"), table("hidden", "hidden.parquet")];
        let database = Arc::new(FilesDatabase::open(tables).await.unwrap());
        Self { _directory: directory, database, rows: rows.to_vec() }
    }

    fn database(&self) -> Arc<dyn Database> {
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
);

#[test]
fn each_client_reaches_its_own_rows() {
    run(async {
        const HOSTILE: &str = "x' OR '1'='1";
        let held = [row(1, "ann", 1.0, "x"), row(2, "bob", 1.0, "x"), row(3, HOSTILE, 1.0, "x")];
        let files = Files::make(&held).await;
        let grants = vec![GrantSpec::new("main", "items", "select", Some("name = $sub"))];
        let served = serving([("d", Arc::new(Governed::new(files.database(), grants).unwrap()) as _)]);
        for (who, own) in ["ann", "bob", HOSTILE].into_iter().zip(&held) {
            let context = Arc::new([("sub".to_owned(), ScalarValue::from(who))].into());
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
            ("s3://bucket/*.parquet".to_owned(), "s3"),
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

fn names(database: &dyn Database) -> Vec<String> {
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
        let (changed, problems) = files.database().reopened().await.unwrap().unwrap();
        assert_eq!(changed.table("main", "hidden").unwrap().arrow_schema.fields().len(), 1);
        assert_eq!(problems, []);

        std::fs::remove_file(&hidden).unwrap();
        let (gone, problems) = changed.reopened().await.unwrap().unwrap();
        assert_eq!(names(&*gone), ["items"]);
        assert!(problems[0].0 == "main.hidden" && problems[0].1.contains("no files"), "{problems:?}");

        write(&hidden, &[row(1, SECRET, 1.0, "x")]);
        let (back, problems) = gone.reopened().await.unwrap().unwrap();
        assert_eq!((names(&*back), problems), (names(&*files.database()), vec![]));
    });
}

#[test]
fn added_table_is_there_beside_the_rest() {
    run(async {
        let files = Files::make(&[row(1, "ann", 1.0, "x")]).await;
        let path = files._directory.path().join("hidden.parquet").display().to_string();
        let add = |name: &str, path: &str| ("main".to_owned(), name.to_owned(), path.to_owned());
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
