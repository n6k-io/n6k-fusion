//! Needs a warehouse, and a catalog it may write to: `N6K_FUSION_DATABRICKS_HOST`, `_WAREHOUSE`, `_CATALOG` and `_TOKEN`.
//! Without them, nothing here is tested. The catalog's `main` schema is made again.

use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::RecordBatch;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::util::display::array_value_to_string;
use futures::TryStreamExt;
use n6k_fusion_common::net::BlockNetworks;
use n6k_fusion_common::types::{Columns, Type, to_substrait};
use n6k_fusion_common::wire::plan::Work;
use n6k_fusion_core::Core;
use n6k_fusion_host_sql::Planner;
use n6k_fusion_protocol::provider::{self, ErrorKind, GrantSpec, Provider as _};
use n6k_fusion_protocol::substrait::proto::Plan;
use n6k_fusion_provider_databricks::{Auth, DatabricksProvider, Settings, Workspace};
use n6k_fusion_serving::sql::{Sql as _, SqlDialect};
use n6k_fusion_testing::contract::Provider;
use n6k_fusion_testing::memory::{Row, SECRET, everything, row, rows};
use n6k_fusion_testing::plans::{Functions, WIDTH, field, filter, literal, table};
use n6k_fusion_testing::run;
use n6k_fusion_testing::suite::{Makes, plan, read};
use serde_json::json;
use tokio::sync::{RwLock, RwLockReadGuard};

fn account() -> Option<(Settings, String)> {
    let of = |name: &str| std::env::var(format!("N6K_FUSION_DATABRICKS_{name}")).ok();
    let settings = Settings {
        url: format!("https://{}", of("HOST")?),
        warehouse: of("WAREHOUSE")?,
        auth: Auth::Token(of("TOKEN")?),
        block_networks: BlockNetworks::default(),
    };
    Some((settings, of("CATALOG")?))
}

/// `test`, where there is an account.
fn tried<T: Send>(test: impl Future<Output = T> + Send) {
    if account().is_some() {
        run(test);
    }
}

/// Every test uses the same schema. Of each table there now, what it was made with; `None` before the first.
static TABLES: RwLock<Option<HashMap<String, String>>> = RwLock::const_new(None);

struct InDatabricks {
    workspace: Arc<Workspace>,
    catalog: String,
    served: Arc<DatabricksProvider>,
    _there: RwLockReadGuard<'static, Option<HashMap<String, String>>>,
}

async fn done(workspace: &Arc<Workspace>, catalog: &str, sql: &str) {
    let none = Arc::new(Schema::empty());
    let statement = workspace.run(catalog, sql, Vec::new()).await.unwrap_or_else(|e| panic!("{sql}: {e:?}"));
    statement.rows(none).try_collect::<Vec<_>>().await.unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// `main` with each of `tables`, a name and what `CREATE TABLE` goes on with. No test changes one.
async fn made(tables: &[(&str, &str)]) -> InDatabricks {
    let (settings, catalog) = account().unwrap();
    let workspace = Workspace::open(settings).await.unwrap();
    let is_there =
        |there: &HashMap<String, String>, (name, of): &(&str, &str)| there.get(*name).is_some_and(|was| was == of);
    let mut there = TABLES.read().await;
    if !there.as_ref().is_some_and(|there| tables.iter().all(|table| is_there(there, table))) {
        drop(there);
        let mut alone = TABLES.write().await;
        if alone.is_none() {
            done(&workspace, &catalog, "DROP SCHEMA IF EXISTS main CASCADE").await;
            done(&workspace, &catalog, "CREATE SCHEMA main").await;
        }
        let now = alone.get_or_insert_default();
        let new = tables.iter().filter(|table| !is_there(now, table));
        let sqls: Vec<String> = new.map(|(name, of)| format!("CREATE OR REPLACE TABLE main.{name} {of}")).collect();
        futures::future::join_all(sqls.iter().map(|sql| done(&workspace, &catalog, sql))).await;
        now.extend(tables.iter().map(|(name, of)| ((*name).to_owned(), (*of).to_owned())));
        there = alone.downgrade();
    }
    let served = DatabricksProvider::open(Arc::clone(&workspace), &catalog).await.unwrap();
    assert_eq!(served.set_grants(everything()).await.unwrap(), []);
    InDatabricks { workspace, catalog, served: Arc::new(served), _there: there }
}

fn said(text: &Option<String>) -> String {
    text.as_ref().map_or_else(
        || "NULL".to_owned(),
        |text| format!("CAST(X'{}' AS STRING)", text.bytes().map(|b| format!("{b:02X}")).collect::<String>()),
    )
}

impl Provider for InDatabricks {
    const VERBS: &[&str] = &["select"];

    async fn make(rows: &[Row]) -> Self {
        let own = |rows: &[Row]| {
            let each = rows.iter().map(|(id, name, price, cat)| {
                let price = price.map_or("NULL".to_owned(), |price| format!("DOUBLE('{price}')"));
                format!("({id}L, {}, {price}, {})", said(name), said(cat))
            });
            let rows = each.chain(["(0L, '', DOUBLE(0), '')".to_owned()]).collect::<Vec<_>>().join(", ");
            format!(
                "AS SELECT CAST(id AS BIGINT) id, CAST(name AS STRING) name, CAST(price AS DOUBLE) price, \
                 CAST(cat AS STRING) cat FROM VALUES {rows} AS v(id, name, price, cat) WHERE id <> 0"
            )
        };
        made(&[("items", &own(rows)), ("hidden", &own(&[row(1, SECRET, 1.0, "x")]))]).await
    }

    fn provider(&self) -> Arc<dyn provider::Provider> {
        Arc::clone(&self.served) as _
    }

    async fn stored(&self) -> Vec<Row> {
        let sql = "SELECT id, name, price, cat FROM main.items ORDER BY id";
        let statement = self.workspace.run(&self.catalog, sql, Vec::new()).await.unwrap();
        let types = [DataType::Int64, DataType::Utf8, DataType::Float64, DataType::Utf8];
        let fields = types.into_iter().zip(0..).map(|(of, i)| Field::new(format!("c{i}"), of, true));
        let schema = Arc::new(Schema::new(fields.collect::<Vec<_>>()));
        rows(&statement.rows(schema).try_collect::<Vec<_>>().await.unwrap())
    }
}

struct Served;

impl Makes for Served {
    const ITEMS: &[&str] = &["d", "main", "items"];

    async fn make(rows: &[Row], grants: Vec<GrantSpec>) -> Arc<dyn provider::Provider> {
        let made = <InDatabricks as Provider>::make(rows).await;
        assert_eq!(made.served.set_grants(grants).await.unwrap(), []);
        let held = n6k_fusion_testing::wrapped::Wrapped::provider(
            Provider::provider(&made),
            provider::Commits::Alone,
            move |begun| {
                let _tables = &made._there;
                begun
            },
        );
        Arc::new(Core::new(vec![("d".to_owned(), held)]))
    }
}

macro_rules! each {
    ($module:ident, $of:ty: $($test:ident),+ $(,)?) => {
        mod $module {
            $(#[test] fn $test() { super::tried(n6k_fusion_testing::$module::$test::<$of>()) })+
        }
    };
}

each!(contract, super::InDatabricks:
    reads, select_filter_hides_rows, errors_of_a_read_do_not_tell_of_hidden_rows,
    undeclared_function_in_a_read_is_refused, undeclared_types_of_a_declared_function_are_refused,
    ungranted_table_is_unreachable, missing_context_refuses_the_open, clients_at_the_same_time_stay_apart,
    integers_are_summed,
);

each!(suite, super::Served:
    nothing_is_there_until_it_is_granted, reads_what_is_granted, a_transaction_reads_again,
    grant_reads_the_context, context_that_lacks_a_name_is_not_bound, errors_do_not_tell_of_hidden_rows,
    answers_each_item_it_is_asked,
);

fn texts(batches: &[RecordBatch]) -> Vec<Vec<String>> {
    let row = |batch: &RecordBatch, i| {
        (batch.columns().iter()).map(|column| array_value_to_string(column, i).unwrap()).collect::<Vec<_>>()
    };
    batches.iter().flat_map(|batch| (0..batch.num_rows()).map(move |i| row(batch, i))).collect()
}

async fn all(provider: &dyn provider::Provider, plan: Plan) -> Result<Vec<RecordBatch>, provider::Error> {
    provider.begin(true).await?.read(plan).await?.batches.try_collect().await
}

#[test]
fn types_are_read_and_compared() {
    tried(async {
        let made = made(&[(
            "types",
            "AS SELECT * FROM VALUES
            (true, 1Y, 2S, 3, 4L, FLOAT('1.5'), DOUBLE('NaN'), 1.25BD, 'plain' COLLATE UTF8_LCASE, X'00FF5C27',
             DATE'2026-01-01', TIMESTAMP'2026-01-01T10:00:00.5Z', TIMESTAMP_NTZ'2026-01-01 10:00:00', array(1, 2)),
            (NULL, NULL, NULL, NULL, 5L, NULL, NULL, NULL, 'PLAIN' COLLATE UTF8_LCASE, NULL, NULL, NULL, NULL, NULL)
            AS v(b, i8, i16, i32, i64, f, d, cost, name, bytes, day, at, seen, list)",
        )])
        .await;
        let t = made.served.tables().into_iter().find(|table| table.name == "types").unwrap();
        let types: Vec<String> = (t.columns.fields().iter().take(13))
            .map(|field| Type::try_from(field.as_ref()).unwrap().to_string())
            .collect();
        assert_eq!(
            types,
            [
                "BOOLEAN",
                "TINYINT",
                "SMALLINT",
                "INTEGER",
                "BIGINT",
                "FLOAT",
                "DOUBLE",
                "DECIMAL(3,2)",
                "VARCHAR",
                "BLOB",
                "DATE",
                "TIMESTAMP WITH TIME ZONE",
                "TIMESTAMP"
            ]
        );
        assert!(Columns::try_from(t.columns.as_ref()).unwrap().iter().nth(13).unwrap().unsupported.is_some());
        let names: Vec<&str> = t.columns.fields().iter().take(13).map(|field| field.name().as_str()).collect();
        let types: Vec<_> = (t.columns.fields().iter().take(13))
            .map(|field| serde_json::to_value(to_substrait(&Type::try_from(field.as_ref()).unwrap())).unwrap())
            .collect();
        let of_t = || {
            json!({ "read": {
                "baseSchema": { "names": names, "struct": { "types": types } }, "namedTable": { "names": ["main", "types"] }
            } })
        };
        let found = all(&*made.served, plan(of_t(), 13, &Functions::default())).await.unwrap();
        let mut found = texts(&found);
        found.sort_by(|a, b| a[4].cmp(&b[4]));
        assert_eq!(
            found[0],
            [
                "true",
                "1",
                "2",
                "3",
                "4",
                "1.5",
                "NaN",
                "1.25",
                "plain",
                "00ff5c27",
                "2026-01-01",
                "2026-01-01T10:00:00.500Z",
                "2026-01-01T10:00:00"
            ]
        );
        assert_eq!(found[1], ["", "", "", "", "5", "", "", "", "PLAIN", "", "", "", ""]);
        for (name, id) in [("plain", "4"), ("PLAIN", "5")] {
            let mut functions = Functions::default();
            let is = functions.call("equal", "bool", &[field(8), literal("string", name)]);
            let found = all(&*made.served, plan(filter(of_t(), is), 13, &functions)).await.unwrap();
            assert_eq!(texts(&found).iter().map(|row| row[4].clone()).collect::<Vec<_>>(), [id], "{name}");
        }
    });
}

#[test]
fn filter_ends_where_its_own_condition_does() {
    tried(async {
        let held = [row(1, "a", 1.0, "x"), row(2, ")", 2.0, "y'")];
        let made = <InDatabricks as Provider>::make(&held).await;
        let all = || plan(table(&["main", "items"]), WIDTH, &Functions::default());
        for filter in ["cat = 'x') OR (TRUE", "cat = 'x' /*", "TRUE; DROP TABLE main.items", "nope = 1", "cat", ""] {
            let grants = vec![GrantSpec::new("main", "items", "select", Some(filter))];
            assert_eq!(made.served.set_grants(grants).await.unwrap().len(), 1, "{filter:?}");
            assert_eq!(read(&*made.served, all()).await.unwrap_err().kind, ErrorKind::Invalid, "{filter:?}");
        }
        for (filter, shown) in [
            ("cat = 'x' -- ) OR TRUE", vec![1]),
            ("name = ')' AND cat = 'y\\''", vec![2]),
            ("name = \")\" OR `cat` = 'x\\\\'", vec![2]),
        ] {
            let grants = vec![GrantSpec::new("main", "items", "select", Some(filter))];
            assert_eq!(made.served.set_grants(grants).await.unwrap(), [], "{filter:?}");
            let ids: Vec<i64> = read(&*made.served, all()).await.unwrap().iter().map(|row| row.0).collect();
            assert_eq!(ids, shown, "{filter:?}");
        }
        assert_eq!(made.stored().await, held);
    });
}

#[test]
fn a_result_of_several_chunks_is_read_whole() {
    tried(async {
        let made = made(&[("big", "AS SELECT id, repeat('x', 50) || id AS s FROM range(1000000)")]).await;
        let of_t = json!({ "read": {
            "baseSchema": { "names": ["id", "s"], "struct": { "types": [{ "i64": {} }, { "string": {} }] } },
            "namedTable": { "names": ["main", "big"] }
        } });
        let found = all(&*made.served, plan(of_t, 2, &Functions::default())).await.unwrap();
        let ids = found.iter().flat_map(|batch| {
            use arrow::array::AsArray;
            batch.column(0).as_primitive::<arrow::datatypes::Int64Type>().values().to_vec()
        });
        let mut ids: Vec<i64> = ids.collect();
        ids.sort_unstable();
        assert!(ids.into_iter().eq(0..1_000_000));
    });
}

#[test]
fn sql_answers_as_duckdb_does() {
    tried(async {
        let held =
            [row(1, "ann", 1.5, "x"), (2, Some("Bob".into()), None, Some("y".into())), row(3, "c\\'y", 4.0, "x")];
        let made = <InDatabricks as Provider>::make(&held).await;
        let core = &Core::new(vec![("d".to_owned(), Provider::provider(&made))]);
        let asked = [
            ("SELECT median(id), median(price) FROM items", "2.0|2.75"),
            ("SELECT sum(id), count(*), count(price), min(name), max(price) FROM items", "6|3|2|Bob|4.0"),
            ("SELECT id FROM items WHERE name = 'c\\''y'", "3"),
            ("SELECT id FROM items WHERE name ILIKE 'bO%'", "2"),
            ("SELECT id FROM items WHERE name LIKE 'b%'", ""),
            ("SELECT id, NULL AS x FROM items ORDER BY id", "1|,2|,3|"),
            ("SELECT id / 2 FROM items ORDER BY id", "0.5,1.0,1.5"),
            ("SELECT id + 1 FROM items WHERE length(name) = 3 ORDER BY id", "2,3"),
            ("SELECT id FROM (SELECT * FROM items ORDER BY id DESC) s UNION ALL SELECT id FROM items", "3,2,1"),
            ("(SELECT id FROM items ORDER BY id DESC LIMIT 2) UNION ALL SELECT -1", "3,2,-1"),
            ("SELECT id FROM items ORDER BY id LIMIT 1 OFFSET 1", "2"),
            ("SELECT id FROM items ORDER BY id LIMIT 3000000000", "1,2,3"),
            ("SELECT id FROM items ORDER BY price NULLS FIRST", "2,1,3"),
            ("SELECT cat, count(*) AS n FROM items GROUP BY cat ORDER BY cat DESC", "y|1,x|2"),
            (
                "SELECT id, name, m FROM items FULL JOIN (SELECT id + 2 AS id, cat AS m FROM items) b USING (id) ORDER BY id",
                "1|ann|,2|Bob|,3|c\\'y|x,4||y,5||x",
            ),
            // NULL, where Databricks's own answers FALSE.
            ("SELECT id, id IN (SELECT price FROM items) FROM items ORDER BY id", "1|,2|,3|"),
            ("SELECT id FROM items WHERE (id IN (SELECT price FROM items)) IS NULL ORDER BY id", "1,2,3"),
            ("SELECT id FROM items WHERE id NOT IN (SELECT price FROM items)", ""),
            ("SELECT id FROM items a WHERE EXISTS (SELECT 1 FROM items b WHERE b.id > a.id) ORDER BY id", "1,2"),
            ("SELECT id, (SELECT max(b.id) FROM items b WHERE b.id < a.id) FROM items a ORDER BY id", "1|,2|1,3|2"),
            ("WITH t AS (SELECT id FROM items) SELECT a.id FROM t a JOIN t b ON a.id = b.id ORDER BY 1", "1,2,3"),
            ("SELECT id, row_number() OVER (ORDER BY id DESC) FROM items ORDER BY id", "1|3,2|2,3|1"),
        ];
        let answers = asked.map(|(sql, expected)| async move {
            let planned =
                Planner.plan(sql, SqlDialect::DuckDb, core, &[], Some("d")).await.map_err(|e| e.message).unwrap().work;
            let Work::Read(plan) = planned else { panic!("a read") };
            let mut transaction = core.begin(true).await.unwrap();
            let read = async { transaction.read(*plan).await?.batches.try_collect::<Vec<_>>().await };
            let given = read
                .await
                .map(|found| texts(&found).into_iter().map(|row| row.join("|")).collect::<Vec<_>>().join(","));
            let holds = given.as_ref().is_ok_and(|given| match sql.contains("s UNION ALL SELECT id") {
                true => given.starts_with(expected),
                false => given == expected,
            });
            (!holds).then(|| format!("{sql}: {given:?}, not {expected}"))
        });
        let wrong: Vec<String> = futures::future::join_all(answers).await.into_iter().flatten().collect();
        assert!(wrong.is_empty(), "{}", wrong.join("\n"));
    });
}
