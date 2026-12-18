//! DuckDB's single join, of a subquery used as a value: one row at most for each left row.

use std::sync::Arc;

use n6k_fusion_core::database::Database;
use n6k_fusion_testing::client::Client;
use n6k_fusion_testing::memory::{Memory, row};
use n6k_fusion_testing::plans::{Functions, WIDTH, field, query, table};
use n6k_fusion_testing::{run, serving};
use serde_json::{Value as Json, json};

/// `main.items` with itself, on `cat`: each row of `x` meets two.
fn single(join_type: &str, enhancement: Option<Json>) -> Json {
    let mut functions = Functions::default();
    let on = functions.call("equal", "bool", &[field(3), field(WIDTH + 3)]);
    let mut join = json!({
        "left": table(&["main", "items"]), "right": table(&["main", "items"]), "expression": on, "type": join_type
    });
    if let Some(enhancement) = enhancement {
        join["advancedExtension"] = json!({ "enhancement": enhancement });
    }
    functions.declared_in(query(json!({ "join": join }), 2 * WIDTH))
}

fn rows(value: &str) -> Json {
    json!({ "@type": "type.googleapis.com/crossing.Compat", "options": [{ "name": "compat_single_rows", "preference": [value] }] })
}

async fn answer(plan: &Json) -> Result<usize, String> {
    let memory = Memory::new(&[row(1, "a", 1.0, "x"), row(2, "b", 2.0, "x"), row(3, "c", 3.0, "y")]);
    let mut client = Client::new(&serving([("d", Arc::new(memory) as Arc<dyn Database>)]), &["d"]).await;
    client.alone(1, plan).await.map(|batches| batches.iter().map(|b| b.num_rows()).sum())
}

#[test]
fn more_than_one_row_fails_unless_any_one_will_do() {
    run(async {
        let error = answer(&single("JOIN_TYPE_LEFT_SINGLE", None)).await.unwrap_err();
        assert!(error.contains("More than one row returned by a subquery used as an expression"), "{error}");
        assert_eq!(
            answer(&single("JOIN_TYPE_LEFT_SINGLE", Some(rows("error"))))
                .await
                .map_err(|e| e.contains("More than one row")),
            Err(true)
        );
        assert_eq!(answer(&single("JOIN_TYPE_LEFT_SINGLE", Some(rows("any")))).await, Ok(3));
    });
}

#[test]
fn compat_single_rows_is_refused_elsewhere() {
    run(async {
        for plan in [single("JOIN_TYPE_LEFT", Some(rows("any"))), single("JOIN_TYPE_LEFT_SINGLE", Some(rows("most")))] {
            let error = answer(&plan).await.unwrap_err();
            assert!(error.contains("compat_single_rows"), "{error}");
        }
    });
}
