//! Plans a real client sent.

use n6k_fusion_testing::client::Client;
use n6k_fusion_testing::memory::{holding, row};
use n6k_fusion_testing::{plans, run, serving};

#[test]
fn each_that_reads_is_run() {
    run(async {
        let held = [row(1, "apple", 1.5, "x"), row(2, "bob", 20.0, "y"), row(3, "cy", 30.0, "x")];
        for name in ["scan", "agg", "cte", "in_like_case", "limit_sort", "project_filter", "window"] {
            let mut client = Client::new(&serving([("db", holding(&held))]), &["db"]).await;
            client.alone(1, &plans::fixture(name)).await.unwrap_or_else(|e| panic!("{name}: {e}"));
        }
    });
}

/// Each of `main.items`; three of them read `main.more`, here itself.
#[test]
fn each_that_writes_is_run() {
    run(async {
        let held = [row(2, "bob", 20.0, "y"), row(4, "dee", 40.0, "x")];
        for name in ["update", "delete", "merge_same", "update_from_same", "delete_using_same"] {
            let mut client = Client::new(&serving([("db", holding(&held))]), &["db"]).await;
            let plan = plans::fixture(name).to_string().replace("\"more\"", "\"items\"");
            let link = client.link(1, None);
            let done = client.run(link, &serde_json::from_str(&plan).unwrap()).await;
            // It changes and deletes rows, which takes a hook of its own.
            match done {
                Err(error) if name == "merge_same" => assert!(error.contains("it has no merge hook"), "{error}"),
                done => drop(done.unwrap_or_else(|e| panic!("{name}: {e}"))),
            }
        }
    });
}
