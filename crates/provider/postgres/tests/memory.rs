//! A program of its own, for its allocator.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

use datafusion::arrow::ipc::writer::StreamWriter;
use n6k_fusion_core::memory::ServerMemory;
use n6k_fusion_crossing::frame::{FT_LINK_CLOSE, FT_LINK_END, FT_STREAM_CREDIT, FT_STREAM_DATA};
use n6k_fusion_testing::client::{CONTROL, Client, Link, ROWS, payload};
use n6k_fusion_testing::contract::Provider;
use n6k_fusion_testing::memory::{Row, batch, items};
use n6k_fusion_testing::plans::{Functions, WIDTH, all_of, captured, field, inserting, literal, select, table};
use n6k_fusion_testing::{run, serving_within};

#[path = "all/upstream.rs"]
#[allow(dead_code)]
mod upstream;

struct Measured;

static HELD: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for Measured {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let held = HELD.fetch_add(layout.size(), Ordering::Relaxed) + layout.size();
        PEAK.fetch_max(held, Ordering::Relaxed);
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, at: *mut u8, layout: Layout) {
        HELD.fetch_sub(layout.size(), Ordering::Relaxed);
        unsafe { System.dealloc(at, layout) }
    }
}

#[global_allocator]
static MEASURED: Measured = Measured;

const MB: usize = 1 << 20;
const FRAMES: i64 = 320;
const ROWS_A_FRAME: i64 = 400;

/// What was held at once while `work` ran, beyond what was before it.
async fn grew<T>(work: impl Future<Output = T>) -> (T, usize) {
    let before = HELD.load(Ordering::Relaxed);
    PEAK.store(before, Ordering::Relaxed);
    let done = work.await;
    (done, (PEAK.load(Ordering::Relaxed) - before) / MB)
}

/// One test: each would count what another holds.
#[test]
fn limits_hold() {
    run(async {
        insert_over_the_limit_is_refused().await;
        select_into_is_not_held().await;
        wide_rows_are_read_a_few_at_a_time().await;
    });
}

/// 128 MB into 32, sent as a client sends it: each frame whole, and only as credits allow.
async fn insert_over_the_limit_is_refused() {
    let postgres = upstream::InPostgres::make(&[]).await;
    let served = serving_within(ServerMemory::new(1024 * MB, 32 * MB), [("pg", postgres.database())]);
    let mut client = Client::new(&served, &["pg"]).await;
    let link = client.link(1, None);
    let sending = async {
        client.control(link, &format!("PLAN\n0\n1\n0\n{}", captured("insert", &[])));
        let mut writer = StreamWriter::try_new(Vec::new(), &items()).unwrap();
        let text = "n".repeat(1024);
        let mut credits = 8;
        for frame in 0..FRAMES {
            let ids = frame * ROWS_A_FRAME..(frame + 1) * ROWS_A_FRAME;
            let rows: Vec<Row> = ids.map(|id| (id, Some(text.clone()), None, None)).collect();
            writer.write(&batch(&rows)).unwrap();
            client.data(link, ROWS, true, &payload("0 0 0 0", &std::mem::take(writer.get_mut())));
            credits -= 1;
            while credits == 0 {
                let (header, _) = client.recv().await;
                if header.frame_type() == FT_LINK_END {
                    return header.str("exception_message").unwrap().to_owned();
                }
                assert_eq!(header.frame_type(), FT_STREAM_CREDIT);
                credits += header.int("n").unwrap();
            }
        }
        panic!("128 MB were taken");
    };
    let (error, grew) = grew(sending).await;
    assert!(error.contains("32 MB") && error.contains("fewer rows"), "{error}");
    assert!(grew < 64, "{grew} MB were held");
    postgres.settles().await;
    assert_eq!(postgres.count("SELECT count(*) FROM main.items").await, 0);
}

/// INSERT INTO items SELECT id + 1000000, … FROM items: Postgres reads and writes a million rows, and the server none.
async fn select_into_is_not_held() {
    let postgres = upstream::InPostgres::make(&[]).await;
    let fill = "INSERT INTO main.items SELECT i, 'n', 1, 'x' FROM generate_series(1, 1000000) i";
    postgres.admin.batch_execute(fill).await.unwrap();
    let served = serving_within(ServerMemory::new(1024 * MB, 8 * MB), [("pg", postgres.database())]);
    let mut client = Client::new(&served, &["pg"]).await;
    let mut functions = Functions::default();
    let id = functions.call("add", "i64", &[field(0), literal("i64", "1000000")]);
    let source = select(table(&["pg", "main", "items"]), WIDTH, &[id, field(1), field(2), field(3)]);
    let plan = functions.declared_in(inserting(source));
    let link = client.link(1, None);
    let (done, grew) = grew(client.with_patience(120).run(link, &plan)).await;
    done.unwrap();
    client.end(link, "COMMIT").await.unwrap();
    assert!(grew < 16, "{grew} MB were held");
    assert_eq!(postgres.count("SELECT count(*) FROM main.items").await, 2_000_000);
}

/// 2,000 rows of 40 KB are 80 MB: read in a transaction and alone, by a client that may use 32.
async fn wide_rows_are_read_a_few_at_a_time() {
    let postgres = upstream::InPostgres::make(&[]).await;
    let fill = "INSERT INTO main.items SELECT i, repeat(md5(i::text), 1250), 1, 'x' FROM generate_series(1, 2000) i";
    postgres.admin.batch_execute(fill).await.unwrap();
    let served = serving_within(ServerMemory::new(1024 * MB, 32 * MB), [("pg", postgres.database())]);
    let mut client = Client::new(&served, &["pg"]).await;
    let all = all_of(&["pg", "main", "items"]);
    client.with_patience(60);
    for ends_transaction in [0, 1] {
        let link = client.link(1, None);
        client.control(link, &format!("PLAN\n{ends_transaction}\n1\n0\n{all}"));
        let (sent, grew) = grew(read_and_let_go(&mut client, link)).await;
        assert!(sent >= 2000 * 40_000, "{sent} bytes were sent");
        assert!(grew < 64, "{grew} MB were held");
        client.on(FT_LINK_CLOSE, link, Vec::new());
    }
}

/// How many bytes of rows a statement sends. `Client::reply` would hold them all.
async fn read_and_let_go(client: &mut Client, link: Link) -> usize {
    let mut sent = 0;
    loop {
        let (header, body) = client.recv().await;
        assert_eq!(header.str("exception_message"), None);
        match (header.frame_type(), header.int("stream")) {
            (FT_STREAM_DATA, Some(CONTROL)) | (FT_LINK_END, _) => return sent,
            (FT_STREAM_DATA, Some(stream)) => {
                sent += body.len();
                if header.bool("fin") == Some(true) {
                    client.on(FT_STREAM_CREDIT, link, vec![("stream", stream.into()), ("n", 1.into())]);
                }
            }
            _ => {}
        }
    }
}
