//! A program of its own, for its allocator.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

use datafusion::arrow::ipc::writer::StreamWriter;
use n6k_fusion_crossing::frame::{FT_STREAM_CREDIT, FT_STREAM_END};
use n6k_fusion_testing::client::{Client, ROWS, payload};
use n6k_fusion_testing::contract::Provider;
use n6k_fusion_testing::memory::{Row, batch, items};
use n6k_fusion_testing::plans::captured;
use n6k_fusion_testing::{run, serving};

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

/// 128 MB, sent as a client sends it: each frame whole, and only as credits allow.
#[test]
fn long_insert_is_not_held_in_memory() {
    run(async {
        let postgres = upstream::InPostgres::make(&[]).await;
        let served = serving([("pg", postgres.database())]);
        let mut client = Client::new(&served, &["pg"]).await;
        let link = client.link(1, None);
        let before = HELD.load(Ordering::Relaxed);
        PEAK.store(before, Ordering::Relaxed);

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
                assert_eq!(header.frame_type(), FT_STREAM_CREDIT);
                credits += header.int("n").unwrap();
            }
        }
        client.on(FT_STREAM_END, link, vec![("stream", ROWS.into())]);
        client.with_patience(120).reply(link).await.unwrap();
        client.end(link, "COMMIT").await.unwrap();

        let grew = (PEAK.load(Ordering::Relaxed) - before) / MB;
        assert_eq!(postgres.count("SELECT count(*) FROM main.items").await, FRAMES * ROWS_A_FRAME);
        assert!(grew < 64, "128 MB of rows took {grew} MB");
    });
}
