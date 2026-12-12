//! Measurement, not a test: how long the segments of a snapshot capture hold
//! the owner (one segment per step, each one synced). `REPLICA_MEASURE_GB=3 cargo test --release -p replica-core --test
//! measure_snapshot -- --ignored --nocapture`.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use replica_core::{capture::Plan, local::Name, segment::Segments, tracking::Tracking};
use replica_sqlite::host::Dir;
use std::{io::Write, time::Instant};
#[test]
#[ignore = "a measurement over gigabytes"]
fn measure_a_whole_snapshot_capture() {
    let gb: u64 = std::env::var("REPLICA_MEASURE_GB").map_or(1, |s| s.parse().unwrap());
    let root = std::path::PathBuf::from(
        std::env::var("REPLICA_MEASURE_DIR")
            .unwrap_or_else(|_| std::env::temp_dir().display().to_string()),
    )
    .join(format!("replica-measure-{}", std::process::id()));
    std::fs::create_dir_all(&root).unwrap();
    let pages = gb * (1 << 30) / 4096;
    {
        // Pages as a document database has them: text that compresses about
        // five times, every page different.
        let mut f = std::io::BufWriter::new(std::fs::File::create(root.join("db")).unwrap());
        let mut page = vec![0u8; 4096];
        let mut x = 0x9E37_79B9_7F4A_7C15_u64;
        for n in 0..pages {
            for (i, b) in page.iter_mut().enumerate() {
                if i % 5 == 0 {
                    x ^= x << 13;
                    x ^= x >> 7;
                    x ^= x << 17;
                    *b = (x >> 32) as u8;
                } else {
                    *b = b'a' + ((n as usize + i) % 23) as u8;
                }
            }
            if n == 0 {
                page[..16].copy_from_slice(b"SQLite format 3\0");
                page[16..18].copy_from_slice(&4096u16.to_be_bytes());
            }
            f.write_all(&page).unwrap();
        }
        f.flush().unwrap();
        f.get_ref().sync_all().unwrap();
    }
    for compress in [false, true] {
        let mut dir = Dir::new(&root).unwrap();
        let path = Name::new("db").unwrap();
        let tracking = Tracking::new(path, 1 << 25).unwrap();
        let began = Instant::now();
        let mut plan = Plan::new(
            &mut dir,
            path,
            &tracking,
            true,
            0,
            Segments {
                bytes: 4 << 20,
                compress,
            },
        )
        .unwrap()
        .unwrap();
        // One segment per step, as the owner takes them in its quiet moments.
        let (mut steps, mut longest) = (0_u32, 0_u128);
        loop {
            let step = Instant::now();
            let more = plan.step(&mut dir).unwrap();
            steps += 1;
            longest = longest.max(step.elapsed().as_millis());
            if !more {
                break;
            }
        }
        let capture = plan.finish(&mut dir).unwrap();
        let ms = began.elapsed().as_millis();
        println!(
            "MEASURE snapshot gb={gb} compress={compress} total_ms={ms} steps={steps} \
             step_avg_ms={} step_max_ms={longest} read_ms={} hash_ms={} write_ms={} \
             spool_bytes={}",
            ms / u128::from(steps),
            capture.stats.read_ms,
            capture.stats.hash_ms,
            capture.stats.write_ms,
            capture.stats.bytes,
        );
    }
    std::fs::remove_dir_all(&root).unwrap();
}
