//! Metadata cache reuse across archive clones.

mod common;

use std::{
    ops::Range,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use bytes::Bytes;
use common::archive;
use zstar::{Archive, Member, ReaderOptions, Result, Source};

struct Counted {
    bytes: Bytes,
    reads: Arc<AtomicUsize>,
}

impl Source for Counted {
    fn size(&self) -> u64 {
        self.bytes.size()
    }

    fn read_range(&self, range: Range<u64>) -> Result<Bytes> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        Source::read_range(&self.bytes, range)
    }
}

#[test]
fn default_cache_reuses_pages_across_clones() {
    let reads = Arc::new(AtomicUsize::new(0));
    let source = Counted {
        bytes: archive(1),
        reads: reads.clone(),
    };
    let archive = Archive::with_options(
        source,
        ReaderOptions {
            footer_prefetch_bytes: 0,
            ..ReaderOptions::default()
        },
    )
    .unwrap();
    let expected: Vec<_> = archive
        .entries()
        .map(|entry| entry.unwrap().into_metadata())
        .collect();
    let count = reads.load(Ordering::SeqCst);
    for entry in &expected {
        assert_eq!(
            archive
                .clone()
                .get(&entry.path)
                .unwrap()
                .map(Member::into_metadata),
            Some(entry.clone())
        );
    }
    assert_eq!(
        reads.load(Ordering::SeqCst),
        count,
        "validated pages and ancestors must hit the cache"
    );
    assert_eq!(
        archive
            .entries()
            .inspect(|entry| assert!(entry.is_ok()))
            .count(),
        expected.len()
    );
}
