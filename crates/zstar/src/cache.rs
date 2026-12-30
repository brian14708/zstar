use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

use crate::{Entry, Limits, core::entry_memory, error::add, metadata::PageExtensions};

const PAGE_OVERHEAD: u64 = 2048;

/// Reader policy, including an optional cache shared by archive clones.
///
/// Override individual fields with struct update syntax:
/// `ReaderOptions { metadata_cache_bytes: 8 << 20, ..ReaderOptions::default() }`.
#[derive(Clone, Debug, Eq, PartialEq)]
#[expect(
    clippy::exhaustive_structs,
    reason = "support struct updates from Default"
)]
pub struct ReaderOptions {
    /// Limits on individual reads and archive structures.
    pub limits: Limits,
    /// Desired initial suffix read, including the footer. Defaults to 128 KiB.
    /// If the directory fits, opening needs only one source read and retains
    /// any complete encoded entry pages in the suffix for later use.
    /// Zero fetches only the footer first. Resource and source read limits may reduce this prefetch.
    pub footer_prefetch_bytes: u64,
    /// Maximum retained parsed metadata bytes, allocated as pages are accessed.
    /// Defaults to 64 MiB. Zero disables the parsed-page cache.
    pub metadata_cache_bytes: u64,
    /// Maximum decoded buffer capacity per shared frame. At most four
    /// verified frames are retained. Defaults to 1 MiB, matching the writer.
    /// Zero disables sharing. An open cursor can still pin its current frame.
    pub max_cached_frame_bytes: u64,
    /// Maximum distinct external locators per file cursor or range read.
    /// A locator counts from the first open attempt. Defaults to 4096.
    pub max_external_sources: usize,
}

impl Default for ReaderOptions {
    fn default() -> Self {
        Self {
            limits: Limits::default(),
            footer_prefetch_bytes: 128 << 10,
            metadata_cache_bytes: 64 << 20,
            max_cached_frame_bytes: 1 << 20,
            max_external_sources: 4096,
        }
    }
}

pub(crate) struct PageCache {
    capacity: u64,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    // Trees release their nodes on eviction. Unlike a Vec-based LRU, their
    // historical capacity cannot escape the retained-page memory accounting.
    pages: BTreeMap<usize, CachedPage>,
    order: BTreeMap<u64, usize>,
    clock: u64,
    bytes: u64,
}

struct CachedPage {
    page: SharedPage,
    stamp: u64,
}

#[derive(Clone)]
pub(crate) struct SharedPage {
    pub(crate) entries: Arc<[Arc<Entry>]>,
    pub(crate) entry_bytes: u64,
    pub(crate) extensions: Option<Arc<PageExtensions>>,
}

impl SharedPage {
    pub(crate) fn find(&self, name: &str) -> Option<&Arc<Entry>> {
        let index = self
            .entries
            .binary_search_by(|entry| entry.path.as_str().cmp(name))
            .ok()?;
        Some(&self.entries[index])
    }
}

impl State {
    fn tick(&mut self) -> u64 {
        if self.clock == u64::MAX {
            *self = Self::default();
        }
        self.clock += 1;
        self.clock
    }
}

impl PageCache {
    pub(crate) fn new(capacity: u64) -> Self {
        Self {
            capacity,
            state: Mutex::new(State::default()),
        }
    }

    pub(crate) const fn enabled(&self) -> bool {
        self.capacity != 0
    }

    pub(crate) fn get(&self, index: usize) -> Option<SharedPage> {
        if !self.enabled() {
            return None;
        }
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let tick = state.tick();
        let page = state.pages.get_mut(&index)?;
        let shared = page.page.clone();
        let previous = std::mem::replace(&mut page.stamp, tick);
        state.order.remove(&previous);
        state.order.insert(tick, index);
        drop(state);
        Some(shared)
    }

    pub(crate) fn insert(
        &self,
        index: usize,
        entries: Vec<Entry>,
        extensions: Option<Arc<PageExtensions>>,
    ) -> Result<SharedPage, Vec<Entry>> {
        // Reserve space for both cache trees, including sparsely occupied nodes.
        let Ok(entry_bytes) = entries.iter().try_fold(
            extensions
                .as_ref()
                .map_or(0, |extensions| extensions.memory()),
            |n, entry| add(n, entry_memory(entry)?),
        ) else {
            return Err(entries);
        };
        let Some(size) = entry_bytes
            .checked_add(PAGE_OVERHEAD)
            .filter(|&size| size <= self.capacity)
        else {
            return Err(entries);
        };
        let page = SharedPage {
            entries: entries.into_iter().map(Arc::new).collect(),
            entry_bytes,
            extensions,
        };
        let mut evicted = Vec::new();
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let tick = state.tick();
        if let Some(existing) = state.pages.get(&index) {
            return Ok(existing.page.clone());
        }
        while size > self.capacity - state.bytes {
            let (_, oldest) = state
                .order
                .pop_first()
                .expect("cache contains eviction candidate");
            let removed = state.pages.remove(&oldest).expect("LRU page exists");
            state.bytes -= removed.page.entry_bytes + PAGE_OVERHEAD;
            evicted.push(removed);
        }
        state.pages.insert(
            index,
            CachedPage {
                page: page.clone(),
                stamp: tick,
            },
        );
        state.order.insert(tick, index);
        state.bytes += size;
        drop(state);
        drop(evicted);
        Ok(page)
    }
}
