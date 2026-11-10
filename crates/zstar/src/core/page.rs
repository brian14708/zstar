use std::{collections::VecDeque, sync::Arc};

use crate::{Entry, cache::SharedPage, metadata::PageExtensions};

pub(crate) enum PageEntry {
    Owned(Entry, Option<Arc<PageExtensions>>),
    Shared(Arc<Entry>, Option<Arc<PageExtensions>>),
}

impl PageEntry {
    pub(crate) fn metadata(&self) -> &Entry {
        match self {
            Self::Owned(entry, _) => entry,
            Self::Shared(entry, _) => entry,
        }
    }

    pub(crate) fn into_parts(self) -> (Arc<Entry>, Option<Arc<PageExtensions>>) {
        match self {
            Self::Owned(entry, extensions) => (Arc::new(entry), extensions),
            Self::Shared(entry, extensions) => (entry, extensions),
        }
    }
}

impl From<PageEntry> for Arc<Entry> {
    fn from(entry: PageEntry) -> Self {
        entry.into_parts().0
    }
}

pub(super) enum Page {
    Owned(VecDeque<Entry>, Option<Arc<PageExtensions>>),
    Shared { page: SharedPage, next: usize },
}

impl Default for Page {
    fn default() -> Self {
        Self::Owned(VecDeque::new(), None)
    }
}

impl Page {
    pub(super) fn owned(entries: Vec<Entry>, extensions: Option<Arc<PageExtensions>>) -> Self {
        Self::Owned(entries.into(), extensions)
    }

    pub(super) const fn shared(page: SharedPage) -> Self {
        Self::Shared { page, next: 0 }
    }

    pub(super) fn is_empty(&self) -> bool {
        match self {
            Self::Owned(entries, _) => entries.is_empty(),
            Self::Shared { page, next } => *next == page.entries.len(),
        }
    }

    pub(super) fn skip_before(&mut self, name: &str) {
        match self {
            Self::Owned(entries, _) => {
                let count = entries.partition_point(|entry| entry.path.as_str() < name);
                entries.drain(..count);
            }
            Self::Shared { page, next } => {
                *next += page.entries[*next..].partition_point(|entry| entry.path.as_str() < name);
            }
        }
    }

    pub(super) fn pop_front(&mut self) -> Option<PageEntry> {
        match self {
            Self::Owned(entries, flag) => entries
                .pop_front()
                .map(|entry| PageEntry::Owned(entry, flag.clone())),
            Self::Shared { page, next } => {
                let entry = page.entries.get(*next)?;
                *next += 1;
                Some(PageEntry::Shared(
                    Arc::clone(entry),
                    page.extensions.clone(),
                ))
            }
        }
    }

    pub(super) fn take(&mut self, name: &str) -> Option<PageEntry> {
        match self {
            Self::Owned(entries, flag) => {
                let position = entries.iter().position(|entry| entry.path == name)?;
                entries
                    .swap_remove_back(position)
                    .map(|entry| PageEntry::Owned(entry, flag.clone()))
            }
            Self::Shared { page, .. } => page
                .find(name)
                .map(|entry| PageEntry::Shared(Arc::clone(entry), page.extensions.clone())),
        }
    }

    pub(super) fn contains_directory(&self, name: &str) -> bool {
        match self {
            Self::Owned(entries, _) => entries
                .iter()
                .any(|entry| entry.path == name && entry.kind.is_dir()),
            Self::Shared { page, .. } => page.find(name).is_some_and(|entry| entry.kind.is_dir()),
        }
    }
}
