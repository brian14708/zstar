use std::sync::Arc;

use super::{Archive, Page, PageEntry, ReadSource, found};
use crate::{
    Result,
    error::{invalid, malformed, not_directory},
    metadata::MetadataScan,
};

pub(crate) struct Entries {
    archive: Arc<Archive>,
    page_index: usize,
    buffer: Page,
    scan: MetadataScan,
    prefix: String,
    max_depth: Option<usize>,
    started: bool,
    done: bool,
}

impl Archive {
    pub(crate) fn entries(self: &Arc<Self>, path: &str, max_depth: Option<usize>) -> Entries {
        Entries {
            archive: Arc::clone(self),
            page_index: 0,
            buffer: Page::default(),
            scan: MetadataScan::default(),
            prefix: if path.is_empty() {
                String::new()
            } else {
                format!("{path}/")
            },
            max_depth,
            started: path.is_empty() && max_depth != Some(0),
            done: false,
        }
    }
}

impl Entries {
    async fn start(&mut self, source: &impl ReadSource) -> Result<()> {
        if self.max_depth == Some(0) {
            return Err(invalid("max_depth must be positive"));
        }
        let parent = self.prefix.strip_suffix('/').expect("directory prefix");
        let root = found(self.archive.lookup(source, parent).await?)?;
        if !root.metadata().kind.is_dir() {
            return Err(not_directory(
                parent,
                format!("{parent:?} is not a directory"),
            ));
        }
        source.check_snapshot()?;
        self.scan = MetadataScan::under(parent);
        self.page_index = self
            .archive
            .directory
            .route(&self.prefix)
            .unwrap_or(self.archive.directory.pages.len());
        self.started = true;
        Ok(())
    }

    #[inline]
    pub(crate) fn pop(&mut self, source: &impl ReadSource) -> Option<Result<PageEntry>> {
        if self.done {
            return None;
        }
        if let Err(error) = source.check_snapshot() {
            self.stop();
            return Some(Err(error));
        }

        let entry = if self.prefix.is_empty() && self.max_depth.is_none() {
            self.buffer.pop_front()?
        } else {
            match self.pop_scoped()? {
                Ok(entry) => entry,
                Err(error) => return Some(Err(error)),
            }
        };
        let metadata = entry.metadata();
        if let Err(error) = self.scan.accept(metadata, self.archive.limits.max_entries) {
            self.stop();
            return Some(Err(error));
        }
        if self.buffer.is_empty() {
            self.scan.retain_future_parents(&metadata.path);
        }
        Some(Ok(entry))
    }

    fn pop_scoped(&mut self) -> Option<Result<PageEntry>> {
        while let Some(entry) = self.buffer.pop_front() {
            let path = entry.metadata().path.as_str();
            let Some(relative) = path.strip_prefix(&self.prefix) else {
                if path < self.prefix.as_str() {
                    self.buffer.skip_before(&self.prefix);
                    continue;
                }
                self.stop();
                return None;
            };
            if let Some(depth) = self.max_depth
                && let Some((slash, _)) = relative.match_indices('/').nth(depth - 1)
            {
                // Wait for the first descendant before skipping. Siblings
                // such as "a!" sort between "a" and "a/child".
                let parent = &path[..self.prefix.len() + slash];
                if !self.scan.contains_directory(parent) {
                    self.stop();
                    return Some(Err(malformed("missing explicit directory ancestor")));
                }
                // ASCII '0' immediately follows '/'. Seek past the whole
                // subtree, whether it ends in this page or a later one.
                let next = format!("{parent}0");
                self.buffer.skip_before(&next);
                if self.buffer.is_empty() {
                    // The routed page can start with more descendants.
                    self.scan.retain_future_parents(path);
                    self.page_index = self
                        .archive
                        .directory
                        .route(&next)
                        .unwrap_or(self.archive.directory.pages.len());
                }
                continue;
            }
            return Some(Ok(entry));
        }
        None
    }

    pub(crate) async fn next(&mut self, source: &impl ReadSource) -> Result<Option<PageEntry>> {
        if self.started
            && let Some(entry) = self.pop(source)
        {
            return entry.map(Some);
        }
        self.next_page(source).await
    }

    // Iterators and streams try pop directly, so buffered entries skip the page read future.
    pub(crate) async fn next_page(
        &mut self,
        source: &impl ReadSource,
    ) -> Result<Option<PageEntry>> {
        if !self.started && !self.done {
            self.start(source).await.inspect_err(|_| self.stop())?;
        }
        while !self.done && self.page_index < self.archive.directory.pages.len() {
            self.buffer = Page::default();
            let page = self.archive.read_page(source, self.page_index, None).await;
            self.buffer = page.inspect_err(|_| self.stop())?;
            self.page_index += 1;
            if let Some(entry) = self.pop(source) {
                return entry.map(Some);
            }
        }
        self.stop();
        Ok(None)
    }

    fn stop(&mut self) {
        self.done = true;
        self.buffer = Page::default();
        self.scan = MetadataScan::default();
    }
}
