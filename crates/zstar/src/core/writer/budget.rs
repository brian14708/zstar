//! CBOR item counts and depths in the manifest schema. The root has depth
//! zero. Count every map key and container, including empty arrays and maps.

use crate::{
    Entry, ExtensionFields, ExtensionValue, Limits, Result, error::limit, limits::check,
    metadata::PageExtensions,
};

#[derive(Default, Clone, Copy)]
pub(super) struct Budget {
    pub(super) items: u64,
    depth: u32,
}

impl Budget {
    pub(super) fn page(page: Option<&PageExtensions>) -> Self {
        let mut result = Self { items: 3, depth: 1 }; // map, "entries", array
        if let Some(page) = page {
            result.fields(&page.fields, 1);
        }
        result
    }

    pub(super) fn record(&mut self, entry: &Entry, extents: u64, offsets: u64) {
        self.add(8, 3); // record, six scalar values, extents array
        if extents > 0 {
            self.add(extents.saturating_mul(3).saturating_add(offsets), 5);
        }
        if !entry.optional_attributes.is_empty() || entry.kind.is_symlink() {
            self.add(1, 3);
            if entry.kind.is_symlink() {
                self.add(2, 4);
            }
            self.fields(&entry.optional_attributes, 4);
        }
    }

    pub(super) const fn directory() -> Self {
        Self { items: 5, depth: 1 } // map, "pages", array, "version", 1
    }

    pub(super) fn descriptor(&mut self, page: Option<&PageExtensions>) {
        self.add(5, 3);
        if let Some(page) = page
            && !page.attributes.is_empty()
        {
            self.add(1, 3);
            self.fields(&page.attributes, 4);
        }
    }

    fn add(&mut self, count: u64, depth: u32) {
        self.items = self.items.saturating_add(count);
        self.depth = self.depth.max(depth);
    }

    fn fields(&mut self, fields: &ExtensionFields, depth: u32) {
        for (_, value) in fields.values() {
            self.field(value, depth);
        }
    }

    pub(super) fn field(&mut self, value: &ExtensionValue, depth: u32) {
        self.add(1, depth);
        self.value(value, depth);
    }

    fn value(&mut self, value: &ExtensionValue, depth: u32) {
        self.add(1, depth);
        match value {
            ExtensionValue::Array(items) => {
                for item in items {
                    self.value(item, depth + 1);
                }
            }
            ExtensionValue::Map(pairs) => {
                for (_, item) in pairs {
                    self.field(item, depth + 1);
                }
            }
            _ => {}
        }
    }

    pub(super) fn check(self, limits: &Limits) -> Result<()> {
        if self.depth > limits.max_depth.min(128) {
            return Err(limit(
                "CBOR nesting budget exceeded (implementation ceiling 128)",
            ));
        }
        check(self.items, limits.max_items, "CBOR item budget exceeded")
    }
}
