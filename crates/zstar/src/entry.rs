macro_rules! implement_entry_reader {
    ($($lifetime:lifetime)?) => {
        impl<$($lifetime,)? S, U: ExternalResolver> EntryReader<$($lifetime,)? S, U> {
            /// The validated metadata retained when this member was opened.
            #[must_use]
            pub fn metadata(&self) -> &$crate::Entry {
                self.cursor.metadata()
            }

            /// The current logical position, without performing I/O.
            #[must_use]
            pub const fn position(&self) -> u64 {
                self.cursor.position
            }
        }

        #[cfg(feature = "bindings")]
        impl<$($lifetime,)? S: Source, U: ExternalResolver> $crate::bindings::ReaderState
            for EntryReader<$($lifetime,)? S, U>
        {
            fn checked_read_len(&self, offset: u64, length: u64) -> $crate::Result<usize> {
                self.archive.check_snapshot()?;
                self.cursor.checked_read_len(offset, length)
            }
        }

        impl<$($lifetime,)? S, U: ExternalResolver> std::fmt::Debug for EntryReader<$($lifetime,)? S, U> {
            fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.debug_struct("EntryReader")
                    .field("metadata", self.metadata())
                    .field("position", &self.position())
                    .finish_non_exhaustive()
            }
        }
    };
}

pub(crate) use implement_entry_reader;

macro_rules! implement_member {
    ($default:ty) => {
        /// A validated member bound to its archive snapshot.
        ///
        /// Handles own shared metadata and source state and may outlive the archive.
        /// Use `metadata()` to inspect any member kind and `open()` to read a regular file.
        pub struct Member<S, U: ExternalResolver = $default> {
            pub(super) archive: Archive<S, U>,
            metadata: std::sync::Arc<$crate::Entry>,
            page_extensions: Option<std::sync::Arc<$crate::metadata::PageExtensions>>,
        }

        impl<S, U: ExternalResolver> Member<S, U> {
            pub(crate) fn new(archive: Archive<S, U>, metadata: $crate::core::PageEntry) -> Self {
                let (metadata, page_extensions) = metadata.into_parts();
                Self {
                    archive,
                    metadata,
                    page_extensions,
                }
            }

            /// The exact relative path stored in the archive.
            #[must_use]
            pub fn path(&self) -> &str {
                &self.metadata.path
            }

            /// The validated metadata for this snapshot-bound member.
            #[must_use]
            pub fn metadata(&self) -> &$crate::Entry {
                &self.metadata
            }

            pub(crate) fn copy_extensions(&self) -> $crate::Result<$crate::metadata::CopyExtensions>
            where
                S: Source,
            {
                self.archive.check_snapshot()?;
                Ok($crate::metadata::CopyExtensions {
                    page: self.page_extensions.clone(),
                    directory: self.archive.inner.core.directory.fields.clone(),
                })
            }

            /// Detach the metadata from this handle, cloning it only if shared.
            #[must_use]
            pub fn into_metadata(self) -> $crate::Entry {
                std::sync::Arc::unwrap_or_clone(self.metadata)
            }
        }

        impl<S, U: ExternalResolver> Clone for Member<S, U> {
            fn clone(&self) -> Self {
                Self {
                    archive: self.archive.clone(),
                    metadata: std::sync::Arc::clone(&self.metadata),
                    page_extensions: self.page_extensions.clone(),
                }
            }
        }

        impl<S, U: ExternalResolver> std::fmt::Debug for Member<S, U> {
            fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter
                    .debug_struct("Member")
                    .field("metadata", self.metadata())
                    .finish_non_exhaustive()
            }
        }
    };
}

pub(crate) use implement_member;
