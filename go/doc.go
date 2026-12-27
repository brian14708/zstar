// Package zstar reads and writes indexed Zstar .tar.zst archives.
//
// [OpenReader] opens a local archive. Close the returned [ReadCloser] when
// done. [NewReader] borrows a [Source], such as a [bytes.Reader] or
// an open file adapted with [NewFileSource].
// Both implement [fs.FS]. Use [Reader.Lookup] for metadata and [Entry.ReadAt]
// for positional reads. Exhausting [Reader.Entries] validates the manifest.
// [Reader.Verify] also checks the data frames and tar stream without fetching
// external objects. Set [ReaderOptions.Resolver] to resolve locators to
// decoded [Source] values on demand.
//
// [NewWriter] streams to a borrowed [io.Writer]. Use [Writer.WriteFile] for
// a byte slice, [Writer.WriteEntry] for a sized stream or [Writer.AddFS] for
// a directory tree. Use [Writer.WriteExtents] to reference external data.
// Check [Writer.Close] before publishing the archive.
// The caller owns the destination and any staging or cleanup on failure.
package zstar
