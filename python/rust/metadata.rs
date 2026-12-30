use pyo3::{
    IntoPyObjectExt,
    exceptions::PyValueError,
    prelude::*,
    sync::PyOnceLock,
    types::{PyBool, PyBytes, PyDict, PyInt, PyString, PyTuple, PyType},
};
use zstar::{
    Entry, EntryKind, ExtensionFields, ExtensionValue, Extent, ExtentSource, Limits, ReaderOptions,
    WriteEntry, WriterOptions,
};

// Extract directly into the SDK's types, without a second set of Rust structs.
fn limits(options: &Bound<'_, PyAny>) -> PyResult<Limits> {
    let v = options.getattr("limits")?;
    Ok(Limits {
        max_frame_bytes: v.getattr("max_frame_bytes")?.extract()?,
        max_read_bytes: v.getattr("max_read_bytes")?.extract()?,
        max_pages: v.getattr("max_pages")?.extract()?,
        max_entries: v.getattr("max_entries")?.extract()?,
        max_extents: v.getattr("max_extents")?.extract()?,
        max_items: v.getattr("max_items")?.extract()?,
        max_depth: v.getattr("max_depth")?.extract()?,
    })
}

pub(crate) fn reader_options(v: &Bound<'_, PyAny>) -> PyResult<ReaderOptions> {
    Ok(ReaderOptions {
        limits: limits(v)?,
        footer_prefetch_bytes: v.getattr("footer_prefetch_bytes")?.extract()?,
        metadata_cache_bytes: v.getattr("metadata_cache_bytes")?.extract()?,
        max_cached_frame_bytes: v.getattr("max_cached_frame_bytes")?.extract()?,
        max_external_sources: v.getattr("max_external_sources")?.extract()?,
    })
}

pub(crate) fn writer_options(v: &Bound<'_, PyAny>) -> PyResult<WriterOptions> {
    Ok(WriterOptions {
        limits: limits(v)?,
        frame_size: v.getattr("frame_size")?.extract()?,
        page_size: v.getattr("page_size")?.extract()?,
        compression_level: v.getattr("compression_level")?.extract()?,
        max_staging_bytes: v.getattr("max_staging_bytes")?.extract()?,
    })
}

fn input_map(v: &Bound<'_, PyAny>, depth: u32) -> PyResult<Vec<(String, ExtensionValue)>> {
    v.call_method0("items")?
        .try_iter()?
        .map(|pair| {
            let (key, value): (String, Bound<'_, PyAny>) = pair?.extract()?;
            Ok((key, input_value(&value, depth)?))
        })
        .collect()
}

fn input_value(v: &Bound<'_, PyAny>, depth: u32) -> PyResult<ExtensionValue> {
    if depth > 128 {
        return Err(PyValueError::new_err("extension nesting exceeds 128"));
    }
    if v.is_instance_of::<PyBool>() {
        Ok(ExtensionValue::Bool(v.extract()?))
    } else if v.is_instance_of::<PyInt>() {
        v.extract::<u64>()
            .map(ExtensionValue::Unsigned)
            .or_else(|_| v.extract::<i64>().map(ExtensionValue::Negative))
    } else if v.is_instance_of::<PyString>() {
        Ok(ExtensionValue::Text(v.extract()?))
    } else if let Ok(bytes) = v.cast::<PyBytes>() {
        Ok(ExtensionValue::Bytes(bytes.as_bytes().to_vec()))
    } else if let Ok(seq) = v.cast::<PyTuple>() {
        Ok(ExtensionValue::Array(
            seq.iter()
                .map(|item| input_value(&item, depth + 1))
                .collect::<PyResult<_>>()?,
        ))
    } else {
        Ok(ExtensionValue::Map(input_map(v, depth + 1)?))
    }
}

fn input_attributes(v: &Bound<'_, PyAny>) -> PyResult<ExtensionFields> {
    let fields = v.getattr("optional_attributes")?;
    if fields.is_empty()? {
        return Ok(ExtensionFields::default());
    }
    ExtensionFields::try_new(input_map(&fields, 0)?).map_err(crate::error::native)
}

pub(crate) fn write_entry(v: &Bound<'_, PyAny>) -> PyResult<WriteEntry> {
    let path = v.getattr("path")?.extract::<String>()?;
    let entry = match (
        v.getattr("kind")?.extract::<String>()?.as_str(),
        v.getattr("target")?.extract::<Option<String>>()?,
        v.getattr("size")?.extract()?,
    ) {
        ("file", None, size) => WriteEntry::file(path, size),
        ("directory", None, 0) => WriteEntry::directory(path),
        ("symlink", Some(target), 0) => WriteEntry::symlink(path, target),
        _ => return Err(PyValueError::new_err("invalid entry kind, target or size")),
    };
    Ok(entry
        .with_mode(v.getattr("mode")?.extract()?)
        .with_uid(v.getattr("uid")?.extract()?)
        .with_gid(v.getattr("gid")?.extract()?)
        .with_mtime_ns(v.getattr("mtime_ns")?.extract()?)
        .with_attributes(input_attributes(v)?))
}

fn input_extent(v: &Bound<'_, PyAny>) -> PyResult<Extent> {
    let offset = v.getattr("offset")?.extract()?;
    let length = v.getattr("length")?.extract()?;
    match v.getattr("source")?.extract::<String>()?.as_str() {
        "local" => Ok(Extent::local(
            v.getattr("frame_offset")?.extract()?,
            v.getattr("frame_size")?.extract()?,
            offset,
            length,
        )),
        "external" => Ok(Extent::external(
            v.getattr("locator")?.extract::<String>()?,
            offset,
            length,
        )),
        "zero" if offset == 0 => Ok(Extent::zero(length)),
        _ => Err(PyValueError::new_err("invalid extent")),
    }
}

pub(crate) fn input_extents(extents: &Bound<'_, PyTuple>) -> PyResult<Vec<Extent>> {
    extents.iter().map(|e| input_extent(&e)).collect()
}

fn attributes<'py>(
    py: Python<'py>,
    map: &[(String, ExtensionValue)],
) -> PyResult<Bound<'py, PyAny>> {
    let dict = PyDict::new(py);
    for (key, value) in map {
        dict.set_item(key, extension(py, value)?)?;
    }
    Ok(dict.into_any())
}

fn extension<'py>(py: Python<'py>, value: &ExtensionValue) -> PyResult<Bound<'py, PyAny>> {
    match value {
        ExtensionValue::Unsigned(v) => v.into_bound_py_any(py),
        ExtensionValue::Negative(v) => v.into_bound_py_any(py),
        ExtensionValue::Bool(v) => v.into_bound_py_any(py),
        ExtensionValue::Text(v) => v.into_bound_py_any(py),
        ExtensionValue::Bytes(v) => v.as_slice().into_bound_py_any(py),
        ExtensionValue::Map(map) => attributes(py, map),
        ExtensionValue::Array(arr) => {
            let values = arr
                .iter()
                .map(|v| extension(py, v))
                .collect::<PyResult<Vec<_>>>()?;
            Ok(PyTuple::new(py, values)?.into_any())
        }
        _ => Err(PyValueError::new_err("unsupported extension value")),
    }
}

pub(crate) fn extent<'py>(py: Python<'py>, e: &Extent) -> PyResult<Bound<'py, PyAny>> {
    static EXTENT: PyOnceLock<Py<PyType>> = PyOnceLock::new();
    let class = EXTENT.import(py, "zstar.types", "Extent")?;
    let kwargs = PyDict::new(py);
    kwargs.set_item("offset", e.offset)?;
    kwargs.set_item("length", e.length)?;
    let source = match &e.source {
        ExtentSource::Local {
            frame_offset,
            frame_size,
        } => {
            kwargs.set_item("frame_offset", frame_offset)?;
            kwargs.set_item("frame_size", frame_size)?;
            "local"
        }
        ExtentSource::External { locator } => {
            kwargs.set_item("locator", locator)?;
            "external"
        }
        ExtentSource::Zero => "zero",
        _ => return Err(PyValueError::new_err("unknown extent source")),
    };
    class.call((source,), Some(&kwargs))
}

pub(crate) fn entry(py: Python<'_>, e: &Entry) -> PyResult<Py<PyAny>> {
    static ENTRY: PyOnceLock<Py<PyType>> = PyOnceLock::new();
    let (kind, target) = match &e.kind {
        EntryKind::File => ("file", None),
        EntryKind::Directory => ("directory", None),
        EntryKind::Symlink { target } => ("symlink", Some(target.as_str())),
        _ => return Err(PyValueError::new_err("unknown entry kind")),
    };
    let extents = e
        .extents
        .iter()
        .map(|v| extent(py, v))
        .collect::<PyResult<Vec<_>>>()?;
    Ok(ENTRY
        .import(py, "zstar.types", "Entry")?
        .call_method1(
            "_from_archive",
            (
                &e.path,
                kind,
                e.mode,
                e.uid,
                e.gid,
                e.mtime_ns,
                e.size,
                target,
                PyTuple::new(py, extents)?,
                attributes(py, e.optional_attributes.values())?,
            ),
        )?
        .unbind())
}
