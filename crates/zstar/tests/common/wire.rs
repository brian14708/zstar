use bytes::Bytes;

pub(super) const FOOTER_SIZE: usize = 44;

pub(super) fn metadata_start(bytes: &[u8]) -> usize {
    bytes.len() - FOOTER_SIZE - footer_length(bytes, 8)
}

pub(super) fn directory_start(bytes: &[u8]) -> usize {
    bytes.len() - FOOTER_SIZE - footer_length(bytes, 24)
}

fn footer_length(bytes: &[u8], offset: usize) -> usize {
    let footer = &bytes[bytes.len() - FOOTER_SIZE..];
    usize::try_from(u64::from_le_bytes(
        footer[offset..offset + 8].try_into().unwrap(),
    ))
    .unwrap()
}

pub(super) fn compress_frame(raw: &[u8]) -> Vec<u8> {
    let mut codec = zstd_safe::CCtx::create();
    codec
        .set_parameter(zstd_safe::CParameter::ChecksumFlag(true))
        .unwrap();
    let mut encoded = Vec::with_capacity(zstd_safe::compress_bound(raw.len()));
    codec.compress2(&mut encoded, raw).unwrap();
    encoded
}

pub(super) fn replace_metadata(
    archive: &[u8],
    page: Option<&[u8]>,
    directory: impl FnOnce(u64) -> Vec<u8>,
) -> Bytes {
    fn wrap(raw: &[u8]) -> Vec<u8> {
        let frame = compress_frame(raw);
        let mut wrapper = 0x184d_2a5e_u32.to_le_bytes().to_vec();
        wrapper.extend_from_slice(&u32::try_from(frame.len()).unwrap().to_le_bytes());
        wrapper.extend_from_slice(&frame);
        wrapper
    }

    let mut archive = archive[..metadata_start(archive)].to_vec();
    let wrapped_page = page.map(wrap).unwrap_or_default();
    let directory = directory(wrapped_page.len() as u64);
    let wrapped_directory = wrap(&directory);
    archive.extend_from_slice(&wrapped_page);
    archive.extend_from_slice(&wrapped_directory);
    archive.extend_from_slice(&0x184d_2a5f_u32.to_le_bytes());
    archive.extend_from_slice(&36_u32.to_le_bytes());
    for length in [
        wrapped_page.len() + wrapped_directory.len(),
        page.map_or(0, <[u8]>::len) + directory.len(),
        wrapped_directory.len(),
        directory.len(),
    ] {
        archive.extend_from_slice(&(length as u64).to_le_bytes());
    }
    archive.extend_from_slice(b"Z*01");
    archive.into()
}

pub(super) fn encode(value: &impl serde::Serialize) -> Vec<u8> {
    let mut bytes = Vec::new();
    ciborium::into_writer(value, &mut bytes).unwrap();
    bytes
}

pub(super) fn local_frame(extent: &zstar::Extent) -> (u64, u64) {
    let zstar::ExtentSource::Local {
        frame_offset,
        frame_size,
    } = extent.source
    else {
        panic!("expected local extent");
    };
    (frame_offset, frame_size)
}

pub(super) fn external_locator(extent: &zstar::Extent) -> Option<&str> {
    match &extent.source {
        zstar::ExtentSource::External { locator } => Some(locator),
        _ => None,
    }
}
