// SPDX-License-Identifier: MIT OR Apache-2.0

//! Sigma camera format parser.
//! Extracts metadata from MOV/MP4 files (via SIGM atom containing TIFF IFD)
//! and from DNG files (which are TIFF files directly).

use std::io::*;
use std::sync::{ Arc, atomic::AtomicBool };

use crate::*;
use crate::tags_impl::*;
use crate::tiff_ifd::{is_tiff_header, read_u16, read_u32, read_string, parse_ifd_entries, extract_tiff_from_jpeg};
use memchr::memmem;


#[derive(Default)]
pub struct Sigma {
    pub model: Option<String>,
    pub lens: Option<String>,
    frame_readout_time: Option<f64>,
    mvhd_creation_time: Option<String>,
}

/// Data extracted from Sigma TIFF/EXIF metadata.
#[derive(Debug, Default)]
struct SigmaExifData {
    model: Option<String>,
    software: Option<String>,
    focal_length: Option<f64>,
    lens_model: Option<String>,
    focal_length_35mm: Option<u32>,
    default_crop_size: Option<(u32, u32)>,
    default_scale: Option<f64>,
    record_frame_rate: Option<f64>,
    datetime_original: Option<String>,
    offset_time_original: Option<String>,
    subsec_time_original: Option<String>,
    dc_crop: Option<bool>,
    focal_plane_geometry: Option<FocalPlaneGeometry>,
}

#[derive(Debug)]
struct FocalPlaneGeometry {
    dimensions: (u32, u32),
    unit_pixel_focal_length: f64,
}

impl Sigma {
    pub fn camera_type(&self) -> String {
        "Sigma".to_owned()
    }
    pub fn has_accurate_timestamps(&self) -> bool {
        false
    }
    pub fn possible_extensions() -> Vec<&'static str> {
        vec!["mp4", "mov", "dng"]
    }
    pub fn frame_readout_time(&self) -> Option<f64> {
        self.frame_readout_time
    }
    pub fn normalize_imu_orientation(v: String) -> String {
        v
    }

    /// `SIGM` must be a real ISOBMFF box, not four stray bytes of bitstream.
    ///
    /// `detect` only sees the raw head+tail buffer, which on a high-bitrate clip
    /// is almost entirely compressed video payload, and a bare 4-byte substring
    /// search matches that payload in roughly 0.5% of files (measured: 11 hits
    /// over 91 real non-Sigma clips x 24 probe tokens). Because a successful
    /// `detect` claims the file outright, one such collision took a Panasonic S9
    /// clip away from the Panasonic parser and left it with no lens metadata at
    /// all, which then blocked a whole 149-job batch on the lens-data gate.
    ///
    /// Anchoring on the preceding big-endian box size rejected every one of those
    /// collisions while still matching real Sigma boxes, whose sizes are 11152
    /// (fp), 11196 (fp L) and 158520 (BF) bytes.
    fn has_sigm_box(buffer: &[u8]) -> bool {
        let mut from = 0;
        while let Some(rel) = memmem::find(&buffer[from..], b"SIGM") {
            let pos = from + rel;
            if pos >= 4 {
                let size = u32::from_be_bytes([
                    buffer[pos - 4], buffer[pos - 3], buffer[pos - 2], buffer[pos - 1],
                ]) as usize;
                if size >= 8 && size <= buffer.len() {
                    return true;
                }
            }
            from = pos + 1;
        }
        false
    }

    pub fn detect<P: AsRef<std::path::Path>>(buffer: &[u8], _filepath: P, _options: &crate::InputOptions) -> Option<Self> {
        // DNG is TIFF, not ISOBMFF: there is no box structure to anchor against,
        // and `parse` routes it to parse_dng which never looks for a SIGM atom.
        // That path therefore keeps the original predicate unchanged.
        // Yield DNGs carrying Gyroflow Protobuf / FSG2 blocks to GyroflowProtobuf.
        if is_tiff_header(buffer) && crate::gyroflow::cdng::detect(buffer) {
            return None;
        }
        let claimed = if is_tiff_header(buffer) {
            memmem::find(buffer, b"SIGM").is_some() || memmem::find(buffer, b"SIGMA").is_some()
        } else {
            Self::has_sigm_box(buffer)
        };
        if claimed {
            return Some(Self {
                model: None,
                lens: None,
                frame_readout_time: None,
                mvhd_creation_time: util::extract_mvhd_creation_time(buffer),
            });
        }
        None
    }

    pub fn parse<T: Read + Seek, F: Fn(f64)>(&mut self, stream: &mut T, size: usize, _progress_cb: F, _cancel_flag: Arc<AtomicBool>, options: crate::InputOptions) -> Result<Vec<SampleInfo>> {
        let mut samples = Vec::new();
        let mut first_map = GroupedTagMap::new();

        // Determine if this is a DNG file by checking for TIFF header at start
        stream.seek(SeekFrom::Start(0))?;
        let mut header = [0u8; 4];
        stream.read_exact(&mut header)?;
        stream.seek(SeekFrom::Start(0))?;

        let is_dng = (header[0] == b'I' && header[1] == b'I' && header[2] == 0x2a && header[3] == 0x00)
                  || (header[0] == b'M' && header[1] == b'M' && header[2] == 0x00 && header[3] == 0x2a);

        let exif_data = if is_dng {
            self.parse_dng(stream, size)?
        } else {
            self.parse_mov(stream, size)?
        };

        // Get video track metadata (resolution, fps) — only for MOV/MP4
        let video_md = if !is_dng {
            stream.seek(SeekFrom::Start(0))?;
            util::get_video_metadata(stream, size).ok()
        } else {
            None
        };

        self.process_map(&mut first_map, &options, video_md.as_ref(), &exif_data, is_dng);

        samples.push(SampleInfo {
            tag_map: Some(first_map),
            ..Default::default()
        });

        Ok(samples)
    }

    /// Parse MOV/MP4: find moov/udta/SIGM atom containing TIFF IFD.
    fn parse_mov<T: Read + Seek>(&mut self, stream: &mut T, _size: usize) -> Result<SigmaExifData> {
        stream.seek(SeekFrom::Start(0))?;

        // First find moov atom
        let moov_data = self.find_moov_data(stream)?;
        let mut cursor = Cursor::new(moov_data.as_slice());
        let moov_len = moov_data.len() as u64;

        // Search inside moov for udta, or directly for SIGM
        let mut found_in_udta = None;
        while cursor.position() < moov_len {
            let (typ, _offs, size, header_size) = util::read_box(&mut cursor)?;
            let content_size = size as i64 - header_size;
            if content_size <= 0 { break; }

            if typ == util::fourcc("udta") {
                let start = cursor.position() as usize;
                let end = start + content_size as usize;
                if end <= moov_data.len() {
                    if let Some(result) = self.find_sigm_in_data(&moov_data[start..end]) {
                        found_in_udta = Some(result);
                        break;
                    }
                }
            }
            cursor.seek(SeekFrom::Current(content_size))?;
        }

        if let Some(result) = found_in_udta {
            return Ok(result);
        }

        // Fallback: search entire moov data for SIGM
        if let Some(result) = self.find_sigm_in_data(&moov_data) {
            return Ok(result);
        }

        Err(Error::new(ErrorKind::NotFound, "SIGM atom not found in MOV"))
    }

    fn find_moov_data<T: Read + Seek>(&self, stream: &mut T) -> Result<Vec<u8>> {
        loop {
            let (typ, _offs, size, header_size) = util::read_box(stream)?;
            let content_size = size as i64 - header_size;
            if content_size <= 0 { break; }

            if typ == util::fourcc("moov") {
                let mut data = vec![0u8; content_size as usize];
                stream.read_exact(&mut data)?;
                return Ok(data);
            }
            stream.seek(SeekFrom::Current(content_size))?;
        }
        Err(Error::new(ErrorKind::NotFound, "moov atom not found"))
    }

    fn find_sigm_in_data(&self, data: &[u8]) -> Option<SigmaExifData> {
        let mut cursor = Cursor::new(data);
        let len = data.len() as u64;
        while cursor.position() < len {
            let (typ, _offs, size, header_size) = util::read_box(&mut cursor).ok()?;
            let content_size = size as i64 - header_size;
            if content_size < 0 { break; }
            if content_size == 0 { continue; }

            if typ == util::fourcc("SIGM") {
                let start = cursor.position() as usize;
                let end = start + content_size as usize;
                if end <= data.len() {
                    let sigm_data = &data[start..end];
                    if let Some(result) = extract_exif_from_sigm(sigm_data) {
                        return Some(result);
                    }
                }
            }
            cursor.seek(SeekFrom::Current(content_size)).ok()?;
        }
        None
    }

    /// Parse DNG: read TIFF IFD from file start.
    fn parse_dng<T: Read + Seek>(&mut self, stream: &mut T, size: usize) -> Result<SigmaExifData> {
        // Read enough of the file for TIFF IFD parsing (up to 1MB should be plenty)
        let read_size = size.min(1024 * 1024);
        stream.seek(SeekFrom::Start(0))?;
        let mut data = vec![0u8; read_size];
        stream.read_exact(&mut data)?;
        parse_tiff_ifd(&data)
    }

    fn process_map(&mut self, map: &mut GroupedTagMap, options: &crate::InputOptions, video_md: Option<&VideoMetadata>, exif: &SigmaExifData, is_dng: bool) {
        let raw_model = exif.model.as_deref().unwrap_or("");

        // For DNG, use DefaultCropSize as resolution; for MOV use video track
        let (resolution_w, resolution_h) = if is_dng {
            exif.default_crop_size.unwrap_or((0, 0))
        } else {
            (
                video_md.map(|v| v.width as u32).unwrap_or(0),
                video_md.map(|v| v.height as u32).unwrap_or(0),
            )
        };
        let fps = video_md.map(|v| v.fps)
            .or(exif.record_frame_rate) // DNG: use CinemaDNG FrameRate tag
            .unwrap_or(0.0);

        // Write video/image resolution
        if resolution_w > 0 {
            util::insert_tag(map, tag!(parsed GroupId::Default, TagId::Custom("video_width".into()), "Video output width", u32, |v| format!("{} px", v), resolution_w, Vec::new()), options);
            util::insert_tag(map, tag!(parsed GroupId::Default, TagId::Custom("video_height".into()), "Video output height", u32, |v| format!("{} px", v), resolution_h, Vec::new()), options);
        }

        // DNG scale tag
        if is_dng {
            if let Some(scale) = exif.default_scale {
                util::insert_tag(map, tag!(parsed GroupId::Default, TagId::Custom("dng_scale".into()), "DNG default scale", f64, |v| format!("{:.6}", v), scale, Vec::new()), options);
            }
        }

        // Lens identity and focal length are independent metadata fields.
        if let Some(ref lens_name) = exif.lens_model {
            if !lens_name.is_empty() {
                self.lens = Some(lens_name.clone());
                util::insert_tag(map, tag!(parsed GroupId::Lens, TagId::DisplayName, "Lens name", String, |v| v.clone(), lens_name.clone(), Vec::new()), options);
            }
        }

        let focal_length = exif.focal_length.filter(|v| v.is_finite() && *v > 0.0);
        if let Some(fl) = focal_length {
            util::insert_tag(map, tag!(parsed GroupId::Lens, TagId::FocalLength, "Focal length", f32, |v| format!("{:.1} mm", v), fl as f32, Vec::new()), options);
        }
        let projection_focal = focal_length.or(options.user_focal_length.filter(|v| v.is_finite() && *v > 0.0));
        let dc_crop = if is_dng { None } else { exif.dc_crop };
        let native_unit_focal = exif.focal_plane_geometry.as_ref()
            .filter(|g| dc_crop.is_some() && g.dimensions == (resolution_w, resolution_h))
            .map(|g| g.unit_pixel_focal_length);
        let mut metadata = serde_json::Map::new();
        if let Some(cropped) = dc_crop {
            let view = if cropped { "APSC" } else { "FULL" };
            metadata.insert("dc_crop".into(), cropped.into());
            metadata.insert("view_angle".into(), view.into());
            metadata.insert("resolution_format_name".into(), view.into());
            // File identity remains available without the optional parameter database.
            self.model = Some("fp".into());
            util::insert_tag(map, tag!(parsed GroupId::Default, TagId::Name, "Camera model", String, |v| v.clone(), "fp".into(), Vec::new()), options);
        }
        if let Some(unit) = native_unit_focal {
            metadata.insert("unit_pixel_focal_length".into(), unit.into());
            metadata.insert("video_width".into(), resolution_w.into());
            metadata.insert("video_height".into(), resolution_h.into());
            metadata.insert("effective_sensor_width_mm".into(), (resolution_w as f64 / unit).into());
        }

        // scale_35mm = focal_length_35mm / focal_length
        let scale_35mm = match (exif.focal_length_35mm, focal_length) {
            (Some(fl35), Some(fl)) if fl35 > 0 && fl > 0.0 => Some(fl35 as f64 / fl),
            _ => None,
        };

        // Try JSON database first
        if let Some(db_path) = &options.camera_db_path {
            if let Ok(db) = crate::camera_db::CameraDatabase::load(db_path) {
                if let Some((model_name, model_data)) = db.process_model("SIGMA", raw_model, map, options) {
                    self.model = Some(model_name.to_string());
                    let sensor_w = model_data.sw;

                    // Native geometry already includes the capture crop; do not multiply it again.
                    let crop_factor = if let Some(unit) = native_unit_focal {
                        let crop = unit * sensor_w as f64 / resolution_w as f64;
                        util::insert_tag(map, tag!(parsed GroupId::Default, TagId::Custom("crop_factor".into()), "Crop factor", f64, |v| format!("{:.4}", v), crop, Vec::new()), options);
                        metadata.insert("crop_factor".into(), crop.into());
                        Some(crop)
                    } else if let Some(scale) = scale_35mm.filter(|s| (*s - 1.0).abs() > 0.01) {
                        util::insert_tag(map, tag!(parsed GroupId::Default, TagId::Custom("crop_factor".into()), "Crop factor", f64, |v| format!("{:.4}", v), scale, Vec::new()), options);
                        Some(scale)
                    } else if dc_crop == Some(true) {
                        // An explicit crop without valid geometry must not borrow full-frame defaults.
                        None
                    } else {
                        let tags = std::collections::HashMap::new();
                        Some(db.process_crop("SIGMA", model_name, resolution_w, resolution_h, fps, None, &tags, map, options))
                    };

                    let unit_px_fl = native_unit_focal.or_else(|| crop_factor
                        .filter(|_| resolution_w > 0 && sensor_w.is_finite() && sensor_w > 0.0)
                        .map(|crop| if scale_35mm.is_some_and(|s| (s - 1.0).abs() > 0.01) {
                            crop / 36.0 * resolution_w as f64
                        } else {
                            resolution_w as f64 * crop / sensor_w as f64
                        }));
                    insert_geometry_tags(map, unit_px_fl, projection_focal, options);
                    insert_metadata(map, &metadata, options);

                    // Readout
                    if self.frame_readout_time.is_none() {
                        let lookup_fps = if fps < 1.0 { 24.0 } else { fps };
                        let tags = std::collections::HashMap::new();
                        if let Some(rt) = db.process_readout("SIGMA", model_name, resolution_w, resolution_h, lookup_fps, 0.0, sensor_w, &tags, map, options) {
                            self.frame_readout_time = Some(rt);
                        }
                    }

                    // Creation date
                    // Sigma fp/fpl MOV: EXIF DateTimeOriginal is recording END time, use mvhd (start time) instead
                    let is_fp_mov = !is_dng && exif.model.as_deref().unwrap_or("").to_lowercase().contains("fp");
                    if is_fp_mov {
                        if let Some(ref mvhd_time) = self.mvhd_creation_time {
                            // mvhd is UTC; convert to local using EXIF timezone, then write with TZ
                            if let Some(ref tz) = exif.offset_time_original {
                                if let Some(local_str) = util::calculate_local_from_utc(mvhd_time, tz) {
                                    util::write_creation_date_tags(map, &local_str, Some(tz), exif.subsec_time_original.as_deref().or(Some("500")), options);
                                } else {
                                    util::write_creation_date_tags(map, mvhd_time, None, Some("500"), options);
                                }
                            } else {
                                util::write_creation_date_tags(map, mvhd_time, None, Some("500"), options);
                            }
                        } else if let Some(ref dt) = exif.datetime_original {
                            util::write_creation_date_tags(map, dt, exif.offset_time_original.as_deref(), exif.subsec_time_original.as_deref().or(Some("500")), options);
                        }
                    } else if let Some(ref dt) = exif.datetime_original {
                        util::write_creation_date_tags(map, dt, exif.offset_time_original.as_deref(), exif.subsec_time_original.as_deref().or(Some("500")), options);
                    } else if let Some(ref mvhd_time) = self.mvhd_creation_time {
                        util::write_creation_date_tags(map, mvhd_time, None, Some("500"), options);
                    }

                    // Frame rates
                    if fps > 0.0 {
                        util::insert_tag(map, tag!(parsed GroupId::Default, TagId::FrameRate, "Frame rate", f64, |v| format!("{:.3} fps", v), fps, Vec::new()), options);
                        util::insert_tag(map, tag!(parsed GroupId::Default, TagId::RecordFrameRate, "Record frame rate", f64, |v| format!("{:.3} fps", v), fps, Vec::new()), options);
                    }

                    // Image stabilization (no metadata source, default false)
                    util::insert_tag(map, tag!(parsed GroupId::Default, TagId::ImageStabilizer, "Image stabilization", bool, |v| if *v { "On" } else { "Off" }.into(), false, Vec::new()), options);

                    return; // JSON path complete
                }
            }
        }

        insert_geometry_tags(map, native_unit_focal, projection_focal, options);
        insert_metadata(map, &metadata, options);

        // Fallback creation date (no JSON db match)
        let is_fp_mov = !is_dng && exif.model.as_deref().unwrap_or("").to_lowercase().contains("fp");
        if is_fp_mov {
            if let Some(ref mvhd_time) = self.mvhd_creation_time {
                if let Some(ref tz) = exif.offset_time_original {
                    if let Some(local_str) = util::calculate_local_from_utc(mvhd_time, tz) {
                        util::write_creation_date_tags(map, &local_str, Some(tz), exif.subsec_time_original.as_deref().or(Some("500")), options);
                    } else {
                        util::write_creation_date_tags(map, mvhd_time, None, Some("500"), options);
                    }
                } else {
                    util::write_creation_date_tags(map, mvhd_time, None, Some("500"), options);
                }
            } else if let Some(ref dt) = exif.datetime_original {
                util::write_creation_date_tags(map, dt, exif.offset_time_original.as_deref(), exif.subsec_time_original.as_deref().or(Some("500")), options);
            }
        } else if let Some(ref dt) = exif.datetime_original {
            util::write_creation_date_tags(map, dt, exif.offset_time_original.as_deref(), exif.subsec_time_original.as_deref().or(Some("500")), options);
        } else if let Some(ref mvhd_time) = self.mvhd_creation_time {
            util::write_creation_date_tags(map, mvhd_time, None, Some("500"), options);
        }
    }
}

fn insert_geometry_tags(map: &mut GroupedTagMap, unit: Option<f64>, focal: Option<f64>, options: &crate::InputOptions) {
    if let Some(unit) = unit.filter(|v| v.is_finite() && *v > 0.0) {
        util::insert_tag(map, tag!(parsed GroupId::Lens, TagId::Custom("unit_pixel_focal_length".into()), "Pixel focal length per mm", f64, |v| format!("{:.4}", v), unit, Vec::new()), options);
        if let Some(pixel_focal) = focal.map(|f| (f * unit) as f32).filter(|v| v.is_finite() && *v > 0.0) {
            util::insert_tag(map, tag!(parsed GroupId::Lens, TagId::PixelFocalLength, "Pixel focal length", f32, |v| format!("{:.2}", v), pixel_focal, Vec::new()), options);
        }
    }
}

fn insert_metadata(map: &mut GroupedTagMap, metadata: &serde_json::Map<String, serde_json::Value>, options: &crate::InputOptions) {
    if !metadata.is_empty() {
        util::insert_tag(map, tag!(parsed GroupId::Default, TagId::Metadata, "Metadata", Json, |v| v.to_string(), serde_json::Value::Object(metadata.clone()), Vec::new()), options);
    }
}

// ---- SIGM content extraction ----

/// Extract EXIF data from SIGM atom content.
/// The content may be raw TIFF (II*\0 or MM\0*) or contain an embedded JPEG with EXIF APP1.
fn extract_exif_from_sigm(sigm_data: &[u8]) -> Option<SigmaExifData> {
    if sigm_data.len() < 8 { return None; }

    // Case 1: Raw TIFF header at start
    if is_tiff_header(sigm_data) {
        return parse_tiff_ifd(sigm_data).ok();
    }

    // Case 2: Search for JPEG SOI (0xFFD8) followed by EXIF APP1
    if let Some(tiff_slice) = extract_tiff_from_jpeg(sigm_data) {
        return parse_tiff_ifd(tiff_slice).ok();
    }

    // Case 3: Search for TIFF header anywhere in the data
    for i in 0..sigm_data.len().saturating_sub(8) {
        if is_tiff_header(&sigm_data[i..]) {
            return parse_tiff_ifd(&sigm_data[i..]).ok();
        }
    }

    None
}


// ---- TIFF IFD Parser ----

fn parse_tiff_ifd(tiff_data: &[u8]) -> Result<SigmaExifData> {
    if tiff_data.len() < 8 {
        return Err(Error::new(ErrorKind::InvalidData, "TIFF data too short"));
    }

    let is_le = match (tiff_data[0], tiff_data[1]) {
        (b'I', b'I') => true,
        (b'M', b'M') => false,
        _ => return Err(Error::new(ErrorKind::InvalidData, "Invalid TIFF byte order")),
    };

    let magic = read_u16(tiff_data, 2, is_le);
    if magic != Some(42) {
        return Err(Error::new(ErrorKind::InvalidData, "Invalid TIFF magic number"));
    }

    let ifd0_offset = match read_u32(tiff_data, 4, is_le) {
        Some(o) => o as usize,
        None => return Err(Error::new(ErrorKind::InvalidData, "Cannot read IFD0 offset")),
    };

    let mut result = SigmaExifData::default();
    let mut exif_ifd_offset = None;
    let mut maker_note = None;
    let mut exif_width = None;
    let mut exif_height = None;
    let mut focal_plane_x = None;
    let mut focal_plane_y = None;
    let mut focal_plane_unit = None;

    parse_ifd_entries(tiff_data, ifd0_offset, is_le, &mut |tag, _typ, count, value_data, value_offset| {
        match tag {
            0x0110 => { // Model
                result.model = Some(read_string(value_data, count));
            }
            0x0131 => { // Software
                result.software = Some(read_string(value_data, count));
            }
            0x8769 => { // ExifIFD offset
                exif_ifd_offset = read_u32(tiff_data, value_offset, is_le).map(|v| v as usize);
            }
            0xc620 => { // DefaultCropSize (DNG)
                // Can be LONG (type 4) or RATIONAL (type 5)
                if _typ == 4 && count >= 2 && value_data.len() >= 8 {
                    // Two LONGs
                    if let (Some(w), Some(h)) = (read_u32(value_data, 0, is_le), read_u32(value_data, 4, is_le)) {
                        result.default_crop_size = Some((w, h));
                    }
                } else if _typ == 5 && count >= 2 && value_data.len() >= 16 {
                    // Two RATIONALs
                    if let (Some(wn), Some(wd), Some(hn), Some(hd)) = (
                        read_u32(value_data, 0, is_le),
                        read_u32(value_data, 4, is_le),
                        read_u32(value_data, 8, is_le),
                        read_u32(value_data, 12, is_le),
                    ) {
                        let w = if wd > 0 { wn / wd } else { wn };
                        let h = if hd > 0 { hn / hd } else { hn };
                        result.default_crop_size = Some((w, h));
                    }
                }
            }
            0xc61d => { // DefaultScale (DNG)
                if _typ == 5 && value_data.len() >= 8 {
                    if let (Some(num), Some(den)) = (read_u32(value_data, 0, is_le), read_u32(value_data, 4, is_le)) {
                        if den > 0 {
                            result.default_scale = Some(num as f64 / den as f64);
                        }
                    }
                }
            }
            0xc764 => { // FrameRate (CinemaDNG, rational64s: num/den)
                if value_data.len() >= 8 {
                    if let (Some(num), Some(den)) = (read_u32(value_data, 0, is_le), read_u32(value_data, 4, is_le)) {
                        if den > 0 {
                            result.record_frame_rate = Some(num as f64 / den as f64);
                        }
                    }
                }
            }
            _ => {}
        }
    });

    // Parse ExifIFD
    if let Some(offset) = exif_ifd_offset {
        parse_ifd_entries(tiff_data, offset, is_le, &mut |tag, _typ, count, value_data, value_offset| {
            match tag {
                0x920A => { // FocalLength (RATIONAL)
                    if value_data.len() >= 8 {
                        if let (Some(num), Some(den)) = (read_u32(value_data, 0, is_le), read_u32(value_data, 4, is_le)) {
                            if den > 0 {
                                result.focal_length = Some(num as f64 / den as f64);
                            }
                        }
                    }
                }
                0x9003 => { // DateTimeOriginal
                    result.datetime_original = Some(read_string(value_data, count));
                }
                0x9011 => { // OffsetTimeOriginal
                    result.offset_time_original = Some(read_string(value_data, count));
                }
                0x9291 => { // SubSecTimeOriginal
                    result.subsec_time_original = Some(read_string(value_data, count));
                }
                0xA434 => { // LensModel
                    result.lens_model = Some(read_string(value_data, count));
                }
                0xA405 => { // FocalLengthIn35mmFormat
                    if _typ == 3 && value_data.len() >= 2 {
                        // SHORT
                        if let Some(v) = read_u16(value_data, 0, is_le) {
                            result.focal_length_35mm = Some(v as u32);
                        }
                    } else if _typ == 4 && value_data.len() >= 4 {
                        // LONG
                        if let Some(v) = read_u32(value_data, 0, is_le) {
                            result.focal_length_35mm = Some(v);
                        }
                    }
                }
                0x927C if _typ == 7 => maker_note = Some((value_offset, count)),
                0xA002 | 0xA003 if count == 1 => {
                    let dimension = match _typ {
                        3 => read_u16(value_data, 0, is_le).map(u32::from),
                        4 => read_u32(value_data, 0, is_le),
                        _ => None,
                    }.filter(|v| *v > 0);
                    if tag == 0xA002 { exif_width = dimension; } else { exif_height = dimension; }
                }
                0xA20E | 0xA20F if _typ == 5 && count == 1 => {
                    let density = positive_rational(value_data, is_le);
                    if tag == 0xA20E { focal_plane_x = density; } else { focal_plane_y = density; }
                }
                0xA210 if _typ == 3 && count == 1 => focal_plane_unit = read_u16(value_data, 0, is_le),
                _ => {}
            }
        });
    }

    // Only the fp 5.02 / MakerNote 4.01 layout has been verified against firmware.
    let verified_fp = result.model.as_deref().is_some_and(|v| v.trim().eq_ignore_ascii_case("SIGMA fp"))
        && result.software.as_deref().is_some_and(|v| v.starts_with("SIGMA fp Ver.5.02."));
    if verified_fp {
        result.dc_crop = maker_note.and_then(|(offset, len)| parse_fp_dc_crop(tiff_data, offset, len, is_le));
        if result.dc_crop.is_some() {
            let mm_per_unit = match focal_plane_unit { Some(2) => Some(25.4), Some(3) => Some(10.0), _ => None };
            if let (Some(w), Some(h), Some(x), Some(y), Some(mm)) = (exif_width, exif_height, focal_plane_x, focal_plane_y, mm_per_unit) {
                // The verified firmware writes the same density for both sensor axes.
                if (x - y).abs() <= x.max(y) * 1e-6 {
                    result.focal_plane_geometry = Some(FocalPlaneGeometry { dimensions: (w, h), unit_pixel_focal_length: x / mm });
                }
            }
        }
    }

    Ok(result)
}

fn positive_rational(data: &[u8], is_le: bool) -> Option<f64> {
    let numerator = read_u32(data, 0, is_le)?;
    let denominator = read_u32(data, 4, is_le)?;
    (numerator > 0 && denominator > 0).then(|| numerator as f64 / denominator as f64)
}

fn parse_fp_dc_crop(tiff_data: &[u8], offset: usize, len: usize, is_le: bool) -> Option<bool> {
    let end = offset.checked_add(len)?;
    let maker = tiff_data.get(offset..end)?;
    if maker.get(..8)? != b"SIGMA\0\0\0" || read_u16(maker, 8, is_le)? != 0x0401 { return None; }
    let entries = read_u16(maker, 10, is_le)? as usize;
    if 12 + entries * 12 + 4 > maker.len() { return None; }
    let mut crop = None;
    // Value offsets remain relative to the containing TIFF; limit reads to the declared MakerNote end.
    parse_ifd_entries(&tiff_data[..end], offset + 10, is_le, &mut |tag, typ, count, value, _| {
        if tag == 0x010A && typ == 1 && count == 1 && value.len() == 1 {
            crop = Some(value[0] & 0x40 != 0);
        }
    });
    crop
}

#[cfg(test)]
mod crop_tests;


#[cfg(test)]
mod tests {
    use super::*;

    fn claims(buffer: &[u8]) -> bool {
        Sigma::detect(buffer, "probe.mov", &crate::InputOptions::default()).is_some()
    }

    /// The regression that motivated the box anchor: `detect` sees mostly raw
    /// compressed payload, and four stray bytes there used to hand a Panasonic
    /// clip to this parser, which then failed and left the clip with no metadata.
    #[test]
    fn bare_sigm_in_bitstream_is_not_claimed() {
        let mut buffer = vec![0xAAu8; 4096];
        buffer[2048..2052].copy_from_slice(&[0xff, 0xff, 0xff, 0xff]);
        buffer[2052..2056].copy_from_slice(b"SIGM");
        assert!(!claims(&buffer));
    }

    #[test]
    fn sigm_preceded_by_a_plausible_box_size_is_claimed() {
        let mut buffer = vec![0xAAu8; 4096];
        buffer[2048..2052].copy_from_slice(&2048u32.to_be_bytes());
        buffer[2052..2056].copy_from_slice(b"SIGM");
        assert!(claims(&buffer));
    }

    /// An early collision must not stop the scan: real files can carry both.
    #[test]
    fn a_real_box_after_a_collision_still_claims() {
        let mut buffer = vec![0xAAu8; 8192];
        buffer[1000..1004].copy_from_slice(&[0xff, 0xff, 0xff, 0xff]);
        buffer[1004..1008].copy_from_slice(b"SIGM");
        buffer[5000..5004].copy_from_slice(&4096u32.to_be_bytes());
        buffer[5004..5008].copy_from_slice(b"SIGM");
        assert!(claims(&buffer));
    }

    /// DNG is TIFF and `parse` routes it to parse_dng, which never looks for a
    /// SIGM atom, so that path must keep the plain substring predicate.
    #[test]
    fn dng_keeps_the_plain_substring_predicate() {
        let mut buffer = vec![0u8; 4096];
        buffer[..4].copy_from_slice(b"II\x2a\x00");
        buffer[100..105].copy_from_slice(b"SIGMA");
        assert!(claims(&buffer));
    }

    #[test]
    fn dng_with_fsg2_block_yields_to_gyroflow_protobuf() {
        let mut buffer = vec![0u8; 4096];
        buffer[..4].copy_from_slice(b"II\x2a\x00");
        buffer[100..105].copy_from_slice(b"SIGMA");
        let payload = b"test";
        let mut block = Vec::new();
        block.extend_from_slice(b"FSG2");
        block.extend_from_slice(&[1, 1, 0, 0]);
        block.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        block.extend_from_slice(payload);
        // Append valid zlib CRC32 as required by cdng::detect
        let crc: u32 = {
            let mut c = 0xFFFF_FFFFu32;
            for &b in &block {
                c ^= b as u32;
                for _ in 0..8 {
                    c = if c & 1 != 0 { (c >> 1) ^ 0xEDB8_8320 } else { c >> 1 };
                }
            }
            !c
        };
        block.extend_from_slice(&crc.to_le_bytes());
        buffer[512..512 + block.len()].copy_from_slice(&block);

        assert!(Sigma::detect(&buffer, "A001_000001.DNG", &crate::InputOptions::default()).is_none());
    }
}
