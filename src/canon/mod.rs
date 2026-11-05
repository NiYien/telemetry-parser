// SPDX-License-Identifier: MIT OR Apache-2.0
// Copyright © 2025 Adrian <adrian.eddy at gmail>

use std::io::*;
use std::sync::{ Arc, atomic::AtomicBool };

use byteorder::{ BigEndian, LittleEndian, ReadBytesExt };
use crate::tags_impl::*;
use crate::*;
use memchr::memmem;
mod cndm_tags;
mod mxf_time;
use cndm_tags::get_tag;
pub mod exif;
mod sraw;


/// Whether an APS-C-only lens (EF-S / RF-S) on this body implies a forced sensor crop.
///
/// Canon full-frame bodies switch to an APS-C recording area automatically when an
/// APS-C-only lens is mounted. Lens identity is only a fallback when neither precise
/// CNDM geometry nor a dedicated MakerNote signal is available.
///
/// The `sensor_w` guard is mandatory rather than defensive: `canon.json` also defines a
/// movie-crop rule for APS-C bodies (`{"m":["R10","R7"],"tag":{"canon_movie_crop":true},"c":1.8}`),
/// where an RF-S lens is the native configuration and not a crop mode — without the guard
/// those bodies would be handed an extra 1.8x factor. The 35.0 threshold separates APS-C
/// (22.3) and Super35 (24.6) sensor widths from full-frame (35.9).
pub(crate) fn aps_c_lens_implies_crop(lens_model: &str, sensor_w: f32) -> bool {
    (lens_model.starts_with("EF-S") || lens_model.starts_with("RF-S")) && sensor_w >= 35.0
}

fn canon_aspect_crop_factor(aspect_ratio: Option<u32>) -> Option<f64> {
    match aspect_ratio {
        Some(12) => Some(1.3),
        Some(13) => Some(1.6),
        _ => None,
    }
}

fn canon_aspect_view_angle(aspect_ratio: Option<u32>) -> Option<&'static str> {
    match aspect_ratio {
        Some(12) => Some("APS-H"),
        Some(13) => Some("APS-C"),
        _ => None,
    }
}

/// Returns the physical capture size reported by CNDM when the complete geometry is sane.
fn cndm_effective_geometry(map: &GroupedTagMap) -> Option<(f64, f64)> {
    let default = map.get(&GroupId::Default)?;
    let imager = map.get(&GroupId::Imager)?;
    let width_mm = *(default.get_t(TagId::SensorWidth) as Option<&f32>)? as f64;
    let height_mm = *(default.get_t(TagId::SensorHeight) as Option<&f32>)? as f64;
    let width_px = *(imager.get_t(TagId::PixelWidth) as Option<&u32>)?;
    let height_px = *(imager.get_t(TagId::PixelHeight) as Option<&u32>)?;

    if width_mm.is_finite()
        && height_mm.is_finite()
        && width_mm > 0.0
        && height_mm > 0.0
        && width_px > 0
        && height_px > 0
    {
        Some((width_mm, height_mm))
    } else {
        None
    }
}

fn has_cndm_pixel_focal_length(map: &GroupedTagMap) -> bool {
    map.get(&GroupId::Lens)
        .and_then(|lens| lens.get_t(TagId::PixelFocalLength) as Option<&Vec<f32>>)
        .is_some_and(|v| v.len() == 2 && v.iter().all(|x| x.is_finite() && *x > 0.0))
}

fn cndm_crop_projection(sensor_width_mm: f32, output_width: u32, geometry: (f64, f64)) -> Option<(f64, f64)> {
    let effective_width_mm = geometry.0;
    if sensor_width_mm > 0.0 && output_width > 0 && effective_width_mm > 0.0 {
        Some((
            sensor_width_mm as f64 / effective_width_mm,
            output_width as f64 / effective_width_mm,
        ))
    } else {
        None
    }
}

#[derive(Default)]
pub struct Canon {
    pub model: Option<String>,
    pub lens: Option<String>,
    is_crm: bool,
    frame_readout_time: Option<f64>,
    mvhd_creation_time: Option<String>,
}

#[cfg(test)]
mod sparse_indices_tests;
impl Canon {
    pub fn camera_type(&self) -> String {
        "Canon".to_owned()
    }
    pub fn has_accurate_timestamps(&self) -> bool {
        true
    }
    pub fn possible_extensions() -> Vec<&'static str> {
        vec!["mp4", "mov", "mxf", "crm"]
    }
    pub fn frame_readout_time(&self) -> Option<f64> {
        self.frame_readout_time
    }
    pub fn normalize_imu_orientation(v: String) -> String {
        v
    }

    pub fn detect<P: AsRef<std::path::Path>>(buffer: &[u8], _filepath: P, _options: &crate::InputOptions) -> Option<Self> {
        // PowerShot bodies (V1/V10/G7X) write "Canon PowerShot xxx" instead of "Canon EOS"
        // in the UUID atom EXIF Model, so match both naming families.
        if memmem::find(buffer, b"Canon EOS").is_some() || memmem::find(buffer, b"Canon PowerShot").is_some() {
            return Some(Self {
                model: None,
                lens: None,
                is_crm: memmem::find(buffer, b"ftypcrx").is_some(),
                frame_readout_time: None,
                mvhd_creation_time: util::extract_mvhd_creation_time(buffer),
            });
        }
        // MXF: Application Supplier Name stores "CANON" as UTF-16LE
        if buffer.len() > 4 && buffer[..4] == [0x06, 0x0E, 0x2B, 0x34]
            && memmem::find(buffer, b"C\x00A\x00N\x00O\x00N").is_some() {
            return Some(Self {
                model: None,
                lens: None,
                is_crm: false,
                frame_readout_time: None,
                mvhd_creation_time: None, // MXF has no mvhd
            });
        }
        None
    }

    /// Probe helper: returns true when a single ISOBMFF metadata sample's acquisition
    /// block (CNDM id=2, or CRM AcquisitionMetadataPack id=0x0D) parses into a tag map
    /// that carries gyroscope data. Read-only and best-effort: any malformed block just
    /// returns false. Used to decide the per-frame sampling stride (full read when gyro
    /// is present — see `parse`).
    fn sample_has_gyro(data: &[u8], is_crm: bool, options: &crate::InputOptions) -> bool {
        if data.len() <= 8 { return false; }
        let mut slice = Cursor::new(data);
        if is_crm {
            while let Ok(length) = slice.read_u32::<LittleEndian>() {
                if length < 8 { break; }
                let length = (length - 8) as usize;
                let metadata_id = match slice.read_u32::<LittleEndian>() { Ok(v) => v, Err(_) => break };
                let pos = slice.position() as usize;
                if pos + length > data.len() { break; }
                let data_inner = &data[pos..pos + length];
                if slice.seek_relative(length as i64).is_err() { break; }
                if metadata_id == 0x0000000D { // AcquisitionMetadataPack
                    let mut d = Cursor::new(data_inner);
                    if d.read_u16::<LittleEndian>().is_err() { continue; } // version
                    if d.read_u16::<LittleEndian>().is_err() { continue; } // reserved
                    if let Ok(map) = parse_metadata(&mut d, length, options) {
                        if map.contains_key(&GroupId::Gyroscope) { return true; }
                    }
                }
            }
        } else {
            while let Ok(id) = slice.read_u32::<LittleEndian>() {
                let length = match slice.read_u32::<LittleEndian>() { Ok(v) => v as usize, Err(_) => break };
                let pos = slice.position() as usize;
                if pos + length > data.len() { break; }
                let data_inner = &data[pos..pos + length];
                if slice.seek_relative(length as i64).is_err() { break; }
                if id == 2 { // CNDM Acquisition metadata
                    let mut d = Cursor::new(data_inner);
                    if let Ok(map) = parse_metadata(&mut d, length, options) {
                        if map.contains_key(&GroupId::Gyroscope) { return true; }
                    }
                }
            }
        }
        false
    }

    pub fn parse<T: Read + Seek, F: Fn(f64)>(&mut self, stream: &mut T, size: usize, progress_cb: F, cancel_flag: Arc<AtomicBool>, options: crate::InputOptions) -> Result<Vec<SampleInfo>> {
        let mut header = [0u8; 4];
        stream.read_exact(&mut header)?;
        stream.seek(SeekFrom::Start(0))?;

        let is_mxf = header == [0x06, 0x0E, 0x2B, 0x34];
        let mut mxf_creation_time: Option<String> = None;
        let mut mxf_creation_subsec: Option<String> = None;
        let mut mxf_creation_timezone: Option<String> = None;
        let mut mxf_video_md: Option<util::VideoMetadata> = None;
        let mut samples = if is_mxf { // MXF header
            // Canon MXF: use single-pass fast path (Header Metadata + Index Table sparse seek)
            // instead of legacy 3-pass scan. Skips ST 436 ancillary entirely (Canon MXF has
            // no IMU data). HDD wall time on 39 GB R5 C MXF: 200s -> ~65-80s.
            let (s, ct, cs, tz, vmd) = parse_canon_mxf_fast(stream, size, &options, &progress_cb, cancel_flag.clone())?;
            mxf_creation_time = ct;
            mxf_creation_subsec = cs;
            mxf_creation_timezone = tz;
            mxf_video_md = vmd;
            s
        } else {
            let mut samples = Vec::new();
            let cancel_flag2 = cancel_flag.clone();
            let is_crm = self.is_crm;
            // Canon MOV/MP4/CRM (ISOBMFF) fast path: sparse-sample metadata track at
            // configurable stride (InputOptions::metadata_sample_stride). Default = fps/10.
            //
            // Gyro caveat: Canon writes a per-frame gyro/accel burst in CNDM (0xe21f/0xe220),
            // and normalized_imu_interpolated accumulates Canon IMU timestamps per-sample with
            // no per-frame anchoring. A stride > 1 therefore shrinks the summed sample duration
            // and compresses the gyro timeline to 1/stride of the clip (not merely lower density).
            // So probe the first few metadata samples: if this clip carries gyroscope data, force
            // stride = 1 (full per-frame, correct timeline); otherwise keep the configured sparse
            // stride (focal-length metadata is interpolatable and keyed by real composition time).
            let effective_stride = {
                let mut probe_has_gyro = false;
                const PROBE_SAMPLES: usize = 3;
                let probe_cancel = Arc::new(AtomicBool::new(false));
                let _ = util::get_track_samples_strided_with_options(
                    stream,
                    size,
                    mp4parse::TrackType::Metadata,
                    true,
                    util::TrackSampleReadOptions { user_stride: Some(1), max_sample_size: None, max_samples: Some(PROBE_SAMPLES) },
                    |_info: SampleInfo, data: &[u8], _file_position: u64, _video_md: Option<&VideoMetadata>| {
                        if !probe_has_gyro && Self::sample_has_gyro(data, is_crm, &options) {
                            probe_has_gyro = true;
                        }
                    },
                    probe_cancel,
                );
                stream.seek(SeekFrom::Start(0))?;
                log::info!("[canon] metadata stride probe: has_gyro={probe_has_gyro} configured_stride={:?} -> effective_stride={}",
                    options.metadata_sample_stride, if probe_has_gyro { "1".to_string() } else { format!("{:?}", options.metadata_sample_stride) });
                if probe_has_gyro { Some(1) } else { options.metadata_sample_stride }
            };
            let _strided_result = util::get_metadata_track_samples_strided_indexed(stream, size, true, effective_stride, |mut info: SampleInfo, data: &[u8], file_position: u64, _video_md: Option<&VideoMetadata>| {
                if size > 0 {
                    progress_cb(file_position as f64 / size as f64);
                }

                if data.len() > 8 {
                    if let Err(e) = || -> Result<()> {
                        let mut slice = Cursor::new(&data);
                        if self.is_crm {
                            let mut ctmd_focal = None;
                            let initial_sample_count = samples.len();
                            while let Ok(length) = slice.read_u32::<LittleEndian>() {
                                if length < 8 { break; }
                                let length = (length - 8) as usize;
                                let metadata_id = slice.read_u32::<LittleEndian>()?;
                                if slice.position() as usize + length > data.len() {
                                    log::error!("Invalid CRM data!. Length: {length}, data len: {}, position: {}", data.len(), slice.position());
                                    break;
                                }
                                let data_inner = &data[slice.position() as usize..slice.position() as usize + length];
                                slice.seek_relative(length as _)?;
                                let mut d = Cursor::new(&data_inner);
                                match metadata_id {
                                    4 => ctmd_focal = crm_ctmd_focal_length(data_inner),
                                    0x0000000D => { // AcquisitionMetadataPack
                                        let _version  = d.read_u16::<LittleEndian>()?;
                                        let _reserved = d.read_u16::<LittleEndian>()?;
                                        if let Ok(map) = parse_metadata(&mut d, length as usize, &options) {
                                            info.tag_map = Some(map);
                                            samples.push(info.clone());
                                            if options.probe_only {
                                                cancel_flag2.store(true, std::sync::atomic::Ordering::Relaxed);
                                            }
                                        }
                                    }
                                    _ => {
                                        // println!("Unknown CRM data: {metadata_id}, {}", pretty_hex::pretty_hex(&data_inner));
                                    }
                                }
                            }
                            // Older EOS CRM uses CTMD FocalInfo instead of an acquisition pack.
                            // Keep the container timestamp so zooms remain aligned with the video.
                            if samples.len() == initial_sample_count {
                                if let Some(focal) = ctmd_focal {
                                    let mut map = GroupedTagMap::new();
                                    util::insert_tag(&mut map, tag!(parsed GroupId::Lens, TagId::FocalLength, "Focal length", f32, |v| format!("{:.2} mm", v), focal, Vec::new()), &options);
                                    info.tag_map = Some(map);
                                    samples.push(info.clone());
                                    if options.probe_only {
                                        cancel_flag2.store(true, std::sync::atomic::Ordering::Relaxed);
                                    }
                                }
                            }
                        } else {
                            while let Ok(id) = slice.read_u32::<LittleEndian>() {
                                let length = slice.read_u32::<LittleEndian>()? as usize;
                                if slice.position() as usize + length > data.len() {
                                    log::error!("Invalid cndm data!. Length: {length}, data len: {}, position: {}", data.len(), slice.position());
                                    break;
                                }
                                let data_inner = &data[slice.position() as usize..slice.position() as usize + length];
                                slice.seek_relative(length as _)?;
                                let mut d = Cursor::new(&data_inner);
                                match id {
                                    1 => { // Timecode
                                        let _reserved             = d.read_u8()?;
                                        let _drop_frame           = d.read_u8()?;
                                        let _number_of_frames     = d.read_u16::<LittleEndian>()?;
                                        let _timecode_sample_data = d.read_u32::<LittleEndian>()?;
                                        let _user_bit             = d.read_u32::<LittleEndian>()?;
                                    }
                                    2 => { // Acquisition metadata
                                        if let Ok(map) = parse_metadata(&mut d, length as usize, &options) {
                                            info.tag_map = Some(map);
                                            samples.push(info.clone());
                                            if options.probe_only {
                                                cancel_flag2.store(true, std::sync::atomic::Ordering::Relaxed);
                                            }
                                        }
                                    }
                                    _ => {
                                        log::warn!("Unknown cndm data: {id}, {}", pretty_hex::pretty_hex(&data_inner));
                                    }
                                }
                            }
                        }
                        Ok(())
                    }() {
                        log::warn!("Failed to parse Canon metadata: {e:?}");
                    }
                }
            }, cancel_flag)?;
            samples
        };

        // Canon MXF second pass: SUPERSEDED by parse_canon_mxf_fast above.
        // The fast path already populated samples with Canvas data + camera model name in
        // a single pass (avoiding a second 39 GB essence scan). Disabling this block.
        if false && is_mxf {
            stream.seek(SeekFrom::Start(0))?;
            if let Ok((mxf_model, canvas_frames)) = parse_mxf_canon_extra(stream, size) {
                let has_st436_samples = !samples.is_empty();
                let model_clean = mxf_model.as_ref().map(|m| m.strip_prefix("Canon ").unwrap_or(m).to_string());

                if !canvas_frames.is_empty() {
                    // Compute MXF-derived crop from 35mm equiv / actual focal length (first valid frame)
                    let mxf_crop: Option<f64> = canvas_frames.iter().find_map(|f| {
                        match (f.focal_length, f.fl_35mm_equiv) {
                            (Some(fl), Some(fl35)) if fl > 0.0 => Some(fl35 as f64 / fl as f64),
                            _ => None,
                        }
                    });

                    if has_st436_samples {
                        // Merge Canvas data into existing ST 436 samples
                        for (i, cf) in canvas_frames.iter().enumerate() {
                            if let Some(sample) = samples.get_mut(i) {
                                if let Some(ref mut map) = sample.tag_map {
                                    write_canvas_tags(map, cf, mxf_crop, &options);
                                    if i == 0 {
                                        if let Some(ref mc) = model_clean {
                                            util::insert_tag(map, tag!(parsed GroupId::Default, TagId::Name, "Camera model", String, |v| v.to_string(), mc.clone(), Vec::new()), &options);
                                        }
                                    }
                                }
                            }
                        }
                    } else {
                        // No ST 436 samples — create new samples from Canvas frames
                        let frame_rate = samples.first()
                            .and_then(|s| s.tag_map.as_ref())
                            .and_then(|m| m.get(&GroupId::Default))
                            .and_then(|g| g.get(&TagId::FrameRate))
                            .and_then(|t| match &t.value { TagValue::f64(v) => Some(*v.get()), _ => None })
                            .unwrap_or(25.0);
                        samples.clear();
                        for (i, cf) in canvas_frames.iter().enumerate() {
                            let mut map = GroupedTagMap::new();
                            if i == 0 {
                                if let Some(ref mc) = model_clean {
                                    util::insert_tag(&mut map, tag!(parsed GroupId::Default, TagId::Name, "Camera model", String, |v| v.to_string(), mc.clone(), Vec::new()), &options);
                                }
                            }
                            write_canvas_tags(&mut map, cf, mxf_crop, &options);
                            let duration_ms = 1000.0 / frame_rate;
                            samples.push(SampleInfo {
                                sample_index: i as u64,
                                duration_ms,
                                timestamp_ms: i as f64 * duration_ms,
                                tag_map: Some(map),
                                ..Default::default()
                            });
                        }
                    }
                } else if let Some(ref mc) = model_clean {
                    // No Canvas frames, just write model name
                    if has_st436_samples {
                        if let Some(ref mut map) = samples[0].tag_map {
                            util::insert_tag(map, tag!(parsed GroupId::Default, TagId::Name, "Camera model", String, |v| v.to_string(), mc.clone(), Vec::new()), &options);
                        }
                    } else {
                        let mut map = GroupedTagMap::new();
                        util::insert_tag(&mut map, tag!(parsed GroupId::Default, TagId::Name, "Camera model", String, |v| v.to_string(), mc.clone(), Vec::new()), &options);
                        samples.push(SampleInfo { tag_map: Some(map), ..Default::default() });
                    }
                }
            }
        }

        // Get video track metadata (resolution, fps)
        // For MXF: use the metadata already extracted by parse_canon_mxf_fast; otherwise
        // fall back to the third full-file scan (only needed for non-MXF Canon files).
        let video_md = if is_mxf {
            mxf_video_md
        } else {
            stream.seek(SeekFrom::Start(0))?;
            util::get_video_metadata(stream, size).ok()
        };

        // Parse Canon EXIF for crop-mode signals and fallback metadata (MP4/MOV/CRM).
        // The wrapper box differs by container (MP4 -> uuid, MOV -> udta); see exif.rs.
        stream.seek(SeekFrom::Start(0))?;
        let exif_data = if is_mxf { Err(Error::new(ErrorKind::NotFound, "MXF has no UUID EXIF")) } else { exif::parse_canon_exif(stream, size) };

        self.process_map(&mut samples, &options, exif_data.ok(), video_md.as_ref(), mxf_creation_time.as_deref(), mxf_creation_subsec.as_deref(), mxf_creation_timezone.as_deref());

        Ok(samples)
    }

    fn process_map(&mut self, samples: &mut Vec<SampleInfo>, options: &crate::InputOptions, exif_data: Option<exif::CanonExifData>, video_md: Option<&VideoMetadata>, mxf_creation_time: Option<&str>, mxf_creation_subsec: Option<&str>, mxf_creation_timezone: Option<&str>) {
        let imu_orientation = "yxZ";
        for sample in samples.iter_mut() {
            if let Some(ref mut map) = sample.tag_map {
                if map.contains_key(&GroupId::Accelerometer) {
                    util::insert_tag(map, tag!(parsed GroupId::Accelerometer, TagId::Unit, "Accelerometer unit", String, |v| v.to_string(), "g".into(), Vec::new()), options);
                    util::insert_tag(map, tag!(parsed GroupId::Accelerometer, TagId::Orientation, "IMU orientation", String, |v| v.to_string(), imu_orientation.into(), Vec::new()), &options);
                }
                if map.contains_key(&GroupId::Gyroscope) {
                    util::insert_tag(map, tag!(parsed GroupId::Gyroscope,     TagId::Orientation, "IMU orientation", String, |v| v.to_string(), imu_orientation.into(), Vec::new()), &options);
                }
                if let Some(x) = map.get(&GroupId::Default).and_then(|m| m.get(&TagId::Name)) {
                    let v = x.value.to_string();
                    self.model = Some(v.strip_prefix("Canon ").unwrap_or(&v).to_string());
                }

                if let Some(imager) = map.get_mut(&GroupId::Imager) {
                    if let Some(v) = imager.get_t(TagId::FrameReadoutTime) as Option<&f64> {
                        self.frame_readout_time = Some(*v);
                    }
                }
            }
        }

        // EXIF model fallback for Canon bodies whose CNDM samples omit tag 0xe228
        // (e.g. R5 Mark II — `samples[0].tag_map` exists for IMU data but carries no Name).
        // Without this fallback the original `!has_tag_map` branch below skips, leaving
        // `self.model = None` and breaking downstream camera_db lookup.
        if self.model.is_none() {
            if let Some(exif) = exif_data.as_ref() {
                if let Some(raw_model) = exif.model.as_deref() {
                    let trimmed = raw_model.trim_end_matches(|c: char| c.is_whitespace() || c == '\0');
                    if !trimmed.is_empty() {
                        let model_clean = trimmed.strip_prefix("Canon ").unwrap_or(trimmed).to_string();
                        log::info!("Canon: model recovered from EXIF tag 0x0110: {:?} -> {:?}", raw_model, model_clean);
                        if let Some(ref mut map) = samples.first_mut().and_then(|s| s.tag_map.as_mut()) {
                            util::insert_tag(
                                map,
                                tag!(parsed GroupId::Default, TagId::Name, "Camera model", String, |v| v.to_string(), model_clean.clone(), Vec::new()),
                                options,
                            );
                        }
                        self.model = Some(model_clean);
                    }
                }
            }
        }

        // Supplement from UUID EXIF when CNDM data is missing
        if let Some(exif) = &exif_data {
            // If no samples (no CNDM track) or first sample has no tag_map, create one from EXIF
            let has_tag_map = samples.first().and_then(|s| s.tag_map.as_ref()).is_some();
            if !has_tag_map {
                let mut map = GroupedTagMap::new();

                if let Some(model) = &exif.model {
                    let model_clean = model.strip_prefix("Canon ").unwrap_or(model).to_string();
                    util::insert_tag(&mut map, tag!(parsed GroupId::Default, TagId::Name, "Camera model", String, |v| v.to_string(), model_clean.clone(), Vec::new()), options);
                    self.model = Some(model_clean);
                }
                if let Some(fl) = exif.focal_length {
                    util::insert_tag(&mut map, tag!(parsed GroupId::Lens, TagId::FocalLength, "Focal length", f32, |v| format!("{:.2} mm", v), fl as f32, Vec::new()), options);
                }
                if let Some(lens) = &exif.lens_model {
                    util::insert_tag(&mut map, tag!(parsed GroupId::Lens, TagId::DisplayName, "Lens model", String, |v| v.to_string(), lens.clone(), Vec::new()), options);
                    self.lens = Some(lens.clone());
                }

                if samples.is_empty() {
                    samples.push(SampleInfo::default());
                }
                samples[0].tag_map = Some(map);
            }

            // CRM CMT blocks describe the clip; timed CTMD/acquisition values take priority.
            if self.is_crm {
                if let Some(map) = samples.first_mut().and_then(|s| s.tag_map.as_mut()) {
                    if !map.get(&GroupId::Lens).is_some_and(|m| m.contains_key(&TagId::FocalLength)) {
                        if let Some(fl) = exif.focal_length {
                            util::insert_tag(map, tag!(parsed GroupId::Lens, TagId::FocalLength, "Focal length", f32, |v| format!("{:.2} mm", v), fl as f32, Vec::new()), options);
                        }
                    }
                    if !map.get(&GroupId::Lens).is_some_and(|m| m.contains_key(&TagId::DisplayName)) {
                        if let Some(lens) = &exif.lens_model {
                            util::insert_tag(map, tag!(parsed GroupId::Lens, TagId::DisplayName, "Lens model", String, |v| v.to_string(), lens.clone(), Vec::new()), options);
                            self.lens = Some(lens.clone());
                        }
                    }
                }
            }

            // Keep the independent MakerNote crop signals separate in the parsed output.
            if let Some(ref mut map) = samples.first_mut().and_then(|s| s.tag_map.as_mut()) {
                if self.is_crm && exif.from_cmt {
                    util::insert_tag(map, tag!(parsed GroupId::Default, TagId::Custom("canon_cmt".into()), "Canon CMT metadata", bool, |v| v.to_string(), true, Vec::new()), options);
                }
                if let Some(enabled) = exif.image_stabilizer {
                    util::insert_tag(map, tag!(parsed GroupId::Default, TagId::ImageStabilizer, "Image stabilization", bool, |v| v.to_string(), enabled, Vec::new()), options);
                }
                util::insert_tag(map, tag!(parsed GroupId::Default, TagId::Custom("canon_fine".into()), "Canon Fine mode", bool, |v| v.to_string(), exif.canon_fine, Vec::new()), options);
                if let Some(movie_crop) = exif.movie_crop {
                    util::insert_tag(map, tag!(parsed GroupId::Default, TagId::Custom("canon_movie_crop".into()), "Canon movie cropping", bool, |v| v.to_string(), movie_crop, Vec::new()), options);
                }
                if let Some(aspect_ratio) = exif.aspect_ratio {
                    util::insert_tag(map, tag!(parsed GroupId::Default, TagId::Custom("canon_aspect_ratio".into()), "Canon aspect/crop mode", u32, |v| v.to_string(), aspect_ratio, Vec::new()), options);
                }
                if let Some(crop_margins) = exif.crop_margins {
                    util::insert_tag(map, tag!(parsed GroupId::Default, TagId::Custom("canon_crop_margins".into()), "Canon crop margins", Vec_u16, |v| format!("{:?}", v), crop_margins.to_vec(), Vec::new()), options);
                }
            }
        }

        // Write video track resolution to tag_map
        if let Some(vmd) = video_md {
            if let Some(ref mut map) = samples.first_mut().and_then(|s| s.tag_map.as_mut()) {
                // Always write video output resolution as custom tags (for crop calculation and display)
                util::insert_tag(map, tag!(parsed GroupId::Default, TagId::Custom("video_width".into()), "Video output width", u32, |v| format!("{} px", v), vmd.width as u32, Vec::new()), options);
                util::insert_tag(map, tag!(parsed GroupId::Default, TagId::Custom("video_height".into()), "Video output height", u32, |v| format!("{} px", v), vmd.height as u32, Vec::new()), options);
                // If no CNDM Imager group, also write as PixelWidth/PixelHeight
                if !map.contains_key(&GroupId::Imager) {
                    util::insert_tag(map, tag!(parsed GroupId::Imager, TagId::PixelWidth, "Video width", u32, |v| format!("{} px", v), vmd.width as u32, Vec::new()), options);
                    util::insert_tag(map, tag!(parsed GroupId::Imager, TagId::PixelHeight, "Video height", u32, |v| format!("{} px", v), vmd.height as u32, Vec::new()), options);
                }
            }
        }

        // Extract CNDM creation date from frame 0 (date_str, tz_str, subsec_str)
        let cndm_creation_date: Option<(String, Option<String>, Option<String>)> = samples.first()
            .and_then(|s| s.tag_map.as_ref())
            .and_then(|map| {
                // Get TimestampMs (UTC milliseconds)
                let ts_ms = map.get(&GroupId::Default)
                    .and_then(|m| m.get_t(TagId::TimestampMs) as Option<&f64>)
                    .copied()?;
                // Get timezone string if available
                let tz_str = map.get(&GroupId::Default)
                    .and_then(|m| m.get_t(TagId::Custom("CndmTimezone".into())) as Option<&String>)
                    .cloned();
                // Extract millisecond part as subsec string
                let cndm_subsec = format!("{:03}", (ts_ms as i64 % 1000).unsigned_abs());
                // Convert UTC millis to datetime
                let utc_dt = chrono::DateTime::from_timestamp_millis(ts_ms as i64)?;
                if let Some(ref tz) = tz_str {
                    // Parse timezone offset and compute local time
                    let tz_trimmed = tz.trim();
                    let (sign, rest) = if tz_trimmed.starts_with('-') {
                        (-1i64, &tz_trimmed[1..])
                    } else if tz_trimmed.starts_with('+') {
                        (1i64, &tz_trimmed[1..])
                    } else {
                        (1i64, tz_trimmed)
                    };
                    let parts: Vec<&str> = rest.split(':').collect();
                    if parts.len() == 2 {
                        if let (Ok(hours), Ok(minutes)) = (parts[0].parse::<i64>(), parts[1].parse::<i64>()) {
                            let offset_secs = sign * (hours * 3600 + minutes * 60);
                            let local_dt = utc_dt + chrono::Duration::seconds(offset_secs);
                            let local_str = local_dt.format("%Y:%m:%d %H:%M:%S").to_string();
                            return Some((local_str, Some(tz.clone()), Some(cndm_subsec)));
                        }
                    }
                }
                // No valid timezone: output UTC time
                let utc_str = utc_dt.format("%Y:%m:%d %H:%M:%S").to_string();
                Some((utc_str, None, Some(cndm_subsec)))
            });

        // Get common values for crop/readout
        let resolution_w_video = video_md.map(|v| v.width as u32).unwrap_or(0);
        let resolution_h_video = video_md.map(|v| v.height as u32).unwrap_or(0);
        let fps = video_md.map(|v| v.fps).unwrap_or(0.0);
        let record_fps = exif_data.as_ref().and_then(|exif| exif.slow_motion_record_frame_rate(fps));
        if let (Some(record_fps), Some(sample)) = (record_fps, samples.first_mut()) {
            // Camera-recorded slow motion also works without a camera database.
            let map = sample.tag_map.get_or_insert_with(GroupedTagMap::new);
            util::insert_tag(map, tag!(parsed GroupId::Default, TagId::FrameRate, "Frame rate", f64, |v| format!("{:.3} fps", v), fps, Vec::new()), options);
            util::insert_tag(map, tag!(parsed GroupId::Default, TagId::RecordFrameRate, "Record frame rate", f64, |v| format!("{:.3} fps", v), record_fps, Vec::new()), options);
        }
        let canon_sraw = self.is_crm
            && resolution_w_video == 4096 && resolution_h_video == 2160
            && exif_data.as_ref().is_some_and(|e| e.from_cmt && e.canon_sraw);
        if canon_sraw {
            if let Some(map) = samples.first_mut().and_then(|s| s.tag_map.as_mut()) {
                util::insert_tag(map, tag!(parsed GroupId::Default, TagId::Custom("canon_sraw".into()), "Canon SRAW", bool, |v| v.to_string(), true, Vec::new()), options);
            }
        }
        let canon_fine = exif_data.as_ref().map_or(false, |e| e.canon_fine);
        let canon_movie_crop = exif_data.as_ref().and_then(|e| e.movie_crop);
        let canon_aspect_ratio = exif_data.as_ref().and_then(|e| e.aspect_ratio);
        let canon_crop_margins = exif_data.as_ref().and_then(|e| e.crop_margins);
        // EXIF LensModel (ExifIFD tag 0xA434). Taken from CanonExifData rather than the
        // sample tag_map: the tag_map's Lens/DisplayName entry is only written on the
        // no-CNDM-samples path, so bodies that do emit CNDM samples may leave it empty
        // or carry an unrelated CNDM value there.
        let exif_lens_model = exif_data.as_ref().and_then(|e| e.lens_model.as_deref()).unwrap_or("");

        // Try JSON database first
        if let Some(db_path) = &options.camera_db_path {
            if let Ok(db) = crate::camera_db::CameraDatabase::load(db_path) {
                if let Some(model_name) = &self.model.clone() {
                    // First pass: extract model info, crop, sensor_width from first sample
                    let db_result: Option<(f32, f64, Option<f64>, String, bool)> = {
                        if let Some(ref mut map) = samples.first_mut().and_then(|s| s.tag_map.as_mut()) {
                            if let Some((matched_name, model_data)) = db.process_model("CANON", model_name, map, options) {
                                self.model = Some(matched_name.to_string());
                                let sensor_w = model_data.sw;

                                let lens_model = map.get(&GroupId::Lens)
                                    .and_then(|m| m.get_t(TagId::DisplayName) as Option<&String>)
                                    .cloned()
                                    .unwrap_or_default();

                                let cndm_geometry = cndm_effective_geometry(map);
                                let cndm_projection = cndm_geometry
                                    .and_then(|geometry| cndm_crop_projection(sensor_w, resolution_w_video, geometry));
                                let view_angle = canon_aspect_view_angle(canon_aspect_ratio);

                                // Keep each crop signal separate so a disabled movie-crop setting
                                // cannot negate an APS-C/S35 capture mode from another source.
                                let mut tags = std::collections::HashMap::new();
                                if canon_fine {
                                    tags.insert("canon_fine".to_string(), serde_json::Value::Bool(true));
                                }
                                if canon_movie_crop == Some(true) {
                                    tags.insert("canon_movie_crop".to_string(), serde_json::Value::Bool(true));
                                }
                                if let Some(aspect_ratio) = canon_aspect_ratio {
                                    tags.insert("canon_aspect_ratio".to_string(), serde_json::Value::from(aspect_ratio));
                                }
                                let lens_implies_crop =
                                    aps_c_lens_implies_crop(exif_lens_model, sensor_w);

                                // CNDM reports the physical capture window after all sensor-mode
                                // choices. It is authoritative and must not be multiplied by any
                                // MakerNote crop flag a second time.
                                let has_mxf_crop = map.get(&GroupId::Default)
                                    .map_or(false, |m| m.contains_key(&TagId::Custom("crop_factor".into())));
                                let mxf_crop = if has_mxf_crop {
                                    map.get(&GroupId::Default)
                                        .and_then(|m| m.get_t(TagId::Custom("crop_factor".into())) as Option<&f64>)
                                        .copied()
                                } else {
                                    None
                                };
                                let db_crop = db.match_crop(
                                    "CANON",
                                    matched_name,
                                    resolution_w_video,
                                    resolution_h_video,
                                    record_fps.unwrap_or(fps),
                                    view_angle,
                                    &tags,
                                ).or_else(|| {
                                    // Only fill an unmatched full-frame rule when the file explicitly
                                    // disables movie cropping. Keep sensor, lens, and mode crops first.
                                    if cndm_projection.is_none() && mxf_crop.is_none()
                                        && !has_cndm_pixel_focal_length(map)
                                        && canon_aspect_ratio.is_none()
                                        && canon_movie_crop == Some(false)
                                        && sensor_w >= 35.0 && !lens_implies_crop
                                    {
                                        db.match_crop(
                                            "CANON", matched_name, resolution_w_video, resolution_h_video,
                                            record_fps.unwrap_or(fps), Some("FULL"), &tags,
                                        )
                                    } else {
                                        None
                                    }
                                });
                                let aspect_crop = canon_aspect_crop_factor(canon_aspect_ratio);
                                let (effective_crop, crop_source) = if let Some((crop, _)) = cndm_projection {
                                    (crop, "cndm_geometry")
                                } else if let Some(crop) = mxf_crop {
                                    (crop, "mxf_35mm_equivalent")
                                } else if let Some(crop) = aspect_crop {
                                    (crop, "tag_0x009a")
                                } else if let Some(crop) = db_crop {
                                    (
                                        crop,
                                        if canon_movie_crop == Some(true) {
                                            "tag_0x4049"
                                        } else {
                                            "camera_db"
                                        },
                                    )
                                } else if lens_implies_crop {
                                    (1.6, "aps_c_lens")
                                } else {
                                    (1.0, "none")
                                };
                                util::insert_tag(map, tag!(parsed GroupId::Default, TagId::Custom("crop_factor".into()), "Crop factor", f64, |v| format!("{:.4}", v), effective_crop, Vec::new()), options);

                                // Readout: use CNDM sensor pixels for resolution if available
                                if self.frame_readout_time.is_none() {
                                    let (readout_w, readout_h) = {
                                        let cndm_w = map.get(&GroupId::Imager).and_then(|m| m.get_t(TagId::PixelWidth) as Option<&u32>).copied();
                                        let cndm_h = map.get(&GroupId::Imager).and_then(|m| m.get_t(TagId::PixelHeight) as Option<&u32>).copied();
                                        match (cndm_w, cndm_h) {
                                            (Some(w), Some(h)) => (w, h),
                                            _ => (resolution_w_video, resolution_h_video),
                                        }
                                    };
                                    let readout = if canon_sraw && matched_name == "R5 Mark II" {
                                        // A missing SRAW preset must not fall back to the ordinary 4K scan.
                                        sraw::process_readout(&db, matched_name, record_fps.unwrap_or(fps), map, options)
                                    } else {
                                        db.process_readout("CANON", matched_name, readout_w, readout_h, record_fps.unwrap_or(fps), 0.0, sensor_w, &tags, map, options)
                                    };
                                    if let Some(rt) = readout {
                                        self.frame_readout_time = Some(rt);
                                    }
                                }

                                // Compute unit_pixel_focal_length
                                let unit_px_fl = if resolution_w_video > 0 {
                                    if let Some((_, upfl)) = cndm_projection {
                                        Some(upfl)
                                    } else if sensor_w > 0.0 {
                                        Some(resolution_w_video as f64 * effective_crop / sensor_w as f64)
                                    } else {
                                        None
                                    }
                                } else {
                                    None
                                };

                                // A wrong crop factor is invisible in the parsed output — it just
                                // yields a plausible but wrong focal length. Record how the crop
                                // was decided so focal-length regressions are diagnosable from a
                                // log alone.
                                log::info!(
                                    "Canon: crop mode: source={} movie_crop={:?} aspect={:?} margins={:?} lens={:?} sensor_w={:.4} cndm_geometry={:?} res={}x{} crop={:.4} upfl={}",
                                    crop_source,
                                    canon_movie_crop,
                                    canon_aspect_ratio,
                                    canon_crop_margins,
                                    exif_lens_model,
                                    sensor_w,
                                    cndm_geometry,
                                    resolution_w_video,
                                    resolution_h_video,
                                    effective_crop,
                                    unit_px_fl.map_or("none".to_string(), |v| format!("{v:.4}"))
                                );

                                // Write unit_pixel_focal_length to first sample (process_crop already wrote crop_factor)
                                if let Some(upfl) = unit_px_fl {
                                    util::insert_tag(map, tag!(parsed GroupId::Lens, TagId::Custom("unit_pixel_focal_length".into()), "Pixel focal length per mm", f64, |v| format!("{:.4}", v), upfl, Vec::new()), options);
                                }

                                // Preserve precise CNDM geometry as the source of truth. Gyroflow
                                // derives pixel focal length from focal length, pixel pitch, and
                                // capture area when this synthetic tag is absent.
                                if cndm_projection.is_none() && !has_cndm_pixel_focal_length(map) {
                                    if let Some(upfl) = unit_px_fl {
                                        let fl_from_file = map.get(&GroupId::Lens)
                                            .and_then(|m| m.get_t(TagId::FocalLength) as Option<&f32>)
                                            .map(|v| *v as f64);
                                        let fl = fl_from_file.or(options.user_focal_length);
                                        if let Some(fl) = fl {
                                            if fl > 0.0 {
                                                let px_fl = (fl * upfl) as f32;
                                                util::insert_tag(map, tag!(parsed GroupId::Lens, TagId::PixelFocalLength, "Pixel focal length", f32, |v| format!("{:.2}", v), px_fl, Vec::new()), options);
                                            }
                                        }
                                    }
                                }

                                Some((sensor_w, effective_crop, unit_px_fl, lens_model, cndm_projection.is_some()))
                            } else {
                                None
                            }
                        } else {
                            None
                        }
                    }; // first-sample borrow released here

                    // Second pass: write crop_factor, unit_pixel_focal_length, and PixelFocalLength to remaining samples
                    if let Some((_sensor_w, effective_crop, unit_px_fl, _lens_model, has_cndm_geometry)) = db_result {
                        for sample in samples.iter_mut().skip(1) {
                            if let Some(ref mut smap) = sample.tag_map {
                                // Write crop_factor (same for all frames)
                                if !smap.get(&GroupId::Default).map_or(false, |m| m.contains_key(&TagId::Custom("crop_factor".into()))) {
                                    util::insert_tag(smap, tag!(parsed GroupId::Default, TagId::Custom("crop_factor".into()), "Crop factor", f64, |v| format!("{:.4}", v), effective_crop, Vec::new()), options);
                                }

                                // Write unit_pixel_focal_length (same for all frames)
                                if let Some(upfl) = unit_px_fl {
                                    if !smap.get(&GroupId::Lens).map_or(false, |m| m.contains_key(&TagId::Custom("unit_pixel_focal_length".into()))) {
                                        util::insert_tag(smap, tag!(parsed GroupId::Lens, TagId::Custom("unit_pixel_focal_length".into()), "Pixel focal length per mm", f64, |v| format!("{:.4}", v), upfl, Vec::new()), options);
                                    }
                                }

                                // Let Gyroflow derive PixelFocalLength from precise CNDM geometry.
                                if !has_cndm_geometry && !has_cndm_pixel_focal_length(smap) {
                                    if let Some(upfl) = unit_px_fl {
                                        let fl_from_file = smap.get(&GroupId::Lens)
                                            .and_then(|m| m.get_t(TagId::FocalLength) as Option<&f32>)
                                            .map(|v| *v as f64);
                                        let fl = fl_from_file.or(options.user_focal_length);
                                        if let Some(fl) = fl {
                                            if fl > 0.0 {
                                                let px_fl = (fl * upfl) as f32;
                                                util::insert_tag(smap, tag!(parsed GroupId::Lens, TagId::PixelFocalLength, "Pixel focal length", f32, |v| format!("{:.2}", v), px_fl, Vec::new()), options);
                                            }
                                        }
                                    }
                                }
                            }
                        }

                        // Write creation date to frame 0
                        if let Some(first_sample) = samples.first_mut() {
                            let map = first_sample.tag_map.get_or_insert_with(GroupedTagMap::new);
                            if let Some((ref date_str, ref tz_str, ref cndm_subsec)) = cndm_creation_date {
                                util::write_creation_date_tags(map, date_str, tz_str.as_deref(), cndm_subsec.as_deref(), options);
                            } else if let Some(mxf_time) = mxf_creation_time {
                                util::write_creation_date_tags(map, mxf_time, mxf_creation_timezone, mxf_creation_subsec.or(Some("500")), options);
                            } else if let Some(ref exif) = exif_data {
                                if let Some(ref dt) = exif.datetime_original {
                                    util::write_creation_date_tags(map, dt, exif.offset_time_original.as_deref(), exif.subsec_time_original.as_deref().or(Some("500")), options);
                                } else if let Some(ref mvhd_time) = self.mvhd_creation_time {
                                    util::write_creation_date_tags(map, mvhd_time, None, Some("500"), options);
                                }
                            } else if let Some(ref mvhd_time) = self.mvhd_creation_time {
                                util::write_creation_date_tags(map, mvhd_time, None, Some("500"), options);
                            }

                            // Frame rates
                            if fps > 0.0 {
                                util::insert_tag(map, tag!(parsed GroupId::Default, TagId::FrameRate, "Frame rate", f64, |v| format!("{:.3} fps", v), fps, Vec::new()), options);
                                util::insert_tag(map, tag!(parsed GroupId::Default, TagId::RecordFrameRate, "Record frame rate", f64, |v| format!("{:.3} fps", v), record_fps.unwrap_or(fps), Vec::new()), options);
                            }

                            // Image stabilization (default false; CNDM models output per-frame from 0xe21b)
                            if !map.get(&GroupId::Default).map_or(false, |m| m.contains_key(&TagId::ImageStabilizer)) {
                                util::insert_tag(map, tag!(parsed GroupId::Default, TagId::ImageStabilizer, "Image stabilization", bool, |v| if *v { "On" } else { "Off" }.into(), false, Vec::new()), options);
                            }
                        }

                        return; // JSON path complete
                    }
                }
            }
        }

        // Fallback creation date (no JSON db match)
        if let Some(first_sample) = samples.first_mut() {
            let map = first_sample.tag_map.get_or_insert_with(GroupedTagMap::new);
            if let Some((ref date_str, ref tz_str, ref cndm_subsec)) = cndm_creation_date {
                util::write_creation_date_tags(map, date_str, tz_str.as_deref(), cndm_subsec.as_deref(), options);
            } else if let Some(mxf_time) = mxf_creation_time {
                util::write_creation_date_tags(map, mxf_time, mxf_creation_timezone, mxf_creation_subsec.or(Some("500")), options);
            } else if let Some(ref exif) = exif_data {
                if let Some(ref dt) = exif.datetime_original {
                    // Use explicit OffsetTimeOriginal if available, otherwise infer from mvhd UTC
                    let tz = exif.offset_time_original.clone()
                        .or_else(|| self.mvhd_creation_time.as_ref().and_then(|mvhd| util::infer_timezone(dt, mvhd)));
                    util::write_creation_date_tags(map, dt, tz.as_deref(), exif.subsec_time_original.as_deref().or(Some("500")), options);
                } else if let Some(ref mvhd_time) = self.mvhd_creation_time {
                    util::write_creation_date_tags(map, mvhd_time, None, Some("500"), options);
                }
            } else if let Some(ref mvhd_time) = self.mvhd_creation_time {
                util::write_creation_date_tags(map, mvhd_time, None, Some("500"), options);
            }
        }
    }
}

fn crm_ctmd_focal_length(data: &[u8]) -> Option<f32> {
    // CTMD records have a four-byte version/reserved prefix, then a u16 rational.
    let value = data.get(4..8)?;
    let num = u16::from_le_bytes([value[0], value[1]]);
    let den = u16::from_le_bytes([value[2], value[3]]);
    (num > 0 && num != u16::MAX && den > 0 && den != u16::MAX)
        .then_some(num as f32 / den as f32)
}

pub fn parse_metadata<T: Read + Seek>(stream: &mut T, _size: usize, options: &crate::InputOptions) -> Result<GroupedTagMap> {
    let mut map = GroupedTagMap::new();
    let mut id = [0u8; 16];
    while let Ok(_) = stream.read_exact(&mut id) {
        if &id[0..4] != &[0x06, 0x0e, 0x2b, 0x34] {
            log::warn!("Unknown ID {} at 0x{:08x}", util::to_hex(&id), stream.stream_position()? - 16);
            while let Ok(byte) = stream.read_u8() {
                if byte == 0x06 {
                    let mut id2 = [0u8; 3];
                    stream.read_exact(&mut id2)?;
                    if id2 == [0x0e, 0x2b, 0x34] {
                        stream.seek(SeekFrom::Current(-4))?;
                        break;
                    }
                    stream.seek(SeekFrom::Current(-3))?;
                }
            }
            continue;
        }

        let length = read_ber(stream)?;

        // println!("{}: {}", util::to_hex(&id), length);

        if id == hex_literal::hex!("060E2B34 02530101 0C020101 01010000") || // Lens Unit Metadata
           id == hex_literal::hex!("060E2B34 02530101 0C020101 02010000") || // Camera Unit Metadata
           id == hex_literal::hex!("060E2B34 02530101 0C020101 7F010000") || // User Defined Acquisition Metadata
           id == hex_literal::hex!("060E2B34 0401010D 0E150004 01000000") || // Canon Lens Metadata
           id == hex_literal::hex!("060E2B34 0401010D 0E150004 02000000") || // Canon Camera Metadata
           id == hex_literal::hex!("060E2B34 0401010D 0E150004 04000000") {  // Cooke /i Lens Metadata
            let mut data = vec![0; length];
            stream.read_exact(&mut data)?;

            parse_tags(&data, options, &mut map)?;
        } else {
            log::warn!("Unknown id: {}, length: {}", util::to_hex(&id), length);
            stream.seek(SeekFrom::Current(length as i64))?;
        }
    }
    Ok(map)
}

fn read_ber<T: Read + Seek>(stream: &mut T) -> Result<usize> {
    let mut size = stream.read_u8()? as usize;

    if size & 0x80 != 0 {
        let bytes = size & 0x7f;
        assert!(bytes <= 8);
        size = 0;
        for _ in 0..bytes {
            size = size << 8 | (stream.read_u8()? as usize);
        }
    }
    Ok(size)
}


/// Write per-frame Canvas metadata tags to a sample's tag_map.
fn write_canvas_tags(map: &mut GroupedTagMap, cf: &MxfCanvasFrame, mxf_crop: Option<f64>, options: &crate::InputOptions) {
    if let Some(fl) = cf.focal_length {
        util::insert_tag(map, tag!(parsed GroupId::Lens, TagId::FocalLength, "Focal length", f32, |v| format!("{:.2} mm", v), fl, Vec::new()), options);
    }
    if let Some(fl35) = cf.fl_35mm_equiv {
        util::insert_tag(map, tag!(parsed GroupId::Lens, TagId::Custom("FocalLength35mm".into()), "35mm equivalent focal length", f32, |v| format!("{:.2} mm", v), fl35, Vec::new()), options);
    }
    if let Some(iso) = cf.iso {
        util::insert_tag(map, tag!(parsed GroupId::Exposure, TagId::Custom("ISO".into()), "ISO sensitivity", u32, |v| format!("{}", v), iso, Vec::new()), options);
    }
    if let Some((num, den)) = cf.shutter {
        let shutter_s = num as f64 / den as f64;
        util::insert_tag(map, tag!(parsed GroupId::Exposure, TagId::ExposureTime, "Shutter speed", f64, |v| format!("1/{}s", (1.0 / v).round() as u32), shutter_s, Vec::new()), options);
    }
    if let Some(tstop) = cf.aperture {
        util::insert_tag(map, tag!(parsed GroupId::Lens, TagId::Custom("TStop".into()), "T-stop", f32, |v| format!("T{:.1}", v), tstop, Vec::new()), options);
    }
    // Write MXF-derived crop factor (from 35mm equiv / actual focal length)
    if let Some(crop) = mxf_crop {
        util::insert_tag(map, tag!(parsed GroupId::Default, TagId::Custom("crop_factor".into()), "Crop factor", f64, |v| format!("{:.4}", v), crop, Vec::new()), options);
    }
}

/// Per-frame data extracted from Canon MXF Canvas Container.
#[derive(Default, Clone)]
struct MxfCanvasFrame {
    focal_length: Option<f32>,       // keyId 0x10: actual focal length (value/10 mm)
    fl_35mm_equiv: Option<f32>,      // keyId 0x11: 35mm equivalent focal length (value/10 mm)
    iso: Option<u32>,                // keyId 0x09: ISO sensitivity
    shutter: Option<(u16, u16)>,     // keyId 0x03: shutter speed (numerator, denominator)
    aperture: Option<f32>,           // keyId 0x05: T-stop (hi_u16/10)
}

/// Canon MXF second pass: extract model name from Identification Set and per-frame metadata from Canvas Container.
fn parse_mxf_canon_extra<T: Read + Seek>(stream: &mut T, size: usize) -> Result<(Option<String>, Vec<MxfCanvasFrame>)> {
    let mut stream = std::io::BufReader::with_capacity(128 * 1024, stream);
    let mut model_name: Option<String> = None;
    let mut frames: Vec<MxfCanvasFrame> = Vec::new();

    let mut id = [0u8; 16];
    while let Ok(_) = stream.read_exact(&mut id) {
        if &id[0..4] != &[0x06, 0x0e, 0x2b, 0x34] {
            // Resync to next KLV key
            while let Ok(byte) = stream.read_u8() {
                if byte == 0x06 {
                    let mut id2 = [0u8; 3];
                    stream.read_exact(&mut id2)?;
                    if id2 == [0x0e, 0x2b, 0x34] {
                        stream.seek(SeekFrom::Current(-4))?;
                        break;
                    }
                    stream.seek(SeekFrom::Current(-3))?;
                }
            }
            continue;
        }

        let length = read_ber(&mut stream)?;

        if size > 0 {
            let pos = stream.stream_position().unwrap_or(0);
            if pos >= size as u64 { break; }
        }

        // Identification Set: extract Application Name (model)
        if id == hex_literal::hex!("060e2b34 02530101 0d010101 01013000") {
            let mut data = vec![0u8; length];
            stream.read_exact(&mut data)?;
            let mut cursor = Cursor::new(data.as_slice());
            while (cursor.position() as usize) + 4 <= data.len() {
                let tag = cursor.read_u16::<BigEndian>()?;
                let len = cursor.read_u16::<BigEndian>()? as usize;
                let pos = cursor.position() as usize;
                if pos + len > data.len() { break; }
                if tag == 0x3C02 { // Application Name (UTF-16)
                    if let Some(name) = decode_mxf_utf16(&data[pos..pos + len]) {
                        if !name.is_empty() {
                            model_name = Some(name);
                        }
                    }
                }
                cursor.seek(SeekFrom::Current(len as i64))?;
            }
            continue;
        }

        // Canvas Container: extract per-frame metadata
        if id == hex_literal::hex!("060e2b34 02430101 0d010301 04010203") {
            let mut data = vec![0u8; length];
            stream.read_exact(&mut data)?;

            let mut frame = MxfCanvasFrame::default();
            let fl_key = hex_literal::hex!("060e2b34 0101010d 0e150001 00010000");
            if let Some(fl_pos) = memmem::find(&data, &fl_key) {
                if let Some(fl_data) = read_sub_klv_data(&data, fl_pos) {
                    parse_canvas_keys(fl_data, &mut frame);
                }
            }
            frames.push(frame);
            continue;
        }

        // Skip other KLVs
        stream.seek(SeekFrom::Current(length as i64))?;
    }

    Ok((model_name, frames))
}

/// Read the data portion of a sub-KLV at the given key offset within a buffer.
fn read_sub_klv_data(data: &[u8], key_pos: usize) -> Option<&[u8]> {
    let start = key_pos + 16;
    if start >= data.len() { return None; }
    let fb = data[start];
    let (len, ber_size) = if fb & 0x80 != 0 {
        let nb = (fb & 0x7f) as usize;
        if start + 1 + nb > data.len() { return None; }
        let mut l = 0usize;
        for i in 0..nb { l = l << 8 | data[start + 1 + i] as usize; }
        (l, 1 + nb)
    } else {
        (fb as usize, 1)
    };
    let data_start = start + ber_size;
    if data_start + len > data.len() { return None; }
    Some(&data[data_start..data_start + len])
}

/// Parse key-value pairs from Canon MXF Canvas Focal Length Element.
fn parse_canvas_keys(fl_data: &[u8], frame: &mut MxfCanvasFrame) {
    if fl_data.is_empty() { return; }
    let num_keys = fl_data[0] as usize;
    let mut off = 1;
    for _ in 0..num_keys {
        if off + 5 > fl_data.len() { break; }
        let key_id = fl_data[off];
        let value = u32::from_be_bytes([fl_data[off + 1], fl_data[off + 2], fl_data[off + 3], fl_data[off + 4]]);
        off += 5;

        if value == 0xFFFFFFFF { continue; } // invalid marker

        match key_id {
            0x03 => { // Shutter speed: (u16 numerator, u16 denominator)
                let num = (value >> 16) as u16;
                let den = (value & 0xFFFF) as u16;
                if num > 0 && den > 0 {
                    frame.shutter = Some((num, den));
                }
            }
            0x05 => { // Aperture T-stop: hi u16 / 10
                let hi = (value >> 16) as u16;
                if hi > 0 && hi < 0xFFFF {
                    frame.aperture = Some(hi as f32 / 10.0);
                }
            }
            0x09 => { // ISO
                if value > 0 && value < 0xFFFFFF {
                    frame.iso = Some(value);
                }
            }
            0x10 => { // Actual focal length: value / 10.0 mm
                let fl = value as f32 / 10.0;
                if fl >= 5.0 && fl <= 10000.0 {
                    frame.focal_length = Some(fl);
                }
            }
            0x11 => { // 35mm equivalent focal length: value / 10.0 mm
                let fl = value as f32 / 10.0;
                if fl >= 5.0 && fl <= 10000.0 {
                    frame.fl_35mm_equiv = Some(fl);
                }
            }
            _ => {}
        }
    }
}

/// Decode UTF-16 (big-endian or little-endian) string from MXF local tag value, trimming null padding.
fn decode_mxf_utf16(data: &[u8]) -> Option<String> {
    if data.len() < 2 { return None; }
    // MXF typically uses UTF-16BE, but Canon uses UTF-16LE in Identification Set
    // Detect by checking if odd bytes are mostly zero (LE) or even bytes are mostly zero (BE)
    let le_zeros = data.iter().skip(1).step_by(2).filter(|&&b| b == 0).count();
    let be_zeros = data.iter().step_by(2).filter(|&&b| b == 0).count();
    let chars: Vec<u16> = if le_zeros > be_zeros {
        // UTF-16LE
        data.chunks_exact(2).map(|c| u16::from_le_bytes([c[0], c[1]])).collect()
    } else {
        // UTF-16BE
        data.chunks_exact(2).map(|c| u16::from_be_bytes([c[0], c[1]])).collect()
    };
    let s = String::from_utf16_lossy(&chars);
    Some(s.trim_end_matches('\0').to_string())
}

pub fn parse_tags(data: &[u8], options: &crate::InputOptions, map: &mut GroupedTagMap) -> Result<()> {
    parse_tag_container(data, options, map, &mut None)
}

fn parse_tag_container<'a>(data: &'a [u8], options: &crate::InputOptions, map: &mut GroupedTagMap, imu_counts: &mut Option<&'a [u8]>) -> Result<()> {
    let mut slice = Cursor::new(data);
    let datalen = data.len() as usize;

    while slice.position() < datalen as u64 {
        let tag = slice.read_u16::<BigEndian>()?;
        if tag == 0x060e {
            slice.seek(SeekFrom::Current(14))?;
            continue;
        }
        if tag == 0 || tag == 0xffff { break; }
        let len = slice.read_u16::<BigEndian>()? as usize;
        let pos = slice.position() as usize;
        if pos + len > datalen {
            log::warn!("Invalid tag: {:02x}, len: {}, Available: {}", tag, len, datalen - pos);
            // log::warn!("{}", crate::util::to_hex(&data[pos-4..]));
            break;
        }
        let tag_data = &data[pos..(pos + len)];
        slice.seek(SeekFrom::Current(len as i64))?;
        if tag == 0x8300 { // Container
            parse_tag_container(tag_data, options, map, imu_counts)?;
            continue;
        }
        let tag_data = match tag {
            0xe21e => { *imu_counts = Some(tag_data); tag_data }
            0xe21f => cndm_tags::imu_readings(tag_data, imu_counts.and_then(|counts| counts.first().copied())),
            0xe220 => cndm_tags::imu_readings(tag_data, imu_counts.and_then(|counts| counts.get(1).copied())),
            _ => tag_data,
        };
        let mut tag_info = if tag > 0xe000 { //
            get_tag(tag, tag_data)
        } else {
            sony::rtmd_tags::get_tag(tag, tag_data)
        };
        tag_info.native_id = Some(tag as u32);
        let has_timestamp = tag == 0xe227 && tag_info.id == TagId::TimestampMs;

        util::insert_tag(map, tag_info, options);

        if has_timestamp {
            if let Some(tz_str) = cndm_tags::extract_timezone(tag_data) {
                let tz_tag = tag!(parsed GroupId::Default, TagId::Custom("CndmTimezone".into()), "CNDM Timezone offset", String, |v| v.to_string(), tz_str, Vec::new());
                util::insert_tag(map, tz_tag, options);
            }
        }
    }
    Ok(())
}

// ============================================================================
// Canon MXF Fast Path
// ============================================================================
//
// Replaces 3-pass full-file scan (sony::mxf::parse + parse_mxf_canon_extra +
// get_video_metadata) with a single optimized pass:
//   1. Read front 4 MiB (Header Partition + Header Metadata + Index Table)
//   2. Walk KLVs, collect Identification/Descriptor/Preface/SourceClip + all
//      EU StreamOffsets from Index Table Segments
//   3. Locate Canvas Container in EU[0], compute its byte distance from the
//      next EU's start (this distance is constant across frames)
//   4. Sparse-sample Canvas at fps/10 stride using Index-Table-driven seeks
//   5. Linear-interpolate focal_length / fl_35mm_equiv across non-sampled
//      frames; nearest-neighbor for ISO / shutter / aperture
//   6. Skip ST 436 ancillary scan entirely (Canon MXF has no IMU data)
//
// HDD wall time on 39 GB R5 C MXF: 200 s -> ~65-80 s (verified via Python POC)

// Lower bound of the front read window, not the window itself. Canon reserves an index
// region sized to the clip length and rounds it up to a power-of-two boundary, which pushes
// the first essence element past any fixed threshold on long clips (measured: a 41.9 min
// R5 C clip reserves 4185088 index bytes, landing essence at byte 4194816 — 512 bytes past
// this constant). The real window is computed from the Header Partition Pack by
// `canon_mxf_front_window`; this value only guarantees the window never shrinks below what
// previously-working files already read.
const CANON_MXF_FAST_FRONT_BYTES: usize = 4 * 1024 * 1024;
// Upper bound, so a corrupt or hostile partition pack cannot request an unbounded allocation.
const CANON_MXF_FAST_FRONT_MAX: usize = 64 * 1024 * 1024;
// Covers the system metadata pack, vendor metadata and KLV fill items that sit between the
// end of the index region and the first essence element (measured: 512 bytes).
const CANON_MXF_FAST_ESSENCE_MARGIN: usize = 64 * 1024;
// Bytes read to probe the Header Partition Pack before sizing the real front window.
const CANON_MXF_FAST_PACK_PROBE_BYTES: usize = 4096;
const CANON_MXF_FAST_EU0_BYTES: usize = 4 * 1024 * 1024;
const CANON_MXF_FAST_READ_WINDOW: usize = 800;
const CANON_MXF_FAST_SEEK_BACKOFF: u64 = 200;
const CANON_MXF_FAST_EARLY_TERM_FOCAL_MM: f32 = 5.0;
const CANON_MXF_FAST_EARLY_TERM_CONSECUTIVE: usize = 5;

// Fields of an MXF Header Partition Pack that determine where essence begins.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct MxfPartitionPack {
    pub kag: u32,
    pub header_byte_count: u64,
    pub index_byte_count: u64,
    // End offset of the partition pack KLV itself (key + BER + value).
    pub pack_end: usize,
}

// Parse the Header Partition Pack at offset 0. Returns None for anything that is not a
// well-formed header partition pack; callers must treat None as "fall back to the fixed
// window", never as a parse failure.
pub(crate) fn parse_mxf_partition_pack(front: &[u8]) -> Option<MxfPartitionPack> {
    // 06 0E 2B 34 02 05 01 01 0D 01 02 01 01 <kind> <status> 00, kind 0x02 = Header
    const PARTITION_PREFIX: [u8; 13] = [0x06, 0x0E, 0x2B, 0x34, 0x02, 0x05, 0x01, 0x01,
                                        0x0D, 0x01, 0x02, 0x01, 0x01];
    if front.len() < 16 || front[..13] != PARTITION_PREFIX { return None; }
    if front[13] != 0x02 { return None; } // header partition only
    if front[15] != 0x00 { return None; }

    let (length, ber_size) = read_ber_buf(&front[16..])?;
    let val_start = 16 + ber_size;
    let val_end = val_start.checked_add(length as usize)?;
    if length < 64 || val_end > front.len() { return None; }
    let val = &front[val_start..val_start + 64];

    let be32 = |o: usize| u32::from_be_bytes([val[o], val[o + 1], val[o + 2], val[o + 3]]);
    let be64 = |o: usize| u64::from_be_bytes([val[o], val[o + 1], val[o + 2], val[o + 3],
                                              val[o + 4], val[o + 5], val[o + 6], val[o + 7]]);
    // major(u16) minor(u16) kag(u32) this(u64) prev(u64) footer(u64)
    // header_byte_count(u64) index_byte_count(u64) index_sid(u32) body_offset(u64) body_sid(u32)
    Some(MxfPartitionPack {
        kag: be32(4),
        header_byte_count: be64(32),
        index_byte_count: be64(40),
        pack_end: val_end,
    })
}

// Size the front read window so it always reaches past the index region into essence.
// Only ever grows the legacy window: files that already parsed keep reading the same bytes.
pub(crate) fn canon_mxf_front_window(pack: Option<&MxfPartitionPack>) -> usize {
    let window = (|| {
        let p = pack?;
        // KAG 0 is invalid and 1 means no alignment; both skip the round-up (and 0 would
        // divide by zero).
        let aligned_pack_end = if p.kag > 1 {
            let kag = p.kag as usize;
            p.pack_end.checked_add(kag - 1)? / kag * kag
        } else {
            p.pack_end
        };
        let header = usize::try_from(p.header_byte_count).ok()?;
        let index = usize::try_from(p.index_byte_count).ok()?;
        aligned_pack_end.checked_add(header)?
                        .checked_add(index)?
                        .checked_add(CANON_MXF_FAST_ESSENCE_MARGIN)
    })().unwrap_or(CANON_MXF_FAST_FRONT_BYTES);

    window.clamp(CANON_MXF_FAST_FRONT_BYTES, CANON_MXF_FAST_FRONT_MAX)
}

fn read_ber_buf(data: &[u8]) -> Option<(u64, usize)> {
    if data.is_empty() { return None; }
    let b = data[0];
    if b & 0x80 == 0 {
        return Some((b as u64, 1));
    }
    let n = (b & 0x7F) as usize;
    if n == 0 || n > 8 || 1 + n > data.len() { return None; }
    let mut v: u64 = 0;
    for i in 0..n {
        v = (v << 8) | data[1 + i] as u64;
    }
    Some((v, 1 + n))
}

// Append per-EU stream offsets from one Index Table Segment to `out`.
fn parse_index_table_segment(seg: &[u8], out: &mut Vec<u64>) {
    let mut entries: Option<&[u8]> = None;
    let mut j = 0;
    while j + 4 <= seg.len() {
        let tag = u16::from_be_bytes([seg[j], seg[j + 1]]);
        let llen = u16::from_be_bytes([seg[j + 2], seg[j + 3]]) as usize;
        j += 4;
        if j + llen > seg.len() { break; }
        if tag == 0x3F0A {
            entries = Some(&seg[j..j + llen]);
        }
        j += llen;
    }
    if let Some(ea) = entries {
        if ea.len() >= 8 {
            let count = u32::from_be_bytes([ea[0], ea[1], ea[2], ea[3]]) as usize;
            let elem_size = u32::from_be_bytes([ea[4], ea[5], ea[6], ea[7]]) as usize;
            // Per IndexEntry: TempOff(s8) + KFOff(s8) + Flags(u8) + StreamOffset(u64) + slices*u32
            if elem_size >= 11 && 8 + count * elem_size <= ea.len() {
                out.reserve(count);
                for k in 0..count {
                    let eo = 8 + k * elem_size;
                    let stream_off = u64::from_be_bytes([
                        ea[eo + 3], ea[eo + 4], ea[eo + 5], ea[eo + 6],
                        ea[eo + 7], ea[eo + 8], ea[eo + 9], ea[eo + 10],
                    ]);
                    out.push(stream_off);
                }
            }
        }
    }
}

// Find the value bytes for a given local-set tag.
fn parse_local_set_tag<'a>(set_data: &'a [u8], target_tag: u16) -> Option<&'a [u8]> {
    let mut j = 0;
    while j + 4 <= set_data.len() {
        let tag = u16::from_be_bytes([set_data[j], set_data[j + 1]]);
        let llen = u16::from_be_bytes([set_data[j + 2], set_data[j + 3]]) as usize;
        j += 4;
        if j + llen > set_data.len() { break; }
        if tag == target_tag {
            return Some(&set_data[j..j + llen]);
        }
        j += llen;
    }
    None
}

// Preface Set's LastModifiedDate (tag 0x3B02, 8-byte timestamp).
fn parse_preface_last_modified(preface: &[u8]) -> Option<(String, Option<String>)> {
    let v = parse_local_set_tag(preface, 0x3B02)?;
    if v.len() < 8 { return None; }
    let year = u16::from_be_bytes([v[0], v[1]]);
    let ts = format!("{:04}:{:02}:{:02} {:02}:{:02}:{:02}", year, v[2], v[3], v[4], v[5], v[6]);
    let msec = (v[7] as u32) * 4;
    Some((ts, Some(format!("{:03}", msec))))
}

// Identification Set's Application Name (tag 0x3C02, UTF-16).
fn parse_identification_app_name(ident: &[u8]) -> Option<String> {
    let v = parse_local_set_tag(ident, 0x3C02)?;
    decode_mxf_utf16(v).filter(|s| !s.is_empty())
}

// Picture Descriptor: returns (VideoMetadata, frame_rate).
fn parse_picture_descriptor(desc: &[u8], duration_fallback: u64) -> Option<(util::VideoMetadata, f64)> {
    let mut frame_rate = 25.0;
    let mut width = 0u32;
    let mut height = 0u32;
    let mut duration = duration_fallback;
    let mut j = 0;
    while j + 4 <= desc.len() {
        let tag = u16::from_be_bytes([desc[j], desc[j + 1]]);
        let llen = u16::from_be_bytes([desc[j + 2], desc[j + 3]]) as usize;
        j += 4;
        if j + llen > desc.len() { break; }
        let v = &desc[j..j + llen];
        match tag {
            0x3001 => if v.len() >= 8 {
                let num = u32::from_be_bytes([v[0], v[1], v[2], v[3]]) as f64;
                let den = u32::from_be_bytes([v[4], v[5], v[6], v[7]]) as f64;
                if den > 0.0 { frame_rate = num / den; }
            },
            0x3209 => if v.len() >= 4 {
                width = u32::from_be_bytes([v[0], v[1], v[2], v[3]]);
            },
            0x3208 => if v.len() >= 4 {
                height = u32::from_be_bytes([v[0], v[1], v[2], v[3]]);
            },
            0x3002 => if v.len() >= 8 {
                duration = u64::from_be_bytes([v[0], v[1], v[2], v[3], v[4], v[5], v[6], v[7]]);
            },
            0x0202 => if v.len() >= 8 && duration == duration_fallback {
                duration = u64::from_be_bytes([v[0], v[1], v[2], v[3], v[4], v[5], v[6], v[7]]);
            },
            _ => {}
        }
        j += llen;
    }
    if width == 0 || height == 0 || frame_rate <= 0.0 { return None; }
    Some((util::VideoMetadata {
        width: width as usize,
        height: height as usize,
        fps: frame_rate,
        duration_s: if frame_rate > 0.0 { duration as f64 / frame_rate } else { 0.0 },
        rotation: 0,
    }, frame_rate))
}

// SourceClip's Duration (tag 0x3002 ContainerDuration or 0x0202 Duration).
fn parse_source_clip_duration(sc: &[u8]) -> Option<u64> {
    parse_local_set_tag(sc, 0x3002)
        .or_else(|| parse_local_set_tag(sc, 0x0202))
        .and_then(|v| if v.len() >= 8 {
            Some(u64::from_be_bytes([v[0], v[1], v[2], v[3], v[4], v[5], v[6], v[7]]))
        } else {
            None
        })
}

// Parse a Canvas Container KLV at the given byte position in `buf`.
fn parse_canvas_klv_at(buf: &[u8], pos: usize) -> Option<MxfCanvasFrame> {
    if pos + 16 + 4 > buf.len() { return None; }
    let (klv_len, ber_size) = read_ber_buf(&buf[pos + 16..])?;
    let val_start = pos + 16 + ber_size;
    let val_end = val_start.checked_add(klv_len as usize)?;
    if val_end > buf.len() { return None; }
    let canvas_data = &buf[val_start..val_end];
    let fl_key: [u8; 16] = [
        0x06, 0x0E, 0x2B, 0x34, 0x01, 0x01, 0x01, 0x0D,
        0x0E, 0x15, 0x00, 0x01, 0x00, 0x01, 0x00, 0x00,
    ];
    let mut frame = MxfCanvasFrame::default();
    if let Some(fl_pos) = memmem::find(canvas_data, &fl_key) {
        if let Some(fl_data) = read_sub_klv_data(canvas_data, fl_pos) {
            parse_canvas_keys(fl_data, &mut frame);
        }
    }
    Some(frame)
}

// Linear interp focal/fl35; nearest-neighbor iso/shutter/aperture.
fn interpolate_canvas_frame(samples: &[(usize, MxfCanvasFrame)], frame_idx: usize) -> MxfCanvasFrame {
    if samples.is_empty() {
        return MxfCanvasFrame::default();
    }
    let (lo, hi) = match samples.binary_search_by_key(&frame_idx, |s| s.0) {
        Ok(i) => return samples[i].1.clone(),
        Err(i) => {
            if i == 0 { return samples[0].1.clone(); }
            if i >= samples.len() { return samples[samples.len() - 1].1.clone(); }
            (i - 1, i)
        }
    };
    let (lo_idx, lo_cf) = (samples[lo].0, &samples[lo].1);
    let (hi_idx, hi_cf) = (samples[hi].0, &samples[hi].1);
    let span = (hi_idx - lo_idx).max(1) as f32;
    let t = (frame_idx - lo_idx) as f32 / span;

    let interp = |a: Option<f32>, b: Option<f32>| match (a, b) {
        (Some(a), Some(b)) => Some(a + (b - a) * t),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        _ => None,
    };
    let nearest = if t < 0.5 { lo_cf } else { hi_cf };

    MxfCanvasFrame {
        focal_length: interp(lo_cf.focal_length, hi_cf.focal_length),
        fl_35mm_equiv: interp(lo_cf.fl_35mm_equiv, hi_cf.fl_35mm_equiv),
        iso: nearest.iso.or(lo_cf.iso).or(hi_cf.iso),
        shutter: nearest.shutter.or(lo_cf.shutter).or(hi_cf.shutter),
        aperture: nearest.aperture.or(lo_cf.aperture).or(hi_cf.aperture),
    }
}

// Degraded return for a Canon MXF whose essence layout the fast path cannot navigate.
//
// The placeholder sample is load-bearing, not cosmetic. `process_map` assigns `self.model`
// only while iterating `samples`, and the creation date is written only through
// `samples.first_mut()` — so returning an empty vector would silently drop both the model and
// the creation time this function just went to the trouble of preserving, leaving the caller
// in exactly the failed state the degraded path exists to avoid. Same shape as the existing
// "No Canvas frames, just write model name" branch in `parse`.
fn mxf_partial_result(
    model_name: Option<String>,
    creation_time: Option<String>,
    creation_subsec: Option<String>,
    timezone: Option<String>,
    video_md: Option<util::VideoMetadata>,
    options: &crate::InputOptions,
) -> (Vec<SampleInfo>, Option<String>, Option<String>, Option<String>, Option<util::VideoMetadata>) {
    let mut map = GroupedTagMap::new();
    if let Some(ref m) = model_name {
        let model_clean = m.strip_prefix("Canon ").unwrap_or(m).to_string();
        util::insert_tag(
            &mut map,
            tag!(parsed GroupId::Default, TagId::Name, "Camera model", String, |v| v.to_string(), model_clean, Vec::new()),
            options,
        );
    }
    let samples = vec![SampleInfo { tag_map: Some(map), ..Default::default() }];
    (samples, creation_time, creation_subsec, timezone, video_md)
}

// Single-pass Canon MXF parse using Index Table sparse seeks.
// Returns: (samples, creation_time, creation_subsec, creation_timezone, video_metadata)
pub(crate) fn parse_canon_mxf_fast<T: Read + Seek, F: Fn(f64)>(
    stream: &mut T,
    size: usize,
    options: &crate::InputOptions,
    progress_cb: &F,
    cancel_flag: Arc<AtomicBool>,
) -> Result<(Vec<SampleInfo>, Option<String>, Option<String>, Option<String>, Option<util::VideoMetadata>)> {
    // Step 1: probe the Header Partition Pack, then read a front window sized from what it
    // declares. A fixed window breaks on long clips: Canon reserves an index region scaled to
    // the clip length and rounds it up to a power-of-two boundary, so essence can start past
    // any constant threshold.
    stream.seek(SeekFrom::Start(0))?;
    let probe_size = CANON_MXF_FAST_PACK_PROBE_BYTES.min(size.max(1));
    let mut probe = vec![0u8; probe_size];
    stream.read_exact(&mut probe)?;
    let pack = parse_mxf_partition_pack(&probe);
    let front_size = canon_mxf_front_window(pack.as_ref()).min(size.max(1));
    log::debug!(
        "Canon MXF fast path: front_window={} pack={:?}",
        front_size, pack
    );

    stream.seek(SeekFrom::Start(0))?;
    let mut front = vec![0u8; front_size];
    stream.read_exact(&mut front)?;

    // Step 2: walk KLVs
    let mut creation_time: Option<String> = None;
    let mut creation_subsec: Option<String> = None;
    let mut system_metadata_pack: Option<Vec<u8>> = None;
    let mut model_name: Option<String> = None;
    let mut video_md: Option<util::VideoMetadata> = None;
    let mut frame_rate: f64 = 25.0;
    let mut max_duration: u64 = 0;
    let mut eu_offsets: Vec<u64> = Vec::with_capacity(100_000);
    let mut essence_start: Option<u64> = None;

    let mut i: usize = 0;
    while i + 16 < front.len() {
        if &front[i..i + 4] != &[0x06, 0x0E, 0x2B, 0x34] {
            i += 1;
            continue;
        }
        let key = &front[i..i + 16];
        let (length, ber_size) = match read_ber_buf(&front[i + 16..]) {
            Some(x) => x,
            None => break,
        };
        let val_start = i + 16 + ber_size;
        let val_end = match val_start.checked_add(length as usize) {
            Some(v) => v,
            None => break,
        };

        // Generic Container essence element key: byte[4]=0x01, byte[12] in {0x14..0x18}
        let is_essence = key[4] == 0x01
            && (key[12] == 0x14 || key[12] == 0x15 || key[12] == 0x16 || key[12] == 0x17 || key[12] == 0x18);
        if is_essence && essence_start.is_none() {
            essence_start = Some(i as u64);
            break;
        }

        if val_end > front.len() {
            // KLV extends beyond front buffer; can't safely continue
            break;
        }

        let val = &front[val_start..val_end];

        // Preface Set
        if key == &[0x06, 0x0E, 0x2B, 0x34, 0x02, 0x53, 0x01, 0x01, 0x0D, 0x01, 0x01, 0x01, 0x01, 0x01, 0x2F, 0x00] {
            if let Some((ts, ss)) = parse_preface_last_modified(val) {
                creation_time = Some(ts);
                creation_subsec = ss;
            }
        }
        // The first System Metadata Pack carries the recording date and ST 309 timezone.
        else if key == &[0x06, 0x0E, 0x2B, 0x34, 0x02, 0x05, 0x01, 0x01, 0x0D, 0x01, 0x03, 0x01, 0x04, 0x01, 0x01, 0x00] {
            if system_metadata_pack.is_none() {
                system_metadata_pack = Some(if val.len() == 57 { val.to_vec() } else { Vec::new() });
            }
        }
        // Identification Set
        else if key == &[0x06, 0x0E, 0x2B, 0x34, 0x02, 0x53, 0x01, 0x01, 0x0D, 0x01, 0x01, 0x01, 0x01, 0x01, 0x30, 0x00] {
            if let Some(name) = parse_identification_app_name(val) {
                model_name = Some(name);
            }
        }
        // Picture Descriptor (CDCI / RGBA / Generic / VC1 / MPEG)
        else if key.starts_with(&[0x06, 0x0E, 0x2B, 0x34, 0x02, 0x53, 0x01, 0x01, 0x0D, 0x01, 0x01, 0x01, 0x01, 0x01])
            && (key[14] == 0x27 || key[14] == 0x28 || key[14] == 0x29 || key[14] == 0x51 || key[14] == 0x5F)
        {
            if let Some((vmd, fr)) = parse_picture_descriptor(val, max_duration) {
                video_md = Some(vmd);
                frame_rate = fr;
            }
        }
        // SourceClip Set
        else if key == &[0x06, 0x0E, 0x2B, 0x34, 0x02, 0x53, 0x01, 0x01, 0x0D, 0x01, 0x01, 0x01, 0x01, 0x01, 0x11, 0x00] {
            if let Some(d) = parse_source_clip_duration(val) {
                if d > max_duration { max_duration = d; }
            }
        }
        // Index Table Segment
        else if key == &[0x06, 0x0E, 0x2B, 0x34, 0x02, 0x53, 0x01, 0x01, 0x0D, 0x01, 0x02, 0x01, 0x01, 0x10, 0x01, 0x00] {
            parse_index_table_segment(val, &mut eu_offsets);
        }

        i = val_end;
    }

    let mxf_timezone = system_metadata_pack.as_deref()
        .and_then(|pack| mxf_time::creation_timezone(pack, creation_time.as_deref(), frame_rate));
    if let Some(ref timezone) = mxf_timezone {
        log::info!("Canon MXF time: source=system_metadata_pack local={:?} timezone={} subsec={:?}", creation_time, timezone, creation_subsec);
    } else if system_metadata_pack.is_some() {
        log::debug!("Canon MXF time: no valid matching date/timezone in first System Metadata Pack; retaining Preface fallback");
    }

    // Patch up duration_s if Picture Descriptor lacked its own duration tag
    if let Some(ref mut vmd) = video_md {
        if vmd.duration_s == 0.0 && max_duration > 0 && frame_rate > 0.0 {
            vmd.duration_s = max_duration as f64 / frame_rate;
        }
    }

    // Structural failures below degrade to a partial result rather than an error: the header
    // metadata is already in hand, and discarding it takes creation time, camera model and
    // video metadata down with it (which is what made long clips report "no gyro data").
    // I/O failures keep propagating — a bad read must not masquerade as a successful parse.
    let essence_start = match essence_start {
        Some(v) => v,
        None => {
            log::warn!("Canon MXF fast path: essence_start not found in first {} bytes, returning partial metadata", front_size);
            return Ok(mxf_partial_result(model_name, creation_time, creation_subsec, mxf_timezone, video_md, options));
        }
    };

    if eu_offsets.len() < 2 {
        log::warn!("Canon MXF fast path: Index Table has {} entries, need at least 2, returning partial metadata", eu_offsets.len());
        return Ok(mxf_partial_result(model_name, creation_time, creation_subsec, mxf_timezone, video_md, options));
    }

    // Step 3: locate Canvas in EU[0]
    let eu0_avail = (size as u64).saturating_sub(essence_start) as usize;
    let eu0_size = CANON_MXF_FAST_EU0_BYTES.min(eu0_avail);
    if eu0_size == 0 {
        log::warn!("Canon MXF fast path: no essence bytes available, returning partial metadata");
        return Ok(mxf_partial_result(model_name, creation_time, creation_subsec, mxf_timezone, video_md, options));
    }
    let mut eu0 = vec![0u8; eu0_size];
    stream.seek(SeekFrom::Start(essence_start))?;
    stream.read_exact(&mut eu0)?;

    let canvas_key: [u8; 16] = [
        0x06, 0x0E, 0x2B, 0x34, 0x02, 0x43, 0x01, 0x01,
        0x0D, 0x01, 0x03, 0x01, 0x04, 0x01, 0x02, 0x03,
    ];
    let canvas_pos_in_eu0 = match memmem::find(&eu0, &canvas_key) {
        Some(v) => v,
        None => {
            log::warn!("Canon MXF fast path: Canvas Container not found in first {} MiB of essence, returning partial metadata", CANON_MXF_FAST_EU0_BYTES / 1024 / 1024);
            return Ok(mxf_partial_result(model_name, creation_time, creation_subsec, mxf_timezone, video_md, options));
        }
    };

    let eu1_offset = eu_offsets[1];
    if eu1_offset as usize <= canvas_pos_in_eu0 {
        log::warn!("Canon MXF fast path: Canvas pos {} >= EU[1] offset {}, returning partial metadata", canvas_pos_in_eu0, eu1_offset);
        return Ok(mxf_partial_result(model_name, creation_time, creation_subsec, mxf_timezone, video_md, options));
    }
    let canvas_dist_from_next_eu = eu1_offset - canvas_pos_in_eu0 as u64;

    // Parse Canvas at EU[0]
    let mut sampled: Vec<(usize, MxfCanvasFrame)> = Vec::new();
    if let Some(cf) = parse_canvas_klv_at(&eu0, canvas_pos_in_eu0) {
        sampled.push((0, cf));
    }

    // Step 4: sparse-sample remaining EUs
    let n_eu = eu_offsets.len();
    let sample_step = util::resolve_sample_stride(options.metadata_sample_stride, frame_rate);
    let mut consec_invalid: usize = 0;

    let mut chunk = vec![0u8; CANON_MXF_FAST_READ_WINDOW];
    let mut sample_i = sample_step;
    while sample_i + 1 < n_eu {
        if cancel_flag.load(std::sync::atomic::Ordering::Relaxed) {
            break;
        }
        let next_eu_off = eu_offsets[sample_i + 1];
        let canvas_abs = essence_start + next_eu_off - canvas_dist_from_next_eu;
        let seek_target = canvas_abs.saturating_sub(CANON_MXF_FAST_SEEK_BACKOFF);
        if seek_target + CANON_MXF_FAST_READ_WINDOW as u64 > size as u64 {
            break;
        }
        stream.seek(SeekFrom::Start(seek_target))?;
        if stream.read_exact(&mut chunk).is_err() {
            break;
        }
        if let Some(pos) = memmem::find(&chunk, &canvas_key) {
            if let Some(cf) = parse_canvas_klv_at(&chunk, pos) {
                let valid = cf.focal_length.map_or(false, |f| f >= CANON_MXF_FAST_EARLY_TERM_FOCAL_MM);
                if !valid {
                    consec_invalid += 1;
                    if consec_invalid >= CANON_MXF_FAST_EARLY_TERM_CONSECUTIVE {
                        log::info!("Canon MXF fast path: early termination after {} consecutive invalid focal samples", consec_invalid);
                        break;
                    }
                } else {
                    consec_invalid = 0;
                }
                sampled.push((sample_i, cf));
                progress_cb(sample_i as f64 / n_eu as f64);
            }
        }
        sample_i += sample_step;
    }
    progress_cb(1.0);

    log::info!(
        "Canon MXF fast path: {} EUs total, sampled {} (step={}, fps={:.3})",
        n_eu, sampled.len(), sample_step, frame_rate
    );

    // Step 5: build per-frame samples with interpolation
    let duration_ms = if frame_rate > 0.0 { 1000.0 / frame_rate } else { 40.0 };
    let mut samples = Vec::with_capacity(n_eu);
    for frame_i in 0..n_eu {
        let cf = interpolate_canvas_frame(&sampled, frame_i);
        let mxf_crop = match (cf.focal_length, cf.fl_35mm_equiv) {
            (Some(fl), Some(fl35)) if fl > 0.0 => Some(fl35 as f64 / fl as f64),
            _ => None,
        };
        let mut tag_map = GroupedTagMap::new();
        write_canvas_tags(&mut tag_map, &cf, mxf_crop, options);

        if frame_i == 0 {
            if let Some(ref m) = model_name {
                let model_clean = m.strip_prefix("Canon ").unwrap_or(m).to_string();
                util::insert_tag(
                    &mut tag_map,
                    tag!(parsed GroupId::Default, TagId::Name, "Camera model", String, |v| v.to_string(), model_clean, Vec::new()),
                    options,
                );
            }
        }

        samples.push(SampleInfo {
            sample_index: frame_i as u64,
            duration_ms,
            timestamp_ms: frame_i as f64 * duration_ms,
            tag_map: Some(tag_map),
            ..Default::default()
        });
    }

    Ok((samples, creation_time, creation_subsec, mxf_timezone, video_md))
}

#[cfg(test)]
mod tests {
    use super::*;

    // ── Canon MXF fast path front window ──

    // Build a synthetic Header Partition Pack: 16-byte key, 4-byte BER, 64-byte value block.
    fn make_pack(kag: u32, header_bytes: u64, index_bytes: u64) -> Vec<u8> {
        let mut v = vec![0x06, 0x0E, 0x2B, 0x34, 0x02, 0x05, 0x01, 0x01,
                         0x0D, 0x01, 0x02, 0x01, 0x01, 0x02, 0x04, 0x00];
        v.extend_from_slice(&[0x83, 0x00, 0x00, 0x64]); // BER long form, length 100
        let mut val = vec![0u8; 100];
        val[4..8].copy_from_slice(&kag.to_be_bytes());
        val[32..40].copy_from_slice(&header_bytes.to_be_bytes());
        val[40..48].copy_from_slice(&index_bytes.to_be_bytes());
        v.extend_from_slice(&val);
        v
    }

    #[test]
    fn mxf_front_window_covers_c285_essence_start() {
        // A030C285.MXF (41.9 min R5 C, 150840 frames): the index reservation is rounded up to
        // a 4 MiB boundary, putting the first essence element at byte 4194816 — 512 bytes past
        // the legacy fixed window, which is exactly why the whole parse used to fail.
        let buf = make_pack(512, 8704, 4185088);
        let pack = parse_mxf_partition_pack(&buf).unwrap();
        assert_eq!(pack.kag, 512);
        assert_eq!(pack.header_byte_count, 8704);
        assert_eq!(pack.index_byte_count, 4185088);

        let window = canon_mxf_front_window(Some(&pack));
        assert!(window > 4194816, "window {} must reach past essence start 4194816", window);
        // 512 (pack end aligned to KAG) + 8704 + 4185088 + 64 KiB margin
        assert_eq!(window, 512 + 8704 + 4185088 + 64 * 1024);
    }

    #[test]
    fn mxf_partition_pack_parses_real_c285_bytes() {
        // First 160 bytes of A030C285.MXF. A synthetic pack only proves the arithmetic; this
        // proves the field offsets match what an R5 C actually writes.
        const C285_HEAD: [u8; 160] = [
            0x06, 0x0E, 0x2B, 0x34, 0x02, 0x05, 0x01, 0x01, 0x0D, 0x01, 0x02, 0x01,
            0x01, 0x02, 0x04, 0x00, 0x83, 0x00, 0x00, 0x78, 0x00, 0x01, 0x00, 0x03,
            0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x12,
            0xC2, 0xE7, 0x50, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x22, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x3F, 0xDC, 0x00, 0x00, 0x00, 0x00, 0x01,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02,
            0x06, 0x0E, 0x2B, 0x34, 0x04, 0x01, 0x01, 0x01, 0x0D, 0x01, 0x02, 0x01,
            0x01, 0x01, 0x09, 0x00, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00, 0x00, 0x10,
            0x06, 0x0E, 0x2B, 0x34, 0x04, 0x01, 0x01, 0x0A, 0x0D, 0x01, 0x03, 0x01,
            0x02, 0x10, 0x60, 0x01, 0x06, 0x0E, 0x2B, 0x34, 0x04, 0x01, 0x01, 0x01,
            0x0D, 0x01, 0x03, 0x01, 0x02, 0x06, 0x03, 0x00, 0x06, 0x0E, 0x2B, 0x34,
            0x01, 0x01, 0x01, 0x02, 0x03, 0x01, 0x02, 0x10, 0x01, 0x00, 0x00, 0x00,
            0x83, 0x00, 0x01, 0x60,
        ];
        let pack = parse_mxf_partition_pack(&C285_HEAD).expect("real Canon header partition pack");
        assert_eq!(pack.kag, 512);
        assert_eq!(pack.header_byte_count, 8704);
        assert_eq!(pack.index_byte_count, 4185088);
        assert_eq!(pack.pack_end, 140); // 16 key + 4 BER + 120 value
        // 4194816 is where the essence element actually sits in this file.
        assert!(canon_mxf_front_window(Some(&pack)) > 4194816);
    }

    // End-to-end walk over the real 8 MiB head slice of A030C285.MXF. The slice is too large
    // to commit, so this is opt-in:
    //   CANON_MXF_C285_HEAD=<path> cargo test --lib c285_head_slice -- --ignored --nocapture
    #[test]
    #[ignore]
    fn mxf_fast_path_reaches_essence_in_c285_head_slice() {
        let path = match std::env::var("CANON_MXF_C285_HEAD") {
            Ok(p) => p,
            Err(_) => { eprintln!("set CANON_MXF_C285_HEAD to the 8 MiB head slice"); return; }
        };
        let buf = std::fs::read(&path).expect("read head slice");
        assert_eq!(buf.len(), 8 * 1024 * 1024, "expected an 8 MiB head slice");

        let pack = parse_mxf_partition_pack(&buf).expect("header partition pack");
        let window = canon_mxf_front_window(Some(&pack));
        assert!(window > 4194816 && window <= buf.len(),
                "window {} must reach essence at 4194816 and fit the slice", window);

        // Replay the fast path's KLV walk over exactly the bytes it would read.
        let front = &buf[..window];
        let mut i = 0usize;
        let mut essence_start = None;
        let mut eu_offsets: Vec<u64> = Vec::new();
        while i + 16 < front.len() {
            if &front[i..i + 4] != &[0x06, 0x0E, 0x2B, 0x34] { i += 1; continue; }
            let key = &front[i..i + 16];
            let (length, ber_size) = match read_ber_buf(&front[i + 16..]) { Some(x) => x, None => break };
            let val_start = i + 16 + ber_size;
            let val_end = match val_start.checked_add(length as usize) { Some(v) => v, None => break };
            let is_essence = key[4] == 0x01
                && (key[12] == 0x14 || key[12] == 0x15 || key[12] == 0x16 || key[12] == 0x17 || key[12] == 0x18);
            if is_essence { essence_start = Some(i as u64); break; }
            if val_end > front.len() { break; }
            if key == &[0x06, 0x0E, 0x2B, 0x34, 0x02, 0x53, 0x01, 0x01, 0x0D, 0x01, 0x02, 0x01, 0x01, 0x10, 0x01, 0x00] {
                parse_index_table_segment(&front[val_start..val_end], &mut eu_offsets);
            }
            i = val_end;
        }
        assert_eq!(essence_start, Some(4194816), "essence element must be reached");
        assert_eq!(eu_offsets.len(), 150840, "every edit unit of the clip must be indexed");
    }

    #[test]
    fn mxf_front_window_never_below_legacy_bound() {
        // A006C240 (short clip, index rounded to 2 MiB): already parsed fine before this
        // change, so it must keep reading the same number of bytes it always did.
        let short = parse_mxf_partition_pack(&make_pack(512, 8704, 2087936)).unwrap();
        assert_eq!(canon_mxf_front_window(Some(&short)), CANON_MXF_FAST_FRONT_BYTES);
        // No pack at all falls back to the legacy window rather than failing.
        assert_eq!(canon_mxf_front_window(None), CANON_MXF_FAST_FRONT_BYTES);
    }

    #[test]
    fn mxf_front_window_clamps_at_upper_bound() {
        let huge = parse_mxf_partition_pack(&make_pack(512, 8704, 1 << 40)).unwrap();
        assert_eq!(canon_mxf_front_window(Some(&huge)), CANON_MXF_FAST_FRONT_MAX);
    }

    #[test]
    fn mxf_partition_pack_rejects_malformed_input() {
        // Not a partition pack key at all
        assert!(parse_mxf_partition_pack(&[0u8; 128]).is_none());
        // Footer partition (kind 0x04) must not be mistaken for the header partition
        let mut footer = make_pack(512, 8704, 0);
        footer[13] = 0x04;
        assert!(parse_mxf_partition_pack(&footer).is_none());
        // Value block truncated below the 64-byte fixed field area
        let short = make_pack(512, 8704, 0);
        assert!(parse_mxf_partition_pack(&short[..70]).is_none());
        // Truncated buffer that cannot even hold the key
        assert!(parse_mxf_partition_pack(&short[..8]).is_none());
        // BER announces 8 length bytes that are not present
        let mut bad_ber = short.clone();
        bad_ber.truncate(20);
        bad_ber[16] = 0x88;
        assert!(parse_mxf_partition_pack(&bad_ber).is_none());
    }

    #[test]
    fn mxf_front_window_survives_degenerate_kag() {
        // KAG 0 is invalid and KAG 1 means no alignment; neither may divide by zero.
        for kag in [0u32, 1] {
            let pack = parse_mxf_partition_pack(&make_pack(kag, 8704, 4185088)).unwrap();
            let window = canon_mxf_front_window(Some(&pack));
            assert!(window >= CANON_MXF_FAST_FRONT_BYTES && window <= CANON_MXF_FAST_FRONT_MAX);
        }
    }

    #[test]
    fn mxf_partial_result_carries_model_and_exactly_one_sample() {
        let opts = crate::InputOptions::default();
        // The placeholder sample is what lets `process_map` recover the model and land the
        // creation date; an empty vector would discard both.
        let (samples, ct, cs, tz, _) = mxf_partial_result(
            Some("Canon C500 Mark II".into()), Some("2025-08-05 17:48:25".into()), Some("500".into()), Some("+08:00".into()), None, &opts);
        assert_eq!(samples.len(), 1);
        let map = samples[0].tag_map.as_ref().unwrap();
        let name = map.get(&GroupId::Default).and_then(|m| m.get(&TagId::Name)).unwrap();
        assert_eq!(name.value.to_string(), "C500 Mark II");
        assert_eq!(ct.as_deref(), Some("2025-08-05 17:48:25"));
        assert_eq!(cs.as_deref(), Some("500"));
        assert_eq!(tz.as_deref(), Some("+08:00"));

        // Without a model there is still one sample, so the creation date keeps its landing spot.
        let (samples, ..) = mxf_partial_result(None, Some("2025-08-05 17:48:25".into()), None, None, None, &opts);
        assert_eq!(samples.len(), 1);
        assert!(samples[0].tag_map.is_some());
    }

    #[test]
    fn test_detect_powershot() {
        // PowerShot bodies never write "Canon EOS" anywhere in the file
        let buffer = b"....ftypmp42....Canon PowerShot V1....";
        let c = Canon::detect(&buffer[..], "MVI_0449.MP4", &crate::InputOptions::default()).unwrap();
        assert!(!c.is_crm);
    }

    #[test]
    fn test_detect_eos_unchanged() {
        let buffer = b"....ftypmp42....Canon EOS R5m2....";
        assert!(Canon::detect(&buffer[..], "test.mp4", &crate::InputOptions::default()).is_some());
        let crm = b"....ftypcrx....Canon EOS R5 C....";
        let c = Canon::detect(&crm[..], "test.crm", &crate::InputOptions::default()).unwrap();
        assert!(c.is_crm);
    }

    #[test]
    fn test_detect_neither_returns_none() {
        let buffer = b"....ftypmp42....NIKON Z 8....";
        assert!(Canon::detect(&buffer[..], "test.mp4", &crate::InputOptions::default()).is_none());
    }

    #[test]
    fn slow_motion_tags_require_matching_exif_and_work_without_database() {
        let video = VideoMetadata { fps: 25.0, width: 3840, height: 2160, duration_s: 17.28, rotation: 0 };
        for rates in [None, Some((25.0, 25.0)), Some((24.0, 100.0)), Some((25.0, 100.0))] {
            let mut canon = Canon::default();
            let mut samples = Vec::new();
            canon.process_map(&mut samples, &InputOptions::default(), Some(exif::CanonExifData {
                model: Some("Canon EOS C70".into()), movie_frame_rates: rates, ..Default::default()
            }), Some(&video), None, None, None);
            let map = samples[0].tag_map.as_ref().unwrap();
            let record = map.get(&GroupId::Default).and_then(|group| group.get_t(TagId::RecordFrameRate) as Option<&f64>);
            if rates == Some((25.0, 100.0)) {
                assert_eq!(record, Some(&100.0));
                assert_eq!(map[&GroupId::Default].get_t(TagId::FrameRate) as Option<&f64>, Some(&25.0));
            } else {
                assert!(record.is_none(), "Existing no-database behavior must be preserved");
            }
        }
    }

    #[test]
    fn cndm_imu_count_preserves_zero_readings_and_axes() {
        let gyro = [0x3c, 0, 0x40, 0, 0x42, 0]; // Half floats 1, 2, 3.
        let mut data = vec![0xe2, 0x1e, 0, 3, 2, 3, 0, 0x83, 0, 0, 44];
        for tag in [0x1f, 0x20] {
            data.extend([0xe2, tag, 0, 18]);
            data.extend(gyro);
            data.extend([0; 12]);
        }
        let mut map = GroupedTagMap::new();
        parse_tags(&data, &InputOptions::default(), &mut map).unwrap();
        let gyro: &Vec<Vector3<f32>> = map[&GroupId::Gyroscope].get_t(TagId::Data).unwrap();
        let accel: &Vec<Vector3<f32>> = map[&GroupId::Accelerometer].get_t(TagId::Data).unwrap();
        assert_eq!(gyro.len(), 2);
        assert_eq!(accel.len(), 3);
        assert_eq!([gyro[0].x, gyro[0].y, gyro[0].z], [1.0, 2.0, 3.0]);
        assert_eq!([gyro[1].x, gyro[1].y, gyro[1].z], [0.0; 3]);
        assert_eq!([accel[0].x, accel[0].y, accel[0].z], [-1.0, 2.0, 3.0]);
        assert_eq!([accel[2].x, accel[2].y, accel[2].z], [0.0; 3]);
    }

    #[test]
    fn cndm_imu_without_usable_count_only_trims_trailing_padding() {
        let nonzero = [0x3c, 0, 0, 0, 0, 0];
        for count in [None, Some(0), Some(0xff)] {
            let mut data = Vec::new();
            if let Some(count) = count {
                data.extend([0xe2, 0x1e, 0, 1, count]);
            }
            data.extend([0xe2, 0x1f, 0, 24]);
            data.extend(nonzero);
            data.extend([0; 6]);
            data.extend(nonzero);
            data.extend([0; 6]);
            let mut map = GroupedTagMap::new();
            parse_tags(&data, &InputOptions::default(), &mut map).unwrap();
            let gyro: &Vec<Vector3<f32>> = map[&GroupId::Gyroscope].get_t(TagId::Data).unwrap();
            let expected: &[f32] = if count == Some(0) { &[] } else { &[1.0, 0.0, 1.0] };
            assert_eq!(gyro.iter().map(|reading| reading.x).collect::<Vec<_>>(), expected);
        }
    }

    #[test]
    fn cndm_invalid_date_does_not_replace_valid_clip_timestamp() {
        let timestamp = [0xe2, 0x27, 0, 13, 0, 0, 8, 0, 0x07, 0xe8, 2, 29, 12, 34, 56, 0xff, 0xff];
        let mut map = GroupedTagMap::new();
        parse_tags(&timestamp, &InputOptions::default(), &mut map).unwrap();

        for (index, invalid) in [(10, 13), (11, 30), (12, 24), (15, 4)] {
            let mut bad = timestamp;
            bad[6] = 9;
            bad[index] = invalid;
            let mut invalid_map = GroupedTagMap::new();
            parse_tags(&bad, &InputOptions::default(), &mut invalid_map).unwrap();
            assert!(!invalid_map.contains_key(&GroupId::Default));
            parse_tags(&bad, &InputOptions::default(), &mut map).unwrap();
        }

        let default = &map[&GroupId::Default];
        assert_eq!(default.get_t(TagId::TimestampMs) as Option<&f64>, Some(&1_709_210_096_000.0));
        let timezone: &String = default.get_t(TagId::Custom("CndmTimezone".into())).unwrap();
        assert_eq!(timezone, "+08:00");
    }

    #[test]
    fn image_stabilizer_uses_exif_without_later_cndm_overwrite() {
        for expected in [Some(false), Some(true), None] {
            let mut canon = Canon::default();
            let mut samples: Vec<_> = [0u8, 1, 3].into_iter().map(|raw| {
                let mut map = GroupedTagMap::new();
                parse_tags(&[0xe2, 0x1b, 0, 1, raw], &InputOptions::default(), &mut map).unwrap();
                SampleInfo { tag_map: Some(map), ..Default::default() }
            }).collect();
            canon.process_map(&mut samples, &InputOptions::default(), Some(exif::CanonExifData {
                model: Some("Canon EOS R6 Mark III".into()), image_stabilizer: expected, ..Default::default()
            }), None, None, None, None);
            let mut displayed = None;
            for (index, sample) in samples.iter().enumerate() {
                let group = &sample.tag_map.as_ref().unwrap()[&GroupId::Default];
                let raw = group.get_t(TagId::Custom("OpticalImageStabilizer".into())) as Option<&u8>;
                assert_eq!(raw, Some(&[0, 1, 3][index]));
                if let Some(value) = group.get_t(TagId::ImageStabilizer) as Option<&bool> {
                    assert_eq!(index, 0, "Frame metadata must not replace the EXIF status");
                    displayed = Some(*value);
                }
            }
            assert_eq!(displayed, expected);
        }
    }

    #[test]
    #[ignore = "Set CANON_SLOWMO_SAMPLES_DIR and CANON_SLOWMO_CAMERA_DB for original C70 clips"]
    fn c70_slow_motion_original_clips() {
        let dir = std::path::PathBuf::from(std::env::var("CANON_SLOWMO_SAMPLES_DIR").unwrap());
        let db = std::env::var("CANON_SLOWMO_CAMERA_DB").unwrap();
        for name in ["MVI_2627.MP4", "MVI_2629.MP4", "MVI_2630.MP4"] {
            let path = dir.join(name);
            let original = std::fs::read(&path).unwrap();
            for db_path in [None, Some(db.clone())] {
                let options = InputOptions { camera_db_path: db_path, ..Default::default() };
                for has_recording_rate in [true, false] {
                    let mut bytes = original.clone();
                    if !has_recording_rate {
                        // Clear only the recording numerator in an in-memory control.
                        assert_eq!(&bytes[0xbc6..0xbce], &[192, 0, 0, 0, 6, 0, 0, 0]);
                        bytes[0xbc6 + 76..0xbc6 + 80].fill(0);
                    }
                    let input = Input::from_stream_with_options(&mut Cursor::new(&bytes), bytes.len(), &path,
                        |_| {}, Arc::new(AtomicBool::new(false)), options.clone()).unwrap();
                    assert_eq!(input.camera_type(), "Canon");
                    let map = input.samples.as_ref().unwrap()[0].tag_map.as_ref().unwrap();
                    let record = map.get(&GroupId::Default).and_then(|g| g.get_t(TagId::RecordFrameRate) as Option<&f64>);
                    if has_recording_rate {
                        assert_eq!(record, Some(&100.0), "{name}");
                        assert_eq!(map[&GroupId::Default].get_t(TagId::FrameRate) as Option<&f64>, Some(&25.0));
                    } else {
                        assert!(record.is_none() || record == Some(&25.0), "{name}");
                    }
                    println!("{name}: database={} recorded_rate_present={has_recording_rate} record_fps={record:?}", options.camera_db_path.is_some());
                }
            }
        }
    }

    // ── APS-C-only lens implies crop on a full-frame body ──

    #[test]
    fn ef_s_lens_on_full_frame_implies_crop() {
        // EOS R (sw 35.9) + EF-S18-135mm: the body force-crops, but writes no 0x4049.
        assert!(aps_c_lens_implies_crop("EF-S18-135mm f/3.5-5.6 IS", 35.9));
    }

    #[test]
    fn rf_s_lens_on_full_frame_implies_crop() {
        assert!(aps_c_lens_implies_crop("RF-S18-45mm F4.5-6.3 IS STM", 35.9));
    }

    #[test]
    fn aps_c_lens_on_aps_c_body_does_not_imply_crop() {
        // RF-S on an R7/R10 is the native configuration. canon.json defines a separate
        // 1.8x movie-crop rule for those bodies, so letting lens identity fire it here
        // would push the focal length further from truth, not closer.
        assert!(!aps_c_lens_implies_crop("RF-S18-150mm F3.5-6.3 IS STM", 22.3));
    }

    #[test]
    fn super35_body_stays_below_the_full_frame_threshold() {
        assert!(!aps_c_lens_implies_crop("EF-S18-135mm f/3.5-5.6 IS", 24.6));
    }

    #[test]
    fn full_frame_lens_does_not_imply_crop() {
        // "RF"/"EF" prefixes must not be confused with "RF-S"/"EF-S".
        assert!(!aps_c_lens_implies_crop("RF24-105mm F4 L IS USM", 35.9));
        assert!(!aps_c_lens_implies_crop("EF70-200mm f/2.8L IS III USM", 35.9));
    }

    #[test]
    fn missing_lens_model_is_not_a_crop_signal() {
        assert!(!aps_c_lens_implies_crop("", 35.9));
    }

    #[test]
    fn crm_ctmd_focal_rational_and_invalid_values() {
        let record = |num: u16, den: u16| [vec![0, 1, 255, 255], num.to_le_bytes().to_vec(), den.to_le_bytes().to_vec()].concat();
        assert_eq!(crm_ctmd_focal_length(&record(24, 1)), Some(24.0));
        assert_eq!(crm_ctmd_focal_length(&record(245, 10)), Some(24.5));
        assert_eq!(crm_ctmd_focal_length(&record(24, 0)), None);
        assert_eq!(crm_ctmd_focal_length(&record(u16::MAX, u16::MAX)), None);
        assert_eq!(crm_ctmd_focal_length(&[0; 7]), None);
    }

    #[test]
    fn aspect_info_maps_only_explicit_sensor_crop_modes() {
        assert_eq!(canon_aspect_crop_factor(Some(12)), Some(1.3));
        assert_eq!(canon_aspect_crop_factor(Some(13)), Some(1.6));
        assert_eq!(canon_aspect_crop_factor(Some(7)), None);
        assert_eq!(canon_aspect_crop_factor(None), None);
        assert_eq!(canon_aspect_view_angle(Some(12)), Some("APS-H"));
        assert_eq!(canon_aspect_view_angle(Some(13)), Some("APS-C"));
    }

    #[test]
    fn cndm_geometry_drives_c50_crop_and_projection() {
        let (crop, upfl) = cndm_crop_projection(
            35.9,
            3840,
            (24.36552, 13.70496),
        )
        .expect("valid CNDM geometry");

        assert!((crop - 1.4734).abs() < 0.0001);
        assert!((upfl - 157.5998).abs() < 0.0001);
        assert!((56.0 * upfl - 8825.59).abs() < 0.1);
    }
}

#[cfg(test)]
mod lens_fallback_tests;
