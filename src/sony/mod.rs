// SPDX-License-Identifier: MIT OR Apache-2.0
// Copyright © 2021-2023 Adrian <adrian.eddy at gmail>

pub mod rtmd_tags;
#[cfg(test)]
mod upstream_port_tests;
pub mod mxf;
pub mod lens_profile;
mod readout;

#[cfg(feature="sony-xml")]
pub mod xml_metadata;

use std::io::*;
use std::sync::{ Arc, atomic::AtomicBool };

use byteorder::{ ReadBytesExt, BigEndian };
use rtmd_tags::*;
use crate::tags_impl::*;
use crate::*;
use memchr::memmem;

#[derive(Default)]
pub struct Sony {
    pub model: Option<String>,
    pub lens: Option<String>,
    frame_readout_time: Option<f64>,
    mvhd_creation_time: Option<String>,
}

#[cfg(test)]
mod bugfix_tests;
#[cfg(test)]
mod missing_focal_tests;
impl Sony {
    pub fn camera_type(&self) -> String {
        "Sony".to_owned()
    }
    pub fn has_accurate_timestamps(&self) -> bool {
        true
    }
    pub fn possible_extensions() -> Vec<&'static str> {
        vec!["mp4", "mov", "mxf"]
    }
    pub fn frame_readout_time(&self) -> Option<f64> {
        self.frame_readout_time
    }
    pub fn normalize_imu_orientation(v: String) -> String {
        fn invert_case(x: char) -> char {
            if x.is_ascii_lowercase() { x.to_ascii_uppercase() } else { x.to_ascii_lowercase() }
        }
        assert_eq!(v.len(), 3);
        let mut v = v.chars().collect::<Vec<char>>();

        // Normalize to common orientation - swap X/Y and invert Z
        v.swap(0, 1);
        v[2] = invert_case(v[2]);

        v.iter().collect()
    }

    pub fn detect<P: AsRef<std::path::Path>>(buffer: &[u8], _filepath: P, _options: &crate::InputOptions) -> Option<Self> {
        if let Some(p1) = memmem::find(buffer, b"manufacturer=\"Sony\"") {
            return Some(Self {
                model: util::find_between(&buffer[p1..(p1+1024).min(buffer.len())], b"modelName=\"", b'"'),
                lens: util::find_between(&buffer[p1..(p1+1024).min(buffer.len())], b"Lens modelName=\"", b'"'),
                frame_readout_time: None,
                mvhd_creation_time: util::extract_mvhd_creation_time(buffer),
            });
        }
        if buffer.len() > 4
          && buffer[..4] == [0x06, 0x0E, 0x2B, 0x34] // MXF header
          && memmem::find(buffer, &hex_literal::hex!("060e2b34 01020101 0d010301 17010201")).is_some() // Ancillary, SMPTE ST 436
          && memmem::find(buffer, b"MPC-3628").is_some() { // VENICE 2 model number
            return Some(Self {
                model: Some("VENICE 2".to_string()),
                lens: None,
                frame_readout_time: None,
                mvhd_creation_time: None, // TODO: MXF creation time from Material Package
            });
        }
        None
    }

    pub fn parse<T: Read + Seek, F: Fn(f64)>(&mut self, stream: &mut T, size: usize, progress_cb: F, cancel_flag: Arc<AtomicBool>, options: crate::InputOptions) -> Result<Vec<SampleInfo>> {
        let mut header = [0u8; 4];
        stream.read_exact(&mut header)?;
        stream.seek(SeekFrom::Start(0))?;

        let mut mxf_creation_time: Option<String> = None;
        let mut mxf_creation_subsec: Option<String> = None;
        let mut samples = if header == [0x06, 0x0E, 0x2B, 0x34] { // MXF header
            let (s, ct, cs) = mxf::parse(stream, size, progress_cb, cancel_flag, None, &options, Self::parse_metadata)?;
            mxf_creation_time = ct;
            mxf_creation_subsec = cs;
            s
        } else {
            let mut samples = Vec::new();
            let cancel_flag2 = cancel_flag.clone();
            util::get_metadata_track_samples(stream, size, true, |mut info: SampleInfo, data: &[u8], file_position: u64, _video_md: Option<&VideoMetadata>| {
                if size > 0 {
                    progress_cb(file_position as f64 / size as f64);
                }
                if let Some(payload_offset) = Self::metadata_payload_offset(data) {
                    let mut map = GroupedTagMap::new();
                    if Self::parse_metadata(&data[payload_offset..], &options, &mut map).is_ok() {
                        info.tag_map = Some(map);
                        samples.push(info);
                        if options.probe_only {
                            cancel_flag2.store(true, std::sync::atomic::Ordering::Relaxed);
                        }
                    }
                }
            }, cancel_flag)?;
            if let Some(profile) = lens_profile::read(stream, size) {
                if let Some(map) = samples.first_mut().and_then(|x| x.tag_map.as_mut()) {
                    util::insert_tag(map, tag!(parsed GroupId::LensBreathing, TagId::Data, "Lens breathing profile", Json, |v| v.to_string(), profile, Vec::new()), &options);
                }
            }
            samples
        };

        // Get video track metadata (resolution, fps)
        stream.seek(SeekFrom::Start(0))?;
        let video_md = util::get_video_metadata(stream, size).ok();

        self.process_map(&mut samples, &options, video_md.as_ref(), mxf_creation_time.as_deref(), mxf_creation_subsec.as_deref());

        Ok(samples)
    }

    fn process_map(&mut self, samples: &mut Vec<SampleInfo>, options: &crate::InputOptions, video_md: Option<&VideoMetadata>, mxf_creation_time: Option<&str>, mxf_creation_subsec: Option<&str>) {
        let mut cooke_error_logged = false;
        for sample in samples.iter_mut() {
            if let Some(ref mut map) = sample.tag_map {
                if map.contains_key(&GroupId::Accelerometer) {
                    util::insert_tag(map, tag!(parsed GroupId::Accelerometer, TagId::Unit, "Accelerometer unit", String, |v| v.to_string(), "g".into(), Vec::new()), options);
                }

                if let Some(imager) = map.get_mut(&GroupId::Imager) {
                    if let Some(v) = imager.get_t(TagId::FrameReadoutTime) as Option<&f64> {
                        self.frame_readout_time = Some(*v);
                    }

                    let mut crop_scale = 1.0;
                    if let Some(v) = imager.get(&TagId::Unknown(0xe408)) { if let TagValue::i32(x) = &v.value { crop_scale = *x.get() as f32; } }
                    if crop_scale != 1.0 && crop_scale > 0.0 {
                        if let Some(v) = imager.get_mut(&TagId::CaptureAreaOrigin) {
                            if let TagValue::f32x2(x) = &mut v.value {
                                let _ = x.get(); // make sure it's parsed
                                let vv = x.get_mut();
                                vv.0 /= crop_scale;
                                vv.1 /= crop_scale;
                            }
                        }
                        if let Some(v) = imager.get_mut(&TagId::CaptureAreaSize) {
                            if let TagValue::f32x2(x) = &mut v.value {
                                let _ = x.get(); // make sure it's parsed
                                let vv = x.get_mut();
                                vv.0 /= crop_scale;
                                vv.1 /= crop_scale;
                            }
                        }
                    }
                }
                if let Some(cooke) = map.get_mut(&GroupId::Cooke) {
                    // The Cooke /i lens responses are decoded when they're read. Until the clip's first problem, they're checked
                    // here as well, without building the records, so that it's logged once per clip rather than in every frame
                    // that is read
                    if let Some(v) = cooke.get_mut(&TagId::Data) && let TagValue::Unknown(x) = &mut v.value {
                        let data = std::mem::take(&mut x.raw_data);
                        if !cooke_error_logged { Self::log_cooke_errors(&crate::cooke::bin::errors(&data), &mut cooke_error_logged); }
                        v.value = TagValue::Json(ValueType::new(|d| Ok(Self::cooke_records(d.get_ref(), &mut true)), |v| format!("{:?}", v), data));
                    }
                    let mut cooke_data: Vec<u8> = Vec::new();
                    if let Some(v) = cooke.get(&TagId::Unknown(0xe208)) { if let TagValue::Unknown(x) = &v.value { cooke_data.extend(&x.raw_data); } }
                    if let Some(v) = cooke.get(&TagId::Unknown(0xe209)) { if let TagValue::Unknown(x) = &v.value { cooke_data.extend(&x.raw_data); } }
                    if !cooke_data.is_empty() {
                        cooke.remove(&TagId::Unknown(0xe208));
                        cooke.remove(&TagId::Unknown(0xe209));
                        if !cooke_error_logged { Self::log_cooke_errors(&crate::cooke::bin::errors(&cooke_data), &mut cooke_error_logged); }
                        cooke.insert(TagId::Data2, tag!(GroupId::Cooke, TagId::Data2, "BinaryMetadata2", Json, "{:?}", |d| Ok(Self::cooke_records(d.get_ref(), &mut true)), cooke_data));
                    }
                }
            }
        }
        if let Some(lens_name) = self.lens.as_ref() {
            if let Some(first_sample) = samples.first_mut() {
                if let Some(ref mut map) = first_sample.tag_map {
                    util::insert_tag(map, tag!(parsed GroupId::Lens, TagId::DisplayName, "Lens name", String, |v| v.to_string(), lens_name.clone(), Vec::new()), options);
                }
            }
        }

        // Extract creation date: CaptureTimestamp → MXF Preface → mvhd fallback
        {
            let capture_ts = samples.first()
                .and_then(|s| s.tag_map.as_ref())
                .and_then(|map| {
                    map.get(&GroupId::Default)
                        .and_then(|m| m.get_t(TagId::CaptureTimestamp) as Option<&u64>)
                        .copied()
                });

            let (date_str, subsec) = if let Some(ts) = capture_ts {
                (chrono::TimeZone::timestamp_opt(&chrono::Utc, ts as i64, 0)
                    .single()
                    .map(|dt| dt.format("%Y:%m:%d %H:%M:%S").to_string()),
                 Some("500".to_string()))
            } else if let Some(mxf_time) = mxf_creation_time {
                (Some(mxf_time.to_string()),
                 mxf_creation_subsec.map(|s| s.to_string()).or_else(|| Some("500".to_string())))
            } else {
                (self.mvhd_creation_time.clone(), Some("500".to_string()))
            };

            if let Some(date) = date_str {
                if let Some(first_sample) = samples.first_mut() {
                    let map = first_sample.tag_map.get_or_insert_with(GroupedTagMap::new);
                    // No timezone: TZ byte format in RTMD 0xE304 is unresolved
                    util::write_creation_date_tags(map, &date, None, subsec.as_deref(), options);
                }
            }
        }

        // Determine focal length status from first sample
        // Case 0: FocalLength > 0 → enrich missing pixel focal metadata
        // Case 1: FocalLength tag exists but = 0 → compute unit_px_fl from RTMD sensor geometry
        // Case 2: No FocalLength tag → native geometry with database metadata fallback
        let focal_length_status = samples.first()
            .and_then(|s| s.tag_map.as_ref())
            .and_then(|map| {
                map.get(&GroupId::Lens)
                    .and_then(|m| m.get_t(TagId::FocalLength) as Option<&f32>)
                    .map(|v| *v)
            });

        match focal_length_status {
            Some(fl) if fl > 0.0 => {
                self.process_case0_positive_focal(samples, options, video_md);
            }
            Some(_) => {
                // Case 1: FocalLength = 0, compute unit_px_fl from RTMD sensor geometry
                self.process_case1_rtmd_no_focal(samples, options, video_md);
            }
            None => {
                let native_geometry = self.video_unit_pixel_focal_length(samples, video_md)
                    .or_else(|| self.rtmd_unit_pixel_focal_length(samples, video_md));
                // Keep database model/readout enrichment, but prefer the recorded geometry.
                self.process_case2_json_fallback(samples, options, video_md);
                if let Some(upfl) = native_geometry {
                    self.emit_lens_geometry(samples, options, upfl, "video_geometry", video_md);
                    self.detect_slowmo(samples, options, video_md);
                }
            }
        }
        self.process_fx3_readout_fallback(samples, options, video_md);
    }

    /// Case 0: RTMD has a positive physical focal length.
    /// Derive missing pixel focal metadata from effective video geometry first.
    fn process_case0_positive_focal(&mut self, samples: &mut Vec<SampleInfo>, options: &crate::InputOptions, video_md: Option<&VideoMetadata>) {
        let video_geometry = self.video_unit_pixel_focal_length(samples, video_md);
        if let Some(upfl) = video_geometry {
            self.emit_lens_geometry(samples, options, upfl, "video_geometry", video_md);
            return;
        }

        // Reuse the existing Sony database path only when the video has no valid geometry.
        self.process_case2_json_fallback(samples, options, video_md);
        let database_scale = samples.first()
            .and_then(|s| s.tag_map.as_ref())
            .and_then(|map| map.get(&GroupId::Lens))
            .and_then(|lens| lens.get_t(TagId::Custom("unit_pixel_focal_length".into())) as Option<&f64>)
            .copied();
        if let Some(upfl) = database_scale {
            self.emit_lens_geometry(samples, options, upfl, "camera_db", video_md);
        }
    }

    fn video_unit_pixel_focal_length(&self, samples: &[SampleInfo], video_md: Option<&VideoMetadata>) -> Option<f64> {
        let (sensor_width, sensor_height): (Option<f32>, Option<f32>) = samples.first()
            .and_then(|s| s.tag_map.as_ref())
            .and_then(|map| map.get(&GroupId::Default))
            .map(|default| (
                default.get_t(TagId::SensorWidth).copied(),
                default.get_t(TagId::SensorHeight).copied(),
            ))
            .unwrap_or((None, None));
        resolve_video_unit_pixel_focal_length(
            video_md.map(|v| v.width).unwrap_or(0),
            video_md.map(|v| v.height).unwrap_or(0),
            sensor_width.map(|v| v as f64),
            sensor_height.map(|v| v as f64),
            None,
        )
    }

    fn emit_lens_geometry(&self, samples: &mut [SampleInfo], options: &crate::InputOptions, unit_pixel_focal_length: f64, source: &str, video_md: Option<&VideoMetadata>) {
        for sample in samples.iter_mut() {
            if let Some(ref mut map) = sample.tag_map {
                util::insert_tag(map, tag!(parsed GroupId::Lens, TagId::Custom("unit_pixel_focal_length".into()), "Pixel focal length per mm", f64, |v| format!("{:.4}", v), unit_pixel_focal_length, Vec::new()), options);
            }
        }
        emit_pixel_focal_lengths(samples, unit_pixel_focal_length, options);

        let (sensor_width, sensor_height): (Option<f32>, Option<f32>) = samples.first()
            .and_then(|s| s.tag_map.as_ref())
            .and_then(|map| map.get(&GroupId::Default))
            .map(|default| (
                default.get_t(TagId::SensorWidth).copied(),
                default.get_t(TagId::SensorHeight).copied(),
            ))
            .unwrap_or((None, None));
        log::info!(target: "lens",
            "Sony lens enrichment: model={} source={} res={}x{} sensor={:?}x{:?} upfl={:.6}",
            self.model.as_deref().unwrap_or("?"),
            source,
            video_md.map(|v| v.width).unwrap_or(0),
            video_md.map(|v| v.height).unwrap_or(0),
            sensor_width,
            sensor_height,
            unit_pixel_focal_length,
        );
    }

    fn rtmd_unit_pixel_focal_length(&self, samples: &[SampleInfo], video_md: Option<&VideoMetadata>) -> Option<f64> {
        let resolution_w = video_md.map(|v| v.width as u32).unwrap_or(0);
        if resolution_w == 0 { return None; }

        // Extract PixelPitch and CaptureAreaSize from first sample
        samples.first()
            .and_then(|s| s.tag_map.as_ref())
            .and_then(|map| {
                let imager = map.get(&GroupId::Imager)?;
                let pixel_pitch = imager.get_t(TagId::PixelPitch) as Option<&(u32, u32)>;
                let capture_area = imager.get_t(TagId::CaptureAreaSize) as Option<&(f32, f32)>;
                match (pixel_pitch, capture_area) {
                    (Some(pp), Some(ca)) if pp.0 > 0 && ca.0 > 0.0 => {
                        // sensor_w_mm = pixel_pitch_nm * capture_area_pixels / 1e6
                        let sensor_w_mm = pp.0 as f64 * ca.0 as f64 / 1_000_000.0;
                        if sensor_w_mm > 0.0 {
                            Some(resolution_w as f64 / sensor_w_mm)
                        } else {
                            None
                        }
                    }
                    _ => None,
                }
            })
    }

    /// Case 1: RTMD exists but FocalLength = 0.
    /// Compute unit_pixel_focal_length from RTMD sensor geometry so user can set FL manually.
    fn process_case1_rtmd_no_focal(&mut self, samples: &mut Vec<SampleInfo>, options: &crate::InputOptions, video_md: Option<&VideoMetadata>) {
        if video_md.map(|v| v.width as u32).unwrap_or(0) == 0 { return; }
        let unit_px_fl = self.rtmd_unit_pixel_focal_length(samples, video_md);
        if let Some(upfl) = unit_px_fl {
            for sample in samples.iter_mut() {
                if let Some(ref mut map) = sample.tag_map {
                    util::insert_tag(map, tag!(parsed GroupId::Lens, TagId::Custom("unit_pixel_focal_length".into()), "Pixel focal length per mm", f64, |v| format!("{:.4}", v), upfl, Vec::new()), options);
                }
            }
        }

        // Slow-motion detection
        self.detect_slowmo(samples, options, video_md);
    }

    /// Always output RecordFrameRate from RTMD Capture Frame Rate (0x8106).
    fn detect_slowmo(&self, samples: &mut Vec<SampleInfo>, options: &crate::InputOptions, video_md: Option<&VideoMetadata>) {
        let playback_fps = video_md.map(|v| v.fps).unwrap_or(0.0);
        if playback_fps <= 0.0 { return; }

        // Get RTMD Capture Frame Rate from first sample (this is the recording fps)
        let record_fps = samples.first()
            .and_then(|s| s.tag_map.as_ref())
            .and_then(|map| map.get(&GroupId::Default))
            .and_then(|m| m.get_t(TagId::FrameRate) as Option<&f64>)
            .copied()
            .unwrap_or(playback_fps);

        if let Some(ref mut map) = samples.first_mut().and_then(|s| s.tag_map.as_mut()) {
            util::insert_tag(map, tag!(parsed GroupId::Default, TagId::RecordFrameRate, "Record frame rate", f64, |v| format!("{:.3} fps", v), record_fps, Vec::new()), options);
        }
    }

    /// The records of the Cooke /i lens responses in `data`, as far as they can be decoded, or null (as a tag that can't be
    /// parsed) when none can. Their problems are logged ([`Self::log_cooke_errors`])
    fn cooke_records(data: &[u8], error_logged: &mut bool) -> serde_json::Value {
        let responses = crate::cooke::bin::parse(data);
        Self::log_cooke_errors(&responses.errors, error_logged);
        if responses.records.is_empty() && !responses.errors.is_empty() {
            return serde_json::Value::Null;
        }
        serde_json::Value::Array(responses.records)
    }

    /// Logs the problems of a clip's Cooke /i lens responses: the first one as a warning, the others (usually the same, in the
    /// next frames, when they're read) at debug level
    fn log_cooke_errors(errors: &[Error], error_logged: &mut bool) {
        for e in errors {
            if !*error_logged {
                log::warn!("Sony: {e}");
                *error_logged = true;
            } else {
                log::debug!("Sony: {e}");
            }
        }
    }

    /// Case 2: No RTMD FocalLength tag. Full JSON database fallback.
    fn process_case2_json_fallback(&mut self, samples: &mut Vec<SampleInfo>, options: &crate::InputOptions, video_md: Option<&VideoMetadata>) {
        let db_path = match &options.camera_db_path {
            Some(p) => p,
            None => return,
        };
        let db = match crate::camera_db::CameraDatabase::load(db_path) {
            Ok(d) => d,
            Err(_) => return,
        };
        let model_name = match &self.model {
            Some(m) => m.strip_prefix("Sony ").unwrap_or(m).to_string(),
            None => return,
        };

        if samples.is_empty() {
            samples.push(SampleInfo::default());
        }
        samples[0].tag_map.get_or_insert_with(GroupedTagMap::new);

        let resolution_w = video_md.map(|v| v.width as u32).unwrap_or(0);
        let resolution_h = video_md.map(|v| v.height as u32).unwrap_or(0);
        let fps = video_md.map(|v| v.fps).unwrap_or(0.0);

        // Write video resolution to first sample's tag_map
        if let Some(vmd) = video_md {
            if let Some(ref mut map) = samples.first_mut().and_then(|s| s.tag_map.as_mut()) {
                util::insert_tag(map, tag!(parsed GroupId::Default, TagId::Custom("video_width".into()), "Video output width", u32, |v| format!("{} px", v), vmd.width as u32, Vec::new()), options);
                util::insert_tag(map, tag!(parsed GroupId::Default, TagId::Custom("video_height".into()), "Video output height", u32, |v| format!("{} px", v), vmd.height as u32, Vec::new()), options);
            }
        }

        // Extract sony_crop (ElectricalExtenderMagnification, tag 0x810C) from first sample
        let sony_crop = samples.first()
            .and_then(|s| s.tag_map.as_ref())
            .and_then(|map| {
                map.get(&GroupId::Default)
                    .and_then(|m| m.get(&TagId::Custom("ElectricalExtenderMagnification".into())))
                    .and_then(|tag| if let TagValue::u16(v) = &tag.value { Some(*v.get() as f64 / 100.0) } else { None })
            })
            .unwrap_or(1.0);

        // First pass on frame 0
        let db_result: Option<(f32, f64, Option<f64>)> = {
            if let Some(ref mut map) = samples.first_mut().and_then(|s| s.tag_map.as_mut()) {
                if let Some((matched_name, model_data)) = db.process_model("SONY", &model_name, map, options) {
                    self.model = Some(matched_name.to_string());
                    let sensor_w = model_data.sw;

                    // Infer view_angle for crop rules: the body's sensor size is the
                    // only input.
                    //
                    // Do NOT reintroduce the `sony_crop in (1.4, 1.65) => APSC`
                    // heuristic that used to sit here. `sony_crop` comes from RTMD tag
                    // 0x810C (ElectricalExtenderMagnification), which carries Clear
                    // Image Zoom / digital zoom - not the APS-C/Super35 shooting mode.
                    // Measured on an A7R3 pair (one full-frame clip, one APS-C clip)
                    // 0x810C reads 100 in both, so the heuristic never fired for a real
                    // APS-C capture; it only misfired when the user enabled 1.4-1.65x
                    // Clear Image Zoom, and then `db_crop * sony_crop` double-counted
                    // the crop (1.523 * 1.5 = 2.2845). The original NiYien_Tool keeps
                    // the equivalent branch commented out and keys it on the
                    // 35mm-equivalent factor rather than a zoom ratio.
                    //
                    // Consequence: full-frame bodies in APS-C mode are currently not
                    // detected at all, so the `va=APSC` crop rules stay unreachable for
                    // them. That gap predates this code and is tracked separately.
                    let view_angle: Option<&str> = if sensor_w < 30.0 {
                        Some("APSC") // APS-C body
                    } else {
                        Some("FULL")
                    };

                    let tags = std::collections::HashMap::new();
                    let db_crop = db.process_crop("SONY", matched_name, resolution_w, resolution_h, fps, view_angle, &tags, map, options);
                    let effective_crop = db_crop * sony_crop;

                    // Write effective crop_factor (overwrite if db_crop was already written by process_crop)
                    if sony_crop != 1.0 {
                        util::insert_tag(map, tag!(parsed GroupId::Default, TagId::Custom("crop_factor".into()), "Crop factor", f64, |v| format!("{:.4}", v), effective_crop, Vec::new()), options);
                    }

                    // Readout fallback
                    if self.frame_readout_time.is_none() && matched_name != "ILCE-FX3" {
                        if let Some(rt) = db.process_readout("SONY", matched_name, resolution_w, resolution_h, fps, 0.0, sensor_w, &tags, map, options) {
                            self.frame_readout_time = Some(rt);
                        }
                    }

                    // unit_pixel_focal_length
                    let unit_px_fl = if resolution_w > 0 && sensor_w > 0.0 {
                        Some(resolution_w as f64 * effective_crop / sensor_w as f64)
                    } else {
                        None
                    };

                    if let Some(upfl) = unit_px_fl {
                        util::insert_tag(map, tag!(parsed GroupId::Lens, TagId::Custom("unit_pixel_focal_length".into()), "Pixel focal length per mm", f64, |v| format!("{:.4}", v), upfl, Vec::new()), options);
                    }

                    // Break the crop chain out into its components. Consumers only ever
                    // see the fused `unit_pixel_focal_length`, which makes "did Clear
                    // Image Zoom get picked up?" impossible to answer from a log alone -
                    // a missing tag, a tag reading 100, and a tag that was read but not
                    // applied all collapse to the same number. Only emitted when the
                    // model matched, since there are no crop components otherwise.
                    log::info!(target: "lens",
                        "Sony crop: model={} sw={:.1} view_angle={} res={}x{} fps={:.3} db_crop={:.4} sony_crop={:.4} effective_crop={:.4} upfl={}",
                        matched_name, sensor_w, view_angle.unwrap_or("-"),
                        resolution_w, resolution_h, fps,
                        db_crop, sony_crop, effective_crop,
                        unit_px_fl.map(|v| format!("{v:.4}")).unwrap_or_else(|| "None".into())
                    );

                    Some((sensor_w, effective_crop, unit_px_fl))
                } else {
                    None
                }
            } else {
                None
            }
        };

        // Second pass: write to remaining samples
        if let Some((_sensor_w, effective_crop, unit_px_fl)) = db_result {
            for sample in samples.iter_mut().skip(1) {
                if let Some(ref mut smap) = sample.tag_map {
                    if !smap.get(&GroupId::Default).map_or(false, |m| m.contains_key(&TagId::Custom("crop_factor".into()))) {
                        util::insert_tag(smap, tag!(parsed GroupId::Default, TagId::Custom("crop_factor".into()), "Crop factor", f64, |v| format!("{:.4}", v), effective_crop, Vec::new()), options);
                    }
                    if let Some(upfl) = unit_px_fl {
                        if !smap.get(&GroupId::Lens).map_or(false, |m| m.contains_key(&TagId::Custom("unit_pixel_focal_length".into()))) {
                            util::insert_tag(smap, tag!(parsed GroupId::Lens, TagId::Custom("unit_pixel_focal_length".into()), "Pixel focal length per mm", f64, |v| format!("{:.4}", v), upfl, Vec::new()), options);
                        }
                    }
                }
            }
        }

        // Slow-motion detection
        self.detect_slowmo(samples, options, video_md);
    }

    fn metadata_payload_offset(data: &[u8]) -> Option<usize> {
        let offset = match data.get(..2)? {
            [0x00, 0x08] => 0x08,
            [0x00, 0x1C] => 0x1C,
            _ => return None,
        };
        (data.len() > offset).then_some(offset)
    }

    pub fn parse_metadata(data: &[u8], options: &crate::InputOptions, map: &mut GroupedTagMap) -> Result<()> {
        let mut slice = Cursor::new(data);
        let datalen = data.len() as usize;

        while slice.position() < datalen as u64 {
            let tag = slice.read_u16::<BigEndian>()?;
            if tag == 0x060e {
                /*let uuid = &data[slice.position() as usize - 2..slice.position() as usize + 14];
                log::debug!("--- {} ---", match &uuid[..16] {
                    &hex_literal::hex!("060E2B34 02530101 0C020101 01010000") => "LensUnitMetadata",
                    &hex_literal::hex!("060E2B34 02530101 0C020101 02010000") => "CameraUnitMetadata",
                    &hex_literal::hex!("060E2B34 02530101 0C020101 7F010000") => "UserDefinedAcquisitionMetadata",
                    _ => "Unknown"
                });*/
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
                Self::parse_metadata(tag_data, options, map)?;
                continue;
            }
            let mut tag_info = get_tag(tag, tag_data);
            tag_info.native_id = Some(tag as u32);

            util::insert_tag(map, tag_info, options);
        }
        Ok(())
    }
}

fn valid_positive(value: Option<f64>) -> Option<f64> {
    value.filter(|v| v.is_finite() && *v > 0.0)
}

fn resolve_video_unit_pixel_focal_length(
    video_width: usize,
    video_height: usize,
    sensor_width: Option<f64>,
    sensor_height: Option<f64>,
    database_fallback: Option<f64>,
) -> Option<f64> {
    let horizontal = valid_positive(sensor_width)
        .and_then(|sensor| valid_positive(Some(video_width as f64 / sensor)));
    horizontal
        .or_else(|| valid_positive(sensor_height).and_then(|sensor| valid_positive(Some(video_height as f64 / sensor))))
        .or_else(|| valid_positive(database_fallback))
}

fn emit_pixel_focal_lengths(samples: &mut [SampleInfo], unit_pixel_focal_length: f64, options: &crate::InputOptions) {
    for sample in samples.iter_mut() {
        let Some(map) = sample.tag_map.as_mut() else { continue; };
        let (focal_length, has_pixel_focal_length) = {
            let lens = map.get(&GroupId::Lens);
            let focal_length = lens
                .and_then(|m| m.get_t(TagId::FocalLength) as Option<&f32>)
                .map(|v| *v as f64)
                .filter(|v| v.is_finite() && *v > 0.0)
                .or(options.user_focal_length.filter(|v| v.is_finite() && *v > 0.0));
            let has_pixel_focal_length = lens
                .and_then(|m| m.get_t(TagId::PixelFocalLength) as Option<&f32>)
                .map(|v| (*v as f64).is_finite() && *v > 0.0)
                .unwrap_or(false);
            (focal_length, has_pixel_focal_length)
        };
        if !has_pixel_focal_length {
            if let Some(focal_length) = focal_length {
                let pixel_focal_length = focal_length * unit_pixel_focal_length;
                if pixel_focal_length.is_finite() && pixel_focal_length > 0.0 {
                    util::insert_tag(map, tag!(parsed GroupId::Lens, TagId::PixelFocalLength, "Pixel focal length", f32, |v| format!("{:.2}", v), pixel_focal_length as f32, Vec::new()), options);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{emit_pixel_focal_lengths, resolve_video_unit_pixel_focal_length};
    use crate::{tag, tags_impl::*, util::VideoMetadata, InputOptions, SampleInfo};

    #[test]
    fn accepts_legacy_and_current_rtmd_headers() {
        let legacy = [0x00, 0x08, 0, 0, 0, 0, 0, 0, 0x06];
        let current = {
            let mut data = [0u8; 29];
            data[1] = 0x1C;
            data[28] = 0x06;
            data
        };

        assert_eq!(super::Sony::metadata_payload_offset(&legacy), Some(0x08));
        assert_eq!(super::Sony::metadata_payload_offset(&current), Some(0x1C));
        assert_eq!(super::Sony::metadata_payload_offset(&[0x00, 0x10, 0]), None);
    }

    #[test]
    fn camera_db_fallback_creates_tag_map_without_rtmd() {
        let mut sony = super::Sony::default();
        sony.model = Some("ILCE-6100".to_owned());
        let mut samples = Vec::new();
        let mut options = InputOptions::default();
        options.camera_db_path = Some(format!("{}/camera_db", env!("CARGO_MANIFEST_DIR")));

        sony.process_case2_json_fallback(
            &mut samples,
            &options,
            Some(&VideoMetadata { width: 3840, height: 2160, fps: 25.0, ..VideoMetadata::default() }),
        );

        let map = samples[0].tag_map.as_ref().unwrap();
        let sensor_width: Option<f32> = map.get(&GroupId::Default).unwrap().get_t(TagId::SensorWidth).copied();
        let unit_pixel_focal_length: Option<f64> = map.get(&GroupId::Lens).unwrap().get_t(TagId::Custom("unit_pixel_focal_length".into())).copied();
        assert_eq!(sensor_width, Some(23.5));
        assert_eq!(unit_pixel_focal_length, Some(3840.0 / 23.5));
    }

    #[test]
    fn derives_unit_pixel_focal_length_from_video_sensor_geometry() {
        let scale = resolve_video_unit_pixel_focal_length(
            3840,
            2160,
            Some(32.26),
            Some(18.14),
            None,
        );

        assert!((scale.unwrap() - (3840.0 / 32.26)).abs() < 1e-6);
    }

    #[test]
    fn prefers_vertical_geometry_when_horizontal_is_invalid() {
        let scale = resolve_video_unit_pixel_focal_length(3840, 2160, Some(0.0), Some(18.14), None);
        assert!((scale.unwrap() - (2160.0 / 18.14)).abs() < 1e-6);
    }

    #[test]
    fn uses_database_scale_only_when_video_geometry_is_invalid() {
        let scale = resolve_video_unit_pixel_focal_length(3840, 2160, Some(f64::NAN), Some(-1.0), Some(123.0));
        assert_eq!(scale, Some(123.0));
    }

    #[test]
    fn emits_per_frame_pixel_focal_lengths_and_preserves_existing_values() {
        let mut first = GroupedTagMap::new();
        let mut second = GroupedTagMap::new();
        crate::util::insert_tag(&mut first, tag!(parsed GroupId::Lens, TagId::FocalLength, "Focal length", f32, |v| format!("{v}"), 30.0, Vec::new()), &InputOptions::default());
        crate::util::insert_tag(&mut second, tag!(parsed GroupId::Lens, TagId::FocalLength, "Focal length", f32, |v| format!("{v}"), 40.0, Vec::new()), &InputOptions::default());
        crate::util::insert_tag(&mut second, tag!(parsed GroupId::Lens, TagId::PixelFocalLength, "Pixel focal length", f32, |v| format!("{v}"), 999.0, Vec::new()), &InputOptions::default());
        let mut samples = vec![
            SampleInfo { tag_map: Some(first), ..SampleInfo::default() },
            SampleInfo { tag_map: Some(second), ..SampleInfo::default() },
        ];
        emit_pixel_focal_lengths(&mut samples, 100.0, &InputOptions::default());
        let first_pfl: Option<f32> = samples[0].tag_map.as_ref().unwrap().get(&GroupId::Lens).unwrap().get_t(TagId::PixelFocalLength).copied();
        let second_pfl: Option<f32> = samples[1].tag_map.as_ref().unwrap().get(&GroupId::Lens).unwrap().get_t(TagId::PixelFocalLength).copied();
        assert_eq!(first_pfl, Some(3000.0f32));
        assert_eq!(second_pfl, Some(999.0f32));
    }

    #[test]
    fn positive_focal_enrichment_uses_video_geometry_before_database() {
        let mut default = TagMap::new();
        let mut lens = TagMap::new();
        default.insert(
            TagId::SensorWidth,
            tag!(parsed GroupId::Default, TagId::SensorWidth, "Sensor width", f32, |v| format!("{v}"), 32.26, Vec::new()),
        );
        default.insert(
            TagId::SensorHeight,
            tag!(parsed GroupId::Default, TagId::SensorHeight, "Sensor height", f32, |v| format!("{v}"), 18.14, Vec::new()),
        );
        lens.insert(
            TagId::FocalLength,
            tag!(parsed GroupId::Lens, TagId::FocalLength, "Focal length", f32, |v| format!("{v}"), 30.0, Vec::new()),
        );
        let mut map = GroupedTagMap::new();
        map.insert(GroupId::Default, default);
        map.insert(GroupId::Lens, lens);
        let mut samples = vec![SampleInfo { tag_map: Some(map), ..SampleInfo::default() }];
        let mut sony = super::Sony::default();
        sony.process_map(
            &mut samples,
            &InputOptions::default(),
            Some(&VideoMetadata { width: 3840, height: 2160, ..VideoMetadata::default() }),
            None,
            None,
        );

        let lens = samples[0].tag_map.as_ref().unwrap().get(&GroupId::Lens).unwrap();
        let upfl: Option<f64> = lens.get_t(TagId::Custom("unit_pixel_focal_length".into())).copied();
        let pfl: Option<f32> = lens.get_t(TagId::PixelFocalLength).copied();
        assert!((upfl.unwrap() - 3840.0 / 32.26).abs() < 1e-4);
        assert!((pfl.unwrap() as f64 - 3840.0 / 32.26 * 30.0).abs() < 0.01);
    }
}
