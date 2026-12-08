// SPDX-License-Identifier: MIT OR Apache-2.0
// Copyright © 2021-2022 Adrian <adrian.eddy at gmail>

mod sony;
mod gopro;
pub mod gyroflow;
pub mod niyien;
mod insta360;
mod blackbox;
mod runcam;
mod witmotion;
mod dji;
mod xtra;
mod phone;
mod phone_apps;
mod ardupilot;
mod blackmagic;
mod red;
mod vuze;
mod kandao;
mod camm;
mod esplog;
mod cooke;
mod senseflow;
mod freefly;
mod canon;
mod nikon;
mod ricoh;
mod sigma;
mod leica;
mod panasonic;
pub use panasonic::readout as lumix_readout;
mod fujifilm;
mod zcam;
pub mod kinefinity;
pub mod camera_db;
pub mod tiff_ifd;

pub mod tags_impl;
pub mod util;
pub mod filesystem;

#[cfg(test)]
mod parsing_fixes_tests;

use std::io::*;
use std::sync::{ Arc, atomic::AtomicBool };
use std::collections::HashSet;
use util::*;


#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TagFilter {
    EntireGroup(tags_impl::GroupId),
    EntireTag(tags_impl::TagId),
    SpecificTag(tags_impl::GroupId, tags_impl::TagId),
}

#[derive(Debug, Clone, Default)]
pub struct InputOptions {
    /// When parsing Betaflight Blackbox, ignore all tags which are not gyro or accelerometer
    pub blackbox_gyro_only: bool,
    /// Parse only until the first metadata frame and first gyro sample, to determine if the file has useful data
    pub probe_only: bool,
    /// Only parse tags on this list
    pub tag_whitelist: HashSet<TagFilter>,
    /// Skip tags on this list
    pub tag_blacklist: HashSet<TagFilter>,
    /// If the main file doesn't contain any data, don't look for sidecar files
    pub dont_look_for_sidecar_files: bool,
    /// Path to camera_db directory containing per-brand JSON files
    pub camera_db_path: Option<String>,
    /// User-provided focal length in mm (for manual lenses without electronic contacts)
    pub user_focal_length: Option<f64>,
    /// SenseFlow: only parse 512-byte header, compute duration from filesize. No IMU data returned.
    pub header_only: bool,
    /// SenseFlow: time range in ms relative to file start. Parser seeks to computed byte offset.
    pub time_range_ms: Option<(f64, f64)>,
    /// Per-frame metadata sampling stride for fast paths (Canon MXF, ISOBMFF, R3D).
    /// `None` (default) -> auto-pick `round(fps / 10).max(1)` (~10 Hz sampling).
    /// `Some(1)` -> read every frame's metadata (lossless, no interpolation).
    /// `Some(N)` -> read every N-th frame; non-sampled frames get linear-interpolated
    /// focal_length / fl_35mm_equiv and nearest-neighbor ISO / shutter / aperture.
    /// Trade-off: smaller N = more accurate per-frame data but slower I/O on HDD.
    pub metadata_sample_stride: Option<usize>,
    /// Caller-supplied video frame rate, used only as a fallback for camera_db
    /// table lookups (crop / readout segmentation) when the file itself carries
    /// no frame rate — e.g. CinemaDNG image sequences parsed from a single
    /// frame. It never produces a FrameRate tag: the parser must not report
    /// metadata the container does not contain.
    pub video_fps: Option<f64>,
}

macro_rules! impl_formats {
    ($($name:ident => $class:ty,)*) => {
        pub enum SupportedFormats {
            $($name($class),)*
        }
        pub struct Input {
            inner: SupportedFormats,
            pub samples: Option<Vec<SampleInfo>>
        }
        impl Input {
            fn try_priority_jsonl_sidecar<F: Fn(f64)>(path: &str, progress_cb: &F, cancel_flag: &Arc<AtomicBool>, options: &InputOptions) -> Option<Input> {
                let mut tried_paths: Vec<String> = Vec::new();
                for try_ext in ["jsonl", "JSONL"] {
                    let Some(gyro_path) = filesystem::file_with_extension(path, try_ext) else { continue; };
                    let already_tried = tried_paths.iter().any(|p| {
                        if cfg!(any(target_os = "windows", target_os = "macos")) {
                            p.eq_ignore_ascii_case(&gyro_path)
                        } else {
                            p == &gyro_path
                        }
                    });
                    if already_tried {
                        continue;
                    }
                    tried_paths.push(gyro_path.clone());

                    let Ok(mut f) = filesystem::open_file(&gyro_path) else { continue; };
                    let Ok(probe) = util::read_beginning_and_end(&mut f.file, f.size, 4 * 1024 * 1024) else { continue; };
                    let Some(mut proto) = gyroflow::GyroflowProtobuf::detect(&probe, &gyro_path, options) else { continue; };
                    if f.file.seek(SeekFrom::Start(0)).is_err() {
                        continue;
                    }
                    match proto.parse(&mut f.file, f.size, progress_cb, cancel_flag.clone(), options.clone()) {
                        Ok(samples) if !samples.is_empty() => {
                            log::info!("Using priority GyroflowProtobuf sidecar: {}", gyro_path);
                            return Some(Input {
                                samples: Some(samples),
                                inner: SupportedFormats::GyroflowProtobuf(proto),
                            });
                        }
                        Ok(_) => {
                            log::warn!("Priority JSONL sidecar {:?} contained no GyroflowProtobuf frames; falling back to container telemetry", gyro_path);
                        }
                        Err(e) => {
                            log::warn!("Failed to parse priority JSONL sidecar {:?}: {}; falling back to container telemetry", gyro_path, e);
                        }
                    }
                }
                None
            }
            pub fn from_stream<T: Read + Seek, P: AsRef<std::path::Path>, F: Fn(f64)>(stream: &mut T, size: usize, filepath: P, progress_cb: F, cancel_flag: Arc<AtomicBool>) -> Result<Input> {
                Self::from_stream_with_options(stream, size, filepath, progress_cb, cancel_flag, InputOptions::default())
            }
            pub fn from_stream_with_options<T: Read + Seek, P: AsRef<std::path::Path>, F: Fn(f64)>(stream: &mut T, size: usize, filepath: P, progress_cb: F, cancel_flag: Arc<AtomicBool>, options: InputOptions) -> Result<Input> {
                let ext = Some(filesystem::get_extension(filepath.as_ref().to_str().unwrap_or_default()).to_ascii_lowercase()).filter(|x| !x.is_empty());
                // When a same-name valid GyroflowProtobuf .jsonl sidecar exists next to a video,
                // prefer it automatically over container-embedded camera telemetry.
                if !options.dont_look_for_sidecar_files {
                    if let Some(path) = filepath.as_ref().to_str() {
                        if matches!(ext.as_deref(), Some("mp4" | "mov" | "mkv" | "mxf" | "crm" | "braw" | "r3d" | "nev" | "mts" | "m2ts" | "insv" | "360" | "webm")) {
                            if let Some(input) = Self::try_priority_jsonl_sidecar(path, &progress_cb, &cancel_flag, &options) {
                                return Ok(input);
                            }
                        }
                    }
                }
                let read_mb = if size as u64 > 100u64*1024*1024*1024 { // If file is greater than 100 GB, read 500 MB header/footer
                    500
                } else if size as u64 > 60u64*1024*1024*1024 { // If file is greater than 60 GB, read 100 MB header/footer
                    100
                } else if size as u64 > 30u64*1024*1024*1024 { // If file is greater than 30 GB, read 30 MB header/footer
                    30
                } else if size as u64 > 5u64*1024*1024*1024 { // If file is greater than 5 GB, read 10 MB header/footer
                    10
                } else {
                    10
                };
                let buf = util::read_beginning_and_end(stream, size, read_mb*1024*1024)?;
                if buf.is_empty() {
                    return Err(Error::new(ErrorKind::Other, "File is empty or there was an error trying to load it."));
                }
                // A parser whose `detect` claimed the file but whose `parse` then failed
                // must not consume it. `detect` is a cheap heuristic over raw bytes, so a
                // false positive there would otherwise hide the file from the parser that
                // actually owns it -- a stray "SIGM" in HEVC payload once handed a
                // Panasonic clip to the Sigma parser and cost it all of its lens metadata.
                // Keep looking instead, and fall back to the first such claimant only if
                // nothing else parses the file, which preserves the previous behaviour for
                // a genuinely damaged file of that brand.
                let mut fallback: Option<Input> = None;
                {$(
                    let exts = <$class>::possible_extensions();
                    let mut check = true;
                    if !exts.is_empty() {
                        if let Some(ref ext) = ext {
                            if !exts.contains(&ext.as_str()) && ext != "dng" { check = false; }
                        }
                    }
                    if check {
                        if let Some(mut x) = <$class>::detect(&buf, &filepath, &options) {
                            // A parser that claimed the file but then failed to parse it is worth
                            // a line. The samples are dropped either way, and swallowing the error
                            // silently has twice left a metadata regression with no trace at all.
                            match x.parse(stream, size, &progress_cb, cancel_flag.clone(), options.clone()) {
                                Ok(v) => return Ok(Input { samples: Some(v), inner: SupportedFormats::$name(x) }),
                                Err(e) => {
                                    log::warn!("{} parser claimed {:?} but failed to parse it: {}",
                                               stringify!($name), filepath.as_ref(), e);
                                    if fallback.is_none() {
                                        fallback = Some(Input { samples: None, inner: SupportedFormats::$name(x) });
                                    }
                                    // The failed parse left the stream at an arbitrary offset.
                                    stream.seek(SeekFrom::Start(0))?;
                                }
                            }
                        }
                    }
                )*}
                if let Some(fb) = fallback {
                    return Ok(fb);
                }
                // If nothing was detected, check if there's a file with the same name but different extension
                if !options.dont_look_for_sidecar_files {
                    if let Some(path) = filepath.as_ref().to_str() {
                        if ext.as_deref() == Some("mp4") || ext.as_deref() == Some("mov") || ext.as_deref() == Some("mkv") {
                            // jsonl first: it carries the full per-frame protobuf telemetry
                            // (lens profile, timing, IBIS/OIS), so when a clip has both it is
                            // the one the user meant.
                            for try_ext in ["jsonl", "gcsv", "bbl", "bfl", "csv", "JSONL", "GCSV", "BBL", "BFL", "CSV"] {
                                if let Some(gyro_path) = filesystem::file_with_extension(path, try_ext) {
                                    if let Ok(mut f) = filesystem::open_file(&gyro_path) {
                                        return Self::from_stream(&mut f.file, f.size, &gyro_path, progress_cb, cancel_flag);
                                    }
                                }
                            }
                        }
                        if let Some(gyro_path) = util::find_gcsv_sidecar_for_image_sequence(path, ext.as_deref()) {
                            if let Ok(mut f) = filesystem::open_file(&gyro_path) {
                                return Self::from_stream(&mut f.file, f.size, &gyro_path, progress_cb, cancel_flag);
                            }
                        }
                    }
                }
                return Err(Error::new(ErrorKind::Other, "Unsupported file format"));
            }
            pub fn parser_name(&self) -> &'static str {
                match &self.inner {
                    $(SupportedFormats::$name(_) => stringify!($name),)*
                }
            }
            pub fn camera_type(&self) -> String {
                match &self.inner {
                    $(SupportedFormats::$name(x) => x.camera_type(),)*
                }
            }
            pub fn camera_model(&self) -> Option<&String> {
                match &self.inner {
                    $(SupportedFormats::$name(x) => x.model.as_ref(),)*
                }
            }
            pub fn normalize_imu_orientation(&self, v: String) -> String {
                match &self.inner {
                    $(SupportedFormats::$name(_) => <$class>::normalize_imu_orientation(v),)*
                }
            }
            pub fn frame_readout_time(&self) -> Option<f64> {
                match &self.inner {
                    $(SupportedFormats::$name(x) => x.frame_readout_time(),)*
                }
            }
            pub fn has_accurate_timestamps(&self) -> bool {
                match &self.inner {
                    $(SupportedFormats::$name(x) => x.has_accurate_timestamps(),)*
                }
            }
        }
    };
}

impl_formats! {
    GyroflowProtobuf => gyroflow::GyroflowProtobuf,
    NiYienTelemetry  => niyien::NiYienTelemetry,
    GoPro     => gopro::GoPro,
    Sony      => sony::Sony,
    Canon     => canon::Canon,
    Nikon     => nikon::Nikon,
    Ricoh     => ricoh::Ricoh,
    Sigma     => sigma::Sigma,
    Panasonic => panasonic::Panasonic,
    Leica     => leica::Leica,
    Fujifilm  => fujifilm::Fujifilm,
    Dji       => dji::Dji,
    Xtra      => xtra::Xtra,
    Insta360  => insta360::Insta360,
    GyroflowGcsv     => gyroflow::GyroflowGcsv,
    BlackBox  => blackbox::BlackBox,
    Phone => phone::Phone,
    BlackmagicBraw => blackmagic::BlackmagicBraw,
    RedR3d    => red::RedR3d,
    Runcam    => runcam::Runcam,
    WitMotion => witmotion::WitMotion,
    PhoneApps => phone_apps::PhoneApps,
    ArduPilot => ardupilot::ArduPilot,
    Vuze      => vuze::Vuze,
    KanDao    => kandao::KanDao,
    QoocamEgo => kandao::QoocamEgo,
    Camm      => camm::Camm,
    EspLog    => esplog::EspLog,
    Cooke     => cooke::Cooke,
    SenseFlow => senseflow::SenseFlow,
    Freefly   => freefly::Freefly,
    Zcam      => zcam::Zcam,
    Kinefinity => kinefinity::Kinefinity,
}
