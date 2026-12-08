// SPDX-License-Identifier: MIT OR Apache-2.0
// Copyright © 2026 NiYien
//
// Parser for NiYien's private MP4 telemetry track ('nyg1' / 'nykh').

use std::io::*;
use std::sync::{ Arc, atomic::AtomicBool };

use memchr::memmem;
use prost::Message;

use crate::gyroflow::{ GyroflowProtobuf, gyroflow_proto };
use crate::util::{ self, SampleInfo };

const NYG1_FOURCC: &[u8; 4] = b"nyg1";
const NYKH_FOURCC: &[u8; 4] = b"nykh";
const NYG1_PACKET_MAGIC: &[u8; 4] = b"NYG1";
const NYG1_FORMAT_TAG: &str = "NiYienGyr1";
const NYG1_SCHEMA_VERSION: u32 = 1;
const NYKH_VERSION_V1: u16 = 1;
const NYKH_FLAG_OBFUSCATED: u16 = 0x0001;

const NYG1_K0: u32 = 0x4E59_4731;
const NYG1_K1: u32 = 0x9E37_79B9;
const NYG1_K2: u32 = 0x85EB_CA6B;
const NYG1_K3: u32 = 0xC2B2_AE35;

/// Parsed payload of the 24-byte `'nykh'` configuration box nested inside `'nyg1'` `stsd`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NykhHeader {
    pub version: u16,
    pub flags: u16,
    pub imu_sample_rate_hz: u16,
    pub reserved: u16,
    pub clip_nonce: [u8; 8],
}

impl NykhHeader {
    pub const BOX_SIZE: usize = 24;
    pub const PAYLOAD_SIZE: usize = 16;

    /// Parses the 16-byte big-endian payload of a `'nykh'` child box.
    pub fn parse(payload: &[u8]) -> Option<Self> {
        if payload.len() < Self::PAYLOAD_SIZE {
            return None;
        }
        let version = u16::from_be_bytes([payload[0], payload[1]]);
        if version != NYKH_VERSION_V1 {
            return None;
        }
        let flags = u16::from_be_bytes([payload[2], payload[3]]);
        let imu_sample_rate_hz = u16::from_be_bytes([payload[4], payload[5]]);
        let reserved = u16::from_be_bytes([payload[6], payload[7]]);
        let mut clip_nonce = [0u8; 8];
        clip_nonce.copy_from_slice(&payload[8..16]);
        Some(Self {
            version,
            flags,
            imu_sample_rate_hz,
            reserved,
            clip_nonce,
        })
    }

    pub fn is_obfuscated(&self) -> bool {
        (self.flags & NYKH_FLAG_OBFUSCATED) != 0
    }
}

/// Private protobuf schema for `'nyg1'` telemetry packets.
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct NyMain {
    #[prost(string, tag = "7")]
    pub format_tag: String,
    #[prost(uint32, tag = "8")]
    pub schema_version: u32,
    #[prost(message, optional, tag = "9")]
    pub header: Option<NyHeader>,
    #[prost(message, optional, tag = "10")]
    pub frame: Option<NyFrame>,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct NyHeader {
    #[prost(message, optional, tag = "3")]
    pub camera: Option<NyCamera>,
    #[prost(message, optional, tag = "4")]
    pub clip: Option<NyClip>,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct NyCamera {
    #[prost(string, tag = "11")]
    pub camera_brand: String,
    #[prost(string, tag = "12")]
    pub camera_model: String,
    #[prost(string, optional, tag = "13")]
    pub firmware_version: Option<String>,
    #[prost(string, tag = "14")]
    pub lens_brand: String,
    #[prost(string, tag = "15")]
    pub lens_model: String,
    #[prost(uint32, tag = "16")]
    pub pixel_pitch_x_nm: u32,
    #[prost(uint32, tag = "17")]
    pub pixel_pitch_y_nm: u32,
    #[prost(uint32, tag = "18")]
    pub sensor_pixel_width: u32,
    #[prost(uint32, tag = "19")]
    pub sensor_pixel_height: u32,
    #[prost(float, optional, tag = "20")]
    pub crop_factor: Option<f32>,
    #[prost(string, optional, tag = "21")]
    pub imu_orientation: Option<String>,
    #[prost(string, optional, tag = "22")]
    pub additional_data: Option<String>,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct NyClip {
    #[prost(uint32, tag = "21")]
    pub frame_width: u32,
    #[prost(uint32, tag = "22")]
    pub frame_height: u32,
    #[prost(double, tag = "23")]
    pub duration_us: f64,
    #[prost(float, tag = "24")]
    pub record_frame_rate: f32,
    #[prost(float, tag = "25")]
    pub sensor_frame_rate: f32,
    #[prost(float, tag = "26")]
    pub file_frame_rate: f32,
    #[prost(int32, tag = "27")]
    pub rotation_degrees: i32,
    #[prost(uint32, tag = "28")]
    pub imu_sample_rate: u32,
    #[prost(string, optional, tag = "29")]
    pub color_profile: Option<String>,
    #[prost(float, tag = "30")]
    pub pixel_aspect_ratio: f32,
    #[prost(double, tag = "31")]
    pub frame_readout_time_us: f64,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct NyFrame {
    #[prost(double, tag = "31")]
    pub start_timestamp_us: f64,
    #[prost(double, tag = "32")]
    pub end_timestamp_us: f64,
    #[prost(uint32, tag = "33")]
    pub frame_number: u32,
    #[prost(uint32, optional, tag = "34")]
    pub iso: Option<u32>,
    #[prost(double, optional, tag = "35")]
    pub exposure_time_us: Option<f64>,
    #[prost(uint32, optional, tag = "36")]
    pub white_balance_kelvin: Option<u32>,
    #[prost(float, optional, tag = "37")]
    pub digital_zoom_ratio: Option<f32>,
    #[prost(int32, optional, tag = "38")]
    pub shutter_speed_numerator: Option<i32>,
    #[prost(int32, optional, tag = "39")]
    pub shutter_speed_denominator: Option<i32>,
    #[prost(float, optional, tag = "40")]
    pub crop_x: Option<f32>,
    #[prost(float, optional, tag = "41")]
    pub crop_y: Option<f32>,
    #[prost(float, optional, tag = "42")]
    pub crop_width: Option<f32>,
    #[prost(float, optional, tag = "43")]
    pub crop_height: Option<f32>,
    #[prost(message, repeated, tag = "44")]
    pub lens: Vec<NyLens>,
    #[prost(message, repeated, tag = "45")]
    pub imu: Vec<NyImu>,
    #[prost(message, repeated, tag = "46")]
    pub ois: Vec<NyOis>,
    #[prost(message, repeated, tag = "47")]
    pub ibis: Vec<NyIbis>,
    #[prost(uint32, optional, tag = "48")]
    pub estab_flags: Option<u32>,
    #[prost(uint32, optional, tag = "49")]
    pub estab_in_w: Option<u32>,
    #[prost(uint32, optional, tag = "50")]
    pub estab_in_h: Option<u32>,
    #[prost(uint32, optional, tag = "51")]
    pub estab_out_w: Option<u32>,
    #[prost(uint32, optional, tag = "52")]
    pub estab_out_h: Option<u32>,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct NyLens {
    #[prost(float, repeated, tag = "5")]
    pub camera_intrinsic_matrix: Vec<f32>,
    #[prost(float, optional, tag = "6")]
    pub focal_length_mm: Option<f32>,
    #[prost(float, optional, tag = "7")]
    pub f_number: Option<f32>,
    #[prost(bytes = "vec", optional, tag = "8")]
    pub no_distortion: Option<Vec<u8>>,
    #[prost(uint32, repeated, tag = "9")]
    pub ldc_lut_q13: Vec<u32>,
}

#[derive(Clone, Copy, PartialEq, ::prost::Message)]
pub struct NyImu {
    #[prost(double, optional, tag = "3")]
    pub sample_timestamp_us: Option<f64>,
    #[prost(float, tag = "4")]
    pub gyroscope_x: f32,
    #[prost(float, tag = "5")]
    pub gyroscope_y: f32,
    #[prost(float, tag = "6")]
    pub gyroscope_z: f32,
    #[prost(float, tag = "7")]
    pub accelerometer_x: f32,
    #[prost(float, tag = "8")]
    pub accelerometer_y: f32,
    #[prost(float, tag = "9")]
    pub accelerometer_z: f32,
}

#[derive(Clone, Copy, PartialEq, ::prost::Message)]
pub struct NyOis {
    #[prost(double, optional, tag = "3")]
    pub sample_timestamp_us: Option<f64>,
    #[prost(float, tag = "4")]
    pub shift_x_nm: f32,
    #[prost(float, tag = "5")]
    pub shift_y_nm: f32,
}

#[derive(Clone, Copy, PartialEq, ::prost::Message)]
pub struct NyIbis {
    #[prost(double, optional, tag = "3")]
    pub sample_timestamp_us: Option<f64>,
    #[prost(float, tag = "4")]
    pub shift_x_nm: f32,
    #[prost(float, tag = "5")]
    pub shift_y_nm: f32,
    #[prost(float, tag = "6")]
    pub roll_angle_degrees: f32,
}

const CRC32_TABLE: [u32; 256] = {
    let mut table = [0u32; 256];
    let mut i = 0usize;
    while i < 256 {
        let mut crc = i as u32;
        let mut bit = 0;
        while bit < 8 {
            if (crc & 1) != 0 {
                crc = (crc >> 1) ^ 0xEDB8_8320;
            } else {
                crc >>= 1;
            }
            bit += 1;
        }
        table[i] = crc;
        i += 1;
    }
    table
};

/// Standard IEEE 802.3 CRC32 (reflected polynomial `0xEDB88320`).
pub(crate) fn crc32_ieee(data: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    for &b in data {
        let idx = ((crc ^ (b as u32)) & 0xFF) as usize;
        crc = (crc >> 8) ^ CRC32_TABLE[idx];
    }
    !crc
}

/// Self-inverse 32-bit ARX stream transform keyed by `clip_nonce` and `frame_index`.
pub fn nyg1_xor_keystream(data: &mut [u8], clip_nonce: &[u8; 8], frame_index: u32) {
    let n0 = u32::from_le_bytes([clip_nonce[0], clip_nonce[1], clip_nonce[2], clip_nonce[3]]);
    let n1 = u32::from_le_bytes([clip_nonce[4], clip_nonce[5], clip_nonce[6], clip_nonce[7]]);
    let init_a = NYG1_K0 ^ n0;
    let init_b = NYG1_K1 ^ n1;
    let init_c = NYG1_K2 ^ frame_index;

    for (blk_idx, chunk) in data.chunks_mut(16).enumerate() {
        let ctr = blk_idx as u32;
        let init_d = NYG1_K3 ^ ctr;

        let mut a = init_a;
        let mut b = init_b;
        let mut c = init_c;
        let mut d = init_d;

        for _ in 0..4 {
            a = a.wrapping_add(b); d ^= a; d = d.rotate_left(16);
            c = c.wrapping_add(d); b ^= c; b = b.rotate_left(12);
            a = a.wrapping_add(b); d ^= a; d = d.rotate_left(8);
            c = c.wrapping_add(d); b ^= c; b = b.rotate_left(7);
        }

        a = a.wrapping_add(init_a);
        b = b.wrapping_add(init_b);
        c = c.wrapping_add(init_c);
        d = d.wrapping_add(init_d);

        let mut ks = [0u8; 16];
        ks[0..4].copy_from_slice(&a.to_le_bytes());
        ks[4..8].copy_from_slice(&b.to_le_bytes());
        ks[8..12].copy_from_slice(&c.to_le_bytes());
        ks[12..16].copy_from_slice(&d.to_le_bytes());

        for (dst, &k) in chunk.iter_mut().zip(ks.iter()) {
            *dst ^= k;
        }
    }
}

/// Validates and decodes one `'NYG1'` frame envelope into a private `NyMain` message.
pub fn decode_nyg1_frame_packet(sample: &[u8], nykh: &NykhHeader) -> Result<(u32, NyMain)> {
    if sample.len() < 16 {
        return Err(Error::new(ErrorKind::InvalidData, "NYG1 packet shorter than 16-byte envelope"));
    }
    if &sample[0..4] != NYG1_PACKET_MAGIC {
        return Err(Error::new(ErrorKind::InvalidData, "NYG1 packet magic mismatch"));
    }
    let frame_index = u32::from_le_bytes([sample[4], sample[5], sample[6], sample[7]]);
    let payload_len = u32::from_le_bytes([sample[8], sample[9], sample[10], sample[11]]) as usize;
    let payload_end = 12usize.checked_add(payload_len)
        .filter(|&end| end.checked_add(4) == Some(sample.len()))
        .ok_or_else(|| Error::new(ErrorKind::InvalidData, "NYG1 packet length mismatch"))?;

    let expected_crc = u32::from_le_bytes([
        sample[payload_end],
        sample[payload_end + 1],
        sample[payload_end + 2],
        sample[payload_end + 3],
    ]);
    let actual_crc = crc32_ieee(&sample[..payload_end]);
    if actual_crc != expected_crc {
        return Err(Error::new(
            ErrorKind::InvalidData,
            format!("NYG1 packet frame {frame_index} CRC32 mismatch (expected 0x{expected_crc:08x}, got 0x{actual_crc:08x})"),
        ));
    }

    let mut plain = sample[12..payload_end].to_vec();
    if nykh.is_obfuscated() {
        nyg1_xor_keystream(&mut plain, &nykh.clip_nonce, frame_index);
    }

    let msg = NyMain::decode(plain.as_slice())
        .map_err(|e| Error::new(ErrorKind::InvalidData, format!("NYG1 protobuf decode error on frame {frame_index}: {e}")))?;

    if msg.format_tag != NYG1_FORMAT_TAG {
        return Err(Error::new(
            ErrorKind::InvalidData,
            format!("NYG1 unexpected format_tag {:?}", msg.format_tag),
        ));
    }
    if msg.schema_version != NYG1_SCHEMA_VERSION {
        return Err(Error::new(
            ErrorKind::InvalidData,
            format!("NYG1 unsupported schema_version {}", msg.schema_version),
        ));
    }
    Ok((frame_index, msg))
}

/// Merges additive `'nyg1'` frame diagnostics (`NyLens.ldc_lut_q13` and `NyFrame.estab_*`)
/// into the camera's `additional_data` JSON object when present.
/// Leaves `additional_data` byte-identical when all additive fields are absent/empty.
fn merge_nyg1_frame_diagnostics(additional_data: Option<String>, frame: Option<&NyFrame>) -> Option<String> {
    let Some(frame) = frame else {
        return additional_data;
    };
    let ldc_lut = frame
        .lens
        .iter()
        .find(|l| !l.ldc_lut_q13.is_empty())
        .map(|l| l.ldc_lut_q13.as_slice());
    let has_estab = frame.estab_flags.is_some()
        || frame.estab_in_w.is_some()
        || frame.estab_in_h.is_some()
        || frame.estab_out_w.is_some()
        || frame.estab_out_h.is_some();

    if ldc_lut.is_none() && !has_estab {
        return additional_data;
    }

    let mut obj = match additional_data.as_deref().map(str::trim) {
        None | Some("") => serde_json::Map::new(),
        Some(raw) => match serde_json::from_str::<serde_json::Value>(raw) {
            Ok(serde_json::Value::Object(map)) => map,
            _ => return additional_data,
        },
    };

    if let Some(lut) = ldc_lut {
        obj.insert(
            "nyg1_ldc_lut_q13".to_string(),
            serde_json::Value::Array(lut.iter().map(|&v| serde_json::Value::from(v)).collect()),
        );
    }
    if has_estab {
        let mut estab = serde_json::Map::new();
        if let Some(flags) = frame.estab_flags {
            estab.insert("flags".to_string(), serde_json::Value::from(flags));
        }
        if let Some(w) = frame.estab_in_w {
            estab.insert("in_w".to_string(), serde_json::Value::from(w));
        }
        if let Some(h) = frame.estab_in_h {
            estab.insert("in_h".to_string(), serde_json::Value::from(h));
        }
        if let Some(w) = frame.estab_out_w {
            estab.insert("out_w".to_string(), serde_json::Value::from(w));
        }
        if let Some(h) = frame.estab_out_h {
            estab.insert("out_h".to_string(), serde_json::Value::from(h));
        }
        obj.insert("nyg1_estab".to_string(), serde_json::Value::Object(estab));
    }

    serde_json::to_string(&serde_json::Value::Object(obj)).ok().or(additional_data)
}

fn ny_main_into_proto(ny: NyMain, nykh: &NykhHeader) -> gyroflow_proto::Main {
    let header = ny.header.map(|h| gyroflow_proto::Header {
        camera: h.camera.map(|c| gyroflow_proto::header::CameraMetadata {
            camera_brand: c.camera_brand,
            camera_model: c.camera_model,
            firmware_version: c.firmware_version,
            lens_brand: c.lens_brand,
            lens_model: c.lens_model,
            pixel_pitch_x_nm: c.pixel_pitch_x_nm,
            pixel_pitch_y_nm: c.pixel_pitch_y_nm,
            sensor_pixel_width: c.sensor_pixel_width,
            sensor_pixel_height: c.sensor_pixel_height,
            crop_factor: c.crop_factor,
            imu_orientation: c.imu_orientation,
            additional_data: merge_nyg1_frame_diagnostics(c.additional_data, ny.frame.as_ref()),
            ..Default::default()
        }),
        clip: h.clip.map(|c| gyroflow_proto::header::ClipMetadata {
            frame_width: c.frame_width,
            frame_height: c.frame_height,
            duration_us: c.duration_us,
            record_frame_rate: c.record_frame_rate,
            sensor_frame_rate: c.sensor_frame_rate,
            file_frame_rate: c.file_frame_rate,
            rotation_degrees: c.rotation_degrees,
            imu_sample_rate: if c.imu_sample_rate > 0 { c.imu_sample_rate } else { nykh.imu_sample_rate_hz as u32 },
            color_profile: c.color_profile,
            pixel_aspect_ratio: c.pixel_aspect_ratio,
            frame_readout_time_us: c.frame_readout_time_us,
            frame_readout_direction: gyroflow_proto::header::clip_metadata::ReadoutDirection::TopToBottom as i32,
        }),
    });

    let frame = ny.frame.map(|f| gyroflow_proto::FrameMetadata {
        start_timestamp_us: f.start_timestamp_us,
        end_timestamp_us: f.end_timestamp_us,
        frame_number: f.frame_number,
        iso: f.iso,
        exposure_time_us: f.exposure_time_us,
        white_balance_kelvin: f.white_balance_kelvin,
        digital_zoom_ratio: f.digital_zoom_ratio,
        shutter_speed_numerator: f.shutter_speed_numerator,
        shutter_speed_denominator: f.shutter_speed_denominator,
        crop_x: f.crop_x,
        crop_y: f.crop_y,
        crop_width: f.crop_width,
        crop_height: f.crop_height,
        lens: f.lens.into_iter().map(|l| gyroflow_proto::LensData {
            camera_intrinsic_matrix: l.camera_intrinsic_matrix,
            focal_length_mm: l.focal_length_mm,
            f_number: l.f_number,
            distortion: l.no_distortion.map(|_| {
                gyroflow_proto::lens_data::Distortion::NoDistortion(gyroflow_proto::NoDistortion {})
            }),
            ..Default::default()
        }).collect(),
        imu: f.imu.into_iter().map(|s| gyroflow_proto::ImuData {
            sample_timestamp_us: s.sample_timestamp_us,
            gyroscope_x: s.gyroscope_x,
            gyroscope_y: s.gyroscope_y,
            gyroscope_z: s.gyroscope_z,
            accelerometer_x: s.accelerometer_x,
            accelerometer_y: s.accelerometer_y,
            accelerometer_z: s.accelerometer_z,
            ..Default::default()
        }).collect(),
        ois: f.ois.into_iter().map(|s| gyroflow_proto::LensOisData {
            sample_timestamp_us: s.sample_timestamp_us,
            shift_x_nm: s.shift_x_nm,
            shift_y_nm: s.shift_y_nm,
        }).collect(),
        ibis: f.ibis.into_iter().map(|s| gyroflow_proto::IbisData {
            sample_timestamp_us: s.sample_timestamp_us,
            shift_x_nm: s.shift_x_nm,
            shift_y_nm: s.shift_y_nm,
            roll_angle_degrees: s.roll_angle_degrees,
        }).collect(),
        ..Default::default()
    });

    gyroflow_proto::Main {
        magic_string: String::new(),
        protocol_version: 1,
        header,
        frame,
    }
}

/// Iterates child ISO BMFF boxes within a slice, yielding `(fourcc, payload)`.
fn iter_boxes(mut data: &[u8]) -> impl Iterator<Item = ([u8; 4], &[u8])> {
    std::iter::from_fn(move || {
        if data.len() < 8 {
            return None;
        }
        let raw_size = u32::from_be_bytes([data[0], data[1], data[2], data[3]]) as u64;
        let kind = [data[4], data[5], data[6], data[7]];
        let (size, header_size) = match raw_size {
            0 => (data.len() as u64, 8usize),
            1 => {
                if data.len() < 16 {
                    return None;
                }
                let ext = u64::from_be_bytes([
                    data[8], data[9], data[10], data[11],
                    data[12], data[13], data[14], data[15],
                ]);
                (ext, 16usize)
            }
            n => (n, 8usize),
        };
        let size = usize::try_from(size).ok()?;
        if size < header_size || size > data.len() {
            return None;
        }
        let payload = &data[header_size..size];
        data = &data[size..];
        Some((kind, payload))
    })
}

/// Extracts a `'nykh'` header from a `'stsd'` FullBox payload if any entry is `'nyg1'`.
fn extract_nykh_from_stsd(stsd_payload: &[u8]) -> Option<NykhHeader> {
    if stsd_payload.len() < 8 {
        return None;
    }
    let entry_count = u32::from_be_bytes([
        stsd_payload[4], stsd_payload[5], stsd_payload[6], stsd_payload[7],
    ]);
    if entry_count == 0 || entry_count > 1024 {
        return None;
    }
    for (kind, entry_payload) in iter_boxes(&stsd_payload[8..]).take(entry_count as usize) {
        if &kind == NYG1_FOURCC && entry_payload.len() >= 8 + NykhHeader::BOX_SIZE {
            if let Some(nykh_payload) = util::find_box_data(&entry_payload[8..], NYKH_FOURCC) {
                if let Some(hdr) = NykhHeader::parse(nykh_payload) {
                    return Some(hdr);
                }
            }
        }
    }
    None
}

/// Fast probe on the header/footer buffer used by `detect()`.
fn find_nykh_in_probe_buffer(buffer: &[u8]) -> Option<NykhHeader> {
    for pos in memmem::find_iter(buffer, NYG1_FOURCC) {
        let Some(entry_start) = pos.checked_sub(4) else { continue; };
        let Ok((typ, _, entry_size, header_size)) = util::read_box(&mut Cursor::new(&buffer[entry_start..])) else {
            continue;
        };
        if typ != util::fourcc("nyg1") {
            continue;
        }
        let Ok(entry_size) = usize::try_from(entry_size) else { continue; };
        let header_size = header_size as usize;
        let Some(entry_end) = entry_start
            .checked_add(entry_size)
            .filter(|&end| entry_size >= header_size + 8 + NykhHeader::BOX_SIZE && end <= buffer.len())
        else {
            continue;
        };
        let entry_body = &buffer[entry_start + header_size..entry_end];
        if let Some(nykh_payload) = util::find_box_data(&entry_body[8..], NYKH_FOURCC) {
            if let Some(hdr) = NykhHeader::parse(nykh_payload) {
                return Some(hdr);
            }
        }
    }
    None
}

/// Walks top-level MP4 boxes directly on `stream` (skipping `mdat`) and extracts
/// `(trak_ordinal, NykhHeader)` for every `moov/trak` whose `stsd` declares `'nyg1'` + `'nykh'`.
fn find_nyg1_tracks_in_stream<T: Read + Seek>(stream: &mut T, size: usize) -> Result<Vec<(usize, NykhHeader)>> {
    const MAX_MOOV_BYTES: u64 = 128 * 1024 * 1024;
    let file_size = size as u64;
    stream.seek(SeekFrom::Start(0))?;

    let mut found = Vec::new();
    let mut pos = 0u64;
    while pos + 8 <= file_size {
        stream.seek(SeekFrom::Start(pos))?;
        let Ok((typ, box_pos, box_size, header_size)) = util::read_box(stream) else {
            break;
        };
        let actual_size = if box_size == 0 {
            file_size.saturating_sub(box_pos)
        } else {
            box_size
        };
        let Some(next_pos) = box_pos.checked_add(actual_size).filter(|&end| actual_size >= header_size as u64 && end <= file_size) else {
            break;
        };

        if typ == util::fourcc("moov") {
            let payload_len = actual_size - header_size as u64;
            if payload_len <= MAX_MOOV_BYTES {
                let moov_bytes = util::read_data(stream, payload_len)?;
                let mut trak_ordinal = 0usize;
                for (kind, trak_payload) in iter_boxes(&moov_bytes) {
                    if &kind != b"trak" {
                        continue;
                    }
                    if let Some(mdia) = util::find_box_data(trak_payload, b"mdia") {
                        let is_meta = util::find_box_data(mdia, b"hdlr")
                            .and_then(|h| h.get(8..12))
                            == Some(b"meta");
                        if is_meta {
                            if let Some(nykh) = util::find_box_data(mdia, b"minf")
                                .and_then(|minf| util::find_box_data(minf, b"stbl"))
                                .and_then(|stbl| util::find_box_data(stbl, b"stsd"))
                                .and_then(extract_nykh_from_stsd)
                            {
                                found.push((trak_ordinal, nykh));
                            }
                        }
                    }
                    trak_ordinal += 1;
                }
            }
        }
        pos = next_pos;
    }

    stream.seek(SeekFrom::Start(0))?;
    Ok(found)
}

#[derive(Default)]
pub struct NiYienTelemetry {
    pub model: Option<String>,
    inner: GyroflowProtobuf,
}

impl NiYienTelemetry {
    pub fn camera_type(&self) -> String {
        self.inner.camera_type()
    }
    pub fn has_accurate_timestamps(&self) -> bool {
        self.inner.has_accurate_timestamps()
    }
    pub fn possible_extensions() -> Vec<&'static str> {
        vec!["mp4", "mov"]
    }
    pub fn frame_readout_time(&self) -> Option<f64> {
        self.inner.frame_readout_time()
    }
    pub fn normalize_imu_orientation(v: String) -> String {
        v
    }

    pub fn detect<P: AsRef<std::path::Path>>(buffer: &[u8], _filepath: P, _options: &crate::InputOptions) -> Option<Self> {
        find_nykh_in_probe_buffer(buffer)?;
        Some(Self {
            model: None,
            inner: GyroflowProtobuf::new_with_vendor("NiYien"),
        })
    }

    pub fn parse<T: Read + Seek, F: Fn(f64)>(
        &mut self,
        stream: &mut T,
        size: usize,
        progress_cb: F,
        cancel_flag: Arc<AtomicBool>,
        options: crate::InputOptions,
    ) -> Result<Vec<SampleInfo>> {
        let tracks = find_nyg1_tracks_in_stream(stream, size)?;
        if tracks.is_empty() {
            return Err(Error::new(ErrorKind::InvalidData, "No NiYien nyg1/nykh metadata track found in MP4 moov"));
        }

        let mut samples = Vec::new();
        let mut ctx = self.parse_track_type(stream, size, mp4parse::TrackType::Metadata, &tracks, &mut samples, &progress_cb, cancel_flag.clone(), &options)?;
        if samples.is_empty()
            && !cancel_flag.load(std::sync::atomic::Ordering::Relaxed)
            && ctx.tracks.iter().any(|x| x.track_type == mp4parse::TrackType::Metadata)
            && ctx.tracks.iter().any(|x| x.track_type == mp4parse::TrackType::Unknown)
        {
            stream.seek(SeekFrom::Start(0))?;
            ctx = self.parse_track_type(stream, size, mp4parse::TrackType::Unknown, &tracks, &mut samples, &progress_cb, cancel_flag, &options)?;
        }
        let _ = ctx;

        self.model = self.inner.model.clone();

        if samples.is_empty() {
            return Err(Error::new(ErrorKind::InvalidData, "No valid NiYien nyg1 telemetry samples found"));
        }

        Ok(samples)
    }

    fn parse_track_type<T: Read + Seek, F: Fn(f64)>(
        &mut self,
        stream: &mut T,
        size: usize,
        track_type: mp4parse::TrackType,
        tracks: &[(usize, NykhHeader)],
        samples: &mut Vec<SampleInfo>,
        progress_cb: &F,
        cancel_flag: Arc<AtomicBool>,
        options: &crate::InputOptions,
    ) -> Result<mp4parse::MediaContext> {
        self.inner.parse_mp4_track_with_decoder(
            stream,
            size,
            track_type,
            samples,
            progress_cb,
            cancel_flag,
            options,
            |_this, info, data, proto_track| {
                let nykh = tracks
                    .iter()
                    .find(|(ordinal, _)| *ordinal == info.track_index)
                    .map(|(_, hdr)| hdr)
                    .or_else(|| (tracks.len() == 1).then_some(&tracks[0].1))?;

                if proto_track.is_none() && !data.starts_with(NYG1_PACKET_MAGIC) {
                    return None;
                }

                match decode_nyg1_frame_packet(data, nykh) {
                    Ok((_frame_index, ny_msg)) => Some(ny_main_into_proto(ny_msg, nykh)),
                    Err(e) => {
                        log::warn!("NiYienTelemetry: rejecting corrupted sample #{}: {}", info.sample_index, e);
                        None
                    }
                }
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tags_impl::{ GetWithType, GroupId, TagId, TimeVector3 };

    fn mp4_box(kind: &[u8; 4], payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(8 + payload.len());
        out.extend_from_slice(&((8 + payload.len()) as u32).to_be_bytes());
        out.extend_from_slice(kind);
        out.extend_from_slice(payload);
        out
    }

    fn mp4_full_box(kind: &[u8; 4], version: u8, flags: u32, payload: &[u8]) -> Vec<u8> {
        let mut body = Vec::with_capacity(4 + payload.len());
        body.push(version);
        body.extend_from_slice(&flags.to_be_bytes()[1..4]);
        body.extend_from_slice(payload);
        mp4_box(kind, &body)
    }

    fn identity_matrix() -> [u8; 36] {
        let mut m = [0u8; 36];
        m[0..4].copy_from_slice(&0x0001_0000u32.to_be_bytes());
        m[16..20].copy_from_slice(&0x0001_0000u32.to_be_bytes());
        m[32..36].copy_from_slice(&0x4000_0000u32.to_be_bytes());
        m
    }

    fn build_nykh_box(nykh: &NykhHeader) -> Vec<u8> {
        let mut payload = Vec::with_capacity(16);
        payload.extend_from_slice(&nykh.version.to_be_bytes());
        payload.extend_from_slice(&nykh.flags.to_be_bytes());
        payload.extend_from_slice(&nykh.imu_sample_rate_hz.to_be_bytes());
        payload.extend_from_slice(&nykh.reserved.to_be_bytes());
        payload.extend_from_slice(&nykh.clip_nonce);
        let b = mp4_box(NYKH_FOURCC, &payload);
        assert_eq!(b.len(), NykhHeader::BOX_SIZE);
        b
    }

    fn encode_nyg1_envelope(nykh: &NykhHeader, frame_index: u32, msg: &NyMain) -> Vec<u8> {
        let mut payload = msg.encode_to_vec();
        if nykh.is_obfuscated() {
            nyg1_xor_keystream(&mut payload, &nykh.clip_nonce, frame_index);
        }
        let mut out = Vec::with_capacity(16 + payload.len());
        out.extend_from_slice(NYG1_PACKET_MAGIC);
        out.extend_from_slice(&frame_index.to_le_bytes());
        out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        out.extend_from_slice(&payload);
        let crc = crc32_ieee(&out);
        out.extend_from_slice(&crc.to_le_bytes());
        out
    }

    enum TestTrackKind<'a> {
        Nyg1(&'a NykhHeader),
        RawStsd(&'a [u8; 4]),
    }

    fn build_test_mp4(brand: &[u8; 4], tracks: &[(&[u8; 4], &[u8], TestTrackKind<'_>, Vec<Vec<u8>>)], extra_moov: &[u8]) -> Vec<u8> {
        let mut ftyp_payload = Vec::from(&brand[..]);
        ftyp_payload.extend_from_slice(&[0, 0, 0x02, 0]);
        ftyp_payload.extend_from_slice(brand);
        ftyp_payload.extend_from_slice(b"mp41");
        let ftyp = mp4_box(b"ftyp", &ftyp_payload);

        let build_moov = |all_offsets: &[Vec<u64>]| -> Vec<u8> {
            let mut mvhd = Vec::new();
            mvhd.extend_from_slice(&0u32.to_be_bytes());
            mvhd.extend_from_slice(&0u32.to_be_bytes());
            mvhd.extend_from_slice(&90_000u32.to_be_bytes());
            mvhd.extend_from_slice(&90_000u32.to_be_bytes());
            mvhd.extend_from_slice(&0x0001_0000u32.to_be_bytes());
            mvhd.extend_from_slice(&0x0100u16.to_be_bytes());
            mvhd.extend_from_slice(&[0u8; 10]);
            mvhd.extend_from_slice(&identity_matrix());
            mvhd.extend_from_slice(&[0u8; 24]);
            mvhd.extend_from_slice(&(tracks.len() as u32 + 1).to_be_bytes());
            let mut moov_body = mp4_full_box(b"mvhd", 0, 0, &mvhd);
            moov_body.extend_from_slice(extra_moov);

            for (idx, ((hdlr_type, hdlr_name, track_kind, samples), offsets)) in tracks.iter().zip(all_offsets).enumerate() {
                let mut tkhd = Vec::new();
                tkhd.extend_from_slice(&0u32.to_be_bytes());
                tkhd.extend_from_slice(&0u32.to_be_bytes());
                tkhd.extend_from_slice(&(idx as u32 + 1).to_be_bytes());
                tkhd.extend_from_slice(&0u32.to_be_bytes());
                tkhd.extend_from_slice(&90_000u32.to_be_bytes());
                tkhd.extend_from_slice(&[0u8; 16]);
                tkhd.extend_from_slice(&identity_matrix());
                tkhd.extend_from_slice(&0u32.to_be_bytes());
                tkhd.extend_from_slice(&0u32.to_be_bytes());

                let mut mdhd = Vec::new();
                mdhd.extend_from_slice(&0u32.to_be_bytes());
                mdhd.extend_from_slice(&0u32.to_be_bytes());
                mdhd.extend_from_slice(&90_000u32.to_be_bytes());
                mdhd.extend_from_slice(&((samples.len() as u32) * 3003).to_be_bytes());
                mdhd.extend_from_slice(&0x55c4u16.to_be_bytes());
                mdhd.extend_from_slice(&0u16.to_be_bytes());

                let mut hdlr = Vec::new();
                hdlr.extend_from_slice(&0u32.to_be_bytes());
                hdlr.extend_from_slice(*hdlr_type);
                hdlr.extend_from_slice(&[0u8; 12]);
                hdlr.extend_from_slice(hdlr_name);

                let url_box = mp4_full_box(b"url ", 0, 1, &[]);
                let mut dref = Vec::new();
                dref.extend_from_slice(&1u32.to_be_bytes());
                dref.extend_from_slice(&url_box);
                let dinf = mp4_box(b"dinf", &mp4_full_box(b"dref", 0, 0, &dref));

                let stsd_entry = match track_kind {
                    TestTrackKind::Nyg1(nykh) => {
                        let mut body = vec![0u8; 8];
                        body[6..8].copy_from_slice(&1u16.to_be_bytes());
                        body.extend_from_slice(&build_nykh_box(nykh));
                        let entry = mp4_box(NYG1_FOURCC, &body);
                        assert_eq!(entry.len(), 40);
                        entry
                    }
                    TestTrackKind::RawStsd(fourcc) => {
                        let mut body = [0u8; 8];
                        body[6..8].copy_from_slice(&1u16.to_be_bytes());
                        mp4_box(fourcc, &body)
                    }
                };
                let mut stsd = Vec::new();
                stsd.extend_from_slice(&1u32.to_be_bytes());
                stsd.extend_from_slice(&stsd_entry);

                let mut stts = Vec::new();
                stts.extend_from_slice(&1u32.to_be_bytes());
                stts.extend_from_slice(&(samples.len() as u32).to_be_bytes());
                stts.extend_from_slice(&3003u32.to_be_bytes());

                let mut stsc = Vec::new();
                stsc.extend_from_slice(&1u32.to_be_bytes());
                stsc.extend_from_slice(&1u32.to_be_bytes());
                stsc.extend_from_slice(&(samples.len() as u32).to_be_bytes());
                stsc.extend_from_slice(&1u32.to_be_bytes());

                let mut stsz = Vec::new();
                stsz.extend_from_slice(&0u32.to_be_bytes());
                stsz.extend_from_slice(&(samples.len() as u32).to_be_bytes());
                for s in samples {
                    stsz.extend_from_slice(&(s.len() as u32).to_be_bytes());
                }

                let mut co64 = Vec::new();
                co64.extend_from_slice(&1u32.to_be_bytes());
                co64.extend_from_slice(&offsets[0].to_be_bytes());

                let mut stbl_body = Vec::new();
                stbl_body.extend_from_slice(&mp4_full_box(b"stsd", 0, 0, &stsd));
                stbl_body.extend_from_slice(&mp4_full_box(b"stts", 0, 0, &stts));
                stbl_body.extend_from_slice(&mp4_full_box(b"stsc", 0, 0, &stsc));
                stbl_body.extend_from_slice(&mp4_full_box(b"stsz", 0, 0, &stsz));
                stbl_body.extend_from_slice(&mp4_full_box(b"co64", 0, 0, &co64));

                let mut minf_body = mp4_full_box(b"nmhd", 0, 0, &[]);
                minf_body.extend_from_slice(&dinf);
                minf_body.extend_from_slice(&mp4_box(b"stbl", &stbl_body));

                let mut mdia_body = mp4_full_box(b"mdhd", 0, 0, &mdhd);
                mdia_body.extend_from_slice(&mp4_full_box(b"hdlr", 0, 0, &hdlr));
                mdia_body.extend_from_slice(&mp4_box(b"minf", &minf_body));

                let mut trak_body = mp4_full_box(b"tkhd", 0, 3, &tkhd);
                trak_body.extend_from_slice(&mp4_box(b"mdia", &mdia_body));
                moov_body.extend_from_slice(&mp4_box(b"trak", &trak_body));
            }
            mp4_box(b"moov", &moov_body)
        };

        let zero_offsets: Vec<Vec<u64>> = tracks.iter().map(|_| vec![0u64]).collect();
        let moov_len = build_moov(&zero_offsets).len();
        let mdat_data_start = (ftyp.len() + moov_len + 8) as u64;

        let mut mdat_body = Vec::new();
        let mut real_offsets = Vec::with_capacity(tracks.len());
        for (_, _, _, samples) in tracks {
            real_offsets.push(vec![mdat_data_start + mdat_body.len() as u64]);
            for s in samples {
                mdat_body.extend_from_slice(s);
            }
        }

        let moov = build_moov(&real_offsets);
        let mdat = mp4_box(b"mdat", &mdat_body);
        let mut mp4 = Vec::with_capacity(ftyp.len() + moov.len() + mdat.len());
        mp4.extend_from_slice(&ftyp);
        mp4.extend_from_slice(&moov);
        mp4.extend_from_slice(&mdat);
        mp4
    }

    fn sample_ny_messages() -> Vec<NyMain> {
        let header = NyHeader {
            camera: Some(NyCamera {
                camera_brand: "Panasonic".into(),
                camera_model: "DC-S5".into(),
                firmware_version: Some("2.9".into()),
                lens_brand: "Panasonic".into(),
                lens_model: "LUMIX S 20-60/F3.5-5.6".into(),
                pixel_pitch_x_nm: 5933,
                pixel_pitch_y_nm: 5933,
                sensor_pixel_width: 6000,
                sensor_pixel_height: 4000,
                crop_factor: Some(1.0),
                imu_orientation: Some("XYZ".into()),
                additional_data: Some(r#"{"source":"CamCore nyg1 v1.0 VCL"}"#.into()),
            }),
            clip: Some(NyClip {
                frame_width: 3328,
                frame_height: 2496,
                duration_us: 66_733.333,
                record_frame_rate: 29.97003,
                sensor_frame_rate: 29.97003,
                file_frame_rate: 29.97003,
                rotation_degrees: 0,
                imu_sample_rate: 500,
                color_profile: Some("V-Log".into()),
                pixel_aspect_ratio: 4.0 / 3.0,
                frame_readout_time_us: 21_500.0,
            }),
        };
        let make_frame = |idx: u32, start_us: f64| NyFrame {
            start_timestamp_us: start_us,
            end_timestamp_us: start_us + 21_500.0,
            frame_number: idx + 1,
            iso: Some(640),
            exposure_time_us: Some(16_666.0),
            white_balance_kelvin: Some(5600),
            digital_zoom_ratio: None,
            shutter_speed_numerator: Some(1),
            shutter_speed_denominator: Some(60),
            crop_x: Some(0.0),
            crop_y: Some(0.0),
            crop_width: Some(6000.0),
            crop_height: Some(4000.0),
            lens: vec![NyLens {
                camera_intrinsic_matrix: vec![2241.0, 0.0, 1664.0, 0.0, 1680.75, 1248.0, 0.0, 0.0, 1.0],
                focal_length_mm: Some(24.0),
                f_number: Some(4.0),
                no_distortion: Some(Vec::new()),
                ldc_lut_q13: Vec::new(),
            }],
            imu: vec![
                NyImu {
                    sample_timestamp_us: Some(start_us + 1000.0),
                    gyroscope_x: 1.25 + idx as f32,
                    gyroscope_y: -0.75,
                    gyroscope_z: 0.5,
                    accelerometer_x: 0.01,
                    accelerometer_y: -0.02,
                    accelerometer_z: 9.81,
                },
                NyImu {
                    sample_timestamp_us: Some(start_us + 3000.0),
                    gyroscope_x: 1.5 + idx as f32,
                    gyroscope_y: -0.5,
                    gyroscope_z: 0.25,
                    accelerometer_x: 0.02,
                    accelerometer_y: -0.01,
                    accelerometer_z: 9.80,
                },
            ],
            ois: vec![NyOis {
                sample_timestamp_us: Some(start_us + 1000.0),
                shift_x_nm: 12_000.0,
                shift_y_nm: -8_500.0,
            }],
            ibis: vec![NyIbis {
                sample_timestamp_us: Some(start_us + 1000.0),
                shift_x_nm: 150_000.0,
                shift_y_nm: -90_000.0,
                roll_angle_degrees: 0.35,
            }],
            estab_flags: None,
            estab_in_w: None,
            estab_in_h: None,
            estab_out_w: None,
            estab_out_h: None,
        };

        vec![
            NyMain {
                format_tag: NYG1_FORMAT_TAG.into(),
                schema_version: NYG1_SCHEMA_VERSION,
                header: Some(header),
                frame: Some(make_frame(0, 0.0)),
            },
            NyMain {
                format_tag: NYG1_FORMAT_TAG.into(),
                schema_version: NYG1_SCHEMA_VERSION,
                header: None,
                frame: Some(make_frame(1, 33_366.667)),
            },
        ]
    }

    #[test]
    fn crc32_matches_ieee_802_3_vector() {
        assert_eq!(crc32_ieee(b"123456789"), 0xCBF4_3926);
    }

    #[test]
    fn keystream_matches_locked_wire_vectors() {
        let nonce: [u8; 8] = [0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef];

        let mut buf0 = [0u8; 20];
        nyg1_xor_keystream(&mut buf0, &nonce, 0);
        let expected0: [u8; 20] = [
            0x9e, 0xb7, 0xdc, 0xcf, 0x73, 0xfe, 0xee, 0xbc,
            0x0f, 0xc4, 0x9d, 0xb2, 0xfe, 0x8b, 0x47, 0x20,
            0x9a, 0x5a, 0x77, 0x6f,
        ];
        assert_eq!(buf0, expected0);
        // Self-inverse property
        nyg1_xor_keystream(&mut buf0, &nonce, 0);
        assert_eq!(buf0, [0u8; 20]);

        let mut buf1 = [0u8; 16];
        nyg1_xor_keystream(&mut buf1, &nonce, 1);
        let expected1: [u8; 16] = [
            0x88, 0xce, 0xac, 0xe4, 0xd5, 0x72, 0xfe, 0xb5,
            0xa0, 0x33, 0xf2, 0x64, 0xb0, 0xa4, 0xdc, 0xed,
        ];
        assert_eq!(buf1, expected1);
    }

    #[test]
    fn nyg1_mp4_roundtrip_beats_panasonic_and_rejects_upstream_gyroflow_proto() {
        let nykh = NykhHeader {
            version: 1,
            flags: 0x000F, // obfuscated | has_ibis | has_ois | vcl_lock
            imu_sample_rate_hz: 500,
            reserved: 0,
            clip_nonce: [0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef],
        };
        let packets: Vec<Vec<u8>> = sample_ny_messages()
            .iter()
            .enumerate()
            .map(|(i, m)| encode_nyg1_envelope(&nykh, i as u32, m))
            .collect();
        let mp4 = build_test_mp4(
            b"pana",
            &[(b"meta", b"NiYienTelemetry\0", TestTrackKind::Nyg1(&nykh), packets)],
            b"",
        );

        // Official upstream GyroflowProtobuf MUST NOT detect nyg1 MP4s.
        assert!(
            GyroflowProtobuf::detect(&mp4, "P1004835.MP4", &crate::InputOptions::default()).is_none(),
            "GyroflowProtobuf must return None on nyg1 MP4"
        );
        assert!(memmem::find(&mp4, b"GyroflowProtobuf").is_none());
        assert!(memmem::find(&mp4, b"gyrf").is_none());

        // NiYien telemetry-parser decodes it natively via Input::from_stream.
        let size = mp4.len();
        let mut cursor = Cursor::new(mp4);
        let input = crate::Input::from_stream(&mut cursor, size, "P1004835.MP4", |_| (), Arc::new(AtomicBool::new(false))).unwrap();

        assert_eq!(input.parser_name(), "NiYienTelemetry");
        assert_eq!(input.camera_type(), "Panasonic");
        assert_eq!(input.camera_model().map(|s| s.as_str()), Some("DC-S5"));
        assert!(input.has_accurate_timestamps());
        assert_eq!(input.frame_readout_time(), Some(21.5));

        let samples = input.samples.as_ref().unwrap();
        assert_eq!(samples.len(), 2);

        let tags0 = samples[0].tag_map.as_ref().unwrap();
        let gyro0 = (tags0[&GroupId::Gyroscope].get_t(TagId::Data) as Option<&Vec<TimeVector3<f64>>>).unwrap();
        assert_eq!(gyro0.len(), 2);
        assert!((gyro0[0].t - 0.001).abs() < 1e-9);
        assert!((gyro0[0].x - 1.25).abs() < 1e-6);
        assert!((gyro0[0].y + 0.75).abs() < 1e-6);
        assert!((gyro0[0].z - 0.5).abs() < 1e-6);

        let acc0 = (tags0[&GroupId::Accelerometer].get_t(TagId::Data) as Option<&Vec<TimeVector3<f64>>>).unwrap();
        assert_eq!(acc0.len(), 2);
        assert!((acc0[0].z - 9.81).abs() < 1e-5);

        let ibis0 = (tags0[&GroupId::IBIS].get_t(TagId::Data) as Option<&Vec<TimeVector3<i32>>>).unwrap();
        assert_eq!((ibis0[0].x, ibis0[0].y), (-150_000, 90_000));
        let roll0 = (tags0[&GroupId::IBIS].get_t(TagId::Data2) as Option<&Vec<TimeVector3<i32>>>).unwrap();
        assert_eq!(roll0[0].z, 350);

        let ois0 = (tags0[&GroupId::LensOSS].get_t(TagId::Data) as Option<&Vec<TimeVector3<i32>>>).unwrap();
        assert_eq!((ois0[0].x, ois0[0].y), (12_000, -8_500));

        let lens0 = &tags0[&GroupId::Lens];
        assert_eq!(lens0.get_t(TagId::FocalLength) as Option<&f32>, Some(&24.0));
        assert_eq!(lens0.get_t(TagId::IrisFStop) as Option<&f32>, Some(&4.0));
        assert_eq!(lens0.get_t(TagId::PixelFocalLength) as Option<&(f32, f32)>, Some(&(2241.0, 1680.75)));
        assert_eq!(lens0.get_t(TagId::DistortionModel) as Option<&String>, Some(&"opencv_fisheye".to_string()));
        assert!(lens0.contains_key(&TagId::Data), "expected synthesized lens profile when no_distortion is present");

        let imu_norm = util::normalized_imu_interpolated(&input, None).unwrap();
        assert_eq!(imu_norm.len(), 4);
    }

    #[test]
    fn standard_official_gyrf_proto_mp4_still_decodes_as_gyroflow_protobuf() {
        let header = gyroflow_proto::Header {
            camera: Some(gyroflow_proto::header::CameraMetadata {
                camera_brand: "Panasonic".into(),
                camera_model: "DC-S5".into(),
                imu_orientation: Some("XYZ".into()),
                ..Default::default()
            }),
            clip: Some(gyroflow_proto::header::ClipMetadata {
                frame_width: 3840,
                frame_height: 2160,
                duration_us: 33_366.667,
                record_frame_rate: 29.97003,
                file_frame_rate: 29.97003,
                imu_sample_rate: 500,
                frame_readout_time_us: 21_500.0,
                ..Default::default()
            }),
        };
        let pkt = gyroflow_proto::Main {
            magic_string: "GyroflowProtobuf".into(),
            protocol_version: 1,
            header: Some(header),
            frame: Some(gyroflow_proto::FrameMetadata {
                start_timestamp_us: 0.0,
                end_timestamp_us: 21_500.0,
                frame_number: 1,
                imu: vec![gyroflow_proto::ImuData {
                    sample_timestamp_us: Some(1000.0),
                    gyroscope_x: 2.5,
                    accelerometer_z: 9.81,
                    ..Default::default()
                }],
                ..Default::default()
            }),
        }.encode_to_vec();

        let mp4 = build_test_mp4(
            b"pana",
            &[(b"meta", b"GyroflowTelemetry\0", TestTrackKind::RawStsd(b"gyrf"), vec![pkt])],
            b"",
        );

        assert!(NiYienTelemetry::detect(&mp4, "standard_gyrf.MP4", &crate::InputOptions::default()).is_none());
        assert!(GyroflowProtobuf::detect(&mp4, "standard_gyrf.MP4", &crate::InputOptions::default()).is_some());

        let size = mp4.len();
        let mut cursor = Cursor::new(mp4);
        let input = crate::Input::from_stream(&mut cursor, size, "standard_gyrf.MP4", |_| (), Arc::new(AtomicBool::new(false))).unwrap();
        assert_eq!(input.parser_name(), "GyroflowProtobuf");
        assert_eq!(input.camera_type(), "Panasonic");
        assert_eq!(input.camera_model().map(|s| s.as_str()), Some("DC-S5"));
        assert_eq!(input.samples.as_ref().unwrap().len(), 1);
    }

    #[test]
    fn one_bit_corruption_fails_crc32_cleanly_without_panic() {
        let nykh = NykhHeader {
            version: 1,
            flags: 0x0001,
            imu_sample_rate_hz: 500,
            reserved: 0,
            clip_nonce: [0x10, 0x20, 0x30, 0x40, 0x50, 0x60, 0x70, 0x80],
        };
        let msgs = sample_ny_messages();
        let pkt0 = encode_nyg1_envelope(&nykh, 0, &msgs[0]);
        assert!(decode_nyg1_frame_packet(&pkt0, &nykh).is_ok());

        // Flip every byte position across envelope header, transformed payload, and trailing CRC32.
        for flip_pos in [0, 4, 8, 12, pkt0.len() / 2, pkt0.len() - 1] {
            let mut bad = pkt0.clone();
            bad[flip_pos] ^= 0x01;
            let err = decode_nyg1_frame_packet(&bad, &nykh).unwrap_err();
            assert_eq!(err.kind(), ErrorKind::InvalidData);
        }

        // Truncated packet must also fail cleanly.
        assert!(decode_nyg1_frame_packet(&pkt0[..15], &nykh).is_err());

        // Single-frame MP4 with 1-bit payload corruption must fail parse() cleanly.
        let mut bad_pkt = pkt0.clone();
        bad_pkt[16] ^= 0x04;
        let bad_mp4 = build_test_mp4(
            b"isom",
            &[(b"meta", b"NiYienTelemetry\0", TestTrackKind::Nyg1(&nykh), vec![bad_pkt])],
            b"",
        );
        let mut parser = NiYienTelemetry::detect(&bad_mp4, "corrupt.MP4", &crate::InputOptions::default()).unwrap();
        let size = bad_mp4.len();
        let res = parser.parse(&mut Cursor::new(bad_mp4), size, |_| (), Arc::new(AtomicBool::new(false)), crate::InputOptions::default());
        assert!(res.is_err());

        // Two-frame MP4 where frame 1 has 1-bit corruption skips frame 1 cleanly and keeps frame 0.
        let mut bad_pkt1 = encode_nyg1_envelope(&nykh, 1, &msgs[1]);
        bad_pkt1[14] ^= 0x80;
        let partial_mp4 = build_test_mp4(
            b"isom",
            &[(b"meta", b"NiYienTelemetry\0", TestTrackKind::Nyg1(&nykh), vec![pkt0, bad_pkt1])],
            b"",
        );
        let size = partial_mp4.len();
        let mut parser = NiYienTelemetry::detect(&partial_mp4, "partial.MP4", &crate::InputOptions::default()).unwrap();
        let samples = parser.parse(&mut Cursor::new(partial_mp4), size, |_| (), Arc::new(AtomicBool::new(false)), crate::InputOptions::default()).unwrap();
        assert_eq!(samples.len(), 1);
    }

    #[test]
    fn nyg1_skips_preceding_non_nyg1_metadata_track_and_rejects_stray_bytes() {
        let nykh = NykhHeader {
            version: 1,
            flags: 0x0001,
            imu_sample_rate_hz: 500,
            reserved: 0,
            clip_nonce: [0xaa, 0xbb, 0xcc, 0xdd, 0x11, 0x22, 0x33, 0x44],
        };
        let packets: Vec<Vec<u8>> = sample_ny_messages()
            .iter()
            .enumerate()
            .map(|(i, m)| encode_nyg1_envelope(&nykh, i as u32, m))
            .collect();
        let non_nyg_track = vec![b"OTHER_META_0".to_vec(), b"OTHER_META_1".to_vec()];
        let mp4 = build_test_mp4(
            b"isom",
            &[
                (b"meta", b"OtherMeta\0", TestTrackKind::RawStsd(b"mebx"), non_nyg_track),
                (b"meta", b"NiYienTelemetry\0", TestTrackKind::Nyg1(&nykh), packets),
            ],
            b"",
        );
        let size = mp4.len();
        let mut cursor = Cursor::new(mp4);
        let input = crate::Input::from_stream(&mut cursor, size, "multi_meta.MP4", |_| (), Arc::new(AtomicBool::new(false))).unwrap();
        assert_eq!(input.parser_name(), "NiYienTelemetry");
        assert_eq!(input.samples.as_ref().unwrap().len(), 2);

        // Stray nyg1+nykh bytes inside udta (not inside a real stsd metadata track) must not parse.
        let mut fake_entry = vec![0u8; 8];
        fake_entry[6..8].copy_from_slice(&1u16.to_be_bytes());
        fake_entry.extend_from_slice(&build_nykh_box(&nykh));
        let stray_udta = mp4_box(b"udta", &mp4_box(NYG1_FOURCC, &fake_entry));
        let stray_mp4 = build_test_mp4(b"isom", &[], &stray_udta);
        let size = stray_mp4.len();
        let mut parser = NiYienTelemetry::detect(&stray_mp4, "stray.MP4", &crate::InputOptions::default()).unwrap();
        assert!(parser.parse(&mut Cursor::new(stray_mp4), size, |_| (), Arc::new(AtomicBool::new(false)), crate::InputOptions::default()).is_err());
    }

    #[test]
    fn golden_camera_encoded_nyg1_ibis_mp4_roundtrip_and_corruption() {
        let fixture = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/nyg1_dcs5_ibis.mp4");
        let bytes = std::fs::read(&fixture).expect("read golden nyg1_dcs5_ibis.mp4");
        assert_eq!(bytes.len(), 52_312);

        // Confirm zero upstream Gyroflow Protobuf signatures appear anywhere in the camera MP4.
        assert!(memmem::find(&bytes, b"GyroflowProtobuf").is_none());
        assert!(memmem::find(&bytes, b"GyroflowTelemetry").is_none());
        assert!(memmem::find(&bytes, b"gyrf").is_none());
        assert!(
            GyroflowProtobuf::detect(&bytes, &fixture, &crate::InputOptions::default()).is_none(),
            "Upstream GyroflowProtobuf must not detect camera-encoded nyg1 MP4"
        );

        let size = bytes.len();
        let mut cursor = Cursor::new(bytes.clone());
        let input = crate::Input::from_stream(&mut cursor, size, &fixture, |_| (), Arc::new(AtomicBool::new(false))).unwrap();

        assert_eq!(input.parser_name(), "NiYienTelemetry");
        assert_eq!(input.camera_type(), "Panasonic");
        assert_eq!(input.camera_model().map(|s| s.as_str()), Some("DC-S5"));
        assert!(input.has_accurate_timestamps());
        let readout_ms = input.frame_readout_time().expect("frame readout time");
        assert!((readout_ms - 44.0).abs() < 1e-6, "unexpected DC-S5 readout_ms={readout_ms}");

        let samples = input.samples.as_ref().unwrap();
        assert_eq!(samples.len(), 85);

        let mut total_gyro = 0usize;
        let mut total_acc = 0usize;
        let mut total_ibis = 0usize;
        let mut total_ois = 0usize;
        let mut prev_ts = -1.0_f64;

        for (i, s) in samples.iter().enumerate() {
            assert_eq!(s.sample_index, i as u64);
            assert!(s.timestamp_ms > prev_ts, "non-monotonic timestamp at frame {i}");
            prev_ts = s.timestamp_ms;

            let tags = s.tag_map.as_ref().expect("frame tag_map");
            if let Some(g) = tags.get(&GroupId::Gyroscope) {
                let data = (g.get_t(TagId::Data) as Option<&Vec<TimeVector3<f64>>>).unwrap();
                total_gyro += data.len();
                assert_eq!(g.get_t(TagId::Unit) as Option<&String>, Some(&"deg/s".to_string()));
                assert_eq!(g.get_t(TagId::Orientation) as Option<&String>, Some(&"XYZ".to_string()));
                for v in data {
                    assert!(v.t.is_finite() && v.x.is_finite() && v.y.is_finite() && v.z.is_finite());
                }
            }
            if let Some(a) = tags.get(&GroupId::Accelerometer) {
                let data = (a.get_t(TagId::Data) as Option<&Vec<TimeVector3<f64>>>).unwrap();
                total_acc += data.len();
                assert_eq!(a.get_t(TagId::Unit) as Option<&String>, Some(&"m/s²".to_string()));
            }
            if let Some(ib) = tags.get(&GroupId::IBIS) {
                let data = (ib.get_t(TagId::Data) as Option<&Vec<TimeVector3<i32>>>).unwrap();
                let roll = (ib.get_t(TagId::Data2) as Option<&Vec<TimeVector3<i32>>>).unwrap();
                assert_eq!(data.len(), roll.len());
                total_ibis += data.len();
            }
            if let Some(oi) = tags.get(&GroupId::LensOSS) {
                let data = (oi.get_t(TagId::Data) as Option<&Vec<TimeVector3<i32>>>).unwrap();
                total_ois += data.len();
            }
        }

        assert_eq!(total_gyro, 630, "expected exact 630 IMU gyro samples from real DC-S5 P1004835.GYR");
        assert_eq!(total_acc, 630);
        assert!(total_ibis > 0, "expected IBIS samples in nyg1_dcs5_ibis.mp4");
        assert_eq!(total_ois, 0, "expected zero OIS samples in non-OIS lens clip");

        let tags0 = samples[0].tag_map.as_ref().unwrap();
        let imager0 = &tags0[&GroupId::Imager];
        assert_eq!(imager0.get_t(TagId::PixelPitch) as Option<&(u32, u32)>, Some(&(5933, 5933)));
        assert_eq!(imager0.get_t(TagId::SensorSizePixels) as Option<&(u32, u32)>, Some(&(6000, 4000)));
        assert_eq!(imager0.get_t(TagId::Custom("FrameSize".into())) as Option<&(u32, u32)>, Some(&(3328, 2496)));
        assert!((imager0.get_t(TagId::ExposureTime) as Option<&f64>).is_some());
        assert!((imager0.get_t(TagId::FrameReadoutTime) as Option<&f64>).is_some());

        let lens0 = &tags0[&GroupId::Lens];
        let focal = *(lens0.get_t(TagId::FocalLength) as Option<&f32>).expect("focal length");
        assert!(focal > 10.0 && focal < 200.0, "unexpected focal length {focal}");
        assert!((lens0.get_t(TagId::PixelFocalLength) as Option<&(f32, f32)>).is_some());

        let meta0 = (tags0[&GroupId::Default].get_t(TagId::Metadata) as Option<&serde_json::Value>).expect("additional_data JSON");
        assert!(meta0["source"].as_str().unwrap_or_default().contains("nyg1"), "unexpected source metadata: {meta0}");

        let norm_imu = util::normalized_imu_interpolated(&input, None).unwrap();
        assert!(!norm_imu.is_empty());

        // Flip 1 bit inside a real NYG1 frame payload (frame 10) in the golden MP4 and verify
        // CRC32 cleanly rejects that single corrupted packet without panicking.
        let mut corrupted = bytes.clone();
        let mut nyg_offsets = memmem::find_iter(&bytes, NYG1_PACKET_MAGIC);
        let frame10_off = nyg_offsets.nth(10).expect("frame 10 NYG1 magic offset");
        corrupted[frame10_off + 20] ^= 0x01;
        let mut parser = NiYienTelemetry::detect(&corrupted, &fixture, &crate::InputOptions::default()).unwrap();
        let clean_samples = parser
            .parse(&mut Cursor::new(corrupted), size, |_| (), Arc::new(AtomicBool::new(false)), crate::InputOptions::default())
            .unwrap();
        assert_eq!(clean_samples.len(), 84, "corrupted frame 10 must be rejected by CRC32 cleanly");
        assert!(clean_samples.iter().all(|s| s.sample_index != 10));
    }

    #[test]
    fn golden_camera_encoded_nyg1_ibis_ois_mp4_roundtrip() {
        let fixture = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/nyg1_dcs5_ibis_ois.mp4");
        let bytes = std::fs::read(&fixture).expect("read golden nyg1_dcs5_ibis_ois.mp4");
        assert_eq!(bytes.len(), 66_084);
        assert!(GyroflowProtobuf::detect(&bytes, &fixture, &crate::InputOptions::default()).is_none());

        let size = bytes.len();
        let mut cursor = Cursor::new(bytes);
        let input = crate::Input::from_stream(&mut cursor, size, &fixture, |_| (), Arc::new(AtomicBool::new(false))).unwrap();

        assert_eq!(input.parser_name(), "NiYienTelemetry");
        assert_eq!(input.camera_type(), "Panasonic");
        assert_eq!(input.camera_model().map(|s| s.as_str()), Some("DC-S5"));

        let samples = input.samples.as_ref().unwrap();
        assert_eq!(samples.len(), 85);

        let mut total_ois = 0usize;
        let mut total_ibis = 0usize;
        for s in samples {
            let tags = s.tag_map.as_ref().unwrap();
            if let Some(ib) = tags.get(&GroupId::IBIS) {
                total_ibis += (ib.get_t(TagId::Data) as Option<&Vec<TimeVector3<i32>>>).unwrap().len();
            }
            if let Some(oi) = tags.get(&GroupId::LensOSS) {
                let data = (oi.get_t(TagId::Data) as Option<&Vec<TimeVector3<i32>>>).unwrap();
                total_ois += data.len();
                for pt in data {
                    assert_eq!(pt.x, 12_000, "expected exact OIS X = +12000 nm");
                    assert_eq!(pt.y, -8_500, "expected exact OIS Y = -8500 nm");
                }
            }
        }
        assert!(total_ibis > 0);
        assert!(total_ois > 0, "expected OIS samples in nyg1_dcs5_ibis_ois.mp4");
        assert_eq!(total_ois, total_ibis, "OIS and IBIS share identical frame-relative sampling cadence");
    }

    #[test]
    fn golden_camera_encoded_nyg1_lut_estab_mp4_roundtrip() {
        let fixture = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/nyg1_dcs5_lut_estab.mp4");
        let bytes = std::fs::read(&fixture).expect("read golden nyg1_dcs5_lut_estab.mp4");
        assert_eq!(bytes.len(), 56_997);

        // Upstream GyroflowProtobuf must never recognize camera-encoded nyg1 MP4s.
        assert!(memmem::find(&bytes, b"GyroflowProtobuf").is_none());
        assert!(memmem::find(&bytes, b"GyroflowTelemetry").is_none());
        assert!(memmem::find(&bytes, b"gyrf").is_none());
        assert!(
            GyroflowProtobuf::detect(&bytes, &fixture, &crate::InputOptions::default()).is_none(),
            "Upstream GyroflowProtobuf must not detect nyg1_dcs5_lut_estab.mp4"
        );

        // Verify per-frame additive wire fields across all 85 camera-encoded packets:
        // frames 0..16: 20mm barrel (lut_17[8] == 7676, estab_flags == 3)
        // frames 16..85: 60mm pincushion (lut_17[8] == 8268, estab_flags == 1)
        let size = bytes.len();
        let mut raw_cursor = Cursor::new(bytes.as_slice());
        let tracks = find_nyg1_tracks_in_stream(&mut raw_cursor, size).unwrap();
        assert_eq!(tracks.len(), 1);
        let nykh = tracks[0].1;

        let mut decoded_frames = Vec::new();
        util::get_track_samples(
            &mut raw_cursor,
            size,
            mp4parse::TrackType::Metadata,
            false,
            None,
            |_info, data, _off, _vmd| {
                if data.starts_with(NYG1_PACKET_MAGIC) {
                    let (fidx, ny) = decode_nyg1_frame_packet(data, &nykh)
                        .expect("camera-encoded NYG1 packet must decode with valid CRC32");
                    decoded_frames.push((fidx, ny));
                }
            },
            Arc::new(AtomicBool::new(false)),
        ).unwrap();
        assert_eq!(decoded_frames.len(), 85);

        let expected_20mm_lut: Vec<u32> = vec![
            7484, 7490, 7501, 7517, 7539, 7566, 7598, 7635, 7676,
            7722, 7773, 7828, 7888, 7953, 8022, 8096, 8175,
        ];
        for (idx, (fidx, ny)) in decoded_frames.iter().enumerate() {
            assert_eq!(*fidx, idx as u32);
            let fr = ny.frame.as_ref().expect("NyFrame");
            assert_eq!(fr.lens.len(), 1);
            let lens = &fr.lens[0];
            assert_eq!(lens.ldc_lut_q13.len(), 17, "expected 17 Q13 LDC LUT entries at frame {idx}");
            assert_eq!(fr.estab_in_w, Some(6000));
            assert_eq!(fr.estab_in_h, Some(3368));
            assert_eq!(fr.estab_out_w, Some(5456));
            assert_eq!(fr.estab_out_h, Some(3068));

            let focal_mm = lens.focal_length_mm.expect("focal_length_mm");
            let fx = lens.camera_intrinsic_matrix[0];
            if idx < 16 {
                assert_eq!(lens.ldc_lut_q13, expected_20mm_lut, "unexpected 20mm LUT at frame {idx}");
                assert_eq!(lens.ldc_lut_q13[8], 7676);
                assert_eq!(fr.estab_flags, Some(3));
                assert!((focal_mm - 21.443).abs() < 0.01, "unexpected 20mm effective focal {focal_mm}");
                assert!((fx - 1156.56).abs() < 0.2, "unexpected 20mm fx {fx}");
            } else {
                assert_eq!(lens.ldc_lut_q13[8], 8268, "unexpected 60mm lut[8] at frame {idx}");
                assert_eq!(fr.estab_flags, Some(1));
                assert!(focal_mm > 50.0 && focal_mm < 65.0, "unexpected 60mm effective focal {focal_mm}");
                assert!(fx > 2800.0 && fx < 3600.0, "unexpected 60mm fx {fx}");
            }
        }

        // Verify full Input::from_stream parse exposes compact diagnostics and dynamic per-frame lens tags.
        let mut cursor = Cursor::new(bytes);
        let input = crate::Input::from_stream(&mut cursor, size, &fixture, |_| (), Arc::new(AtomicBool::new(false))).unwrap();
        assert_eq!(input.parser_name(), "NiYienTelemetry");
        assert_eq!(input.camera_type(), "Panasonic");
        assert_eq!(input.camera_model().map(|s| s.as_str()), Some("DC-S5"));
        assert!(input.has_accurate_timestamps());

        let samples = input.samples.as_ref().unwrap();
        assert_eq!(samples.len(), 85);

        let tags0 = samples[0].tag_map.as_ref().unwrap();
        let meta0 = (tags0[&GroupId::Default].get_t(TagId::Metadata) as Option<&serde_json::Value>)
            .expect("additional_data JSON metadata");
        assert_eq!(meta0["source"].as_str(), Some("CamCore nyg1 v1.0"));
        let lut0: Vec<u32> = meta0["nyg1_ldc_lut_q13"]
            .as_array()
            .expect("nyg1_ldc_lut_q13")
            .iter()
            .map(|v| v.as_u64().unwrap() as u32)
            .collect();
        assert_eq!(lut0, expected_20mm_lut);
        assert_eq!(
            meta0["nyg1_estab"],
            serde_json::json!({ "flags": 3, "in_w": 6000, "in_h": 3368, "out_w": 5456, "out_h": 3068 })
        );

        let lens0 = &tags0[&GroupId::Lens];
        let fl0 = *(lens0.get_t(TagId::FocalLength) as Option<&f32>).unwrap();
        let px0 = *(lens0.get_t(TagId::PixelFocalLength) as Option<&(f32, f32)>).unwrap();
        assert!((fl0 - 21.443).abs() < 0.01);
        assert!((px0.0 - 1156.56).abs() < 0.2);

        let lens16 = &samples[16].tag_map.as_ref().unwrap()[&GroupId::Lens];
        let fl16 = *(lens16.get_t(TagId::FocalLength) as Option<&f32>).unwrap();
        let px16 = *(lens16.get_t(TagId::PixelFocalLength) as Option<&(f32, f32)>).unwrap();
        assert!(fl16 > 50.0 && fl16 < 65.0);
        assert!(px16.0 > 2800.0 && px16.0 < 3600.0);
    }

    fn encode_pb_varint(out: &mut Vec<u8>, mut val: u64) {
        loop {
            let mut byte = (val & 0x7F) as u8;
            val >>= 7;
            if val != 0 {
                byte |= 0x80;
            }
            out.push(byte);
            if val == 0 {
                break;
            }
        }
    }

    #[test]
    fn nyg1_additive_ldc_lut_and_estab_fields_roundtrip() {
        let nykh = NykhHeader {
            version: 1,
            flags: 0x000F,
            imu_sample_rate_hz: 500,
            reserved: 0,
            clip_nonce: [0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88],
        };
        let expected_lut: Vec<u32> = vec![
            8192, 8110, 8041, 7982, 7928, 7879, 7833, 7791, 7752,
            7714, 7676, 7640, 7604, 7569, 7535, 7500, 7465,
        ];

        let mut msgs = sample_ny_messages();
        for msg in &mut msgs {
            let frame = msg.frame.as_mut().unwrap();
            frame.lens[0].ldc_lut_q13 = expected_lut.clone();
            frame.estab_flags = Some(0b101);
            frame.estab_in_w = Some(6000);
            frame.estab_in_h = Some(3368);
            frame.estab_out_w = Some(5456);
            frame.estab_out_h = Some(3064);
        }

        // Verify exact protobuf wire tags match the locked camera encoder contract:
        // NyLens tag 9 (packed varint: key 0x4A) and NyFrame tags 48..=52 (varint: keys 0x180..=0x1A0).
        let mut raw_lens_packed = Vec::new();
        let mut packed_lut = Vec::new();
        for &v in &expected_lut {
            encode_pb_varint(&mut packed_lut, v as u64);
        }
        encode_pb_varint(&mut raw_lens_packed, (9 << 3) | 2);
        encode_pb_varint(&mut raw_lens_packed, packed_lut.len() as u64);
        raw_lens_packed.extend_from_slice(&packed_lut);
        let decoded_packed = NyLens::decode(raw_lens_packed.as_slice()).unwrap();
        assert_eq!(decoded_packed.ldc_lut_q13, expected_lut);

        // Also confirm unpacked repeated varint wire encoding (key 0x48) decodes identically.
        let mut raw_lens_unpacked = Vec::new();
        for &v in &expected_lut {
            encode_pb_varint(&mut raw_lens_unpacked, (9 << 3) | 0);
            encode_pb_varint(&mut raw_lens_unpacked, v as u64);
        }
        let decoded_unpacked = NyLens::decode(raw_lens_unpacked.as_slice()).unwrap();
        assert_eq!(decoded_unpacked.ldc_lut_q13, expected_lut);

        // Verify raw wire tags 48..=52 on NyFrame decode directly to estab_* fields.
        let mut raw_frame = Vec::new();
        for (tag, val) in [(48u64, 5u64), (49, 6000), (50, 3368), (51, 5456), (52, 3064)] {
            encode_pb_varint(&mut raw_frame, (tag << 3) | 0);
            encode_pb_varint(&mut raw_frame, val);
        }
        let decoded_frame = NyFrame::decode(raw_frame.as_slice()).unwrap();
        assert_eq!(decoded_frame.estab_flags, Some(5));
        assert_eq!(decoded_frame.estab_in_w, Some(6000));
        assert_eq!(decoded_frame.estab_in_h, Some(3368));
        assert_eq!(decoded_frame.estab_out_w, Some(5456));
        assert_eq!(decoded_frame.estab_out_h, Some(3064));

        // Packet-level envelope roundtrip preserves all additive fields verbatim.
        let packets: Vec<Vec<u8>> = msgs
            .iter()
            .enumerate()
            .map(|(i, m)| encode_nyg1_envelope(&nykh, i as u32, m))
            .collect();
        let (idx0, decoded0) = decode_nyg1_frame_packet(&packets[0], &nykh).unwrap();
        assert_eq!(idx0, 0);
        let f0 = decoded0.frame.as_ref().unwrap();
        assert_eq!(f0.lens[0].ldc_lut_q13, expected_lut);
        assert_eq!(f0.estab_flags, Some(5));
        assert_eq!(f0.estab_in_w, Some(6000));
        assert_eq!(f0.estab_in_h, Some(3368));
        assert_eq!(f0.estab_out_w, Some(5456));
        assert_eq!(f0.estab_out_h, Some(3064));

        // Full MP4 roundtrip via Input::from_stream exposes compact diagnostics in Metadata
        // without disrupting CameraIdentifier, Lens, Gyroscope, IBIS, or OIS tags.
        let mp4 = build_test_mp4(
            b"pana",
            &[(b"meta", b"NiYienTelemetry\0", TestTrackKind::Nyg1(&nykh), packets)],
            b"",
        );
        assert!(GyroflowProtobuf::detect(&mp4, "P1004900.MP4", &crate::InputOptions::default()).is_none());

        let size = mp4.len();
        let mut cursor = Cursor::new(mp4);
        let input = crate::Input::from_stream(&mut cursor, size, "P1004900.MP4", |_| (), Arc::new(AtomicBool::new(false))).unwrap();
        assert_eq!(input.parser_name(), "NiYienTelemetry");
        assert_eq!(input.camera_type(), "Panasonic");
        assert_eq!(input.camera_model().map(|s| s.as_str()), Some("DC-S5"));

        let samples = input.samples.as_ref().unwrap();
        assert_eq!(samples.len(), 2);
        let tags0 = samples[0].tag_map.as_ref().unwrap();

        let meta0 = (tags0[&GroupId::Default].get_t(TagId::Metadata) as Option<&serde_json::Value>)
            .expect("additional_data JSON metadata");
        assert_eq!(meta0["source"].as_str(), Some("CamCore nyg1 v1.0 VCL"));
        let got_lut: Vec<u32> = meta0["nyg1_ldc_lut_q13"]
            .as_array()
            .expect("nyg1_ldc_lut_q13 array")
            .iter()
            .map(|v| v.as_u64().unwrap() as u32)
            .collect();
        assert_eq!(got_lut, expected_lut);
        assert_eq!(meta0["nyg1_estab"]["flags"].as_u64(), Some(5));
        assert_eq!(meta0["nyg1_estab"]["in_w"].as_u64(), Some(6000));
        assert_eq!(meta0["nyg1_estab"]["in_h"].as_u64(), Some(3368));
        assert_eq!(meta0["nyg1_estab"]["out_w"].as_u64(), Some(5456));
        assert_eq!(meta0["nyg1_estab"]["out_h"].as_u64(), Some(3064));

        // Existing tags remain completely intact.
        let lens0 = &tags0[&GroupId::Lens];
        assert_eq!(lens0.get_t(TagId::FocalLength) as Option<&f32>, Some(&24.0));
        assert_eq!(lens0.get_t(TagId::PixelFocalLength) as Option<&(f32, f32)>, Some(&(2241.0, 1680.75)));
        assert_eq!(lens0.get_t(TagId::DistortionModel) as Option<&String>, Some(&"opencv_fisheye".to_string()));
        assert!(tags0.contains_key(&GroupId::Gyroscope));
        assert!(tags0.contains_key(&GroupId::Accelerometer));
        assert!(tags0.contains_key(&GroupId::IBIS));
        assert!(tags0.contains_key(&GroupId::LensOSS));

        // Partial additive fields with absent original additional_data emit compact JSON cleanly.
        let mut partial = sample_ny_messages().remove(0);
        partial.header.as_mut().unwrap().camera.as_mut().unwrap().additional_data = None;
        partial.frame.as_mut().unwrap().estab_flags = Some(1);
        let proto = ny_main_into_proto(partial, &nykh);
        let add_str = proto.header.unwrap().camera.unwrap().additional_data.unwrap();
        let add_json: serde_json::Value = serde_json::from_str(&add_str).unwrap();
        assert!(add_json.get("nyg1_ldc_lut_q13").is_none());
        assert_eq!(add_json["nyg1_estab"], serde_json::json!({ "flags": 1 }));
    }

    #[test]
    fn nyg1_absent_additive_fields_remain_backward_compatible() {
        let nykh = NykhHeader {
            version: 1,
            flags: 0x000F,
            imu_sample_rate_hz: 500,
            reserved: 0,
            clip_nonce: [0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef],
        };
        let msgs = sample_ny_messages();
        let orig_additional = msgs[0].header.as_ref().unwrap().camera.as_ref().unwrap().additional_data.clone();
        let packets: Vec<Vec<u8>> = msgs
            .iter()
            .enumerate()
            .map(|(i, m)| encode_nyg1_envelope(&nykh, i as u32, m))
            .collect();

        let (_idx, decoded) = decode_nyg1_frame_packet(&packets[0], &nykh).unwrap();
        let f0 = decoded.frame.as_ref().unwrap();
        assert!(f0.lens[0].ldc_lut_q13.is_empty());
        assert_eq!(f0.estab_flags, None);
        assert_eq!(f0.estab_in_w, None);
        assert_eq!(f0.estab_in_h, None);
        assert_eq!(f0.estab_out_w, None);
        assert_eq!(f0.estab_out_h, None);

        // additional_data stays byte-identical when tags 9 and 48..=52 are absent.
        let proto = ny_main_into_proto(decoded, &nykh);
        assert_eq!(
            proto.header.unwrap().camera.unwrap().additional_data,
            orig_additional
        );

        let mp4 = build_test_mp4(
            b"pana",
            &[(b"meta", b"NiYienTelemetry\0", TestTrackKind::Nyg1(&nykh), packets)],
            b"",
        );
        let size = mp4.len();
        let mut cursor = Cursor::new(mp4);
        let input = crate::Input::from_stream(&mut cursor, size, "legacy.MP4", |_| (), Arc::new(AtomicBool::new(false))).unwrap();
        let tags0 = input.samples.as_ref().unwrap()[0].tag_map.as_ref().unwrap();
        let meta0 = (tags0[&GroupId::Default].get_t(TagId::Metadata) as Option<&serde_json::Value>).unwrap();
        assert_eq!(meta0["source"].as_str(), Some("CamCore nyg1 v1.0 VCL"));
        assert!(meta0.get("nyg1_ldc_lut_q13").is_none());
        assert!(meta0.get("nyg1_estab").is_none());
    }

    #[test]
    #[ignore = "requires NIYIEN_REAL_MP4_DIR pointing to real hardware nyg1 MP4 directory"]
    fn real_hardware_nyg1_mp4_full_diagnostic() {
        let dir = std::env::var("NIYIEN_REAL_MP4_DIR")
            .expect("set NIYIEN_REAL_MP4_DIR to directory containing real camera nyg1 MP4 files");
        let mut files: Vec<std::path::PathBuf> = std::fs::read_dir(&dir)
            .unwrap_or_else(|e| panic!("failed to read dir {dir}: {e}"))
            .filter_map(|e| e.ok().map(|e| e.path()))
            .filter(|p| {
                p.is_file()
                    && p.extension()
                        .and_then(|s| s.to_str())
                        .is_some_and(|ext| ext.eq_ignore_ascii_case("mp4") || ext.eq_ignore_ascii_case("mov"))
            })
            .collect();
        files.sort();
        assert!(!files.is_empty(), "no MP4/MOV files found in {dir}");

        for path in &files {
            let meta = std::fs::metadata(path).unwrap();
            let size = meta.len() as usize;
            let mut file = std::fs::File::open(path).unwrap();

            // Verify upstream GyroflowProtobuf::detect() returns None on the real probe buffer.
            let probe = util::read_beginning_and_end(&mut file, size, 10 * 1024 * 1024).unwrap();
            assert!(
                GyroflowProtobuf::detect(&probe, path, &crate::InputOptions::default()).is_none(),
                "Upstream GyroflowProtobuf must NOT detect {}",
                path.display()
            );
            assert!(
                NiYienTelemetry::detect(&probe, path, &crate::InputOptions::default()).is_some(),
                "NiYienTelemetry must detect {}",
                path.display()
            );

            // Inspect nykh header and frame 0 NyMain directly for firmware_version / raw schema fields.
            let tracks = find_nyg1_tracks_in_stream(&mut file, size).unwrap();
            assert!(!tracks.is_empty(), "expected nyg1/nykh track in {}", path.display());
            let (_trak_ord, nykh) = tracks[0];

            let mut frame0_fw = String::new();
            let mut frame0_lens_brand = String::new();
            let mut frame0_lens_model = String::new();
            let mut frame0_color_profile = String::new();
            let mut frame0_par = 0.0_f32;
            let mut frame0_fps = (0.0_f32, 0.0_f32, 0.0_f32);
            let mut frame0_dims = (0u32, 0u32);
            let mut frame0_dur_us = 0.0_f64;
            let mut frame0_add_data = String::new();
            let mut frame0_ldc_lut_q13: Vec<u32> = Vec::new();
            let mut frame0_estab: Option<(Option<u32>, Option<u32>, Option<u32>, Option<u32>, Option<u32>)> = None;
            let mut raw_ny_ok = 0usize;
            let mut raw_ny_err = 0usize;
            let _ = util::get_track_samples(
                &mut file,
                size,
                mp4parse::TrackType::Metadata,
                false,
                None,
                |_info, data, _off, _vmd| {
                    if !data.starts_with(NYG1_PACKET_MAGIC) {
                        return;
                    }
                    match decode_nyg1_frame_packet(data, &nykh) {
                        Ok((_fidx, ny)) => {
                            if raw_ny_ok == 0 {
                                if let Some(ref h) = ny.header {
                                    if let Some(ref c) = h.camera {
                                        frame0_fw = c.firmware_version.clone().unwrap_or_default();
                                        frame0_lens_brand = c.lens_brand.clone();
                                        frame0_lens_model = c.lens_model.clone();
                                        frame0_add_data = c.additional_data.clone().unwrap_or_default();
                                    }
                                    if let Some(ref cl) = h.clip {
                                        frame0_color_profile = cl.color_profile.clone().unwrap_or_default();
                                        frame0_par = cl.pixel_aspect_ratio;
                                        frame0_fps = (cl.record_frame_rate, cl.sensor_frame_rate, cl.file_frame_rate);
                                        frame0_dims = (cl.frame_width, cl.frame_height);
                                        frame0_dur_us = cl.duration_us;
                                    }
                                }
                                if let Some(ref fr) = ny.frame {
                                    if let Some(l) = fr.lens.iter().find(|l| !l.ldc_lut_q13.is_empty()) {
                                        frame0_ldc_lut_q13 = l.ldc_lut_q13.clone();
                                    }
                                    if fr.estab_flags.is_some()
                                        || fr.estab_in_w.is_some()
                                        || fr.estab_in_h.is_some()
                                        || fr.estab_out_w.is_some()
                                        || fr.estab_out_h.is_some()
                                    {
                                        frame0_estab = Some((
                                            fr.estab_flags,
                                            fr.estab_in_w,
                                            fr.estab_in_h,
                                            fr.estab_out_w,
                                            fr.estab_out_h,
                                        ));
                                    }
                                }
                            }
                            raw_ny_ok += 1;
                        }
                        Err(e) => {
                            eprintln!("  [ERR] NYG1 decode failure: {e}");
                            raw_ny_err += 1;
                        }
                    }
                },
                Arc::new(AtomicBool::new(false)),
            ).unwrap();
            assert_eq!(raw_ny_err, 0, "expected 0 NYG1 decode/CRC32 errors");

            file.seek(SeekFrom::Start(0)).unwrap();
            let input = crate::Input::from_stream(&mut file, size, path, |_| (), Arc::new(AtomicBool::new(false))).unwrap();
            assert_eq!(input.parser_name(), "NiYienTelemetry");
            assert!(input.has_accurate_timestamps());

            let samples = input.samples.as_ref().unwrap();
            assert_eq!(samples.len(), raw_ny_ok);

            let mut total_gyro = 0usize;
            let mut total_acc = 0usize;
            let mut total_ibis = 0usize;
            let mut total_ois = 0usize;
            let mut g_min = [f64::INFINITY; 3];
            let mut g_max = [f64::NEG_INFINITY; 3];
            let mut a_min = [f64::INFINITY; 3];
            let mut a_max = [f64::NEG_INFINITY; 3];
            let mut ib_min = [i32::MAX; 3];
            let mut ib_max = [i32::MIN; 3];
            let mut oi_min = [i32::MAX; 2];
            let mut oi_max = [i32::MIN; 2];
            let mut first_focal = None;
            let mut first_fstop = None;
            let mut first_px_fl = None;
            let mut first_iso = None;
            let mut first_exp_ms = None;
            let mut first_wb = None;
            let mut imu_freq = None;

            for s in samples {
                let tags = s.tag_map.as_ref().unwrap();
                if let Some(g) = tags.get(&GroupId::Gyroscope) {
                    if imu_freq.is_none() {
                        imu_freq = (g.get_t(TagId::Frequency) as Option<&i32>).copied();
                    }
                    if let Some(arr) = g.get_t(TagId::Data) as Option<&Vec<TimeVector3<f64>>> {
                        total_gyro += arr.len();
                        for v in arr {
                            let vals = [v.x, v.y, v.z];
                            for k in 0..3 {
                                g_min[k] = g_min[k].min(vals[k]);
                                g_max[k] = g_max[k].max(vals[k]);
                            }
                        }
                    }
                }
                if let Some(a) = tags.get(&GroupId::Accelerometer) {
                    if let Some(arr) = a.get_t(TagId::Data) as Option<&Vec<TimeVector3<f64>>> {
                        total_acc += arr.len();
                        for v in arr {
                            let vals = [v.x, v.y, v.z];
                            for k in 0..3 {
                                a_min[k] = a_min[k].min(vals[k]);
                                a_max[k] = a_max[k].max(vals[k]);
                            }
                        }
                    }
                }
                if let Some(ib) = tags.get(&GroupId::IBIS) {
                    if let Some(arr) = ib.get_t(TagId::Data) as Option<&Vec<TimeVector3<i32>>> {
                        total_ibis += arr.len();
                        for v in arr {
                            ib_min[0] = ib_min[0].min(v.x);
                            ib_max[0] = ib_max[0].max(v.x);
                            ib_min[1] = ib_min[1].min(v.y);
                            ib_max[1] = ib_max[1].max(v.y);
                        }
                    }
                    if let Some(arr) = ib.get_t(TagId::Data2) as Option<&Vec<TimeVector3<i32>>> {
                        for v in arr {
                            ib_min[2] = ib_min[2].min(v.z);
                            ib_max[2] = ib_max[2].max(v.z);
                        }
                    }
                }
                if let Some(oi) = tags.get(&GroupId::LensOSS) {
                    if let Some(arr) = oi.get_t(TagId::Data) as Option<&Vec<TimeVector3<i32>>> {
                        total_ois += arr.len();
                        for v in arr {
                            oi_min[0] = oi_min[0].min(v.x);
                            oi_max[0] = oi_max[0].max(v.x);
                            oi_min[1] = oi_min[1].min(v.y);
                            oi_max[1] = oi_max[1].max(v.y);
                        }
                    }
                }
                if first_focal.is_none() {
                    if let Some(l) = tags.get(&GroupId::Lens) {
                        first_focal = (l.get_t(TagId::FocalLength) as Option<&f32>).copied();
                        first_fstop = (l.get_t(TagId::IrisFStop) as Option<&f32>).copied();
                        first_px_fl = (l.get_t(TagId::PixelFocalLength) as Option<&(f32, f32)>).copied();
                    }
                }
                if first_exp_ms.is_none() {
                    if let Some(im) = tags.get(&GroupId::Imager) {
                        first_exp_ms = (im.get_t(TagId::ExposureTime) as Option<&f64>).copied();
                    }
                }
                if first_iso.is_none() {
                    if let Some(ex) = tags.get(&GroupId::Exposure) {
                        first_iso = (ex.get_t(TagId::ISOValue) as Option<&u16>).copied();
                    }
                }
                if first_wb.is_none() {
                    if let Some(cl) = tags.get(&GroupId::Colors) {
                        first_wb = (cl.get_t(TagId::WhiteBalance) as Option<&u16>).copied();
                    }
                }
            }

            let norm_imu = util::normalized_imu_interpolated(&input, None).unwrap();
            let imu_span_s = if norm_imu.len() >= 2 {
                (norm_imu.last().unwrap().timestamp_ms - norm_imu.first().unwrap().timestamp_ms) / 1000.0
            } else {
                0.0
            };
            let eff_imu_hz = if imu_span_s > 0.0 {
                (norm_imu.len() - 1) as f64 / imu_span_s
            } else {
                0.0
            };
            let non_zero_gyro = g_max[0].abs().max(g_min[0].abs()) > 0.0
                || g_max[1].abs().max(g_min[1].abs()) > 0.0
                || g_max[2].abs().max(g_min[2].abs()) > 0.0;
            assert!(total_gyro > 0 && non_zero_gyro, "expected real non-zero gyroscope motion");

            println!("\n[REAL_HARDWARE_TELEMETRY_PARSER] {}", path.display());
            println!("  size_bytes={} parser={} camera_type={} model={:?} fw={:?}", size, input.parser_name(), input.camera_type(), input.camera_model(), frame0_fw);
            println!("  nykh: version={} flags=0x{:04x} imu_hz={} nonce={:02x?}", nykh.version, nykh.flags, nykh.imu_sample_rate_hz, nykh.clip_nonce);
            println!("  video: {}x{} par={:.4} fps(rec/sens/file)=({:.3}/{:.3}/{:.3}) dur_s={:.3} color={:?}", frame0_dims.0, frame0_dims.1, frame0_par, frame0_fps.0, frame0_fps.1, frame0_fps.2, frame0_dur_us / 1e6, frame0_color_profile);
            println!("  lens: brand={:?} model={:?} focal_mm={:?} f_stop={:?} px_fl={:?}", frame0_lens_brand, frame0_lens_model, first_focal, first_fstop, first_px_fl);
            println!("  timing/exposure: frames={} readout_ms={:?} exp_ms={:?} iso={:?} wb_k={:?} additional={}", samples.len(), input.frame_readout_time(), first_exp_ms, first_iso, first_wb, frame0_add_data);
            println!("  imu: raw_gyro={} raw_acc={} norm_imu={} header_hz={:?} eff_hz={:.2} span_s={:.3}", total_gyro, total_acc, norm_imu.len(), imu_freq, eff_imu_hz, imu_span_s);
            println!("  gyro_deg_s_range: x=[{:.3}, {:.3}] y=[{:.3}, {:.3}] z=[{:.3}, {:.3}]", g_min[0], g_max[0], g_min[1], g_max[1], g_min[2], g_max[2]);
            println!("  accl_mps2_range:  x=[{:.3}, {:.3}] y=[{:.3}, {:.3}] z=[{:.3}, {:.3}]", a_min[0], a_max[0], a_min[1], a_max[1], a_min[2], a_max[2]);
            println!("  ibis: count={} shift_nm_x=[{}, {}] shift_nm_y=[{}, {}] roll_mdeg=[{}, {}]", total_ibis, ib_min[0], ib_max[0], ib_min[1], ib_max[1], ib_min[2], ib_max[2]);
            println!("  ois:  count={} shift_nm_x=[{}, {}] shift_nm_y=[{}, {}]", total_ois, oi_min[0], oi_max[0], oi_min[1], oi_max[1]);
            if !frame0_ldc_lut_q13.is_empty() {
                println!("  ldc_lut_q13 ({}): {:?}", frame0_ldc_lut_q13.len(), frame0_ldc_lut_q13);
            }
            if let Some((flags, in_w, in_h, out_w, out_h)) = frame0_estab {
                println!("  estab: flags={:?} in={:?}x{:?} out={:?}x{:?}", flags, in_w, in_h, out_w, out_h);
            }
        }
    }
}
