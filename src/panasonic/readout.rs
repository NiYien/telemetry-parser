// SPDX-License-Identifier: MIT OR Apache-2.0

use crate::camera_db::{CameraDatabase, ReadoutResult};
use crate::tags_impl::*;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

pub const CONTEXT_KEY: &str = "lumix_readout";

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Pipeline {
    CameraVideo,
    #[serde(alias = "native")]
    Processed,
    Braw,
    ProresRaw,
    #[default]
    Unknown,
}

fn boxes(data: &[u8]) -> Vec<(u32, &[u8])> {
    use std::io::{Cursor, Seek, SeekFrom};
    let mut cursor = Cursor::new(data);
    let mut result = Vec::new();
    while let Ok((kind, _, size, header)) = crate::util::read_box(&mut cursor) {
        let start = cursor.position() as usize;
        let Some(len) = size
            .checked_sub(header as u64)
            .and_then(|v| usize::try_from(v).ok())
        else {
            break;
        };
        let Some(end) = start.checked_add(len) else {
            break;
        };
        let Some(payload) = data.get(start..end) else {
            break;
        };
        result.push((kind, payload));
        if cursor.seek(SeekFrom::Start(end as u64)).is_err() {
            break;
        }
    }
    result
}

fn child<'a>(data: &'a [u8], kind: &str) -> Option<&'a [u8]> {
    boxes(data)
        .into_iter()
        .find(|(tag, _)| *tag == crate::util::fourcc(kind))
        .map(|(_, v)| v)
}

// Panasonic stores its recording format in a keyed QuickTime metadata item.
pub(super) fn progressive_recording_rate(moov: &[u8]) -> Option<f64> {
    let meta = child(moov, "meta")?;
    let keys = boxes(child(meta, "keys")?.get(8..)?);
    let index = keys.iter().position(|(kind, key)| {
        *kind == crate::util::fourcc("mdta") && *key == b"com.panasonic.Semi-Pro.metadata.xml"
    })? + 1;
    let (_, item) = boxes(child(meta, "ilst")?)
        .into_iter()
        .find(|(id, _)| *id as usize == index)?;
    let xml = std::str::from_utf8(child(item, "data")?.get(8..)?).ok()?;
    let video = xml.split_once("<Video>")?.1.split_once("</Video>")?.0;
    let rate = video
        .split_once("<FrameRate>")?
        .1
        .split_once("</FrameRate>")?
        .0;
    rate.trim().strip_suffix('p')?.parse().ok()
}

pub(super) fn recording_tracks(data: &[u8], panasonic_brand: bool) -> (Pipeline, bool) {
    let mut video = None;
    let mut has_audio_samples = false;
    for (kind, track) in boxes(data) {
        if kind != crate::util::fourcc("trak") {
            continue;
        }
        let Some(mdia) = child(track, "mdia") else {
            continue;
        };
        let handler = child(mdia, "hdlr").and_then(|v| v.get(8..12));
        let stbl = child(mdia, "minf").and_then(|v| child(v, "stbl"));
        if handler == Some(b"soun") {
            has_audio_samples |= stbl
                .and_then(|v| child(v, "stsz"))
                .and_then(|v| v.get(8..12))
                .is_some_and(|v| v != [0; 4]);
        }
        if handler != Some(b"vide") {
            continue;
        }
        // Video dimensions come from a single track. A proxy and a RAW track
        // cannot be combined into one recording mode.
        let description = stbl.and_then(|v| child(v, "stsd"));
        let codec = description
            .filter(|d| d.get(4..8) == Some(&1u32.to_be_bytes()))
            .and_then(|d| match boxes(&d[8..]).as_slice() {
                [(tag, _)] => Some(tag.to_be_bytes()),
                _ => None,
            });
        let pipeline = match codec.as_ref() {
            Some(b"braw") => Pipeline::Braw,
            Some(b"aprn" | b"aprh") => Pipeline::ProresRaw,
            Some(b"avc1" | b"avc2" | b"avc3" | b"avc4" | b"hvc1" | b"hev1") if panasonic_brand => {
                Pipeline::CameraVideo
            }
            Some(
                b"avc1" | b"avc2" | b"avc3" | b"avc4" | b"hvc1" | b"hev1" | b"apch" | b"apcn"
                | b"apcs" | b"apco" | b"ap4h" | b"ap4x",
            ) => Pipeline::Processed,
            _ => Pipeline::Unknown,
        };
        video = Some(if video.is_some() {
            Pipeline::Unknown
        } else {
            pipeline
        });
    }
    (video.unwrap_or_default(), has_audio_samples)
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ReadoutContext {
    pub pipeline: Pipeline,
    pub output_size: [u32; 2],
    pub capture_size: Option<[u32; 2]>,
    pub crop_mode: Option<u16>,
    pub fps: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recorded_ms: Option<f64>,
    #[serde(default)]
    pub dr_boost: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dr_expansion: Option<bool>,
}

#[derive(Deserialize)]
struct ScanData {
    references: Vec<Reference>,
    modes: Vec<ScanMode>,
}

#[derive(Deserialize)]
struct Reference {
    id: String,
    pipeline: Pipeline,
    output_size: [u32; 2],
    crop_mode: Option<u16>,
    scan_size: Option<[u32; 2]>,
    measured_fps: Vec<f64>,
    ms: f64,
}

#[derive(Deserialize)]
struct ScanMode {
    pipeline: Pipeline,
    output_size: [u32; 2],
    crop_mode: Option<u16>,
    scan_size: Option<[u32; 2]>,
    fps: Vec<f64>,
    reference: String,
    dr_expansion: Option<bool>,
}

fn valid_size(size: [u32; 2]) -> bool {
    size[0] > 0 && size[1] > 0
}

fn matches_rate(fps: f64, reference: f64) -> bool {
    (fps - reference).abs() < 0.01
}

impl ScanData {
    fn parse(value: &serde_json::Value) -> Option<Self> {
        let data: Self = serde_json::from_value(value.clone()).ok()?;
        let valid_rates =
            |rates: &[f64]| !rates.is_empty() && rates.iter().all(|v| v.is_finite() && *v > 0.0);
        if !data.references.iter().all(|r| {
            r.pipeline != Pipeline::Unknown
                && !r.id.is_empty()
                && valid_size(r.output_size)
                && r.scan_size.is_none_or(valid_size)
                && valid_rates(&r.measured_fps)
                && r.ms.is_finite()
                && r.ms > 0.0
        }) || !data.modes.iter().all(|m| {
            m.pipeline != Pipeline::Unknown
                && valid_size(m.output_size)
                && m.scan_size.is_none_or(valid_size)
                && valid_rates(&m.fps)
                && data.references.iter().any(|r| r.id == m.reference)
        }) {
            return None;
        }
        Some(data)
    }
}

/// Match a recorded time or a mode-specific reference.
pub fn resolve_readout(
    db: &CameraDatabase,
    model: &str,
    context: &ReadoutContext,
    tags: &HashMap<String, serde_json::Value>,
) -> Option<ReadoutResult> {
    if let Some(ms) = context.recorded_ms.filter(|v| v.is_finite() && *v > 0.0) {
        return Some(ReadoutResult {
            readout_time_ms: ms,
            is_estimated: false,
        });
    }
    if !valid_size(context.output_size) || !context.fps.is_finite() || context.fps <= 0.0 {
        return None;
    }
    let brand = db.get_brand("LUMIX")?;
    let mut name = model.to_owned();
    for (from, to) in &brand.aliases {
        name = name.replace(from, to);
    }
    let (model, model_data) = brand.models.iter().find(|(key, _)| key == name.trim())?;
    if context.dr_boost
        || tags
            .get("dr_boost")
            .or_else(|| tags.get("DynamicRangeBoost"))
            .and_then(|v| v.as_bool())
            == Some(true)
    {
        return None;
    }
    if let Some(config) = model_data.extra.get("readout_scans") {
        let config = ScanData::parse(config)?;
        let mode = config.modes.iter().find(|mode| {
            mode.pipeline == context.pipeline
                && mode.output_size == context.output_size
                && match mode.dr_expansion {
                    Some(required) => context.dr_expansion == Some(required),
                    None => context.dr_expansion != Some(true),
                }
                && (mode.crop_mode == context.crop_mode
                    || (context.pipeline == Pipeline::Braw && context.crop_mode.is_none()))
                && mode.fps.iter().any(|rate| matches_rate(context.fps, *rate))
        });
        if let Some(mode) = mode {
            let reference = config.references.iter().find(|r| r.id == mode.reference)?;
            let ms = if context.pipeline == Pipeline::Braw {
                let scan = context.capture_size?;
                if Some(scan) != mode.scan_size {
                    return None;
                }
                reference.ms * scan[1] as f64 / reference.scan_size?[1] as f64
            } else if context.pipeline == Pipeline::CameraVideo
                && reference.pipeline == mode.pipeline
                && reference.output_size == mode.output_size
                && reference.crop_mode == mode.crop_mode
            {
                reference.ms
            } else if context.pipeline == Pipeline::CameraVideo
                && reference.pipeline == mode.pipeline
            {
                reference.ms * mode.scan_size?[1] as f64 / reference.scan_size?[1] as f64
            } else {
                return None;
            };
            // Codec profile, sampling and sensor clock are not verified by this lookup.
            return Some(ReadoutResult {
                readout_time_ms: ms,
                is_estimated: true,
            });
        }
    }
    if context.pipeline != Pipeline::CameraVideo || context.crop_mode != Some(1) || context.dr_expansion == Some(true) {
        return None;
    }
    // Legacy columns combine scan areas. Use one only where the model's FULL
    // recording mode is explicitly mapped to that column.
    #[derive(Deserialize)]
    struct FullMode {
        output_size: [u32; 2],
        fps: Vec<f64>,
        column: String,
    }
    let modes: Vec<FullMode> =
        serde_json::from_value(model_data.extra.get("full_readout_columns")?.clone()).ok()?;
    let mode = modes.iter().find(|m| {
        m.output_size == context.output_size
            && m.fps.iter().any(|rate| matches_rate(context.fps, *rate))
    })?;
    let index = brand
        .readout
        .columns
        .iter()
        .position(|c| c == &mode.column)?;
    let ms = brand.readout.data.get(model)?.get(index)?.as_ref()?.abs();
    (ms > 0.0 && ms <= 1000.0 / context.fps).then_some(ReadoutResult {
        readout_time_ms: ms,
        is_estimated: true,
    })
}

/// Prefer source timing, then estimate from the camera's legacy resolution/FPS table.
pub fn resolve_readout_or_estimate(
    db: &CameraDatabase,
    model: &str,
    context: Option<&ReadoutContext>,
    video_size: [u32; 2],
    video_fps: f64,
    scale_35mm: f64,
    tags: &HashMap<String, serde_json::Value>,
) -> Option<ReadoutResult> {
    if let Some(result) = context.and_then(|ctx| resolve_readout(db, model, ctx, tags)) {
        return Some(result);
    }

    let (name, data) = db.find_model("LUMIX", model)?;
    let capture = context
        .filter(|c| c.pipeline == Pipeline::Braw)
        .and_then(|c| c.capture_size)
        .filter(|s| valid_size(*s));
    let [w, h] = capture
        .or_else(|| context.map(|c| c.output_size).filter(|s| valid_size(*s)))
        .unwrap_or(video_size);
    // Video Assist used the captured sensor width for the legacy crop adjustment.
    let scale = capture.and_then(|s| {
        let pixels = data.extra.get("pc")?.as_u64()?;
        Some((pixels as f64 * 1.5).sqrt() / s[0] as f64)
    }).unwrap_or(scale_35mm);
    let mut boosted_tags;
    let tags = if context.is_some_and(|c| c.dr_boost) {
        boosted_tags = tags.clone();
        boosted_tags.insert("dr_boost".into(), true.into());
        &boosted_tags
    } else {
        tags
    };
    let lookup = |fps| db.lookup_readout("LUMIX", name, w, h, fps, scale, data.sw, None, tags);
    let mut result = context.map(|c| c.fps)
        .filter(|fps| fps.is_finite() && *fps > 0.0 && *fps != video_fps)
        .and_then(lookup)
        .or_else(|| lookup(video_fps))?;
    result.is_estimated = true;
    Some(result)
}

pub(crate) fn store_context(
    context: &ReadoutContext,
    map: &mut GroupedTagMap,
    options: &crate::InputOptions,
) {
    let mut metadata = map
        .get(&GroupId::Default)
        .and_then(|m| m.get_t(TagId::Metadata) as Option<&serde_json::Value>)
        .cloned()
        .unwrap_or_else(|| serde_json::json!({}));
    metadata[CONTEXT_KEY] = serde_json::to_value(context).unwrap();
    crate::util::insert_tag(
        map,
        crate::tag!(parsed GroupId::Default, TagId::Metadata,
        "Metadata", Json, |v| serde_json::to_string(v).unwrap(), metadata, vec![]),
        options,
    );
}

pub fn process_readout(
    db: &CameraDatabase,
    model: &str,
    context: &ReadoutContext,
    tags: &HashMap<String, serde_json::Value>,
    map: &mut GroupedTagMap,
    options: &crate::InputOptions,
) -> Option<f64> {
    let result = resolve_readout_or_estimate(db, model, Some(context), context.output_size,
        options.video_fps.unwrap_or(context.fps), 0.0, tags)?;
    Some(CameraDatabase::write_readout_result(result, map, options))
}

#[cfg(test)]
mod tests;
