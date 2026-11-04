// SPDX-License-Identifier: MIT OR Apache-2.0

use super::*;

fn samples(focal: Option<f32>, sensor: Option<(f32, f32)>, pitch: Option<(u32, u32)>, area: Option<(f32, f32)>) -> Vec<SampleInfo> {
    let mut map = GroupedTagMap::new();
    let options = InputOptions::default();
    if let Some(value) = focal {
        util::insert_tag(&mut map, tag!(parsed GroupId::Lens, TagId::FocalLength, "Focal length", f32, |v| v.to_string(), value, vec![]), &options);
    }
    if let Some((width, height)) = sensor {
        for (id, value) in [(TagId::SensorWidth, width), (TagId::SensorHeight, height)] {
            util::insert_tag(&mut map, tag!(parsed GroupId::Default, id, "Sensor size", f32, |v| v.to_string(), value, vec![]), &options);
        }
    }
    if let Some(value) = pitch {
        util::insert_tag(&mut map, tag!(parsed GroupId::Imager, TagId::PixelPitch, "Pixel pitch", u32x2, |v| format!("{v:?}"), value, vec![]), &options);
    }
    if let Some(value) = area {
        util::insert_tag(&mut map, tag!(parsed GroupId::Imager, TagId::CaptureAreaSize, "Capture area", f32x2, |v| format!("{v:?}"), value, vec![]), &options);
    }
    util::insert_tag(&mut map, tag!(parsed GroupId::Default, TagId::FrameRate, "Capture rate", f64, |v| v.to_string(), 100.0, vec![]), &options);
    vec![SampleInfo { tag_map: Some(map.clone()), ..Default::default() }, SampleInfo { sample_index: 1, tag_map: Some(map), ..Default::default() }]
}

fn scale(sample: &SampleInfo) -> Option<f64> {
    sample.tag_map.as_ref()?.get(&GroupId::Lens)?.get_t(TagId::Custom("unit_pixel_focal_length".into())).copied()
}

#[test]
fn missing_focal_uses_native_geometry_without_inventing_a_focal_length() {
    let video = VideoMetadata { width: 4992, height: 3328, fps: 50.0, ..Default::default() };
    for (sensor, pitch, area, expected) in [
        (Some((35.942_f32, 23.961)), Some((7200, 7200)), Some((4991.1875, 3327.4375)), 4992.0 / 35.942_f32 as f64),
        (Some((0.0, 24.0)), None, None, 3328.0 / 24.0),
        (None, Some((6000, 6000)), Some((4000.0, 3000.0)), 208.0),
    ] {
        let mut data = samples(None, sensor, pitch, area);
        Sony { model: Some("ILME-FX5".into()), ..Default::default() }.process_map(&mut data, &InputOptions::default(), Some(&video), None, None);
        for sample in &data {
            assert!((scale(sample).expect("native sensor scale") - expected).abs() < 1e-9);
            let lens = &sample.tag_map.as_ref().unwrap()[&GroupId::Lens];
            assert!(!lens.contains_key(&TagId::FocalLength));
            assert!(!lens.contains_key(&TagId::PixelFocalLength));
        }
        assert_eq!(data[0].tag_map.as_ref().unwrap()[&GroupId::Default].get_t(TagId::RecordFrameRate) as Option<&f64>, Some(&100.0));
    }
}

#[test]
fn missing_focal_preserves_existing_positive_and_zero_focal_geometry() {
    let video = VideoMetadata { width: 4000, height: 3000, fps: 50.0, ..Default::default() };
    for (focal, expected) in [(Some(50.0), 100.0), (Some(0.0), 200.0)] {
        let mut data = samples(focal, Some((40.0, 30.0)), Some((5000, 5000)), Some((4000.0, 3000.0)));
        Sony::default().process_map(&mut data, &InputOptions::default(), Some(&video), None, None);
        assert_eq!(scale(&data[0]), Some(expected));
    }
}

#[test]
fn missing_focal_keeps_database_metadata_and_fallback() {
    let folder = std::env::temp_dir().join(format!("sony-missing-focal-{}", std::process::id()));
    std::fs::create_dir_all(&folder).unwrap();
    std::fs::write(folder.join("sony.json"), serde_json::json!({
        "version":1,"aliases":{"ILME-":"ILCE-"},"models":{"ILCE-TEST":{"sw":40.0}},
        "crop":[],"readout":{"columns":["4K60"],"data":{"ILCE-TEST":[9.0]}}
    }).to_string()).unwrap();
    let options = InputOptions { camera_db_path: Some(folder.to_string_lossy().into_owned()), ..Default::default() };
    let video = VideoMetadata { width: 4000, height: 3000, fps: 50.0, ..Default::default() };
    for (sensor, expected) in [(Some((20.0,15.0)),200.0), (None,100.0), (Some((0.0,0.0)),100.0)] {
        let mut camera = Sony { model: Some("ILME-TEST".into()), ..Default::default() };
        let mut data = samples(None,sensor,None,None);
        // Match the table's recording rate, independently of the playback rate.
        data[0].tag_map.as_mut().unwrap().get_mut(&GroupId::Default).unwrap().remove(&TagId::FrameRate);
        camera.process_map(&mut data,&options,Some(&video),None,None);
        assert_eq!(scale(&data[0]),Some(expected));
        assert_eq!(camera.frame_readout_time,Some(9.0));
        assert_eq!(camera.model.as_deref(),Some("ILCE-TEST"));
    }
    std::fs::remove_file(folder.join("sony.json")).unwrap();
    std::fs::remove_dir(folder).unwrap();
}

#[test]
fn missing_focal_without_usable_geometry_stays_unknown() {
    let video = VideoMetadata { width: 4000, height: 3000, fps: 50.0, ..Default::default() };
    for sensor in [None,Some((0.0,0.0)),Some((f32::NAN,-1.0)),Some((f32::INFINITY,f32::INFINITY))] {
        let mut data = samples(None,sensor,Some((0,0)),Some((4000.0,3000.0)));
        Sony::default().process_map(&mut data,&InputOptions::default(),Some(&video),None,None);
        assert_eq!(scale(&data[0]),None);
    }
}
