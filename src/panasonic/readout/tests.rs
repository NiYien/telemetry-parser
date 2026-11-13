// SPDX-License-Identifier: MIT OR Apache-2.0

use super::*;

fn atom(kind: &[u8; 4], data: &[u8]) -> Vec<u8> {
    let mut out = ((data.len() + 8) as u32).to_be_bytes().to_vec();
    out.extend(kind);
    out.extend(data);
    out
}

fn video_track(codec: &[u8; 4]) -> Vec<u8> {
    let mut hdlr = vec![0; 8];
    hdlr.extend(b"vide");
    let mut stsd = vec![0; 4];
    stsd.extend(1u32.to_be_bytes());
    stsd.extend(atom(codec, &[0; 78]));
    let mut mdia = atom(b"hdlr", &hdlr);
    mdia.extend(atom(b"minf", &atom(b"stbl", &atom(b"stsd", &stsd))));
    atom(b"trak", &atom(b"mdia", &mdia))
}

#[test]
fn mov_sample_descriptions_distinguish_processed_video_from_raw() {
    for codec in [b"avc1", b"hvc1"] {
        assert_eq!(
            recording_tracks(&video_track(codec), true).0,
            Pipeline::CameraVideo
        );
        assert_eq!(
            recording_tracks(&video_track(codec), false).0,
            Pipeline::Processed
        );
    }
    assert_eq!(
        recording_tracks(&video_track(b"apch"), true).0,
        Pipeline::Processed
    );
    for codec in [b"aprn", b"aprh"] {
        assert_eq!(
            recording_tracks(&video_track(codec), true).0,
            Pipeline::ProresRaw
        );
        let mut movie = video_track(b"avc1");
        movie.extend(video_track(codec));
        assert_eq!(recording_tracks(&movie, true).0, Pipeline::Unknown);
    }
    assert_eq!(
        recording_tracks(&video_track(b"braw"), false).0,
        Pipeline::Braw
    );
    assert_eq!(
        recording_tracks(&video_track(b"xxxx"), true).0,
        Pipeline::Unknown
    );
    assert_eq!(recording_tracks(b"aprn hvc1", true).0, Pipeline::Unknown);
    let raw = context(Pipeline::ProresRaw, [4096, 2160], 60.0);
    let (dir, db) = fixture();
    assert!(resolve_readout(&db, "S1H", &raw, &HashMap::new()).is_none());
    std::fs::remove_file(dir.join("lumix.json")).unwrap();
    std::fs::remove_dir(dir).unwrap();
}

fn fixture() -> (std::path::PathBuf, CameraDatabase) {
    let dir = std::env::temp_dir().join(format!(
        "lumix-scans-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let data = serde_json::json!({
        "models":{"S1H":{"sw":35.6,"full_readout_columns":[{"output_size":[3840,2160],"fps":[59.94],"column":"4K60"}],"readout_scans":{
            "references":[{"id":"s35","pipeline":"camera_video","output_size":[4096,2160],
                "crop_mode":2,"scan_size":[4096,2160],"measured_fps":[24,60],"ms":13.9}],
            "modes":[
                {"pipeline":"braw","output_size":[3536,2656],"scan_size":[3536,2656],"crop_mode":2,"fps":[24,25,30,50],"reference":"s35"},
                {"pipeline":"braw","output_size":[4128,2176],"scan_size":[4128,2176],"crop_mode":2,"fps":[23.976,25,29.97,50,59.94],"reference":"s35"},
                {"pipeline":"camera_video","output_size":[4096,2160],"crop_mode":2,"scan_size":[4096,2160],"fps":[23.976,25,29.97,50,59.94],"reference":"s35"},
                {"pipeline":"camera_video","output_size":[2048,1080],"crop_mode":2,"scan_size":[4096,2160],"fps":[24],"reference":"s35"}
            ]}}},
        "readout":{"columns":["4K60","4K30","4K24"],"data":{"S1H":[14.3,24.2,24.2]}},
        "readout_adjust":[{"type":"scale","expr":"scale_sensor_norm","min_w":1920}]
    });
    std::fs::write(dir.join("lumix.json"), serde_json::to_vec(&data).unwrap()).unwrap();
    let db = CameraDatabase::load(dir.to_str().unwrap()).unwrap();
    (dir, db)
}

fn context(pipeline: Pipeline, size: [u32; 2], fps: f64) -> ReadoutContext {
    ReadoutContext {
        pipeline,
        output_size: size,
        capture_size: (pipeline == Pipeline::Braw).then_some(size),
        crop_mode: (pipeline == Pipeline::CameraVideo).then_some(2),
        fps,
        recorded_ms: None,
        dr_boost: false,
        dr_expansion: None,
    }
}

#[test]
fn raw_scan_height_changes_timing_and_is_always_estimated() {
    let (dir, db) = fixture();
    let tags = HashMap::new();
    for (size, expected) in [
        ([3536, 2656], 17.091851851851853),
        ([4128, 2176], 14.002962962962963),
    ] {
        let result =
            resolve_readout(&db, "S1H", &context(Pipeline::Braw, size, 50.0), &tags).unwrap();
        assert!((result.readout_time_ms - expected).abs() < 1e-12);
        assert!(result.is_estimated);
    }
    let mut taller = context(Pipeline::Braw, [3536, 2656], 50.0);
    taller.capture_size = Some([3536, 2700]);
    assert!(resolve_readout(&db, "S1H", &taller, &tags).is_none());
    taller.capture_size = Some(taller.output_size);
    taller.crop_mode = Some(1);
    assert!(resolve_readout(&db, "S1H", &taller, &tags).is_none());
    std::fs::remove_file(dir.join("lumix.json")).unwrap();
    std::fs::remove_dir(dir).unwrap();
}

#[test]
fn native_and_raw_same_output_are_not_the_same_mode() {
    let (dir, db) = fixture();
    let tags = HashMap::new();
    assert!(
        resolve_readout(
            &db,
            "S1H",
            &context(Pipeline::CameraVideo, [3536, 2656], 50.0),
            &tags
        )
        .is_none()
    );
    let mut full = context(Pipeline::CameraVideo, [3536, 2656], 50.0);
    full.crop_mode = Some(1);
    assert!(resolve_readout(&db, "S1H", &full, &tags).is_none());
    for (size, fps) in [
        ([5952, 3968], 60.0),
        ([5888, 3312], 50.0),
        ([1920, 1080], 180.0),
        ([3840, 2160], 50.0),
    ] {
        full.output_size = size;
        full.fps = fps;
        assert!(resolve_readout(&db, "S1H", &full, &tags).is_none());
    }
    full.output_size = [3840, 2160];
    full.fps = 59.94;
    let estimate = resolve_readout(&db, "S1H", &full, &tags).unwrap();
    assert_eq!(estimate.readout_time_ms, 14.3);
    assert!(estimate.is_estimated);
    let native = resolve_readout(
        &db,
        "S1H",
        &context(Pipeline::CameraVideo, [4096, 2160], 60000.0 / 1001.0),
        &tags,
    )
    .unwrap();
    assert_eq!(native.readout_time_ms, 13.9);
    assert!(native.is_estimated);
    let borrowed = resolve_readout(
        &db,
        "S1H",
        &context(Pipeline::CameraVideo, [4096, 2160], 50.0),
        &tags,
    )
    .unwrap();
    assert_eq!(borrowed.readout_time_ms, 13.9);
    assert!(borrowed.is_estimated);
    let smaller = resolve_readout(
        &db,
        "S1H",
        &context(Pipeline::CameraVideo, [2048, 1080], 24.0),
        &tags,
    )
    .unwrap();
    assert_eq!(smaller.readout_time_ms, 13.9);
    assert!(smaller.is_estimated);
    std::fs::remove_file(dir.join("lumix.json")).unwrap();
    std::fs::remove_dir(dir).unwrap();
}

#[test]
fn raw_without_a_supported_reference_or_capture_size_stays_unknown() {
    let (dir, db) = fixture();
    let tags = HashMap::new();
    let mut missing = context(Pipeline::Braw, [3536, 2656], 50.0);
    missing.capture_size = None;
    assert!(resolve_readout(&db, "S1H", &missing, &tags).is_none());
    assert!(
        resolve_readout(
            &db,
            "S1H",
            &context(Pipeline::Braw, [3536, 2656], 60.0),
            &tags
        )
        .is_none()
    );
    assert!(
        resolve_readout(
            &db,
            "S1H",
            &context(Pipeline::Braw, [4000, 3000], 50.0),
            &tags
        )
        .is_none()
    );
    assert!(
        resolve_readout(
            &db,
            "S1H",
            &context(Pipeline::Unknown, [3536, 2656], 50.0),
            &tags
        )
        .is_none()
    );
    let mut data: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(dir.join("lumix.json")).unwrap()).unwrap();
    data["models"]["S1H"]["readout_scans"]["references"][0]["scan_size"] = serde_json::Value::Null;
    std::fs::write(dir.join("lumix.json"), serde_json::to_vec(&data).unwrap()).unwrap();
    let missing_scan = CameraDatabase::load(dir.to_str().unwrap()).unwrap();
    assert!(
        resolve_readout(
            &missing_scan,
            "S1H",
            &context(Pipeline::Braw, [3536, 2656], 50.0),
            &tags
        )
        .is_none()
    );
    data["models"]["S1H"]
        .as_object_mut()
        .unwrap()
        .remove("readout_scans");
    std::fs::write(dir.join("lumix.json"), serde_json::to_vec(&data).unwrap()).unwrap();
    let old = CameraDatabase::load(dir.to_str().unwrap()).unwrap();
    assert!(
        resolve_readout(
            &old,
            "S1H",
            &context(Pipeline::Braw, [3536, 2656], 50.0),
            &tags
        )
        .is_none()
    );
    std::fs::remove_file(dir.join("lumix.json")).unwrap();
    std::fs::remove_dir(dir).unwrap();
}

#[test]
fn recorded_time_wins_and_context_preserves_source_identity() {
    let (dir, db) = fixture();
    let options = crate::InputOptions::default();
    let mut map = GroupedTagMap::new();
    let mut ctx = context(Pipeline::Braw, [3536, 2656], 50.0);
    ctx.recorded_ms = Some(7.25);
    store_context(&ctx, &mut map, &options);
    assert_eq!(
        process_readout(&db, "S1H", &ctx, &HashMap::new(), &mut map, &options),
        Some(7.25)
    );
    let metadata = map[&GroupId::Default].get_t(TagId::Metadata) as Option<&serde_json::Value>;
    let restored: ReadoutContext =
        serde_json::from_value(metadata.unwrap()[CONTEXT_KEY].clone()).unwrap();
    assert_eq!(restored.pipeline, Pipeline::Braw);
    assert_eq!(restored.capture_size, Some([3536, 2656]));
    std::fs::remove_file(dir.join("lumix.json")).unwrap();
    std::fs::remove_dir(dir).unwrap();
}

#[test]
fn dr_expansion_requires_the_recorded_state_for_a_state_specific_mode() {
    let (dir, _) = fixture();
    let file = dir.join("lumix.json");
    let mut db_json: serde_json::Value = serde_json::from_slice(&std::fs::read(&file).unwrap()).unwrap();
    db_json["models"]["S1H"]["readout_scans"]["modes"][2]["dr_expansion"] = false.into();
    std::fs::write(&file, serde_json::to_vec(&db_json).unwrap()).unwrap();
    let db = CameraDatabase::load(dir.to_str().unwrap()).unwrap();
    let mut clip = context(Pipeline::CameraVideo, [4096, 2160], 59.94);
    for (state, expected) in [(None, None), (Some(false), Some(13.9)), (Some(true), None)] {
        clip.dr_expansion = state;
        let result = resolve_readout(&db, "S1H", &clip, &HashMap::new());
        assert_eq!(result.map(|r| r.readout_time_ms), expected);
    }
    std::fs::remove_file(file).unwrap();
    std::fs::remove_dir(dir).unwrap();
}
