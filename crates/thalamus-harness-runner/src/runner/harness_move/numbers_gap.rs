//! A single OpenCode 2 history recorded through both ways of moving it.

use super::{move_in, package, Translate, Waiting, OPENCODE2};
use crate::runner::{
    closed::{
        files::{ClosedFiles, ClosedKeys},
        tests::Chat,
        ClosedBase,
    },
    compaction::{
        rig::{mid, Rig, Shape},
        undo_tests::undo,
    },
    stand_in::owner,
    store::number_unknown::{Cause, Kind},
    RunRecord, SendRecord, SendState,
};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cortexkit_role_llm_runner::{
    harness_move::{Decoder, Model, Part, Through},
    sealed::SealedParts,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    sync::{atomic::Ordering, Arc},
};
use thalamus_harness_archive::{
    add_key, no_keys, normalize, open_part, part_folders, ClosedMessage, DeploymentKey, PartName,
    Reader, SealedPart, Store, HARNESSES,
};

const SET: &str = "thalamus-numbers-gap-v1";
const RECORD: &str = "THALAMUS_NUMBERS_GAP_SAMPLE_DIR";
const FIRST_UNKNOWN: u64 = 11;
const LAST_UNKNOWN: u64 = 20;
const UNDONE_AFTER: u64 = 24;
const LAST_SEALED: u64 = 32;
const LAST: u64 = 40;
const KEY: [u8; 32] = [0x73; 32];
const KEY_ID: u16 = 1;
const OLD_PICTURE: u64 = 5;
const NEW_PICTURE: u64 = 35;
const CITING_CALL: u64 = 28;
const PNG: &str = crate::runner::closed::tests::PNG;
const SECOND_PNG: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADElEQVR4nGOQ/38IAAMhAeF+pssEAAAAAElFTkSuQmCC";

fn committed() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../thalamus-harness-module/test-vectors")
        .join(SET)
}

fn message_id(ordinal: u64) -> String {
    mid((ordinal * 2) as usize)
}

fn made_up(kind: &str, ordinal: u64) -> String {
    format!("Made-up {kind} {ordinal}.")
}

fn message(ordinal: u64) -> Value {
    let mid = message_id(ordinal);
    let time = 10_000 + 20 * ordinal;
    if ordinal % 2 == 1 {
        let mut row = json!({"id": mid, "type": "user", "time": {"created": time},
            "text": made_up("prompt", ordinal)});
        if [OLD_PICTURE, NEW_PICTURE].contains(&ordinal) {
            let picture = if ordinal == OLD_PICTURE {
                PNG
            } else {
                SECOND_PNG
            };
            row["files"] = json!([{"mime":"image/png", "data":picture,
                "name":"made-up-picture.png", "source":{"type":"inline"}}]);
        }
        return row;
    }
    let mut parts = vec![json!({"type":"text", "text": made_up("reply", ordinal)})];
    match ordinal {
        4 | 18 | 24 | 36 => {
            parts.push(json!({"type":"text", "text":made_up("second part", ordinal)}))
        }
        14 => parts.insert(
            0,
            json!({"type":"reasoning", "text":made_up("reasoning", ordinal)}),
        ),
        8 | CITING_CALL | 38 => parts.push(json!({"type":"tool", "id":call_id(ordinal),
            "name":"echo", "state":{"status":"completed",
                "input":{"text":made_up("tool input", ordinal)},
                "content":[{"type":"text", "text":made_up("tool result", ordinal)}]}})),
        _ => {}
    }
    json!({"id":mid, "type":"assistant", "time":{"created":time, "completed":time+1},
        "model":{"providerID":"sample-provider", "id":"made-up-model"}, "content":parts})
}

fn call_id(ordinal: u64) -> String {
    format!("call_{ordinal}")
}

fn part_count(ordinal: u64) -> u64 {
    match ordinal {
        4 | 8 | 18 | 24 | CITING_CALL | 36 | 38 => 2,
        _ => 1,
    }
}

/// Known spans include the number consumed before the host's undo and leave enough room for
/// more parts in the disputed stretch than a positional recount of the surviving rows finds.
fn spans() -> BTreeMap<u64, (u64, u64)> {
    let mut next = 1;
    (1..=LAST)
        .map(|ordinal| {
            next += match ordinal {
                n if n == LAST_UNKNOWN + 1 => 3,
                n if n == UNDONE_AFTER + 1 => 1,
                _ => 0,
            };
            let low = next;
            next += part_count(ordinal);
            (ordinal, (low, next - 1))
        })
        .collect()
}

async fn chat() -> Rig {
    let mut rows: Vec<_> = (1..=UNDONE_AFTER).map(message).collect();
    let removed = mid((UNDONE_AFTER * 2 + 1) as usize);
    rows.push(
        json!({"id":removed, "type":"user", "time":{"created":10490},
        "text":"Made-up prompt later undone."}),
    );
    let rig = Rig::new(Shape::Opencode2, rows).await;
    rig.rewrite(|session| {
        session.incarnation = "inc_numbers_gap_sample".into();
        session.owner.principal = owner().attested().unwrap().clone();
        session.launch.agent = Some("sample-agent".into());
    });
    rig.index();
    let spans = spans();
    let given = |ordinal| (message_id(ordinal), Some(spans[&ordinal]));
    let mut starting: Vec<_> = (1..=UNDONE_AFTER).map(given).collect();
    let undone_tag = spans[&UNDONE_AFTER].1 + 1;
    starting.push((removed.clone(), Some((undone_tag, undone_tag))));
    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    rig.runner
        .store
        .write(&rig.key, |tx| {
            tx.seed_message_numbers(&session.lineage, &starting, true)?;
            assert_eq!(tx.highest_given()?, Some(undone_tag));
            Ok(())
        })
        .unwrap();
    undo(&rig, 1).await;
    assert!(!rig.runner.message_stored(&rig.key, &removed).unwrap());
    for ordinal in UNDONE_AFTER + 1..=LAST {
        rig.push(message(ordinal));
    }
    rig.index();
    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    rig.runner
        .store
        .write(&rig.key, |tx| {
            let rest: Vec<_> = (UNDONE_AFTER + 1..=LAST).map(given).collect();
            tx.seed_message_numbers(&session.lineage, &rest, true)?;
            // A prior move supplied the bounding numbers, but counting the surviving parts
            // doesn't reach the upper checkpoint. Let the store fix the disputed stretch.
            let stretch = tx
                .fix_numbers_unknown(
                    &session.lineage,
                    Kind::Down,
                    FIRST_UNKNOWN,
                    LAST_UNKNOWN,
                    spans[&(FIRST_UNKNOWN - 1)].1,
                    spans[&(LAST_UNKNOWN + 1)].0 - 1,
                    Some(&message_id(LAST_UNKNOWN)),
                    Cause::CountMissed,
                )?
                .expect("the stretch is fixed");
            assert_eq!((stretch.first, stretch.last), (FIRST_UNKNOWN, LAST_UNKNOWN));
            Ok(())
        })
        .unwrap();
    rig
}

struct SampleKey;

#[async_trait::async_trait]
impl ClosedKeys for SampleKey {
    async fn load(&self, ring: &DeploymentKey, _every: bool) -> Result<(), String> {
        add_key(ring, KEY_ID, &KEY, true);
        Ok(())
    }
}

fn keys() -> DeploymentKey {
    let ring = no_keys();
    add_key(&ring, KEY_ID, &KEY, true);
    ring
}

async fn seal(data: &Path, rows: &[ClosedMessage]) -> SealedPart {
    let store = Store::open(&part_folders(data, HARNESSES)[0], keys());
    let name = PartName {
        project_root: "numbers-gap-sample".into(),
        harness: HARNESSES.into(),
        session: "part_numbers_gap_sample".into(),
    };
    let mut writer = store.create_part(name, 1, 0).await.unwrap();
    let mut part = None;
    for turn in rows.chunks(2) {
        writer
            .begin_step(turn.iter().map(|row| row.entry.mid.clone()).collect())
            .unwrap();
        writer.append_page(turn.to_vec()).await.unwrap();
        part = Some(writer.seal(22_000).await.unwrap());
    }
    part.unwrap()
}

fn files(root: &Path) -> BTreeMap<String, Vec<u8>> {
    fn walk(root: &Path, relative: &Path, result: &mut BTreeMap<String, Vec<u8>>) {
        for item in fs::read_dir(root.join(relative)).unwrap() {
            let item = item.unwrap();
            let rel = relative.join(item.file_name());
            if item.file_type().unwrap().is_dir() {
                walk(root, &rel, result);
            } else {
                assert!(item.file_type().unwrap().is_file());
                let name = rel
                    .iter()
                    .map(|part| part.to_str().unwrap())
                    .collect::<Vec<_>>()
                    .join("/");
                result.insert(name, fs::read(item.path()).unwrap());
            }
        }
    }
    let mut result = BTreeMap::new();
    walk(root, Path::new(""), &mut result);
    result
}

fn write_json(path: &Path, value: &Value) {
    fs::write(path, serde_json::to_string_pretty(value).unwrap() + "\n").unwrap();
}

fn read_json(path: &Path) -> Value {
    serde_json::from_slice(&fs::read(path).unwrap()).unwrap()
}

fn key_file() -> Value {
    let key: String = KEY.iter().map(|byte| format!("{byte:02x}")).collect();
    json!({"id":KEY_ID, "key":key,
        "note":"Published test key made only for this synthetic sample. Never use for a real chat."})
}

fn pack(data: &Path, output: &Path) {
    let packed: BTreeMap<_, _> = files(data)
        .into_iter()
        .filter(|(name, _)| !name.starts_with("closed-history/leases/"))
        .map(|(name, bytes)| (name, STANDARD.encode(bytes)))
        .collect();
    write_json(&output.join("sealed-files.json"), &json!(packed));
    write_json(&output.join("key.json"), &key_file());
}

fn unpack(sample: &Path, data: &Path) {
    assert_eq!(read_json(&sample.join("part/key.json")), key_file());
    let packed: BTreeMap<String, String> =
        serde_json::from_value(read_json(&sample.join("part/sealed-files.json"))).unwrap();
    for (name, bytes) in packed {
        assert!(Path::new(&name)
            .components()
            .all(|c| matches!(c, std::path::Component::Normal(_))));
        let path = data.join(name);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, STANDARD.decode(bytes).unwrap()).unwrap();
    }
}

fn checksums(sample: &Path) -> String {
    files(sample)
        .into_iter()
        .filter(|(name, _)| name != "SHA256SUMS")
        .map(|(name, bytes)| format!("{:x}  {name}\n", Sha256::digest(bytes)))
        .collect()
}

async fn fast(rig: &Rig, part: &SealedPart, output: &Path) {
    let runner = &rig.runner;
    let session = runner.session(&rig.key).unwrap().unwrap();
    let facts = package::HeaderFacts {
        runner_module: HARNESSES.into(),
        model: Model::new("sample-provider".into(), "made-up-model".into()),
        through: Through::new(message_id(LAST), LAST),
        sealed: Some(SealedParts::new(vec![part.clone()])),
        list: Some(package::ListTold {
            tag_floor: runner
                .move_floor(&rig.key, &session, Some(&part.through))
                .unwrap(),
            compaction: None,
        }),
        summary: None,
        created_at_ms: 22_000,
    };
    package::SAMPLE_PACKAGE_ID
        .scope(
            "pkg_00000000000040008000000000000001",
            package::write(runner, &rig.key, Some(&part.through), facts, output),
        )
        .await
        .expect("the runner can write the fast move");
}

async fn copy(rig: &Rig, root: &Path, output: &Path) {
    let runner = &rig.runner;
    runner.set_harness_move_root(root.to_owned());
    rig.host.exports.store(true, Ordering::Relaxed);
    // The rig's launch used a send to admit the session. That run does not belong to
    // this history: its fake host was replaced by the one holding the completed chat.
    runner
        .store
        .write(&rig.key, |tx| {
            for mut run in tx.run_summaries::<RunRecord>()? {
                run.state = "completed".into();
                run.ended_at = Some(runner.now());
                tx.put_run_state(&run.run_id, &run)?;
            }
            for mut send in tx.sends::<SendRecord>()? {
                if matches!(send.state, SendState::Accepted) {
                    send.state = SendState::Retracted;
                    tx.put_send(&send.send_id, &send)?;
                }
            }
            Ok(())
        })
        .unwrap();
    let blocker = runner
        .hold_harness_source(&rig.key, &owner(), Waiting::Holds, false, |_, _, _| Ok(()))
        .await
        .expect("the source can be held for translation");
    assert_eq!(blocker, None);
    let answer = runner
        .translate_broca(Translate {
            session_ref: rig.key.clone(),
            to: "broca".into(),
            model: move_in::Model {
                provider: "sample-provider".into(),
                model: "made-up-model".into(),
            },
            session_name: None,
            through_mid: Some(message_id(LAST)),
            dry_run: false,
            border: None,
        })
        .await
        .expect("the ordinary Model Runner translation accepts the same history");
    assert_eq!(answer["tag_floor"], 0);
    for (field, name) in [("source", "export.json"), ("source_map", "source-map.json")] {
        let path = Path::new(answer[field]["path"].as_str().unwrap());
        let bytes = fs::read(path).unwrap();
        assert_eq!(
            answer[field]["sha256"],
            format!("{:x}", Sha256::digest(&bytes))
        );
        fs::write(output.join(name), bytes).unwrap();
        fs::remove_file(path).unwrap();
    }
}

fn package_contents(
    sample: &Path,
) -> (
    cortexkit_role_llm_runner::harness_move::Header,
    Vec<cortexkit_role_llm_runner::harness_move::Entry>,
) {
    let page = package::page(&sample.join("package"), 0, package::PAGE_MAX).unwrap();
    assert_eq!(page.next_offset, None);
    let mut decoder = Decoder::new(page.data.as_slice()).unwrap();
    let header = decoder.header().clone();
    let mut rows = Vec::new();
    while let Some(row) = decoder.next_entry().unwrap() {
        rows.push(row.entry);
    }
    decoder.finish().unwrap();
    (header, rows)
}

fn named_part(sample: &Path) -> SealedPart {
    let mut parts = package_contents(sample).0.sealed.unwrap().parts;
    assert_eq!(parts.len(), 1);
    parts.pop().unwrap()
}

async fn read_part(data: &Path, part: &SealedPart) -> Reader {
    open_part(data, &keys(), part).await.unwrap()
}

fn role(ordinal: u64) -> &'static str {
    if ordinal % 2 == 1 {
        "user"
    } else {
        "assistant"
    }
}

fn expected() -> Value {
    let spans = spans();
    let before = spans[&(FIRST_UNKNOWN - 1)].1;
    let after = spans[&(LAST_UNKNOWN + 1)].0;
    let undone = spans[&UNDONE_AFTER].1 + 1;
    let above = spans[&LAST].1 + 1;
    let missing: Vec<_> = (before + 1..after).collect();
    let mut lookups = vec![json!({"tag":1,"answer":{"ordinal":1,"part":0}})];
    lookups.extend(missing.iter().map(|tag| {
        json!({"tag":tag,
        "answer":{"code":"unknown_tag","cause":"numbers_unknown"}})
    }));
    lookups.extend([undone, above].map(|tag| json!({"tag":tag,"answer":{"code":"unknown_tag"}})));
    let fast: Vec<_> = (1..=LAST)
        .map(|ordinal| {
            let location = if ordinal <= LAST_SEALED {
                "sealed"
            } else {
                "active"
            };
            let mut row = json!({"ordinal":ordinal, "role":role(ordinal), "location":location});
            if (FIRST_UNKNOWN..=LAST_UNKNOWN).contains(&ordinal) {
                row["unknown"] = json!(true);
            } else {
                let (low, high) = spans[&ordinal];
                row["keeps"] = json!((low..=high).collect::<Vec<_>>());
            }
            row
        })
        .collect();
    let copy: Vec<_> = (1..=LAST)
        .map(|ordinal| {
            json!({"ordinal":ordinal,
        "source_position":ordinal, "gets_new_numbers":true})
        })
        .collect();
    json!({"fast":{"messages":fast,"last_known_before":before,"first_known_after":after,
        "missing_in_stretch":missing,"ordinary_missing":undone,"above_highest":above,
        "lookups":lookups},"copy":{"messages":copy}})
}

fn fast_row(entry: &cortexkit_role_compaction::read::Entry, location: &str) -> Value {
    assert_eq!(entry.mid, message_id(entry.ordinal));
    let tags: Vec<_> = entry.parts.iter().filter_map(|part| part.tag).collect();
    let mut row = json!({"ordinal":entry.ordinal, "role":entry.role, "location":location});
    if entry.numbers_unknown {
        assert!(tags.is_empty());
        row["unknown"] = json!(true);
    } else {
        row["keeps"] = json!(tags);
    }
    row
}

async fn source_rows(rig: &Rig) -> Vec<ClosedMessage> {
    let runner = &rig.runner;
    let history = runner.closed_history(&rig.key).await.unwrap();
    runner
        .closed_page(&history, 1, LAST_SEALED as usize, 1 << 20, None)
        .await
        .unwrap()
        .messages
}

#[tokio::test]
async fn numbers_gap_records_the_same_source_in_both_move_forms() {
    let rig = chat().await;
    let data = crate::tests::module_data_dir();
    rig.runner
        .set_closed_files(ClosedFiles::new(data.path(), Arc::new(SampleKey)));
    let generated = crate::tests::module_data_dir();
    let sample = committed();
    let chosen = std::env::var_os(RECORD).map(|folder| PathBuf::from(folder).join(SET));
    let output = chosen.as_deref().unwrap_or(generated.path());
    fs::create_dir_all(output.join("copy")).unwrap();
    let rows = source_rows(&rig).await;
    assert_eq!(rows.len(), LAST_SEALED as usize);
    let part = if chosen.is_some() {
        let part = seal(data.path(), &rows).await;
        fs::create_dir_all(output.join("part")).unwrap();
        pack(data.path(), &output.join("part"));
        part
    } else {
        unpack(&sample, data.path());
        named_part(&sample)
    };
    let history = rig.runner.closed_history(&rig.key).await.unwrap();
    let active = rig
        .runner
        .in_use_page(
            &history,
            LAST_SEALED + 1,
            LAST as usize,
            1 << 20,
            Some(ClosedBase {
                ordinal: LAST_SEALED,
                tag: part.through.tag_checkpoint,
            }),
        )
        .await
        .unwrap();
    let source = rows
        .iter()
        .map(|row| fast_row(&row.entry, "sealed"))
        .chain(
            active
                .messages
                .iter()
                .map(|row| fast_row(&row.message.entry, "active")),
        )
        .collect::<Vec<_>>();
    assert_eq!(json!(source), expected()["fast"]["messages"]);
    let stored = read_part(data.path(), &part)
        .await
        .page(1, LAST as usize)
        .await
        .unwrap();
    assert_eq!(
        stored,
        rows.into_iter()
            .map(|row| normalize(row).unwrap())
            .collect::<Vec<_>>()
    );
    fast(&rig, &part, &output.join("package")).await;
    copy(&rig, data.path(), &output.join("copy")).await;
    write_json(&output.join("expected.json"), &expected());

    if chosen.is_some() {
        fs::copy(sample.join("README.md"), output.join("README.md")).unwrap();
        fs::write(output.join("SHA256SUMS"), checksums(output)).unwrap();
    } else {
        for dir in ["package", "copy"] {
            assert_eq!(
                files(&output.join(dir)),
                files(&sample.join(dir)),
                "{dir} changed"
            );
        }
        assert_eq!(
            fs::read(output.join("expected.json")).unwrap(),
            fs::read(sample.join("expected.json")).unwrap()
        );
    }
}

#[tokio::test]
async fn numbers_gap_reads_every_recorded_row_and_tag_lookup() {
    let sample = committed();
    let data = crate::tests::module_data_dir();
    unpack(&sample, data.path());
    assert_eq!(
        fs::read_to_string(sample.join("SHA256SUMS")).unwrap(),
        checksums(&sample)
    );
    let expected = read_json(&sample.join("expected.json"));
    let (header, rows) = package_contents(&sample);
    let part = named_part(&sample);
    assert_eq!(part.through.ordinal, LAST_SEALED);
    assert_eq!(part.through.mid, message_id(LAST_SEALED));
    assert_eq!(header.through.mid, message_id(LAST));
    assert_eq!(header.through.source_entry, LAST);
    assert_eq!(
        header.tag_floor,
        Some(expected["fast"]["above_highest"].as_u64().unwrap() - 1)
    );
    let reader = read_part(data.path(), &part).await;
    let sealed = reader.page(1, LAST as usize).await.unwrap();
    let fast = &expected["fast"];
    let mut found: Vec<_> = sealed
        .iter()
        .map(|row| fast_row(&row.entry, "sealed"))
        .collect();
    let mut next = part.through.tag_checkpoint + 1;
    // The sealed checkpoint, not the floor for future assignments, is where the
    // active text and calls resume numbering. The picture never takes a number.
    let mut media = Vec::new();
    for row in rows {
        let ordinal = row.source_entry;
        assert_eq!(row.source_mid, message_id(ordinal));
        let start = next;
        for item in &row.parts {
            match item {
                Part::Text(text) => {
                    assert!(!text.omitted);
                    next += 1;
                }
                Part::Tool(tool) => {
                    assert!(!tool.omitted);
                    next += 1;
                }
                Part::File(file) => {
                    assert!(!file.omitted);
                    media.push((
                        ordinal,
                        file.media_ref.clone(),
                        file.sha256.clone(),
                        file.bytes,
                    ));
                }
                _ => panic!("unexpected active part: {item:?}"),
            }
        }
        found.push(
            json!({"ordinal":ordinal,"role":row.role,"location":"active",
            "keeps":(start..next).collect::<Vec<_>>()}),
        );
    }
    assert_eq!(json!(found), fast["messages"]);
    let [(at, media_ref, digest, bytes)] = media.as_slice() else {
        panic!("one picture in the package")
    };
    assert_eq!(*at, NEW_PICTURE);
    assert_eq!((header.media.count, header.media.bytes), (1, *bytes));
    let folder = sample.join("package");
    let picture_page = package::media_page(&folder, media_ref, 0, package::PAGE_MAX).unwrap();
    assert_eq!(picture_page.next_offset, None);
    assert_eq!(&picture_page.sha256, digest);
    assert_eq!(picture_page.data, STANDARD.decode(SECOND_PNG).unwrap());
    let pictures: Vec<_> = sealed
        .iter()
        .flat_map(|row| {
            row.media
                .iter()
                .map(move |medium| (row.entry.ordinal, medium))
        })
        .collect();
    let [(at, picture)] = pictures.as_slice() else {
        panic!("one picture in the sealed part")
    };
    assert_eq!(*at, OLD_PICTURE);
    assert_eq!(
        picture.bytes.read().unwrap().as_slice(),
        STANDARD.decode(PNG).unwrap()
    );

    let destination = Chat::after(OPENCODE2, Vec::new(), Some(part.through.clone())).await;
    destination
        .runner
        .set_closed_files(ClosedFiles::new(data.path(), Arc::new(SampleKey)));
    destination
        .runner
        .store
        .write(&destination.reference, |tx| {
            tx.start_closed_part(
                "sample-destination",
                LAST_SEALED + 1,
                part.through.tag_checkpoint,
                std::slice::from_ref(&part),
                22_000,
            )
        })
        .unwrap();
    let call = format!("{}/{}", message_id(CITING_CALL), call_id(CITING_CALL));
    for lookup in fast["lookups"].as_array().unwrap() {
        let read = destination
            .runner
            .tag_read(
                &owner(),
                &json!({"tag":lookup["tag"],
            "call_key":call,"window":"history"}),
            )
            .await;
        let actual = match read {
            Ok(answer) => {
                let answer: Value = serde_json::from_str(&answer).unwrap();
                json!({"ordinal":answer["entry"]["ordinal"],"part":answer["part"]})
            }
            Err(error) => {
                let mut answer = json!({"code":error.code});
                if let Some(detail) = error.detail {
                    answer["cause"] = detail["cause"].clone();
                }
                answer
            }
        };
        assert_eq!(actual, lookup["answer"], "tag {}", lookup["tag"]);
    }
    let export = read_json(&sample.join("copy/export.json"));
    let map = read_json(&sample.join("copy/source-map.json"));
    let export = export["messages"].as_array().unwrap();
    let map = map["rows"].as_array().unwrap();
    assert_eq!(export.len(), map.len());
    let copy: Vec<_> = export.iter().zip(map).enumerate().map(|(index, (row, source))| {
        let ordinal = index as u64 + 1;
        assert_eq!(row, &message(ordinal));
        assert_eq!(row["id"], source["id"]);
        assert_eq!(row["id"], source["source_mid"]);
        assert_eq!(row.get("numbers_unknown"), None);
        json!({"ordinal":ordinal,"source_position":source["source_entry"],"gets_new_numbers":true})
    }).collect();
    assert_eq!(json!(copy), expected["copy"]["messages"]);
    assert_eq!(expected, self::expected());
}
