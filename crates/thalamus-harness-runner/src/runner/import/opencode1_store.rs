//! Test stores with OpenCode 1's real tables and made-up chats. The harness module's tests
//! include this file too.
use rusqlite::{params, Connection};
use serde_json::json;
use std::path::Path;

pub const SCHEMA_1_19: &str = include_str!("testdata/opencode1-1.19.6.sql");
/// The harness module's tests need only the newer one.
#[allow(dead_code)]
pub const SCHEMA_1_2: &str = include_str!("testdata/opencode1-1.2.21.sql");

/// A new store with one project, `prj`. It keeps the write-ahead log, as OpenCode's does.
pub fn create(path: &Path, schema: &str) -> Connection {
    let conn = Connection::open(path).unwrap();
    conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA foreign_keys=ON")
        .unwrap();
    conn.execute_batch(schema).unwrap();
    project(&conn, "prj");
    conn
}

pub fn project(conn: &Connection, id: &str) {
    conn.execute(
        "INSERT INTO project (id, worktree, time_created, time_updated, sandboxes)
         VALUES (?1, '/work', 1, 1, '[]')",
        [id],
    )
    .unwrap();
}

/// A main chat of project `prj` that was last used at `updated`.
pub fn chat(conn: &Connection, id: &str, title: &str, version: &str, updated: i64) {
    conn.execute(
        "INSERT INTO session (id, project_id, slug, directory, title, version, time_created, time_updated)
         VALUES (?1, 'prj', 'slug', '/work/chat', ?2, ?3, 1, ?4)",
        params![id, title, version, updated],
    )
    .unwrap();
}

pub fn message(conn: &Connection, chat: &str, id: &str, role: &str, at: i64) {
    let data = if role == "user" {
        json!({"role": role, "time": {"created": at}, "agent": "build",
               "model": {"providerID": "fixture", "modelID": "model"}})
    } else {
        json!({"role": role, "time": {"created": at, "completed": at + 1}, "agent": "build",
               "providerID": "fixture", "modelID": "model"})
    };
    conn.execute(
        "INSERT INTO message (id, session_id, time_created, time_updated, data) VALUES (?1,?2,?3,?3,?4)",
        params![id, chat, at, data.to_string()],
    )
    .unwrap();
}

pub fn part(conn: &Connection, chat: &str, message: &str, id: &str, data: serde_json::Value) {
    conn.execute(
        "INSERT INTO part (id, message_id, session_id, time_created, time_updated, data)
         VALUES (?1,?2,?3,1,1,?4)",
        params![id, message, chat, data.to_string()],
    )
    .unwrap();
}

/// `turns` prompts with an answer each.
pub fn turns(conn: &Connection, chat: &str, turns: usize) {
    let tx = conn.unchecked_transaction().unwrap();
    for turn in 0..turns {
        let at = 100 + 10 * turn as i64;
        for (role, at) in [("user", at), ("assistant", at + 5)] {
            let id = format!(
                "msg_{chat}_{turn:06}_{}",
                if role == "user" { "a" } else { "b" }
            );
            message(&tx, chat, &id, role, at);
            let text = format!("{role} {turn} of {chat}");
            part(
                &tx,
                chat,
                &id,
                &format!("prt_{id}"),
                json!({"type": "text", "text": text}),
            );
        }
    }
    tx.commit().unwrap();
}

/// When [`open_opencode_2`] converted the store: after everything that [`turns`] writes.
#[allow(dead_code)]
pub const CONVERTED_AT: i64 = 10_000;

/// Open the store with OpenCode 2 for the first time: it adds its tables and converts every
/// chat, here chats of text alone. It keeps the ids and the times, and leaves OpenCode 1's own
/// tables as they are.
#[allow(dead_code)]
pub fn open_opencode_2(conn: &Connection) {
    conn.execute_batch(include_str!("testdata/opencode2-2.6.7.sql"))
        .unwrap();
    conn.execute_batch(
        "INSERT INTO session_v2 (id, project_id, parent_id, slug, directory, title, version,
            time_created, time_updated)
         SELECT id, project_id, parent_id, slug, directory, title, version, time_created,
            time_updated FROM session;
         INSERT INTO session_message (id, session_id, type, seq, time_created, time_updated, data)
         SELECT id, session_id, json_extract(data, '$.role'),
            ROW_NUMBER() OVER (PARTITION BY session_id ORDER BY time_created, id) - 1,
            time_created, time_updated,
            (SELECT CASE json_extract(message.data, '$.role')
                WHEN 'user' THEN json_object('text', json_extract(part.data, '$.text'),
                    'time', json_object('created', message.time_created))
                ELSE json_object('agent', 'build',
                    'model', json_object('providerID', 'fixture', 'id', 'model'),
                    'content', json_array(json(part.data)), 'finish', 'stop', 'time',
                    json_object('created', message.time_created, 'completed', message.time_created + 1))
                END FROM part WHERE part.message_id=message.id)
         FROM message;",
    )
    .unwrap();
    conn.execute(
        "INSERT INTO kv VALUES ('migration.v1-v2', '{\"phase\":\"completed\"}', ?1, ?1)",
        [CONVERTED_AT],
    )
    .unwrap();
}

/// Go on with the chat in OpenCode 1: a prompt and an answer at `at`.
#[allow(dead_code)]
pub fn go_on(conn: &Connection, chat: &str, at: i64) {
    for (role, at) in [("user", at), ("assistant", at + 5)] {
        let id = format!("msg_{chat}_later_{at}");
        message(conn, chat, &id, role, at);
        let text = json!({"type": "text", "text": format!("{role} at {at} of {chat}")});
        part(conn, chat, &id, &format!("prt_{id}"), text);
    }
    touch(conn, "session", chat, at + 6);
}

/// Go on with the chat in OpenCode 2, with a prompt.
#[allow(dead_code)]
pub fn go_on_in_2(conn: &Connection, chat: &str, at: i64) {
    let data = json!({"text": format!("OpenCode 2 at {at}"), "time": {"created": at}});
    conn.execute(
        "INSERT INTO session_message (id, session_id, type, seq, time_created, time_updated, data)
         VALUES (?1, ?2, 'user', (SELECT IFNULL(MAX(seq), -1) + 1 FROM session_message
            WHERE session_id=?2), ?3, ?3, ?4)",
        params![format!("msg_{chat}_new_{at}"), chat, at, data.to_string()],
    )
    .unwrap();
    touch(conn, "session_v2", chat, at);
}

/// Change the chat in `table` at `at`, as a new title does.
#[allow(dead_code)]
pub fn touch(conn: &Connection, table: &str, chat: &str, at: i64) {
    let changed = conn.execute(
        &format!("UPDATE {table} SET time_updated=?2 WHERE id=?1"),
        params![chat, at],
    );
    assert_eq!(changed.unwrap(), 1);
}

/// What the Magic Context plugin of OpenCode 1 wrote as the summary of its marker.
pub const PLUGIN_SUMMARY: &str =
    "[Compacted by magic-context — session history is managed by the plugin]";

/// An answer to the message `to`, with every member that OpenCode 2 asks for.
#[allow(dead_code)]
pub fn answer(conn: &Connection, chat: &str, (id, to): (&str, &str), at: i64, text: &str) {
    message(conn, chat, id, "assistant", at);
    conn.execute(
        "UPDATE message SET data=json_set(data, '$.parentID', ?2, '$.mode', 'build', '$.finish', 'stop',
            '$.path', json('{\"cwd\":\"/work\",\"root\":\"/work\"}'), '$.cost', 0, '$.tokens',
            json('{\"input\":1,\"output\":1,\"reasoning\":0,\"cache\":{\"read\":0,\"write\":0}}'))
         WHERE id=?1",
        [id, to],
    )
    .unwrap();
    let data = json!({"type": "text", "text": text});
    part(conn, chat, id, &format!("prt_{id}"), data);
}

/// Compact the chat at the message `id`: a part beside what the message holds, and an answer
/// with the summary. OpenCode 1 does so for a message of its own, the plugin for one of the
/// person's.
#[allow(dead_code)]
pub fn compact(conn: &Connection, chat: &str, id: &str, at: i64, summary: &str) {
    let marker = json!({"type": "compaction", "auto": true});
    part(conn, chat, id, &format!("prt_{id}_marker"), marker);
    let summarized = format!("{id}_summary");
    answer(conn, chat, (&summarized, id), at, summary);
    conn.execute(
        "UPDATE message SET data=json_set(data, '$.summary', json('true')) WHERE id=?1",
        [summarized],
    )
    .unwrap();
}

/// Take the time of completion out of the summary of the message `id`, which older releases of
/// the plugin didn't write. OpenCode 2 then stores nothing of the message.
#[allow(dead_code)]
pub fn uncompleted(conn: &Connection, id: &str) {
    let changed = conn.execute(
        "UPDATE message SET data=json_remove(data, '$.time.completed') WHERE id=?1",
        [format!("{id}_summary")],
    );
    assert_eq!(changed.unwrap(), 1);
}

/// A message of the person's.
pub struct Prompt {
    pub name: &'static str,
    /// The end of each part's id, and the part.
    pub parts: Vec<(&'static str, serde_json::Value)>,
    /// Whether it holds anything of the person's.
    pub own: bool,
}

/// Messages of every kind that OpenCode 2 treats in a way of its own, with made-up contents.
#[allow(dead_code)]
pub fn prompts() -> Vec<Prompt> {
    const PIXEL: &str = "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+jA1sAAAAASUVORK5CYII=";
    let text = |text: &str| json!({"type": "text", "text": text});
    let file = |mime: &str, url: &str| json!({"type": "file", "mime": mime, "url": url});
    let named = |mime: &str, url: &str, name: &str| json!({"type": "file", "mime": mime, "url": url, "filename": name});
    let quoted = |value: &str, start: u64| json!({"value": value, "start": start, "end": start + value.len() as u64});
    let own = |name, parts| Prompt {
        name,
        parts,
        own: true,
    };
    let others = |name, parts| Prompt {
        name,
        parts,
        own: false,
    };
    let mut picture = named("image/png", PIXEL, "pixel.png");
    picture["source"] =
        json!({"type": "file", "path": "/work/pixel.png", "text": quoted("[Image 1]", 4)});
    let mut symbol = named("text/x-rust", "file:///work/lib.rs?start=1", "lib.rs");
    symbol["source"] = json!({"type": "symbol", "path": "/work/lib.rs", "name": "main", "kind": 12,
        "range": {"start": {"line": 1, "character": 0}, "end": {"line": 2, "character": 1}},
        "text": quoted("@main", 0)});
    let resource = json!({"type": "resource", "clientName": "notes", "uri": "notes://today",
        "text": quoted("@today", 2)});
    let mut resource_elsewhere = file("text/plain", "https://example.com/today");
    resource_elsewhere["source"] = resource.clone();
    let mut resource_here = named("text/plain", "data:text/plain;base64,VG9kYXk=", "today.txt");
    resource_here["source"] = resource;
    vec![
        own("one text", vec![("a", text("Which roses need water?"))]),
        own(
            "texts of the person's and of OpenCode's",
            vec![
                ("a", text("First")),
                (
                    "b",
                    json!({"type": "text", "text": "Never sent", "ignored": true}),
                ),
                (
                    "c",
                    json!({"type": "text", "text": "Added", "synthetic": true}),
                ),
                ("d", text("")),
                (
                    "e",
                    json!({"type": "text", "text": "Last\n", "synthetic": false, "ignored": false}),
                ),
            ],
        ),
        own(
            "a picture and its place",
            vec![("a", text("See [Image 1]")), ("b", picture)],
        ),
        own("a picture alone", vec![("a", file("image/png", PIXEL))]),
        own(
            "files written in their address",
            vec![
                (
                    "a",
                    named("text/plain", "data:text/plain,a%20b%C3%A9%2Cc%25", ""),
                ),
                (
                    "b",
                    named(
                        "text/plain",
                        "data:text/plain;charset=utf-8;base64,aGk=",
                        "hi.txt",
                    ),
                ),
                ("c", file("text/plain", "data:,")),
            ],
        ),
        own(
            "files that lie elsewhere",
            vec![
                ("a", text("Before")),
                (
                    "b",
                    named("text/markdown", "file:///work/notes.md", "notes.md"),
                ),
                ("c", file("application/pdf", "https://example.com/a.pdf")),
                ("d", resource_elsewhere),
                ("e", named("text/plain", "file:///work/unnamed", "")),
                ("f", symbol),
                ("g", file("image/png", "DATA:image/png;base64,AAAA")),
                ("h", text("After")),
            ],
        ),
        own(
            "a file of a server",
            vec![("a", text("On @today")), ("b", resource_here)],
        ),
        own(
            "agents",
            vec![
                ("a", text("@review and plan")),
                (
                    "b",
                    json!({"type": "agent", "name": "review", "source": quoted("@review", 0)}),
                ),
                ("c", json!({"type": "agent", "name": "plan"})),
            ],
        ),
        others(
            "an agent alone",
            vec![("a", json!({"type": "agent", "name": "review"}))],
        ),
        own(
            "parts by the order of their ids",
            [
                "b", "B", "a", "A2", "a10", "a9", "a-1", "a_1", "9", "Z", "z", "ab", "Aa", "aA",
                "aa",
            ]
            .map(|id| (id, text(id)))
            .into(),
        ),
        own(
            "other forms of base64",
            [
                ("a", "-_-_"),
                ("b", "aGk"),
                ("c", "aG\nk="),
                ("d", "aGl="),
                ("e", "aGkaG"),
                ("f", " aGk= "),
                ("g", ""),
            ]
            .map(|(id, body)| {
                (
                    id,
                    file("image/png", &format!("data:image/png;base64,{body}")),
                )
            })
            .into(),
        ),
        own(
            "parts that can't be read",
            vec![
                ("a", json!({"type": "text"})),
                ("b", json!({"type": "file", "url": PIXEL})),
                ("c", json!({"type": "of a plugin", "text": "Unknown"})),
                (
                    "d",
                    json!({"type": "agent", "name": "review", "source": {"value": "@review"}}),
                ),
                (
                    "e",
                    json!({"type": "text", "text": "Not a flag", "ignored": "yes"}),
                ),
                ("f", text("Readable")),
            ],
        ),
        own(
            "letters that JSON writes in several ways",
            vec![(
                "a",
                text("\"q\" \\ / \u{1} \u{8}\u{c}\t\u{7f} \u{2028} é 😀 </b>"),
            )],
        ),
        own(
            "work for another agent",
            vec![
                (
                    "a",
                    json!({"type": "subtask", "prompt": "Look", "description": "Look", "agent": "plan"}),
                ),
                ("b", text("Look into it")),
            ],
        ),
        own(
            "a file without contents",
            vec![
                ("a", text("Nothing here")),
                ("b", file("image/png", "data:image/png")),
            ],
        ),
        others(
            "only a file without contents",
            vec![("a", file("image/png", "data:image/png"))],
        ),
        others("blanks", vec![("a", text(" \n"))]),
        others(
            "nothing that is sent",
            vec![(
                "a",
                json!({"type": "text", "text": "Never sent", "ignored": true}),
            )],
        ),
        others(
            "only what OpenCode added",
            vec![(
                "a",
                json!({"type": "text", "text": "Added", "synthetic": true}),
            )],
        ),
        others("nothing", vec![]),
    ]
}

/// The id of the message number `at` of [`prompts`] in `chat`.
#[allow(dead_code)]
pub fn prompt_id(chat: &str, at: usize) -> String {
    format!("msg_{chat}_{at:02}")
}

/// A chat with all [`prompts`] and an answer to each. In one that is `marked`, the plugin has
/// marked every prompt.
#[allow(dead_code)]
pub fn prompt_chat(conn: &Connection, chat_id: &str, marked: bool) {
    chat(conn, chat_id, "Every kind", "1.19.6", 1);
    for (at, prompt) in prompts().into_iter().enumerate() {
        let id = prompt_id(chat_id, at);
        let time = 1_790_000_000_000 + 100 * at as i64;
        message(conn, chat_id, &id, "user", time);
        for (end, data) in prompt.parts {
            part(
                conn,
                chat_id,
                &id,
                &format!("prt_{chat_id}_{at:02}_{end}"),
                data,
            );
        }
        if marked {
            compact(conn, chat_id, &id, time + 10, PLUGIN_SUMMARY);
        }
        answer(
            conn,
            chat_id,
            (&format!("{id}_answer"), &id),
            time + 20,
            "Answered.",
        );
    }
    // The column says when a message was made, also where its data says something else.
    conn.execute(
        "UPDATE message SET time_created=time_created+1 WHERE session_id=?1",
        [chat_id],
    )
    .unwrap();
}
