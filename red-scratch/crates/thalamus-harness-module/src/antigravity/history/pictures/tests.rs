use super::*;

const FOLDER: &str = "file:///chat/brain/c/.system_generated/steps/22";
const OWN: Option<&str> = Some("c/.system_generated/steps/22/");

fn recorded_picture(name: &str) -> Recorded<'_> {
    Recorded {
        mime: "image/png",
        bytes: Some(b"x"),
        names: vec![name],
        line: None,
        recorded: true,
    }
}

fn line(name: &str) -> String {
    format!("[Resource offloaded to {name}]")
}

/// Only the agent's own lines name pictures: the ones its record proves, and the ones that name
/// a file of the very folder it writes the step's files to.
#[test]
fn only_the_agents_own_lines_name_pictures() {
    let small = format!("{FOLDER}/media_0.png");
    let own = [line(&small), line(&format!("{FOLDER}/media_1.jpg"))].join("\n");
    let tools = [
        line(&small),
        line(&format!("{FOLDER}/media_1.jpg")),
        line("file:///tmp/media_0.png"),
        line(&format!("{FOLDER}/notes.txt")),
        line(&format!("{FOLDER}/sub/media_2.png")),
    ];
    for tool in &tools {
        let text = format!("{tool}\n{own}");
        let mut found = vec![recorded_picture(&small)];
        find_lines(&text, OWN, &mut found);
        let marks: Vec<Mark> = found.iter().map(Recorded::mark).collect();
        assert_eq!(marks.len(), 2, "{tool}");
        assert_eq!((marks[0].line, marks[0].sent), (Some(1), true));
        assert_eq!((marks[1].line, marks[1].sent), (Some(2), false));
        assert_eq!(found[1].mime, "image/jpeg");
        assert_eq!(without_lines(&text, &marks), *tool);
    }
}

/// After a move to another computer the lines still name the old one's folder. The picture is
/// found below the chat's own, and never in another conversation's or step's.
#[test]
fn a_line_from_another_computer_names_the_chats_own_picture() {
    let marks = |name: &str| {
        let mut found = Vec::new();
        let text = line(name);
        find_lines(&text, OWN, &mut found);
        found.iter().map(Recorded::mark).collect::<Vec<_>>()
    };
    let rest = "brain/c/.system_generated/steps/22/media_0.png";
    let name = format!("file:///elsewhere/of/someone/{rest}");
    assert_eq!(marks(&name).len(), 1);
    let home = Path::new("/here/home");
    let journal = super::super::path(home, uuid::Uuid::nil());
    assert_eq!(
        own_file(&journal, &name).unwrap(),
        home.join(".gemini/antigravity-cli").join(rest)
    );
    for other in [
        "file:///chat/brain/d/.system_generated/steps/22/media_0.png",
        "file:///chat/brain/c/.system_generated/steps/23/media_0.png",
        "file:///chat/c/.system_generated/steps/22/media_0.png",
    ] {
        assert!(marks(other).is_empty(), "{other}");
    }
    // Without the folder that the step names, a line proves nothing.
    let text = line(&name);
    let mut found = Vec::new();
    find_lines(&text, None, &mut found);
    assert!(found.is_empty());
}

/// A name leads to a file only below the chat's own folder, wherever that stands now.
#[test]
fn a_picture_is_read_only_from_the_chats_own_folder() {
    let tmp = tempfile::tempdir().unwrap();
    let home = tmp.path().join("home");
    let journal = super::super::path(&home, uuid::Uuid::nil());
    let brain = home.join(".gemini/antigravity-cli/brain/c/.user_uploaded");
    std::fs::create_dir_all(&brain).unwrap();
    std::fs::write(brain.join("a.png"), b"picture").unwrap();
    std::fs::write(tmp.path().join("secret"), b"secret").unwrap();
    // The path is from before the chat's folder moved.
    let name = "/old/home/.gemini/antigravity-cli/brain/c/.user_uploaded/a.png";
    let file = own_file(&journal, name).unwrap();
    assert_eq!(read(&file).unwrap().unwrap(), b"picture");
    assert!(own_file(&journal, "/etc/passwd").is_none());
    assert!(own_file(&journal, "/x/brain/../../../../../secret").is_none());
    assert_eq!(read(&brain.join("gone.png")).unwrap(), None);
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(tmp.path().join("secret"), brain.join("link.png")).unwrap();
        assert_eq!(read(&brain.join("link.png")).unwrap(), None);
    }
}
