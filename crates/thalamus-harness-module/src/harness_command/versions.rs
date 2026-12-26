//! What `ck harness status` says of a program's version: whether CortexKit has tested it, and
//! how to get a newer one that it has tested.

use std::path::{Component, Path};

use super::{
    flow::Row,
    pi,
    texts::{Asked, OPENCODE},
};

/// Stands behind the words that say where a usable program comes from.
pub(super) fn mark(row: &Row) -> &'static str {
    match row.label.as_deref() {
        Some("not_verified_yet") => " (not verified yet)",
        _ => "",
    }
}

/// The end of the line of a program that can be used: a newer version, and what to do for it.
/// Empty when there is nothing newer.
pub(super) fn newer(row: &Row) -> String {
    let install = Asked::Install(&row.harness).command();
    let own_copy = row.source.as_deref() == Some("thalamus");
    if row.waits_for_idle && own_copy {
        return ". The running chats still use the version before it. CortexKit changes over when none of them is working.".into();
    }
    match (&row.newer_version, row.source.as_deref()) {
        (Some(newer), Some("thalamus")) => {
            format!(". Version {newer} is newer and tested. To get it now, run {install}.")
        }
        (Some(newer), Some("person")) => {
            let path = row.path.as_deref().map(Path::new);
            // What is in PATH is often a link into the place where the updater keeps programs.
            let real = path.and_then(|path| path.canonicalize().ok());
            let command = real
                .as_deref()
                .or(path)
                .and_then(|path| update_command(&row.harness, path));
            let how = match command {
                Some(command) => format!("To update yours, run `{command}`."),
                None => "Update it the way you installed it.".into(),
            };
            format!(". Version {newer} is newer and tested. {how}")
        }
        // The program stays the same, and only the plugins that belong to it are newer.
        (None, Some("thalamus")) if row.update_available == Some(true) => {
            format!(". Newer sign-in plugins for it are there. To get them now, run {install}.")
        }
        _ => String::new(),
    }
}

/// The command of the tool that put `harness` at `path`, as far as the path tells the tool.
fn update_command(harness: &str, path: &Path) -> Option<String> {
    let package = match harness {
        "claude-code" => Some("@anthropic-ai/claude-code"),
        OPENCODE => Some("@opencode/cli"),
        pi::PI => Some(crate::pi_program::find::PACKAGE),
        _ => None,
    };
    let names: Vec<_> = path
        .components()
        .filter_map(|part| match part {
            Component::Normal(name) => name.to_str(),
            _ => None,
        })
        .collect();
    let after = |folders: &[&str]| {
        let at = names.windows(folders.len()).position(|at| at == folders)?;
        names.get(at + folders.len()).copied()
    };
    if let Some(formula) = after(&["Cellar"]) {
        return Some(format!("brew upgrade {formula}"));
    }
    if let Some(cask) = after(&["Caskroom"]) {
        return Some(format!("brew upgrade --cask {cask}"));
    }
    if let Some(app) = after(&["scoop", "apps"]) {
        return Some(format!("scoop update {app}"));
    }
    // The folders in which Claude Code's and Pi's own installers keep the versions.
    if harness == "claude-code" && after(&["share", "claude", "versions"]).is_some() {
        return Some("claude update".into());
    }
    if harness == pi::PI && after(&[".pi", "agent"]).is_some() {
        return Some("pi update".into());
    }
    let package = package?;
    if after(&[".volta", "tools", "image", "packages"]).is_some() {
        return Some(format!("volta install {package}@latest"));
    }
    if after(&["install", "global", "node_modules"]).is_some() {
        return Some(format!("bun add --global {package}@latest"));
    }
    // npm's folder of global packages, on Unix and on Windows.
    let npm = after(&["lib", "node_modules"]).or_else(|| after(&["npm", "node_modules"]));
    npm.map(|_| format!("npm install -g {package}@latest"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_place_of_a_program_tells_which_command_updates_it() {
        for (harness, path, command) in [
            (
                "claude-code",
                "/home/a/.local/share/claude/versions/2.1.350",
                Some("claude update"),
            ),
            (
                "claude-code",
                "/usr/local/lib/node_modules/@anthropic-ai/claude-code/bin/claude.exe",
                Some("npm install -g @anthropic-ai/claude-code@latest"),
            ),
            (
                "claude-code",
                "/opt/homebrew/Caskroom/claude-code/2.1.350/claude",
                Some("brew upgrade --cask claude-code"),
            ),
            (
                OPENCODE,
                "/opt/homebrew/Cellar/opencode/2.6.6/bin/opencode",
                Some("brew upgrade opencode"),
            ),
            (
                OPENCODE,
                "/home/a/.bun/install/global/node_modules/@opencode/cli-linux-x64/bin/opencode",
                Some("bun add --global @opencode/cli@latest"),
            ),
            (
                pi::PI,
                "/home/a/.nvm/versions/node/v24.1.0/lib/node_modules/@earendil-works/pi-coding-agent/dist/bundle/cli.js",
                Some("npm install -g @earendil-works/pi-coding-agent@latest"),
            ),
            (
                pi::PI,
                "/home/a/.pi/agent/install/releases/1.11.0/dist/cli.js",
                Some("pi update"),
            ),
            (
                OPENCODE,
                "/home/a/.volta/tools/image/packages/@opencode/cli/bin/opencode",
                Some("volta install @opencode/cli@latest"),
            ),
            // Nothing says who put these there.
            (OPENCODE, "/home/a/.opencode/bin/opencode", None),
            ("antigravity", "/usr/local/bin/agy", None),
            ("antigravity", "/usr/local/lib/node_modules/agy/agy", None),
        ] {
            assert_eq!(
                update_command(harness, Path::new(path)).as_deref(),
                command,
                "{path}"
            );
        }
    }
}
