use super::{append_page, cache, Snapshot};
use crate::Error;
use fusiform_protocol::CatalogGetResponse;
use std::{
    ffi::OsString,
    fs,
    path::{Path, PathBuf},
};

pub const SUBCOMMAND: &str = "model-facts";

#[derive(Debug)]
struct Render {
    catalog: PathBuf,
    base: PathBuf,
    out: PathBuf,
    diff: bool,
}

pub fn run(args: Vec<OsString>) -> i32 {
    if matches!(args.as_slice(), [flag] if flag == "--help" || flag == "-h") {
        print!("{}", crate::cli::command_usage(SUBCOMMAND).unwrap());
        return 0;
    }
    if matches!(args.as_slice(), [name, flag] if name == "render" && (flag == "--help" || flag == "-h"))
    {
        print!(
            "{}",
            crate::cli::subcommand_usage(SUBCOMMAND, "render").unwrap()
        );
        return 0;
    }
    match parse(args).and_then(|args| render(&args)) {
        Ok(()) => 0,
        Err(error) => {
            eprintln!("{SUBCOMMAND}: {error}");
            1
        }
    }
}

fn parse(args: Vec<OsString>) -> Result<Render, Error> {
    let mut args = args.into_iter();
    if args.next().is_none_or(|name| name != "render") {
        return Err("expected the render subcommand (see model-facts --help)".into());
    }
    let (mut catalog, mut base, mut out, mut diff) = (None, None, None, false);
    while let Some(flag) = args.next() {
        let option = match flag.to_str() {
            Some("--catalog") => &mut catalog,
            Some("--base") => &mut base,
            Some("--out") => &mut out,
            Some("--diff") if !diff => {
                diff = true;
                continue;
            }
            _ => return Err("unknown or repeated render option".into()),
        };
        if option.is_some() {
            return Err("repeated render option".into());
        }
        *option = Some(PathBuf::from(
            args.next()
                .filter(|value| !value.to_string_lossy().starts_with("--"))
                .ok_or("missing render option value")?,
        ));
    }
    Ok(Render {
        catalog: catalog.ok_or("missing --catalog")?,
        base: base.ok_or("missing --base")?,
        out: out.ok_or("missing --out")?,
        diff,
    })
}

pub(super) fn read_snapshot(dir: &Path) -> Result<Snapshot, Error> {
    let mut paths: Vec<_> = fs::read_dir(dir)?
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .map(|entry| entry.path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "json"))
        .collect();
    paths.sort_unstable();
    let (mut ordinary, mut planes) = (None, Vec::new());
    for path in paths {
        let reply: CatalogGetResponse = serde_json::from_slice(&fs::read(&path)?)
            .map_err(|error| format!("{}: {error}", path.display()))?;
        if reply.plane.is_some() {
            planes.push(reply);
        } else if let Some(first) = &mut ordinary {
            append_page(first, reply)?;
        } else {
            ordinary = Some(reply);
        }
    }
    let ordinary = ordinary.ok_or("no ordinary catalog.get reply")?;
    if ordinary.next_page_token.is_some() {
        return Err("missing ordinary catalog.get page".into());
    }
    let mut snapshot = Snapshot::new(ordinary);
    for reply in planes {
        let plane = reply.plane.as_ref().unwrap().clone();
        snapshot.add_plane(&plane.provider_id, &plane.auth_method, reply)?;
    }
    if !snapshot.planes.is_empty() {
        return Err("missing catalog.get reply for a login plane".into());
    }
    Ok(snapshot)
}

fn render(args: &Render) -> Result<(), Error> {
    let snapshot = read_snapshot(&args.catalog)?;
    let base: serde_json::Value = serde_json::from_slice(&fs::read(&args.base)?)?;
    let models = snapshot.render_models(base.clone())?;
    let dir = cache::prepare(&args.out)?;
    let paths = cache::publish(&dir, &snapshot, Some(&models), None)?;
    if args.diff {
        for line in snapshot.changes(&base, &models) {
            println!("{line}");
        }
    }
    println!("{}", paths.facts.display());
    if let Some(path) = paths.models {
        println!("{}", path.display());
    }
    Ok(())
}
