//! Reading the package of another module, page by page, into a private folder of this module.
//!
//! The other module says how many bytes there are, and it can be wrong, slow or gone at any
//! page. So nothing it sends is used before the whole was checked: each page against its own
//! digest, the package against the size and digest that the coordinator named, and each photo or
//! file against those that the package names. What was announced is also the most that is ever
//! written, so a source that never ends can't fill the disk.
//!
//! The folder holds a chat's words. It belongs to one import, and it is deleted when that import
//! is over, however it ended ([`Fetched`]), and at the next start after a stop ([`clean`]). A
//! repeated import therefore reads everything again.

use super::{files, package, source, unavailable, Refusal};
use crate::private_fs;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cortexkit_role_llm_runner::{
    content_digest::sha256_hex,
    errors::{self, HARNESS_MOVE_SOURCE_UNAVAILABLE},
    harness_move::{Decoder, Header},
    ops,
    sealed::ImportPackage,
};
use serde::Deserialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::HashSet,
    fs::File,
    io::{BufReader, Write},
    path::{Path, PathBuf},
    time::Duration,
};

/// The most bytes to ask for at once, which is the most that a page may have.
const PAGE: u64 = package::PAGE_MAX;
/// The largest package file. No runner writes a larger one.
const PACKAGE_MAX: u64 = 64 << 20;
/// How long one page may take, and how long all of them together.
const PAGE_WAIT: Duration = Duration::from_secs(30);
const ALL_PAGES: Duration = Duration::from_secs(10 * 60);
/// How often a page is asked for whose bytes don't have the digest beside them.
const TRIES: usize = 3;
/// Every folder here belongs to an import that runs now.
const FOLDER: &str = "harness-move-fetches";

/// Opens the route to the module whose package an import names.
#[async_trait::async_trait]
pub trait PackageSource: Send + Sync {
    /// `session` names the new session. The other module finds the chat by the package.
    async fn open(&self, module: &str, session: &str) -> Result<Box<dyn PackageRoute>, PageError>;
}

/// The other module's `llm-runner/v1` role.
#[async_trait::async_trait]
pub trait PackageRoute: Send + Sync {
    async fn call(&self, method: &str, params: Value, wait: Duration) -> Result<Value, PageError>;
}

/// Why a page didn't come.
#[derive(Clone, Debug)]
pub enum PageError {
    /// The other module's own refusal.
    Refused { code: String, message: String },
    /// No answer: the module is away, starting again or too slow.
    Away(String),
}

fn away(why: &str) -> Refusal {
    Refusal::new(
        HARNESS_MOVE_SOURCE_UNAVAILABLE,
        &format!("the package can't be read from the runner that wrote it now: {why}"),
        None,
    )
}

fn invalid(reason: &str) -> Refusal {
    source::invalid(reason, None)
}

impl From<PageError> for Refusal {
    fn from(error: PageError) -> Self {
        match error {
            PageError::Refused { code, message } => match code.as_str() {
                errors::HARNESS_MOVE_PACKAGE_GONE
                | errors::HARNESS_MOVE_NOT_PERMITTED
                | errors::HARNESS_MOVE_MEDIA_GONE => Refusal::new(&code, &message, None),
                // The announced size reaches further than the package.
                errors::INVALID_PARAMS => invalid("size_mismatch"),
                _ => away(&format!("{code}: {message}")),
            },
            PageError::Away(why) => away(&why),
        }
    }
}

#[derive(Deserialize)]
struct Page {
    package_id: String,
    #[serde(default)]
    media_ref: Option<String>,
    offset: u64,
    data_base64: String,
    sha256: String,
    next_offset: Option<u64>,
}

/// A package that was read whole. Its files go when this is dropped.
pub(super) struct Fetched {
    folder: private_fs::TempDir,
    pub header: Header,
    /// The ids of the package's messages and their numbers, in order.
    pub messages: Vec<(String, u64)>,
}

impl Fetched {
    pub fn folder(&self) -> &Path {
        self.folder.path()
    }
}

/// Delete what an import left behind that this module was stopped in. Call it before the first
/// import.
pub(super) fn clean(root: &Path) -> std::io::Result<()> {
    let folder = root.join(FOLDER);
    if private_fs::directory_chain(&folder)? {
        std::fs::remove_dir_all(&folder)?;
    }
    Ok(())
}

/// Read `package` and its media through `route` into a folder of their own under `root`.
pub(super) async fn fetch(
    route: &dyn PackageRoute,
    root: &Path,
    package: &ImportPackage,
) -> Result<Fetched, Refusal> {
    tokio::time::timeout(ALL_PAGES, fetch_all(route, root, package))
        .await
        .map_err(|_| away("it took too long"))?
}

async fn fetch_all(
    route: &dyn PackageRoute,
    root: &Path,
    package: &ImportPackage,
) -> Result<Fetched, Refusal> {
    if package.bytes > PACKAGE_MAX {
        return Err(invalid("package_too_large"));
    }
    let parent = root.join(FOLDER);
    let folder = package::blocking(move || {
        files::parents(&parent.join("any"))?;
        private_fs::temp_dir_in(&parent, |path, error| {
            tracing::warn!(path = %path.display(), %error, "a fetched move package couldn't be deleted");
        })
        .map_err(unavailable)
    })
    .await?;
    let file = folder.path().join(package::PACKAGE);
    let whole = Whole {
        package: &package.package_id,
        media_ref: None,
        bytes: package.bytes,
        sha256: &package.sha256,
    };
    whole.read(route, file.clone()).await?;
    let (header, messages, media) = package::blocking(move || contents(&file)).await?;
    if header.package_id != package.package_id
        || header.source.runner_module != package.runner_module
    {
        return Err(source::invalid("header_mismatch", Some(1)));
    }
    if !media.is_empty() {
        let into = folder.path().join(package::MEDIA);
        let made = into.clone();
        package::blocking(move || private_fs::create_dir(&made).map_err(unavailable)).await?;
        for medium in &media {
            let whole = Whole {
                package: &package.package_id,
                media_ref: Some(&medium.media_ref),
                bytes: medium.bytes,
                sha256: &medium.sha256,
            };
            // The digest names the file, so it has to be one.
            let file = into.join(digest_name(&medium.sha256)?);
            whole.read(route, file).await.map_err(|refusal| {
                // No harness here stores a message without the bytes that it shows.
                if refusal.code == errors::HARNESS_MOVE_MEDIA_GONE {
                    package::media_gone(&medium.sha256)
                } else {
                    refusal
                }
            })?;
        }
    }
    Ok(Fetched {
        folder,
        header,
        messages,
    })
}

fn digest_name(sha256: &str) -> Result<&str, Refusal> {
    let digit = |byte: u8| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte);
    if sha256.len() == 64 && sha256.bytes().all(digit) {
        Ok(sha256)
    } else {
        Err(invalid("invalid_media_reference"))
    }
}

struct Medium {
    media_ref: String,
    sha256: String,
    bytes: u64,
}

type Contents = (Header, Vec<(String, u64)>, Vec<Medium>);

/// Read the package file to its end, and answer what it holds: the media once for each content.
fn contents(file: &Path) -> Result<Contents, Refusal> {
    let file = private_fs::open_regular(file).map_err(unavailable)?;
    let mut decoder = Decoder::new(BufReader::new(file)).map_err(source::broken)?;
    let header = decoder.header().clone();
    let (mut messages, mut media) = (Vec::new(), Vec::new());
    let mut seen = HashSet::new();
    while let Some(found) = decoder.next_entry().map_err(source::broken)? {
        let entry = found.entry;
        for (media_ref, sha256, bytes) in source::files(&entry) {
            if seen.insert(sha256.to_owned()) {
                media.push(Medium {
                    media_ref: media_ref.to_owned(),
                    sha256: sha256.to_owned(),
                    bytes,
                });
            }
        }
        messages.push((entry.source_mid, entry.source_entry));
    }
    decoder.finish().map_err(source::broken)?;
    Ok((header, messages, media))
}

/// The package file or one of its media, as it was announced.
struct Whole<'a> {
    package: &'a str,
    media_ref: Option<&'a str>,
    bytes: u64,
    sha256: &'a str,
}

impl Whole<'_> {
    /// Read all pages into the new file `path`.
    async fn read(&self, route: &dyn PackageRoute, path: PathBuf) -> Result<(), Refusal> {
        let created =
            package::blocking(move || private_fs::create_file(&path).map_err(unavailable));
        let mut file = created.await?;
        let mut digest = Sha256::new();
        let mut offset = 0;
        loop {
            let (data, last) = self.page(route, offset).await?;
            offset += data.len() as u64;
            digest.update(&data);
            file = package::blocking(move || {
                file.write_all(&data).map_err(unavailable)?;
                Ok::<File, _>(file)
            })
            .await?;
            if last {
                break;
            }
        }
        if offset != self.bytes {
            return Err(invalid("size_mismatch"));
        }
        if format!("{:x}", digest.finalize()) != self.sha256 {
            return Err(invalid("digest_mismatch"));
        }
        package::blocking(move || file.sync_all().map_err(unavailable)).await
    }

    /// The bytes from `offset`, and whether they are the last ones. They never go past the
    /// announced size, and every page but the last brings the end nearer.
    async fn page(
        &self,
        route: &dyn PackageRoute,
        offset: u64,
    ) -> Result<(Vec<u8>, bool), Refusal> {
        let (method, mut params) = (
            match self.media_ref {
                Some(_) => ops::HARNESS_MOVE_MEDIA_PAGE,
                None => ops::HARNESS_MOVE_PACKAGE_PAGE,
            },
            json!({"package_id": self.package, "offset": offset, "limit": PAGE}),
        );
        if let Some(media_ref) = self.media_ref {
            params["media_ref"] = json!(media_ref);
        }
        for _ in 0..TRIES {
            let answer = route.call(method, params.clone(), PAGE_WAIT);
            let answer = tokio::time::timeout(PAGE_WAIT, answer)
                .await
                .map_err(|_| away("a page took too long"))??;
            let page: Page = serde_json::from_value(answer).map_err(|_| invalid("invalid_page"))?;
            let data = STANDARD
                .decode(&page.data_base64)
                .map_err(|_| invalid("invalid_page"))?;
            if sha256_hex(&data) != page.sha256 {
                continue;
            }
            if page.package_id != self.package
                || page.media_ref.as_deref() != self.media_ref
                || page.offset != offset
                || data.len() as u64 > PAGE
            {
                return Err(invalid("page_mismatch"));
            }
            let end = offset + data.len() as u64;
            if end > self.bytes {
                return Err(invalid("size_mismatch"));
            }
            return match page.next_offset {
                None => Ok((data, true)),
                Some(next) if next != end || data.is_empty() => Err(invalid("page_mismatch")),
                // Nothing announced is left, and still there is more.
                Some(_) if end == self.bytes => Err(invalid("size_mismatch")),
                Some(_) => Ok((data, false)),
            };
        }
        Err(invalid("page_digest_mismatch"))
    }
}

#[cfg(test)]
mod tests;
