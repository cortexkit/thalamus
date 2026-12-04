use std::path::{Path, PathBuf};

pub(crate) struct Versions {
    pub(crate) loader: PathBuf,
    pub(crate) a: PathBuf,
    pub(crate) b: PathBuf,
    pub(crate) again: PathBuf,
    pub(crate) broken: PathBuf,
    pub(crate) imports: PathBuf,
}

fn copy_folder(source: &Path, destination: &Path) {
    std::fs::create_dir_all(destination).unwrap();
    for entry in std::fs::read_dir(source).unwrap() {
        let entry = entry.unwrap();
        // Installed development dependencies are not part of a staged version.
        if entry.file_name() == "node_modules" {
            continue;
        }
        let target = destination.join(entry.file_name());
        if entry.path().is_dir() {
            copy_folder(&entry.path(), &target);
        } else {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

pub(crate) fn stage_loader(host: &str, root: &Path) -> PathBuf {
    let source = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(host)
        .join("thalamus/loader");
    let loader = root.join("loader");
    copy_folder(&source, &loader);
    if host == "opencode2-plugin" {
        std::fs::write(
            loader.join("package.json"),
            r#"{"name":"thalamus-real-loader-test","type":"module","main":"./index.ts"}"#,
        )
        .unwrap();
    }
    loader
}

impl Versions {
    pub(crate) fn new(host: &str) -> Self {
        let root = super::scratch::scratch(&format!("real-{host}-versions"));
        let source = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../..")
            .join(host)
            .join("thalamus");
        let loader = stage_loader(host, &root);
        let a = root.join("a");
        let b = root.join("b");
        let again = root.join("a-prime");
        for folder in [&a, &b, &again] {
            copy_folder(&source, folder);
        }
        for (folder, comment) in [(&b, "B"), (&again, "A prime")] {
            let entry = folder.join("index.ts");
            let original = std::fs::read_to_string(&entry).unwrap();
            std::fs::write(entry, format!("{original}\n// Staged version {comment}.\n")).unwrap();
        }
        let broken = root.join("c");
        let imports = root.join("c-imports");
        std::fs::create_dir(&broken).unwrap();
        std::fs::write(
            broken.join("index.ts"),
            format!(
                "import {{ appendFileSync }} from 'node:fs';\nappendFileSync({}, 'import\\n');\nthrow new Error('REAL_LOADER_VERSION_C');\n",
                serde_json::to_string(&imports).unwrap()
            ),
        )
        .unwrap();
        let versions = Self {
            loader,
            a,
            b,
            again,
            broken,
            imports,
        };
        assert_ne!(Self::digest(&versions.a), Self::digest(&versions.b));
        assert_ne!(Self::digest(&versions.a), Self::digest(&versions.again));
        assert_ne!(Self::digest(&versions.b), Self::digest(&versions.again));
        versions
    }

    pub(crate) fn digest(folder: &Path) -> String {
        crate::holder_launch::digest::content_digest(folder).unwrap()
    }

    pub(crate) fn assert_imported_once(&self) {
        assert_eq!(std::fs::read_to_string(&self.imports).unwrap(), "import\n");
    }
}

// Keep object member order and every string byte from the stand-in's recording;
// decoding into Value first would hide changes in member order.
#[cfg(unix)]
pub(crate) fn request_bodies(port: u16) -> Vec<String> {
    #[derive(serde::Deserialize)]
    struct Captures {
        captures: Vec<Capture>,
    }
    #[derive(serde::Deserialize)]
    struct Capture {
        body: Box<serde_json::value::RawValue>,
    }
    let response = std::process::Command::new("curl")
        .args(["--fail", "--silent", &format!("http://127.0.0.1:{port}/")])
        .output()
        .unwrap();
    assert!(response.status.success(), "stand-in recording unavailable");
    serde_json::from_slice::<Captures>(&response.stdout)
        .unwrap()
        .captures
        .into_iter()
        .map(|capture| capture.body.get().to_owned())
        .collect()
}
