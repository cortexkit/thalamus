use std::path::{Path, PathBuf};

/// A process identity chosen by the daemon's command line, never by its environment.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ModuleMode {
    #[default]
    OpenCode,
    PiHeads,
}

impl ModuleMode {
    pub const fn module_id(self) -> &'static str {
        match self {
            Self::OpenCode => crate::MODULE_ID,
            Self::PiHeads => crate::PI_MODULE_ID,
        }
    }

    pub fn paths(self, cortexkit_data: &Path) -> InstancePaths {
        let data = cortexkit_data.join(self.module_id());
        InstancePaths {
            store: data.join("store.db"),
            config: data.join("config.json"),
            pin: data.join("host-supervisor"),
            data,
        }
    }

    pub fn install_logging(self) -> Option<cortexkit_log::Handle> {
        if self == Self::OpenCode {
            return crate::logging::install();
        }
        let home = std::env::var_os("XDG_DATA_HOME")
            .filter(|value| !value.is_empty())
            .map(PathBuf::from)
            .or_else(|| {
                std::env::var_os("HOME")
                    .filter(|value| !value.is_empty())
                    .map(|home| PathBuf::from(home).join(".local/share"))
            });
        let result = home.ok_or(()).and_then(|home| {
            cortexkit_log::init(cortexkit_log::Config::in_dir(
                self.module_id(),
                self.paths(&home.join("cortexkit")).data.join("logs"),
            ))
            .map_err(|_| ())
        });
        match result {
            Ok(handle) => Some(handle),
            Err(()) => {
                eprintln!("thalamus-pi could not install the fleet logger");
                None
            }
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InstancePaths {
    pub data: PathBuf,
    pub store: PathBuf,
    pub config: PathBuf,
    /// The supervisor pins the build inside this instance-owned directory.
    pub pin: PathBuf,
}
