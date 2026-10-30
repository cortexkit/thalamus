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
        crate::logging::install_for(self.module_id())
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
