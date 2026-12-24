//! An in-memory vault: the secrets of a host the module launches and discards
//! ([`super::Secrets::in_memory`]), and the vault every test module instance shares.

use super::*;
use cortexkit_claustrum_client::{CredentialResolverError, ModuleSecretState};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Mutex,
};

type Values = BTreeMap<String, (u64, Secret<Vec<u8>>)>;

#[derive(Default)]
pub(crate) struct Memory {
    values: Mutex<Values>,
    pub(crate) away: AtomicBool,
    pub(crate) lose_next_put_reply: AtomicBool,
    /// A stored secret the vault refuses to give, for good.
    #[cfg(test)]
    pub(crate) damaged: Mutex<Option<String>>,
}

fn absent_error() -> ModuleSecretError {
    ModuleSecretError::Other(CredentialResolverError::new(
        CredentialErrorClass::CredentialAbsent,
        "module secret absent",
    ))
}

impl Memory {
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn from_launches(launches: &[&thalamus_holder::HolderLaunch]) -> Self {
        Self {
            values: Mutex::new(
                snapshot_for(launches)
                    .into_iter()
                    .map(|(name, value)| (name, (value.version, value.value)))
                    .collect(),
            ),
            ..Self::default()
        }
    }
    fn available(&self) -> Result<(), ModuleSecretError> {
        if self.away.load(Ordering::SeqCst) {
            Err(CredentialResolverError::transport("stand-in vault unavailable").into())
        } else {
            Ok(())
        }
    }
}

#[async_trait::async_trait]
impl Vault for Memory {
    async fn list(&self) -> Result<Vec<ModuleSecretSummary>, ModuleSecretError> {
        self.available()?;
        Ok(self
            .values
            .lock()
            .unwrap()
            .iter()
            .map(|(name, (version, _))| ModuleSecretSummary {
                name: name.clone(),
                version: *version,
                protected: false,
                state: ModuleSecretState::Active,
                updated_at_ms: 0,
            })
            .collect())
    }

    async fn get(&self, name: &str) -> Result<ModuleSecret, ModuleSecretError> {
        self.available()?;
        #[cfg(test)]
        if self.damaged.lock().unwrap().as_deref() == Some(name) {
            return Err(ModuleSecretError::Other(CredentialResolverError::new(
                CredentialErrorClass::Permanent,
                "corrupt",
            )));
        }
        let values = self.values.lock().unwrap();
        let (version, value) = values.get(name).ok_or_else(absent_error)?;
        Ok(ModuleSecret {
            name: name.to_owned(),
            version: *version,
            value: Secret::new(value.expose().clone()),
            protected: false,
        })
    }

    async fn put(
        &self,
        name: &str,
        value: Secret<Vec<u8>>,
        version: Option<u64>,
    ) -> Result<ModuleSecretWritten, ModuleSecretError> {
        self.available()?;
        let mut values = self.values.lock().unwrap();
        let previous = values.get(name).map(|(version, _)| *version);
        if version.is_some() && version != previous {
            return Err(ModuleSecretError::VersionConflict);
        }
        let next = previous.unwrap_or(0) + 1;
        values.insert(name.to_owned(), (next, value));
        if self.lose_next_put_reply.swap(false, Ordering::SeqCst) {
            return Err(CredentialResolverError::transport("stand-in write reply lost").into());
        }
        Ok(ModuleSecretWritten {
            name: name.to_owned(),
            version: next,
            created: previous.is_none(),
        })
    }

    async fn delete(&self, name: &str, version: Option<u64>) -> Result<(), ModuleSecretError> {
        self.available()?;
        let mut values = self.values.lock().unwrap();
        let (previous, _) = values.get(name).ok_or_else(absent_error)?;
        if version.is_some_and(|version| version != *previous) {
            return Err(ModuleSecretError::VersionConflict);
        }
        values.remove(name);
        Ok(())
    }
}
