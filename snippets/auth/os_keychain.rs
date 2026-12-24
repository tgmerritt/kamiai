//! Boilerplate: Desktop OS Keychain `SecretStore` using the `keyring` crate.
//!
//! Demonstrates the validate-before-save pattern: probe a candidate key with a temporary
//! `MemorySecretStore` before writing it to the OS Keychain.

use std::sync::Arc;

use kamiai::{
    EndpointConfig, Engine, Error, MemorySecretStore, Secret, SecretStore, SyncSecretStore,
};

/// OS Keychain credential store scoped to your application's bundle or service identifier.
pub struct KeyringSecretStore {
    app_namespace: String,
}

impl KeyringSecretStore {
    pub fn new(app_namespace: impl Into<String>) -> Self {
        Self {
            app_namespace: app_namespace.into(),
        }
    }

    pub fn set(&self, service: &str, secret: &str) -> Result<(), Error> {
        let entry =
            keyring::Entry::new(&self.app_namespace, service).map_err(|e| Error::SecretStore {
                service: service.into(),
                message: e.to_string(),
            })?;
        entry
            .set_password(secret.trim())
            .map_err(|e| Error::SecretStore {
                service: service.into(),
                message: e.to_string(),
            })
    }

    pub fn delete(&self, service: &str) -> Result<(), Error> {
        let entry =
            keyring::Entry::new(&self.app_namespace, service).map_err(|e| Error::SecretStore {
                service: service.into(),
                message: e.to_string(),
            })?;
        match entry.delete_credential() {
            Ok(()) | Err(keyring::Error::NoEntry) => Ok(()),
            Err(e) => Err(Error::SecretStore {
                service: service.into(),
                message: e.to_string(),
            }),
        }
    }
}

impl SecretStore for KeyringSecretStore {
    fn get(&self, service: &str) -> Option<Secret> {
        let entry = keyring::Entry::new(&self.app_namespace, service).ok()?;
        let value = entry.get_password().ok()?;
        let secret = Secret::new(value);
        (!secret.is_empty()).then_some(secret)
    }
}

/// Validates a user-supplied key against `endpoint` before saving it to the OS Keychain.
/// Any previously stored key remains untouched if validation fails.
pub async fn validate_and_save_key(
    engine: &Engine,
    endpoint: &EndpointConfig,
    keychain: &KeyringSecretStore,
    candidate_key: &str,
) -> Result<(), Error> {
    let trimmed = candidate_key.trim();
    if trimmed.is_empty() {
        return Err(Error::InvalidOutput("API key cannot be empty".into()));
    }
    let Some(service) = endpoint.key_service.as_deref() else {
        return Err(Error::InvalidOutput(
            "endpoint does not accept an API key".into(),
        ));
    };

    let temp = Arc::new(MemorySecretStore::new());
    temp.insert(service, trimmed);
    engine
        .discover_endpoint_with_secrets(endpoint, &SyncSecretStore::new(temp))
        .await?;

    keychain.set(service, trimmed)
}
