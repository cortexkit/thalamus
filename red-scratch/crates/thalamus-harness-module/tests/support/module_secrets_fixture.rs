//! Claustrum's module-secret wire, for private-daemon tests only.
//!
//! Ownership follows the Claustrum producer's published statement for module-secret-vectors-v1:
//! the daemon-attested `RouteBind::principal` supplies the module's space only
//! when its caller attestation names `CallerClaim::Own`.
//! Request fields and the caller-supplied bind identity never supply an owner.

use base64::{engine::general_purpose::STANDARD, Engine};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::io::{self, Write};
use std::path::Path;
use subc_protocol::{
    peer::{CallerClaim, RouteBindPeer},
    session::ModuleControlRequest,
    Principal, RouteTarget,
};

#[derive(Default)]
pub struct Vault {
    routes: BTreeMap<(u16, u32), Option<String>>,
    values: BTreeMap<(String, String), Entry>,
    read_versions: BTreeMap<(String, String), u64>,
}

struct Entry {
    value: Vec<u8>,
    version: u64,
    protected: bool,
    corrupt: bool,
}

// Persist only the secret items. After restart, the daemon must bind fresh
// routes with the caller's identity, and reads by the old process do not count
// as evidence that a replacement read a secret.
type SavedItem = ((String, String), (Vec<u8>, u64, bool, bool));

pub fn refusal(code: &str) -> Value {
    let class = if matches!(code, "store_error" | "vault_locked") {
        "transient"
    } else {
        "permanent"
    };
    json!({"result":{"error":{"class":class,"code":code}}})
}

impl Vault {
    pub fn load(path: &Path) -> io::Result<Self> {
        let bytes = match std::fs::read(path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Self::default()),
            Err(error) => return Err(error),
        };
        let items: Vec<SavedItem> = serde_json::from_slice(&bytes)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid test vault state"))?;
        let values = items
            .into_iter()
            .map(|(key, (value, version, protected, corrupt))| {
                (
                    key,
                    Entry {
                        value,
                        version,
                        protected,
                        corrupt,
                    },
                )
            })
            .collect();
        Ok(Self {
            values,
            ..Self::default()
        })
    }

    fn save(&self, path: &Path) -> io::Result<()> {
        let items: Vec<_> = self
            .values
            .iter()
            .map(|(key, entry)| {
                (
                    key,
                    (&entry.value, entry.version, entry.protected, entry.corrupt),
                )
            })
            .collect();
        // Write a private temporary file so a crash before rename leaves the
        // last acknowledged set of secrets readable.
        let pending = path.with_extension(format!("{}.pending", std::process::id()));
        #[cfg(unix)]
        let mut options = {
            use std::os::unix::fs::OpenOptionsExt;
            let mut options = std::fs::OpenOptions::new();
            options.mode(0o600);
            options
        };
        #[cfg(windows)]
        let mut options = broca_owner_only::OpenOptions::new();
        let mut file = options
            .write(true)
            .create(true)
            .truncate(true)
            .open(&pending)?;
        file.write_all(&serde_json::to_vec(&items)?)?;
        drop(file);
        std::fs::rename(pending, path)
    }

    pub fn answer_with_state(
        &mut self,
        channel: u16,
        epoch: u32,
        body: &Value,
        state: Option<&Path>,
    ) -> io::Result<Value> {
        let response = self.answer(channel, epoch, body);
        if let Some(path) = state.filter(|_| {
            matches!(
                body["method"].as_str(),
                Some("module_secret.put" | "module_secret.delete")
            ) && response["result"]["error"].is_null()
        }) {
            self.save(path)?;
        }
        Ok(response)
    }

    pub fn control(&mut self, channel: u16, epoch: u32, body: &Value) -> Option<Value> {
        if channel != 0 || epoch != 0 {
            return None;
        }
        match serde_json::from_value::<ModuleControlRequest>(body.clone()).ok()? {
            ModuleControlRequest::RouteBind {
                route_channel,
                epoch,
                principal,
                target,
                ..
            } => {
                let peer = serde_json::from_value::<RouteBindPeer>(body.clone()).ok()?;
                self.bind(route_channel, epoch, &target, principal.as_ref(), &peer);
                Some(json!({"op":"route.bind"}))
            }
            ModuleControlRequest::HealthCheck {} => {
                Some(json!({"status":"ok","reason":null,"metrics":{}}))
            }
        }
    }

    pub fn bind(
        &mut self,
        channel: u16,
        epoch: u32,
        target: &RouteTarget,
        principal: Option<&Principal>,
        peer: &RouteBindPeer,
    ) {
        let own = peer
            .caller
            .as_ref()
            .is_some_and(|caller| caller.claim == CallerClaim::Own);
        let owner = match (target, principal) {
            (
                RouteTarget::ManagementSurface { module_id },
                Some(Principal::Reserved { module_id: owner }),
            ) if module_id == "claustrum" && own => Some(owner.clone()),
            _ => None,
        };
        self.routes.insert((channel, epoch), owner);
    }

    pub fn answer(&mut self, channel: u16, epoch: u32, body: &Value) -> Value {
        let Some(Some(owner)) = self.routes.get(&(channel, epoch)) else {
            return refusal("not_found");
        };
        let owner = owner.clone();
        let params = &body["params"];
        let method = body["method"].as_str().unwrap_or_default();
        if method == "module_secret.list" {
            let items: Vec<_> = self.values.iter().filter(|((module, _), _)| module == &owner)
                .map(|((_, name), entry)| json!({"name":name,"version":entry.version,
                    "protected":entry.protected,"state":if entry.corrupt {"corrupt"} else {"active"},"updated_at_ms":123})).collect();
            return json!({"result":{"items":items}});
        }
        let Some(name) = params["name"].as_str().filter(|name| valid_name(name)) else {
            return refusal("invalid_params");
        };
        let key = (owner.clone(), name.to_owned());
        match method {
            "module_secret.get" => match self.values.get(&key) {
                Some(entry) if entry.corrupt => refusal("corrupt"),
                Some(entry) => {
                    self.read_versions.insert(key, entry.version);
                    json!({"result":{"name":name,"version":entry.version,
                        "value":STANDARD.encode(&entry.value),"protected":entry.protected}})
                }
                None => refusal("not_found"),
            },
            "module_secret.put" => {
                let Some(value) = params["value"]
                    .as_str()
                    .and_then(|value| STANDARD.decode(value).ok())
                else {
                    return refusal("invalid_params");
                };
                if value.len() > 64 * 1024 {
                    return refusal("invalid_params");
                }
                let previous = self.values.get(&key);
                if previous.is_some_and(|entry| entry.protected) {
                    return refusal("module_secret_protected");
                }
                if params["expected_version"]
                    .as_u64()
                    .is_some_and(|version| previous.is_none_or(|entry| entry.version != version))
                {
                    return refusal("module_secret_version_conflict");
                }
                if previous.is_none()
                    && self
                        .values
                        .keys()
                        .filter(|(module, _)| module == &owner)
                        .count()
                        >= 64
                {
                    return refusal("module_secret_limit");
                }
                let version = previous.map_or(1, |entry| entry.version + 1);
                let created = previous.is_none();
                self.values.insert(
                    key,
                    Entry {
                        value,
                        version,
                        protected: params["protected"].as_bool().unwrap_or(false),
                        corrupt: false,
                    },
                );
                json!({"result":{"name":name,"version":version,"created":created}})
            }
            "module_secret.delete" => {
                let Some(previous) = self.values.get(&key) else {
                    return refusal("not_found");
                };
                if previous.protected {
                    return refusal("module_secret_protected");
                }
                if params["expected_version"]
                    .as_u64()
                    .is_some_and(|version| previous.version != version)
                {
                    return refusal("module_secret_version_conflict");
                }
                self.values.remove(&key);
                json!({"result":{"deleted":true}})
            }
            _ => refusal("invalid_params"),
        }
    }

    /// Metadata only: tests can prove an owner's item exists without reading its value.
    pub fn metadata(&self) -> Value {
        let items: Vec<_> = self
            .values
            .iter()
            .map(
                |((owner, name), entry)| json!({"owner":owner,"name":name,"version":entry.version}),
            )
            .collect();
        let reads: Vec<_> = self
            .read_versions
            .iter()
            .map(|((owner, name), version)| json!({"owner":owner,"name":name,"version":version}))
            .collect();
        json!({"items":items,"reads":reads})
    }
}

fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name.as_bytes()[0].is_ascii_alphanumeric()
        && name.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'.' | b'_' | b'-')
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Digest, Sha256};

    fn bind(vault: &mut Vault, channel: u16, owner: Option<&str>) {
        bind_claim(vault, channel, owner, Some(CallerClaim::Own));
    }

    fn bind_claim(
        vault: &mut Vault,
        channel: u16,
        owner: Option<&str>,
        claim: Option<CallerClaim>,
    ) -> Value {
        use subc_protocol::peer::{encode_route_bind, CallerAttestation, CallerOrigin};
        let bind = ModuleControlRequest::RouteBind {
            route_channel: channel,
            epoch: 1,
            target: RouteTarget::ManagementSurface {
                module_id: "claustrum".into(),
            },
            identity: subc_protocol::BindIdentity::new("callosum-self", "credential-resolver"),
            principal: owner.map(|module_id| Principal::Reserved {
                module_id: module_id.into(),
            }),
            consumer_capabilities: None,
            role_versions: None,
            admission_facts: None,
            scope: None,
            call_mode: None,
        };
        let peer = RouteBindPeer::new().with_caller(claim.map(|claim| {
            CallerAttestation::new(
                "fixture",
                1,
                1,
                claim,
                false,
                CallerOrigin::Development,
                "fixture",
            )
            .unwrap()
        }));
        let body = serde_json::from_slice(&encode_route_bind(&bind, &peer).unwrap()).unwrap();
        assert!(vault.control(0, 0, &body).is_some());
        body
    }

    #[test]
    fn vault_items_survive_replacement_but_old_routes_do_not() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("vault.json");
        let mut first = Vault::load(&path).unwrap();
        bind(&mut first, 1, Some("thalamus-harness"));
        let value = STANDARD.encode([61, 42, 23]);
        let put = json!({"method":"module_secret.put","params":{"name":"holder","value":value}});
        assert_eq!(
            first.answer_with_state(1, 1, &put, Some(&path)).unwrap()["result"]["version"],
            1
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
        #[cfg(windows)]
        broca_owner_only::validate(&path).unwrap();
        drop(first);

        let mut second = Vault::load(&path).unwrap();
        let get = json!({"method":"module_secret.get","params":{"name":"holder"}});
        assert_eq!(second.answer(1, 1, &get), refusal("not_found"));
        bind(&mut second, 2, Some("thalamus-harness"));
        assert_eq!(second.answer(2, 1, &get)["result"]["value"], value);
        let delete = json!({"method":"module_secret.delete","params":{"name":"holder","expected_version":1}});
        assert_eq!(
            second
                .answer_with_state(2, 1, &delete, Some(&path))
                .unwrap()["result"]["deleted"],
            true
        );
        let mut third = Vault::load(&path).unwrap();
        bind(&mut third, 3, Some("thalamus-harness"));
        assert_eq!(third.answer(3, 1, &get), refusal("not_found"));
    }

    #[test]
    fn the_stand_in_matches_the_pinned_claustrum_module_secret_vectors() {
        let bytes = include_bytes!(
            "../../test-vectors/claustrum-module-secret-v1/module_secret_wire_contract.json"
        );
        assert_eq!(
            format!("{:x}", Sha256::digest(bytes)),
            "d41f3d2b2fdec3a9904fe2783484de0409422face908567ece7f47b8ebaa23d2"
        );
        let fixture: Value = serde_json::from_slice(bytes).unwrap();
        let mut vault = Vault::default();
        bind(&mut vault, 1, Some("thalamus-harness"));
        let mut call = |method: &str, params: Value| {
            vault.answer(1, 1, &json!({"method":method,"params":params}))
        };
        assert_eq!(
            call("module_secret.list", json!({})),
            fixture["success"]["list_empty"]
        );
        assert_eq!(
            call(
                "module_secret.put",
                json!({"name":"key","value":STANDARD.encode([1,2,3])})
            ),
            fixture["success"]["create"]
        );
        assert_eq!(
            call(
                "module_secret.put",
                json!({"name":"key","value":fixture["success"]["get"]["result"]["value"],"expected_version":1})
            ),
            fixture["success"]["replace"]
        );
        assert!(call("module_secret.get", json!({"name":"key"})) == fixture["success"]["get"]);
        assert_eq!(
            call(
                "module_secret.put",
                json!({"name":"protected","value":fixture["success"]["get_protected"]["result"]["value"],"protected":true})
            ),
            fixture["success"]["create_protected"]
        );
        assert!(
            call("module_secret.get", json!({"name":"protected"}))
                == fixture["success"]["get_protected"]
        );
        assert_eq!(
            call("module_secret.list", json!({})),
            fixture["success"]["list"]
        );
        assert_eq!(
            call(
                "module_secret.put",
                json!({"name":"key","value":STANDARD.encode([1]),"expected_version":1})
            ),
            fixture["refusals"]["module_secret_version_conflict"]
        );
        assert_eq!(
            call("module_secret.delete", json!({"name":"protected"})),
            fixture["refusals"]["module_secret_protected"]
        );
        assert_eq!(
            call("module_secret.get", json!({"name":"absent"})),
            fixture["refusals"]["not_found"]
        );
        assert_eq!(
            call("module_secret.get", json!({"name":"INVALID"})),
            fixture["refusals"]["invalid_params"]
        );
        let key = ("thalamus-harness".into(), "key".into());
        vault.values.get_mut(&key).unwrap().corrupt = true;
        assert_eq!(
            vault.answer(1, 1, &json!({"method":"module_secret.list","params":{}})),
            fixture["success"]["list_corrupt"]
        );
        assert_eq!(
            vault.answer(
                1,
                1,
                &json!({"method":"module_secret.get","params":{"name":"key"}})
            ),
            fixture["refusals"]["corrupt"]
        );
        vault.values.get_mut(&key).unwrap().corrupt = false;
        assert_eq!(vault.answer(1, 1, &json!({"method":"module_secret.delete","params":{"name":"key","expected_version":2}})), fixture["success"]["delete"]);
        for (code, expected) in fixture["refusals"].as_object().unwrap() {
            assert_eq!(&refusal(code), expected);
        }
    }

    #[test]
    fn another_modules_connection_cannot_read_the_first_modules_item_or_choose_its_owner() {
        let mut vault = Vault::default();
        bind(&mut vault, 1, Some("first"));
        bind(&mut vault, 2, Some("second"));
        bind(&mut vault, 3, None);
        let value = STANDARD.encode(thalamus_harness_module_secret_canary());
        let put = json!({"method":"module_secret.put","params":{"name":"key","value":value}});
        assert_eq!(vault.answer(1, 1, &put)["result"]["created"], true);
        let get = json!({"method":"module_secret.get","params":{"name":"key","owner":"first","module_id":"first"}});
        assert!(vault.answer(1, 1, &get)["result"]["value"].is_string());
        assert_eq!(vault.answer(2, 1, &get), refusal("not_found"));
        assert_eq!(vault.answer(3, 1, &get), refusal("not_found"));
        assert_eq!(vault.answer(1, 2, &get), refusal("not_found"));
        for (channel, claim) in [
            (4, CallerClaim::Legacy),
            (5, CallerClaim::Brokered),
            (6, CallerClaim::Relay),
            (7, CallerClaim::Unknown),
        ] {
            bind_claim(&mut vault, channel, Some("first"), Some(claim));
            assert_eq!(vault.answer(channel, 1, &get), refusal("not_found"));
            assert_eq!(vault.answer(channel, 1, &put), refusal("not_found"));
        }
        bind_claim(&mut vault, 8, Some("first"), None);
        assert_eq!(vault.answer(8, 1, &get), refusal("not_found"));
        let forged = bind_claim(&mut vault, 9, Some("first"), Some(CallerClaim::Own));
        assert!(
            vault.control(2, 1, &forged).is_none(),
            "a business request supplied daemon control metadata"
        );
        assert_eq!(vault.metadata()["items"][0]["owner"], "first");
    }

    fn thalamus_harness_module_secret_canary() -> Vec<u8> {
        use rand::RngCore;
        let mut value = vec![0; 32];
        rand::rngs::OsRng.fill_bytes(&mut value);
        value
    }
}
