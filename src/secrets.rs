use std::{env, fmt};

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use zeroize::Zeroizing;

pub const ENV_PREFIX: &str = "env:";

/// A client's WIF, or the `env:` reference that names one (CS-785).
///
/// Its memory is wiped when it is dropped. That covers each copy: a clone, and
/// the config `main` holds until `Config::forget_client_keys`. It never shows in
/// `Debug`, so a `{:?}` of a config or a request prints `Secret(..)`. Read it
/// with [`Secret::expose`], and only where the value itself is needed. On the
/// wire and in the dynamic config file it is the plain string, as before.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Secret(Zeroizing<String>);

impl Secret {
    pub fn new(value: String) -> Self {
        Secret(Zeroizing::new(value))
    }

    /// The value itself. Keep what you derive from it as short-lived as you can.
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl From<String> for Secret {
    fn from(value: String) -> Self {
        Secret::new(value)
    }
}

impl From<&str> for Secret {
    fn from(value: &str) -> Self {
        Secret::new(value.to_string())
    }
}

impl fmt::Debug for Secret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Secret(..)")
    }
}

impl Serialize for Secret {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.expose())
    }
}

impl<'de> Deserialize<'de> for Secret {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer).map(Secret::new)
    }
}

/// Resolve a config value, substituting `env:VAR_NAME` from the process environment.
pub fn resolve_secret(value: &str) -> Result<String, String> {
    if let Some(var_name) = value.strip_prefix(ENV_PREFIX) {
        if var_name.is_empty() {
            return Err(
                "Secret reference 'env:' is missing an environment variable name".to_string(),
            );
        }
        env::var(var_name).map_err(|_| {
            format!("Environment variable '{var_name}' is not set (required by config secret reference)")
        })
    } else {
        Ok(value.to_string())
    }
}

pub fn secret_reference(var_name: &str) -> String {
    format!("{ENV_PREFIX}{var_name}")
}

pub fn is_secret_reference(value: &str) -> bool {
    value.starts_with(ENV_PREFIX)
}

pub fn validate_env_var_name(name: &str) -> Result<(), String> {
    let Some(first) = name.chars().next() else {
        return Err("Environment variable name cannot be empty".to_string());
    };
    if !(first.is_ascii_alphabetic() || first == '_') {
        return Err(format!(
            "Invalid environment variable name '{name}': must start with a letter or underscore"
        ));
    }
    if !name
        .chars()
        .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
    {
        return Err(format!(
            "Invalid environment variable name '{name}': use only letters, numbers, and underscores"
        ));
    }
    Ok(())
}

pub fn warn_plaintext_secrets(config: &crate::config::Config) {
    for field in plaintext_secret_fields(config) {
        if field == "web_interface.admin_api_key" {
            log::warn!(
                "web_interface.admin_api_key is stored as plaintext in config; use env:VAR_NAME or FS__WEB_INTERFACE__ADMIN_API_KEY instead"
            );
        } else if field == "mapi_lite.auth_token" {
            log::warn!(
                "mapi_lite.auth_token is stored as plaintext in config; use env:VAR_NAME or FS__MAPI_LITE__AUTH_TOKEN instead"
            );
        } else if let Some(client_id) = field.strip_prefix("client.").and_then(|rest| {
            rest.strip_suffix(".wif_key")
                .or_else(|| rest.strip_suffix(".api_key"))
        }) {
            let kind = if field.ends_with(".wif_key") {
                "wif_key"
            } else {
                "api_key"
            };
            log::warn!(
                "Client '{client_id}' {kind} is stored as plaintext in config; use env:VAR_NAME instead"
            );
        }
    }
}

pub fn warn_plaintext_client_secrets(client_id: &str, wif_key: &str, api_key: Option<&str>) {
    if !is_secret_reference(wif_key) {
        log::warn!(
            "Client '{client_id}' wif_key is stored as plaintext in config; use env:VAR_NAME instead"
        );
    }
    if api_key.is_some_and(|key| !key.is_empty() && !is_secret_reference(key)) {
        log::warn!(
            "Client '{client_id}' api_key is stored as plaintext in config; use env:VAR_NAME instead"
        );
    }
}

/// Return config fields stored as plaintext secrets rather than `env:VAR` references.
pub fn plaintext_secret_fields(config: &crate::config::Config) -> Vec<String> {
    let mut fields = Vec::new();
    if config
        .web_interface
        .admin_api_key
        .as_deref()
        .is_some_and(|key| !is_secret_reference(key))
    {
        fields.push("web_interface.admin_api_key".to_string());
    }
    if config
        .blockchain_interface
        .rpc_password
        .as_deref()
        .is_some_and(|password| !password.is_empty() && !is_secret_reference(password))
    {
        fields.push("blockchain_interface.rpc_password".to_string());
    }
    if config
        .mapi_lite
        .as_ref()
        .and_then(|mapi_lite| mapi_lite.auth_token.as_deref())
        .is_some_and(|token| !token.is_empty() && !is_secret_reference(token))
    {
        fields.push("mapi_lite.auth_token".to_string());
    }
    if let Some(clients) = &config.client {
        for client in clients {
            if !is_secret_reference(client.wif_key.expose()) {
                fields.push(format!("client.{}.wif_key", client.client_id));
            }
            if client
                .api_key
                .as_deref()
                .is_some_and(|key| !key.is_empty() && !is_secret_reference(key))
            {
                fields.push(format!("client.{}.api_key", client.client_id));
            }
        }
    }
    fields
}

#[cfg(test)]
mod tests {
    use super::*;

    /// CS-785: a WIF never shows in `Debug`, through a client's config or on
    /// its own, so a `{:?}` in a log line cannot leak one.
    #[test]
    fn cs_785_a_secret_never_shows_in_debug() {
        let wif = "cTestOnlyNotARealKeyButLongEnoughToSpot";
        let client = crate::config::ClientConfig {
            client_id: "c1".to_string(),
            wif_key: wif.into(),
            api_key: None,
        };
        let shown = format!("{client:?} {client:#?} {:?}", Secret::from(wif));
        assert!(!shown.contains(wif), "{shown}");
        assert!(shown.contains("Secret(..)"), "{shown}");
    }

    /// CS-785: on the wire and in the dynamic config file a secret is still the
    /// plain string, so existing files and `POST /client` bodies read as before.
    #[test]
    fn cs_785_a_secret_is_the_plain_string_on_the_wire_and_on_disk() {
        let secret: Secret = serde_json::from_str("\"env:FS_X_WIF\"").unwrap();
        assert_eq!(secret.expose(), "env:FS_X_WIF");
        assert_eq!(serde_json::to_string(&secret).unwrap(), "\"env:FS_X_WIF\"");
        let file = toml::to_string(&crate::dynamic_config::FileContents {
            clients: vec![crate::config::ClientConfig {
                client_id: "c1".to_string(),
                wif_key: secret,
                api_key: None,
            }],
        })
        .unwrap();
        assert!(file.contains("wif_key = \"env:FS_X_WIF\""), "{file}");
        let back: crate::dynamic_config::FileContents = toml::from_str(&file).unwrap();
        assert_eq!(back.clients[0].wif_key.expose(), "env:FS_X_WIF");
    }

    #[test]
    fn resolve_secret_returns_literal_value() {
        assert_eq!(resolve_secret("literal-key").unwrap(), "literal-key");
    }

    #[test]
    fn resolve_secret_reads_environment_variable() {
        unsafe { env::set_var("FS_TEST_SECRET", "from-env") };
        assert_eq!(resolve_secret("env:FS_TEST_SECRET").unwrap(), "from-env");
    }

    #[test]
    fn resolve_secret_errors_when_env_var_missing() {
        assert!(resolve_secret("env:FS_DEFINITELY_MISSING_SECRET").is_err());
    }

    #[test]
    fn validate_env_var_name_rejects_invalid_names() {
        assert!(validate_env_var_name("VALID_NAME_1").is_ok());
        assert!(validate_env_var_name("1INVALID").is_err());
        assert!(validate_env_var_name("bad-name").is_err());
    }

    #[test]
    fn sr_sec_009_plaintext_secret_fields_detects_literal_secrets() {
        let config = crate::config::Config {
            web_interface: crate::config::WebInterfaceConfig {
                admin_api_key: Some("literal-admin".to_string()),
                ..Default::default()
            },
            client: Some(vec![crate::config::ClientConfig {
                client_id: "id1".to_string(),
                wif_key: "literal-wif".into(),
                api_key: Some("literal-api-key".to_string()),
            }]),
            ..Default::default()
        };
        let fields = plaintext_secret_fields(&config);
        assert!(fields.contains(&"web_interface.admin_api_key".to_string()));
        assert!(fields.contains(&"client.id1.wif_key".to_string()));
        assert!(fields.contains(&"client.id1.api_key".to_string()));
    }
}
