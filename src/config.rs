use std::collections::BTreeMap;
use std::fmt;
use std::path::PathBuf;

use laravel::config::Env;
use laravel::{Error, ErrorContext as _, Result};
use rumqttc::{MqttOptions, Transport};

/// The number of messages to publish at once. Mosquitto drops those over 20 without an error.
const MAX_IN_FLIGHT: u16 = 20;

/// The largest packet that MQTT allows, in bytes.
pub(crate) const MAX_PACKET_SIZE: usize = 268_435_460;

/// The named broker connections.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct MqttConfig {
    /// The name of the connection to use when none is named.
    pub default: String,
    /// The connections, keyed by name.
    pub connections: BTreeMap<String, ConnectionConfig>,
}

impl MqttConfig {
    /// Reads the `default` connection from the `MQTT_*` environment variables.
    #[must_use]
    pub fn from_env(env: &Env) -> Self {
        let default = "default".to_owned();

        Self {
            connections: BTreeMap::from([(default.clone(), ConnectionConfig::from_env(env))]),
            default,
        }
    }

    /// The connection called `name`, or the default connection, with its name.
    pub(crate) fn connection<'a>(&'a self, name: Option<&'a str>) -> Result<(&'a str, &'a ConnectionConfig)> {
        let name = name.unwrap_or(&self.default);

        self.connections
            .get(name)
            .map(|connection| (name, connection))
            .ok_or_else(|| Error::msg(format!("the MQTT connection `{name}` isn't configured")))
    }
}

/// How to reach one broker.
#[derive(Clone)]
#[non_exhaustive]
pub struct ConnectionConfig {
    /// The broker's host name or IP address.
    pub host: String,
    /// The broker's port.
    pub port: u16,
    /// The client ID to listen with, or `None` for a random one.
    ///
    /// Publishing adds a random suffix, so that it doesn't disconnect the listener.
    pub client_id: Option<String>,
    /// Whether the broker forgets the listener's subscriptions and undelivered messages when it disconnects.
    ///
    /// Keeping them takes a [`client_id`](Self::client_id).
    pub clean_session: bool,
    /// The number of seconds of silence after which to ping the broker, or `0` to never ping.
    pub keep_alive: u16,
    /// The username to sign in with.
    pub username: Option<String>,
    /// The password to sign in with.
    pub password: Option<String>,
    /// Whether to connect over TLS.
    pub tls: bool,
    /// A PEM file of certificate authorities to trust instead of the system's.
    pub tls_ca_file: Option<PathBuf>,
}

impl ConnectionConfig {
    /// A plain, anonymous connection to port 1883 of `host`.
    #[must_use]
    pub fn new(host: impl Into<String>) -> Self {
        Self {
            host: host.into(),
            port: 1883,
            client_id: None,
            clean_session: true,
            keep_alive: 60,
            username: None,
            password: None,
            tls: false,
            tls_ca_file: None,
        }
    }

    fn from_env(env: &Env) -> Self {
        let tls = env.get("MQTT_TLS_ENABLED").unwrap_or(false);

        Self {
            port: env.get("MQTT_PORT").unwrap_or(if tls { 8883 } else { 1883 }),
            client_id: env.get("MQTT_CLIENT_ID"),
            clean_session: env.get("MQTT_CLEAN_SESSION").unwrap_or(true),
            keep_alive: env.get("MQTT_KEEP_ALIVE_INTERVAL").unwrap_or(60),
            username: env.get("MQTT_AUTH_USERNAME"),
            password: env.get("MQTT_AUTH_PASSWORD"),
            tls,
            tls_ca_file: env.get("MQTT_TLS_CA_FILE"),
            ..Self::new(env.get::<String>("MQTT_HOST").unwrap_or_else(|| "127.0.0.1".to_owned()))
        }
    }

    /// The options to publish with, under a client ID of their own.
    pub(crate) fn publisher(&self) -> Result<MqttOptions> {
        let client_id = match &self.client_id {
            Some(client_id) => format!("{client_id}-{}", laravel::str::random(8)),
            None => random_client_id(),
        };

        let mut options = self.options(client_id)?;
        options.set_inflight(MAX_IN_FLIGHT);

        Ok(options)
    }

    /// The options to listen with.
    pub(crate) fn listener(&self) -> Result<MqttOptions> {
        let mut options = self.options(self.client_id.clone().unwrap_or_else(random_client_id))?;
        options
            .set_clean_session(self.clean_session)
            .set_ack_mode(rumqttc::AckMode::Manual);

        Ok(options)
    }

    fn options(&self, client_id: String) -> Result<MqttOptions> {
        let mut options = MqttOptions::new(client_id, (self.host.as_str(), self.port));
        options
            .set_keep_alive(self.keep_alive)
            .set_max_packet_size(MAX_PACKET_SIZE, MAX_PACKET_SIZE);

        if let Some(username) = &self.username {
            options.set_credentials(username, self.password.clone().unwrap_or_default());
        }

        if self.tls {
            options.set_transport(match &self.tls_ca_file {
                Some(path) => {
                    let certificates = std::fs::read(path)
                        .with_context(|| format!("couldn't read the MQTT CA file `{}`", path.display()))?;
                    Transport::tls(certificates, None, None)
                }
                None => Transport::try_tls_with_default_config()?,
            });
        }

        Ok(options)
    }
}

impl fmt::Debug for ConnectionConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ConnectionConfig")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("client_id", &self.client_id)
            .field("clean_session", &self.clean_session)
            .field("keep_alive", &self.keep_alive)
            .field("username", &self.username)
            .field("tls", &self.tls)
            .field("tls_ca_file", &self.tls_ca_file)
            .finish_non_exhaustive()
    }
}

/// A client ID within the 23 letters and digits that every broker accepts.
fn random_client_id() -> String {
    format!("laravel{}", laravel::str::random(16))
}
