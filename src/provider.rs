use std::fmt;
use std::pin::Pin;
use std::sync::Arc;

use laravel::config::{Config, Env};
use laravel::container::{Container, Registrar};
use laravel::foundation::ServiceProvider;
use laravel::{Error, Result};

use crate::filter::{is_valid, overlap};
use crate::{Message, Mqtt, MqttConfig, QoS};

type Handling = Pin<Box<dyn Future<Output = Result<()>> + Send>>;

/// A topic filter, and what to do with the messages it matches.
#[derive(Clone)]
pub(crate) struct Subscription {
    /// The connection's name, or `None` for the default.
    pub(crate) connection: Option<String>,
    pub(crate) filter: String,
    pub(crate) qos: QoS,
    pub(crate) handler: Arc<dyn Fn(Message) -> Handling + Send + Sync>,
}

/// The application's subscriptions, for `mqtt:listen`.
pub(crate) struct Subscriptions(pub(crate) Vec<Subscription>);

/// Registers [`Mqtt`], its configuration, and the `mqtt:listen` command.
///
/// Add it once, because another one replaces its subscriptions.
#[derive(Clone, Default)]
pub struct MqttServiceProvider {
    subscriptions: Vec<Subscription>,
}

impl MqttServiceProvider {
    /// Create a provider without subscriptions.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Pass messages that match `filter` on the default connection to `handler`.
    ///
    /// The filter may contain the wildcards `+`, for one level, and `#`, for every level that follows.
    /// Filters that overlap keep the application from booting, because the broker may send a message once for each.
    /// Subscribe to the same filter more than once to add handlers.
    #[must_use]
    pub fn subscribe<F, Fut>(self, filter: impl Into<String>, qos: QoS, handler: F) -> Self
    where
        F: Fn(Message) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        self.add(None, filter.into(), qos, handler)
    }

    /// Pass messages that match `filter` on the connection called `name` to `handler`.
    #[must_use]
    pub fn subscribe_on<F, Fut>(self, name: impl Into<String>, filter: impl Into<String>, qos: QoS, handler: F) -> Self
    where
        F: Fn(Message) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        self.add(Some(name.into()), filter.into(), qos, handler)
    }

    fn add<F, Fut>(mut self, connection: Option<String>, filter: String, qos: QoS, handler: F) -> Self
    where
        F: Fn(Message) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        self.subscriptions.push(Subscription {
            connection,
            filter,
            qos,
            handler: Arc::new(move |message| Box::pin(handler(message))),
        });
        self
    }
}

impl fmt::Debug for MqttServiceProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("MqttServiceProvider")
            .field(&self.subscriptions.iter().map(|it| &it.filter).collect::<Vec<_>>())
            .finish()
    }
}

impl ServiceProvider for MqttServiceProvider {
    fn config(&self, config: &mut Config, env: &Env) {
        config.set(MqttConfig::from_env(env));
    }

    fn register(&self, app: &mut Registrar) {
        app.instance(Subscriptions(self.subscriptions.clone()));
        app.singleton(async |app| Ok(Mqtt::new(app.config().section::<MqttConfig>().clone())));
        app.discover(env!("CARGO_CRATE_NAME"));
    }

    #[expect(clippy::unused_async_trait_impl, reason = "the trait's method is async")]
    async fn boot(&self, app: &Container) -> Result<()> {
        let config = app.config().section::<MqttConfig>();
        config.connection(None)?;

        for (name, connection) in &config.connections {
            if !connection.clean_session && connection.client_id.is_none() {
                return Err(Error::msg(format!(
                    "the MQTT connection `{name}` needs a client ID to keep its session"
                )));
            }
        }

        let mut filters = Vec::new();
        for Subscription { connection, filter, .. } in &self.subscriptions {
            let (name, _) = config.connection(connection.as_deref())?;

            if !is_valid(filter) {
                return Err(Error::msg(format!("`{filter}` isn't an MQTT topic filter")));
            }

            for &(other_name, other) in &filters {
                if name == other_name && filter != other && overlap(filter, other) {
                    return Err(Error::msg(format!(
                        "the MQTT topic filters `{other}` and `{filter}` overlap"
                    )));
                }
            }
            filters.push((name, filter));
        }

        Ok(())
    }
}
