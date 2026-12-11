use std::collections::HashMap;
use std::fmt;
use std::pin::Pin;
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use laravel::{Error, ErrorContext as _, Result};
use rumqttc::{AsyncClient, ConnectionError, EventLoop, PublishOptions};

use crate::{ConnectionConfig, Message, MqttConfig, QoS};

/// How long to wait for the broker to take a message.
const PUBLISH_TIMEOUT: Duration = Duration::from_secs(10);

/// How long to wait before connecting again.
pub(crate) const RECONNECT_DELAY: Duration = Duration::from_secs(5);

/// Publishes messages.
///
/// Inject it, or resolve it with [`laravel::resolve`]. It connects to the broker when it first publishes.
pub struct Mqtt(Driver);

/// The connected clients, keyed by connection name.
type Clients = HashMap<String, AsyncClient>;

enum Driver {
    Broker {
        config: MqttConfig,
        clients: Mutex<Clients>,
    },
    Fake(Mutex<Vec<Message>>),
}

impl Mqtt {
    pub(crate) fn new(config: MqttConfig) -> Self {
        Self(Driver::Broker {
            config,
            clients: Mutex::default(),
        })
    }

    /// Create a fake that records messages instead of publishing them, to swap in during a test.
    #[must_use]
    pub fn fake() -> Self {
        Self(Driver::Fake(Mutex::default()))
    }

    /// Publish a message when awaited.
    ///
    /// Fails when the topic is invalid or the connection isn't configured, and when the broker doesn't take the message
    /// within 10 seconds. It may still take the message after that.
    pub fn publish(&self, topic: impl Into<String>, payload: impl Into<Bytes>) -> Publish<'_> {
        Publish {
            mqtt: self,
            message: Message::new(topic, payload),
            qos: QoS::default(),
            connection: None,
        }
    }

    /// The messages that a [`fake`](Self::fake) recorded.
    ///
    /// # Panics
    ///
    /// Panics unless this is a fake.
    #[must_use]
    pub fn published(&self) -> Vec<Message> {
        let Driver::Fake(published) = &self.0 else {
            panic!("MQTT isn't faked; swap in `Mqtt::fake()`");
        };

        published.lock().unwrap_or_else(PoisonError::into_inner).clone()
    }

    /// Assert that a [`fake`](Self::fake) recorded a message on `topic`.
    ///
    /// # Panics
    ///
    /// Panics when it didn't.
    #[track_caller]
    pub fn assert_published(&self, topic: &str) {
        let published = self.published();

        assert!(
            published.iter().any(|message| message.topic() == topic),
            "nothing was published to `{topic}`; published: {published:?}"
        );
    }

    /// Assert that a [`fake`](Self::fake) recorded no messages.
    ///
    /// # Panics
    ///
    /// Panics when it recorded one.
    #[track_caller]
    pub fn assert_nothing_published(&self) {
        let published = self.published();

        assert!(published.is_empty(), "unexpected messages: {published:?}");
    }
}

impl fmt::Debug for Mqtt {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Mqtt").finish_non_exhaustive()
    }
}

/// A message to publish, which [`Mqtt::publish`] returns.
#[derive(Debug)]
#[must_use = "a message isn't published until awaited"]
pub struct Publish<'a> {
    mqtt: &'a Mqtt,
    message: Message,
    qos: QoS,
    connection: Option<String>,
}

impl Publish<'_> {
    /// Set how hard to try to deliver the message, instead of [`QoS::AtMostOnce`].
    pub fn qos(mut self, qos: QoS) -> Self {
        self.qos = qos;
        self
    }

    /// Have the broker keep the message for new subscribers.
    pub fn retain(mut self) -> Self {
        self.message = self.message.retain(true);
        self
    }

    /// Publish on the connection called `name`, instead of the default.
    pub fn on(mut self, name: impl Into<String>) -> Self {
        self.connection = Some(name.into());
        self
    }

    async fn send(self) -> Result<()> {
        if let Some(problem) = self.message.problem() {
            return Err(Error::msg(problem));
        }

        let (config, clients) = match &self.mqtt.0 {
            Driver::Broker { config, clients } => (config, clients),
            Driver::Fake(published) => {
                published
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .push(self.message);

                return Ok(());
            }
        };

        let (name, connection) = config.connection(self.connection.as_deref())?;
        let client = connect(name, connection, clients)?;
        let options = PublishOptions::new(self.qos.to_wire()).retain(self.message.is_retained());
        let (topic, payload) = self.message.into_parts();

        tokio::time::timeout(PUBLISH_TIMEOUT, async {
            client
                .publish_tracked(topic, payload, options)
                .await?
                .wait_completion_async()
                .await?;

            Ok(())
        })
        .await
        .context("the MQTT broker didn't take the message in time")?
    }
}

impl<'a> IntoFuture for Publish<'a> {
    type Output = Result<()>;
    type IntoFuture = Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>;

    fn into_future(self) -> Self::IntoFuture {
        Box::pin(self.send())
    }
}

/// The client of the connection called `name`, which connects in the background.
fn connect(name: &str, connection: &ConnectionConfig, clients: &Mutex<Clients>) -> Result<AsyncClient> {
    let mut clients = clients.lock().unwrap_or_else(PoisonError::into_inner);

    if let Some(client) = clients.get(name) {
        return Ok(client.clone());
    }

    let (client, mut event_loop) = AsyncClient::builder(connection.publisher()?).build();
    // A slow upload must not cut off the connection before its time is up...
    event_loop
        .network_options
        .set_connection_timeout(PUBLISH_TIMEOUT.as_secs());
    tokio::spawn(run(event_loop));
    clients.insert(name.to_owned(), client.clone());

    Ok(client)
}

/// Keep a publisher connected until its clients are dropped.
async fn run(mut event_loop: EventLoop) {
    loop {
        match event_loop.poll().await {
            Ok(_) => {}
            Err(ConnectionError::RequestsDone) => return,
            Err(error) => {
                tracing::warn!(%error, "the MQTT connection failed");
                tokio::time::sleep(RECONNECT_DELAY).await;
            }
        }
    }
}
