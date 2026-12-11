use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use laravel::config::Section;
use laravel::console::{Console, Shutdown, command};
use laravel::container::Inject;
use laravel::{Application, Error, Result};
use rumqttc::{
    AsyncClient, ConnectionError, Event, EventLoop, Incoming, Outgoing, Publish, SubscribeFilter, SubscribeReasonCode,
};
use tokio::sync::mpsc;

use crate::filter::matches;
use crate::mqtt::RECONNECT_DELAY;
use crate::provider::{Subscription, Subscriptions};
use crate::{Message, MqttConfig, QoS};

/// The number of messages to hold while a handler runs.
const INBOX_CAPACITY: usize = 1024;

/// How long to wait for the broker's last answers when stopping.
const DISCONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Pass incoming MQTT messages to their handlers until stopped.
#[command("mqtt:listen", long_running)]
pub(crate) async fn listen(
    /// The connection to listen on, instead of the default.
    connection: Option<String>,
    app: &Application,
    config: Section<MqttConfig>,
    subscriptions: Inject<Subscriptions>,
    console: &mut Console,
) -> Result<()> {
    let (name, connection) = config.connection(connection.as_deref())?;
    let subscriptions: Vec<_> = subscriptions
        .0
        .iter()
        .filter(|subscription| subscription.connection.as_deref().unwrap_or(&config.default) == name)
        .collect();

    if subscriptions.is_empty() {
        return Err(Error::msg(format!("the MQTT connection `{name}` has no subscriptions")));
    }

    // Both halves below send requests, and the half that drains them must never wait for room...
    let (client, event_loop) = AsyncClient::builder(connection.listener()?).unbounded().build();
    let (inbox, messages) = mpsc::channel(INBOX_CAPACITY);
    let listener = Listener {
        app,
        subscriptions,
        client,
        connection: AtomicU64::new(0),
        shutdown: console.trap_shutdown()?,
    };
    console.info(format!("Listening to {}:{}.", connection.host, connection.port));

    let (received, ()) = tokio::join!(listener.receive(event_loop, inbox), listener.handle(messages));

    received
}

/// A received message, and the number of the connection it came in on.
type Received = (u64, Publish);

struct Listener<'a> {
    app: &'a Application,
    subscriptions: Vec<&'a Subscription>,
    client: AsyncClient,
    /// The number of connections lost so far, which tells each connection's messages apart.
    connection: AtomicU64,
    shutdown: Shutdown,
}

impl Listener<'_> {
    /// Stay connected and subscribed, and put messages in the inbox.
    async fn receive(&self, mut event_loop: EventLoop, inbox: mpsc::Sender<Received>) -> Result<()> {
        let mut filters = BTreeMap::new();
        for subscription in &self.subscriptions {
            let qos: &mut QoS = filters.entry(subscription.filter.as_str()).or_default();
            *qos = subscription.qos.max(*qos);
        }

        let mut unacknowledged = HashSet::new();

        loop {
            match event_loop.poll().await {
                Ok(Event::Incoming(Incoming::ConnAck(_))) => {
                    let filters = filters
                        .iter()
                        .map(|(filter, qos)| SubscribeFilter::new((*filter).to_owned(), qos.to_wire()));
                    self.client.subscribe_many(filters).await?;
                }
                Ok(Event::Incoming(Incoming::SubAck(ack))) => {
                    for (filter, code) in filters.keys().zip(&ack.return_codes) {
                        if *code == SubscribeReasonCode::Failure {
                            return Err(Error::msg(format!(
                                "the MQTT broker denied the subscription to `{filter}`"
                            )));
                        }
                    }
                }
                Ok(Event::Incoming(Incoming::Publish(publish))) => {
                    // A broker may repeat a message that it's still waiting for an acknowledgement of...
                    if publish.qos == rumqttc::QoS::AtMostOnce || unacknowledged.insert(publish.pkid) {
                        let connection = self.connection.load(Ordering::Relaxed);
                        Self::keep((connection, publish), &inbox).await;
                    }
                }
                Ok(Event::Outgoing(Outgoing::PubAck(id) | Outgoing::PubRec(id))) => {
                    unacknowledged.remove(&id);
                }
                Ok(_) => {}
                Err(ConnectionError::RequestsDone) => return Ok(()),
                Err(error) => {
                    // What's left to read of this connection must not count as the next one's...
                    let lost = self.connection.fetch_add(1, Ordering::Relaxed);
                    for event in event_loop.state.events.drain(..) {
                        if let Event::Incoming(Incoming::Publish(publish)) = event {
                            Self::keep((lost, publish), &inbox).await;
                        }
                    }
                    unacknowledged.clear();

                    if !self.shutdown.is_requested() {
                        tracing::warn!(%error, "the MQTT connection failed");
                    }

                    tokio::select! {
                        () = self.shutdown.wait() => return Ok(()),
                        () = tokio::time::sleep(RECONNECT_DELAY) => {}
                    }
                }
            }
        }
    }

    /// Put a message in the inbox.
    async fn keep(received: Received, inbox: &mpsc::Sender<Received>) {
        // Waiting for room stops the pings that keep the connection alive, so wait only for messages that have
        // to arrive...
        if received.1.qos == rumqttc::QoS::AtMostOnce {
            if let Err(mpsc::error::TrySendError::Full(_)) = inbox.try_send(received) {
                tracing::warn!("dropped an MQTT message, because the handlers can't keep up");
            }
        } else {
            let _ = inbox.send(received).await;
        }
    }

    /// Handle the messages in the inbox one at a time, then disconnect.
    async fn handle(&self, mut messages: mpsc::Receiver<Received>) {
        loop {
            let received = tokio::select! {
                biased;
                () = self.shutdown.wait() => break,
                received = messages.recv() => received,
            };
            let Some((connection, publish)) = received else {
                break;
            };
            self.dispatch(&publish).await;

            // Acknowledging another connection's message breaks this connection...
            if self.connection.load(Ordering::Relaxed) == connection {
                let _ = self.client.ack(&publish).await;
            }
        }

        let _ = self.client.disconnect_with_timeout(DISCONNECT_TIMEOUT).await;
    }

    /// Run the handlers of a message, and report their errors.
    async fn dispatch(&self, publish: &Publish) {
        let Ok(topic) = std::str::from_utf8(&publish.topic) else {
            return;
        };
        let message = Message::new(topic, publish.payload.clone()).retain(publish.retain);

        for subscription in &self.subscriptions {
            if !matches(&subscription.filter, topic) {
                continue;
            }

            let app = self.app.clone();
            let handler = subscription.handler.clone();
            let message = message.clone();

            // A task of its own contains a panic...
            let task = tokio::spawn(async move {
                app.scope(async || {
                    if let Err(error) = handler(message).await {
                        laravel::report(error);
                    }
                })
                .await;
            });

            if let Err(error) = task.await {
                laravel::report(error);
            }
        }
    }
}
