use bytes::Bytes;
use laravel::Result;
use serde::de::DeserializeOwned;

use crate::config::MAX_PACKET_SIZE;

/// The most bytes that a packet adds to its topic and content.
const PACKET_OVERHEAD: usize = 9;

/// How hard the sender and the broker try to deliver a message.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum QoS {
    /// Send it once, and lose it if that fails.
    #[default]
    AtMostOnce,
    /// Send it until it's acknowledged, perhaps more than once.
    AtLeastOnce,
    /// Send it exactly once, at the cost of two round trips.
    ExactlyOnce,
}

impl QoS {
    pub(crate) const fn to_wire(self) -> rumqttc::QoS {
        match self {
            Self::AtMostOnce => rumqttc::QoS::AtMostOnce,
            Self::AtLeastOnce => rumqttc::QoS::AtLeastOnce,
            Self::ExactlyOnce => rumqttc::QoS::ExactlyOnce,
        }
    }
}

/// A message on a topic.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Message {
    topic: String,
    payload: Bytes,
    retained: bool,
}

impl Message {
    /// Create a message, such as to test a handler with.
    pub fn new(topic: impl Into<String>, payload: impl Into<Bytes>) -> Self {
        Self {
            topic: topic.into(),
            payload: payload.into(),
            retained: false,
        }
    }

    pub(crate) fn retain(mut self, retained: bool) -> Self {
        self.retained = retained;
        self
    }

    /// The topic the message was published to.
    #[must_use]
    pub fn topic(&self) -> &str {
        &self.topic
    }

    /// The message's content.
    #[must_use]
    pub fn payload(&self) -> &[u8] {
        &self.payload
    }

    /// Whether the broker had kept the message, rather than just received it.
    ///
    /// On a message from [`Mqtt::published`](crate::Mqtt::published), whether the broker is to keep it.
    #[must_use]
    pub fn is_retained(&self) -> bool {
        self.retained
    }

    /// The message's content as text.
    ///
    /// # Errors
    ///
    /// Fails when the content isn't valid UTF-8.
    pub fn text(&self) -> Result<&str> {
        Ok(std::str::from_utf8(&self.payload)?)
    }

    /// The message's content, parsed as JSON.
    ///
    /// # Errors
    ///
    /// Fails when the content isn't valid JSON for `T`.
    pub fn json<T: DeserializeOwned>(&self) -> Result<T> {
        Ok(serde_json::from_slice(&self.payload)?)
    }

    /// Why the message can't be published, if it can't.
    ///
    /// Trying anyway would cut off the connection, along with the messages of others.
    pub(crate) fn problem(&self) -> Option<&'static str> {
        let topic = &self.topic;

        if topic.is_empty()
            || topic.contains(char::is_control)
            || topic.len() > usize::from(u16::MAX)
            || !rumqttc::valid_topic(topic)
        {
            Some("the MQTT topic is invalid")
        } else if topic.len() + self.payload.len() > MAX_PACKET_SIZE - PACKET_OVERHEAD {
            Some("the MQTT message is too large")
        } else {
            None
        }
    }

    pub(crate) fn into_parts(self) -> (String, Bytes) {
        (self.topic, self.payload)
    }
}
