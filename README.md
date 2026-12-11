<p align="center">
  <img src="https://raw.githubusercontent.com/y0f/laravel-mqtt/main/assets/logo.png" alt="Laravel MQTT" width="620">
</p>

<p align="center">
  <a href="https://crates.io/crates/laravel-mqtt"><img src="https://img.shields.io/crates/v/laravel-mqtt?style=flat&amp;color=f9741a" alt="Version"></a>
  <a href="https://crates.io/crates/laravel-mqtt"><img src="https://img.shields.io/crates/d/laravel-mqtt?style=flat&amp;color=f9741a" alt="Downloads"></a>
  <a href="https://docs.rs/laravel-mqtt"><img src="https://img.shields.io/docsrs/laravel-mqtt?style=flat&amp;color=f9741a" alt="Documentation"></a>
  <a href="https://github.com/y0f/laravel-mqtt/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/y0f/laravel-mqtt/ci.yml?branch=main&amp;label=CI&amp;style=flat" alt="CI"></a>
  <a href="https://crates.io/crates/laravel-mqtt"><img src="https://img.shields.io/crates/msrv/laravel-mqtt?style=flat&amp;color=f9741a" alt="Minimum Rust version"></a>
  <a href="https://github.com/y0f/laravel-mqtt/blob/main/LICENSE"><img src="https://img.shields.io/crates/l/laravel-mqtt?style=flat&amp;color=f9741a" alt="License"></a>
  <a href="https://github.com/y0f/laravel-mqtt/stargazers"><img src="https://img.shields.io/github/stars/y0f/laravel-mqtt?style=flat&amp;color=f9741a" alt="Stars"></a>
</p>

<p align="center">
  <b>Publish and subscribe to MQTT topics from Laravel Rust.</b>
</p>

Connect a [Laravel Rust](https://laravel.com/rust) application to sensors, smart homes and anything else behind
an MQTT 3.1.1 broker, such as Mosquitto or EMQX.

## Installation

```shell
cargo add laravel-mqtt
```

Register the provider in `src/app.rs`, with a handler for each topic to subscribe to:

```rust,no_run
use laravel::Application;
use laravel::foundation::ApplicationBuilder;
use laravel_mqtt::{Message, MqttServiceProvider, QoS};

pub fn configure() -> ApplicationBuilder {
    Application::configure().with_providers(|providers| {
        providers.add(MqttServiceProvider::new().subscribe("sensors/+/celsius", QoS::AtLeastOnce, record));
    })
}

async fn record(message: Message) -> laravel::Result<()> {
    let celsius: f64 = message.json()?;
    tracing::info!(topic = message.topic(), celsius, "measured");

    Ok(())
}
```

Point it at the broker in `.env`:

```ini
MQTT_HOST=127.0.0.1
```

## Publishing

Inject `Mqtt`, or resolve it with `laravel::resolve`:

```rust,no_run
use laravel::container::Inject;
use laravel_mqtt::{Mqtt, QoS};

async fn switch_on(mqtt: Inject<Mqtt>) -> laravel::Result<&'static str> {
    mqtt.publish("lights/hall", "on").qos(QoS::AtLeastOnce).retain().await?;

    Ok("On")
}
```

Publishing fails when the broker doesn't take the message within 10 seconds. The message may still arrive after
that, once the connection is back.

## Subscribing

Start the listener:

```shell
laravel mqtt:listen
```

In production, have a process manager keep your application's binary running with `mqtt:listen`. It reconnects by
itself, and on `SIGTERM` it finishes the message at hand before it stops.

Handlers run one at a time, in order, so hand slow work to a queue. A handler that fails is reported, and its
message isn't retried.

Messages sent while the listener is away are lost. To have the broker keep those above `AtMostOnce`, set
`MQTT_CLIENT_ID` and `MQTT_CLEAN_SESSION=false`. The listener may then handle a message twice after it loses the
connection, and the broker also keeps subscriptions that you've since removed.

To share the work between listeners, subscribe to `$share/workers/sensors/#`. Listeners must not share a
`MQTT_CLIENT_ID`. On one connection, different filters must not overlap.

## Configuration

| Variable | Default | |
| --- | --- | --- |
| `MQTT_HOST` | `127.0.0.1` | |
| `MQTT_PORT` | `1883`, or `8883` with TLS | |
| `MQTT_CLIENT_ID` | Random | Publishing adds a random suffix |
| `MQTT_CLEAN_SESSION` | `true` | `false` needs a client ID |
| `MQTT_KEEP_ALIVE_INTERVAL` | `60` | In seconds |
| `MQTT_AUTH_USERNAME` | | |
| `MQTT_AUTH_PASSWORD` | | |
| `MQTT_TLS_ENABLED` | `false` | |
| `MQTT_TLS_CA_FILE` | The system's | A PEM file |

Add more brokers in code:

```rust,no_run
use laravel::Application;
use laravel_mqtt::{ConnectionConfig, MqttConfig};

let app = Application::configure().with_config(|config, _| {
    config
        .section_mut::<MqttConfig>()
        .connections
        .insert("factory".to_owned(), ConnectionConfig::new("factory.internal"));
});
```

Then use `mqtt.publish(..).on("factory")`, `subscribe_on("factory", ..)` and `mqtt:listen factory`.

## Testing

Swap in a fake to see what your application publishes:

```rust,ignore
#[laravel::test]
async fn the_light_goes_on(app: Application) {
    let mqtt = app.swap(Mqtt::fake());

    app.post("/lights/hall").await.assert_ok();

    mqtt.assert_published("lights/hall");
}
```

A handler is a function, so call it with `Message::new("sensors/1/celsius", "21.5")`.

## Agent skills

Teach your coding agent to use and upgrade this package:

```shell
npx skills add y0f/laravel-mqtt
```

## Credits

Inspired by [php-mqtt/laravel-client](https://github.com/php-mqtt/laravel-client), and built on
[rumqttc-v4-next](https://github.com/thehouseisonfire/rumqtt). The logo's crab is
[Ferris](https://rustacean.net). Not affiliated with Laravel. MIT licensed.
