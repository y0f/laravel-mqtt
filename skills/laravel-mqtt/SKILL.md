---
name: laravel-mqtt
description: Publishes and subscribes to MQTT topics in Laravel for Rust with the laravel-mqtt crate. Use when adding or changing MQTT publishing, topic handlers, the mqtt:listen command, broker connections, or their tests.
---

# Laravel MQTT

Read the README of the installed version first. It's at the root of the crate, which this locates:

```sh
cargo metadata --format-version 1 | jq -r '.packages[] | select(.name == "laravel-mqtt").manifest_path'
```

## Conventions

- Keep handlers in `src/mqtt/`, declared with `mod`, and subscribe them in `src/app.rs`. Nothing discovers them.
- Add `MqttServiceProvider` once. Another one replaces the subscriptions of the first.
- Inject `Inject<Mqtt>` in request handlers and jobs. Publishing connects by itself.

## Footguns

- Handlers run one at a time. Dispatch a queued job for anything slow, and for anything that needs a retry, because a message whose handler fails isn't delivered again.
- Nothing is received unless `mqtt:listen` runs. A process listens to one connection, so each connection needs its own.
- Different filters on one connection must not overlap, such as `sensors/#` and `sensors/+`. The application doesn't boot otherwise. Subscribe several handlers to the same filter instead.
- `Publish` does nothing until awaited.
- The default, `QoS::AtMostOnce`, doesn't confirm that the broker received the message.
- Make handlers idempotent above `QoS::AtMostOnce`, where a lost connection can repeat a message.

## Testing

- Swap in `Mqtt::fake()` with `app.swap`, and assert with `assert_published`, `assert_nothing_published` and `published`.
- Call a handler directly with `Message::new(topic, payload)`. Tests need no broker.
