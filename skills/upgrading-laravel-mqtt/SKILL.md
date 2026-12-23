---
name: upgrading-laravel-mqtt
description: Upgrades a Laravel for Rust application to the latest (or a specified) laravel-mqtt release, applies its breaking changes, and verifies clippy and the test suite. Use when asked to upgrade, update, or bump laravel-mqtt.
---

# Upgrading Laravel MQTT

1. Note the current version with `cargo pkgid laravel-mqtt`, and find the latest with `cargo info laravel-mqtt --registry crates-io`. The target is the latest, unless the user named another.
2. Check that the target's `laravel-rust` requirement matches the application's. If it doesn't, stop and tell the user that `laravel-rust` has to be upgraded first.
3. Read the notes of every release after the current version, up to the target, at <https://github.com/y0f/laravel-mqtt/releases>, from oldest to newest.
4. To go from one `0.x` to the next, change the requirement in `Cargo.toml`. Then run `cargo update -p laravel-mqtt`, with `--precise <version>` if the target isn't the latest.
5. Apply the breaking changes that the application is affected by.
6. Run `cargo fmt`, `cargo clippy --all-targets` and `cargo test`, and fix what the upgrade broke.
7. Report both versions, the changes applied, and anything to check in production, such as `.env`.
