use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use laravel::console::Signal;
use laravel::foundation::ApplicationBuilder;
use laravel::testing::prelude::*;
use laravel_mqtt::{ConnectionConfig, Message, Mqtt, MqttConfig, MqttServiceProvider, QoS};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

async fn ignore(_: Message) -> laravel::Result<()> {
    Ok(())
}

fn configure(provider: MqttServiceProvider) -> ApplicationBuilder {
    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_providers(move |providers| {
            providers.add(provider);
        })
}

fn create() -> Application {
    configure(MqttServiceProvider::new()).create()
}

async fn boot_error(builder: ApplicationBuilder) -> String {
    builder
        .create()
        .boot()
        .await
        .expect_err("booting should fail")
        .to_string()
}

#[laravel::test(app = create)]
async fn a_fake_records_messages(app: Application) {
    let mqtt = app.swap(Mqtt::fake());
    mqtt.assert_nothing_published();

    app.resolve::<Mqtt>()
        .await
        .publish("lights/hall", "on")
        .qos(QoS::AtLeastOnce)
        .retain()
        .await
        .unwrap();

    mqtt.assert_published("lights/hall");
    let published = mqtt.published();
    assert_eq!(published.len(), 1);
    assert_eq!(published[0].text().unwrap(), "on");
    assert!(published[0].is_retained());
}

#[laravel::test]
async fn publishing_to_an_invalid_topic_fails() {
    let mqtt = Mqtt::fake();

    for topic in ["", "lights/+", "lights/#", "lights\n", &"a".repeat(65_536)] {
        assert!(mqtt.publish(topic, "on").await.is_err());
    }
    mqtt.assert_nothing_published();
}

#[laravel::test]
#[should_panic(expected = "unexpected messages")]
async fn a_fake_notices_messages() {
    let mqtt = Mqtt::fake();
    mqtt.publish("lights/hall", "on").await.unwrap();

    mqtt.assert_nothing_published();
}

#[laravel::test(app = create)]
async fn publishing_on_an_unknown_connection_fails(app: Application) {
    let mqtt = app.resolve::<Mqtt>().await;
    let error = mqtt.publish("lights/hall", "on").on("factory").await.unwrap_err();

    assert!(error.to_string().contains("`factory` isn't configured"));
}

#[test]
fn a_message_parses_json() {
    let message = Message::new("sensors/1", r#"{"celsius":21}"#);

    assert_eq!(message.json::<serde_json::Value>().unwrap()["celsius"], 21);
    assert!(Message::new("sensors/1", "{").json::<serde_json::Value>().is_err());
    assert!(Message::new("sensors/1", vec![0xff]).text().is_err());
}

#[test]
fn the_environment_configures_the_default_connection() {
    let app = configure(MqttServiceProvider::new())
        .with_envs([
            ("MQTT_HOST", "broker.test"),
            ("MQTT_CLIENT_ID", "app"),
            ("MQTT_CLEAN_SESSION", "false"),
            ("MQTT_KEEP_ALIVE_INTERVAL", "5"),
            ("MQTT_AUTH_USERNAME", "taylor"),
            ("MQTT_AUTH_PASSWORD", "secret"),
            ("MQTT_TLS_ENABLED", "true"),
            ("MQTT_TLS_CA_FILE", "ca.pem"),
        ])
        .create();
    let connection = &app.config().section::<MqttConfig>().connections["default"];

    assert_eq!(connection.host, "broker.test");
    assert_eq!(connection.port, 8883);
    assert_eq!(connection.client_id.as_deref(), Some("app"));
    assert!(!connection.clean_session);
    assert_eq!(connection.keep_alive, 5);
    assert_eq!(connection.username.as_deref(), Some("taylor"));
    assert_eq!(connection.password.as_deref(), Some("secret"));
    assert!(connection.tls);
    assert_eq!(connection.tls_ca_file.as_deref(), Some("ca.pem".as_ref()));
    assert!(!format!("{connection:?}").contains("secret"));
}

#[laravel::test]
async fn invalid_configuration_stops_the_application_from_booting() {
    let provider = MqttServiceProvider::new().subscribe("lights/#/hall", QoS::AtMostOnce, ignore);
    assert!(boot_error(configure(provider)).await.contains("`lights/#/hall` isn't"));

    let provider = MqttServiceProvider::new().subscribe_on("factory", "lights", QoS::AtMostOnce, ignore);
    assert!(
        boot_error(configure(provider))
            .await
            .contains("`factory` isn't configured")
    );

    let provider = MqttServiceProvider::new()
        .subscribe("lights/#", QoS::AtMostOnce, ignore)
        .subscribe("lights/#", QoS::AtLeastOnce, ignore)
        .subscribe("lights/+", QoS::AtMostOnce, ignore);
    assert!(
        boot_error(configure(provider))
            .await
            .contains("`lights/#` and `lights/+` overlap")
    );

    let builder = configure(MqttServiceProvider::new()).with_env("MQTT_CLEAN_SESSION", "false");
    assert!(boot_error(builder).await.contains("needs a client ID"));
}

#[laravel::test(app = create)]
async fn listening_without_subscriptions_fails(app: Application) {
    app.command("mqtt:listen")
        .await
        .assert_failed()
        .assert_error_output_contains("has no subscriptions");
}

#[laravel::test]
async fn listening_stops_while_the_broker_is_unreachable() {
    configure(MqttServiceProvider::new().subscribe("lights", QoS::AtMostOnce, ignore))
        .with_config(|config, _| {
            let mut connection = ConnectionConfig::new("127.0.0.1");
            connection.port = 1;
            config
                .section_mut::<MqttConfig>()
                .connections
                .insert("default".to_owned(), connection);
        })
        .create()
        .command("mqtt:listen")
        .sends_signal(Signal::Interrupt)
        .await
        .assert_successful();
}

/// A port, and the listener on it.
async fn listen() -> (String, TcpListener) {
    let broker = TcpListener::bind("127.0.0.1:0").await.unwrap();

    (broker.local_addr().unwrap().port().to_string(), broker)
}

/// The first bytes that publishing sends.
async fn first_packet(app: &Application, broker: &TcpListener) -> Vec<u8> {
    let mqtt = app.resolve::<Mqtt>().await;
    tokio::spawn(async move { mqtt.publish("lights", "on").await });

    let (mut stream, _) = broker.accept().await.unwrap();
    let mut packet = vec![0; 256];
    let length = stream.read(&mut packet).await.unwrap();
    packet.truncate(length);

    packet
}

/// An application that listens to a broker of the test's own.
async fn create_with_broker(provider: MqttServiceProvider) -> (Application, TcpListener) {
    let (port, broker) = listen().await;
    let app = configure(provider)
        .with_env("MQTT_PORT", port)
        .with_env("MQTT_CLIENT_ID", "test")
        .with_env("MQTT_CLEAN_SESSION", "false")
        .create();

    (app, broker)
}

/// Accept a connection, and return the start of the answer to its subscription.
async fn accept(broker: &TcpListener) -> (TcpStream, [u8; 4]) {
    let (mut stream, _) = broker.accept().await.unwrap();
    let mut packet = [0; 256];

    assert!(stream.read(&mut packet).await.unwrap() > 0);
    stream.write_all(&[0x20, 2, 1, 0]).await.unwrap();
    assert!(stream.read(&mut packet).await.unwrap() > 0);

    (stream, [0x90, 3, packet[2], packet[3]])
}

#[laravel::test]
async fn a_denied_subscription_stops_the_listener() {
    let provider = MqttServiceProvider::new().subscribe("secret", QoS::AtMostOnce, ignore);
    let (app, broker) = create_with_broker(provider).await;

    tokio::spawn(async move {
        let (mut stream, answer) = accept(&broker).await;
        stream.write_all(&answer).await.unwrap();
        stream.write_all(&[0x80]).await.unwrap();
        std::future::pending::<()>().await;
    });

    app.command("mqtt:listen")
        .await
        .assert_failed()
        .assert_error_output_contains("denied the subscription to `secret`");
}

/// A message on `lights` that needs an acknowledgement of identifier 1.
const MESSAGE: &[u8] = b"\x32\x0a\x00\x06lights\x00\x01";

/// A handler that counts its runs.
fn counter() -> (
    Arc<AtomicUsize>,
    impl Fn(Message) -> std::future::Ready<laravel::Result<()>>,
) {
    let runs = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&runs);

    (runs, move |_| {
        count.fetch_add(1, Ordering::Relaxed);
        std::future::ready(Ok(()))
    })
}

#[laravel::test]
async fn a_lost_connections_message_is_handled_but_not_acknowledged_on_the_next() {
    let (runs, handler) = counter();
    let provider = MqttServiceProvider::new().subscribe("lights", QoS::AtLeastOnce, handler);
    let (app, broker) = create_with_broker(provider).await;
    let listener = tokio::spawn(async move { app.command("mqtt:listen").await });

    // A message arrives together with the end of its connection...
    let (mut stream, answer) = accept(&broker).await;
    stream.write_all(&[&answer[..], &[1], MESSAGE].concat()).await.unwrap();
    drop(stream);

    let (mut stream, answer) = accept(&broker).await;
    stream.write_all(&[&answer[..], &[1]].concat()).await.unwrap();
    let read = timeout(Duration::from_secs(1), stream.read_u8()).await;
    assert!(read.is_err(), "the listener acknowledged or disconnected: {read:?}");
    assert_eq!(runs.load(Ordering::Relaxed), 1);
    listener.abort();
}

#[laravel::test]
async fn a_repeated_message_is_handled_once() {
    let (runs, handler) = counter();
    let provider = MqttServiceProvider::new().subscribe("lights", QoS::AtLeastOnce, handler);
    let (app, broker) = create_with_broker(provider).await;
    let listener = tokio::spawn(async move { app.command("mqtt:listen").await });

    let (mut stream, answer) = accept(&broker).await;
    stream
        .write_all(&[&answer[..], &[1], MESSAGE, MESSAGE].concat())
        .await
        .unwrap();

    // The second acknowledgement would break the connection...
    let mut acknowledgement = [0; 4];
    stream.read_exact(&mut acknowledgement).await.unwrap();
    assert_eq!(acknowledgement, [0x40, 2, 0, 1]);
    let read = timeout(Duration::from_secs(1), stream.read_u8()).await;
    assert!(read.is_err(), "the listener acknowledged or disconnected: {read:?}");
    assert_eq!(runs.load(Ordering::Relaxed), 1);

    // The broker may use the identifier again now...
    stream.write_all(MESSAGE).await.unwrap();
    stream.read_exact(&mut acknowledgement).await.unwrap();
    assert_eq!(runs.load(Ordering::Relaxed), 2);
    listener.abort();
}

#[laravel::test]
async fn connecting_sends_the_credentials() {
    let (port, broker) = listen().await;
    let app = configure(MqttServiceProvider::new())
        .with_env("MQTT_PORT", port)
        .with_env("MQTT_AUTH_USERNAME", "jane")
        .with_env("MQTT_AUTH_PASSWORD", "secret")
        .create();

    let packet = first_packet(&app, &broker).await;
    assert_eq!(packet[0], 0x10);
    assert!(packet.ends_with(b"\x00\x04jane\x00\x06secret"));
}

#[laravel::test]
async fn connecting_with_tls_is_encrypted() {
    let (port, broker) = listen().await;
    let app = configure(MqttServiceProvider::new())
        .with_env("MQTT_PORT", port)
        .with_env("MQTT_TLS_ENABLED", "true")
        .create();

    assert_eq!(first_packet(&app, &broker).await[0], 0x16);
}
