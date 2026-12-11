//! Tests that need Mosquitto without a password on port 1883.

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use laravel::console::Signal;
use laravel::testing::prelude::*;
use laravel_mqtt::{ConnectionConfig, Message, Mqtt, MqttConfig, MqttServiceProvider, QoS};
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, mpsc};
use tokio::time::{sleep, timeout};

fn create(provider: MqttServiceProvider, client_id: Option<&str>) -> Application {
    create_on(1883, provider, client_id)
}

fn create_on(port: u16, provider: MqttServiceProvider, client_id: Option<&str>) -> Application {
    let client_id = client_id.map(str::to_owned);

    Application::configure()
        .for_testing(env!("CARGO_MANIFEST_DIR"))
        .with_providers(move |providers| {
            providers.add(provider);
        })
        .with_config(move |config, _| {
            let mut connection = ConnectionConfig::new("127.0.0.1");
            connection.clean_session = client_id.is_none();
            connection.client_id = client_id;
            let second = connection.clone();
            connection.port = port;

            let config = config.section_mut::<MqttConfig>();
            config.connections.insert("default".to_owned(), connection);
            config.connections.insert("second".to_owned(), second);
        })
        .create()
}

/// A topic of the test's own, and a handler that passes on its messages.
fn inbox() -> (
    String,
    impl Fn(Message) -> std::future::Ready<laravel::Result<()>> + Clone,
    mpsc::UnboundedReceiver<Message>,
) {
    let (sender, receiver) = mpsc::unbounded_channel();
    let handler = move |message| {
        let _ = sender.send(message);
        std::future::ready(Ok(()))
    };

    (format!("tests/{}", laravel::str::random(16)), handler, receiver)
}

fn listen(app: &Application, command: &'static str) -> tokio::task::JoinHandle<()> {
    let app = app.clone();

    tokio::spawn(async move {
        app.command(command).await;
    })
}

async fn next(messages: &mut mpsc::UnboundedReceiver<Message>) -> Message {
    timeout(Duration::from_secs(15), messages.recv())
        .await
        .expect("no message arrived")
        .expect("the handler was dropped")
}

/// A proxy to the broker that cuts its connections when notified, and counts them.
async fn proxy() -> (u16, Arc<Notify>, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let cut = Arc::new(Notify::new());
    let connections = Arc::new(AtomicUsize::new(0));

    let (cuts, count) = (Arc::clone(&cut), Arc::clone(&connections));
    tokio::spawn(async move {
        while let Ok((mut client, _)) = listener.accept().await {
            count.fetch_add(1, Ordering::Relaxed);
            let cut = Arc::clone(&cuts);
            tokio::spawn(async move {
                let mut broker = TcpStream::connect("127.0.0.1:1883").await.unwrap();
                tokio::select! {
                    _ = copy_bidirectional(&mut client, &mut broker) => {}
                    () = cut.notified() => {}
                }
            });
        }
    });

    (port, cut, connections)
}

/// Wait until the listener has subscribed, by publishing to it until a message arrives.
async fn subscribed(mqtt: &Mqtt, topic: &str, messages: &mut mpsc::UnboundedReceiver<Message>) {
    subscribed_on("default", mqtt, topic, messages).await;
}

async fn subscribed_on(connection: &str, mqtt: &Mqtt, topic: &str, messages: &mut mpsc::UnboundedReceiver<Message>) {
    for _ in 0..50 {
        mqtt.publish(format!("{topic}/ready"), "").on(connection).await.unwrap();
        if timeout(Duration::from_millis(200), messages.recv()).await.is_ok() {
            sleep(Duration::from_millis(300)).await;
            while messages.try_recv().is_ok() {}
            return;
        }
    }

    panic!("the listener never subscribed");
}

#[laravel::test]
#[ignore = "needs a broker"]
async fn handlers_receive_published_messages() {
    let (topic, handler, mut messages) = inbox();
    let (other_topic, other, mut others) = inbox();
    let provider = MqttServiceProvider::new()
        .subscribe(format!("{topic}/+"), QoS::ExactlyOnce, handler)
        .subscribe(other_topic, QoS::ExactlyOnce, other);
    let app = create(provider, None);
    let mqtt = app.resolve::<Mqtt>().await;
    let listener = listen(&app, "mqtt:listen");
    subscribed(&mqtt, &topic, &mut messages).await;

    for qos in [QoS::AtMostOnce, QoS::AtLeastOnce, QoS::ExactlyOnce] {
        for number in 0..50 {
            mqtt.publish(format!("{topic}/{number}"), number.to_string())
                .qos(qos)
                .await
                .unwrap();
        }
        for number in 0..50 {
            let message = next(&mut messages).await;
            assert_eq!(message.topic(), format!("{topic}/{number}"));
            assert_eq!(message.text().unwrap(), number.to_string());
        }
    }

    sleep(Duration::from_millis(300)).await;
    assert!(messages.try_recv().is_err());
    assert!(others.try_recv().is_err());
    listener.abort();
}

#[laravel::test]
#[ignore = "needs a broker"]
async fn a_failing_handler_stops_neither_the_others_nor_the_listener() {
    static RUNS: AtomicUsize = AtomicUsize::new(0);

    async fn fail(_: Message) -> laravel::Result<()> {
        if RUNS.fetch_add(1, Ordering::Relaxed).is_multiple_of(2) {
            Err(laravel::Error::msg("expected"))
        } else {
            panic!("expected")
        }
    }

    let (topic, handler, mut messages) = inbox();
    let provider = MqttServiceProvider::new()
        .subscribe(format!("{topic}/#"), QoS::AtLeastOnce, fail)
        .subscribe(format!("{topic}/#"), QoS::AtLeastOnce, handler);
    let app = create(provider, None);
    let mqtt = app.resolve::<Mqtt>().await;
    let listener = listen(&app, "mqtt:listen");
    subscribed(&mqtt, &topic, &mut messages).await;

    for number in 0..4 {
        mqtt.publish(format!("{topic}/{number}"), "")
            .qos(QoS::AtLeastOnce)
            .await
            .unwrap();
        assert_eq!(next(&mut messages).await.topic(), format!("{topic}/{number}"));
    }
    listener.abort();
}

#[laravel::test]
#[ignore = "needs a broker"]
async fn the_broker_keeps_retained_messages() {
    let (topic, handler, mut messages) = inbox();
    let app = create(
        MqttServiceProvider::new().subscribe(&topic, QoS::AtMostOnce, handler),
        None,
    );
    let mqtt = app.resolve::<Mqtt>().await;
    mqtt.publish(&topic, "kept")
        .qos(QoS::AtLeastOnce)
        .retain()
        .await
        .unwrap();
    let listener = listen(&app, "mqtt:listen");

    let message = next(&mut messages).await;
    assert_eq!(message.text().unwrap(), "kept");
    assert!(message.is_retained());

    mqtt.publish(&topic, "").qos(QoS::AtLeastOnce).retain().await.unwrap();
    listener.abort();
}

#[laravel::test]
#[ignore = "needs a broker"]
async fn a_kept_session_receives_messages_from_while_it_was_away() {
    let (topic, handler, mut messages) = inbox();
    let client_id = laravel::str::random(16);
    let provider = MqttServiceProvider::new().subscribe(format!("{topic}/#"), QoS::AtLeastOnce, handler);
    let app = create(provider, Some(&client_id));
    let mqtt = app.resolve::<Mqtt>().await;

    let listener = listen(&app, "mqtt:listen");
    subscribed(&mqtt, &topic, &mut messages).await;
    listener.abort();
    sleep(Duration::from_millis(300)).await;

    let expected: HashSet<_> = (0..100).map(|number| format!("{topic}/{number}")).collect();
    for topic in &expected {
        mqtt.publish(topic, "").qos(QoS::AtLeastOnce).await.unwrap();
    }

    let listener = listen(&app, "mqtt:listen");
    let mut received = HashSet::new();
    while received != expected {
        received.insert(next(&mut messages).await.topic().to_owned());
    }
    listener.abort();
}

#[laravel::test]
#[ignore = "needs a broker"]
async fn a_backlog_survives_lost_connections() {
    let (topic, sender, mut messages) = inbox();
    let client_id = laravel::str::random(16);
    let (port, cut, connections) = proxy().await;
    let slow = move |message| {
        let sent = sender(message);
        async move {
            sleep(Duration::from_millis(50)).await;
            sent.await
        }
    };
    let provider = MqttServiceProvider::new().subscribe(format!("{topic}/#"), QoS::ExactlyOnce, slow);
    let app = create_on(port, provider, Some(&client_id));
    let publisher = create(MqttServiceProvider::new(), None).resolve::<Mqtt>().await;
    let listener = listen(&app, "mqtt:listen");
    subscribed(&publisher, &topic, &mut messages).await;

    let expected: HashSet<_> = (0..60).map(|number| format!("{topic}/{number}")).collect();
    let topics = expected.clone();
    tokio::spawn(async move {
        for (number, topic) in topics.into_iter().enumerate() {
            let qos = if number % 2 == 0 {
                QoS::AtLeastOnce
            } else {
                QoS::ExactlyOnce
            };
            publisher.publish(topic, "").qos(qos).await.unwrap();
        }
    });

    let mut received = HashSet::new();
    while received != expected {
        let is_new = received.insert(next(&mut messages).await.topic().to_owned());
        if is_new && [5, 30].contains(&received.len()) {
            cut.notify_waiters();
        }
    }

    // Acknowledging a lost connection's messages would have cut off the next one...
    assert_eq!(connections.load(Ordering::Relaxed), 3);
    listener.abort();
}

#[laravel::test]
#[ignore = "needs a broker"]
async fn connections_listen_apart() {
    let (topic, handler, mut messages) = inbox();
    let (_, other, mut others) = inbox();
    let provider = MqttServiceProvider::new()
        .subscribe(format!("{topic}/#"), QoS::AtLeastOnce, other)
        .subscribe_on("second", format!("{topic}/+"), QoS::AtLeastOnce, handler);
    // Nothing answers on the default connection...
    let app = create_on(1, provider, None);
    let mqtt = app.resolve::<Mqtt>().await;
    let published = timeout(Duration::from_millis(100), mqtt.publish(&topic, ""));
    assert!(published.await.is_err());
    let listener = listen(&app, "mqtt:listen second");

    subscribed_on("second", &mqtt, &topic, &mut messages).await;
    mqtt.publish(format!("{topic}/1"), "").on("second").await.unwrap();
    next(&mut messages).await;
    assert!(others.try_recv().is_err());
    listener.abort();
}

#[laravel::test]
#[ignore = "needs a broker"]
async fn large_messages_arrive() {
    let (topic, handler, mut messages) = inbox();
    let provider = MqttServiceProvider::new().subscribe(format!("{topic}/#"), QoS::AtLeastOnce, handler);
    let app = create(provider, None);
    let mqtt = app.resolve::<Mqtt>().await;
    let listener = listen(&app, "mqtt:listen");
    subscribed(&mqtt, &topic, &mut messages).await;

    mqtt.publish(format!("{topic}/large"), vec![7; 1_000_000])
        .qos(QoS::AtLeastOnce)
        .await
        .unwrap();
    assert_eq!(next(&mut messages).await.payload().len(), 1_000_000);
    listener.abort();
}

#[laravel::test]
#[ignore = "needs a broker"]
async fn messages_published_at_once_arrive() {
    let (topic, handler, mut messages) = inbox();
    let provider = MqttServiceProvider::new().subscribe(format!("{topic}/#"), QoS::ExactlyOnce, handler);
    let app = create(provider, None);
    let mqtt = app.resolve::<Mqtt>().await;
    let listener = listen(&app, "mqtt:listen");
    subscribed(&mqtt, &topic, &mut messages).await;

    for number in 0..100 {
        let (mqtt, topic) = (mqtt.clone(), topic.clone());
        tokio::spawn(async move {
            mqtt.publish(format!("{topic}/{number}"), "")
                .qos(QoS::ExactlyOnce)
                .await
        });
    }
    for _ in 0..100 {
        next(&mut messages).await;
    }
    listener.abort();
}

#[laravel::test]
#[ignore = "needs a broker"]
async fn a_signal_stops_the_listener() {
    let (topic, handler, _messages) = inbox();
    let app = create(
        MqttServiceProvider::new().subscribe(topic, QoS::AtLeastOnce, handler),
        None,
    );

    let stopped = app.command("mqtt:listen").sends_signal(Signal::Interrupt);
    timeout(Duration::from_secs(5), stopped)
        .await
        .unwrap()
        .assert_successful();
}
