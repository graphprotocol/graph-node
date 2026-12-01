//! Test how `NotificationListener` hands Postgres notifications to its
//! receiver

use std::sync::Arc;
use std::time::{Duration, Instant};

use diesel::sql_types::{Integer, Text};
use diesel_async::RunQueryDsl;
use graph::components::store::{
    AssignmentChange, DeploymentId, DeploymentLocator, SubscriptionManager as _,
};
use graph::prelude::{DeploymentHash, MetricsRegistry, StoreEvent, serde_json, tokio};
use graph_store_postgres::layout_for_tests::{NotificationListener, SafeChannelName};
use graph_store_postgres::{NotificationSender, PRIMARY_SHARD, SubscriptionManager};
use test_store::*;

async fn notify(conn: &mut graph_store_postgres::AsyncPgConnection, channel: &str, seq: usize) {
    let payload = serde_json::json!({ "seq": seq }).to_string();
    diesel::sql_query("select pg_notify($1, $2)")
        .bind::<Text, _>(channel)
        .bind::<Text, _>(&payload)
        .execute(conn)
        .await
        .unwrap();
}

/// On a channel that never goes quiet for 500ms, every notification still
/// reaches the receiver promptly, rather than waiting for a batch to fill
/// up or for the channel to go quiet.
#[test]
fn steady_notifications_are_dispatched_without_waiting_for_a_batch() {
    const CHANNEL: &str = "test_notification_dispatch";
    const COUNT: usize = 60;
    const INTERVAL: Duration = Duration::from_millis(50);
    // Delays include the time to commit each `pg_notify`. The bounds are
    // loose enough for a loaded machine; batching delays the first
    // notifications by the whole 3s run.
    const MEDIAN_DELAY: Duration = Duration::from_millis(100);
    const MAX_DELAY: Duration = Duration::from_millis(1500);

    run_test_sequentially(|_| async move {
        let (mut listener, mut receiver) = NotificationListener::new(
            &LOGGER,
            shard_connection_url(&PRIMARY_SHARD),
            SafeChannelName::i_promise_this_is_safe(CHANNEL),
        );
        listener.start();

        let sent = Arc::new(std::sync::Mutex::new(vec![None; COUNT]));
        let receiving = tokio::spawn(async move {
            let mut received = Vec::with_capacity(COUNT);
            while received.len() < COUNT {
                let notification = tokio::time::timeout(Duration::from_secs(10), receiver.recv())
                    .await
                    .expect("notifications keep arriving")
                    .expect("the listener is alive");
                let seq = notification.payload["seq"].as_u64().unwrap() as usize;
                received.push((seq, Instant::now()));
            }
            received
        });

        let mut conn = PRIMARY_POOL.get_permitted().await.unwrap();
        let mut ticks = tokio::time::interval(INTERVAL);
        for seq in 0..COUNT {
            ticks.tick().await;
            sent.lock().unwrap()[seq] = Some(Instant::now());
            notify(&mut conn, CHANNEL, seq).await;
        }

        let received = receiving.await.unwrap();
        let sent = sent.lock().unwrap();
        let seqs: Vec<_> = received.iter().map(|(seq, _)| *seq).collect();
        assert_eq!((0..COUNT).collect::<Vec<_>>(), seqs);

        let first_received = received[0].1;
        let last_sent = sent[COUNT - 1].unwrap();
        let mut delays: Vec<_> = received
            .iter()
            .map(|(seq, at)| at.saturating_duration_since(sent[*seq].unwrap()))
            .collect();
        delays.sort();
        let median = delays[COUNT / 2];
        let slowest = delays[COUNT - 1];

        // A listener that batches can only hand over the first notification
        // once the channel goes quiet or 128 have arrived, i.e. after the
        // last one was sent
        assert!(
            first_received < last_sent,
            "the first notification arrived {:?} after the last was sent; sorted delays: {delays:?}",
            first_received.saturating_duration_since(last_sent),
        );
        assert!(
            median < MEDIAN_DELAY,
            "median delay {median:?}; sorted delays: {delays:?}"
        );
        assert!(
            slowest < MAX_DELAY,
            "slowest delay {slowest:?}; sorted delays: {delays:?}"
        );
        drop(listener);
    })
}

/// Notifications that reach the listener together with a connection error
/// are delivered, in order, and the listener reconnects and keeps
/// delivering.
#[test]
fn notifications_received_with_a_connection_error_are_delivered() {
    const CHANNEL: &str = "test_notification_reconnect";
    // The receiver's channel holds 100 notifications; one more keeps the
    // listener waiting to hand it over, so that it does not read from
    // its connection while the next notifications and the error arrive
    const FILL: usize = 101;
    const BEFORE_ERROR: usize = 3;
    const AFTER_RECONNECT: usize = 2;

    run_test_sequentially(|_| async move {
        let (mut listener, mut receiver) = NotificationListener::new(
            &LOGGER,
            shard_connection_url(&PRIMARY_SHARD),
            SafeChannelName::i_promise_this_is_safe(CHANNEL),
        );
        listener.start();

        let mut conn = PRIMARY_POOL.get_permitted().await.unwrap();
        for seq in 0..FILL {
            notify(&mut conn, CHANNEL, seq).await;
        }
        let deadline = Instant::now() + Duration::from_secs(10);
        while receiver.len() < FILL - 1 {
            assert!(
                Instant::now() < deadline,
                "the receiver's channel fills up; it holds {}",
                receiver.len()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;

        for seq in FILL..FILL + BEFORE_ERROR {
            notify(&mut conn, CHANNEL, seq).await;
        }
        #[derive(diesel::QueryableByName)]
        struct Terminated {
            #[diesel(sql_type = Integer)]
            count: i32,
        }
        let terminated = diesel::sql_query(format!(
            "select (count(*) filter (where terminated))::int4 as count \
               from (select pg_terminate_backend(pid) as terminated \
                       from pg_stat_activity \
                      where datname = current_database() \
                        and query = 'LISTEN {CHANNEL}') listeners"
        ))
        .get_result::<Terminated>(&mut conn)
        .await
        .unwrap();
        assert_eq!(
            1, terminated.count,
            "the listener's connection is terminated"
        );
        // Let the notifications and the error reach the listener's socket
        // while it waits to hand over a notification
        tokio::time::sleep(Duration::from_millis(500)).await;

        let mut received = Vec::new();
        while received.len() < FILL + BEFORE_ERROR {
            let notification = tokio::time::timeout(Duration::from_secs(10), receiver.recv())
                .await
                .unwrap_or_else(|_| {
                    panic!("notifications keep arriving; received so far: {received:?}")
                })
                .expect("the listener is alive");
            received.push(notification.payload["seq"].as_u64().unwrap() as usize);
        }
        assert_eq!((0..FILL + BEFORE_ERROR).collect::<Vec<_>>(), received);

        // The listener listens again after reconnecting. Notifications sent
        // before it does are lost, so keep sending until one arrives
        let mut seq = FILL + BEFORE_ERROR;
        let deadline = Instant::now() + Duration::from_secs(30);
        let first = loop {
            assert!(Instant::now() < deadline, "the listener reconnects");
            notify(&mut conn, CHANNEL, seq).await;
            seq += 1;
            if let Ok(notification) =
                tokio::time::timeout(Duration::from_millis(500), receiver.recv()).await
            {
                break notification.expect("the listener is alive").payload["seq"]
                    .as_u64()
                    .unwrap() as usize;
            }
        };
        for next in seq..seq + AFTER_RECONNECT {
            notify(&mut conn, CHANNEL, next).await;
        }
        let mut after = vec![first];
        while after.len() < seq + AFTER_RECONNECT - first {
            let notification = tokio::time::timeout(Duration::from_secs(10), receiver.recv())
                .await
                .expect("notifications keep arriving after the reconnect")
                .expect("the listener is alive");
            after.push(notification.payload["seq"].as_u64().unwrap() as usize);
        }
        assert_eq!((first..seq + AFTER_RECONNECT).collect::<Vec<_>>(), after);
        drop(listener);
    })
}

/// A notification whose payload is too large for `NOTIFY` is stored in
/// `large_notifications` and looked up by the listener on its own
/// connection; it is delivered in order with the notifications around it
#[test]
fn large_notifications_are_delivered_in_order() {
    const CHANNEL: &str = "test_notification_large";

    run_test_sequentially(|_| async move {
        let (mut listener, mut receiver) = NotificationListener::new(
            &LOGGER,
            shard_connection_url(&PRIMARY_SHARD),
            SafeChannelName::i_promise_this_is_safe(CHANNEL),
        );
        listener.start();

        let sender = NotificationSender::new(Arc::new(MetricsRegistry::mock()));
        let mut conn = PRIMARY_POOL.get_permitted().await.unwrap();
        let payloads: Vec<_> = (0..6)
            .map(|seq| {
                let padding = if seq % 2 == 1 {
                    "x".repeat(10_000)
                } else {
                    String::new()
                };
                serde_json::json!({ "seq": seq, "padding": padding })
            })
            .collect();
        for payload in &payloads {
            sender
                .notify(&mut conn, CHANNEL, None, payload)
                .await
                .unwrap();
        }

        for expected in &payloads {
            let notification = tokio::time::timeout(Duration::from_secs(10), receiver.recv())
                .await
                .expect("notifications keep arriving")
                .expect("the listener is alive");
            assert_eq!(expected, &notification.payload);
        }
        drop(listener);
    })
}

/// Store events sent through Postgres reach the subscribers of a
/// `SubscriptionManager`, small and large ones alike
#[test]
fn store_events_reach_subscribers() {
    fn event(first: i32, count: i32) -> StoreEvent {
        StoreEvent::new(
            (first..first + count)
                .map(|id| {
                    let hash = DeploymentHash::new(format!("QmTestStoreEvents{id}")).unwrap();
                    AssignmentChange::set(DeploymentLocator::new(DeploymentId(id), hash))
                })
                .collect(),
        )
    }

    run_test_sequentially(|_| async move {
        let manager = SubscriptionManager::new(
            LOGGER.clone(),
            shard_connection_url(&PRIMARY_SHARD),
            Arc::new(MetricsRegistry::mock()),
        );
        let mut events = manager.subscribe().into_inner();

        let sender = NotificationSender::new(Arc::new(MetricsRegistry::mock()));
        let mut conn = PRIMARY_POOL.get_permitted().await.unwrap();
        // The second event is too large for `NOTIFY`
        let sent = vec![
            event(1_000_001, 1),
            event(1_000_100, 200),
            event(1_000_002, 1),
        ];
        for event in &sent {
            let payload = serde_json::to_value(event).unwrap();
            sender
                .notify(&mut conn, "store_events", None, &payload)
                .await
                .unwrap();
        }

        for expected in &sent {
            let event = tokio::time::timeout(Duration::from_secs(10), events.recv())
                .await
                .expect("store events keep arriving")
                .expect("the subscription is open");
            assert_eq!(expected.changes, event.changes);
        }
    })
}
