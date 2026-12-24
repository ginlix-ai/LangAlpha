use russh::keys::Algorithm;

use super::*;
use crate::fake_gateway::{FakeGateway, Listening, Seen};
use crate::folder::Connection;
use crate::marker::RunFacts;
use crate::power::{SLEEP_WAIT, StopCause, Why};

fn key() -> PrivateKey {
    PrivateKey::random(&mut rand::rng(), Algorithm::Ed25519).unwrap()
}

/// A gateway for `paired`, logging in with `key`, in a run of its own.
fn gateway(paired: &Paired, key: PrivateKey) -> Result<Gateway> {
    let power = Arc::new(PowerHub::default());
    Gateway::new(paired, key, power, Arc::new(RunFacts::first()))
}

fn machine(paired: &Paired) -> Result<Arc<Machine>> {
    Ok(Arc::new(Machine::new(
        crate::account::Account::current()?,
        key(),
        paired.authorized()?,
        crate::update::Busy::default(),
    )))
}

/// What the gateway ran, past the logins it saw.
async fn ran(gateway: &mut Listening) -> String {
    loop {
        match gateway.next().await {
            Seen::Login => {}
            Seen::Ran(command) => return command,
            other => panic!("wanted a command, the gateway saw {other:?}"),
        }
    }
}

#[tokio::test]
async fn says_the_tunnel_was_superseded_logged_in_with_its_own_key() -> Result<()> {
    let key = key();
    let mut fake = FakeGateway::new(key.public_key().clone()).listen().await?;

    gateway(&fake.paired()?, key)?.supersede().await?;
    // The gateway's own word for it, which a shipped helper cannot change.
    assert_eq!(ran(&mut fake).await, "supersede");
    Ok(())
}

#[tokio::test]
async fn a_superseded_tunnel_is_not_made_again() -> Result<()> {
    let key = key();
    let fake = FakeGateway::new(key.public_key().clone()).listen().await?;
    let paired = fake.paired()?;
    let gateway = Arc::new(gateway(&paired, key)?);
    gateway.supersede().await?;
    let (link, _) = watch::channel(Link::default());

    tokio::time::timeout(
        Duration::from_secs(5),
        hold(gateway, machine(&paired)?, link),
    )
    .await
    .context("it kept making the tunnel again")?;
    Ok(())
}

#[tokio::test]
async fn fails_a_supersede_the_gateway_did_not_record() -> Result<()> {
    let key = key();
    let fake = FakeGateway {
        answer: 1,
        ..FakeGateway::new(key.public_key().clone())
    };
    let fake = fake.listen().await?;

    let gateway = gateway(&fake.paired()?, key)?;
    assert!(gateway.supersede().await.is_err());
    Ok(())
}

#[tokio::test]
async fn refuses_a_gateway_that_offers_only_compression() -> Result<()> {
    let key = key();
    let mut fake = FakeGateway::new(key.public_key().clone());
    fake.preferred = russh::Preferred {
        compression: std::borrow::Cow::Borrowed(&[russh::compression::ZLIB]),
        ..Default::default()
    };
    let mut fake = fake.listen().await?;

    assert!(gateway(&fake.paired()?, key)?.supersede().await.is_err());
    assert!(
        fake.seen.try_recv().is_err(),
        "the login went ahead compressed"
    );
    Ok(())
}

#[tokio::test]
async fn fails_under_another_key() -> Result<()> {
    let key = key();
    let mut fake = FakeGateway::new(key.public_key().clone()).listen().await?;

    let gateway = gateway(&fake.paired()?, self::key())?;
    assert!(gateway.supersede().await.is_err());
    assert!(
        fake.seen.try_recv().is_err(),
        "it took or ran something for a login it refused"
    );
    Ok(())
}

/// The tunnel held against `fake`, with its gateway and its link.
fn holding(
    fake: &Listening,
    key: PrivateKey,
) -> Result<(
    Arc<Gateway>,
    watch::Receiver<Link>,
    tokio::task::JoinHandle<()>,
)> {
    let paired = fake.paired()?;
    let gateway = Arc::new(gateway(&paired, key)?);
    let (link, watched) = watch::channel(Link::default());
    let task = tokio::spawn(hold(gateway.clone(), machine(&paired)?, link));
    Ok((gateway, watched, task))
}

#[tokio::test]
async fn state_reports_the_route_used_by_this_login() -> Result<()> {
    let key = key();
    let mut fake = FakeGateway::new(key.public_key().clone()).listen().await?;
    let mut paired = fake.paired()?;
    paired.settings.websocket = crate::folder::WebSocket::Gateway;
    let gateway = gateway(&paired, key)?;
    let machine = machine(&paired)?;
    let (link, _watched) = watch::channel(Link::default());

    for (websocket, expected) in [(true, "443"), (false, "2022")] {
        // Stand in for the selected byte stream with a loopback socket.
        let mut route = transport::connect(&gateway.target()).await?;
        route.websocket = websocket;
        let observe = async {
            let channel = fake.login().await;
            fake.line("hello").await;
            assert_eq!(fake.line("state").await["transport"], expected);
            channel.send(r#"{"type":"removed"}"#.into()).unwrap();
        };
        let (ended, ()) = tokio::join!(gateway.hold_route(route, &machine, &link, 0), observe);
        assert!(matches!(ended?, Ended::Parted(Parted::Removed)));
    }
    Ok(())
}

#[tokio::test]
async fn talks_over_the_control_channel_beside_the_forward() -> Result<()> {
    let key = key();
    let mut fake = FakeGateway::new(key.public_key().clone()).listen().await?;
    let (gateway, mut link, task) = holding(&fake, key)?;
    let power = &gateway.power().power;

    let to_helper = fake.login().await;
    let hello = fake.line("hello").await;
    assert_eq!(hello["last_run"], "first");
    assert_eq!(hello["slept_s"], serde_json::Value::Null);
    let state = fake.line("state").await;
    assert_eq!(state["attempts"], 1);
    assert_eq!(state["transport"], "2022");

    to_helper.send(r#"{"type":"collect","id":"c1","logs":false}"#.into())?;
    let diagnostics = fake.line("diagnostics").await;
    assert_eq!(diagnostics["id"], "c1");
    assert_eq!(diagnostics["log_tail"], serde_json::Value::Null);
    let checks = diagnostics["checks"].as_array().unwrap();
    let tcp = checks.iter().find(|c| c["name"] == "tcp_gateway").unwrap();
    assert_eq!(tcp["ok"], true);
    // No API told yet, so none checked.
    assert!(!checks.iter().any(|c| c["name"] == "https_api"));

    let mut told = gateway.settings();
    to_helper.send(r#"{"type":"settings","keep_awake":true}"#.into())?;
    to_helper.send(r#"{"type":"something_new"}"#.into())?;
    told.changed().await?;
    assert_eq!(told.borrow_and_update().keep_awake, Some(true));
    // Plain http, with no API kept to vouch for its host, is not taken.
    let api_url = "http://127.0.0.1:9/api/v1";
    to_helper.send(serde_json::json!({"type": "settings", "api": api_url}).to_string())?;
    to_helper.send(r#"{"type":"settings","keep_awake":false}"#.into())?;
    told.changed().await?;
    assert_eq!(
        *told.borrow_and_update(),
        Settings {
            keep_awake: Some(false),
            ..Default::default()
        }
    );
    let api_url = "https://app.example.com/api/v1";
    to_helper.send(serde_json::json!({"type": "settings", "api": api_url}).to_string())?;
    told.changed().await?;
    assert_eq!(
        *told.borrow(),
        Settings {
            api: Some(api_url.into()),
            keep_awake: Some(false),
            ..Default::default()
        },
        "a setting left out was changed"
    );

    // Asleep: it says so, closes once heard, and makes nothing until the
    // machine wakes.
    power.send_replace(Power::Sleeping);
    assert_eq!(fake.line("sleeping").await["cause"], "system sleep");
    to_helper.send(r#"{"type":"ack","of":"sleeping"}"#.into())?;
    link.wait_for(|link| link.waiting() == Some(Wait::Asleep))
        .await?;
    let quiet = tokio::time::timeout(Duration::from_millis(500), fake.seen.recv()).await;
    assert!(quiet.is_err(), "it connected while asleep");

    power.send_replace(Power::Awake {
        woke: 1,
        slept: Some(412),
    });
    let to_helper = fake.login().await;
    assert_eq!(fake.line("hello").await["slept_s"], 412);
    fake.line("state").await;

    // A wake heard while up drops the connection from before it, and a sleep
    // is said only in the first hello after it.
    power.send_replace(Power::Awake {
        woke: 2,
        slept: None,
    });
    let to_helper = {
        drop(to_helper);
        fake.login().await
    };
    assert_eq!(fake.line("hello").await["slept_s"], serde_json::Value::Null);
    fake.line("state").await;

    to_helper.send(r#"{"type":"removed"}"#.into())?;
    tokio::time::timeout(Duration::from_secs(10), task).await??;
    assert_eq!(link.borrow().connection(), Connection::Refused);
    assert_eq!(link.borrow().waiting(), Some(Wait::Removed));
    Ok(())
}

#[tokio::test]
async fn answers_every_ask_for_diagnostics_from_one_run_at_a_time() -> Result<()> {
    let key = key();
    let mut fake = FakeGateway::new(key.public_key().clone()).listen().await?;
    let (_gateway, _link, _task) = holding(&fake, key)?;

    let to_helper = fake.login().await;
    fake.line("hello").await;
    fake.line("state").await;
    for (id, logs) in [("c1", false), ("c2", true), ("c3", false)] {
        to_helper
            .send(serde_json::json!({"type": "collect", "id": id, "logs": logs}).to_string())?;
    }
    let mut answered = std::collections::BTreeMap::new();
    while answered.len() < 3 {
        let diagnostics = fake.line("diagnostics").await;
        answered.insert(
            diagnostics["id"].as_str().unwrap().to_string(),
            diagnostics["log_tail"].is_array(),
        );
    }
    // The log only to the ask that wanted it.
    assert_eq!(
        answered.into_iter().collect::<Vec<_>>(),
        [
            ("c1".into(), false),
            ("c2".into(), true),
            ("c3".into(), false)
        ]
    );
    Ok(())
}

#[tokio::test]
async fn a_control_channel_it_stops_reading_is_closed_and_the_tunnel_kept() -> Result<()> {
    let key = key();
    let mut fake = FakeGateway::new(key.public_key().clone()).listen().await?;
    let (_gateway, link, _task) = holding(&fake, key)?;

    let to_helper = fake.login().await;
    fake.line("hello").await;
    fake.line("state").await;
    to_helper.send("x".repeat(crate::control::LINE_MAX + 1))?;
    tokio::time::timeout(Duration::from_secs(5), fake.closed.recv())
        .await
        .context("the control channel was left open")?;
    assert_eq!(link.borrow().connection(), Connection::Connected);
    Ok(())
}

#[tokio::test]
async fn a_gateway_that_refuses_control_leaves_the_tunnel_up() -> Result<()> {
    let key = key();
    let fake = FakeGateway {
        refuses_control: true,
        ..FakeGateway::new(key.public_key().clone())
    };
    let mut fake = fake.listen().await?;
    let (gateway, mut link, _task) = holding(&fake, key)?;

    assert!(matches!(fake.next().await, Seen::Login));
    link.wait_for(|link| link.connection() == Connection::Connected)
        .await?;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(link.borrow().connection(), Connection::Connected);

    // With no channel to say it on, a stop still closes the tunnel, and the
    // stop waits for it.
    gateway
        .power()
        .power
        .send_replace(Power::Stopping(StopCause::Stopped));
    let stopping = gateway.clone();
    let waited = tokio::task::spawn_blocking(move || {
        let started = Instant::now();
        stopping.power().until_down(Duration::from_secs(5));
        started.elapsed()
    });
    assert!(
        waited.await? < Duration::from_secs(5),
        "the close went unseen"
    );
    link.wait_for(|link| link.waiting() == Some(Wait::Stopping))
        .await?;
    assert!(
        fake.seen.try_recv().is_err(),
        "it said or made something more"
    );
    Ok(())
}

#[tokio::test]
async fn a_sleep_the_gateway_never_acknowledges_is_let_go_inside_a_macs_wait() -> Result<()> {
    let key = key();
    let mut fake = FakeGateway::new(key.public_key().clone()).listen().await?;
    let (gateway, _link, _task) = holding(&fake, key)?;

    let _to_helper = fake.login().await;
    fake.line("hello").await;
    fake.line("state").await;
    gateway.power().power.send_replace(Power::Sleeping);
    let sleeping = gateway.clone();
    let waited = tokio::task::spawn_blocking(move || {
        let started = Instant::now();
        sleeping.power().until_down(Duration::from_secs(10));
        started.elapsed()
    });
    assert_eq!(fake.line("sleeping").await["cause"], "system sleep");
    let waited = waited.await?;
    assert!(waited < SLEEP_WAIT, "the sleep waited {waited:?}");
    Ok(())
}

#[tokio::test]
async fn a_sleep_while_the_control_channel_opens_closes_the_tunnel_at_once() -> Result<()> {
    let key = key();
    let fake = FakeGateway {
        stalls_control: true,
        ..FakeGateway::new(key.public_key().clone())
    };
    let mut fake = fake.listen().await?;
    let (gateway, mut link, _task) = holding(&fake, key)?;

    assert!(matches!(fake.next().await, Seen::Login));
    link.wait_for(|link| link.connection() == Connection::Connected)
        .await?;
    gateway.power().power.send_replace(Power::Sleeping);
    let sleeping = gateway.clone();
    let waited = tokio::task::spawn_blocking(move || {
        let started = Instant::now();
        sleeping.power().until_down(Duration::from_secs(5));
        started.elapsed()
    });
    let waited = waited.await?;
    assert!(
        waited < Duration::from_secs(2),
        "the sleep waited {waited:?}"
    );
    link.wait_for(|link| link.waiting() == Some(Wait::Asleep))
        .await?;
    Ok(())
}

#[tokio::test]
async fn a_login_made_before_a_wake_is_dropped_once_up() -> Result<()> {
    let key = key();
    let mut fake = FakeGateway::new(key.public_key().clone()).listen().await?;
    let paired = fake.paired()?;
    let gateway = Arc::new(gateway(&paired, key)?);
    let (link, _watched) = watch::channel(Link::default());
    let machine = machine(&paired)?;

    // The machine woke while this login was made in the wake before.
    gateway.power().power.send_replace(Power::Awake {
        woke: 1,
        slept: None,
    });
    let ended = gateway.hold_once(&machine, &link, 0).await?;
    assert!(matches!(ended, Ended::Parted(Parted::Closed(Why::Woke))));
    assert!(matches!(fake.next().await, Seen::Login));
    // Closed before or as the control channel opens, never spoken on.
    let said = async {
        loop {
            match fake.seen.recv().await {
                Some(Seen::Control(_)) => {}
                other => return other,
            }
        }
    };
    let quiet = tokio::time::timeout(Duration::from_millis(300), said).await;
    assert!(quiet.is_err(), "it said hello on a stale login");
    Ok(())
}

#[tokio::test]
async fn a_login_the_gateway_ends_while_the_control_channel_opens_is_dropped() -> Result<()> {
    let key = key();
    let fake = FakeGateway {
        ends_on_control: true,
        ..FakeGateway::new(key.public_key().clone())
    };
    let fake = fake.listen().await?;
    let paired = fake.paired()?;
    let gateway = gateway(&paired, key)?;
    let (link, _watched) = watch::channel(Link::default());

    let ended = tokio::time::timeout(
        Duration::from_secs(5),
        gateway.hold_once(&machine(&paired)?, &link, 0),
    )
    .await
    .context("the end went unseen")?;
    assert!(matches!(ended, Ok(Ended::Dropped)));
    Ok(())
}

#[test]
fn waits_longer_after_each_drop_up_to_a_cap() {
    let mut backoff = Backoff::new();
    let waits: Vec<_> = (0..5).map(|_| backoff.after_drop()).collect();
    for (wait, step) in waits.iter().zip([5, 10, 20, 30, 30]) {
        let (low, high) = (step * 500, step * 1500);
        assert!(
            (low..=high).contains(&(wait.as_millis() as u64)),
            "{wait:?}"
        );
    }
    backoff.reset();
    assert!(backoff.after_drop() <= Duration::from_millis(7500));
    assert!(backoff.after_refusal() >= Duration::from_secs(300));
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_replacement_inventory_probe_gets_its_own_answer() -> Result<()> {
    let key = key();
    let mut fake = FakeGateway::new(key.public_key().clone()).listen().await?;
    let paired = fake.paired()?;
    let host_key = PrivateKey::random(&mut rand::rng(), crate::folder::KEY_ALGORITHM)?;
    let host = host_key.public_key().clone();
    let machine = Arc::new(Machine::new(
        crate::account::Account::current()?,
        host_key,
        paired.authorized()?,
        crate::update::Busy::default(),
    ));
    let gateway = Arc::new(gateway(&paired, key)?);
    let (link, _watch) = watch::channel(Link::default());
    let _task = tokio::spawn(hold(gateway, machine, link));
    let to_helper = fake.login().await;
    assert_eq!(fake.line("hello").await["inventory_v1"], true);
    fake.line("state").await;
    for id in ["expired", "current"] {
        to_helper.send(serde_json::json!({"type":"inventory_v1", "id": id}).to_string())?;
    }
    let mut answer = fake.line("inventory_v1").await;
    if answer["id"] == "expired" {
        answer = fake.line("inventory_v1").await;
    }
    assert_eq!(answer["id"], "current");
    let body = answer["report"].as_str().unwrap();
    let report: serde_json::Value = serde_json::from_str(body)?;
    assert_eq!(report["programs"].as_array().unwrap().len(), 8);
    use data_encoding::{BASE64, HEXLOWER};
    use russh::keys::signature::Verifier;
    use russh::keys::ssh_key::Signature;
    use sha2::{Digest, Sha256};
    let digest = HEXLOWER.encode(&Sha256::digest(body.as_bytes()));
    let signed = format!("langalpha-inventory-v1\ncurrent\n{digest}");
    let signature = Signature::new(
        crate::folder::KEY_ALGORITHM,
        BASE64.decode(answer["signature"].as_str().unwrap().as_bytes())?,
    )?;
    Verifier::verify(&host, signed.as_bytes(), &signature)?;
    Ok(())
}
