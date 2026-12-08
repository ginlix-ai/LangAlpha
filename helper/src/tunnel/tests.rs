use russh::keys::Algorithm;

use super::*;
use crate::fake_gateway::{FakeGateway, Listening, Seen};

fn key() -> PrivateKey {
    PrivateKey::random(&mut rand::rng(), Algorithm::Ed25519).unwrap()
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
        }
    }
}

#[tokio::test]
async fn says_the_tunnel_was_superseded_logged_in_with_its_own_key() -> Result<()> {
    let key = key();
    let mut fake = FakeGateway::new(key.public_key().clone()).listen().await?;

    Gateway::new(&fake.paired()?, key)?.supersede().await?;
    // The gateway's own word for it, which a shipped helper cannot change.
    assert_eq!(ran(&mut fake).await, "supersede");
    Ok(())
}

#[tokio::test]
async fn a_superseded_tunnel_is_not_made_again() -> Result<()> {
    let key = key();
    let fake = FakeGateway::new(key.public_key().clone()).listen().await?;
    let paired = fake.paired()?;
    let gateway = Arc::new(Gateway::new(&paired, key)?);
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

    let gateway = Gateway::new(&fake.paired()?, key)?;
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

    assert!(
        Gateway::new(&fake.paired()?, key)?
            .supersede()
            .await
            .is_err()
    );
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

    let gateway = Gateway::new(&fake.paired()?, self::key())?;
    assert!(gateway.supersede().await.is_err());
    assert!(
        fake.seen.try_recv().is_err(),
        "it took or ran something for a login it refused"
    );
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
