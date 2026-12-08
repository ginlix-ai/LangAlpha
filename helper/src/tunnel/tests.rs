use russh::keys::Algorithm;
use russh::server::{self, Auth, Msg, Session};
use russh::{ChannelId, MethodKind, MethodSet};
use tokio::net::TcpListener;
use tokio::sync::mpsc;

use super::*;

const TUNNEL: &str = "7c9e6679-7425-40de-944b-e07fc1f90ae7";

/// The gateway's side of one login: the tunnel's id with its key, and
/// what it ran, answered with `answer`.
struct FakeGateway {
    key: PublicKey,
    answer: u32,
    ran: mpsc::UnboundedSender<String>,
}

impl server::Handler for FakeGateway {
    type Error = anyhow::Error;

    async fn auth_publickey_offered(&mut self, user: &str, key: &PublicKey) -> Result<Auth> {
        self.auth_publickey(user, key).await
    }

    async fn auth_publickey(&mut self, user: &str, key: &PublicKey) -> Result<Auth> {
        Ok(if user == TUNNEL && key.key_data() == self.key.key_data() {
            Auth::Accept
        } else {
            Auth::Reject {
                proceed_with_methods: None,
                partial_success: false,
            }
        })
    }

    async fn channel_open_session(
        &mut self,
        _: Channel<Msg>,
        reply: server::ChannelOpenHandle,
        _: &mut Session,
    ) -> Result<()> {
        reply.accept().await;
        Ok(())
    }

    async fn exec_request(
        &mut self,
        id: ChannelId,
        command: &[u8],
        session: &mut Session,
    ) -> Result<()> {
        self.ran.send(String::from_utf8_lossy(command).into())?;
        session.channel_success(id)?;
        session.exit_status_request(id, self.answer)?;
        session.close(id)?;
        Ok(())
    }
}

/// A gateway taking one login on loopback, and the tunnel's record that
/// pins it.
async fn gateway(key: PublicKey, answer: u32) -> Result<(Paired, mpsc::UnboundedReceiver<String>)> {
    gateway_offering(key, answer, russh::Preferred::default()).await
}

/// As [`gateway`], negotiating only what `preferred` lists.
async fn gateway_offering(
    key: PublicKey,
    answer: u32,
    preferred: russh::Preferred,
) -> Result<(Paired, mpsc::UnboundedReceiver<String>)> {
    let host_key = PrivateKey::random(&mut rand::rng(), Algorithm::Ed25519)?;
    let pin = format!("[127.0.0.1]:0 {}", host_key.public_key().to_openssh()?);
    let config = Arc::new(server::Config {
        methods: MethodSet::from(&[MethodKind::PublicKey][..]),
        keys: vec![host_key],
        preferred,
        ..Default::default()
    });
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let port = listener.local_addr()?.port();
    let (ran, seen) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        let (stream, _) = listener.accept().await?;
        let handler = FakeGateway { key, answer, ran };
        server::run_stream(config, stream, handler).await?.await
    });
    let authorized = PrivateKey::random(&mut rand::rng(), Algorithm::Ed25519)?;
    let paired = Paired::new(
        &format!(
            "tunnel_id={TUNNEL}\ngateway_host=127.0.0.1\ngateway_port={port}\nknown_hosts={pin}"
        ),
        authorized.public_key().to_openssh()?,
    )?;
    Ok((paired, seen))
}

#[tokio::test]
async fn says_the_tunnel_was_superseded_logged_in_with_its_own_key() -> Result<()> {
    let key = PrivateKey::random(&mut rand::rng(), Algorithm::Ed25519)?;
    let (paired, mut ran) = gateway(key.public_key().clone(), 0).await?;

    Gateway::new(&paired, key)?.supersede().await?;
    // The gateway's own word for it, which a shipped helper cannot change.
    assert_eq!(ran.recv().await.as_deref(), Some("supersede"));
    Ok(())
}

#[tokio::test]
async fn a_superseded_tunnel_is_not_made_again() -> Result<()> {
    let key = PrivateKey::random(&mut rand::rng(), Algorithm::Ed25519)?;
    let (paired, _ran) = gateway(key.public_key().clone(), 0).await?;
    let gateway = Arc::new(Gateway::new(&paired, key)?);
    gateway.supersede().await?;
    let machine = Machine::new(
        crate::account::Account::current()?,
        PrivateKey::random(&mut rand::rng(), Algorithm::Ed25519)?,
        paired.authorized()?,
        crate::update::Busy::default(),
    );
    let (link, _) = watch::channel(Link::default());

    // The gateway took its one login, so this one drops at once.
    tokio::time::timeout(
        Duration::from_secs(5),
        hold(gateway, Arc::new(machine), link),
    )
    .await
    .context("it kept making the tunnel again")?;
    Ok(())
}

#[tokio::test]
async fn fails_a_supersede_the_gateway_did_not_record() -> Result<()> {
    let key = PrivateKey::random(&mut rand::rng(), Algorithm::Ed25519)?;
    let (paired, _ran) = gateway(key.public_key().clone(), 1).await?;

    assert!(Gateway::new(&paired, key)?.supersede().await.is_err());
    Ok(())
}

#[tokio::test]
async fn refuses_a_gateway_that_offers_only_compression() -> Result<()> {
    let key = PrivateKey::random(&mut rand::rng(), Algorithm::Ed25519)?;
    let compressed = russh::Preferred {
        compression: std::borrow::Cow::Borrowed(&[russh::compression::ZLIB]),
        ..Default::default()
    };
    let (paired, mut ran) = gateway_offering(key.public_key().clone(), 0, compressed).await?;

    assert!(Gateway::new(&paired, key)?.supersede().await.is_err());
    assert!(ran.try_recv().is_err(), "the login went ahead compressed");
    Ok(())
}

#[tokio::test]
async fn fails_under_another_key() -> Result<()> {
    let key = PrivateKey::random(&mut rand::rng(), Algorithm::Ed25519)?;
    let other = PrivateKey::random(&mut rand::rng(), Algorithm::Ed25519)?;
    let (paired, mut ran) = gateway(key.public_key().clone(), 0).await?;

    assert!(Gateway::new(&paired, other)?.supersede().await.is_err());
    assert!(
        ran.try_recv().is_err(),
        "ran something for a login it refused"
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
