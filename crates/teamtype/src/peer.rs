// SPDX-FileCopyrightText: 2024 blinry <mail@blinry.org>
// SPDX-FileCopyrightText: 2024 zormit <nt4u@kpvn.de>
// SPDX-FileCopyrightText: 2026 Caleb Maclennan <caleb@alerque.com>
//
// SPDX-License-Identifier: AGPL-3.0-or-later

//! This module provides a [`ConnectionManager`], which can be used to connect to other daemons.

use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
#[cfg(unix)]
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::time::Duration;

use anyhow::bail;
use anyhow::{Context, Result};
use async_trait::async_trait;
use futures::StreamExt;
use iroh::discovery::Discovery;
use iroh::discovery::dns::DnsDiscovery;
use iroh::discovery::pkarr::{PkarrPublisher, PkarrResolver};
use iroh::endpoint::{Connection as IrohEndpointConnection, RecvStream, RelayMode, SendStream};
use iroh::{Endpoint, NodeAddr, PublicKey, RelayMap, RelayUrl, SecretKey};
use postcard::{from_bytes, to_allocvec};
use rand::rngs::OsRng;
use tokio::sync::{mpsc, oneshot};
use tokio::time::sleep;
use tracing::{debug, info, warn};
use url::Url;

use self::sync::{Connection, PeerMessage, SyncActor};
use crate::config::{self, AppConfig};
use crate::daemon::DocumentActorHandle;
use crate::durable::atomic_write;

mod sync;

const ALPN: &[u8] = b"/teamtype/0";
const ROUTE: &str = ".teamtype/peer-route-v1";
const PORTS: &str = ".teamtype/udp-ports-v1";

fn cached<T: serde::de::DeserializeOwned>(path: &Path) -> Option<T> {
    let metadata = path.symlink_metadata().ok()?;
    if !metadata.is_file() || metadata.len() > 65536 {
        return None;
    }
    serde_json::from_slice(&fs::read(path).ok()?).ok()
}

fn save_hint(path: &Path, value: &impl serde::Serialize) {
    if let Ok(data) = serde_json::to_vec(value)
        && let Err(error) = atomic_write(path, &data)
    {
        debug!("Could not persist connection hint: {error}");
    }
}

struct SecretAddress {
    node_addr: NodeAddr,
    passphrase: SecretKey,
}

impl FromStr for SecretAddress {
    type Err = anyhow::Error;

    fn from_str(s: &str) -> Result<Self> {
        let parts: Vec<&str> = s.split('#').collect();
        if parts.len() != 2 {
            bail!("Peer string must have format <node_id>#<passphrase>");
        }

        let node_addr = PublicKey::from_str(parts[0])?.into();
        let passphrase = SecretKey::from_str(parts[1])?;

        Ok(Self {
            node_addr,
            passphrase,
        })
    }
}

enum PeerAuth {
    MyPassphrase(SecretKey),
    YourPassphrase(SecretKey),
}

pub struct ConnectionManager {
    message_tx: mpsc::Sender<EndpointMessage>,
    secret_address: String,
}

impl ConnectionManager {
    pub async fn new(
        app_config: &AppConfig,
        document_handle: DocumentActorHandle,
        base_dir: &Path,
    ) -> Result<Self> {
        let (message_tx, message_rx) = mpsc::channel(1);

        let (endpoint, my_passphrase) = Self::build_endpoint(app_config, base_dir).await?;

        // Older peers resolve only DNS and exit on the first failed lookup.
        // Report publication separately so local editors and LAN peers can
        // start immediately even when the public discovery service is down.
        if app_config.is_host() && app_config.emit_secret_address {
            let dns = app_config
                .iroh_dns_domain
                .clone()
                .map_or_else(DnsDiscovery::n0_dns, DnsDiscovery::new);
            info!("Checking share address via DNS.");
            tokio::spawn(Self::check_publication(endpoint.clone(), dns));
        }

        let secret_address = format!("{}#{}", endpoint.node_id(), my_passphrase);

        let mut actor = EndpointActor::new(
            endpoint,
            message_rx,
            message_tx.clone(),
            document_handle,
            my_passphrase,
            base_dir.join(ROUTE),
        );

        tokio::spawn(async move { actor.run().await });

        Ok(Self {
            message_tx,
            secret_address,
        })
    }

    #[must_use]
    pub fn secret_address(&self) -> &str {
        &self.secret_address
    }

    async fn check_publication(endpoint: Endpoint, dns: DnsDiscovery) {
        let check = async {
            // Allow the publisher to submit the initial record before a
            // lookup can populate the resolver's negative cache.
            sleep(Duration::from_secs(2)).await;
            loop {
                let Some(mut results) = dns.resolve(endpoint.clone(), endpoint.node_id()) else {
                    return false;
                };
                if let Some(Ok(item)) = results.next().await
                    && let Ok(local) = endpoint.node_addr().await
                {
                    let published = item.into_node_addr();
                    if (local.relay_url.is_some() && published.relay_url == local.relay_url)
                        || !published
                            .direct_addresses
                            .is_disjoint(&local.direct_addresses)
                    {
                        return true;
                    }
                }
                sleep(Duration::from_secs(2)).await;
            }
        };
        if matches!(
            tokio::time::timeout(Duration::from_secs(14), check).await,
            Ok(true)
        ) {
            info!("Share address confirmed via DNS.");
        } else {
            info!("Share address unconfirmed via DNS. Older clients may need to retry.");
        }
    }

    pub async fn connect(&self, secret_address: String) -> Result<()> {
        let (response_tx, response_rx) = oneshot::channel();

        self.message_tx
            .send(EndpointMessage::Connect {
                secret_address: SecretAddress::from_str(&secret_address)?,
                response_tx: Some(response_tx),
                previous_attempts: 0,
            })
            .await
            .expect("EndpointActor task has been killed");

        response_rx.await??;

        Ok(())
    }

    // A previously joined project has a local history. Reconnect in the
    // background so discovery outages cannot shut down offline editing.
    pub(crate) async fn resume(&self, address: &str) -> Result<()> {
        self.message_tx
            .send(EndpointMessage::Connect {
                secret_address: SecretAddress::from_str(address)?,
                response_tx: None,
                previous_attempts: 0,
            })
            .await
            .map_err(|_| anyhow::anyhow!("Peer task stopped"))
    }

    async fn build_endpoint(
        app_config: &AppConfig,
        base_dir: &Path,
    ) -> Result<(Endpoint, SecretKey)> {
        let (secret_key, my_passphrase) = Self::get_keypair(base_dir);
        let local_id = secret_key.public();

        let mut builder = Endpoint::builder()
            .secret_key(secret_key)
            .alpns(vec![ALPN.to_vec()]);

        // Reuse the port that other nodes learned. Iroh falls back to a free
        // port if it has since been taken by another application.
        if let Some((id, v4, v6)) = cached::<(PublicKey, u16, u16)>(&base_dir.join(PORTS))
            && id == local_id
        {
            builder = builder
                .bind_addr_v4(std::net::SocketAddrV4::new(
                    std::net::Ipv4Addr::UNSPECIFIED,
                    v4,
                ))
                .bind_addr_v6(std::net::SocketAddrV6::new(
                    std::net::Ipv6Addr::UNSPECIFIED,
                    v6,
                    0,
                    0,
                ));
        }
        if let Some(config::Peer::SecretAddress(ref address)) = app_config.peer
            && let Some(route) = cached::<NodeAddr>(&base_dir.join(ROUTE))
            && route.node_id == SecretAddress::from_str(address)?.node_addr.node_id
        {
            builder = builder.known_nodes(vec![route]);
        }

        if let Some(iroh_relay) = &app_config.iroh_relay {
            let relay_url = RelayUrl::from_str(iroh_relay)?;
            let relay_map = RelayMap::from(relay_url);
            builder = builder.relay_mode(RelayMode::Custom(relay_map));
        }

        if let Some(iroh_dns_domain) = &app_config.iroh_dns_domain {
            let iroh_dns_domain_clone = iroh_dns_domain.clone();
            builder =
                builder.add_discovery(move |_| Some(DnsDiscovery::new(iroh_dns_domain_clone)));
        } else {
            builder = builder.add_discovery(move |_| Some(DnsDiscovery::n0_dns()));
        }

        if let Some(iroh_pkarr_relay) = &app_config.iroh_pkarr_relay {
            let iroh_pkarr_relay_url = Url::parse(iroh_pkarr_relay)?;
            let resolver = PkarrResolver::new(iroh_pkarr_relay_url.clone());
            builder = builder
                .add_discovery(move |_| Some(resolver))
                .add_discovery(|secret_key| {
                    Some(PkarrPublisher::new(
                        secret_key.clone(),
                        iroh_pkarr_relay_url,
                    ))
                });
        } else {
            builder = builder
                .add_discovery(|secret_key| Some(PkarrPublisher::n0_dns(secret_key.clone())));
            if app_config.iroh_dns_domain.is_none() {
                builder = builder.add_discovery(|_| Some(PkarrResolver::n0_dns()));
                if std::env::var("TEAMTYPE_LOCAL_DISCOVERY").as_deref() != Ok("0") {
                    builder = builder.discovery_local_network();
                }
            }
        }

        let endpoint = builder.bind().await?;
        let (v4, v6) = endpoint.bound_sockets();
        save_hint(
            &base_dir.join(PORTS),
            &(local_id, v4.port(), v6.map_or(0, |a| a.port())),
        );

        Ok((endpoint, my_passphrase))
    }

    fn get_keypair(base_dir: &Path) -> (SecretKey, SecretKey) {
        let keyfile = base_dir.join(".teamtype").join("key");
        if keyfile.exists() {
            let metadata =
                fs::metadata(&keyfile).expect("Expected to have access to metadata of the keyfile");

            #[cfg(unix)]
            assert!(
                metadata.permissions().mode() == 0o100_600,
                "For security reasons, please make sure to set the key file to user-readable only (set the permissions to 600)."
            );

            assert!(
                metadata.len() == 64,
                "Your keyfile is not 64 bytes long. This is a sign that it was created by a Teamtype version older than 0.7.0, which is not compatible. Please remove .teamtype/key, and try again."
            );

            debug!("Re-using existing keypair.");
            let mut file = File::open(keyfile).expect("Failed to open key file");

            let mut secret_key = [0; 32];
            file.read_exact(&mut secret_key)
                .expect("Failed to read from key file");

            let mut passphrase = [0; 32];
            file.read_exact(&mut passphrase)
                .expect("Failed to read from key file");

            (
                SecretKey::from_bytes(&secret_key),
                SecretKey::from_bytes(&passphrase),
            )
        } else {
            debug!("Generating new keypair.");
            let secret_key = SecretKey::generate(OsRng);
            let passphrase = SecretKey::generate(OsRng);

            let mut options = OpenOptions::new();
            #[cfg(unix)]
            options.mode(0o600);
            let mut file = options
                .create_new(true)
                .write(true)
                .open(keyfile)
                .expect("Should have been able to create key file that did not exist before");

            file.write_all(&secret_key.to_bytes())
                .expect("Failed to write to key file");
            file.write_all(&passphrase.to_bytes())
                .expect("Failed to write to key file");
            file.sync_all().expect("Failed to flush key file");

            (secret_key, passphrase)
        }
    }
}

enum EndpointMessage {
    // Instruct the endpoint to connect to a new peer.
    Connect {
        // All information we need to connect to another peer.
        secret_address: SecretAddress,
        // On connection success, this channel will be pinged.
        // Used for the initial connection, where we want to fail if connecting fails.
        response_tx: Option<oneshot::Sender<Result<()>>>,
        // How many times have we already attempted to connect?
        previous_attempts: usize,
    },
}

// Owns the Iroh endpoint, accepts incoming connections, and can be instructed to connect to
// another daemon.
struct EndpointActor {
    endpoint: Endpoint,
    message_rx: mpsc::Receiver<EndpointMessage>,
    message_tx: mpsc::Sender<EndpointMessage>,
    document_handle: DocumentActorHandle,
    my_passphrase: SecretKey,
    route: PathBuf,
}

impl EndpointActor {
    fn new(
        endpoint: Endpoint,
        message_rx: mpsc::Receiver<EndpointMessage>,
        message_tx: mpsc::Sender<EndpointMessage>,
        document_handle: DocumentActorHandle,
        my_passphrase: SecretKey,
        route: PathBuf,
    ) -> Self {
        Self {
            endpoint,
            message_rx,
            message_tx,
            document_handle,
            my_passphrase,
            route,
        }
    }

    async fn handle_message(&self, message: EndpointMessage) -> Result<()> {
        match message {
            EndpointMessage::Connect {
                secret_address,
                response_tx,
                previous_attempts,
            } => {
                let node_addr = secret_address.node_addr.clone();
                let connect_result = tokio::time::timeout(
                    Duration::from_secs(12),
                    self.endpoint.connect(node_addr, ALPN),
                )
                .await
                .context("Peer connection attempt timed out")
                .and_then(|r| r);
                let conn = match connect_result {
                    Ok(conn) => conn,
                    Err(err) => {
                        let sender = self.message_tx.clone();
                        if let Some(reply) = response_tx {
                            // A new share can be listening before the discovery
                            // service has published its address. Returning the first
                            // error would shut down the join process and its retry task.
                            if previous_attempts >= 3 || reply.is_closed() {
                                let _ = reply.send(Err(err));
                            } else {
                                let delay = Duration::from_secs(2 << previous_attempts);
                                warn!("Initial peer connection failed. Retrying in {delay:?}.");
                                tokio::spawn(async move {
                                    sleep(delay).await;
                                    if !reply.is_closed() {
                                        let _ = sender
                                            .send(EndpointMessage::Connect {
                                                secret_address,
                                                response_tx: Some(reply),
                                                previous_attempts: previous_attempts + 1,
                                            })
                                            .await;
                                    }
                                });
                            }
                        } else {
                            tokio::spawn(Self::reconnect(
                                sender,
                                secret_address,
                                previous_attempts,
                            ));
                        }
                        return Ok(());
                    }
                };

                if let Some(info) = self.endpoint.remote_info(secret_address.node_addr.node_id) {
                    let addr = NodeAddr::from(info);
                    if !addr.is_empty() {
                        save_hint(&self.route, &addr);
                    }
                }
                info!(
                    "Connected to peer: {}",
                    conn.remote_node_id()
                        .expect("Connection should have a node ID")
                );

                if let Some(response_tx) = response_tx {
                    let _ = response_tx.send(Ok(()));
                }

                let document_handle_clone = self.document_handle.clone();
                let message_tx_clone = self.message_tx.clone();
                tokio::spawn(async move {
                    if let Err(err) = Self::handle_peer(
                        document_handle_clone,
                        conn,
                        PeerAuth::YourPassphrase(secret_address.passphrase.clone()),
                    )
                    .await
                    {
                        debug!("Error while handling a peer: {:?}", err);
                    }
                    Self::reconnect(message_tx_clone, secret_address, 0)
                        .await
                        .expect("Failed to initiate reconnection");
                });
            }
        }
        Ok(())
    }

    async fn reconnect(
        message_tx: mpsc::Sender<EndpointMessage>,
        secret_address: SecretAddress,
        previous_attempts: usize,
    ) -> Result<()> {
        // Only log at "info" level if this is the first reconnection attempt.
        if previous_attempts == 0 {
            info!(
                "Connection to peer {} lost, will keep trying to reconnect...",
                secret_address.node_addr.node_id
            );
        } else {
            sleep(Duration::from_secs(10)).await;
            debug!(
                "Making another attempt to connect to peer {}...",
                secret_address.node_addr.node_id
            );
        }
        // We don't need to be notified, so we don't need to use the response channel.
        message_tx
            .send(EndpointMessage::Connect {
                secret_address,
                response_tx: None,
                previous_attempts: previous_attempts + 1,
            })
            .await?;
        Ok(())
    }

    async fn run(&mut self) {
        loop {
            tokio::select! {
                maybe_incoming = self.endpoint.accept() => {
                    match maybe_incoming {
                        Some(incoming) => {
                            match incoming.await {
                                Ok(conn) => {
                                    self.handle_incoming_connection(conn);
                                }
                                Err(err) => {
                                    debug!("Error while accepting peer connection: {err}");
                                }
                            }
                        }
                        None => {
                            // Endpoint was closed. Let's shut down.
                            break
                        }
                    }
                }
                maybe_message = self.message_rx.recv() => {
                    match maybe_message {
                        Some(message) => {
                            self.handle_message(message).await.expect("Failed to handle endpoint message");
                        }
                        None => {
                            // Our message channel was closed? Let's shut down.
                            break
                        }
                    }
                }
            }
        }
    }

    fn handle_incoming_connection(&self, conn: IrohEndpointConnection) {
        let node_id = conn
            .remote_node_id()
            .expect("Connection should have a node ID");

        info!("Peer connected: {}", &node_id);

        let my_passphrase_clone = self.my_passphrase.clone();
        let document_handle_clone = self.document_handle.clone();
        tokio::spawn(async move {
            if let Err(err) = Self::handle_peer(
                document_handle_clone,
                conn,
                PeerAuth::MyPassphrase(my_passphrase_clone),
            )
            .await
            {
                warn!("Incoming connection failed: {err}");
            }

            info!("Peer disconnected: {node_id}",);
        });
    }

    async fn handle_peer(
        document_handle: DocumentActorHandle,
        conn: IrohEndpointConnection,
        auth: PeerAuth,
    ) -> Result<()> {
        let stream = PeerMessageStream::new(conn, auth).await?;
        let syncer = SyncActor::new(document_handle, Box::new(stream));
        syncer.run().await
    }
}

// Sends/receives PeerMessages through an Iroh connection.
struct PeerMessageStream {
    send: SendStream,
    message_rx: mpsc::Receiver<Result<PeerMessage>>,
}

impl PeerMessageStream {
    async fn new(conn: IrohEndpointConnection, auth: PeerAuth) -> Result<Self> {
        let (send, receive) = match auth {
            PeerAuth::YourPassphrase(passphrase) => {
                let (mut send, recv) = conn.open_bi().await?;

                send.write_all(&passphrase.to_bytes()).await?;

                (send, recv)
            }
            PeerAuth::MyPassphrase(passphrase) => {
                let (send, mut recv) = conn.accept_bi().await?;

                let mut received_passphrase = [0; 32];
                recv.read_exact(&mut received_passphrase).await?;

                // Guard against timing attacks.
                if !constant_time_eq::constant_time_eq(&received_passphrase, &passphrase.to_bytes())
                {
                    bail!("Peer provided incorrect passphrase.");
                }

                (send, recv)
            }
        };

        let (message_tx, message_rx) = mpsc::channel(1);

        tokio::spawn(async move {
            let _ = Self::read_loop(receive, message_tx).await;
        });

        Ok(Self { send, message_rx })
    }

    async fn read_loop(
        mut receive: RecvStream,
        message_tx: mpsc::Sender<Result<PeerMessage>>,
    ) -> Result<()> {
        loop {
            let result = Self::read_next(&mut receive).await;

            message_tx.send(result).await?;
        }
    }

    async fn read_next(receive: &mut RecvStream) -> Result<PeerMessage> {
        let mut message_len_buf = [0; 4];
        receive.read_exact(&mut message_len_buf).await?;
        let byte_count = u32::from_be_bytes(message_len_buf);

        let mut bytes = vec![0; byte_count as usize];
        receive.read_exact(&mut bytes).await?;
        from_bytes(&bytes).context("Failed to convert bytes to PeerMessage")
    }
}

#[async_trait]
impl Connection<PeerMessage> for PeerMessageStream {
    async fn send(&mut self, message: PeerMessage) -> Result<()> {
        let bytes: Vec<u8> =
            to_allocvec(&message).context("Failed to convert PeerMessage to bytes")?;
        let byte_count =
            u32::try_from(bytes.len()).expect("Converting a length to u32 should work");

        self.send.write_all(&byte_count.to_be_bytes()).await?;
        self.send.write_all(&bytes).await?;

        Ok(())
    }

    async fn next(&mut self) -> Result<PeerMessage> {
        self.message_rx
            .recv()
            .await
            .context("Failed to await next peer message")?
    }
}
