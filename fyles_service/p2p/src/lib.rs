use std::{error::Error, sync::Arc};

use command::{DataCommand, LoopCommand, P2pCommand};

use async_trait::async_trait;
use crypto::ContactKeys;
#[cfg(feature = "debug-server")]
use erased_serde::Serialize;
use fyles_core::core::brain::action::BrainAction;
use fyles_core::core::brain::types::{
    ContactShareChallenge, SelfContactInviteChallenge, SignedContactShare,
};
use fyles_core::library::util::error_handling::{AutoMapError, ToArcedDynError};
use fyles_core::library::util::util::TimeoutLock;
use libp2p::identity::Keypair;
use libp2p::{Swarm, identity};
use tokio::sync::mpsc::{self, Receiver, Sender};
use tokio::sync::{Mutex, oneshot};
use tokio_util::sync::CancellationToken;
use tracing::{error, info, instrument};

use fyles_core::core::domain_models::{ContactId, FylesId, PeerIdWrapper};
use fyles_core::core::listen::{ListenFailure, ListenPort};
use fyles_core::core::sync::{DocKind, SyncRequest};

use fyles_core::core::p2p::{
    FileToSend, KeypairGenerationError, NetworkNode, NodeConfig, NodeStatusInfo, P2pError,
    P2pResult, Runnable,
};

use crate::behaviour::LocalNetworkBehaviour;
#[cfg(feature = "debug-server")]
use crate::debug::DebugBlob;
use crate::event_loop::AsyncEventLoopSender;
use crate::event_loop::filerequest::file_tracker::{CoreFileTracker, FileTracker};
use crate::event_loop::{AsyncEventLoopReceiver, LocalNetworkSwarm};
use crate::event_loop::{EventLoopError, LocalEventLoop};
use crate::types::Unwrap;
use crate::utils::{encode_keypair, extract_peer_id};

pub mod behaviour;
pub mod command;
pub mod constants;
mod data_structures;
#[cfg(feature = "debug-server")]
pub mod debug;
pub mod event_loop;
pub mod file_encryptor;
mod file_reader;
pub mod file_stream;
pub mod send_receive_traits;
pub mod sessions;
pub mod source;
pub mod types;
pub mod utils;

#[cfg(test)]
pub mod tests;

const CHUNK_SIZE: usize = 512 * 1024;
type Chunk = Box<[u8; CHUNK_SIZE]>;
fn chunk() -> Chunk {
    Box::new([0; CHUNK_SIZE])
}

pub struct PreparedEventLoopArgs<T: FileTracker> {
    pub p2p_command_receiver: Receiver<P2pCommand>,
    pub brain_action_sender: Sender<BrainAction>,
    pub shutdown: CancellationToken,
    /// only set in test configurations
    inner_async_event_loop_receiver: Option<AsyncEventLoopReceiver<T>>,
}

impl<T: FileTracker> PreparedEventLoopArgs<T> {
    pub fn new(
        p2p_command_receiver: Receiver<P2pCommand>,
        brain_action_sender: Sender<BrainAction>,
        shutdown: CancellationToken,
        inner_async_event_loop_receiver: Option<AsyncEventLoopReceiver<T>>,
    ) -> Self {
        Self {
            p2p_command_receiver,
            brain_action_sender,
            shutdown,
            inner_async_event_loop_receiver,
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn get_inner_async_event_loop_receiver(self) -> Option<AsyncEventLoopReceiver<T>> {
        self.inner_async_event_loop_receiver
    }
}

pub type SwarmFactory<T = Swarm<LocalNetworkBehaviour>> = Arc<
    dyn Fn(Keypair, &[u8]) -> Result<T, Arc<dyn std::error::Error + std::marker::Send + Sync>>
        + Send
        + Sync,
>;

#[cfg(any(test, feature = "test-support"))]
pub type TestSwarmFactory<T = Swarm<LocalNetworkBehaviour>> =
    Arc<dyn Fn() -> Result<T, Arc<dyn std::error::Error + std::marker::Send + Sync>> + Send + Sync>;

pub trait EventLoop {}

/// While the p2p node runs in one thread and isn't Send + Sync, the client
/// can be cloned and sent across threads, allowing for asynchronous communication
#[derive(Clone)]
pub struct P2pClient<T: FileTracker + 'static, S: LocalNetworkSwarm + 'static> {
    command_sender: Sender<P2pCommand>,
    pub prepared_event_loop_args: Arc<Mutex<Option<PreparedEventLoopArgs<T>>>>,
    pub swarm_factory: SwarmFactory<S>,
    #[cfg(any(test, feature = "test-support"))]
    pub inner_async_event_sender: AsyncEventLoopSender<T>,
}

impl<T: FileTracker + 'static, S: LocalNetworkSwarm + 'static> P2pClient<T, S> {
    pub fn new_external(
        command_sender: Sender<P2pCommand>,
        prepared_event_loop_args: Arc<Mutex<Option<PreparedEventLoopArgs<T>>>>,
        swarm_factory: SwarmFactory<S>,
        inner_async_event_sender: Option<AsyncEventLoopSender<T>>,
    ) -> Self {
        #[cfg(not(any(test, feature = "test-support")))]
        let _ = inner_async_event_sender;

        Self {
            command_sender,
            prepared_event_loop_args,
            swarm_factory,
            #[cfg(any(test, feature = "test-support"))]
            inner_async_event_sender: inner_async_event_sender.expect(
                "inner_async_event_sender must be provided in test or test-support configuration",
            ),
        }
    }
}

impl P2pClient<CoreFileTracker, Swarm<LocalNetworkBehaviour>> {
    pub async fn new(
        brain_action_sender: Sender<BrainAction>,
        shutdown: CancellationToken,
        swarm_factory: SwarmFactory<Swarm<LocalNetworkBehaviour>>,
    ) -> Result<Self, EventLoopError> {
        info!("Setup: Creating new P2P node");
        let (sender, p2p_command_receiver) = mpsc::channel(1);
        #[cfg(any(test, feature = "test-support"))]
        let (inner_async_event_sender, inner_async_event_loop_receiver) = mpsc::unbounded_channel();
        Ok(Self {
            command_sender: sender,
            prepared_event_loop_args: Arc::new(Mutex::new(Some(PreparedEventLoopArgs {
                p2p_command_receiver,
                brain_action_sender,
                shutdown,
                #[cfg(any(test, feature = "test-support"))]
                inner_async_event_loop_receiver: Some(inner_async_event_loop_receiver),
                #[cfg(not(any(test, feature = "test-support")))]
                inner_async_event_loop_receiver: None,
            }))),
            swarm_factory,
            #[cfg(any(test, feature = "test-support"))]
            inner_async_event_sender,
        })
    }
}

impl<T: FileTracker + 'static, S: LocalNetworkSwarm + 'static> P2pClient<T, S> {
    pub fn get_channel() -> (
        tokio::sync::mpsc::Sender<P2pCommand>,
        tokio::sync::mpsc::Receiver<P2pCommand>,
    ) {
        tokio::sync::mpsc::channel(16)
    }
}

#[async_trait]
impl Runnable for P2pClient<CoreFileTracker, Swarm<LocalNetworkBehaviour>> {
    #[instrument(skip_all, level = "trace")]
    async fn run(&self) {
        match self.prepared_event_loop_args.timeout_lock().await.take() {
            Some(PreparedEventLoopArgs {
                p2p_command_receiver,
                brain_action_sender,
                shutdown,
                inner_async_event_loop_receiver,
            }) => {
                #[cfg(not(any(test, feature = "test-support")))]
                let _ = inner_async_event_loop_receiver;

                // Need to allocate future in order to reduce stack usage
                Box::pin(
                    LocalEventLoop::new(
                        p2p_command_receiver,
                        brain_action_sender,
                        shutdown,
                        self.swarm_factory.clone(),
                        #[cfg(any(test, feature = "test-support"))]
                        inner_async_event_loop_receiver
                            .expect("Inner event loop receiver to be present in test config"),
                    )
                    .await
                    .expect("Event loop to be created")
                    .run(),
                )
                .await
                .expect("Event loop to run");
            }
            None => {
                error!("Trying to run an already running P2pClient");
            }
        }
    }
}

#[async_trait]
impl<T: FileTracker + 'static, S: LocalNetworkSwarm + 'static> NetworkNode for P2pClient<T, S> {
    fn display_keypair(
        &self,
        keypair: &Vec<u8>,
    ) -> Result<String, Box<dyn Error + std::marker::Send + Sync + 'static>> {
        extract_peer_id(keypair).auto_map_err()
    }

    #[instrument(skip_all, level = "info")]
    async fn send_files(&self, files_to_send: Vec<FileToSend>) -> P2pResult<()> {
        let (sender, receiver) = oneshot::channel();
        for file_to_send in &files_to_send {
            info!(
                "Client: Sending file {:?} with pending file id {} to peer: {}",
                file_to_send.file_path, file_to_send.id, file_to_send.peer_id
            );
        }
        self.command_sender
            .send(
                DataCommand::SendFiles {
                    files_to_send,
                    sender,
                }
                .into(),
            )
            .await
            .map_err(|e| P2pError::InternalCommunicationError {
                msg: "Could not instruct node to send file".into(),
                source: Arc::new(e),
            })?;
        receiver.await.to_arced_dyn_err()?.auto_map_err()
    }

    async fn initial_files_to_send(&self, files: Vec<FileToSend>) -> P2pResult<()> {
        let (sender, receiver) = oneshot::channel();
        self.command_sender
            .send(
                DataCommand::InitialFilesToSend {
                    files_to_send: files,
                    sender,
                }
                .into(),
            )
            .await
            .map_err(|e| P2pError::InternalCommunicationError {
                msg: "Could not instruct node to send file".into(),
                source: Arc::new(e),
            })?;
        receiver.await.to_arced_dyn_err()?.auto_map_err()
    }

    async fn get_node_info(&self) -> P2pResult<NodeStatusInfo> {
        info!("Client: Getting node info");
        let (response_sender, receiver) = oneshot::channel();
        self.command_sender
            .send(
                DataCommand::GetNodeInfo {
                    sender: response_sender,
                }
                .into(),
            )
            .await
            .to_arced_dyn_err()?;

        receiver.await.to_arced_dyn_err().auto_map_err()
    }

    async fn cancel_file(&self, file_id: FylesId) -> P2pResult<bool> {
        let (sender, receiver) = oneshot::channel();
        info!("Client: Cancelling file {}", file_id);
        self.command_sender
            .send(DataCommand::CancelFile { file_id, sender }.into())
            .await
            .map_err(|e| P2pError::InternalCommunicationError {
                msg: "Could not instruct node to cancel file".into(),
                source: Arc::new(e),
            })?;
        receiver.await.to_arced_dyn_err()?.auto_map_err()
    }

    async fn cancel_files_for_remote_filerequest(
        &self,
        target_filerequest_id: FylesId,
        peer_id: PeerIdWrapper,
    ) -> P2pResult<bool> {
        let (sender, receiver) = oneshot::channel();
        info!(
            "Client: Cancelling files for remote filerequest {}",
            target_filerequest_id
        );
        self.command_sender
            .send(
                DataCommand::CancelFilesForRemoteFilerequest {
                    peer_id: peer_id.unwrap_thing(),
                    target_filerequest_id,
                    sender,
                }
                .into(),
            )
            .await
            .map_err(|e| P2pError::InternalCommunicationError {
                msg: "Could not instruct node to cancel file".into(),
                source: Arc::new(e),
            })?;
        receiver.await.to_arced_dyn_err()?.auto_map_err()
    }

    fn generate_keypair(&self) -> Result<Vec<u8>, KeypairGenerationError> {
        let keypair = identity::Keypair::generate_ed25519();
        encode_keypair(&keypair).map_err(|_| KeypairGenerationError::SerializationError)
    }

    async fn update_identity(&self, contact_id: ContactId, keys: ContactKeys) {
        info!("Client: Updating identity for contact {}", contact_id);
        self.command_sender
            .send(DataCommand::UpdateIdentity { contact_id, keys }.into())
            .await
            .expect("Command receiver not to be dropped.");
    }

    async fn use_self_contact_invite(
        &self,
        invite_code: SelfContactInviteChallenge,
        peer_id: PeerIdWrapper,
    ) -> () {
        info!("Client: Using self contact invite");
        let command = DataCommand::UseSelfContactInviteChallenge {
            invite_code,
            peer_id,
        };
        self.command_sender
            .send(command.into())
            .await
            .expect("Command receiver not to be dropped.");
    }

    async fn use_contact_share_challenge(
        &self,
        share_code: ContactShareChallenge,
        own_share: Option<SignedContactShare>,
        peer_id: PeerIdWrapper,
    ) -> () {
        info!("Client: Using contact share code");
        let command = DataCommand::UseContactShareChallenge {
            share_code,
            own_share,
            peer_id,
        };
        self.command_sender
            .send(command.into())
            .await
            .expect("Command receiver not to be dropped.");
    }

    async fn send_sync_message(&self, peer_id: PeerIdWrapper, wire: SyncRequest) {
        let command = DataCommand::SendSyncMessage { peer_id, wire };
        self.command_sender
            .send(command.into())
            .await
            .expect("Command receiver not to be dropped.");
    }

    async fn fetch_contact_keys(&self, peer_id: PeerIdWrapper, contact_ids: Vec<ContactId>) {
        let command = DataCommand::FetchContactKeys {
            peer_id,
            contact_ids,
        };
        self.command_sender
            .send(command.into())
            .await
            .expect("Command receiver not to be dropped.");
    }

    async fn probe_peer(&self, peer_id: PeerIdWrapper) -> bool {
        let (reply, reachable) = oneshot::channel();
        self.command_sender
            .send(DataCommand::ProbePeer { peer_id, reply }.into())
            .await
            .expect("Command receiver not to be dropped.");
        reachable.await.unwrap_or(false)
    }

    async fn discard_session(&self, peer_id: PeerIdWrapper) {
        self.command_sender
            .send(DataCommand::DiscardSession { peer_id }.into())
            .await
            .expect("Command receiver not to be dropped.");
    }

    async fn trigger_interactions_with_visible_peers(&self) {
        self.command_sender
            .send(LoopCommand::TriggerVisiblePeerInteractions.into())
            .await
            .expect("Command receiver not to be dropped.");
    }

    async fn sync_docs_with_reachable(&self, devices: Vec<PeerIdWrapper>, kind: DocKind) {
        self.command_sender
            .send(DataCommand::SyncDocsWithReachable { devices, kind }.into())
            .await
            .expect("Command receiver not to be dropped.");
    }

    async fn restart(&self, config: NodeConfig) {
        self.command_sender
            .send(LoopCommand::Restart(config).into())
            .await
            .expect("Command receiver not to be dropped.");
    }

    async fn listen_on_port(&self, port: ListenPort) -> Result<(), ListenFailure> {
        let (reply, outcome) = oneshot::channel();
        self.command_sender
            .send(LoopCommand::ListenOnPort { port, reply }.into())
            .await
            .map_err(|_| ListenFailure::Other("the network node has stopped".into()))?;
        outcome
            .await
            .map_err(|_| ListenFailure::Other("the network node has stopped".into()))?
    }

    #[cfg(feature = "debug-server")]
    async fn get_debug_blob(&self) -> Box<dyn Serialize + Send> {
        let (swarm_sender, swarm_receiver) = oneshot::channel();
        let (file_tracker_sender, file_tracker_receiver) = oneshot::channel();

        self.command_sender
            .send(
                LoopCommand::GetDebugBlob {
                    sender: swarm_sender,
                }
                .into(),
            )
            .await
            .expect("Command receiver not to be dropped.");
        self.command_sender
            .send(
                DataCommand::GetDebugBlob {
                    sender: file_tracker_sender,
                }
                .into(),
            )
            .await
            .expect("Command receiver not to be dropped.");

        let (swarm, file_tracker) = tokio::join!(swarm_receiver, file_tracker_receiver);

        Box::new(DebugBlob {
            swarm: swarm.expect("Sender not to be dropped"),
            file_tracker: file_tracker.expect("Sender not to be dropped"),
        })
    }
}

#[cfg(test)]
mod test {
    use libp2p::identity;

    #[test]
    fn test_generate_encode_decode_does_not_error() {
        let keypair = identity::Keypair::generate_ed25519();
        let key_bytes = keypair.clone().to_protobuf_encoding().unwrap();
        let restored_keypair =
            identity::Keypair::from_protobuf_encoding(&key_bytes).expect("Keypair to be restored");
        assert_eq!(
            keypair.public().to_peer_id().to_base58(),
            restored_keypair.public().to_peer_id().to_base58()
        );
    }

    /// A node's keypair is stored in this encoding, written by libp2p-identity 0.2. Every later
    /// version must read it to the same PeerId, or existing devices would appear as new peers.
    #[test]
    fn a_stored_keypair_keeps_its_peer_id() {
        let stored = "080112400707070707070707070707070707070707070707070707070707070707070707\
                      ea4a6c63e29c520abef5507b132ec5f9954776aebebe7b92421eea691446d22c";
        let stored: Vec<u8> = (0..stored.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&stored[i..i + 2], 16).unwrap())
            .collect();
        let keypair = identity::Keypair::from_protobuf_encoding(&stored).unwrap();
        assert_eq!(
            keypair.public().to_peer_id().to_base58(),
            "12D3KooWRawPbxPtP1eZaJpumGnyWX2DcUyd3RQnydr3eAto4Az7"
        );
        assert_eq!(keypair.to_protobuf_encoding().unwrap(), stored);
    }

    #[test]
    fn test_generate_encode_decode_from_bytes_does_not_error() {
        let keypair = identity::Keypair::generate_ed25519();
        let key_bytes = keypair.clone().try_into_ed25519().unwrap().to_bytes();

        let private_key_bytes: [u8; 32] = key_bytes[..32].try_into().unwrap();

        let restored_keypair = identity::Keypair::ed25519_from_bytes(private_key_bytes)
            .expect("Keypair to be restored");

        assert_eq!(
            keypair.public().to_peer_id().to_base58(),
            restored_keypair.public().to_peer_id().to_base58()
        );
    }
}
