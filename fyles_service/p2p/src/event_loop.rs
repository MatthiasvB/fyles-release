use async_trait::async_trait;
use crypto::session::Session as CryptoSession;
use crypto::{ContactKeys, DeSerCryptError, SerCryptError};
use fyles_core::core::brain::types::{
    ContactShareChallenge, ContactShareRedemption, PubkeyFetchRequest, PubkeyFetchResponse,
    SelfContactInviteChallenge, SignedContactShare,
};
use fyles_core::core::sync::{SyncRequest, SyncResponse};
use libp2p::{Swarm, TransportError, identity::Keypair, noise, swarm::DialError, tcp, yamux};
use std::collections::HashSet;
use std::sync::Arc;
use std::{collections::HashMap, error::Error, io, time::SystemTime};
use thiserror::Error;
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, Level, Span, debug, error, info, instrument, span, trace, warn};

#[cfg(feature = "debug-server")]
use crate::debug::NoContent;
use crate::types::{Unwrap, Wrap};
use libp2p::{
    Multiaddr, PeerId, core::transport::ListenerId, multiaddr::Protocol,
    request_response::OutboundRequestId, swarm::SwarmEvent,
};
use tokio::{
    sync::{Mutex, SetOnce, mpsc, oneshot},
    time::sleep,
};

use derive_more::Deref;

use fyles_core::{
    core::{
        brain::{
            action::BrainAction,
            action_p2p::{NetworkNodeAction, NodeInfo},
            error::FilerequestError,
            types::BrainRequest,
        },
        domain_models::{ContactId, PendingFile, SendStatus},
        p2p::NodeStatusInfo,
    },
    library::util::{error_handling::ToArcedDynError, util::TimeoutLock},
};

pub use crate::{
    SwarmFactory,
    behaviour::{
        ContactShareBehaviour, ContactShareV2Behaviour, FilerequestBehaviour,
        FilerequestV2Behaviour, LocalNetworkBehaviour, LocalNetworkBehaviourEvent,
        PubkeyFetchBehaviour, SelfContactInviteBehaviour, SessionErrorResponse,
        SessionEstablishmentBehaviour, SyncBehaviour,
    },
    event_loop::{
        filerequest::file_tracker::{CoreFileTracker, FileTracker},
        handle_file_request_event::FilerequestEvent,
        with_swarm::WithSwarm,
    },
    file_encryptor::ReadCryptResult,
    send_receive_traits::request_sender::RequestSender,
    sessions::{
        InitiatorSessionCreation, InitiatorSessionEstablishmentError,
        ResponderSessionEstablishmentError, SessionBuildStore, SessionEstablishmentError,
        SessionStore,
    },
    types::FileResponse,
    utils::{W, decode_stored_keys},
};

use super::command::{DataCommand, LoopCommand, P2pCommand};
use crate::constants::{BRAIN_READY_POLL_INTERVAL, PEER_PROBE_TIMEOUT, REQUEST_TIMEOUT};
use crate::event_loop::filerequest::file_tracker::new_core_file_tracker;
use crate::event_loop::filerequest::receive_manager::FilerequestReceiver;
use crate::event_loop::filerequest::stream_receiver::spawn_file_stream_acceptor;
use crate::event_loop::listen::{ActiveListeners, listen_on_port};
use crate::event_loop::with_swarm::{GetInnerEventSender, SwarmWorkDiscarded};
use crate::send_receive_traits::get_session::GetSession;
use crate::send_receive_traits::get_session::SessionManager;
use crate::send_receive_traits::request_registry::{
    TimeoutRequestRegistry, TimeoutRequestRegistryWorker,
};
use crate::send_receive_traits::response_receiver::ResponseReceiver;
use crate::send_receive_traits::session_send_receive::{
    LocalReceiveError, ReceiveError, SessionSend,
};
use crate::types::{FileRequest, FileRequestV2};
use futures::StreamExt;
use fyles_core::core::domain_models::{PeerIdWrapper, SelfContact};
use tokio::time::timeout;

pub mod filerequest;
mod handle_behavior_event;
mod handle_contact_invite_event;
mod handle_file_request_event;
mod handle_mdns_event;
mod handle_pubkey_fetch_event;
mod handle_self_contact_invite_event;
mod handle_session_establishment_event;
mod handle_sync_event;
pub mod listen;
mod stream_attempt;
mod trait_impls;
pub mod with_swarm;

pub enum InnerEvent<T: LocalNetworkSwarm = Swarm<LocalNetworkBehaviour>> {
    DoWithSwarm {
        block: Box<dyn FnOnce(&mut T) + Send>,
        span: Span,
    },
}

pub enum InnerAsyncEvent<T: FileTracker> {
    // FIXME: I have not been able to make this work nicely
    // https://stackoverflow.com/q/79744394/8447743
    // DoWithSwarm {
    //     block: Box<
    //         dyn for<'a> Fn(
    //             &'a mut NetworkSwarm
    //         ) -> Pin<Box<dyn Future<Output = ()> + Send + 'a>>
    //         + Send,
    //     >,
    // },
    ConnectOtherSwarm {
        other: Box<Swarm<LocalNetworkBehaviour>>,
        return_connected_sender: oneshot::Sender<Swarm<LocalNetworkBehaviour>>,
    },
    GetEventLoop(oneshot::Sender<RefCountEventLoopData<T>>),
}

pub type EventLoopSender<T = Swarm<LocalNetworkBehaviour>> = mpsc::UnboundedSender<InnerEvent<T>>;
type EventLoopReceiver<T = Swarm<LocalNetworkBehaviour>> = mpsc::UnboundedReceiver<InnerEvent<T>>;
pub type AsyncEventLoopSender<T> = mpsc::UnboundedSender<InnerAsyncEvent<T>>;
pub type AsyncEventLoopReceiver<T> = mpsc::UnboundedReceiver<InnerAsyncEvent<T>>;

#[async_trait]
impl<T: LocalNetworkSwarm + 'static> GetInnerEventSender<T> for EventLoopSender<T> {
    fn get_inner_event_sender(&self) -> &EventLoopSender<T> {
        self
    }
}

#[derive(Error, Debug)]
pub enum SessionError {
    #[error("Error during session establishment: {0}")]
    Send(#[from] SessionSendError),
    #[error("Error during session receive: {0}")]
    Receive(#[from] SessionReceiveError),
}

#[derive(Error, Debug)]
pub enum SessionSendError {
    #[error("Error during session establishment: {0}")]
    SessionEstablishment(#[from] Arc<SessionEstablishmentError>),
    #[error("Error during serialization or encryption: {0}")]
    SerCryptError(#[from] SerCryptError),
}

#[derive(Error, Debug)]
pub enum SessionReceiveError {
    #[error("Error during deserialization or decryption: {0}")]
    DeSerCryptError(#[from] DeSerCryptError),
    #[error("Could not find expected session")]
    MissingExpectedSession,
}

pub struct LocalEventLoop<T: FileTracker> {
    // public for testing, see if can be done better
    #[cfg(test)]
    pub swarm: Swarm<LocalNetworkBehaviour>,
    #[cfg(not(test))]
    swarm: Swarm<LocalNetworkBehaviour>,
    listeners: Option<ActiveListeners>,
    filerequest_request_timeouts: TimeoutRequestRegistryWorker<usize, PeerId>,
    contact_share_request_timeouts: TimeoutRequestRegistryWorker<usize, PeerId>,
    self_contact_invite_request_timeouts: TimeoutRequestRegistryWorker<usize, PeerId>,
    sync_request_timeouts: TimeoutRequestRegistryWorker<usize, PeerId>,
    pubkey_fetch_request_timeouts: TimeoutRequestRegistryWorker<usize, PeerId>,
    command_receiver: tokio::sync::mpsc::Receiver<P2pCommand>,
    inner_event_receiver: EventLoopReceiver<Swarm<LocalNetworkBehaviour>>,
    shutdown: CancellationToken,
    #[cfg(test)]
    inner_async_event_receiver: AsyncEventLoopReceiver<T>,
    #[cfg(test)]
    pub data: RefCountEventLoopData<T, Swarm<LocalNetworkBehaviour>>,
    #[cfg(not(test))]
    data: RefCountEventLoopData<T, Swarm<LocalNetworkBehaviour>>,
}

pub trait LocalEventLoopData<T: FileTracker, S: LocalNetworkSwarm = Swarm<LocalNetworkBehaviour>> {
    fn get_data(&self) -> &RefCountEventLoopData<T, S>;
}

impl<T: FileTracker> LocalEventLoopData<T> for LocalEventLoop<T> {
    fn get_data(&self) -> &RefCountEventLoopData<T> {
        &self.data
    }
}

impl<T: FileTracker> GetSwarm<Swarm<LocalNetworkBehaviour>> for LocalEventLoop<T> {
    fn get_swarm_mut(&mut self) -> &mut Swarm<LocalNetworkBehaviour> {
        &mut self.swarm
    }
}

pub trait LocalNetworkSwarm {
    fn dial(&mut self, opts: &PeerId) -> Result<(), DialError>;

    fn local_peer_id(&self) -> &PeerId;

    fn external_addresses<'a>(&'a self) -> Box<dyn Iterator<Item = &'a Multiaddr> + 'a>;

    fn listeners<'a>(&'a self) -> Box<dyn Iterator<Item = &'a Multiaddr> + 'a>;

    fn connected_peers<'a>(&'a self) -> Box<dyn Iterator<Item = &'a PeerId> + 'a>;

    /// A set, because `discovered_nodes` yields one entry per (peer, address).
    fn mdns_discovered_peers(&self) -> std::collections::HashSet<PeerId>;

    /// mDNS-only: an owned device is unlikely to be reachable only over the internet, and file
    /// sends over that path are already swept by the kademlia file tracker.
    fn sweepable_peers(&self) -> std::collections::HashSet<PeerId> {
        self.mdns_discovered_peers()
    }

    /// Wider than [`Self::sweepable_peers`], because sync frames, unlike file transfers, are fine
    /// over a relay.
    fn sync_reachable_peers(&self) -> std::collections::HashSet<PeerId> {
        self.mdns_discovered_peers()
            .into_iter()
            .chain(self.connected_peers().copied())
            .collect()
    }

    fn listen_on(&mut self, addr: Multiaddr) -> Result<ListenerId, TransportError<io::Error>>;

    fn remove_listener(&mut self, id: ListenerId) -> bool;

    fn get_filerequest_behaviour(&mut self) -> &mut FilerequestBehaviour;

    fn get_filerequest_v2_behaviour(&mut self) -> &mut FilerequestV2Behaviour;

    fn file_stream_control(&mut self) -> libp2p_stream::Control;

    fn get_self_contact_invite_behaviour(&mut self) -> &mut SelfContactInviteBehaviour;

    fn get_contact_share_behaviour(&mut self) -> &mut ContactShareBehaviour;

    fn get_contact_share_v2_behaviour(&mut self) -> &mut ContactShareV2Behaviour;

    fn get_session_establishment_behaviour(&mut self) -> &mut SessionEstablishmentBehaviour;

    fn get_sync_behaviour(&mut self) -> &mut SyncBehaviour;

    fn get_pubkey_fetch_behaviour(&mut self) -> &mut PubkeyFetchBehaviour;
}

impl LocalNetworkSwarm for Swarm<LocalNetworkBehaviour> {
    fn dial(&mut self, opts: &PeerId) -> Result<(), DialError> {
        self.dial(*opts)
    }

    fn local_peer_id(&self) -> &PeerId {
        self.local_peer_id()
    }

    fn external_addresses<'a>(&'a self) -> Box<dyn Iterator<Item = &'a Multiaddr> + 'a> {
        Box::new(self.external_addresses())
    }

    fn listeners<'a>(&'a self) -> Box<dyn Iterator<Item = &'a Multiaddr> + 'a> {
        Box::new(self.listeners())
    }

    fn connected_peers<'a>(&'a self) -> Box<dyn Iterator<Item = &'a PeerId> + 'a> {
        Box::new(self.connected_peers())
    }

    fn mdns_discovered_peers(&self) -> std::collections::HashSet<PeerId> {
        self.behaviour().mdns.discovered_nodes().copied().collect()
    }

    fn listen_on(&mut self, addr: Multiaddr) -> Result<ListenerId, TransportError<io::Error>> {
        self.listen_on(addr)
    }

    fn remove_listener(&mut self, id: ListenerId) -> bool {
        self.remove_listener(id)
    }

    fn get_filerequest_behaviour(&mut self) -> &mut FilerequestBehaviour {
        &mut self.behaviour_mut().core.filerequest
    }

    fn get_filerequest_v2_behaviour(&mut self) -> &mut FilerequestV2Behaviour {
        &mut self.behaviour_mut().core.filerequest_v2
    }

    fn file_stream_control(&mut self) -> libp2p_stream::Control {
        self.behaviour().core.file_stream.new_control()
    }

    fn get_self_contact_invite_behaviour(&mut self) -> &mut SelfContactInviteBehaviour {
        &mut self.behaviour_mut().core.self_contact_invite
    }

    fn get_contact_share_behaviour(&mut self) -> &mut ContactShareBehaviour {
        &mut self.behaviour_mut().core.contact_share
    }

    fn get_contact_share_v2_behaviour(&mut self) -> &mut ContactShareV2Behaviour {
        &mut self.behaviour_mut().core.contact_share_v2
    }

    fn get_session_establishment_behaviour(&mut self) -> &mut SessionEstablishmentBehaviour {
        &mut self.behaviour_mut().core.session_establishment
    }

    fn get_sync_behaviour(&mut self) -> &mut SyncBehaviour {
        &mut self.behaviour_mut().core.sync
    }

    fn get_pubkey_fetch_behaviour(&mut self) -> &mut PubkeyFetchBehaviour {
        &mut self.behaviour_mut().core.pubkey_fetch
    }
}

impl<T: FileTracker> LocalNetworkSwarm for LocalEventLoop<T> {
    fn local_peer_id(&self) -> &PeerId {
        self.swarm.local_peer_id()
    }

    fn external_addresses<'a>(&'a self) -> Box<dyn Iterator<Item = &'a Multiaddr> + 'a> {
        Box::new(self.swarm.external_addresses())
    }

    fn listeners<'a>(&'a self) -> Box<dyn Iterator<Item = &'a Multiaddr> + 'a> {
        Box::new(self.swarm.listeners())
    }

    fn connected_peers<'a>(&'a self) -> Box<dyn Iterator<Item = &'a PeerId> + 'a> {
        Box::new(self.swarm.connected_peers())
    }

    fn mdns_discovered_peers(&self) -> std::collections::HashSet<PeerId> {
        self.swarm.mdns_discovered_peers()
    }

    fn listen_on(&mut self, addr: Multiaddr) -> Result<ListenerId, TransportError<io::Error>> {
        self.swarm.listen_on(addr)
    }

    fn remove_listener(&mut self, id: ListenerId) -> bool {
        self.swarm.remove_listener(id)
    }

    fn get_filerequest_behaviour(&mut self) -> &mut FilerequestBehaviour {
        self.swarm.get_filerequest_behaviour()
    }

    fn get_filerequest_v2_behaviour(&mut self) -> &mut FilerequestV2Behaviour {
        self.swarm.get_filerequest_v2_behaviour()
    }

    fn file_stream_control(&mut self) -> libp2p_stream::Control {
        self.swarm.file_stream_control()
    }

    fn get_self_contact_invite_behaviour(&mut self) -> &mut SelfContactInviteBehaviour {
        self.swarm.get_self_contact_invite_behaviour()
    }

    fn get_contact_share_behaviour(&mut self) -> &mut ContactShareBehaviour {
        self.swarm.get_contact_share_behaviour()
    }

    fn get_contact_share_v2_behaviour(&mut self) -> &mut ContactShareV2Behaviour {
        self.swarm.get_contact_share_v2_behaviour()
    }

    fn get_session_establishment_behaviour(&mut self) -> &mut SessionEstablishmentBehaviour {
        self.swarm.get_session_establishment_behaviour()
    }

    fn get_sync_behaviour(&mut self) -> &mut SyncBehaviour {
        self.swarm.get_sync_behaviour()
    }

    fn get_pubkey_fetch_behaviour(&mut self) -> &mut PubkeyFetchBehaviour {
        self.swarm.get_pubkey_fetch_behaviour()
    }

    fn dial(&mut self, opts: &PeerId) -> Result<(), DialError> {
        self.swarm.dial(*opts)
    }
}

pub struct EventLoopData<T: FileTracker, S: LocalNetworkSwarm = Swarm<LocalNetworkBehaviour>> {
    /// Timestamp of when the node started
    pub start_timestamp: u128,
    pub brain_action_sender: tokio::sync::mpsc::Sender<BrainAction>,
    /// Cancelled before the brain is torn down, so unsolicited work started by the loop is dropped
    /// rather than left to send into a receiver that has gone away.
    pub shutdown: CancellationToken,
    #[allow(clippy::type_complexity)]
    pub pending_dial:
        Mutex<HashMap<PeerId, oneshot::Sender<Result<(), Arc<dyn Error + Send + Sync>>>>>,
    /// Sharers whose redemption fell back to v1, which dropped the contact we meant to send.
    pub own_contact_dropped_for: Mutex<HashSet<PeerId>>,
    pub file_tracker: T,
    pub inner_event_sender: EventLoopSender<S>,
    pub session_manager: SessionManager<PeerId, ContactId, S>,
    pub receive_manager: Arc<Mutex<FilerequestReceiver>>,
    pub filerequest_request_registry: TimeoutRequestRegistry<
        PeerId,
        OutboundRequestId,
        usize,
        FileRequest,
        ContactId,
        W<Arc<CryptoSession>>,
    >,
    /// A sibling of `filerequest_request_registry`: its requests time out through the same worker.
    pub filerequest_v2_request_registry: TimeoutRequestRegistry<
        PeerId,
        OutboundRequestId,
        usize,
        FileRequestV2,
        ContactId,
        W<Arc<CryptoSession>>,
    >,
    pub self_contact_invite_challenge_request_registry: TimeoutRequestRegistry<
        PeerId,
        OutboundRequestId,
        usize,
        SelfContactInviteChallenge,
        ContactId,
        W<Arc<CryptoSession>>,
    >,
    pub contact_invite_challenge_request_registry: TimeoutRequestRegistry<
        PeerId,
        OutboundRequestId,
        usize,
        ContactShareChallenge,
        ContactId,
        W<Arc<CryptoSession>>,
    >,
    /// A sibling of `contact_invite_challenge_request_registry`: both get the same response.
    pub contact_share_v2_request_registry: TimeoutRequestRegistry<
        PeerId,
        OutboundRequestId,
        usize,
        ContactShareRedemption,
        ContactId,
        W<Arc<CryptoSession>>,
    >,
    pub sync_request_registry: TimeoutRequestRegistry<
        PeerId,
        OutboundRequestId,
        usize,
        SyncRequest,
        ContactId,
        W<Arc<CryptoSession>>,
    >,
    pub pubkey_fetch_request_registry: TimeoutRequestRegistry<
        PeerId,
        OutboundRequestId,
        usize,
        PubkeyFetchRequest,
        ContactId,
        W<Arc<CryptoSession>>,
    >,
}

#[derive(Deref)]
#[deref(forward)]
pub struct RefCountEventLoopData<
    T: FileTracker,
    S: LocalNetworkSwarm = Swarm<LocalNetworkBehaviour>,
>(pub Arc<EventLoopData<T, S>>);

impl<T: FileTracker, S: LocalNetworkSwarm> Clone for RefCountEventLoopData<T, S> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<T: FileTracker, S: LocalNetworkSwarm> From<EventLoopData<T, S>>
    for RefCountEventLoopData<T, S>
{
    fn from(data: EventLoopData<T, S>) -> Self {
        Self(Arc::new(data))
    }
}

#[derive(Error, Debug)]
#[error("the brain closed the command channel without a shutdown")]
pub struct CommandChannelClosed;

#[derive(Error, Debug)]
pub enum EventLoopError {
    #[error("An error occurred in the P2P event loop: {msg}, {source}")]
    Generic {
        msg: String,
        #[source]
        source: Box<dyn Error + Send + Sync>,
    },
    #[error("Communication error in event loop: {0}")]
    CommunicationError(String),
    #[error("Receiver error in event loop: {source}")]
    RecvError {
        #[from]
        source: tokio::sync::oneshot::error::RecvError,
    },
    #[error("Filerequest error in event loop: {source}")]
    Filerequest {
        #[from]
        source: FilerequestError,
    },
    #[error("Validation error in event loop: {msg}, {source}")]
    Validation {
        msg: String,
        #[source]
        source: Box<dyn Error + Send + Sync>,
    },
    #[error("A generic error occurred: {source}")]
    RawGeneric {
        #[from]
        source: Arc<dyn Error + Send + Sync>,
    },
    #[error("Tried initializing the event loop twice")]
    DoubleInit,
}

impl LocalEventLoop<CoreFileTracker> {
    #[instrument(skip_all, level = "info")]
    pub async fn new(
        command_receiver: tokio::sync::mpsc::Receiver<P2pCommand>,
        brain_action_sender: tokio::sync::mpsc::Sender<BrainAction>,
        shutdown: CancellationToken,
        swarm_factory: SwarmFactory<Swarm<LocalNetworkBehaviour>>,
        #[cfg(any(test, feature = "test-support"))]
        inner_async_event_receiver: AsyncEventLoopReceiver<CoreFileTracker>,
    ) -> Result<LocalEventLoop<CoreFileTracker>, EventLoopError> {
        #[cfg(all(not(test), feature = "test-support"))]
        let _ = inner_async_event_receiver;

        info!("Setup: Running P2P node");

        let mut loop_count = 1usize;
        // Get keys through brain action
        let node_info_result = loop {
            // Wait for brain to be ready
            sleep(BRAIN_READY_POLL_INTERVAL).await;
            let (request, receiver) = BrainRequest::with_receiver(());
            brain_action_sender
                .send(BrainAction::NetworkNode(NetworkNodeAction::GetNodeInfo(
                    request,
                )))
                .await
                .map_err(|_| {
                    EventLoopError::CommunicationError(
                        "Unable to send GetNodeKeys action to brain".into(),
                    )
                })?;
            info!("Setup: Requesting keys from brain");
            if let Ok(result) = receiver.await {
                trace!("Received response from brain after {} attempts", loop_count);
                break result; // else retry after delay
            }
            loop_count += 1;
        };
        info!("Setup: Received keys from brain");

        let (keypair, self_contact_id, self_contact_keys, persisted_settings) =
            match node_info_result {
                Ok((node_info, persisted_settings)) => {
                    let self_contact_id = node_info.self_contact_keys.id();
                    let NodeInfo {
                        node_key_pair,
                        self_contact_keys,
                    } = node_info;
                    (
                        decode_stored_keys(&node_key_pair).map_err(|e| {
                            EventLoopError::Validation {
                                msg: "Could not decode stored keys".into(),
                                source: Box::new(e),
                            }
                        })?,
                        self_contact_id,
                        self_contact_keys,
                        persisted_settings,
                    )
                }
                Err(e) => panic!("Communication error: {}", e),
            };

        let peer_id = keypair.public().to_peer_id();
        info!("Local peer id: {}", peer_id.to_base58());

        let mut swarm = swarm_factory(keypair, &persisted_settings).unwrap();

        brain_action_sender
            .send(BrainAction::NetworkNode(NetworkNodeAction::Ready))
            .await
            .map_err(|_| {
                EventLoopError::CommunicationError("Unable to send Ready action to brain".into())
            })?;
        info!("Starting P2P event loop");
        let (inner_sender, inner_receiver) = mpsc::unbounded_channel();
        let future_event_loop_data: Arc<SetOnce<RefCountEventLoopData<CoreFileTracker>>> =
            Arc::new(tokio::sync::SetOnce::new());
        let future_event_loop_data_clone_1 = future_event_loop_data.clone();
        let future_event_loop_data_clone_2 = future_event_loop_data_clone_1.clone();
        let future_event_loop_data_clone_3 = future_event_loop_data_clone_1.clone();
        let (filerequest_request_registry, filerequest_timeouts) =
            TimeoutRequestRegistry::new(REQUEST_TIMEOUT);
        let (self_contact_invite_request_registry, self_contact_invite_timeouts) =
            TimeoutRequestRegistry::new(REQUEST_TIMEOUT);
        let (contact_share_request_registry, contact_share_timeouts) =
            TimeoutRequestRegistry::new(REQUEST_TIMEOUT);
        let (sync_request_registry, sync_timeouts) = TimeoutRequestRegistry::new(REQUEST_TIMEOUT);
        let (pubkey_fetch_request_registry, pubkey_fetch_timeouts) =
            TimeoutRequestRegistry::new(REQUEST_TIMEOUT);
        let data = RefCountEventLoopData(Arc::new(EventLoopData {
            start_timestamp: SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .expect("Time to be valid")
                .as_millis(),
            filerequest_v2_request_registry: filerequest_request_registry.sibling(),
            filerequest_request_registry,
            self_contact_invite_challenge_request_registry: self_contact_invite_request_registry,
            contact_share_v2_request_registry: contact_share_request_registry.sibling(),
            contact_invite_challenge_request_registry: contact_share_request_registry,
            sync_request_registry,
            pubkey_fetch_request_registry,
            file_tracker: new_core_file_tracker(
                brain_action_sender.clone(),
                Box::new(move |peer, contact_id, request| {
                    let clone_clone = future_event_loop_data_clone_1.clone();
                    Box::pin(async move {
                        let event_loop = clone_clone.wait().await;
                        event_loop
                            .send_wire_request(peer, contact_id, request, false)
                            .await
                    })
                }),
                Box::new(move |peer, contact_id, request| {
                    let clone_clone = future_event_loop_data_clone_2.clone();
                    Box::pin(async move {
                        let event_loop = clone_clone.wait().await;
                        event_loop
                            .send_wire_request(peer, contact_id, request, true)
                            .await
                    })
                }),
                Box::new(move |peer, start| {
                    let clone_clone = future_event_loop_data_clone_3.clone();
                    tokio::spawn(
                        async move {
                            let event_loop = clone_clone.wait().await;
                            event_loop.run_stream_attempt(peer, start).await
                        }
                        .in_current_span(),
                    );
                }),
            ),
            pending_dial: Default::default(),
            own_contact_dropped_for: Default::default(),
            session_manager: SessionManager::new(
                brain_action_sender.clone(),
                inner_sender.clone(),
                self_contact_id,
                self_contact_keys,
            ),
            receive_manager: Arc::new(FilerequestReceiver::new(brain_action_sender.clone()).into()),
            brain_action_sender,
            shutdown: shutdown.clone(),
            inner_event_sender: inner_sender,
        }));
        if let Err(_e) = future_event_loop_data.set(data.clone()) {
            panic!("Multi init");
        }
        spawn_file_stream_acceptor(&mut swarm, data.receive_manager.clone(), shutdown.clone());
        Ok(LocalEventLoop {
            swarm,
            listeners: None,
            inner_event_receiver: inner_receiver,
            #[cfg(test)]
            inner_async_event_receiver,
            command_receiver,
            data,
            filerequest_request_timeouts: filerequest_timeouts,
            contact_share_request_timeouts: contact_share_timeouts,
            self_contact_invite_request_timeouts: self_contact_invite_timeouts,
            sync_request_timeouts: sync_timeouts,
            pubkey_fetch_request_timeouts: pubkey_fetch_timeouts,
            shutdown,
        })
    }

    pub fn swarm_factory(
        keypair: Keypair,
    ) -> Result<Swarm<LocalNetworkBehaviour>, Arc<dyn Error + Send + Sync>> {
        Ok(libp2p::SwarmBuilder::with_existing_identity(keypair)
            .with_tokio()
            .with_tcp(
                tcp::Config::default(),
                noise::Config::new,
                yamux::Config::default,
            )
            .tade()?
            .with_quic()
            .with_behaviour(LocalNetworkBehaviour::new)
            .tade()?
            .build())
    }
}

impl LocalEventLoop<CoreFileTracker> {
    #[cfg(test)]
    pub async fn with_swarm(
        swarm: Swarm<LocalNetworkBehaviour>,
        contact_id: ContactId,
        contact_keys: ContactKeys,
        command_receiver: tokio::sync::mpsc::Receiver<P2pCommand>,
        brain_action_sender: tokio::sync::mpsc::Sender<BrainAction>,
        shutdown: CancellationToken,
        inner_async_event_receiver: AsyncEventLoopReceiver<CoreFileTracker>,
    ) -> Result<Self, EventLoopError> {
        brain_action_sender
            .send(BrainAction::NetworkNode(NetworkNodeAction::Ready))
            .await
            .map_err(|_| {
                EventLoopError::CommunicationError("Unable to send Ready action to brain".into())
            })?;
        info!("Starting P2P event loop");
        let (inner_sender, inner_receiver) = mpsc::unbounded_channel();
        let (filerequest_request_registry, filerequest_timeouts) =
            TimeoutRequestRegistry::new(REQUEST_TIMEOUT);
        let (self_contact_invite_request_registry, self_contact_invite_timeouts) =
            TimeoutRequestRegistry::new(REQUEST_TIMEOUT);
        let (contact_share_request_registry, contact_share_timeouts) =
            TimeoutRequestRegistry::new(REQUEST_TIMEOUT);
        let (sync_request_registry, sync_timeouts) = TimeoutRequestRegistry::new(REQUEST_TIMEOUT);
        let (pubkey_fetch_request_registry, pubkey_fetch_timeouts) =
            TimeoutRequestRegistry::new(REQUEST_TIMEOUT);
        let future_event_loop_data: SetOnce<RefCountEventLoopData<CoreFileTracker>> =
            tokio::sync::SetOnce::new();
        let future_event_loop_data_clone_1 = Arc::new(future_event_loop_data.clone());
        let future_event_loop_data_clone_2 = future_event_loop_data_clone_1.clone();
        let future_event_loop_data_clone_3 = future_event_loop_data_clone_1.clone();
        let data = RefCountEventLoopData(Arc::new(EventLoopData {
            start_timestamp: SystemTime::now()
                .duration_since(SystemTime::UNIX_EPOCH)
                .expect("Time to be valid")
                .as_millis(),
            filerequest_v2_request_registry: filerequest_request_registry.sibling(),
            filerequest_request_registry,
            contact_share_v2_request_registry: contact_share_request_registry.sibling(),
            contact_invite_challenge_request_registry: contact_share_request_registry,
            self_contact_invite_challenge_request_registry: self_contact_invite_request_registry,
            sync_request_registry,
            pubkey_fetch_request_registry,
            file_tracker: new_core_file_tracker(
                brain_action_sender.clone(),
                Box::new(move |peer, contact_id, request| {
                    let clone_clone = future_event_loop_data_clone_1.clone();
                    Box::pin(async move {
                        let event_loop = clone_clone.wait().await;
                        event_loop
                            .send_wire_request(peer, contact_id, request, false)
                            .await
                    })
                }),
                Box::new(move |peer, contact_id, request| {
                    let clone_clone = future_event_loop_data_clone_2.clone();
                    Box::pin(async move {
                        let event_loop = clone_clone.wait().await;
                        event_loop
                            .send_wire_request(peer, contact_id, request, true)
                            .await
                    })
                }),
                Box::new(move |peer, start| {
                    let clone_clone = future_event_loop_data_clone_3.clone();
                    tokio::spawn(
                        async move {
                            let event_loop = clone_clone.wait().await;
                            event_loop.run_stream_attempt(peer, start).await
                        }
                        .in_current_span(),
                    );
                }),
            ),
            session_manager: SessionManager::new(
                brain_action_sender.clone(),
                inner_sender.clone(),
                contact_id,
                contact_keys,
            ),
            receive_manager: Arc::new(FilerequestReceiver::new(brain_action_sender.clone()).into()),
            brain_action_sender,
            shutdown: shutdown.clone(),
            pending_dial: Default::default(),
            own_contact_dropped_for: Default::default(),
            inner_event_sender: inner_sender,
        }));
        if let Err(_e) = future_event_loop_data.set(data.clone()) {
            panic!("Multi init");
        }
        let mut swarm = swarm;
        spawn_file_stream_acceptor(&mut swarm, data.receive_manager.clone(), shutdown.clone());
        Ok(Self {
            swarm,
            listeners: None,
            inner_event_receiver: inner_receiver,
            #[cfg(test)]
            inner_async_event_receiver,
            command_receiver,
            data,
            filerequest_request_timeouts: filerequest_timeouts,
            contact_share_request_timeouts: contact_share_timeouts,
            self_contact_invite_request_timeouts: self_contact_invite_timeouts,
            sync_request_timeouts: sync_timeouts,
            pubkey_fetch_request_timeouts: pubkey_fetch_timeouts,
            shutdown,
        })
    }
}

impl LocalEventLoop<CoreFileTracker> {
    /// Cheap by construction: no queued files is a map lookup, and a peer that is not one of our
    /// devices stops at one indexed database read.
    #[tracing::instrument(skip_all)]
    fn run_sweep(&mut self) {
        let peers = self.swarm.sweepable_peers();
        trace!(count = peers.len(), "Sweeping visible peers");
        if peers.is_empty() {
            return;
        }
        for peer in peers {
            self.data.clone().trigger_interaction_with_peer(peer);
        }
    }

    /// Sync on purpose: this runs inline in the loop's `select!`, so an `.await` here would stop
    /// the loop polling `inner_event_receiver` — and every task parked on a `with_swarm_res` waits
    /// on exactly that. Anything async a command needs has to be spawned.
    fn handle_loop_command(&mut self, command: LoopCommand) {
        match command {
            LoopCommand::TriggerVisiblePeerInteractions => self.run_sweep(),
            LoopCommand::Restart(_) => {}
            LoopCommand::ListenOnPort { port, reply } => {
                let _ = reply.send(listen_on_port(&mut self.swarm, &mut self.listeners, port));
            }
            #[cfg(feature = "debug-server")]
            LoopCommand::GetDebugBlob { sender } => {
                let _ = sender.send(Box::new(NoContent));
            }
        }
    }

    pub async fn run(mut self) -> Result<(), CommandChannelClosed> {
        loop {
            #[cfg(not(test))]
            tokio::select! {
                event = self.swarm.select_next_some() => { tokio::spawn(self.data.clone().handle_local_event(event).in_current_span()); },
                _ = self.shutdown.cancelled() => return Ok(()),
                command = self.command_receiver.recv() => match command {
                    Some(P2pCommand::Loop(c)) => self.handle_loop_command(c),
                    Some(P2pCommand::Data(c)) => self.data.clone().handle_command(c),
                    None => return Err(CommandChannelClosed),
                },
                inner_event = self.inner_event_receiver.recv() => { self.handle_inner_event(inner_event.expect("Channel to be open")); },
                filerequest_timeout = self.filerequest_request_timeouts.next() => {
                    let (request_id, peer_id) = filerequest_timeout.unwrap();
                    let data = self.data.clone();
                    tokio::spawn(async move { <RefCountEventLoopData<_> as ResponseReceiver<FileResponse>>::handle_receive_error(&data, peer_id, Ok(request_id), ReceiveError::LocalError(LocalReceiveError::Timeout)).await });
                },
                contact_share_timeout = self.contact_share_request_timeouts.next() => {
                    let (request_id, peer_id) = contact_share_timeout.unwrap();
                    let data = self.data.clone();
                    tokio::spawn(async move { <RefCountEventLoopData<_> as ResponseReceiver<SignedContactShare>>::handle_receive_error(&data, peer_id, Ok(request_id), ReceiveError::LocalError(LocalReceiveError::Timeout)).await });
                },
                self_contact_invite_timeout = self.self_contact_invite_request_timeouts.next() => {
                    let (request_id, peer_id) = self_contact_invite_timeout.unwrap();
                    let data = self.data.clone();
                    tokio::spawn(async move { <RefCountEventLoopData<_> as ResponseReceiver<SelfContact>>::handle_receive_error(&data, peer_id, Ok(request_id), ReceiveError::LocalError(LocalReceiveError::Timeout)).await });
                },
                sync_timeout = self.sync_request_timeouts.next() => {
                    let (request_id, peer_id) = sync_timeout.unwrap();
                    let data = self.data.clone();
                    tokio::spawn(async move { <RefCountEventLoopData<_> as ResponseReceiver<SyncResponse>>::handle_receive_error(&data, peer_id, Ok(request_id), ReceiveError::LocalError(LocalReceiveError::Timeout)).await });
                },
                pubkey_fetch_timeout = self.pubkey_fetch_request_timeouts.next() => {
                    let (request_id, peer_id) = pubkey_fetch_timeout.unwrap();
                    let data = self.data.clone();
                    tokio::spawn(async move { <RefCountEventLoopData<_> as ResponseReceiver<PubkeyFetchResponse>>::handle_receive_error(&data, peer_id, Ok(request_id), ReceiveError::LocalError(LocalReceiveError::Timeout)).await });
                }
            }

            #[cfg(test)]
            tokio::select! {
                event = {
                    self.swarm.select_next_some()
                } => { tokio::spawn(self.data.clone().handle_local_event(event).in_current_span()); },
                _ = self.shutdown.cancelled() => return Ok(()),
                command = self.command_receiver.recv() => match command {
                    Some(P2pCommand::Loop(c)) => self.handle_loop_command(c),
                    Some(P2pCommand::Data(c)) => self.data.clone().handle_command(c),
                    None => return Err(CommandChannelClosed),
                },
                inner_event = self.inner_event_receiver.recv() => { self.handle_inner_event(inner_event.expect("Channel to be open")); }
                async_event = self.inner_async_event_receiver.recv() => {
                    self.handle_inner_async_event(async_event.expect("Channel to be open")).await;
                },
                filerequest_timeout = self.filerequest_request_timeouts.next() => {
                    let (request_id, peer_id) = filerequest_timeout.unwrap();
                    let data = self.data.clone();
                    tokio::spawn(async move { <RefCountEventLoopData<_> as ResponseReceiver<FileResponse>>::handle_receive_error(&data, peer_id, Ok(request_id), ReceiveError::LocalError(LocalReceiveError::Timeout)).await });
                },
                contact_share_timeout = self.contact_share_request_timeouts.next() => {
                    let (request_id, peer_id) = contact_share_timeout.unwrap();
                    let data = self.data.clone();
                    tokio::spawn(async move { <RefCountEventLoopData<_> as ResponseReceiver<SignedContactShare>>::handle_receive_error(&data, peer_id, Ok(request_id), ReceiveError::LocalError(LocalReceiveError::Timeout)).await });
                },
                self_contact_invite_timeout = self.self_contact_invite_request_timeouts.next() => {
                    let (request_id, peer_id) = self_contact_invite_timeout.unwrap();
                    let data = self.data.clone();
                    tokio::spawn(async move { <RefCountEventLoopData<_> as ResponseReceiver<SelfContact>>::handle_receive_error(&data, peer_id, Ok(request_id), ReceiveError::LocalError(LocalReceiveError::Timeout)).await });
                },
                sync_timeout = self.sync_request_timeouts.next() => {
                    let (request_id, peer_id) = sync_timeout.unwrap();
                    let data = self.data.clone();
                    tokio::spawn(async move { <RefCountEventLoopData<_> as ResponseReceiver<SyncResponse>>::handle_receive_error(&data, peer_id, Ok(request_id), ReceiveError::LocalError(LocalReceiveError::Timeout)).await });
                },
                pubkey_fetch_timeout = self.pubkey_fetch_request_timeouts.next() => {
                    let (request_id, peer_id) = pubkey_fetch_timeout.unwrap();
                    let data = self.data.clone();
                    tokio::spawn(async move { <RefCountEventLoopData<_> as ResponseReceiver<PubkeyFetchResponse>>::handle_receive_error(&data, peer_id, Ok(request_id), ReceiveError::LocalError(LocalReceiveError::Timeout)).await });
                }
            }
        }
    }

    #[cfg(test)]
    #[instrument(skip(self, event))]
    async fn handle_inner_async_event(&mut self, event: InnerAsyncEvent<CoreFileTracker>) {
        match event {
            InnerAsyncEvent::ConnectOtherSwarm {
                mut other,
                return_connected_sender,
            } => {
                use libp2p_swarm_test::SwarmExt;

                self.swarm.connect(&mut other).await;
                if return_connected_sender.send(*other).is_err() {
                    panic!("Failed to send the swarm back to the event loop");
                }
            }
            InnerAsyncEvent::GetEventLoop(sender) => {
                sender
                    .send(self.data.clone())
                    .unwrap_or_else(|_| panic!("Sending to work"));
            }
        }
    }
}

pub trait LocalEventLoopBehaviour<
    D,
    T: GetSwarm<S>,
    S: LocalNetworkSwarm = Swarm<LocalNetworkBehaviour>,
>
{
    fn handle_inner_event(&mut self, event: InnerEvent<S>);
}

pub trait GetSwarm<T: LocalNetworkSwarm> {
    fn get_swarm_mut(&mut self) -> &mut T;
}

impl<D, T, S> LocalEventLoopBehaviour<D, T, S> for T
where
    S: LocalNetworkSwarm + 'static,
    D: FileTracker + 'static,
    T: LocalEventLoopData<D, S> + GetSwarm<S>,
{
    #[instrument(skip(self, event), level = "trace")]
    fn handle_inner_event(&mut self, event: InnerEvent<S>) {
        match event {
            InnerEvent::DoWithSwarm { block, span } => {
                let _entered = span.enter();
                span!(Level::TRACE, "DoWithSwarm block execution").in_scope(|| {
                    block(self.get_swarm_mut());
                });
            }
        }
    }
}

#[async_trait]
impl<T: FileTracker, S: LocalNetworkSwarm + 'static> GetInnerEventSender<S>
    for RefCountEventLoopData<T, S>
{
    fn get_inner_event_sender(&self) -> &EventLoopSender<S> {
        &self.inner_event_sender
    }
}

impl<T: FileTracker + 'static, S: LocalNetworkSwarm + 'static> RefCountEventLoopData<T, S> {
    pub async fn get_node_info(&self) -> Result<NodeStatusInfo, SwarmWorkDiscarded> {
        let event_loop = self.clone();
        let event_loop2 = self.clone();
        let response = event_loop2.with_swarm_res(move |swarm| NodeStatusInfo {
            start_timestamp: event_loop.start_timestamp,
            peer_id: swarm.local_peer_id().wrap(),
            external_addresses: swarm
                .external_addresses()
                .map(|addr| addr.to_string())
                .collect(),
            internal_addresses: swarm.listeners().map(|addr| addr.to_string()).collect(),
            connected_peers: swarm.connected_peers().count(),
        });
        response.await
    }

    pub async fn update_identity(&self, contact_id: ContactId, keys: ContactKeys) {
        self.session_manager.update_identity(contact_id, keys).await;
    }

    #[instrument(skip(self))]
    async fn probe_peer(&self, peer: PeerId) -> bool {
        enum Start {
            Connected,
            Dialing,
            Failed,
        }
        let (sender, dialed) = oneshot::channel();
        self.pending_dial.timeout_lock().await.insert(peer, sender);
        let start = self
            .with_swarm_res(move |swarm| {
                if swarm.connected_peers().any(|connected| *connected == peer) {
                    Start::Connected
                } else if swarm.dial(&peer).is_ok() {
                    Start::Dialing
                } else {
                    Start::Failed
                }
            })
            .await;
        let reachable = match start {
            Ok(Start::Connected) => true,
            Ok(Start::Dialing) => match timeout(PEER_PROBE_TIMEOUT, dialed).await {
                Ok(Ok(dial)) => dial.is_ok(),
                Ok(Err(_waiter_replaced)) => false,
                Err(_timed_out) => false,
            },
            Ok(Start::Failed) | Err(_) => false,
        };
        self.pending_dial.timeout_lock().await.remove(&peer);
        reachable
    }

    #[instrument(skip(self))]
    fn handle_discovered_peer(self, peer_id: PeerId, addr: Multiaddr) {
        if addr.iter().any(|p| p == Protocol::P2pCircuit) {
            trace!("Discovered relay peer {peer_id} at addr {addr}");
            return;
        }

        self.trigger_interaction_with_peer(peer_id);
    }

    pub fn trigger_interaction_with_peer(&self, peer_id: PeerId) {
        debug!(peer=?peer_id, "Triggering interaction with peer");
        let shutdown = self.shutdown.clone();
        let sender = self.brain_action_sender.clone();
        let data = self.clone();
        tokio::spawn(
            shutdown
                .run_until_cancelled_owned(async move {
                    sender
                        .send(BrainAction::NetworkNode(
                            NetworkNodeAction::SyncOnPeerConnect(peer_id.wrap()),
                        ))
                        .await
                        .expect("Sending to work");
                    data.send_files_to_peer(peer_id).await;
                })
                .in_current_span(),
        );
    }

    async fn handle_local_event(self, event: SwarmEvent<LocalNetworkBehaviourEvent>) {
        match event {
            SwarmEvent::Behaviour(event) => self.handle_local_behaviour_event(event),
            SwarmEvent::NewListenAddr { address, .. } => {
                tokio::spawn(self.handle_new_listen_address(address).in_current_span());
            }
            SwarmEvent::ListenerClosed {
                addresses, reason, ..
            } => {
                tokio::spawn(
                    self.handle_listener_closed(addresses, reason)
                        .in_current_span(),
                );
            }
            SwarmEvent::ListenerError { error, .. } => {
                tokio::spawn(self.handle_listener_error(error).in_current_span());
            }
            SwarmEvent::ExpiredListenAddr {
                listener_id,
                address,
            } => {
                handle_expired_listen_address(listener_id, address);
            }
            SwarmEvent::ExternalAddrConfirmed { address } => {
                handle_external_address_confirmed(address);
            }
            SwarmEvent::IncomingConnection {
                local_addr,
                send_back_addr,
                ..
            } => {
                handle_incoming_connection(local_addr, send_back_addr);
            }
            SwarmEvent::ConnectionEstablished {
                peer_id, endpoint, ..
            } => {
                tokio::spawn(
                    self.handle_connection_established(peer_id, endpoint)
                        .in_current_span(),
                );
            }
            SwarmEvent::ConnectionClosed { peer_id, cause, .. } => {
                handle_connection_closed(peer_id, cause);
            }
            SwarmEvent::OutgoingConnectionError { peer_id, error, .. } => {
                tokio::spawn(
                    self.handle_outgoing_connection_error(peer_id, error)
                        .in_current_span(),
                );
            }
            SwarmEvent::IncomingConnectionError {
                local_addr,
                send_back_addr,
                error,
                ..
            } => {
                handle_incoming_connection_error(local_addr, send_back_addr, error);
            }
            SwarmEvent::Dialing {
                peer_id: Some(peer_id),
                ..
            } => {
                handle_dialing(peer_id);
            }
            SwarmEvent::NewExternalAddrOfPeer { peer_id, address } => {
                trace!("New external address candidate of peer {peer_id:?}: {address}");
            }
            SwarmEvent::NewExternalAddrCandidate { address, .. } => {
                trace!("New external address candidate: {address}");
            }
            SwarmEvent::ExternalAddrExpired { address } => {
                trace!("External address expired: {address}");
            }
            non_exhaustive => warn!("Non-exhaustive BS hit: {non_exhaustive:?}"),
        }
    }

    async fn handle_outgoing_connection_error(
        self,
        peer_id: Option<PeerId>,
        error: libp2p::swarm::DialError,
    ) {
        match error {
            libp2p::swarm::DialError::LocalPeerId { ref address } => {
                error!("Dialled self on address {address:?}")
            }
            libp2p::swarm::DialError::NoAddresses => warn!("No addresses to dial"),
            libp2p::swarm::DialError::DialPeerConditionFalse(ref peer_condition) => {
                trace!("Dial peer condition false: {peer_condition:?}")
            }
            libp2p::swarm::DialError::Aborted => trace!("Dial aborted"),
            libp2p::swarm::DialError::WrongPeerId {
                ref obtained,
                ref address,
            } => warn!("Wrong peer id: {obtained:?} {address:?}"),
            libp2p::swarm::DialError::Denied { ref cause } => warn!("Dial denied: {cause:?}"),
            libp2p::swarm::DialError::Transport(ref items) => {
                trace!("Transport error: {items:?}")
            }
        }
        if let Some(peer_id) = peer_id
            && let Some(sender) = self.pending_dial.timeout_lock().await.remove(&peer_id)
        {
            let _ = sender.send(Err(Arc::new(error)));
        }
    }

    async fn handle_connection_established(
        self,
        peer_id: PeerId,
        endpoint: libp2p::core::ConnectedPoint,
    ) {
        if endpoint.is_dialer() {
            trace!("Established connection to {peer_id}");
            if let Some(sender) = self.pending_dial.timeout_lock().await.remove(&peer_id) {
                let _ = sender.send(Ok(()));
            }
            // If this is one of our own devices, the brain opportunistically syncs.
            self.brain_action_sender
                .send(BrainAction::NetworkNode(
                    NetworkNodeAction::SyncOnPeerConnect(peer_id.wrap()),
                ))
                .await
                .expect("Sending to work");
        }
        if self.file_tracker.has_pending_files_for(&peer_id).await {
            self.send_files_to_peer(peer_id).await;
        }
    }

    async fn handle_listener_error(self, error: io::Error) {
        debug!("Listener error {:?}", error,);
    }

    pub async fn handle_listener_closed(
        self,
        addresses: Vec<Multiaddr>,
        reason: Result<(), io::Error>,
    ) {
        debug!(
            "Listener closed for {:?} because of {:?}",
            addresses, reason
        );
    }

    #[cfg(test)]
    pub fn with_swarm_test(&self, block: impl FnOnce(&mut S) + Send + 'static) {
        let _ = self.inner_event_sender.send(InnerEvent::DoWithSwarm {
            block: Box::new(block),
            span: Span::current(),
        });
    }

    pub async fn handle_new_listen_address(self, address: Multiaddr) {
        self.clone().with_swarm(|swarm| {
            let local_peer_id = swarm.local_peer_id();
            trace!(
                "Local node is listening on {:?}",
                address.with(Protocol::P2p(*local_peer_id))
            );
        });
    }

    #[instrument(skip_all, level = "trace")]
    pub async fn send_files_to_peer(self, peer: PeerId) {
        self.file_tracker.trigger_interaction_with(peer).await;
    }

    #[instrument(skip(self))]
    pub fn handle_command(self, command: DataCommand) {
        match command {
            DataCommand::SendFiles {
                files_to_send,
                sender,
            } => {
                tokio::spawn(
                    async move {
                        for file_to_send in files_to_send {
                            let peer_id = file_to_send.peer_id.unwrap_thing();
                            self.file_tracker
                                .add_pending_file(
                                    peer_id,
                                    PendingFile {
                                        id: file_to_send.id,
                                        target_filerequest_id: file_to_send.filerequest_id,
                                        file_path: file_to_send.file_path,
                                        status: SendStatus::Pending,
                                        contact_id: file_to_send.contact_id,
                                        retry_count: 0,
                                        display_name: None,
                                        interruption_reasons: vec![],
                                    },
                                )
                                .await;
                            tokio::spawn(
                                self.clone().send_files_to_peer(peer_id).in_current_span(),
                            );
                        }
                        sender.send(Ok(())).expect("Sending value going okay");
                    }
                    .in_current_span(),
                );
            }
            DataCommand::InitialFilesToSend {
                files_to_send,
                sender,
            } => {
                tokio::spawn(
                    async move {
                        for file_to_send in files_to_send {
                            let peer_id = file_to_send.peer_id.unwrap_thing();
                            let pending_file = PendingFile {
                                id: file_to_send.id,
                                contact_id: file_to_send.contact_id,
                                target_filerequest_id: file_to_send.filerequest_id,
                                file_path: file_to_send.file_path,
                                status: file_to_send.status,
                                retry_count: file_to_send.retry_count,
                                display_name: None,
                                interruption_reasons: vec![],
                            };
                            trace!(?pending_file, "Adding initial file to file tracker");
                            self.file_tracker
                                .add_pending_file(peer_id, pending_file)
                                .await;
                        }
                        sender.send(Ok(())).expect("Sending value going okay");
                    }
                    .in_current_span(),
                );
            }
            DataCommand::GetNodeInfo { sender } => {
                tokio::spawn(
                    async move {
                        // Dropping `sender` is how the client already reports a node that could
                        // not answer.
                        let Ok(node_info) = self.get_node_info().await else {
                            return;
                        };
                        debug!(
                            "Local internal addresses: {:?}",
                            node_info
                                .internal_addresses
                                .iter()
                                .filter(|a| !a.contains("circuit"))
                                .collect::<Vec<_>>()
                        );
                        let _ = sender.send(node_info);
                    }
                    .in_current_span(),
                );
            }
            DataCommand::SyncDocsWithReachable { devices, kind } => {
                tokio::spawn(
                    async move {
                        let Ok(reachable) = self
                            .with_swarm_res(|swarm| {
                                swarm
                                    .sync_reachable_peers()
                                    .into_iter()
                                    .map(|p| p.wrap())
                                    .collect::<HashSet<PeerIdWrapper>>()
                            })
                            .await
                        else {
                            return;
                        };
                        for peer in devices.into_iter().filter(|d| reachable.contains(d)) {
                            self.brain_action_sender
                                .send(BrainAction::NetworkNode(
                                    NetworkNodeAction::SyncDocWithPeer { peer, kind },
                                ))
                                .await
                                .expect("Sending to work");
                        }
                    }
                    .in_current_span(),
                );
            }
            DataCommand::CancelFile { file_id, sender } => {
                tokio::spawn(
                    async move {
                        let was_cancelled = self.file_tracker.cancel_file(file_id).await;

                        sender
                            .send(Ok(was_cancelled.is_some()))
                            .expect("Sending value going okay");
                    }
                    .in_current_span(),
                );
            }
            DataCommand::CancelFilesForRemoteFilerequest {
                target_filerequest_id,
                peer_id,
                sender,
            } => {
                tokio::spawn(
                    async move {
                        let was_cancelled = self
                            .file_tracker
                            .cancel_file_by_target(target_filerequest_id, peer_id)
                            .await;

                        sender
                            .send(Ok(was_cancelled.is_some()))
                            .expect("Sending value going okay");
                    }
                    .in_current_span(),
                );
            }
            DataCommand::UpdateIdentity { contact_id, keys } => {
                tokio::spawn(
                    async move {
                        self.update_identity(contact_id, keys).await;
                    }
                    .in_current_span(),
                );
            }
            DataCommand::UseSelfContactInviteChallenge {
                invite_code,
                peer_id,
            } => {
                debug!("Using self contact invite for peer {peer_id}");
                if let Ok(peer_id) = peer_id.parse() {
                    tokio::spawn(
                        async move {
                            let _ = self.send_request(peer_id, None, invite_code).await;
                        }
                        .in_current_span(),
                    );
                } else {
                    error!("Invalid peer ID provided for self contact invite: {peer_id}");
                }
            }
            DataCommand::UseContactShareChallenge {
                share_code,
                own_share,
                peer_id,
            } => {
                debug!("Using contact share for peer {peer_id}");
                if let Ok(peer_id) = peer_id.parse() {
                    let redemption = ContactShareRedemption {
                        code: share_code,
                        scanner: own_share,
                    };
                    tokio::spawn(
                        async move {
                            let _ = self.send_request(peer_id, None, redemption).await;
                        }
                        .in_current_span(),
                    );
                } else {
                    error!("Invalid peer ID provided for contact share: {peer_id}");
                }
            }
            DataCommand::SendSyncMessage { peer_id, wire } => {
                debug!(kind = wire.doc_kind(), sync_id = %wire.sync_id(), "Sending sync request to owned device {peer_id}");
                if let Ok(peer_id) = peer_id.parse() {
                    tokio::spawn(
                        async move {
                            let contact_id = self.session_manager.self_contact_id().await;
                            let _ = self.send_request(peer_id, Some(contact_id), wire).await;
                        }
                        .in_current_span(),
                    );
                } else {
                    error!("Invalid peer ID provided for sync: {peer_id}");
                }
            }
            DataCommand::FetchContactKeys {
                peer_id,
                contact_ids,
            } => {
                debug!(
                    "Fetching public keys for {} contacts from {peer_id}",
                    contact_ids.len()
                );
                if let Ok(peer_id) = peer_id.parse() {
                    tokio::spawn(
                        async move {
                            let self_contact_id = self.session_manager.self_contact_id().await;
                            let _ = self
                                .send_request(
                                    peer_id,
                                    Some(self_contact_id),
                                    PubkeyFetchRequest { contact_ids },
                                )
                                .await;
                        }
                        .in_current_span(),
                    );
                } else {
                    error!("Invalid peer ID provided for pubkey fetch: {peer_id}");
                }
            }
            DataCommand::ProbePeer { peer_id, reply } => match peer_id.parse() {
                Ok(peer_id) => {
                    tokio::spawn(
                        async move {
                            let _ = reply.send(self.probe_peer(peer_id).await);
                        }
                        .in_current_span(),
                    );
                }
                Err(_) => {
                    error!("Invalid peer ID provided to probe: {peer_id}");
                    let _ = reply.send(false);
                }
            },
            DataCommand::DiscardSession { peer_id } => match peer_id.parse() {
                Ok(peer_id) => {
                    tokio::spawn(
                        async move { self.discard_session(peer_id).await }.in_current_span(),
                    );
                }
                Err(_) => error!("Invalid peer ID provided to discard its session: {peer_id}"),
            },
            #[cfg(feature = "debug-server")]
            DataCommand::GetDebugBlob { sender } => {
                tokio::spawn(
                    async move {
                        let blob = self.file_tracker.get_debug_blob().await;

                        sender.send(blob).expect("Sending to work");
                    }
                    .in_current_span(),
                );
            }
        }
    }

    #[cfg(test)]
    #[instrument(skip_all)]
    pub async fn get_session_for_test(
        &self,
        peer_id: PeerId,
        other_contact_id: Option<ContactId>,
        use_for_send: bool,
    ) -> Result<W<Arc<CryptoSession>>, SessionError> {
        if use_for_send {
            self.get_or_establish_session(peer_id, other_contact_id)
                .await
                .map_err(|e| SessionError::Send(SessionSendError::SessionEstablishment(e)))
        } else {
            self.get_established_session(peer_id, use_for_send)
                .await
                .ok_or(SessionError::Receive(
                    SessionReceiveError::MissingExpectedSession,
                ))
        }
    }
}

pub fn handle_dialing(peer_id: PeerId) {
    trace!("Dialing {peer_id}");
}

pub fn handle_incoming_connection_error<T: Error>(
    local_addr: Multiaddr,
    send_back_addr: Multiaddr,
    error: T,
) {
    trace!(
        "Error accepting incoming connection from {:?} to {:?}: {error}",
        send_back_addr, local_addr
    );
}

pub fn handle_connection_closed<T: Error>(peer_id: PeerId, cause: Option<T>) {
    trace!("Connection to {peer_id} closed: {cause:?}");
}

pub fn handle_incoming_connection(local_addr: Multiaddr, send_back_addr: Multiaddr) {
    trace!(
        "Incoming connection from remote addr {:?} to local addr {:?}",
        send_back_addr, local_addr
    );
}

pub fn handle_external_address_confirmed(address: Multiaddr) {
    info!("External address confirmed: {:?}", address);
}

pub fn handle_expired_listen_address(listener_id: ListenerId, address: Multiaddr) {
    debug!("Listener {:?} expired for {:?}", listener_id, address);
}
