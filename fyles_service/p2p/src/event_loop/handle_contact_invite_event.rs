use std::sync::Arc;

use crypto::{DeSerCryptError, Encrypted, SerCryptError};
use libp2p::PeerId;
use libp2p::request_response::{self, Event, OutboundFailure};
use tokio::time::{Instant, sleep};
use tracing::{Instrument, debug, error, info, instrument, trace, warn};

use fyles_core::core::brain::{
    action::BrainAction,
    action_p2p::NetworkNodeAction,
    types::{ContactShareChallenge, ContactShareRedemption, SignedContactShare},
};
use fyles_core::library::util::duration_ext::DurationExt;
use fyles_core::library::util::util::TimeoutLock;

use crate::{
    behaviour::SessionErrorResponse,
    event_loop::{FileTracker, LocalNetworkSwarm, RefCountEventLoopData, with_swarm::WithSwarm},
    send_receive_traits::{
        request_registry::{RemovedRequest, RequestRegistry},
        session_responder::SessionResponder,
        session_send_receive::{
            ReceiveError, ReceivePayload, RemoteReceiveError, SessionReceive, SessionSend,
        },
    },
    sessions::SessionEstablishmentError,
};

impl<T: FileTracker + 'static, S: LocalNetworkSwarm + 'static> RefCountEventLoopData<T, S> {
    #[instrument(skip_all)]
    pub fn handle_contact_share_event(
        self,
        event: Event<Encrypted<ContactShareChallenge>, ShareResponse>,
    ) {
        tokio::spawn(async move {
            match event {
                Event::Message {
                    peer,
                    message,
                    ..
                } => {
                    match message {
                        request_response::Message::Request {
                            request,
                            channel,
                            request_id,
                            ..
                        } => {
                            debug!("Received contact invite request from {peer}");
                            tokio::spawn(async move {
                                if let Some(response) = self.decrypt_respond(peer, request, request_id).await {
                                    self.with_swarm(move |swarm| {
                                        if swarm.get_contact_share_behaviour().send_response(
                                            channel,
                                            response.map_err(|_e| SessionErrorResponse::CryptError),
                                        ).is_err() {
                                            warn!(?peer, "Unable to send response to peer");
                                        };
                                    })
                                } else {
                                    self.reject_contact_share(peer).await;
                                }
                            }.in_current_span());
                        }
                        request_response::Message::Response {
                            response,
                            request_id,
                        } => {
                            self.receive_encrypted_response(peer, request_id, share_payload(response), &self.contact_invite_challenge_request_registry).await;
                        }
                    }
                }
                Event::OutboundFailure {
                    peer,
                    connection_id,
                    request_id,
                    error,
                } => {
                    error!(
                        "Outbound failure: {error:?} for peer {peer} with connection {connection_id} and request {request_id}"
                    );
                    // Not the exact right action, but good enough for now
                    self.brain_action_sender.send(BrainAction::NetworkNode(NetworkNodeAction::ContactShareGotRejected)).await.expect("Sending to work");
                }
                Event::InboundFailure {
                    peer,
                    connection_id,
                    request_id,
                    error,
                } => {
                    error!(
                        "Inbound failure: {error:?} for peer {peer} with connection {connection_id} and request {request_id}"
                    );
                    // Not the exact right action, but good enough for now
                    self.brain_action_sender.send(BrainAction::NetworkNode(NetworkNodeAction::ContactShareGotRejected)).await.expect("Sending to work");
                }
                Event::ResponseSent {
                    peer,
                    ..
                } => {
                    trace!("Response sent to {peer:?}");
                }
            }
        }.in_current_span());
    }

    #[instrument(skip_all)]
    pub fn handle_contact_share_v2_event(
        self,
        event: Event<Encrypted<ContactShareRedemption>, ShareResponse>,
    ) {
        tokio::spawn(
            async move {
                match event {
                    Event::Message { peer, message, .. } => match message {
                        request_response::Message::Request {
                            request,
                            channel,
                            request_id,
                            ..
                        } => {
                            debug!("Received contact share redemption from {peer}");
                            match self.decrypt_respond(peer, request, request_id).await {
                                Some(response) => self.with_swarm(move |swarm| {
                                    if swarm
                                        .get_contact_share_v2_behaviour()
                                        .send_response(
                                            channel,
                                            response.map_err(|_e| SessionErrorResponse::CryptError),
                                        )
                                        .is_err()
                                    {
                                        warn!(?peer, "Unable to send response to peer");
                                    };
                                }),
                                None => self.reject_contact_share(peer).await,
                            }
                        }
                        request_response::Message::Response {
                            response,
                            request_id,
                        } => {
                            self.receive_encrypted_response(
                                peer,
                                request_id,
                                share_payload(response),
                                &self.contact_share_v2_request_registry,
                            )
                            .await;
                        }
                    },
                    Event::OutboundFailure {
                        peer,
                        request_id,
                        error: OutboundFailure::UnsupportedProtocols,
                        ..
                    } => {
                        // `send_internal` registers the redemption only after the swarm has sent
                        // it, and the event loop keeps polling in between. A peer without contact
                        // share v2 rejects the protocol fast enough to overtake the registration,
                        // so the redemption is looked up again for a moment before it counts as gone.
                        let deadline = Instant::now() + 1.seconds();
                        let removed = loop {
                            let removed =
                                RequestRegistry::<ContactShareRedemption>::remove_request(
                                    &self, request_id,
                                )
                                .await;
                            if removed.is_some() || Instant::now() >= deadline {
                                break removed;
                            }
                            sleep(10.millis()).await;
                        };
                        match removed {
                            Some(RemovedRequest {
                                request: Some(redemption),
                                ..
                            }) => {
                                info!(
                                    ?peer,
                                    "Peer predates contact share v2, redeeming the code alone"
                                );
                                if redemption.scanner.is_some() {
                                    self.own_contact_dropped_for
                                        .timeout_lock()
                                        .await
                                        .insert(peer);
                                }
                                let _ = self.send_request(peer, None, redemption.code).await;
                            }
                            _ => {
                                error!(?peer, "Redemption to fall back on is no longer registered")
                            }
                        }
                    }
                    Event::OutboundFailure {
                        peer,
                        request_id,
                        error,
                        ..
                    } => {
                        error!(
                            ?peer,
                            ?request_id,
                            ?error,
                            "Contact share redemption failed"
                        );
                        self.brain_action_sender
                            .send(BrainAction::NetworkNode(
                                NetworkNodeAction::ContactShareGotRejected,
                            ))
                            .await
                            .expect("Sending to work");
                    }
                    Event::InboundFailure {
                        peer,
                        request_id,
                        error,
                        ..
                    } => {
                        error!(
                            ?peer,
                            ?request_id,
                            ?error,
                            "Inbound contact share redemption failed"
                        );
                    }
                    Event::ResponseSent { peer, .. } => {
                        trace!("Response sent to {peer:?}");
                    }
                }
            }
            .in_current_span(),
        );
    }

    /// No response goes back, to make brute forcing harder.
    async fn reject_contact_share(&self, peer: PeerId) {
        warn!("Invalid contact share code from {peer}");
        let res = self
            .brain_action_sender
            .send(BrainAction::NetworkNode(
                NetworkNodeAction::RejectedContactShare,
            ))
            .await;
        if res.is_err() {
            error!("Send error");
        }
    }
}

type ShareResponse = Result<Encrypted<SignedContactShare>, SessionErrorResponse>;

fn share_payload(
    response: ShareResponse,
) -> ReceivePayload<
    SignedContactShare,
    OutboundFailure,
    DeSerCryptError,
    SerCryptError,
    Arc<SessionEstablishmentError>,
> {
    match response {
        Ok(response) => ReceivePayload::Response(response),
        Err(SessionErrorResponse::MissingSession) => ReceivePayload::ReceiveError(
            ReceiveError::RemoteError(RemoteReceiveError::MissingSession),
        ),
        Err(SessionErrorResponse::CryptError) => ReceivePayload::ReceiveError(
            ReceiveError::RemoteError(RemoteReceiveError::CannotDecrypt),
        ),
    }
}
