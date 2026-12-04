use fyles_core::core::brain::action_client::ClientAction;
use fyles_core::core::brain::types::{
    BrainRequest, ContactShareChallenge, ContactShareOffer, ContactShareOfferAcceptance,
    ContactShareRedemptionRequest,
};
use fyles_core::core::domain_models::{
    ContactId, CreateFilerequest, FilerequestAccess, PeerIdWrapper,
};
use fyles_core::library::util::duration_ext::DurationExt;
use fyles_core::library::wire::api::{
    ContactShareCodeRedeemed, ContactShareOfferProto, ReceivedContactShareOverNetwork,
    ServerMessage, server_message,
};
use libp2p::PeerId;
use libp2p::identity::Keypair;
use tokio::sync::mpsc::Receiver;
use tokio::time::timeout;

use super::test_utils::*;
use crate::behaviour::LocalNetworkBehaviour;
use crate::types::Wrap;

async fn issue_challenge(sharer: &RunningP2pTestHarness) -> ContactShareChallenge {
    let (request, response) = BrainRequest::with_receiver(());
    sharer
        .act(ClientAction::RegisterContactShareChallenge(request))
        .await;
    response.await.expect("issuing a challenge to work")
}

async fn redeem(
    scanner: &RunningP2pTestHarness,
    sharer: &RunningP2pTestHarness,
    challenge: ContactShareChallenge,
) {
    redeem_choosing(scanner, sharer, challenge, true).await;
}

async fn redeem_choosing(
    scanner: &RunningP2pTestHarness,
    sharer: &RunningP2pTestHarness,
    challenge: ContactShareChallenge,
    share_own_contact: bool,
) {
    let (request, response) = BrainRequest::with_receiver(ContactShareRedemptionRequest {
        code: challenge,
        peer: sharer.peer_id.wrap(),
        share_own_contact,
    });
    scanner
        .act(ClientAction::UseContactShareChallenge(request))
        .await;
    response.await.expect("redeeming a challenge to work");
}

async fn probe(prober: &RunningP2pTestHarness, peer: PeerId) -> bool {
    let (request, response) = BrainRequest::with_receiver(peer.wrap());
    prober.act(ClientAction::ProbePeer(request)).await;
    response.await.expect("probing to answer")
}

async fn has_contact(harness: &RunningP2pTestHarness, id: &ContactId) -> bool {
    harness
        .db
        .get_contacts()
        .await
        .unwrap()
        .iter()
        .any(|c| c.id == *id)
}

async fn await_contact(harness: &RunningP2pTestHarness, id: &ContactId) -> bool {
    timeout(5.seconds(), async {
        while !has_contact(harness, id).await {
            tokio::time::sleep(50.millis()).await;
        }
    })
    .await
    .is_ok()
}

/// A sharer whose pushes to its app the test reads, and a scanner connected to it.
async fn watched_sharer_and_scanner(
    sharer_behaviour: fn(&Keypair) -> LocalNetworkBehaviour,
) -> (
    RunningP2pTestHarness,
    Receiver<ServerMessage>,
    RunningP2pTestHarness,
) {
    let (sharer, sharer_pushes, scanner, mut scanner_pushes) = both_watched(sharer_behaviour).await;
    tokio::spawn(async move { while scanner_pushes.recv().await.is_some() {} });
    (sharer, sharer_pushes, scanner)
}

/// A sharer and a scanner connected to it, whose pushes to their apps the test reads.
async fn both_watched(
    sharer_behaviour: fn(&Keypair) -> LocalNetworkBehaviour,
) -> (
    RunningP2pTestHarness,
    Receiver<ServerMessage>,
    RunningP2pTestHarness,
    Receiver<ServerMessage>,
) {
    let (factory, node_info, peer_id) = swarm_factory_with(None, sharer_behaviour);
    let mut sharer = IdleP2pTestHarness::new(factory, node_info, peer_id, None, None).await;
    let mut scanner = IdleP2pTestHarness::default().await;
    sharer.listen_external().await;
    scanner.connect(&mut sharer).await;
    let mut sharer = sharer.initialize().await;
    let mut scanner = scanner.initialize().await;
    let sharer_pushes = take_pushes(&mut sharer);
    let scanner_pushes = take_pushes(&mut scanner);
    (
        sharer.run().await,
        sharer_pushes,
        scanner.run().await,
        scanner_pushes,
    )
}

fn take_pushes(harness: &mut InitializingP2pTestHarness) -> Receiver<ServerMessage> {
    harness
        .client_push_receiver
        .take()
        .expect("nobody to have taken the pushes yet")
}

async fn next_share_received(
    pushes: &mut Receiver<ServerMessage>,
) -> ReceivedContactShareOverNetwork {
    timeout(5.seconds(), async {
        loop {
            let push = pushes.recv().await.expect("the brain to keep pushing");
            if let Some(server_message::Message::ReceivedContactShareOverNetwork(received)) =
                push.message
            {
                return received;
            }
        }
    })
    .await
    .expect("the scanner to report the stored share")
}

async fn next_redemption(pushes: &mut Receiver<ServerMessage>) -> ContactShareCodeRedeemed {
    timeout(5.seconds(), async {
        loop {
            let push = pushes.recv().await.expect("the brain to keep pushing");
            if let Some(server_message::Message::ContactShareCodeRedeemed(redeemed)) = push.message
            {
                return redeemed;
            }
        }
    })
    .await
    .expect("the sharer to report the redemption")
}

async fn accept(sharer: &RunningP2pTestHarness, offer: ContactShareOfferProto) {
    let offer = ContactShareOffer {
        share: offer
            .share
            .expect("an offer to carry a share")
            .try_into()
            .expect("the offered share to decode"),
        peer: PeerIdWrapper(offer.peer_id),
    };
    let (request, response) = BrainRequest::with_receiver(ContactShareOfferAcceptance {
        offer,
        user_edited_name: None,
    });
    sharer
        .act(ClientAction::AcceptContactShareOffer(request))
        .await;
    response
        .await
        .expect("Sender not dropped")
        .expect("accepting the offer to work");
}

#[tokio::test(flavor = "multi_thread")]
async fn redeeming_a_share_code_stores_the_sharer_as_a_contact() {
    let (sharer, scanner) = connected_running_pair().await;
    let sharer_id = sharer
        .get_sharable_self_contact()
        .await
        .contact_unverified()
        .id();

    let challenge = issue_challenge(&sharer).await;
    redeem(&scanner, &sharer, challenge).await;

    assert!(
        await_contact(&scanner, &sharer_id).await,
        "redeeming the sharer's code should store the sharer as a contact"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_wrong_share_code_stores_nothing() {
    let (sharer, scanner) = connected_running_pair().await;
    let sharer_id = sharer
        .get_sharable_self_contact()
        .await
        .contact_unverified()
        .id();

    issue_challenge(&sharer).await;
    redeem(&scanner, &sharer, ContactShareChallenge(vec![0xab; 32])).await;

    assert!(
        !await_contact(&scanner, &sharer_id).await,
        "the sharer must not answer a code it never issued"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_share_code_works_only_once() {
    let mut sharer = IdleP2pTestHarness::default().await;
    let mut first = IdleP2pTestHarness::default().await;
    let mut second = IdleP2pTestHarness::default().await;
    sharer.listen_external().await;
    first.connect(&mut sharer).await;
    second.connect(&mut sharer).await;
    let sharer = sharer.run().await;
    let first = first.run().await;
    let second = second.run().await;
    let sharer_id = sharer
        .get_sharable_self_contact()
        .await
        .contact_unverified()
        .id();

    let challenge = issue_challenge(&sharer).await;
    redeem(&first, &sharer, challenge.clone()).await;
    assert!(
        await_contact(&first, &sharer_id).await,
        "the first redemption should store the sharer as a contact"
    );

    redeem(&second, &sharer, challenge).await;
    assert!(
        !await_contact(&second, &sharer_id).await,
        "a code that was redeemed once must not work again"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn one_share_code_exchanges_both_contacts() {
    let (sharer, mut pushes, scanner, mut scanner_pushes) =
        both_watched(LocalNetworkBehaviour::new).await;
    let scanner_id = scanner.node_info.self_contact_keys.id();

    learn_contact_of(&sharer, &scanner).await;
    let offer = next_redemption(&mut pushes)
        .await
        .offer
        .expect("the scanner's contact to be offered to the sharer");
    assert_eq!(offer.peer_id, scanner.peer_id.to_string());
    assert!(
        !next_share_received(&mut scanner_pushes)
            .await
            .own_contact_dropped
    );
    assert!(
        !has_contact(&sharer, &scanner_id).await,
        "an offer must wait for the sharer to accept it"
    );

    accept(&sharer, offer).await;
    assert!(
        has_contact(&sharer, &scanner_id).await,
        "accepting the offer should store the scanner as a contact"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_scanner_can_redeem_without_sending_its_contact() {
    let (sharer, mut pushes, scanner) =
        watched_sharer_and_scanner(LocalNetworkBehaviour::new).await;
    let sharer_id = sharer
        .get_sharable_self_contact()
        .await
        .contact_unverified()
        .id();

    let challenge = issue_challenge(&sharer).await;
    redeem_choosing(&scanner, &sharer, challenge, false).await;

    assert!(
        await_contact(&scanner, &sharer_id).await,
        "the scanner should store the sharer either way"
    );
    assert!(
        next_redemption(&mut pushes).await.offer.is_none(),
        "a scanner that kept its contact has nothing to offer back"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_probe_reaches_a_connected_peer_and_not_an_unknown_one() {
    let (sharer, scanner) = connected_running_pair().await;

    assert!(probe(&scanner, sharer.peer_id).await);
    assert!(
        !probe(&scanner, PeerId::random()).await,
        "a peer with no known address cannot be dialed"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sharer_without_contact_share_v2_still_gives_its_contact() {
    let (sharer, mut sharer_pushes, scanner, mut scanner_pushes) =
        both_watched(LocalNetworkBehaviour::contact_share_v1_only).await;

    learn_contact_of(&sharer, &scanner).await;
    assert!(
        next_redemption(&mut sharer_pushes).await.offer.is_none(),
        "a code redeemed over v1 carries no contact back"
    );
    assert!(
        next_share_received(&mut scanner_pushes)
            .await
            .own_contact_dropped,
        "the scanner should learn that its contact never arrived"
    );

    let challenge = issue_challenge(&sharer).await;
    redeem_choosing(&scanner, &sharer, challenge, false).await;
    assert!(
        !next_share_received(&mut scanner_pushes)
            .await
            .own_contact_dropped,
        "a scanner that kept its contact lost nothing"
    );
}

/// Redeems `sharer`'s code on `scanner`, which teaches only the scanner the sharer's contact.
async fn learn_contact_of(sharer: &RunningP2pTestHarness, scanner: &RunningP2pTestHarness) {
    let sharer_id = sharer
        .get_sharable_self_contact()
        .await
        .contact_unverified()
        .id();
    let challenge = issue_challenge(sharer).await;
    redeem(scanner, sharer, challenge).await;
    assert!(
        await_contact(scanner, &sharer_id).await,
        "redeeming the code should store the sharer as a contact"
    );
}

/// Sends a file to a private file request of `owner` that admits only `sender`.
async fn send_privately(sender: &RunningP2pTestHarness, owner: &RunningP2pTestHarness) {
    let (request, response) = BrainRequest::with_receiver(CreateFilerequest {
        title: "Private".into(),
        description: String::new(),
        access: FilerequestAccess::Audience {
            contact_ids: vec![sender.node_info.self_contact_keys.id()],
        },
        is_active: true,
    });
    owner.act(ClientAction::CreateFilerequest(request)).await;
    let id = response
        .await
        .expect("Sender not dropped")
        .expect("Creation successful");
    let remote = sender
        .create_remote_filerequest(owner, id.0, "Private")
        .await;
    sender
        .send_files_and_wait(remote, vec![10_000], 5.seconds(), 50.millis())
        .await
        .expect("the sender should reach the owner's private file request");
}

enum Exchange {
    /// Only the scanner redeems a code, and the sharer leaves the scanner's contact unanswered,
    /// so only the scanner knows the other.
    OneWay,
    /// Each redeems the other's code.
    BothWays,
    /// The scanner redeems a code, and the sharer accepts the scanner's contact it carried back.
    OneCodeAndItsOffer,
}

/// The codes are redeemed over a session set up before either side knew the other. The owner of a
/// private file request has to know the sender, while the sender need not know the owner.
async fn send_privately_after_redeeming(exchange: Exchange) {
    let (sharer, mut pushes, scanner) =
        watched_sharer_and_scanner(LocalNetworkBehaviour::new).await;

    learn_contact_of(&sharer, &scanner).await;
    let both_know_each_other = match exchange {
        Exchange::OneWay => false,
        Exchange::BothWays => {
            learn_contact_of(&scanner, &sharer).await;
            true
        }
        Exchange::OneCodeAndItsOffer => {
            let offer = next_redemption(&mut pushes)
                .await
                .offer
                .expect("the scanner's contact to be offered to the sharer");
            accept(&sharer, offer).await;
            true
        }
    };

    send_privately(&sharer, &scanner).await;
    if both_know_each_other {
        send_privately(&scanner, &sharer).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
#[test_log::test]
async fn the_sharer_can_send_privately_to_whoever_redeemed_its_code() {
    send_privately_after_redeeming(Exchange::OneWay).await;
}

#[tokio::test(flavor = "multi_thread")]
#[test_log::test]
async fn contacts_who_redeemed_each_others_codes_can_send_each_other_files_privately() {
    send_privately_after_redeeming(Exchange::BothWays).await;
}

#[tokio::test(flavor = "multi_thread")]
#[test_log::test]
async fn contacts_exchanged_through_one_code_can_send_each_other_files_privately() {
    send_privately_after_redeeming(Exchange::OneCodeAndItsOffer).await;
}
