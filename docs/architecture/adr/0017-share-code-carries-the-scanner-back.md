# 0017 — A share code carries the scanner's contact back

## Status

Accepted (2026-11)

## Context

A contact share is a QR code. Its first frame holds the sharer's peer ID and a one-time code, and
the rest of the frames hold the sharer's whole contact. On the same network, the scanner redeems the
code over `/fyles/contact-invite/0.1.0` after the first frame and gets the sharer's signed contact
back, without scanning the rest. Contacts still travelled one way. For the sharer to learn the
scanner, the two had to scan a second QR code the other way round.

The code was also not one-time. The sharer only checked that it was registered and never removed it,
so anyone who saw it could redeem it during its 2 minutes. Closing the QR page did not unregister it.

## Decision

**The redemption gets a new version that can carry the scanner's contact next to the code.**
`/fyles/contact-invite/0.2.0` sends `ContactShareRedemption { code, scanner }`, where `scanner` is the
scanner's signed contact, or nothing. It is optional so that a scanner can keep its contact, and so
that sending it can be switched off later without another version. The response is the same as on
v1, the sharer's signed contact. A new version keeps one request per redemption and leaves room for
the request to grow. A separate reply protocol would need its own authorization and a second round
trip.

**The two versions run side by side,** like `/file-push/0.2.0` and `0.3.0`:
- The scanner sends v2 first. If the sharer does not speak it, the dial fails with
  `UnsupportedProtocols`, and the scanner sends the code alone on v1 at once.
- The sharer serves both. A redemption on v1 carries no contact, so nothing is offered back.

**A code is redeemed once.** The sharer removes the code when it answers it, and the app unregisters
the shown code when the QR page closes.

**The scanner is asked once it knows the sharer can be reached.** After the first frame, the
scanner's node probes the sharer while scanning goes on. If the sharer answers, the scanner's app
pauses scanning and asks how to go on: exchange over the network and send its own contact, exchange
without sending it, or keep scanning every frame. Dismissing the question keeps scanning. If the
sharer does not answer, nothing is asked, and the scan carries on as before.

**The probe is a connection.** The node answers at once if it is connected to the sharer, and
otherwise dials the sharer's PeerId and waits up to 3 seconds. A connection comes up only after the
Noise handshake, which authenticates the remote PeerId, so it proves the redemption can reach
exactly the peer in the QR code. An mDNS entry alone proves less: it stays until its record expires,
and multicast can arrive where unicast is blocked. A ping protocol would prove nothing a connection
does not, and libp2p's own ping runs on a timer rather than on demand. Contact sharing is meant for
devices on the same network, and nothing is done to reach the sharer over the internet. A dial that
happens to succeed that way within the 3 seconds is fine. Like every request-response protocol in
Fyles, contact share never travels over a relay (`with_relay_for_requests(false)`).

**The sharer decides whether to add the scanner back.** When the scanner sends its contact, the
sharer's app shows a pop-up over the QR page with the scanner's name, which the sharer can edit. It
says why it appeared and that adding back is optional. Nothing is stored until the sharer accepts.
The scanner's contact is offered only when its signature verifies and the sharer does not know it
yet.

**A new code appears only after the sharer acts.** After answering the pop-up, by accepting or
declining, the page shows a fresh code. When a redemption brings nothing to offer, because the
scanner kept its contact, is on v1 or is already a contact, the page says the code was used and offers a button for a new
one. No code is ever reissued automatically, so nobody can collect the sharer's contact or push
contacts at the sharer faster than the sharer answers. One code carries at most one contact back,
and the next code waits for the answer, so offers never queue.

**Accepting discards the session the offer came over.** That session was set up before the sharer
knew the scanner and authenticates nobody on the sharer's side. The scanner has usually discarded its
own copy already, once it stored the sharer, and then whatever either side sends next sets up a
fresh session anyway. The sharer's discard covers the case where the scanner did not.

## Consequences

- One scan exchanges both contacts when both devices are on the same network, the scanner chooses
  to send its contact and the sharer accepts.
- A scanner that sends its contact does so before the sharer has checked the code. It reaches only
  the peer named in the QR code, but it arrives even if the code has expired or was already used.
- A sharer the node has no address for yet, typically one mDNS has not found, does not answer the
  probe. The scanner is then not asked and scans every frame, as before this change.
- Two people cannot use one code. The design assumes the network answers before a second person
  could scan the same frame. A second scanner's redemption gets no answer, and it can still read the
  sharer's contact from all of the frames.
- Builds before this change still redeem on v1 and still answer v1. They never see an offer. A
  scanner cannot tell in advance whether the sharer speaks v2, because a connection does not say
  which protocols the peer supports. When the fallback drops the contact a scanner chose to send,
  the scanner is told once the sharer's contact arrives, so it knows the sharer has to scan its
  code instead.
- v1 stays until those builds are retired. Its removal is recorded in `todo/TechnicalTodo.md`.

## Alternatives considered

- **Appending the scanner's contact to the v1 request.** Old sharers would ignore the extra bytes,
  because decryption reads one value and drops what follows. But new sharers could not tell an old
  request from a cut-off one without a fallback, and the request would rest on that quirk.
- **A separate reply protocol after the redemption.** It needs no version bump, but the sharer
  would have to remember which peer redeemed which code to authorize the reply, and every exchange
  would cost a second round trip.
- **Asking the scanner without probing first.** The question would appear for sharers the
  redemption cannot reach, and answering it would then lead nowhere.
- **Reissuing the code right after a redemption.** It lets a group scan one page in turn, but it
  lets anyone collect contacts from an unattended page.
