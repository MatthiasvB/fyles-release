# 0015 — Android's network cost is the link's own capability

## Status

Accepted (2026-11). Partially supersedes [0008](0008-host-run-conditions-for-internet-mode.md):
Android no longer folds Data Saver into `NetworkCost::Metered`.

## Context

ADR 0008 lets each host count the OS asking background work to stay off as a metered link. On
Android that was read from `getRestrictBackgroundStatus() == RESTRICT_BACKGROUND_STATUS_ENABLED`.
That status answers more than whether Data Saver is on. It is also `ENABLED` when the user turns off
"Background data" for Fyles in the app's settings (`POLICY_REJECT_METERED_BACKGROUND`), whether or
not Data Saver is on.

Both settings restrict background traffic on metered networks only. On an unmetered network Android
lets the traffic through. Folding the status in therefore did nothing on a metered link, which
already read as metered. On an unmetered link it reported a cost Android does not apply. A Pixel 6a
with Background data off for Fyles reported its unmetered home Wi-Fi as metered, and Internet mode
stayed off there.

Apple's `isConstrained` and Windows' `BackgroundDataUsageRestricted` describe the current link, so
they keep their place in the cost.

## Decision

**On Android the cost is `NET_CAPABILITY_NOT_METERED` of the default network, and nothing else.**
`HostStateReporter` no longer reads `getRestrictBackgroundStatus` and no longer listens for
`ACTION_RESTRICT_BACKGROUND_CHANGED`.

## Consequences

- An unmetered network reads as unmetered under Data Saver and with Background data turned off.
  Android carries the DHT's traffic there in both cases.
- A metered network reads as metered as before, so no setting that restricts metered traffic is lost.

## Alternatives considered

- **Telling Data Saver apart from the app's own toggle.** Neither one applies to unmetered
  networks, so keeping either would repeat the bug.
- **Reading the restriction only on metered networks.** The verdict there is already metered, so
  the reading could never change it.
