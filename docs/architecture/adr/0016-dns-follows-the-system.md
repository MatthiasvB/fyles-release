# 0016 — DNS follows the system's configuration as it changes

## Status

Accepted (2026-11). Partially supersedes [0013](0013-linux-through-nix.md): the units no longer
wait for a DNS server before starting the daemon.

## Context

The internet node resolves hostnames through libp2p's DNS transport. On desktop it was built with
`with_dns()`, which reads the system's DNS configuration once, when the swarm is built. Without a
`nameserver`, building failed, and the first build at startup turned that into a panic. At login on
NixOS the network often has not written one yet, so ADR 0013 made the units wait up to 30 seconds
for one. A node that changed networks also kept resolving through the old server until Internet
mode paused and resumed.

On Android and iOS the system configuration cannot be read that way, so the app sent every lookup
to Google's public DNS. That ignored Private DNS and VPNs, and told Google every name the app looked
up.

## Decision

**Every platform resolves through the fork's `SystemResolver`** (`libp2p-dns`, built with
`with_system_dns()` in `p2p_internet/src/event_loop.rs`).
- Android 10 and later answer through the system resolver itself (`android_res_nquery`), which
  follows the default network, Private DNS and VPNs.
- Elsewhere the configuration is read at each lookup: through libresolv on Apple platforms, from
  `/etc/resolv.conf` on other Unix systems, and from the network adapters on Windows. The inner
  resolver is rebuilt when the configuration changes, and a failed lookup is retried once if it
  changed in the meantime.

Building the swarm needs no DNS server. A lookup without one fails, and the next lookup tries again.
The units therefore start the daemon at once, and `wait-for-dns` is gone.

## Consequences

- The daemon starts offline and on a network without a DNS server. Only hostnames need DNS: the
  `/dnsaddr/` bootnodes and bootnodes the user gives as hostnames.
- A node that switches networks resolves through the new network's server from its next lookup.
- Mobile lookups no longer go to Google.
- Android 8 and 9 have no system resolver an app can call, so every lookup fails there. Internet
  mode still bootstraps through the bootnodes given as IP addresses. This is recorded in
  [Accepted Inconsistencies](../accepted-inconsistencies.md).
- The Nix units rely on the daemon in the release tarball. Daemons up to 0.7.1 still panic without
  a DNS server, so the units without the wait must not be exported before `nix/fyles-release.json`
  records a tarball whose daemon has `SystemResolver`.
- The resolver lives in the fork of rust-libp2p, which is one more change to carry until it is
  offered upstream.

## Alternatives considered

- **Keeping the wait.** It delays rather than prevents the panic, does nothing for a changed
  network, and helps only the Nix units.
- **Rebuilding the swarm when the network changes.** That drops every connection to renew one
  resolver.
- **A fixed public DNS server everywhere.** It needs no configuration, but ignores Private DNS, VPNs
  and local names, and sends every lookup to that server's operator.
- **A resolver in Fyles instead of the fork.** `libp2p-dns` had no public way to hand it one, so the
  fork needed changing either way, and the resolver is useful to the fork's other users.
