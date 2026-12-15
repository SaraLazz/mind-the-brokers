# Verification of the overlay pilot — updated 12 November 2026

The protocol/observer suite passed all 67 tests:

```bash
python -m unittest discover -s tests -v
```

It covers ordered discovery, connection reuse, SUBACK/UNSUBACK, broker-specific
topics, 1,000 distinct candidates, probabilistic roles, relay selection,
stale retained messages, replay rejection, multihop return traffic, recovery,
controller restart, current-selection ACK matching, and measurement boundaries.
These offline tests use an in-memory MQTT fixture and a shortened PBKDF2 cost;
the production cipher settings are unchanged.

Three archive regression tests cover exclusion of temporary files (including
nested files), the reported atomic-rename race after directory enumeration,
and runs where the output directory is already the runtime directory. The
checkpoint fix excludes `.tmp` files while retaining completed JSON snapshots
and event logs. Unexpected runner exceptions are recorded as `runner_error`
rather than being mislabeled as timeouts.

Seven known-topic regression tests cover waiting for all independent plans,
inclusion of inactive relays, sorted indices, deduplication of colliding choices,
empty broker lists, experiment/window validation, actual subscription to only
selected indices on one connection, and cancellation before the manifest exists.
The immutable manifest contains no live connection or parent information.

Sixteen additional relay/transport regressions cover five-destination forwarding
with four stalled destinations, independent welcome/ACK and own/descendant ACK
flows, selecting a newer welcome after status preparation, retry-delay policy,
visible job errors, validity after connection setup, reconnect cleanup and loop
restart, late obsolete ACKs, nonblocking status reception, per-origin membership
ACK coalescing, preservation of general application results, and selection when
both a relay and clientc are present, and a delayed ACK failure from an obsolete
selection. See `RELAY_AUDIT.md` for findings and load limits.

Nine publish-only regressions verify rooted graphs without return ACKs, continued
rejection of cycles and stale welcomes, two distinct recent receipts from the
current session/selection, no controller status listener, no relay status
subscriptions or ACK publications, retained/replay rejection, relay recovery,
expiry of a multihop chain after the root stops, and per-client stable-window
reporting. Default bidirectional tests remain active.

The separate first-benchmark regression suite also passed its 43 tests. Its
implementation and previous experimental results were not changed for this pilot.

Additional integration checks used real Mosquitto MQTT listeners on three
private loopback addresses, QoS 1, and the original 100,000 PBKDF2 iterations:

- The real process runner converged with four clientb, three brokers and eight
  candidate topics, saved all CSV/JSON outputs, and confirmed cleanup of all
  retained topics used by each run, including the checkpoint-fix smoke test.
- A controlled test topology with two relays and two leaves verified the chain
  clientc → relay 1 → relay 2 → leaf, including two distinct acknowledgments
  reaching clientc and three seconds of observed validity. All four clientb
  were validated; three used indirect paths. Broker access in this test was
  restricted to create the multihop fixture; the pilot does not impose that
  topology or provide routing hints to its participants.
- A randomized run restricted to one controller broker reached all four nodes
  directly. With `--require-relay` enabled it correctly ended at its time limit:
  available relays do not guarantee that a participant selects an indirect path.
- The new `known-topics` runner converged with four clientb, three brokers and
  a 500-candidate window, visiting only the 3–4 planned topics per broker. All
  observed subscription attempts were checked against the publishers' choices;
  manifest/CSV output, per-client discovery timing, and retained cleanup passed.
  A subsequent ordinary `full` smoke test also converged.
- A controlled real-MQTT chain repeated the two-relay/three-hop test in
  `known-topics` mode with 500 candidates, the original KDF cost, and one
  planned topic on each broker. All four clientb were validated (one direct,
  three indirect). This is a transport/protocol fixture, not a prediction of
  which parents autonomous nodes will select in the public-broker pilot.

The relay audit then used 100 clientb plus clientc, ten loopback listeners,
500 candidates and the original encryption cost. High-load 5-second runs did
not converge and exposed the reconnect crash and status backlog. After fixes,
a 10-second welcome / 120-second validity run converged at 100/100 (28 direct,
72 indirect) with a 10-second observation window. A subsequent fresh-seed run
using the full 60-second stable window also converged at 100/100 (28 direct,
72 indirect), taking 183.88 seconds in total with 47 sampled relays. All 241
retained topics used in that final run were cleaned. These runs were outside
Docker's 4-CPU/4-GB quota and do not certify the remote PC or public brokers.

The publish-only runner was then verified with 100 clientb plus clientc, ten
loopback listeners, 500 candidates, welcome interval 10 s, validity 120 s and a
60-second stable window. It converged in 112.70 seconds: 41 direct, 59 indirect,
56 sampled relays. All 100 nodes satisfied the recent distinct-receipt check.
Application ACK counts were zero, no controller ACK file was created and the
controller recorded zero status subscriptions. All 283 experiment retained
topics were cleaned. An additional publish-only/full smoke test and an ordinary
bidirectional/full regression both converged. These local checks retain the
original AES-GCM/PBKDF2 settings and do not certify public broker performance.

The ordinary real-broker local smoke test can be repeated with a separately
installed Mosquitto executable:

```bash
python overlay_experiment/local_test.py --mosquitto /path/to/mosquitto
python overlay_experiment/local_test.py --mosquitto /path/to/mosquitto --discovery-mode known-topics --topic-count 500
python overlay_experiment/local_test.py --mosquitto /path/to/mosquitto --traffic-mode publish-only --discovery-mode known-topics --topic-count 500
```

It uses only 127.0.0.1–127.0.0.3 on port 1883. That port must be available.
Windows Docker Compose configuration was validated. The Docker image was not
built or run in this development environment. No public broker campaign was
started during these checks, and these small fixtures do not establish the
capacity of the user's remote PC.
