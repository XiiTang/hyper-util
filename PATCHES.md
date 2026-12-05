# Boundless hyper-util patches

Based on upstream `v0.1.21` (`23a868965964c1d6bb1b94f30ba4c420a4bebe7c`).
Retain upstream history and license; keep application behavior outside this fork.
The patches were first written on `v0.1.20` (`b23a13e2b7ee73e15ba008cd9b19dcd2d3861957`)
and earlier commits. Comparisons and evidence naming those bases are historical.
The current qualification is 93 hyper-util tests passed at `22e01162` (pool run
`rt-dfc74e0a3c4240e58f42677afa619bc7`). It covers the proxy tunnel, the pool
and the legacy client.

Boundless consumes a full commit SHA. Before updating that pin, compare with the
upstream release and run both fork and downstream regressions.

## Retired by 0.1.21: SOCKS URI normalization (historical)

On 0.1.20 the fork normalized URI IPv6 brackets before connection setup, using
the shared upstream helper from #302/#306. Release 0.1.21 contains that
normalization, so the fork carries no code for it. The regression
`cargo test --features full --lib uri_hosts_preserve_socks_address_types` stays.
It checks exact SOCKS handshake bytes for IPv6, IPv4 and domains, including
both DNS modes for literals.

## Release-covered proxy and idle behavior

Release 0.1.21 takes the SOCKS URI normalization, fragmented reply parser and
idle timer cancellation at an empty pool. The typed SOCKS5 observation remains
at the reply reader and uses the released parser. The release CONNECT response
parser supplies the head boundary. The retained interim and refusal policy
keeps any successful 2xx and stops at that boundary so the original transport
still owns subsequent tunnel bytes.

## Preserve an unstarted reused-connection failure (driver plan v23 W7a, Rule 8)

At 66402f8, and unchanged at v0.1.21 (`src/client/legacy/client.rs:254-261`,
`is_canceled` private at :1701), `src/client/legacy/client.rs:257-261` returns the native
error when `retry_canceled_requests(false)` is set, discarding the
`connection_reused` fact. `Error::is_canceled` is private (:1659 at 66402f8) and cannot
distinguish that case from other cancellations. The caller cannot identify
which requests it may resend without parsing text or guessing.

`Error::is_unstarted_on_reused_connection()` now reports the conjunction
already proven by the legacy client's recovered-request branch and its
pool's reused flag. The existing return point is the one checkpoint; a
private error field, initialized false in both constructors, retains the
fact, with no public setter. Error kind, source and connection information
are preserved. Existing retry configuration and its `true` default stay.
This adds no per-attempt callback and performs no additional send.

`tests/reused_connection_retry.rs` holds the native connection driver,
queues a request on a reused connection, then removes that driver before
it can take the request. With retry off there is one dial and one warm-up
wire request, and the returned error retains the fact. With the untouched
default there is a second dial and request. Clearing only the retained
fact reproduces the regression (exit 101); the fixed focused test passes
(exit 0). The test waits on driver and peer state, with a timeout only as
hang protection.

On macOS arm64, Rust 1.98.1, `cargo test --all-features` passes:
127 tests, nine ignored (exit 0). `cargo fmt --all --check` passes
(exit 0). Strict `cargo clippy --all-features --all-targets -- -D warnings`
exits 101 both on untouched 66402f8 and this patch, with identical error
categories: 17 library and 22 library-test diagnostics, including pool
comment style, large request errors, old constructors and server reborrows.
No lint is suppressed or unrelated repair included. The current formatter
normalizes one import's order in the existing tunnel module.

## Restore immediate malformed CONNECT rejection (F11)

Start from upstream b23a13e2 `src/client/legacy/connect/proxy/tunnel.rs:206-229`:
it classifies a received reply immediately and rejects an invalid prefix.
The retained fork parser now runs its existing httparse parser after each
byte instead of waiting for the header terminator. Partial valid headers keep
waiting; malformed bytes fail immediately. The only needed differences from
upstream remain fragmented-prefix tolerance, informational/2xx parsing, and
one-byte reads that leave early tunnel bytes in the original transport.
`an_invalid_connect_prefix_is_rejected_while_the_proxy_stays_open` drives the
invalid-prefix path; `fragmented_connect_preserves_bytes_following_the_response_header`
keeps the existing tunnel-boundary regression.

On macOS arm64 with consumer Rust 1.97.0 and its pinned hyper/h2, all-feature
tests and formatting pass. Strict all-target Clippy is blocked by unchanged
code (15 library and 20 library-test diagnostics in pool, client/cache, DNS,
constructors and server reborrows). No diagnostic names the touched parser or
regression, and those other source files are unchanged from the base.

## Preserve immediate final CONNECT refusal (review B F11)

Start from upstream b23a13e2 `connect/proxy/tunnel.rs:225-228`: a known 407
answers ProxyAuthRequired immediately; other final refusals answer
TunnelUnsuccessful without awaiting headers or EOF. Port those same exits
before the incremental parser's Partial continuation. The necessary fork
difference remains tolerance for fragmented valid informational/2xx heads,
with one-byte reads preserving the tunnel-byte boundary. A parsed final
refusal needs no rest-of-head wait. Invalid syntax, I/O errors, EOF and the
8192-byte budget retain their existing exits.

`final_connect_refusals_are_reported_while_the_proxy_stays_open` supplies
only a 407 or 403 status line and keeps the real TCP proxy open until its
client closes. At 8cec82b7 the first case hangs (test exits 101); after this
change both retain their distinct refusal and the peer sees closure.
Fragmented success and early tunnel bytes remain covered by the existing
regression.

On macOS arm64 with consumer Rust 1.97.0 and pinned hyper/h2, all-feature
tests (including both held-open refusals) and fmt pass (exit 0). Strict
all-target Clippy still reports the previously reviewed 15 library / 20
library-test diagnostics in unchanged files; no parser or new-test diagnostic
is reported. That baseline blocker is retained, with no suppression/repair.

## Reject every already-refused CONNECT status (review B recheck F11)

Start from upstream b23a13e2 `connect/proxy/tunnel.rs:216-228`: after the
special 407 result, unsupported replies take TunnelUnsuccessful without
waiting for more headers. The previous incremental classifier omitted
parsed 0xx codes and could wait forever on a held-open 099 status line.
At that same checkpoint, retain only 100 and 102..=299 while waiting for
the head boundary; any other parsed status is refused, with 407 still
ProxyAuthRequired and 101 still TunnelUnsuccessful. An unparsed status
continues parsing. The necessary upstream differences remain fragmented
valid informational/success heads and one-byte reads preserving tunnel
bytes. No new parser, retry or timeout mechanism is added.

Extend `final_connect_refusals_are_reported_while_the_proxy_stays_open`
with 099 and 101 alongside 407/403. With only the test change at 1e7e8fa0,
the held-open 099 case times out (exit 101); after this correction all
four refuse immediately while the peer remains open, preserving their
distinct errors. All-feature tests, including fragmented success and
early tunnel bytes, and fmt pass with consumer Rust 1.97.0 and pinned
hyper/h2 (exit 0). Strict all-target Clippy still exits 101 with the same
15 library / 20 library-test diagnostics in unchanged files; none names
this classifier or regression. No baseline repair or suppression.

## W17b opener admission and transport custody

Ported only SocketAdmission, SocketAdmissionRefused, SocketConnector and
OwnedTransport from 41f87272, plus guarded SOCKS error extraction. The current
1f833099 CONNECT, IPv6 and reused-connection fixes remain. No PoolLimit or
legacy pool rewrite is ported.

At upstream d480d9f8 and pinned http.rs::call_async, native DNS is collected
into an unguarded Vec before candidate connect. Collection now borrows the
original iterator and retains it through candidate destruction, including
future cancellation. The TCP race and timeouts remain upstream's.
SocketConnecting destroys a failed/cancelled native dial before its opaque
guard; successful streams retain it through map and TLS/proxy extraction.
SocketAdmissionRefused::new marks caller admission of DNS query/results as
well as socket admission, so a SOCKS adapter can stop fallback without
stringifying the original error. Ordinary native failures stay unmarked.

Regression ports: tests/socket_ownership.rs and connect::owned::tests.
Boundless supplies the account, route and DNS ownership tests.

The two Service implementations for HttpConnector and SocketConnector now require
`R::Addrs: Send`. This intentional minimal restriction keeps resolution custody
across the asynchronous dial: upstream consumes the iterator into SocketAddrs
before dialing, which would drop Boundless's DNS admission early. Both consumers
(Boundless and its reqwest fork) already supply Send iterators. This bound at
those two implementations is the only signature change required by the custody
port; no other public signature is changed.

W17b port validation on macOS arm64 with consumer Rust 1.97.0: the four
socket-ownership integration tests and the OwnedTransport extraction unit test
pass (exit 0), using the consumer's pinned hyper/h2. Strict `cargo clippy
--features full --lib --tests -- -D warnings` exits 101: 15 library and 22
library-test diagnostics in unchanged pool/client/cache, old constructors,
DNS and server/test code. None names owned.rs, socket.rs or the retained
resolver-iterator change. The diagnostic expressions and signatures remain in
base 1f833099; no unrelated cleanup or lint suppression is included.

The continuation also passes `pending_native_dial_keeps_the_collected_resolution_until_cancelled`
at the real nonblocking TCP dial: an immediately ready resolver returns a guarded
iterator, collection must retain that guard while the dial is pending, and
cancellation destroys it. Upstream's consuming collection drops it before that
point. All five socket-ownership tests now pass (exit 0); with the extraction
unit test this is six focused tests. No public or production API changed in
this test follow-up.


## W5-D8: returned error and received reply fidelity

Upstream d480d9f8, and still v0.1.21 (`src/client/legacy/connect/proxy/tunnel.rs:211-228`),
discards CONNECT heads/status and consumed SOCKS replies
at error exits; SocksError exposes no I/O source. Retain only already read
head/consumed reply bytes and original authentication status in returned error
wrappers, before parser advancement or bool/enum reduction. Expose existing
I/O sources; callers still extract generic lower connector errors through the
existing connection_error API. No connector bounds change.
The pinned immediate CONNECT refusal, informational/success parsing, early
tunnel-byte preservation, receive bounds and SOCKS addressing remain. No read
is added to finish evidence; malformed replies retain only examined prefixes.
Release 0.1.21's `tunnel` tests for 407, 500 and a malformed status match the
bare refusal; with this patch the refusal arrives inside `Response`, so those
tests assert its parsed status and the inner refusal.

Historical regression evidence, before the 0.1.21 rebuild, on macOS arm64, Rust 1.98.1, through build-slot:

- `cargo test -p hyper-util --locked --features full --config <consumer patches> -- final_connect_refusals failed_socks_exchanges fragmented_connect failed_connect_reads returned_source_tests`: exit 0, five tests passed. Real CONNECT peers cover immediate final refusal, exact EOF/8192-byte prefixes and preserved early tunnel bytes. SOCKS peers cover original authentication status and an examined malformed command prefix; the typed I/O test keeps its source after native destruction.
- Strict `cargo clippy -p hyper-util --lib --tests --locked --features full --config <consumer patches> -- -D warnings`: exit 101, 17 library and 24 library-test diagnostics, all in files unchanged from aa6eb542 (legacy client/pool/connect HTTP/DNS, client cache/singleton and server auto). No D8 diagnostic, unrelated fix or waiver.

Historical: the final targeted preservation rerun used the same feature/config selection and exited 0: eleven tests passed (the five reply/source cases above, reused-connection retry opt-out/unstarted preservation, and all five socket/DNS admission and transport-extraction ownership cases).

The consumer patch configuration selects its pinned hyper/rustls and the D8 h2/reqwest work branches. Boundless's adapter tests exercise the published Git pins, including the declared-hop and optional-capture effects. Pre-landing lanes remain the landing owner's gate.

## Selected-connection admission (Access limits R4)

Upstream's legacy client selects a pooled/new sender, publishes capture metadata
and dispatches the request. A caller cannot asynchronously admit that selected
peer before bytes are sent. Its normal checkout/connect race also continues a
started losing connector in the background; that is inappropriate when dialing
can await caller authority that the request never uses.

`ConnectionAdmission` is an opt-in, clonable request extension. The requesting
future retains its selected `Pooled`, awaits the callback after capture and
before sending, and returns its original source as a non-retryable unsent error
on refusal. It uses `Connected`'s existing private clone; no public Clone contract
is added. Cancellation drops that future/reservation through the unchanged pool
Drop paths, leaving shared HTTP/2 senders and other streams usable. For requests
with this extension only, an immediately ready checkout wins; otherwise the
pending checkout is dropped and the ordinary connect stays in the foreground.
Existing HTTP/2 connecting/ALPN cancellation still joins ordinary checkout and
keeps its closed/error/retry handling. No admission task or losing dial is
spawned. Requests without the extension retain upstream's race, background
completion, cancellation and retry behavior. No timeout or pool policy is added.

`tests/connection_admission.rs` drives owned HTTP/1 and HTTP/2 peers: a pending
admission sends no request, cancellation/refusal leaves a reused sender usable,
a pool return cannot abandon an acquiring foreground dial, dropping that request
actually drops its dial, and concurrent HTTP/2 initial connections/arbitration
and admitted/refused streams remain independent. Existing source/error, socket
ownership, CONNECT, reused-retry and pool regressions remain intact.

On macOS arm64, consumer Rust 1.97.0 with its pinned hyper/h2, all-feature tests
pass (141 passed, nine ignored, including docs); the additional concurrent
initial-HTTP/2 admission regression passes. Formatting passes. Strict all-target
Clippy exits101 with the same 15 library /20 library-test diagnostics on the
untouched d3b039f pin and this patch (identical diagnostic message multisets).
No lint is suppressed and no unrelated baseline repair is included.

## Outbound HTTP native pool limits

Upstream limits idle entries per key and removes closed entries on checkout
or its idle timer. A closed sender can outlive the physical socket and grow
the retained pool across origin keys. An optional total entry ceiling reaps
closed keys before declining to cache a sender. A declined insertion leaves
the current exchange with its own sender. The builder also forwards the
informational-head and submission controls to Hyper's physical HTTP/2 owner.

Windows pool rt-2eb444fbb6604330ae6f57694dcbf820 passed 104 Hyper-util tests
with the selected Hyper and h2 sources. Its pool regression exercises shared
senders across keys and keeps a live lease when its sender cannot be cached.
