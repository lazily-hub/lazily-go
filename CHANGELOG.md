# Changelog

All notable changes to lazily-go are documented here. This project adheres to
[Semantic Versioning](https://semver.org/) and tracks the shared
[`lazily-spec`](https://github.com/lazily-hub/lazily-spec) protocol version.

## Unreleased

### Fixed

- A `ShmBlobRef` whose checksum is above 2^63 - 1, which is half of all
  descriptors, was written to JSON and MessagePack as a negative number, which
  other bindings refuse, and was refused when read. Both codecs now carry the
  `u64`. `Checksum` stays an `int64` that holds the 64 bits, so `NewShmBlobRef`
  and `ValidateBlobRef` accept a negative one. On the wire it is still refused.
- `MvRegister.Merge` brought back values that the other replica had already
  replaced, and a write that observed only some of the values replaced none.
  `MvRegister.Merge` and `PnCounter.Merge` now return whether the value changed.
  `PnCounter.Fork` gives a replica its own peer.
- A computed could keep a stale value, and an effect could miss a change, when
  refreshing one dependency also recomputed another one. With `parity = s % 2`,
  `sum = (parity + s) % 2` and a computed that reads both, writing 3 over 0 left
  that computed at its old value, depending on map order. `Context` and
  `ThreadSafeContext` were affected, `AsyncContext` was not.
- `TextCrdt` reads text of any length. The order was computed with one call per
  character of a run, and a goroutine stack overflow ends the process. An op
  with the id `{0, 0}`, which stands for the document start, no longer recurses
  without end. `Gc` of a run of tombstones takes one pass, not one per element.
- The MessagePack decoder refuses a frame nested deeper than 10,000 levels, the
  limit of `encoding/json`, instead of overflowing the stack, and does not
  allocate for a length prefix that the frame cannot hold: five bytes could ask
  for more memory than the machine has.
- Position keys that start with many 255s are extended in linear time without
  recursion, in `SeqCrdt` and `LosslessTreeCrdt`.
- `LosslessTreeCrdt` renders a tree of any depth, and applies an update that
  lists children before their parents without one pass per level.
- `SemTree`, `StateChart`, views and chains of computeds work at any depth. The
  depth of chart states and the exit set of a transition take linear time.
- `ChartDefFromJSON` refuses a cycle of `parent` or `initial` states, which
  overflowed the stack or looped forever on entry or on an event.
- `ReplayCanonicalBytes` and the copies that `SimWorld` takes of payloads and
  observations accept values of any depth, and the encoder takes linear time:
  200,000 nested maps ran out of memory. The bytes are unchanged. A value that
  contains itself is refused with `ReplayEncodingError` or `ErrSimulation`; it
  overflowed the stack before. A copied payload keeps a named pointer type.

## v0.33.0 — 2026-11-27

### Added

- Replay the portable View conformance fixtures from lazily-spec v0.48.0.

## v0.32.0 — 2026-11-14

### Added

- Reactive egress (`#lzegress`): the pure `EgressCore[T]` delivery authority
  (monotone sequence assignment, bounded unacknowledged window, cumulative ACK
  watermark, bounded retry/backoff/exhaustion, producer-generation fence) and
  three reactive shells — `EgressCell`, `ThreadSafeEgressCell`, and
  `AsyncEgressCell` — each exposing four independently invalidated readers and
  one transport Effect per incarnation (`AttachTransport`). The canonical
  `conformance/egress/egress_*.json` corpus replays against all three flavors
  with per-reader invalidation asserted in both directions, under `-race` too.
- Generic effect compare-and-swap (`#lzeffectcas`): `EffectCasCore` with stable
  `EffectIdentity`, keyed single-flight, latest-wins supersession, logical-clock
  retry, reconnect fencing, exact terminal receipts and resumable ordered plans,
  the `CompareAndApply` adapter boundary, a `ThreadSafeEffectCas` reactive shell
  (`RunOnce` invokes the adapter outside every lock), and the full-fidelity
  `DurableState` / `HydrateEffectCasCore` crash-recovery image
  (`#lzeffectcasdurable`). `conformance/egress/effect_cas.json` replays against
  the core, the thread-safe shell, and a core re-hydrated after every step.
- Egress refuses an acknowledgement through a sequence never assigned
  (`EgressAckBeyondSent`, carrying `NextSequence`) without moving state, and a
  reconnect invalidates the pending reader whenever anything is pending (every
  pending record is re-stamped with the new generation), matching lazily-spec
  ec718e3 / lazily-rs a185d27.

## v0.31.0 — 2026-10-22

### Fixed

- Reactive source, computed, and effect handles now carry reusable slot
  generations and node kinds. Disposal validates both before mutating the
  synchronous or async graph, so same-kind ABA and cross-kind stale handles
  cannot detach a recycled successor or run its cleanup.
- The canonical lazily-spec v0.43.0 stale-handle matrix now replays across the
  synchronous, thread-safe, and async execution models with generation/kind
  mutation controls.

## v0.30.0 — 2026-10-15

### Added

- Core qualification evidence: `scripts/core-conformance.json`,
  `scripts/generate-core-report.py` and a C-ABI proof
  (`scripts/prove-core-c-abi.py`), plus a ThreadSafeContext replay with
  negative controls in the reactive-graph conformance test.
- A committed Core API snapshot (`api/core-v1.tsv`) and `make core-api-check`.
- Every Core gate is a named, reach-pinned CI step.

### Fixed

- `core-api-check` never compared the snapshot with the code: its
  `-run TestCoreAPI` pattern did not match the snapshot test. It does now.
- The CI-reachability guard was red on `main` because the artifact-consumer
  step was unnamed.

## v0.29.0 — 2026-10-04

### Added

- `DeltaOpQueuePush`, `DeltaOpQueuePop` and `DeltaOpQueueClose` — the QueueCell
  op-log ops as ordinary `DeltaOp` variants of the `Delta` frame (protocol.md §
  QueueCell op-log delta form, `#lzdeltaqueueops`). They decode and encode in
  both the `json` and `msgpack` codecs, are permission-filtered by a node-scoped
  read check like `Invalidate`/`CellSet`, and `SpillMessage` spills a
  `QueuePush` payload exactly like a `CellSet` payload. A schema-valid Delta
  carrying one used to be rejected as an unknown variant.

### Changed

- `DeltaOp` (all ten variants), `IpcValue`, `NodeState` and `Delta` are
  generated from lazily-spec `schemas/delta.json` into `delta_wire_gen.go`
  (`#lzwiremodel6`). Type names, fields and `unmarshalDeltaOp` /
  `unmarshalIpcValue` / `unmarshalNodeState` are unchanged; `TargetReadable`,
  `IpcValueOf`, `DeltaNext`, `ApplyStatus` and `FilterReadable` stay
  hand-written in `ipc.go`, and `NodeId` / `Epoch` stay `int64`.
- Delta decoding is strict. An unknown key, a missing field (a missing `node`
  used to decode as 0), a missing or `null` `ops` list, and a negative id or
  epoch are refused; each used to decode. Encoding a negative id or epoch is
  now an error. An explicit `key: null` and `backend: null` still read as
  absent.
- Receipt wire decoding is strict, as `schemas/receipts.json` requires
  (`#lzwiremodel2`). `CausalReceiptFromWire`, `CausalReceiptsFromWire` and
  `json.Unmarshal` into either type now reject an unknown key (including a
  case variant such as `Reason`, which `encoding/json` used to match) and a
  missing `reason` or `payload_hash`, which used to decode as nil. Every
  conforming producer emits both keys, as `null` when absent. The check is
  generated from the shared wire model.
- BREAKING: `CausalReceipt.Generation` and the `generation` parameter of
  `NewCausalReceipt` / `ObservedReceipt` are now `uint64` (were `int64`),
  because `schemas/receipts.json` pins `generation` non-negative and the type is
  generated from that schema. Callers passing an `int64` need a conversion.

### Tests

- The shared consumer-simulation fixture is replayed against the Go testkit
  (`sim_consumer_conformance_test.go`).

## v0.26.0 – v0.28.0

These entries shipped across v0.26.0, v0.27.0 and v0.28.0, whose release
commits did not split the changelog.

### Removed

- The published module graph no longer requires anything. `github.com/jackc/pgx/v5`
  and its six indirect requirements (`pgpassfile`, `pgservicefile`, `puddle`,
  `golang.org/x/crypto`, `x/sync`, `x/text`) were in the root `require` block for
  one integration suite: pgx was imported by a single test file and by zero
  non-test files, and Go has no optional dependencies, so every consumer of this
  reactive-signals library resolved a PostgreSQL driver. That suite now lives in
  its own module under `integration/postgres`, which no consumer reads
  (`#lzgooptionalpgx`).

  `make module-dependency-check` holds the line, and holds both halves of it: the
  root `require` block must stay empty AND the relocated suite must still exist
  and build, because deleting the suite would satisfy the first check perfectly.

### Added

- `ExpectedSimProjectionMaintenanceOutcome` reports the outcome a
  projection-maintenance action must produce. It was unexported, which left
  `(*SimConsumerTestkit).RunProjectionMaintenance` — exported — impossible to
  implement an adapter for from outside the package, since the testkit compares
  every adapter's applied outcome against this oracle (`#lzgooptionalpgx`).

- Machine-checkable `ConcurrencyScope` markers across contexts, queue families,
  latest-durable projections, and the PostgreSQL projection barrier, with
  negative conformance tests preventing process-local capabilities from
  advertising database projection-maintenance authority (`#lzconcurrencyscope`).
- Projection-maintenance race corpus (`#lzprojectionracecorpus`) for
  `SimConsumerTestkit`, with generic append/amend/retract histories, full and
  concurrent rebuilds, timeout/retry/cancellation and commit crash windows,
  dependency-closed causal shrinking, and exact accepted-history plus
  complete-replay assertions across the in-memory reference and real
  PostgreSQL adapters.
- Generic consumer simulation conformance testkit (`#lzsimconformance`,
  `sim_consumer_testkit.go`) that runs one materialized generated history across
  an in-memory adapter and explicitly selected real Postgres/NATS adapters,
  comparing canonical observations after every action. Adapters must identify
  the same production reducer and narrow-port contract; real services must be
  named and probed, real adapters may not contain stubs, and in-memory stubs are
  limited to declared nondeterministic boundaries. An executable example and
  policy tests document simulation as a complement to unit, contract, and
  real-infrastructure testing rather than a blanket mock replacement.
- Deterministic simulation oracles (`#lzsimoracle`, `sim_oracle.go`) with a
  checked boundary after every action: safety invariants, independent reference
  models, differential subjects, bounded-liveness obligations, stepwise history
  assertions, and capability-gated linearizability checks. Comparative sources
  declare provenance, and construction rejects a simulation-only implementation
  as the sole authority for the behavior it simulates. Oracle fingerprints bind
  canonical per-step observations to the exact `SimTrace`, projected replay log,
  and `ReplayHarness` fingerprint. Seeded mutation tests prove every oracle class
  and identity layer detects its intended defect.
- Replay-equivalence proof harness (`#lzreplaygo`, `replay.go`) — `ReplayHarness`
  / `ReplayLog` / `ReplayFingerprint` per `lazily-spec/docs/replay-equivalence.md`.
  Given the same event log, a rebuilt graph observes the same values at every
  checkpoint; any deviation is a defect in the graph, not a tolerance. It is a
  verification facility, not a runtime feature (the spec scores the row **MAY**),
  and it is what lets a host that re-executes your code from an event log — a
  Temporal.io workflow replay, an event-sourced aggregate, a deterministic
  simulation — be handed a reactive graph with a proof rather than an assertion.
  The three obligations: a recorded fingerprint carries the digest of ITS log and
  `Verify` revalidates that binding *before* comparing any value, refusing a
  stale fingerprint as `*ReplayLogMismatchError` rather than misreporting it as a
  divergence (two logs can settle on the same final values, so a value-only
  comparison would certify nothing about the log in front of it); a divergence is
  reported at the FIRST checkpoint where the values parted, naming the diverging
  cell label, with the checkpoint stride part of the fingerprint so a
  differently-sampled one is refused as `*ReplayStrideMismatchError` instead of
  compared; and the observation encoding is type-tagged and length-framed
  (SHA-256 over canonical bytes — `crypto/sha256` is stdlib, and the spec leaves
  both hash and byte layout binding-chosen), so mapping and set order are not
  part of a value while sequence order and member framing are, and a value the
  encoding does not define returns `*ReplayEncodingError` rather than falling
  back on `fmt`'s default rendering, which embeds an address and would report a
  FALSE divergence on every run. Every fault is a distinct type unwrapping to
  `ErrReplayProof`, so a driver routes on `errors.As`, never on a message string.
  `ReplayLogFromOutbox` turns a reliable-sync outbox's retained frames into a
  fingerprinted log, so a truncated prefix shows up in the log digest instead of
  silently shifting every event.
- The three canonical `conformance/replay/` fixtures are replayed
  (`replay_conformance_test.go`) and dropped from `KNOWN_UNCOVERED`. On a
  `record` step the runner additionally cross-checks that the recorded `sum`
  digest IS the digest of the subject's declared final state — without it the
  fixture would accept a harness that observed some other value entirely and
  still produced a well-formed, log-bound, correctly-strided fingerprint.
- The member-LENGTH framing of the canonical replay encoding is pinned in this
  binding's own bytes (`#lzreplayframing`). `lazily-spec` 4010d99 grew
  `canonical_encoding_equality.json` from 11 steps to 14, because
  `["a","bc"]` vs `["ab","c"]` states the equality class but does not pin the
  length: with a type tag in front of every member those two already differ as
  byte strings, so an encoder with no length prefix at all still passes that
  row. The corpus's two new leaf rows collide only in a layout whose string tag
  is the byte `s`; the nested row `[["a"],"b"]` vs `[["a","b"]]` collides in
  any layout. This binding frames as `<tag><decimal length>:<body>`, so its
  string prefix is `s:`, not `s` — `TestReplayCanonicalEncodingEqualityClasses`
  therefore carries `["a","s:bc"]` vs `["as:","bc"]` and the mapping analogue
  `{"a":"s:b"}` vs `{"as:":"b"}`, which collide in THESE bytes the moment the
  length is dropped, alongside the nested pair and the reference-layout pair.
  The corpus step floor is re-pinned from 11 to 14.
- Conformance rung 6 — an OBJECT-VALUED assertion key is checked by its KEY SET
  (`#lzsubblockkeyset`). Rung 2 proved every key a BLOCK carries is named; it
  said nothing about the keys one level down, inside an assertion key whose value
  is itself a JSON object. A runner that reads four named sub-fields of such a key
  compares the fifth against nothing, so a field added upstream lands unasserted
  with the suite still green — the null form of rung 2, relocated inside an
  assertion key instead of beside one. The obligation now lives in the TRACKER
  rather than in a per-call-site field count, which is the fix that relies on each
  site remembering. Three entry points discharge an object-valued key:
  `assertKeySub` DESCENDS, making the child object a tracked block of its own so
  an unrecognised sub-key fails the way an unrecognised top-level key does;
  `assertKeySet` compares the object's KEY SET in BOTH directions against the set
  the run really produced, for a vocabulary whose values are glosses;
  `assertKeyEach` WALKS, with the tracker driving the iteration so every sub-key
  reaches the caller's comparison by construction. Plain `assertKey` on an object
  value discharges it too, because it compares the object whole and
  `jsonEquivalent` rejects a size difference before it looks at a single field.
  `assertionBlock.problems` then fails any object-valued key asserted through none
  of them, so a call site that reaches for `assertKeyWith` on an object value gets
  a red suite instead of a silent hole. The excuse and prose channels stay open —
  both already demand a recorded reason. Twenty-six call sites moved onto the new
  entry points across the collections, collections-family, ingress-family,
  queue-family and nodeid-exact-range runners. Three of them were real holes,
  proven by planting a sub-key in a scratch copy of the corpus and watching the
  pre-change suite stay green: `expected.reads` in the work-queue runner (a fixed
  list of four read names), and `initial` and `initial.values` in the SourceMap
  runner (seeding iterated `initial.order`, so a value the order did not name was
  compared by nothing).

- Conformance rung 5 — a PROSE key is DISCHARGED, never asserted and never
  excused (`#lzprosekeyconvention`). Five codec fixtures now declare which of
  their `assertions` keys are English paragraphs, in `assertions.prose`; a
  paragraph is discharged by `proseKey(t, block, key, "a", "b")`, which NAMES the
  executable keys that carry its obligation, and `verifyProse(t, fixture)`
  verifies the naming at fixture end. The ledger is fixture-scoped, because an
  obligation stated in `assertions` is routinely carried by a per-scenario
  `expect` key asserted long after that block is finished. Seven failure modes
  redden the run: a declared paragraph that is asserted or excused, a
  non-declared key that is discharged, a discharged set that differs from
  `assertions.prose`, a discharge naming nothing, naming a key the run never
  asserted, or naming another paragraph. This replaces the free-text
  `excuseKey` reasons lazily-go wrote for these keys — the reasons named the
  discharging assertion, which was a good instinct checked by nothing, and two
  paths to satisfy one key is the ambiguity the convention removes.
  `TestNoProseWordedExcuses` is the static half: an excuse reason opening with
  "prose" is now a build-time failure. The corpus declaration is evaluated on the
  RAW block, before any reserved-annotation-name exemption — `note` is both a
  reserved name and a declared prose key in the two frame-codec fixtures, and a
  tracker that subtracts its exempt set first makes the declaration invisible.
  Rule 7 also forbids a discharge naming `prose` itself, and rule 8 derives the
  required verifications from the corpus: an opened fixture whose block declares
  `prose` and never reaches `verifyProse` fails from `TestMain`, because rules
  1-7 are all satisfied over an empty population.
- `nodekey_null_leniency.json` gained the control its `wire_encoding` obligation
  needs: the `key` slot is now read off the RAW frame BEFORE the decoder runs,
  and `scenario.key_form` is asserted against it. Every key in that fixture's
  `expect` blocks is identical for the `omitted` and `null` families — that is
  the leniency under test — so the four `null` scenarios were the four `omitted`
  ones wearing a different id as far as any post-decode assertion could tell.
  Its `codecs` / `fields` / `key_forms` vocabularies, and
  `nodeid_exact_range.json`'s `codecs`, are now asserted as SETS against what the
  replay really dispatched on rather than against hand-written literals, which
  were green over a runner that decodes nothing.
- `nodeid_exact_range.json`'s `assertions.outcomes` is now ASSERTED as a key set
  against the outcomes the replay really dispatched on, rather than excused as
  prose. Prose nested inside a data key is not a prose key: the assertion is the
  vocabulary, and the parent key's own assertion discharges the glosses.
- `frame_roundtrip_json.json`'s fixture-level `assertions` block now goes through
  `consumeKeys`, closing an unconsumed-key hole — it was read key-by-key but
  never registered, so a key the corpus added would have been invisible.
- `msgpack` frame codec (`EncodeIpcMessageMsgpack` / `DecodeIpcMessageMsgpack`,
  `#lzmsgpackseven`) — the cross-language binary default protocol.md § Frame
  codecs makes MUST-level: the externally tagged envelope (`{"Snapshot": …}`)
  over MessagePack maps keyed by the JSON field name, optional `NodeKey` omitted
  when absent, `CrdtOp.key` always written (nil when unset), and byte payloads as
  arrays of integers rather than MessagePack `bin`. Dependency-free: the packer
  walks the `json` codec's own value tree, so tags, field names, and both NodeKey
  rules are identical across the two codecs by construction. `msgpack` is no
  longer a carve-out in the interop peer's handshake, and
  `conformance/codec/frame_roundtrip_msgpack.json` is replayed rather than listed
  as known-uncovered.

### Changed — BREAKING: `OpIdFromWire` / `TextOpFromWire` return an error

- A fail-open dispatch audit of the library sources (AST-based, not grep: every
  `switch`/type-switch `default`, terminal `else`, single-literal comparison,
  discarded decode error, and wire-tagged struct field that is decoded but never
  read) found one decode path that coerced malformed input instead of rejecting
  it. `OpIdFromWire(any) OpId` and `TextOpFromWire(any) TextOp` are now
  `(OpId, error)` and `(TextOp, error)`.
- The old shape coerced an absent, null, string, bool, or fractional
  `counter`/`peer` to `0` through an unexported `wireInt64` helper. Zero is not a
  neutral default on this wire: counters are minted from 1, so `OpId{0, 0}` is
  exactly the document-root key elements with no origin hash to. A malformed
  delta-sync op therefore reparented onto the document root and merged into the
  visible text as if it were well formed. `lazily-rs` derives serde on `OpId` and
  has always rejected the same frames, so this closes a divergence rather than
  opening one. Both functions also refuse a non-object argument and a non-string
  `ch` instead of panicking on an unchecked type assertion.

### Added

- `failopen_audit_test.go` — rejection tests for the conversion above, plus
  pinning tests for the leniencies the audit ruled INTENTIONAL, each of which
  now also carries a comment stating its wire reason. Two of those verdicts were
  subsequently overturned family-wide (see below); the surviving pin is the
  out-of-range `LazilyFfiMessageKind` code decoding as `Unknown` (the C enum's
  zero default, for older hosts). An undocumented default and a deliberate one
  are indistinguishable from outside the package; the pins make a later tidy-up
  that removes one show up red.

### Changed — BREAKING: an unknown `ShmBlobRef.backend` and an unknown state-chart `kind` are rejected

- `ShmBlobRef.backend` outside `{shm, arrow, in_process}` now FAILS the decode,
  naming the offending token, in both the `json` and `msgpack` codecs
  (`#lzblobbackendstrict`). It used to normalize to `Shm`. An ABSENT `backend` is
  unchanged and still decodes as `Shm` — that absence is the field's only
  forward-compatibility channel, since a new backend enters the protocol by
  adding an enum value. `shm` is a backend this build genuinely resolves, so
  folding an unknown token into it routed a non-shm descriptor into the shm
  table, leaving the `resolve_wrong_backend` guarantee
  (`docs/zero-copy-transport.md`) to be discharged probabilistically by a 64-bit
  checksum instead of structurally by the routing rule. `lazily-rs` reversed the
  same verdict and `lazily-js` had already shipped the refusal.
- `BlobBackendKind.Normalized()` now collapses only the zero value; a
  present-but-unknown kind is returned unchanged so it stays visibly unknown to
  the encoder and the router. `BlobBackendKind.routerIndex()` returns
  `(int, bool)` and `BlobRouter.ReadView` resolves nothing for a kind it cannot
  route rather than falling into slot 0. New: `ParseBlobBackendKind(string)` and
  `BlobBackendKind.IsKnown()`.
- A state-chart `kind` outside `{atomic, compound, parallel, history, final}` is
  rejected naming the value, and a non-string `history` is rejected naming the
  field. `schemas/statechart.json` closes both, and a chart is COMPUTE — the
  schema's own description says it "is never serialized over IPC/FFI as a
  distinct type" — so there is no wire forward-compat argument for either. An
  OMITTED `kind` keeps the structural inference unchanged, which is the case the
  schema documents as inferred. The previous asymmetry, where a `history` of
  `"medium"` was refused but a `history` of `7` silently dropped the
  pseudo-state, had no basis.

- `conformance/codec/blob_backend_discriminator.json` (8 scenarios, both codecs)
  is replayed by `blob_backend_discriminator_conformance_test.go`, and vendored
  under `test/conformance/` for the offline fallback.

## v0.25.0

### Added

- Portable logical-clock `Timer`, caller-driven `Timeout[T]`, and
  `RevisionBarrier` production APIs with deterministic caller-owned seams.
- Canonical stdlib fixture replay and independently advertised interop peer
  capabilities for all three portable features.

### Fixed

- Portable stdlib parity now rejects and latches regressing barrier clocks,
  preserves terminal results across reentrant cancellation callbacks, and
  retains exact uint64 deadline behavior.

## v0.24.0

### Added

- **The full queue family now ships on all three execution flavors
  (`#lzqfports`).** `ThreadSafeQueueCell` / `AsyncQueueCell`,
  `ThreadSafeTopicCell` / `AsyncTopicCell`, and
  `ThreadSafeWorkQueueCell` / `AsyncWorkQueueCell` bind the same FIFO, cursor,
  lease, and reader-kind laws to their owning graphs. Thread-safe operations
  serialize through `ThreadSafeContext`; async reader derives use the explicit
  `AsyncComputeContext` surface and coalesce changed roots with
  `AsyncContext.Batch`.
- The shared 11-fixture queue-family corpus now replays against every shipped
flavor (31 QueueCell steps, 29 TopicCell steps, and 18 WorkQueueCell steps per
flavor). The runner enforces the 3x3 capability ledger, reads
`steps[].expected.invalidates`, requires positive replay counts, and includes
atomicity, concurrency, exclusive-claim, and deterministic multi-expiry
mutation probes.
- A production interop peer adapter supports capability-negotiated
cross-binding network-suite tests.
- Async handles, constructors, maps, queues, and state projection now use the
canonical `AsyncSource` / `AsyncComputed` / `AsyncComputedState` vocabulary,
with deprecated aliases forwarding to the canonical implementation.

### Fixed

- A first `TopicCell.Subscribe` now invalidates a stable-id reader that was
observed before the subscription existed; its value changes from
`Exists=false` to `Exists=true` even when the unread suffix is empty.
- Signaling rejects malformed frames and conformance coverage rejects corrupt
runtime-manifest fixture ids.

## v0.23.2

### Fixed

- **`ThreadSafeReactiveMap` read paths ran off the context lock — a real data
  race, red under `-race` since v0.23.0.** Mint, the membership/order signal
  bumps, entry disposal, and `Set` all took `tsctx.WithLock`; every *read* went
  straight to the graph. A read is not passive in this kernel: `Get` on a stale
  derived entry runs `refresh` → `recomputeNow` → `Context.newCompute`, which
  bumps `computeGen` and `cachedCount` on the shared single-threaded `Context`,
  so two goroutines reading two *different* keys wrote the same fields. Even a
  `Source` read mutates the dependency edge set when the read surface is a
  `*Compute`. `GetOrInsertWith`, `Observe`, `Keys`, `Len` and `ContainsKey` now
  route through `read`/`track`. The lock is reentrant, so an entry compute that
  reads back into the map is unaffected, and `mu` is still never held across
  graph work, so lock order stays context-then-`mu`.

  `TestTSComputedMapConcurrentMaterializationIsConfluent` — the confluence test
  — was the one failing. It caught the `GetOrInsertWith` path only; the other
  four sites were uncovered, so two new soaks drive them: concurrent tracked
  reads against a reordering mutator, and concurrent `Observe` against a writing
  mutator on a hot key set. All five sites are mutation-checked.

## v0.23.1

No library behaviour changed — no non-test `.go` source differs from v0.23.0.

### Changed

- **Coverage table sync: rs ships the queue family on all three flavors.** Six
  rows in the README support matrix flip to ✅ in the Rust column — `QueueCell`,
  `TopicCell`, and `WorkQueueCell` each gain their thread-safe and async
  flavors. The Go column is unchanged; these rows report another binding's
  status, not this one's.

### Added

- A conformance-coverage guard (`make conformance-coverage`) that fails the
  build when the canonical corpus grows a fixture no test in this repo even
  names, backed by a runtime manifest proving the fixture bytes were really
  read rather than merely mentioned.
- A vendored-fixture drift test that fails the build when a vendored fixture
  diverges from its canonical counterpart.

## v0.23.0

### Added

- **The `ReactiveMap` Core surface now binds every flavor.** Ordering and atomic
  move bound only the single-threaded map; the thread-safe and async maps
  exposed the present set and nothing else. All flavors now carry `keys`, `len`,
  `is_empty`, `contains_key`, `position`, `move_to` / `move_before` /
  `move_after`, and `remove`, each with membership and order signals minted on
  its own graph. A move touches no entry handle and awaits nothing, so it is
  neither thread- nor async-coloured.
- A shared, graph-agnostic `KeyedOrder` core holding the present set, the key
  order, and the move algebra. It deliberately holds no reactivity: membership
  and order invalidation is a graph write, so each flavor owns its own cells.
- The canonical ordering fixtures now replay against all three flavors, with
  invalidation measured by recompute count rather than a cache flag, plus
  directional move coverage the canonical corpus does not provide (its only
  `move_before` step moves a key that already follows its anchor, so the
  `anchor - 1` branch was never exercised).

### Fixed

- The thread-safe and async maps stored plain values with no reactive nodes and
  no context at all. Both are graph-backed now.
- The **single-threaded** map's reactive reads registered no dependency edge:
  `Keys` / `Len` / `ContainsKey` called the zero-argument `Source.Get()`, which
  `core.go` documents as an untracked external read. A slot reading `m.Keys()`
  was never invalidated when a key was added.

### Changed (BREAKING, pre-v1)

- Map constructors take their owning context, and the reactive reads take a
  `ComputeOps` read surface, so a `*Compute` registers the edge and a `*Context`
  does not. `MaterializeAll` / `GetOrInsertWith` / `Observe` / `Keys` / `Len` /
  `ContainsKey` changed arity. Done now, deliberately, while the module is still
  pre-v1 on an unversioned path.

## v0.22.0

### Changed

- **Renamed the keyed maps to `SourceMap` / `ComputedMap`**, finishing the v2 kernel
  migration: the node kinds became `Source` and `Computed`, and the map names now say which
  kind of entry they hold instead of the pre-v2 `Cell` / `Slot` vocabulary.
  `CellMap` -> `SourceMap`, `SlotMap` -> `ComputedMap`, and the `ThreadSafe*` / `Async*`
  variants alongside them.

### Deprecated

- The old names are kept as deprecated aliases of the new ones, so existing callers still
  compile. Conformance runners accept both the old and new `model` spellings in a fixture;
  the corpus emits only the new. Fixture FILE names are unchanged.

## Unreleased

### Added — transport-agnostic reactive ingress, all three flavors (`#designimplementtransport`)

- **`IngressCore[K, T]`** (`ingress_core.go`) — the graph-agnostic admission
  algebra, the same core/shell split `keyedOrder` makes for the map family.
  Keyed lifecycle scopes (Opening/Live/Suspended/Closed), a normative admission
  order (lifecycle → generation fence → freshness → handoff → dedupe → ordering
  → backpressure → merge), a bounded reorder buffer, a hot window coalescing
  under `MergePolicy`, and a bounded three-channel receipt log whose offsets
  survive eviction. Reactivity is deliberately excluded: every mutator returns an
  `IngressChange` naming the reader kinds it dirtied, and each shell clears
  exactly that set on its own graph. Two orderings are load-bearing and have
  named tests — the fence outranks dedupe (else a zombie producer reads as a
  duplicate) and freshness outranks ordering (else an expired envelope takes a
  reorder slot). A generation handoff is a baseline reset: it discards the
  superseded incarnation's buffered successors AND its undrained window.
- **`IngressCell` / `ThreadSafeIngressCell` / `AsyncIngressCell`** — the three
  flavor shells, each with four reader kinds per scope (`value` / `readiness` /
  `authority` / `retry`), three separate receipt-channel readers, and a derived
  `IngressSchedule`. Readiness, authority, and retry are derives, not refresh
  calls, so a buffered out-of-order envelope, a tick inside the freshness
  horizon, and an empty drain each invalidate nothing, and a suspend invalidates
  readiness only. The thread-safe shell runs invalidation with the core lock
  released and fans out through one `ts.Batch`, and takes the graph lock for
  READS as well as writes — a `Get` of a stale derived reader is a graph
  mutation, which is the defect `ThreadSafeReactiveMap` already shipped once. The
  async shell publishes version inputs inside one `AsyncContext.Batch`; nothing
  in the family is async-coloured.
- **`IngressTransport` / `InProcIngress` / `Pump`** — the transport seam. The
  core never touches a transport, so a WebSocket frame, an RPC response, and a
  polled page are the same input once decoded. A bounded-polling transport
  answers `false` to a replay request, which makes "this gap will never close"
  observable rather than silent. Backpressure reuses the relay `Overflow`
  algebra, validated against the merge policy's `Conflates` flag at
  construction; `Block` refuses WITHOUT advancing the watermark, so the
  producer's retry is in-order rather than a duplicate.
- **Conformance** — all seven `lazily-spec/conformance/ingress/*.json` fixtures
  replayed against all three flavors through one `ingressFixtureModel`, with
  `invalidates` asserted per reader kind in BOTH directions via a recompute
  probe (over-invalidation is as visible as under-), a positive step-count
  assertion per flavor, a filesystem-enforced (primitive × flavor) ledger, and a
  `-race` gate for the thread-safe flavor. Eight mutation probes are recorded in
  the runner tail; all eight go red.

### Added — disposal, teardown scopes, and edge-degree introspection (`#lzspecedgeindex`)

- **`Slot.Dispose`, `Cell.Dispose`, `Memo.DisposeNode`, `Signal.DisposeNode`.**
  A Go handle is a pointer, and dropping the last pointer to a node reclaimed
  nothing: the reverse edge each dependency holds is a strong reference, so a
  long-lived source retained every node that ever read it and a
  subscribe/unsubscribe workload grew without bound in both memory and
  propagation cost. Disposal detaches both edge directions and is idempotent.
  `Signal.Dispose` keeps its older, narrower meaning — deactivate the eager
  puller, stay readable — so graph teardown for a `Signal` is `DisposeNode`.
- **`Context.Scope() *TeardownScope`**, with `Own`, `Len`, `Disarm`, and
  `Close`, plus `Context.WithScope` for the lexical case. Go has no
  destructors, so a scope ends at `defer scope.Close()` rather than at a drop.
  Close tears members down in reverse creation order, which is observable
  through effect cleanups.
- **`Context.DependentCount` / `Context.DependencyCount`**, over a sealed
  `GraphNode` interface. Counts only — no path to the edge sets and no way to
  mutate the graph through them.
- **`Slot.TryGet` / `Cell.TryGet` / `Signal.TryGet`** and `ErrDisposed` /
  `*DisposedError`. A read of a disposed node panics, which is how the error
  crosses a user compute closure that has no error channel; `TryGet` is the
  checked form at the boundary and repairs the tracking stack.
- **The whole surface again on `AsyncContext`**: `DisposeAsync` on slot and cell
  handles, `AsyncTeardownScope` with `OwnAsync`, `DependentCount` /
  `DependencyCount`, `AsyncCellHandle.TryGet`, and
  `AsyncEffectHandle.IsActive`.
- Disposal dirties the surviving dependent cone on **both** the sync and async
  paths — detaching edges without marking dependents leaves a live reader frozen
  on its pre-disposal cache. Effects reached by that walk are marked but never
  scheduled: teardown is not a publish, and running an effect mid-teardown would
  re-enter a compute that reads the node being disposed. The same rule defers
  `Memo`'s equality recompute and `Signal`'s eager re-pull to the next read.

### Fixed

- **AsyncContext: a late dependency registration could resurrect a disposed
  node's edge.** A compute or effect body runs on its own goroutine and could
  reach `trackDep` after its owner was torn down, rebuilding an edge the
  disposal had just removed and leaking it for the life of the context.
  `trackDep` now refuses to build an edge onto or out of a disposed node.

### Testing

- The reactive-graph conformance runner now replays **all nine** fixtures
  against both `Context` and `AsyncContext` — previously one of nine, with the
  other eight recorded as blocked on the missing public API. The runner gained
  the `dispose`, `fanout`, `dispose_fanout`, `churn`, `begin_scope`,
  `end_scope`, `disarm`, and `dispose_stale_handle` ops, the `dependents_of`,
  `dependencies_of`, `readable`, `error`, `observed_by`, `observed_count`,
  `cleanup_order`, and `scope_owned_count` assertions, and the `scenarios`
  fixture shape with its `observationally_equal` relation. A divergence ledger
  asserts in both directions, so a new divergence and a stale entry both fail.

### Removed — BREAKING: the `Cell` observer API

- **`Cell.Subscribe` and its disposer are gone**, along with the observer slot
  storage, the notification snapshot, and the compaction machinery. lazily will
  not carry a `Cell` observer API in any binding: observation in a reactive graph
  is a declared dependency edge, not a registered callback. A callback registry
  on `Cell` bypasses the graph, ignores batching, breaks glitch-freedom, and
  costs memory on *every* cell whether or not anyone subscribes. Four of the
  eight bindings (rs, cpp, js, kt) never had it.
- **Migration:** read the cell inside an `Effect` — the `Get` is what subscribes,
  and `Effect.Dispose` replaces the disposer. Where you need every individual
  transition delivered as a stream, that is a `TopicCell`, which is unaffected.
- **`TopicCell`/`QueueCell` `Subscribe` is unchanged** — the stream primitive is
  the supported answer here, not a casualty of this removal.

### Changed

- **`StateMachine.OnTransition` is now backed by an `Effect`** rather than a cell
  observer, mirroring lazily-rs `StateMachine::on_transition`. The signature is
  unchanged (handler of `(old, new)`, not called on registration, returns a
  disposer). **Behavior change:** an effect reruns once per settled cascade, so a
  batch that walks `A -> B -> C` now reports the single transition `(A, C)`
  rather than `(A, B)` and `(B, C)`. This is intended — a batch asserts
  atomicity, and the intermediate `B` was never an observable state of the graph.

## 0.19.0 - 2026-07-17

### Changed — performance investigation (`#lzgoslotmap`)

- **Dense-node-arena investigation landed as measurement + deferred design.**
  The `scale` benchmarks (BENCHMARKS.md → "Note on viewport scaling")
  document a residual ~2.6× viewport-read growth from 2M→10M cells vs
  lazily-rs's flatter slotmap-packed curve. The strategic fix is a dense
  node arena (flat `[]reactiveNode` indexed by `nodeID`) — but a full
  arena refactor of lazily-go's public reactive types (`*Cell[T]`,
  `*Slot[T]`, `*Signal[T]`, `*Effect`, `*Memo[T]` each embed
  `reactiveBase` directly and are returned by reference from the public
  API) touches every collection, async, and distributed layer and is not
  a single-turn refactor.
- **Smaller-scope alternatives were prototyped, measured, and rejected**
  (full table with before/after numbers in BENCHMARKS.md →
  "`#lzgoslotmap` investigation"). In summary: lazy edge-map allocation
  is a net wash (it shifts the same hmap allocations from build into the
  cold-read path); the inline-stack-snapshot optimization adds stack-frame
  overhead for no gain (Go's escape analysis already stack-allocates the
  small-fan-out case); leaving `Cell.dependencies` nil gives a real
  build-time alloc win but produces a repeatable ~16% regression on
  `ScaleViewportRecalc` from an unexplained heap-layout effect.
- **New default-`make-bench`-runnable pointer-chase benchmarks.**
  `BenchmarkSlotmapChaseViewport` (~2,090 ns/op, 0 allocs) and
  `BenchmarkSlotmapChaseEdit` (~6.35 ns/op, 0 allocs) in `bench_test.go`
  capture the slotmap-relevant cost on a 200K-node spreadsheet-shaped
  graph. The existing `scale_bench_test.go` benchmarks are gated behind
  the `scalebench` build tag (the heavy multi-million-node build would
  dominate a default `make bench`); the new benchmarks make the cost
  visible without opting into the heavy build, and provide a stable
  baseline future arena work can regress-test against.

## 0.18.0 - 2026-07-17

### Changed — performance (Phase 2 quick wins)

- **Reflect-free equality guards (`#lzgono reflect`).** Replaced the three
  remaining `reflect.DeepEqual` / `TypeOf` sites on the IPC / async-cell /
  presence hot paths with typed comparators:
  - `ipcValueEqual` (`ipc.go:1499`) is now a closed type switch over the two
    `IpcValue` variants: `bytes.Equal` for `IpcValueInline` (avoiding reflect's
    per-byte comparison overhead) and struct `==` for `IpcValueSharedBlob`'s
    comparable `ShmBlobRef` descriptor. Drops the `reflect` import from `ipc.go`.
  - `asyncValueEqual` (`async_context.go:790`) adds fast type-switch paths for
    the common comparable cell payloads (`string`, `int`, `int32`, `int64`,
    `uint64`, `float64`, `bool`, `[]byte`) before falling back to the existing
    reflect-based comparable/non-comparable dispatch. `AsyncCell.Set` on a
    scalar cell no longer pays the ~50–100 ns `reflect.TypeOf` round-trip per
    write.
  - `presentReader.refresh` (`presence.go:190`) replaces `reflect.DeepEqual` on
    the live-view `map[K]V` projection with a new generic
    `comparableMapEqual[K, V comparable]` helper (direct map lookup + `==`).
    Drops the `reflect` import from `presence.go`.
  - New `Phase2*` benchmarks in `bench_test.go` cover all three comparators and
    the higher-level `AsyncCell.Set` and `PresenceCell.Heartbeat` steady-state
    paths.
- **Slice preallocation tidy-ups.** Two append-from-filtered-map sites now
  preallocate the upper bound: `WorkQueueCell.ReapExpired`
  (`work_queue.go:195`) uses `make([]uint64, 0, len(q.inFlight))`, and the
  signaling-room welcome roster (`signaling.go:842`) uses
  `make([]PeerId, 0, len(o.peerToConn))`. Eliminates the reallocations that
  previously occurred as the filtered output grew.
- **`#lzgosecondary-index` audit.** Surveyed the remaining O(N) scans for
  membership-test / index-style wins comparable to Phase 1's
  `childrenByParent` (`lossless_tree_crdt.go:736`). No clear algorithmic-class
  wins were found: the surviving linear scans are either inherent to the
  operation (`ReactiveMap.removeFromOrder` already needs an O(N) slice shift —
  a `map[K]int` index would trade comparisons for hash updates with no
  complexity-class improvement), over tiny slices (`CronCore.offsets`), part
  of a full reduction (`PhiAccrual.mean`/`std`), in serialization/snapshot
  paths rather than apply/merge hot paths, or already covered by Phase 1
  indexing (`liveChildren`, `orderedIds` caches, the per-call `byOrigin`
  bucketing in `TextCrdt.orderedIds`). Audit-only — no changes.

## 0.17.0 - 2026-07-17

### Changed — performance (CRDT plane, Phase 1 of `tasks/agent-doc/plans/lazily-perf-memory-audit.md`)

- **`TextCrdt.orderedIds` cache (`#lztextordcache`).** The DFS pre-order is now
  memoized and invalidated on every mutation that changes the element set
  (`Insert`/`InsertStr`/`Merge`/`ApplyDelta`/`GcWith`). Repeated `Text()` /
  `Len()` between mutations drops from O(N log N) per call to O(N) total
  (one rebuild + N filter passes) instead of N × O(N log N). Tombstone flips
  (`Delete`) only invalidate the live cache (the full DFS includes tombstones).
- **`TextCrdt.InsertStr` origin chaining (`#lztextinsertchain`).** `InsertStr`
  rewrites from N per-char `Insert` calls to one `orderedIds()` pass + N chain
  appends. Drops O(N² log N) → O(N log N); concurrent inserts still sort by
  peer tiebreak.
- **`LosslessTreeCrdt` parent→children index (`#lzlivelchildidx`).** A new
  `childrenByParent` map replaces the O(N) full-scan in `liveChildren`.
  `Render()` drops from O(N²) to O(N). Maintained at every `CreateNode` /
  `SplitLeaf` site (idempotent under apply replay); tombstones stay in the
  bucket (logical delete); `Fork` rebuilds from the copied node map.
- The Go `TextCrdt` already keyed `elems` by `OpId` directly (Go struct values
  are comparable), so `#lzopidkeytuple` was a no-op here.

## 0.16.0 - 2026-07-16

### Changed

- **Reactive-core allocation reduction.** Ported the lazily-rs edge-lifetime
  patterns into the Go core so per-cascade work no longer rebuilds edge maps:
  dependency/dependent maps are `clear()`-ed in place (reusing backing buckets)
  instead of re-allocated, `track()` skips re-writing an existing edge, and
  `Cell` observers drop the `*func` indirection with an early return when there
  are none. Measured on the hot paths (`make bench`): `SlotRecompute` 4→0
  allocs/op (512→0 B, ~1.9× faster), `MemoEqualityGuard` 4→0 allocs/op (512→0 B,
  ~1.9× faster), `BatchCoalesce` 31→1 allocs/op (4,144→160 B, ~2× faster). The
  zero-alloc steady state (`CellReadWrite`, `CellMapInsertRead`) is unchanged.
- **O(1) effect-queue drain.** `pendingEffects` is now a head-pointer ring that
  pops in O(1) and compacts when drained, instead of front re-slicing (which
  leaked the backing array) plus a linear splice on dispose. Fixes the
  unbounded growth of the effect queue under long-lived contexts.
- **`ThreadSafeReactiveMap` read/write split.** The keyed-map lock is now an
  `sync.RWMutex`: `Observe` / `IsPresent` / `PresentCount` / `PresentKeys` take
  a read lock; only materialization (`GetOrInsertWith` / `Set`) takes a write
  lock. Concurrency semantics are unchanged and stay clean under `-race`.
- **Fast goroutine-id for `ThreadSafeContext`.** The reentrant lock no longer
  calls `runtime.Stack` (walk + format) on every acquisition. Added
  `internal/goid`: on amd64 it reads the runtime `g` pointer from TLS and the
  `goid` field directly (offset probed once at first use, with a two-goroutine
  consensus that removes false positives); non-amd64 and any probe failure fall
  back to the portable `runtime.Stack` parse. All unsafe reads live in assembly
  so `go vet` and `-race`/checkptr stay clean. Verified against `runtime.Stack`
  across goroutines, under GC, and under `-race`.

## 0.14.0

### Added

- **`WorkQueueCell` competing-consumer delivery (`#lzworkqueue`).** Exclusive
  FIFO claims use stable item ids and fresh delivery ids, worker-scoped
  ack/nack settlement, strict visibility expiry, tail redelivery, bounded
  dead-letter handling, and independent reactive count readers.

## 0.13.1

### Fixed

- **Serialized monotonic outbox cursors.** Every `DurableStoreOutbox` operation
  refreshes the persisted acknowledgement cursor, so a stale handle cannot
  regress replay or retention semantics after another handle advances the same
  durable store.

## 0.13.0

### Added

- **`CrdtTree` (`#lzcrdttree`).** `TextCrdt` now implements the generic
  lossless-document contract with identity-preserving snapshot/delta and merge.
- **Storage-independent durable outbox (`#lzdurableoutbox`).** `OutboxStore`
  provides the five ordered-byte operations, `DurableStoreOutbox` owns cursor and
  replay semantics, and `FileOutboxStore` supplies an append-only crash/restart
  adapter. Ack records fold by `max`, so stale handles cannot regress the cursor.

## 0.12.0

### Added

- **`TopicCell` broadcast topics (`#lztopiccell`).** Independent absolute
  subscriber cursors, durable offline replay, ephemeral disconnect lifecycle,
  per-subscriber reactive invalidation, snapshot restore, and safe prefix GC at
  the slowest durable cursor.

## 0.9.0

### Changed

- **Demand-driven queue reader-kinds + optional `Peek`/`Capacity` (Phase 0,
  `#relaycell`).** `QueueCell` reader-kinds (`Head`/`Len`/`IsEmpty`/`IsFull`) are
  now demand-driven memoized `Slot`s (were eagerly-set `Cell`s): a successful
  push/pop derives no reader value and invalidates only the readers whose value
  provably changed. `Peek`/`Capacity` become optional capabilities via interface
  segregation — the required `QueueStorage` contract is
  `TryPush`/`TryPop`/`Len`/`IsClosed`/`Close`; `PeekableStorage[T]` adds a `Head`
  reader and `BoundedStorage` adds `IsFull`. A raw-channel-style backend conforms
  with neither. Observable semantics are unchanged; all conformance fixtures stay
  green.
- **BREAKING:** `QueueReaderHandles` `Head`/`Len`/`IsEmpty`/`IsFull` are now
  `*Slot` (were `*Cell`); `IsClosed` stays `*Cell`.

## 0.8.0

### Added

- **Reliable Sync (`#lzsync` + `#sync-driver`).** The delivery-reliability layer
  over the `Snapshot`/`Delta`/`CrdtSync` planes (lazily-spec § Reliable Sync), at
  parity with the `lazily-rs`/`lazily-kt`/`lazily-js` references:
  - `ResyncCoordinator` — receiver-side `Apply`/`RequestSnapshot`/`Ignore`
    decision function, multi-epoch-span aware, single-request-per-gap suppression.
  - `DurableOutbox` interface + `InMemoryOutbox` — append-before-send,
    `AckThrough` retention, `ReplayFrom` cursor (at-least-once → exactly-once).
  - `OrSet` (add-wins) + `WireLwwRegister[V]` liveness cells on the CrdtSync plane.
  - `SyncDriver` + `IpcSink`/`IpcSource`/`Clock`/`SnapshotProvider` seams — the
    full-duplex drain → retain-on-fail → receive/route → advertise-ack loop.
  - `ResyncRequest` / `OutboxAck` `IpcMessage` control frames (FFI kinds 4/5).
  Replays the 5 `conformance/reliable-sync/` fixtures + SyncDriver loop-shape
  tests (16 new; 279 total, `-race` clean). Go is now ✅ on both coverage rows.

## 0.7.0

### Changed

- **Keyed-collection unification (`#reactivemap`).** Unified all keyed reactive
  collections on a single generic primitive `ReactiveMap[K, V, H]` (reactive
  membership + order, `GetOrInsertWith` mint-on-access, `Remove`, `Move*`) over
  the entry handle kind `H` (`*Cell[V]` input cells / `*Slot[V]` derived slots),
  mirroring lazily-rs `cell_family.rs`. Two thin specializations embed it with
  the handle fixed: `CellMap[K, V]` (input cells — adds the cell-only `Set` and
  eager value-minting `Entry`/`EntryWith`) and `SlotMap[K, V]` (derived slots —
  `GetOrInsertWith` lazy mint-on-access + `MaterializeAll` eager pre-mint; no
  `Set`). The `Send + Sync` (`ThreadSafeCellMap`/`ThreadSafeSlotMap`) and async
  (`AsyncCellMap`/`AsyncSlotMap`) flavors follow the same shape.
- **Removed the materialization-mode machinery.** Deleted `ReactiveFamily`,
  `ThreadSafeReactiveFamily`, `AsyncReactiveFamily`, `CellFamily`, the
  `MaterializationMode` enum (`Eager`/`Lazy`/`DefaultMaterializationMode`), and
  all `*Family` constructors. There is no longer an eager/lazy mode flag: eager
  is a pre-mint loop (`MaterializeAll`), lazy is mint-on-access
  (`GetOrInsertWith`). Behavior is unchanged; the shared
  `conformance/materialization/*.json` fixtures (now `"model": "SlotMap"`) still
  pass.

## 0.6.0

### Added

- **Thread-safe reactive family (`ThreadSafeReactiveFamily`, `#lzmatmode`).** The
  `Send + Sync` flavor of `ReactiveFamily`: keys `K` map to per-entry reactive
  values of one `EntryKind`, allocated per a `MaterializationMode`, with all
  present-set mutation serialized by an internal `sync.Mutex`. Once built its
  address is stable, so concurrent goroutines may share a `*ThreadSafeReactive
  Family` and serve `Observe`/`Get` from any goroutine with no per-key locking of
  the value axis. Obeys the eager/lazy contract, observational transparency, and
  present-set monotonicity, plus **materialization confluence**: the present set
  and every observed value are independent of the order in which keys are
  materialized under concurrency (`materialize_present_comm` /
  `materialize_observe_comm`). Constructors `ThreadSafeEager/LazySlotFamily` and
  `ThreadSafeEager/LazyCellFamily`; surface `Get`/`Observe`/`Set`/`IsPresent`/
  `PresentKeys`/`PresentCount`/`Mode`/`EntryKind`. Verified under `-race` with an
  N-goroutine confluence soak. Flips the Go **Thread-safe reactive family** cell
  to ✅.

- **Async reactive family (`AsyncReactiveFamily`, `#lzmatmode`).** The async
  flavor of `ReactiveFamily`, adding a **resolution axis** orthogonal to the
  present-set axis: a derived (slot) entry is *pending* until `Drive`n (the
  analog of `AsyncContext.GetAsync`), then *resolved*; input (cell) entries are
  resolved at build. A non-blocking `Observe` returns `(value, ok)` — `(_, false)`
  while pending, `(value, true)` once resolved. The single-threaded transparency
  law weakens to **eventual transparency**: once a node resolves its observed
  value is the canonical value, identical to the synchronous family
  (`eventual_transparency`, `async_resolved_matches_sync`, `observe_pending_is_none`,
  `cell_resolved_at_build`, `resolve_monotone`, `resolve_preserves_observe`).
  Mutex-guarded for cross-goroutine owners. Flips the Go **Async reactive
  family** cell to ✅.

- **Reactive family sync (`#lzfamilysync`).** The distributed CRDT plane
  (`CrdtPlaneRuntime`) now syncs a keyed family as a unit: a keyed op for a
  family entry NOT registered locally **materializes** the entry on ingest
  (seeded from the op's converged register) instead of being dropped —
  membership propagates, values are adopted, a later last-writer-wins update
  converges, re-ingest is idempotent, and a derived aggregate over the family
  (e.g. a count of `true` entries) converges across replicas. Each entry is an
  LWW register addressed by `NodeKey` `namespace/<suffix>`, materialized on a
  locally-private node id (above `familyNodeBase = 1 << 48`) so it never collides
  with an app cell. A `MembershipEpoch` reactive signal bumps whenever an entry
  materializes so a derived aggregate recomputes. Surface `RegisterFamilyLww`/
  `FamilySetLww`/`FamilyKeys`/`FamilyValueLww`/`MembershipEpoch`. Conforms to
  `lazily-formal`'s `FamilySync` module (`applyOp_eq_merge`, `applyOp_present`,
  `applyOp_absent_adopts`, `present_merge`, `applyOp_idem`, `aggregate_converges`)
  and replays `conformance/familysync/materialize_on_ingest.json`. Flips the Go
  **Reactive family sync** cell to ✅ — completing full Go feature parity.

## 0.5.0

### Added

- **Reactive family + materialization mode (`ReactiveFamily`, `#lzmatmode`).** A
  unified keyed reactive family mapping keys `K` to per-entry reactive nodes,
  allocated per a `MaterializationMode`. Entry kind (`EntryKindCell` input
  `*Cell[V]` / `EntryKindSlot` derived `*Slot[V]`) is orthogonal to mode: cell
  entries are always materialized; derived slots are allocated eagerly (default,
  `EagerSlotFamily`) or lazily on first read (`LazySlotFamily` — "materialize on
  pull", never-read nodes never allocated). Materialization mode is never
  observable on the value axis — eager and lazy return identical values
  (observational transparency); it changes allocation timing and memory only.
  Present set grows monotonically (deferral, not de-allocation) and the lazy set
  is a subset of the eager set. `Observe`/`GetCell`/`GetSlot`/`Set`/`IsPresent`/
  `PresentKeys`/`PresentCount`/`Mode`/`EntryKind` surface. Conforms to
  `lazily-formal`'s `Materialization` module and replays the
  `conformance/materialization/*.json` fixtures (observational transparency,
  deferral-not-deallocation, entry-kind orthogonality). The existing `CellFamily`
  is the input-cell collection specialization. Flips the Go **Reactive family**
  coverage cell to ✅.

## 0.4.0

### Added

- **Cross-process zero-copy transport (`BlobBackend` / shm / arrow, `#lzzcpy`).**
  Large cell/slot payloads now cross the IPC plane as descriptors, not copies.
  A producer spills an oversized payload to a pluggable `BlobBackend` (minting a
  `ShmBlobRef`) and ships only the descriptor; the receiver resolves it against
  the same backend and reads the bytes in place. Three backends ship:
  `InProcessBackend` (wraps `ShmBlobArena` — single address space),
  `ArrowBackend` (holds Apache Arrow IPC stream bytes), and `ShmBackend` (Linux
  — a genuine POSIX `shm_open` + `mmap` region with an atomic bump allocator,
  resolving cross-mapping). `SpillMessage`/`SpillValue` apply the threshold spill
  policy across `Snapshot`/`Delta`/`CrdtSync`; a receiver-side `BlobRouter`
  resolves any descriptor by its `backend` discriminator. `ShmBlobRef` gains an
  optional `backend` field (`shm` | `arrow` | `in_process`) that defaults to
  `shm` and is omitted on the wire when default, so legacy descriptors validate
  unchanged — the transport is a strict superset of the shared-memory blob path.
  The backend-agnostic laws (spill-then-resolve identity, backend isolation, ABA
  generation safety, checksum integrity) match `lazily-formal`'s
  `ZeroCopyTransport.lean` and the `delta_zero_copy_arrow` conformance fixture.
  Flips the Go **Cross-process zero-copy transport** coverage cell to ✅.

## 0.3.0

### Added

- **Reactive queue (`QueueCell` + `QueueStorage`).** `QueueCell` is a FIFO
  collection composed of cells — not a new cell kind — whose reactive shell
  invalidates by **reader kind** rather than by position: `Head` (the current
  head value), `Len`, `IsEmpty`, `IsFull` (the bounded-queue backpressure
  signal), and `IsClosed`. A push invalidates `Len`/`IsEmpty` (and `Head` when
  transitioning from empty); a pop invalidates `Head`/`Len`/`IsEmpty`; a
  bounded queue's pop that makes room invalidates `IsFull` so a producer
  `Effect` observing it resumes without polling; a no-op (Full / Empty / Closed
  / idempotent close) invalidates nothing. Reader-kind independence comes "for
  free" from the host `Cell` PartialEq guard: the shell re-derives the four
  content cells from storage after each op inside one `Context.Batch`, and any
  cell whose value is unchanged suppresses its cascade (a push to a non-empty
  queue leaves `Head` cached).
  - **SPSC primitive with an MPSC usage rule** — `QueueCell` is a
    single-producer / single-consumer primitive; multi-producer is the same
    primitive used inside a `Context.Batch` boundary (no `MPSCQueueCell` type).
    Per-producer FIFO is preserved; inter-producer order is deterministic within
    a batch.
  - **Pluggable `QueueStorage` backend** — the shell is storage-agnostic; the
    default `VecDequeStorage` (unbounded or bounded) is the reference backend,
    and a custom backend (ring buffer, broker client, consensus log) drops in
    via `NewQueueCellWithStorage`. Distribution is a storage-backend property.
  - **Closure lifecycle** — pop on closed + non-empty drains; pop on closed +
    empty returns `Closed` (distinct from `Empty`); push after close is an
    error; close is idempotent and terminal (the formal
    `Closed_then_stays_Closed` invariant).
  - Conforms with `lazily-spec`/`cell-model.md` § Reactive queues and replays
    all five `lazily-spec`/`conformance/collections/queuecell_*.json` fixtures
    (SPSC push/pop, popped-head observation, MPSC multi-writer, bounded
    backpressure, closure lifecycle), plus direct tests for backpressure-driven
    effect wake-up and a custom ring-buffer backend.

## 0.2.0

### Added

- **Lossless tree CRDT (M1).** `LosslessTreeCrdt` — a single rooted
  concrete-syntax tree whose leaves own every rendered byte (`render == source`
  for valid, invalid, and unknown source). Implements the M1 op vocabulary
  (create / tombstone / intra-parent reorder / leaf-edit / split-leaf /
  merge-adjacent-leaves) with op-based delta sync over a **dotted non-contiguous
  version frontier** (`TreeVersionFrontier` / `TreeDotRange`) that keeps
  delivery holes re-requestable, plus the `prev` causal chain for out-of-order
  text ops. Leaf text embeds `TextCrdt` wholesale; leaf-local wire offsets are
  UTF-8 bytes. Conforms to `schemas/lossless-tree.json` +
  `schemas/lossless-tree-delta.json` and replays all nine
  `conformance/lossless-tree/` compute fixtures (exact round-trip, anti-entropy
  with a hole, concurrent same-parent insert / move+edit / incompatible-shape
  convergence).
- **Command / RPC message plane (`command-plane-v1`).** `CommandProjection`
  (the reducer) + `CommandRpcClient` (the RPC facade) over the four
  externally-tagged frames `CommandSubmit` / `CommandCancel` / `CommandEvents` /
  `CommandProjection`. Terminal authority is the causal receipt, not the event
  or the transport: a unary `call` resolves only when a terminal
  `CausalReceipt` folds in. Implements generation guards, idempotency
  (duplicate command/event/receipt/cancel ids), cancel-before-terminal-only,
  and terminal-conflict fail-closed. Conforms to `schemas/message-passing.json`
  and replays all eight `conformance/message-passing/` fixtures. The plane is
  feature-gated; peers advertise `command-plane-v1` in `CapabilityHandshake`.

### Changed

- **On-node slot cache (perf).** Cached slot values now live on the `Slot`
  itself instead of a shared identity-keyed `Context` map. A read is a direct
  field access on the node, so read latency no longer grows with total graph
  size by probing a whole-graph hash table. On the spreadsheet-scale benchmark
  this flattens viewport recalc from 24.9 µs → **2.70 µs** at 2M cells and
  103 µs → **7.12 µs** at 10M cells, and roughly halves cold/full recalc. No API
  change except `Context.Size()` now reports the number of cached slots (was the
  map length; equivalent); all 153 tests + conformance fixtures unchanged. See
  [BENCHMARKS.md](BENCHMARKS.md).

## 0.1.0

Initial release — the Go binding of the lazily reactive-signals family, at full
feature parity with the other bindings and conformant with `lazily-spec` and
`lazily-formal`.

### Added

- **Reactive graph** — `Context`, `Cell`, `Slot`, `Signal`, `Effect`, `Memo`,
  and `Batch`, with lazy-by-default recompute, the PartialEq guard, eager
  `Signal` materialization, and memo-equality cascade suppression.
- **Thread-safe context** — lock-backed `ThreadSafeContext` for concurrent
  access.
- **Async reactive context** — `AsyncContext`, a channel-serialized reactive
  scope driven by a single owner goroutine, with supersession via context
  cancellation.
- **Flat state machine** (`StateMachine`) and **Harel/SCXML state charts**
  (`StateChart`, `ChartDef`) — compound states, orthogonal regions, shallow and
  deep history, entry/exit/transition actions, and named fail-closed guards.
- **Keyed cell collections** — `CellMap`, `CellTree`, `CellFamily`, with
  value/membership/order reactivity independence and LIS move-minimized
  reconciliation.
- **Memoized semantic tree** (`SemTree`) with ancestor-chain-only recompute.
- **Stable-id alignment** — anchors, content hashes, and word-LCS similarity.
- **CRDTs** — free-text character CRDT (`TextCrdt`) with delta sync, move-aware
  sequence CRDT (`SeqCrdt`), registers (`MvRegister`, `PnCounter`, `CellCrdt`),
  and the hybrid logical clock (`Hlc`, `HlcStamp`, `StampFrontier`).
- **IPC wire protocol** — `Snapshot`, `Delta`, `CrdtSync`, and the shared wire
  primitives, with full JSON round-trip fidelity to the `lazily-spec` fixtures.
- **Shared-memory blob path** (`ShmBlobArena`).
- **Distributed CRDT plane** — `CrdtPlane`, `CrdtPlaneRuntime`, anti-entropy,
  and WebRTC transport + signaling (`SignalingRoom`).
- **State projection / mirror** and **causal receipts** (`CausalReceipts`).
- **C-ABI FFI boundary** (cgo) and **capability negotiation**
  (`CapabilityHandshake`).
- **Instrumentation / benchmarks.**
- Conformance harness replaying the shared `lazily-spec` IPC, collections, and
  state-chart fixtures; CI with `gofmt`/`vet`/`build`/`test` + the race detector.
