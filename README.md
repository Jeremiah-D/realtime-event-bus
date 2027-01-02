# realtime-event-bus

> **Portfolio reconstruction** — a project built from scratch to demonstrate
> realtime systems engineering. It is not employer production code and does not
> contain any proprietary material.

## Inspiration

This project is inspired by a publicly stated engineering focus:

> "Exposed real-time market data, order-room negotiation and reputation over WebSocket + gRPC"

It rebuilds the *core primitives* behind that kind of system — topic fan-out,
backpressure, and reconnect control — as a small, zero-dependency TypeScript
library.

## What it implements

- **`src/bus.ts` — `EventBus`**: in-process publish/subscribe with wildcard
  topic patterns (`market.*` matches `market.btc`; `**` matches zero or more
  segments, so `market.**` matches `market`, `market.btc` and
  `market.btc.trades`; a bare `*` or `**` matches every topic). Each distinct
  pattern is compiled to a `RegExp` once and shared by all subscribers on
  that pattern (evicted when its last subscriber leaves), so the hot publish
  path never re-parses patterns. A publish-side prefix inverted index
  (`Map<prefix, Set<subscriberId>>`) prunes the per-publish regex tests:
  each pattern files under its literal segment prefix (the segments before
  its first `*`/`**` — e.g. `market.btc.*` files under `market.btc`,
  patterns starting with a wildcard file under the empty key), and each
  publish looks up only the full topic, its progressively shorter segment
  prefixes, and the empty key. A pattern that matches is guaranteed to be
  among the candidates, so the compiled regex — still the final authority —
  confirms with identical matching semantics. The index is maintained
  incrementally (keys are evicted when their last subscriber leaves) and
  `getStats().indexSize` reports how many distinct prefix keys are live.
  `publish()` fans out to all matching subscribers and returns how
  many accepted the message. Each subscriber gets an independent bounded
  queue; delivery is batched on a microtask so slow consumers exert real
  backpressure instead of blocking publishers. `publishBatch(messages)` fans
  out a whole batch and schedules a single flush for it — N messages cost one
  event-loop round instead of N — with identical matching, drop, and
  backpressure semantics, returning the total accepted deliveries.
  `tryPublish(topic, payload, opts?)` (EB-193) is the backpressure-aware
  sibling of `publish`: before admission it checks the live queues of the
  subscribers matching the topic, and when any of them sits at or above its
  high-water mark the publish is shed immediately with
  `{ admitted: false, reason: 'backpressure' }` — the publish-side
  load-shedding signal, so a producer can back off and retry later instead
  of piling backlog onto an already-hot subscriber. The shed is
  pre-admission (no sequence number consumed, nothing written to the durable
  log, no rate-limit budget burned), counts in
  `TopicStats.backpressureRejected` / `BusStats.backpressureRejected` (plus
  the shared `rejectedMessages`), and fires `onAdmissionRejected` with
  reason `'backpressure'`. When no subscriber is over water the call runs the
  exact `publish` pipeline, returning `{ admitted: true, accepted, seq }`.
  `publish` itself is unchanged: it always admits, and subscriber-side
  backpressure keeps handling overload downstream.
  `subscribe()` accepts an
  `onBackpressure` callback that fires — once per excursion, re-armed after the
  queue drains — when a subscriber's queue reaches its 80% high-water mark,
  reporting queue size, capacity, and the cumulative `droppedCount`. A
  mirrored `onDrained` callback fires when the queue recedes below the mark,
  signalling the consumer may resume full speed. Opt-in `queueMaxBytes`
  adds a byte budget on top of the count bound: payloads are estimated as
  JSON UTF-8 bytes, and a message whose admission would overflow the budget
  sheds entries per the subscriber's `dropPolicy` exactly like count
  evictions — the shed counts into `droppedCount` and surfaces as a
  sequence gap. A count-only queue cannot see memory pressure from a few
  huge messages among many small ones; `getStats().queueBytes` exposes the
  live buffered byte total across subscribers. `subscribeReliable()` opts a
  subscriber into at-least-once delivery: the handler receives a `Delivery`
  envelope (`msg`, per-subscriber `seq`, `redeliveries` count) with `ack()` /
  `nack()` — `nack()` requeues immediately at the tail (FIFO order kept),
  and deliveries still outstanding after `ackTimeoutMs` (default 5 s,
  live-revisable bus-wide with `setDefaultAckTimeout`, EB-404) are
  requeued automatically. Redelivered messages keep their original TTL
  deadline. `unackedCount(subId)` and `getStats().unackedDeliveries` expose
  the outstanding-delivery backlog. Opt-in `deadLetter` bounds redelivery:
  a message requeued more than `maxRedeliveries` times (default 5) moves to
  the subscriber's dead-letter queue instead of being retried forever —
  inspect it with `getDeadLetterMessages(subId)` (DLQ-local `seq`, topic,
  payload, `redeliveries` count, `deadLetteredAt`, `lastError` — the thrown
  error message, or `nack`/`ack-timeout` when nothing was thrown — the
  end-to-end `traceId` when the message was traced, original TTL deadline;
  `{ limit }` caps the result to the newest entries) and hand it back with
  `replayDeadLetter(subId, seq)` (fresh redelivery budget, original
  `seq`/deadline preserved — no false sequence gap). The
  DLQ is bounded (`maxEntries`, default 1000, oldest evicted first) and a
  synchronously throwing handler counts as an immediate redelivery attempt
  rather than crashing the flush. `getStats().deadLetteredMessages` counts
  every dead-lettering. The budget, capacity, and per-entry TTL are live-revisable
  per subscriber without re-subscribing — `setDeadLetterBudget(subId, patch)`
  (EB-365) moves only the fields present (`maxRedeliveries` / `maxEntries` /
  `maxAgeMs`, an explicit `maxAgeMs: null` clears the TTL): raising the budget
  rescues a message still in the immediate redelivery loop, lowering it
  dead-letters on the next failure, messages already on the retry ladder walk
  the ladder to the end unaffected, tightening `maxEntries` evicts the oldest
  only on the next dead-letter enqueue (after an expire-first sweep), and a
  newly set `maxAgeMs` expires old entries on the next lazy sweep. Revisions
  are audited as `dead_letter_budget_revised` (actor `system`); passing the
  current values is a no-op with no audit. A bus-level default budget is
  live-revisable with `setDefaultMaxRedeliveries(n)` (EB-526): new reliable
  subscribers that opt into `deadLetter` and omit `maxRedeliveries` take the
  bus default instead of 5 — the resolution chain is explicit > bus default
  > 5, the default never enables a DLQ for a subscriber that did not pass
  `deadLetter`, and an explicit `0` still dead-letters on the first failure;
  `null` clears the default back to 5, and setting `5` on a bus with no
  default installed is a no-op with no audit. A bus-level default
  capacity is live-revisable with `setDefaultMaxDeadLetterEntries(n)`
  (EB-527): new reliable subscribers that opt into `deadLetter` and
  omit `maxEntries` take the bus default instead of 1000 — the
  resolution chain is explicit > bus default > 1000, the default never
  enables a DLQ for a subscriber that did not pass `deadLetter`, and
  tightening the default never evicts an existing subscriber's entries
  (eviction still happens only on the next dead-letter enqueue);
  `null` clears the default back to 1000, and setting `1000` on a bus
  with no default installed is a no-op with no audit. A bus-level
  default dead-letter entry TTL is live-revisable with
  `setDefaultMaxDeadLetterAgeMs(n)` (EB-528): new reliable
  subscribers that opt into `deadLetter` and omit `maxAgeMs` take
  the bus default instead of no TTL — the resolution chain is
  explicit > bus default > no TTL, the default never enables a DLQ
  for a subscriber that did not pass `deadLetter`, and expiry
  happens on the next lazy sweep (entries are dropped when
  `getDeadLetterMessages` / `replayDeadLetter` runs, or before the
  next dead-letter enqueue, and counted in
  `dlqExpiredMessages`); `null` clears the default back to no TTL,
  and re-setting the same TTL or clearing an already-unset default
  is a no-op with no audit. Opt-in `deadLetter.diagnosticTopic` fans each
  dead-lettering out as one diagnostic event on the configured topic — the
  original payload plus `{ subscriberId, pattern, seq, lastError,
  redeliveries, traceId, deadLetteredAt }` metadata — so operators consume
  and alert on every poison message from a single topic instead of polling
  per-subscriber DLQs. The topic is live-revisable per subscriber without
  re-subscribing — `setDeadLetterDiagnosticTopic(subId, topic)` (EB-460)
  retargets the next dead-lettering's diagnostic event (a subscriber with
  no topic can opt in; passing `null` clears it so only the fan-out stops);
  entries already dead-lettered never re-emit, and the DLQ entries, budget,
  retry ladder, auto-replay, approval gate, and callbacks are untouched.
  Revisions are audited as `dead_letter_diagnostic_topic_revised` (actor
  `system`); passing the current topic is a no-op with no audit. A
  bus-level default covers new subscribers — `setDefaultDeadLetterDiagnosticTopic(topic)`
  (EB-530) installs the `diagnosticTopic` future reliable subscribers that
  opt into `deadLetter` and omit `diagnosticTopic` fall back to, so one call
  points the whole fleet's poison-message diagnostics at a single alerting
  topic; the resolution chain is explicit > bus default > no diagnostic, the
  default never enables a DLQ for a subscriber that did not pass `deadLetter`,
  an explicit `null` at subscribe time still throws `RangeError`, `null`
  clears the default, and revisions audit as
  `default_dead_letter_diagnostic_topic_revised` (`{ previous,
  diagnosticTopic }`). Opt-in `deadLetter.autoReplay` (EB-134) re-enqueues
  dead-lettered messages automatically after an exponential backoff
  (`initialDelayMs` default 1000, `maxDelayMs` default 60000,
  `backoffMultiplier` default 2) instead of waiting for a manual
  `replayDeadLetter`: the replay preserves the original `messageId` and
  bypasses the dedup window, cooperating with `deduplicateMessages`, and
  each replay gets a fresh redelivery budget. After
  `maxAutoReplayAttempts` (default 3) the message is marked `poisoned`
  and `onPoisoned` fires — permanently isolated, no further automatic
  replays. Unsubscribing cancels pending replays; a manual
  `replayDeadLetter` supersedes the scheduled one. `getStats()` exposes
  `autoReplayed` / `autoReplayExhausted` / `poisoned`. Disabled by
  default. The backoff and replay budget are live-revisable per
  subscriber without re-subscribing — `setDeadLetterAutoReplay(subId,
  patch)` (EB-367) moves only the fields present (`initialDelayMs` /
  `maxDelayMs` / `backoffMultiplier` / `maxAutoReplayAttempts`); passing
  `null` clears auto-replay outright, and a `null` clear can be followed
  by a fresh enable (EB-535): passing `true` — or an object patch — on a
  subscriber that never enabled auto-replay enables it, `true` resolving
  to the factory defaults (`1000` / `60000` / `2` / `3`) and an object
  resolving its missing fields against the same defaults, while `null`
  on a never-enabled subscriber is a silent no-op. An enable only arms
  dead-letterings after it — entries already in the DLQ are not
  retro-armed — and auto-replay still bypasses the approval gate. Raising
  `maxAutoReplayAttempts` rescues a message at the poison edge, lowering
  it (including to `0`) poisons on the next dead-lettering once the
  carried attempt count reaches the new max, and the delay fields only
  shape the next arming — an already-armed timer keeps the delay it was
  armed with and still fires once after a clear. Revisions are audited
  as `dead_letter_auto_replay_revised` (actor `system`, new value `null`
  on a clear, old value `null` on a fresh enable); passing the current values is a no-op with no audit.
  A bus-level default covers new subscribers —
  `setDefaultDeadLetterAutoReplay(autoReplay)` (EB-532) installs the
  `autoReplay` future reliable subscribers that opt into `deadLetter`
  and omit `autoReplay` fall back to, so one call switches fleet-wide
  dead-letter self-healing on or off; the resolution chain is explicit
  > bus default > closed, the default never enables a DLQ for a
  subscriber that did not pass `deadLetter`, an explicit `false` still
  switches a subscriber off under a `true` default, an explicit `null`
  at subscribe time still throws `TypeError`, `null` clears the
  default, and revisions audit as
  `default_dead_letter_auto_replay_revised` (`{ previous, autoReplay }`,
  both the resolved four-field form, `false`, or `null`).
  The dead-letter callbacks themselves are live-revisable the same way
  (EB-434, via `reviseSubscriberDeadLetterCallbacks(subId,
  { onDeadLetter?, onPoisoned? })`): only a reliable subscription that
  opted into `deadLetter` at subscribe time can be retuned — a
  non-reliable subscription, and a reliable one with no DLQ configured,
  both throw `RangeError`. Either callback can be replaced or cleared
  with `null` (cleared means diagnostics-only alerting: the DLQ move
  and the diagnostic-topic fan-out still happen, just never alerted).
  Only the callbacks move: the budget, the retry ladder, the auto-replay
  config, the DLQ entries, and the diagnostic topic are untouched, so
  entries already dead-lettered keep their content and the new callbacks
  govern from the next dead-lettering / poisoning. A patch that provides
  neither field, and an illegal callback value, both throw `RangeError`
  with the live callbacks untouched, and a same-value revision is a
  no-op with no audit. Every success is audited as
  `subscriber_dead_letter_callbacks_revised`
  (`{ onDeadLetter: 'set' | 'cleared' | 'unchanged',
  oldOnDeadLetter: 'set' | 'absent', onPoisoned: 'set' | 'cleared' |
  'unchanged', oldOnPoisoned: 'set' | 'absent' }`).
  (Real-time systems / backend engineering: dead-letter observability.)
  High-throughput in-order consumers can call
  `ackUpTo(subId, seq)` (EB-76) to cumulatively acknowledge every
  outstanding delivery with `seq <= seq` in one call instead of acking
  each `Delivery` handle: it returns the number actually acked, skips
  non-outstanding seqs silently (never delivered, already settled, or
  dead-lettered), and throws `RangeError` for a `seq` outside the
  subscriber's delivery history or a non-reliable subscriber (an unknown
  subscriber id returns 0). A range contributes a single ack-latency
  sample — the last acked message's accepted→ack latency — while each
  delivery still runs the tracker's uniform settle path (so
  `maxInflight` slots release and idle-ack activity records exactly as
  with individual acks). `getStats().ackedRanges` counts the calls. Consumers that process out of
  order or in subsets call `ackBatch(subId, deliveries)` / `nackBatch(subId,
  deliveries)` (EB-107) to settle an arbitrary set of `Delivery` handles
  in one call — the complement of `ackUpTo`'s contiguous range, amortizing
  per-message bookkeeping. Each handle settles exactly like an individual
  `ack()` / `nack()` (per-message ack-timeout/DLQ budget, per-message
  ack-latency/trace/SLO sampling under the live-only guard; a batch nack
  requeues each message at the tail in batch order, EB-11 FIFO), stale
  handles are silent no-ops, and handles that never came from this
  subscriber throw after the valid ones settle (one bad handle never
  pollutes the rest of the batch). Returns the number actually settled;
  unknown subscriber returns 0, non-reliable subscriber throws
  `RangeError`. `getStats().ackBatches` / `getStats().nackBatches` count
  the calls. A slow consumer that is still working can call
  `extendAckDeadline(subId, seq, { extensionMs })` (EB-255) — or
  `{ newDeadlineMs }` for an absolute bus-clock deadline — to restart
  one outstanding delivery's ack-timeout timer without acking,
  nacking, or touching the message, its sequence, or its redelivery
  count; the subscription-level `ackTimeoutMs` is unchanged. It is
  fail-closed: an already-acked, already-timed-out, or unknown `seq`,
  an unknown or non-reliable subscriber, and any malformed option all
  throw `RangeError`, and every success is audited as
  `ack_deadline_extended` (`{ seq, extensionMs, deadlineMs }`). The batch
  form `extendAckDeadlines(subId, [{ seq, extensionMs | newDeadlineMs }])`
  (EB-257) extends several outstanding deliveries on one reliable
  subscriber in one call, with the same per-entry semantics and
  per-entry `ack_deadline_extended` audit; it is fail-closed as a
  batch — one unknown, already-acked, already-timed-out, or duplicate
  `seq`, or one malformed entry, rejects the whole batch with no timer
  touched and no audit written — and returns
  `{ extended, seqs }` in batch order (an empty batch is a no-op). The
  subscription-level default itself can be revised with
  `setAckTimeout(subId, ackTimeoutMs)` (EB-259): deliveries tracked
  after the call arm their timers with the new value, while
  already-outstanding deliveries keep the timer they were armed with —
  extending those stays `extendAckDeadline`'s job, so the default
  revision and the live-timer extension stay orthogonal. It is
  fail-closed like the others (an unknown or non-reliable subscriber,
  or a non-positive / non-finite value, throws `RangeError` with the
  old default and the audit log untouched), and every success is
  audited as `ack_timeout_revised`
  (`{ ackTimeoutMs, oldAckTimeoutMs }`). The bus-wide default itself
  (5 s at startup) can be revised with
  `setDefaultAckTimeout(timeoutMs, actor = 'system')` (EB-404): reliable
  subscriptions created after the call that omit their own
  `ackTimeoutMs` arm their timers at the new default, while
  subscriptions that already exist keep the tracker value they were
  created with (or last revised to), and already-outstanding deliveries
  keep the timer they were armed with. It is fail-closed like the
  others (a non-positive / non-finite value throws `RangeError` with
  the live default untouched), a revision identical to the current
  default is a no-op with no audit, and every success is audited as
  `default_ack_timeout_revised`
  (`{ previous_timeout_ms, timeout_ms }`); restoring the factory
  default is `setDefaultAckTimeout(5000)`, and a restart restores it
  too. The
  diagnostic goes through the normal publish
  pipeline (ACL, schema validation, rate limiting); an admission rejection
  suppresses it without affecting the DLQ move, and a dead-lettered
  diagnostic message never emits a second diagnostic (no recursion).
  `getStats().diagnosticEvents` counts admitted diagnostics. Every message carries a per-topic `seq`
  (monotonic from 1, assigned at publish time); the bus watches each
  subscriber's deliveries and counts skipped numbers into `getStats()`
  `sequenceGaps` (per topic and global, with `lastSeq` per topic) —
  backpressure drops and TTL expiries surface as gaps, while at-least-once
  redeliveries never do.
  `subscribeToGroup(groupId, pattern, handler, opts)` registers a
  Kafka-style consumer-group member: members of the same
  `(groupId, pattern)` compete — each matching message is delivered to
  exactly one member, picked round-robin in join order — while different
  groups on the same pattern each receive a copy. A slow member never
  blocks the group: assignment does not skip full queues, the member's own
  drop policy applies. Membership changes rebalance implicitly
  (`onRebalance` fires on affected members with the new roster); opt-in
  `rebalanceDebounceMs` (EB-169) merges a burst of membership changes
  into one rebalance event for storm protection. The rebalance callback
  itself is live-revisable (EB-439, via `setRebalanceCallback(subId, cb |
  null)`): only a group member can be retuned — a plain subscription
  throws `RangeError` — and `null` clears it back to audit-only
  reporting (the rebalance still happens and is still audited as
  `rebalance`, just with no operator callback fired). The roster, the
  assignment, the debounce window, the linger windows, and the
  member-level partition listener (EB-209) are untouched. A same-value
  revision is a no-op with no audit, and every success is audited as
  `rebalance_callback_revised` (`{ hasCallback: <boolean>,
  oldHasCallback: <boolean> }`). A throwing callback is swallowed, so
  observation never blocks the rebalance. The bus
  tracks the per-group assignment watermark (`getGroupOffsets`: highest
  per-topic `seq` handed to any member) and consumer checkpoints
  (`commitOffset` / `getCommittedOffsets`); `getStats().consumerGroups`
  lists live groups. Group-level checkpoints are mirrored into a pluggable
  `OffsetStore` (`EventBusOptions.offsetStore`, in `src/offsetstore.ts`;
  default in-memory): inject a shared store (e.g. a Redis/Postgres adapter)
  so checkpoints survive restarts and are visible across bus instances,
  and reseed a fresh bus with `await bus.recoverFromOffsetStore()`
  (highest-seq-wins, never regressing live commits). Opt-in
  `autoCommit: { intervalMs }` on `subscribeToGroup` (EB-127) is the
  Kafka-style `enable.auto.commit` analogue: every `intervalMs` each
  member's commit timer checkpoints the highest per-topic `seq` its group
  has been handed since the last commit, through the same `commitOffset`
  path — so the offset journal and the `OffsetStore` write-through see
  exactly the same writes as manual commits. Pending checkpoints also
  flush early — before any handoff-linger window is computed — on every
  rebalance (member join or leave), on member leave/unsubscribe, and on
  static session expiry: a revoked member's in-flight work is checkpointed
  before ownership moves. Manual `commitOffset` and auto-commit are
  idempotent together, highest-seq-wins: an auto-commit never regresses a
  checkpoint a manual commit moved further. The timer is an unref'd
  wall-clock interval — it never keeps the process alive. Default off:
  absent means no timer, no tracking, zero behavior change.
  `getStats().autoCommittedOffsets` counts the auto-committed checkpoints
  (`eventbus_autocommitted_offsets_total` in `src/metrics.ts`). The
  interval is fixed by the group's first opt-in member — a later member
  that opts in with a different interval fails to join with `RangeError`
  — and can be revised live via `setGroupAutoCommit(groupId, intervalMs |
  null, actor = 'system')` (EB-344): every armed member's timer is
  re-armed in place at the new interval (pending checkpoints untouched,
  flushing on the next tick at the new cadence), and `null` flushes the
  pending checkpoints once first and then stops every timer, clearing
  the group's interval until a member opts in again. A group that never
  opted in refuses with `RangeError`; re-affirming the current interval
  is a no-op with no audit. Audited as `group_auto_commit_revised`
  (`{ intervalMs, oldIntervalMs }`); `getGroupAutoCommit(groupId)`
  reports the live interval, or `undefined` when the group never opted
  in. Bus-level default (EB-468, via
  `setGroupDefaultAutoCommit(intervalMs | null, actor = 'system')`): a
  new group whose joining member omits `autoCommit` takes the live bus
  default instead of running with no auto-commit — `null` clears it
  back to unset. An explicit interval always wins, a live group keeps
  the interval it was recorded with, and a drained group recreated
  later takes the default then in effect. Audited as
  `group_default_auto_commit_revised` (`{ previous, intervalMs }`,
  `null` when unset). Opt-in `partitions` on `subscribeToGroup` switches a
  competing set from per-message round-robin to Kafka-style partition
  assignment: the key space is divided into N logical partitions, each owned
  exclusively by one member. A keyed message's partition is
  `sha256("k\0" + key) mod N` (one key always lands on one partition, so
  per-key order is preserved within its exclusive consumer); a keyless
  message hashes `(topic, seq)` for a deterministic spread.
  Publish-side alignment (EB-93): a message published with an explicit
  publish-side partition (EB-90 — i.e. on a topic with more than one
  partition) is consumed on that partition instead of being re-hashed, so
  the producer's partition-local ordering survives end to end. When the
  group's partition count differs from the topic's, the publish partition
  folds into the group's space with a stable modulo (`publishPartition %
  N`); keyed-baseline skips, causal-clock skips and per-partition
  watermarks are all recorded against the aligned partition. Messages
  with no publish-side partition (single-partition topics, pre-partition
  log records) keep the hash routing above. Assignment is
  rendezvous (highest-random-weight) hashing over the member roster —
  deterministic from the roster alone, so joins/leaves only migrate the
  partitions whose winner actually changed — or, with opt-in
  `assignment: 'sticky'` on `subscribeToGroup`, the sticky balanced
  assignor (`src/sticky.ts`, EB-54): every member owns `floor(P/N)` or
  `ceil(P/N)` partitions and each rebalance migrates exactly the minimal
  diff the balance requires, so unaffected partitions keep consuming
  through the rebalance with no pause and no replay (cooperative
  protocol, no stop-the-world reassignment). For anything else, pass a
  custom `assignor` (`src/assignor.ts`, EB-106): any `{ name, assign }`
  object whose `assign(partitions, members, previous)` computes
  `partition -> owner` purely and deterministically (rack-aware,
  weighted, …). The assignor is fixed by the
  group's first member (like the partition count); `onRebalance` events
  report it as `partitionRebalance.strategy`. The bus tracks per-partition
  assignment watermarks (`getPartitionWatermarks`: highest per-topic `seq`
  per partition) and per-partition checkpoints
  (`commitOffset(group, topic, seq, { partition })`, journaled to the offset
  log and recovered across restarts; `getPartitionCommittedOffsets`). On
  every rebalance the new owner of each migrated partition automatically
  replays its uncommitted backlog — `(partitionCommitted ?? groupCommitted,
  watermark]` per topic — from the durable log (requires `durableLogDir`;
  without it the rebalance event still carries the watermarks for the
  operator). `onRebalance` events carry `partitionRebalance`
  (`assignment` + `migrated[]` with from/to/watermarks); a member that
  subscribes with `resumeFromSeq` replays only its own partitions past its
  resume point (its explicit window suppresses the automatic migration
  replay — no double delivery). The partition count is fixed by the group's
  first member: a later joiner that disagrees throws `RangeError` and its
  subscription is rolled back. **Partition-count expansion** (EB-210):
  `setGroupPartitionCount(groupId, n)` grows a partitioned group's logical
  partition count at runtime (growth only — a shrink or no-op throws
  `RangeError`). The group's fixed assignor recomputes deterministically
  with the pre-expansion assignment as `previous`: the built-ins never move
  an old partition (rendezvous scores per partition, sticky targets only
  grow), so old partitions keep their owners, watermarks, and committed
  offsets, and only the new partitions migrate (`migrated[]` entries with
  `from: null`). New partitions start from the latest offset — no backlog
  replay. An operator rebalance fires (`trigger: 'expand'`, `memberId: ''`;
  the rebalance debounce is bypassed) so members observe the migration
  through `onRebalance`/`rebalanceListener`, and the change is audited
  with `partitionsBefore`/`partitionsAfter`. A custom assignor that moves
  an old partition gets the normal cooperative handoff, selected with the
  pre-expansion routing so it stays exact. **Assignor live switch** (EB-346):
  `setGroupAssignor(groupId, assignor | 'rendezvous' | 'sticky' | null, actor = 'system')` switches a
  partitioned group's partition assignor at runtime without re-subscribing its members — the hot-skew
  escape hatch: when one member lags under a rendezvous placement, the operator switches the group to a
  lag-aware (or zone-aware / weighted) assignor and the partitions migrate without tearing the group down.
  Only the assignor moves — the roster, the partition count, the committed offsets, the assignment watermarks,
  and the rebalance-debounce window are untouched — and the switch reuses the existing rebalance path: the
  cached assignment is invalidated, the new assignor recomputes with the pre-switch assignment as its
  `previous` input, each migrated partition's new owner replays its uncommitted backlog from the durable log,
  and an operator rebalance fires (`trigger: 'assignor'`, `memberId: ''`; the rebalance debounce is bypassed)
  so `partitionRebalance.strategy` reports the new name. A custom assignor is trial-run against the live roster
  before anything moves (a throwing or invalid assignor aborts with the old assignor in place); the built-ins
  skip the trial. Zone-aware, lag-aware, and weighted assignors arrive as factory-built `PartitionAssignor`
  objects; the string form only names `'rendezvous'` and `'sticky'`, and `null` restores the live bus default
  (`setGroupDefaultAssignment`, EB-523 — `'sticky'` when set, otherwise `'rendezvous'`).
  An unknown groupId, a group that never opted into partitions, or an ambiguous groupId throws `RangeError`;
  switching to the running assignor is a no-op with no audit. Audited as `group_assignor_revised`
  (`{ assignor, oldAssignor }`). A fully drained group records the switch by the audit entry alone, and the
  next generation's first member re-fixes the assignor under the first-member-fixes rule. **Bus-level default
  assignment** (EB-523): `setGroupDefaultAssignment(assignment, actor = 'system')` revises the live bus default
  a new partitioned group's first member falls back to when it omits its own `assignment` — `'sticky'` to cut
  new groups fleet-wide to minimal-migration placement with one call, `setGroupDefaultAssignment('rendezvous')`
  to restore the factory default (always `'rendezvous'` unless revised; no construction-time option, no config
  snapshot entry, a restart restores `'rendezvous'`). The value chain is custom assignor > member-explicit
  assignment > bus default > `'rendezvous'`; a revision only affects groups created after it — a group keeps the
  assignor its first member baked in, a drained-and-rebuilt group takes the default live at rebuild time, and
  the default never participates in mismatch determination (an explicitly different member still throws
  `RangeError`). `setGroupAssignor(groupId, null)` restores the live bus default. Audited as
  `group_default_assignment_revised` (`{ previous, assignment }`, both always `'rendezvous'` / `'sticky'`). **Partition fencing
  token** (EB-441): every (re)computation of a partitioned group's assignment table produces a monotonically
  increasing fencing generation — 1 on the first assignment, +1 on every rebalance or revocation that recomputes
  the table — reported on `partitionRebalance.generation` in `onRebalance` events and on
  `getGroupAssignment(groupId, pattern).generation` (`0` for a classic round-robin group, which carries no
  generation). The bus stamps every partitioned group delivery with the generation live at enqueue time: a
  delivery still queued when its partition moves is dropped at the drain gate instead of reaching the old owner's
  handler — the new owner replays the partition's uncommitted backlog from the watermark, so the drop loses
  nothing — and each drop is audited as `stale_partition_generation` (`{ group, partition, presented_generation,
  live_generation }`). The same fence guards per-partition checkpoints: `commitOffset(group, topic, seq,
  { partition, generation })` presents the generation the member was served under, and a commit whose generation
  no longer matches the live one is rejected with `RangeError` (audited the same way) and the committed offset
  does not move — so a revoked member's late checkpoint can never land on top of the new owner's. Omitting
  `generation` keeps the legacy unchecked commit. Generations live only in the assignment table's memory state
  (a restart reassigns from scratch); a fully drained group's counter is retained, so a recreated group continues
  the sequence and a stale generation from the dead generation can never pass as fresh. **Manual rebalance
  trigger** (EB-351): `triggerGroupRebalance(groupId, pattern?, actor = 'system')` fires a consumer-group
  rebalance on demand — the operator's "rebalance now" — without touching the roster, the partition count, or
  the assignor. The rebalance debounce is bypassed, so the event fires immediately (`trigger: 'operator'`,
  `memberId: ''`); partitioned groups report the net migration since the last emitted rebalance, so a membership
  change absorbed into a pending debounce window surfaces to `onRebalance`/`rebalanceListener` (revoke/assign in
  the expand-path shape) now instead of at window end, while a steady-state trigger migrates nothing and the
  listeners stay silent. A `pattern` selects one competing set directly; without one, the groupId must own
  exactly one. Audited as `group_rebalance_triggered` (`{ trigger: 'operator', members }`), recorded before the
  rebalance itself (audited as `rebalance` with `trigger: 'operator'`). A fully drained group is an audited
  no-op — the trigger is recorded but no rebalance fires; a drained partitioned group is still known, while a
  fully drained round-robin group reads as unknown. **Topic partition scaling**
  (EB-216): `scalePartitions(topic, newCount)` is the Kafka
  `kafka-topics --alter --partitions` analogue applied end to end on one
  topic — real-time systems' elastic scale-out. Growth only (a
  shrink/no-op throws `RangeError`): the topic's publish-side rule grows
  first through the `setTopicPartitions` path, so new publishes immediately
  route by the new count (`sha256(partitionKey) mod newCount`), then every
  partitioned consumer group whose pattern is exactly that topic expands
  to the new count through the same sticky minimal-migration path —
  each group fires its operator rebalance with the existing `trigger:
  'expand'` shape, and groups whose pattern is a wildcard (or that are
  already at/above the new count) are left alone. The no-migration
  guarantee is Kafka-style: stored partition data — durable-log records,
  per-partition sequence counters, assignment watermarks, committed
  offsets — is never moved or renumbered; new partitions start empty from
  the latest offset. The scale is audited as `topic_partition_scaled`
  (topic, `partitionsBefore`/`partitionsAfter`, the expanded groups), and
  `getStats().topicPartitions` / the `eventbus_topic_partitions` gauge
  report the configured per-pattern counts. **Consumer-group member limit** (EB-196):
  opt-in `maxMembers` on `subscribeToGroup` caps the roster at N members —
  a join that would add a roster entry past the cap fails fast with
  `RangeError` before anything registers (no half-joined member, no
  rebalance triggered). Like the partition count, the limit is fixed by
  the group's first member: a later joiner that names a different value
  throws and is rolled back. Static rejoins (`instanceId`) reclaim their
  existing slot and are never rejected. The limit can also be set or
  raised at runtime via `setGroupMaxMembers(groupId, pattern, n)` (never
  below the current member count); a stale limit from a dead generation
  is dropped when the group is recreated. `getStats().consumerGroups`
  rows report the active limit as `memberLimit`. Bus-level default
  (EB-467, via `setGroupDefaultMaxMembers(n | null)`): a new group
  whose first member omits `maxMembers` takes the live bus default
  instead of running uncapped — `null` clears it back to unset. An
  explicit value always wins, a live group keeps the limit it was
  recorded with, and a drained group recreated later takes the
  default then in effect. Audited as
  `group_default_max_members_revised` (`{ previous, maxMembers }`,
  `null` when unset). This is consumer-group
  scale governance: it bounds the roster the rebalance and routing tables
  must handle, so a runaway autoscaler cannot drag a group into a
  rebalance storm. **Consumer-group auto.offset.reset** (EB-207):
  opt-in `autoOffsetReset: 'earliest' | 'latest'` on `subscribeToGroup`
  decides where a joining member starts when it has NO committed offset —
  neither in memory nor journaled (`commitOffset` / the offset journal).
  `'earliest'` (default) starts from the smallest available seq for the
  group's pattern — the durable log's earliest record; without a durable
  log there is no history, so the member starts at the live stream.
  `'latest'` starts at the current max assigned seq + 1: the member only
  sees messages published after it joined. resetOnlyOnce: the policy fires
  only while nothing is committed — once any committed offset exists
  (committed by this member or anyone), a joining member takes the normal
  committed-offset recovery path instead (`resumeFromSeq` seeded from
  `getCommittedOffsets` for round-robin groups, the
  `(committed, watermark]` migration replay for partitioned groups) and
  the policy is never re-applied. An explicit `resumeFromSeq` /
  `resumeFromTime` always wins over the policy, and a static rejoin inside
  its session window never resets. Partitioned groups decide per
  partition. Any other value throws `RangeError` before anything
  registers. The group-level default can be revised live via
  `setGroupAutoOffsetReset(groupId, pattern, policy, actor = 'system')`
  (EB-400): future members that omit their own `autoOffsetReset` fall back
  to the stored default instead of `'earliest'` — `'latest'` to skip the
  backlog after an incident, `'earliest'` to replay it after a fix. A
  member-explicit option always wins, an explicit `resumeFromSeq` /
  `resumeFromTime` still wins over the policy, and the revision never
  touches live members or committed offsets and fires no rebalance; the
  default is runtime state (no snapshot, no restart recovery).
  `getGroupAutoOffsetReset(groupId, pattern)` reports the stored default
  (`undefined` when none), `clearGroupAutoOffsetReset(groupId, pattern,
  actor = 'system')` drops it (returning whether one was stored), and
  `getStats().consumerGroups` rows report it as `autoOffsetReset`. Audited
  as `group_auto_offset_reset_revised` / `group_auto_offset_reset_cleared`.
  The bus-level terminal default can be revised live via
  `setGroupDefaultAutoOffsetReset(policy, actor = 'system')` (EB-465):
  it fills in only when a joining member omits its own `autoOffsetReset`
  and its group holds no stored group default — member-explicit > group
  default > bus default. The factory default is `'earliest'` (the
  previous hard-coded terminal value); restoring it is
  `setGroupDefaultAutoOffsetReset('earliest')`, there is no clear method.
  The revision is live-only (a restart restores `'earliest'`), touches no
  live member or committed offset, and fires no rebalance.
  **Consumer-group offset seek** (EB-376):
  `seekGroupOffsets(groupId, pattern, targets, { actor = 'system' })` is the Kafka-style operator seek —
  it repositions a group's committed offsets at runtime and replays the live members from the new positions,
  without re-subscribing anyone: `targets` maps each concrete topic to `'earliest'` (replay from the log's
  start), `'latest'` (fast-forward to the live head, no replay), or an explicit `seq` (replay everything past
  it). The checkpoint moves first through the `commitOffset` path — durable-log offset journal append,
  `OffsetStore` mirror, lag re-evaluation — then every live member of the `(groupId, pattern)` competing set
  replays its topics from the new position through the same durable-log replay as the subscribe-time resume
  (a partitioned group replays only each member's assigned partitions; a round-robin group replays the full
  range into every member). A rewind is at-least-once by design: replayed messages may reach a consumer that
  already processed them, so consumers dedupe by `messageId` when that matters. Already-queued backlog and
  in-flight reliable deliveries are untouched — the replay is additive — and a seek never counts as a sequence
  gap. Fail-closed: an unknown group (no live members and no committed offsets), an illegal target, or a rewind
  without a durable log throws `RangeError` before anything moves; a fast-forward only moves the checkpoint and
  is always allowed; empty targets is a no-op. A rewind's lower seq is appended to the offset journal, but the
  journal's recovery is highest-wins, so a restart before the next forward commit reseeds the pre-seek
  checkpoint while the live process replays from the new position. Audited as `group_offsets_seeked`
  (`{ groupId, pattern, targets, previous }`). Only the group level moves — per-partition checkpoints are
  untouched. **Consumer-group lag monitoring**
  (`src/grouplag.ts`): `getStats().groupLag` reports one row per
  (group, topic) — per (group, partition, topic) for partitioned groups —
  with `assignedSeq` (highest seq handed to the group), `committedSeq`
  (consumer checkpoint), and `lag = assigned - max(committed, lingerHeld)`.
  Live handoff-linger windows are excluded from lag (reported separately as
  `lingerHeldToSeq`), so a rebalance holding a leaver's backlog does not
  read as consumer lag. Alerting is opt-in via
  `EventBusOptions.groupLag`: `onGroupLag` fires once per threshold
  excursion (latch semantics: rearms after the lag falls back),
  `thresholdMessages` sets the default (100; `0` alerts on any lag),
  `thresholds` overrides per groupId, and
  `setGroupLagThreshold`/`clearGroupLagThreshold` adjust at runtime with an
  immediate re-evaluation, and `setGroupLagDefaultThreshold` (EB-363) retunes
  the default every group without an override falls back to, re-evaluating
  every group at once — and `setGroupLag` (EB-565) installs the whole monitor
  live on a bus that never opted into `groupLag`, with no restart — lag is
  re-checked on every assignment, commit,
  and rebalance, so a lag spike during a rebalance alerts promptly. Lag rows
  are exposed as `eventbus_group_lag_messages{group,topic}` and
  `eventbus_group_partition_lag_messages{group,topic,partition}` gauges in
  `src/metrics.ts`. **Consumer rebalance listener** (EB-209): opt-in
  `rebalanceListener` on `subscribeToGroup` adds Kafka-style
  `ConsumerRebalanceListener` semantics for partitioned groups —
  `onPartitionsRevoked(member, partitions, ctx)` fires for partitions the
  member loses (revoke first), `onPartitionsAssigned(member, partitions)`
  for partitions it gains. The `member` argument is the roster key (the
  `instanceId` for static members, the subscription id otherwise). The
  revoke context carries `commitOffsetsSync(offsets)` — the Kafka
  commitSync analogue — which checkpoints through the same `commitOffset`
  path (durable-log journal included), so it is idempotent with offset
  auto-commit (EB-127): highest seq wins, never regresses. The listener
  fires before the group-level `onRebalance` notification, so a member
  checkpoints before anyone acts on the new roster; callback errors are
  isolated (a throwing listener never blocks the rebalance) and counted
  in `getStats().rebalanceListenerErrors`. Only meaningful with
  `partitions`: round-robin groups have no partitions, so the listener
  never fires there — use `onRebalance` (EB-16) for roster join/leave
  notification. Must be an object with function callbacks; anything else
  throws `RangeError` at registration. The listener itself is
  live-revisable (EB-444, via `reviseRebalanceListener(subId, patch)`):
  each callback can be replaced or cleared with `null` independently —
  a field left out keeps its live value, a patch with neither field
  throws `RangeError` — and the new listener governs from the next
  rebalance. This is the member-level hook (which partitions this
  member gained or lost); the group-level roster callback `onRebalance`
  is a different level of the same event and is revised separately
  (EB-439, via `setRebalanceCallback`). A same-value revision is a
  no-op with no audit, and every success is audited as
  `rebalance_listener_callbacks_revised` (per-callback `set` /
  `cleared` / `unchanged` with the old `set` / `absent` state).
  `subscribe()` also accepts an opt-in content `filter`
  predicate: a message the filter rejects never enters that subscriber's
  queue — no backpressure budget consumed, no adaptive-throttle token
  burned — and the subscriber's per-topic baseline advances over it, so a
  deliberately skipped message never counts as a sequence gap (a message
  genuinely dropped while later ones are filtered can still stay invisible
  — the sampling limit of any gap detector). The filter sees the raw
  application payload and the concrete topic, applies to durable-log replay
  too, and for group members is evaluated on the assigned member only;
  `getStats()` reports `filteredMessages` per topic and globally.
  Opt-in composite `patterns` (`{ patterns, mode, exclude }`, EB-70) add
  multi-pattern include/exclude matching per message, evaluated after the
  content filter: `mode: 'any'` (default) delivers when any include pattern
  matches the topic, `mode: 'all'` only when every include pattern does, and
  any `exclude` match drops the message — e.g. include `market.**` with
  `exclude: ['market.btc.*']` to take the market feed while dropping the noisy
  BTC leg. Composite-rejected messages are skipped exactly like filter
  rejections (never queued, no backpressure budget, no throttle token, no
  sequence gap) and count into `filteredMessages`; the same narrowing applies
  to durable-log replay and to shadow mirrors. Patterns compile through a
  dedicated composite cache — separate from the single-pattern
  `patternCache`, so `getStats().patternCacheSize` keeps its meaning — and
  `getStats().compositeSubscriptions` reports the live composite count.
  Illegal combinations throw `RangeError` at subscribe time: an empty
  `patterns` array, a bad `mode`, or an `exclude` set covering the include
  space so no message could ever be delivered.
  `bus.setCompositePatterns(subId, { patterns?, mode?, exclude? } | null)`
  (EB-387) revises a running composite subscription's rules live,
  partially — only the fields provided move — without unsubscribing:
  the next message awaiting enqueue is already judged under the new
  state, while already-queued messages are never re-judged or
  reordered and a replay in progress filters its remaining records
  under the new state. Passing `null` clears the composite (the
  subscription degrades to an ordinary single-pattern subscription,
  and later revisions are refused until it opts in again). The change
  is audited as `composite_patterns_revised` (new and previous
  patterns/exclude/mode); an identical revision is a no-op, and a
  subscriber that never opted into composite patterns refuses with
  `RangeError`. This only moves the composite narrowing — the base
  pattern itself still moves only through EB-74's pattern hot-update,
  and the queue, backpressure, dedup, and lag state are untouched.
  Bus default (EB-510, via
  `bus.setDefaultCompositePatterns(patterns | null)`): future
  subscribers that opt into `patterns` without an explicit field take
  the live bus default field by field — `{ patterns: ['a.*', 'b.*'],
  mode: 'all', exclude: ['b.x'] }` to give every new opt-in subscriber
  the same multi-pattern shape with one call, `null` to clear back to
  no default; `{}` opts in and takes the whole default, and the default
  may be partial (only the fields it carries fill in). The chain is
  explicit > bus default > required (with no default installed a missing
  `patterns` still throws), and the merged object goes through the
  subscribe-time validation, so an explicit `exclude` covering the
  merged include space still throws. The default never enables composite
  matching — a subscriber that does not opt into `patterns` is untouched
  by it. A revision never moves an already-subscribed composite, and
  `setCompositePatterns` still revises one subscriber at a time without
  consulting the bus default, so the default never re-applies to it.
  There is no construction-time option and the revision is live-only (a
  restart restores the unset default); a revision identical to the
  current default is a no-op with no audit. Audited as
  `default_composite_patterns_revised` (`{ previous, patterns }`).
- **`src/cluster.ts` — `ClusterHub` / `ClusterLink`**: cross-process
  cluster federation. Multiple Node processes form a cluster through a
  central TCP hub (`new ClusterHub({ port })`, TLS via `tls: { key, cert }`);
  each node joins with `bus.connectToHub({ url: 'tcp://host:port' })`,
  advertises its subscribed topic patterns, and receives the hub's route
  table. The hub is authoritative for routing: every membership or pattern
  change bumps a monotonic route version and propagates it; nodes apply only
  newer versions (a hub restart is detected via a new hub epoch,
  which supersedes the version — the version-conflict merge). Steady-state
  changes travel as incremental `routes-diff` frames
  (`{ type: 'routes-diff', baseVersion, version, hubEpoch, added, removed }`,
  `added`/`removed` are `{ nodeId, patterns }` entries) that chain onto the
  member's cached table: a diff applies only when `baseVersion` equals the
  applied version, the hub epoch is unchanged, and the version is strictly
  increasing — anything else (gap, epoch mismatch, corrupt frame) makes the
  member request the authoritative full `routes` snapshot via `routes-sync`
  instead of ever applying a diff out of order. Joins and reconnects always
  receive the full snapshot; the hub retains a bounded window of recent
  diffs (`new ClusterHub({ routeDiffRetention })`, default 64, `0` disables
  diffs) so a member that fell behind the window also rebuilds from the
  snapshot. Wire compatibility: members advertise the `routesDiff`
  capability in `hello`; members without it (pre-diff nodes) keep receiving
  full snapshots on every change — upgrade old nodes rather than mixing
  versions long-term, since they miss the bandwidth win, not correctness. A publish
  whose topic matches subscribers on other members is additionally forwarded
  to the hub, which stamps hub-global per-topic sequence numbers (and
  hub-global per-key numbers for keyed messages) and forwards only to the
  members whose advertised patterns match — route-aware, never a blind
  broadcast; purely local traffic never touches the network. The sending
  node serves its own subscribers from its local publish stream, so a
  transport failure can never lose an admitted message locally. Sequence
  epochs (`BusMessage.epoch`: absent locally, `hub:<epoch>` for cluster
  traffic) keep gap detection and per-key ordering honest across the two
  numbering spaces: an epoch change re-establishes the baseline instead of
  counting a phantom gap. When the transport drops, the node degrades to
  local-only mode on its cached routes (`clusterStatus()` /
  `getStats().cluster` report `degraded`) and reconnects with backoff
  (see `src/reconnect.ts`; `reconnect: false` disables it). Hub-side
  heartbeat management sweeps members that stop heartbeating
  (`heartbeatIntervalMs` / `heartbeatTimeoutMs`). The node-side heartbeat
  send interval is revisable without reconnecting (EB-339, via
  `bus.setClusterLinkHeartbeat(heartbeatMs)`): the armed timer is re-armed
  at the new interval when connected — no reconnect, no route re-sync, no
  connection-state change — and a revision made while backing off is stored
  for the next `startHeartbeat`. Only the send interval moves; the cached
  route table, the hub epoch, and the reconnect policy are untouched, and
  the hub-side `heartbeatTimeoutMs` is untouched and unvalidated, so the
  interval must stay well below the hub's silence bound. A bus with no
  cluster link, and any interval that fails the connect-time rule (a
  positive finite number), both throw `RangeError`; re-affirming the current
  interval is a no-op with no audit. Every success is audited as
  `cluster_link_heartbeat_revised`
  (`{ heartbeatMs: <number>, oldHeartbeatMs: <number> }`). The reconnect
  backoff policy is likewise revisable without reconnecting (EB-340, via
  `bus.setClusterLinkReconnectBackoff({ baseDelayMs?, maxDelayMs?,
  maxAttempts?, jitterMs? }, actor?)`): a field left out keeps its live value, the
  attempt counter and `onGiveUp` are untouched, and a backoff timer already
  armed keeps running at the delay it was armed with, so the new policy
  governs from the next backoff and the next failure reads the live
  `maxAttempts`. EB-395 adds `jitterMs` to the revision surface (a
  non-negative finite number, 0 for a deterministic, jitter-free policy):
  a base/cap revision no longer silently resets a custom jitter to the
  250ms default — the strategy is rebuilt at the merged jitter, so an
  operator can widen the spread mid-incident to de-synchronize a fleet
  rejoining the hub, or tighten it to 0 for a deterministic reconnect
  cadence. Only the policy moves — the cached route table, the hub
  epoch, and the heartbeat interval are untouched. The validation
  (`baseDelayMs` / `maxDelayMs` positive finite numbers, `maxAttempts` a
  positive integer, `jitterMs` a non-negative finite number) is the revision-time contract: the constructor never
  validated these numbers, so a link built with values outside it keeps its
  old unchecked behavior until first revised. A bus with no cluster link,
  and a link built with `reconnect: false`, both throw `RangeError`, as does
  any illegal value (one illegal field vetoes the whole revision); a
  revision that provides no field, and one identical to the current policy,
  are both no-ops with no audit. Every success is audited as
  `cluster_link_reconnect_backoff_revised` (`{ baseDelayMs, maxDelayMs,
  maxAttempts, jitterMs, oldBaseDelayMs, oldMaxDelayMs, oldMaxAttempts,
  oldJitterMs }`). The status callback itself is likewise revisable live
  (EB-449, via `bus.setClusterLinkStatusCallback(cb, actor?)`): it swaps
  the `onStatusChange` observer every status transition is handed to, so
  an operator can redirect link-status alerts to a new handler (or clear
  them with `null`, back to silent) without reconnecting — the new
  callback governs from the next status transition onward (a disconnect
  or a route update), already-emitted statuses are never replayed, and
  the link, the cached route table, the hub epoch, the heartbeat
  interval, and the reconnect policy are untouched. A throwing callback
  is swallowed by `emitStatus`, so a broken observer can never break
  the link. A bus with no cluster link, a closed bus, an illegal actor,
  and anything but a function or `null` all throw `RangeError` with the
  live callback untouched; re-installing the live callback (the same
  reference, including clearing a link with no callback) is a no-op
  with no audit. Every success is audited as
  `cluster_link_status_callback_revised`
  (`{ hasCallback, oldHasCallback }` — the callback itself is never
  written to the audit log). The hub's
  `heartbeatTimeoutMs` is untouched and unvalidated, so a retuned backoff
  that waits longer than the hub's silence bound can still get the node
  swept on the next drop. The hub-side silence bound itself is revisable
  live (EB-352, via `ClusterHub.setHeartbeatTimeout(timeoutMs)`): the sweep
  timer keeps its `heartbeatIntervalMs` cadence and reads the live value
  each round — it is never rebuilt — so a tightened bound drops an
  already-silent member at the next sweep and a loosened bound spares one
  that would have been swept under the old bound, which is the answer to a
  retuned backoff that waits longer than the old bound. The new value must
  stay above the live heartbeat interval (a member would otherwise be swept
  inside a normal heartbeat interval); anything but a positive finite number
  above the interval throws `RangeError` with the live timeout untouched,
  and re-affirming the current timeout is a no-op. The hub has no audit
  channel — the live value is observed via
  `ClusterHub.getStats().heartbeatTimeoutMs`. The hub-side sweep
  cadence itself is likewise revisable live (EB-356, via
  `ClusterHub.setHeartbeatInterval(intervalMs)`): when the sweep timer
  is armed it is rebuilt at the new interval — cleared and re-armed,
  still unref'd — so the next sweep lands on the new cadence, and a
  revision made before `listen()` is stored and arms the timer at
  that interval. Tightening the cadence drops an already-silent member
  at the next sweep (the answer to a tightened timeout bound that a
  5000ms cadence would not notice for seconds); loosening it gives a
  member more grace between sweeps. The new interval must stay below
  the live heartbeat timeout (a member would otherwise be swept
  inside a normal heartbeat interval); anything but a positive finite
  number below the timeout throws `RangeError` with the live interval
  untouched, and re-affirming the current interval is a no-op. The
  live value is observed via
  `ClusterHub.getStats().heartbeatIntervalMs`. The route-diff retention is
  likewise revisable live (EB-353, via
  `ClusterHub.setRouteDiffRetention(retention)`): only the bound moves —
  the route table, the route version, the hub epoch, and the member
  connections are untouched — and a shrink trims the retained ring eagerly
  inside the setter, so over-limit diffs do not linger until the next
  broadcast. Setting `0` switches incremental diffs off (the next change
  broadcasts the full snapshot; members that missed diffs pull the snapshot
  via `routes-sync`, unchanged) and raising it back above `0` switches diffs
  back on from the next change. Anything but a non-negative integer throws
  `RangeError` with the live retention untouched, and re-affirming the
  current retention is a no-op. Honest note: only the latest diff is
  consumed today, so retained older entries have no replay consumer yet —
  the live effect is the 0/non-0 switch and the memory bound, not a replay
  gain. The live value is observed via
  `ClusterHub.getStats().routeDiffRetention`. Payloads must be
  JSON-serializable for the wire (`Buffer` payloads travel as base64);
  compressed payloads are forwarded as envelopes and inflated on receipt
  (preset-dictionary bytes must be registered identically on every node).
  `ClusterLink.getStats()` exposes forwarded/received/error counters.
- **`src/bridge.ts` — `BridgeTransport` / `receiveFromBridge`**: cross-process
  fan-out bridge. Where the cluster link federates buses through a dedicated
  TCP hub, the bridge is the generic alternative: a pluggable transport
  interface (`new EventBus({ bridge: { transport } })`) that mirrors every
  admitted local publish to an external broker — Redis Streams, NATS, a queue —
  with the core staying zero-dependency (the adapter is implemented by the
  caller). Outbound, the bus hands the transport a `BridgeEnvelope` carrying
  the raw application payload (never a compressed envelope); a throwing
  transport or a rejected promise never reaches the publish path. Inbound,
  the transport hands envelopes to `bus.receiveFromBridge(envelope)`: they
  go through the same admission local publishes go through (alias
  resolution, ACL, schema validation, per-topic rate-limit budget, TTL at
  drain), get node-local sequence numbers, and are never mirrored back —
  the bridge stays loop-free. `key` (with its publish-order `keySeq`, so
  per-key ordering survives out-of-order transport delivery when each key
  has a single publishing node), `messageId`, the end-to-end `traceId`
  (32-hex, continued as a W3C `traceparent` on the peer), and the source
  TTL deadline (verbatim; otherwise the peer's own TTL rules apply) ride
  the envelope. Inbound envelopes queue in a bounded ingress buffer
  (`maxInboundQueue`, default 1024) drained on a microtask — a full buffer
  sheds per `dropPolicy` (EB-560): `'drop-newest'` (the default) refuses
  the newcomer, `'drop-oldest'` sheds the oldest queued envelope to admit
  it — and counts the shed envelope. Retune live with
  `bus.setBridge({ maxInboundQueue?, dropPolicy? })` (EB-313, EB-560): only the bound and the policy move —
  the transport and the health monitor are untouched — and the new bound
  and policy govern from the next inbound envelope onward (a tightened bound sheds
  on the next arrival, a loosened one admits more; a retuned policy decides the next shed). A bus that never
  enabled `bridge` gains one live with `bus.setBridge({ transport,
  maxInboundQueue?, health? })` (EB-559): the next publish mirrors to
  the new transport and `receiveFromBridge` starts accepting inbound
  envelopes — envelopes refused before the enable are not replayed,
  publishes before it are never back-mirrored — and the enable is
  live-only (a restart restores the unconfigured state). Only a bus that
  enabled `bridge` can be revised (otherwise a revision-shaped call
  without a `transport` throws `RangeError`); illegal
  values fail closed with the live bound untouched; an identical or empty
  revision is a no-op with no audit. Audited as `bridge_revised` (old and
  new bound and policy — both old values are `null` on the first enable). `getStats().bridge` reports
  `{ inbound, outbound, dropped, health }`, and the Prometheus exposition carries
  `eventbus_bridge_{outbound,inbound,dropped}_total`. Opt-in transport
  health monitoring (`bridge.health`, EB-168): periodic probes (custom
  `transport.probe()` or an envelope round-trip) plus mirror-outcome
  accounting — at `failureThreshold` consecutive failures outbound
  mirroring pauses (local delivery unaffected) until a probe succeeds
  again, with `bridge_unhealthy` / `bridge_recovered` audit events.
- **`src/durablelog.ts` — `DurableTopicLog`**: opt-in append-only per-topic
  JSONL log (`new EventBus({ durableLogDir })`). A bus constructed without a log can install one live with `setDurableLog(dir, opts?, actor?)` (EB-567): the root log opens over `dir`, the publish-side idempotent-dedup window reseeds from the journal, and already-sealed segments replay from the first subscribe after the install — audited as `durable_log_enabled`, live-only (a restart restores the unconfigured state); segment rotation, offload (`setDurableLogSegmentOffload`, EB-571), and the encryptor each have their own live enable. Every published message is
  appended as one line (`{v, seq, topic, at, expiresAt?, payload}`, one file
  per URL-encoded topic) before fan-out, so a restarted process pointed at
  the same directory recovers per-topic sequence counters — numbering
  continues gap-free, never reused — and `getStats()` reflects the recovered
  history. A resubscribing consumer passes
  `subscribe(pattern, handler, { resumeFromSeq })` to pre-fill its queue with
  every logged message on matching topics with `seq` greater than
  `resumeFromSeq` (`0` = everything): per-topic order follows `seq`,
  cross-topic order follows publish time, original TTL deadlines are kept
  (already-expired replays are dropped as expired at drain, not resurrected),
  and replay goes through the normal queue backpressure policy. For
  consumer-group members replay is per member from each member's own offset
  (seed from that member's `commitOffset`). A brand-new consumer (cold start)
  or a disaster-recovery replay that has no seq checkpoint can instead pass
  `subscribe(pattern, handler, { resumeFromTime })`: the queue is pre-filled
  with every logged message published strictly after that wall-clock
  timestamp (bus clock, `EventBusOptions.now`), in publish-time order, with
  the same TTL/filter/backpressure semantics. `resumeFromTime` and
  `resumeFromSeq` are mutually exclusive (one replay cursor), and honest
  about history: only what the log still retains replays — messages already
  compacted away cannot be recovered by time. `resumeFromSeq` without
  `durableLogDir` throws instead of silently replaying nothing.
  **Explicit gap repair** (`requestMissingReplay(subId, fromSeq, toSeq)`,
  EB-201): the remediation action after EB-13 sequence-gap detection. A
  live subscriber that observes a seq jump (e.g. saw 5 then 8) calls this
  to re-read the missing per-topic seq range from the durable log and
  re-enqueue it. Every matching log topic is scanned (alias-aware, like
  resume), the `[fromSeq, toSeq]` records are admitted through the normal
  replay path — TTL deadlines re-evaluated (expired counts as expired,
  never resurrected), subscriber filter and backpressure honored — and
  records already in the subscriber's queue (same topic+seq) are skipped
  so the repair never double-enqueues. Returns `{ replayed,
  unavailable }`: `replayed` is the count actually re-enqueued (also
  added to `getStats().gapRepaired` and
  `eventbus_gap_repaired_messages_total`); `unavailable: true` means no
  durable log or no records in the range — explicit, never faked.
  Bad arguments or an unknown subscriber id throw `RangeError`.
  Opt-in replay
  rate limiting (`replayThrottle: { messagesPerSec, burst? }`, EB-164) caps
  a resume replay's admission rate so a large cold-start replay cannot flood
  a slow handler or downstream: only records actually admitted into the queue
  burn budget (deliberately skipped records — filter rejections, linger
  windows, expired TTLs — cost nothing). When the budget runs dry the pass
  pauses — `done` stays false, nothing is dropped, no sequence gap is
  created, and the pass is never marked failed — and resumes automatically
  when the bucket refills: from an armed real timer on an idle bus, and
  from the flush loop (so an advanced injected clock resumes deterministically
  — advance the clock, then anything that flushes). `getStats()` exposes
  paused subscribers as `replayThrottled`, and the EB-71 `onReplayProgress`
  observer keeps its throttled reporting across the pause. `replayThrottle:
  true` paces at 1000 msgs/sec; it requires a resume cursor (passing it
  without one throws `RangeError`); invalid rates throw `RangeError` at
  `subscribe` time. Live-revisable with `setReplayThrottle(subId, patch |
  null, actor?)` (EB-448): a partial patch retunes the rate / burst for
  the next pass — the pass in flight keeps the bucket it started with —
  and `null` clears back to unpaced replay; only subscriptions that
  opted into `replayThrottle` can be revised, and a revision is audited
  as `replay_throttle_revised`. A subscription that never opted in can
  be enabled live with the same method (EB-534): `setReplayThrottle(subId,
  { messagesPerSec, burst? } | true, actor?)` throttles from the next
  pass — `true` enables the 1000 msgs/sec default, an object patch must
  set `messagesPerSec` (`burst` defaults to `ceil(messagesPerSec)`), and
  enabling requires a durable log (otherwise `RangeError`); `null` on a
  never-throttled subscription is a silent no-op, and a `null` clear can
  be followed by a fresh enable. An enable is audited as
  `replay_throttle_revised` with `oldThrottle: null`. Hot topics
  compact automatically (`durableLogMaxEntriesPerTopic`, default 10000,
  amortized rewrite at 2x). Or compact on demand with
  `triggerDurableLogCompaction(topic?, actor?)` (EB-573): the same
  pipeline runs at once, so dead weight is reclaimed immediately; only
  topics that drop at least one record are reported, in-bounds topics
  are left untouched, and the trigger is audited as
  `durable_log_compaction_triggered` (`{ topics }`). Namespace child
  logs are not compacted by this trigger — compact them with
  `triggerNamespaceDurableLogCompaction(namespace, topic?, actor?)`
  (EB-577), audited as `durable_log_namespace_compaction_triggered`
  (`{ namespace, topics }`). Opt-in time-based
  retention
  (`durableLogMaxAgeMs`, EB-85): records older than `now - maxAgeMs` (bus
  clock) are evicted when their topic compacts, dual-bounded with the
  count limit — a compact keeps records satisfying both. Delayed-delivery
  schedule records (`seq: 0`) are timer intents and never age out, so
  pending timers survive; evictions are counted in
  `getStats().durableLog.retentionEvicted`. Change the bound at runtime
  with `setDurableLogMaxAgeMs(ms, actor?)` (applies to the root log and
  every namespace child log, except a namespace with a stored
  per-namespace override — see below); the change is recorded in the subscription
  audit log as `retention_updated` with `{ from, to }`. Retune one
  topic's bound live with `setTopicDurableLogMaxAgeMs(topic, ms,
  actor?)` (EB-388): the topic compacts under its own bound from its
  next compact, `undefined` clears the override back to the live global
  value, and an overridden topic no longer follows later global moves
  (the override pins it) until cleared. The change is recorded as
  `topic_durable_log_max_age_revised` with `{ topic, maxAgeMs,
  oldMaxAgeMs }` (the first revision of a topic reports the live global
  value as its previous bound); `getTopicDurableLogMaxAgeMs(topic)` /
  `listTopicDurableLogMaxAgeMs()` observe the live overrides. Retune one
  namespace's bound live with `reviseNamespaceDurableLogMaxAgeMs(namespace, ms,
  actor?)` (EB-606): only that namespace's child log moves — the root log
  and every sibling namespace keep theirs — `undefined` clears the override
  back to the live global value, and an overridden namespace keeps its bound
  against later global moves (the override pins it) until cleared; a namespace
  deleted and re-registered re-opens with its stored bound. The change is
  recorded as `durable_log_namespace_max_age_revised` with
  `{ namespace, previous, current }` (the first revision of a namespace reports
  the live global value as its previous bound);
  `getNamespaceDurableLogMaxAgeMs(namespace)` /
  `listNamespaceDurableLogMaxAgeMs()` observe the live overrides (EB-620).
  Revisions
  are live-only — a restart clears every per-topic override, while
  already-evicted history stays evicted. Retune the
  per-topic entry budget live with
  `setDurableLogMaxEntriesPerTopic(maxEntriesPerTopic, actor?)` (EB-322):
  only the bound moves, already-persisted records are untouched, and the
  new bound governs from the next append-triggered compact — tightening
  does not force an immediate compact, loosening simply allows more
  capacity; to reclaim the space at once after tightening, call
  `triggerDurableLogCompaction(topic?, actor?)` (EB-573); for a
  namespace topic call `triggerNamespaceDurableLogCompaction(namespace,
  topic?, actor?)` (EB-577). It fans out
  to the root log and every namespace child log
  (a namespace registered later opens with the live bound), requires a durable log (constructed with `durableLogDir` or enabled live via `setDurableLog`, EB-567; a bus without one throws `RangeError`), and is
  audited as `durable_log_max_entries_revised` (old and new bound); an
  identical revision is a no-op with no audit. Retune one topic's entry
  budget live with `setTopicDurableLogMaxEntriesPerTopic(topic, n, actor?)`
  (EB-614): only that topic's retained entries trim under its own bound —
  sibling topics keep following the live global bound, and an overridden
  topic no longer follows later global moves (the override pins it) until
  cleared with `undefined`, which falls back to the live global value;
  tightening does not force an immediate compact (the next append past
  twice the new bound rewrites the file down to the newest entries under
  it), loosening governs from the next compact. It fans out to the root
  log and every namespace child log (a namespace registered later opens
  with the live mapping), requires a durable log, and is audited as
  `topic_durable_log_max_entries_per_topic_revised` (`{ topic,
  maxEntriesPerTopic, oldMaxEntriesPerTopic }`, `null` when cleared — the
  first revision of a topic reports the live global bound as its previous
  bound); an identical revision is a no-op with no audit.
  `getTopicDurableLogMaxEntriesPerTopic(topic)` /
  `listTopicDurableLogMaxEntriesPerTopic()` observe the live overrides;
  revisions are live-only — a restart clears every per-topic override.
  Retune the per-topic byte
  budget live with `setDurableLogMaxBytesPerTopic(maxBytesPerTopic,
  actor?)` (EB-323): pass `undefined` to clear the byte bound and return
  to count-only retention; only the bound moves, already-persisted
  records are untouched, and the new bound governs from the next append
  (rotation off: the next append past twice the new bound compacts down
  to the newest records that fit; rotation on: crossing the bound
  archives the live segment instead); call
  `triggerDurableLogCompaction(topic?, actor?)` (EB-573) to apply the new
  bound at once; for a namespace topic call
  `triggerNamespaceDurableLogCompaction(namespace, topic?, actor?)`
  (EB-577). It fans out to the root log and
  every namespace child log (a namespace registered later opens with the
  live bound), requires a durable log (constructed with `durableLogDir` or enabled live via `setDurableLog`, EB-567), and is audited as
  `durable_log_max_bytes_revised` (`{ from, to }`, `null` when unset);
  an identical revision is a no-op with no audit.
  `getDurableLogMaxBytesPerTopic()` (EB-655) reads the live byte
  bound back (`undefined` when unconfigured or cleared — count-only
  retention — and on a bus with no durable log), so operators can
  reconcile the effective bound without replaying the audit log.
  Retune the
  publish-dedup journal bound live with
  `setDurableLogPublishDedupMaxEntries(maxEntries, actor?)` (EB-328):
  the bound starts at the construction-time `idempotencyMaxEntries`
  (the journal persists the publish-side dedup window) and evolves
  independently of it afterwards — `setIdempotency` never moves it.
  Only the bound moves, already-persisted claims are untouched, and
  the new bound governs from the next claim-triggered compact
  (tightening does not force an immediate journal rewrite, loosening
  simply allows more capacity). It fans out to the root log and every
  namespace child log (a namespace registered later opens with the
  live bound), requires a durable log (constructed with `durableLogDir` or enabled live via `setDurableLog`, EB-567), and is audited as
  `durable_log_publish_dedup_max_entries_revised` (old and new bound);
  an identical revision is a no-op with no audit. Retune one
  namespace's publish-dedup journal bound live with
  `reviseNamespaceDurableLogPublishDedupMaxEntries(namespace, maxEntries,
  actor?)` (EB-609): only that namespace's child log moves — the root log
  and every sibling namespace keep theirs — and an overridden namespace
  keeps its bound against later global moves (the override pins it) until
  re-revised; a namespace deleted and re-registered re-opens with its
  stored bound. The change is recorded as
  `durable_log_namespace_publish_dedup_max_entries_revised` with
  `{ namespace, publishDedupMaxEntries, oldPublishDedupMaxEntries }` (the
  first revision of a namespace reports the live global value as its
  previous bound); an identical revision is a no-op with no audit;
  `getNamespaceDurableLogPublishDedupMaxEntries(namespace)` /
  `listNamespaceDurableLogPublishDedupMaxEntries()` observe the live
  overrides (EB-620). Retune one
  topic's publish-dedup journal bound live with
  `setTopicDurableLogPublishDedupMaxEntries(topic, maxEntries, actor?)`
  (EB-612): the shared root journal trims that topic's claims under its own
  bound from the topic's next claim-triggered compact, `undefined` clears
  the override back to the live global value, and an overridden topic no
  longer follows later global moves (the override pins it) until cleared.
  The change is recorded as
  `topic_durable_log_publish_dedup_max_entries_revised` with
  `{ topic, publishDedupMaxEntries, oldPublishDedupMaxEntries }` (the first
  revision of a topic reports the live global value as its previous bound);
  `getTopicDurableLogPublishDedupMaxEntries(topic)` /
  `listTopicDurableLogPublishDedupMaxEntries()` observe the live overrides.
  Revisions are live-only — a restart clears every per-topic override.
  Retune the
  segment-rotation triggers live with
  `setDurableLogSegmentRotation(patch, actor?)` (EB-355): a partial
  revision — only the fields provided move (passing a field as
  `undefined` clears that trigger, as long as at least one remains);
  only the triggers move, the in-flight live segment keeps its start
  time and counted entries, and the new triggers govern from the next
  append (a tightened entry budget rotates on that next append, the age
  budget is judged on record timestamps). It fans out to the root log
  and every namespace child log (a namespace registered later opens
  with the live triggers), requires a durable log (constructed with `durableLogDir` or enabled live via `setDurableLog`, EB-567), and is audited
  as `durable_log_segment_rotation_revised`
  (`{ from, to }`, `null` when a trigger is unset); an identical
  revision, or a patch with neither field, is a no-op with no audit.
  A bus constructed without rotation can enable it live with the same
  setter (EB-566): the stored history seeds the first segment — the
  pre-existing live file becomes the new segment's first segment, so
  the next append is judged against the real stored entry count and
  first record, and a first enable audits `from` with both triggers
  `null`. Retune one namespace's child log alone with
  `reviseNamespaceDurableLogSegmentRotation(namespace, patch, actor?)`
  (EB-591): only that namespace's triggers move — the root log and
  every sibling namespace keep theirs (a hot tenant can cut small
  segments while a cold tenant keeps large ones); the revision is
  stored as a per-namespace override, so a namespace deleted and
  re-registered re-opens with its stored triggers, while a full
  `setDurableLogSegmentRotation` clears every stored override. A child
  log without rotation configured refuses — enable rotation first with
  `setDurableLogSegmentRotation` (EB-566);
  `getNamespaceDurableLogSegmentRotation(namespace)` /
  `listNamespaceDurableLogSegmentRotations()` observe the live overrides
  (EB-620). Retune one topic's triggers
  alone with `setTopicDurableLogSegmentRotation(topic, patch, actor?)`
  (EB-615): a partial revision merged over the triggers in force for the
  topic (its override, else the live global triggers) — passing a field
  as `undefined` clears that trigger, as long as at least one remains —
  so a hot topic can cut small segments while a cold topic keeps large
  ones on the same bus; pass `undefined` as the patch to clear the
  override and fall back to the live global triggers. Inside a namespace
  child log the topic override wins over the namespace's own triggers
  (EB-591). On a bus with no rotation configured the revision enables
  rotation with the topic's triggers as the new bus-global triggers
  (EB-566). The revision fans out to the root log and every namespace
  child log (a namespace registered later opens with the live mapping),
  is audited as `topic_durable_log_segment_rotation_revised`
  (`{ topic, from, to }`, `null` when a trigger is unset), and is
  live-only — a restart clears every per-topic override. Unlike the
  EB-612/613/614 per-topic overrides, a rotation override does NOT pin
  the topic against later global moves: a full
  `setDurableLogSegmentRotation` clears every stored topic override
  (the EB-591 precedent). Observe the live overrides with
  `getTopicDurableLogSegmentRotation(topic)` /
  `listTopicDurableLogSegmentRotations()`.
  Corrupt log lines are skipped and counted
  (`getStats().durableLog.corruptLines`), never fatal; payloads
  `JSON.stringify` cannot represent are delivered live but skipped by the
  log. Opt-in Kafka-style keyed compaction (`durableLogKeyCompaction`):
  `publish(topic, payload, { key })` (also on batch/atomic/delayed
  publishes) stamps a compaction key on the log record, and the log then
  retains only the latest record per (topic, key) — older values for the
  same key are superseded: `readSince` never replays them (even before the
  file is rewritten), restart recovery rebuilds the key index from disk,
  and compaction rewrites the file keeping the latest record per key plus
  the newest `maxEntriesPerTopic` keyless messages (a full budget's worth of
  superseded records also triggers the rewrite early). Delayed-delivery
  schedule records are timer intents and are never compacted away; a keyed
  delayed message keeps its key across restart. Durability is process-restart grade (synchronous appends, no
  per-message `fsync`) — a crash log for recovery, not a write-ahead log.
  Alongside the per-topic files the log keeps one group-offset journal
  (`__group_offsets.jsonl`): every `commitOffset(groupId, topic, seq)` is
  appended as one line, and a bus opened over the same directory reseeds
  `getCommittedOffsets` from the highest committed seq per (group, topic)
  — checkpoints survive restarts, so a rejoining consumer that seeds
  `resumeFromSeq` from `getCommittedOffsets` picks up exactly where its
  predecessor committed. The journal compacts itself to the latest commit
  per (group, topic) past twice the entry budget (`getStats().durableLog.offsetEntries`
  reports its size). A leaving group member may open a graceful-handoff
  linger window (`subscribeToGroup(..., { handoffLingerMs })`): while the
  window is open, durable-log replay skips the group's assigned-but-
  uncommitted backlog for that member's in-flight work — a rejoining
  member's resume never delivers it twice — and after the window expires
  the backlog becomes replayable again (at-least-once). The `leave`
  rebalance event carries `lingerUntil` / `lingering` so operators can see
  the handoff; the operational recipe is `commitOffset` before leaving —
  the linger only covers what the leaver did not commit. Revisable after
  subscribe (EB-335, via `setGroupHandoffLinger(subId,
  handoffLingerMs)`): a member's window can be retuned without
  re-subscribing — the new value governs only departures after the
  revision (a window already armed keeps the `until` it was stamped
  with), `0` closes future windows, and a member that never opted in can
  be opted in this way. It is fail-closed (an unknown subscriber, a
  subscriber that is not a group member, or a non-finite/negative value
  throws `RangeError` with the live window and the audit log untouched),
  and a revision identical to the current window is a no-op with no
  audit. Every success is audited as `group_handoff_linger_revised`
  (`{ handoffLingerMs: <number>, oldHandoffLingerMs: <number> }`;
  `subId` / `groupId` ride on the event itself). A bus-level default
  (EB-471, via `setGroupDefaultHandoffLinger(windowMs)` /
  `getGroupDefaultHandoffLinger()`): members joining without their own
  `handoffLingerMs` take the bus default, filled in per member at join
  time — a later revision never moves an already-joined member's window
  or an already-armed window's `until`. An explicit `0` still means "no
  linger" and never takes the default; `null` clears the default back to
  no window. Audited as `group_default_handoff_linger_revised`
  (`{ previous, handoffLingerMs }`, `null` when unset). Every resume
  replay is observable per subscriber: `getStats().replayProgress` carries
  one row per subscription that replayed — `{ subscriberId, pattern,
  total, replayed, skipped, done, failed, error? }` — counting is
  independent per subscriber, so consumer-group members and partitioned
  members each get their own row. `skipped` counts deliberately
  unqueued records (content-filter / composite-pattern rejections,
  handoff-linger skips, already-expired TTLs — never failures);
  `failed` with `error` marks a pass that aborted on an error (replay
  stays fail-closed: the error still propagates to the `subscribe`
  caller). For a live feed of the same numbers, pass
  `onReplayProgress` (requires `resumeFromSeq` / `resumeFromTime`):
  it fires at most every `progressInterval` processed entries (default
  100) plus exactly once on completion (`done: true`) or abort
  (`failed: true`), and is error-isolated — a throwing observer can
  never disturb replay. The observer is live-revisable with
  `setReplayProgressCallback(subId, cb)` (EB-443): a subscription that
  has run at least one progress-tracked replay can swap its observer
  without re-subscribing — the new callback governs from the next
  pass (the next `seek`, group seek, or gap-repair replay), while a
  pass already in flight keeps the observer it started with;
  `null` clears back to silent replay with `getStats().replayProgress`
  still updating, and a revision identical to the live callback is a
  no-op. Fail-closed: an unknown subscriber, a never-replayed
  subscription, or a non-function non-`null` value throws `RangeError`
  with the live callback untouched; every success is audited as
  `replay_progress_callback_revised` (`{ hasCallback,
  oldHasCallback }`). The interval is live-revisable with
  `setReplayProgressInterval(subId, progressInterval)` (EB-447): any
  subscription that opted into `onReplayProgress` can retune its
  observation granularity without re-subscribing — the new interval
  governs from the next pass, while a pass already in flight keeps the
  interval it started with; a revision identical to the live interval
  is a no-op. Fail-closed: an unknown subscriber, a subscription with
  no replay progress observer, or a non-positive-integer interval
  throws `RangeError` with the live interval untouched; every success
  is audited as `replay_progress_interval_revised`
  (`{ progressInterval, oldProgressInterval }`). The interval also has
  a bus-level default: `setDefaultReplayProgressInterval(progressInterval)`
  (EB-522) decides the interval for future replay-observed subscribers
  that omit their own `progressInterval` — `50` to observe every new
  omit-`progressInterval` replay at fifty-entry granularity fleet-wide
  with one call, `null` to clear back to 100. The priority chain is
  subscriber-explicit > bus default > 100; a revision only affects
  subscribers created after it, and `setReplayProgressInterval` still
  retunes one subscriber at a time without touching the bus default.
  The default never enables observation: a subscriber that does not
  pass `onReplayProgress` is untouched by it. Fail-closed: a
  non-positive-integer non-`null` value or an illegal actor throws
  `RangeError` with the live default untouched, and a revision
  identical to the current default is a no-op; every success is
  audited as `default_replay_progress_interval_revised`
  (`{ previous, progressInterval }`). Opt-in segment
  rotation (`durableLogSegmentRotation: { maxEntriesPerSegment?,
  maxSegmentAgeMs? }`, validated `RangeError`): the per-topic live file
  holds the current segment, and when an append reaches the entry budget
  or the segment's age (on the record timestamps, i.e. the bus clock)
  reaches the age budget, the live file is atomically renamed aside and a
  fresh live segment starts — the publish path only does the O(1) rename.
  An unref'd background pass then gzips the closed segment to
  `<topic>.seg-<seqStart>-<seqEnd>.jsonl.gz` and appends one line to the
  append-only archive index (`__archive_index.jsonl`):
  `{topic, segmentId, path, seqStart, seqEnd, atStart, atEnd, entries,
  messages}` plus the segment's per-key seq highs — so archiving never
  blocks publishing and never keeps the process alive. Replay
  (`resumeFromSeq` / `resumeFromTime`) reads the live segment by default;
  `DurableTopicLog.readSince` / `readSinceTime` take
  `{ includeArchived: true }` to decompress archived segments on demand
  and merge them in seq order ahead of the live records, under the same
  TTL and keyed-compaction rules (an archived value superseded by a live
  record is never resurrected). Archive files that fail to decompress are
  skipped and counted (`getStats().durableLog.corruptArchives`), never
  fatal; restart recovery rebuilds the archive view from the index, adopts
  orphan archives, and folds archived seq/keySeq bounds into the cursors —
  numbering never reuses an archived number. A bus constructed without
  rotation can enable it live with `setDurableLogSegmentRotation`
  (EB-566): the pre-existing live file becomes the new segment's first
  segment — its entry count and first record's seq / timestamp seed the
  segment identity, so the next append is judged against the real stored
  history. Read the live bus-global triggers back with
  `getDurableLogSegmentRotation()` (EB-663): `undefined` when rotation
  is not configured, otherwise a fresh copy of the triggers the
  per-topic and per-namespace overrides fall back to. Trigger a rotation on demand with
  `triggerDurableLogSegmentRotation(topic?, actor?)` (EB-572): it seals
  the live segment of one topic — or of every topic with live records
  when no topic is given — at once, so a maintenance window can close
  segments instead of waiting for the next append to cross a budget; the
  gzip + index still run on the background archive pass, or on demand
  with `triggerDurableLogArchive(topic?, actor?)` (EB-574), which archives
  every pending segment — or only one topic's — synchronously and returns
  their paths, so rotate → archive → offload runs as one manual chain
  with no timer wait (audited as `durable_log_archive_triggered`,
  `{ archived }` — only the count, never segment names or seqs); an empty or
  unknown topic is silently skipped, a bus without rotation refuses with
  `RangeError` (enable it live with `setDurableLogSegmentRotation`,
  EB-566), and namespace child logs are not rotated by this trigger —
  seal them with `triggerNamespaceDurableLogSegmentRotation(namespace,
  topic?, actor?)` (EB-575), audited as
  `durable_log_namespace_segment_rotation_triggered` (`{ namespace,
  topics }` — only the namespace and the rotated topics, never segment
  names or seqs); and namespace child logs are not archived by this
  trigger either — archive them with
  `triggerNamespaceDurableLogArchive(namespace, topic?, actor?)`
  (EB-576), audited as `durable_log_namespace_archive_triggered`
  (`{ namespace, archived }` — only the namespace and the count, never
  segment names or seqs); audited as
  `durable_log_segment_rotation_triggered` (`{ topics }` — only the
  rotated topics, never segment names or seqs). Segment checksums (EB-94):
  every archived segment gets a `<name>.sha256` sidecar (SHA-256 of the
  gzipped bytes, `node:crypto`, zero new dependencies) written after the
  `.gz` and before the index line; recovery verifies every indexed segment
  and every adopted orphan, and archived reads re-verify on demand. A
  mismatch isolates the segment — skipped, never fatal, counted in
  `getStats().durableLog.corruptSegments` — and fires one
  `segment_checksum_failed` subscription-audit event
  (`getSubscriptionAudit()`). Redirect the failure hook live with
  `setSegmentChecksumFailedCallback(cb, actor?)` (EB-436) —
  `EventBusOptions.onSegmentChecksumFailed` installs it at construction,
  `null` clears back to audit-only, re-installing the live callback is a
  no-op, and the swap is audited as
  `segment_checksum_failed_callback_revised`
  (`{ hasCallback, oldHasCallback }`); the root log and every namespace
  child log share the one live hook, a throwing hook is swallowed, and the
  checksum verification, the isolation, and the `corruptSegments` count
  are untouched. Segments archived before checksums (no
  sidecar) read exactly as before. Segment hash chaining (EB-118): every
  archived segment additionally appends one line to the versioned chain
  manifest (`__segment_chain.jsonl`, line format `v: 2`) —
  `{topic, segmentId, path, sha256, prevHash, entries, bytes}` — linking
  each topic's segments in landing order (`prevHash` is the previous
  segment's SHA-256; the first segment's is the deterministic genesis
  marker `'genesis'`, reproducible by construction). The digest covers
  the gzipped archive bytes — the same byte range the EB-94 sidecar
  covers; the sidecar file itself is metadata and is not hashed, so a
  crash between the `.gz` write and the sidecar write cannot break the
  chain. This is the inter-segment ordering integrity that per-segment
  checksums cannot see: EB-94 proves each segment's bytes are intact,
  the chain proves the sequence of segments is the one that landed.
  `DurableTopicLog.verifySegmentChain(dir)` replays the manifest offline
  and reports reordered lines, missing / replaced / unreadable segments,
  and rogue (unchained) segment files, each located by topic/segmentId/
  path — O(segments) plus one full byte read per segment, an operator
  tool, not a hot-path check. `EventBus.verifyDurableLogSegmentChain()`
  (EB-569) reports the same five issue kinds over the running bus, read
  from the log's own in-memory chain view instead of re-reading the
  manifest — no stop, no race with the archive pass (and S3-backed logs
  verify through their own backend, where append is read-modify-write);
  the live unsealed segment is never counted, namespace child logs keep
  their own chains and are not in the root report — verify one
  namespace's chain with
  `EventBus.verifyNamespaceDurableLogSegmentChain(namespace)` (EB-578) —
  or verify the whole log at once with
  `EventBus.verifyAllDurableLogSegmentChain()` (EB-628), which returns
  `{ok, segments, root, namespaces}`: the root report plus one
  `{namespace, ok, segments, issues}` row per namespace child log in
  registration order, `ok` the AND over every row and `segments` their
  sum, issues kept on the row of the log that produced them; a namespace
  registered before the durable log was enabled has no child log and is
  skipped (its topics fell back to the root log, which the root row
  covers) rather than refused as in the single-namespace verify — and a
  bus without a durable log reports an empty chain. For a tenant-only
  sweep that leaves the root log out of the report entirely,
  `EventBus.verifyAllNamespacesDurableLogSegmentChain()` (EB-634)
  returns `{ok, segments, namespaces}` over the namespace child logs
  alone, with the same row shape, AND/sum aggregation, and
  skip-not-refuse rule for namespaces without a child log. A damaged segment is still isolated
  in-process per the EB-94 convention (skipped, counted, audited);
  offline, the chain keeps naming its original digest, so verify reports
  the tamper instead of silently dropping the link. Rotation and
  compaction never break the chain: rotation appends new links, and
  compaction only rewrites the live file. Byte-based retention (EB-119):
  opt-in per-topic live-byte budget (`durableLogMaxBytesPerTopic`, a
  positive finite number of bytes; `RangeError` otherwise, and it
  requires `durableLogDir` like `durableLogMaxAgeMs`) — the count bound
  counts records, this one counts bytes. When a topic's live bytes grow
  past twice the budget the topic compacts, keeping the newest records
  whose sealed on-disk bytes fit the budget: the count, age, and byte
  bounds are dual constraints, enforced at compact time with the same
  amortized semantics (live bytes never exceed twice the budget between
  compacts). With segment rotation on, crossing the budget archives the
  live segment instead of evicting it — the oldest data lands in a
  `.jsonl.gz` segment, still replayable via `readSince`/`readSinceTime`
  with `{ includeArchived: true }` (time-based resume keeps working from
  the archive index). Byte cost is the actual on-disk line bytes, so
  compressed records count their compressed wire bytes and binary
  records their base64 line bytes. Two deliberate exemptions: seq-0
  records (delayed-delivery schedules, retained snapshots, pause
  buffers) are never evicted by the byte bound — the same rationale as
  `maxAgeMs` — and under keyed compaction the latest record per key is
  exempt too (the key space itself bounds retention, Kafka-style);
  exempt state can push live bytes over the budget. `getStats().
  durableLog` reports `bytes` (live-segment bytes across topics, the
  budget's scope — archived segments are history and are not counted)
  and `bytesLimit` (absent when no byte bound is configured). Pluggable
  storage backends (EB-96):
  every object the log keeps — the per-topic live log, archived segments
  and their sidecars, the group-offset journal (`__group_offsets.jsonl`),
  the subscriber-dedup journal (`__dedup.jsonl`), and the publish-dedup
  journal (`__publish_dedup.jsonl`) — is read and written through the
  `DurableStorageBackend` interface (`src/storage.ts`: atomic
  write/replace with optional exclusivity, append, read, prefix list,
  delete, rename, and `scoped()` views; all synchronous, because the
  log's durability contract is that an append is on stable storage before
  it returns). The default is the local filesystem rooted at
  `durableLogDir` — the historical on-disk layout, byte for byte — and
  recovery enumerates the backend (`list()`) instead of reading a
  directory. Pass `new EventBus({ durableLogDir, durableLogStorageBackend })`
  for anything else; namespace child logs share the root backend through
  `scoped('namespaces/<prefix>')` (the `namespaces/` key prefix is
  reserved — the root log's enumeration skips it). At-rest encryption
  (EB-80) and segment checksums (EB-94) are computed above the backend
  layer, so they hold identically on every backend. `src/storage-s3.ts`
  is a worked S3-compatible example: the caller injects SigV4 signing
  and the (synchronous) HTTP transport — the bundled default shells out
  to `curl` — with zero new dependencies; note its documented limits
  (read-modify-write append, best-effort exclusive write) before using it
  for real. Remote segment offload (EB-163): opt-in S3 upload of sealed
  (archived) segments via `segmentOffload: { s3, keyPrefix?,
  namespace?, retainLocalSegments? }` on `DurableTopicLog.open` (the log
  layer) or `durableLogSegmentOffload` on `new EventBus({ durableLogDir,
  durableLogSegmentRotation, durableLogSegmentOffload })` (EB-361, the
  bus level — the root log offloads, and the install fans out to
  namespace child logs (EB-579), each under its own `namespace`
  prefix; a child log opened directly passes its prefix as
  `namespace` explicitly).
  Every archived segment is uploaded
  under a deterministic key
  `<keyPrefix>/[<namespace>/]<urlencoded-topic>.seg-<seqStart>-<seqEnd>.jsonl.gz`
  (default prefix `durable-log-offload`), and a remote manifest
  (`<keyPrefix>/[<namespace>/]manifest.json`) records each segment's
  SHA-256. The S3 client is an injectable minimal synchronous interface
  (`RemoteSegmentS3Client`: put/get/head/list/delete) — synchronous
  because the log is synchronous by contract and pulls happen inside
  the read path, so `node:https`/`fetch` cannot serve; the default
  `SigV4S3Client` signs with a minimal from-spec SigV4 implementation
  (pure `node:crypto`, cross-checked against an independent
  implementation) over the same synchronous `curl` transport, and
  `DryRunS3Client` rehearses an offload recording intended keys with
  zero side effects. `retainLocalSegments` (default `Infinity` —
  current semantics, the remote is a pure replica) keeps only the
  newest N local copies per topic: older `.jsonl.gz` files and their
  checksum sidecars are deleted only after the manifest confirms the
  bytes are remote. A replay that needs a trimmed segment
  (`resumeFromSeq` / `resumeFromTime`, i.e. `readSince`/`readSinceTime`
  with `{ includeArchived: true }`) pulls the bytes back down and
  verifies them against the manifest hash; a segment missing locally
  and remotely — or failing the hash check — throws explicitly instead
  of silently truncating the replay. Readback cache (EB-218): a pulled segment is cached
  in memory (LRU, keyed by topic + segment id), so repeated replays over the same range
  — e.g. several subscribers resuming from old offsets — do not re-download; bounds via
  `readbackCacheMaxSegments` (default 16) and `readbackCacheMaxBytes` (default 64 MiB,
  accounted against downloaded bytes), either 0 to disable. A failed pull is never
  cached, and `purgeTopic` evicts the topic from the cache. Retune the cache bounds live
  with `setDurableLogReadbackCache(patch, actor?)` (EB-361): a partial revision — only the
  fields provided move; tightening prunes the cache to the new bounds at once
  (least-recently-used first), loosening governs from the next insert; it requires a durable log (constructed with `durableLogDir` or enabled live via `setDurableLog`, EB-567) and a bus with `durableLogSegmentOffload` (constructed with it or enabled live via `setDurableLogSegmentOffload`, EB-571), follows to every namespace child log with offload installed (EB-579), and is audited
  as `durable_log_readback_cache_revised` (old and new bounds); an identical revision is a
  no-op with no audit, and the live bounds are visible in
  `getStats().durableLog.readbackCacheMaxSegments` / `readbackCacheMaxBytes` and read back
  directly with `getDurableLogReadbackCache()` (EB-664; `undefined` with no durable log or no
  offload — the value per-topic overrides fall back to). Retune one topic's
  cache bounds live with `setTopicDurableLogReadbackCache(topic, patch, actor?)` (EB-617): only
  that topic's remotely-pulled segments cache under its own bounds — sibling topics keep following
  the live global bounds, and an overridden topic no longer follows later global moves (the
  override pins it) until cleared with `undefined`, which falls back to the live global value;
  tightening prunes the topic's cached segments to the new bounds at once (least-recently-used
  first), loosening governs from the next insert, and either bound 0 disables that topic's cache.
  It fans out to the root log and every namespace child log with offload installed (a namespace
  registered later opens with the live mapping), requires the same gates, and is audited as
  `topic_durable_log_readback_cache_revised` (`{ topic, readbackCacheMaxSegments,
  oldReadbackCacheMaxSegments, readbackCacheMaxBytes, oldReadbackCacheMaxBytes }`, `null` when
  cleared — the first revision of a topic reports the live global bounds as its previous bounds);
  an identical revision is a no-op with no audit.
  `getTopicDurableLogReadbackCache(topic)` / `listTopicDurableLogReadbackCaches()` observe the
  live overrides; revisions are live-only — a restart clears every per-topic override. Give one topic
  its own offload channel live with `setTopicDurableLogSegmentOffload(topic, opts | null | undefined, actor?)`
  (EB-618): only that topic's sealed segments upload under its own S3 client, key prefix, local-retain
  count, and readback-cache bounds — sibling topics keep following the live global offload, and an
  overridden topic no longer follows later global moves (the override pins it) until cleared with
  `undefined`, which falls back to the live global value; `null` disables offload for the topic
  (already-uploaded segments stay remote and readable, locally-trimmed segments are NOT restored, and
  later sealed segments stay local). It needs segment rotation in force for the topic and reuses the
  construction-time option gate, but — unlike the other per-topic revisions — it does NOT require the
  bus-global offload to be installed first, so one hot topic can upload while the bus has no global
  offload at all. It fans out to the root log and every namespace child log (each under its own
  namespace prefix; a namespace registered later opens with the live mapping), and is audited as
  `topic_durable_log_segment_offload_revised` (`{ topic, keyPrefix, oldKeyPrefix, namespace,
  oldNamespace, retainLocalSegments, oldRetainLocalSegments, readbackCacheMaxSegments,
  oldReadbackCacheMaxSegments, readbackCacheMaxBytes, oldReadbackCacheMaxBytes, isDryRun, oldIsDryRun }`,
  `null` when cleared or disabled, `Infinity` recorded as `null` — the first revision of a topic reports
  the live global values as its previous values); an identical revision is a no-op with no audit.
  `getTopicDurableLogSegmentOffload(topic)` / `listTopicDurableLogSegmentOffloads()` observe the live
  overrides (a disabled topic reads back as `null`); revisions are live-only — a restart clears every
  per-topic override. Retune the local
  retain count live with `setDurableLogRetainLocalSegments(n, actor?)` (EB-362): tightening
  deletes local copies beyond the new bound at once (least-recently-used first, only segments
  the manifest confirms as remote), loosening governs from the next offload pass; `0` keeps
  nothing local and `Infinity` restores full retention; same gates (requires a durable log — constructed with `durableLogDir` or enabled live via `setDurableLog`, EB-567 —
  and a bus with `durableLogSegmentOffload`, constructed with it or enabled live via `setDurableLogSegmentOffload`, EB-571, follows to every namespace child log with offload installed, EB-579) and the
  same no-op rule, audited as `durable_log_retain_local_segments_revised` (`Infinity` recorded
  as `null`), live value in `getStats().durableLog.retainLocalSegments` and read back
  directly with `getDurableLogRetainLocalSegments()` (EB-669; `undefined` with no durable log or no
  offload, `Infinity` for full retention — the value per-topic overrides fall back to). Retune one namespace's
  child log alone with `reviseNamespaceDurableLogRetainLocalSegments(namespace, n, actor?)` (EB-590):
  only that tenant's retain count moves — the root log and every sibling namespace keep theirs — with
  the same tightening/loosening, no-op, and audit rules, audited as
  `durable_log_namespace_retain_local_segments_revised`. Retune one topic's local-retain count live
  with `setTopicDurableLogRetainLocalSegments(topic, n, actor?)` (EB-613): only that topic's
  archived segments trim under its own count — sibling topics keep following the live global count,
  and an overridden topic no longer follows later global moves (the override pins it) until cleared
  with `undefined`, which falls back to the live global value; tightening trims the topic's local
  segments to the new bound at once (only segments the manifest confirms as remote), loosening
  governs from the next offload pass. It fans out to the root log and every namespace child log
  with offload installed (a namespace registered later opens with the live mapping), requires the
  same gates, and is audited as `topic_durable_log_retain_local_segments_revised` (`{ topic,
  retainLocalSegments, oldRetainLocalSegments }`, `Infinity` recorded as `null` — the first
  revision of a topic reports the live global count as its previous count); an identical revision
  is a no-op with no audit. `getTopicDurableLogRetainLocalSegments(topic)` /
  `listTopicDurableLogRetainLocalSegments()` observe the live overrides; revisions are live-only —
  a restart clears every per-topic override. Replace the offload client
  live with `setDurableLogSegmentOffloadClient(s3, actor?)` (EB-399):
  only the transport moves — the key prefix, namespace,
  `retainLocalSegments`, readback-cache bounds, and segment rotation are
  untouched, and segments already uploaded are not re-pushed (the manifest
  entries stand; only later uploads and readbacks walk the new client).
  The new client governs from the next offload call, so expiring STS
  credentials can be rotated, an endpoint migrated, or a dry-run
  rehearsal switched on without restarting the bus; both clients must
  serve the same bucket and key space (the operator's precondition). A
  dry-run client (`DryRunS3Client`) records intended keys and never
  uploads, writes a manifest, or trims local segments — swapping back to
  a real client resumes real uploads. Same gates (requires a durable log — constructed with `durableLogDir` or enabled live via `setDurableLog`, EB-567 — and a bus with `durableLogSegmentOffload`, constructed with it or enabled live via `setDurableLogSegmentOffload`, EB-571, follows to every namespace child log with offload installed, EB-580) and the same
  no-op rule for re-installing the live client, audited as
  `durable_log_segment_offload_client_revised` (`{ isDryRun, oldIsDryRun, namespaces }`,
  `null` when a client carries no brand — never an endpoint or a
  credential), live brand in
  `getDurableLogSegmentOffloadClientIsDryRun()` (the client itself is
  never returned: it may hold credentials). Revise the offload key
  prefix live with `reviseDurableLogSegmentOffloadKeyPrefix(keyPrefix, actor?)` (EB-582):
  only the prefix moves — the S3 client, namespace, `retainLocalSegments`,
  readback-cache bounds, and segment rotation are untouched, and segments
  already uploaded are not re-pushed: the manifest moves with the revision
  (read from the old key, written to the new key before the live prefix
  switches), so the next pass finds the old segments already listed. The
  uploaded segment objects stay at their old keys — not re-uploaded, not
  deleted — and their manifest entries keep the old full keys, so a
  locally-trimmed segment uploaded before the revision still replays from
  its old key, while segments sealed after the revision upload under the
  new prefix; the old manifest key is left as a stale snapshot, never
  updated again. The new prefix governs from the next offload call, and a
  pass already in flight keeps the prefix it started with. Same gates
  (requires a durable log — constructed with `durableLogDir` or enabled live via `setDurableLog`, EB-567 — and a bus with `durableLogSegmentOffload`, constructed with it or enabled live via `setDurableLogSegmentOffload`, EB-571, follows to every namespace child log with offload installed, each keeping its own namespace suffix under the new prefix, EB-579) and the same
  no-op rule for re-affirming the live prefix, audited as
  `durable_log_segment_offload_key_prefix_revised` (`{ previous, current, namespaces }` —
  only the two prefixes, never a key, an endpoint, or a credential); a remote
  manifest that cannot be read, or is corrupt, refuses the revision, and the
  revision is live-only (a restart restores the install-time prefix). Revise
  one namespace's child log alone with
  `reviseNamespaceDurableLogSegmentOffloadKeyPrefix(namespace, keyPrefix, actor?)` (EB-586):
  the same move and the same gates, scoped to that namespace — the root log
  and sibling namespaces keep their prefixes — audited as
  `durable_log_namespace_segment_offload_key_prefix_revised`
  (`{ namespace, previous, current }`). Revise one namespace's offload
  client alone with
  `reviseNamespaceDurableLogSegmentOffloadClient(namespace, s3 | undefined, actor?)` (EB-619):
  the same swap and the same gates, scoped to that namespace — one
  tenant's credentials can be rotated, its endpoint fault isolated, or
  a dry-run rehearsal run for it alone while the root log and sibling
  namespaces keep the bus-global client; pass `undefined` to clear the
  override and fall back to the live global client (clearing a
  namespace with no override, and re-installing the stored override
  client object, are no-ops with no audit). Both clients must serve
  the same bucket and key space — only the credentials, the endpoint,
  or the dry-run brand may change. A stored override pins the
  namespace against later global client swaps (the global audit's
  `namespaces` then lists only the child logs actually fanned out
  to), a namespace deleted and re-registered re-opens with the stored
  client (though an override alone never enables offload), and a
  global disable or a fresh install clears every override; audited as
  `durable_log_namespace_segment_offload_client_revised`
  (`{ namespace, isDryRun, oldIsDryRun }`, `null` when a client carries
  no brand — never an endpoint or a credential), with the live brand
  in `getNamespaceDurableLogSegmentOffloadClientIsDryRun(namespace)`
  and the stored overrides in
  `listNamespaceDurableLogSegmentOffloadClients()` (dry-run brands
  only — the client itself is never returned). Read one namespace's live offload state back with `getNamespaceDurableLogRetainLocalSegments(namespace)`, `getNamespaceDurableLogSegmentOffloadKeyPrefix(namespace)`, and `getNamespaceDurableLogSegmentOffloadEnabled(namespace)` (EB-621), with the `listNamespaceDurableLogRetainLocalSegments()`, `listNamespaceDurableLogSegmentOffloadKeyPrefixes()`, and `listNamespaceDurableLogSegmentOffloadEnabled()` counterparts: live readbacks, not pinned overrides — a global revision fans out to every child log and the readback follows; an unknown namespace or one with no child log reads `undefined` instead of throwing, a child log with offload stopped reads `enabled: false` with retain/key-prefix back to `undefined`, and the retain/key-prefix lists only carry namespaces with offload installed while the enabled list carries every child log. Enable offload live with
  `setDurableLogSegmentOffload(opts, actor?)` (EB-571): it installs the
  S3 upload channel on a bus with a durable log but no offload, so a
  running bus gains the cold-storage export without restarting; segment
  rotation must already be configured (at construction or live via
  `setDurableLogSegmentRotation`, EB-566), since only sealed segments
  are offloaded. The install validates the options first (a usable S3
  client, a non-empty key prefix, a valid retain count, valid
  readback-cache bounds), so an illegal option refuses with the bus
  still unconfigured and a later valid call still enables it; installing
  arms the background pass at once, so segments sealed before the
  install upload on the next pass, and it opens the four offload gates
  at once (`setDurableLogReadbackCache`, `setDurableLogRetainLocalSegments`,
  `setDurableLogSegmentOffloadClient`, `reviseDurableLogSegmentOffloadKeyPrefix`). A bus with no durable log, a bus
  that already has offload (install-only, never replaced), and a closed
  bus all refuse with `RangeError`; `null` is a silent no-op with no
  audit; audited as `durable_log_segment_offload_enabled` (the resolved
  key prefix, namespace, retain count, readback-cache bounds, and
  dry-run brand, plus `namespaces` — the child-log prefixes the
  install fanned out to, `[]` when the bus has none — `Infinity`
  recorded as `null`, the S3 client itself
  never recorded), live-only (a restart restores the unconfigured
  state). Disable offload live with
  `disableDurableLogSegmentOffload(actor?)` (EB-585): it stops the
  upload channel on the root log and every namespace child log with
  offload installed, so a compromised bucket, runaway storage cost,
  or expired credential can be contained without restarting the bus;
  already-uploaded segments stay remote and still read back, local
  segments and the remote manifest are left untouched, the
  install-once gate clears so `setDurableLogSegmentOffload` can
  re-enable it, and a repeat disable is a silent no-op; audited as
  `durable_log_segment_offload_disabled` (`{ namespaces }` — only the
  child-log prefixes, never a key, an endpoint, or a credential), a
  bus whose offload was never enabled refuses with `RangeError`, and
  the disable is live-only (a restart restores the install-time
  state). Disable one namespace's child log alone with
  `disableNamespaceDurableLogSegmentOffload(namespace, actor?)` (EB-589):
  the same stop, scoped to that namespace — the root log and sibling
  namespaces keep uploading — audited as
  `durable_log_namespace_segment_offload_disabled` (`{ namespace }` —
  only the prefix, never a key, an endpoint, or a credential). Trigger
  an offload pass on
  demand with `triggerDurableLogOffload(actor?)` (EB-570): it runs the
  root log's offload pass synchronously and returns `{ uploaded, failed,
  keys }`, so sealed segments can be pushed inside a maintenance window
  instead of waiting for the next rotation or archive sweep, and a client
  swapped in live is walked at once; audited as
  `durable_log_offload_triggered` (`{ uploaded, failed }` — the keys are
  never recorded), a bus with no durable log refuses with `RangeError`,
  and a bus constructed without offload returns the zero result.
  Namespace child logs are not pushed by this trigger — push one
  namespace's sealed segments with
  `triggerNamespaceDurableLogOffload(namespace, actor?)` (EB-581),
  audited as `durable_log_namespace_offload_triggered`
  (`{ namespace, uploaded, failed }` — the keys are never recorded).
  Push every namespace's sealed segments at once with
  `triggerAllNamespacesDurableLogOffload(actor?)` (EB-583), audited as
  `durable_log_all_namespaces_offload_triggered`
  (`{ uploaded, failed, namespaces }` — the namespaces carry only
  prefixes and counts, the keys are never recorded); a namespace
  registered before the durable log was enabled has no child log and
  is skipped, its topics falling back to the root log. Push one
  topic's sealed segments alone with
  `triggerTopicDurableLogOffload(topic, actor?)` (EB-623): only that
  topic's archived segments move — sibling topics keep their pending
  segments and local copies — under the topic's own EB-618 channel
  when one is installed, else the log-global channel, so a repaired
  per-topic channel can be retried without re-walking the whole log;
  audited as `durable_log_topic_offload_triggered`
  (`{ topic, uploaded, failed }` — the keys are never recorded), an
  empty topic or a bus with no durable log refuses with `RangeError`,
  and a topic with nothing archived (or offload disabled for it)
  returns the zero result and still audits.
  Flip keyed compaction live
  with `setDurableLogKeyCompaction(enabled, actor?)` (EB-364): enabling switches the read view to
  latest-per-key at once (superseded records stop replaying even before the file is rewritten) and
  rebuilds each log's key index and superseded counts from disk, so the next append counts the dead
  weight that predates the flip; disabling is a view switch, not an un-delete — the read view returns
  to full history at once, appends stop maintaining the key index, and the superseded counts freeze.
  The per-key TTL gate (`setTopicKeyTtl`) follows the live flag, stored TTL rules only sleep while
  disabled. A bus constructed without keyed compaction can still enable it; it fans out to the root
  log and every namespace child log (a namespace registered later opens with the live flag), requires a durable log (constructed with `durableLogDir` or enabled live via `setDurableLog`, EB-567), and is audited as `durable_log_key_compaction_revised` (`{ enabled, oldEnabled }`);
  an identical revision is a no-op with no audit, and the live flag is visible in
  `getStats().durableLog.keyCompaction`. Retune one topic's switch alone
  with `setTopicDurableLogKeyCompaction(topic, enabled, actor?)` (EB-616): a snapshot topic can
  compact to latest-per-key while an event-stream topic keeps its full history on the same bus;
  pass `undefined` as `enabled` to clear the override and fall back to the live global flag.
  Unlike the EB-615 rotation overrides, a key-compaction override pins the topic against later
  global moves. The revision fans out to the root log and every namespace child log (a namespace
  registered later opens with the live mapping), is audited as
  `topic_durable_log_key_compaction_revised` (`{ topic, enabled, oldEnabled }`, `null` when
  cleared), and is live-only — a restart clears every per-topic override. Observe the live
  overrides with `getTopicDurableLogKeyCompaction(topic)` /
  `listTopicDurableLogKeyCompactions()`. Readback volume is observable
  in `getStats().durableLog` (`s3Readbacks` pulls, `s3ReadbackBytes` downloaded bytes,
  `s3ReadbackCacheHits` cache hits) and renders as the `durablelog_s3_readbacks_total`,
  `durablelog_s3_readback_bytes_total`, and `durablelog_s3_readback_cache_hits_total`
  Prometheus counters. Offload runs on the same
  background pass as archiving (and via `DurableTopicLog.offloadNow()`
  for manual/dry-run triggers); failures are counted in
  `getStats().durableLog.offloadFailed` and retried on the next pass.
  Requires `durableLogSegmentRotation` (`RangeError` otherwise — only
  sealed segments are offloaded). `purgeTopic` does not delete remote
  objects; destroying a topic's remote history is deleting its remote
  key prefix.
  `getStats().durableLog` additionally reports `archived` (total archived
  entries), `corruptArchives`, and per-topic `segments`
  (`{ live, segments, archived }`). Opt-in at-rest encryption
  (`new EventBus({ durableLogDir, durableLogEncryptor })` or
  `setDurableLogEncryptor(ring)` live (EB-568), `src/encrypt.ts`):
  every per-topic JSONL data line, every archived segment's record payload,
  and the publish-dedup journal (`__publish_dedup.jsonl`) are sealed with a
  `PayloadEncryptor` before they touch disk — AES-256-GCM via `node:crypto`
  (`AesGcmEncryptor`, the WR-11 convention: fresh random 12-byte IV per
  line, 16-byte auth tag, tampering fails decryption loudly), zero new
  dependencies. Each line is its own sealed envelope (`{v: 2, enc}`), so
  replay and recovery decrypt transparently; a sealed line that cannot be
  decrypted (wrong key, tampered bytes) is skipped and counted in
  `corruptLines`, never returned as garbage. Plaintext lines written before
  the encryptor was configured still read — mixed old/new files recover
  fine — but opening a sealed directory WITHOUT an encryptor throws loudly
  at recovery (fail-closed: a sealed journal is never silently treated as
  empty or corrupt). `durableLogEncryptor` without `durableLogDir` is a
  `RangeError`; namespace child logs seal with the same encryptor as the
  root log. `getStats().durableLog.encrypted` reports whether the log seals
  at rest. Rotate the durable-log DEK live with
  `rotateDurableLogEncryptionKey(newKeyId?, actor?)` (EB-398): it mints a
  fresh random 32-byte DEK in the `RotatingDekEncryptor` ring and makes it
  live, without restarting the bus — the new key seals from the next append
  onward, old sealed lines keep their envelope key id and are never
  re-sealed, and namespace child logs share the same ring reference so they
  follow automatically. Install the encryptor live on a bus that has a
  log but no encryptor with `setDurableLogEncryptor(ring, actor?)`
  (EB-568): only a `RotatingDekEncryptor` ring can be installed — new
  appends seal from the next append onward, lines written before the
  install in plaintext stay plaintext and still read, and the install
  fans out to namespace child logs. Only a bus with a rotating ring can
  rotate: a plain `AesGcmEncryptor`, `NoopEncryptor`, or any other
  ringless `PayloadEncryptor` refuses, as does a bus with no encryptor
  (install one live first with `setDurableLogEncryptor`). Omitting `newKeyId` takes the ring's smallest free `k<N>`; an
  illegal or already-held id refuses with the live key untouched. The
  retired key keeps decrypting inside the ring's live grace window — with
  the default grace of 0 an old line fails loudly at recovery once the
  wall clock has moved past the rotation, is counted in `corruptLines`,
  and is never returned as garbage — so set a grace window on the ring via
  `setGraceMs` (EB-354) before rotating if the old key must keep opening
  history. Every rotation mints a fresh DEK, so there is no same-value
  no-op; each is audited as `durable_log_encryption_key_rotated`
  (`{ keyId, oldKeyId }`, labels only — the key itself is never recorded),
  and the live id is visible via `getDurableLogEncryptionKeyId()`.
- **`src/backpressure.ts` — `BoundedQueue<T>`**: fixed-capacity FIFO queue
  with `drop-oldest` / `drop-newest` policies, a drop counter, and a
  high-water-mark callback that fires once at 80% capacity and re-arms after
  the queue recedes. `push(item, priority = 0)` is priority-aware: under
  `drop-oldest` the oldest lowest-priority entry is shed first, so
  high-priority messages are dropped last; an incoming item that is strictly
  lower priority than the whole backlog is discarded instead of evicting it.
  `droppedByPriority` exposes per-priority drop counts. The high-water mark is
  a runtime-tunable ratio of capacity (`setHighWaterMarkRatio`, in (0, 1],
  also settable per subscriber via `EventBus.setHighWaterMarkRatio`); an
  `onDrained` callback fires once when the queue recedes below the mark after
  an excursion — or immediately if the mark is lowered below the current size
  mid-excursion.
- **Bus-level default high-water-mark ratio**
  (`setDefaultHighWaterMarkRatio(ratio | null, actor?)`, EB-476): future
  subscribers that omit `highWaterMarkRatio` fall back to the live bus
  default — `0.5` to make a fleet's backpressure line twice as sensitive
  with one call, `null` to clear back to the documented 0.8. The priority
  chain is subscriber-explicit > bus default > 0.8; the merged ratio feeds
  both the throttle threshold and the queue mark at subscribe time, so the
  two never fork. A subscriber keeps the ratio it was baked with, and
  `setHighWaterMarkRatio(subId, ratio)` still revises one subscriber at a
  time without touching the bus default. There is no construction-time
  option and the revision is live-only (a restart restores the unset
  default); a revision identical to the current default is a no-op with
  no audit. Audited as `default_high_water_mark_ratio_revised`
  (`{ previous, highWaterMarkRatio }`). (Real-time systems: backpressure
  governance.)
  **Slow-consumer backpressure tiers** (`SubscribeOptions.backpressure`,
  default `'block'`): what the bus does when a subscriber's queue is full at
  enqueue time. `'drop-oldest'` sheds the oldest entry to admit the newcomer;
  `'drop-newest'` refuses the newcomer; `'block'` admits-with-shed on first
  saturation (exactly the historical default) then refuses further arrivals
  while the subscriber stays saturated — the already-queued backlog is
  preserved instead of churned, like a closed TCP receive window — until the
  queue recedes below the high-water mark. The tier composes orthogonally
  with `maxInflight` (delivery-side cap, still enforced on the preserved
  backlog) and publish-side admission sheds (which never reach the queue).
  Every queue-level drop is recorded as a `backpressure_dropped` audit event
  (queryable via `getSubscriptionAudit({ action: 'backpressure_dropped' })`);
  `getStats()` exposes `blockedMessages` (refusals under the `'block'` tier,
  included in `droppedMessages`) and `blockedSubscribers`, plus
  `blockedCount(subId)` per subscriber. Anything else throws `RangeError` at
  subscribe time; an explicit `dropPolicy` contradicting an explicit drop tier
  also throws.
  Revisable after subscribe (EB-285, via
  `setBackpressureTier(subId, tier)`): a subscription's backpressure
  tier can be retuned without re-subscribing — and there is no
  opt-in gate, because every subscription always carries an
  already-resolved tier (default `'block'`). Only the tier moves:
  `queueSize`, `queueMaxBytes`, `dropPolicy`, and
  `highWaterMarkRatio` are untouched, already-queued messages are
  untouched, and the new tier governs from the next enqueue
  admission decision — the tier decides block-vs-drop when full,
  the standing `dropPolicy` decides which message is dropped, so a
  revised drop tier still sheds per the standing policy. The
  revision itself neither arms nor clears the `'block'` latch: a
  subscriber already saturated when revised to `'block'` does not
  block until the next admission saturates, and a blocked
  subscriber revised away from `'block'` still refuses arrivals
  (and keeps its `blockedCount`) until the queue recedes below the
  high-water mark, when the usual drain path clears the latch. A
  revision identical to the current tier is a no-op with no audit.
  It is fail-closed (an unknown subscriber or a tier outside
  `'drop-oldest' | 'drop-newest' | 'block'` throws `RangeError`
  with the live tier and the audit log untouched — the
  subscribe-time dropPolicy-conflict check is not re-applied, since
  the revision must not move `dropPolicy`), and every success is
  audited as `backpressure_tier_revised`
  (`{ backpressure: <tier>, oldBackpressure: <tier> }`).
  The observation callbacks themselves are revisable without
  re-subscribing (EB-455, via
  `setBackpressureCallbacks(subId, { onBackpressure?, onDrained? })`):
  tier revision and callback revision are orthogonal — one moves the
  full-queue behavior, the other moves who hears about the queue
  filling up and draining again. Either callback can be replaced or
  cleared with an explicit `null` (cleared means silent observation:
  the excursion latch still arms, the `'block'` tier still refuses
  arrivals, the throttle still engages and disengages, and the drain
  still clears the latch — just with nobody receiving); a replacement
  governs from the next excursion or drain, which reads the live
  callback. The two halves have different gates: `onDrained` is
  always revisable, while `onBackpressure` is revisable only when the
  queue's high-water-mark hook already exists (a subscribe-time
  `onBackpressure` or a `throttle` was present) — otherwise the
  revision is refused and the subscriber must re-subscribe to opt in.
  A patch that provides neither field is refused, and a revision
  identical to the live callbacks is a no-op with no audit. Every
  success is audited as `backpressure_callbacks_revised`
  (`{ onBackpressure: 'set' | 'cleared' | 'unchanged',
  oldOnBackpressure: 'set' | 'absent', onDrained: 'set' | 'cleared' |
  'unchanged', oldOnDrained: 'set' | 'absent' }` — the callbacks
  themselves are never serialized, only their set/cleared state).
  Orthogonal to the capacity (EB-281, that revises `queueSize`,
  this revises the full-queue behavior). (Real-time systems:
  delivery governance.)
  The per-message drop observer itself is revisable without
  re-subscribing (EB-456, via
  `setDroppedCallback(subId, cb)`): `SubscribeOptions.onDropped`
  fires at drop time — a shed eviction, a refused newcomer, or a
  drain-time TTL / hard-deadline expiry — with the drop journal
  row's identity fields (topic, subscriber id, sequence number,
  reason, timestamp) plus the subscription's live pattern, never
  the payload. The callback can be replaced or cleared with an
  explicit `null` (cleared means silent observation: the drop
  still counts in `droppedCount` and still journals in
  `getDropJournal` — just with nobody receiving); a replacement
  governs from the next drop, which reads the live callback. Only
  a subscription that installed `onDropped` at subscribe time may
  be revised — otherwise the revision is refused and the subscriber
  must re-subscribe to opt in — and a revision identical to the
  live callback is a no-op with no audit. A throwing callback is
  swallowed: observation never breaks the drop path. Reliable
  subscriptions and shadow mirrors never fire it, the same scope
  as the drop journal. Every success is audited as
  `dropped_callback_revised`
  (`{ hasCallback: <boolean>, oldHasCallback: <boolean> }` — the
  callback itself is never serialized, only its set/cleared
  state). (Real-time systems: delivery governance.)
  Revisable after subscribe (EB-375, via
  `setDropPolicy(subId, policy)`): a subscription's queue shed
  policy can be retuned without re-subscribing — and there is no
  opt-in gate, because every subscription always carries an
  already-resolved policy (default `'drop-oldest'`). Only the
  policy moves: `queueSize`, `queueMaxBytes`,
  `highWaterMarkRatio`, the backpressure tier, the `'block'`
  latch, already-queued messages, and the drop accounting are
  untouched, and the new policy governs from the next push — the
  count-saturation shed, the byte-budget shed, and the `'block'`
  tier's first-saturation admit-with-shed all pick their victim
  by the new policy. The revision itself neither arms nor clears
  the `'block'` latch, and a shadow subscription's queue is
  revised through its own subscription id, the mirror shedding
  per the new policy with no separate entry point. A revision
  identical to the current policy is a no-op with no audit. It
  is fail-closed (an unknown subscriber or a policy outside
  `'drop-oldest' | 'drop-newest'` throws `RangeError` with the
  live policy and the audit log untouched — `'block'` is a tier,
  not a policy — and a closed bus refuses with
  `BusClosedError`), and every success is audited as
  `drop_policy_revised` (`{ dropPolicy: <policy>,
  oldDropPolicy: <policy> }`); no `getStats` field is added, the
  audit detail plus the live policy already carried by every
  `backpressure_dropped` detail are the observability channel.
  Orthogonal to the tier (EB-285, that revises block-vs-drop
  when full, this revises which message is dropped). (Real-time
  systems: backpressure governance.)
- **Bus-level default drop policy**
  (`setDefaultDropPolicy(policy | null, actor?)`, EB-475): future
  subscribers that omit `dropPolicy` under the `'block'` backpressure
  tier fall back to the live bus default — `'drop-newest'` to shed
  fresh arrivals fleet-wide with one call, `null` to clear back to
  the historical `'drop-oldest'`. The priority chain is
  subscriber-explicit > bus default > `'drop-oldest'` for the
  `'block'` branch; an explicit drop tier is the policy itself and
  always beats the bus default. A subscriber keeps the policy it was
  baked with, and `setDropPolicy(subId, policy)` still revises one
  subscriber at a time without touching the bus default. A shadow
  queue that omits `dropPolicy` takes the same derived policy. There
  is no construction-time option and the revision is live-only (a
  restart restores the unset default); a revision identical to the
  current default is a no-op with no audit. Audited as
  `default_drop_policy_revised` (`{ previous, dropPolicy }`).
  (Real-time systems: delivery governance.)
- **Bus-level default backpressure tier**
  (`setDefaultBackpressure(tier | null, actor?)`, EB-511): future
  subscribers that omit `backpressure` fall back to the live bus
  default — `'drop-oldest'` / `'drop-newest'` / `'block'` to set the
  fleet-wide full-queue behavior with one call, `null` to clear back
  to the historical `'block'`. The priority chain is
  subscriber-explicit > bus default > `'block'`; an explicit tier
  always wins, and the merged tier still goes through the
  subscribe-time `dropPolicy`-conflict check, so an explicit
  `dropPolicy` contradicting a default drop tier throws `RangeError`
  at subscribe time. A `'block'` default leaves the `dropPolicy`
  chain untouched (explicit `dropPolicy` > bus default (EB-475) >
  `'drop-oldest'`). A subscriber keeps the tier it was baked with,
  and `setBackpressureTier(subId, tier)` still revises one subscriber
  at a time without touching the bus default. There is no
  construction-time option and the revision is live-only (a restart
  restores the unset default); a revision identical to the current
  default is a no-op with no audit. Audited as
  `default_backpressure_revised` (`{ previous, backpressure }`).
  (Real-time systems: delivery governance.)
  Revisable after subscribe (EB-281, via
  `setQueueSize(subId, size | null)`): a subscriber's queue count
  capacity can be retuned without re-subscribing — every subscription
  carries one (`queueSize`, default 100), so there is no opt-in gate
  and `null` clears back to the default 100, never to "no capacity".
  Only the capacity moves, in place: the queue object, its
  already-queued messages, `dropPolicy`, `highWaterMarkRatio`,
  `queueMaxBytes`, and the backpressure tier are untouched, so
  shrinking below the current depth evicts nothing and the new cap
  governs only future admissions — a shrunken queue admits nothing
  new while at or above the cap (`'drop-newest'` refuses the newcomer
  outright; the default `'block'` tier is armed at once, so arrivals
  are refused until the queue recedes below the new high-water mark;
  `'drop-oldest'` still sheds per its standing policy). Growing admits
  immediately, and the high-water mark follows automatically
  (`queueSize * highWaterMarkRatio`, the ratio itself unmoved). A
  revision identical to the current effective capacity — including
  `null` when already at 100 — is a no-op with no audit. It is
  fail-closed (an unknown subscriber, a non-positive-integer size, or
  `undefined` — only an explicit `null` clears — throws `RangeError`
  with the live capacity, the queue, and the audit log untouched),
  and every success is audited as `queue_size_revised`
  (`{ queueSize: <number>, oldQueueSize: <number> }`). Bus default
  (EB-470, via `setDefaultQueueSize(n | null)`): new subscribers that
  omit `queueSize` take the live bus default instead of 100 — the
  subscribe-time chain is shadow `queueSize` > `queueSize` > bus
  default > 100 — and `setQueueSize(subId, null)` clears back to the
  bus default in effect at revision time (100 when unset); a revision
  never moves an already-subscribed capacity, and a same-value set is
  a no-op with no audit. Orthogonal to
  the byte budget (EB-282, that revises `queueMaxBytes`, this revises
  the message-count capacity). (Real-time systems: delivery
  governance.)
- **Bus-level default shadow queue tuning**
  (`setDefaultShadow(opts | null, actor?)`, EB-505): future subscribers
  that opt into `shadow` without an explicit `queueSize` / `dropPolicy`
  take the live bus default field by field — `{ queueSize: 7,
  dropPolicy: 'drop-newest' }` to mirror every new opt-in shadow
  subscriber into a 7-deep queue that sheds the newest copy with one
  call, `null` to clear back to no default. The subscribe-time chain is
  explicit shadow field > bus default shadow field > subscription's own
  `queueSize` / `dropPolicy` > bus default `queueSize` / `dropPolicy`
  (EB-470 / EB-475) > 100 / `'drop-oldest'`; `true` takes the whole
  default and `{}` opts in and takes the whole default too. The default
  never enables shadowing — a subscriber that does not opt into `shadow`
  is untouched by it — and a revision never moves an already-subscribed
  shadow queue's capacity, policy, or counters. There is no
  construction-time option and the revision is live-only (a restart
  restores the unset default); a revision identical to the current
  default is a no-op with no audit. Audited as
  `default_shadow_revised` (`{ previous, shadow }`).
  (Real-time systems: delivery governance.)
  Revisable after subscribe (EB-282, via
  `setQueueMaxBytes(subId, bytes | null)`): a subscriber's queue byte
  budget can be retuned without re-subscribing — but only
  subscriptions that already carry one (`queueMaxBytes` is opt-in),
  so a never-set budget, and a budget cleared by an earlier revision,
  both throw `RangeError` until the subscriber opts in again at
  subscribe time. `null` clears back to the bus default in effect at
  the revision moment (EB-474, below); with no default installed it
  clears back to no byte dimension — only the message-count capacity
  constrains admission afterwards. Only the budget moves, in place: the queue object, its
  already-queued messages and their buffered-byte accounting, the
  count capacity, `dropPolicy`, `highWaterMarkRatio`, and the
  backpressure tier are untouched, so shrinking below the current
  buffered bytes evicts nothing and the new budget governs only
  future admissions — an over-budget newcomer sheds per the standing
  policy (`'drop-newest'` refuses it outright; `'drop-oldest'`
  sheds the oldest backlog to make room), and byte-budget sheds never
  arm the default `'block'` tier. Growing admits immediately. A
  revision identical to the current budget is a no-op with no audit.
  It is fail-closed (an unknown subscriber, an unset budget, a
  non-positive-finite budget, or `undefined` — only an explicit
  `null` clears — throws `RangeError` with the live budget, the
  queue, and the audit log untouched), and every success is audited
  as `queue_max_bytes_revised`
  (`{ queueMaxBytes: <number> | null, oldQueueMaxBytes: <number> }`).
  Orthogonal to the count capacity (EB-281, that revises `queueSize`,
  this revises the byte budget). (Real-time systems: delivery
  governance.)
- **Bus-level default queue byte budget**
  (`setDefaultQueueMaxBytes(bytes | null, actor?)`, EB-474): future
  subscribers that omit `queueMaxBytes` fall back to the live bus
  default — `1024` to bound a fleet's per-subscriber buffered bytes
  with one call, `null` to clear back to no byte dimension. The
  priority chain is subscriber-explicit > bus default > no byte
  dimension; a subscriber keeps the budget it was baked with, and
  `setQueueMaxBytes(subId, null)` clears to the bus default in effect
  at revision time (no byte dimension when unset), so `null` means
  "back to default". A shadow queue that omits `queueMaxBytes` takes
  the same derived budget. There is no construction-time option and
  the revision is live-only (a restart restores the unset default); a
  revision identical to the current default is a no-op with no audit.
  Audited as `default_queue_max_bytes_revised`
  (`{ previous, queueMaxBytes }`). (Real-time systems: delivery
  governance.)
- **`src/throttle.ts` — `TokenBucket` + adaptive publish-side throttling**:
  opt-in per subscriber via `subscribe(..., { throttle: true })`. When the
  subscriber's queue crosses the high-water mark, the bus rate-limits how many
  freshly published messages are fanned out to it (per-subscriber token
  bucket, one second of burst) instead of letting every publish churn through
  the queue's drop policy. Messages shed by the throttle never reach the
  queue — `throttledCount(subId)` counts them separately and they surface as
  sequence gaps like any other loss. When the queue drains below the mark,
  throttling disengages and full speed resumes; the drain rate measured over
  the excursion seeds the next engagement, so the throttle converges on the
  consumer's real speed. `onThrottled` fires once per engagement with the
  enforced rate and whether it was adapted from a measured drain rate;
  `getStats().throttledSubscribers` reports how many subscribers are
  currently throttled. Rate bounds are tunable
  (`{ minRatePerSec, maxRatePerSec, initialRatePerSec }`); invalid rates
  throw `RangeError` from `subscribe`. Disabled by default — existing
  backpressure behavior is unchanged unless a subscriber opts in.
  Revisable after subscribe (EB-268, via
  `setThrottle(subId, opts | true | null)`): a throttled subscriber's rates can
  be retuned without re-subscribing — the revision is partial (a rate
  left out keeps its value) and only the three rates ever move: the drop
  count, the observed drain rate, the queue, and the backpressure state
  are untouched. A current excursion keeps its bucket and enforced rate
  until it ends, and the new rates apply from the next engagement (the
  observed drain rate recorded when the excursion ends is clamped to the
  revised bounds before it seeds the next one). `null` clears the
  throttling back to unthrottled publish, and a later enable installs a
  fresh throttle (EB-538) — the clear is no longer terminal. Enabling
  (EB-538): `true` takes the subscribe-time built-in rates (`min` 1 /
  `max` `Infinity` / `initial` one high-water-mark worth per second),
  an object patch fills omitted fields from the live bus default
  (EB-488) then the built-ins, and `{}` resolves like `true`; the
  enable installs the queue's high-water-mark hook live when the
  subscription has none (which also unlocks `setBackpressureCallbacks`
  and `setThrottledCallback` on it), and a queue already at or above
  the mark engages immediately. It is fail-closed (an unknown
  subscriber or an illegal rate throws `RangeError` with the live
  rates, bucket, drop count, and audit log untouched; `undefined` is
  not a clear, only `null` is, and `null` on a never-throttled
  subscriber is a silent no-op), and every success is audited as
  `throttle_revised` (`{ throttle: { minRatePerSec, maxRatePerSec,
  initialRatePerSec } | null, oldThrottle: { ... } | null }`,
  `oldThrottle` `null` on an enable). Bus-level
  default (EB-488, via
  `setDefaultThrottle(opts | null, actor = 'system')`): the
  `minRatePerSec` / `maxRatePerSec` / `initialRatePerSec` a new
  subscriber falls back to when it opts into `throttle` but omits a
  field — the priority chain is subscriber-explicit > bus default >
  documented built-ins (1 / `Infinity` / one high-water-mark worth per
  second), so `setDefaultThrottle({ minRatePerSec: 2,
  maxRatePerSec: 8, initialRatePerSec: 4 })` bounds every later opt-in
  subscriber's throttle at 2–8 messages/sec starting at 4 unless it
  sets its own fields, `true` takes all three default fields, and
  `null` clears the default back to the built-ins. The bus default's
  `initialRatePerSec` is an absolute rate that replaces the
  capacity-derived fallback. The default never enables throttling: a
  subscriber that does not opt into `throttle` is untouched by it,
  and a revision never moves an already-subscribed subscriber's baked
  rates, bucket, or enforced rate. `setThrottle` keeps its own
  semantics — a partial revision still takes the live value for an
  omitted field, `null` still clears to unthrottled publish without
  the default re-applying. Every success is audited as
  `default_throttle_revised`
  (`{ previous, throttle }`, `null` when the default is unset).
  There is no construction-time option and the revision is
  live-only. The engagement
  callback itself is live-revisable (EB-440, via
  `setThrottledCallback(subId, cb | null)`): only a throttled
  subscription can be retuned — a subscription that never opted into
  throttling throws `RangeError` — and `null` clears it back to silent
  engagement (the throttle still engages, the rate still adapts, the
  drops still count, just with no operator callback fired). The bucket,
  the enforced rate, the observed drain rate, and the drop count are
  untouched, so swapping mid-excursion keeps the excursion's bucket and
  rate until it ends. A same-value revision is a no-op with no audit,
  and every success is audited as `throttled_callback_revised`
  (`{ hasCallback: <boolean>, oldHasCallback: <boolean> }`). A throwing
  callback is swallowed, so observation never breaks the throttle path.
  (Real-time systems: subscription governance.)
- **`src/reconnect.ts` — `ReconnectController`**: connection state machine
  (`idle → connecting → connected → backoff → connecting …`) with an
  injectable `BackoffStrategy` (`ReconnectOptions.strategy`). The default is
  `ExponentialBackoff` (exponential backoff plus jitter with a configurable
  delay cap and injectable randomness for deterministic tests); pass a custom
  strategy for fixed, linear or decorrelated-jitter policies — it takes
  precedence over the legacy `baseDelayMs`/`maxDelayMs`/`jitterMs` options.
  The live policy is revisable (`retuneBackoff`, EB-340, EB-395): a field
  left out keeps its live value, and the jitter is part of the revision
  surface — a base/cap retune rebuilds the strategy at the merged jitter
  instead of silently resetting it to the 250ms default, so a custom
  jitter survives ordinary revisions and can itself be widened (to
  de-synchronize a fleet rejoining after an outage) or tightened to 0
  (for a deterministic reconnect cadence) mid-incident.
  Supports `onGiveUp` after `maxAttempts` failures. The connect function is
  injectable for testing.
- **`src/heartbeat.ts` — `HeartbeatMonitor`**: keep-alive for a
  `ReconnectController`. While the controller reports `connected`, it sends a
  ping every `intervalMs` through an injected `pingFn` (resolved on pong);
  a pong that does not arrive within `timeoutMs` counts as a missed
  heartbeat — `onTimeout(missed)` fires and the connection is handed back to
  the reconnect state machine via `controller.notifyDisconnected()`, driving
  the normal backoff/reconnect flow. Pings are skipped whenever the
  controller is not `connected`, an in-flight ping blocks the next tick so a
  hung peer cannot stack pings, and `onPong(latencyMs)` reports each
  round-trip.
  Revisable live (EB-394, via `retune({ intervalMs?, timeoutMs? })`): the
  revision is partial (a field left out keeps its value) and only the
  cadence and timeout ever move — the miss counter is untouched. A revised
  interval rebuilds the ping timer at the new cadence (the new cadence
  governs from the next tick); a monitor that has not been started only
  stores the values for the next `start()`. A revised timeout governs from
  the next ping's race — an in-flight ping keeps the timeout it was armed
  with. It is fail-closed (an illegal value throws `RangeError` with both
  live values untouched; the constructor enforces the same rule), revising
  to the current values is a no-op, and `getIntervalMs()` /
  `getTimeoutMs()` read the live values. The class has no consumers on the
  bus — it is a public exported API.
- **Subscriber health probing** (in `src/bus.ts`, opt-in via
  `subscribe(..., { healthProbe: true })`): the bus watches every delivery to
  the subscriber — a handler that throws, or one that overruns its
  `processingTimeoutMs` budget (measured with the bus clock), counts as one
  failure, and every success resets the consecutive-failure counter to 0.
  When the failures reach `maxConsecutiveFailures` (default 5), delivery
  auto-pauses: the backlog stays queued under the normal backpressure policy
  (preserved in FIFO order, never dropped — even a degradation that trips
  mid-drain requeues the messages it did not attempt) until the subscriber
  is resumed manually with `EventBus.resume(subId)` or automatically after
  the `autoResumeAfterMs` cooldown. `onDegraded` fires once per degradation
  with the failure count, the reason (`'error'` / `'timeout'`), and the
  preserved backlog size; `getStats().degradedSubscribers` reports how many
  subscribers are currently paused, and `subscriberHealth(subId)` reads the
  per-subscriber state. Invalid probe options throw `RangeError` from
  `subscribe`. Disabled by default — a throwing handler behaves exactly as
  before unless a subscriber opts in.
  Revisable after subscribe (EB-267, via
  `setHealthProbe(subId, opts | true | null)`): a probed subscriber's failure
  budget can be retuned without re-subscribing — the revision is partial
  (a field left out keeps its value) and only `maxConsecutiveFailures` /
  `processingTimeoutMs` / `autoResumeAfterMs` ever move: the
  consecutive-failure counter and the degraded flag are untouched. The
  probe fields are read live, so a new timeout budget applies to the next
  handler call, a tightened threshold trips on the next failure (never
  retroactively), and a new cooldown applies from the next degradation
  (an already-armed timer keeps its cooldown). `null` clears the probe
  back to unprobed delivery, cancelling a pending auto-resume timer and
  releasing a degraded pause it held (a manual pause is separate and
  survives), and a later enable installs a fresh probe (EB-540) — the
  clear is no longer terminal. Enabling (EB-540): `true` takes the
  documented default (`maxConsecutiveFailures` 5, no timeout budget,
  manual-only resume), an object patch fills omitted fields from the
  live bus default (EB-496) then the documented default, and `{}` resolves
  like `true`; the enable installs a fresh probe (counter 0, undegraded),
  failures recorded before it are not counted retroactively, and a
  degradation / auto-resume after it follows the new probe. It is
  fail-closed (an unknown subscriber or an illegal value throws
  `RangeError` with the live probe, counter, and audit log untouched;
  `undefined` is not a clear, only `null` is, and `null` on a subscriber
  that never had a probe is a silent no-op), and every success is
  audited as `health_probe_revised` (`{ healthProbe: { ... } | null,
  oldHealthProbe: { ... } | null }`, `oldHealthProbe` `null` on an
  enable). The degraded callback itself is
  live-revisable (EB-435, via `setDegradedCallback(subId, cb |
  null)`): only a probed subscription can be retuned — a subscription
  that never opted into `healthProbe` throws `RangeError` — and `null`
  clears it back to pause-only alerting (the auto-pause, the
  consecutive-failure counter, and the degraded flag are untouched,
  only the operator stops hearing about it). A same-value revision is
  a no-op with no audit, and every success is audited as
  `subscriber_degraded_callback_revised` (`{ onDegraded: 'set' |
  'cleared', oldOnDegraded: 'set' | 'absent' }`). (Real-time systems: subscription
  governance.)
- **Bus-level default** (EB-496, via
  `setDefaultHealthProbe(opts | null, actor = 'system')` +
  `getDefaultHealthProbe()`): the `maxConsecutiveFailures` /
  `processingTimeoutMs` / `autoResumeAfterMs` future opt-in
  subscribers fall back to when they omit a field — `{ maxConsecutiveFailures: 2 }`
  to tighten every new probe's failure budget with one call,
  `{ processingTimeoutMs: 50, autoResumeAfterMs: 1000 }` to arm every
  new probe's timeout budget and cooldown with one call, `null` to
  clear back to no default. The resolution chain is
  subscriber-explicit > bus default > built-in (maxConsecutiveFailures 5,
  no timeout budget, manual-only resume), and the default never
  enables probing: a subscriber that does not opt into `healthProbe`
  gets no probe. The revision only affects subscribers that join
  after it; an already-subscribed probe keeps the threshold, timeout
  budget, cooldown, live counter, and degraded flag it was baked
  with, and `setHealthProbe(subId, null)` still clears a subscriber
  back to no probing without the default re-applying. Out of the box
  there is no default (omitting a field means 5 / no timeout budget /
  manual-only resume, as before); there is no construction-time
  option, the default never enters a config snapshot, and a restart
  restores the unset default.
- **Slow-handler offload** (in `src/bus.ts`, opt-in via
  `subscribe(..., { slowHandler: { thresholdMs } })`, EB-191): the bus times
  every handler invocation with the bus clock — an invocation whose
  synchronous execution exceeds `thresholdMs` (default 100 ms, `true` for
  the default) records a slow-handler observation
  (`getStats().slowHandlers` → `{ count, lastMs }`, plus the
  `eventbus_slow_handler_last_ms` Prometheus gauge and the
  `onSlowHandler` callback), then moves the rest of the drain to a
  `setImmediate` macrotask — so a single slow callback cannot hold the
  drain chain and starve the subscriber's own later messages. Untouched
  messages go back to the queue front in order and are delivered on the
  continuation; nothing is dropped, and the slow message itself was
  already delivered. Composes with health probing: the probe still times
  `processingTimeoutMs` on the handler itself, independently of the
  offload. Invalid options throw `RangeError` from `subscribe`. Revisable
  after subscribe (EB-274, via `setSlowHandler(subId, opts | null)`): a
  subscriber that opted into the offload can retune its threshold and
  callback without re-subscribing — the revision is partial (a field
  left out keeps its value), and the state object is mutated in place,
  so an armed macrotask continuation keeps its `continueArmed` flag:
  revising while a continuation is pending neither drops it nor stacks
  a second one, and the new threshold applies from the next handler
  execution (already-recorded observations are never rewritten). A
  revision identical to the current parameters is a no-op with no
  audit. `null` clears the offload (an already-armed continuation
  still drains its remaining messages, but no new trip can arm), and a
  revision after a clear is refused until the subscriber opts in again
  at subscribe time. It is fail-closed (an unknown subscriber, a
  subscriber that never opted into the offload, an illegal threshold,
  or a non-function callback throws `RangeError` with the live
  threshold, callback, armed flag, and audit log untouched;
  `undefined` is not a clear, only `null` is), and every success is
  audited as `slow_handler_revised`
  (`{ slowHandler: { thresholdMs, onSlowHandler: 'set'? } | null,
  oldSlowHandler: { ... } }`, the callback recorded by presence only).
  (Real-time systems: delivery governance.) Applies to single-message
  drains (batched subscribers collect before they invoke); disabled by
  default. A live bus-level default (EB-497, via
  `setDefaultSlowHandler(opts | null, actor = 'system')` /
  `getDefaultSlowHandler()`) fills in the fields a new opt-in
  subscriber omits — the priority chain is subscriber-explicit > bus
  default > built-in (thresholdMs 100, no callback); `true` takes the
  whole default and `{}` opts in and takes it too. The default never
  opts a subscriber in on its own (omitting `slowHandler`, or passing
  `false`, still means no offload), and `setSlowHandler(subId, null)`
  still clears the offload outright without the default re-applying.
  Audited as `default_slow_handler_revised`
  (`{ previous, slowHandler }`, `null` when the default is unset, the
  callback recorded by presence only).
- **Handler fault isolation** (in `src/bus.ts`, opt-in via
  `subscribe(..., { handlerFaultIsolation: true })`, EB-197):
  per-subscriber consecutive error budget with automatic quarantine. A
  handler invocation fails when it throws synchronously or when its
  returned promise rejects — without the isolation, a throwing plain
  handler escapes the drain as an uncaught exception and a rejected
  promise vanishes into the slot-release machinery, so neither is
  observable. With the isolation on, every invocation outcome is counted:
  a success resets the consecutive-error counter to 0 (a returned
  promise defers the verdict to its settlement — the sync return itself
  proves nothing about an async handler), a failure increments it, and
  reaching `maxConsecutiveErrors` (default 5) quarantines the subscriber
  — delivery pauses with the backlog preserved in queue under the normal
  backpressure policy (a mid-drain trip requeues the unattempted
  messages), `onQuarantined` fires once with the error count and the
  preserved backlog size, and the quarantine is audited as
  `subscriber_quarantined`. Recovery is manual via
  `EventBus.resumeQuarantined(subId)` (audited as
  `subscriber_quarantine_resumed`); `getStats().quarantinedSubscribers`
  reports the count. Orthogonal to the health probe (which keeps its own
  accounting for sync throws on the probed path — the isolation
  additionally counts async rejections there), to the slow-handler
  offload (slowness vs failure), to the poison-message DLQ
  (per-message vs per-subscriber), and to the manual pause
  (`pauseSubscriber`/`resumeSubscriber` never clears a quarantine and
  vice versa). Invalid options throw `RangeError` from `subscribe`.
  Applies to single-message drains; the retained-snapshot catch-up path
  keeps its existing throw isolation and never feeds the budget.
  Revisable after subscribe (EB-275, via
  `setHandlerFaultIsolation(subId, opts | null)`): a subscriber that opted
  into the isolation can retune its error budget and quarantine callback
  without re-subscribing — the revision is partial (a field left out keeps
  its value), and the state object is mutated in place, so the
  consecutive-error counter and the quarantined latch are preserved:
  revising neither resets the count nor un-quarantines a subscriber, and
  the new budget applies from the next handler-failure evaluation (a
  tightened budget does not retroactively count past failures, a loosened
  one requires more failures to trip; recovery stays on the
  `resumeQuarantined` path only). A revision identical to the current
  parameters is a no-op with no audit. `null` clears the isolation, but
  never for a quarantined subscriber — it must be resumed first, so
  clearing cannot bypass the quarantine audit — and a revision after a
  clear is refused until the subscriber opts in again at subscribe time.
  It is fail-closed (an unknown subscriber, a subscriber that never opted
  into the isolation, an illegal budget, or a non-function callback throws
  `RangeError` with the live budget, callback, counter, latch, and audit
  log untouched; `undefined` is not a clear, only `null` is), and every
  success is audited as `handler_fault_isolation_revised`
  (`{ handlerFaultIsolation: { maxConsecutiveErrors, onQuarantined: 'set'? }
  | null, oldHandlerFaultIsolation: { ... } }`, the callback recorded by
  presence only).
  Disabled by default. A live bus-level default budget (EB-501, via
  `setDefaultHandlerFaultIsolation(opts | null, actor = 'system')` /
  `getDefaultHandlerFaultIsolation()`) decides the
  `maxConsecutiveErrors` a new subscriber falls back to when it opts
  into `handlerFaultIsolation` but omits the budget — `true` takes the
  whole default, and `{}` opts in and takes the whole default too. The
  resolution chain is subscriber-explicit > bus default > 5, and the
  default deliberately carries no callback — `onQuarantined` stays the
  subscriber's own. The default never enables isolation: a subscriber
  that passes no `handlerFaultIsolation` is untouched by it. A
  subscriber that took the default at subscribe time keeps the budget
  it was baked with; a later revision never moves it, and
  `setHandlerFaultIsolation` still revises such a subscriber one at a
  time without touching the bus default. Every success is audited as
  `default_handler_fault_isolation_revised`
  (`{ previous, handlerFaultIsolation }`, `null` when the default is
  unset — only the budget is recorded, never a callback).
- **Nack-reason aggregation** (in `src/bus.ts` + `src/metrics.ts`, always
  on for reliable subscriptions): every redelivery is classified into
  exactly one of three mutually-exclusive triggers — `handler_throw` (the
  handler threw synchronously, driving the redelivery),
  `explicit_nack` (the consumer called `nack()` / `nackBatch()` with no
  throw recorded), or `ack_timeout` (the ack-timeout timer requeued the
  delivery). The per-subscriber counters live on the reliable
  subscription's record, are cumulative and never decremented, and never
  appear on plain subscriptions. `getStats().nackReasons` emits one row
  per reliable subscriber with a non-zero count
  (`{ subscriberId, pattern, handlerThrow, explicitNack, ackTimeout }` —
  zero rows omitted to bound cardinality), and `src/metrics.ts` renders
  `eventbus_nack_reasons_total{subscriber,reason}` (one series per
  non-zero class). Diagnostic only: it is orthogonal to subscriber health
  probing above — counting never degrades, pauses, or fires callbacks,
  and redeliveries during an unsubscribe drain count normally.
- **Subscription leases** (in `src/lease.ts`, opt-in via
  `subscribe(..., { leaseMs })`): a lifetime bound on a subscription — when
  the lease expires, the bus unsubscribes the subscriber automatically,
  through the exact same unsubscribe path a manual `unsubscribe()` takes
  (consumer-group leave handling, reliable-delivery ack-tracker teardown
  and queue disposal all run identically; messages still queued at expiry
  are discarded with the queue, per the subscriber's own `dropPolicy`
  semantics — no new drop semantic is invented). `renewLease(subId, ms)`
  restarts the timer from the renewal moment and returns `false` for an
  unknown id or a lease-less subscription; `setSubscriptionLease(subId,
  ms | null)` (EB-348) arms a lease on a subscription that never opted
  in, retunes an existing one from the revision moment, or clears it
  with `null` — all without re-subscribing, expiry still running the
  outermost teardown (group leave / ack-tracker clear included);
  unknown ids return `false`, illegal values throw `RangeError` with
  the live lease untouched, and every applied change is audited as
  `subscription_lease_revised` with `{ previous_lease_ms, lease_ms }`.
  `unsubscribe()` clears the
  timer, so no phantom expiry can fire afterwards. The expiry timer is
  `unref()`'d, so a pending lease never keeps the process alive.
  `EventBusOptions.onLeaseExpired` fires once per expiry (error-isolated —
  a throwing hook is swallowed) and `getStats().expiredLeases` counts
  expiries. `setLeaseExpiredCallback(handler | null)` (EB-429) redirects
  the hook live — any open bus can install one, `null` clears it, and
  every real swap is audited as `lease_expired_callback_revised`
  (`{ hasCallback, oldHasCallback }`). Works for consumer-group members too (`subscribeToGroup` passes
  the option through). Non-positive-integer `leaseMs` (including `NaN`)
  throws `RangeError` at subscribe time. Disabled by default — fully
  backward compatible.
- **Bus-level default subscription lease** (EB-478):
  `setDefaultLeaseMs(ms | null)` installs a live bus-level default lease
  duration for future subscribers that omit their own `leaseMs` —
  `setDefaultLeaseMs(30_000)` bounds every new subscriber's lifetime
  fleet-wide with one call, `null` clears the default back to no lease.
  The priority chain is subscriber-explicit > bus default > no lease; a
  subscriber that took the default at subscribe time keeps the lease it
  was baked with and its expiry moment, a later revision never moves an
  already-subscribed lease, and `setSubscriptionLease(subId, null)` now
  clears to the bus default in effect at revision time (no lease when
  unset), so `null` means "back to default". A snapshot import carrying
  an explicit remaining lease still wins over the default. Illegal values
  throw `RangeError` with the live default untouched, a same-value revision
  is a no-op with no audit, and every applied revision is audited as
  `default_lease_ms_revised` with `{ previous, leaseMs }` (either side
  `null` when unset). Live-only: no construction-time option, never in a
  config snapshot, a restart restores the unset default.
- **Idle subscriber auto-reclamation** (in `src/idle.ts`, opt-in via
  `subscribe(..., { maxIdleMs, idleActivity })`): the complement of the
  fixed-duration lease — an inactivity bound instead of a lifetime bound.
  Every qualifying activity re-arms the window from the activity moment,
  so a busy subscriber never expires while it is active; when the time
  since the last qualifying activity exceeds `maxIdleMs`, the bus
  unsubscribes the subscriber automatically, through the exact same
  unsubscribe path a manual `unsubscribe()` takes (consumer-group leave
  handling — including the rebalance a member's departure triggers —,
  reliable-delivery ack-tracker teardown and queue disposal all run
  identically; messages still queued at expiry are discarded with the
  queue, per the subscriber's own `dropPolicy` semantics). Which events
  count is configurable per subscription via `idleActivity` (default
  `'any'`): `'deliver'` = the handler returned without throwing
  (dropped/expired/shed messages never reach the handler, and a throwing
  handler is a failed delivery — neither counts); `'ack'` = `ack()`
  settled a live delivery (reliable subscriptions only — `nack()`, ack
  timeouts and no-op acks do not count). The timer is wall-clock and
  `unref()`'d, so a pending idle window fires even while the bus is idle
  and never keeps the process alive; `unsubscribe()` clears it, so no
  phantom expiry can fire afterwards. `EventBusOptions.onIdleExpired`
  fires once per expiry (error-isolated — a throwing hook is swallowed)
  and `getStats().idleExpired` counts expiries. `setIdleExpiredCallback(handler | null)`
  (EB-430) redirects the hook live — any open bus can install one, `null`
  clears it, and every real swap is audited as
  `idle_expired_callback_revised` (`{ hasCallback, oldHasCallback }`).
  A subscriber may hold
  both `leaseMs` and `maxIdleMs`: the two are independent opt-ins and
  whichever fires first wins, the other being cleared by the shared
  unsubscribe path. Works per member for consumer-group members
  (`subscribeToGroup` passes the option through). Non-positive-integer
  `maxIdleMs` (including `NaN`), an `idleActivity` without `maxIdleMs`,
  or an unknown activity mode throws `RangeError` at subscribe time.
  Revisable after subscribe (EB-334, via
  `setIdleWindow(subId, maxIdleMs | null)`): an idle subscriber's window
  can be retuned without re-subscribing — a non-null revision clears the
  pending timer and re-arms a fresh window of the new size from the
  revision moment, later activity re-arms with the new value, and an
  expiry after the revision reports the new `maxIdleMs` on the
  `onIdleExpired` event; the `idleActivity` mode and the lease (if any)
  are untouched. Passing `null` clears the window (the subscriber keeps
  running with no idle expiry) when no bus default is set — with a bus
  default installed it clears back to that default instead (see the
  bus-default bullet below) — and, after a clear with no default, a
  later revision is refused until the subscriber opts in again at
  subscribe time. It is fail-closed (an
  unknown subscriber, a subscriber that never opted into `maxIdleMs` —
  or whose window was already cleared — or a non-positive-integer value
  throws `RangeError` with the live window, its timer, and the audit log
  untouched; `undefined` is not a clear, only `null` is), and a revision
  identical to the current window is a no-op with no audit — the pending
  timer is not re-armed. Every success is audited as
  `idle_window_revised` (`{ maxIdleMs: <number> | null, oldMaxIdleMs:
  <number> }`). Also revisable live (EB-341, via
  `setIdleActivity(subId, idleActivity, actor?)`): an idle subscriber's
  activity mode can be retuned without re-subscribing — the subscriber
  record and the `IdleReclaimer` entry move together, so the next event
  is gated by the new mode and an expiry after the revision reports the
  new mode on the `onIdleExpired` event; the pending timer is untouched,
  so an armed window keeps its remaining time. It is fail-closed (an
  unknown subscriber, a subscriber that never opted into `maxIdleMs` —
  or whose window was already cleared — or an illegal mode throws
  `RangeError` with the live mode untouched), and a revision identical
  to the current mode is a no-op with no audit. Every success is
  audited as `idle_activity_revised` (`{ idleActivity: <mode>,
  oldIdleActivity: <mode> }`). A bus-level default window is also
  revisable live (EB-472, via `setDefaultMaxIdleMs(ms | null, actor?)`):
  future subscribers that omit their own `maxIdleMs` fall back to the
  bus default (explicit value always wins; unset by default, so
  omitting `maxIdleMs` still means no idle expiry), and an
  `idleActivity` given without `maxIdleMs` opts in exactly when a
  default is installed. The revision only affects subscribers that
  join after it — already-subscribed windows never move — and
  `setIdleWindow(subId, null)` now clears back to the bus default in
  effect at revision time (no idle expiry when unset), so `null`
  means "back to default". It is fail-closed (an illegal actor or a
  non-positive-integer value throws `RangeError` with the live
  default untouched), a revision identical to the current default is
  a no-op with no audit, and every success is audited as
  `default_max_idle_ms_revised` (`{ previous, maxIdleMs }`, `null`
  when unset). A bus-level default idle activity mode is also
  revisable live (EB-516, via `setDefaultIdleActivity(mode | null,
  actor?)`): future subscribers that opt into an idle window
  (explicitly, or via the EB-472 default window) but omit their own
  `idleActivity` fall back to the bus default — the precedence chain
  is subscriber-explicit > bus default > `'any'` (unset by default,
  so omitting `idleActivity` still means `'any'`). The default never
  enables idle reclamation: subscribers without an effective window
  do not take the default, do not throw, and keep `idleActivity`
  `undefined`. The revision only affects subscribers created after
  it — already-subscribed modes never move — and `setIdleActivity`
  still revises one live subscriber at a time without touching the
  bus default. It is fail-closed (an illegal actor or a value other
  than `'deliver'`, `'ack'`, or `'any'` throws `RangeError` with the
  live default untouched), a revision identical to the current
  default is a no-op with no audit, and every success is audited as
  `default_idle_activity_revised` (`{ previous, idleActivity }`,
  `null` when unset). (Real-time systems / backend engineering: subscriber
  lifecycle governance.)
  Disabled by default — fully backward compatible.
- **Graceful drain-on-unsubscribe** (opt-in via
  `subscription.unsubscribe({ drain: true, drainTimeoutMs })`): instead of
  tearing the subscription down immediately, the bus stops admitting new
  messages for it and removes the subscription only after its queued
  backlog has been fully delivered — for reliable subscriptions, only
  after every outstanding delivery has settled, with `nack()` and ack
  timeouts keeping their normal redelivery and dead-letter semantics while
  draining. Publishes arriving during the drain are skipped: never queued,
  never delivered, and deliberately *not* counted as drops (the consumer
  asked to leave, so fresh work must not be enqueued behind it nor pollute
  backpressure statistics). A second `unsubscribe()` call while draining
  abandons the drain and tears down immediately; `drainTimeoutMs` (default
  the live bus default — 30000 unless revised via `setDefaultDrainTimeout`,
  EB-405 — must be a positive finite number) bounds the wait — on expiry the
  subscription is torn down through the normal path, with outstanding
  reliable deliveries forgotten exactly as an immediate unsubscribe would
  (no requeue, no further redelivery). `getStats().drainingSubscribers`
  reports how many subscriptions are mid-drain. A non-boolean `drain` or a
  non-positive/non-finite `drainTimeoutMs` throws `RangeError` before any
  state changes. Works through `subscribeReliable` and `subscribeToGroup`
  (a draining group member stays in the competing set until its backlog
  drains, so quiesce publishers first); lease/idle expiry, migration
  completion and topic deletion keep the immediate semantics. Disabled by
  default — a plain `unsubscribe()` behaves exactly as before.
- **Subscription pattern hot update** (`bus.updateSubscriptionPattern(subId, newPattern)`):
  atomically replaces a live subscription's topic pattern — from the next
  publish on, the subscriber matches the new pattern instead of its
  registration pattern, with no unsubscribe/resubscribe round-trip and no
  delivery gap. The subscription is *not* rebuilt: its queue (queued
  messages intact), per-topic sequence baselines, lease, idle window,
  health-probe state, reliable ACK state and every other opt-in survive the
  swap; only the match surface changes — the compiled matcher is re-fetched
  from the shared `patternCache` (a pattern whose last subscriber moved
  away is evicted, the same lifecycle as unsubscribe), the subscriber is
  re-filed in the publish-side prefix index, and the cluster pattern
  advertisement is refreshed. Consumer-group members keep their identity
  and move competing sets — `(groupId, oldPattern)` → `(groupId,
  newPattern)` — with a `'leave'` rebalance on the old set (partition
  redistribution and linger handoff included) and a `'join'` rebalance on
  the new one; composite subscriptions keep their include/exclude rules
  (only the base pattern swaps); namespaced subscriptions take the new
  pattern in their namespace scope and can never cross the namespace
  boundary (`/` in a namespaced pattern throws `NamespaceDeniedError`).
  Like `subscribe`, the new pattern passes the broker-level ACL on its
  registered form (`AclDeniedError`, audited via `onAuthzDenied`), so a hot
  update cannot bypass subscribe-time authorization. All validation runs
  before anything is mutated: an invalid new pattern throws `RangeError`
  and the old pattern stays in force. Returns `false` for an unknown
  subscription id (before validation, so it never throws for one).
- **Per-topic publish rate limiting** (in `src/bus.ts`, via
  `setTopicRateLimit(pattern, messagesPerSec, { burst })`): a token bucket
  per concrete topic (refilled from the bus clock, so tests stay
  deterministic) caps how many messages per second a hot topic may publish;
  the first `burst` messages (default: one second of budget) publish
  instantly. A publish that finds the bucket empty is shed at the publish
  side — never fanned out, never written to the durable log, never queued —
  so subscriber backpressure policies do not churn on it; `publish` returns 0
  for a shed message. The shed consumes a sequence number and is counted in
  `TopicStats.rateLimitedMessages` (and the global total), so subscribers
  observe the loss as a sequence gap — the same visibility backpressure drops
  and TTL expiries get. Rule matching mirrors `setTopicTtl`: an exact-topic
  rule wins over patterns, the earliest-registered matching pattern wins, and
  re-setting a rule resets the topic's budget. `clearTopicRateLimit` removes
  a rule. Invalid configurations throw `RangeError`.
- **Per-topic adaptive sampling** (in `src/bus.ts`, via
  `setTopicSampleRate(pattern, rate)`): a probabilistic load-shedding gate
  that complements the hard rate limit above. The hard limit caps the
  admitted rate with a token bucket — it protects the ceiling. Sampling
  protects the tail: each non-critical publish to a matching topic is
  dropped with probability `rate` (`0` keeps everything, `1` drops every
  non-critical publish) *before* sequence-number assignment, fan-out, and
  the durable log, so a hot topic sheds load before it ever pays delivery
  cost. A sampled publish is never fanned out, never written to the durable
  log, never queued; `publish` returns 0 for it. The shed consumes no
  sequence number (subscribers see no gap — unlike a rate-limit shed) and
  burns no rate-limit token (the gate runs before the hard rate-limit
  gate). It is counted in `TopicStats.sampledMessages` (and the global
  total, also rendered as `eventbus_sampled_messages_total`) and surfaces
  on `onAdmissionRejected` with reason `'sampled'`.
  Critical publishes (`PublishOptions.critical: true`) are exempt — they
  always pass the sampling gate (but still pass every other admission
  gate, including the hard rate limit). "Non-critical" is
  producer-declared and opt-out: the bus cannot know a payload's business
  value, so producers mark must-deliver traffic (control signals,
  financial transactions) critical and leave expendable traffic
  (telemetry, heartbeats, bulk analytics) non-critical.
  Admission order: schema validation → idempotency-dedup (EB-27) →
  **sampling** → hard rate limit (EB-19). Sampling after schema means an
  invalid payload is rejected with reason `'schema'`, never silently
  sampled; after dedup means a duplicate retry is reported as
  `'duplicate'` and only an admitted first attempt claims a dedup slot;
  before the rate limit means a shed never consumes the budget it
  protects. The random draw comes from the injectable
  `EventBusOptions.samplingRandom` (default `Math.random`) — inject a
  seeded PRNG in tests for deterministic, reproducible sampling
  decisions. Rule matching mirrors `setTopicTtl`: an exact-topic rule
  wins over patterns, the earliest-registered matching pattern wins, and
  re-setting a rule replaces it. `clearTopicSampleRate` removes a rule.
  `rate` must be a finite number in `[0, 1]`; anything else throws
  `RangeError`. Sampling applies to `publish`, `publishIdempotent`, and
  `publishBatch` (per entry — batch entries carry no `critical` flag);
  `publishAtomic` and delayed publishes skip it (documented in the API
  docs: all-or-nothing batches are incompatible with a probabilistic
  shed), and `previewPublish` intentionally does not preview it (a
  preview cannot draw from the random stream without disturbing real
  publish decisions). No performance claims are made for sampling — its
  effect is workload-dependent and unmeasured here.
- **Per-publisher publish rate limiting** (in `src/bus.ts`, via
  `setPublisherRateLimit(publisherId, { messagesPerSec, burst })`): a token
  bucket per publisher identity (refilled from the bus clock, so tests stay
  deterministic) caps how many messages per second one producer may publish —
  so a single hot publisher cannot saturate the bus.
  The first `burst` messages (default: one second of budget) publish
  instantly. A publish that finds the publisher's bucket empty is shed in the
  admission phase, ahead of every other admission gate: it consumes no
  sequence number (subscribers see no gap), is never fanned out, never
  written to the durable log, never queued, and burns no topic rate-limit
  budget; `publish` returns 0 for it. The shed is counted in
  `TopicStats.publisherRateLimited` (and the global total, also rendered as
  `eventbus_publisher_rate_limited_messages_total`) and surfaces on
  `onAdmissionRejected` with reason `'publisher-rate-limit'`. Publishes
  without a `publisherId` — and publishers with no configured limit — are
  unaffected. `publishBatch` sheds over-budget entries one by one;
  `publishAtomic` checks the batch in shadow admission (an over-budget entry
  aborts the whole batch with reason `'publisher-rate-limit'`);
  `publishDelayed` fails fast at schedule time; a suppressed idempotent
  duplicate never reaches the gate, so retries burn no publisher budget.
  `clearPublisherRateLimit` removes a rule (unknown id is a no-op returning
  `false`). Invalid publisher identities and invalid rate values throw
  `RangeError`.
- **Per-key publish rate limiting** (in `src/bus.ts`, via
  `setKeyRateLimit(pattern, { messagesPerSec, burst })`): a token bucket
  per (topic, key) (refilled from the bus clock, so tests stay
  deterministic) caps how many messages per second one key may publish —
  so one hot key (one hot user, device, or order book) cannot starve the
  other keys on the same topic. Only keyed publishes (`PublishOptions.key`)
  are subject to the gate; unkeyed messages pass through untouched. The
  first `burst` messages (default: one second of budget) publish instantly.
  A publish that finds its key's bucket empty is shed in the admission
  phase, as the last pre-admission gate (after the global rate limit, so
  only publishes that would otherwise be admitted consume key budget):
  it consumes no sequence number (subscribers see no gap), is never fanned
  out, never written to the durable log, never queued, and burns no
  per-topic rate-limit token, so a key shed and a topic shed can never
  double-count one publish; `publish` returns 0 for it. The shed is counted
  in `TopicStats.keyRateLimited` (and the global total, also rendered as
  `eventbus_key_rate_limited_messages_total`) and surfaces on
  `onAdmissionRejected` with reason `'key-rate-limit'`. `publishBatch`
  sheds over-budget entries one by one; `publishAtomic` checks the batch
  in shadow admission and consumes the reserved tokens at commit;
  `publishDelayed` fails fast at schedule time. Rule matching mirrors
  `setTopicTtl`: an exact-topic rule wins over patterns, the
  earliest-registered matching pattern wins, and re-setting a rule resets
  every key budget. `clearKeyRateLimit` removes a rule. Invalid
  configurations throw `RangeError`.
- **Bus-level global publish rate limiting** (in `src/global-rate-limit.ts`,
  via `EventBusOptions.globalPublishRateLimit: { messagesPerSecond, burst? }`):
  one token bucket shared by every publish on the bus — the backstop under the
  per-topic (EB-19) and per-publisher rate limits. A fleet of individually
  well-behaved topics whose *aggregate* publish rate would still overwhelm the
  subscriber fleet is shed here (hot-tenant flood protection). The gate runs
  as the last pre-admission gate — after every per-topic check (ACL, schema,
  size caps, sampling, pressure budget, tenant quota), so only publishes that
  would otherwise be admitted consume global budget — and before
  sequence-number assignment and the per-topic rate-limit budget (global
  first, then topic). An over-budget publish is shed: never fanned out, never
  written to the durable log, never queued, no sequence number consumed
  (subscribers see no gap), no per-topic rate-limit token burned; `publish`
  returns 0 for it. The shed is counted in `BusStats.globalRateLimitedMessages`
  (also rendered as `eventbus_global_rate_limited_messages_total`) and surfaces
  on `onAdmissionRejected` with reason `'global-rate-limit'`. The first `burst`
  messages (default: one second of budget) publish instantly; the bucket refills
  from the bus clock, so tests stay deterministic. `publishBatch` sheds
  over-budget entries one by one; `publishAtomic` checks the batch atomically
  against a shadow reservation and consumes the tokens at commit;
  `publishDelayed` draws global budget at due-time fan-out;
  `previewPublish` reports the gate without consuming budget. Absent (the
  default) means unlimited. Invalid values throw `RangeError` at construction.
  Retune live with `setGlobalPublishRateLimit({ messagesPerSecond?,
  burst? })` (EB-301): only the fields provided move, the rest keep their
  live values — a rate-only revision keeps the live `burst` instead of
  recomputing it from the new rate's default — and the stored token budget
  is kept (a lowered burst clamps the banked tokens, a raised burst does
  not top the bucket up, the new rate applies from the next refill). A bus
  that never enabled `globalPublishRateLimit` gains a limiter live on the
  first call instead (EB-551): `messagesPerSecond` is required (`{}` cannot
  enable), `burst` defaults to `max(1, ceil(messagesPerSecond))`, the fresh
  bucket starts full so the first `burst` publishes pass at once, and the
  enable is audited with both old values `null`. `null` on a never-enabled
  bus is a silent no-op; a closed bus refuses. The enable is live-only: a
  restart restores unlimited. Illegal values fail closed with the live
  tuning untouched; an identical or empty revision is a no-op with no audit.
  Audited as `global_publish_rate_limit_revised` (old and new values).
- **Per-topic subscriber caps** (in `src/bus.ts`, via
  `setTopicMaxSubscribers(pattern, maxSubscribers)`): a fail-fast guard
  against subscription storms — a runaway service subscribing in a loop, a
  misconfigured fan-out. Once the cap is reached, `subscribe` (and the
  subscribe-family wrappers: `subscribeReliable`, `subscribeToGroup`, shadow
  mirrors) throws `SubscriptionLimitError` (carrying `pattern`, `limit`,
  `current`) before anything registers — the caller sees the rejection
  instead of silently piling on. The count is per live subscription against
  the subscription's live pattern: consumer-group members each count one,
  shadow mirrors count one, and unsubscribing frees a slot. Rule matching
  mirrors `setTopicTtl`: an exact-topic rule wins over patterns, the
  earliest-registered matching pattern wins, and resolution is live — adding
  an exact rule re-homes existing matching subscribers onto it (like the
  TTL/rate-limit rules). Lowering a cap never kicks existing subscribers;
  only new registrations are rejected. `getStats().topicSubscriberLimits`
  reports every rule's `{ rule, maxSubscribers, currentSubscribers }`.
  `clearTopicMaxSubscribers` removes a rule. Empty patterns and
  non-positive-integer caps throw `RangeError`.
- **Publish-side schema validation** (in `src/bus.ts`, via
  `setTopicSchema(pattern, validator)`): an admission gate for malformed
  payloads. A publish whose payload makes the validator return `false` is
  rejected before admission — it consumes no sequence number (subscribers
  see no gap), is never written to the durable log, never reaches a queue,
  and does not burn rate-limit budget; `publish` returns 0 for it.
  Rejections are counted in `TopicStats.rejectedMessages` (and the global
  total). Rule matching mirrors `setTopicTtl`: an exact-topic rule wins over
  patterns, the earliest-registered matching pattern wins, and re-setting a
  rule replaces it. A validator that throws propagates the error to the
  publish caller — validation runs before any state is mutated for that
  message. `clearTopicSchema` removes a rule. Empty patterns and
  non-function validators throw `RangeError`.
  **Versioned schemas** (`setTopicSchemaVersion(pattern, version,
  validator, { graceMs })`, EB-86): register multiple validators per
  topic/pattern for schema evolution. `publish` (and batch/atomic/
  delayed/idempotent publishes) may carry `PublishOptions.schemaVersion`;
  absent means the latest registered version. When a greater version
  registers, older versions are marked superseded and granted this
  registration's `graceMs` as their migration window (default 0 — strict):
  inside the window (boundary inclusive) an old-version publish is still
  validated and admitted, counted in `deprecatedSchemaVersions`
  (per-topic and global) — the migrate-your-producers signal; past the
  window, or for a never-registered version, the publish is rejected
  exactly like a schema failure (`rejectedMessages`, no seq consumed).
  A topic with versioned registrations ignores the legacy
  `setTopicSchema` validator; `clearTopicSchemaVersion(pattern,
  version?)` removes one version or the whole set. `getStats().topicSchemas`
  exposes the registry (rule, latest, per-version `registeredAt` /
  `graceMs` / `supersededAt`) — validators are functions and never leave
  the process. Duplicate versions, negative/non-integer versions, and
  bad `graceMs` throw `RangeError`.
  **Compatibility regression gate** (opt-in, EB-95): pass
  `{ compatibilityCorpus: [...] }` — the sample set of payloads older
  versions accepted — and the new validator is run against every sample
  at registration time (with the registration pattern as the `topic`
  argument). Any rejected or throwing sample throws `RangeError` and
  registers nothing: no version row appears and no existing version is
  stamped superseded — zero side effects. A backfilled lower version is
  gated identically. Each version's gate result surfaces in
  `getStats().topicSchemas` as `compatGate` (`'passed' | 'not-tested'`)
  with `compatCorpusSize`; omitting the corpus skips the gate
  (`'not-tested'`).
  **Payload structural fingerprint drift** (observe-only, EB-200):
  `setTopicSchemaFingerprint(pattern, { onDrift })` watches a
  topic/pattern for silent producer shape changes — no validator, no
  admission gating. The watcher starts in sampling mode (learns the
  payload's field-path set from admitted publishes, fires nothing);
  `promoteTopicSchemaFingerprint(pattern)` promotes the sampled shape to
  the baseline and arms detection. Afterwards, every admitted publish
  whose field-path set differs (fields added/removed) fires `onDrift`
  with `{ topic, fingerprint, added, removed }` (error-isolated) and
  bumps `getStats().schemaDrifts`. Array length is not structural
  (`{items:[1,2]}` and `{items:[1,2,3]}` share a fingerprint); only the
  field set matters. Re-registering resets to sampling;
  `clearTopicSchemaFingerprint(pattern)` removes the watcher. The alert
  callbacks are revisable without re-registering (EB-432, via
  `reviseTopicSchemaFingerprintCallbacks(pattern, { onDrift?,
  onOversize? })`): only the callbacks move — the armed baseline and
  the latest sample are untouched, so the new `onDrift` fires on the
  very next drift and the new `onOversize` on the next oversize skip,
  where re-registering would have discarded the baseline and left
  drift detection blind until the next promotion. `onDrift` can only
  be replaced with a function (never cleared), `onOversize` can be
  replaced or cleared with `null`, a field left out keeps its live
  value, and an unregistered pattern, an empty patch, or an illegal
  value throws `RangeError` with the live callbacks untouched. A
  same-value revision is a no-op with no audit. Every success is
  audited as `schema_fingerprint_callbacks_revised`
  (`{ onDrift: 'set' | 'unchanged', oldOnDrift: 'set', onOversize:
  'set' | 'cleared' | 'unchanged', oldOnOversize: 'set' | 'absent' }`).
  Orthogonal
  to EB-86/EB-95 (those admit/reject; this only observes). The options
  object also accepts an optional `onOversize` callback (EB-208 linkage):
  fired (error-isolated) whenever a subscriber skips an oversize message
  on a matching topic, with `{ topic, subscriberId, payloadBytes,
  capBytes, capSource }` — the same per-topic watchers double as the
  alert channel for per-subscriber payload-cap drops.
- **Per-topic max message size** (in `src/bus.ts`, via
  `setTopicMaxMessageBytes(pattern, maxBytes)`): an admission gate for
  oversized payloads (backend/real-time systems). A publish whose payload
  serializes to more than `maxBytes` UTF-8 JSON bytes is rejected before
  admission — the same zero-side-effect semantics as a schema rejection: it
  consumes no sequence number (subscribers see no gap), is never written to
  the durable log, never reaches a queue, and does not burn rate-limit
  budget; `publish` returns 0 for it. The gate runs after schema validation
  and before sequence-number assignment. Rejections share
  `TopicStats.rejectedMessages` (and the global total) with the other
  pre-admission rejections and surface on `onAdmissionRejected` with reason
  `'message-too-big'`. Rule matching mirrors `setTopicTtl`: an exact-topic
  rule wins over patterns, the earliest-registered matching pattern wins,
  and re-setting a rule replaces it. `clearTopicMaxMessageBytes` removes a
  rule. Empty patterns and non-positive-integer sizes throw `RangeError`.
  `publishAtomic` runs the cap in shadow admission (an oversized entry aborts
  the batch with reason `'message-too-big'`), and `publishDelayed`
  fail-fasts on it at schedule time, exactly like schema validation.
- **Bus-level default max message size** (in `src/bus.ts`, via
  `setDefaultMaxMessageBytes(maxBytes, actor = 'system')`, EB-524):
  the admission cap publishes to rule-less topics fall back to — the
  terminal fallback below the exact-topic rule and the earliest-
  registered matching pattern rule (an explicit rule always wins,
  even when it is larger than the default). It is inherited wherever
  admission runs (`publish`, `publishBatch`, `publishAtomic` via the
  shared `fanOut` path, `publishDelayed` at schedule time, and the
  shadow admission behind `previewPublish`) because all three call
  sites resolve through `maxMessageBytesForTopic`. Unlike the
  per-topic payload-size cap (EB-520), this is the first volume gate:
  on a double violation the `'message-too-big'` reason wins over
  `'payload-too-large'`. `null` clears the default back to no cap;
  re-affirming the current default is a silent no-op. There is no
  construction-time option and a restart restores the unset default.
- **Per-topic payload-size cap** (in `src/bus.ts`, via
  `setTopicMaxPayloadBytes(pattern, maxPayloadBytes)`, EB-120): an
  admission gate for oversized payloads positioned after schema validation
  (and after the message-size cap) and before any rate-limit budget is
  touched (backend engineering). A publish whose payload serializes to more
  than `maxPayloadBytes` UTF-8 JSON bytes is rejected before admission —
  the same zero-side-effect semantics as a schema rejection: it consumes
  no sequence number (subscribers see no gap), is never written to the
  durable log, never reaches a queue, and does not burn rate-limit budget;
  `publish` returns 0 for it. The byte measure is `payloadByteSize` — JSON
  UTF-8 bytes, `Uint8Array` binary payloads measured as their wire bytes,
  and payloads with no JSON encoding (`undefined`, functions, circular
  structures, BigInt) measuring 0 bytes and always passing (the compress
  path's passthrough semantics). Rejections share
  `TopicStats.rejectedMessages` (and the global total) with the other
  pre-admission rejections, additionally sum the rejected bytes into
  `TopicStats.payloadRejectedBytes` / `BusStats.payloadRejectedBytes`, and
  surface on `onAdmissionRejected` with reason `'payload-too-large'` (the
  event carries `payloadBytes`, never the payload). The gate applies
  uniformly: `publish`, `publishBatch` (per entry, through the shared
  `fanOut` admission path — a batch envelope never bypasses it),
  `publishAtomic` (any oversized entry rejects the whole batch, surfaced as
  `'payload-too-large'`), `publishDelayed` (fail-fast at schedule time),
  `publishIdempotent`, and `previewPublish` (gate name
  `'max-payload-bytes'`). Rule matching mirrors `setTopicTtl`: an
  exact-topic rule wins over patterns, the earliest-registered matching
  pattern wins (independent matcher cache — never inflates
  `patternCacheSize`), and re-setting a rule replaces it.
  `clearTopicMaxPayloadBytes` removes a rule. When both this cap and
  `setTopicMaxMessageBytes` are configured for a topic, the message-size
  cap is evaluated first. Empty patterns and non-positive-integer sizes
  throw `RangeError`. Unset by default (fully backward compatible).
- **Bus-level default payload-size cap** (in `src/bus.ts`, via
  `setDefaultMaxPayloadBytes(maxPayloadBytes, actor = 'system')`,
  EB-520): the fleet-wide terminal default for the per-topic cap above.
  Publishes to topics with no EB-120 rule are admitted against this
  default instead of having no cap — `1024` bounds every rule-less
  topic with one call, `null` clears it back to no cap. The precedence
  chain is exact-topic rule > earliest-registered matching pattern rule
  > bus default > no cap, so an explicit rule always wins, even when it
  is larger than the default. The default is inherited wherever admission
  runs — `publish`, `publishBatch`, `publishAtomic`, `publishDelayed`
  (at schedule time), and the shadow admission behind `previewPublish` —
  because all four call sites resolve through `maxPayloadBytesForTopic`,
  with the gate order unchanged (after schema validation and the
  message-size cap, before any sequence number or rate-limit budget).
  It also flows into the topic leg of `subscriberPayloadCapFor`, below
  the EB-477 subscriber-side default. A revision only affects publishes
  admitted after it; already-queued or already-admitted messages and
  registered topic rules are untouched. Unlike the EB-477 subscriber-side
  default — which skips an oversized message for one subscriber at
  delivery time — this one rejects the publish at admission time
  (`'payload-too-large'`, no sequence number consumed). `null` clears,
  non-positive-integer values throw `RangeError`, re-affirming the
  current default is a silent no-op, and every real revision is audited
  as `default_max_payload_bytes_revised` (`{ previous, maxPayloadBytes }`).
  `getDefaultMaxPayloadBytes()` returns the live value (`undefined`
  when unset). Live-only: no construction-time option, no config
  snapshot, no persistence across restarts.
- **Per-subscriber payload-size cap** (in `src/bus.ts`, via
  `SubscribeOptions.subscriberMaxPayloadBytes`, EB-208): the consume-side
  complement of the EB-64/EB-120 publish-side caps — protecting slow or
  small-memory subscribers from large payloads. A message whose payload
  exceeds the subscriber's cap is skipped for that subscriber only: never
  queued (no backpressure budget consumed), no throttle / shaping / credit
  budget burned, no ack obligation on reliable subscriptions, never the
  DLQ. The skip is deliberate subscriber-side narrowing (like a content
  filter): the per-topic sequence baseline advances over it, so it never
  counts as a sequence gap, and consumer-group offsets keep the filter-skip
  semantics. The byte measure is the EB-120 yardstick (`payloadByteSize`).
  Default: inherits the topic's EB-120 payload cap resolved for the
  message's topic at delivery time — an explicit value wins; with neither,
  the subscriber has no cap (fully backward compatible). The skip counts
  into `TopicStats.subscriberOversizeDropped` / `BusStats.subscriberOversizeDropped`
  (also rendered as `eventbus_subscriber_oversize_dropped_total` in the
  Prometheus exposition) and fires the topic's EB-200 fingerprint watchers'
  optional `onOversize` callback (error-isolated) with `{ topic,
  subscriberId, payloadBytes, capBytes, capSource }`, linking oversize
  drops into the same per-topic alert channel as structural drift. Applies
  uniformly: live fan-out, durable-log replay (`resumeFromSeq` /
  `resumeFromTime`), and the retained-message snapshot. Non-positive-integer
  values throw `RangeError` at subscribe time.
  Revisable after subscribe (EB-283, via
  `setSubscriberMaxPayloadBytes(subId, bytes | null)`): a subscriber's
  explicit payload cap can be retuned without re-subscribing — but only
  subscriptions that already carry one (the cap is opt-in), so a
  never-set cap, and a cap cleared by an earlier revision, both throw
  `RangeError` until the subscriber opts in again at subscribe time.
  `null` clears back to inheritance of the topic's EB-120 payload cap,
  or to no cap when the topic has none. Only the subscriber field
  moves: `subscriberPayloadCapFor` reads the live field on every
  delivery decision, so the new cap governs from the next delivery
  decision, and already-delivered messages, already-skipped messages,
  the oversize counters, and the per-topic sequence baseline are
  untouched. A revision identical to the current cap is a no-op with
  no audit. It is fail-closed (an unknown subscriber, an unset cap, a
  non-positive-integer cap, or `undefined` — only an explicit `null`
  clears — throws `RangeError` with the live cap and the audit log
  untouched), and every success is audited as
  `subscriber_max_payload_bytes_revised`
  (`{ subscriberMaxPayloadBytes: <number> | null,
  oldSubscriberMaxPayloadBytes: <number> }`). Orthogonal to the queue
  byte budget (EB-282, that revises `queueMaxBytes`, this revises the
  delivery payload cap) and to the topic cap (EB-120, that revises the
  topic cap, this revises the subscriber's explicit cap). (Real-time
  systems: delivery governance.)
- **Bus-level default subscriber payload cap**
  (`setDefaultSubscriberMaxPayloadBytes(bytes | null, actor?)`,
  EB-477): future subscribers that omit `subscriberMaxPayloadBytes`
  fall back to the live bus default — `64` to bound every new
  subscriber's single-message payload fleet-wide with one call,
  `null` to clear back to topic-cap inheritance. The priority chain
  is subscriber-explicit > bus default > topic cap > no cap; the
  stored field is the derived value, so `subscriberPayloadCapFor`
  still reports source `'subscriber'` for a default-derived cap. A
  subscriber keeps the cap it was baked with, and
  `setSubscriberMaxPayloadBytes(subId, null)` now clears to the bus
  default in effect at revision time (topic-cap inheritance when
  unset). There is no construction-time option and the revision is
  live-only (a restart restores the unset default); a revision
  identical to the current default is a no-op with no audit. Audited
  as `default_subscriber_max_payload_bytes_revised`
  (`{ previous, subscriberMaxPayloadBytes }`). (Real-time systems:
  delivery governance.)
- **Per-topic sensitive-field redaction** (in `src/bus.ts`, via
  `setTopicRedaction(pattern, fields)`): admission-time masking of
  sensitive payload fields for PII/secret hygiene (backend/real-time
  systems). Each registered field path is a dot-separated object path
  (e.g. `"user.email"`, `"payment.card.number"`); every admitted publish
  to a matching topic has those fields replaced with `"***"` **before**
  schema validation — so validators, the size cap, the rate limiter,
  compression, the bridge mirror, the durable log, and fan-out all see
  only the redacted bytes. The original values are never persisted and
  can never be resurrected by replay; the caller's payload object is never
  mutated. Redaction is idempotent: a field already holding `"***"` is
  left untouched and uncounted, so a payload crossing a route/bridge hop
  is never double-counted. Array element paths are not supported (arrays
  are opaque to redaction), and non-object payloads pass through untouched
  and uncounted. `getStats()` exposes per-topic and global
  `redactedFields` (fields actually masked). Rule matching mirrors
  `setTopicTtl`: an exact-topic rule wins over patterns, the
  earliest-registered matching pattern wins, and re-setting a rule replaces
  it; `clearTopicRedaction` removes a rule. Unset by default (fully backward
  compatible). Empty patterns, non-array `fields`, and illegal paths (empty,
  non-string, empty segments, or `__proto__`/`constructor`/`prototype`
  segments) throw `RangeError` at registration. `publishAtomic` redacts in
  shadow admission (the schema gate and the commit phase see redacted
  bytes), and `publishDelayed` redacts at schedule time — the persisted
  schedule record is already redacted, so the due-time fan-out does not
  redact again.
- **Publish-side transform middleware chain** (in `src/bus.ts`, via
  `setTopicTransforms(pattern, fns)`): per-topic pluggable transform
  functions for payload normalization, PII scrubbing, and default-field
  completion (real-time/backend systems). Every admitted publish to a
  matching topic runs its payload through the chain in registration order
  — after admission-time redaction and before every admission gate — so
  schema validation, sequence-number assignment, the durable log, and
  compression all see the transformed payload. The chain also runs in the
  `publishAtomic` shadow admission and at `publishDelayed` schedule time;
  the commit/due-time fan-outs are pre-admitted and never re-run it. A
  throwing transform propagates to the publish caller (the schema-validator
  convention) and the publish fails fast with zero side effects: no
  sequence number consumed, nothing written to the durable log, no
  rate-limit budget burned. This is the publish-side counterpart to the
  subscriber-side message projection (EB-144): transforms mutate what is
  stored and delivered, projections only change what one subscriber's
  handler sees. `getStats()` exposes per-topic and global
  `transformCalls`/`transformErrors`. Rule matching mirrors
  `setTopicTtl`: an exact-topic chain wins over patterns, the
  earliest-registered matching pattern wins (independent matcher cache —
  never inflates `patternCacheSize`), and re-setting a pattern replaces
  its chain; `clearTopicTransforms` removes a chain. Unset by default
  (fully backward compatible). Empty patterns, non-array/empty `fns`, and
  non-function elements throw `RangeError` at registration.
- **Unified admission-rejection hook** (in `src/bus.ts`, via
  `EventBusOptions.onAdmissionRejected`): every publish-side admission
  rejection — schema-validation rejections, per-topic message-size
  rejections, per-topic rate-limit sheds,
  idempotency-duplicate suppressions, and `publishAtomic` batch rejections
  (surfaced with the failing entry's gate reason) — fires one
  `AdmissionRejectionEvent { topic, reason, payloadBytes, at }`. `reason`
  (`'acl' | 'schema' | 'message-too-big' | 'rate-limit' | 'duplicate' | 'alias-retired'`) maps onto the stats counters
  (`rejectedMessages` / `rateLimitedMessages` / `duplicateMessages` /
  `aliasRetiredMessages`), so
  hook events reconcile exactly with `getStats()`. The hook fires after the
  counters move, carries the rejected payload's byte size (never the payload
  itself), and is error-isolated — a throwing hook is swallowed so it can
  never disturb the publish path. `setAdmissionRejectedCallback(handler |
  null)` (EB-428) redirects the hook live — any open bus can install one,
  `null` clears it, and every real swap is audited as
  `admission_rejected_callback_revised` (`{ hasCallback, oldHasCallback }`).
  Unset by default (stats counting only — fully backward compatible).
- **Admission dead-letter topics** (in `src/bus.ts`, via
  `setTopicDeadLetterTopic(topicPattern, dlqTopic, { retentionMs })` /
  `clearTopicDeadLetterTopic(topicPattern)`): opt-in dead-lettering for
  admission-phase losses. When a publish to a matching topic is rejected
  at admission — schema validation, per-topic rate-limit shed,
  message-too-big, or ACL deny — or an admitted message expires in a
  subscriber queue before the drain delivers it, the bus fans one
  diagnostic record `{ originalTopic, reason, traceId?, publisherId?,
  payloadBytes, at }` out to the DLQ topic (metadata only, never the
  payload body), consumable via a normal `subscribe` or replay. The
  record bypasses every admission gate through an internal marker and is
  `WeakSet`-marked at creation, so it can never be rejected and
  re-emitted (recursion cut at the source — the EB-57 convention); the
  rule's `retentionMs` gives the DLQ topic an independent retention,
  separate from any `setTopicTtl` rule on the DLQ topic itself. The
  admission-phase `reason` reuses the EB-39 vocabulary verbatim (so it
  reconciles with `onAdmissionRejected` and
  `rejectedMessages`/`rateLimitedMessages`); `'ttl-expired'` reconciles
  with `expiredMessages`. Orthogonal to
  `DeadLetterOptions.diagnosticTopic` (EB-57), which reports
  delivery-phase poison messages. `getStats().admissionDlqEvents` and
  `eventbus_admission_dlq_events_total` count the records. Unset by
  default — fully backward compatible.
- **Broker-level topic ACL** (in `src/bus.ts`, via `EventBusOptions.acl` /
  `setAclRules(rules)`): per-topic publish/subscribe permissions with
  allow/deny decisions on wildcard patterns (`{ pattern: 'admin.**',
  publish: 'deny' }`). Rules are evaluated in registration order — the first
  rule whose pattern matches, with an explicit decision for the action, wins;
  `defaultPolicy` (default `'allow'`) covers everything no rule decides, so a
  bus without ACL behaves exactly as before, while `'deny'` turns the rule
  set into a whitelist. Publish checks match the rule pattern against the
  concrete topic; subscribe checks use overlap semantics (`patternsOverlap`,
  exported): a deny rule covering any part of a subscription's scope denies
  the whole subscription, so a broad pattern cannot slip past a narrow deny.
  Opt-in publisher dimension (EB-165): a rule with `publish: 'allow'` may
  name `publishers: ['svc-a', ...]` — a `publisherId` allowlist (exact
  match) — so only those producers may publish to the matched topics; a
  matched pattern with an unlisted (or anonymous) publisher is denied by
  that rule, without falling through to later rules. Publishes with no
  `publisherId` are anonymous and denied by default under a constrained
  rule (`anonymousPolicy`, default `'deny'` — set `'allow'` to let
  anonymous producers through); a `publish: 'deny'` rule denies every
  publisher regardless of the list. The publisher dimension is publish-side
  only — subscribe decisions ignore it. The ACL is the first admission gate everywhere (`publish`,
  `publishBatch`, `publishAtomic` shadow admission, `publishDelayed`
  fail-fast, and before the `publishIdempotent` dedup gate): an unauthorized
  publish returns 0, consumes no sequence number, never touches the durable
  log, and burns no rate-limit budget — counted in
  `TopicStats.rejectedMessages` (the "rejected" metric), surfaced on
  `onAdmissionRejected` with reason `'acl'`, and audited via
  `EventBusOptions.onAuthzDenied` as `authz_denied`. An unauthorized
  subscribe throws `AclDeniedError` before anything registers (also
  audited — the hook is its only audit channel, since nothing is returned).
  `setAclRules` replaces the rule list with immediate effect — no cached
  verdicts, no restart; `getAclRules` returns a copy. `setAclPolicies({
  defaultPolicy?, anonymousPolicy? })` (EB-424) revises the two policies
  live — the verdict when no rule decides, and the anonymous-publish
  verdict under a publisher-constrained allow rule — also with immediate
  effect; a same-value revision is a no-op, and every real revision is
  audited as `acl_policies_revised` (`{ previous, current }`).
  `setAuthzDeniedCallback(handler | null)` (EB-425) redirects the denial
  hook live — any open bus can install one, `null` clears it, and every
  real swap is audited as `authz_denied_callback_revised`
  (`{ hasCallback, oldHasCallback }`). `getStats().authzDenied`
  counts every denied publish and subscribe — the security-relevant counter
  to alert on. Invalid rules throw `RangeError` at configuration time.
- **Topic aliases with zero-downtime migration** (in `src/bus.ts`, via
  `setTopicAlias(oldTopic, newTopic, { ttlMs })`): rename a topic without
  dropping a single consumer. While the alias is live, publishes to
  `oldTopic` resolve to `newTopic` *before every other admission gate*
  (ACL, schema, rate-limit, TTL, compression, the durable log and the
  per-topic sequence all key off the resolved topic) — producers still
  writing the old name are transparently redirected — and fan-out to
  `newTopic` additionally reaches subscribers of `oldTopic` (the dual-write
  window), so consumers still on the old name keep flowing. The mirror is
  one fan-out pass testing the resolved topic and the aliased old topics
  together: a subscriber matching via old and new patterns is still visited
  exactly once — the admitted message keeps a single `(topic, seq)` identity
  and is never double-delivered. Alias chains (`a → b → c`) forward through
  the whole live chain; a registration that would close a cycle (or a
  self-alias) throws `RangeError`. With `ttlMs` the alias retires that many
  milliseconds after registration: the old topic becomes read-only and
  publishes to it are rejected with admission reason `'alias-retired'` — no
  sequence number consumed, counted in `TopicStats.aliasRetiredMessages` /
  `BusStats.aliasRetiredMessages` and surfaced on `onAdmissionRejected`
  like every other admission rejection. Without `ttlMs` the alias never
  expires. Re-registering replaces the alias (and restarts its TTL);
  `clearTopicAlias(oldTopic)` removes it. `getStats().aliases` exposes the
  table (`{ oldTopic, newTopic, expiresAt, expired }`). Durable-log replay
  (`resumeFromSeq` / `resumeFromTime`) attributes records to their
  alias-resolved topic: a new consumer subscribing with the new topic name
  replays history logged under the old name (records keep their logged
  topic and per-topic seq identity — only matching widens), and old-topic
  subscribers replay the mirrored new-topic history. Alias-aware publish
  paths: `publish`, `publishBatch`, `publishIdempotent` (the dedup identity
  is `(resolved topic, messageId)`), `publishAtomic` (shadow admission
  resolves first; a retired old topic aborts the batch with reason
  `'alias-retired'`), and `publishDelayed` (resolved at schedule time).
- **Topic routes** (in `src/bus.ts`, via `setTopicRoute(src, dst,
  { predicate })`): forward every message admitted on `src` to `dst`
  automatically. The forward is a normal `dst` publish — it passes the
  destination's full admission pipeline (broker-level ACL, schema
  validation, rate-limit budget) and consumes the destination's sequence
  number and rate-limit budget, exactly as if a producer had published
  there directly. Identity is preserved across the hop: the forwarded
  message continues the source message's end-to-end trace (same `traceId`),
  keeps its TTL deadline verbatim (routing never resets it — when the
  source message had no deadline, the destination's TTL rules apply
  normally), and carries the application `key` / `messageId` along so
  per-key publish order and subscriber-side dedup keep working across the
  route. The forwarded message is marked `routed`
  (`PublishOptions.routed`), so it never triggers routing again — a route
  chain (`a → b → c`) forwards one hop per message, and registration
  additionally rejects cycles (`a → b` live, then `b → a`, or longer
  chains) and self-routes with `RangeError`. Routes match the
  alias-resolved publish topic, like every other admission gate. An
  optional `predicate(payload, { topic, seq, messageId })` filters which
  messages forward (a throwing predicate propagates to the publish caller,
  like a throwing schema validator). Re-registering a `src` replaces its
  route (and resets its count); `clearTopicRoute(src)` removes it.
  Live revision: `reviseTopicRoutePredicate(src, predicate)` swaps the
  route's predicate in place — `null` clears it back to full forwarding —
  with `dst` and the `forwarded` count untouched and no cycle re-check
  (a predicate cannot change the route graph); an unknown `src` or a
  non-function non-`null` predicate throws `RangeError` with the live
  table untouched, and re-affirming the live predicate is a no-op.
  `getStats().routes` exposes the table (`{ src, dst, predicate,
  forwarded }`), with `forwarded` counting every forward attempt —
  including attempts the destination's admission gates then rejected.
- **Cross-bus forward rules** (in `src/bus.ts`, via `forward(dstBus,
  srcPattern, { dstTopic })`): fan-out across multiple `EventBus`
  instances in the same process. `setTopicRoute` only routes within one
  bus; the EB-51 bridge crosses processes via an external broker —
  forward rules fill the middle: every admitted, non-routed message on
  the source bus whose alias-resolved topic matches `srcPattern` (the
  usual wildcard semantics, `compilePattern`) is additionally offered to
  `dstBus`, on `dstTopic` or the published topic when omitted. The
  forwarded message runs the destination bus's full admission pipeline
  (`receiveForward`, internal use only — not part of the public publish
  API) — ACL, schema, rate-limit, TTL — with destination-side sequence
  numbers and budgets, exactly as if a producer published it there
  directly. Identity is preserved across the hop: the forward continues
  the source message's end-to-end trace (same `traceId`, continued as a
  W3C `traceparent`), keeps its TTL deadline verbatim (a forward never
  resets it — when the source message had no deadline, the destination's
  TTL rules apply normally), and carries the application `key` /
  `messageId` along. The forwarded message is marked `routed`, so it
  never triggers the destination's routes or forwards again — one hop
  per message, no amplification. Registration fails fast before anything
  is mutated: `TypeError` when `dstBus` is not an `EventBus`,
  `RangeError` on a self-forward, an empty/invalid `srcPattern`, an
  empty `dstTopic`, or a registration that would close a forwarding
  cycle — the forward graph is walked bus-level and pattern-agnostic, so
  transitive `A→B→C→A` cycles are caught too. Re-registering an
  identical (`dstBus`, `srcPattern`) rule replaces it (and resets its
  count); `clearForward(dstBus, srcPattern)` removes it.
  `getStats().forwards` exposes the table (`{ srcPattern, dstTopic?,
  forwarded }`) as a snapshot — mutating it does not affect the bus —
  with `forwarded` counting every forward attempt, including attempts the
  destination's admission gates then rejected.
- **Per-topic payload compression** (in `src/bus.ts`, via
  `setTopicCompression(pattern, { thresholdBytes, level })`): opt-in
  `node:zlib` deflate for large payloads — zero new dependencies. A publish
  whose payload serializes to more than `thresholdBytes` UTF-8 JSON bytes is
  deflate-compressed (default level 6, tunable 0–9); smaller payloads pass
  through untouched and never pay deflate CPU. Pipeline order is deliberate
  and documented in `fanOut`: schema validation always sees the *raw*
  payload (validators are written against the application shape), rate-limit
  sheds happen *before* compression (a shed message never pays deflate CPU
  and never touches compression metrics), and the compressed bytes are what
  get written to the durable log and fanned out to subscriber queues. Each
  compressed message carries a bus-internal envelope marker; subscribers
  inflate transparently just before delivery, so handlers always receive the
  original payload. Decompression is gated on a bus-side `WeakSet` of
  messages the publish path actually compressed — not on the marker alone —
  so a user payload that happens to share the envelope's shape is never
  mistaken for a compressed one. Compression is a no-op unless it shrinks
  the payload (an encoding larger than the input is never adopted), and
  payloads with no JSON encoding (`undefined`, functions, circular
  structures, BigInt) pass through untouched. It never changes message
  semantics: no sequence numbers consumed, no TTL deadlines moved, and ACK
  redelivery reuses the once-inflated message. `getStats()` exposes
  per-topic and global `compressedMessages`, `compressedBytesBefore`,
  `compressedBytesAfter`, `compressionRatio` (after/before, < 1 means the
  wire shrank), and `meanCompressionMs` (deflate time, bus clock). Rule
  matching mirrors `setTopicTtl`: an exact-topic rule wins over patterns,
  the earliest-registered matching pattern wins; `clearTopicCompression`
  removes a rule (already-queued messages keep the form they were published
  with). Invalid options throw `RangeError`. Disabled by default.
  - **Pluggable codec** (`codec: 'deflate' | 'brotli'`, EB-194): the
    compression codec is a registry — `deflate` is the default (EB-22
    semantics unchanged), `brotli` is opt-in (`node:zlib`, zero new
    dependencies). `brotliQuality` (0–11, default 4) tunes the
    ratio/CPU trade-off; `level` keeps meaning the deflate level.
    The codec id is stamped on the message envelope and persisted in the
    durable log, so replay inflates with the codec the message was
    compressed with — records written before codec support carry
    `'deflate'` and replay unchanged. A record naming an unknown codec
    fails loudly at replay instead of delivering garbage. Preset
    dictionaries and `autoTrain` stay deflate-only (combining either with
    `codec: 'brotli'` throws `RangeError`). Codec comparison on 2000
    market ticks (mean 142 B serialized), Node v24.20.0 / 2-vCPU AMD EPYC
    9D25 (`node bench/compress-codec.bench.ts`):

    | codec | wire ratio | compress p50 | compress p99 |
    |---|---|---|---|
    | deflate level 6 (default) | 0.908 | 22.4 µs | ~475 µs |
    | brotli quality 0 | 1.028 (expands — the never-adopt-larger guard rejects it on the bus) | 11.3 µs | ~157 µs |
    | brotli quality 4 (bus default) | 0.834 | 24.6 µs | ~300 µs |
    | brotli quality 11 | 0.849 (worse than q4 on small messages, and ~30× the CPU) | 760 µs | ~1854 µs |

    Honest read: on small JSON, brotli q4 beats deflate on ratio at equal
    CPU; quality 11 buys nothing on this shape and costs ~30× CPU, so the
    bus defaults to 4. For larger payloads re-run the bench on your own
    corpus — the trade-off moves with message size.
  - **Preset dictionary** (`dictionary` option): a `Uint8Array` /
    `ArrayBuffer` / `DataView` of up to 32 KiB (zlib's cap) passed as the
    deflate preset dictionary. Pre-seeding the compressor with the topic's
    recurring byte patterns — field names, enum values, venue prefixes —
    makes SMALL JSON messages compressible that deflate alone barely
    shrinks: build it once by concatenating a few hundred representative
    serialized payloads. The bus snapshots the bytes at registration, so
    later caller mutation cannot corrupt inflation; the same bytes inflate,
    carried per live message and resolved from the bus's dictionary
    registry for durable-log replay (the log record stores the dictionary's
    SHA-256 id, not the bytes). Replaying a dictionary-compressed record
    whose dictionary is not registered fails loudly at `subscribe` time
    instead of delivering garbage — re-register the rule with identical
    bytes first. Invalid dictionaries (empty, > 32 KiB, wrong shape) throw
    `RangeError`. Measured on `bench/compress-dict.bench.ts` (2,000
    market-tick messages, mean 142 bytes serialized; 300-sample dictionary
    capped at 32 KiB; Node v24, AMD EPYC 9D25):

    | mode | wire ratio (after/before) | deflate p50 | deflate p99 |
    | ---- | ------------------------- | ----------- | ----------- |
    | no dictionary | 0.909 | ~21µs | ~140–290µs |
    | with dictionary | 0.192 | ~90µs | ~390–940µs |

    The dictionary shrinks the wire ~4.7x further (0.909 → 0.192) and —
    decisively for small messages — compresses all 2,000 samples while
    plain deflate fails the never-adopt-a-larger-encoding guard on the
    least redundant ones. The trade is CPU: dictionary deflate costs ~4x
    the p50 time, so size the threshold for your payload family.
  - **Auto-trained dictionaries** (`autoTrain` option): instead of
    hand-building the dictionary, the bus can derive it from the topic's
    own recent publishes — zero new dependencies. While enabled, every
    admitted publish contributes its serialized payload to a sliding
    sample window (bounded by both `sampleCount` and `sampleMaxBytes`,
    oldest evicted first), and a background training pass re-derives the
    dictionary whenever `retrainEveryMessages` publishes have been sampled
    or every `retrainEveryMs` (default 60s, only when new samples
    arrived). The derivation is a documented trailing-window heuristic —
    the window's samples concatenated, last 32 KiB kept — not a
    coverage-based trainer. Training never runs inline in the publish
    path: it is scheduled on an unref'd timer, publishes admitted while a
    training is pending keep compressing with the old dictionary, and a
    completed training atomically swaps the rule to the new dictionary
    (new SHA-256 `dictId`, version incremented) while old dictionaries
    stay registered — durable-log replay fail-closed semantics are
    unchanged, and each log record keeps carrying the `dictId` in force
    when it was written. Sampling costs one serialization per publish on
    auto-trained topics; `getStats()` exposes per-topic `autoTrain`
    (`version`, `dictionaryId`, `lastTrainedAt`, `sampledMessages`,
    `sampledBytes`). `clearTopicCompression` (or replacing the rule)
    retires the trainer — queued trainings are dropped and timers
    cleared. Retuning a live trainer without losing its samples is a
    separate call, `setCompressionAutoTrain(pattern, patch)`: it revises
    the five auto-train parameters in place (`sampleCount`,
    `sampleMaxBytes`, `retrainEveryMessages`, `retrainEveryMs`,
    `onTrained` — only the fields provided move, a trigger given as
    `null` clears that trigger, `onTrained` can only be replaced, never
    cleared), while the trainer instance, sample window, counters,
    `version`, `dictionaryId`, `lastTrainedAt`, and the compression rule
    itself all survive. Tightening the window bounds prunes at once
    (oldest first, newest sample always kept); lowering
    `retrainEveryMessages` trains on the next sample once the count is
    reached; `retrainEveryMs` re-arms the cadence timer only when its
    value actually changed. A `null` patch retires the trainer entirely
    (revising again is refused until `setTopicCompression` opts the rule
    back in). An identical revision is a no-op; an illegal value throws
    `RangeError` with everything untouched. Every revision is audited
    as `compression_auto_train_revised` (`{ topicPattern, autoTrain,
    oldAutoTrain }` — `autoTrain` is `null` on retirement, the callback
    recorded only as `'set'`). A bus-level default,
    `setDefaultAutoTrain(patch, actor = 'system')`, fills in
    parameters a future rule omits when it opts into `autoTrain` —
    `sampleCount`, `sampleMaxBytes`, either trigger, `onTrained` —
    field by field, an explicit rule value always winning, and the
    merged rule still goes through the same validation and trigger
    rule; `null` clears the default, an identical revision is a
    no-op, and every revision is audited as
    `default_auto_train_revised` (`{ previous, autoTrain }`, the
    callback recorded only as `'set'`). The default only completes a
    rule that already opted in — a rule without `autoTrain` never
    gains a trainer from it, and `setCompressionAutoTrain` never
    consults it. Like the bus's other live defaults it is runtime
    state, never in a config snapshot, and does not survive a restart.
    In short: `setTopicCompression` replaces
    the rule and retires its trainer (samples dropped, training restarts
    from an empty corpus); `setCompressionAutoTrain` retunes the live
    trainer and keeps everything it has learned. Invalid options throw
    `RangeError`; an `onTrained` callback
    fires after each completed training (a throwing callback is
    swallowed). Disabled by default. Measured on
    `bench/dict-train.bench.ts` (2,000 market-tick messages, mean 142
    bytes serialized; dictionary auto-trained from the first 300 samples,
    32 KiB cap, then applied to the full corpus including 1,700 unseen
    messages; Node v24.20.0, AMD EPYC 9D25):

    | mode | wire ratio (after/before) | deflate p50 | deflate p99 |
    | ---- | ------------------------- | ----------- | ----------- |
    | no dictionary | 0.909 | ~20µs | ~160µs |
    | auto-trained dictionary | 0.192 | ~89µs | ~380µs |

    The auto-trained dictionary matches the hand-built one (0.192 in both
    benches) — the trailing-window heuristic captures this payload
    family's recurring patterns as well as manual curation. Derivation
    itself took 0.11ms, one-time, off the publish path. Same CPU trade as
    above: dictionary deflate costs ~4x the p50 time.
- **Per-topic HMAC message signing** (in `src/signing.ts`, opt-in via
  `setTopicSigningKey(pattern, { keys: [{ kid, secret }], graceMs })`):
  publish-side authenticity with zero new dependencies (`node:crypto`
  only). Every admitted publish to a matching topic is signed with
  HMAC-SHA256 over `(topic, seq, wire bytes)` — the wire bytes are the
  post-compression form, so a compressed envelope's signature covers the
  ciphertext — and the `{kid, sig}` rides the `BusMessage` envelope, the
  durable log, and the bridge mirror. Subscribers opt into verification
  with `subscribe(..., { verifySignature: true })`: the envelope is
  checked before any content processing (before inflation for compressed
  messages), and a failed check drops the message — never queued, never
  delivered — counted in per-topic and global `signatureFailures` with a
  `signature_verification_failed` audit event. Fail-closed: a topic with
  no signing rule, or a message carrying no signature, never verifies.
  Keys rotate without a verification outage: `keys` lists them
  newest-first, the newest signs, and retired keys keep verifying inside
  `graceMs` (inclusive, the WR-20 convention); re-setting the rule stamps
  rotation automatically. Rule matching mirrors `setTopicTtl`: an
  exact-topic rule wins over patterns, the earliest-registered matching
  pattern wins; `clearTopicSigningKey` removes a rule. Invalid options
  throw `RangeError`. Disabled by default: a non-verifying subscriber pays
  a single boolean check per delivery. Cross-bus semantics: a bridge hop
  is a new admission — the destination verifies the source signature
  against its own signing rules for the topic (rejecting the envelope as
  `signature-verification-failed` when the check fails) and re-signs under
  its own rules; signatures are per-bus, never trusted across the hop.
  See "Message signing (HMAC)" below.
- **Per-publisher identity signing** (in `src/signing.ts`, opt-in via
  `setPublisherSigningKey(publisherId, { keys: [{ kid, secret }], graceMs })`,
  EB-97): binds a message to the identity that published it. Every
  admitted publish carrying a `publisherId` with a registered key set is
  signed with HMAC-SHA256 over
  `(topic, seq, publisherId, wire bytes)` — every field NUL-separated so
  no two triples share a base — orthogonal to the per-topic signature
  above: a message can carry both, integrity (topic key) and identity
  (publisher key) independently. The `{kid, sig}` rides the `BusMessage`
  envelope (`publisherSignature`), the durable log, replay, and the
  retained snapshot. Subscribers opt into verification with
  `subscribe(..., { verifyPublisher: true })`: the envelope is checked
  before any content processing, and a failed check drops the message —
  never queued, never delivered — counted in per-topic and global
  `signatureFailures` with a `signature_verification_failed` audit event
  (`detail.kind: 'publisher'`). Fail-closed: a message with no
  `publisherId`, or from a publisher with no registered key set, never
  verifies — an impersonated identity is dropped, not delivered. Key
  rotation follows the WR-20/EB-84 convention verbatim (newest signs,
  retired keys verify inside `graceMs`, re-setting stamps rotation
  monotonically); `clearPublisherSigningKey` removes a key set. Ordering
  note: sensitive-field redaction (`setTopicRedaction`, EB-68) runs at
  admission, BEFORE signing at fan-out — both signatures cover the
  redacted wire bytes, so redaction never breaks verification. Cross-bus
  semantics: a bridge hop is a new admission — the destination re-admits
  and re-signs under its own publisher keys; signatures are per-bus.
  Disabled by default: a non-verifying subscriber pays a single boolean
  check per delivery.
- **Subscriber output rate shaping** (in `src/bus.ts`, opt-in via
  `subscribe(..., { deliveryShaping: true })`): delivery-side pacing for a
  slow downstream consumer. A per-subscriber token bucket caps deliveries at
  `messagesPerSec` (default 100, `burst` defaulting to one second of budget);
  messages over budget stay queued — in FIFO order, never dropped — and are
  delivered on later flush rounds as the bucket refills, so delivery is
  smoothed to the downstream's pace instead of arriving in bursts. Unlike
  adaptive publish-side `throttle` (which sheds), shaping never drops: the
  backlog accumulates under the subscriber's normal backpressure policy, so
  size the queue for the expected backlog — a full queue still applies its
  drop policy. Shaping does not extend TTL: a message whose deadline passes
  while it waits is dropped as expired, and paced delivery produces no
  sequence gaps. A re-flush timer (unref'd, derived from the bus clock) keeps
  draining the backlog when no new publishes arrive; `getStats()` reports
  actively-shaped subscribers via `shapedSubscribers`. Invalid options throw
  `RangeError` from `subscribe`. Disabled by default.
  Revisable after subscribe (EB-266, via
  `setDeliveryShaping(subId, opts | null)`): a shaped subscriber's rate
  can be changed without re-subscribing — the drain reads the live
  bucket, so the new rate paces the next flush round. The revision is
  partial (a field left out keeps its value; the burst is never
  silently recomputed from a new rate), and only the rate moves:
  queued messages stay queued in order and the in-flight count is
  untouched. The bucket keeps its stored budget across the change
  (banked tokens are refilled at the old rate up to now, then capped
  at the new burst — a raised burst does not refill the bucket to
  full, and the new rate applies from the next refill), and `null`
  clears the shaping back to unshaped delivery. It is fail-closed (an
  unknown subscriber, a subscriber that never opted into shaping, a
  non-object value, or a non-finite / <= 0 rate or burst throws
  `RangeError` with the live rate, budget, and audit log untouched;
  `undefined` is not a clear, only `null` is, and a revision after a
  clear is refused until the subscriber opts in again at subscribe
  time), and every success is audited as `delivery_shaping_revised`
  (`{ deliveryShaping: { messagesPerSec, burst } | null,
  oldDeliveryShaping: { messagesPerSec, burst } }`). (Real-time
  systems: delivery governance.)
  Bus-level default (EB-484, via
  `setDefaultDeliveryShaping(opts | null, actor = 'system')`): the
  `messagesPerSec` / `burst` a new subscriber falls back to when it
  opts into `deliveryShaping` but omits a field — the priority chain
  is subscriber-explicit > bus default > 100 / one second's budget,
  so `setDefaultDeliveryShaping({ messagesPerSec: 50 })` paces every
  later opt-in subscriber at 50/s with a 50-message burst unless it
  sets its own rate, and `null` clears the default back to 100 / one
  second's budget. The default never enables shaping: a subscriber
  that does not opt into `deliveryShaping` is untouched by it, and a
  revision never moves an already-subscribed rate, burst, or bucket
  budget. `setDeliveryShaping` keeps its own semantics — a partial
  revision still takes the live value (the burst is never recomputed
  from a new rate), `null` still clears to unshaped delivery without
  the default re-applying, and a revision after a clear is still
  refused. Every success is audited as
  `default_delivery_shaping_revised`
  (`{ previous, deliveryShaping }`, `null` when the default is
  unset). There is no construction-time option and the revision is
  live-only.
- **Subscriber slow-start** (in `src/slowstart.ts`, opt-in via
  `subscribe(..., { slowStart: true })`): cold-start protection for a fresh
  subscription. After the subscription is created, delivery is paced by a
  ramping gate — the allowed rate climbs from `initialPerSec` (default 10)
  up to the subscriber's full speed over `rampMs` (default 1000ms),
  `'linear'` interpolating the rate and `'exponential'` growing it
  geometrically, so a new downstream is never flooded before it has warmed
  up. When `deliveryShaping` is configured the ramp targets its cap;
  without shaping the ramp has no finite ceiling and opens fully when the
  window elapses. Once the ramp completes the gate is dropped — zero
  overhead afterwards. Composes orthogonally with `deliveryShaping` and
  `maxInflight` (a message is delivered only when every enabled gate allows
  it); messages held back stay queued in FIFO order, never dropped, and a
  re-flush timer (unref'd, derived from the bus clock) keeps draining the
  backlog when no new publishes arrive. `getStats().rampingSubscribers`
  counts subscriptions still ramping. Invalid options throw `RangeError`
  from `subscribe`; cannot be combined with `shadow`. Disabled by default.
  Revisable after subscribe (EB-332, via
  `setSlowStart(subId, opts | null)`): a slow-starting subscriber's ramp
  can be retuned without re-subscribing — a non-null revision replaces
  the live gate with a fresh one built from the new options, so the
  subscriber re-ramps from the revision moment (a gate whose window
  already elapsed but is still attached re-ramps the same way), with
  the target read live (the subscriber's `deliveryShaping` cap when
  configured, full speed otherwise). The revision is a full
  replacement: a field left out takes the documented default
  (`initialPerSec` 10, `rampMs` 1000, `strategy` `'linear'`), `true`
  takes all defaults, and a revision identical to the current gate's
  parameters is a no-op with no audit. A revision that would build no
  gate (`initialPerSec` at or above the live target) is a documented
  no-op that leaves the live gate alone, and `null` clears the gate
  back to full speed at once. It is fail-closed (an unknown subscriber,
  a subscriber that never opted into slow-start — or whose completed
  gate a drain already dropped — a non-object / non-boolean value, or
  an illegal rate, window, or strategy throws `RangeError` with the
  live gate, its timer, and the audit log untouched; `undefined` and
  `false` are not a clear, only `null` is. A clear is no longer
  terminal (EB-541): a later call with `true` or an object installs a
  fresh gate on a subscriber that never opted in — or whose gate was
  cleared or dropped — resolving exactly like a subscribe-time opt-in
  (explicit fields > live bus default > 10 / 1000 / `'linear'`),
  re-ramping from the enable moment with the target read live, and
  `null` on a subscriber with no gate is a silent no-op; an enable
  that would build no gate (`initialPerSec` at or above the live
  target) is a documented no-op that leaves the subscriber
  unconfigured), and every success is audited as `slow_start_revised`
  (`{ slowStart: { initialPerSec, rampMs, strategy } | null,
  oldSlowStart: { initialPerSec, rampMs, strategy } | null }`,
  `null` for `oldSlowStart` on an enable). (Real-time
  systems: delivery governance.)
  Bus-level default (EB-486, via
  `setDefaultSlowStart(opts | null, actor = 'system')`): the
  `initialPerSec` / `rampMs` / `strategy` a new subscriber falls back
  to when it opts into `slowStart` but omits a field — the priority
  chain is subscriber-explicit > bus default > 10 / 1000 /
  `'linear'`, so `setDefaultSlowStart({ initialPerSec: 2,
  rampMs: 5000 })` ramps every later opt-in subscriber from 2/s over
  5s unless it sets its own fields, and `null` clears the default
  back to 10 / 1000 / `'linear'`. The default never enables
  slow-start: a subscriber that does not opt into `slowStart` is
  untouched by it, and a revision never moves an already-subscribed
  ramp or its armed re-flush timer. `setSlowStart` keeps its own
  semantics — a partial revision still takes the documented default
  for an omitted field, `null` still clears to full speed without
  the default re-applying, and a revision after a clear now re-enables
  (EB-541) — the enable resolves omitted fields against the bus
  default, unlike a revision. The ramp target follows the effective shaping cap at
  subscribe time, and the headless-room rule is unchanged: when the
  resolved `initialPerSec` is already at or above the finite target
  no gate is built. Every success is audited as
  `default_slow_start_revised`
  (`{ previous, slowStart }`, `null` when the default is unset).
  There is no construction-time option and the revision is
  live-only.
- **Per-subscriber sliding-window delivery rate limit** (in
  `src/ratewindow.ts`, opt-in via
  `subscribe(..., { rateLimit: { maxMessages, perWindowMs } })`): a hard
  delivery ceiling for a downstream with a strict quota. At most
  `maxMessages` deliveries per rolling `perWindowMs` window — the window is
  exact, not a token bucket: a delivery counts for a full `perWindowMs`
  after it happens (a delivery exactly `perWindowMs` old still counts, one
  millisecond older does not), so there is no gradual refill and two quick
  deliveries block the window for its whole width. Messages over budget stay
  queued — in FIFO order, never dropped, never counted as sequence gaps —
  and are delivered on later flush rounds as the window slides, so the
  backlog drains even when no new publishes arrive. Composes with
  delivery-side shaping: shaping paces each flush round first (smoothing
  bursts), then the window enforces the hard cap — a message is delivered
  only when both allow it; it also composes with batch delivery (the window
  bounds batch collection, with pending messages reserving budget until
  hand-off), reliable subscriptions, TTL expiry (an expired waiter is
  dropped without consuming window budget), content filters (filtered
  messages never reach the window), and health probing (a degraded
  subscriber consumes nothing while paused). A re-flush timer (unref'd,
  derived from the bus clock, cleared on unsubscribe) fires when the oldest
  delivery slides out of the window; `getStats()` exposes the per-subscriber
  backlog held back by the window via `rateLimitedWaiting`. `maxMessages`
  must be an integer >= 1 and `perWindowMs` a positive finite number of
  milliseconds — invalid values throw `RangeError` from `subscribe`.
  Revisable after subscribe (EB-271, via
  `setRateLimit(subId, opts | null)`): a rate-limited subscriber's
  ceiling can be retuned without re-subscribing — only the limiter
  instance is replaced (the state object is retained, so an
  already-armed re-flush timer stays valid), and the window starts
  fresh: tightening never retroactively blocks what was already
  delivered, and loosening admits held messages up to the new max on
  the next flush. The revision must be complete (both bounds
  required, no partial revision), and passing the current values
  still resets the window. `null` clears the limit back to unlimited
  after cancelling the armed re-flush timer, and a revision after a
  clear is refused until the subscriber opts in again at subscribe
  time. It is fail-closed (an unknown subscriber, a subscriber that
  never opted into a limit, or an illegal bound throws `RangeError`
  with the live limiter and audit log untouched; `undefined` is not a
  clear, only `null` is), and every success is audited as
  `rate_limit_revised` (`{ rateLimit: { maxMessages, perWindowMs } |
  null, oldRateLimit: { maxMessages, perWindowMs } }`). (Real-time
  systems: delivery governance.)
  Bus-level default (EB-487, via
  `setDefaultRateLimit(opts | null, actor = 'system')`): the
  `maxMessages` / `perWindowMs` a new subscriber falls back to when
  it opts into `rateLimit` but omits a field — the priority chain is
  subscriber-explicit > bus default > required (no documented
  fallback), so `setDefaultRateLimit({ maxMessages: 2,
  perWindowMs: 1000 })` caps every later opt-in subscriber at 2
  deliveries per rolling second unless it sets its own fields, and
  `{}` opts in and takes both default fields, while `null` clears
  the default back to both fields required. The default never
  enables rate limiting: a subscriber that does not opt into
  `rateLimit` is untouched by it, and a revision never moves an
  already-subscribed window's bounds or counts or its armed re-flush
  timer. `setRateLimit` keeps its own semantics — a revision still
  requires a complete object, `null` still clears to unlimited
  without the default re-applying, and a revision after a clear is
  still refused. Every success is audited as
  `default_rate_limit_revised`
  (`{ previous, rateLimit }`, `null` when the default is unset).
  There is no construction-time option and the revision is
  live-only.
  Disabled by default.
- **Per-subscriber max in-flight deliveries** (in `src/bus.ts`, opt-in via
  `subscribe(..., { maxInflight: N })`): caps how many handler invocations
  may be unsettled at once per subscriber. At the cap the drain stops
  pulling new messages — they wait queued in FIFO order, never dropped —
  and pulls more once a handler settles. For reliable subscriptions a
  delivery settles on `ack()`, `nack()`, or the ack timeout (all three
  release through the tracker's single settle path); for plain
  subscriptions the invocation settles when the handler returns, or when a
  returned promise settles. Composes orthogonally with delivery-side
  shaping (shaping paces the round, the cap bounds unsettled invocations).
  `getStats()` exposes per-subscriber usage via `inFlightUsage`. Must be an
  integer >= 1 — anything else throws `RangeError` from `subscribe`, as do
  combinations with `batch` or `shadow`. Disabled by default.
  Revisable after subscribe (EB-264, via
  `setMaxInflight(subId, max | null)`): a subscriber's cap
  can be changed without re-subscribing — the drain reads the
  live cap, so queued messages become admittable on the next
  flush, and `null` clears the cap back to unlimited. On a
  subscriber that never opted into a cap, a number installs one
  live (EB-537): the count starts at 0 — only invocations
  admitted after the enable hold a slot, so pre-enable executing
  or unacked ones are not counted (a reliable pre-enable settle
  clamps the count at 0); `null` there is a silent no-op with no
  audit, and a batch subscriber refuses the enable. Only the cap
  moves: the live in-flight count is untouched (a lowered cap
  never evicts an invocation already unsettled), and the
  subscribe-time delivery-concurrency cap keeps its value even
  when it defaulted from `maxInflight`. It is fail-closed (an
  unknown subscriber or a non-integer / < 1 value throws
  `RangeError` with the live cap and the audit log untouched;
  `undefined` is not a clear, only `null` is), and every success
  is audited as `max_inflight_revised`
  (`{ maxInflight, oldMaxInflight }`, `null` for a clear and
  `null` for `oldMaxInflight` on an enable). Bus-level default (EB-466, via
  `setDefaultMaxInFlight(max | null)`): future subscribers that
  omit `maxInflight` take the live bus default instead of running
  uncapped — `null` clears it back to unset. An explicit value
  always wins, a subscriber keeps the cap it was baked with (a
  later revision never moves a live cap), and the default also
  feeds the EB-159 concurrency default, so a default-derived cap
  doubles as the concurrency default unless `maxConcurrentDeliveries`
  is given explicitly. Audited as `default_max_inflight_revised`
  (`{ previous, maxInflight }`, `null` when unset).
- **Per-subscriber handler-concurrency cap** (in `src/bus.ts`, via
  `subscribe(..., { maxConcurrentDeliveries: N })`, EB-159): caps how many
  handler invocations may *execute* at once per subscriber. Defaults to 1 —
  strict serial execution, so even async handlers run one at a time in
  publish order and per-subscriber message order is preserved exactly. Set
  higher to let keyless messages' handlers overlap: a message whose handler
  is still executing holds its slot until the invocation settles (a returned
  promise settles it; otherwise the synchronous return does), and the drain
  holds later messages queued in FIFO order — never dropped — until a slot
  frees. Keyed messages serialize per key on top of the cap: a message with
  key `k` is not dispatched while any invocation for the same
  `(subscriber, k)` is still executing, so same-key order holds even when
  the cap admits parallelism. The cap bounds handler *execution*, not
  outstanding at-least-once state: for reliable subscriptions the slot
  releases when the at-least-once wrapper returns (after invoking the user
  handler), not when the delivery is acked — an unacked delivery never
  blocks the next dispatch. Composes orthogonally with `maxInflight` (which
  caps unsettled invocations), delivery-side shaping, health probing,
  reliable ACK handling, and delivery-latency sampling.
  `getStats()` exposes per-subscriber usage via `deliveryConcurrency`.
  When `maxInflight` is set without this option, the concurrency cap
  defaults to `maxInflight` instead of 1 — an explicit parallelism opt-in
  is never silently neutered by the new default; an explicit value here
  always wins. Bus-level default (EB-482, via
  `setDefaultMaxConcurrentDeliveries(max | null)`): future subscribers
  that omit `maxConcurrentDeliveries` take the live bus default instead
  of the `maxInflight`-derived value — `null` clears it back to unset.
  An explicit value always wins, the bus default beats the `maxInflight`
  fallback, a subscriber keeps the cap it was baked with (a later
  revision never moves a live cap), and `setDeliveryConcurrency(subId,
  null)` now restores to the bus default in effect at revision time.
  Audited as `default_max_concurrent_deliveries_revised`
  (`{ previous, maxConcurrentDeliveries }`, `null` when unset).
  Must be an integer >= 1 — anything else throws `RangeError` from
  `subscribe`. Revisable after subscribe (EB-277, via
  `setDeliveryConcurrency(subId, max | null)`): the cap is always armed
  (default 1), so unlike the EB-263–EB-276 precedents there is no
  only-if-already-set gate — a subscription that never set the option
  explicitly can still be revised. Only `state.max` moves, in place, so
  `inFlight` and `keysInFlight` are untouched: lowering never revokes an
  in-flight call, raising is picked up immediately because
  `tryAcquireDeliverySlot` reads the live max (plus a scheduled flush so
  queued callers are admitted), and same-key ordering is unchanged. A
  revision identical to the current cap is a no-op with no audit.
  `null` restores the parse-chain default (the current `maxInflight`
  cap, otherwise 1). It is fail-closed (an unknown subscriber, an
  `undefined` value — only an explicit `null` restores the default — or
  a non-integer / < 1 cap throws `RangeError` with the live cap, the
  live counts, and the audit log untouched), and every success is
  audited as `delivery_concurrency_revised`
  (`{ deliveryConcurrency, oldDeliveryConcurrency }`). Orthogonal to
  `setMaxInflight` (that caps the unsettled window, this caps handler
  execution parallelism).
- **Per-subscriber delivery-latency sampling** (in `src/latency.ts`, opt-in
  via `subscribe(..., { deliveryLatency: true })`): measures each delivered
  message's queue dwell — from enqueue into the subscriber's queue to the
  handler hand-off (handler processing time excluded, so a high p99 means
  the subscriber is starved behind its own backlog, not that its handler is
  slow). One sample per delivery (redeliveries sample again); messages that
  never reach a handler (drops, TTL expiries, throttle sheds, filter skips)
  are never sampled. The clock is the bus's injected clock, so tests drive
  deterministic latencies. Each tracked subscriber keeps a bounded rolling
  window (default 1024 samples, `windowSize` tunable); `getStats()` exposes
  `deliveryLatency` (per-subscriber p50/p95/p99 nearest-rank + min/max/mean)
  and `slowestSubscribers` (top 5 by p99 — the first place to look when
  end-to-end lag grows). `src/metrics.ts` renders
  `eventbus_delivery_latency_ms{quantile="0.5"|"0.95"|"0.99",subscriber,pattern}`
  and `eventbus_delivery_latency_samples{subscriber,pattern}` gauges (four
  series per tracked subscriber; untracked subscribers add none). Invalid
  options throw `RangeError` from `subscribe`. Revisable after subscribe
  (EB-276, via `setDeliveryLatency(subId, opts | null)`): a sampled
  subscriber's window size can be retuned without re-subscribing — only
  the bound moves, in place via `DeliveryLatencyTracker.resize`, so
  shrinking evicts only the oldest samples (the sample array itself is
  never replaced and the sum is decremented in sync, keeping the mean
  exact), widening evicts nothing, and the enqueue clocks of in-flight
  messages are untouched (their dwell is still measured from the original
  enqueue). The new window applies from the next sample and summary. A
  revision identical to the current window is a no-op with no audit.
  `null` clears sampling entirely, and a revision after a clear is refused
  until the subscriber opts in again at subscribe time. It is fail-closed
  (an unknown subscriber, a subscriber that never opted into sampling, or
  an illegal window size throws `RangeError` with the live window,
  samples, enqueue clocks, and audit log untouched; `undefined` is not a
  clear, only `null` is), and every success is audited as
  `delivery_latency_revised`
  (`{ deliveryLatency: { windowSize } | null, oldDeliveryLatency:
  { windowSize } }`). Disabled by default.
  Bus-level default window (EB-491, via
  `setDefaultDeliveryLatency(opts | null, actor = 'system')` +
  `getDefaultDeliveryLatency()`): the `windowSize` future opt-in
  subscribers fall back to when they omit it — `{ windowSize: 3 }` to
  cap every new sampler's window at 3 with one call, `null` to clear
  back to no default. The resolution chain is subscriber-explicit >
  bus default > 1024, and the default never enables sampling: a
  subscriber that does not opt into `deliveryLatency` gets no tracker.
  The revision only affects subscribers that join after it; an
  already-subscribed sampler keeps the window it was baked with and
  its recorded samples, and `setDeliveryLatency` still retunes one
  sampler at a time without touching the bus default. Out of the box
  there is no default (omitting `windowSize` means 1024, as before);
  there is no construction-time option, the default never enters a
  config snapshot, and a restart restores the unset default.
- **t-digest quantile sketch** (in `src/tdigest.ts`, `TDigest`, EB-199):
  zero-dependency streaming quantile estimator for high-cardinality
  latency measurement. Where `DeliveryLatencyTracker` keeps an exact
  per-subscriber window and sorts it for every nearest-rank percentile,
  `TDigest` keeps a small set of centroids (mean + count) whose size stays
  bounded by the compression parameter `delta` (default 100) no matter how
  many samples are added, and estimates quantiles by interpolation. The two
  are orthogonal: `latency.ts` is the *window* (which samples are kept),
  this module is the *estimator* (how quantiles are computed) — use it
  anywhere a per-(topic, subscriber) p50/p95/p99 must not grow memory with
  the sample count. Classic Dunning t-digest with the K_1 scale function
  (greedy single-pass compression, `4*n*q*(1-q)/delta` centroid bound),
  deterministic for a given insert sequence, clock-free (it only ever sees
  already-computed deltas). Measured error vs exact sorting on 20k
  right-skewed latency samples (`node --test test/tdigest.test.ts`):
  p50 0.05%, p95 0.17%, p99 0.27% relative error at 485 centroids (pinned
  <1% in tests); 200k samples stay under 800 centroids. Invalid `q`,
  non-finite values, and non-positive weights throw `RangeError`.
  Both knobs are live-tunable (EB-392): `td.retune({ compression?,
  bufferSize? })` moves only the fields provided — a compression-only
  revision keeps the live `bufferSize` (it is *not* recomputed from the
  new compression's construction default) — and `td.current()` reads the
  live values. Validation reuses the construction-time rule, so an
  illegal value throws `RangeError` with the live tuning untouched, and
  a same-value (or empty) patch is a silent no-op. The new `bufferSize`
  governs from the next `add()`, the new `compression` from the next
  compression pass; the centroids already held are never split apart or
  rebuilt by the retune itself, and no sample is dropped. There is no
  bus-level wiring: `TDigest` is a standalone class, so retune is a
  class-level API with no `setX` method or audit event on the bus.
- **Per-subscriber end-to-end ack-latency SLO tracking** (in
  `src/acklatency.ts`, opt-in via
  `subscribeReliable(..., { ackLatency: true })`): measures each reliably
  delivered message's full accepted→ack round trip — from the moment the
  message is accepted into the subscriber's queue to the moment its
  delivery's `ack()` finishes. Where delivery-latency sampling records the
  enqueue→handler-hand-off queue dwell (handler time excluded), this
  includes handler processing and consumer think time: the round trip the
  producer's SLO actually depends on. `nack()` and ack-timeout redeliveries
  restart the accepted clock, but each message still contributes exactly
  one sample — repeated deliveries never sample twice, and acking a stale
  delivery handle records nothing. Each `Delivery` carries the bus-clock
  `acceptedAtMs` stamp of its hand-off. `getStats()` exposes `ackLatency`
  (per-subscriber p50/p95/p99 nearest-rank + min/max/mean over a bounded
  rolling window, default 1024, plus `withinSlo` / `sloAttainment` against
  `ackSloMs`, default 30000ms); `src/metrics.ts` renders
  `eventbus_ack_latency_ms{quantile="0.5"|"0.95"|"0.99",subscriber,pattern}`
  and `eventbus_ack_latency_samples{subscriber,pattern}` gauges (four
  series per tracked subscriber). An over-budget ack fires `onAckSloMiss`
  synchronously with the sample, the SLO, and the subscriber's identity.
  Invalid options throw `RangeError` from `subscribe`. Disabled by
  default.
  Revisable after subscribe (EB-279, via
  `setAckLatency(subId, opts | null)`): an ack-latency-enabled
  subscriber's window, SLO, and miss callback can be retuned without
  re-subscribing — the revision is partial (a field left out keeps its
  value), and only those three parameters move, in place: the tracker
  instance is never replaced, so the per-message accept clocks and the
  already-recorded samples are untouched, shrinking the window evicts
  only the oldest samples (via `AckLatencyTracker.resize`), widening
  restores nothing, retuning the SLO re-scores the retained samples
  (via `AckLatencyTracker.retune`), and a replaced callback keeps the
  same `subscriberId` / `pattern` context. The new parameters apply
  from the next accepted enqueue and the next ack sample. A revision
  identical to the current parameters is a no-op with no audit.
  `null` clears sampling entirely, and a revision after a clear is
  refused until the subscriber opts in again at subscribe time. It is
  fail-closed (an unknown subscriber, a subscriber that never opted
  into sampling, or an illegal merged value throws `RangeError` with
  the live parameters, samples, clocks, and audit log untouched;
  `undefined` is not a clear, only `null` is), and every success is
  audited as `ack_latency_revised` (`{ ackLatency: { windowSize,
  ackSloMs, onAckSloMiss: 'set'? } | null, oldAckLatency: { ... } }`,
  the callback recorded by presence only). Orthogonal to
  `setDeliveryLatency` (EB-276, that revises the enqueue→hand-off
  queue-dwell sampling, this revises the accepted→ack full-round-trip
  sampling) and to the sampling mechanism itself (EB-40, that sets it
  at subscribe time, this revises it).
  Bus-level default SLO (EB-479, via
  `setDefaultAckSloMs(ms | null, actor = 'system')` +
  `getDefaultAckSloMs()`): the `ackSloMs` future ack-latency-enabled
  subscribers fall back to when they omit their own — `100` to score
  every new sampler's `withinSlo` / `sloAttainment` and
  `onAckSloMiss` against one fleet-wide budget with one call, `null`
  to clear back to no default. The resolution chain is
  subscriber-explicit > bus default > 30000ms, and the default never
  enables sampling: a subscriber that does not opt into `ackLatency`
  gets no tracker, and the default never triggers the
  `ackSloMs/onAckSloMiss require ackLatency` gate. The revision only
  affects subscribers that join after it; an already-subscribed
  sampler keeps the SLO it was baked with and its recorded samples,
  and `setAckLatency` still retunes one sampler at a time without
  touching the bus default. Out of the box there is no default
  (omitting `ackSloMs` scores against 30000ms, as before); there is
  no construction-time option, the default never enters a config
  snapshot, and a restart restores the unset default. A revision
  identical to the current default is a no-op with no audit, and
  every success is audited as `default_ack_slo_ms_revised`
  (`{ previous, ackSloMs }`, `null` when the default is unset).
  Bus-level default window (EB-492, via
  `setDefaultAckLatency(opts | null, actor = 'system')` +
  `getDefaultAckLatency()`): the `windowSize` future opt-in
  subscribers fall back to when they omit it — `{ windowSize: 3 }` to
  cap every new sampler's window at 3 with one call, `null` to clear
  back to no default. The resolution chain is subscriber-explicit >
  bus default > 1024, and the default never enables sampling: a
  subscriber that does not opt into `ackLatency` gets no tracker.
  The revision only affects subscribers that join after it; an
  already-subscribed sampler keeps the window it was baked with and
  its recorded samples, and `setAckLatency` still retunes one sampler
  at a time without touching the bus default. The `ackSloMs` linkage
  is untouched: the SLO still resolves subscriber-explicit >
  `defaultAckSloMs` (EB-479) > 30000ms. Out of the box there is no
  default (omitting `windowSize` means 1024, as before); there is no
  construction-time option, the default never enters a config
  snapshot, and a restart restores the unset default.
- **Per-subscriber handler processing-latency p99 SLO alerting** (in
  `src/latency.ts` + `src/bus.ts`, opt-in via
  `subscribe(..., { latencySlo: { p99ThresholdMs: 50 } })`): measures each
  handler invocation's *processing* time — delivery→handler-return for
  plain subscriptions, delivery→`ack()` completion for reliable ones —
  into a bounded rolling window (default 1024 samples, `windowSize`
  tunable, oldest evicted) and fires `onLatencySloMiss` once when the
  windowed nearest-rank p99 exceeds `p99ThresholdMs`, re-arming after it
  drops back to or below the threshold (the `onBackpressure` / `onLag`
  latch). The alert is advisory only: it never pauses, degrades, or
  otherwise disturbs delivery, and a throwing callback is swallowed —
  unlike the other monitoring callbacks it cannot propagate into the
  flush loop. Relationship to the neighboring features: `deliveryLatency`
  (EB-31) measures enqueue→hand-off queue dwell (handler time *excluded*);
  `ackLatency` (EB-40) measures the accepted→ack round trip per message
  with a *per-sample* SLO; this one isolates pure consumer processing
  time and alerts on the *windowed p99*. It is orthogonal to `healthProbe`
  (EB-18): a slow handler trips this alert while only throws and
  `processingTimeoutMs` overruns count toward health degradation. All
  three latency features sample independently — a reliable subscriber's
  processing samples come from `ack()` completion only, never from the
  synchronous invocation timing, so enabling several never double-counts.
  `getStats()` exposes `subscriberLatencyP99` (per-subscriber p99,
  sample count, threshold, and whether the alert latch is set), and
  `src/metrics.ts` renders
  `eventbus_subscriber_processing_latency_p99{subscriber,pattern}` (one
  series per tracked subscriber). `p99ThresholdMs` is required and must
  be a positive finite number; invalid options throw `RangeError` /
  `TypeError` from `subscribe`. The threshold itself is revisable without re-subscribing (EB-290, via
  `setLatencySloThreshold(subId, p99ThresholdMs)`): only a subscription that opted into `latencySlo` at
  subscribe time can be retuned — a never-monitored subscription throws `RangeError`, as does any threshold
  that fails the subscribe-time rule (a positive finite number). Only the threshold moves: the tracker
  window and its samples, the `onLatencySloMiss` callback, and the `alerted` latch are untouched — the
  sampled window is never recomputed — so lowering the threshold below the live p99 alerts on the next
  sample evaluation (plain/batched invocation sampling and reliable `ack()`-completion sampling both read
  the live threshold) while raising it never clears an already-triggered latch, which re-arms only when
  the p99 drops back to or below the new threshold. A revision identical to the current threshold is a
  no-op with no audit. Every success is audited as `latency_slo_threshold_revised`
  (`{ p99ThresholdMs: <number>, oldP99ThresholdMs: <number> }`). The sample window itself is likewise
  revisable without re-subscribing (EB-368, via `setLatencySloWindowSize(subId, windowSize)`): only the
  window moves — shrinking evicts the oldest samples past the new bound at once, so `getStats().
  subscriberLatencyP99` reflects the new window's p99, sample count, and live `windowSize` immediately,
  while widening keeps every sample; the threshold, the `onLatencySloMiss` callback, and the `alerted`
  latch are untouched, so shrinking the slow tail out of the window never clears a triggered latch
  (it re-arms only on the next sample evaluation), and when phase attribution is armed the three phase
  trackers resize to the same bound. A revision identical to the current window is a no-op with no
  audit. Every success is audited as `latency_slo_window_size_revised`
  (`{ windowSize: <number>, oldWindowSize: <number> }`). The miss callback itself is likewise
  revisable without re-subscribing (EB-437, via `setLatencySloMissCallback(subId, cb)`): only the
  callback moves — `checkProcessingLatencySlo` reads the live `onLatencySloMiss` at each sampling
  evaluation, so the new callback governs from the next over-threshold evaluation on both paths
  (plain/batched invocation sampling and reliable `ack()`-completion sampling); `null` clears it back
  to latch-and-ops-alert-only reporting (a p99 over the threshold still sets the `alerted` latch and
  still counts the miss, just with no callback fired). The threshold, the tracker window and its
  samples, and the latch are untouched, so clearing during an over-threshold excursion never re-arms
  the latch — after re-installing, the p99 must fall back to or below the threshold and exceed it again
  before the new callback fires. An unknown subscriber, a never-monitored subscription, or a non-function
  non-`null` value throws `RangeError` with the live callback untouched; a revision identical to the live
  callback (same reference, including clearing a never-set callback) is a no-op with no audit. Every
  success is audited as `latency_slo_miss_callback_revised`
  (`{ hasCallback: <boolean>, oldHasCallback: <boolean> }`). (Real-time systems: latency SLO
  governance.) Disabled by default. Bus-level default threshold and
  window (EB-493, via `setDefaultLatencySlo(opts | null, actor =
  'system')` + `getDefaultLatencySlo()`): the `windowSize` /
  `p99ThresholdMs` future opt-in subscribers fall back to when they
  omit a field — `{ p99ThresholdMs: 50 }` to give every new opt-in SLO
  tracker a 50ms p99 threshold with one call, `null` to clear back to
  no default. The resolution chain is subscriber-explicit > bus
  default > documented behavior (window 1024, threshold required), and
  `{}` opts a subscriber in and takes the default threshold and window
  — but only when the default carries a threshold; without one, `{}`
  still throws, as before. The default never enables SLO observation:
  a subscriber that does not opt into `latencySlo` gets no tracker,
  and it carries no callback — `onLatencySloMiss` stays the
  subscriber's own, so a subscriber that takes the default threshold
  fires only the callback it passed itself. The revision only affects
  subscribers that join after it; an already-subscribed tracker keeps
  the threshold, window, and samples it was baked with, and
  `setLatencySloThreshold` / `setLatencySloWindowSize` still retune one
  subscriber at a time without touching the bus default. Out of the box
  there is no default (omitting `p99ThresholdMs` still throws, as
  before); there is no construction-time option, the default never
  enters a config snapshot, and a restart restores the unset default.
- **SLO-miss phase attribution** (in `src/bus.ts`, opt-in via
  `new EventBus({ processingLatencySloAlert: true })`): when a
  `latencySlo` subscriber's p99 breaches, the miss event carries a
  `phaseAttribution` — windowed p50/p99 for the four delivery phases —
  so you can tell *where* the latency came from without guessing:
  `queueWaitMs` (enqueue→hand-off), `backpressureWaitMs` (time behind a
  fully-gated drain: shaping / rate window / max-inflight / slow-start /
  credit, clipped to the message's own queue lifetime; plain drain path
  only — batched subscribers report 0), `handlerMs` (the SLO tracker's
  own window, always agreeing with the event's `p99Ms`), and
  `redeliveryWaitMs` (reliable nack/timeout requeue→re-hand-off). The
  breach also emits a `processing-latency-slo-breach` alert on the ops
  outlet (when configured) and is counted in `getStats().sloMisses` /
  `sloMissesByPhase`. Default off: with the flag off, SLO tracking
  behaves exactly like the bullet above — no phase stamping, no extra
  clock reads, no ops alert. Retune the switch live with
  `setProcessingLatencySloAlert(enabled)` (EB-331): only subscriptions
  created after the revision read the live value — a `latencySlo`
  subscriber created while the switch is on builds a `sloPhase`, one
  created while it is off builds none — and subscriptions already built
  are untouched (an armed subscriber keeps attributing after a disable,
  an unarmed one gains nothing after an enable). A non-boolean value
  throws `RangeError` with the live switch untouched; an identical
  revision is a no-op with no audit. Audited as
  `processing_latency_slo_alert_revised` (`{ enabled, oldEnabled }`).
  (Real-time systems / backend engineering: latency-SLO observability.)
- **Per-subscriber lag watermark monitoring** (in `src/lag.ts`, opt-in via
  `subscribe(..., { lagMonitor: true })`): answers the live question — "how
  far behind is this consumer *right now*?" — Kafka-consumer-lag style.
  Reports the live watermark (`now - enqueuedAt(oldest queued message)`, 0
  when the queue is empty) plus a bounded rolling window (default 1024) of
  enqueue→drain dwell samples (p50/p99 nearest-rank + min/max/mean).
  Where delivery-latency sampling records a historical distribution of
  completed deliveries, the watermark is a gauge of current backlog age: a
  subscriber whose handler is stuck shows a watermark that keeps growing
  while nothing is delivered. With `thresholdMs` + `onLag`, the watermark
  also drives alerting — the callback fires once per excursion when the
  watermark reaches the threshold and re-arms after it drops below
  (mirroring the `onBackpressure` / `onDrained` latch); the watermark is
  evaluated on every enqueue and every drain. `getStats()` exposes `lag`
  (per-subscriber watermark + distribution) and `laggingSubscribers` (top 5
  by p99); `src/metrics.ts` renders
  `eventbus_lag_ms{quantile="0.5"|"0.99",subscriber,pattern}`,
  `eventbus_lag_samples{subscriber,pattern}`, and
  `eventbus_lag_watermark_ms{subscriber,pattern}` gauges (four series per
  monitored subscriber). `onLag` without `thresholdMs` throws `RangeError`
  (a callback that could never fire); other invalid options throw
  `RangeError`/`TypeError` from `subscribe`. Revisable after subscribe
  (EB-273, via `setLagMonitor(subId, opts | null)`): a monitored
  subscriber's window, threshold, and alert callback can be retuned
  without re-subscribing — the revision is partial (a field left out
  keeps its value), and only those three parameters move: the dwell
  samples, the enqueue stamps, and the `alerted` excursion latch are
  untouched, so shrinking the window evicts only the oldest samples,
  a revision never re-fires an armed excursion, and the new threshold
  applies from the next watermark evaluation (evaluated on every
  enqueue and drain). A revision identical to the current parameters
  is a no-op with no audit. `null` clears monitoring entirely, and a
  revision after a clear is refused until the subscriber opts in again
  at subscribe time. It is fail-closed (an unknown subscriber, a
  subscriber that never opted into monitoring, an illegal window or
  threshold, or an `onLag` callback with no threshold to arm it —
  including revising `onLag` alone on a threshold-less subscription —
  throws `RangeError` with the live parameters, samples, latch, and
  audit log untouched; `undefined` is not a clear, only `null` is),
  and every success is audited as `lag_monitor_revised`
  (`{ lagMonitor: { windowSize, thresholdMs?, onLag: 'set'? } | null,
  oldLagMonitor: { ... } }`, the callback recorded by presence only).
  Bus-level default monitor (EB-494, via
  `setDefaultLagMonitor(opts | null, actor = 'system')` +
  `getDefaultLagMonitor()`): the `windowSize` / `thresholdMs` /
  `onLag` future opt-in subscribers fall back to when they omit a
  field — `{ windowSize: 3 }` to cap every new monitor's window at 3
  with one call, `{ thresholdMs: 50, onLag }` to arm every new
  monitor's watermark alert with one call, `null` to clear back to no
  default. The resolution chain is subscriber-explicit > bus default >
  built-in (windowSize 1024, no threshold, no alert), and the default
  never enables monitoring: a subscriber that does not opt into
  `lagMonitor` gets no tracker. The revision only affects subscribers
  that join after it; an already-subscribed monitor keeps the window,
  threshold, callback, and samples it was baked with, and
  `setLagMonitor(subId, null)` still clears a subscriber back to no
  monitoring without the default re-applying. Out of the box there is
  no default (omitting a field means 1024 / no threshold / no alert,
  as before); there is no construction-time option, the default never
  enters a config snapshot, and a restart restores the unset default.
  (Real-time systems: delivery governance.) Disabled by default.
- **Per-(subscriber, key) hotspot monitoring** (in `src/keyhotspot.ts`, opt-in
  via `subscribe(..., { keyHotspot: true })`): samples the depth of each of
  the subscription's keyed ordering reorder buffers (see `PublishOptions.key`)
  — the number of keyed messages held because an earlier keySeq has not been
  fanned out yet. A shallow buffer is normal; a deep one means a predecessor
  is stuck (a delayed schedule that never becomes due, a shed keySeq only
  lazily skipped), the Kafka-hot-partition signal for keyed delivery.
  `getStats()` exposes `hotKeys` (top 10 by depth, hottest first, each with
  subscriber/pattern/key/depth/threshold); `src/metrics.ts` renders the
  `eventbus_key_hotspot_buffer_depth{subscriber,pattern,key}` gauge (at most
  10 series). With `onKeyHotspot`, a stream whose buffer reaches
  `thresholdDepth` (default 100) fires the callback once per excursion,
  re-arming after the depth drains below the threshold. Detection only reads
  buffer depth — it never mutates the reorder buffer, the per-key
  expectation, or delivery order. Opt-in `autoMitigate` turns detection into
  action: when a stream's buffer reaches the threshold the stream is
  mitigated — new out-of-order arrivals for that key are shed at fan-out
  instead of piling onto the buffer (their keySeqs are marked skipped so the
  stream never hangs on the gap), `onHotKeyMitigated` fires once per
  engagement, and mitigation releases automatically once the buffer drains
  below `recoverDepth` (default: the alert threshold). Other keys are
  untouched; `getStats().hotKeyMitigations` / `.hotKeyShedMessages` count
  engagements and sheds, and each `hotKeys` entry reports `mitigated`. Only monitored subscriptions are sampled;
  invalid options throw `RangeError`/`TypeError` from `subscribe`. The
  threshold itself is revisable without re-subscribing (EB-289, via
  `setKeyHotspotThreshold(subId, thresholdDepth)`): only a subscription
  that opted into `keyHotspot` at subscribe time can be retuned — a
  never-monitored subscription throws `RangeError`, as does any
  threshold that fails the subscribe-time rule (a positive integer).
  Only the threshold moves: the `onKeyHotspot` callback and the
  `autoMitigate` configuration are untouched — `recoverDepth` stays at
  its subscribe-time snapshot and is not recomputed from the new
  threshold — and the alert latch still re-arms only when the buffer
  depth drops below the (live) threshold, so lowering the threshold
  below the live buffer depth alerts on the next keyed-delivery
  evaluation while raising it never clears an already-triggered latch.
  A revision identical to the current threshold is a no-op with no
  audit. Every success is audited as `key_hotspot_threshold_revised`
  (`{ thresholdDepth: <number>, oldThresholdDepth: <number> }`).
  The recovery depth is revisable the same way (EB-294, via
  `setKeyHotspotRecoverDepth(subId, recoverDepth)`): only a subscription
  that opted into `keyHotspot` with `autoMitigate` enabled can be
  retuned — a detection-only subscription throws `RangeError`, as does
  any depth that fails the subscribe-time rule (a non-negative integer
  at most the live threshold). Only the recovery depth moves: the
  threshold, the callbacks, and the `mitigatedKeys` latch are untouched
  — an already-mitigated key is neither released nor re-armed by the
  revision itself, the release decision is taken at the next
  keyed-delivery evaluation reading the live depth, and `0` means no
  automatic release. A revision identical to the current depth is a
  no-op with no audit. Every success is audited as
  `key_hotspot_recover_depth_revised`
  (`{ recoverDepth: <number>, oldRecoverDepth: <number> }`).
  The auto-mitigation switch itself is revisable the same way (EB-338, via
  `setKeyHotspotAutoMitigate(subId, autoMitigate | null)`): `true` enables
  with the defaults (`recoverDepth` taken from the live threshold, no
  callback), an object tunes `recoverDepth` (a non-negative integer at most
  the live threshold) and `onHotKeyMitigated`, and `false` / `null` disables
  — a detection-only subscription can opt in this way, unlike the EB-294
  depth revision which refuses it. Only the switch moves: the threshold and
  the `onKeyHotspot` callback are untouched, enabling never touches the alert
  latch (a key that already alerted stays alerted; mitigation engages on the
  next keyed-delivery evaluation at or above the threshold), and disabling
  also clears the `mitigatedKeys` latch, releasing engaged streams
  immediately so the next out-of-order arrival buffers instead of being shed
  and `getStats().hotKeys` never reports a stale `mitigated` flag. A
  homomorphic revision is a no-op with no audit. Every success is audited as
  `key_hotspot_auto_mitigate_revised`
  (`{ enabled: <boolean>, recoverDepth: <number> | null,
  oldEnabled: <boolean>, oldRecoverDepth: <number> | null }`).
  The alert callbacks themselves are revisable the same way (EB-433, via
  `setKeyHotspotCallbacks(subId, { onKeyHotspot?, onHotKeyMitigated? })`):
  only a subscription that opted into `keyHotspot` at subscribe time can be
  retuned — a never-monitored subscription throws `RangeError`. `onKeyHotspot`
  can be replaced or cleared with `null` (cleared means stats-only alerting:
  depths are still reported in `getStats().hotKeys` and the gauge, just never
  alerted); `onHotKeyMitigated` can likewise be replaced or cleared, but only
  while auto-mitigation is enabled — a detection-only subscription throws
  `RangeError`, along the EB-294 gate. Only the callbacks move: the threshold,
  the recovery depth, and the alert / mitigation latches are untouched, so an
  already-alerted key stays alerted and the new callbacks govern from the next
  keyed-delivery evaluation. A patch that provides neither field, and an
  illegal callback value, both throw `RangeError` with the live callbacks
  untouched, and a same-value revision is a no-op with no audit. Every success
  is audited as `key_hotspot_callbacks_revised`
  (`{ onKeyHotspot: 'set' | 'cleared' | 'unchanged', oldOnKeyHotspot: 'set' |
  'absent', onHotKeyMitigated: 'set' | 'cleared' | 'unchanged',
  oldOnHotKeyMitigated: 'set' | 'absent' }`).
  A live bus-level default (EB-498, via
  `setDefaultKeyHotspot(opts | null, actor = 'system')` /
  `getDefaultKeyHotspot()`) decides the `thresholdDepth` /
  `onKeyHotspot` / `autoMitigate` a new subscriber falls back to when
  it opts into `keyHotspot` but omits a field — the priority chain is
  subscriber-explicit > bus default > built-in (thresholdDepth 100, no
  callback, detection only). `true` takes the whole default, and `{}`
  opts in and takes the whole default too. `autoMitigate` merges a
  second level down: a subscriber that omits it entirely takes the
  default's `autoMitigate` whole, while a subscriber that passes an
  object keeps its explicit fields and falls back to the default's
  object for the rest; the `recoverDepth <= thresholdDepth` gate is
  re-checked on the merged values, so a default `recoverDepth` above a
  subscriber's explicitly tightened threshold makes that subscribe
  throw instead of silently clamping. The revision only affects
  subscribers that join after it; an already-subscribed monitor keeps
  the threshold, the callbacks, the mitigation config, and the alert /
  mitigation latches it was baked with, and the per-subscriber
  revisions (`setKeyHotspotThreshold` / `setKeyHotspotRecoverDepth` /
  `setKeyHotspotAutoMitigate` / `setKeyHotspotCallbacks`) still revise
  such a subscriber one at a time without touching the bus default —
  their field-level revisions never consult the bus default, so the
  default never re-applies to them. The default never enables
  monitoring: a subscriber that does not opt into `keyHotspot` is
  untouched by it. Out of the box there is no default; there is no
  construction-time option, the default never enters a config snapshot,
  and a restart restores the unset default. Every success is audited as
  `default_key_hotspot_revised` (`{ previous, keyHotspot }`, `null`
  when the default is unset; callbacks by presence only, the nested
  `autoMitigate` as `{ recoverDepth: <number> | null,
  onHotKeyMitigated: 'set'? }`).
  (Real-time systems: key-hotspot governance.) Disabled by default.
  A live bus-level default (EB-502, via
  `setDefaultDeduplicateMessages(opts | null, actor = 'system')` /
  `getDefaultDeduplicateMessages()`) decides the `windowMs` /
  `maxEntries` a new subscriber falls back to when it opts into
  `deduplicateMessages` but omits a field — the priority chain is
  subscriber-explicit > bus default > built-in (`windowMs` falls back
  to the bus's publish-side idempotency window, `maxEntries` to
  10000). `true` takes the whole default, and `{}` opts in and takes
  the whole default too. The revision only affects subscribers that
  join after it; an already-subscribed dedup window keeps the window,
  the bound, and the recorded `(topic, messageId)` table it was baked
  with, and the per-subscriber revision (`setDeduplicateMessages`)
  still revises such a subscriber one at a time without touching the
  bus default. The default never enables dedup: a subscriber that
  does not opt into `deduplicateMessages` is untouched by it. The
  default carries no `consumerId` — a durable identity can never be
  shared fleet-wide, so a subscriber that takes the default window
  still journals only under its own `consumerId`, if it passes one
  itself. Out of the box there is no default; there is no
  construction-time option, the default never enters a config snapshot,
  and a restart restores the unset default. Every success is audited as
  `default_deduplicate_messages_revised` (`{ previous,
  deduplicateMessages }`, `null` when the default is unset; only
  `windowMs` / `maxEntries` are recorded, never a `consumerId` — the
  default carries none).
  (Real-time systems: fleet-wide dedup window and bound as the
  at-least-once baseline.) Disabled by default.
- **Opt-in delivery-pipeline trace spans** (in `src/trace.ts`, via
  `new EventBus({ trace: true })`): one trace per sampled publish, threading
  the message through `bus.publish` → `bus.admission` → `bus.fanout` →
  `bus.enqueue` (per subscriber) → `bus.deliver` (per subscriber) →
  `bus.ack` (reliable subscriptions, when `ack()` finishes). Each span
  carries `{ traceId, spanId, parentId, name, at, durationMs, attrs }`, with
  `traceId` in 32-hex — the same format as the `webhook-relay-ts` WR-18
  trace ID, so traces correlate across the two by string equality. Sampling
  is head-based: the decision is taken once at admission (rejected or shed
  publishes never start a trace) and every downstream span shares the
  verdict; `sampleRate` (default 1) keeps a fixed fraction, or `sampler`
  plugs in a custom decision. A publish may continue an upstream trace via
  `PublishOptions.traceparent` (W3C `traceparent` header value; also
  accepted per message by `publishBatch`/`publishAtomic` and carried by
  `publishDelayed` to fan-out time) — a missing or malformed value mints a
  fresh trace id. Sampled spans go to the error-isolated `onTraceSpan`
  callback and to a bounded ring buffer exported as
  `getStats().traceSpans` (oldest evicted first, `bufferSize` default
  1024). Disabled by default, and the disabled path is allocation-free
  (one branch per instrumentation site — no WeakMap lookup, no clock read).
  Invalid options throw `RangeError` from the constructor. Retune live
  with `setTrace({ sampleRate?, bufferSize? })` (EB-311): only the fields
  provided move, the rest keep their live values, and the new values
  govern from the next decision — the next publish samples at the live
  rate and the next span write wraps at the live capacity.
  `archive` is not revisable. Swap the head sampler
  live with `setTraceSampler(sampler | null)` (EB-414): the new decision
  function governs from the next admission-time sample, `null` clears
  back to the live rate, already-sampled publishes are never re-judged,
  and the audit records only whether a sampler is installed
  (`{ hasSampler, oldHasSampler }`, audited as `trace_sampler_revised`).
  Swap the span observer callback live with
  `setTraceSpanCallback(handler | null)` (EB-416): the new callback
  governs from the next span, `null` clears back to no observer, the
  composed closure (user hook, OTLP exporter, archive journal) is
  rebuilt once and installed in both the head recorder and — when the
  tail shares the channel — the tail sampler, and the audit records
  only whether a callback is installed (`{ hasHandler, oldHasHandler }`,
  audited as `trace_span_callback_revised`).
  Switch tracing on or off live with
  `setTraceEnabled(enabled, opts?, actor?)` (EB-473): a bus that never
  enabled `trace` gains a recorder on the first enable — `opts` takes
  only `sampleRate` / `bufferSize`, defaulting to 1 / 1024 — and the
  next admitted publish starts sampling; disabling pauses sampling
  only — the recorder and its ring stay in place, so
  `getStats().traceSpans` keeps reporting the frozen spans, a publish
  already sampled finishes its spans, and an attached archive journal
  stays attached; re-enabling resumes with the retained tuning (or the
  `opts` given); while paused, `setTrace` / `setTraceSampler` /
  `setTraceSpanCallback` still retune the retained recorder; enabling
  an enabled bus and disabling a disabled one are no-ops with no audit.
  Audited as `trace_enabled_revised`
  (`{ enabled, oldEnabled, sampleRate?, bufferSize? }` — the two tuning
  fields only when the enabling call carried them).
  Shrinking `bufferSize`
  keeps the buffered spans until the next span covers the excess down to
  the live bound; growing keeps every buffered span in chronological
  order. Only a bus that enabled `trace` can be revised (otherwise
  `RangeError`) — a bus that never enabled it gains a recorder live via
  `setTraceEnabled(true)` (EB-473); illegal values fail closed with the live tuning
  untouched; an identical or empty revision is a no-op with no audit.
  Audited as `trace_revised` (old and new values).
- **Tail-based delivery-pipeline trace sampling** (in `src/tail-sampling.ts`,
  via `new EventBus({ tailSampling: true })`): the complement to head-based
  sampling above. Every admitted publish opens a trace whose spans buffer
  until the delivery terminal state — then the trace is decided: handler
  errors, ack timeouts, and dead-letters are **always kept**; successful
  traces are kept with probability `successSampleRate` (default 1, set to
  0 to keep only the interesting ones). The keep reason is stamped on the
  publish root as `attrs.tailKeepReason` (`'error'` | `'ack-timeout'` |
  `'dead-letter'` | `'sampled'`). Kept spans go to the error-isolated
  `onTraceSpan` callback (its own, or the head-based channel when unset)
  and to a bounded ring buffer exported as `getStats().tailSampledSpans`.
  Bounded by `maxOpenTraces` (default 4096, oldest force-decided first) and
  `maxSpansPerTrace` (default 512). Disabled by default, allocation-free
  when off. Invalid options throw `RangeError` from the constructor.
  Retune live with `setTailSampling({ successSampleRate?,
  maxOpenTraces?, maxSpansPerTrace?, bufferSize? })` (EB-296): only the
  fields provided move, the rest keep their live values, and the new
  values govern from the next decision — the next trace samples at the
  live rate, the next span buffers truncate at the live per-trace cap,
  the next open enforces the live open-trace budget (tightening it
  force-decides the oldest open traces), and shrinking `bufferSize`
  trims the ring to the newest spans at once. A bus that never enabled
  `tailSampling` gains a sampler live on the first call instead
  (EB-545): `true` or an object resolves exactly like a
  construction-time opt-in (explicit fields win, the rest take the
  construction defaults), the enable installs no callback of its own —
  when `trace` is enabled the fresh sampler falls back to the shared
  head channel exactly as construction does, and when it is not the
  tail keeps spans in the ring only until `setTailSpanCallback`
  installs one — spans published before the enable were never traced,
  so nothing is decided retroactively, and the enable is live-only (a
  restart restores the unconfigured state). `null` on a never-enabled
  bus is a silent no-op; `true` on a bus that already has a sampler is
  refused — `true` is an enable-only token (EB-540 / EB-536 family
  convention). The tail's own
  `onTraceSpan` moves live via `setTailSpanCallback(handler, actor?)`
  (EB-418): installing a callback of the tail's own splits the tail
  off the shared head channel for good (a later head swap via
  `setTraceSpanCallback` can no longer redirect tail-kept spans, and
  `null` clears back to no observer without rejoining the shared
  channel — only a restart restores it), and the tail's own callback
  is installed raw, so after the split tail-kept spans no longer
  reach OTLP export or the archive journal while head spans keep
  flowing to both. A closed bus refuses the revision and the enable;
  illegal values fail closed with the live tuning untouched; an
  identical or empty revision is a no-op with no audit. Audited as
  `tail_sampling_revised` (old and new values — every old value is
  `null` on the first enable).
- **Per-topic sliding-window publish rates** (in `src/rates.ts`, always
  on): each topic's publish rate in messages/sec over trailing 1s / 1m / 5m
  windows, load-average style (`r1s` / `r1m` / `r5m`) — the real-time signal
  for rate-limiting and scaling decisions. Sampling is a zero-allocation
  O(1) step on the publish hot path: one timestamp written into a
  preallocated per-topic ring buffer (a `Float64Array` of 60,000 slots =
  480 KiB per topic that has ever published), stamped the moment a message
  is accepted for publish — after schema validation and the rate-limit
  budget, so rejections and sheds never pollute the rates; delayed messages
  sample at actual fan-out, not at schedule time. The clock is the bus's
  injected clock, so rates are deterministic in tests. `getStats()` exposes
  per-topic `rates` plus `hotTopics` (top 10 by 1m rate, hottest first —
  the first place to look when deciding where to tighten rate limits or add
  capacity). `src/metrics.ts` renders
  `eventbus_topic_rate_msg_per_sec{topic,window="1s"|"1m"|"5m"}` gauges for
  the hot-topics set only (30 series max — emitting them for every topic
  would tie series cardinality to publisher-chosen topic names). Sizing
  tradeoff: the 5m window is exact up to 200 msg/s sustained per topic;
  past that the ring wraps and the 5m rate degrades to a lower bound, while
  the 1s/1m windows stay exact much longer. The capacity is live-revisable
  (`EventBus.setPublishRateRingCapacity(capacity)`, EB-396, with a live
  getter `getPublishRateRingCapacity()`): new topics build their ring at
  the live capacity and existing rings are rebuilt in place, keeping their
  newest samples — tightening caps the 5m rate at `capacity / 300` msg/s,
  widening restores exactness for later publishes, and `getStats().rates`
  / `hotTopics` reflect the revision immediately. An illegal capacity
  throws `RangeError` with the live capacity untouched; re-affirming the
  current capacity is a no-op. Audited as
  `publish_rate_ring_capacity_revised` (`{ capacity, oldCapacity }`).
  Live-only: a restart restores the 60,000 default.
- **Event-time watermarks and late-message detection** (in
  `src/watermark.ts` + `src/bus.ts`, via `PublishOptions.eventTime`):
  stream-processing semantics, Kafka/Flink-style. A publish may carry its
  business event time (epoch ms — when the event happened, not when the bus
  sees it); the bus tracks a per-topic watermark — `max(eventTime) −
  allowedLatenessMs` — and treats a message with `eventTime < watermark` as
  late. Late messages are still delivered normally (lateness never blocks
  delivery); they are counted (`TopicStats.lateMessages`,
  `BusStats.lateMessages`) and reported once each on the bus-level
  `EventBusOptions.onLate` hook (error-isolated, like `onAdmissionRejected`).
  Redirect it live with `setLateMessageCallback(handler, actor?)` (EB-427):
  `null` clears back to no observer, re-installing the live callback is a
  no-op, and the swap is audited as `late_message_callback_revised`
  (`{ hasCallback, oldHasCallback }`); the watermark and the late judgment
  are untouched.
  The watermark is orthogonal to the publish-order `seq` (EB-13): `seq`
  orders arrivals, the watermark orders business time — out-of-order
  arrivals with on-time business times are not late. `allowedLatenessMs`
  is configurable bus-wide (`EventBusOptions.allowedLatenessMs`, default 0)
  and per topic/pattern (`setTopicAllowedLateness` /
  `clearTopicAllowedLateness`, exact-topic rule wins over patterns, invalid
  values throw `RangeError`); retune the bus-wide default live with
  `setAllowedLatenessMs(ms, actor?)` (EB-324): only the default moves —
  per-topic overrides keep winning, the per-topic peak never rolls back,
  messages already judged late stay late, and the new default governs
  from the next event-time observation (the next `getStats()` watermark
  reading reflects it immediately); the change is audited as
  `allowed_lateness_revised` (`{ from, to }`), and an identical revision
  is a no-op with no audit. Only admitted publishes move the watermark —
  schema rejections and rate-limit sheds never do. Publishes without an
  event time never participate (the watermark stays unknown), and the event
  time rides the envelope end to end — durable-log record and replay,
  topic routes, and cross-bus forwards carry it verbatim — so replayed and
  forwarded messages keep their business-time metadata. `getStats()`
  exposes per-topic `watermark` (epoch ms, `undefined` until the first
  event-time publish) and `lateMessages`, and `src/metrics.ts` renders
  `eventbus_topic_late_messages_total{topic}` and
  `eventbus_topic_event_time_watermark{topic}`. Natural fit for
  fintech/settlement feeds: a retried settlement that arrives after the
  stream moved on is flagged late instead of silently double-applied.
- **Watermark idle advancement** (in `src/bus.ts`, opt-in via
  `setTopicWatermarkIdle(topicPattern, idleTimeoutMs)` /
  `clearTopicWatermarkIdle(topicPattern)`, EB-189): the watermark only
  moves when event-time publishes arrive, so a source that goes quiet
  leaves the watermark — and every downstream event-time window or
  lateness judgment waiting on stream progress — permanently stalled.
  With an idle rule, silence longer than `idleTimeoutMs` (bus clock)
  advances the watermark to the highest observed event time (allowed
  lateness still deducted) and fires the bus-level
  `EventBusOptions.onWatermarkIdle` hook once per idle episode
  (error-isolated). `setWatermarkIdleCallback(handler | null)` (EB-431)
  redirects the hook live — any open bus can install one, `null` clears
  it, and every real swap is audited as `watermark_idle_callback_revised`
  (`{ hasCallback, oldHasCallback }`). The watermark value itself is unchanged — it is
  already `maxEventTime − allowedLatenessMs` — but the idle episode is
  now explicit, so downstream consumers can stop waiting and close
  their windows. Only event-time publishes count as activity; a new
  event-time publish re-arms the timer; late judgments after an idle
  episode still use the unchanged watermark (never rolls back). Rule
  resolution mirrors `setTopicAllowedLateness` (exact topic wins over
  patterns). `getStats()` exposes per-topic `watermarkIdle`
  (`{lastAdvanceAt, advances}`, present only when a rule matches) and
  `src/metrics.ts` renders `eventbus_watermark_idle_advances_total`
  (activity-gated). Invalid values throw `RangeError`. Disabled by
  default.
- **Event-time ordered emit** (in `src/eventtime-order.ts`,
  opt-in per topic via `EventTimeOrderedBuffer`, EB-222): the
  watermark only judges lateness — it never blocks delivery — so a
  subscriber that cares about business-time order still sees
  out-of-order arrivals. This buffer holds on-time messages until
  the watermark passes them (`eventTime <= maxEventTime −
  allowedLatenessMs`) and then releases them sorted by event time,
  ties by arrival order. Messages without an event time pass straight
  through and never move the watermark; a message late beyond the
  grace is reported on `onLate` and returned immediately, never
  buffered and never silently dropped. A `maxHoldMs` escape hatch
  (default 60000 ms, measured from arrival on the caller's clock)
  releases a stalled message on the next `push` or `drainDue` even
  when the watermark never advances, so a quiet source cannot hold
  messages forever; `flushAll` drains everything in event-time
  order for shutdown. The hold is revisable live (EB-393, via
  `setMaxHoldMs(ms)`, observed via the `maxHoldMs` getter): the new
  value governs from the next `push` / `drainDue`, already-buffered
  messages keep their original arrival stamps (tightening releases
  held messages on the next drain, loosening extends their life),
  an illegal value throws `RangeError` with the live hold untouched,
  and revising to the current hold is a no-op. This `maxHoldMs`
  belongs to the per-topic event-time buffer — not the subscriber
  delivery-window `maxHoldMs` (EB-230), a per-subscriber calendar
  hold with its own cap. Invalid options, event times, and clocks
  throw `RangeError` before anything is buffered. With no buffer in
  use, delivery order is unchanged. It is orthogonal to the
  watermark (which decides what counts as late, not what order
  on-time messages release in) and to per-key sequence reordering
  (which orders by publish sequence within one key, not by business
  event time across a topic).
- **Subscriber batch delivery** (in `src/bus.ts`, opt-in via
  `subscribe(..., { batch: true })`): the drain collects up to `maxSize`
  queued messages (default 100) and invokes the handler once with the
  array, amortizing per-message callback overhead — the same `BusMessage`
  objects a plain handler would receive, in publish order. A partial batch
  lingers for up to `maxWaitMs` (default 10 ms) to let a burst that is
  still arriving fill it; a full batch is always delivered immediately.
  Composes with the other delivery features: reliable subscriptions
  receive one `Delivery` envelope per message in the batch (ack each to
  confirm; nacking the whole batch requeues it in FIFO order, and ack
  timeouts / the DLQ keep per-message semantics); `deliveryShaping` bounds
  the batch by the shaping budget (the whole batch consumes one token per
  message); the health probe counts one batch call as one failure; latency
  sampling records every message individually; a message that expires
  while its batch is filling is dropped as expired at hand-off, not
  resurrected. Invalid options throw `RangeError` from `subscribe`.
  Revisable after subscribe (EB-269, via
  `setBatch(subId, opts | null)`): a batched subscriber's `maxSize` /
  `maxWaitMs` can be retuned without re-subscribing — the revision is
  partial (a field left out keeps its value) and only the two
  parameters ever move: the pending batch and the queue are untouched.
  The new size applies from the next collection round (a shrunken size
  delivers an already-over-limit pending batch whole before collecting
  anything new), and a new wait applies from the next linger arming
  (an already-armed timer keeps its old wait). `null` clears batching
  back to one-at-a-time delivery, after immediately delivering the
  pending partial batch — never discarding it — and cancelling the
  linger timer. It is fail-closed (an unknown subscriber, a subscriber
  that never opted into batching, or an illegal size/wait throws
  `RangeError` with the live parameters, pending batch, queue, and
  audit log untouched; `undefined` is not a clear, only `null` is, and
  a revision after a clear is refused until the subscriber opts in
  again at subscribe time), and every success is audited as
  `batch_revised` (`{ batch: { maxSize, maxWaitMs } | null, oldBatch:
  { maxSize, maxWaitMs } }`). Bus-level default (EB-483, via
  `setDefaultBatchMaxSize(n | null)`): future subscribers that opt into
  batching (`batch: true` or an object) without an explicit `maxSize`
  take the live bus default instead of 100 — `null` clears it back to
  unset. An explicit `maxSize` always wins, a subscriber keeps the size
  it was baked with (a later revision never moves a live size or a
  pending batch), and the default never enables batching — a subscriber
  that does not opt in still receives one message at a time. Audited as
  `default_batch_max_size_revised` (`{ previous, batchMaxSize }`,
  `null` when unset). Bus-level default linger wait (EB-485, via
  `setDefaultBatchMaxWaitMs(n | null)`): future subscribers that opt into
  batching without an explicit `maxWaitMs` take the live bus default
  instead of 10 — the chain is explicit > bus default > 10, and `0`
  disables lingering for new batch subscribers (the partial batch then
  delivers on the next timer tick). `null` clears it back to unset. An explicit
  `maxWaitMs` always wins, a subscriber keeps the wait it was baked
  with (a later revision never moves a live wait or an already-armed
  linger timer), and the default never enables batching — a subscriber
  that does not opt in still receives one message at a time. Audited as
  `default_batch_max_wait_ms_revised` (`{ previous, batchMaxWaitMs }`,
  `null` when unset). Bus-level default opt-in (EB-521, via
  `setDefaultBatch(true | BatchDeliveryOptions | null)`): future
  subscribers that omit `batch` entirely take the live bus default —
  `true` opts them in at the scalar defaults, an object opts them in
  at its fields (a field the object omits still falls back to the live
  scalar defaults, then 100 / 10). The chain is explicit > bus default
  > one-at-a-time delivery: an explicit `batch` always wins, including
  an explicit `false` opting out under a default, and `null` clears
  the default back to unset. Unlike the scalar defaults, this default
  CAN enable batching — it is the opt-in itself. A subscriber keeps
  the batch state it was baked with (a later revision never moves a
  live subscriber, its pending batch, or its linger timer), and
  `setBatch(subId, null)` still clears one subscriber back to
  one-at-a-time delivery without the default re-applying. The
  combination gate reads the effective values: a default batch plus an
  effective `maxInflight` still throws `RangeError` at subscribe time,
  while an explicit `batch: false` bypasses it. Audited as
  `default_batch_revised` (`{ previous, batch }`, `null` when unset).
  (Real-time systems: delivery
  governance.)
  Disabled by default. `bench/batch.bench.ts` measures the before/after
  throughput — see [Benchmark](#benchmark).
- **Subscriber tumbling-window aggregation** (in `src/bus.ts`, opt-in via
  `subscribe(..., { window: { windowMs, aggregate, field? } })`, EB-73):
  downstream QPS smoothing for hot topics. The first admitted message
  opens a window `[windowStart, windowStart + windowMs)` on the bus
  clock; every admitted message folds into the window's O(1)
  accumulators instead of being queued; when the window closes the
  subscriber receives a single aggregate message whose payload is
  `{ windowStart, windowEnd, count, value }`. `aggregate` is one of
  `'count' | 'sum' | 'avg' | 'min' | 'max' | 'last' | 'concat'`, with an
  optional dot-path `field` selecting the folded value (non-finite
  values are ignored by the numeric aggregates; a window with no
  contributing messages never delivers). Aggregation happens at fan-out,
  before the queue — the content `filter` still applies to each raw
  message, publish-side compression and the durable log see the raw
  publishes untouched, and the aggregate itself is synthetic (not
  re-filtered, no `messageId`, no TTL). The aggregate then travels the
  subscriber's normal delivery path: backpressure queue, reliable
  `Delivery` (one ack per window), drain-time shaping; its `seq` is the
  window's last raw message `seq`, so sequence-gap detection keeps
  working across windows. The close timer is `unref()`'d; unsubscribing
  discards the open window. `getStats().aggregatedWindows` counts
  completed windows. Invalid options throw `RangeError` from
  `subscribe`. Disabled by default.
  The window length itself is revisable without re-subscribing (EB-293, via
  `setWindow(subId, { windowMs })`): only a subscription that opted into `window` at
  subscribe time can be retuned — a never-opted-in subscription throws `RangeError`, as does any length
  that fails the subscribe-time rule (a positive finite number, via `resolveWindowOptions`). Only
  `window.windowMs` moves: the aggregate fold and the extracted field never move (a differing
  `aggregate` or `field` throws `RangeError`, because changing either would reinterpret the messages
  already folded into the open window), and the open window is untouched — its `windowStart` /
  `windowEnd` / accumulators / armed timer keep the old length, so the new length governs only from
  the next window opening (which reads the live value): shortening the length never cuts the open
  window early and lengthening it never extends it. A revision identical to the current length is a
  no-op with no audit. Every success is audited as `window_revised`
  (`{ windowMs: <number>, oldWindowMs: <number> }`). (Real-time
  systems: window aggregation governance.)
  Bus default (EB-506, via `setDefaultWindow(opts | null)`): future
  subscribers that opt into `window` without an explicit `windowMs` /
  `aggregate` / `field` take the live bus default field by field —
  `{ windowMs: 1000, aggregate: 'sum', field: 'metrics.price' }` to
  smooth every new opt-in subscriber's hot topic into one-second sums
  with one call, `null` to clear back to no default; `{}` opts in and
  takes the whole default. The chain is explicit > bus default >
  required (with no default installed a missing `windowMs` /
  `aggregate` still throws), and the default never enables aggregation
  — a subscriber that does not opt into `window` is untouched by it.
  A revision never moves an already-subscribed window's length, fold,
  field, accumulators, or armed timer. There is no construction-time
  option and the revision is live-only (a restart restores the unset
  default); a revision identical to the current default is a no-op
  with no audit. Audited as `default_window_revised`
  (`{ previous, window }`).
- **Subscriber session-window aggregation** (in `src/bus.ts`, opt-in via
  `subscribe(..., { sessionWindow: { gapMs, aggregate, field?,
  maxSessionsPerKey? } })`, EB-188): the Kafka/Flink session-window
  semantic for user-behavior analytics — click bursts, session-duration
  stats, per-user activity rollups. Sessions are keyed by the publish
  key (`PublishOptions.key`, EB-36 key semantics; unkeyed messages share
  the `''` session). Messages for one key fold into an open session with
  O(1) accumulators; when a new message arrives `gapMs` or more after
  that key's last activity, the old session closes and the subscriber
  receives a single aggregate whose payload is `{ sessionStart,
  sessionEnd, count, value }`. `aggregate` is the same seven folds as
  tumbling windows (`'count' | 'sum' | 'avg' | 'min' | 'max' | 'last' |
  'concat'`) with the same field-extraction semantics. Unlike tumbling
  windows, session windows cut on inactivity rather than clock
  boundaries, and they use processing time — late event-time messages
  never reopen a closed session (orthogonal to EB-59 watermark tracking).
  A gap-expiry sweep timer (unref'd) closes idle sessions without new
  traffic; `maxSessionsPerKey` (default 1024) bounds open sessions per
  subscription — evicting the least-recently active session still
  delivers its aggregate, so eviction is lossless. The aggregate travels
  the normal delivery path (backpressure queue, reliable `Delivery`, one
  ack per session); its `seq` is the session's last raw message `seq`.
  The durable log stores raw messages only, so `resumeFromSeq` rebuilds
  sessions by replay order. Session and tumbling windows cannot be
  combined on one subscription (`RangeError`). `getStats().aggregatedSessionWindows` counts completed sessions. Invalid options
  throw `RangeError` from `subscribe`. Disabled by default.
  Revisable after subscribe (EB-280, via
  `setSessionWindow(subId, opts | null)`): a session-windowed
  subscriber's activity gap and open-session bound can be retuned
  without re-subscribing — the revision is partial (a field left out
  keeps its value), and only those two parameters move, in place:
  the open sessions are untouched, so shrinking the bound evicts
  nothing (the new bound governs only the next session opening) and
  the new gap governs the next activity-gap judgment. The aggregate
  fold and the extracted field never move — a differing `aggregate`
  or `field` throws `RangeError` with the live configuration
  untouched, because changing either would reinterpret the messages
  already folded into the open sessions. A revision identical to the
  current parameters is a no-op with no audit. `null` clears session
  windowing entirely (the sweep timer is cancelled and the open
  sessions discarded), and a revision after a clear is refused until
  the subscriber opts in again at subscribe time. It is fail-closed
  (an unknown subscriber, a subscriber that never opted into session
  windowing, or an illegal merged value throws `RangeError` with the
  live configuration, the open sessions, and the audit log untouched;
  `undefined` is not a clear, only `null` is), and every success is
  audited as `session_window_revised` (`{ sessionWindow: { gapMs,
  aggregate, field?, maxSessionsPerKey } | null, oldSessionWindow:
  { ... } }`). Orthogonal to the session-window mechanism itself
  (EB-188, that sets it at subscribe time, this revises it).
  Bus default (EB-507, via `setDefaultSessionWindow(opts | null)`):
  future subscribers that opt into `sessionWindow` without an explicit
  `gapMs` / `aggregate` / `field` / `maxSessionsPerKey` take the live
  bus default field by field — `{ gapMs: 5000, aggregate: 'count' }` to
  fold every new opt-in subscriber's idle-separated bursts into one
  aggregate per session with one call, `null` to clear back to no
  default; `{}` opts in and takes the whole default. The chain is
  explicit > bus default > required / 1024 (with no default installed
  a missing `gapMs` / `aggregate` still throws and `maxSessionsPerKey`
  still means 1024), and the default never enables aggregation — a
  subscriber that does not opt into `sessionWindow` is untouched by
  it. A revision never moves an already-subscribed session's gap, fold,
  field, bound, open sessions, or armed sweep timer. There is no
  construction-time option and the revision is live-only (a restart
  restores the unset default); a revision identical to the current
  default is a no-op with no audit. Audited as
  `default_session_window_revised` (`{ previous, sessionWindow }`).
- **Atomic cross-topic batch publish** (in `src/bus.ts`, via
  `publishAtomic(entries)`): all-or-nothing fan-out for multi-message
  batches — subscribers either see every message or none. Admission runs in
  two phases: first every entry is checked against the same publish-time
  gates `publish` applies (schema validation, then the per-topic rate-limit
  budget) without mutating any bus state, with rate-limit tokens charged
  against a per-batch shadow balance so a batch cannot overdraft the bucket
  with its own entries; then, if all pass, the batch commits through the
  normal `fanOut` path in one synchronous turn with a single scheduled
  flush. A rejected batch returns `{ published: 0, rejected: { index, topic,
  reason } }` and leaves the bus exactly as before — no sequence numbers
  consumed, no rate-limit tokens taken, no durable-log writes, no stats
  changes (not even the rejection counters). TTL is drain-time and never
  rejects a batch; downstream per-message semantics (queue drop policies,
  adaptive throttling, delivery shaping, ACK) still apply to each committed
  message. A throwing validator propagates to the caller, always during
  admission, so a throw can never leave a half-committed batch. An empty
  batch is a no-op. `publishAtomic(entries, { traceparent })` (EB-237)
  runs one trace id through the whole batch: entries that carry their own
  `traceparent` keep it, entries without one inherit the batch value, so a
  multi-topic batch correlates end to end as a single trace; a non-string
  batch traceparent throws `RangeError` before anything is admitted.
- **Publish-side idempotent dedup window** (in `src/bus.ts`, via
  `publishIdempotent(topic, payload, { messageId })`): within
  `EventBusOptions.idempotencyWindowMs` (default 60 s), a `(topic,
  messageId)` pair is admitted at most once — a retry carrying the same
  `messageId` returns `{ duplicate: true, accepted: 0 }` instead of
  publishing again, so the downstream sees the message exactly once (the
  payment/fintech retry pattern: a client retrying after a timeout can
  never double-execute). The dedup gate runs before admission: a duplicate
  consumes no sequence number (subscribers see no phantom gap), is never
  written to the durable log, and burns no rate-limit budget. Only an
  *admitted* publish claims a window slot — a schema rejection or
  rate-limit shed leaves the retry free. The window is bounded by
  `EventBusOptions.idempotencyMaxEntries` (oldest evicted) and measured on
  the bus clock, so it is deterministic in tests. With
  `EventBusOptions.durableLogDir` the window survives restarts: every
  admitted claim is journaled to `__publish_dedup.jsonl` (best-effort — the
  in-memory table stays the source of truth, so a failed journal write
  never fails the publish), and a bus opened over the same directory
  rehydrates the unexpired claims at construction; the journal compacts
  itself to the most recently claimed `idempotencyMaxEntries` identities
  when it grows past twice that many lines. `getStats().durableLog`
  exposes the journal line count as `publishDedupEntries`. Retune live
  with `setIdempotency({ windowMs?, maxEntries? })` (EB-316): only the
  fields provided move, the rest keep their live values, and the table
  itself is never cleared or rewritten — a tightened window expires old
  entries at the next dedup check, a widened one re-judges them under the
  new window, and a tightened cap evicts the oldest down to the new bound
  at the next claim. Content-dedup and explicit-key claims (EB-146/EB-151)
  keep the window they were claimed under — each claim stores its own
  `windowMs` at claim time, so a revised bus window governs only claims
  made after the revision — while their eviction still follows the live
  cap. The bloom pre-filter is untouched (its sizing is revised by
  `setDedupBloom`, EB-312). Illegal values fail closed with the live
  tuning untouched; an identical or empty revision is a no-op with no
  audit. Audited as `idempotency_revised` (old and new window and cap).
- **Bloom pre-filter for the publish-side idempotent dedup window**
  (EB-214, opt-in via `EventBusOptions.dedupBloom`, `src/bloom.ts`): a
  space-efficient probabilistic membership test in front of the exact
  `(topic, messageId)` map above. A negative answer is definitive — the
  key was never claimed — so the map lookup is skipped; a positive answer
  falls through to the exact map, which stays authoritative (a false
  positive costs one extra map lookup, never a wrong suppression). This is
  a memory optimization for high-cardinality `messageId` workloads, not a
  latency optimization: `true` enables it sized for `idempotencyMaxEntries`
  at p = 0.01, or pass `{ expectedInsertions, falsePositiveRate }` to tune
  it (invalid sizing throws `RangeError` in the constructor). The filter
  cannot delete, so a saturation guard rebuilds it from the live table
  once insertions pass 2x the sized capacity and exceed the live table
  size; a restart rebuilds it from the `__publish_dedup.jsonl` journal
  (EB-66). Retune live with `setDedupBloom({ expectedInsertions?,
  falsePositiveRate? })` (EB-312): only the fields provided move, the
  rest keep their live values, and the revision builds a fresh filter
  at the merged sizing and rebuilds it from the live dedup table — the
  map stays authoritative, so no dedup decision is lost and the
  insertion count restarts from the live table size. A bus that never
  enabled `dedupBloom` gains the filter live on the first call instead
  (EB-546): `true` or an object resolves exactly like a
  construction-time opt-in (explicit fields win, the rest take the
  defaults sized for `idempotencyMaxEntries` at p = 0.01), the fresh
  filter is rebuilt from the live dedup table — claims made before the
  enable are already in it — and the enable is live-only (a restart
  restores the unconfigured state). `null` on a never-enabled bus is a
  silent no-op; `true` on a bus that already has a filter is refused
  — `true` is an enable-only token (EB-540 / EB-536 family
  convention). A closed bus refuses the revision and the enable;
  illegal values fail closed with the live filter untouched; an
  identical or empty revision is a no-op with no audit. Audited as
  `dedup_bloom_revised` (old and new sizing — both old values are
  `null` on the first enable). `getStats().bloomStats` reports `{ enabled, insertions,
  estimatedFalsePositiveRate, bitSize, hashFunctions }`. Measured
  (`bench/bloom-dedup.bench.ts`, Node v24, `--expose-gc`): 100k 64-char
  messageIds retain 3.50 MiB as a `Map` vs ~19 KiB as a filter (~186x
  smaller); absent-key probes run at roughly map-only speed or slower —
  the filter trades a small JS hash cost per probe for the memory win.
- **Subscriber-side exactly-once dedup window** (in `src/bus.ts`, opt-in via
  `subscribe(pattern, handler, { deduplicateMessages })`): the complement of
  `publishIdempotent`'s publish-side dedup. Every publish may carry an
  application-level identity (`publish(topic, payload, { messageId })` —
  always stamped by `publishIdempotent`; also on batch/atomic/delayed
  publishes and forwarded across the cluster), and the bus remembers each
  `(topic, messageId)` that entered a dedup-enabled subscriber's queue for
  `windowMs` (default: the bus's publish-side idempotency window, 60 s).
  A re-arrival within the window — via durable-log replay, ack-timeout /
  nack redelivery, or a republished retry — is suppressed before the queue:
  no backpressure budget, no throttle token, and no sequence gap (the
  baseline advances over the deliberate skip, like a content-filtered
  message). Only identified messages participate; an identity that aged out
  of the window is "unknown" and delivered again. Within the window, dedup
  wins over at-least-once: redeliveries are suppressed instead of requeued
  (an operator's `replayDeadLetter` stays a deliberate fresh chance and
  bypasses the window). Pass a stable `consumerId` with
  `EventBusOptions.durableLogDir` to journal the window to
  `__dedup.jsonl` — a restarted bus rehydrates it, so crash recovery cannot
  double-deliver on resume. Suppressions are counted in
  `getStats().dedupDropped` (per topic and global) and exported as
  `eventbus_dedup_dropped_messages_total`. The window is revisable
  without re-subscribing (EB-295, via
  `setDeduplicateMessages(subId, { windowMs?, maxEntries? })`): a
  subscription that opted into `deduplicateMessages` is retuned, and
  (EB-536) a never-opted-in subscription is enabled live instead of
  refusing — `true` or an object patch resolves through the
  subscribe-time rule (bus default, then the publish-side idempotency
  window / `10_000`), builds a fresh empty table (messageIds
  delivered before the enable are not retro-suppressed), and carries
  no `consumerId`, so nothing is journaled and a restart restores the
  un-enabled state; `null` on a never-enabled subscriber is a silent
  no-op. Any value that fails the subscribe-time rule (`windowMs` a
  positive finite number, `maxEntries` a positive integer) throws
  `RangeError`; only the fields provided move, and an illegal value
  leaves both live values untouched. Only
  the window and the bound move: the `consumerId` and the recorded
  `(topic, messageId)` table are untouched — entries already seen stay
  seen — and the new values govern from the next arrival, which reads
  the live values: shrinking the window clears entries already past
  the new horizon on the next arrival, widening it extends every
  recorded entry, and tightening `maxEntries` evicts the oldest
  entries down to the new bound on the next arrival. A revision that
  provides neither field, and one identical to the current window, are
  no-ops with no audit. Every success is audited as
  `deduplicate_messages_revised`
  (`{ windowMs: <number>, oldWindowMs: <number | null>, maxEntries: <number>, oldMaxEntries: <number | null> }` — the old side is `null` on an enable).
  (Real-time systems: dedup window governance.)
- **Per-key publish-order delivery** (in `src/bus.ts`, via
  `publish(topic, payload, { key })` — also on batch/atomic/delayed/idempotent
  publishes): every keyed message carries a per-key sequence number assigned
  by the bus at admission in publish order (schedule time for delayed
  deliveries, fan-out for direct publishes; `publishAtomic` draws from a
  shadow cursor so a rejected batch consumes nothing), and each subscriber
  receives same-key messages in strict publish order across topics. When a
  keyed message would arrive out of order — a delayed schedule fanning out
  after a live publish with a higher keySeq — it waits in a per-(subscriber,
  key) reorder buffer, pre-queue (no backpressure budget consumed, no filter
  or throttle evaluated yet), until its predecessors are admitted; different
  keys have independent buffers and never block each other, and unkeyed
  messages bypass the gate entirely. The baseline rule mirrors gap
  detection: the first keyed message fanned out to a subscriber for a key
  establishes its expectation — a late joiner never hangs on pre-subscription
  keySeqs. Every wait terminates: keySeqs that will never be fanned out to a
  subscriber are marked skipped (published to non-matching topics, at
  schedule time for delayed and at fan-out for direct; cancelled/expired/shed
  delayed schedules; filtered replay), so the expectation cascades past
  them instead of hanging. Consumer-group members each observe an ordered
  subsequence (a keyed message assigned to one member advances the others'
  baselines past it). The keySeq rides the durable-log record, so replay
  preserves per-key order and a restarted bus reseeds its cursors instead of
  renumbering. `getStats().keyedReorderedMessages` counts buffered messages;
  `src/metrics.ts` renders `eventbus_keyed_reordered_messages_total`. Composes
  with batch delivery, reliable ACK, health probing, and delivery shaping —
  the gate runs before the queue, so downstream features see messages in
  order.
- **Causal (happens-before) delivery** (in `src/bus.ts`, via
  `publish(topic, payload, { causal: { source?, clock } })` and opt-in
  `subscribe(pattern, handler, { causal: true | { maxBufferPerSource? } })`):
  the producer numbers each causal source with monotonically increasing
  integer clocks starting at 0 (`source` defaults to the alias-resolved
  topic; an explicit source orders messages across topics — a saga's
  steps, a multi-topic transaction), and a causal subscriber delivers them
  in happens-before order per source: a message is delivered if and only
  if its clock equals the source's next expected clock; an early arrival
  waits in a per-source reorder buffer — pre-queue, no backpressure budget
  consumed, no filter or throttle evaluated yet — until its dependencies
  are admitted, and each admission advances the expectation and releases
  buffered successors in clock order. A regressed clock (below the
  expectation — a duplicate or a late arrival from before the horizon) is
  delivered immediately without moving the expectation backwards. Messages
  without a causal clock bypass the gate entirely and never disturb any
  source's expectation. Composes with per-key publish-order delivery: for
  a keyed causal message the causal gate runs first — happens-before order
  takes precedence over publish (keySeq) order — and an admitted message
  then goes through the keyed gate as usual; keyed messages without a
  clock keep their exact keyed behavior. Every wait terminates: each
  per-source buffer is bounded (`maxBufferPerSource`, default 1000) — on
  overflow the oldest buffered message is dropped (drop-oldest) and the
  expectation advances past it, so a dependency that never arrives cannot
  wedge the stream; clocks that will never be fanned out (non-matching
  topics, group assignment to another member, filtered replay) are marked
  skipped so the expectation cascades past them; buffered messages keep
  their TTL deadline and one that expires while waiting is dropped as
  expired at release — never resurrected. The clock rides the durable-log
  record, so replay restores happens-before order across restarts.
  `getStats().causalBuffer` reports `{ depth, droppedMessages,
  regressedMessages }` (plus per-subscriber `causalBufferDepth(subId)`),
  and `src/metrics.ts` renders `eventbus_causal_buffer_depth`,
  `eventbus_causal_buffer_dropped_messages_total`, and
  `eventbus_causal_buffer_regressed_messages_total`. Disabled by default —
  without the opt-in the subscriber builds no buffers and tracks no
  clocks: zero overhead, zero behavior change. Invalid clocks
  (non-integer, negative) and buffer bounds throw `RangeError`.
  The bound itself is revisable without re-subscribing (EB-291, via
  `setCausal(subId, maxBufferPerSource)`): only a subscription that opted into `causal` at
  subscribe time can be retuned — a never-opted-in subscription throws `RangeError`, as does any bound
  that fails the subscribe-time rule (a positive integer). Only the bound moves: the per-source
  expectations, the skipped-clock sets, and the already-buffered messages are untouched, so lowering
  the bound below the live buffer depth sheds on the next arrival from that source (the oldest buffered
  message is dropped and the expectation advances past it, exactly like the subscribe-time bound) while
  raising it admits more early arrivals at once — no active cleanup, no drain, no re-registration. A
  revision identical to the current bound is a no-op with no audit. Every success is audited as
  `causal_revised` (`{ maxBufferPerSource: <number>, oldMaxBufferPerSource: <number> }`). (Real-time
  systems: causal delivery governance.)
  A live bus-level default (EB-503, via
  `setDefaultCausal(opts | null, actor = 'system')` /
  `getDefaultCausal()`) decides the `maxBufferPerSource` a new
  subscriber falls back to when it opts into `causal` but omits the
  bound — the priority chain is subscriber-explicit > bus default >
  built-in 1000. `true` takes the whole default, and `{}` opts in and
  takes the whole default too. The revision only affects subscribers
  that join after it; an already-subscribed causal subscriber keeps
  the bound, the per-source expectations, the skipped-clock sets, and
  the already-buffered messages it was baked with, and the
  per-subscriber revision (`setCausal`) still revises such a
  subscriber one at a time without touching the bus default. The
  default never enables causal delivery: a subscriber that does not
  opt into `causal` is untouched by it. Out of the box there is no
  default; there is no construction-time option, the default never
  enters a config snapshot, and a restart restores the unset default.
  Every success is audited as `default_causal_revised` (`{ previous,
  causal }`, `null` when the default is unset; only the bound is
  recorded).
- **Barrier cut markers** (EB-98, in `src/bus.ts`, via
  `publish(topic, payload, { barrier: { epoch } })` and opt-in
  `subscribe(pattern, handler, { barrier: true | { maxHeldMessages? } })`):
  a consistency cut point across the subscriber's whole delivery stream —
  the cross-topic barrier per-source causal clocks cannot express
  (config switches, snapshot boundaries). A barrier publish is
  control-plane: it consumes no per-topic sequence number (`seq` 0, the
  EB-13 counter never advances, no gap), is never written to the durable
  log, never becomes a retained message, and skips schema / rate-limit /
  compression / signing — but still passes the ACL, so unauthorized
  publishers cannot inject cut markers. Each opted-in subscriber arms on
  the first barrier with a higher epoch than any seen (epochs must be
  strictly increasing per subscriber; an out-of-order barrier is
  discarded, counted, and audited as `barrier_dropped`): the barrier
  itself is delivered as a control message (`msg.barrier.epoch`, user cut
  metadata in `msg.payload` verbatim), and every message arriving after
  it in delivery order is held pre-queue until the barrier is handed to
  the handler — then released at once, re-injected through the normal
  pipeline. The barrier gate runs before the causal gate, so
  happens-before order is preserved on both sides of the cut.
  Subscribers that did not opt in never see barrier messages. Every hold
  terminates: the hold buffer is bounded (`maxHeldMessages`, default
  1000) — on overflow the gate fails open (releases everything held,
  disarms, counted in `getStats().barrier.overflowedHolds`); a barrier
  shed by backpressure before delivery also releases fail-open.
  The bound itself is revisable without re-subscribing (EB-292, via
  `setBarrier(subId, maxHeldMessages)`): only a subscription that opted into `barrier` at
  subscribe time can be retuned — a never-opted-in subscription throws `RangeError`, as does any bound
  that fails the subscribe-time rule (a positive integer). Only the bound moves: the epoch tracking
  (`lastEpoch`, `armedEpoch`) and the already-held messages are untouched, so lowering the bound below
  the live held count fails open on the next arrival (everything held is released at once and the
  barrier is disarmed, exactly like the subscribe-time bound) while raising it admits more held
  messages at once — no active cleanup, no drain, no re-registration. A revision identical to the
  current bound is a no-op with no audit. Every success is audited as `barrier_revised`
  (`{ maxHeldMessages: <number>, oldMaxHeldMessages: <number> }`). (Real-time
  systems: barrier delivery governance.)
  A live bus-level default (EB-504, via
  `setDefaultBarrier(opts | null, actor = 'system')` /
  `getDefaultBarrier()`) decides the `maxHeldMessages` a new
  subscriber falls back to when it opts into `barrier` but omits the
  bound — the priority chain is subscriber-explicit > bus default >
  built-in 1000. `true` takes the whole default, and `{}` opts in and
  takes the whole default too. The revision only affects subscribers
  that join after it; an already-subscribed barrier subscriber keeps
  the bound, the epoch tracking (`lastEpoch`, `armedEpoch`), and the
  already-held messages it was baked with, and the per-subscriber
  revision (`setBarrier`) still revises such a subscriber one at a
  time without touching the bus default. The default never enables
  barrier delivery: a subscriber that does not opt into `barrier`
  never sees barrier control messages and is untouched by it. Out of
  the box there is no default; there is no construction-time option,
  the default never enters a config snapshot, and a restart restores
  the unset default. Every success is audited as
  `default_barrier_revised` (`{ previous, barrier }`, `null` when the
  default is unset; only the bound is recorded).
  `getStats().barrier` reports `{ publishedBarriers, droppedBarriers,
  heldMessages, releasedMessages, overflowedHolds }`. See "Barrier cut
  markers" below for the delayed / retained / replay combination matrix.
- **Delayed delivery** (in `src/bus.ts` + `src/delayed.ts`, via
  `publishDelayed(topic, payload, { delayMs } | { deliverAt })`): the message
  waits in a timer min-heap and fans out once the bus clock reaches its due
  time. Returns a delay id; `cancelDelayed(id)` cancels a pending delivery
  (`false` for unknown/already-resolved ids — never throws). Admission
  semantics are deliberate: schema validation fails fast at schedule time
  (rejection returns no id and is counted like a `publish` rejection), but
  the message consumes no sequence number, writes no durable-log message
  record, and burns no rate-limit budget until it actually fans out — at
  which point it goes through the full publish pipeline exactly as if
  published at that moment. Bus-wide delayed capacity budget (EB-384, via
  `EventBusOptions.maxDelayedEntries`, retuned live with
  `bus.setDelayedCapacity(maxEntries, actor?)` / read with
  `bus.getDelayedCapacity()`): at most that many schedules may sit
  pending across the whole bus. A schedule attempted at the budget is
  refused fail-fast — it returns `undefined`, counts in the topic's
  `rejectedMessages` and `delayedCapacityRejected` (plus the bus-wide
  totals), and fires `onAdmissionRejected` with reason
  `'delayed-capacity'` — with zero other side effects: no publisher or
  key rate-limit token burned, no key sequence consumed, no id minted,
  nothing in the heap, nothing on disk. The gate runs after alias
  resolution and the topic-pause gate and before any token is taken, so
  the refusal is attributed to the resolved concrete topic. Tightening
  the budget never evicts schedules already pending — they drain
  naturally and admission resumes once the count drops below the new
  budget — while loosening takes effect for the very next attempt; `0`
  refuses every new schedule and `undefined` restores unlimited.
  `publishDelayedBatch` inherits the gate entry by entry, so one refused
  entry rolls the whole batch back. Restart recovery rebuilds persisted
  schedules without consulting the budget, and the revision itself is
  live-only (a restart restores the construction-time option). Revisions
  are audited as `delayed_capacity_revised` (`null` stands for
  unlimited); an identical revision is a no-op with no audit, and an
  illegal value throws `RangeError` with the live budget untouched.
  Per-topic delayed capacity (EB-385, via
  `bus.setTopicDelayedCapacity(topic, maxEntries, actor?)` / read with
  `bus.getTopicDelayedCapacity(topic)` / listed with
  `bus.listTopicDelayedCapacities()`): the same gate one dimension
  narrower — at most that many schedules may sit pending for one
  concrete topic, so one topic's retry storm cannot crowd out healthy
  topics the way a bus-wide cut would. The gate runs after the bus-wide
  gate, so when both budgets are full the refusal is attributed to the
  bus-wide gate (`'delayed-capacity'`); a per-topic refusal counts in
  the topic's `rejectedMessages` and `topicDelayedCapacityRejected`
  and fires `onAdmissionRejected` with reason
  `'topic-delayed-capacity'`, with the same zero-side-effect semantics.
  Tightening never evicts that topic's pending schedules and loosening
  takes effect for the very next attempt; `0` refuses every new
  schedule for the topic and `undefined` clears the topic back to
  unlimited. Revisions are audited as
  `topic_delayed_capacity_revised` (`{ topic, maxEntries,
  oldMaxEntries }`, `null` for unlimited); an identical revision is a
  no-op with no audit. Per-topic budgets are live-only and do not
  survive a restart — unlike the bus-wide budget, which restores its
  construction-time option — and restart recovery rebuilds persisted
  schedules without consulting any budget. `publishDelayedBatch`
  inherits the gate entry by entry, so one refused entry rolls the
  whole batch back.
  Per-key delayed capacity (EB-389, via
  `bus.setKeyDelayedCapacity(topic, key, maxEntries, actor?)` / read with
  `bus.getKeyDelayedCapacity(topic, key)` / listed with
  `bus.listKeyDelayedCapacities()`): the same gate one dimension
  narrower still — at most that many schedules may sit pending for one
  concrete (topic, key) pair, so one key's retry storm cannot crowd out
  the other keys on the same topic the way a per-topic cut would. The
  gate runs after the per-topic gate, so when several budgets are full
  the refusal is attributed to the earliest gate — bus-wide
  (`'delayed-capacity'`), then per-topic (`'topic-delayed-capacity'`),
  then per-key (`'key-delayed-capacity'`); a per-key refusal counts in
  the topic's `rejectedMessages` and `keyDelayedCapacityRejected` with
  the same zero-side-effect semantics. Unkeyed schedules bypass the
  per-key gate (there is no key to cap) but stay under the bus-wide
  and per-topic budgets. Tightening never evicts that pair's pending
  schedules and loosening takes effect for the very next attempt; `0`
  refuses every new schedule for the pair and `undefined` clears the
  pair back to unlimited. Revisions are audited as
  `key_delayed_capacity_revised` (`{ topic, key, maxEntries,
  oldMaxEntries }`, `null` for unlimited); an identical revision is a
  no-op with no audit. Per-key budgets are live-only and do not
  survive a restart, and restart recovery rebuilds persisted schedules
  without consulting any budget.
  TTL is stamped at schedule time: a message whose
  deadline passes before its due time is dropped as expired, never
  delivered. With `durableLogDir`, the schedule is persisted before
  `publishDelayed` returns (a seq-0 record carrying `deliverAt`), so a
  restart rebuilds pending timers; delivery records carry `deliverAt` /
  `delayId`, and cancellations/expiry-drops write tombstones, so a restart
  never resurrects or double-counts a resolved schedule. The wall-clock
  wake-up timer is unref'd (a pending delay never keeps the process alive),
  and due sweeps also run at the start of every flush, so advancing an
  injected clock past a `deliverAt` and publishing anything delivers
  deterministically in tests. `getStats().pendingDelayed` reports the
  scheduled count. Opt-in due-time jitter (EB-160, via
  `publishDelayed(..., { expiryJitterMs })`): spreads the due time by a
  random ±`expiryJitterMs` so a burst of schedules sharing one nominal
  `deliverAt` fans out over a window instead of in lockstep
  (thundering-herd protection). The jitter applies once, at schedule time:
  the timer heap, the durable-log schedule record, and the schedule-skew
  sampler all observe the jittered due time, so a restart rebuilds it,
  `cancelDelayed` is unaffected, and keyed schedules keep their
  schedule-time key order. The random draw comes from the injectable
  `EventBusOptions.delayJitterRandom` (default `Math.random`) — inject a
  scripted sequence in tests for determinism; schedules without jitter
  never draw from it. Invalid timing options throw `RangeError`; with a durable
  log, a non-JSON-serializable payload throws instead of scheduling
  something that could not survive a restart. Opt-in one-sided due-time jitter (EB-195, via
  `publishDelayed(..., { jitterMs })`): spreads the due time by a random
  offset in `[0, jitterMs)` — a staggered window that never fires early,
  so wall-clock-scheduled work (cron ticks, embargoed releases) keeps its
  "at-or-after" semantics while avoiding lockstep fan-out (thundering-herd
  protection for scheduled-task staggering). Composes with `expiryJitterMs`
  (the `jitterMs` draw comes first); accepted jittered schedules are counted
  in `getStats().jitteredDelayed`. Opt-in schedule-skew
  observability (EB-136, in `src/scheduleskew.ts`, via `new EventBus({
  scheduleSkew: {} })`): samples every fanned-out schedule's skew — the
  actual fan-out time minus its due time (`deliverAt`, the expected
  fan-out moment; no redundant timestamp is stamped) — into a bounded
  rolling window (default 1024, oldest evicted) with nearest-rank p50/p99.
  A clock that moved backwards clamps the sample at 0. `getStats()
  .delayedScheduleSkew` reports `{ samples, p50Ms, p99Ms, minMs, maxMs,
  meanMs }`, and `src/metrics.ts` renders
  `eventbus_delayed_schedule_skew_ms{quantile="0.5"|"0.99"}`. With
  `scheduleSkew: { alertThresholdMs, onScheduleSkew }`, every sample whose
  skew exceeds the threshold fires `onScheduleSkew` with `{
  scheduledFor, fannedOutAtMs, skewMs, topic, delayId }` — advisory only:
  a throwing callback is isolated and never breaks fan-out. Only
  schedules that actually fan out are sampled; cancelled, expired, and
  pause-shed/pause-buffered schedules never fan out and stay out of the
  distribution. Schedules rebuilt from the durable log sample exactly like
  live ones, and invalid options throw `RangeError`/`TypeError` from the
  constructor. Retune live with `bus.setScheduleSkew({ windowSize?,
  alertThresholdMs?, onScheduleSkew? })` (EB-303): only the fields
  provided move, the rest keep their live values — a tightened
  `windowSize` truncates the oldest samples down to the new bound at
  the next recorded sample, and a revised threshold / callback governs
  from the next sweep's alert check. A bus that never enabled
  `scheduleSkew` gains the tracker live on the first call instead
  (EB-548): `{}` takes every construction default (window 1024, no
  threshold, no callback), a partial object falls back per field, the
  fresh tracker starts with an empty window — schedules fanned out
  before the enable were never sampled — and the enable is live-only
  (a restart restores the unconfigured state). `null` on a
  never-enabled bus is a silent no-op. A closed bus refuses the
  revision and the enable; illegal values fail closed with the live
  tuning untouched; an identical or empty revision is a no-op with no
  audit. Audited as `schedule_skew_revised` (old and new values —
  `oldWindowSize` / `oldAlertThresholdMs` are `null` and
  `oldHasOnScheduleSkew` is `false` on the first enable; the callback
  recorded only as whether one is armed). Opt-in same-tick fan-out priority (EB-219, via
  `setDelayedTopicPriority(topicPattern, priority)`): when one sweep pass
  finds several schedules due at once, entries for higher-priority topics
  fan out first, so a burst of low-priority delayed traffic cannot starve
  a high-priority topic that became due in the same pass
  (`clearDelayedTopicPriority` removes a rule). Priority affects only
  ordering inside one sweep pass: it never changes when a schedule
  becomes due, never resets or extends any TTL/deadline, never reorders
  entries across different passes, and never reorders entries for the
  same topic (same-topic FIFO holds). Pattern matching follows the
  `setTopicTtl` convention (exact topic wins over patterns, earliest
  matching pattern wins); unmatched topics resolve to 0. With no
  priorities configured the sweep keeps its exact heap order — the
  feature is default-off with zero behavior change. Delayed-delivery
  priority by key (EB-253, via `setDelayedPriorityByKey(topicPattern, key, priority)` /
  `clearDelayedPriorityByKey(topicPattern, key)`): the key-level form of
  EB-219 — a matching key rule overrides any topic-level rule for that
  schedule (the key is more specific than the topic), and a schedule
  with no matching key rule falls back to the topic-level priority (0
  when neither matches); an unkeyed schedule never matches a key rule.
  Resolution is live at sweep/list time, not stamped at schedule time,
  so a rule set after scheduling applies to that schedule, a schedule
  published while a rule stands carries it until the rule is cleared,
  and clearing restores the topic-level priority. Within key rules an
  exact topic pattern wins over wildcard patterns, and between patterns
  the earliest-registered matching rule wins. Held schedules
  (EB-250/EB-252) keep their effective priority while held and fan out
  by it on the first sweep after resume; same-key cross-topic delivery
  still follows per-key order (EB-252), priority only orders the
  fan-out attempts. Read-only delayed-delivery
  inspection (EB-241, via `listDelayed(topicPattern?, { key? })`): snapshots every
  still-pending schedule as `{ delayId, topic, key, deliverAt, remainingMs, priority }` —
  identity and timing only, never the payload — in schedule order, so operators
  can govern the delayed queue (what is waiting, for which topic/key, and for
  how long) without disturbing it: listing fans nothing out, touches no heap,
  consumes no sequence number, counts nothing, and never sweeps, so it cannot
  drop an expired entry or arm a timer as a side effect. Only genuinely
  pending schedules appear — fanned-out, cancelled, and sweep-dropped entries
  never do, and a due entry past its effective deadline is excluded even
  before the next sweep runs, while a not-yet-due entry past its deadline is
  still pending (still cancellable, still counted by `pendingDelayed`) and
  still listed. Topic matching follows the `cancelDelayedByTopic` convention
  (exact topic or the same wildcard syntax as `subscribe`); a `key` filter
  narrows to that compaction key within the topic scope, and unkeyed
  schedules never match a key. Orthogonal to the cancel family: this only
  reads — cancelling still goes through `cancelDelayed` /
  `cancelDelayedByTopic` / `cancelDelayedByKey` / `cancelDelayedByPredicate`,
  whose semantics are unchanged. A non-string pattern/key throws `TypeError`,
  an empty one `RangeError`. Delayed-delivery rescheduling (EB-242, via
  `rescheduleDelayed(delayId, { delayMs | deliverAt })`): moves a pending
  schedule to a new due time while keeping its delay id, topic, key,
  payload, and every other schedule-time attribute — only `deliverAt`
  changes — so operators can defer or expedite a waiting message without
  cancelling and re-creating it (which would renumber its key sequence
  and lose its id). The old heap node is retired lazily and a fresh entry
  object re-enters the heap at the new due time; a new due time at or
  before now fans out on the next flush, and TTL/deadline state is
  preserved verbatim, so a schedule moved past its deadline expires at
  its new due time instead of delivering late. Unknown, fanned-out, or
  cancelled ids throw `RangeError` (fail-closed, unlike `cancelDelayed`'s
  no-op `false`), illegal timing throws before anything changes, and a
  successful move is audited as `delayed_rescheduled` (`{ delayId,
  topic, oldDeliverAt, deliverAt }`). One stated caveat: the reschedule
  itself is not persisted — restart recovery rebuilds the original due
  time from the first schedule record — so a reschedule that must
  survive a restart is done as cancel plus re-schedule instead.
  Delayed batch publishing (EB-243, via `publishDelayedBatch(entries)`):
  schedules many delayed deliveries in one call and returns one delay id
  per entry, in entry order, each entry carrying exactly the
  single-schedule semantics of `publishDelayed` for its topic, payload,
  key, and timing (`delayMs` or `deliverAt`, exactly one). The batch
  carries only that subset of delayed options — TTL, deadlines,
  traceparent, lanes, and jitter stay on single schedules. Atomicity
  follows the `publishBatch` convention, strengthened to fit a delay-id
  contract: every entry is fully validated before anything is
  scheduled, so one illegal entry rejects the whole batch with zero
  schedules; and because the result must be one id per entry, an entry
  that passes validation but is refused by admission (a shed, a schema
  rejection, a chaos fault) rolls back every entry already scheduled
  via `cancelDelayed` and throws, again leaving zero schedules behind.
  An empty batch returns `[]`.
  Delayed batch rescheduling by key (EB-244, via `rescheduleDelayedByKey(topicPattern, key, { delayMs | deliverAt })`): the bulk form of `rescheduleDelayed` (EB-242), scoped the way `cancelDelayedByKey` (EB-236) scopes a bulk cancel — by topic and key together, so moving one key's waiting messages never reaches into unrelated topics that happen to share the key. Each moved schedule keeps its delay id, topic, key, payload, and every other schedule-time attribute — only `deliverAt` changes — because each move goes through `rescheduleDelayed` itself, so the per-key sequence number is preserved and TTL/deadline state is preserved verbatim. A relative `delayMs` is priced once against the bus clock at call time, so every moved schedule lands on the same `deliverAt`. Returns `{ rescheduled, delayIds }` in schedule order; fanned-out, expired, and cancelled schedules are not counted, and an empty result returns `{ rescheduled: 0, delayIds: [] }`. Pattern, key, and timing are all validated before anything moves (a non-string pattern/key throws `TypeError`, an empty one or illegal timing `RangeError`), and each moved schedule is audited as `delayed_rescheduled` by its own `rescheduleDelayed` call. The same durability caveat as EB-242 applies per schedule: the move itself is not persisted, so a reschedule that must survive a restart is done as cancel plus re-schedule instead.
Delayed batch rescheduling by topic (EB-254, via `rescheduleDelayedByTopic(topicPattern, { delayMs | deliverAt })`): the bulk form of `rescheduleDelayed` (EB-242), scoped the way `getDelayedStats` scopes an aggregation — by topic alone, so moving one topic's waiting messages (every key, plus unkeyed schedules) never reaches into unrelated topics. Each moved schedule keeps its delay id, topic, key, payload, and every other schedule-time attribute — only `deliverAt` changes — because each move goes through `rescheduleDelayed` itself, so the per-key sequence number is preserved and TTL/deadline state is preserved verbatim (a schedule moved past its deadline expires at its new due time, exactly as a schedule originally due there would). A relative `delayMs` is priced once against the bus clock at call time, so every moved schedule lands on the same `deliverAt`. Returns `{ rescheduled, delayIds }` in schedule order; fanned-out, expired, and cancelled schedules are not counted, and an empty result returns `{ rescheduled: 0, delayIds: [] }`. Pattern and timing are all validated before anything moves (a non-string pattern throws `TypeError`, an empty one or illegal timing `RangeError`). Held schedules (EB-250/EB-252) are still movable: a hold only gates sweep fan-out, not the due time, so a held schedule keeps its hold after the move and fans out at the new due time on the first sweep after resume. Each moved schedule is audited as `delayed_rescheduled` by its own `rescheduleDelayed` call, and the same durability caveat as EB-242 applies per schedule. Orthogonal to `rescheduleDelayedByKey` (that moves a key's schedules by topic and key, this moves a whole topic's schedules) and to `extendDelayedTtlByTopic` (that extends a topic's schedules' life, this moves their due time). The predicate form `rescheduleDelayedByPredicate(topicPattern, predicate, { delayMs | deliverAt })` (EB-258) moves only the pending schedules whose payload/key satisfies `predicate(payload, key)` — the `cancelDelayedByPredicate` predicate shape applied to moving instead of cancelling — with the same single shared target due time, the same per-schedule `delayed_rescheduled` audit, and the same fail-closed rule: pattern, predicate, and timing are validated first, then every topic-matching entry is evaluated before any move, so a throwing predicate moves nothing. Held schedules stay held after the move, and an empty match returns `{ rescheduled: 0, delayIds: [] }`.
Delayed-delivery queue statistics (EB-246, via `getDelayedStats(topicPattern?)`): aggregates still-pending delayed deliveries by concrete topic as `{ total, byTopic }`, where each row is `{ topic, pending, earliestDeliverAt }` in first-appearance schedule order and `total` is the sum of the rows — so operators can see which topics are backlogged and how soon the next schedule for each is due, without enumerating every schedule. Read-only like `listDelayed`: it fans nothing out, touches no heap, consumes no sequence number, counts nothing in `getStats()`, writes no audit record, never sweeps, and carries no payload. What counts as pending is exactly `listDelayed`'s definition — fanned-out, cancelled, and sweep-dropped schedules never count, a due entry past its effective deadline is excluded even before the next sweep runs, and a not-yet-due entry past its deadline still counts — so `total` can be smaller than `getStats().pendingDelayed` (which counts the raw pending-set size) in exactly the due-expired-awaiting-sweep window. An optional pattern (exact topic or the same wildcard syntax as `subscribe`) scopes the aggregation; a non-string pattern throws `TypeError`, an empty one `RangeError`.
Delayed-delivery queue statistics by key (EB-248, via `getDelayedStatsByKey(key, topicPattern?)`): the `getDelayedStats` aggregation cut by one compaction key — `{ total, byTopic }` with one `{ topic, pending, earliestDeliverAt }` row per concrete topic holding that key's still-pending schedules, in first-appearance schedule order, so operators can see one key's backlog across topics without enumerating every schedule. Read-only like `getDelayedStats`: it fans nothing out, touches no heap, consumes no sequence number, counts nothing in `getStats()`, writes no audit record, never sweeps, and carries no payload. What counts as pending is exactly `listDelayed`'s definition, and an unkeyed schedule never matches a key. An optional pattern (exact topic or the same wildcard syntax as `subscribe`) scopes the aggregation to one topic family; a non-string key or pattern throws `TypeError`, an empty one `RangeError`.
Delayed-delivery TTL extension (EB-247, via `extendDelayedTtl(delayId, { ttlMs | deadlineAt })`): extends the life of a still-pending schedule without moving its due time, re-entering the timer heap, or renumbering its key sequence — the entry is mutated in place. The `ttlMs` form extends a per-message TTL (EB-149) and counts from fan-out time, so it lengthens the delivered message's life but does not rescue a schedule from its schedule-time expiry; the `deadlineAt` form extends the absolute deadline (and lifts any earlier schedule-time TTL deadline to the same instant, so the extension actually takes effect) and is the form for waiting life. Extension only ever lengthens life: a new value earlier than the current one, an unknown/fanned-out/cancelled id, a schedule carrying nothing the given form can extend, or illegal timing all throw `RangeError` (a non-string id `TypeError`) before anything changes, and a successful extension is audited as `delayed_ttl_extended`. An EDF-class schedule's EDF deadline is a scheduling deadline, not an expiry deadline, so it is never extended — for EDF schedules the `deadlineAt` form extends only a schedule-time TTL deadline when one exists. The extension does not sweep or fan anything out, and like EB-242 it is not persisted: restart recovery rebuilds the original TTL/deadline, so an extension that must survive a restart is done as cancel plus re-schedule instead.
Delayed-delivery TTL extension by key (EB-249, via `extendDelayedTtlByKey(topicPattern, key, { ttlMs | deadlineAt })`): the bulk form of `extendDelayedTtl`, scoped by topic and key together like `rescheduleDelayedByKey` — one uniform TTL/deadline extension applied to every still-pending schedule carrying that key in matching topics, returning `{ extended, delayIds }` in schedule order. Each hit goes through `extendDelayedTtl` itself, so only the life moves (never `deliverAt`, never a heap re-entry, never a key-sequence renumber, never a fan-out) and each hit is audited as `delayed_ttl_extended`; an EDF schedule's EDF deadline is never extended, only its schedule-time TTL deadline when one exists. Fail-closed as a batch: the pattern, key, and timing are validated first, then every hit is checked for extendability — a hit carrying nothing the given form can extend, or a new deadline earlier than that hit's governing deadline, throws `RangeError` with zero changes. Fanned-out, cancelled, and sweep-dropped schedules are not counted, and an empty match returns `{ extended: 0, delayIds: [] }`. Like the single extension it is not persisted: restart recovery rebuilds the original TTL/deadline.
Delayed-delivery sweep hold (EB-250, via `holdDelayedTopic(topicPattern)` / `resumeDelayedTopic(topicPattern)`): pauses only the sweep fan-out of already-scheduled delayed deliveries for an exact topic or wildcard pattern — held entries stay pending (still counted by `listDelayed`/`getDelayedStats`), keep their `deliverAt`, deadline, TTL, and key sequence verbatim, and are never expired, shed, or buffered while held; new `publishDelayed` schedules for a held topic still schedule normally. Resuming fans overdue entries out on the next sweep under the unchanged expiry rule (an entry past its deadline at resume time is dropped, never delivered late). Repeat hold/resume are idempotent no-ops returning false with no second audit record; a new hold/resume is audited as `delayed_topic_held`/`delayed_topic_resumed`. Orthogonal to `pauseTopic` (EB-88), which governs new-publish admission while this governs only waiting schedules. Held state is in-memory only: a restart rebuilds schedules unheld.
Delayed-delivery TTL extension by topic (EB-251, via `extendDelayedTtlByTopic(topicPattern, { ttlMs | deadlineAt })`): the bulk form of `extendDelayedTtl`, scoped by topic alone like `getDelayedStats` — one uniform TTL/deadline extension applied to every still-pending schedule in matching topics, returning `{ extended, delayIds }` in schedule order. Each hit goes through `extendDelayedTtl` itself, so only the life moves (never `deliverAt`, never a heap re-entry, never a key-sequence renumber, never a fan-out) and each hit is audited as `delayed_ttl_extended`; an EDF schedule's EDF deadline is never extended, only its schedule-time TTL deadline when one exists. Fail-closed as a batch: the pattern and timing are validated first, then every hit is checked for extendability — a hit carrying nothing the given form can extend, or a new deadline earlier than that hit's governing deadline, throws `RangeError` with zero changes. Fanned-out, cancelled, and sweep-dropped schedules are not counted, and an empty match returns `{ extended: 0, delayIds: [] }`. Orthogonal to `extendDelayedTtlByKey` (that scopes by topic and key together, this scopes by topic alone). Like the single extension it is not persisted: restart recovery rebuilds the original TTL/deadline. The predicate form `extendDelayedTtlByPredicate(topicPattern, predicate, { ttlMs | deadlineAt })` (EB-260) extends only the pending schedules whose payload/key satisfies `predicate(payload, key)` — the `rescheduleDelayedByPredicate` predicate shape applied to life extension instead of moving — with the same per-schedule `delayed_ttl_extended` audit and the same fail-closed rule: pattern, predicate, and timing are validated first, then every topic-matching entry is evaluated before any extension, so a throwing predicate extends nothing, and then every hit is checked for extendability before anything moves. Held schedules stay held after the extension, and an empty match returns `{ extended: 0, delayIds: [] }`.
Delayed-delivery sweep hold by key (EB-252, via `holdDelayedByKey(topicPattern, key)` / `resumeDelayedByKey(topicPattern, key)`): pauses only the sweep fan-out of already-scheduled delayed deliveries for one compaction key in an exact topic or wildcard pattern — held entries stay pending (still counted by `listDelayed`/`getDelayedStats`/`getDelayedStatsByKey`), keep their `deliverAt`, deadline, TTL, and key sequence verbatim, and are never expired, shed, or buffered while held; new `publishDelayed` schedules for a held topic and key still schedule normally, and schedules with a different key (or the same key in a non-matching topic) fan out normally. Resuming fans overdue entries out on the next sweep under the unchanged expiry rule (an entry past its deadline at resume time is dropped, never delivered late). A same-key schedule in another topic is not held by the hold, but per-key order still couples it to the earlier held schedule: it waits and then delivers in schedule order after the resume. Repeat hold/resume are idempotent no-ops returning false with no second audit record; a new hold/resume is audited as `delayed_key_held`/`delayed_key_resumed` (registered in the subscription-audit action allowlist). Orthogonal to `holdDelayedTopic` (EB-250), which holds a whole topic: the two compose, and resuming one never releases the other. Held state is in-memory only: a restart rebuilds schedules unheld.
Delayed-delivery sweep hold by predicate (EB-262, via `holdDelayedByPredicate(topicPattern, predicate)` / `resumeDelayedByPredicate(topicPattern, predicate)`): the predicate-scoped form of the sweep hold — it holds only the still-pending schedules in matching topics whose payload/key satisfies `predicate(payload, key)` (the `cancelDelayedByPredicate` predicate shape), each audited as `delayed_predicate_held` / `delayed_predicate_resumed` (`{ topicPattern, delayId }`). Unlike the topic/key holds, which are standing rules, a predicate hold is a snapshot: only schedules pending at hold time are recorded, so a schedule published during the hold still schedules normally and fans out on its own due time. Held entries stay pending (still counted by `listDelayed`/`getDelayedStats`), keep their `deliverAt`, deadline, TTL, and key sequence verbatim, and are never expired, shed, or buffered while held; resuming fans overdue entries out on the next sweep under the unchanged expiry rule (an entry past its deadline at resume time is dropped, never delivered late), and the resume itself fans nothing out. The predicate hold is an independent hold source: resuming it releases only the predicate hold (an entry also held by topic or key stays held), and resume re-evaluates the predicate over the held set — an entry the predicate no longer selects stays held. Re-holding an already-held entry is an idempotent no-op (not counted twice, no second audit), an empty match returns `{ held: 0, delayIds: [] }`, and a throwing predicate fails closed (zero held on hold, zero released on resume). Held state is in-memory only: a restart rebuilds schedules unheld.
- **Shadow subscriber traffic mirroring** (in `src/bus.ts`, via
  `subscribe(pattern, handler, { shadow: true | { queueSize?,
  dropPolicy? } })`): the subscription becomes a shadow subscriber — it
  receives a full copy of production traffic for regression / load-test
  validation, in its own independent queue with its own backpressure
  policy, and it can never disturb production. The mirror is excluded from
  the `publish` fan-out width (`matched`/`accepted`), from the topic's
  `subscriberCount`, and from `deliveredMessages`/`droppedMessages`/
  `sequenceGaps` and every topic/group stat; shadow deliveries are tracked
  in independent counters only — `shadowed`/`dropped` per subscriber in
  `getStats().shadows`, `shadowedMessages`/`shadowDroppedMessages`
  bus-wide, and `eventbus_shadowed_messages_total` /
  `eventbus_shadow_dropped_messages_total` in `src/metrics.ts`. A shadow
  subscriber never joins group assignment: it cannot steal a consumer
  group's copy, advance the assignment watermark, or touch committed
  offsets (`commitOffset`). A throwing shadow handler is swallowed — it
  never breaks the flush loop or affects production delivery, and the
  message still counts as shadowed, exactly like production counts a
  throwing handler's message as delivered. The shadow queue is sized by
  `ShadowSubscribeOptions` (falling back to the subscription's own
  `queueSize`/`dropPolicy`); a saturated shadow sheds only its own copy.
  The shadow copy bypasses the per-subscriber ordering gates (keyed /
  causal) — it mirrors fan-out order — and skips sequence-gap tracking
  (loss is visible in the shadow `dropped` counter); TTL expiry still
  discards an unexpired-in-time copy, uncounted. Incompatible options fail
  fast with `RangeError`: `subscribeReliable` and `subscribeToGroup`
  reject `shadow` outright, and within `subscribe` so do
  `resumeFromSeq`/`resumeFromTime`, `throttle`, `deliveryShaping`,
  `rateLimit`, `healthProbe`, `batch`, `causal`, `deduplicateMessages`,
  `keyHotspot`, and `ackLatency` — a shadow mirror is a plain
  live-traffic tap. The passive observability knobs compose normally:
  `filter` (a throwing filter still propagates to the publish call, like
  production), `deliveryLatency`, `lagMonitor`, `latencySlo`,
  `onBackpressure`, `onDrained`. Disabled by default — without the opt-in
  the subscriber builds no shadow state: zero overhead, zero behavior
  change. Invalid shadow tuning throws `RangeError` (`TypeError` for a
  non-object value).

## Multi-tenant namespaces

`bus.createNamespace(prefix)` registers a tenant scope and returns a
thin handle; topics inside namespace `t1` are stored as `t1/<topic>`:

```ts
const t1 = bus.createNamespace('t1');          // NamespaceHandle
const t2 = bus.createNamespace('t2');

t1.subscribe('**', (msg) => { /* every t1 topic; never t2's */ });
t1.publish('orders', { id: 1 });               // → concrete topic `t1/orders`
t2.publish('orders', { id: 2 });               // → concrete topic `t2/orders`
```

Semantics:

- **Isolation is between tenants.** A namespaced publish resolves to
  the concrete `<prefix>/<topic>` and runs the *full* admission
  pipeline on it — ACL, schema, rate limit, TTL, idempotency, durable
  log — exactly like a global publish. A namespaced subscribe matches
  the sub-topic after the prefix, so `**` receives everything in the
  namespace and structurally cannot reach another namespace's topics.
  The global bus (no namespace) is the admin view and still sees every
  topic.
- **Escape attempts are denied.** Topics/patterns passed with a
  namespace must not contain `/` — `publish('t2/x', …, { namespace:
  't1' })` throws `NamespaceDeniedError` (as does any `/` in a
  namespaced topic). Unknown namespaces throw `RangeError`.
- **Flags.** `createNamespace(prefix, { allowPublish: false })` makes a
  read-only scope (publishes → `NamespaceDeniedError`);
  `allowSubscribe: false` makes a write-only scope.
  `bus.setNamespaceOptions(prefix, { allowPublish?, allowSubscribe? })`
  (EB-386) revises the flags live, partially — only the flags provided
  move — without deleting and re-creating the namespace: the next
  publish/subscribe admission already reads the new flags, while
  in-flight deliveries and existing subscriptions are unaffected
  (denying subscribe blocks only new subscriptions). The change is
  audited as `namespace_options_revised` (prefix plus previous and new
  flags); a re-affirmation is a no-op. Unlike `deleteNamespace`
  (which still refuses a namespace with live subscribers or retained
  durable-log entries) and `applyConfig` (whose delete-then-create
  modify still fails on a live namespace), this is the targeted live
  path — and unlike `setNamespaceQuota` (EB-162, publish budgets) it
  moves only admission flags, never quotas, durable-log entries, or
  subscribers. The revision is live-only: a restart restores the
  `createNamespace` values.
- **Lifecycle.** `getNamespaces()` snapshots prefix, flags, and live
  subscriber counts. `deleteNamespace(prefix)` throws
  `NamespaceNotEmptyError` while live subscribers or retained
  durable-log entries remain, and `RangeError` for an unknown prefix.
- **Durable log.** With `durableLogDir`, each namespace gets a child
  `DurableTopicLog` under
  `<durableLogDir>/namespaces/<url-encoded-prefix>/`: namespaced
  publishes append there, and namespaced replays (`resumeFromSeq` /
  `resumeFromTime`) read from it. Re-registering a namespace recovers
  its on-disk history (sequence/stats cursors reseeded, like the root
  log's construction-time recovery).
- **Stats & metrics.** `getStats()` gains per-namespace aggregates
  (derived from the existing per-topic `TopicStats`), and
  `getStats().durableLog.namespaces` rows carry each child log's
  segment/retention/corrupt counts plus its side-journal line counts
  (`offsetEntries` / `dedupEntries` / `publishDedupEntries`, the
  totals that drive each journal's compaction trigger; subscriber
  dedup journals to the child log, while offset commits and
  publish-dedup claims journal to the root log, whose same three
  counts sit on the root `durableLog` row); Prometheus
  exposition adds `eventbus_namespace_published_messages_total{namespace}`
  and `eventbus_namespace_subscribers{namespace}`. Both are omitted
  entirely when no namespace is registered, so a namespace-free bus is
  byte-for-byte identical to before.
- **Deliveries name the concrete topic** (`t1/orders`): the handle is a
  scope, not a rename.
- **Tenant quotas (EB-162).** `bus.setNamespaceQuota(namespace, pattern,
  opts)` installs a per-tenant publish budget over a sliding window
  (default 60 s), keyed by `(namespace, topic-pattern)` — the
  multi-tenant capacity control for a bus shared by tenants. Hard
  limits (`messageLimit`, `byteLimit`) shed publishes in the admission
  phase with reason `'tenant-quota'` (no sequence number, no
  durable-log write, no rate-limit budget — invisible to gap
  detection); soft thresholds (`softMessages`, `softBytes`) fire one
  latched `tenant_quota_warning` audit event per excursion. Patterns
  match the namespace-resolved concrete topic with the usual
  precedence (exact `(namespace, topic)` wins, earliest-registered
  pattern wins); the `namespace` additionally scopes the rule (`'*'`
  matches every namespace including the global bus).
  `bus.clearNamespaceQuota(namespace, pattern)` removes a rule;
  re-setting one keeps its accumulated usage so a tightened limit
  bites immediately. `getStats()` gains `tenantQuotaShedMessages` and
  per-rule `namespaceQuotas` (usage vs. quota); Prometheus exposition
  adds `eventbus_tenant_quota_bytes_total{namespace,pattern}`. Like
  the other per-topic rules, write quota patterns against concrete
  `t1/<topic>` forms (`t1/**` won't match `t1/orders` — see the
  implementation note below).

Implementation note (deliberate deviation): the bus's wildcard segments
split on `.` only — `/` is a literal character *inside* a segment. That
means the string pattern `t1/**` is a single literal segment matching
nothing but the exact topic `t1/**`, so a namespaced `**` is *not*
translated to the string `t1/**`. Instead the namespace compiles to a
regex prefix `^t1/` over the user's pattern (`**` → `^t1/.*$`), which
is exactly equivalent to string-prefixing wherever string-prefixing
works, and correct where it doesn't. The registered pattern *string*
stays the readable `t1/<pattern>` form. The same literal-`/` property
keeps the EB-15 publish-side prefix index sound: index keys are computed
as `<prefix>/<literal-dot-prefix>`, a candidate key of every concrete
`<prefix>/…` topic. One corollary for operators: no single pattern
covers a whole namespace subtree in TTL / rate-limit / schema / ACL
rule tables (e.g. `t1/**` won't match `t1/orders`) — write
namespace-aware rules against concrete `t1/<topic>` forms. Cluster
advertisement of a leading-`**` namespaced pattern (`t1/**`) likewise
carries hub-native scope; namespace-aware federation is out of scope.

## Subscription migration

`exportSubscription` / `importSubscription` / `completeMigration` /
`cancelMigration` move one subscription — backlog, options, ack position
and lease — from one `EventBus` instance to another without losing or
duplicating messages (EB-82). The flow is:

```ts
// 1. Source: pause delivery and take the snapshot.
const snapshot = source.exportSubscription(sub.id);
if (snapshot === null) throw new Error('nothing to export');
// 2. Target: rebuild the subscription. The handler cannot travel in the
//    snapshot (functions don't cross instances) — you supply it here:
//    a reliable (Delivery) handler for reliable snapshots, a batch
//    handler for batched ones.
const { subId } = target.importSubscription(snapshot, (msg) => { /* ... */ });
// 3a. Source: the target has taken over — unsubscribe the source copy.
source.completeMigration(snapshot.handoffToken);
// ...or 3b. Source: abort the migration — resume delivery where it paused.
source.cancelMigration(snapshot.handoffToken);
```

The snapshot carries: the pattern as registered (pre-namespace
translation) plus the namespace name; the serializable subscribe options;
the committed ack position (`ackCommittedSeq`); the remaining lease time;
a backlog stats reading; and every undelivered message in delivery order —
in-flight reliable deliveries first (ascending delivery seq), then the
queued backlog (FIFO). The message envelopes travel by reference (no deep
clone); moving a snapshot across processes (e.g. as JSON) needs JSON-safe
payloads and option values, which is the caller's responsibility.

Guarantees: acked messages are absent from the snapshot by construction
and are never re-delivered; unacked messages are taken out of the source
ack tracker *without* requeueing, so the source never redelivers them and
the target delivers each exactly once; the handoff token is single-use
per importing instance, so one snapshot can never double-subscribe the
target; the target's `Delivery.seq` numbering continues the source's
committed position. Export pauses delivery on the source (the drain skips
the migrating subscriber; the backlog stays queued, nothing is dropped by
the pause) while the subscription keeps counting as live in `getStats()`
(`migratingSubscribers`). Import re-runs the normal subscribe path, so
unknown namespaces, ACL denials and invalid options fail fast exactly like
a fresh subscribe; a failed import consumes no token, so you can fix the
cause and retry.

**Config-only restore (EB-245).** `importSubscriptionSnapshot(snapshotOrBatch, handler)`
rebuilds subscription *definitions* from stored snapshots without moving any
traffic: the pattern, namespace, serializable options and remaining lease are
restored, but `pendingMessages` are validated and never enqueued — no historical
message is replayed, so a disaster-recovery rebuild cannot resurrect stale
backlog. Validation is strict and atomic: every snapshot in a batch is checked
up front (format, version 1, unknown top-level fields rejected, well-formed
stats), so one bad snapshot fails the whole batch with zero writes. Restore is
idempotent per handoff token and returns `{ restored, skipped }` — presenting a
snapshot whose restored subscription still exists counts as skipped, never a
second subscription. This is the counterpart to the live migration above: use
`importSubscription` when a subscription moves with its backlog, and
`importSubscriptionSnapshot` when a whole subscription topology is rebuilt from
stored snapshots.

Honest boundaries — read before relying on them:

- **Non-serializable options don't migrate.** Content filters and
  lifecycle callbacks (`filter`, `onBackpressure`, …) are functions; they
  are listed openly in `snapshot.unsupportedOptions`, never dropped
  silently. The target must re-attach its own.
- **In-flight handler executions at export time are the caller's
  responsibility.** A source handler still running when its delivery is
  taken into the snapshot may process the message; the target will deliver
  it again — at-least-once, so consumers must be idempotent. Stale source
  `Delivery` handles settle to silent no-ops (no phantom requeues).
- **Per-message TTL deadlines don't travel** (migrated messages are
  admitted without a deadline), nor do dead-letter-queue contents, open
  tumbling-window aggregates, per-key reorder-buffer holdings, or
  per-message redelivery counters (they restart on the target).
- **Publishes between export and complete are not in the snapshot.**
  They queue on the (paused) source; `completeMigration` reports them as
  `stragglers` and discards them with the source queue — quiesce producers
  first, or accept the count.
- **Durable-log resume cursors don't transfer** (`resumeFromSeq` /
  `resumeFromTime`): the snapshot already carries the full undelivered
  backlog, and replaying from the cursor would re-deliver acked messages.
- **Consumer-group members can't migrate** (`exportSubscription` returns
  `null`): the competing-consumer roster is bus-local. Unknown
  subscription ids, already-migrating subscriptions and unknown handoff
  tokens likewise return `null` / `false` instead of throwing (the
  `renewLease` convention); malformed snapshots and double imports throw
  `RangeError`.

## Run

Requires Node.js ≥ 22 (uses native TypeScript type stripping — no build step,
no dependencies).

```bash
npm test
```

## Test

`npm test` runs `node --test test/`. Coverage includes:

- `test/bus.test.ts` — exact, single-segment (`*`) and multi-level (`**`)
  wildcard delivery, non-matching topics, fan-out counts, unsubscribe,
  queue-full drop semantics, the per-subscriber `onBackpressure` callback
  (one-shot high-water-mark firing, re-arm after drain, dropped-count
  reporting), and `publishBatch` (single-flush batch fan-out, per-message
  ordering, both drop policies, empty-batch no-op).
- `test/groups.test.ts` — consumer groups: exactly-once-per-group delivery
  with round-robin order, cross-group broadcast, per-pattern independence,
  leave/join rebalance events, double-unsubscribe no-op, slow-member
  isolation (own drop policy), `getGroupOffsets` watermark,
  `commitOffset`/`getCommittedOffsets` round-trip and validation,
  `getStats().consumerGroups`, and `**` patterns.
- `test/group-offsets.test.ts` — durable group-offset journal
  (`__group_offsets.jsonl`): checkpoint reseeding after restart, max-seq
  wins, corrupt-line tolerance, journal self-compaction; rebalance linger
  (`handoffLingerMs`): leave-event `lingerUntil`/`lingering`, replay
  skipping in-flight seqs during the window, live traffic unaffected,
  backlog replayable after expiry, no window when fully committed, inert
  without a durable log, option validation.
- `test/seek-group-offsets.test.ts` — consumer-group offset seek (EB-376):
  rewind replays from the durable log and moves the checkpoint, fast-forward
  and `'latest'` move only the checkpoint, `'earliest'` replays from the log
  start and clears the checkpoint, unknown group / illegal seq / rewind
  without a log refuse with `RangeError`, checkpoint + journal + offset-store
  mirror follow the move (journal highest-wins keeps the pre-seek high-water
  across a restart after a rewind), lag re-evaluated from the new checkpoint,
  queued backlog and in-flight deliveries untouched, at-least-once redelivery
  with no phantom gap, every live member replays the full range, per-topic
  targets move independently, checkpoint-only seek with no live members,
  empty targets no-op, partitioned group replays only its own partitions.
- `test/offsetstore.test.ts` — pluggable `OffsetStore` (EB-114):
  group-level commits mirrored to an injected store, per-partition and
  per-instance checkpoints staying in memory, default in-memory zero
  behavior change, `TypeError` on malformed stores, throwing stores never
  breaking the commit (counted in `offsetStoreWriteErrors`),
  `recoverFromOffsetStore()` reseeding highest-seq-wins with malformed
  entries skipped.
- `test/cluster.test.ts` — cluster federation: route-table sync on join,
  route-aware forwarding with hub-global per-topic seqs, monotonic hub seqs
  across publishers, local vs hub seq spaces, no phantom gaps across seq
  epochs, pattern re-announce + route version bumps, degrade-to-local on hub
  death, reconnect with a new hub epoch, hub heartbeat sweep of dead
  members (raw TCP abrupt death), stale route versions ignored, TLS hub,
  plain-vs-TLS rejection, keyed ordering via hub keySeq, unserializable
  payloads surfacing as forward errors, option validation, double-connect
  rejection, `getStats().cluster`, compressed forward + inflate + raw-payload
  filtering.
- `test/cluster-link-heartbeat.test.ts` — cluster link heartbeat interval
  revision (EB-339): `setClusterLinkHeartbeat` fail-closed preconditions
  (no link before connect and after disconnect, illegal intervals) with the
  live interval and the audit log untouched, re-affirming the current interval
  as a no-op with no audit, a connected retune audited with the timer
  re-armed and the link still connected on the same route version,
  `ClusterLink.retuneHeartbeat`/`getHeartbeatMs` validating and reading back
  without a connection, a connected retune taking effect on the wire (the hub
  keeps the retuned member and sweeps the unretuned one), and a retune during
  backoff applying on the next connect.
- `test/cluster-link-reconnect-backoff-revision.test.ts` — cluster link
  reconnect backoff policy revision (EB-340):
  `setClusterLinkReconnectBackoff` fail-closed preconditions (no link before
  connect and after disconnect, a `reconnect: false` link with no policy,
  illegal values with one illegal field vetoing the whole revision, an
  illegal actor) with the live policy and the audit log untouched, a partial
  revision keeping the unprovided fields and auditing old and new values
  with the actor recorded, re-affirming the current policy and an empty
  revision as no-ops with no audit, connect-time defaults reading back as
  200/5000/10, `ClusterLink.retuneReconnectBackoff`/`getReconnectBackoff`
  validating and reading back without a connection, a controller retune
  changing the live delay without touching the attempt count (the armed
  timer finishing at the old delay, the next backoff stalling under the new
  base), the live `maxAttempts` read on every failure (lowering below the
  current attempt giving up on the next failure, raising extending the
  runway), and a retune during backoff applying on the next connect with
  exactly one reconnect and the heartbeat interval untouched.
- `test/bridge.test.ts` — cross-process fan-out bridge: two-node mirror via
  an in-memory transport, loop-free inbound (no re-mirror), key/keySeq/
  messageId/traceId passthrough with trace continuation on the peer,
  per-key publish order surviving out-of-order transport delivery, inbound
  keySeq advancing the local key cursor, inbound admission (schema
  rejection, ACL deny), source TTL deadline carried verbatim and expiring
  at drain, full ingress buffer shedding the newest envelope with
  `bridgeDropped` counting, malformed envelopes reported never thrown,
  `not-configured`, constructor validation, throwing/rejecting transports
  never breaking publishing, and the bridge Prometheus series.
- `test/bridge-health.test.ts` — bridge transport health monitor (EB-168):
  `resolveBridgeHealthOptions` validation/defaults, monitor state machine
  (trip at threshold, success resets, recovery transitions fire once),
  custom-probe vs. envelope-round-trip probing, throwing probes and
  rejected publishes as failures, injected-timer start/stop, disabled by
  default (failures never pause mirroring), consecutive mirror failures
  pausing outbound mirroring while local delivery continues,
  probe-driven recovery resuming mirroring, rejected mirror promises
  feeding the monitor, and `close()` stopping the probe timer.
- `test/partitions.test.ts` — partitioned consumer groups: deterministic
  rendezvous assignment, exclusive per-partition delivery for keyed messages
  (key→partition→owner mapping verified independently), deterministic spread
  of keyless messages, minimal-disruption migration on join/leave (only the
  partitions whose winner changed move), automatic backlog replay of a
  migrated partition to the new owner on leave, replay precision from
  per-partition commits (not from zero), partition-aware `resumeFromSeq`
  (only owned partitions, suppressing double delivery), partition option
  validation with subscriber rollback on count mismatch, per-partition
  commit validation, per-partition checkpoint persistence across restarts,
  `getStats().consumerGroups` partition counts, and round-robin groups
  untouched (no partition metadata).
- `test/cooperative-rebalance.test.ts` — sticky balanced partition
  assignment (EB-54): `src/sticky.ts` unit tests (2/2/2 balance vs
  rendezvous 3/2/1 skew, determinism, maximal stickiness under the
  balance target over seeded roster churn, fewer-partitions-than-members,
  empty roster, invalid input) and bus integration (join migrates exactly
  the minimal diff with one shed partition per incumbent, leave
  redistributes only the departed member's partitions, stable partitions
  keep consuming through a rebalance with no loss/duplication —
  cooperative no-stop-the-world, strategy mismatch rolls back the join,
  invalid value rejected before registration, rendezvous stays the
  default, fully drained groups start fresh without pinning).
- `test/rebalance-debounce.test.ts` — rebalance storm protection
  (EB-169): `rebalanceDebounceMs` validation with subscriber rollback,
  rapid joins merged into one event with `suppressedRebalances`, lone
  change fires with count 0, non-debounced events carry no new field,
  mixed join+leave windows name the latest change, final partition
  assignment identical to sequential rebalances (net migration only),
  static-member reclaim never counted as churn, window mismatch rolls
  back the join, fully drained groups drop the pending window, and a
  later member may opt a non-debounced group in.
- `test/durablelog.test.ts` — durable topic log: append/readSince round-trip,
  reopen recovery of topics/seqs/counts, corrupt-line tolerance, amortized
  compaction, option validation; bus integration: per-publish logging with
  seq and TTL deadline, seq continuity across restart, `resumeFromSeq`
  replay (missed-only, pattern-scoped, `0` = everything), loud failure when
  `durableLogDir` is missing, TTL-expired replays counted as expired, no
  phantom sequence gaps after replay, per-member group replay, unserializable
  payloads delivered live but not logged, and the on-disk JSONL line format.
- `test/archive.test.ts` — durable-log segment archiving: count-based and
  age-based rotation triggers, the archive index format
  (`{topic, segmentId, path, seqStart, seqEnd, atStart, atEnd, entries}`),
  background archiving never blocking the publish path (rotation renames
  synchronously; the gzip lands later), default replay reading only the
  live segment, opt-in `{ includeArchived: true }` reads merging archives
  in seq order, corrupt gzips skipped and counted, corrupt index lines
  tolerated on recovery, restart rebuilding the archive view without seq
  reuse (keySeqs reseeded), keyed-compaction dedup across the
  live/archive boundary, no archiving without the opt-in, and `RangeError`
  on invalid rotation options.
- `test/backpressure.test.ts` — both drop policies, one-shot high-water-mark
  behavior, drain ordering, runtime watermark adjustment (`setHighWaterMarkRatio`,
  validation, mid-excursion lowering/raising semantics) and the `onDrained`
  recovery callback.
- `test/trypublish.test.ts` — backpressure-aware publish (EB-193):
  admit-on-healthy-queue, shed at the high-water mark with reason
  `'backpressure'`, zero side effects (no seq / no durable-log write / no
  rate-limit budget), `publish` still admitting over water, non-matching
  subscribers not blocking, consumer-group members, namespaces, closed-bus
  parity, and regular admission gates reporting their own reason after the
  pre-check.
- `test/byte-budget.test.ts` — byte-budgeted backpressure queues: count+bytes
  dual-dimension shedding per drop policy, priority-aware byte eviction,
  oversized-item rejection, byte accounting across `drainLiveUpTo`,
  `maxBytes`/`byteSize` validation, the JSON default estimator, the bus-level
  `queueMaxBytes` subscribe option (dropped + sequence-gap parity with count
  evictions, fail-fast validation, `getStats().queueBytes`, the
  `eventbus_queue_bytes` gauge), and zero overhead when the budget is off.
- `test/pressure.test.ts` — bus-wide fan-out pressure budget (EB-156):
  atomic shed at the budget boundary (returns 0, no fan-out/log/seq, no
  sequence gaps), `onAdmissionRejected` reason `'pressure'`, zero-width
  publishes never shed, unlimited default unchanged, `publishAtomic`
  all-or-nothing batching, runtime retuning via `setMaxPendingMessages`
  (lowering drains in-flight backlog naturally), consumer groups counting
  one assignee delivery, multi-subscriber width sums, option validation,
  and `pendingPressure` stats.
- `test/ack.test.ts` — at-least-once delivery: ack suppresses redelivery,
  nack redelivers immediately with a bumped `redeliveries` count, ack timeout
  auto-requeues, double/late settles are no-ops, unsubscribe cancels pending
  timers, redelivered messages keep their original TTL deadline, and
  `ackTimeoutMs` validation.
- `test/ackbatch.test.ts` — batch settles (`ackBatch` / `nackBatch`,
  EB-107): out-of-order subset acking, per-message nack tail-requeue in
  batch order (EB-11 FIFO), duplicates/stale handles as no-ops, invalid
  handles throw after the valid ones settle, empty batch no-op, unknown /
  non-reliable subscriber rules, unwrapped-handle recognition, and
  tracker-level `ackBatch` / `nackBatch` ownership validation.
- `test/ackupto.test.ts` — cumulative ack (`ackUpTo`, EB-76): whole-range
  acking with the per-call count, silent skipping of non-outstanding seqs,
  `RangeError` on out-of-history seqs and non-reliable subscribers, 0 on
  unknown subscriber ids, fresh seqs on nacked redeliveries, DLQ-skipping
  (EB-28), single ack-latency sample at the last ack moment (EB-40), and
  `maxInflight` slot release through the uniform settle path (EB-67).
- `test/deadletter.test.ts` — subscriber dead-letter queues: nack/ack-timeout
  exhaustion and repeatedly throwing handlers move poison messages to the DLQ,
  DLQ-local seqs and arrival order, snapshot reads, replay with original seq
  and TTL deadline (no false sequence gap, expired replays dropped as
  expired), fresh redelivery budget on replay, bounded eviction with
  `onDeadLetter`, option validation, `deadLetter: true` defaults, and the
  unchanged retry-forever behavior without the option.
- `test/deadletter-topic.test.ts` — centralized poison-message diagnostics:
  `deadLetter.diagnosticTopic` publishes one diagnostic event per
  dead-lettering (original payload + subscriber/seq/error/traceId metadata),
  a dead-lettered diagnostic never emits a second diagnostic (recursion
  cut), diagnostics go through normal admission (ACL denial suppresses
  without affecting the DLQ move), admission-time counting, and the
  `eventbus_diagnostic_events_total` exposition series.
- `test/deadletter-diagnostic-topic-revision.test.ts` — live revision of the
  dead-letter diagnostic topic (EB-460): `setDeadLetterDiagnosticTopic`
  retargets the next dead-lettering (exact diagnostic metadata on the new
  topic, nothing further on the old), a topic-less subscriber can opt in,
  clearing keeps the DLQ move and `onDeadLetter` while stopping fan-out,
  unknown/non-reliable/DLQ-less/illegal values throw `RangeError` with the
  live topic untouched, same-value revisions are no-ops with no audit, the
  audit event carries old and new topics, already dead-lettered entries
  never re-emit, auto-replay and the approval gate are unaffected, and an
  admission-rejected diagnostic still leaves the DLQ move unaffected.
- `test/default-dead-letter-diagnostic-topic.test.ts` — bus-level default
  dead-letter diagnostic topic (EB-530): `setDefaultDeadLetterDiagnosticTopic`
  points new omit-`diagnosticTopic` reliable subscribers at one centralized
  alerting topic (exact diagnostic metadata on the default topic), an explicit
  topic always wins, an explicit `null` at subscribe time still throws
  `RangeError`, the default never enables a DLQ, clearing returns new
  subscribers to no diagnostic, illegal values throw with the live default
  untouched, same-value revisions are no-ops with no audit, revisions never
  move an already-subscribed topic, a default-baked subscriber can still be
  revised per subscriber, and the audit carries previous and new topics.
- `test/deadletter-replay-topic.test.ts` — dead-letter replay to a repair
  topic (EB-240): retarget republishes as a normal publish (target-topic
  admission and sequence number, original `messageId`/`key`/trace id and
  origin-topic lineage preserved, faulty subscriber never re-delivered),
  unchanged requeue without `targetTopic`, invalid targets throw before
  mutation, refused repair admissions restore the entry, approval parking
  with the target attached (and clean rejection back to the DLQ), and
  replay-rate-limit gating of retargets.
- `test/poison.test.ts` — poison-message diagnosability on the DLQ:
  `lastError` records the handler's thrown message (or `nack`/`ack-timeout`
  when nothing was thrown) and always describes the final failure, batch
  handlers record per message, DLQ entries carry the end-to-end `traceId`,
  `{ limit }` newest-first triage queries, unsubscribe clears the DLQ,
  replay resets the failure record with the budget, and
  `deadLetteredMessages` accounting.
- `test/retry-ladder.test.ts` — pre-DLQ retry ladder (EB-155):
  `validateRetryLadder`/`RetryLadder` unit tests (illegal values throw
  `RangeError`, injectable timers/clock, cancel-before-fire), rung-by-rung
  delayed redelivery with honored delays before dead-lettering, ack on a
  rung leaving the ladder, TTL-expired messages dropped at the rung
  hand-off (never resurrected), unsubscribe clearing armed rungs,
  degraded-subscriber ladder pause until resume, per-message ladder walks
  for batch subscriptions, unchanged immediate dead-lettering without the
  option, and `ladderPending`/`ladderAttempts` stats.
- `test/redelivery-backoff.test.ts` — per-subscriber redelivery backoff
  (EB-220): `validateRedeliveryBackoff`/`RedeliveryBackoff` unit tests
  (illegal values throw `RangeError`, injectable timers/clock/random,
  cancel-before-fire, exponential growth with cap, full jitter),
  nack and ack-timeout redeliveries waiting out the backoff, unchanged
  immediate redelivery without the option, unsubscribe cancelling an
  armed delay, no backoff before a budget-exhaustion dead-lettering,
  TTL-expired messages dropped at the hand-off (never resurrected),
  and a graceful drain staying open across a pending backoff until ack.
- `test/health.test.ts` — subscriber health probing: consecutive-error and
  processing-timeout thresholds auto-pause delivery, success resets the
  counter, a mid-drain degradation requeues unattempted messages in order,
  manual `resume` and cooldown auto-resume redeliver the preserved backlog
  FIFO, `onDegraded` fires once per excursion, stats/per-subscriber health
  exposure, option validation, failure isolation across subscribers, reliable
  (ack) coexistence, and auto-resume timer cleanup on unsubscribe.
- `test/reconnect.test.ts` — exponentially increasing backoff delays within
  the jitter window, give-up after `maxAttempts`, attempt-counter reset on
  successful connect, the disconnect → backoff transition, plus custom
  strategy injection: a fixed-delay strategy is honored verbatim (taking
  precedence over the legacy numeric knobs), a linear strategy receives
  1-based attempt numbers, and the default exponential backoff grows/caps
  deterministically with injected randomness.
- `test/heartbeat.test.ts` — successful pongs report latency and keep the
  connection up, a hung peer times out exactly once and hands the connection
  back to reconnect (no stacked pings), pings stay silent while the
  controller is not connected, consecutive timeouts grow the miss counter
  until a pong resets it, and `stop()` halts the interval.
- `test/sequence.test.ts` — per-topic sequence numbers (starting at 1,
  independent per topic, consecutive across `publishBatch`), `lastSeq` in
  `getStats`, and gap detection: backpressure drops and TTL expiries count
  as gaps, redeliveries and late-joining subscribers don't, and gaps
  aggregate per topic across subscribers.
- `test/index.test.ts` — the publish-side prefix index: an oracle-based
  equivalence test (delivery sets under the index match `compilePattern`
  exactly, across exact/`*`/`**`/leading/middle/trailing/consecutive-`**`
  patterns), incremental subscribe/unsubscribe maintenance (`indexSize`
  bookkeeping, key eviction, idempotent unsubscribe), and boundary cases
  (`a.**` matching the bare topic `a`, leading-wildcard patterns under the
  empty key, `subscribeReliable` routing through the same index).
- `test/compress.test.ts` — per-topic opt-in payload compression:
  below-threshold passthrough, above-threshold deflate with transparent
  subscriber-side inflation (one inflation per message across subscribers),
  no sequence-number consumption or reordering, `clearTopicCompression`
  restoring passthrough, rule matching (exact-topic beats patterns,
  earliest-registered pattern wins), never adopting an encoding that does
  not shrink the payload (level 0), unserializable payload passthrough,
  schema validation seeing the raw payload, rate-limit sheds happening
  before compression, durable-log round-trip (compressed bytes on disk,
  resume inflates), ACK redelivery of compressed messages, TTL deadline
  preservation, envelope-shaped user payloads never mistaken for
  compressed, and option validation.
- `test/compress-codec.test.ts` — pluggable compression codec (EB-194):
  brotli round-trip with transparent inflation, deflate staying the
  default, the codec id persisted in the durable log with replay inflating
  by envelope id, pre-codec deflate records replaying unchanged, option
  validation (`codec` / `brotliQuality` / `dictionary`+brotli /
  `autoTrain`+brotli all `RangeError`), the never-adopt-larger guard for
  brotli, unknown-codec records failing loudly at replay, binary payloads,
  and brotli quality moving the wire bytes.
- `test/dict-train.test.ts` — auto-trained per-topic deflate dictionaries:
  `autoTrain` option validation (`RangeError` fail-fast), disabled by
  default (no stats field, no timers), message-count trigger training with
  atomic dictionary swap and transparent inflation afterwards, training
  never running inline in the publish path (a publish admitted while a
  training is pending carries the old `dictId` on its durable-log
  record), old dictionaries staying registered so pre-train records still
  replay while fail-closed semantics are unchanged for unknown
  dictionaries, `retrainEveryMs` wall-clock cadence firing only on new
  samples, `clearTopicCompression` and rule replacement retiring the
  trainer (timers cleared, no further training, stats gone), the
  dual-bounded sample window (count and bytes, unserializable payloads
  skipped), a throwing `onTrained` callback being swallowed, and
  `getStats()` auto-train state before/after training.
- `test/atomic.test.ts` — atomic cross-topic batch publish: all-or-nothing
  commit across topics, schema rejection rolling back with zero side effects
  (no seq consumed, no rate-limit budget burned, no durable-log writes, no
  stats changes), rate-limit rejection restoring the full budget,
  per-batch shadow budgeting for repeated same-topic entries, first-failure
  reporting, empty-batch no-op, throwing validators propagating without a
  partial commit, TTL remaining drain-time (never an admission rejection),
  pattern-vs-exact rule resolution matching `publish`, batch-order delivery
  with independent per-topic seqs, durable-log writes on commit, and
  downstream per-message drop policies still applying.
- `test/batch.test.ts` — subscriber batch delivery: full batches delivered
  immediately as one array call, partial batches lingering up to
  `maxWaitMs` (including arrivals during the linger), `maxWaitMs: 0`
  per-flush delivery, backlog draining across flushes, option validation
  (`RangeError`/`TypeError` before registering), `batch: true` defaults,
  unsubscribe dropping the pending batch and clearing the timer, TTL
  expiry while lingering (dropped, not resurrected), per-message sequence
  gap detection, per-message latency sampling, reliable batches (per-message
  `Delivery` envelopes, batch ack, whole-batch nack requeuing in FIFO
  order, throwing handler with DLQ), and composition with delivery shaping
  (budget-bounded batches), the health probe (one batch call = one
  failure), and content filters.
- `test/delayed.test.ts` — delayed delivery: not delivered before the due
  time, due-time ordering across schedules, immediate fan-out for
  `delayMs: 0` / past `deliverAt`, `cancelDelayed` (pending cancel, double
  cancel and unknown ids as no-op `false`), injected-clock determinism of
  `deliverAt` (relative and absolute forms, on-disk JSONL format), TTL
  expiry while delayed (dropped as expired, never delivered), schema
  fail-fast at schedule time (no id, counted rejection, throwing validator
  propagates), no sequence number consumed until fan-out, rate-limit budget
  burned at fan-out (not at schedule), wall-clock timer liveness with no
  other activity, durable-log persistence with restart rebuild (pending,
  already-due, cancelled, and expired-while-down schedules; no id reuse, no
  double delivery, no recount), unserializable payloads throwing with a
  durable log and scheduling in memory without one, timing-option
  validation, and `getStats().pendingDelayed`.
- `test/delayed-priority.test.ts` — delayed-delivery same-tick topic
  priority (EB-219): higher-priority topic fans out first within one
  sweep pass, FIFO preserved within a topic, earlier-tick messages keep
  precedence across ticks, priority never delivers early or rescues a
  TTL-expired schedule, unset topics fall back to default ordering,
  default-off zero behavior change, pattern/exact/earliest-pattern
  resolution, argument validation, and clearing restores heap order.
- `test/delayed-priority-by-key.test.ts` — delayed-delivery same-tick
  priority by key (EB-253): a key rule beats a topic rule in the same
  tick (upward and downward) with other keys falling back to the topic
  rule, pattern/exact/earliest-pattern resolution, unkeyed schedules
  never matching a key rule, `listDelayed` disclosing the effective
  priority and clearing restoring the topic priority, argument
  validation, rules applying to already-scheduled and to
  not-yet-scheduled entries until cleared, same-(topic, key) FIFO,
  and held schedules keeping their priority through hold and resume.
- `test/schedule-skew.test.ts` — delayed-delivery schedule-skew observability
  (EB-136): skew sampling (`now - deliverAt`) on the real fan-out path only,
  nearest-rank p50/p99 over the window, oldest-first eviction past
  `windowSize`, negative-sample clamping (backwards clock), per-sample alert
  (`onScheduleSkew` fires when skew exceeds `alertThresholdMs`, with
  `scheduledFor === deliverAt`, `fannedOutAtMs`, `skewMs`, `topic`,
  `delayId`; a throwing callback never breaks fan-out; at-or-below
  threshold stays silent), opt-in semantics (no option: zeroed stats, no
  Prometheus series), durable-log restart recovery sampling through the
  same sweep, constructor option validation, `renderPrometheus` exposition
  of `eventbus_delayed_schedule_skew_ms{quantile="0.5"|"0.99"}`, and
  expired-while-delayed schedules staying out of the distribution.
- `test/filter.test.ts` — subscriber content filtering: reject/accept
  semantics, filtered messages consuming no backpressure budget, no
  sequence gaps from skipped messages (while a genuinely dropped message
  still counts), `TypeError` on a non-function filter, throwing filters
  propagating to the publish call, group-member filtering on the assigned
  member, filters seeing the raw payload under compression, durable-log
  replay honoring the filter (no queue churn, no gaps), and
  `getStats().filteredMessages`.
- `test/compaction.test.ts` — durable-log keyed compaction: repeated key
  updates collapsing to the latest on disk, multi-key latest-each plus
  keyless budget, `readSince` dedupe before any rewrite, restart recovery
  rebuilding the key index, seq-0 schedule records surviving compaction
  undeduped, flag-off preserving old behavior, malformed key lines counted
  corrupt, bus end-to-end keyed publish with replay-only-latest, keys on
  batch/atomic publishes, `RangeError` on invalid keys with zero state
  change, delayed messages carrying their key through restart, and keys
  working without a durable log.
- `test/key-ttl.test.ts` — per-key TTL for the keyed-compacted durable
  log (EB-221): `setKeyTtl` validation, compact-time eviction of cold
  keys with tombstones and the `keyTtlEvicted` counter, `readSince`
  skipping expired keys before any rewrite (boundary-inclusive),
  inertness without keyed compaction, pending schedule records for an
  evicted key surviving compaction, re-eviction replacing (never
  stacking) the stale tombstone, corrupt key-TTL lines rejected,
  `setTopicKeyTtl` preconditions and pattern resolution (exact wins,
  earliest pattern wins, clear falls back), and bus end-to-end
  `resumeFromSeq` never resurrecting an evicted key with keySeq
  continuing across eviction and restart (never renumbered).
- `test/causal.test.ts` — causal (happens-before) delivery: out-of-order
  arrivals delivered in clock order, independent per-source streams (one
  stalled source never blocks another), source defaulting to the topic
  name, regressed clocks delivered immediately without moving the
  expectation back, non-causal messages bypassing the gate, zero behavior
  change when the opt-in is off, composition with keyed ordering
  (happens-before wins over publish order), keyed-without-clock behavior
  unchanged, buffer depth in `getStats().causalBuffer` and per subscriber,
  over-full buffers dropping the oldest wait and advancing past it
  (anti-deadlock), TTL-expired buffered messages dropped as expired
  without wedging the stream, group members each observing an ordered
  subsequence, `RangeError` on invalid clocks/buffer bounds, the clock
  persisting on the durable log with replay restoring happens-before
  order, and the Prometheus exposition.
- `test/causal-revision.test.ts` — causal buffer-bound revision (EB-291): `setCausal` fail-closed
  preconditions (unknown / empty / non-causal subscriber, invalid bound) with the live bound and the
  audit log untouched, lowering the bound shedding on the next arrival without touching buffered
  messages first, raising the bound admitting more early arrivals at once, re-affirming the current
  bound as a no-op with no audit, and the revised bound applying per source while other sources are
  untouched.
- `test/barrier-revision.test.ts` — barrier hold-bound revision (EB-292): `setBarrier` fail-closed
  preconditions (unknown / empty / non-barrier subscriber, invalid bound) with the live bound, the
  held messages, the epoch tracking, and the audit log untouched, lowering the bound failing open on
  the next arrival without touching held messages first, raising the bound admitting more held
  messages at once, re-affirming the current bound as a no-op with no audit, and the revision
  changing only the bound while the epochs and held messages survive.
- `test/window-revision.test.ts` — tumbling-window length revision (EB-293): `setWindow` fail-closed
  preconditions (unknown / empty / non-windowed subscriber, invalid length, differing `aggregate` /
  `field`, non-object revision) with the live length, the open window, and the audit log untouched,
  the new length governing from the next window while the open window keeps its old end, shortening
  the length never cutting the open window early, and re-affirming the current length (including
  restating the fold and field) as a no-op with no audit.
- `test/keyhotspot-recover-depth.test.ts` — key-hotspot auto-mitigation recovery-depth revision
  (EB-294): `setKeyHotspotRecoverDepth` fail-closed preconditions (unknown / empty / unmonitored /
  detection-only subscriber, invalid depth, depth above the live threshold) with the live depth and
  the audit log untouched, re-affirming the current depth as a no-op with no audit, the revised
  depth audited and carried by the next engagement, repairing an EB-289 inverted hysteresis band,
  lowering the depth keeping an engaged mitigation engaged until a partial drain, raising it
  releasing sooner, and `recoverDepth` 0 meaning no automatic release.
- `test/keyhotspot-auto-mitigate.test.ts` — key-hotspot auto-mitigation switch revision
  (EB-338): `setKeyHotspotAutoMitigate` fail-closed preconditions (unknown / empty / unmonitored
  subscriber, illegal `recoverDepth` / callback / value shape) with the live switch and the audit
  log untouched, closing a detection-only subscription as a no-op with no audit, `true` and an
  object without `recoverDepth` both defaulting the depth to the live threshold, an object tuning
  the depth and the callback with the engagement carrying the new values, homomorphic revisions
  as no-ops with no audit, disabling an engaged mitigation clearing the latch and releasing at
  once with stats never stale, disabling keeping the threshold and the alert callback, and
  enabling never touching the alert latch.
- `test/schema-fingerprint-callbacks-revision.test.ts` — fingerprint watcher callback revision
  (EB-432): `reviseTopicSchemaFingerprintCallbacks` fail-closed preconditions (unregistered /
  empty pattern, empty or non-object patch, non-function `onDrift`, `null` `onDrift`,
  non-function non-`null` `onOversize`) with the live callbacks, the baseline, the sample, and
  the audit log untouched, revising `onDrift` after promotion routing the next drift to the new
  callback with the armed baseline intact, revising `onOversize` routing the next oversize skip
  to the new callback, clearing `onOversize` with `null` silencing oversize alerts while drift
  keeps firing, a revision before promotion keeping the sample and arming the new callback,
  re-registering still discarding the baseline, same-value revisions as no-ops with no audit,
  and the audit presence exact.
- `test/keyhotspot-callbacks-revision.test.ts` — key-hotspot alert callback revision
  (EB-433): `setKeyHotspotCallbacks` fail-closed preconditions (unknown / empty /
  unmonitored / detection-only subscriber, empty or non-object patch, non-function
  callbacks, a mixed patch refused whole) with the live callbacks, the threshold,
  the mitigation configuration, the latches, and the audit log untouched, revising
  `onKeyHotspot` routing the next excursion to the new callback, revising
  `onHotKeyMitigated` routing the next engagement to the new callback, clearing
  `onKeyHotspot` with `null` silencing alerts while stats keep reporting, clearing
  `onHotKeyMitigated` keeping mitigation engaging silently, the revision leaving
  the alert latch, the threshold, and the recovery depth untouched, same-value
  revisions as no-ops with no audit, and the audit presence exact.
- `test/deduplicate-messages-revision.test.ts` — subscriber dedup window revision (EB-295):
  `setDeduplicateMessages` fail-closed preconditions (unknown / empty subscriber,
  non-object revision, invalid `windowMs` / `maxEntries`, one illegal field vetoing the whole
  revision) with the live window and the audit log untouched, shrinking the window expiring
  entries past the new horizon on the next arrival, widening it extending recorded entries,
  tightening `maxEntries` evicting the oldest entries on the next arrival, partial revisions
  moving only the provided field, re-affirming the current window or revising nothing as a
  no-op with no audit, and a revision keeping the `consumerId` and the recorded entries (the
  durable `__dedup.jsonl` journal keeps writing under the same identity).
- `test/deduplicate-messages-enable.test.ts` — subscriber dedup live enable (EB-536):
  `true` enabling with the subscribe-time defaults (in-window duplicates suppressed,
  out-of-window delivered), an object patch resolving missing fields from the bus default
  and the publish-side window, pre-enable deliveries not retro-suppressed (fresh empty
  table), post-enable arrivals bound by the new window and bound, `null` on a never-enabled
  subscriber as a silent no-op, unknown / non-object enables throwing `RangeError`, illegal
  enable values leaving dedup off, partial revisions after the enable still merging live
  values, re-affirming the enabled window as a no-op, the enable audit recording a `null`
  previous with actor `system`, the enable carrying no `consumerId` (no `__dedup.jsonl`
  written), and the live enable gone after a restart.
- `test/maxinflight-enable.test.ts` — subscriber maxInflight live enable (EB-537):
  a number installing a fresh cap on a never-capped subscriber (the drain binding
  from the next flush, pre-enable executions not in the count, the backlog never
  wedging), a batch subscriber refusing the enable, `null` on a never-capped
  subscriber as a silent no-op, `null` on an enabled subscriber still clearing
  with a later call re-enabling, unknown / empty / illegal enables throwing
  `RangeError`, the enable never recomputing the subscribe-time
  delivery-concurrency cap, a reliable subscriber settling pre-enable deliveries
  without underflowing the count (the cap admitting `max` more on top of
  pre-enable unacked deliveries), and the live enable gone after a restart.
- `test/metrics.test.ts` — bus-level `delivered`/`dropped`/`throttled`/
  `expired`/`rejected` counters (drop-oldest sheds, throttle sheds,
  TTL expiry, schema rejection), `renderPrometheus` exposition output
  (HELP/TYPE lines, per-topic series, label escaping), and the
  `PROMETHEUS_CONTENT_TYPE` media type.
- `test/rates.test.ts` — per-topic sliding-window publish rates:
  deterministic 1s/1m/5m counts and window-edge decay with an injected
  clock, admission-only sampling (schema rejections, rate-limit sheds and
  idempotency duplicates never count), delayed messages sampled at fan-out
  time rather than schedule time, ring wrap-around eviction, `hotTopics`
  ranking by 1m rate with the 10-topic cap, the `getStats` shape, the new
  Prometheus rate gauges, and renderer tolerance for a stats object
  without the rate fields.
- `test/trace.test.ts` — opt-in delivery tracing: `trace.ts` unit tests
  (32-hex trace ids, 16-hex span ids, traceparent parse/format round-trip,
  option validation), disabled-by-default with an empty `traceSpans`
  buffer, `sampleRate: 0` silence, rejected publishes never starting a
  trace, the full publish→admission→fanout→enqueue→deliver span chain with
  parent linkage and attribute shape, per-subscriber enqueue/deliver spans,
  `onTraceSpan` receiving the same spans as the ring buffer (and a throwing
  callback never disturbing delivery), head-based `sampleRate` + custom
  `sampler` override, `traceparent` continuation vs. fresh-id minting on
  malformed values (`RangeError` on non-strings), `bus.ack` spans on ack
  (nack/timeout abandon, stale-handle ack emits nothing, redelivery opens a
  fresh span), ring-buffer oldest-first eviction, batch/delayed publish
  paths, and snapshot isolation of `getStats().traceSpans`.
- `test/trace-archive.test.ts` — trace span archive journal (EB-167):
  `trace.archive` option normalization in `resolveTraceOptions`, journal
  line parse/validation, record/query/corrupt-line counting, byte-budget
  rotation, disk-failure error isolation, `durableLogDir` requirement,
  restart recovery back-fill, and `getTraceArchive` query validation.
- `test/watermark.test.ts` — event-time watermarks (EB-59): `src/watermark.ts`
  unit tests (peak tracking, pre-fold lateness judgement, boundary on-time,
  monotone watermark, validation helpers), watermark advancement with the
  maximum event time, plain publishes never moving the watermark, late
  messages still delivered but counted per topic and bus-wide, `onLate`
  event shape and error isolation, bus-level and per-topic/pattern
  `allowedLatenessMs` with exact-wins-over-pattern resolution and
  setter/clearer semantics, invalid config throwing `RangeError`/`TypeError`,
  invalid `eventTime` throwing from every publish entry point without
  mutating state, orthogonality to publish-order `seq`, rejected/shed
  publishes never moving the watermark, `eventTime` on batch/atomic
  entries, durable-log persistence with replay restoring the envelope, and
  the late-message/watermark Prometheus series.
- `test/watermark-idle.test.ts` — watermark idle advancement (EB-189):
  `setTopicWatermarkIdle`/`clearTopicWatermarkIdle` semantics, idle
  callback firing after event-time silence (edge-triggered, re-armed by
  new activity), plain publishes never arming the timer, late judgments
  after idle using the unchanged watermark (no rollback), allowed
  lateness still deducted at advancement, `getStats().watermarkIdle`
  shape, activity-gated `eventbus_watermark_idle_advances_total`
  exposition, pattern rules with exact-wins-over-pattern resolution,
  `onWatermarkIdle` error isolation, and invalid config throwing
  `RangeError`/`TypeError`.
- `test/shadow.test.ts` — shadow subscriber traffic mirroring (EB-63): a
  shadow subscription receiving a full copy of production traffic, the
  mirror excluded from the `publish` fan-out width and the topic's
  `subscriberCount`, the shadow queue shedding independently (drop-oldest
  evictions and drop-newest discards) with zero movement in production
  `droppedMessages`/`deliveredMessages`, a throwing shadow handler isolated
  from production delivery and the flush loop, consumer-group assignment
  and committed offsets undisturbed by a same-pattern shadow, `RangeError`
  on every incompatible option (`subscribeReliable`, `subscribeToGroup`,
  throttle/shaping/rate-limit/health/batch/causal/dedup/keyHotspot/
  ackLatency/resume) plus invalid shadow tuning with zero state change, a
  shadow content filter narrowing the mirror without touching production
  filter stats, composition with `deliveryLatency`/`lagMonitor`, the
  shadowed/shadow-dropped Prometheus counters, shadow sheds never
  surfacing as production sequence gaps, and unsubscribe stopping the
  mirror.
- `test/migration.test.ts` — cross-instance subscription migration
  (EB-82): plain-subscription export/import round-trip (backlog moves in
  order with per-topic seqs preserved, source delivery pauses while
  migrating, `completeMigration` unsubscribes the source and reports
  stragglers), reliable migration (acked messages never redeliver,
  unacked in-flight deliveries redeliver exactly once on the target with
  `Delivery.seq` continuing the committed position; queued-only backlog
  restarts numbering), `null`/`false` on unknown ids, group members and
  double exports/completions, `cancelMigration` resuming delivery without
  loss (in-flight backlog restored ahead of the queue, at-least-once),
  double import rejected by the single-use handoff token, snapshot/handler
  `RangeError` validation with no half-registered state, fail-fast import
  when the target lacks the namespace, composite-pattern migration,
  non-serializable options reported in `unsupportedOptions`, and lease
  migration restoring the remaining time rather than the full duration.
- `test/topic-pause.test.ts` — topic pause/resume (EB-88): shed-mode
  rejection counting (`pausedMessages` per-topic + global, hook reason
  `'topic-paused'`, sequence gap visible downstream), pause as the first
  admission gate (schema never runs, publisher rate-limit budget untouched),
  queue-mode buffering with no seq/budget burned and in-order resume fan-out,
  TTL deadline preservation across the pause (expired-while-buffered counts
  expired, never resurrected), exact-first/earliest-pattern rule matching
  with an independent matcher cache, `publishBatch` per-entry sheds,
  `publishAtomic` all-or-nothing rejection, `publishDelayed` interplay
  (shed fail-fast at schedule, queue defer at due time, due-time shed),
  `publishIdempotent` pause-before-dedup-claim plus resume-time dedup,
  `topic_paused`/`topic_resumed` subaudit events, Prometheus pause series,
  argument validation, and restart recovery of the pause buffer with
  tombstones.
- `test/cancel-delayed-topic.test.ts` — bulk delayed-delivery
  cancellation by topic (EB-89): exact-topic and wildcard-pattern
  expansion, already-fanned-out/expired/cancelled exclusion, empty result
  never throwing, tombstone persistence across restart, keyed-schedule
  per-key release, `delayed_cancelled` subaudit details, and argument
  validation.
- `test/delayed-hold.test.ts` — delayed-delivery sweep hold (EB-250):
  held topics do not fan out at due time but stay pending and counted,
  resume fans overdue entries out on the next sweep in schedule order,
  wildcard expansion, scheduling during a hold, key-sequence
  preservation for held keyed schedules, deadline expiry on resume,
  idempotent repeat hold/resume with a single audit each, and argument
  validation.

## Benchmark

`bench/fanout.bench.ts` measures the synchronous cost of one `publish()` —
matching the topic against the subscription patterns and enqueuing the
message into every matching subscriber's bounded queue — with **10,000**
subscribers on a single process (6,000 exact `market.btc.trades`, 2,500
`market.btc.*`, 1,500 `market.**`). Each sample drains the queues on a
microtask before the next publish, so the numbers are pure fan-out latency
with no backpressure drops.

```bash
node bench/fanout.bench.ts
```

Results measured 2026-10-06 on Node v24.20.0 (linux/x64, V8 13.6),
2-vCPU AMD EPYC 9D25 VM — 2,000 samples after 1,000 warmup publishes:

| metric | latency |
| ------ | ------- |
| mean   | 2.93 ms |
| p50    | 2.67 ms |
| p95    | 4.02 ms |
| p99    | 5.43 ms |
| min / max | 2.60 ms / 27.47 ms |

Throughput: ~342 publishes/s → **~3.42M deliveries/s** (in-process,
single thread). A second run gave similar numbers (p50 2.70 ms, p99
4.83 ms). Numbers depend on hardware — rerun the script to reproduce.

## Prefix index

`bench/index.bench.ts` isolates the publish-side matching cost with 5,000
subscribers, measuring the synchronous `publish()` latency distribution
(mean / p50 / p95 / p99 over 2,000 samples after 1,000 warmups, µs):

- **Scenario A** — 5,000 subscribers with mutually distinct literal prefixes
  (`t0.*` … `t4999.*`), publishing `t42.price`, which matches exactly one
  of them. The index turns 5,000 regex tests into a few map lookups plus
  one confirmation.
- **Scenario B (degenerate control)** — 5,000 subscribers all on `**`, so
  every pattern files under the empty key and the index degrades to the
  full candidate set; this measures the index's own overhead.

Before/after protocol: run the bench on the new code, then
`git stash push -- src/bus.ts` to restore the old linear-scan `fanOut`,
run the bench again, and `git stash pop` to restore. The script uses only
the public API, so it runs unchanged against both versions.

Results measured 2026-10-07 on Node v24.20.0 (linux/x64, V8 13.6), same
2-vCPU AMD EPYC 9D25 VM as above:

| scenario | before (linear scan) | after (prefix index) |
| -------- | -------------------- | -------------------- |
| A · mean | 1028.07 µs | 104.31 µs |
| A · p50  | 993.95 µs  | 57.23 µs |
| A · p95  | 1207.69 µs | 155.39 µs |
| A · p99  | 1591.97 µs | 1166.46 µs |
| B · mean | 595.46 µs  | 2712.40 µs |
| B · p50  | 462.52 µs  | 1275.23 µs |
| B · p95  | 1132.57 µs | 7847.96 µs |
| B · p99  | 3484.05 µs | 24128.15 µs |

Scenario A is ~17× faster at p50 (993.95 µs → 57.23 µs): the index skips
~4,999 wasted regex tests per publish. Scenario B is ~2.8× slower at p50
(462.52 µs → 1275.23 µs) — the honest price of the degenerate case, where
building the candidate set buys nothing because every subscriber is a
candidate. Note the shared VM shows run-to-run tail jitter (occasional
multi-ms outliers); the p50 band was stable across repeated runs (~55–90 µs
for A-after, ~1150–1450 µs for B-after, ~990 µs for A-before, ~460 µs for
B-before). Rerun the script to reproduce.

```bash
node bench/index.bench.ts
```

## Durable-log seq index (EB-205)

`DurableTopicLog` maintains an in-memory `(topic, seq) → byte-offset`
index for the live log file. `readSince(topic, fromSeqExclusive)` —
the `resumeFromSeq` replay path — does a point lookup for
`fromSeqExclusive + 1`, slices the file text at the indexed offset,
and parses only the tail instead of scanning the whole file: O(records
after cursor) instead of O(all records). The index is built during
`recover()` by tracking byte offsets while parsing, maintained on
`append()` (capturing the offset before the write), and rebuilt after
`compact()` rewrites the file. For duplicate seqs (same seq on
different partitions) it keeps the first offset, so no record is
skipped. A missing index entry (gap from compaction or corruption)
falls back to a full scan — never a silent miss.

## Batch delivery benchmark

`bench/batch.bench.ts` measures end-to-end delivery throughput with and
without `SubscribeOptions.batch` (`maxSize: 100`, `maxWaitMs: 0`) under a
streaming pattern — 20,000 messages in 200 rounds of 100, one flush per
round — in two handler profiles:

- **lean handler**: tiny per-message work only (field access + accumulate).
- **framed handler**: the same plus a fixed ~2.6 µs per-invocation cost
  (framing a bulk write / opening a transaction — the real reason to
  batch).

Results measured 2026-10-08 on Node v24.20.0, 2-vCPU AMD EPYC 9D25 VM
(median of 5 trials per path):

| scenario | plain (20,000 handler calls) | batch (200 handler calls) |
| -------- | ---------------------------- | ------------------------- |
| lean handler | 2,070,458 msgs/sec | 1,900,746 msgs/sec (~0.92×) |
| framed handler | 351,783 msgs/sec | 2,075,355 msgs/sec (~5.9×) |

The honest read: with a trivial handler, batching is throughput-neutral
(it collapses 20,000 invocations to 200 at no throughput cost); the win
appears exactly where batching is meant to be used — when the handler
pays a fixed per-call cost, amortizing it over 100 messages yields ~6×.
Rerun the script to reproduce.

```bash
node bench/batch.bench.ts
```

## Publisher identity

Every publish entry point accepts an optional `publisherId` — a
producer-side label (service name, client id, tenant) that makes publish
traffic attributable:

```ts
bus.publish('orders.created', order, { publisherId: 'checkout-svc' });
bus.publishIdempotent('payments.settled', payment, {
  messageId: payment.id,
  publisherId: 'payments-svc',
});
// per-entry on batch/atomic, and on publishDelayed too
bus.publishBatch([{ topic: 't', payload: x, publisherId: 'etl' }]);
```

The identity is 1–64 ASCII alphanumeric, `_` or `-` characters; anything
else throws `RangeError` before the publish mutates any state. It is a
label, not a credential — the bus never authenticates it.

What it buys:

- **Per-publisher counters** — only publishes that clear admission count
  (a schema rejection or rate-limit shed never claims a slot, and a
  suppressed idempotent duplicate is not a publish). `getStats().publishers`
  lists every identity with its total, most-published first; anonymous
  publishes move no per-publisher counter.
- **Attribution on rejections** — every `onAdmissionRejected` event carries
  `publisher` when the rejected publish carried one, so a poison producer
  is visible at the same place its rejects are counted.
- **Per-publisher rate limiting** (real-time systems / backend engineering)
  — `setPublisherRateLimit(publisherId, { messagesPerSec, burst })` puts a
  token bucket on one producer: an over-budget publish is shed in the
  admission phase, ahead of every other gate — no sequence number consumed
  (subscribers see no gap), never fanned out, never logged, no topic
  rate-limit budget burned. Counted in `getStats().publisherRateLimited`
  (also `eventbus_publisher_rate_limited_messages_total` in the Prometheus
  exposition) and surfaced on `onAdmissionRejected` with reason
  `'publisher-rate-limit'`; `clearPublisherRateLimit` removes the rule.
  Anonymous publishes and unconfigured publishers stay unlimited, so the
  limit is opt-in per producer.
- **End-to-end attribution** — the identity rides the message envelope and
  the durable-log record: `resumeFromSeq` replays restore it, delayed
  schedules keep it across restarts (a rebuilt timer fans out under the
  original publisher), topic routes and cross-bus forwards carry it to the
  destination's admission. Bridge and cluster inbound are the deliberate
  exception: a receiving node treats remote traffic as anonymous inbound —
  the origin node already counted the publish under its publisher.

## Subscriber labels

Operator-defined `key=value` tags on subscriptions (EB-213) — the
consumer-side counterpart of publisher identity, for multi-tenant
dashboards and team attribution:

```ts
const sub = bus.subscribe('orders.*', handler, {
  labels: { team: 'search', tier: 'gold' },
});
bus.getSubscriberLabels(sub.id); // { team: 'search', tier: 'gold' }
bus.setSubscriberLabels(sub.id, { team: 'search', tier: 'silver' }); // hot update
bus.setSubscriberLabels(sub.id, undefined); // clear
```

Labels are pure metadata: they never affect matching, admission, ordering
or delivery, so they compose with every other subscribe option and are safe
to hot-update on a live subscription with a non-empty backlog. Keys use the
publisher-identity alphabet (1–64 ASCII alphanumeric, `_` or `-`); values
are 1–128 characters — anything else throws `RangeError` at subscribe /
update time, before anything registers or mutates. A namespace scoped handle
passes labels straight through (`ns.subscribe(pattern, handler, { labels })`
— the namespace only scopes the topic space).

What it buys:

- **Per-label aggregation** — `getStats().subscriberLabels` lists one row
  per distinct `(key, value)` pair across live subscriptions, in `(key,
  value)` order: `{ key, value, subscribers, deliveredMessages }`. A
  subscription with N labels contributes to N rows. `deliveredMessages`
  sums handler hand-offs (each invocation counts, redeliveries count again
  — the bus-wide `deliveredMessages` semantics).
- **Prometheus dimension** — `eventbus_subscriber_label_info{label_key,
  label_value}` (live subscriptions, gauge) and
  `eventbus_subscriber_label_delivered_total{label_key, label_value}`
  (handler hand-offs, counter), emitted only when at least one live
  subscription carries labels.
- **Audit trail** — the `subscribe` event records the initial labels in
  its detail, and every `setSubscriberLabels` call emits a
  `subscriber_labels_updated` event with `{ previous, labels }`.

The identity also renders as
`eventbus_publisher_published_messages_total{publisher}` in the
Prometheus exposition (see above) — emitted only when at least one
publisher has admitted a publish, so a publisher-free bus renders
byte-identical exposition to before.

## Topic registry

The operator-side catalog of known topics. Register the concrete topics
your producers publish to, with ownership metadata:

```ts
bus.registerTopic({
  topic: 'orders.created',
  owner: 'payments-svc',
  description: 'new orders, schema v3',
  schemaVersion: 3,
  tags: ['payments'],
});
bus.deregisterTopic('legacy.events'); // retired, but not forgotten
bus.getTopicInfo('orders.created'); // full record, incl. registeredAt/updatedAt
bus.topicCatalog(); // live registrations, in registration order
bus.topicCatalog({ includeDeregistered: true }); // tombstones appended
```

The registry is advisory, never a gate. Publishing to an unregistered
topic is not blocked — it is counted in
`getStats().unregisteredTopicPublishes` (also rendered as
`eventbus_unregistered_topic_publishes_total` in the Prometheus
exposition) and surfaced per occurrence on the opt-in
`EventBusOptions.onUnregisteredTopic` hook, so a typo'd topic name or a
producer that forgot to register shows up in monitoring instead of
silently flowing. The hook is error-isolated like `onAdmissionRejected`:
a throwing observer is swallowed and can never disturb the publish path.
Redirect the hook live with `setUnregisteredTopicCallback(handler, actor?)`
(EB-426): `null` clears back to no observer, re-installing the live callback
is a no-op, and the swap is audited as `unregistered_topic_callback_revised`
(`{ hasCallback, oldHasCallback }`); the registry itself is untouched.

Details:

- **Exact topics, not patterns** — the check runs on the concrete topic
  after namespace resolution; a publish to `orders.created` consults the
  registration for exactly `orders.created`.
- **Upsert semantics** — re-registering a live topic updates its metadata
  in place (returns `false`); a deregistered topic re-registers fresh
  (returns `true`), keeping its original `registeredAt`.
- **Tombstones** — deregistration keeps the last-known metadata marked
  `registered: false`, so `getTopicInfo` can still tell "never existed"
  apart from "used to exist".
- **Validation** — empty topics, empty owner/description/tags, and
  negative/non-finite `schemaVersion` throw `RangeError` before anything
  mutates.
- **Audit** — every registration change is recorded in the subscription
  lifecycle audit log (below) as `topic_register` / `topic_deregister`,
  with the caller-supplied actor (default `'system'`).

## Schema migration

Opt-in payload transformation across schema versions (`src/schemamigrate.ts`,
zero new dependencies). Versioned validators (`setTopicSchemaVersion`) let
many payload shapes coexist on one topic, but they only *validate* — every
consumer still sees the exact bytes the producer wrote. Schema migration is
the transform layer for rolling upgrades: old consumers keep speaking the
old shape while producers move on.

```ts
// Register one hop per adjacent version pair (upcasts and downcasts alike).
bus.setSchemaMigration('orders.*', 1, 2, (payload) => ({ ...payload, v: 2 }));
bus.setSchemaMigration('orders.*', 2, 3, (payload) => ({ ...payload, v: 3 }));

// A subscriber declares the version it speaks; every message is migrated
// from its write version (PublishOptions.schemaVersion) to that version.
bus.subscribe('orders.*', handler, { schemaVersion: 3 });
bus.publish('orders.created', { v: 1, item: 'book' }, { schemaVersion: 1 });
// handler sees { v: 3, item: 'book' }
```

Semantics:

- **Delivery-time, per subscriber** — migration runs after decompression
  and signature verification, before the handler, on the inflated
  application payload. A subscriber that declares no version (or whose
  version equals the write version) gets the original payload untouched —
  zero overhead when the feature is unused.
- **Multi-hop paths** — hops are `(fromVersion → toVersion)` edges; the
  bus resolves the shortest path (BFS), so stepwise `1→2, 2→3` chains and
  direct `1→3` shortcuts compose freely. Each hop sees
  `(payload, fromVersion, toVersion)`.
- **Fail-closed** — a missing hop, or a hop that throws, drops the message
  for that subscriber (never queued, never delivered — a sequence gap,
  like a failed signature check) and counts it in
  `getStats().migrationFailures` (per-topic and global, rendered as
  `eventbus_schema_migration_failures_total`), with a
  `schema_migration_failed` subscription audit event. A half-migrated
  payload is never delivered.
- **Write version is sticky** — the durable log stores the write-version
  payload plus its version, so replay (`resumeFromSeq`/`resumeFromTime`)
  and retained snapshots re-migrate from the original bytes. Messages with
  no stamped write version (internal re-fan-out paths) deliver unmigrated.
- **Signed topics verify first, migrate second** — the signature (EB-84)
  authenticates the stored write-version wire bytes; the migrated view is
  a local deterministic transform of that authenticated payload. It is
  deliberately not re-signed: signatures bind `(topic, seq, wire bytes)`
  on the shared envelope, and the migrated view never re-enters the wire
  or the log.
- **Validation** — empty patterns, non-integer/negative versions,
  `fromVersion === toVersion`, duplicate hops, and non-function
  transforms throw `RangeError` from `setSchemaMigration`;
  `clearSchemaMigration(pattern?)` removes registrations (returns whether
  anything was removed).
- **Live revision of the expected version** (EB-342, via
  `setSubscriberSchemaVersion(subId, schemaVersion | null, actor?)`) —
  a subscriber's expected version can be retuned without
  re-subscribing: raise it, lower it, or pass `null` to clear it back
  to undeclared, pass-through delivery. There is no opt-in gate — a
  subscriber that declared no version can gain one. The fan-out gate
  and the delivery migration both read the live field on every
  message, so the new version governs from the next fan-out, and a
  message already queued when the revision lands is migrated — or
  fail-closed dropped — under the new version at delivery time.
  Fail-closed (an unknown subscriber or a non-null value that is not
  a non-negative integer throws `RangeError` with the live version
  untouched), and a revision identical to the current version is a
  no-op with no audit. Every success is audited as
  `subscriber_schema_version_revised` (`{ schemaVersion: <number> |
  null, oldSchemaVersion: <number> | null }`). (Real-time systems /
  backend engineering: schema evolution governance.)

## Message signing (HMAC)

Opt-in publish-side authenticity for tamper-evident topics
(`src/signing.ts`, zero new dependencies — `node:crypto` only):

```ts
bus.setTopicSigningKey('payments.*', {
  keys: [{ kid: '2026-10-a', secret: '…' }],
  graceMs: 60_000,
});
// Rotate: newest key first; the old key keeps verifying for graceMs.
bus.setTopicSigningKey('payments.*', {
  keys: [
    { kid: '2026-10-b', secret: '…' },
    { kid: '2026-10-a', secret: '…' },
  ],
  graceMs: 60_000,
});

bus.subscribe('payments.charges', handler, { verifySignature: true });
```

How it works:

- **Signed base** — `topic + "\0" + seq + wireBytes`, HMAC-SHA256, hex
  digest. The wire bytes are the post-compression form: a compressed
  envelope's signature covers the ciphertext, and a verifying subscriber
  checks those same bytes *before* inflating. A payload with no JSON
  encoding cannot be signed — it travels unsigned and fails closed on
  verifying subscribers.
- **Envelope** — `{kid, sig}` rides the `BusMessage`; the durable log
  persists it and replay restores it, so a `verifySignature` subscriber
  with `resumeFromSeq` checks history against the same bytes the
  publisher signed. Delayed messages are signed at fan-out (due time),
  not at schedule time.
- **Verification** — opt-in per subscription, checked before any content
  processing (filter, throttle, queue). A failed check drops the message
  (never queued, never delivered), counts it in per-topic and global
  `signatureFailures`, and files a `signature_verification_failed`
  subscription audit event (`{ seq, kid? }`). The loss also surfaces as a
  sequence gap — a failed verification is a genuine loss, not a
  deliberate skip. Fail-closed: no signing rule, or no signature on the
  message, never verifies. A `kid` hint verifies against that single key
  with no fallback; without a hint the active keys are tried newest-first.
- **Rotation** — `keys` is newest-first; index 0 signs. Re-setting a rule
  retires displaced keys automatically (`retiredAtMs` stamped at
  rotation; already-retired keys keep their original timestamp —
  rotation is monotonic). A retired key verifies while
  `now - retiredAtMs <= graceMs` (inclusive). Keys whose grace window
  fully elapsed are pruned.
- **Rules** — match resolution mirrors `setTopicTtl`: an exact-topic rule
  wins over patterns, the earliest-registered matching pattern wins
  (independent matcher cache — never inflates `patternCacheSize`).
  `clearTopicSigningKey` removes a rule. Empty patterns, empty key lists,
  empty/duplicate/malformed kids (`1–64` chars of `[A-Za-z0-9_-]`), empty
  secrets, and negative `graceMs` throw `RangeError` at configuration
  time. Disabled by default.
- **Observability** — `getStats()` exposes per-topic `signatureFailures`
  and, when a rule matches, `signing: { keyIds, graceMs }` (key ids only —
  secrets never leave the rule); the global total is
  `BusStats.signatureFailures`. Prometheus:
  `eventbus_signature_failures_total` (global counter) and
  `eventbus_signature_failures_total{topic}` (per-topic).
- **Cross-bus semantics** — a bridge hop is a new admission. The bridge
  envelope carries a signature over `(topic, seq, canonical raw payload
  bytes)` — the raw bytes, because the receiver recomputes them from the
  carried payload (the envelope signature covers post-compression wire
  bytes, which the receiver cannot recompute). `receiveFromBridge`
  verifies it against the destination bus's own signing rules for the
  topic and rejects the envelope as `signature-verification-failed` when
  the check fails; a topic with no destination rule, or an envelope with
  no signature, skips the check. The destination then re-admits and
  re-signs under its own rules — signatures are per-bus and are never
  trusted across the hop. Forwarded messages (`receiveForward`) go through
  the same destination admission and re-signing; a verifying subscriber
  on the destination always checks the destination bus's signature.

### Publisher identity signing (EB-97)

Binds a message to the identity that published it (`src/signing.ts`,
same zero-dependency HMAC machinery):

```ts
bus.setPublisherSigningKey('billing-svc', {
  keys: [{ kid: '2026-10-a', secret: '…' }],
  graceMs: 60_000,
});
bus.subscribe('payments.charges', handler, { verifyPublisher: true });
bus.publish('payments.charges', { amount: 100 }, { publisherId: 'billing-svc' });
```

- **Signed base** — `topic + "\0" + seq + "\0" + publisherId + "\0" +
  wireBytes`: every variable-length field is NUL-terminated (the
  publisher id admits digits, so the separators keep every
  `(seq, publisherId, wireBytes)` triple unambiguous). Orthogonal to the
  per-topic signature — a message can carry both, integrity and identity
  independently.
- **Envelope** — `{kid, sig}` rides `BusMessage.publisherSignature`;
  the durable log persists it, replay and the retained snapshot restore
  it. Fail-closed everywhere: no `publisherId`, no registered key set,
  or no signature never verifies — an impersonated identity is dropped,
  counted in `signatureFailures`, and audited as
  `signature_verification_failed` with `detail.kind: 'publisher'`.
- **Rotation** — the WR-20/EB-84 convention verbatim: newest key signs,
  retired keys verify inside `graceMs` (inclusive), re-setting stamps
  rotation monotonically, fully-elapsed keys are pruned.
- **Redaction ordering** — `setTopicRedaction` (EB-68) runs at admission,
  before signing at fan-out: both signatures cover the redacted wire
  bytes, so redaction never breaks verification.

## Retained messages (MQTT-style)

Opt-in per-topic retained messages (`src/bus.ts`, EB-87 — real-time
systems / messaging): a `publish` carrying `retain: true` on a topic with
an enabled retained rule additionally stores the message as that topic's
retained message — the latest value a late-joining subscriber receives as
a snapshot at subscribe time, before any live message:

```ts
bus.setTopicRetained('config.*', true);
bus.publish('config.pricing', { tier: 'pro' }, { retain: true });
// …later, on another part of the system:
bus.subscribe('config.*', (msg) => {
  // First call: { topic: 'config.pricing', payload: { tier: 'pro' },
  //   seq, retained: true } — then live messages follow.
});
bus.publish('config.pricing', undefined, { retain: true }); // clears it
```

How it works:

- **Rules** — `setTopicRetained(topicPattern, enabled)` /
  `clearTopicRetained(topicPattern)`. The rule key is the exact string
  passed; match resolution mirrors `setTopicTtl`: an exact-topic rule
  wins over patterns, the earliest-registered matching pattern wins
  (independent matcher cache — never inflates `patternCacheSize`). With
  no matching rule a `retain: true` publish is an ordinary publish — the
  flag is silently ignored — so retained storage is strictly opt-in.
  Removing a rule stops future retained publishes from updating the
  table; already-stored retained messages stay deliverable. Empty
  patterns and non-boolean flags throw `RangeError` at configuration
  time.
- **Store** — one entry per exact (alias-resolved) topic; the latest
  retained publish wins, overwriting the previous value. A rejected or
  shed publish never touches the store: the message goes through the
  normal publish pipeline (admission, fan-out, durable log) and only an
  admitted publish updates retained state.
- **Clear** — publishing an empty payload with `retain: true` clears the
  topic's retained message (MQTT convention). "Empty" is measured in
  JSON-serialized bytes — the same yardstick the byte-budgeted queues
  use: `undefined` and values `JSON.stringify` cannot represent
  (functions, symbols, circular structures) serialize to zero bytes;
  `null` serializes to `null` (4 bytes) and is **not** empty.
- **Snapshot delivery** — a late subscriber first receives the latest
  retained message of every matching concrete topic (a wildcard
  subscription gets one per matching topic, in publish-time order),
  each carrying `retained: true` (absent on live messages). The snapshot
  is delivered synchronously inside `subscribe` — before any
  `resumeFromSeq` / `resumeFromTime` replay and before any live message —
  so snapshot-then-live order is guaranteed by construction, and a
  replay never redelivers a snapshotted message (the exact record is
  skipped in the replay pass). Snapshot deliveries bypass the
  backpressure queue entirely: no backpressure budget burned, no queue
  capacity occupied. Content filters, composite include/exclude
  patterns, and `verifySignature` apply exactly as on the live path;
  keyed/causal ordering gates are bypassed (the first live keyed/causal
  message seeds those gates fresh). Shadow mirrors never receive the
  snapshot (like replay, which shadows reject); consumer-group members
  each receive their own snapshot, mirroring per-member replay;
  reliable subscribers receive it as tracked at-least-once deliveries.
  Each snapshot delivery establishes the per-topic gap baseline like a
  first delivery — a late joiner never counts pre-subscription messages
  as gaps — and counts into `deliveredMessages` like replayed messages.
- **Envelope** — the stored envelope is the wire form: the compressed
  bytes when a compression rule applied, plus the HMAC `{kid, sig}` when
  a signing rule matched. Snapshot delivery re-registers the envelope
  for transparent inflation and verifies the signature against the same
  post-compression bytes the publisher signed — the existing
  signature-covers-wire-bytes semantics is unchanged.
- **Durability** — retained state is journaled as seq-0 retained records
  (the delayed-delivery convention: state, not messages — invisible to
  replay, never moving the sequence counter); a clear writes a tombstone
  so a restart never resurrects a cleared value. Restart recovery
  rebuilds the table from the log (latest record per topic wins;
  tombstoned or TTL-expired entries rebuild nothing). Retained records
  are never age-evicted by time-based retention — dropping them would
  lose the snapshot on restart.
- **TTL** — a retained message keeps the TTL deadline stamped at publish
  time: past its deadline it is pruned and never snapshotted (nor shown
  in stats) — the snapshot never resurrects an expired message.
  `setTopicRetainedTtl(topicPattern, ttlMs)` / `clearTopicRetainedTtl`
  / `getTopicRetainedTtl` (EB-378) adds a second, independent knob for
  snapshot freshness — a sensor's last-known value, say, should stop
  being served as current long before the message queue would have
  dropped it. A snapshot's effective expiry is the earlier of the
  message TTL deadline stamped at publish time and
  `publishTime + ttlMs`: the retained TTL only shortens, never extends
  (a longer retained TTL loses to a shorter message TTL, and vice
  versa). The bound is stamped at store time and survives restarts via
  the seq-0 log record; a live rule change is re-checked at serve time,
  so tightening stops serving stale snapshots immediately while
  loosening never revives one whose stamped deadline already passed.
  Clearing a rule only stops future stamping — already-stored snapshots
  keep their stamped deadline. `ttlMs = 0` stores-then-immediately-
  expires. Match resolution mirrors `setTopicTtl` (exact wins,
  earliest-registered pattern wins); empty patterns and negative or
  non-finite values throw `RangeError`.
- **Observability** — `getStats().retainedTopics` lists
  `{ topic, seq, at }` per topic holding a retained message (sorted by
  topic; TTL-expired entries filtered out); `getStats().retainedExpiredMessages`
  (global) and each topic's `retainedExpiredMessages` count pruned
  snapshots, once per entry. Prometheus:
  `eventbus_retained_topics` (gauge). Rule changes and publish-driven
  clears are recorded in the subscription audit log as
  `retained_rule_set` (`{ enabled }`), `retained_rule_cleared`, and
  `retained_cleared` (`{ via: 'publish' }`); retained-TTL rule changes
  as `retained_ttl_rule_set` / `retained_ttl_rule_cleared`
  (both `{ ttlMs }`).
- **Scope notes** — retained state is node-local: bridge/cluster hops
  re-admit as ordinary publishes and do not propagate the retain flag.
  Only `publish` carries `retain`; batch/atomic/delayed publishes do
  not retain.

## Topic pause / resume (ops window)

`pauseTopic` / `resumeTopic` (`src/bus.ts`, EB-88 — real-time systems /
operability): an operator-level "stop" on a topic or topic pattern —
pause publishing during a deploy or incident, then resume:

```ts
bus.pauseTopic('orders.*'); // shed mode (default): publishes rejected outright
bus.publish('orders.eu', order); // -> 0, counted, subscribers see a gap
bus.resumeTopic('orders.*'); // -> true; publishing flows again

bus.pauseTopic('billing.*', { mode: 'queue' }); // needs durableLogDir
bus.publish('billing.eu', invoice); // -> 0, held in the durable-side buffer
bus.resumeTopic('billing.*'); // buffered messages fan out in original order
```

How it works:

- **Rules** — `pauseTopic(topicPattern, { mode })` / `resumeTopic(topicPattern)`.
  The rule key is the exact string passed; match resolution mirrors
  `setTopicTtl`: an exact-topic rule wins over patterns, the
  earliest-registered matching pattern wins (independent matcher cache —
  never inflates `patternCacheSize`). Re-setting a rule replaces its mode
  but keeps an already-held queue buffer (it drains on resume).
  Queue mode accepts `maxBuffered` (EB-401): a positive-integer cap on the
  buffer — once full, further publishes shed like shed mode (counted with
  reason `'topic-paused'`, no sequence number consumed) instead of growing
  the buffer without bound; `setTopicPauseBufferLimit(topicPattern,
  maxBuffered | null, actor = 'system')` revises the bound live (`null`
  clears it back to unbounded; an unknown pattern, an illegal bound, or
  an illegal actor throws `RangeError`, a same-value revision is a no-op
  with no audit), `getTopicPauseBufferLimit(topicPattern)` reports it, and
  the revision is audited as `topic_pause_buffer_limit_revised`
  (`{ previous_max_buffered, max_buffered }`, `null` meaning unbounded).
  Tightening the bound never evicts buffered messages; loosening or
  clearing resumes buffering at once. Passing `maxBuffered` with shed mode
  throws `RangeError` — shed mode never buffers.
  `resumeTopic` on an unknown pattern is a no-op returning `false`.
  Empty patterns throw `RangeError`, non-string patterns `TypeError`,
  an unknown mode `RangeError`, and queue mode without
  `EventBusOptions.durableLogDir` `RangeError` — fail-fast at call time.
- **Modes** — `'shed'` (default) rejects publishes outright: counted in
  `TopicStats.pausedMessages` / `BusStats.pausedMessages`, surfaced on
  `onAdmissionRejected` with reason `'topic-paused'`, and consuming a
  sequence number so subscribers observe the loss as a gap (the
  rate-limit shed semantics, not the schema-rejection semantics).
  `'queue'` holds publishes in a durable-side buffer instead: no sequence
  number consumed, no schema/rate-limit budget burned — the message gets
  its full admission when it fans out at resume, in original publish
  order, each keeping the TTL deadline stamped at pause admission. A
  message whose deadline passed while buffered is counted expired at
  resume, never resurrected.
- **Gate order** — the pause check is the first gate in the publish
  admission pipeline: before the per-publisher rate limiter (EB-79), so a
  paused shed never burns a producer's budget, and before ACL / schema /
  the size cap. It applies uniformly: `publish`, `publishBatch` (per
  entry), `publishAtomic` (any paused entry — shed or queue — rejects the
  whole batch with reason `'topic-paused'`, since a queued message cannot
  be committed synchronously), `publishDelayed` (shed mode fails fast at
  schedule time; queue mode accepts the schedule and defers the due-time
  fan-out into the pause buffer while the pause is still active; a
  schedule accepted before the pause is shed at its due time in shed
  mode), and `publishIdempotent` (the pause check runs before the dedup
  claim, so a paused attempt never occupies a dedup slot; a retry buffered
  twice under queue mode still delivers once).
- **Durability** — buffered messages are persisted as seq-0 pause records
  (the delayed-delivery convention: state, not messages — invisible to
  replay, never moving the sequence counter), tombstoned as each message
  drains at resume or is dropped as expired. Restart recovery rebuilds
  the buffer and fans it out through full admission — pause rules
  themselves are runtime state and do not survive a restart, so the new
  process starts unpaused (the delayed-delivery "already due" precedent).
- **Observability** — `getStats().pausedTopics` lists the active rules
  (`{ topicPattern, mode, bufferedMessages, maxBuffered? }` — the bound
  appears only while one is set); Prometheus:
  `eventbus_paused_messages_total` (counter),
  `eventbus_topic_paused_messages_total{topic}` (counter),
  `eventbus_paused_topics` (gauge). Pauses and resumes are recorded in
  the subscription audit log as `topic_paused` (`{ mode }`) and
  `topic_resumed` (`{ mode, drainedMessages }`); buffer-bound revisions as
  `topic_pause_buffer_limit_revised` (`{ previous_max_buffered, max_buffered }`).

## Consumer group pause / resume (ops window)

`pauseGroup` / `resumeGroup` (`src/bus.ts`, EB-141 — real-time systems /
operability): the group-level counterpart to `pauseSubscriber` (EB-113)
and `pauseTopic` (EB-88). Hold a whole consumer group during a deploy or
incident — delivery stops, the backlog is retained, resume picks up
exactly where delivery paused:

```ts
bus.pauseGroup('workers'); // -> true; members stop receiving
bus.publish('jobs.email', job); // admitted, assigned, queued — not delivered
bus.getStats().pausedGroups; // ['workers']
bus.resumeGroup('workers'); // -> true; queued backlog drains in order
```

How it works:

- **Hold semantics** — pausing is delivery-side only. Publishing,
  admission, group assignment (round-robin cursor or deterministic
  partition ownership) and per-member enqueueing all continue normally;
  only the drain skips members of a paused group. Each member's backlog
  stays queued under its normal backpressure policy (`backpressure` /
  `dropPolicy` / `queueMaxBytes` behave exactly as unpaused), so a long
  pause sheds per the member's own policy — the pause itself drops
  nothing. Resume schedules a flush; every member drains its preserved
  backlog in queue order.
- **Membership churn** — joins and leaves still fire `rebalance` and
  invalidate the assignment while paused; the new assignment simply
  accumulates instead of delivering. The pause is sticky: a groupId that
  is paused, fully drained of members, and re-created stays paused until
  `resumeGroup`.
- **Scope** — one call pauses every competing set under the groupId (the
  same groupId on two patterns pauses both). Other groups and plain
  subscribers are unaffected. Orthogonal to the per-member gates: a
  member that is degraded (EB-18) or manually paused (EB-113) stays held
  until that gate clears too.
- **Validation** — empty groupIds and groupIds with no live competing
  set throw `RangeError`. Both calls are idempotent: pausing an already
  paused group (or resuming a non-paused one) returns `false` and emits
  no duplicate audit entry.
- **Observability** — `getStats().pausedGroups` lists the paused groupIds
  (sorted). Pauses and resumes are recorded in the subscription audit log
  as `group_paused` / `group_resumed` (both carrying `groupId`).

## Cancelling delayed deliveries by topic

`cancelDelayedByTopic(topicPattern)` (`src/bus.ts`, EB-89) cancels every
pending delayed delivery scheduled for one topic — or for every concrete
topic matching a wildcard pattern — in a single call:

```ts
const eu = bus.publishDelayed('orders.eu', order, { delayMs: 60_000 });
const us = bus.publishDelayed('orders.us', order, { delayMs: 60_000 });
bus.cancelDelayedByTopic('orders.*'); // -> { cancelled: 2, delayIds: [eu, us] }
```

How it works:

- **Scope** — only pending, not-yet-fanned-out schedules are cancelled:
  entries that already fanned out, expired, or were individually cancelled
  are not counted. An exact topic matches directly; a pattern expands to
  every concrete topic with pending schedules that it matches (the same
  wildcard syntax as `subscribe`).
- **Result** — `{ cancelled, delayIds }`: the count and the cancelled
  schedule ids in schedule order. An empty result is `{ cancelled: 0,
  delayIds: [] }` — never a throw. Non-string patterns throw `TypeError`,
  empty patterns `RangeError`.
- **Durability** — each cancellation reuses `cancelDelayed`, so every
  cancelled schedule is tombstoned to the durable log (the delayed-delivery
  convention): a restart never resurrects them. Keyed schedules release
  their subscribers' per-key expectations, so a buffered successor is
  enqueued instead of hanging on a keySeq that will never fan out.
- **Observability** — recorded in the subscription audit log as
  `delayed_cancelled` (`{ cancelled, delayIds, topicPattern }`), including
  the empty case, so the operator action is always on record.

## Cancelling delayed deliveries by topic and key

`cancelDelayedByKey(topicPattern, key)` (`src/bus.ts`, EB-236) cancels
every pending delayed delivery scheduled for one topic — or for every
concrete topic matching a wildcard pattern — that carries one
compaction key, in a single call:

```ts
bus.publishDelayed('orders.eu', order, { delayMs: 60_000, key: 'user-42' });
bus.publishDelayed('orders.eu', other, { delayMs: 60_000, key: 'user-99' });
bus.cancelDelayedByKey('orders.*', 'user-42'); // -> { cancelled: 1, delayIds: [...] }
```

How it works:

- **Scope** — both filters must match: the entry's concrete topic must
  match the pattern (exact topic, or the same wildcard syntax as
  `subscribe`) and the entry's key must equal `key`. Unkeyed schedules
  are never matched, and schedules for other keys or topics are
  untouched — the topic scope keeps a bulk key cancellation from
  reaching into unrelated topics that happen to share a key.
- **Result** — `{ cancelled, delayIds }`, the same shape as
  `cancelDelayedByTopic`, with ids in schedule order. Only pending,
  not-yet-fanned-out schedules count; already fanned out, expired, or
  cancelled schedules are not counted, and a repeat call counts each
  schedule at most once. Non-string arguments throw `TypeError`, empty
  ones `RangeError`.
- **Key order** — each cancellation reuses `cancelDelayed`, so every
  cancelled schedule is tombstoned to the durable log and releases
  its subscribers' per-key expectations: a buffered successor for the
  same key is enqueued instead of hanging forever, while other keys'
  sequences are unaffected.
- **Observability** — recorded in the subscription audit log as
  `delayed_cancelled` (`{ cancelled, delayIds, topicPattern, key }`),
  including the empty case. This is orthogonal to
  `cancelDelayedByTopic` (topic alone): this is topic and key together.

## Cancelling delayed deliveries by predicate

`cancelDelayedByPredicate(topicPattern, predicate)` (`src/bus.ts`,
EB-239) cancels every pending delayed delivery scheduled for one topic
— or for every concrete topic matching a wildcard pattern — whose
payload/key satisfies a caller predicate, in a single call:

```ts
bus.publishDelayed('orders.eu', { kind: 'order', priority: 'low' }, { delayMs: 60_000 });
bus.publishDelayed('orders.eu', { kind: 'order', priority: 'high' }, { delayMs: 60_000 });
bus.cancelDelayedByPredicate('orders.*', (payload) => payload.priority === 'low');
// -> { cancelled: 1, delayIds: [...] }
```

How it works:

- **Scope** — the predicate is called once per topic-matching pending
  entry as `predicate(entry.payload, entry.key)`: the payload exactly
  as passed to `publishDelayed` and the entry's compaction key, or
  `undefined` for an unkeyed schedule. A truthy return marks the entry
  for cancellation. Entries outside the topic scope are never evaluated.
- **Fail-closed** — all matching entries are evaluated before anything
  is cancelled, so when the predicate throws for any entry, its error
  propagates and zero schedules are cancelled: a half-cancelled batch
  is impossible, and a retry with a fixed predicate runs against the
  untouched pending set.
- **Result** — `{ cancelled, delayIds }`, the same shape as
  `cancelDelayedByTopic`, with ids in schedule order. Only pending,
  not-yet-fanned-out schedules count; already fanned out, expired, or
  cancelled schedules are not counted, and a repeat call counts each
  schedule at most once. A non-function predicate throws `TypeError`,
  a non-string pattern `TypeError`, an empty pattern `RangeError`.
- **Durability and key order** — each cancellation reuses
  `cancelDelayed`, so every cancelled schedule is tombstoned to the
  durable log and releases its subscribers' per-key expectations: a
  buffered successor for the same key is enqueued instead of hanging
  forever, while other keys' sequences are unaffected.
- **Observability** — recorded in the subscription audit log as
  `delayed_cancelled` (`{ cancelled, delayIds, topicPattern }`),
  including the empty case; the predicate itself is not recorded, since
  a function is not serializable. A throwing predicate records nothing,
  because the failed batch left no effect to audit. This is orthogonal
  to the other bulk cancellations: `cancelDelayed` cancels by id,
  `cancelDelayedByTopic` by topic alone, `cancelDelayedByKey` (EB-236)
  by topic and key — this cancels by topic and by what the message
  carries, so an operator can drop a class of pending messages without
  knowing their keys or ids in advance.

## Publish-side partition routing

`setTopicPartitions(topicPattern, n)` (`src/bus.ts`, EB-90) gives a topic
`n` publish-side partitions (default 1) — the sharding dimension a
partitioned consumer tier needs. Each `(topic, partition)` pair has an
independent sequence counter (the EB-13 per-topic seq, extended), so
`BusMessage.seq` is scoped to the message's partition and subscriber gap
detection baselines are tracked per `(topic, partition)`: partitions never
count each other's numbers as gaps.

```ts
bus.setTopicPartitions('orders', 8);
bus.publish('orders', order, { partitionKey: order.userId }); // sha256(key) mod 8
bus.publish('orders', order, { partition: 3 }); // explicit wins over partitionKey
```

How it works:

- **Selectors** — `PublishOptions.partitionKey` is a consistent-hash
  selector (`sha256(partitionKey) mod partitionCount`): the same key
  always lands on the same partition. `PublishOptions.partition` is an
  explicit partition number and wins when both are set. Both are opt-in;
  without either, every publish lands on partition 0 — a topic whose
  count stays at the default 1 behaves exactly as before.
- **Validation** — `partitionKey` must be a non-empty string;
  `partition` must be an integer `>= 0` and `<` the topic's partition
  count (on a single-partition topic the only valid value is `0`).
  `setTopicPartitions` rejects empty patterns and non-positive-integer
  counts. Everything throws `RangeError` before anything is mutated.
- **Rule matching** — mirrors the TTL convention: an exact-topic rule
  wins over patterns; between patterns the earliest-registered rule wins.
  `clearTopicPartitions(topicPattern)` removes a rule (already-published
  sequence numbers are untouched).
- **Keyed ordering** — partition is a seq/routing dimension only: the
  per-key publish-order mechanism (EB-36) is untouched, so one key keeps
  its publish order even when its messages land on different partitions.
- **Durability** — the assigned partition is stamped on the envelope
  (`BusMessage.partition`) and persisted on the durable-log record:
  replay restores it, and restart recovery rebuilds the per-(topic,
  partition) counters from the log — numbering never restarts and never
  reuses a number across restarts (old logs without partition data seed
  partition 0 from the topic max).
- **Observability** — `getStats()` exposes per-partition
  `publishedMessages`/`lastSeq` rows (only for topics with more than one
  partition; single-partition snapshots are byte-identical to before),
  Prometheus renders
  `eventbus_topic_partition_published_total{topic,partition}`, and rule
  changes are audited as `partition_rule_set` / `partition_rule_cleared`.
- **Health-aware routing** (EB-217, opt-in via
  `EventBusOptions.partitionHealth`) — per-(topic, partition) health
  tracked from *reported* outcomes (`reportPartitionFailure` /
  `reportPartitionTimeout` / `reportPartitionSuccess`; the bus cannot
  observe downstream partition health itself, so the operator, a
  monitoring sidecar, or a bridge is the honest signal source). A
  sliding window of recent outcomes yields a bad-outcome rate
  (`(failures + timeouts) / window`); a partition reaching
  `unhealthyThreshold` (default 0.5, `minSamples` default 10) is cut out
  of routing, and the publish path skips it for the nearest healthy
  partition in wrap-around order. Key affinity is preserved as much as
  possible: the same key keeps its hashed partition unless that
  partition is unhealthy. An explicit `partition` always wins, even when
  unhealthy; when every partition is unhealthy the publish still goes to
  the original candidate (best-effort, never dropped). Recovery needs a
  cool-down of `cooldownSuccesses` (default 5) *consecutive* successes —
  a bad outcome during the cool-down restarts it — and cuts the
  partition back in with a cleared window. `getStats().partitionHealth`
  shows per-partition health, and each reroute is counted in
  `eventbus_partition_skipped_unhealthy_total{topic,partition}` (only
  emitted after the first skip). Without the option everything is
  disabled: no health state, no rerouting, no new stats or series.
  Retune live with `setPartitionHealth({ windowSize?,
  unhealthyThreshold?, minSamples?, cooldownSuccesses? })` (EB-298):
  only the fields provided move, the rest keep their live values, and
  the new values govern from the next report — a tightened window
  truncates the oldest outcomes down to the new window at the next report, a tightened
  threshold/minSamples condemns at the next classify, and a revised
  cool-down arms the next condemnation (an in-flight cool-down counter
  is not rewritten). A bus that never enabled `partitionHealth` gains
  the tracker live on the first call instead (EB-547): `true` or an
  object resolves exactly like a construction-time opt-in (explicit
  fields win, the rest take the defaults — window 20, threshold 0.5,
  minSamples 10, cool-down 5), the fresh tracker starts with an empty
  window — outcomes reported before the enable were never recorded —
  and the enable is live-only (a restart restores the unconfigured
  state). `null` on a never-enabled bus is a silent no-op; `true` on a
  bus that already has a tracker is refused — `true` is an
  enable-only token (EB-540 / EB-536 family convention). A closed bus
  refuses the revision and the enable; illegal values fail closed with
  the live tuning untouched; an identical or empty revision is a no-op
  with no audit. Audited as `partition_health_revised` (old and new
  values — all four old values are `null` on the first enable).
- **Scope note** — partition routing is a publish-side admission
  decision: delayed schedules, pause-buffered messages, and bridge/cluster
  ingress fan out as ordinary (partition-0) publishes.

## Admission dry-run: previewPublish

`bus.previewPublish(topic, payload, opts?)` (`src/bus.ts`, EB-108 —
backend engineering) walks the FULL publish-side admission gate sequence
with ZERO side effects and reports the verdict:

```ts
bus.previewPublish('orders.eu', order);
// -> { admitted: true }

bus.pauseTopic('orders.*');
bus.previewPublish('orders.eu', order);
// -> { admitted: false, reason: 'topic-paused', failedGate: 'topic-pause' }
```

The gate walk mirrors `publish` / `publishIdempotent` exactly: topic-alias
resolution (EB-44) → partition routing (EB-90) → topic pause (EB-88) →
per-publisher rate limit (EB-79) → ACL (EB-41) → schema validation incl.
versioned schemas (EB-20/EB-86) → per-message size cap (EB-64) →
per-topic rate limit (EB-19). With a non-empty `opts.messageId` the
idempotent-dedup suppression gate (EB-27) is consulted where
`publishIdempotent` consults it (after the ACL, before the remaining
gates). The verdict is computed by the same pure shadow decider
(`admissionVerdict`) that `publishAtomic`'s phase-1 admission uses, so a
preview and the real path agree gate-for-gate. One intentional exception:
adaptive sampling (EB-38) is not previewed — the gate is probabilistic,
and a preview cannot draw from the injected random stream without
disturbing the sequence of real publish decisions, so a preview on a
sampled topic reports "admitted" whenever every other gate passes.

Zero side effects means: no sequence number consumed (no downstream
gap), no durable-log writes, no rate-limit tokens taken (budgets are
peeked read-only — repeated previews never drain anything), no enqueue,
no stats counters moved, no subscription-audit events, no idempotency
slot claimed, and no `onAdmissionRejected` callback invocation. Option
validation throws exactly like `publish` (`RangeError` / `TypeError` /
`NamespaceDeniedError`); an out-of-range explicit partition throws
`RangeError`, never a rejection, like `publish`.

Intentional divergences (documented in `src/bus.ts`): a preview never
claims the `(topic, messageId)` dedup slot — a real `publishIdempotent`
after the preview still admits once; chaos faults (EB-103) are not
evaluated (they are one-shot injections); the advisory topic-registry
check (EB-77) is skipped; barrier cut markers (`opts.barrier`) take the
slim alias→ACL admission path, mirroring `fanOutBarrier`.

## Publisher confirmations: publishWithConfirmation

`bus.publishWithConfirmation(topic, payload, opts?)`
(`src/bus.ts`, EB-125 — backend engineering) runs the EXACT `publish`
pipeline — chaos gate, option validation, namespace resolution, circuit
breaker, `fanOut` admission, flush scheduling — and resolves with a
receipt saying what admission decided, Kafka-`acks` style:

```ts
const ok = await bus.publishWithConfirmation('orders.eu', order);
// -> { admitted: true, topic: 'orders.eu', seq: 41,
//      admittedAtMs: 1728981234567,
//      payloadSha256: '9f2c…' }

bus.setTopicSchema('orders.eu', (p) => p.total > 0);
const no = await bus.publishWithConfirmation('orders.eu', { total: -1 });
// -> { admitted: false, topic: 'orders.eu', reason: 'schema',
//      rejectedAtMs: 1728981234567 }
```

The receipt is a discriminated union on `admitted`. `topic` is the fully
resolved concrete topic (namespace + alias resolution) — the topic the
sequence number and the durable-log record belong to. `seq` is the
per-(topic, partition) sequence number stamped at fan-out. `reason`
reuses the `onAdmissionRejected` vocabulary verbatim (`'acl'`,
`'schema'`, `'message-too-big'`, `'payload-too-large'`,
`'rate-limit'`, `'publisher-rate-limit'`, `'alias-retired'`,
`'topic-paused'`) — no new spellings — and the
rejection's zero-side-effect contract matches `publish` exactly: no
sequence number consumed, nothing written to the durable log, no
rate-limit budget burned (the `'rate-limit'` and shed-mode
`'topic-paused'` sheds consume a sequence number, exactly like
`publish`, so subscribers observe the same gap). Invalid arguments
(empty topic, illegal options) throw `RangeError` fail-fast,
synchronously, exactly like `publish`.

`payloadSha256` is the SHA-256 hex (`node:crypto`, zero new
dependencies) of the admitted application-payload bytes: post
admission-time redaction (EB-68) — the exact bytes the durable log
persists for the payload and subscribers receive — and pre
compression (EB-22) / encryption (EB-80), so the publisher can
reproduce the digest from its own bytes (`sha256(JSON.stringify(payload))`
for JSON; raw bytes for binary payloads, EB-92). Payloads with no JSON
encoding hash as the empty byte string.

Opt-in `waitForDurable: true` gives Kafka-`acks=all` semantics: the
receipt resolves only after the message's durable-log record has been
appended. The bus's durable-log append is synchronous (the record is
handed to the OS before `append` returns), so this never sleeps or
polls — the receipt simply resolves after the synchronous publish, at
which point the record is guaranteed on disk. Without a durable log
configured there is nothing to persist and the publish is trivially
durable. (Bus durability is OS-handoff, not fsync-per-message: a power
loss can still lose whatever the OS had not flushed.)

Notes: a topic paused in queue mode (EB-88) reports
`{ admitted: false, reason: 'topic-paused' }` — the message is buffered
for resume, not rejected, and no second receipt fires at resume;
barrier cut markers (`opts.barrier`) confirm with `seq: 0`
(control-plane, never durably logged).

## Publish receipts: publishReceipt / publishReceiptBatch / publishReceiptAtomic

The `publishReceipt*` family (`src/bus.ts`, EB-190 — realtime systems /
backend engineering) is the synchronous, per-entry sibling of
`publishWithConfirmation`: same pipeline, same zero-side-effect contract
on rejection, but the shape is built for batch reconciliation — an
upstream holding the receipt can audit which entries were accepted (with
their stamped sequence numbers) and which were refused (with the gate's
reason), instead of just counting deliveries.

```ts
// Single publish:
bus.publishReceipt('orders.eu', order);
// -> { accepted: [{ topic: 'orders.eu', seq: 41 }], rejected: [] }

bus.setTopicSchema('orders.eu', (p) => p.total > 0);
bus.publishReceipt('orders.eu', { total: -1 });
// -> { accepted: [], rejected: [{ topic: 'orders.eu', reason: 'schema' }] }

// Batch: entries are independent — one entry's rejection never blocks
// the rest:
bus.publishReceiptBatch([
  { topic: 'orders.eu', payload: ok },
  { topic: 'orders.eu', payload: bad },
]);
// -> { accepted: [{ topic: 'orders.eu', seq: 42 }],
//      rejected: [{ topic: 'orders.eu', reason: 'schema' }] }

// Atomic batch: all-or-nothing. On failure nothing is committed and
// every entry is listed — entries that failed their own gates carry
// their own reason, the rest carry the batch-level cause:
bus.publishReceiptAtomic([
  { topic: 'orders.eu', payload: ok },
  { topic: 'orders.eu', payload: bad },
]);
// -> { accepted: [],
//      rejected: [{ topic: 'orders.eu', reason: 'schema' },
//                 { topic: 'orders.eu', reason: 'schema' }] }
```

`reason` reuses the `AdmissionRejectReason` vocabulary verbatim — the
same reasons `onAdmissionRejected` reports, so a rejected entry
reconciles 1:1 with the bus's admission-rejection counters
(`'idempotency-conflict'` surfaces as `'duplicate'`, matching the hook).
`publish` / `publishBatch` / `publishAtomic` keep their existing return
shapes untouched; the receipt family is purely additive (it shares the
extracted `publishBatchEntry` / `admitAtomicBatch` / `commitAtomicBatch`
code paths, so the receipt and the legacy call can never disagree on an
admission decision). One receipt is counted in
`getStats().receiptsIssued` per call.

## Declarative configuration snapshots

`exportBusConfig()` / `applyConfig(snapshot, { dryRun? })` /
`detectConfigDrift([baseline])` (`src/config.ts`, `src/bus.ts`, EB-91)
treat the bus's configuration as data: ACL rules, namespace
registrations, per-publisher rate limits, durable-log retention, and the
per-topic rule tables (TTL, retained, publish rate limit, max
subscribers, allowed lateness, compression, signing-key metadata, alias,
route, partitions, publish sampling rate `sampleRate` — the
`setTopicSampleRate` drop rate in `[0, 1]`, EB-657 — and the admission
dead-letter rule `admissionDlq` — the `setTopicDeadLetterTopic`
`{ dlqTopic, retentionMs? }` routing for rejected publishes, EB-659 —
and the per-topic byte caps `maxMessageBytes` / `maxPayloadBytes` —
the `setTopicMaxMessageBytes` / `setTopicMaxPayloadBytes` admission
limits, EB-660; the bus-level default byte caps are not in the
snapshot — and the retained-snapshot freshness bound `retainedTtlMs`
— the `setTopicRetainedTtl` bound, EB-661, where `0` round-trips as a
real store-then-immediately-expire rule, distinct from no bound —
and the per-key publish rate limit `keyRateLimit` — the
`setKeyRateLimit` `{ messagesPerSec, burst }` hot-key gate, EB-666,
exported with the burst default already filled in, coexisting with
the per-topic `rateLimit` on the same pattern — and the watermark
idle-advancement rule `watermarkIdleMs` — the
`setTopicWatermarkIdle` quiet-source timeout, EB-667, coexisting
with `allowedLatenessMs` on the same pattern — and the
sensitive-field redaction rule `redactionFields` — the
`setTopicRedaction` field-path list, EB-670, exported as dotted
paths only, never the masked values, with an empty list
round-tripping as a registered rule that masks nothing — and the
in-memory lookback retention rule `lookback` — the
`setTopicLookback` `{ lookbackCount?, lookbackMs? }` ring-buffer
bounds a late-joining subscriber replays from, EB-671, bounds
only, never the buffered messages — and the per-key TTL rule
`keyTtlMs` — the `setTopicKeyTtl` cold-key eviction bound for
keyed-compacted durable logs, EB-673, the bound only, never the
evicted keys or their tombstones; applying it to a bus without a
durable log with keyed compaction fails closed and rolls back
rather than silently dropping the rule — and the payload-size
histogram rule `payloadHistogram` — the
`setTopicPayloadHistogram` `{ buckets }` boundaries admitted
publishes are sampled into, EB-674, boundaries only, never the
accumulated counts; re-applying the same boundaries is a no-op
and does not reset live counts — and the delayed-delivery topic
priority rule `delayedTopicPriority` — the
`setDelayedTopicPriority` same-tick fan-out priority, EB-676, any
finite number with negative values legal and a registered `0`
round-tripping as a real rule distinct from absence; the pending
delayed schedules themselves never travel — and the key-level
delayed-delivery priority rules `delayedKeyPriorities` — the
`setDelayedPriorityByKey` `{ topicPattern, key, priority }` rules
in registration order (order decides which matching wildcard rule
wins, so the list is top-level and never sorted; a key rule still
overrides the topic-level `delayedTopicPriority` for its
schedules), EB-730, any finite number with negative and fractional
values legal and a registered `0` round-tripping as a real rule;
the pending schedules and effective priorities never travel, rules
absent from the snapshot are cleared, and a pure registration-order
change is reported and applied as its own `delayedKeyPriorities`
change — and the per-topic
durable-log age-retention override `topicDurableLogMaxAgeMs` — the
`setTopicDurableLogMaxAgeMs` bound pinning one concrete topic
against later moves of the bus-global `durableLogMaxAgeMs`, EB-678,
the bound only, never the already-evicted history; applying it to
a bus without a durable log fails closed and rolls back rather
than silently dropping the pin, and the global bound lands before
the override on apply so the pin holds against the restored
global value — and the per-topic durable-log retained-entry
override `topicDurableLogMaxEntries` — the
`setTopicDurableLogMaxEntriesPerTopic` bound pinning one concrete
topic against later moves of the bus-global entry bound
(`setDurableLogMaxEntriesPerTopic`), EB-731, a positive integer,
the bound only, never the already-evicted history; applying it to
a bus without a durable log fails closed and rolls back rather
than silently dropping the pin, tightening does not force an
immediate compact, and the bus-wide entry bound itself is not
snapshotted — and the per-topic durable-log publish-dedup
journal override `topicDurableLogPublishDedupMaxEntries` — the
`setTopicDurableLogPublishDedupMaxEntries` retained-claim bound
pinning one concrete topic against later moves of the bus-global
journal bound (`setDurableLogPublishDedupMaxEntries`), EB-734, a
positive integer, the bound only, never the already-trimmed
claims; applying it to a bus without a durable log fails closed
and rolls back rather than silently dropping the pin, tightening
does not force an immediate journal rewrite, and the bus-wide
journal bound itself is not snapshotted — and the per-topic
durable-log key-compaction switch override
`topicDurableLogKeyCompaction` — the
`setTopicDurableLogKeyCompaction` switch pinning one concrete
topic against later moves of the bus-global switch
(`setDurableLogKeyCompaction`), EB-736, a boolean where `false`
round-trips as a real full-history pin distinct from absence
(following the global switch); the compacted records and key
index never travel, applying it to a bus without a durable log
fails closed and rolls back rather than silently dropping the
pin, flipping it does not re-seal segments, and the bus-wide
switch itself is not snapshotted — and the per-topic
durable-log segment-rotation trigger override
`topicDurableLogSegmentRotation` — the
`setTopicDurableLogSegmentRotation` `{ maxEntriesPerSegment?,
maxSegmentAgeMs? }` triggers (at least one present) sealing one
concrete topic's live segment, EB-737, the triggers only, never
the sealed-segment list or segment-chain state; a trigger absent
from the override stays absent on apply rather than being
inherited from the target bus's global triggers, applying it to a
bus without a durable log fails closed and rolls back rather than
silently dropping the pin, on a bus with no global rotation yet
the install enables rotation with those triggers as the new
global triggers, applying does not recount or immediately rotate
the in-flight segment, and the bus-wide triggers themselves are
not snapshotted — and the per-topic durable-log S3
readback-cache bounds override `topicDurableLogReadbackCache` —
the `setTopicDurableLogReadbackCache`
`{ readbackCacheMaxSegments, readbackCacheMaxBytes }` bounds
(both always present, the merged full pair) for one concrete
topic's remotely-pulled segment cache, EB-739, the bounds only,
never the cached-segment list or LRU state; a `0` bound
round-trips as a real cache-disabled pin distinct from absence
(following the global bounds), applying it to a bus without a
durable log or without segment offload fails closed and rolls
back rather than silently dropping the pin, applying tighter
bounds prunes that topic's cache at once, and the bus-wide
bounds themselves are not snapshotted — and the per-topic
durable-log S3 offload local-retain segment-count override
`topicDurableLogRetainLocalSegments` — the
`setTopicDurableLogRetainLocalSegments` count of newest archived
segments staying local after upload for one concrete topic,
EB-740, the count only, never the uploaded-segment list or
manifest state; `null` encodes the `Infinity` full-retention pin
(JSON has no `Infinity`) and a `0` count round-trips as a real
keep-nothing-local pin, both distinct from absence (following the
global count), applying it to a bus without a durable log or
without segment offload fails closed and rolls back rather than
silently dropping the pin, applying a tighter count trims that
topic's local segments at once, and the bus-wide count itself is
not snapshotted — and the per-topic
publish circuit breaker rule
`publishCircuitBreaker` — the `setPublishCircuitBreaker`
`{ consecutiveShedPublishes, halfOpenProbeIntervalMs }` thresholds with
the setter's defaults materialized, EB-725, thresholds only, never the
live gate state or counters; records materialized from the bus-level
default (`setDefaultPublishCircuitBreaker`) and the default itself are
not snapshotted, and applying new thresholds to an already-armed
breaker revises them in place so an open breaker stays open with its
counters intact — and the per-topic delayed-delivery capacity
budget `topicDelayedCapacity` — the `setTopicDelayedCapacity`
pending-`publishDelayed` budget for one concrete topic, EB-728, a
non-negative integer where `0` round-trips as a real
refuse-every-new-schedule rule distinct from absence (unlimited);
the pending schedules and rejection counters never travel,
applying a tighter budget never evicts schedules already pending;
the bus-wide (`setDelayedCapacity`) budget is not snapshotted —
and the per-key delayed-delivery capacity budgets
`keyDelayedCapacity` — the `setKeyDelayedCapacity` budgets for one
concrete topic as a `{ key: budget }` record, EB-729, non-negative
integers where a key's `0` round-trips as a real
refuse-every-new-schedule-for-that-key rule distinct from the key's
absence (unlimited) and an empty record is rejected; the pending
schedules and rejection counters never travel, and applying a
tighter budget never evicts schedules already pending — and the
tenant namespace quota rules
`namespaceQuotas` — the `setNamespaceQuota`
`{ namespace, pattern, messageLimit?, byteLimit?, softMessages?,
softBytes?, windowMs }` rules in registration order (order is
priority: the earliest-registered matching pattern wins, and a
`'*'`-namespace or soft-threshold-only rule round-trips as
registered), EB-726, limits only with the `windowMs` default
materialized, never the accumulated usage, buckets, or
shed/warning counters; applying revised limits to a live rule
preserves its usage so a tightened limit bites immediately, rules
absent from the snapshot are cleared, and a pure registration-order
change is reported and applied as its own `namespaceQuotas` change)
export as one JSON-safe snapshot (`v: 1`).

```ts
const snapshot = bus.exportBusConfig();
JSON.stringify(snapshot); // check into version control, ship to another process

// Preview a desired state without touching anything:
const { changes } = bus.applyConfig(desired, { dryRun: true });

// Apply it: every change goes through the same setters the imperative
// API uses, so all validation still applies.
const { applied } = bus.applyConfig(desired);

// Did the runtime drift since the last apply?
const drift = bus.detectConfigDrift(); // [{ path, expected, actual }]
```

How it works:

- **Diff, then apply** — the snapshot is validated fail-fast
  (`TypeError`/`RangeError` on malformed input, before anything is
  mutated), diffed against the live configuration, and each granular
  change (`topicRules["market.**"].ttlMs`, `namespaces["t1"]`, `acl`, …)
  is applied through the existing setters.
- **Atomic rollback** — if any change throws mid-apply, every
  already-applied change is rolled back to the pre-apply state and a
  `ConfigApplyError` is thrown carrying the failed path, the applied
  paths, and whether the rollback succeeded. The bus is never left
  half-configured. Applies and rollbacks are audited as
  `config_applied` / `config_rolled_back` in the subscription audit log.
- **Fail-closed restores** — a snapshot never carries enough to rebuild
  everything, so changing these via `applyConfig` is refused rather
  than guessed: signing keys (snapshots carry key ids only, never
  secrets — restore with `setTopicSigningKey`), compression dictionaries
  (id only — re-register bytes with `setTopicCompression`), and routes
  whose live registration carries a predicate. Exporting is always safe:
  key material is never exported.
- **Drift detection** — `applyConfig` stores the applied snapshot as
  the baseline; `detectConfigDrift()` diffs live state against it
  (pass an explicit snapshot to compare against any other baseline).
  Without a baseline it throws — there is nothing to compare against.
- **Scope note** — schema validators and route predicates are
  functions and cannot be serialized; per-subscriber runtime state
  (queues, health, offsets) is operational state, not configuration.
  Neither is snapshotted.

## Binary payload passthrough

`publish(topic, bytes, { binary: true })` (`src/bus.ts`, EB-92) sends
raw bytes (`Uint8Array`, or an `ArrayBuffer` which is wrapped in a
zero-copy view) through the whole pipeline with no JSON serialization —
for protocols, codecs, and media frames that are already bytes. Anything
else as payload with `binary: true` throws `TypeError` before anything
is mutated.

```ts
const frame = new Uint8Array([0xde, 0xad, 0xbe, 0xef]);
bus.publish('camera.frame', frame, { binary: true });
bus.subscribe('camera.**', (msg) => {
  msg.payload instanceof Uint8Array; // true — the same bytes
});
```

How it works:

- **Zero-copy in process** — the subscriber receives the published
  buffer itself (no copy, no `JSON.stringify`); subscribers that do not
  opt in keep the classic JSON behavior, and a `Uint8Array` published
  *without* `binary: true` still serializes as JSON exactly as before.
- **Byte-true admission** — the max-message-bytes cap (EB-64) and the
  compression threshold (EB-22) measure wire bytes, not JSON length;
  the schema validator (EB-20) receives the `Uint8Array`, so a binary
  topic's validator is written against bytes; redaction (EB-68) is
  skipped (bytes have no fields).
- **Signing covers wire bytes** — the HMAC topic signature (EB-84)
  covers the raw bytes (post-compression when compressed), and
  `verifySignature` subscribers check those same bytes; unsigned binary
  messages fail closed like unsigned JSON ones.
- **Durable log v2** — binary messages persist as `v: 2` lines carrying
  `payload_b64` (base64 of the wire bytes, with an explicit version
  marker), so a JSON reader never mistakes the bytes for a value.
  Restart recovery and `resumeFromSeq` replay restore raw bytes; a
  binary message compressed at publish inflates back to bytes, never
  `JSON.parse`d. Corrupt base64 reads as a corrupt line, not as
  truncated bytes.
- **Scope note** — only `publish` / `publishIdempotent` accept
  `binary`; batch, atomic, and delayed publishes do not carry
  per-message binary flags. Binary messages survive topic routes,
  cross-bus forwards, and the pause buffer as bytes. The bridge
  transport does not encode binary payloads (a JSON-based transport
  would need its own framing) — binary is an in-process feature.
  Auto-trained compression dictionaries (EB-60) skip binary topics;
  use an explicit dictionary via `setTopicCompression` instead.

## Subscription lifecycle audit log

Every subscription change is recorded in an append-only audit log —
`subscribe` / `unsubscribe` / pattern hot-updates (`updateSubscriptionPattern`)
/ consumer-group join-leave / group rebalances / topic-registry changes:

```ts
const sub = bus.subscribe('orders.*', handler, { actor: 'checkout-svc' });
bus.updateSubscriptionPattern(sub.id, 'orders.v2.*');
sub.unsubscribe();

bus.getSubscriptionAudit({ action: ['subscribe', 'unsubscribe'] });
// [{ v:1, at:…, action:'subscribe', subId:'sub-1', pattern:'orders.*', actor:'checkout-svc' },
//  { v:1, at:…, action:'unsubscribe', subId:'sub-1', pattern:'orders.v2.*', actor:'system' }]
```

This is the complement of `onAuthzDenied`, which only fires for
*rejected* authorization decisions: the audit log records the normal,
successful lifecycle the denial hook deliberately ignores.

Details:

- **Actor** — `SubscribeOptions.actor` names who made the change
  (service, operator); defaults to `'system'` (lease/idle expiry, pattern
  updates, group leave). An empty/non-string actor throws `RangeError`
  before anything registers.
- **Query** — `getSubscriptionAudit({ since, until, action, limit })`
  filters the bounded in-memory index (default 1000 entries, oldest
  evicted; `subscriptionAuditMaxEntries` tunes it). `since` is inclusive,
  `until` exclusive, `limit` keeps the most recent matches, oldest first.
- **Retune the bound live.** `setSubscriptionAudit({ maxEntries })`
  (EB-321) revises the in-memory retention bound without restarting the
  bus: only the bound moves, the audit chain itself is untouched, and
  the entries already recorded are retained — the revision event is
  itself appended to the same log under the new bound, so a shrink is
  already reflected when the call returns (the revision event evicts
  the oldest rows down to the new bound) while a widened bound simply
  retains more. Evicted rows only leave the in-memory view (the
  on-disk files are never rewritten) and the hash chain stays valid.
  Illegal values fail closed with the live bound untouched; an
  identical or empty revision is a no-op with no audit. Audited as
  `subscription_audit_revised` (old and new bound).
- **Persistence** — `EventBusOptions.subscriptionAuditDir` opts into daily
  `audit-YYYY-MM-DD.jsonl` files (one per UTC day, created when missing);
  without it the in-memory index still records everything, but a restart
  loses the history. On startup the index back-fills from existing files,
  skipping corrupt lines — a damaged audit directory never prevents the
  bus from starting.
- **Migrate the directory live.** `setSubscriptionAuditDir(dir, actor?)`
  (EB-423) moves the disk sink without restarting the bus: future appends
  land under the new directory, while the in-memory index and the hash
  chain head stay exactly as they are — entries recorded before the move
  stay queryable and the chain keeps verifying. Files already in the new
  directory are *not* back-filled into the live view (they become visible
  only after a restart); the old directory simply stops receiving new
  appends and its files are left exactly as they are. A bus built without
  a directory gains disk landing on the first migration (the migration
  event itself is the first append under the new directory). A closed bus,
  an illegal actor, and a non-string or empty `dir` fail closed with the
  live log untouched; migrating to the current directory is a no-op with
  no audit. The migration is live-only — a restart restores the
  construction-time directory. Audited as
  `subscription_audit_dir_revised` (`{ oldDir, dir }` — only the
  directories, never any bound; `oldDir` is `null` when the bus was built
  without a `subscriptionAuditDir`).
- **Error isolation** — a failed disk append is counted, never thrown
  into the subscribe/unsubscribe path; a throwing audit hook cannot
  exist, because there is no hook — only the log.
- **Detail payloads** — `update_pattern` carries `{ from }`;
  `rebalance` carries `{ trigger, memberId, members }`;
  topic-registry changes carry the registration metadata;
  `signature_verification_failed` carries `{ seq, kid? }`;
  `retention_updated` carries `{ from, to }` (null when unset);
  `retained_rule_set` carries `{ enabled }`, `retained_cleared` carries
  `{ via: 'publish' }`; `partition_rule_set` carries `{ partitions }`;
  `barrier_dropped` carries `{ epoch, lastEpoch }` (EB-98);
  `subscriber_quarantined` carries `{ consecutiveErrors }` (EB-197).
- **Tamper-evident hash chain** — every event carries a `prevHash` /
  `hash` link; see "Audit log hash chain (EB-198)" below.

## Publish audit journal (EB-138)

`EventBusOptions.publishAudit` opts into an append-only journal of every
publish admission decision — admitted publishes and admission rejections
(the EB-39 `AdmissionRejectReason` vocabulary) — persisted as
`__publish_audit.jsonl` under `durableLogDir` (requires it):

```ts
const bus = new EventBus({ durableLogDir: './data', publishAudit: true });
bus.publish('orders.created', payload, { publisherId: 'checkout-svc' });

bus.getPublishAudit({ topic: 'orders.created' });
// [{ v:1, outcome:'admitted', topic:'orders.created', seq:1,
//    publisherId:'checkout-svc', admittedAtMs:… }]
bus.getPublishAudit({ since, until, publisherId, limit });
```

Details:

- **Admitted lines** carry `{ topic, seq, publisherId?, traceId,
  messageId?, key?, admittedAtMs }` — never the payload body, so large
  or sensitive payloads stay out of the audit trail. `traceId` is parsed
  from the publish's `traceparent`.
- **Rejected lines** cite the EB-39 `reason` (`'acl' | 'schema' |
  'message-too-big' | 'payload-too-large' | 'rate-limit' |
  'publisher-rate-limit' | 'duplicate' | 'alias-retired' |
  'topic-paused' | 'circuit-breaker' | 'sampled'`).
- **Rotation** — the live file rotates (renamed, never deleted — the
  EB-61 archive convention) to `__publish_audit.<YYYY-MM-DD>.<n>.jsonl` on
  UTC-day rollover or past the live-file byte budget (default 64 MiB,
  `maxBytes` tunes it).
- **Recovery** — on construction the bounded in-memory read view
  (default 10000 entries, `maxEntries` tunes it) back-fills from the
  on-disk files, skipping corrupt lines; a damaged journal directory
  never prevents the bus from starting. Archived files are recovered
  too (EB-420): the day segment in an archived name carries dashes
  (`__publish_audit.2026-10-16.0.jsonl`), and the recovery filter
  matches exactly that dashed form, so entries written before a
  rotation stay queryable — and stay in the hash chain — after a
  restart.
- **Best-effort** — a failed append or rotation never throws into the
  publish path; it is counted in
  `getStats().publishAuditWriteErrors` instead.
- **Scope** — every genuine fresh admission is journaled: `publish`,
  `publishBatch` (per entry), `publishAtomic`, `publishIdempotent`,
  delayed publishes (at due-time admission), route forwards,
  bridge/cluster ingress, and pause-buffer drains. Pre-admitted
  re-fan-outs and diagnostic publishes are not.
- **Tamper-evident hash chain** — every record carries a `prevHash` /
  `hash` link; see "Audit log hash chain (EB-198)" below.

Retune live with `bus.setPublishAudit({ maxEntries?, maxBytes? })`
(EB-309): only the fields provided move; the new values govern from
the next record onward — a tightened `maxEntries` evicts down to the
new bound at the next record (in-flight entries are never cleared or
rewritten), and a revised `maxBytes` is honored by the next record's
rotation check, so a tightened budget may rotate the live file at the
next record while a loosened one simply defers the next rotation;
illegal values fail closed with the live tuning untouched; an
identical or empty revision is a no-op with no audit. Audited as
`publish_audit_revised` (`{ maxEntries, oldMaxEntries, maxBytes,
oldMaxBytes }` — both old values `null` on the first enable).

Enable live with the same call (EB-554): a bus that never enabled
`publishAudit` gains a journal on the first `setPublishAudit` — `{}`
takes the full defaults (`maxEntries` 10_000, `maxBytes` 64 MiB), a
partial call fills only the fields it leaves out, and the journal is
built under the bus's own `durableLogDir` with the bus clock. A bus
built without `durableLogDir` cannot be enabled (`RangeError`); `null`
on a never-enabled bus is a silent no-op; publishes from before the
enable were never recorded, and the next publish after the enable is
journaled at once. The enable is live-only — a restart restores the
unconfigured state.

Migrate the directory live with `bus.setPublishAuditDir(dir, actor?)`
(EB-422): a fresh journal is built under the new directory with the
live journal's current `maxEntries` / `maxBytes` and the bus clock,
and the bus swaps to it — new records land in the new directory from
the next record onward, entries already in the new directory are
recovered into the read view at once (and the chain verifies over the
new view), while entries recorded under the old directory leave the
live read view and the old directory's files are left exactly as they
are (never deleted). Only a bus that already enabled `publishAudit`
can migrate (otherwise `RangeError`); a closed bus, an illegal actor,
and a non-string or empty `dir` also fail closed with the live journal
untouched; migrating to the current directory is a no-op with no
audit. The migration is live-only — a restart restores the
construction-time directory (`durableLogDir`). Audited as
`publish_audit_dir_revised` (`{ oldDir, dir }` — only the directories,
never any bound).

## Subscriber-queue drop journal (EB-225)

Aggregate counters (`getStats().droppedMessages`) say how many
messages a subscriber queue shed; they cannot say which ones. The drop
journal answers that: every backpressure shed, every backpressure
refusal, and every drain-time expiry of a non-reliable subscriber's
queue leaves one metadata-only row — topic, subscriber id, per-topic
sequence number, reason, bus-clock timestamp — never the payload:

```ts
const bus = new EventBus({ dropJournalMaxEntries: 1000 }); // default 1000
bus.getDropJournal({ subscriberId: 'sub-1', topic: 'orders.created' });
// [{ topic:'orders.created', subscriberId:'sub-1', seq:7,
//    reason:'evicted', at:… }]
bus.getDropJournal({ reason: 'ttl-expired', since, until, limit });
bus.getStats().dropJournal;
// { total, size, capacity, byReason: { evicted, refused,
//   'ttl-expired', 'deadline-expired' } }
```

Details:

- **Reasons** — `'evicted'` (shed under `drop-oldest`, count or
  byte-budget pressure), `'refused'` (refused newcomer: `drop-newest`,
  the `'block'` tier, or a lower-precedence newcomer refused to
  protect higher-precedence backlog), `'ttl-expired'` (the TTL deadline
  passed before the drain could hand the message to a handler),
  `'deadline-expired'` (the hard delivery deadline, `deadlineAt`,
  passed first). TTL and hard deadline collapse into one `expiresAt`
  at fan-out, so the split is exact for messages the bus itself fanned
  out; replayed, bridged, or cluster-forwarded messages whose origin
  cause is not visible locally report as `'ttl-expired'`.
- **Scope** — non-reliable subscriber queues only. Reliable
  subscribers are not journaled (their loss path is the dead-letter /
  ack machinery), nor are shadow mirrors (their own counters), nor
  graceful-drain skips, filter skips, or dedup duplicates (not drops).
- **Bounded** — the ring evicts the oldest rows past
  `dropJournalMaxEntries`; lifetime totals survive in
  `getStats().dropJournal`, so a full ring never hides that drops
  happened — only which ones, oldest first.
- **Retune the bound live.** `setDropJournal({ maxEntries })` (EB-318)
  revises the retention bound without restarting the bus: only the
  bound moves, the drop determination itself is untouched, and the rows
  already recorded are retained — shrinking does not evict immediately
  (the next record evicts the oldest rows down to the live bound) while
  a widened bound simply retains more. Lifetime totals are unaffected
  by the revision. Illegal values fail closed with the live bound
  untouched; an identical or empty revision is a no-op with no audit.
  Audited as `drop_journal_revised` (old and new bound).
- **Orthogonal** — the reliable DLQ (EB-28) keeps payloads and
  replays; the publish audit (EB-138) records admissions, not drops.
  The drop journal is the per-message record of what the queue itself
  discarded.

## Audit log hash chain (EB-198)

Both audit journals — the subscription lifecycle audit log and the
publish audit journal (EB-138) — chain every record with SHA-256
(`src/auditchain.ts`, `node:crypto` only, zero new dependencies),
mirroring the ledger's audit chain (ledger-api-go LG-11):

```ts
const bus = new EventBus({ durableLogDir: './data', publishAudit: true });
bus.subscribe('orders.*', handler);
bus.publish('orders.created', payload);
await flush();

bus.getPublishAudit();
// [{ v:1, outcome:'admitted', topic:'orders.created', seq:1, …,
//    prevHash:'000…0', hash:'9f2c…' }, …]

bus.verifyPublishAuditChain();      // { ok:true, checked:1 }
bus.verifySubscriptionAuditChain(); // { ok:true, checked:1 }
```

Each record's `prevHash` is the previous record's `hash` (the fixed
`AUDIT_CHAIN_GENESIS` — 64 zero hex digits — for the first record) and
`hash` covers the whole record, so rewriting any journaled field,
deleting a record, or splicing records breaks the continuity and
`verifyAuditChain()` reports the first break:

- `{ ok:false, brokenAt, reason:'content-tampered', expected, actual }`
  — a record's content no longer matches its stored hash;
- `{ ok:false, brokenAt, reason:'link-broken', expected, actual }` — a
  record's `prevHash` no longer matches its predecessor's hash (a
  deletion or splice).

Details:

- **Both layers chained in sync** — the in-memory ring and the on-disk
  JSONL lines carry the same `prevHash`/`hash` links, so a restarted bus
  recovers a verifiable chain (files are read oldest-first, matching
  append order; rotation preserves the links across files). New records
  after a restart link to the recovered head.
- **Bounded-ring caveat** — verification covers the retained window as a
  contiguous segment; the oldest retained record is the segment anchor
  (its link to evicted predecessors cannot be checked).
- **Backward compatible** — journal files written before chaining
  existed carry no chain fields; they parse as before and verify as
  anchors, still anchoring the records chained after them. Malformed
  chain fields are treated as corrupt lines and skipped on recovery.
- **Best-effort, like the journals** — chaining never throws into the
  publish/subscribe path.

## Admission dead-letter topics (EB-139)

`setTopicDeadLetterTopic(topicPattern, dlqTopic, options?)` opts a topic
(or topic pattern) into an admission-phase dead-letter topic: whenever a
publish to a matching topic is rejected at admission — schema validation
(EB-20), per-topic rate-limit shed (EB-19), message-too-big (EB-64), or
broker-level ACL deny (EB-41) — or an admitted message expires in a
subscriber queue before the drain delivers it (TTL drain expiry), the bus
fans one diagnostic record out to the DLQ topic:

```ts
bus.setTopicDeadLetterTopic('orders.*', 'dlq.orders.admission', { retentionMs: 7 * 24 * 3600_000 });
bus.subscribe('dlq.orders.admission', (msg) => alertOn(msg.payload));
// record: { originalTopic: 'orders.us', reason: 'schema',
//           traceId?, publisherId?, payloadBytes, at }
```

Details:

- **Record shape** — `AdmissionDlqRecord { originalTopic, reason,
  traceId?, publisherId?, payloadBytes, at }`: the rejected payload's
  metadata, never the payload body (the `payloadByteSize` yardstick, same
  as the message-size gates). `reason` reuses the EB-39
  `AdmissionRejectReason` vocabulary verbatim for the admission-phase
  gates (`'schema' | 'rate-limit' | 'message-too-big' | 'acl'` — so it
  reconciles 1:1 with `onAdmissionRejected` and
  `rejectedMessages`/`rateLimitedMessages`); `'ttl-expired'` is the
  drain-phase extension, reconciling with `expiredMessages`.
- **Recursion cut** — the record is bus-internal health traffic: it
  bypasses every admission gate via an internal marker (so it can never
  be rejected and re-emitted), and a drained DLQ record never emits a
  second record (bus-side `WeakSet` mark, the EB-57 convention). A
  rejecting schema or a full rate-limit budget on the DLQ topic itself
  does not stop the records.
- **Independent retention** — `options.retentionMs` stamps a per-record
  drain deadline on the DLQ topic's records, independent of any
  `setTopicTtl` rule on the DLQ topic itself (which remains available as
  an alternative). `clearTopicDeadLetterTopic(pattern)` removes a rule.
- **Orthogonal to EB-57** — `DeadLetterOptions.diagnosticTopic` reports
  *delivery*-phase poison messages (per-subscriber DLQ moves); this
  reports *admission*-phase rejections and TTL drain expiries.
- **Observability** — `getStats().admissionDlqEvents` counts every
  emitted record; `eventbus_admission_dlq_events_total` exposes it to
  Prometheus. Opt-in — unset by default, fully backward compatible.

## Prometheus metrics

`src/metrics.ts` renders a `getStats()` snapshot as Prometheus text
exposition (0.0.4), hand-written with zero dependencies:

```ts
import { EventBus } from './src/bus.ts';
import { renderPrometheus, PROMETHEUS_CONTENT_TYPE } from './src/metrics.ts';

const bus = new EventBus();
// ... in your HTTP handler:
res.writeHead(200, { 'content-type': PROMETHEUS_CONTENT_TYPE });
res.end(renderPrometheus(bus.getStats()));
```

Exported series:

| Metric | Type | Source |
|---|---|---|
| `eventbus_published_messages_total` | counter | `totalPublished` |
| `eventbus_delivered_messages_total` | counter | `deliveredMessages` — each handler invocation; at-least-once redeliveries count again |
| `eventbus_dropped_messages_total` | counter | `droppedMessages` — backpressure queue sheds |
| `eventbus_expired_messages_total` | counter | `expiredMessages` — TTL discards |
| `eventbus_throttled_messages_total` | counter | `throttledMessages` — publish-side adaptive throttle sheds |
| `eventbus_rejected_messages_total` | counter | `rejectedMessages` — schema rejections |
| `eventbus_deprecated_schema_messages_total` | counter | `deprecatedSchemaVersions` — publishes admitted under a superseded-but-graced schema version (EB-86) |
| `eventbus_late_messages_total` | counter | `lateMessages` — admitted messages older than their topic's event-time watermark (EB-59; still delivered) |
| `eventbus_rate_limited_messages_total` | counter | `rateLimitedMessages` — per-topic rate-limit sheds |
| `eventbus_circuit_broken_messages_total` | counter | `circuitBrokenMessages` — publishes refused by publish circuit breakers (EB-116): the breaker was open, so `publish` threw `CircuitBreakerOpenError` (fast-fail) |
| `eventbus_circuit_breaker_trips_total` | counter | `circuitBreakerTrips` — times a publish circuit breaker opened (EB-116) |
| `eventbus_duplicate_messages_total` | counter | `duplicateMessages` — idempotent-publish suppressions |
| `eventbus_unregistered_topic_publishes_total` | counter | `unregisteredTopicPublishes` — publishes to topics with no live catalog registration (advisory; delivered normally) |
| `eventbus_filtered_messages_total` | counter | `filteredMessages` — subscriber content-filter skips |
| `eventbus_subscriber_oversize_dropped_total` | counter | `subscriberOversizeDropped` — per-subscriber payload-cap skips (EB-208) |
| `eventbus_subscriber_oversize_dropped_total{topic}` | counter | per-topic `subscriberOversizeDropped` (EB-208); only topics with ≥1 skip carry a series |
| `eventbus_signature_failures_total` | counter | `signatureFailures` — messages discarded by `verifySignature` subscribers (missing/invalid HMAC signature, EB-84) |
| `eventbus_signature_failures_total{topic}` | counter | per-topic `signatureFailures` (EB-84) |
| `eventbus_mirror_conflicts_total{topic}` | counter | per-topic mirror write conflicts — stale writes dropped by per-key last-writer-wins arbitration on the mirror receive side (EB-131); only topics with ≥1 conflict carry a series |
| `eventbus_retained_topics` | gauge | `retainedTopics.length` — topics currently holding an MQTT-style retained message (EB-87) |
| `eventbus_dedup_dropped_messages_total` | counter | `dedupDropped` — subscriber exactly-once dedup suppressions |
| `eventbus_dead_lettered_messages_total` | counter | `deadLetteredMessages` |
| `eventbus_diagnostic_events_total` | counter | `diagnosticEvents` — admitted DLQ diagnostic events |
| `eventbus_admission_dlq_events_total` | counter | `admissionDlqEvents` — admission-DLQ diagnostic records emitted (EB-139) |
| `eventbus_sequence_gaps_total` | counter | `sequenceGaps` |
| `eventbus_expiring_soon_alerts_total` | counter | `expiringSoonAlerts` — TTL expiring-soon warnings fired for subscriber queue heads (EB-110) |
| `eventbus_consumer_lag_slo_breach_total` | counter | `lagSloBreaches` — consumer-group lag SLO breach episodes fired (EB-112) |
| `eventbus_keyed_reordered_messages_total` | counter | `keyedReorderedMessages` — keyed messages held in per-(subscriber, key) reorder buffers |
| `eventbus_causal_buffer_dropped_messages_total` | counter | `causalBuffer.droppedMessages` — causal messages dropped from full per-source reorder buffers (drop-oldest anti-deadlock) |
| `eventbus_causal_buffer_regressed_messages_total` | counter | `causalBuffer.regressedMessages` — causal messages delivered immediately on clock regression |
| `eventbus_topic_published_messages_total{topic}` | counter | per-topic `publishedMessages` |
| `eventbus_topic_circuit_broken_messages_total{topic}` | counter | per-topic `circuitBrokenMessages` (EB-116) |
| `eventbus_topic_partition_published_total{topic,partition}` | counter | per-partition `publishedMessages` (EB-90); only emitted for topics with more than one configured partition |
| `eventbus_partition_skipped_unhealthy_total{topic,partition}` | counter | publishes rerouted away from an unhealthy publish-side partition to the nearest healthy one (EB-217); only emitted after the first skip |
| `eventbus_topic_late_messages_total{topic}` | counter | per-topic `lateMessages` (EB-59) |
| `eventbus_topic_event_time_watermark{topic}` | gauge | per-topic event-time watermark in epoch ms (EB-59); only emitted for topics with at least one event-time publish |
| `eventbus_watermark_idle_advances_total{topic}` | counter | per-topic watermark idle advancements (EB-189); activity-gated — only emitted when at least one topic advanced |
| `eventbus_payload_bytes_bucket{topic,le}` | histogram | per-topic cumulative payload-size histogram of admitted publishes in bytes (EB-143); `le` from the topic's configured buckets plus `+Inf`; only topics with a matching histogram rule |
| `eventbus_payload_bytes_count{topic}` | counter | per-topic sampled publish count (EB-143) |
| `eventbus_payload_bytes_sum{topic}` | counter | per-topic sampled payload bytes (EB-143) |
| `eventbus_subscribers` | gauge | `totalSubscribers` |
| `eventbus_unacked_deliveries` | gauge | `unackedDeliveries` |
| `eventbus_throttled_subscribers` | gauge | `throttledSubscribers` |
| `eventbus_degraded_subscribers` | gauge | `degradedSubscribers` |
| `eventbus_paused_subscribers` | gauge | `pausedSubscribers` — operator-paused subscriptions (EB-113) |
| `eventbus_circuit_breakers_open` | gauge | publish circuit breakers currently open (fast-failing; EB-116) |
| `eventbus_shaped_subscribers` | gauge | `shapedSubscribers` |
| `eventbus_pending_delayed` | gauge | `pendingDelayed` |
| `eventbus_queue_bytes` | gauge | `queueBytes` — buffered payload bytes across subscriber queues |
| `eventbus_causal_buffer_depth` | gauge | `causalBuffer.depth` — messages currently held in per-(subscriber, source) causal reorder buffers |
| `eventbus_topic_subscribers{topic}` | gauge | per-topic fan-out width (subscribers matched by the most recent publish) |
| `eventbus_delivery_latency_ms{quantile,subscriber,pattern}` | gauge | per-subscriber enqueue→delivery queue-dwell p50/p95/p99 (`quantile` = "0.5"/"0.95"/"0.99"); only `deliveryLatency`-tracked subscriptions |
| `eventbus_delivery_latency_samples{subscriber,pattern}` | gauge | samples in the subscriber's latency window |
| `eventbus_delayed_schedule_skew_ms{quantile}` | gauge | delayed-delivery schedule skew: actual fan-out time minus due time (`deliverAt`), p50/p99 (`quantile` = "0.5"/"0.99"); only `scheduleSkew`-enabled buses, only once at least one schedule has been sampled (EB-136) |
| `eventbus_ack_latency_ms{quantile,subscriber,pattern}` | gauge | per-subscriber accepted→ack end-to-end latency p50/p95/p99 (`quantile` = "0.5"/"0.95"/"0.99"); only `ackLatency`-enabled reliable subscriptions |
| `eventbus_ack_latency_samples{subscriber,pattern}` | gauge | samples in the subscriber's ack-latency window |
| `eventbus_subscriber_processing_latency_p99{subscriber,pattern}` | gauge | per-subscriber handler processing-latency windowed p99 — the `latencySlo` alerting signal; only SLO-tracked subscriptions |
| `eventbus_key_hotspot_buffer_depth{subscriber,pattern,key}` | gauge | current per-(subscriber, key) reorder-buffer depth, hottest 10; only `keyHotspot`-enabled subscriptions |
| `eventbus_lag_ms{quantile,subscriber,pattern}` | gauge | per-subscriber enqueue→drain dwell p50/p99 (`quantile` = "0.5"/"0.99"); only `lagMonitor`-enabled subscriptions |
| `eventbus_lag_samples{subscriber,pattern}` | gauge | samples in the subscriber's lag dwell window |
| `eventbus_lag_watermark_ms{subscriber,pattern}` | gauge | live consumer-lag watermark (oldest queued message dwell, 0 when empty); only `lagMonitor`-enabled subscriptions |
| `eventbus_topic_rate_msg_per_sec{topic,window}` | gauge | per-topic publish rate in messages/sec over the trailing window (`window` = "1s"/"1m"/"5m"), load-average style; hot topics only (top 10 by 1m rate) |
| `eventbus_autoscale_signal{subscriber,topic}` | gauge | advisory consumer-lag autoscale signal (EB-192): `1` = `scale_up`, `0` = `hold`, `-1` = `scale_down`; only emitted for rows passed to `renderPrometheus` — see below |
| `eventbus_group_lag_messages{group,topic}` | gauge | consumer-group lag per (group, topic): assigned seq minus consumer checkpoint, excluding live handoff-linger holds |
| `eventbus_group_partition_lag_messages{group,topic,partition}` | gauge | per-partition consumer-group lag for partitioned groups |
| `eventbus_publisher_published_messages_total{publisher}` | counter | admitted publishes per publisher identity (`PublishOptions.publisherId`); only emitted when at least one publisher has admitted a publish |
| `eventbus_nack_reasons_total{subscriber,reason}` | counter | per-subscriber redelivery counts by trigger (`reason` = `handler_throw` / `explicit_nack` / `ack_timeout`); one series per non-zero class, so `getStats().nackReasons` rows with zero counts emit nothing (EB-129) |
| `eventbus_subscriber_label_info{label_key,label_value}` | gauge | live subscriptions per subscriber-label pair (`SubscribeOptions.labels`); only emitted when at least one live subscription carries labels (EB-213) |
| `eventbus_subscriber_label_delivered_total{label_key,label_value}` | counter | handler hand-offs per subscriber-label pair; each invocation counts, redeliveries count again (EB-213) |

The per-publisher series grow with the distinct publisher identities ever
admitted — the same bound as `BusStats.publishers` — so a bus admitting
millions of ad-hoc identities grows the series count. Identities come from
the producer, so this is bounded by the application's own producer space;
anonymous publishes add no series at all.

The per-topic series grow with the distinct topics ever published to — the
same bound as `BusStats.topics` — so a bus fanning out over millions of
ad-hoc topic names grows the series count. Topic names come from the
publisher, so this is bounded by the application's own topic space. The
per-subscriber latency series (four per latency-tracked subscription),
the per-subscriber ack-latency series (four per ack-tracked reliable
subscription), and the per-subscriber lag series (four per lag-monitored
subscription) are bounded by the opted-in subscriber count — monitoring is
opt-in, so unmonitored subscribers add no series. The per-subscriber
processing-latency p99 series (one per `latencySlo`-tracked subscription)
is bounded the same way. `eventbus_topic_rate_msg_per_sec` is the
deliberate exception to the per-topic rule: only the hot-topics set
carries it (10 topics × 3 windows = 30 series max), because
rate-limit/scaling decisions need the busiest topics, not the full topic
space.

## Consumer-lag autoscale signals (EB-192)

`EventBus.getScalingSignal(topic?, subscriberId?)` computes an advisory
scale recommendation from three existing observability signals — the
lag-monitor dwell distribution (EB-35), the per-topic publish rate table
(EB-34), and the delivery-latency distribution (EB-31):

```ts
const signal = bus.getScalingSignal('orders', sub.id);
// { signal: 'scale_up', reason: 'lag-above-threshold',
//   reasonDetail: 'lag p99 60000ms is above the 1000ms threshold with a
//   sustained publish rate of 2/s: add consumer capacity',
//   lagP99Ms: 60000, rate1m: 2, at: 1710000000000 }
```

The signal is **pure advice — the bus never scales anything itself**. An
operator or HPA consumes it and decides.

Decision table (defaults in parentheses):

| Lag p99 | Publish rate (trailing 1m) | Signal |
|---|---|---|
| > `lagThresholdMs` (1000ms) | ≥ `rateThreshold` (1 msg/s) | `scale_up` |
| > `lagThresholdMs` | < `rateThreshold` (spike already draining) | `hold` |
| > `lagThresholdMs` | unknown (no rate history) | `hold` |
| ≤ `idleLagMs` (10ms) | < `idleRate` (0.1 msg/s) | `scale_down` |
| anything else | any | `hold` |

Lag p99 is the lag-monitor drain-dwell p99 when the subscriber has
samples, falling back to the delivery-latency p99; the live queue-head
watermark additionally gates `scale_down` (a drained distribution with
a still-growing queue head is not idle). When no scoped subscription has
lag or delivery-latency instrumentation, the signal is `hold` with
reason `no-data` — a missing signal is never reported as "all clear".

Scoping: `subscriberId` narrows to one subscription (unknown ids throw,
like `droppedCount`); `topic` alone aggregates over every subscription
whose pattern matches the topic; neither aggregates over all
subscriptions and uses the hottest topic's rate. In every scope the lag
input is the worst (max) p99 across the scoped subscriptions.

Thresholds are configured via `EventBusOptions.autoscale` (invalid
values throw `RangeError` at construction) and adjustable at runtime
with `bus.setAutoscaleThresholds(partial)`, which merges over the
current thresholds and validates the result — following the
`setGroupLagThreshold` convention. `bus.getAutoscaleThresholds()`
reads back the thresholds currently in effect (constructor-resolved
values as revised at runtime) as an isolated copy, so an operator
can audit what the signal is judging against after a revision.

Prometheus exposition: pass rows to `renderPrometheus` to emit
`eventbus_autoscale_signal{subscriber,topic}` — encoded `1` =
`scale_up`, `0` = `hold`, `-1` = `scale_down`:

```ts
const rows = [bus.getScalingSignal('orders', sub.id)].map((s) => ({
  signal: s.signal,
  subscriberId: sub.id,
  topic: 'orders',
}));
res.end(renderPrometheus(bus.getStats(), rows));
```

## Barrier cut markers

A barrier (`publish(topic, payload, { barrier: { epoch } })`, EB-98) is a
consistency cut point for barrier-opted-in subscribers
(`subscribe(pattern, handler, { barrier: true })`) — the primitive behind
config switches and snapshot boundaries: "everything the subscriber saw
before this marker is pre-cut; everything after is post-cut."

Protocol, per opted-in subscriber:

1. The first barrier with an epoch strictly higher than any seen before
   arms the gate. The barrier itself is delivered to the handler as a
   control message — `msg.barrier.epoch` on the envelope, `seq` 0, the
   published payload carried verbatim as the cut metadata.
2. Every message arriving after the barrier in *delivery order* is held in
   a pre-queue side buffer (no backpressure budget, no filter/throttle
   evaluated yet) instead of being enqueued.
3. When the barrier is handed to the handler (drained), everything held
   behind it is released at once — re-injected through the normal
   pipeline in arrival order — and the gate disarms.
4. Barrier epochs must be monotonically increasing per subscriber. An
   out-of-order barrier (epoch at or below the highest seen) is discarded
   — never delivered, never arming — counted in
   `getStats().barrier.droppedBarriers`, and recorded in the subscription
   audit log as `barrier_dropped` with `{ epoch, lastEpoch }`.

The cut orders the delivery stream, not publish time. A barrier is
control-plane, not business data: it consumes no per-topic sequence
number (subscribers see no gap; gap detection skips barrier messages),
passes the ACL but skips schema validation, rate limiting, compression,
signing, TTL and the durable log, and never crosses the bridge. The
barrier control message bypasses the subscriber's content filter and
composite matching — a filter must never swallow the cut marker and wedge
the hold behind it — but it is subject to backpressure: if the queue
sheds the barrier, the hold releases fail-open immediately (abandoning
the cut beats abandoning the data, and the stream was already lossy).
Subscribers that did not opt in never see barrier messages at all.

Combination matrix:

- **Causal clocks (EB-62)** — the barrier gate runs first, then the
  causal gate. A held message re-enters the pipeline after the barrier
  gate at release time, so happens-before order is preserved on both
  sides of the cut; the cut marker itself is never reordered behind data.
  (Per-key ordering layers the same way: barrier, then causal, then
  keyed.)
- **Delayed delivery (EB-24)** — a delayed schedule fans out through the
  normal pipeline at its due time, so a message whose due time falls
  after the barrier armed arrives after the barrier in delivery order and
  is held behind it — even when it was scheduled earlier. A barrier
  cannot itself be delayed (`publishDelayed` has no barrier option): the
  cut arms at fan-out time, and a future-dated cut would arm at an
  unpredictable delivery-stream position.
- **Retained messages (EB-87)** — the retained snapshot is handed to a
  late joiner synchronously at subscribe time, before any barrier can
  arm, so it bypasses the barrier gate. A barrier publish ignores the
  `retain` flag: a cut marker is not a value snapshot and never becomes
  one.
- **Durable-log replay (EB-17/EB-42)** — barriers are never written to
  the durable log (replay restores data, not live coordination cuts), so
  a resuming subscriber replays data messages only, with their original
  seqs, and the replay path bypasses the barrier gate. Live barriers arm
  only on live barrier messages, after the replay completes.
- **Consumer groups** — a barrier routes like any message: in a
  competing group exactly one member (the assignee) receives it and arms
  its own hold. It carries no business seq, so it never moves the group's
  committed offsets.
- **Shadow subscriptions** — the mirror carries barrier markers like any
  message, but the hold/release gate does not apply to shadows.

Every hold terminates: the side buffer is bounded (`maxHeldMessages`,
default 1000). On overflow the gate fails open — everything held is
released at once, the barrier is disarmed, and the abandonment is
counted in `getStats().barrier.overflowedHolds`. `getStats().barrier`
reports `{ publishedBarriers, droppedBarriers, heldMessages,
releasedMessages, overflowedHolds }`. Invalid epochs (non-integer,
negative) and hold bounds throw `RangeError` fail-fast, before anything
is mutated.

The hold bound is revisable without re-subscribing (EB-292, via
`setBarrier(subId, maxHeldMessages)`): only a barrier-opted-in
subscription can be retuned — a never-opted-in subscription throws
`RangeError`, as does any bound that fails the subscribe-time rule (a
positive integer). Only `barrier.maxHeldMessages` moves: the epoch
tracking (`lastEpoch`, `armedEpoch`) and the already-held messages are
untouched, so lowering the bound below the live held count fails open on
the next arrival (everything held is released at once and the barrier is
disarmed, exactly like the subscribe-time bound) while raising it admits
more held messages at once — no active cleanup, no drain, no
re-registration. A revision identical to the current bound is a no-op
with no audit. Every success is audited as `barrier_revised`
(`{ maxHeldMessages: <number>, oldMaxHeldMessages: <number> }`).

## WebSocket gateway (EB-99)

`src/gateway-ws.ts` exposes an `EventBus` over RFC 6455 WebSocket so remote
processes — other languages, browsers, edge workers — can publish and
subscribe without embedding the bus. Zero new dependencies (`node:net` +
`node:crypto` + `node:zlib` only); the server-side frame codec is adapted from the
client-side codec in webhook-relay-ts (`src/websocket.ts`, WR-45).

```ts
import { EventBus } from './src/bus.ts';
import { GatewayServer } from './src/gateway-ws.ts';

const bus = new EventBus({ durableLogDir: './data' });
const gw = new GatewayServer(bus, { port: 8080, authToken: 's3cr3t' });
const port = await gw.listen(); // resolves with the bound port
// ... later:
await gw.close(); // drops connections (unsubscribing them) and stops
```

Wire protocol — JSON text frames, plus binary frames (EB-109):

- client → server: `subscribe{pattern,opts}` / `unsubscribe{subId}` /
  `publish{topic,payload,opts}` / `publishBatch{entries}` / `ack{deliveryId}` /
  `nack{deliveryId}` / `ping`
- server → client: `subscribed{subId}` / `unsubscribed` / `message{...}` /
  `published{delivered,duplicate?}` / `pong` / `error{code,message}`
- client → server (binary): a binary frame is
  `[u32 BE headerLen][UTF-8 JSON header][raw payload bytes]`. The only
  binary frame type is `publish` — header `{type:'publish', id?, topic,
  opts?}`, body = raw bytes — published with `binary: true` (EB-92), so
  the full admission pipeline runs on the wire bytes. Answered with the
  text `published` frame.
- server → client (binary): for subscriptions whose `subscribe` carried
  `opts.binary: true`, each delivery is a binary frame with header
  `{type:'message', subId, topic, seq, encoding: 'binary'|'json',
  deliveryId?, redeliveries?}`. `encoding: 'binary'` means the message was
  a binary (EB-92) publish and the body is its raw wire bytes;
  `encoding: 'json'` means any other payload, UTF-8 JSON-encoded.

Semantics:

- **Full admission on publish.** Gateway publishes go through `publish`
  (or `publishIdempotent` when `opts.messageId` is set, EB-27), so ACL
  (EB-41), schema (EB-20), rate-limit (EB-19), TTL, and dedup all apply
  exactly as for in-process publishers. `publishBatch` maps to
  `publishBatch` (EB-03). A refused publish replies `delivered: 0`.
- **ACL on subscribe.** Unauthorized patterns get an error frame with
  `code: 'subscribe_denied'` and nothing registers; the connection stays
  usable.
- **At-least-once over the wire.** `subscribe` with `opts.reliable`
  routes through `subscribeReliable` (EB-11): each message carries a
  `deliveryId` the client must `ack` / `nack`. Nack and ack-timeout
  redeliver through the bus's normal redelivery path; unknown delivery
  ids are ignored (stale acks are normal).
- **Binary payloads over the wire (EB-109).** A binary `publish` goes
  through the exact same admission as a text publish — schema validators
  see the raw bytes (EB-20), the byte-size cap (EB-64) and compression
  threshold (EB-22) measure wire bytes, the HMAC topic signature (EB-84)
  covers those bytes, and `opts.messageId` still routes through
  idempotent dedup. A binary subscriber receives binary publishes as raw
  bytes; non-binary publishes arrive JSON-encoded (`encoding: 'json'` in
  the binary header), so binary subscribers on mixed topics never break.
  Backpressure treats binary frames like text frames: `maxPendingBytes`
  counts their byte size, and overflowing binary frames are dropped and
  counted in `droppedFrames` the same way.
- **Reconnect resume.** `opts` is a `SubscribeOptions` passthrough, so
  `resumeFromSeq` / `resumeFromTime` (EB-17/EB-42) and namespaces (EB-52)
  work for reconnecting clients. Function-valued options (filters, hooks)
  cannot cross the wire.
- **permessage-deflate (RFC 7692, EB-206, opt-in).** Pass
  `permessageDeflate: true` (or an options object) to `GatewayServer`:
  when the client offers `permessage-deflate` in `Sec-WebSocket-Extensions`,
  the server selects it and answers
  `permessage-deflate; client_no_context_takeover` plus any agreed
  window-bits parameters. Client context takeover is never used, and the
  server never reuses its own deflate context either — every message
  compresses and decompresses independently, so a client that reuses
  context across messages fails with a 1007 close instead of silently
  mis-decoding. A gateway started without the extension can gain it
  live (EB-561): `gw.setGatewayDeflate(true)` enables it with the
  construction defaults, or pass an object to tune per field; only
  handshakes that start after the enable negotiate — a connection
  that is already open stays plaintext — and the enable is one-way
  and live-only (a restart drops it, and the extension can never be
  cleared through a revision). Server → client text and binary
  message frames at/above
  `compressThresholdBytes` (default 1024) whose compressed form is
  strictly smaller go out with RSV1 set (the `00 00 ff ff` sync-flush
  trailer is stripped per RFC 7692 §7.2.1); anything else — and any
  failed or non-shrinking deflate — goes out plaintext, never breaking
  frame semantics. Inbound RSV1 frames are inflated symmetrically
  (trailer re-appended, fresh context, 8 MiB decompression-bomb cap).
  Invalid offers (unknown parameters, window bits outside 8–15) fail the
  handshake; clients that offer nothing connect normally in plaintext.
  `serverMaxWindowBits` / `clientMaxWindowBits` (default 15, validated
  8–15) tune the LZ77 windows in each direction. `gw.getStats()` exposes
  `compressedFrames` (RSV1 frames sent), `deflatedBytes` (compressed
  payload bytes on the wire), and `savedBytes` (`original − compressed`,
  so `deflatedBytes + savedBytes` equals the original bytes) — all
  zero-initialized when the extension is disabled. Zero new dependencies
  (`node:zlib` only).
- **Retained snapshots keep wire order.** A synchronous retained snapshot
  (EB-87) is buffered until the subscription registers, so the client
  sees snapshot messages before the `subscribed` ack, then live messages.
- **Auth (opt-in).** With `authToken` set, the handshake must carry
  `Authorization: Bearer <token>` (constant-time compare); otherwise the
  server answers 401 and drops the connection. Both gateways rotate it
  live with `setAuthToken(token)` (EB-350) — a non-empty string rotates,
  `null` clears back to no auth; only later handshakes are judged
  against the new value, established connections are untouched, and
  every rotation is audited as `auth_token_revised` (the token value
  itself is never logged). `gw.getStats().authEnabled` reports whether
  auth is currently armed.
- **Disconnect hook (live-revisable).** `GatewayServer`'s `onDisconnect`
  hook can be swapped live with `setDisconnectCallback(cb)` (EB-451) —
  a function installs it, `null` clears back to no hook, and only the
  next teardown of an already-handshook connection fires it (a throwing
  hook is swallowed, teardown still unsubscribes). Replacement is total:
  the new hook does not automatically chain
  `bus.noteGatewayDisconnect()`, so a hook that does not call it leaves
  the EB-132 disconnect-storm detector blind — chain it yourself when
  the detector must keep seeing disconnects. Re-installing the same hook
  reference (including `null` on a gateway with no hook) is a no-op with
  no audit; every real change is audited as
  `gateway_disconnect_callback_revised` (`{ gateway: 'ws', changed:
  'set' | 'cleared' }`, the function itself never logged).
- **Backpressure.** While a connection's socket buffer is past
  `sendHighWaterMarkBytes` (default 256 KiB) the gateway pauses pushing
  frames and queues them locally, bounded by `maxPendingBytes` (default
  1 MiB). Past the bound the newest frame is dropped and counted in
  `droppedFrames` — the gateway sheds load instead of growing memory.
  `gw.getStats()` reports
  `{connections, framesReceived, framesSent, droppedFrames, authFailures,
  authEnabled, protocolErrors, pausedConnections, connectionQueues, compressedFrames,
  deflatedBytes, savedBytes, limits, deflate}`.
- **Live limit revision (EB-325).** `gw.setGatewayLimits({ maxFrameBytes?,
  maxPendingBytes?, sendHighWaterMarkBytes? })` retunes the three bounds
  without restarting the server: only the fields provided move, an
  illegal value throws `RangeError` with the live limits untouched, and
  an empty or identical revision is a no-op. `sendHighWaterMarkBytes`
  and `maxPendingBytes` govern from the next write on every connection,
  existing ones included; `maxFrameBytes` binds only connections
  established after the revision — a connection that is already open
  keeps the bound its `FrameParser` captured at connect time until it
  reconnects. `gw.getStats().limits` reports the live values.
- **Live handshake-admission revision (EB-390).**
  `gw.setGatewayHandshake({ handshakeTimeoutMs?, maxHandshakeBytes?
  })` retunes how long a fresh socket may take to complete the HTTP
  upgrade handshake (default 10_000ms) and how large an upgrade head
  is accepted (default 8 KiB — room for long `Cookie` / authorization
  headers behind a TLS-terminating load balancer or corporate proxy),
  without restarting the server: only the fields provided move, an
  illegal value throws `RangeError` with the live bounds untouched
  (the timeout must be a positive finite number, the head cap a
  positive integer), and an empty or identical revision is a no-op.
  Both bounds govern from the next connection — a connection whose
  handshake timer is already armed, or whose head is already
  buffered, keeps the values it started with until it reconnects.
  No audit event — the live values are observable in
  `gw.getStats().limits`.
- **Client pressure (EB-161, opt-in).** With
  `clientPressureWatermarkBytes` set, a connection whose queued bytes
  reach the watermark pauses its bus subscriptions (delivery-side hold —
  the subscriber queues keep accumulating under their normal
  backpressure policies, nothing is dropped) instead of letting the
  queue keep growing toward `maxPendingBytes`; draining back under
  `clientPressureRecoveryWatermarkBytes` (default: half the watermark)
  resumes exactly the subscriptions the pressure paused — an
  operator's manual pause is never cleared. Both transitions are
  audited as `client_pressure` / `client_pressure_recovered`
  (`bus.getSubscriptionAudit()`), and `gw.getStats()` exposes
  per-connection `queuedBytes` plus the `pausedConnections` count. A
  slow client can no longer OOM the gateway process.
- **Live client-pressure revision (EB-326).**
  `gw.setGatewayClientPressure({ clientPressureWatermarkBytes?,
  clientPressureRecoveryWatermarkBytes? })` retunes the opt-in pressure
  watermarks without restarting the server: only the fields provided
  move, an illegal value throws `RangeError` with the live watermarks
  untouched, and an empty or identical revision is a no-op. An
  explicitly `undefined` pressure clears the mode — a pressured
  connection's pause is released at once (audited as
  `client_pressure_recovered`) and the gateway falls back to the
  historical `maxPendingBytes` shed-newest behavior. The new watermarks
  govern from the next pressure check on every connection, existing
  ones included. Revising only the pressure keeps the live recovery
  when it is still below the new pressure, otherwise it re-derives to
  half the new pressure (the construction default).
- **Subscription cap (EB-173, opt-in).** With
  `maxSubscriptionsPerConnection` set, a connection that already holds
  that many live bus subscriptions gets an error frame with
  `code: 'subscribe_denied'` for further `subscribe` frames — the
  connection stays open, so a well-behaved client can unsubscribe and
  retry. Defends the gateway against subscription fan-out abuse.
  Non-integer or non-positive values fail fast with `RangeError` at
  construction; unset means unlimited (the historical behavior).
  `gw.getStats()` exposes the live count per connection in
  `connectionQueues[].subscriptions`.
- **Live subscription-cap revision (EB-327).**
  `gw.setGatewayMaxSubscriptionsPerConnection({
  maxSubscriptionsPerConnection? })` retunes the opt-in cap without
  restarting the server: an illegal value throws `RangeError` with the
  live cap untouched, and an empty or identical revision is a no-op.
  An explicitly `undefined` cap clears it back to unlimited. The new
  cap governs from the next `subscribe` frame on every connection,
  existing ones included — tightening denies only new subscribes
  (existing subscriptions are kept), loosening admits the next
  subscribe on an over-cap connection at once.
- **Single-connection disconnect (EB-514).**
  `gw.disconnectGatewayConnection(id)` drops one live connection by
  its gateway-assigned id — the id `gw.getStats().connectionQueues`
  exposes per row — without touching the others: the single-connection
  counterpart of `gw.close()`. Ids are handed out monotonically from 1
  at accept, never reused, never persisted, never put on the wire. The
  teardown is the shared one: a clean close frame first (code 1000,
  `'operator disconnect'`), then unsubscribe of all the connection's
  bus subscriptions, socket destroy, and `onDisconnect` with the id for
  an established connection (so an operator bulk disconnect feeds the
  EB-132 disconnect-storm detector like a client-side drop). A
  connection still mid-handshake can be dropped too, and fires no
  `onDisconnect`. An unknown id — including a stale id for a connection
  that already disconnected — throws `RangeError` fail-closed. There
  is no per-address bulk disconnect (several connections may share one
  remote address) and no audit event; observability is
  `gw.getStats().connections` plus the `onDisconnect` hook. The
  GraphQL gateway is untouched.
- **Live permessage-deflate revision (EB-330).**
  `gw.setGatewayDeflate({ compressThresholdBytes?,
  serverMaxWindowBits?, clientMaxWindowBits?, maxInflatedBytes? })`
  retunes the opt-in permessage-deflate tuning without restarting the
  server: only the fields provided move, an illegal value throws
  `RangeError` with the live tuning untouched, and an empty or
  identical revision is a no-op. The threshold and the bomb cap govern
  from the next message / frame on every connection, existing ones
  included; the window bits bind only connections established after
  the revision — a connection that is already open keeps the window
  bits its handshake negotiated until it reconnects. A gateway that
  never enabled permessage-deflate gains it live through the same
  setter (EB-561): `gw.setGatewayDeflate(true)` takes the
  construction defaults, an object falls back per field to the
  construction defaults, and only handshakes that start after the
  enable negotiate — a connection that is already open stays
  plaintext. The enable is one-way and live-only (a restart drops
  it), and the extension can never be cleared or disabled
  through a revision (an explicitly `undefined` field keeps its live
  value — clearing it would make already-negotiated connections'
  inbound compressed frames fail with a 1002 protocol error). There
  is no audit event for this revision; `gw.getStats().deflate`
  reports the live tuning (`undefined` when disabled).
- **Drain liveness.** The queued backlog is normally drained by the
  socket's `drain` event, which only fires after `write()` returns
  false (past Node's own writable mark). When
  `sendHighWaterMarkBytes` sits below that mark, a short unref'd poll
  retries the flush while backlog remains — otherwise a paused
  connection's queue would stall forever.

Invalid option values throw `RangeError` fail-fast. Inbound frames larger
than `maxFrameBytes` (default 1 MiB) close the connection with 1009 —
this bounds binary frames too. Malformed binary frames (bad header
length, unparseable header) get `bad_frame` error frames without dropping
the connection; malformed JSON text frames and unknown frame types behave
the same.

## Atomic batch subscription (EB-100)

`bus.subscribeMany(entries, commonOpts?)` registers many independent
subscriptions atomically: either every entry registers or none does. On
the first failure — invalid pattern, ACL denial (EB-41), namespace
violation (EB-52), bad options — every already-registered entry is
unsubscribed and the original error is rethrown, leaving the bus exactly
as before the call.

```ts
const subs = bus.subscribeMany(
  [
    { pattern: 'orders.**', handler: onOrder },
    { pattern: 'payments.**', handler: onPayment, opts: { queueSize: 500 } },
    // Consumer-group batch join (EB-16): same group, competing member.
    { pattern: 'jobs.**', handler: onJob, opts: { group: 'workers' } },
  ],
  { filter: (payload) => payload !== null }, // commonOpts, entry opts win
);
// subs: Subscription[] in registration order
```

Notes:

- Each entry is an **independent** subscription (own handler, queue,
  backpressure policy, lifecycle). Contrast with composite patterns
  (EB-70, `SubscribeOptions.patterns`): a composite is one subscription
  matching several patterns with OR/AND/exclusion semantics; a
  `subscribeMany` entry is a separate subscription — the batch is only an
  atomic registration mechanism.
- Per-entry `opts` are shallow-merged over `commonOpts` (entry wins).
  `opts.group` routes the entry through `subscribeToGroup`; `opts.batch`
  entries use the batch-delivery overload. Shadow (EB-63) and namespace
  (EB-52) combination rules apply per entry exactly as in `subscribe`.
- An empty entries array throws `RangeError`; non-function handlers and
  non-object opts throw `TypeError` — all before anything registers.

## Health doctor (EB-101)

`bus.exportBusHealth()` returns a one-shot structured diagnosis of the
bus — the observability entry point for operators:

```ts
const report = bus.exportBusHealth();
// { status: 'healthy' | 'degraded' | 'critical',
//   at: <bus-clock ms>,
//   checks: [{ name, status: 'pass'|'warn'|'fail', detail, suggestion }] }
```

The overall status is `healthy` when every check passes, `degraded` when
any check warns, `critical` when any check fails. Each check carries its
evidence (`detail`, with numbers) and an operator action (`suggestion`).
The call is purely read-only: no publishes, no durable-log writes, no
state changes, no callbacks fired.

Checks, in order:

- `slow-subscribers` — top slowest subscribers by p99 queue dwell
  (EB-31) above `slowSubscriberP99Ms` (default 1000ms), plus handler
  p99 breaching its own latency-SLO threshold (EB-53, reused
  per-subscriber config).
- `subscriber-lag` — live lag watermarks (EB-35) at or above the
  subscriber's own `lagMonitor.thresholdMs` when configured, else the
  doctor fallback `lagWatermarkDefaultMs` (default 30000ms; EB-35
  leaves the threshold absent by design, so the doctor owns the
  fallback).
- `dead-letter-backlog` — messages held in subscriber DLQs (warn);
  a DLQ at `maxEntries` is `fail` (oldest entries are being evicted).
- `consumer-group-lag` — group-lag rows (EB-48) above the effective
  threshold (per-group override via `setGroupLagThreshold`, else the
  bus default of 100).
- `topic-aliases` — re-verifies the alias table is acyclic
  (defense-in-depth; EB-44 already prevents cycles at registration).
- `namespaces` — warns on registered-but-unused namespaces (no
  topics, subscribers, or published traffic).
- `tenant-quotas` — namespace tenant quotas (EB-162) at their soft
  threshold or hard message/byte limit warn (publishes are about to be,
  or already are, shed); graded on current-window usage only.
- `circuit-breakers` — a publish circuit breaker (EB-116) that is
  `open` fails (publishes are being fast-fail refused right now);
  `half-open` warns (the gate is probing the downstream); graded on
  the live state only, never the cumulative trip counter.
- `paused-topics` — an active topic-pause rule (EB-88) in shed mode
  fails (publishes are being rejected), as does a queue-mode rule at
  its buffer bound; a queue-mode rule holding publishes warns.
- `maintenance-mode` — an active maintenance window (EB-158) fails:
  every fresh publish is being rejected bus-wide until
  `exitMaintenance()`; graded on the live flag only, with the
  cumulative shed count as evidence, never the criterion.
- `subscriber-delivery-pauses` — subscribers whose delivery is paused
  by fault isolation warn: health-probe-degraded (EB-18), quarantined
  (EB-197), or breaker-tripped (EB-215); messages queue behind the
  pause rather than being refused, and operator `pauseSubscriber`
  pauses are not graded.
- `delivery-window-overlong` — a delivery window (EB-230) whose
  oldest held message is past the subscriber's `maxHoldMs` fails:
  new arrivals are being refused fail-closed until the window
  opens. Held-but-not-overlong is the normal closed-window hold and
  passes; graded on the live overlong count only, with the
  cumulative rejected count as evidence, never the criterion, so it
  self-clears when the hold flushes.
- `cluster-bridge-connectivity` — a cluster link that connected then
  dropped (serving local-only on cached routes) warns, as does an
  unhealthy bridge transport (EB-168, outbound mirroring paused);
  graded on the live degraded/unhealthy state only, with cumulative
  forward/receive counters as evidence, never the criterion. Local
  delivery continues in both faults, so this warns rather than fails.
- `durable-log` — corrupt segments/archives isolated by checksum
  (EB-94 sidecar) fail; malformed lines skipped during recovery warn.
- `persistence-write-errors` — the best-effort persistence lanes warn
  on any failure since start: publish-audit journal (EB-138) and
  trace-archive journal (EB-167) write errors, trace-archive corrupt
  lines skipped on recovery, and external offset-store (EB-114) write
  errors (committed offsets are memory-only until the store recovers).
- `otlp-export-failures` — the best-effort OTLP exporters warn on any
  failure since start: spans dropped after a failed export POST or
  from a full buffer (EB-105), and metrics export POSTs dropped
  (EB-370); neither exporter retries, so a dead collector or expired
  credential otherwise only shows as rising counters. Buffered spans
  awaiting flush are evidence, never the criterion. An absent lane
  means that exporter is not configured (or the snapshot predates
  EB-642; the two are indistinguishable), and the report carries
  counters only — never the endpoint or headers.
- `ops-alert-failures` — the best-effort ops-alert outlet (EB-132)
  warns on any delivery dropped after exhausting its bounded
  retries since start: lag-SLO, DLQ, and disconnect-storm alerts
  may never have reached the ops endpoint, so the alert channel
  itself gets a dead-man's switch. Sent and dedup-suppressed counts
  are evidence only (suppressed above zero alone means the dedup
  window is working), and the report carries counters only — never
  the sink, secret, or key id.
- `signature-failures` — messages dropped by `verifySignature`
  subscribers (EB-84) because their HMAC signature was missing or
  invalid warn on any count since start: a misconfigured or rotated
  signing key, or forged traffic, otherwise drops messages silently
  while the bus reports healthy. Cumulative, with no threshold (even
  a handful during a key rotation is worth a look) and never a
  failure; the detail lists the worst topics first, truncated, and
  carries counts and topic names only — never keys or payloads.
- `migration-failures` — messages dropped for `schemaVersion`
  subscribers (EB-186) because no migration path reached the
  declared schema version (a missing hop or a throwing transform)
  warn on any count since start: a publisher schema bump with a gap
  in the migration chain otherwise drops messages for older
  subscribers silently while the bus reports healthy. Cumulative,
  with no threshold and never a failure; the detail lists the worst
  topics first, truncated, and carries counts and topic names only
  — never payloads.
- `decrypt-failures` — sealed messages (EB-179 topic encryption)
  dropped fail-closed at delivery because the envelope could not be
  opened (unknown key id, elapsed rotation grace, a cleared
  encryption rule, or a tampered envelope) warn on any count since
  start: a pruned key or an expired grace window otherwise drops
  messages silently while the bus reports healthy. Cumulative, with
  no threshold and never a failure; the detail lists the worst
  topics first, truncated, and carries counts and topic names only
  — never key ids or payloads.
- `rebalance-listener-errors` — a throwing
  `GroupSubscribeOptions.rebalanceListener` callback (EB-209) is
  isolated so it never blocks the rebalance, and warns on any count
  since start: a listener that throws on every rebalance (e.g. its
  `onPartitionsRevoked` `commitOffsetsSync` checkpoint never
  running) otherwise only shows as a rising
  `getStats().rebalanceListenerErrors` counter while the bus
  reports healthy. Cumulative, with no threshold and never a
  failure — the rebalance itself completed, only the callback did
  not — and the report carries the count only.
- `authz-denied` — publish/subscribe operations denied by the
  broker-level ACL (`setAclRules`/`setAclPolicies`) warn on any count
  since start: `getStats().authzDenied` is the security-relevant
  counter — a spike can be an unauthorized-access probe, or a
  misconfigured rule refusing legitimate traffic — and otherwise only
  shows as a rising stats counter while the bus reports healthy.
  Cumulative, with no threshold and never a failure (the ACL is doing
  its job; only the denied operations were refused), and the report
  carries the count only — never the pattern, publisher, or payload
  of a denied operation. The `onAuthzDenied` audit events carry the
  per-denial detail.
- `transform-errors` — publishes refused fail-fast by a throwing
  publish-side transform middleware chain (`setTopicTransforms`,
  EB-147) warn on any count since start: the error is rethrown to the
  publisher with zero side effects, so a transform that throws on
  every matching publish otherwise silently refuses all traffic on
  its topic while the bus reports healthy. Cumulative, with no
  threshold and never a failure; the detail lists the worst topics
  first, truncated, and carries counts and topic names only — never
  payloads, error objects, or transform functions.
- `project-errors` — deliveries failed by a throwing delivery-side
  projection middleware (`SubscribeOptions.project`, EB-144) warn on
  any count since start: the throw rides the same failure path as a
  throwing handler, so a projection that throws on every delivery
  otherwise starves its subscriber of usable payloads while the bus
  reports healthy. Cumulative, with no threshold and never a
  failure; the detail lists the worst subscribers first, truncated,
  and carries counts, subscriber ids, and patterns only — never
  payloads, error objects, or project functions.
- `lineage-cycle-rejections` — publishes refused at admission
  because their lineage already visited the topic and left it (a
  forwarding loop) or the hop count reached `maxLineageHops` warn on
  any count since start: a misconfigured forwarding topology that
  loops every message back to a visited topic otherwise only shows
  as a rising `getStats().lineageCycleRejections` counter while the
  bus reports healthy. Cumulative, with no threshold and never a
  failure; the detail lists the worst topics first, truncated, and
  carries counts and topic names only — never payloads or lineage
  hops.
- `sequence-gaps` — sequence numbers subscribers observed missing
  (messages shed by backpressure, expired by TTL, or shed by topic
  rate limiting; redeliveries never count) warn on any count since
  start: a subscriber silently losing messages to a too-small queue
  otherwise only shows as a rising `getStats().sequenceGaps`
  counter while the bus reports healthy. Cumulative, with no
  threshold and never a failure; the detail lists the worst topics
  first, truncated, and carries counts and topic names only —
  never payloads. The suggestion points at `droppedMessages`,
  `expiredMessages`, and `rateLimitedMessages` for the cause.
- `subscriber-oversize-dropped` — deliveries skipped whole for
  exceeding a subscriber's payload-size cap
  (`SubscribeOptions.subscriberMaxPayloadBytes`, EB-208) warn on any
  count since start: the subscriber's per-topic baseline advances
  over each skip, so the loss produces no sequence gap and stays
  invisible to `sequence-gaps` — a cap configured too small
  otherwise only shows as a rising
  `getStats().subscriberOversizeDropped` counter while the bus
  reports healthy. Cumulative, with no threshold and never a
  failure; the detail lists the worst topics first, truncated, and
  carries counts and topic names only — never payloads. The
  suggestion points at the `subscriberMaxPayloadBytes`
  configuration. Content filtering (`filteredMessages` /
  `headerFilteredMessages`) is not graded: it is the subscriber's
  own narrowing choice, not loss.
- `auto-replay-exhausted` — dead letters that exhausted their
  auto-replay budget (`DeadLetterOptions.autoReplay`, EB-134) and
  were marked poisoned warn on any count since start: that is the
  terminal loss point of the reliable-delivery path — no further
  automatic attempt will deliver them — and `dead-letter-backlog`
  grades only the live DLQ stock, so once the poisoned entry is
  replayed by hand, purged, or its subscriber unsubscribes, the
  loss would otherwise leave no trace while the bus reports
  healthy. Cumulative, with no threshold and never a failure; the
  detail carries the count only — never payloads (`poisoned`
  currently equals this total, so it is not graded separately).
  The suggestion points at `getDeadLetterMessages(subId)` and the
  `maxAutoReplayAttempts` budget configuration.
- `dlq-expired` — dead letters that outlived their TTL
  (`DeadLetterOptions.maxAgeMs`, EB-145) and were dropped by the
  lazy sweep — including entries that expired while awaiting
  approval (EB-233) — warn on any count since start: expired
  entries can never be replayed, and `dead-letter-backlog` grades
  only the live DLQ stock, so once the sweep runs the loss would
  otherwise leave no trace while the bus reports healthy — the
  same blind spot `auto-replay-exhausted` closed, on the TTL path
  that needs no auto-replay configuration. Cumulative, with no
  threshold and never a failure; the detail carries the count
  only — never payloads. The suggestion points at the `maxAgeMs`
  TTL configuration and replaying entries before they expire.
- `pressure-shed` — publishes shed whole at admission because the
  bus-wide fan-out pressure budget (`maxPendingMessages`, EB-156)
  was full warn on any count since start: the matched subscribers
  never saw them, and `subscriber-lag` / `slow-subscribers` grade
  only the live backlog, so once it drains the loss would
  otherwise leave no trace while the bus reports healthy.
  Cumulative, with no threshold and never a failure; the detail
  carries the count only — never payloads. The suggestion points
  at the slowest subscribers, scaling consumers, and the
  `maxPendingMessages` budget configuration.
- `causal-buffer-dropped` — causal (happens-before) messages
  dropped drop-oldest from a full per-source reorder buffer
  (`causal.maxBufferPerSource`) whose dependencies never arrived
  warn on any count since start: the expectation advanced past
  them, so ordering was given up for those messages and their
  subscribers never saw them, and no other check grades the
  causal gate, so once the buffer drains the loss would otherwise
  leave no trace while the bus reports healthy. Cumulative, with
  no threshold and never a failure; the live buffer depth rides
  along as context but never grades by itself, and the detail
  carries counts only — never payloads (`regressedMessages` is
  not graded here). The suggestion points at the sources whose
  dependencies never arrive and the `maxBufferPerSource` bound.
- `barrier-overflowed` — barrier holds abandoned by fail-open
  overflow: post-cut messages held behind an armed barrier hit
  `maxHeldMessages`, so everything held was released at once, the
  barrier disarmed, and the cross-topic consistency cut given up
  (no message is lost — only the cut). Any count since start
  warns, since no other check grades the barrier gate and once
  the released messages drain the loss would otherwise leave no
  trace while the bus reports healthy. Cumulative, with no
  threshold and never a failure; the detail carries the count
  only — never payloads (`droppedBarriers` and `heldMessages`
  are not graded here). The suggestion points at why post-cut
  messages pile up behind armed barriers and the
  `maxHeldMessages` bound.
- `dedup-dropped` — duplicate deliveries suppressed by
  subscription dedup windows: a `deduplicateMessages`
  subscriber saw the same `messageId` again and dropped the
  repeat instead of delivering it twice. The drop is dedup
  working as configured (the first copy was delivered, nothing
  is lost), but any count since start warns, since it proves
  duplicates are reaching the bus — an upstream redelivery or
  a double publish — and once they stop the loss would
  otherwise leave no trace while the bus reports healthy.
  Cumulative, with no threshold and never a failure; the
  detail carries the count only — never messageIds or
  payloads (per-topic `TopicStats.dedupDropped` rows are not
  graded here). The suggestion points at why the same
  `messageId` arrives more than once.
- `backpressure-rejected` — `tryPublish` calls shed before
  admission because a matched subscriber's live queue sat at
  or above its high-water mark: a slow consumer forced
  publish-side shedding. The producer is told synchronously
  (`{ admitted: false, reason: 'backpressure' }`) and can back
  off, so the shed is signalled, not silent — but any count
  since start warns, since once the queue drains the episode
  would otherwise leave no trace while the bus reports
  healthy. Cumulative, with no threshold and never a failure;
  the detail carries the count only — never payloads or
  subscriber identities (per-topic
  `TopicStats.backpressureRejected` rows are not graded
  here). The suggestion points at the slow subscriber behind
  the high-water mark and at producers retrying shed
  publishes instead of dropping them.
- `hot-key-shed` — keyed messages dropped at fan-out because
  their (subscriber, key) stream was under hot-key
  auto-mitigation (EB-115): the stream's reorder buffer hit
  the hotspot threshold, so out-of-order arrivals were shed
  instead of piling on (their keySeqs marked skipped so the
  stream never hangs on the gap). The shed is by design, but
  those arrivals never reached the subscriber — any count
  since start warns, since once the stream recovers the
  episode would otherwise leave no trace while the bus
  reports healthy. Cumulative, with no threshold and never a
  failure; the detail carries the count only — never key
  names or payloads. The suggestion points at the mitigated
  stream behind the shed and at whether shed arrivals need
  replay from elsewhere.
- `missed-deadline` — messages handed to a handler at or past
  their EDF scheduling deadline (`PublishOptions.deadlineMs`
  without `deadlineAt`, EB-204): they were still delivered,
  stamped `missedDeadline`, but the delivery missed its
  scheduling target. Any count since start warns, since once
  later deliveries land on time the misses would otherwise
  leave no trace while the bus reports healthy. Cumulative,
  with no threshold and never a failure; the detail carries
  the count only — never topic names or payloads. The
  suggestion points at comparing
  `getStats().missedDeadlineMessages` over time and at why EDF
  hand-offs are landing late (backlog, slow handlers, tight
  deadlines, delayed publishes eating the deadline).
- `delayed-capacity-rejected` — `publishDelayed` schedules
  refused because a pending-delayed capacity budget was full
  (bus-wide EB-384, per-topic EB-385, per-key EB-389; a
  refusal is attributed to the earliest exhausted gate):
  those schedules were never admitted and will not deliver.
  Any tier's count since start warns, since once capacity
  frees up the refusals would otherwise leave no trace while
  the bus reports healthy. Cumulative, with no threshold and
  never a failure; the detail carries the three tier counts
  only — never topic names, key names, or payloads. The
  suggestion points at the budgets behind the refusals
  (`getDelayedCapacity()` and the per-topic/per-key capacity
  revisions), at `pendingDelayed` depth, and at whether
  refused schedules need re-publishing from elsewhere.
- `mirror-conflicts` — mirrored writes discarded as stale by
  per-key last-writer-wins arbitration (EB-131): the incoming
  write's HLC did not beat the per-(topic, key) register, so
  it never reached subscribers on this bus. Arbitration is
  by design, but any count since start warns, since an
  active-active pair with skewed clocks or racing writers
  would otherwise keep discarding writes while the bus
  reports healthy. Cumulative, with no threshold and never a
  failure; the detail lists the worst topics first (truncated
  to five) with topic names and counts only — never keys or
  payloads. The suggestion points at clock skew between
  buses, concurrent writes to the same key, and looped-back
  writes arbitrating twice.
- `schema-drift` — payload structural drift events detected by
  per-topic fingerprint watchers (EB-200): an admitted publish's
  field-path set differed from the promoted baseline, so a
  producer may have silently changed payload shape. Detection
  is observe-only and never blocks the publish, but any count
  since start warns, since the drifted publishes keep flowing
  while the bus reports healthy. Cumulative, with no threshold
  and never a failure; the detail carries the count only —
  never topic names or payloads. The suggestion points at the
  producers behind the watched topics, at re-promoting the
  fingerprint baseline once a new shape is intended, and at
  comparing `getStats().schemaDrifts` over time.
- `global-rate-limited` — publishes shed at admission because
  the bus-wide global publish rate limit token bucket (EB-180)
  was exhausted: those publishes were never admitted and will
  not deliver. The limit shedding is it working as configured,
  but any count since start warns, since a limit set below
  offered load would otherwise keep refusing publishes while
  the bus reports healthy. Cumulative, with no threshold and
  never a failure; a zero count passes, distinguishing no
  limit configured from a configured limit with zero shed, and
  the detail carries the count only — never topic names or
  payloads. The suggestion points at retuning via
  `setGlobalPublishRateLimit` and at comparing
  `getStats().globalRateLimitedMessages` over time.
- `publish-rate-limited` — publishes shed at admission because
  a per-publisher publish rate limit token bucket
  (`setPublisherRateLimit`) or a per-(topic, key) publish rate
  limit token bucket (`setKeyRateLimit`, EB-234) was
  exhausted: those publishes were never admitted and will not
  deliver. The limits shedding is them working as configured,
  but either count since start warns, since a single noisy
  publisher or hot key limited below its offered load would
  otherwise keep refusing publishes while the bus reports
  healthy (the bus-wide lane is graded separately by
  `global-rate-limited`). Cumulative, with no threshold and
  never a failure; a 0/0 pair passes, and the detail carries
  the two lane counts only — never publisher identities, key
  names, topic names, or payloads. The suggestion points at
  retuning via `setPublisherRateLimit`/`setKeyRateLimit` and
  at comparing `getStats().publisherRateLimited` and
  `getStats().keyRateLimited` over time.
- `subscription-expiry` — subscriptions auto-unsubscribed because
  a subscription lease (`leaseMs`, EB-69) ran out or an idle
  window (`maxIdleMs`, EB-72) elapsed with no qualifying
  activity: those subscribers receive nothing further, exactly
  as if `unsubscribe()` had been called. The expiry is the
  configured lease/idle behaviour working as set, but either
  count since start warns, since a subscriber that forgets to
  renew its lease — or goes quiet past its idle window — would
  otherwise silently disappear while the bus reports healthy.
  Cumulative, with no threshold and never a failure; a 0/0 pair
  passes, and the detail carries the two lane counts only —
  never subscriber identities or patterns. The suggestion
  points at renewing via `renewLease`, at widening `maxIdleMs`
  or checking `idleActivity`, and at comparing
  `getStats().expiredLeases` and `getStats().idleExpired` over
  time.
- `unregistered-topic-publishes` — publishes to a topic with no
  live catalog registration (EB-77, `registerTopic`): the catalog
  is advisory, so those publishes were admitted and delivered
  normally to any matching subscriber, but a typo'd topic name or
  a producer that forgot to register means the intended
  consumers may never see them. Any count since start warns
  when the catalog is in use (at least one topic ever
  registered, tombstones included), since misrouted-by-name
  traffic would otherwise leave no trace in health while the
  bus reports healthy; a bus that never registered any topic is
  not using the advisory catalog, so its unregistered publishes
  pass as normal operation with the count as evidence.
  Cumulative, with no threshold and never a failure; a zero
  count passes, and the detail carries counts only — never
  topic names or payloads.
  The suggestion points at checking producer topic names against
  the catalog, registering intended topics via `registerTopic`
  (or fixing the typo at the producer), and comparing
  `getStats().unregisteredTopicPublishes` over time.
- `alias-retired-publishes` — publishes rejected because the
  target topic's migration alias expired (`setTopicAlias` TTL
  lapsed) and the old topic is read-only: each was refused
  before admission with zero side effects (no sequence number
  consumed, nothing in the durable log, no rate-limit budget
  burned), so delivery shows no gap while a producer still
  writing to the old topic after the migration window closed
  loses those messages outright. Any count since start warns,
  since that silent loss would otherwise leave no trace in
  health while the bus reports healthy. Cumulative, with no
  threshold and never a failure; a zero count passes, and the
  detail carries counts only — never topic names or payloads.
  The suggestion points at checking whether producers have
  switched to the new topic (or extending/re-registering the
  alias via `setTopicAlias` if the migration is still open),
  and comparing `getStats().aliasRetiredMessages` over time.
- `late-messages` — messages admitted with a business event
  time older than their topic's event-time watermark (peak
  event time minus `allowedLatenessMs`, EB-59): late messages
  are still delivered normally, so nothing downstream fails,
  yet window aggregates that already closed over newer event
  times may silently absorb stale data when an upstream clock
  drifts or a replay feeds old events into a live topic. Any
  count since start warns, since that pollution would
  otherwise leave no trace in health while the bus reports
  healthy (the per-message `onLate` hook is silent if nobody
  wired it). Cumulative, with no threshold and never a
  failure; a zero count passes, and the detail carries counts
  only — never topic names, event times, or payloads.
  The suggestion points at checking producer clocks and
  event-time assignment (or widening `allowedLatenessMs` if
  the lateness is expected), and comparing
  `getStats().lateMessages` over time.
- `stream-join-dropped` — dual-stream join arrivals that
  never produced a combined message: an arrival older than
  `now - windowMs` is dropped late (its whole pairing window
  already swept) and a hot key filling its per-key buffer
  evicts the oldest buffered entry before its peer arrives
  (`joinTopics`, EB-187). Either way the combined messages
  are silently fewer than the two input streams imply —
  timing drift between the sides or a hot key outrunning
  `maxBufferedPerKey` — with no downstream failure to
  notice. Any count in either lane since start warns,
  cumulative, with no threshold and never a failure; a 0/0
  pair passes, and the detail carries counts only — never
  join ids, keys, topic names, or payloads. The suggestion
  points at checking the two sides for timing drift and
  widening `windowMs` for late drops, raising
  `maxBufferedPerKey` (or shedding the hot key upstream) for
  evicted drops, and comparing
  `getStats().totalStreamJoinLate` and
  `getStats().totalStreamJoinEvicted` over time.
- `subscriber-queue-dropped` — messages shed or refused by
  subscriber backpressure queues: a slow consumer saturates
  its queue (count `queueSize` or byte `queueMaxBytes`) and
  whole queued messages are shed per the backpressure tier,
  while the `'block'` tier (EB-83) refuses new arrivals to
  preserve the backlog (that blocked count is a subset of
  the total, never added again). Either way the consumer
  silently never receives those messages, and once the
  queue drains no live signal remains. Any total since
  start warns, cumulative, with no threshold and never a
  failure; a zero total passes, and the detail carries
  counts only — never subscriber ids, topic names, or
  payloads. The suggestion points at finding the slow
  consumer and raising `queueSize` or `queueMaxBytes` (or
  revisiting the backpressure tier), and comparing
  `getStats().droppedMessages` and
  `getStats().blockedMessages` over time.
- `ttl-expired-messages` — queued messages discarded because
  their TTL expired before delivery: the deadline (topic TTL
  via `setTopicTtl`, per-message `ttlMs`, or the subscriber
  cap `subscriberTtlMs`) passes while a slow consumer's
  backlog drains, and the whole message is dropped
  undelivered. The count is queue-entry-level — a message
  fanned out to N subscribers whose queues all expire it
  contributes N — and once the consumer catches up no live
  signal remains. Any total since start warns, cumulative,
  with no threshold and never a failure; a zero total
  passes, and the detail carries the total plus the worst
  topics (truncated to five) — topic names and counts only,
  never payloads or event times. Retained-snapshot expiry,
  expiring-soon alerts, DLQ expiry, and subscription-lease
  expiry are separate surfaces, not graded here. The
  suggestion points at widening the topic TTL, `ttlMs`, or
  `subscriberTtlMs` (or speeding up the slow consumer), and
  comparing `getStats().expiredMessages` and the per-topic
  `expiredMessages` rows over time.
- `causal-regressed-messages` — messages delivered immediately
  because their causal clock was below the source expectation:
  a duplicate, or a late arrival from before the subscriber's
  horizon, bypasses the happens-before wait without moving the
  expectation backwards. The message is delivered, not lost —
  only the ordering guarantee was given up for it — and once
  producers fix their clocks no live signal remains. Any total
  since start warns, cumulative, with no threshold and never a
  failure; a zero total passes, and the detail carries the
  count only — never source names, subscriber ids, or
  payloads. Causal reorder-buffer drops
  (`causal-buffer-dropped`) are a different surface, not graded
  here. The suggestion points at producer Lamport-clock
  monotonicity and duplicate or late replays, and comparing
  `getStats().causalBuffer.regressedMessages` over time.
- `barrier-dropped` — barrier cut-markers dropped as
  out-of-order: a marker whose epoch is at or below the
  highest epoch a barrier subscriber has already seen is
  discarded and never arms, so the cross-topic consistency
  cut it carried is silently given up. The dropped marker is
  not a lost data message — data keeps flowing, only that cut
  is gone — and once the coordinator's epochs recover no live
  signal remains. Any total since start warns, cumulative,
  with no threshold and never a failure; a zero total passes,
  and the detail carries the count only — never epochs, topic
  names, subscriber ids, or payloads. Barrier hold overflows
  (`barrier-overflowed`) are a different surface, not graded
  here. The suggestion points at the barrier publisher's
  epoch monotonicity and the subscription audit log's
  `barrier_dropped` entries, and comparing
  `getStats().barrier.droppedBarriers` over time.
- `deprecated-schema-publishes` — publishes admitted under a
  superseded schema version inside its `graceMs` migration
  window: the payload validated against an older validator
  that a newer `setTopicSchemaVersion` registration
  superseded. The messages were accepted, not lost — but
  producers still speaking the old schema will be rejected
  wholesale once the window closes, with no prior signal
  once they migrate. Any total since start warns,
  cumulative, with no threshold and never a failure; a
  zero total passes, and the detail carries the total plus
  the worst topics (truncated to five) — topic names and
  counts only, never payloads or schema-version details.
  Payload-structure drift (`schema-drift`) and
  retired-alias rejections (`alias-retired-publishes`) are
  different surfaces, not graded here. The suggestion
  points at producer schema migration progress and the
  remaining `graceMs` window, and comparing
  `getStats().deprecatedSchemaVersions` and the per-topic
  `deprecatedSchemaVersions` rows over time.
- `dead-lettered-messages` — cumulative dead-letter enqueues:
  every reliable-subscription message that exhausted its
  redelivery budget and was moved into a dead-letter queue
  (`getStats().deadLetteredMessages`). `dead-letter-backlog`
  grades only the live stock still held, so once the queue
  drains — replayed, expired, or evicted — the historical
  enqueue volume would leave no trace. Any total since start
  warns, cumulative, with no threshold and never a failure;
  a zero total passes, and the detail carries the count only,
  distinguishing cumulative enqueues from the live backlog —
  never payloads, subscriber ids, or topics. DLQ TTL expiry
  (`dlq-expired`) and auto-replay exhaustion are different
  surfaces, not graded here. The suggestion points at handler
  failures through the whole redelivery budget,
  `getDeadLetterMessages(subId)`, and `replayDeadLetter` for
  recoverable entries, and comparing
  `getStats().deadLetteredMessages` over time.
- `topic-rate-limited` — per-topic publish rate-limit shed:
  publishes shed because a topic's token bucket
  (`setTopicRateLimit`, `getStats().rateLimitedMessages`)
  was empty. Those publishes were never fanned out and will
  not deliver, and unlike the bus-wide (`global-rate-limited`)
  and per-publisher/per-key (`publish-rate-limited`)
  admission sheds, each per-topic shed consumes a sequence
  number, so subscribers observe a gap. Any total since
  start warns, cumulative, with no threshold and never a
  failure; a zero total passes, and the detail carries the
  total plus the worst topics (truncated to five) — topic
  names and counts only, never publisher identities or
  payloads. The suggestion points at whether the listed
  topics' limits still match offered load and raising them
  via `setTopicRateLimit`, and comparing
  `getStats().rateLimitedMessages` and the per-topic
  `rateLimitedMessages` rows over time.
- `throttled-messages` — adaptive publish-side throttling
  shed: messages shed before enqueue because an opt-in
  throttled subscriber's queue was over its high-water mark
  (`SubscribeOptions.throttle`, `getStats().throttledMessages`).
  Those messages never reached the queue and surface as
  sequence gaps; the shed is distinct from
  `subscriber-queue-dropped` (post-enqueue queue shed), so the
  two do not double-count. Any total since start warns,
  cumulative, with no threshold and never a failure; a zero
  total passes, and the detail carries the count only —
  never payloads or subscriber ids. The suggestion points at
  slow consumers and tuning their throttle bounds via
  `setThrottle`, and comparing the live
  `getStats().throttledSubscribers` count and
  `getStats().throttledMessages` over time.
- `lag-slo-breaches` — consumer-group lag SLO breach
  episodes: edge-triggered episodes where a group's lag held
  past the `groupLag.slo` bounds (`maxLagMessages` /
  `maxLagMs`) for `breachSamples` consecutive samples
  (`getStats().lagSloBreaches`). Episode-level count only —
  not a message count and not the current lag;
  `consumer-group-lag` grades current lag over threshold
  separately, so the two do not double-count, and a breach
  stays visible after lag falls back and the latch rearms.
  Any total since start warns, cumulative, with no threshold
  and never a failure; a zero total passes, and the detail
  carries the count only — never group ids, topics, or
  payloads. The suggestion points at scaling the lagging
  consumer groups, committing offsets, and tuning the SLO
  bounds via `setLagSlo`, and comparing the live
  `getStats().groupLag` rows, `getStats().lagSloHasBreachCallback`
  (episodes are only counted while a breach callback is
  installed, so false there means new breaches go uncounted
  and unpaged — install one via `setLagSloBreachCallback`),
  and `getStats().lagSloBreaches` over time.
- `slo-misses` — processing-latency SLO miss excursions:
  edge-triggered excursions where a latency-SLO subscriber's
  windowed handler p99 crossed its `latencySlo.p99ThresholdMs`
  for a subscriber created while `processingLatencySloAlert`
  attribution was armed
  (`getStats().sloMisses`). Excursion-level count only — not a
  count of over-threshold messages and not the current p99;
  `slow-subscribers` grades current p99 breaches separately, so
  the two do not double-count, and a miss stays visible after
  p99 falls back and the latch rearms. Any total since start
  warns, cumulative, with no threshold and never a failure; a
  zero total passes (including when attribution was never
  armed for a subscriber, since excursions are only counted
  for subscribers created while it is armed), and
  the detail carries the count only — never subscriber ids,
  patterns, or payloads. The suggestion points at the slow
  handlers, tuning the per-subscriber `latencySlo` thresholds
  or the attribution arming via `setProcessingLatencySloAlert`,
  and comparing `getStats().sloMissesByPhase` phase attribution
  and `getStats().sloMisses` over time.
- `paused-groups` — operator-paused consumer groups
  (`pauseGroup`, EB-141; `getStats().pausedGroups`): delivery
  to every member is held while per-member backlogs keep
  queueing under their normal backpressure policies — the
  pause itself sheds nothing, like a queue-mode
  `paused-topics` pause — so any paused group warns, graded
  on the live pause set with no threshold and never a
  failure, and it self-clears on `resumeGroup`. The pause is
  sticky across member churn: a group dissolved and
  re-created under a paused groupId stays paused, and only
  `resumeGroup` clears it (which itself needs a live
  competing set under that groupId, so a dissolved group
  must be re-created before its sticky pause can be
  cleared). An empty or absent list passes, and the detail
  carries group ids only — never member ids, patterns, or
  payloads. The suggestion points at `resumeGroup` when the
  pause is no longer intended, and comparing
  `getStats().pausedGroups` and `getStats().groupLag` for
  the held groups' backlog growth when it is.
- `shadow-dropped-messages` — mirrored copies shed by shadow
  subscribers' independent backpressure queues (EB-63;
  `getStats().shadowDroppedMessages`): a saturated shadow
  sheds only its own copy of production traffic, so no
  production delivery is lost — `subscriber-queue-dropped`
  grades production queue shed separately and the two do not
  double-count — but the new-handler validation sample is
  systematically missing those messages, and the shed stays
  visible after the shadow queue drains. Any total since
  start warns, cumulative, with no threshold and never a
  failure; a zero total passes, and the detail carries the
  count only — never subscriber ids, topic names, or
  payloads. The suggestion points at the shadow queue's
  `queueSize` / `dropPolicy` (`ShadowSubscribeOptions` at
  subscribe time, or the bus default via `setDefaultShadow`),
  and comparing the live `getStats().shadows` per-shadow rows
  and `getStats().shadowDroppedMessages` over time.
- `payload-rejected-bytes` — publish payload bytes rejected
  at admission by per-topic payload-size caps
  (`setTopicMaxPayloadBytes`, EB-120;
  `getStats().payloadRejectedBytes`): the sum of the JSON
  UTF-8 byte sizes of every refused publish — a byte total,
  not a message count. Each rejected publish was never
  admitted: it consumed no sequence number and was never
  delivered, so subscribers see no gap, and the shed stays
  visible after producers slim down. Any total since start
  warns, cumulative, with no threshold and never a failure;
  a zero total passes, and the detail carries the total
  bytes plus the worst topics (truncated to five) — topic
  names and byte counts only, never payloads. The shared
  `rejectedMessages` admission total is not graded here. The
  suggestion points at slimming the producer payloads on the
  listed topics or revisiting the `setTopicMaxPayloadBytes`
  cap, and comparing `getStats().payloadRejectedBytes` and
  the per-topic `payloadRejectedBytes` rows over time.
- `credit-exhausted-subscribers` — subscribers currently out
  of delivery credit (`grantCredits`, EB-117;
  `getStats().creditExhaustedSubscribers`): the balance
  reached zero through deliveries, so further delivery is
  held while the backlog stays queued under the normal
  backpressure policy — the hold itself sheds nothing, like
  the other operator holds (`paused-topics`,
  `maintenance-mode`, `paused-groups`) — so any exhausted
  subscriber warns, graded on the live count with no
  threshold and never a failure, and it self-clears as soon
  as credit is granted again (a live condition, not a
  cumulative total). Subscribers never granted credit are
  unlimited and never counted; a zero or absent count
  passes, and the detail carries the count only — never
  subscriber ids, patterns, or payloads. The suggestion
  points at `grantCredits` when the hold is no longer
  intended, and comparing
  `getStats().creditExhaustedSubscribers` plus whether an
  `onCreditExhausted` callback is installed (without one
  the exhaustion is silent) when it is.
- `outbox-relay-lag` — the transactional outbox relay (EB-102)
  warns when pending records' oldest age exceeds
  `outboxLagWarnMs` (default 30000): a climbing lag with a stuck
  cursor means the relay is wedged on a poison record and committed
  events are not reaching subscribers. Graded on the live pending
  lag only — a draining bulk backlog passes, cursor/relayed counts
  are evidence, never the criterion — so it self-clears once the
  relay drains.
- `admission-webhook-denials` — publishes shed by the external
  admission webhook (EB-157) warn when any denial since start was a
  fault denial (timeout, transport error, or malformed response
  under `failureMode: 'fail-closed'`): the policy service may be
  down and fail-closed is refusing publishes it never decided on,
  which otherwise only shows as rising counters while the bus
  reports healthy. Explicit `{"allowed": false}` denials alone pass
  — the policy answering and refusing is the webhook working as
  configured — with the denied count as evidence. Cumulative, never
  a failure, and the report carries counters only — never the
  webhook URL or headers.
- `partition-coverage` — partitioned consumer groups (EB-90) with
  fewer live members than configured partitions warn. Note: this bus
  has no quorum concept (the word "quorum" appears nowhere in the
  codebase), so EB-101's quorum item is honestly mapped to partition
  coverage — partitions sharing consumers instead of dedicated owners —
  rather than an invented consensus layer.
- `rpc-timeouts` — request-reply RPC (`requestResponse`, EB-178)
  warns when any call since start timed out waiting for a response
  or any response was discarded as late, duplicate, or
  unknown-correlation (`getStats().rpc`): a responder may be down
  or slower than the timeout, the timeout may be too tight, or
  duplicate responders may be answering one request — and once the
  waiters drain, no live signal remains, so the bus otherwise
  reports healthy. The two counters are reported separately with
  requests / settled responses / pending as evidence; pending
  waiters alone pass (in-flight is normal). Cumulative, never a
  failure, does not clear on recovery, and the report carries
  counters only — never correlation ids or payloads. The
  suggestion points at responder liveness/latency, `timeoutMs` /
  `setRpcDefaultTimeoutMs` versus responder p99, and duplicate
  responders.
- `dormant-recurring-jobs` — recurring cron jobs
  (`scheduleRecurring`) rebuilt from the durable log after a
  restart warn while any entry is dormant
  (`getStats().recurringJobs.jobs` rows flagged `dormant`): the
  payload factory is in-process state and could not be restored,
  so the entry has no timer and never fires — an application that
  forgets to re-register its cron jobs at startup otherwise loses
  them silently while the bus reports healthy, and
  `cancelRecurringJob` returns `false` while `reviseRecurringJob` /
  `setRecurringJobPaused` throw for dormant ids, so
  re-registration is the only way back. Live grading, never a
  failure, and it self-clears when the same (topic, cron) is
  re-registered with `scheduleRecurring` (supersede); deliberately
  paused jobs are operator holds and are never counted, and
  error/trigger totals are not graded. The detail lists at most
  five rows (id / topic / cron only — never payloads or
  factories), and the suggestion points at startup re-registration
  reconciled against the `durableLogDir` recovery inventory.

- `slow-handler-invocations` — slow-handler offload
  (`SubscribeOptions.slowHandler`, EB-191) warns when any handler
  invocation since start synchronously exceeded its subscriber's
  slow-handler threshold (default 100ms;
  `getStats().slowHandlers`): each such invocation blocked the
  event loop for its full handler run before the rest of its
  drain moved to a macrotask (no messages are dropped by the
  offload; the remaining messages keep their order and are
  delivered on the continuation), and without an
  `onSlowHandler` callback that repeated blocking is otherwise
  silent — metrics/OTLP carry only the `lastMs` gauge, and
  `slow-subscribers` grades queue-dwell p99 (time messages spent
  waiting in queue), not a handler's own synchronous blocking,
  so the two do not double-count. Cumulative, never a failure,
  does not clear when handlers speed up again, and `lastMs` is
  evidence only, never graded on its own; the report carries
  counters only — never subscriber ids, patterns, or
  payloads. The suggestion points at locating the synchronously
  blocking handler(s) (via `onSlowHandler` attribution),
  splitting the synchronous work or making it asynchronous, and
  reviewing the thresholds via `setSlowHandler` /
  `setDefaultSlowHandler`.
- `replay-failures` — durable-log resume replay
  (`resumeFromSeq` / `resumeFromTime`, EB-71) warns while any
  subscriber's latest replay pass is flagged `failed`
  (`getStats().replayProgress`): the pass aborted fail-closed
  part-way (for example a dictionary-compressed record whose
  dictionary is not registered, or a throwing content filter),
  so the subscriber received only part of its history and the
  unreplayed remainder is a silent gap — a throttled pass that
  fails in a later chunk has no caller left to rethrow to, so
  without an `onReplayProgress` callback the abort is otherwise
  invisible while the bus reports healthy. Live grading, never
  a failure, and it self-clears when the affected subscriber
  unsubscribes and its row goes with it; in-progress passes
  and deliberately skipped records (content filter / TTL /
  sampling) are not failures and are never counted. The
  detail lists at most five rows (subscriber id / pattern /
  replayed + skipped of total with the gap, and the error
  message — never payloads), and the suggestion points at
  fixing the abort cause, then unsubscribing and
  re-subscribing with a resume cursor so a fresh pass
  replaces the failed row.

- `lag-forecast-alerts` — predictive lag forecasting
  (`SubscribeOptions.lagForecast`, EB-183) warns while any
  subscriber's forecast alert latch is set
  (`getStats().lagForecast` rows flagged `alerted`): the
  least-squares watermark trend predicts the queue will reach
  its lag threshold within the forecast horizon while still
  below it. The latch only sets with an `onLagForecast`
  callback installed and that callback fires once per
  predicted excursion, but the health report previously stayed
  healthy until an actual breach, so the early warning was
  invisible to anyone polling `exportBusHealth()`. Live
  grading, never a failure, and it self-clears when the trend
  flattens or the queue drains and the latch re-arms; trend
  rows without a set latch are not graded, and neither slope
  nor confidence is graded on its own. This is a prediction,
  distinct from `lag-slo-breaches` (breaches that already
  happened), so the two do not double-count. The detail lists
  at most five rows (subscriber id / pattern / watermark /
  predicted threshold crossing / confidence — never payloads),
  and the suggestion points at scaling or speeding up the slow
  consumer or slowing its producers before the predicted
  crossing, and reviewing the threshold and horizon via
  `setLagForecast`.

- `inflight-saturation` — the opt-in `maxInflight` cap
  (`SubscribeOptions.maxInflight`, EB-67) warns while any
  subscriber's unsettled handler invocations have reached
  the cap (`getStats().inFlightUsage` rows where `inFlight`
  is at least `maxInflight`): drain stops taking new
  messages for that subscriber and further messages stay
  queued in FIFO order, never dropped, until a handler
  settles and a slot frees. The usage rows already existed
  in stats, but the health report previously stayed healthy
  while a subscriber sat wedged at its cap behind slow
  handlers and its backlog only grew. Live grading, never a
  failure, and it self-clears once handlers settle and
  slots free; rows below their cap are not graded, and
  neither is `deliveryConcurrency` saturation — that caps
  simultaneously executing handler invocations (execution
  concurrency) with an always-present row per subscriber,
  so grading it would flag ordinary serial execution. The
  detail lists at most five rows (subscriber id / pattern /
  inFlight of maxInflight — never payloads), and the
  suggestion points at raising `maxInflight` via
  `setMaxInflight` or fixing the slow handlers holding the
  slots.

- `topic-subscriber-limit-saturation` — the opt-in per-topic
  subscriber cap (`setTopicMaxSubscribers`, EB-81) warns
  while any rule's live subscriptions have reached the cap
  (`getStats().topicSubscriberLimits` rows where
  `currentSubscribers` is at least `maxSubscribers`): new
  subscribe-family registrations matching the rule throw
  `SubscriptionLimitError` before registering, while
  existing subscribers keep receiving — lowering a cap never
  kicks them, so a rule can also sit over its cap after a
  lowering. The limit rows already existed in stats, but
  the health report previously stayed healthy while new
  consumers were being rejected (subscription-storm guard
  firing, or capacity planned too small). Live grading,
  never a failure, and it self-clears once an unsubscribe
  frees a slot or the rule is raised/cleared; rules below
  their cap are not graded, and tenant-quota or inflight
  saturation are graded by their own checks. The detail
  lists at most five rows (rule / currentSubscribers of
  maxSubscribers, at cap vs over cap — never subscriber
  ids or payloads), and the suggestion points at raising
  the cap via `setTopicMaxSubscribers` or hunting the
  subscription storm or leaked subscriptions holding the
  slots.

- `ack-latency-slo` — opt-in end-to-end ack-latency sampling
  (`SubscribeOptions.ackLatency` / `ackSloMs`, EB-40) warns
  while any subscriber's sample window holds over-SLO
  samples (`getStats().ackLatency` rows where `withinSlo`
  is below `samples`): accepted→ack round trips slower
  than the SLO mean windowed attainment has dropped below
  100% across queue wait, handler and downstream before
  `ack()`. The summary rows already existed in stats, but
  the health report previously stayed healthy while a
  consumer chronically acked past its SLO. Window grading,
  never a failure, and it self-clears once over-SLO
  samples age out of the rolling window; empty windows
  and full-attainment rows are not graded, and handler
  processing p99 excursions stay with `slo-misses` (ack
  timeouts — deliveries never acked in their window — are
  a different signal again). The detail lists at most five
  rows (subscriber id / pattern / over-SLO sample count /
  attainment / p99 — never payloads), and the suggestion
  points at inspecting the slow consumer end to end or
  reviewing `ackSloMs` via `setAckLatency`.

- `ack-timeouts` — ack-timeout redeliveries per reliable
  subscriber (nack-reason aggregation, EB-129) warn while
  the cumulative total is above zero
  (`getStats().nackReasons` rows where `ackTimeout` is
  positive): the ack-timeout timer requeued deliveries
  that were never acked within `ackTimeoutMs`, so a
  consumer may be stuck, a downstream dependency hung, or
  the timeout tighter than handler latency. The rows
  already existed in stats (and in Prometheus), but the
  health report previously stayed healthy while a
  never-acking consumer was redelivered again and again;
  `dead-lettered-messages` grades only redeliveries
  exhausted into the DLQ and `ack-latency-slo` only
  deliveries that did ack, just late. Cumulative grading,
  never a failure, and it does not self-clear on recovery
  — watch whether the total keeps climbing (ongoing) or
  stays flat (history). `handlerThrow` / `explicitNack`
  redeliveries are normal retry signals, cited in the
  suggestion as evidence only and never graded. The detail
  lists at most five rows (subscriber id / pattern /
  count — never payloads or message ids), and the
  suggestion points at checking stuck consumers or
  downstream dependencies, or comparing `ackTimeoutMs`
  against handler p99 latency.

- `slow-admission` — slow publish-admission samples per
  topic warn while the windowed total is above zero
  (`getStats().publishLatency` rows where `slowCount` is
  positive): publish admission (first gate to admission
  decision) took at or above `slowAdmissionThresholdMs`
  for those samples, so an admission gate (schema
  validation, ACL, admission webhook) on the topic may
  be chronically slow. The per-topic rows already
  existed in stats (and in Prometheus), but the health
  report previously stayed healthy while a topic's
  publish p99 kept crossing the threshold;
  `slow-handler-invocations` grades only handler
  synchronous blocking and `slo-misses` only handler
  processing p99 — neither sees the admission segment.
  Sourced from the full `publishLatency` rows, not the
  top-5 `slowAdmissionTopics` ranking, so a slow-sample
  topic cannot be truncated away. Windowed grading,
  never a failure, and it self-clears once slow samples
  age out of the rolling window; sampling disabled
  reads empty and passes, with no doctor-invented
  default threshold. The detail lists at most five rows
  (topic / slow count / samples / p99 — never
  payloads), and the suggestion points at locating the
  hot gate via `publishLatencyGates`, then reviewing
  that gate or `slowAdmissionThresholdMs` via
  `setAdmissionLatency`.
- `delayed-schedule-skew` — delayed-delivery fan-out
  schedule skew warns while the windowed p99 exceeds
  the operator's own `alertThresholdMs`
  (`getStats().delayedScheduleSkew`): delayed messages
  fan out on the first sweep at or after `deliverAt`,
  so a p99 persistently over the threshold means sweep
  lag (event-loop blocking or sweep backlog) is making
  fan-out systematically late. The summary already
  existed in stats (and in Prometheus), but the health
  report previously stayed healthy while timer fidelity
  drifted — silently so with no `onScheduleSkew`
  callback configured; `missed-deadline` grades only
  the end state and `delayed-capacity-rejected` only
  admission rejection. Windowed grading, never a
  failure, and it self-clears once skewed samples age
  out of the rolling window; no samples (sampling
  disabled reads zeroed) passes, and with no
  `alertThresholdMs` configured the check passes
  ungraded — no doctor-invented default threshold.
  Only p99 is graded (`maxMs` is detail evidence, not
  a single-spike trigger), the detail carries
  p50/p99/max/samples and the threshold (never delay
  ids or topics), and the suggestion points at
  investigating event-loop blocking or sweep backlog,
  or reviewing `alertThresholdMs` against the sweep
  period via `setScheduleSkew`.

- `state-store-evicted-keys` — materialized state-store
  key evictions warn while the cumulative count is
  above zero (`getStats().stateStore.evictedKeys`):
  key cardinality exceeded the `maxKeys` bound, so
  least-recently-updated state was silently evicted
  and downstream reads may miss or see stale state
  until rebuilt from source. The counters already
  existed in stats (and in Prometheus), but the health
  report previously stayed healthy while state was
  being lost; the existing cumulative checks grade
  only message-side shedding and drops. Cumulative
  grading, never a failure, and it does not self-clear
  — raising `maxKeys` via `setStateStoreMaxKeys` stops
  future evictions but does not clear the historical
  count. `keys == maxKeys` with zero evictions still
  passes (no saturation threshold is invented), and an
  absent summary (store not enabled, or an old
  snapshot) passes. The detail carries only
  evicted/keys/maxKeys (never key names or values),
  and the suggestion points at investigating key
  cardinality growth or raising the bound, confirming
  via `getStats().stateStore` that `evictedKeys` stops
  climbing.

- `replay-throttled-subscribers` — durable resume
  replay paused by the replay rate limit warns while
  the live count is above zero
  (`getStats().replayThrottled`): the subscription is
  stuck in catch-up waiting for admission budget,
  recovery unfinished and not yet at the live tail,
  because the rate bound is set too low or the
  durable backlog is too large. The live count already
  existed in stats, but the health report previously
  stayed healthy while recovery stalled. Distinct
  from steady-state delivery pacing (shaped/ramping
  subscribers, deliberately ungraded — their queues
  keep draining) and from `replay-failures` (the pass
  has not failed, it is only throttle-paused). Live
  grading, never a failure, and it self-clears once
  budget refills, replay resumes and catches up, and
  the count returns to zero; an absent summary (old
  snapshot) passes. The detail carries only the count
  (never subscriber ids or patterns), and the
  suggestion points at raising the rate bound via
  `setReplayThrottle` or investigating the durable
  backlog size, confirming via
  `getStats().replayThrottled` that the count returns
  to zero.
- `blocked-subscribers` — subscribers currently
  refusing new arrivals under the `'block'`
  backpressure tier warn while the live count is
  above zero (`getStats().blockedSubscribers`): a
  saturated queue is preserving its backlog by
  turning new messages away right now. The live
  count already existed in stats, but the health
  report previously could not show it —
  `subscriber-queue-dropped` grades only the
  cumulative dropped/blocked totals and does not
  auto-clear, so it cannot distinguish "refusing
  arrivals right now" from "refused some in the
  past". Live grading, never a failure, and it
  self-clears once the queues drain below their
  high-water mark and the count returns to zero; an
  absent summary (old snapshot) passes. The detail
  carries only the count (never subscriber ids or
  patterns), and the suggestion points at the slow
  consumer(s) behind the saturated queues, raising
  `queueSize` or `queueMaxBytes` (or revisiting the
  backpressure tier), confirming via
  `getStats().blockedSubscribers` that the count
  returns to zero.
- `rate-limited-waiting` — messages held back by a
  subscriber's sliding-window rate limit warn while
  any row waits (`getStats().rateLimitedWaiting`):
  delivery is being paced by the window right now,
  so the held messages' latency accrues until the
  window slides. Only sliding-window holds count —
  shaping or health-probe backlog does not appear
  here. The live rows already existed in stats, but
  the health report previously could not show them;
  `throttled-messages` grades only the cumulative
  adaptive publish-side shed total and does not
  auto-clear, while here nothing is shed, the
  messages wait. Live grading, never a failure, and
  it self-clears as the window slides and waiting
  returns to zero; empty/all-zero rows pass and an
  absent field (old snapshot) passes. The detail
  lists each backlogged row (subscriber id, pattern,
  waiting) with the total waiting, and the
  suggestion points at raising the limit via
  `setRateLimit` or reducing the publish rate,
  confirming via `getStats().rateLimitedWaiting`
  that waiting returns to zero.
- `stream-join-key-errors` — dual-stream join
  arrivals skipped because the join's `on` key
  function threw warn while any live join carries
  `keyErrors > 0` (assembled from
  `getStats().joins`): each throw is
  error-isolated, so combined messages are silently
  fewer than the two input streams imply — the
  classic symptom of a payload-shape change
  breaking the key function's assumptions.
  Distinct from `stream-join-dropped`, which grades
  late/evicted timing-and-buffer drops where the
  arrival did get a key. The count accumulates
  while the join lives and does not fall back when
  payloads heal, clearing only when `leaveJoin`
  removes the join row; never a failure, and
  empty/all-zero rows pass while an absent field
  (old snapshot) passes. The detail lists at most
  five joins (join id and count only — never keys,
  topics or payloads) plus an overflow count, and
  the suggestion points at checking the `on` key
  function against the current payload shape,
  confirming via `getStats().joins` that
  `keyErrors` stops growing.
- `cep-key-errors` — CEP sequence-pattern messages
  skipped because the pattern's `keyOf` threw warn
  while any live pattern carries `keyErrors > 0`
  (assembled from the CEP engine's per-pattern rows;
  the summed total is `getStats().cep.keyErrors`):
  each throw is error-isolated and the pattern skips
  that message wholesale — its partials do not
  advance — so sequence matches are silently fewer,
  or never complete, than the input topics imply,
  the classic symptom of a payload-shape change
  breaking the extractor's assumptions. Distinct
  from `stream-join-key-errors`, which grades a
  dual-stream join's `on` key function skipping one
  arrival. The count accumulates while the pattern
  lives and does not fall back when payloads heal;
  a paused pattern is not observed, so its count
  does not grow, and it clears only when
  `clearSequence` removes the pattern; never a
  failure, and empty/all-zero rows pass while an
  absent field (old snapshot) passes. The detail
  lists at most five patterns (pattern id and count
  only — never keys, topics or payloads) plus an
  overflow count, and the suggestion points at
  checking `keyOf` against the current payload
  shape, confirming via `getStats().cep.keyErrors`
  that the count stops growing.
- `cep-emit-errors` — CEP sequence-pattern matches
  whose emission threw warn while any live pattern
  carries `emitErrors > 0` (assembled from the CEP
  engine's per-pattern rows; the summed total is
  `getStats().cep.emitErrors`): the match is counted
  first, then emitted through the bus publish
  pipeline, so a throw — the derived
  `cep.<patternId>` publish rejected on the
  admission, quota or payload surface — means the
  pattern fully matched and `getStats().cep.matches`
  already includes it, yet the derived message never
  landed on the bus and downstream subscribers
  silently miss it. Distinct from `cep-key-errors`,
  where a `keyOf` throw keeps the message out of the
  pattern and its partials do not advance. The count
  accumulates while the pattern lives and does not
  fall back when publishing heals, clearing only
  when `clearSequence` removes the pattern; never a
  failure, and empty/all-zero rows pass while an
  absent field (old snapshot) passes. The detail
  lists at most five patterns (pattern id and count
  only — never keys, topics or payloads) plus an
  overflow count, and the suggestion points at
  checking why the derived publish is rejected,
  confirming via `getStats().cep.emitErrors` that
  the count stops growing.
- `stream-join-emit-errors` — dual-stream joins
  whose derived-message emission threw warn while
  any live join carries `emitErrors > 0` (assembled
  from the per-join `getStats().joins` rows): the
  pair is counted (`joined`) first, then emitted
  through the bus publish pipeline onto the join's
  `outputTopic`, so a throw — the derived publish
  rejected on the admission, quota or payload
  surface — means the two sides matched and
  `joined` already includes it, yet the combined
  message never landed on the bus and downstream
  subscribers silently miss it. Distinct from
  `stream-join-key-errors`, where a key-function
  throw skips the arrival before it enters the join
  and `joined` is not counted. The count accumulates
  while the join lives and does not fall back when
  publishing heals, clearing only when `leaveJoin`
  removes the join; never a failure, and
  empty/all-zero rows pass while an absent field
  (old snapshot) passes. The detail lists at most
  five joins (join id and count only — never keys,
  topics or payloads) plus an overflow count, and
  the suggestion points at checking why publishing
  the derived message to `outputTopic` is being
  rejected, confirming via `getStats().joins` that
  `emitErrors` stops growing.
- `cas-mismatches` — topics whose cumulative
  `publishCompareAndSet` conditional writes have
  been rejected for a stale expected version/value
  warn while the bus-wide `getStats().casMismatches`
  total is above zero (assembled from the per-topic
  stats rows, topic and count only — never keys or
  payloads): each mismatch refuses the whole
  publish, so no seq is consumed and nothing is
  delivered, which proves some writer is writing
  from an out-of-date view of the stored row.
  Distinct from `dedup-dropped` / `idempotentHits`,
  where a duplicate is suppressed but the first
  copy was already delivered — here the conditional
  write itself never landed. The count is
  cumulative and does not fall back when writers
  resynchronise; never a failure, and
  empty/all-zero rows pass while an absent field
  (old snapshot) passes. The detail lists at most
  five topics plus an overflow count, and the
  suggestion points at checking for stale writers
  and re-reading the current version
  (`expectedVersion` against `actualVersion`)
  before retrying, confirming via
  `getStats().casMismatches` that the count stops
  growing.

Tuning: `bus.exportBusHealth({ slowSubscriberP99Ms, lagWatermarkDefaultMs, outboxLagWarnMs })`
overrides the three doctor-owned defaults; every other threshold is
reused from the module that owns it.

### Auto-remediation (EB-211)

`bus.autoRemediate()` layers an opt-in repair pass on top of the same
diagnosis: it runs `diagnoseBusHealth` first, then applies a bounded set
of safe, reversible repairs derived from the findings — each one audited:

- `resume-subscriber` — a health-probe-degraded subscriber (EB-18) with
  no auto-resume cooldown armed is stuck degraded forever; resuming it
  is the only recovery path, and it is safe by construction (the probe
  re-degrades it if the fault persists). Subscribers whose
  `autoResumeAfterMs` timer is already armed are skipped — the bus
  recovers those on its own.
- `prune-linger-windows` — drop expired handoff-linger windows (EB-32)
  so replay stops consulting dead windows.
- `rebalance-group` — force a rebalance (`trigger: 'remediate'`) for a
  partitioned group running fewer live members than partitions (the
  `partition-coverage` finding), re-running the cooperative protocol so
  member state re-syncs.

Findings with no safe automatic fix (slow subscribers, DLQ backlog,
corrupt durable-log segments, …) produce no actions — they stay in the
report for the operator. `dryRun: true` previews the plan with zero
state changes (the run summary is still audited); `maxActions`
(default 10) caps the applied actions per run as a circuit breaker.
Every applied action is audited (`auto_remediate_resume` /
`auto_remediate_linger_pruned` / `auto_remediate_rebalance`) plus a
per-run `auto_remediate_run` summary.

```ts
const result = bus.autoRemediate({ dryRun: true, maxActions: 5 });
// { at, dryRun, maxActions, healthBefore, healthReport,
//   planned: [{ kind, target, pattern?, reason }],
//   results: [{ ..., applied, skippedReason? }], capped }
```

For hands-off operation, `EventBusOptions.autoRemediate` arms the same
run on an unref'd periodic timer: `new EventBus({ autoRemediate:
{ intervalMs: 60_000, maxActions: 10 } })`. Absent the opt-in nothing is
scheduled and the bus behaves exactly as before EB-211; the timer is
cleared on `close()`. The live schedule is observable via
`getStats().autoRemediate` (`{ intervalMs, maxActions, dryRun, doctor }`,
the `doctor` pair carrying the parsed thresholds — the doctor defaults
when never configured).

`bus.setAutoRemediate({ intervalMs?, maxActions?, dryRun?, doctor? })`
(EB-306, doctor tuning EB-360) retunes that schedule live without
restarting the bus — and first enables it live on a bus that never
opted in (EB-553): the enable must carry `intervalMs` (there is no
default interval, so `{}` / a `maxActions`-only / `dryRun`-only /
`doctor`-only call cannot enable and leaves the bus unconfigured,
while `null` on a never-enabled bus is a silent no-op); the other
fields take their defaults on the enable (`maxActions` 10, `dryRun`
false, the doctor defaults), a partial `doctor` fills only the
thresholds it leaves out, and the next tick runs with the new
schedule — with no extra run fired and nothing remediated
retroactively. The enable is live-only: a restart restores the
unconfigured state, and a closed bus refuses the enable. Only the
fields provided move; a partial `doctor` object moves only the
thresholds it names, each resolved against the live parsed values, so
a field left out keeps its live threshold. The new thresholds govern
the scheduled run's diagnosis from the next run on (the tick reads
the live schedule), while a manual `autoRemediate(options)` still
diagnoses with its own per-call `options?.doctor` and
`exportBusHealth(options?)` with its own per-call `options` — neither
reads the stored tuning. A moved interval re-arms the timer at the new
interval with no extra run fired; a `maxActions`/`dryRun`/`doctor`-only
revision leaves the pending run's countdown untouched and takes effect
on the next run. Illegal values (including a non-positive or
non-finite doctor threshold) throw `RangeError` with the live schedule
untouched (and a failed enable leaves the bus unconfigured, so a
later valid call still enables it), and an identical (or empty)
revision is a no-op with no audit. Audited as
`auto_remediate_revised` (`{ intervalMs, oldIntervalMs, maxActions,
oldMaxActions, dryRun, oldDryRun, doctor, oldDoctor }` — every old
value is `null` on the first enable).

## Transactional outbox relay (EB-102)

The transactional outbox closes the dual-write gap between a business
database and the bus: the application writes its domain rows **and** one
outbox row in the same DB transaction, so a crash can never leave "the
order was saved but the event was never published". A relay drains the
outbox table into the bus.

```ts
import { EventBus } from './src/bus.ts';
import { MemoryOutboxStore } from './src/outbox.ts';

const bus = new EventBus();
const store = new MemoryOutboxStore(); // or your DB-backed OutboxStore
const relay = bus.attachOutboxRelay(store, { pollIntervalMs: 100 });
relay.start();

// ... in the business transaction:
//   INSERT INTO orders ... ;
//   INSERT INTO outbox (topic, payload) VALUES ('orders.created', '{"id": 7}');
```

One drain cycle is one `publishAtomic` batch: subscribers see a batch's
messages across topics all at once or not at all — never a torn
multi-topic write. The cursor advances only after the batch commits, so
a crash between commit and ack replays the same records after
`store.recover()`, and every record carries a stable dedup identity
(`messageId = "outbox:<seq>"`, EB-27) that suppresses the replay for
subscribers with `deduplicateMessages` enabled — with a `consumerId` and
a durable log the window is rehydrated across restarts, so there is no
double-delivery after a crash. Without `deduplicateMessages` the relay
is at-least-once after an ack loss: consumers stay idempotent.

A rejected batch (schema, rate-limit, ACL…) advances nothing: the
cursor stays on the poison record, `onRelayError` fires, and the relay
keeps the backlog until the operator fixes the store or advances the
cursor manually — a poison record is never silently skipped.

Lag is observable: `bus.getStats()` exposes `outboxPending`,
`outboxLagMs` (age of the oldest unrelayed record), `outboxCursor` and
`outboxRelayed`, and the Prometheus exposition carries
`eventbus_outbox_pending`, `eventbus_outbox_lag_ms` and
`eventbus_outbox_relayed_total` — alert on a climbing lag with a stuck
cursor.

Retune live with `bus.setOutboxRelay({ pollIntervalMs?, batchSize?,
probeLimit? })` (EB-302): only the fields provided move, the rest keep
their live values — a new `batchSize` governs from the next drain cycle
and a new `probeLimit` from the next `getLag()` probe, and a revised
`pollIntervalMs` re-arms the poll timer when the relay is running (no
extra drain; a stopped relay picks the new interval up at the next
`start()`); `0` disables the timer while running. The cursor and the
relayed count are untouched. Only a bus with an attached relay can be
revised (otherwise `RangeError`); illegal values fail closed with the
live tuning untouched; an identical or empty revision is a no-op with no
audit. Audited as `outbox_relay_revised` (old and new values).

Swap the relay's observation hooks live with `bus.setOutboxRelayCallbacks({ onRelayError?, onRelayed? }, actor?)` (EB-452): only the hooks provided move, the rest keep their live values — `null` clears a hook back to no hook, and the replacement is total (the new hook does not chain the old one). The trigger semantics are unchanged: a rejected or throwing batch still reports on `onRelayError` with the cursor unmoved and the poison record still blocking, a throwing hook is still swallowed, and `onRelayed` still fires only after a successful commit. A new hook governs from the very next drain (a stopped relay picks it up at the next `start()`); the cursor, the relayed count, and the poll timer are untouched. Only a bus with an attached relay can be revised (otherwise `RangeError`); illegal hook values fail closed with the live hooks untouched; an identical or empty revision is a no-op with no audit. Audited as `outbox_relay_callbacks_revised` (`{ onRelayError: 'set' | 'cleared' | 'unchanged', onRelayed: 'set' | 'cleared' | 'unchanged' }` — the hook functions themselves are never recorded). This is orthogonal to the numeric revision above: EB-302 retunes `pollIntervalMs`/`batchSize`/`probeLimit`, this swaps the two observation hooks.

SQL shape for a Postgres-backed store:

```sql
CREATE TABLE outbox (
  seq       BIGSERIAL PRIMARY KEY,
  topic     TEXT NOT NULL,
  payload   JSONB NOT NULL,
  key       TEXT,              -- optional: keyed ordering / compaction key
  headers   JSONB,             -- optional: traceparent, audit labels
  at_ms     BIGINT NOT NULL    -- wall-clock ms at append
);
-- The relay's durable cursor; ackCursor updates this in its own short
-- transaction (and may DELETE FROM outbox WHERE seq <= cursor).
CREATE TABLE outbox_cursor (
  id     INT PRIMARY KEY CHECK (id = 1),
  cursor BIGINT NOT NULL DEFAULT 0
);
```

## Static consumer-group membership (EB-104)

Like Kafka's static group membership, a consumer can join a group under a
stable identity. Pass `instanceId` in `GroupSubscribeOptions` (non-empty,
must not collide with auto-generated `sub-N` ids) and the bus keys the
roster by it instead of the ephemeral subscription id:

```ts
const member = bus.subscribeToGroup('orders', 'orders.events', onOrder, {
  instanceId: 'order-processor-3',
  sessionTimeoutMs: 30_000, // default 30s; must be a finite number > 0
  // (a group-level default set with setGroupDefaultSessionTimeout, EB-403,
  // governs members that omit sessionTimeoutMs — the 30s module default
  // is only the last fallback)
});
```

When a static member unsubscribes, its slot is not released immediately:
it enters a **limbo** for `sessionTimeoutMs` — the roster still names it,
no rebalance fires, and its partition assignment stays frozen. Messages
published during the window route to the remaining live members (a limbo
member is never drained to). If the same `instanceId` rejoins before the
window expires, it reclaims its slot with **no rebalance** and the exact
same assignment it had before; otherwise the session expires, a real
`leave` rebalance fires, and the partitions are reassigned cooperatively
(the expiry is recorded as `group_session_expired` in the subscription
audit trail).

Details worth knowing:

- Joining twice with the same `instanceId` while it is online throws
  `RangeError` (the failed join is rolled back). Rejoining after expiry
  is a normal fresh join and does trigger a `join` rebalance.
- The sticky assignor (EB-100) treats a limbo member as a member: when
  others join mid-limbo, the limbo member's partitions stay on it.
- `getGroupOffsets(groupId, instanceId)` returns that member's
  per-topic assignment watermark; `commitOffset(groupId, topic, seq,
  { instanceId })` records a per-member checkpoint (also per partition
  with `{ partition, instanceId }`), so a rejoining member resumes from
  its own checkpoint. Instance checkpoints are journaled with the same
  append-only durability as group checkpoints (EB-94) and do not move
  the group-level checkpoint or group lag.
- Sessions run on unref'd wall-clock timers, so an idle process can still
  exit. A static member in limbo is reported by `getGroupMembers` with
  its `instanceId`; `subscription.instanceId` is readable from the
  returned `Subscription`.
- **Session-timeout live revision** (EB-347):
  `setGroupSessionTimeout(groupId, pattern, instanceId, timeoutMs, actor = 'system')`
  retunes one static member's hold window at runtime — an active member
  takes the new timeout from its next leave, and a member already in
  limbo is re-armed from the revision moment at the new timeout (the
  `renewLease` from-now semantics), so tightening expires the slot
  sooner and loosening holds it longer. A rejoin that does not pass its
  own `sessionTimeoutMs` keeps the revised value (an explicit value at
  rejoin still wins). The timeout must be a finite number of
  milliseconds > 0; an unknown group/pattern/instance and an illegal
  value throw `RangeError` with the live timeout untouched, and
  re-affirming the current timeout is a no-op with no audit. No
  rebalance fires for the revision itself. Audited as
  `group_session_timeout_revised`
  (`{ instanceId, previous_timeout_ms, timeout_ms }`);
  `getGroupSessionTimeout(groupId, pattern, instanceId)` reports the
  live timeout, or `undefined` when the member holds no stored timeout.
- **Group session-timeout default live revision** (EB-403):
  `setGroupDefaultSessionTimeout(groupId, pattern, timeoutMs, actor = 'system')`
  sets the hold window future static members of the group fall back to
  when they omit their own `sessionTimeoutMs` — `60_000` for a
  slow-restarting fleet, `10_000` for a group that must fail over fast.
  The resolution is four levels: a member-explicit option always wins,
  then an EB-347 per-instance revised value, then the group default,
  then the 30s module default (a rejoin after expiry, whose stored value
  was deleted, falls back to the group default rather than 30s). A
  member already in limbo keeps the timeout armed at join time; only
  `setGroupSessionTimeout` re-arms it. No rebalance fires for the
  revision itself. The timeout must be a finite number of milliseconds
  > 0; an empty groupId or pattern and an illegal value throw
  `RangeError` with the live default untouched, and re-affirming the
  current default is a no-op with no audit. Audited as
  `group_default_session_timeout_revised`
  (`{ previous_timeout_ms, timeout_ms }`, `previous_timeout_ms` is
  `null` when no default was stored); `getGroupDefaultSessionTimeout`
  reports the live default, or `undefined` when none is stored, and
  `clearGroupDefaultSessionTimeout` restores the 30s module default
  (audited as `group_default_session_timeout_cleared`; clearing a group
  that holds none returns `false` with no audit). `getStats()`
  `.consumerGroups` rows carry `defaultSessionTimeoutMs` while a default
  is stored.

## Consumer-group assignment snapshot (EB-256)

`getGroupAssignment(groupId, pattern?)` returns a read-only snapshot
of one consumer group's placement — `{ groupId, pattern, strategy,
members, assignments }` — without triggering a rebalance, firing
`onRebalance`, changing any assignment, or consuming any sequence:
`members` are the roster keys in join order (`instanceId` for static
members, subscription id otherwise), `assignments` are the partitions
owned by each member in ascending partition order, and `strategy` is
the group's assignor name, read but never changed. A classic
round-robin group reports an empty `assignments` list. `pattern` may
be omitted when the group has exactly one competing set; a group with
several sets requires it, and an unknown group throws `RangeError`
fail-closed — ambiguity is never guessed at. The snapshot is a
detached copy, so mutating it never affects the group.

## Chaos testing (EB-103)

**Test / pre-production use only.** The deterministic fault-injection
harness lets tests and staging drills reproduce the failure paths that
are otherwise timing-dependent — degraded subscribers (EB-18), the
dead-letter queue (EB-28), and backpressure — without real handler bugs
or network faults. Never enable on a bus carrying real traffic:
injected faults deliberately violate delivery guarantees.

```ts
import { EventBus } from './src/bus.ts';

// Every handler invocation throws: the health probe counts consecutive
// failures and auto-pauses the subscriber — a deterministic EB-18 drill.
const bus = new EventBus({
  chaos: {
    scenarios: [
      { type: 'error', target: 'handler', rate: 1, seed: 42 },
    ],
  },
});
```

Each scenario owns a seeded RNG stream (mulberry32): the same seed in
the same call order reproduces the identical fault sequence, so a
failing drill is reproducible bit for bit. `rate` is the per-evaluation
probability in `[0, 1]` (`1` always fires, `0` never fires).

Supported (type, target) pairs — anything else throws `RangeError` at
construction:

| target      | error | drop | stall | latency |
|-------------|-------|------|-------|---------|
| `admission` | publish throws `ChaosInjectionError` | publish shed (returns its zero value; nothing sequenced, logged, or fanned out) | — | — |
| `drain`     | — | subscriber's live queue discarded (loss stays visible as a sequence gap) | drain round skipped; the queue accumulates under the normal backpressure policy | drain round deferred by `latencyMs` |
| `handler`   | handler throws `ChaosInjectionError` instead of running | handler never runs; the message is consumed as delivered | — | — |

Semantics notes:

- Admission faults are evaluated once per public publish call
  (`publish`, `publishBatch`, `publishAtomic`, `publishIdempotent`,
  `publishDelayed`), before validation — zero side effects either way.
- A handler `error` is observed exactly like a real throwing handler:
  the health probe counts it toward degradation, and the
  reliable-delivery envelope nacks it (past the redelivery budget it
  lands in the dead-letter queue) — the envelope evaluates the fault
  itself, so the outer drain call is left alone for reliable
  subscriptions.
- A drain `stall` is the deterministic path to `onBackpressure` and
  drop accounting: the queue fills while the drain never runs.
- Chaos never touches shadow subscribers, migration-paused (EB-82)
  subscriptions, or durable-log replay paths — live delivery only.
- Injection counters are on `bus.getStats().chaos`
  (`{ injected, byTarget }`), present only when scenarios were
  configured. Without chaos the stats shape — and everything else — is
  byte-for-byte identical to before.
- `bus.setChaos(scenarios)` (EB-300) replaces the scenario list live
  without restarting the bus — a bus that never enabled `chaos` gains
  an injector live on the first call instead (EB-552; an empty list
  cannot enable, since there is nothing to build, and the enable is
  audited with `oldScenarios` `null`); scenarios reuse the
  construction-time validation and a failed call leaves the live
  scenarios untouched (a failed enable leaves the bus unconfigured, so
  a later valid call still enables it); an empty list disables
  injection while keeping the injector and its counters alive (a later
  revision can re-arm it); each scenario's RNG stream restarts from
  its seed, so the fault sequence restarts deterministically, and the
  counters are retained, not reset; an already-triggered in-flight
  fault is unaffected; an identical revision is a no-op with no audit
  (audited as `chaos_revised`); `null` on a never-enabled bus is a
  silent no-op; a restart restores the unconfigured state.

## OTLP span export (EB-105)

**Opt-in.** Ships the delivery-pipeline trace spans (`src/trace.ts`,
EB-45) to an OpenTelemetry collector over OTLP/HTTP as hand-encoded
JSON — zero new dependencies, no OTel SDK:

```ts
const bus = new EventBus({
  trace: { sampleRate: 1 },
  otlp: {
    endpoint: 'http://collector:4318/v1/traces',
    serviceName: 'checkout-bus', // default 'realtime-event-bus'
    batchSize: 512, // spans per POST (default 512)
    flushIntervalMs: 5000, // periodic flush (default 5000)
    timeoutMs: 5000, // per-request timeout (default 5000)
    headers: { Authorization: 'Bearer …' }, // extra POST headers
    sampleRate: 1, // export-side sampling, independent of trace sampling
    maxBuffered: 10000, // drop-oldest bound (default 10000)
  },
});
```

Every sampled span (`bus.publish` → `bus.admission` → `bus.fanout` →
`bus.enqueue` → `bus.deliver` → `bus.ack`) becomes one OTLP span:
`traceId`/`spanId` need no translation — EB-45 already mints 32-hex
trace ids and 16-hex span ids, exactly the OTLP 128/64-bit format — so
an exported trace joins the same trace a `webhook-relay-ts` WR-18/WR-83
pipeline reports by string equality. Span attributes map 1:1
(`string`→`stringValue`, integer→`intValue`, float→`doubleValue`,
`boolean`→`boolValue`); `service.name` rides the resource attributes.

Semantics notes:

- `otlp` requires `EventBusOptions.trace` to be enabled — spans only
  exist when the trace pipeline samples them. Setting `otlp` without
  `trace` throws `RangeError` from the constructor.
- Best-effort, never in the delivery path: spans buffer in memory and
  flush on an unref'd timer (never holds the process open) or when the
  buffer reaches `batchSize`. A failed export POST drops that batch and
  counts it — the exporter does not retry, and a down collector surfaces
  as a rising counter, not as backpressure.
- Composes with a user-supplied `TraceOptions.onTraceSpan`: the callback
  still fires for every sampled span.
- `getStats().otlp` (`{ endpoint, serviceName, bufferedSpans,
  exportedSpans, failedSpans, droppedSpans }`) is present only when
  export is configured; without it the stats shape is byte-identical
  to before.
- `bus.flushOtlp()` drains the buffer deterministically — the hook for
  tests and graceful shutdown. Invalid options throw `RangeError` from
  the constructor.
- `bus.setOtlp({ sampleRate?, batchSize?, flushIntervalMs?,
  timeoutMs?, maxBuffered? })` (EB-299; EB-357 adds the flush
  interval) retunes the export live without restarting the bus — a
  bus that already enabled `otlp` can be revised, and a never-enabled
  bus gains an exporter live on the first call with an `endpoint`
  (EB-557, below); illegal values fail closed with the live tuning
  untouched; an identical or empty revision is a no-op with no audit
  (audited as `otlp_revised`); in-flight buffered spans are retained
  and the new values govern from the next admission/flush/POST. A
  revised `flushIntervalMs` rebuilds the flush timer at the new
  interval without rebuilding the exporter — the buffer is retained,
  nothing is lost or re-sent. `serviceName` is not revisable here —
  it moves via `setOtlpServiceName` (EB-412, below); `headers` move
  via `setOtlpHeaders` (EB-409, below) and the `endpoint` via
  `setOtlpEndpoint` (EB-406), not here.
- **Enabling span export live (EB-557).**
  `bus.setOtlp({ endpoint, sampleRate?, batchSize?,
  flushIntervalMs?, timeoutMs?, headers?, serviceName?, maxBuffered?
  })` gives a bus that never enabled `otlp` an exporter without
  restarting it — the `endpoint` is required (there is no collector
  to default to) and the rest fall back to the construction defaults
  (`sampleRate` 1, `batchSize` 512, `flushIntervalMs` / `timeoutMs`
  5000ms, `headers` none, `serviceName` `'realtime-event-bus'`,
  `maxBuffered` 10000). The exporter is built exactly like the
  construction row, so the first spans export from the next admission
  onward — no immediate flush, since there is nothing buffered to
  drain. The install needs the trace pipeline underneath it: a bus
  whose trace was never enabled refuses, and a bus that enabled
  tracing live first (`setTraceEnabled(true)`) enables export right
  after; installing the exporter re-composes the trace pipeline's
  span fan-out around it, so a user-supplied `onTraceSpan` keeps
  firing alongside export. `null` on a never-enabled bus is a silent
  no-op with no audit; `{}` (and any patch without an `endpoint`)
  refuses with `RangeError` and leaves the bus unconfigured, so a
  later valid call still enables it; a closed bus refuses. Audited as
  `otlp_revised` with every `old*` value `null`. The enable is
  live-only: a restart restores the unconfigured state. Once enabled,
  revision follows EB-299/EB-357 above and the endpoint / headers /
  `serviceName` move via their own setters below.
- `bus.setOtlpEndpoint(endpoint, actor = 'system')` (EB-406) repoints
  the export destination live without restarting the bus — only a bus
  that already enabled `otlp` can be repointed (a never-enabled bus
  and a closed bus throw `RangeError`); an illegal endpoint fails
  closed with the live endpoint untouched; an identical endpoint is a
  no-op with no audit (audited as `otlp_endpoint_revised` with
  `{ endpoint, oldEndpoint }`, URL strings only — `headers` are never
  written to the audit record). A POST already in flight keeps the
  destination it started with; buffered spans stay buffered, never
  re-sent and never dropped; the next POST goes to the new collector;
  the flush timer is not rebuilt and the five numeric bounds,
  `headers`, and `serviceName` are untouched. `getStats().otlp.endpoint`
  reports the live destination.
- `bus.setOtlpHeaders(headers, actor = 'system')` (EB-409) rotates
  the export request headers live without restarting the bus — only a
  bus that already enabled `otlp` can be rotated (a never-enabled bus
  and a closed bus throw `RangeError`); illegal headers (a non-object,
  an array, a non-string value) fail closed with the live headers
  untouched; an identical header set is a no-op with no audit (audited
  as `otlp_headers_revised` with `{ headers, oldHeaders }`, header
  names only — values are never written to the audit record). Full
  replacement, never a per-header merge: a header absent from the new
  map stops being sent, and `{}` clears the headers back to the
  construction-time default. The next export POST carries the new
  headers; a POST already in flight keeps the headers it started
  with; buffered spans stay buffered, never re-sent and never dropped;
  the flush timer is not rebuilt and the five numeric bounds, the
  endpoint, and `serviceName` are untouched.
- `bus.setOtlpServiceName(serviceName, actor = 'system')` (EB-412)
  renames the export identity live without restarting the bus — only a
  bus that already enabled `otlp` can be renamed (a never-enabled bus
  and a closed bus throw `RangeError`); an illegal name fails closed
  with the live name untouched; an identical name is a no-op with no
  audit (audited as `otlp_service_name_revised` with
  `{ serviceName, oldServiceName }`). A POST already in flight keeps
  the name it started with; buffered spans stay buffered, never
  re-sent and never dropped — but they export under the new name,
  since the name is encoded at export time (the series forks at the
  rename point, no backfill). The flush timer is not rebuilt and the
  five numeric bounds, the endpoint, and `headers` are untouched.
  `getStats().otlp.serviceName` reports the live name.

## OTLP metrics export (EB-370)

**Opt-in.** Pushes bus-level `BusStats` snapshots to an OpenTelemetry
collector over OTLP/HTTP as hand-encoded JSON — zero new dependencies,
no OTel SDK — the push complement to the pull-mode Prometheus
exposition (`renderPrometheus`) and to the span exporter above (which
only ships traces). A deployment that runs an OTLP collector and never
scrapes Prometheus gets the bus's counters, gauges, latency
distributions, and per-topic payload histograms from here:

```ts
const bus = new EventBus({
  otlpMetrics: {
    endpoint: 'http://collector:4318/v1/metrics',
    serviceName: 'checkout-bus', // default 'realtime-event-bus'
    flushIntervalMs: 5000, // export cadence (default 5000)
    timeoutMs: 5000, // per-request timeout (default 5000)
    headers: { Authorization: 'Bearer …' }, // extra POST headers
    perTopic: { maxTopics: 20 }, // hottest topics only (default 20); false disables per-topic series
  },
});
```

Mapping table (metric names reuse the Prometheus names, only the type
changes, so a collector can align push and scrape series directly):

| `BusStats` source | OTLP metric | OTLP type |
|---|---|---|
| Counters (`totalPublished`, `deliveredMessages`, `droppedMessages`, `deadLetteredMessages`, `expiredMessages`, `rejectedMessages`, `filteredMessages`, `sampledMessages`, `duplicateMessages`, `dedupDropped`, `gapRepaired`, … — every `*_total` counter `renderPrometheus` emits) | `eventbus_*_total` | Sum (Cumulative, Monotonic) |
| Water levels (`totalSubscribers`, `degradedSubscribers`, `circuitBreakers` open, `creditExhaustedSubscribers`, `causalBuffer.depth`, `queueBytes`, …) | `eventbus_subscribers`, `eventbus_degraded_subscribers`, `eventbus_circuit_breakers_open`, … | Gauge |
| Latency distributions (`deliveryLatency`, `publishLatency`, `ackLatency` p50/p95/p99, ms) | `eventbus_delivery_latency_ms`, `eventbus_publish_admission_latency_ms`, `eventbus_ack_latency_ms` (one data point per quantile) | Gauge |
| Latency sample counts | `eventbus_*_latency_samples` | Sum |
| Per-topic payload histograms (EB-143) | `eventbus_payload_bytes` (`explicit_bounds` = configured bounds + `+Inf`, `bucket_counts` differential) | Histogram |

Semantics notes:

- `otlpMetrics` needs no tracing — metrics exist whether or not
  `trace` samples anything — and is independent of `otlp`: the two
  exporters share the transport skeleton but carry different signals
  to the same collector.
- Best-effort, never in the delivery path: a snapshot exports on an
  unref'd timer (never holds the process open); a failed export POST
  drops that snapshot and counts it in
  `getStats().otlpMetrics.failedExports` — the exporter does not
  retry. Metrics are snapshots, not an event stream, so nothing
  buffers: each tick exports only the newest snapshot (no `batchSize`,
  no `maxBuffered`, no `sampleRate`).
- Cardinality bound: per-topic series (`eventbus_published_messages_total`
  with a `topic` attribute, per-topic payload histograms) cover only
  the hottest topics by 1m publish rate (`getStats().hotTopics`), at
  most `maxTopics` (default 20; `getStats().hotTopics` itself caps at
  10, so the effective ceiling is `min(maxTopics, 10)` today);
  `perTopic: false` emits bus-level aggregates only. Per-topic
  delivered/dropped counts are not exported: `TopicStats` carries no
  per-topic delivered/dropped counters (bus-level only), so the
  exporter reports only what `BusStats` actually measures.
- Sum `startTimeUnixNano` is the exporter construction time — an
  approximation of the bus start, since `getStats()` counters
  accumulate over the process lifetime. Resource attributes carry only
  `service.name`, matching the span exporter.
- `getStats().otlpMetrics` (`{ endpoint, serviceName,
  exportedMetrics, failedExports, lastExportAtMs, flushIntervalMs,
  timeoutMs, perTopic }`) is present only when export is configured;
  without it the stats shape is byte-identical to before. The
  trailing three fields report the live tuning (EB-374, below);
  `serviceName` reports the live export identity (EB-413, below).
- `bus.flushOtlpMetrics()` exports the latest snapshot
  deterministically — the hook for tests and graceful shutdown.
  `close()` awaits it for one final export, then stops the exporter's
  timer; a second `close()` does not re-export. Invalid options throw
  `RangeError` from the constructor.

**Revising the metrics export live (EB-374).**
`bus.setOtlpMetrics({ flushIntervalMs?, timeoutMs?, perTopic? })`
retunes the export cadence, the per-request timeout, and the
per-topic series cap without restarting the bus — a bus that already
enabled `otlpMetrics` can be revised, and a never-enabled bus gains
an exporter live on the first call with an `endpoint` (EB-556,
below); a closed bus refuses. Only the fields provided move; the counters and the Sum
`startTimeUnixNano` are retained, so a retune never restarts the
cumulative series, and an in-flight flush is untouched. A revised
`flushIntervalMs` rebuilds the flush timer at the new cadence from
the next tick; a revised `timeoutMs` governs the next POST; a
revised `perTopic` (`false` disables every per-topic series, `true`
re-enables them at the live cap, `{ maxTopics }` moves the cap)
governs the next export. `serviceName` moves via
`setOtlpMetricsServiceName` (EB-413, below); `headers` move via
`setOtlpMetricsHeaders` (EB-410, below) and the endpoint via
`setOtlpMetricsEndpoint` (below). Illegal values fail closed with
`RangeError` and leave the live tuning untouched; an identical (or
empty) revision is a no-op with no audit. Audited as
`otlp_metrics_revised` (`{ flushIntervalMs, oldFlushIntervalMs,
timeoutMs, oldTimeoutMs, perTopicEnabled, oldPerTopicEnabled,
perTopicMaxTopics, oldPerTopicMaxTopics }`).

**Enabling metrics export live (EB-556).**
`bus.setOtlpMetrics({ endpoint, serviceName?, flushIntervalMs?,
timeoutMs?, headers?, perTopic? })` gives a bus that never enabled
`otlpMetrics` an exporter without restarting it — the `endpoint` is
required (there is no collector to default to) and the rest fall
back to the construction defaults (`serviceName`
`'realtime-event-bus'`, `flushIntervalMs` / `timeoutMs` 5000ms,
`headers` none, `perTopic` enabled at cap 20). The exporter is built
exactly like the construction row, so the first snapshot POSTs on
the next flush tick — no immediate flush, since metrics are snapshots
with nothing buffered to drain — and the Sum `startTimeUnixNano` is
taken at the enable, so the collector-side rate computation starts
there with no backfill of pre-enable snapshots. `null` on a
never-enabled bus is a silent no-op with no audit; `{}` (and any
patch without an `endpoint`) refuses with `RangeError` and leaves the
bus unconfigured, so a later valid call still enables it; a closed
bus refuses. Audited as `otlp_metrics_revised` with every `old*`
value `null`. The enable is live-only: a restart restores the
unconfigured state. Once enabled, revision follows EB-374 above and
the endpoint / headers / `serviceName` move via their own setters
below.

**Repointing the metrics export destination live (EB-407).**
`bus.setOtlpMetricsEndpoint(endpoint)` moves the collector the next
export POST goes to without restarting the bus — only a bus that
already enabled `otlpMetrics` can be repointed (a never-enabled bus
and a closed bus throw `RangeError`); an illegal endpoint fails
closed with the live endpoint untouched; an identical endpoint is a
no-op with no audit (audited as `otlp_metrics_endpoint_revised` with
`{ endpoint, oldEndpoint }`, URL strings only — `headers` are never
written to the audit record). A POST already in flight keeps the
destination it started with; the counters and the Sum
`startTimeUnixNano` are retained, so a repoint never restarts the
cumulative series; the flush timer is not rebuilt and the three
numeric bounds, `headers`, and `serviceName` are untouched.
`getStats().otlpMetrics.endpoint` reports the live destination.

**Rotating the metrics export headers live (EB-410).**
`bus.setOtlpMetricsHeaders(headers, actor = 'system')` rotates the
export request headers live without restarting the bus — only a bus
that already enabled `otlpMetrics` can be rotated (a never-enabled
bus and a closed bus throw `RangeError`); illegal headers (a
non-object, an array, a non-string value) fail closed with the live
headers untouched; an identical header set is a no-op with no audit
(audited as `otlp_metrics_headers_revised` with `{ headers,
oldHeaders }`, header names only — values are never written to the
audit record). Full replacement, never a per-header merge: a header
absent from the new map stops being sent, and `{}` clears the headers
back to the construction-time default. The next export POST carries
the new headers; a POST already in flight keeps the headers it
started with; the counters and the Sum `startTimeUnixNano` are
retained, so a rotation never restarts the cumulative series; the
flush timer is not rebuilt and the three numeric bounds, the endpoint,
and `serviceName` are untouched.

**Renaming the metrics export identity live (EB-413).**
`bus.setOtlpMetricsServiceName(serviceName, actor = 'system')`
renames the export identity live without restarting the bus — only a
bus that already enabled `otlpMetrics` can be renamed (a never-enabled
bus and a closed bus throw `RangeError`); an illegal name fails closed
with the live name untouched; an identical name is a no-op with no
audit (audited as `otlp_metrics_service_name_revised` with
`{ serviceName, oldServiceName }`). A POST already in flight keeps
the name it started with; the counters and the Sum
`startTimeUnixNano` are retained, so a rename never restarts the
cumulative series; the flush timer is not rebuilt and the three
numeric bounds, the endpoint, and `headers` are untouched.
`getStats().otlpMetrics.serviceName` reports the live name. Unlike
the span exporter (EB-412), metrics are snapshots, not a buffered
stream, so no buffered content changes identity at the rename point —
the next snapshot simply carries the new name.

## Trace span archive journal (EB-167)

**Opt-in.** The trace pipeline's in-memory ring (`getStats().traceSpans`)
dies with the process; the archive journal persists every sampled span to
an append-only JSONL journal under the bus's `durableLogDir` so
post-incident analysis can reconstruct traces after a restart:

```ts
const bus = new EventBus({
  durableLogDir: '/var/lib/bus-log',
  trace: {
    sampleRate: 1,
    archive: true, // or { maxEntries: 20000, maxBytes: 32 * 1024 * 1024 }
  },
});

// Later — same process or after a restart:
const spans = bus.getTraceArchive({ traceId }); // one publish's full span chain
const recent = bus.getTraceArchive({ since: hourAgo, limit: 500 });
```

The live file is `__trace_spans.jsonl`, rotated (renamed, never deleted —
the EB-61 archive convention) to `__trace_spans.<YYYY-MM-DD>.<n>.jsonl`
on UTC-day rollover or past the byte budget (default 64 MiB). On
construction the in-memory read view (default 10000 spans, oldest evicted)
back-fills from archived files first, then the live file — corrupt lines
are skipped and counted. Each line is `{ v: 1, traceId, spanId, parentId?,
name, at, durationMs, attrs }`: no payload bodies, only span metadata.

Semantics notes:

- Decoupled from the publish audit journal (EB-138): the publish audit
  records admission *decisions* (one per publish, queried by topic /
  publisher); the trace archive records pipeline *spans* (several per
  publish, queried by trace id / time).
- Best-effort, never in the delivery path: the journal rides the trace
  pipeline's span fan-out behind `onTraceSpan`/the OTLP exporter (if
  configured). A failed append or rotation never throws — it is counted in
  `getStats().traceArchiveWriteErrors`; corrupt lines skipped on recovery
  surface in `getStats().traceArchiveCorruptLines`.
- `archive` requires `durableLogDir` (constructor `RangeError`
  otherwise). Disabled by default; `getTraceArchive()` returns `[]` when
  the journal is off.

Retune live with `bus.setTraceArchive({ maxEntries?, maxBytes? })`
(EB-315): only the fields provided move; the new values govern from the
next record onward — a tightened `maxEntries` evicts down to the new
bound at the next record (in-flight entries are never cleared or
rewritten), and a revised `maxBytes` is honored by the next record's
rotation check, so a tightened budget may rotate the live file at the
next record while a loosened one simply defers the next rotation; only
a bus that already enabled `trace.archive` can be revised (otherwise
`RangeError`); illegal values fail closed with the live tuning
untouched; an identical or empty revision is a no-op with no audit.
Audited as `trace_archive_revised` (`{ maxEntries, oldMaxEntries,
maxBytes, oldMaxBytes }`).

Attach or detach the journal live with
`bus.setTraceArchiveEnabled(enabled, opts?, actor?)` (EB-419): a bus
that never enabled `trace.archive` gains a journal without a restart
— the journal is built under the bus's construction-time
`durableLogDir` (an attach without one throws `RangeError`), with the
bus clock, and its constructor back-fills spans already on disk, so
previously archived spans are queryable at once; detaching drops only
the journal reference and never deletes disk files, so re-attaching
recovers them. `opts` takes only `maxEntries` / `maxBytes` (omitted
bounds fall back to the defaults); on an already-attached bus a repeat
attach is a no-op and `opts` is ignored (the bounds still move via
`setTraceArchive`). The clock is never revisable; the directory moves
live via `setTraceArchiveDir` (EB-421, below).
Audited as `trace_archive_enabled_revised` (`{ enabled, oldEnabled }`).
The journal still requires `trace` to be enabled: a bus that never
enabled it gains a recorder live via `setTraceEnabled(true)` (EB-473),
after which the journal can attach.

Migrate the journal's directory live with
`bus.setTraceArchiveDir(dir, actor?)` (EB-421): when a journal is
attached, a fresh journal is built under the new directory with the
live journal's current `maxEntries` / `maxBytes` and the bus clock,
and the shared span closure is re-composed so new spans land in the
new directory; the new journal back-fills spans already in the new
directory, and the old directory's files are left exactly as they are
(never deleted). When no journal is attached only the captured
directory moves, so the next attach builds under the new directory —
a bus built without a `durableLogDir` gains a directory it can attach
under. Migrating to the current directory is a no-op with no audit;
a bus that never enabled `trace`, a closed bus, and an empty or
non-string `dir` all throw `RangeError`. The migration is live-only
(a restart restores the construction-time directory).
Audited as `trace_archive_dir_revised` (`{ oldDir, dir }` — `oldDir`
is `null` when the bus was built without a `durableLogDir`).

## Pluggable partition assignors (EB-106)

**Opt-in.** Consumer-group partition placement (`partitions` on
`subscribeToGroup`) is no longer limited to the two built-in
strategies — any `{ name, assign }` object works as the group's
assignor (`src/assignor.ts`):

```ts
import type { PartitionAssignor } from './src/assignor.ts';

// Rack-aware placement: keep each member's partitions on its own rack.
const rackAware: PartitionAssignor = {
  name: 'rack-aware',
  assign(partitions, members, previous) {
    // …pure and deterministic: same inputs, same assignment…
    return new Map(/* partition -> owner member id */);
  },
};

bus.subscribeToGroup('g', 'orders.*', handler, {
  partitions: 12,
  assignor: rackAware,
});
```

The built-ins are adapted as assignors with their exact historical
semantics, so the existing string options are unchanged:
`rendezvousPartitionAssignor` (`'rendezvous'`, the default) and
`stickyPartitionAssignor` (`'sticky'`, `src/sticky.ts`). Pass
`assignor` alone, or together with the `assignment` string set to the
assignor's own `name` — a contradictory pair throws `RangeError` at
registration.

A third built-in keeps traffic inside its availability zone (EB-223,
`createZoneAwarePartitionAssignor` in `src/assignor.ts`):

```ts
import { createZoneAwarePartitionAssignor } from './src/assignor.ts';

bus.subscribeToGroup('g', 'orders.*', handler, {
  partitions: 12,
  // Members declare their zone up front; the map may cover members
  // that have not joined yet.
  assignor: createZoneAwarePartitionAssignor({
    memberZones: { 'm-a': 'zone-a', 'm-b': 'zone-b', 'm-c': 'zone-a' },
    zones: ['zone-a', 'zone-b'], // optional full zone list
  }),
});
```

Per partition it ranks zones by rendezvous hashing, then takes the
highest-ranked zone that still has a live member and picks that zone's
rendezvous winner — so a zone that empties out falls back to the next
zone instead of stranding partitions, and partitions stay in-zone
whenever their zone has members. Members with no zone declaration form
one implicit pool that ranks like any other zone; when every member is
unzoned the result is byte-identical to `'rendezvous'`. It is
orthogonal to both other built-ins (rendezvous has no zone preference,
sticky's minimal-migration guarantee is a different axis). Unlike the
other two it cannot be selected by the `assignment` string alone: zone
declarations are operator data, so the factory's assignor is passed
through the `assignor` field (or resolved by name with its options via
`resolveBuiltinPartitionAssignor('zone-aware', options)`).

A fourth built-in steers by consumer lag (EB-231,
`createLagAwarePartitionAssignor` in `src/assignor.ts`):

```ts
import { createLagAwarePartitionAssignor } from './src/assignor.ts';

bus.subscribeToGroup('g', 'orders.*', handler, {
  partitions: 12,
  // Static snapshot, or a lagProvider sampled on every rebalance.
  assignor: createLagAwarePartitionAssignor({
    memberLag: { 'm-a': 0, 'm-b': 120 },
  }),
});
```

Per partition the member with the lowest current consumer lag wins —
a member falling behind stops receiving new partitions until it
catches up — and lag ties break by rendezvous hashing, so equal
lags reproduce the plain `'rendezvous'` assignment exactly. Members
with no lag entry rank at the worst observed lag, so they still
compete through the tie-break instead of starving or monopolizing.
When no lag data exists at all (no provider sample and no static
map, or a sample covering no roster member) the assignment falls
back to rendezvous, and a throwing or malformed provider sample
does the same: a sampling failure never blocks a rebalance, it is
counted in `fallbackCount()` and reported to the optional
`onFallback` hook (`'no-lag-data'` vs `'sample-error'`). Like
zone-aware it cannot be selected by the `assignment` string alone:
lag is live operator data, so the factory's assignor is passed
through the `assignor` field (or resolved by name with its options
via `resolveBuiltinPartitionAssignor('lag-aware', options)`). It is
orthogonal to the EB-112 lag SLO (the SLO alerts on lag, this
places work by lag) and to sticky's minimal-migration guarantee.
(Real-time systems: lag-aware partition placement.)

A fifth built-in assigns by configured member weight (EB-235,
`createWeightedPartitionAssignor` in `src/assignor.ts`):

```ts
import { createWeightedPartitionAssignor } from './src/assignor.ts';

bus.subscribeToGroup('g', 'orders.*', handler, {
  partitions: 12,
  // 'm-a' takes twice the share of 'm-b'; 'm-c' has no entry and
  // takes one unit share instead of starving.
  assignor: createWeightedPartitionAssignor({
    memberWeights: { 'm-a': 2, 'm-b': 1 },
  }),
});
```

Weights are normalized, so `{ a: 2, b: 1 }` and `{ a: 4, b: 2 }`
assign identically, and a zero, negative, non-finite, or non-numeric
weight throws `RangeError` at construction. Targets come from the
largest-remainder method over the normalized shares, so every member
lands within one partition of its exact proportional share and the
targets always sum to the partition count; an empty map is the equal
split, which makes weighted the generalization of sticky's balance
rather than a rival to it. The assignment is deterministic with no
jitter — a fresh assignment depends only on the weight set and the
member set, not on roster order — and a weight-change rebalance is
minimally migrating: like sticky it keeps every partition whose owner
is still below its new target, so exactly the changed-share portion
moves and a member whose target is unchanged keeps every partition.
Like zone-aware and lag-aware it cannot be selected by the
`assignment` string alone: weights are operator data, so the factory's
assignor is passed through the `assignor` field (or resolved by name
with its options via `resolveBuiltinPartitionAssignor('weighted',
options)`).
(Real-time systems: partition load balancing.)

Semantics notes:

- `assign(partitions, members, previous)` must be pure and deterministic;
  `previous` is the assignment in force before the rebalance (absent for
  a fresh group) for sticky-style minimal-migration logic. The bus never
  calls it with an empty roster — the drained-group case stays a
  bus-owned invariant, so unsubscribe teardown cannot break on a custom
  assignor.
- Fail-fast: a malformed assignor object throws `RangeError` at
  `subscribeToGroup`; an assignor that returns an invalid assignment
  (empty, missing partition, unknown owner, out-of-range key) fails the
  join with `RangeError` before the roster is touched — the subscription
  rolls back with nothing half-registered. A throwing assignor
  propagates to the joiner.
- Like the partition count, the assignor is fixed by the group's first
  member; a later member naming a different assignor throws `RangeError`
  (members that specify nothing inherit the group's assignor).
- `partitionRebalance.strategy` now reports the assignor *name* (a
  string: `'rendezvous'`/`'sticky'` for the built-ins), and every
  assignment is recorded in the subscription audit log
  (`getSubscriptionAudit({ action: 'rebalance' })` → `detail.assignor` +
  `detail.assignment`), so an operator can reconstruct exactly who owned
  what after the fact.

## TTL expiring-soon warnings (EB-110)

`SubscribeOptions.expiringSoon` (`src/expiring.ts`) arms an early warning
that a slow consumer is about to lose messages to TTL expiry (EB-10): when
the oldest queued message's remaining TTL is at or below `expiringSoonMs`,
the bus calls `onExpiringSoon` — before the messages are silently
discarded as `expired`, while there is still time to intervene (scale the
consumer, raise the TTL, shed the backlog).

```ts
bus.setTopicTtl('orders.**', 30_000);
bus.subscribe('orders.**', handler, {
  expiringSoon: {
    expiringSoonMs: 5_000, // warn when the head has <= 5s of life left
    onExpiringSoon: ({ subscriberId, pattern, remainingMs, queueDepth, at }) => {
      alert(`consumer ${subscriberId} on ${pattern}: head expires in ${remainingMs}ms, ${queueDepth} queued`);
    },
  },
});
```

Semantics:

- **Read-only.** The warning never changes delivery or TTL semantics: the
  message still delivers if the consumer catches up, still expires if it
  does not. Messages without a TTL never warn.
- **Edge-triggered, re-arms on drain.** The callback fires once per
  backlog — even as the head turns over — and re-arms when the queue
  drains empty. (This differs from the lag monitor's latch, which re-arms
  when the watermark drops below its threshold.)
- **Already-expired heads still warn.** A head past its deadline fires
  with a non-positive `remainingMs` — the loudest possible signal that
  the consumer is behind.
- **Error-isolated.** A throwing `onExpiringSoon` is swallowed; a
  monitoring hook can never break the publish or drain path.
- **Evaluated on every enqueue and after every drain**, on the bus's
  injected clock (`EventBusOptions.now`) — a completely idle bus cannot
  observe its own deadlines approaching, the same documented limitation
  as the lag watermark.

`getStats().expiringSoonAlerts` counts every warning bus-wide, rendered as
`eventbus_expiring_soon_alerts_total` in the Prometheus exposition.
Invalid options throw fail-fast from `subscribe` (`RangeError` for a
negative/non-finite threshold, `TypeError` for a non-function callback).

The threshold itself is revisable without re-subscribing (EB-288, via
`setExpiringSoonThreshold(subId, expiringSoonMs)`): only a subscription
that opted into `expiringSoon` at subscribe time can be retuned — a
never-monitored subscription throws `RangeError`, as does any
threshold that fails the subscribe-time rule (non-negative finite
number). Only the threshold moves: the `onExpiringSoon` callback and
the `alerted` latch are untouched, so a backlog that already warned
does not re-fire when the threshold widens — the latch still clears
only when the queue drains empty — and the new threshold governs from
the next enqueue/drain evaluation. A revision identical to the current
threshold is a no-op with no audit. Every success is audited as
`expiring_soon_threshold_revised`
(`{ expiringSoonMs: <number>, oldExpiringSoonMs: <number> }`).

The warning callback itself is revisable without re-subscribing
(EB-454, via `setExpiringSoonCallback(subId, cb)`): threshold
revision and callback revision are orthogonal — one moves the
window, the other moves who hears about it. Passing `null` clears
the callback back to silent alerting (the threshold judgment and
the `expiringSoonAlerts` count still run, the latch still sets and
re-arms, just with nobody receiving); a replacement callback
governs from the next warning, and a backlog that already warned
is not re-sent. A throwing callback is swallowed, as at subscribe
time. Every success is audited as `expiring_soon_callback_revised`
(`{ hasCallback: <boolean>, oldHasCallback: <boolean> }` — the
callback itself is never serialized, only its presence).

A live bus-level default threshold (EB-500, via
`setDefaultExpiringSoon(opts | null, actor = 'system')` /
`getDefaultExpiringSoon()`) decides the `expiringSoonMs` a new
subscriber falls back to when it opts into `expiringSoon` but omits
the threshold — `{ expiringSoonMs: 5_000 }` to warn every new opt-in
subscriber when its queue head has 5s of life left with one call,
`null` to clear back to no default. The resolution chain is
subscriber-explicit > bus default > threshold required: a subscriber
that passes `{ onExpiringSoon }` with no threshold takes the default
threshold — but only when the default carries one; without one, the
subscribe still throws, as before. The default never enables warning:
a subscriber that passes no `expiringSoon` is untouched by it, and
the default deliberately carries no callback — `onExpiringSoon`
stays the subscriber's own, so a subscriber that takes the default
threshold fires only the callback it passed itself. A subscriber
that took the default at subscribe time keeps the threshold it was
baked with; a later revision never moves it, and
`setExpiringSoonThreshold` / `setExpiringSoonCallback` still revise
such a subscriber one at a time without touching the bus default.
Every success is audited as `default_expiring_soon_revised`
(`{ previous, expiringSoon }`, `null` when the default is unset —
only the threshold is recorded, never a callback).
(Real-time systems: subscription governance.)

## Per-message TTL (EB-149)

`PublishOptions.ttlMs` is the opt-in per-message lifetime in milliseconds,
measured on the bus clock (`EventBusOptions.now`). When given, it
OVERRIDES the topic-level TTL rules (`setTopicTtl`) for that message —
the matching topic rule is ignored; when absent, the existing topic-TTL
behavior is unchanged:

```ts
bus.setTopicTtl('orders.**', 30_000); // topic rule: 30s for everyone
bus.publish('orders.eu', quote, { ttlMs: 500 }); // this message: 500ms, rule ignored
bus.publish('orders.eu', quote); // this one: the 30s topic rule
```

- **Bus-level default (EB-464).** `setDefaultTtlMs(ttlMs)` installs the
  lifetime a publish falls back to when it carries no per-message
  `ttlMs` and no topic rule matches — the priority chain is
  per-message > topic rule > bus default > never expire. The factory
  default is unset (`undefined` = messages never expire, exactly the
  previous behavior); passing `undefined` clears it back. The default
  is live-only (a restart restores the unset default), has no
  construction-time option, and never enters a config snapshot.
  Delayed schedules stamp their deadline at schedule time from the
  default then in effect; a revision never moves an already-stamped
  deadline.

- **Per-subscriber cap (EB-480).** `SubscribeOptions.subscriberTtlMs`
  caps how long a message may sit in one subscriber's queue: at
  enqueue time its effective deadline becomes `min(its existing
  deadline, enqueueTime + subscriberTtlMs)` — a freshness-sensitive
  subscriber (a market-data board, a real-time alert sink) can demand
  a shorter life than the topic rule grants, while a cap longer than
  the message's own deadline never extends it. Expiry still runs the
  existing TTL path (dropped before delivery, counted as `expired`),
  and `expiringSoon` judges the capped deadline. `setSubscriberTtl(subId,
  ms | null, actor?)` revises the cap live (`null` clears back to no
  cap; a revision identical to the current cap is a no-op with no
  audit, audited as `subscriber_ttl_revised`); a revision governs
  only messages enqueued after it — already-queued messages keep the
  deadline they were admitted with. Bus-level default (EB-481, via
  `setDefaultSubscriberTtlMs(ms | null)`): future subscribers that
  omit `subscriberTtlMs` take the live bus default instead of running
  uncapped — `null` clears it back to unset. An explicit value always
  wins, a subscriber keeps the cap it was baked with (a later revision
  never moves a live cap), and `setSubscriberTtl(subId, null)` clears
  to the bus default in effect at revision time. Audited as
  `default_subscriber_ttl_ms_revised` (`{ previous, subscriberTtlMs }`,
  `null` when unset).

Semantics:

- **Stamped at admission.** The deadline is `now + ttlMs`, stamped once
  when the message is admitted, and rides the durable-log record — a
  replay keeps the original deadline verbatim and never extends the
  message's life.
- **Drain-time expiry.** A message past its deadline is dropped before
  delivery and counted in `expiredMessages` (per-topic and global),
  exactly like topic-TTL expiry. It is not an admission rejection, so
  `onAdmissionRejected` never fires for it. `ttlMs: 0` means the message
  expires immediately — admitted, never delivered.
- **Delayed deliveries count from fan-out time** (EB-24):
  `PublishDelayedOptions.ttlMs` carries the TTL duration on the schedule
  (the topic rule is ignored for the schedule), and the due-time fan-out
  stamps `fanOutTime + ttlMs` — the wait never eats the message's life.
  The duration rides the durable-log schedule record, so a restart
  rebuilds the timer with the TTL intact.
- **Batch/atomic entries** carry it as `BatchMessage.ttlMs`, validated
  per entry — an invalid value throws `RangeError` and rejects the whole
  batch with zero side effects, the same convention as the schema
  rejection (no sequence number consumed, nothing written to the durable
  log, no rate-limit budget burned).
- **Composes.** Keyed ordering (EB-36) is untouched — the deadline rides
  the envelope and an expired keyed message never wedges its key stream;
  topic routes keep the source message's deadline verbatim (routing never
  resets it); `publishIdempotent` / `publishDedupedByContent` honor it
  like any `PublishOptions` field.

Invalid values (non-integer, negative, `NaN`, infinite) throw `RangeError`
from the publish entry point before anything is mutated.

## Pull-mode consumption (long-polling) (EB-111)

`bus.pull(topic, { maxMessages, waitMs?, fromOffset? })` is the opt-in
pull-mode complement to push `subscribe`: it returns up to `maxMessages`
messages on one exact topic with `seq > fromOffset`, in ascending `seq`
order — the same per-topic sequence numbers (EB-13) push subscribers see
on `BusMessage.seq`. No subscription is registered; the caller owns the
cursor.

```ts
let offset = 0;
for (;;) {
  // Long-poll up to 5s for the next batch; resolves [] on expiry.
  const batch = await bus.pull('orders', { maxMessages: 100, waitMs: 5000, fromOffset: offset });
  for (const msg of batch) {
    await handle(msg);          // your code
    offset = msg.seq;           // advance only after handling
  }
}
```

Semantics:

- **Caller-owned cursor, at-least-once.** The bus keeps no server-side
  cursor — pass back the last handled message's `seq` as `fromOffset` to
  advance. Not advancing returns the same messages again, so every
  message is delivered at least once and duplicates are the caller's to
  dedupe (e.g. via `messageId`). Concurrent `pull` calls on the same
  topic are allowed; each carries its own offset and they never disturb
  each other — the stateless contract that keeps pull horizontally
  scalable.
- **Exact topic only.** `topic` must not contain `*` (`RangeError`):
  pull offsets live in one topic's sequence space, and a pattern fan-out
  would mix several topics' sequence numbers into one unreadable cursor.
- **Message source.** With `EventBusOptions.durableLogDir` the pull reads
  the durable log (`readSince`, `seq > fromOffset`), so a restarted bus
  keeps pulling from the same offset — the disaster-recovery counterpart
  to `resumeFromSeq`. Without a durable log it reads a per-topic
  in-memory ring of the most recent admitted messages
  (`EventBusOptions.pullBufferSize`, default 1000); history older than
  the ring is unavailable, and an unknown topic resolves `[]`, never an
  error.
- **Retune the bound live.** `setPullBuffer({ pullBufferSize })`
  (EB-319) revises the per-topic ring bound without restarting the bus:
  only the bound moves, the pull mechanism itself is untouched, and
  the entries already buffered are retained — shrinking does not evict
  immediately (the next publish on a topic truncates that topic's ring
  down to the live bound) while a widened bound simply retains more.
  Illegal values fail closed with the live bound untouched; an
  identical or empty revision is a no-op with no audit. Audited as
  `pull_buffer_revised` (old and new bound). Only buses without
  `durableLogDir` are affected in what `pull()` returns — with a
  durable log `pull()` reads the log, not the ring.
- **Long poll.** When nothing newer than `fromOffset` is available and
  `waitMs > 0`, the call waits up to `waitMs` for the next publish on
  the topic instead of returning `[]` immediately; on expiry it resolves
  `[]` (never throws). The wait timer is `unref()`'d, so a pending poll
  never keeps the process alive.
- **Orthogonal to reliable delivery / ACK.** Pulled messages never enter
  the `AckTracker`, never consume ACK timeouts, and never move
  `getStats().unackedDeliveries` — pull and push-ACK are independent
  consumption contracts on the same stream.
- **Application payloads.** Returned `payload`s are the same values a
  push subscriber's handler receives (compressed payloads inflated,
  binary payloads stay bytes); TTL-expired messages are never returned.
  `messageId` / `publisherId` ride along when the publish carried them.

`getStats().pullStats` reports `{ pulls, pulledMessages,
longPollTimeouts }` bus-wide. Validation throws `RangeError` fail-fast
(empty topic, pattern topic, `maxMessages < 1`, negative/non-finite
`waitMs`, negative/non-integer `fromOffset`); a denied namespace or an
unauthorized topic throws exactly like `subscribe` does
(`NamespaceDeniedError` / `AclDeniedError`).

## Synchronous cursor-based poll (EB-148)

`bus.poll(topic, { maxMessages, cursor?, timeoutMs? })` is the
synchronous, cursor-based counterpart to the long-polling `pull` above —
the batch/ETL shape for walking a topic's history one page at a time. It
returns `{ messages, nextCursor }` immediately (never blocks, never
long-polls): `nextCursor` is the last returned message's `seq`, or the
input cursor when the page is empty — feed it back as `cursor` to advance.

```ts
let cursor = 0;
for (;;) {
  const page = bus.poll('orders', { maxMessages: 1000, cursor });
  if (page.messages.length === 0) break;   // caught up
  await exportBatch(page.messages);        // your ETL code
  cursor = page.nextCursor;                // advance
}
```

Semantics:

- **Same read path as `pull`.** With `EventBusOptions.durableLogDir`
  the source is the durable log (`readSince`); otherwise the per-topic
  in-memory pull ring. Compressed payloads are inflated, TTL-expired
  records are skipped, and polling never touches push subscriber progress
  or committed offsets (EB-32) — pulled messages never enter the
  `AckTracker`.
- **Synchronous snapshot.** The call returns the messages available at
  call time. `timeoutMs` is accepted and validated for API
  forward-compatibility but never blocks; for long-polling use `pull`.
- **Independent counters.** `getStats().syncPollStats` reports
  `{ polls, polledMessages }`, separate from both the push delivery
  metrics and `pull`'s `pullStats`.

Validation throws `RangeError` fail-fast (empty topic, pattern topic,
`maxMessages < 1`, negative/non-integer `cursor`,
negative/non-finite `timeoutMs`); a denied namespace or an unauthorized
topic throws exactly like `pull`/`subscribe` does
(`NamespaceDeniedError` / `AclDeniedError`).

## Consumer-lag SLO alerting (EB-112)

`EventBusOptions.groupLag.slo` layers opt-in SLO alerting on top of the
always-on consumer-group lag rows (`getStats().groupLag`): while
`onGroupLag` pages on a single threshold excursion, the SLO watches for a
*breach episode* — the condition holding long enough to matter.

```ts
const bus = new EventBus({
  groupLag: {
    slo: {
      maxLagMessages: 1000, // breach when a row's lag exceeds 1000 messages…
      maxLagMs: 60_000,     // …or stays above zero lag for 60s straight
      breachSamples: 3,      // …for 3 consecutive evaluations
      onLagSloBreach: (e) => page(e),
    },
  },
});
```

Semantics:

- **Two bounds, either trips.** `maxLagMessages` breaches when a lag
  row's message lag exceeds it; `maxLagMs` breaches when the row's
  continuous above-zero-lag episode lasts at least that long on the bus
  clock (the consumer has been behind for the whole window). At least one
  bound is required (`RangeError` otherwise).
- **Debounced.** The breach condition must hold for `breachSamples`
  consecutive evaluations (integer `>= 1`, default 3) before the callback
  fires — one sample per lag evaluation (group assignment on publish,
  `commitOffset`, rebalance, threshold change), so a single slow commit
  never pages.
- **Edge-triggered latch.** The callback fires once per episode and
  rearms only after the breach clears; `event.violated` reports which
  bound tripped (`'maxLagMessages'` / `'maxLagMs'` / `'both'`).
- **Isolated.** A throwing `onLagSloBreach` is swallowed — monitoring
  never breaks the publish/commit path. Works with or without
  `onGroupLag`; valid but silent when no callback is set. A `groupLag`
  configured without `onGroupLag` is likewise valid but silent — install
  its callback later with `setGroupLagCallback` (EB-417).

`getStats().lagSloBreaches` counts total breach episodes fired, and the
Prometheus exposition carries
`eventbus_consumer_lag_slo_breach_total`. Clocks are injectable
(`EventBusOptions.now`), so SLO timing stays deterministic in tests.

Retune live with `bus.setLagSlo({ maxLagMessages?, maxLagMs?,
breachSamples? })` (EB-314): only the fields provided move; the new
values govern from the next lag evaluation — a tightened bound may fire
on the very next sample, a loosened one simply defers it, and a new
`breachSamples` counts from the next consecutive sample without resetting
the in-flight consecutive count, latched breach, or episode start. A
bus whose `groupLag` is configured but never opted into an SLO gains
one live on the first `setLagSlo` call instead (EB-544) — the revision
is resolved through the construction-time rule (`breachSamples`
defaults to 3), installs no callback, and is live-only (a restart
restores the unconfigured state); lag accrued before the enable never
counts toward the consecutive-breach debounce.
Swap the breach callback live with
`bus.setLagSloBreachCallback(callback | null)` (EB-415): the new hook
pages from the next lag evaluation, `null` silences paging — episode
state freezes rather than resetting, so a reinstall resumes from the
frozen state (lag accrued during the silence may trip `maxLagMs` on the
next sample) — a latched episode never re-fires under the new hook, a
mid-debounce swap hands the remaining samples over, and the ops-alert
outlet is re-wrapped exactly once per replacement. Only a bus with
`groupLag` configured can be revised or enabled (a bus with no
`groupLag` at all still refuses with `RangeError` — unless it first
installs the monitor live with `setGroupLag`, EB-565); a closed bus
refuses too; illegal values fail closed with the live tuning untouched;
an identical or empty revision is a no-op with no audit. Audited as
`lag_slo_revised` (`{ maxLagMessages?, oldMaxLagMessages?, maxLagMs?,
oldMaxLagMs?, breachSamples, oldBreachSamples? }` — a bound's old value
is omitted when it was not configured, and the first enable omits every
old value).

Swap the threshold-alert callback live with
`bus.setGroupLagCallback(callback | null)` (EB-417): the new hook pages
from the next lag evaluation, `null` silences threshold paging — the
latch freezes rather than resetting, so a reinstall resumes from the
frozen state, and a silent `groupLag` that gains a callback pages
already-lagging rows on the next evaluation — a latched row never
re-fires under the new hook. Clearing makes
`setGroupLagDefaultThreshold` refuse until a callback returns, while
the SLO keeps paging and `lagSloBreaches` keeps climbing. Only a bus
that already enabled `groupLag` — at construction or live via
`setGroupLag` (EB-565) — can be revised (otherwise `RangeError`);
illegal values fail closed with the live callback untouched;
re-installing the live callback is a no-op with no audit. Audited as
`group_lag_callback_revised` (`{ hasCallback, oldHasCallback }` — only
whether a callback is installed is recorded, never the function).
Observe the live value via `getStats().groupLagHasCallback`.

Enable the whole monitor live with
`bus.setGroupLag(opts)` (EB-565): a bus that never opted into `groupLag`
gains threshold alerting and SLO detection without a restart — `{}` takes
every construction default (threshold 100, no callback, no SLO) and enables
silently, `null` is a silent no-op, and a bus that already enabled `groupLag`
refuses a second call. The enable re-evaluates every group at once, so a bus
that installs a callback pages already-lagging rows immediately; lag accrued
before the enable is never traced back. The enable is live-only (a restart
restores the unconfigured state) and audited as `group_lag_revised`
(`{ defaultThreshold, oldDefaultThreshold: null, hasCallback, hasSlo }`).

Retune the alert default live with
`bus.setGroupLagDefaultThreshold(thresholdMessages)` (EB-363): only the
default moves — per-group overrides still win and
`clearGroupLagThreshold` falls back to the revised default — and every
group is re-evaluated at once, so a lowered default alerts
already-lagging groups immediately and a raised default clears
already-triggered latches. Only a bus with `groupLag` and `onGroupLag`
configured — at construction or live via `setGroupLag` (EB-565) — can
be revised (otherwise `RangeError`); illegal values fail
closed with the live default untouched; an identical revision is a
no-op. There is no audit event for this family; observe the live default
via `getStats().groupLagThresholdFor(groupId)`.

## Ops alert webhook outlet (EB-132)

`EventBusOptions.opsAlert` opts into a signed webhook outlet for the
bus's operational signals — consumer-lag SLO breaches (on top of the
EB-112 in-process `onLagSloBreach` callback), dead-letter queue growth,
and gateway disconnect storms. Following the AV-118 keeper-notifier
convention, the transport is pluggable: the caller implements the
actual HTTP POST via the `OpsAlertSink` trait (`send(delivery)`), and
the bus never touches the network.

```ts
import { EventBus } from './src/bus.ts';

const bus = new EventBus({
  opsAlert: {
    sink: {
      // POST delivery JSON; set x-ops-signature to delivery.signature.
      send: async (delivery) => {
        await fetch('https://ops.example.com/alerts', {
          method: 'POST',
          headers: {
            'content-type': 'application/json',
            'x-ops-signature': delivery.signature,
          },
          body: JSON.stringify(delivery),
        });
      },
    },
    secret: 'ops-webhook-secret', // HMAC-SHA256 secret (string or Buffer)
    keyId: 'ops-2026-10',         // optional rotation label
    dedupWindowMs: 5 * 60_000,    // burst-collapse window (default 5m)
    maxAttempts: 3,               // bounded retries (default 3)
    retryBaseMs: 1000,            // exponential backoff base (default 1s)
    gatewayDisconnectThreshold: 10,  // storm threshold (default 10)
    gatewayDisconnectWindowMs: 60_000, // storm window (default 60s)
  },
});

// Wire a gateway to the storm detector:
const gateway = new GatewayServer(bus, {
  onDisconnect: () => bus.noteGatewayDisconnect(),
});
```

Semantics:

- **Three signals.** `lag-slo-breach` fires on top of the EB-112
  callback (the user's hook runs first, then the alert is raised);
  `dead-letter-growth` fires on every per-subscriber DLQ move;
  `gateway-disconnect-storm` fires when the disconnect count inside
  the window reaches the threshold (edge-triggered, rearms below
  threshold).
- **Signed.** Every delivery carries `signature =
  hex(HMAC-SHA256(secret, canonicalJSON(alert)))` in the
  `x-ops-signature` header, with an optional `keyId`. `verifyDelivery`
  is the receiver-side check — forge a byte and it fails.
- **Rotatable (EB-397).** `bus.rotateOpsAlertSecret(secret, keyId?)`
  swaps the signing key live without restarting the bus: the next
  alert signs under the new key, while a delivery already signed
  keeps its old signature through its bounded retry chain. Deploy the
  new key to the receiver first, then rotate the bus — there is no
  dual-key grace window on the bus side. Omitting `keyId` keeps the
  live key id; a rotation identical to the live identity is a no-op
  with no audit. `bus.getOpsAlertKeyId()` reports the live key id
  (never the key itself). Audited as `ops_alert_secret_rotated`
  (`{ keyId, oldKeyId }`, an absent id recorded as `null`) with no key
  material in the audit trail; a bus that never enabled `opsAlert`
  refuses with `RangeError`.
- **Bounded + deduplicated.** Each alert is attempted at most
  `maxAttempts` times with capped exponential backoff (unref'd timers),
  then dropped and counted. Repeats for the same `(kind, key)` inside
  the dedup window are suppressed — a DLQ flood or a flapping SLO
  produces one alert per window, not one per event.
- **Never blocks.** `note` is synchronous and infallible; delivery
  runs on a detached promise chain. A dead ops endpoint can neither
  stall nor break the publish path.
- **Off by default.** Without `opsAlert` the bus creates no alerter —
  zero behavior change. `getStats().opsAlert` reports
  `{ sent, failed, suppressed }`.

`bus.setOpsAlert({ dedupWindowMs?, maxAttempts?, retryBaseMs?,
gatewayDisconnectThreshold?, gatewayDisconnectWindowMs? })` (EB-307)
retunes that outlet live without restarting the bus — only a bus that
already enabled the opt-in can be revised, and only the fields
provided move (the `secret` / `keyId` / `busId` and the `now`
clock are not revisable — rotate the signing key instead with
`rotateOpsAlertSecret`, EB-397, above; the delivery sink moves
instead with `setOpsAlertSink`, EB-411, below). In-flight state is untouched: the dedup
table and the in-flight disconnect times keep their entries, so the
new values govern from the next note onward — the next dedup check
reads the live window, the next disconnect note truncates at the live
storm window and trips at the live threshold, and the next delivery
attempt budgets at the live `maxAttempts` and backs off at the live
`retryBaseMs`. Illegal values throw `RangeError` with the live tuning
untouched, and an identical (or empty) revision is a no-op with no
audit. Audited as `ops_alert_revised` (`{ dedupWindowMs,
oldDedupWindowMs, maxAttempts, oldMaxAttempts, retryBaseMs,
oldRetryBaseMs, gatewayDisconnectThreshold,
oldGatewayDisconnectThreshold, gatewayDisconnectWindowMs,
oldGatewayDisconnectWindowMs }` — every `old*` value is `null` on the
first enable, see below). A bus that never enabled `opsAlert` gains
one live on the first call instead (EB-558):
`setOpsAlert({ sink, secret, keyId?, dedupWindowMs?, maxAttempts?,
retryBaseMs?, gatewayDisconnectThreshold?,
gatewayDisconnectWindowMs? })` installs it with the construction-time
validation and defaults — the `sink` and the `secret` are required,
the five numerics fall back to the construction defaults — and the
first note goes to the new sink from the next note onward; the enable
is audited like any revision with every `old*` value `null`, `null`
on a never-enabled bus is a silent no-op, a closed bus refuses, and
a restart restores the unconfigured state.

`bus.setOpsAlertSink(sink, actor?)` (EB-411) replaces that outlet's
delivery sink live without restarting the bus — the alert channel can
migrate (a Slack webhook to PagerDuty, a sink whose credentials
expired, an endpoint taken offline) mid-incident instead of only by
rebuilding the bus. Only the sink moves: the signing secret and key
id, the bus id, the dedup window, the retry bounds, and the storm
tuning are untouched, and a delivery already signed keeps its
signature through its bounded retry chain. The new sink governs from
the next note onward, and the next retry attempt of a delivery already
in flight also goes to the new sink. Illegal sinks throw `RangeError`
with the live sink untouched, a bus that never enabled `opsAlert`
(or a closed bus) refuses, and re-installing the live sink is a no-op
with no audit. Audited as `ops_alert_sink_revised`
(`{ hasSink: true }` — the sink itself is never written to the audit
log). Unlike the key rotation above, a sink swap never re-signs; unlike
the tuning revision, it moves the destination, not the bounds.

## Delivery failure-rate regime detection (EB-442)

`EventBusOptions.failureRegime` opts into per-topic failure-rate
regime detection — a complement to the fixed-threshold alerting above,
which only fires after a rate crosses a hard line. A downstream can
degrade *below* that line for a long time: a slow creep from 1% to 8%
failures never reaches a 10% alert line, yet it is exactly the
degradation an operator wants to hear about early. The detector
watches the per-topic delivery-outcome stream with a two-sided
Page-Hinkley test (`src/failure-regime.ts`, the same shape as the
webhook-relay changepoint detector, WR-177) and fires
`onFailureRateRegimeChange` when the *distribution* shifts — topic,
direction (`increase` / `decrease`), detection time, and before/after
failure rates with sample counts. A timeout counts as a failure.

```ts
const bus = new EventBus({
  failureRegime: {
    onFailureRateRegimeChange: (change) => {
      console.log(
        `${change.topic}: failure rate ${change.direction}d ` +
          `${(change.before.failureRate * 100).toFixed(1)}% -> ` +
          `${(change.after.failureRate * 100).toFixed(1)}%`,
      );
    },
  },
});

// Report outcomes from the operator, a monitoring sidecar, or a
// bridge to an external log — the bus cannot observe downstream
// delivery health itself:
bus.reportDeliveryOutcome('orders', 'success');
bus.reportDeliveryOutcome('orders', 'failure');
bus.reportDeliveryOutcome('orders', 'timeout'); // counts as a failure
```

Semantics:

- **Reported in, like partition health (EB-217).** Outcomes are
  observations, not bus operations: they are not audited, and the
  only effect is the callback. `reportDeliveryOutcome` throws
  `RangeError` on a bus that never enabled `failureRegime`, on an
  empty topic, or on an outcome outside
  `'success' | 'failure' | 'timeout'`. Topics resolve through live
  alias links, exactly like the publish path.
- **Fixed baseline, re-baselined on alarm.** The baseline rate is the
  mean of a warmup window (default 50 samples) and then stays fixed
  — a running average would chase a slow creep and absorb exactly the
  shift this exists to catch. After an alarm the detector settles
  over a full window of post-alarm samples before detecting again,
  so a steady new regime never re-alarms.
- **Burst-tolerant.** The alarm threshold (default λ = 5) doubles as
  burst tolerance: one failure contributes roughly 1 to the
  cumulative sum, so a lone spike cannot trip it; a sustained shift
  of at least δ (default 0.05, five points) alarms — a jump to 50%
  in about a dozen samples, a 1% → 8% creep in about a hundred.
- **Alert-only.** It never pauses, isolates, or reroutes a topic —
  disposition stays with quarantine and the operator. No stats
  fields, no Prometheus series: only the callback. A bus without the
  option pays nothing.
- **Live-redirectable alert callback (EB-445).**
  `setFailureRateRegimeChangeCallback(cb | null, actor = 'system')`
  moves the alert recipient without restarting: the swap fans out to
  every already-built per-topic detector (and is stored for topics
  built later), so the new callback governs from the next
  regime-change alert on any topic; baselines, warmup, and settling
  state are untouched, and a swap mid-settling does not reset the
  settling count. `null` clears back to audit-only — detection keeps
  running, just with no callback fired. A bus that never enabled
  `failureRegime` gains a monitor live on the first call (EB-542) —
  built with the construction defaults on the bus clock, `null`
  enabling detection audit-only — and the enable is audited with
  `oldHasCallback: false`; the enable is live-only, a restart
  restores the unconfigured state; a same-reference reinstall is a
  no-op with no audit; every success is audited as
  `failure_rate_regime_change_callback_revised`
  (`{ hasCallback, oldHasCallback }`). `reportDeliveryOutcome`
  itself is still not audited.
- **Live-retunable detection parameters (EB-446).**
  `reviseFailureRegimeParams(patch, actor = 'system')` retunes
  `delta` / `lambda` / `warmupSamples` / `windowSamples` without
  restarting, and returns the post-revision four-parameter snapshot
  (a partial patch keeps the fields it leaves out): the retune fans
  out to every already-built per-topic detector and is stored for
  topics built later, so the new values govern from the next
  observed outcome on any topic. Only the parameters move — the
  alert callback (EB-445 remains the only callback entry), the
  per-topic baselines, the settling counters, the sums, and any
  already-raised change points are untouched, and a revision inside
  the settling window does not reset the settling count. Warmup
  boundary: a detector still in warmup whose new `warmupSamples`
  is at or below its already-sampled count finalizes its baseline
  immediately from the sampled mean; a larger new `warmupSamples`
  extends warmup; an already-warmed detector changing
  `warmupSamples` keeps its live baseline. An empty patch, an
  unknown field, or an illegal value (the construction-time rules:
  `delta` in (0, 1), `lambda` > 0, `warmupSamples` an integer ≥ 1,
  `windowSamples` an integer ≥ 2) throws `RangeError` with the live
  parameters untouched; a bus that never enabled `failureRegime`
  gains a monitor live on the first call (EB-543) — built with the
  patch resolved over the construction defaults (`delta` 0.05 /
  `lambda` 5 / `warmupSamples` 50 / `windowSamples` 50, explicit
  values win, fields left out fall back to the defaults) on the bus
  clock, installing no callback (detection runs audit-only until
  the EB-542 entry point installs one) — and the enable is audited
  with `oldParams: null`; the enable is live-only, a restart
  restores the unconfigured state; a same-value revision is a no-op
  with no audit; every success is audited as
  `failure_rate_regime_params_revised`
  (`{ params: { delta, lambda, warmupSamples, windowSamples },
  oldParams: { ... } | null }`).

## Manual subscriber pause/resume (EB-113)

`bus.pauseSubscriber(subId, { reason? })` / `bus.resumeSubscriber(subId)`
give operators a per-subscriber delivery hold — the runbook counterpart
to the health probe's automatic degraded pause (EB-18):

```ts
const sub = bus.subscribe('orders.eu', handle);
// Deploy window: hold this consumer without touching the others.
bus.pauseSubscriber(sub.id, { reason: 'deploy freeze' });
// …later, pick up exactly where delivery paused:
bus.resumeSubscriber(sub.id);
```

Semantics:

- **Queue keeps accumulating.** While paused the subscriber's queue
  keeps filling under its normal backpressure policy (`drop-oldest` /
  `drop-newest` / `block`) — the pause itself drops nothing — and the
  drain skips the subscriber, so resume redelivers the preserved backlog
  in order on the next flush.
- **Orthogonal to the health probe.** Manual pause outranks degraded
  recovery: `resume()` (and the probe's auto-resume timer) clears only
  the degraded flag, never a manual pause — a subscriber can be in both
  states at once, and each is cleared by its own API.
- **Idempotent.** Pausing an already-paused subscriber (or resuming a
  non-paused one) returns `false` and audits nothing; unknown subscriber
  ids throw, matching `resume()` / `throttledCount()`.
- **Audited.** Transitions land in the subscription audit log as
  `subscriber_paused` (`{ reason }` when given) / `subscriber_resumed`,
  queryable via `getSubscriptionAudit({ action })`.

`getStats().pausedSubscribers` counts live manual pauses and the
Prometheus exposition carries `eventbus_paused_subscribers`.

## Consumer offset seek (EB-130)

`bus.seek(subId, target, { actor? }?)` repositions one subscriber's
consumption position — the manual counterpart to the subscribe-time
`resumeFromSeq` / `resumeFromTime` replays:

```ts
const sub = bus.subscribe('orders.eu', handle);
// Reprocess everything after seq 120:
bus.seek(sub.id, { seq: 120 });
// Or jump to the head and skip the backlog:
bus.seek(sub.id, 'latest');
```

Targets: `'earliest'` (position 0), `'latest'` (skip to the head),
`{ seq, topic? }` (exclusive — messages with a higher per-topic `seq`
are (re)delivered), `{ timestamp, topic? }` (just before the first
message published after the bus-clock timestamp, resolved against the
durable log). `topic` selects one concrete topic; it defaults to the
subscription pattern when the pattern is concrete, and is required for
`{ seq }` / `{ timestamp }` on multi-topic patterns.

Semantics:

- **Durable-log aware.** With a durable log the new position replays
  from it via the same `readSince` + admission path as subscribe-time
  resume, so filters, TTL expiry, keyed ordering and signature
  verification behave identically. Without a log the seek is
  forward-only — a backward move throws `RangeError`, and the new
  position takes effect for subsequent live messages.
- **Outbox aware.** Outbox records (EB-102) are pre-publish and carry
  no per-topic `seq`, so a seek never touches them; when the relay
  publishes them they draw fresh sequence numbers and flow as ordinary
  live messages.
- **Reliable in-flight invalidated.** Outstanding unacked deliveries
  have their ack timers cancelled without requeueing; stale
  consumer-held handles settle to silent no-ops and can never fabricate
  a gap. Replayed messages are tracked as fresh deliveries.
- **Auto-commit idempotent (EB-127).** For consumer-group members the
  seek never regresses a confirmed offset — highest-seq-wins: a
  requested position below the group's committed offset is clamped up
  to it (reported as `clampedByCommitted`), and the checkpoint itself
  is never moved by a seek.
- **No fake gaps.** The reposition moves the per-topic gap baselines
  directly; a seek itself never counts into `sequenceGaps`.
- **Stale backlog dropped.** Queued messages that are stale under the
  new position are dropped (with a log the replay is authoritative;
  without one only messages at or below the position go) — other
  topics' backlog is preserved.
- **Illegal positions throw `RangeError`**: negative `seq`, future
  `timestamp`, `{ timestamp }` without a durable log, a `topic`
  outside the subscription pattern, or a backward move without log
  history. Unknown subscriber ids throw `Error`.
- **Audited.** Every seek lands in the subscription audit log as
  `subscriber_seek` (`{ mode, topics: [{ topic, from, requested,
  position, replayed, droppedQueued, clampedByCommitted? }],
  invalidatedInflight }`), queryable via
  `getSubscriptionAudit({ action: 'subscriber_seek' })`.

The call returns a `SubscriberSeekResult` with one per-topic outcome
(`{ topic, from, requested, position, replayed, droppedQueued }`) plus
the `invalidatedInflight` count. Clocks are injectable
(`EventBusOptions.now`), so timestamp seeks stay deterministic in
tests.

## Mirror active-active write-conflict resolution (EB-131)

Two buses mirroring the same keyed topic to each other
(`dst.mirror(src, rules)`, EB-37) form an active-active pair: either
side may publish a new value for the same key. Every admitted message
carries a hybrid logical clock timestamp (`BusMessage.hlc`,
`{ pt, l, node }` — physical millis from the bus clock, a logical
tick, and the bus id as tiebreak), stamped at admission and preserved
verbatim across mirror hops.

On the mirror receive side the destination arbitrates per-key
last-writer-wins: it keeps the greatest HLC seen per `(topic, key)`;
an incoming mirrored write whose HLC does not beat the register is
dropped as stale and counted in `getStats().mirrorConflicts` (per-topic
in `getStats().mirrorConflictsByTopic`, exported as
`eventbus_mirror_conflicts_total{topic}`). Unkeyed messages skip
arbitration. The destination merges the incoming HLC into its own
clock on receipt, so a local write made after seeing a remote write
orders after it even under clock skew.

The arbitration runs after the EB-37 trail loop check, and it runs
even for loop-dropped messages: a message whose trail already holds
this bus's id counts as `loopsPrevented` *and* still updates the LWW
register / counts a conflict, so a loop can never resurrect a stale
write. The application key now rides the envelope end to end
(`BusMessage.key`), so the mirror frame carries it and the destination
draws its own per-key sequence numbers for the mirrored write.

## Mirror traffic throttling (EB-172)

Per-mirror-rule traffic throttle, opt-in: `mirror(src, [{ srcPattern,
rename, throttle: { messagesPerSec, burst? } }])`. Each throttled rule
gets a token bucket clocked by the destination bus's injected clock —
the sustained mirror rate converges on `messagesPerSec`, with a burst up
to `burst` frames (defaults to one second of budget). Frames beyond the
budget are dropped *before* reaching this bus's admission pipeline:
they count in the new `mirroredThrottled` rule counter (visible in
`getStats().mirrors`) and are audited as `mirror_throttled` events
(`bus.getSubscriptionAudit()`), so a hot source topic cannot flood
cross-datacenter mirror bandwidth silently. The gate sits after loop
prevention and per-key LWW arbitration — frames that never reach
admission (loops, stale writes) consume neither throttle budget nor
mirror counters. Local delivery on both buses is unaffected, and with
no `throttle` set the rule is unlimited (the historical behavior). An
invalid throttle fails fast with `RangeError` at `mirror()` time.
Prometheus exposition carries the activity-gated per-rule series
`eventbus_mirror_throttled_total{src_pattern,dst_template}`.

## Live mirror throttle revision (EB-337)

A live rule's throttle can be revised without re-registering the
mirror: `dst.setMirrorThrottle(srcPattern, throttle | null)` revises
every live rule carrying that source pattern (each records its own
`mirror_throttle_revised` audit event,
`{ srcPattern, throttle: { messagesPerSec, burst } | null,
oldThrottle: { messagesPerSec, burst } | null }`).
`getStats().mirrors` and the handle's `rules()` report each rule's
current throttle (`throttle` is absent while a rule is unthrottled).
The new value reuses the construction-time validation
(`messagesPerSec` and `burst` positive finite numbers, `burst`
defaulting to one second of budget). A rule that already had a
throttle is retuned in place (`TokenBucket.retune`): tokens banked so
far are refilled at the old rate up to now and then capped at the new
burst — a lowered burst never banks more than the new burst, and a
raised burst does not refill the bucket to full. A rule that had no
throttle starts from a full bucket at the new budget. Passing `null`
clears the throttle: the bucket is dropped and frames pass straight
through. An unknown `srcPattern`, an illegal throttle value, and
`undefined` (only an explicit `null` clears) all throw `RangeError`
with every live throttle untouched, and a revision identical to a
rule's current throttle is a no-op with no audit. This is the mirror
side's counterpart to `setDeliveryShaping` (EB-266, which retunes a
subscriber's delivery-shaping bucket — same `retune` primitive, a
different owner): mirror-rule buckets govern the cross-instance
receive path, shaping buckets govern local delivery.

## Live mirror rule destination revision (EB-450)

A live rule's destination topic template can be revised without
re-registering the mirror: `dst.reviseMirrorRule(srcPattern,
{ rename }, actor?)` retargets every live rule carrying that source
pattern (each records its own `mirror_rule_revised` audit event,
`{ srcPattern, rename: string | null, oldRename: string | null }`,
template strings only — never message content). `rename: null`
clears the template back to the source topic verbatim.
`getStats().mirrors` and the handle's `rules()` report each rule's
current template (`dstTemplate`) immediately. The new template reuses
the construction-time validation (`resolveMirrorRule`): `$1`..`$n`
expand the pattern's wildcard captures, `$$` is a literal dollar, and
a reference to a capture the pattern does not produce throws at
revision time with the live template untouched. An unknown
`srcPattern`, a patch that is not an object or lacks a `rename`
field, and a revision identical to a rule's current template (a
no-op with no audit) all follow the `setMirrorThrottle` (EB-337)
conventions; the source pattern itself is the rule's identity and
never moves — changing the source is a different subscription
(`close()` + `mirror()`).

Two things make the revision safe to do live. First, the
destination-template function lives in a mutable holder on the
registration entry, and the subscription callback reads the holder —
never a captured `apply`. Swapping only the entry's field would have
left live traffic on the old template (the EB-445/WR-372 capture
trap, fixed the same way the EB-337 throttle holder was). Second,
the template is resolved when the mirror callback processes a frame:
the next frame takes the new destination, a frame already admitted
on this bus keeps the topic it was admitted with, and the per-rule
counters (`mirrored`, `loopsPrevented`, `mirroredThrottled`) and the
throttle bucket carry over untouched — retargeting is not a
re-registration, so no frame is lost in between and nothing resets.
Per-key LWW arbitration (EB-131) keys off the alias-resolved
destination topic, so after a retarget the same application key is
arbitrated at the new destination: a write the old destination
already recorded no longer suppresses the same key at the new one.

## Publish circuit breaker (EB-116)

`bus.setPublishCircuitBreaker(topic, opts?)` arms an opt-in publish-side
circuit breaker for one topic — a fail-fast for a topic whose consumers
are all down. Disabled by default: without a rule the topic keeps
exactly its old publish behavior (backward compatible).

```ts
bus.setPublishCircuitBreaker('orders.eu', {
  consecutiveShedPublishes: 5, // default
  halfOpenProbeIntervalMs: 1000, // default, bus clock
});
```

Semantics:

- **Trip condition.** The breaker opens when `consecutiveShedPublishes`
  publishes in a row each find *every* production subscriber of the
  topic degraded (health-probe auto-pause, EB-18) or shedding at the
  publish side (adaptive-throttle excursion, EB-14). A publish that finds
  at least one healthy subscriber resets the streak; a topic with no
  subscribers never trips.
- **Fast-fail, never silent.** While open, `publish` throws
  `CircuitBreakerOpenError` immediately instead of fanning the message
  out to subscribers that cannot consume it — a dropped message is never
  mistaken for a delivered one. The refusal is counted in
  `TopicStats.circuitBrokenMessages` / `BusStats.circuitBrokenMessages`
  (plus `circuitBreakerTrips` per open transition) and surfaced on
  `EventBusOptions.onAdmissionRejected` with reason `'circuit-breaker'`.
  Refusals are pre-admission: no sequence number is consumed.
- **Half-open probe.** After `halfOpenProbeIntervalMs`, one publish is
  admitted as a probe: it closes the breaker when it finds a healthy
  subscriber, and re-opens it (restarting the interval) when every
  subscriber is still degraded/shedding.
- **Observability.** `getStats().circuitBreakers` lists each armed
  breaker (`topic`, `state`, `rejectedMessages`);
  `bus.circuitBreakerState(topic)` reads one breaker's live state
  (`'closed'` | `'open'` | `'half-open'`, `undefined` when no rule is
  armed); `bus.clearPublishCircuitBreaker(topic)` disarms it. The
  Prometheus exposition carries
  `eventbus_circuit_broken_messages_total`,
  `eventbus_circuit_breaker_trips_total`,
  `eventbus_circuit_breakers_open`, and per-topic
  `eventbus_topic_circuit_broken_messages_total{topic}`.
- **Live threshold revision (EB-372).**
  `bus.revisePublishCircuitBreaker(topic, patch)` retunes an armed
  breaker's thresholds in place, without rebuilding it:
  `consecutiveShedPublishes` and/or `halfOpenProbeIntervalMs` move,
  fields left out keep their live values. Unlike re-arming with
  `setPublishCircuitBreaker` — which resets the breaker to `'closed'`
  and zeroes the streak and refusal count — a revision preserves the
  live state and counters verbatim: an open breaker stays open, is not
  re-timed, and no counter is zeroed, so shortening
  `halfOpenProbeIntervalMs` makes the next probe earlier against the
  original open time. The new thresholds apply to subsequent publish
  evaluation at once. Only an already-armed topic can be revised (an
  unarmed topic throws `RangeError`); an illegal merged value throws
  `RangeError` and leaves the live record untouched; a revision
  identical to the live thresholds is a no-op with no audit. Applied
  revisions are recorded in the subscription audit log as
  `publish_circuit_breaker_revised` (`{ topic, previous, current }`,
  each holding both thresholds), and a closed bus refuses the revision
  with `BusClosedError`. `bus.publishCircuitBreaker(topic)` returns the
  live snapshot — both thresholds plus `state`, `consecutiveBlocked`,
  and `rejectedMessages` — or `undefined` when no rule is armed
  (`getStats().circuitBreakers` rows carry no thresholds).
- **Bus-level default (EB-533).**
  `bus.setDefaultPublishCircuitBreaker(opts)` sets the trip thresholds
  unruled topics fall back to, fleet-wide with one call — `{}` installs
  the factory thresholds (5 publishes, 1000ms probe interval), `null`
  clears the default back to no protection. The precedence chain is
  explicit rule > bus default > no protection: a topic with its own
  rule is never touched by the default, and a topic with neither keeps
  exactly its pre-EB-116 behavior. The default never arms a topic by
  itself — a record materializes on demand, only when a publish finds
  every subscriber of the topic degraded/shedding, so a healthy topic
  never grows a record and never appears in
  `getStats().circuitBreakers`; `circuitBreakerState(topic)` still
  reports `undefined` for a default-covered topic that has never shed.
  A default revision live-retunes every already-materialized record's
  thresholds at once (state and counters preserved, exactly like
  EB-372), and clearing the default retires every materialized record
  at once — an open one stops fast-failing immediately — while explicit
  records survive. There is no per-topic opt-out while a default is
  installed: clearing a rule (or a materialized record) drops the topic
  back to default coverage on its next all-degraded publish. Revisions
  are recorded in the subscription audit log as
  `default_publish_circuit_breaker_revised`
  (`{ previous, circuitBreaker }`, both the resolved two-field
  thresholds, `null` when the default is unset); a revision identical
  to the current default audits nothing.

## Subscriber auto circuit breaker (EB-215)

`bus.setSubscriberBreaker(opts?)` arms an opt-in consumer-side circuit
breaker for the whole bus — consumer self-protection against a poisoned
handler. Disabled by default: without a rule every subscriber keeps
exactly its old delivery behavior (backward compatible).

```ts
bus.setSubscriberBreaker({
  maxConsecutiveFailures: 5, // default
  onTripped: (e) => alert(`${e.subscriberId}: ${e.consecutiveFailures} handler failures, paused`),
});
```

Semantics:

- **Trip condition.** While armed, every handler invocation outcome is
  counted per subscriber: a success resets the consecutive-failure
  streak to 0, a failure (a synchronous throw — caught and counted, it
  no longer escapes the drain while the breaker is armed — or a
  rejected returned promise) increments it. Reaching
  `maxConsecutiveFailures` auto-pauses the subscriber through
  `pauseSubscriber` (EB-113 semantics): the backlog stays queued under
  the normal backpressure policy, preserved, and a mid-drain trip
  requeues the unattempted messages in FIFO order.
- **Alert, never silent.** The trip is audited as `subscriber_paused`
  with reason `subscriber-breaker: N consecutive handler failures
  (EB-215)`, fires the `onTripped` callback once with the failure count
  and the preserved backlog size, and raises an ops alert of kind
  `'subscriber-breaker-tripped'` (subscriberId / pattern /
  consecutiveFailures / pendingMessages) when the ops outlet (EB-132)
  is enabled.
- **Manual recovery only.** The breaker never resumes on its own — a
  still-broken handler cannot flap the subscription.
  `bus.resumeSubscriber(subId)` clears the pause and resets the streak.
  An operator's manual pause is never fought: the breaker does not trip
  a subscriber that is already manually paused.
- **Observability.** `getStats().subscriberBreaker` reports
  `{ enabled, maxConsecutiveFailures, tripped: [{ subscriberId,
  pattern, consecutiveFailures, pendingMessages }] }`;
  `bus.clearSubscriberBreaker()` disarms the rule (already-tripped
  pauses stay paused — recovery is still a manual `resumeSubscriber`).
  Invalid options throw `RangeError` from `setSubscriberBreaker`;
  re-setting replaces the rule and resets every streak.
- **Live revision (EB-373).** `bus.reviseSubscriberBreaker(patch)`
  retunes the armed rule in place without resetting anything:
  `maxConsecutiveFailures` and `onTripped` are both optional (an
  omitted field keeps its live value; `onTripped: null` clears the
  callback), the merged rule is validated with the setter's exact
  rules (an illegal value throws `RangeError` and leaves the live
  rule, every streak, and the audit untouched), and a revision
  identical to the live rule is a no-op with no audit. Streaks and
  tripped flags are preserved verbatim — tightening below a live
  streak trips on the next failure, loosening never un-trips a
  subscriber, and a swapped callback fires on the next trip.
  Applied revisions are audited as `subscriber_breaker_revised`
  (`{ previous, current }`, each holding `maxConsecutiveFailures`
  and whether an `onTripped` callback is set); revising an unarmed
  bus throws `RangeError`, and a closed bus refuses the revision
  with `BusClosedError`. `bus.getSubscriberBreaker()` returns the
  live snapshot `{ maxConsecutiveFailures, tripped: [...] }` (same
  tripped shape as `getStats().subscriberBreaker`), or `undefined`
  when no rule is armed.

Orthogonal to `pauseSubscriber`/`resumeSubscriber` (EB-113, the manual
hold this drives automatically), to the publish circuit breaker
(EB-116, publish-side per topic — this is consume-side per
subscriber), to handler fault isolation (EB-197, per-subscriber opt-in
quarantine recovered via `resumeQuarantined` — the breaker is bus-level
and recovers via `resumeSubscriber`), and to bridge health (bridge
links vs subscriber handlers). (Real-time systems: consumer
self-protection.)

## Credit-based delivery flow control (EB-117)

`bus.grantCredits(subId, n)` gives one subscriber an explicit delivery
budget — subscriber-driven backpressure for push subscribers, orthogonal
to `deliveryShaping` (bus-paced rate smoothing, EB-21) and `pull()`
(consumer-driven long-polling, EB-111). Opt-in: a subscriber that never
receives a grant has unlimited credit and behaves exactly as before.

```ts
const sub = bus.subscribe('orders.eu', handle, {
  onCreditExhausted: (e) => alert(`${e.subscriberId} out of credit, ${e.pendingMessages} queued`),
});
bus.grantCredits(sub.id, 100); // returns the new balance (100)
```

Semantics:

- **One credit per delivery.** The bus delivers only while the balance
  is positive; each delivered message consumes 1. Batch deliveries
  (`SubscribeOptions.batch`) consume per message, like shaping's
  one-token-per-message take.
- **Exhaustion pauses, never drops.** At zero credit the drain holds
  the subscriber back — the backlog keeps accumulating under its normal
  backpressure policy — and `onCreditExhausted` fires once per episode
  (edge-triggered latch, `{ subscriberId, pattern, pendingMessages }`).
  Granting more credit re-arms the latch and schedules a flush, so the
  preserved backlog resumes automatically, in order.
- **Durable-log replay walks an independent budget.** Replayed messages
  never consume credit (they don't even count against the drain's
  credit bound), so a resume never wedges behind an exhausted
  subscriber — while FIFO order with live messages is preserved.
- **Validation.** `n` must be a positive integer (`RangeError`
  otherwise); unknown subscriber ids throw, matching
  `pauseSubscriber` / `resumeSubscriber`.

The exhaustion callback itself is live-revisable (EB-438, via
`setCreditExhaustedCallback(subId, cb | null)`): only a
credit-granted subscription can be retuned — a subscription that
never received a grant throws `RangeError` — and `null` clears it
back to pause-only reporting (the balance still hits zero, delivery
still pauses, the latch still sets, and granting credit still
re-arms it, just with no operator callback fired). The balance, the
latch, and the `grantCredits` semantics are untouched, so clearing
during an exhausted episode never re-arms the latch. A same-value
revision is a no-op with no audit, and every success is audited as
`credit_exhausted_callback_revised` (`{ hasCallback: <boolean>,
oldHasCallback: <boolean> }`). A throwing callback is swallowed, so
observation never breaks delivery. (Real-time systems: credit flow
control.)

`getStats().creditExhaustedSubscribers` counts live exhausted
subscriptions and the Prometheus exposition carries
`eventbus_credit_exhausted_subscribers`.

## Priority lanes (EB-122)

Every subscriber queue is split into three priority lanes — `urgent`,
`normal`, `bulk` — and the drain serves them in weighted round-robin
rotation. Opt-in: `publish` without a priority behaves exactly as before
(everything rides the normal lane, and a single occupied lane drains as a
plain FIFO, so the rotation is a no-op until you use a second lane).

```ts
const bus = new EventBus({
  priorityLanes: {
    weights: { urgent: 8, normal: 2, bulk: 1 }, // the default
    bulkStarvationRounds: 10,                  // the default
  },
});
bus.publish('alerts', page, { priority: 'urgent' });
bus.publish('events', click, { priority: 'bulk' }); // default is 'normal'
```

Semantics:

- **Where the lanes live.** Per subscriber queue, not per topic — the
  drain already runs per subscriber, so each subscriber's backlog is its
  own three-lane queue. Per-topic and global lane counters are aggregated
  in `getStats()`.
- **Weighted rotation.** Each drain pass serves up to `weights.urgent`
  urgent messages, then `weights.normal` normal, then `weights.bulk`
  bulk, and repeats while the drain budget (shaping, throttle, credits)
  allows. Weights must be positive integers; anything else throws
  `RangeError` at construction or per publish.
- **Bulk starvation protection.** If a drain round serves no bulk while
  bulk is waiting, a starvation counter increments; when it would reach
  `bulkStarvationRounds`, the next round force-interleaves one bulk
  message ahead of the rotation. The forced message still consumes drain
  budget — the guard reorders within the budget, it never exceeds it.
- **Live revision.** `setPriorityLanes({ weights?, bulkStarvationRounds? })`
  (EB-310) retunes the rotation live without restarting the bus: only the
  fields provided move, a partial `weights` object moves only the lanes it
  names, and an identical or empty revision is a no-op with no audit. The
  new values fan out to every in-flight subscriber queue and govern from
  the next drain round; a subscriber created after the revision builds its
  queue from the new tuning. A bulk starvation counter already counting
  keeps counting against the live threshold. Illegal values throw
  `RangeError` with the live tuning untouched. Audited as
  `priority_lanes_revised`.
- **Bus-level publish default.** `setDefaultPublishPriority(lane, actor = 'system')`
  (EB-513) decides the lane a new publish falls back to when it omits its
  own `priority` — `'urgent'` to lift every unlabelled publish fleet-wide
  with one call, `'bulk'` to press it down, `null` to clear the default
  back to `'normal'`. The chain is publish-explicit > bus default >
  `'normal'`; an explicit `'normal'` still beats a bus default of
  `'urgent'`, and an explicit `'bulk'` still beats `'urgent'`. A revision
  only affects publishes accepted after it — messages already queued keep
  the lane they were stamped with, and a delayed schedule keeps the lane
  stamped at schedule time. Bridge/cluster inbound frames and route
  forwards carry no lane and still land in `normal`; the default never
  crosses a bus. Setting the current effective default (including
  `'normal'` on a factory bus, or clearing an already-unset default) is
  a no-op with no audit. Illegal values throw `RangeError` with the live
  default untouched. Audited as `default_publish_priority_revised`
  (`{ previous, priority }`, `null` when the default is unset). There is
  no construction-time option and the default does not survive a restart.
  `getDefaultPublishPriority()` returns the live default (`undefined`
  before any revision).
- **FIFO within a lane; priority across lanes.** Ordering is preserved
  per lane, but an urgent message published later jumps ahead of an
  earlier bulk message. That is the documented trade-off; keep one
  priority per causal chain (e.g. same-key keyed messages) if cross-lane
  reordering would break the consumer.
- **Sequence numbers stay publish-order.** `seq` is assigned at admission,
  so it is monotonic per topic regardless of lane. A subscriber that
  watches `sequenceGaps` sees lane reordering as at-least-once
  redeliveries, never phantom gaps.
- **Backpressure is per lane, precedence-aware.** Under `drop-oldest`
  the victim lane is the lowest-precedence non-empty lane at or below
  the newcomer's precedence — a bulk newcomer never evicts an urgent
  message, and is refused outright when the queue holds only
  higher-precedence lanes (no churn). `drop-newest` refuses overflow
  regardless of lane. Byte budgets work the same way, on aggregate
  bytes. Urgent messages still drop when the policy says so; priority
  is not a backpressure bypass.
- **Metrics.** `TopicStats.lanes` and the top-level `BusStats.lanes`
  carry `{ queued, delivered, dropped }` × `{ urgent, normal, bulk }`.
  `queued` is the live backlog (`enqueued − delivered − dropped −
  expired` per lane); `unsubscribe` releases a subscriber's lane backlog
  from the gauges.
- **Durable log.** The lane persists on log lines (only non-normal lanes
  are written, so default traffic stays byte-identical) and is restored
  on replay; delayed messages keep their lane from schedule to fan-out.
- **Interactions.** Admission features run before the lane is consulted:
  rate-limit shed (EB-19) and schema validation (EB-20) can still reject
  the publish. Consumer-group assignment (EB-16) happens at fan-out, so
  the lane survives group routing. Shaping (EB-21), throttling (EB-14)
  and credits (EB-117) bound the drain budget that the rotation allocates
  within; the EB-117 replay bypass still flows even at zero budget. Keyed
  / causal gates run pre-queue. Routes, forwards, the bridge and cluster
  links re-admit messages into the normal lane. Pause buffers, barriers
  and shadow traffic keep their existing semantics (shadow drains never
  touch lane stats).

## Topic-level fair scheduling (EB-135)

`SubscribeOptions.topicFairness` opts a subscription into deficit
round-robin across the topics queued for it — instead of draining its
queue in plain FIFO order, the drain serves the queued topics in
weighted rotation. Opt-in: without it the drain behaves exactly as
before.

```ts
bus.subscribe('*', handler, {
  topicFairness: { weights: { hot: 1, cold: 3 } },
});
// drains one `hot` message for every three `cold` ones,
// interleaved at single-message granularity
```

Semantics:

- **Deficit round-robin, quantum = 1 message.** Each drain round walks
  the live backlog's topics in first-appearance order, credits every
  topic with its weight, and dequeues one message per unit of deficit —
  so the long-run service ratio matches the weight ratio, and each
  topic's own messages stay in publish order. A topic absent from
  `weights` drains at weight 1.
- **The scheduler only picks *which* messages the budget covers.** The
  drain budget is still the minimum of the delivery gates
  (`deliveryShaping`, `rateLimit`, `maxInflight`, `slowStart`, credits),
  exactly as for the plain drain — fairness composes orthogonally with
  all of them. The EB-117 replay bypass still flows freely, consuming
  neither budget nor deficit.
- **Deficits carry across rounds.** A topic that still holds messages
  keeps its leftover deficit for the next drain round; a topic that
  drained completely rejoins at zero. The per-(subscriber, topic)
  deficits are aggregated bus-wide in
  `getStats().topicFairness.deficits`.
- **Per-topic order is preserved.** Gap detection runs per topic, so
  fair reordering across topics never reads as a sequence gap.
- **Batch subscribers get single-topic batches.** With `batch`, each
  collection round resolves the round-robin winner (the queue head's
  topic — the group a DRR round always serves first) once and fills
  only from that topic in per-topic FIFO order, so a delivered batch
  never mixes topics. Across collections the head topic is served first;
  the weight ratio governs the plain (non-batch) drain at message
  granularity.
- **Validation.** Every weight must be a positive integer — anything
  else throws `RangeError` from `subscribe`. Cannot be combined with
  `shadow` (throws `RangeError`).
- **Metrics.** `getStats().topicFairness.scheduledByTopic` counts, per
  topic, the messages the fair scheduler dequeued ("scheduled", not
  "delivered"), and `src/metrics.ts` renders them as
  `eventbus_fair_scheduled_messages_total{topic}` — only for topics with
  at least one scheduled message.
- **Revisable after subscribe (EB-359, via
  `setTopicFairness(subId, opts | null)`).** Only a subscriber that
  already opted into `topicFairness` can be revised — there is no
  "revise a plain subscriber" path. The revision is a full replacement
  of the weights mapping: `true` takes all weights 1, an object takes
  its `weights` mapping (a topic absent from it still drains at weight
  1), and a field left out is unweighted, not carried over from the
  live mapping. The drain reads the new weights live, so the new ratio
  governs the very next flush round, while the per-topic deficit
  carryover and the scheduled counters are untouched — a weight change
  earns no historical credit and forfeits none already banked. `null`
  clears fairness back to plain FIFO order, discarding the deficits
  and counters with the state, and a later revision is refused until
  the subscriber opts in again at subscribe time. A revision with the
  same effective mapping (`true` equivalent to an all-1 mapping) is a
  no-op with no audit. It is fail-closed (an unknown subscriber, a
  subscriber that never opted in, a non-object / non-boolean value, an
  illegal weight, or `undefined` / `false` throws `RangeError` with the
  live weights, deficits, counters, and audit log untouched), and every
  success is audited as `topic_fairness_revised`
  (`{ topicFairness: { weights } | null, oldTopicFairness: { weights } }`,
  `null` for a clear). (Real-time systems: delivery governance.)
- **Bus-level default (EB-489, via
  `setDefaultTopicFairness(opts | null, actor = 'system')`).** The
  per-topic weights a new subscriber falls back to when it opts into
  `topicFairness` but omits a topic — the priority chain is
  subscriber-explicit > bus default > 1, so
  `setDefaultTopicFairness({ weights: { hot: 1, cold: 3 } })` drains
  every later opt-in subscriber one `hot` message per three `cold`
  ones unless it sets its own weights, `true` takes the whole default
  map, and `null` clears the default back to `true` meaning all
  weights 1. The default never enables fair scheduling: a subscriber
  that does not opt into `topicFairness` is untouched by it, and a
  revision never moves an already-subscribed subscriber's weights or
  deficit carryover. `setTopicFairness` keeps its own semantics — a
  revision still replaces the whole mapping, `null` still clears to
  plain FIFO without the default re-applying. Every success is audited
  as `default_topic_fairness_revised`
  (`{ previous, topicFairness }`, `null` when the default is unset).
  There is no construction-time option and the revision is live-only.

## Subscriber drain priority (EB-166)

`SubscribeOptions.deliveryPriority` reorders the flush loop's drain
visits by deficit round-robin weight — under contention (many backlogged
subscribers) a high-priority subscriber's handlers run earlier in the
round, which lowers end-to-end latency for the traffic you care about.
Opt-in: without it every subscriber drains in plain subscription order,
exactly as before.

```ts
bus.subscribe('alerts.**', pageDutyHandler, { deliveryPriority: 'high' });
bus.subscribe('metrics.**', warehouseHandler, { deliveryPriority: 'low' });
// each flush serves the paging handler before the warehouse handler
```

Semantics:

- **Weights.** `'low' | 'normal' | 'high'` map to weights 1 : 2 : 4, or
  pass a positive integer weight directly. Default `'normal'`.
  Anything else throws `RangeError` from `subscribe`.
- **Deficit round-robin over drain visits.** Each flush round credits
  every live subscriber with its weight, visits in deficit-descending
  order (stable by subscription order within a class), and debits each
  visited subscriber by its own weight. With one drain visit per
  subscriber per round this reduces to weight-priority order — higher
  weight first, ties by subscription order.
- **Priority reorders service; it never starves and never changes
  drain budgets.** Every subscriber is still visited every round — a
  low-priority subscriber is served later, not skipped. How much a
  visit drains is still governed solely by the delivery gates
  (`deliveryShaping`, `rateLimit`, `maxInflight`, `slowStart`, credits),
  so priority composes orthogonally with all of them.
- **Orthogonal to message lanes (EB-122).** Lanes decide *which message*
  a subscriber is served next (message-level priority);
  `deliveryPriority` decides *which subscriber* the flush loop serves
  next (subscriber-level priority).
- **Metrics.** `getStats().subscriberPriority.dispatches` counts drain
  visits per class (`low` / `normal` / `high` / `custom` — "scheduled",
  not "delivered": a visit whose subscriber was paused still counts),
  and `src/metrics.ts` renders
  `eventbus_subscriber_priority_dispatch_total{class}` — only when a
  non-default class has at least one dispatch, so buses without drain
  priorities render byte-identical exposition to before.
- **Revisable after subscribe (EB-272, via
  `setDeliveryPriority(subId, priority | null)`).** Every subscriber
  carries a resolved priority (default `'normal'` / weight 2), so any
  live subscriber can be revised — there is no "only if already set"
  gate. The drain reads the live weight, so the new weight orders the
  very next flush round, while the DRR deficit carryover is untouched
  (a weight change earns no historical credit) and no drain budget
  moves. `null` restores the default. A revision with the current
  weight *and* label is a no-op with no audit; a label-only change at
  the same weight (say `'normal'` to a custom weight of 2) is audited,
  because the observability class moves even though the order does
  not. The revision moves the non-default count with the weight
  across the default boundary (weight 2, whatever the label says) —
  otherwise the fast path (plain subscription order while the count
  is zero) would silently ignore a revised weight. It is fail-closed
  (an unknown subscriber, an illegal priority, or `undefined` throws
  `RangeError` with the live weight, label, count, and audit log
  untouched), and every success is audited as
  `delivery_priority_revised` (`{ deliveryPriority: { weight, label },
  oldDeliveryPriority: { weight, label } }`, with a `null` restore
  recorded as the default). (Real-time systems: delivery governance.)
- **Bus-level default (EB-490, via
  `setDefaultDeliveryPriority(priority | null, actor = 'system')`).**
  The drain priority new subscribers fall back to when they pass no
  `deliveryPriority` of their own — the priority chain is
  subscriber-explicit > bus default > `'normal'`, so
  `setDefaultDeliveryPriority('high')` serves every later plain
  subscriber before the `'normal'` ones unless it sets its own
  priority, a positive integer installs a custom weight, and `null`
  clears the default back to the documented `'normal'`. This is the
  one bus default with a factory value: a bus that never installed a
  default already drains new plain subscribers at `'normal'`, so
  installing `'normal'` changes nothing observable. A revision never
  moves an already-subscribed subscriber's weight or deficit
  carryover. `setDeliveryPriority` keeps its own semantics — a
  revision still takes the live weight for a label-only change, and
  `null` still restores the documented default without the bus
  default re-applying. Every success is audited as
  `default_delivery_priority_revised`
  (`{ previous, deliveryPriority }`, `null` when the default is
  unset). There is no construction-time option and the revision is
  live-only.

## Multi-pattern aggregate subscriptions (EB-137)

`subscribe` accepts an array of topic patterns for a single subscriber
handle with OR semantics — one subscription matching when ANY of its
patterns matches:

```ts
const sub = bus.subscribe(['orders.*', 'payments.**'], handler);
// delivers orders.created AND payments.eu.settled through one queue
```

Semantics:

- **One subscriber, not N.** A single shared queue, backpressure tier
  and dedup window across all patterns; a message matching several
  patterns is still delivered exactly once; one `unsubscribe` tears the
  whole aggregate down.
- **Validation.** The array must be non-empty and hold only non-empty
  pattern strings (duplicates are dropped) — anything else throws
  `TypeError`/`RangeError` before anything registers. Each pattern is
  compiled through the usual `compilePattern` path, so wildcard semantics
  are identical to single-pattern subscribes.
- **Not the EB-70 composite.** The composite (`SubscribeOptions.patterns`)
  is include/exclude layering with an all/any mode; the aggregate is
  several independent patterns sharing one subscriber — no exclude, no
  mode. The two features coexist and stay distinct.
- **Per-pattern stats.** Every pattern keeps its own
  `getStats().subscribersByPattern` entry and its own prefix-index
  bucket (the no-miss invariant holds per pattern);
  `getStats().multiPatternSubscriptions` counts live aggregates once
  each.
- **Per-pattern ACL.** Broker ACL (EB-41) is evaluated per pattern — any
  single deny rejects the whole call with `AclDeniedError` and registers
  nothing.
- **Group subscribe rejects arrays.** `subscribeToGroup` throws
  `TypeError` for an array: consumer-group watermark and partition
  semantics (EB-16) are defined per single pattern.
- **Pass-through unchanged.** `traceparent`/`key`/`messageId`/TTL
  deadlines ride the publish path exactly as for single-pattern
  subscribes; `updateSubscriptionPattern` refuses aggregates
  (`RangeError`); migration snapshots carry `patterns` so
  `exportSubscription`/`importSubscription` rebuild the aggregate.
- **Revisable after subscribe (EB-286, via
  `updateSubscriptionMultiPatterns(subId, patterns)`):** a
  multi-pattern subscription's whole pattern set can be swapped
  without re-subscribing — the mirror of EB-74 for aggregates, and
  it refuses the mirror image (a single-pattern subscription throws
  `RangeError` and must use `updateSubscriptionPattern`; an unknown
  `subId` returns `false`). The array must be non-empty, string-only,
  non-empty and duplicate-free (unlike `subscribe`'s silent dedup, a
  duplicate here is a caller error), every pattern resolves through
  the subscribe registration path (namespace re-translation, compiled
  matcher, prefix-index key) and passes the per-pattern broker ACL,
  all before anything mutates — so a failed call leaves the old set,
  its counts, its cache entries and its index buckets untouched. A
  set-equal revision in any order is a no-op with no audit; otherwise
  only the pattern set, the union matcher and the index ledgers move
  (retained patterns keep count, cache entry and bucket), the queue,
  ACK state, lease and idle timers, health probe and sequence
  baselines survive untouched, and the new set governs from the next
  delivery match. Every success is audited as
  `multi_patterns_revised` (`{ patterns: <new set>, oldPatterns:
  <old set> }`). (Real-time systems: subscription governance.)

## Subscription filter expressions (EB-123)

`SubscribeOptions.filterExpr` attaches a declarative, compile-time-checked
predicate to a subscription — a content filter you can write as data
instead of code:

```ts
const sub = bus.subscribe('market.**', handle, {
  filterExpr: `type == "trade" && price > 100 && exists(user.id) && symbol =~ /^BTC/`,
});
```

The expression is compiled once at subscribe time by the zero-dependency
parser in `src/filterexpr.ts` (hand-written tokenizer + recursive-descent
parser — no `eval`, no `Function` constructor). An illegal expression
(syntax error, unknown operator, invalid regex) throws `RangeError` from
`subscribe`, before anything registers.

### Syntax

| Class | Operators | Examples |
|---|---|---|
| Equality | `==`, `!=` | `type == "trade"`, `retries != 3` |
| Range | `>`, `>=`, `<`, `<=` | `price > 100`, `price <= 500` |
| Existence | `exists(path)` or `path exists` | `exists(user.id)`, `user.id exists` |
| Regex | `=~` with a `/re/flags` literal | `symbol =~ /^BTC/`, `sym =~ /^btc/i` |

- **Composition:** `&&`, `||`, prefix `!`, and parentheses:
  `a == 1 && (b == 2 || !c == 3)`.
- **Paths:** dotted field paths with array indexes — `user.id`,
  `legs[0].amount`.
- **Literals:** single/double-quoted strings (with escapes), numbers
  (`-5`, `1.5e2`), `true`, `false`, `null`.

### Evaluation semantics

- **Never throws.** A missing field, a type mismatch, or a non-object
  payload simply fails the predicate — a filter expression can never
  take down a publish call (unlike a throwing `filter` predicate, which
  propagates by design).
- **Missing is not a value.** A missing field never equals a literal —
  not even `null` (`x == null` is false when `x` is absent, `x != null`
  is true); only `exists(x)` observes absence.
- **Range** compares numbers numerically and strings lexicographically;
  mixed or non-comparable types never match (no coercion).
- **Regex** requires the field to be a string; the pattern is validated
  by the RegExp engine at compile time.

### Pipeline position and interactions

Evaluated at fan-out, **after** the `filter` predicate and **before**
composite patterns — `filter` and `filterExpr` compose with AND (both
must accept). A rejected message:

- is never queued — no backpressure budget, no throttle token, no
  sequence gap (the per-topic baseline advances over it, exactly like a
  `filter` rejection);
- **consumes no delivery credit** — credit (EB-117) is spent per message
  at drain time, and a filtered message never reaches the drain, so
  filtering can never trip `onCreditExhausted` or starve real deliveries;
- **creates no ack obligation** — ack tracking starts at delivery, which
  never happens, so reliable subscriptions see no pending delivery, no
  redelivery timer, and no timeout for filtered messages;
- counts into `getStats().filteredMessages` (global + per-topic), like
  `filter` rejections.

Applies uniformly to live fan-out, durable-log replay
(`resumeFromSeq` / `resumeFromTime`), the retained snapshot, and shadow
mirrors (uncounted there, like `filter`). Like `filter`, it is a string
and therefore survives subscription migration snapshots; unlike
`filter`, it needs no code on the receiving side.

The code predicate `filter` itself is revisable after subscribe (EB-265,
via `setFilter(subId, predicate | null)`): a filtered subscriber's
predicate can be replaced without re-subscribing — the fan-out paths
read it live, so the next message is judged by the new predicate, and
durable replay reads it per record, so a revision during a throttled
replay pause judges the records still to come. Only the predicate
moves: already-queued messages keep the admission they received under
the old predicate, and backpressure state is untouched. `null` clears
the predicate back to unfiltered delivery. It is fail-closed (an
unknown subscriber, a subscriber that never opted into a filter, a
non-function predicate, or `undefined` throws `RangeError` with the live
predicate and the audit log untouched; only `null` clears, and a
revision after a clear is refused until the subscriber opts in again
at subscribe time), and every success is audited as `filter_revised`
(`{ filter: 'set' | null, oldFilter: 'set' }` — the predicate is a
function, so only its set/cleared state is recorded, never its source).
(Real-time systems: subscription governance.)

The expression itself is revisable the same way (EB-287, via
`setFilterExpr(subId, expr | null)`): a subscription that opted into
`filterExpr` at subscribe time can swap its expression without
re-subscribing — live, durable replay (read per record, so a revision
during a throttled replay pause judges the records still to come),
retained snapshot, and shadow paths all read the live compiled
expression, so the next fan-out is judged by the new expression and
already-queued messages keep their original admission. The new
expression is compiled through the subscribe path before anything
mutates (a non-string throws `TypeError`, an illegal expression throws
`RangeError`, and the live expression is untouched on failure). Only
the expression moves; the `filter` predicate is untouched. `null`
clears back to unfiltered delivery, and a revision after a clear is
refused until the subscriber opts in again at subscribe time. A
revision whose source string equals the current expression is a no-op
with no audit. Every success is audited as `filter_expr_revised`
(`{ filterExpr: <new source> | null, oldFilterExpr: <old source> }` —
the expression is data, so both sources are recorded verbatim).
(Real-time systems: subscription governance.)

## Recurring publishes (cron) (EB-124)

`bus.scheduleRecurring(topic, payloadFactory, cronExpr, opts?)` registers a
cron-driven recurring publish: on every trigger of `cronExpr` the bus calls
`payloadFactory()` and publishes its return value to `topic` through the
normal publish pipeline — admission, schema validation, rate limiting, TTL —
exactly as if `publish` had been called at that moment. Returns a
`{ id, cancel() }` handle (`cancel()` is idempotent).

```ts
const job = bus.scheduleRecurring(
  'ops.heartbeat',
  () => ({ at: Date.now(), status: 'ok' }),
  '*/30 * * * *', // every 30 minutes
  { publisherId: 'cron-agent' },
);
// ... later:
job.cancel();
```

The expression language is five fields — `minute hour day-of-month month
day-of-week` — evaluated in **UTC**, parsed by the zero-dependency parser in
`src/cronparse.ts` (also exported as `parseCronExpression` /
`nextCronOccurrence` for reuse):

- `*`, `*/n`, `n`, `n-m`, `n-m/s`, comma lists, and `n/s` (= `n-max/s`);
- month and weekday names (`JAN`–`DEC`, `SUN`–`SAT`), case-insensitive;
  day-of-week accepts `0`–`7` with `7` meaning Sunday;
- `L` / `W` / `#` extensions: `L` (last day of month; in day-of-week: last
  Saturday), `L-n` (n days before month end), `LW` (last weekday of month),
  `15W` (weekday nearest the 15th), `5L` (last Friday of month), `MON#3`
  (third Monday of month).

Day matching is classic cron: both day fields restricted → either may match;
exactly one restricted → it decides; neither → every day. Parsing is
fail-fast — `scheduleRecurring` throws `RangeError` for any malformed
expression (wrong field count, out-of-range value, reversed range, bad
`L`/`W`/`#` form, or an expression that can never fire such as February 30)
and for an invalid topic, with zero side effects: no job, no timer, no log
record. A non-function factory throws `TypeError`.

Trigger semantics:

- The factory is called fresh on every trigger. A throwing factory skips the
  trigger and counts it (`errorCount`) — the schedule never dies.
- A trigger rejected by admission (schema, rate limit, TTL, ACL…) follows
  normal admission semantics — counted, not published — and the job keeps
  its cadence. A throwing schema validator is caught and counted like a
  factory throw, so one bad trigger cannot kill the timer chain.
- **No catch-up**: a job that falls behind fires exactly once per sweep,
  then recomputes its next trigger strictly after now — missed occurrences
  are skipped, never replayed in a burst (no restart storm).
- TTL is stamped at fire time (each trigger is a fresh publish); topic
  aliases resolve at fire time too.

Durability is opt-in via `EventBusOptions.durableLogDir`: scheduling writes
a seq-0 schedule record (`recurringJobId` + `cronExpr`), every trigger
writes a seq-0 trigger record (audit trail), and `cancel()` writes a seq-0
tombstone — the EB-24 convention, invisible to replay. Restart recovery:
a tombstoned job is never rebuilt; a schedule record without a tombstone
becomes a **dormant** entry in `getStats().recurringJobs` (its next trigger
recomputed from now) — the payload factory is in-process state and cannot
be restored, so no live timer is rebuilt and nothing is re-recorded. The
application re-registers its jobs on startup (as it does its subscriptions);
re-registering the same (topic, cron) supersedes the dormant entry so
dormant generations do not accumulate.

`getStats().recurringJobs` reports `{ active, jobs: [{ id, topic, cron,
nextTriggerMs, triggerCount, errorCount, paused?, dormant? }] }`. The shared
wake-up timer is unref'd (a pending job never keeps the process alive), and
due sweeps also run at the start of every flush, so advancing an injected
clock past a trigger time and then publishing anything fires
deterministically in tests.

By-id operations (EB-371) for callers that hold only the id, not the
handle — ops tooling, embedded hosts:

- `bus.cancelRecurringJob(id)` cancels a live job by id and returns
  `true`; an unknown, already-cancelled, or dormant id returns `false`
  and never throws. A successful cancel stops the timer, writes the
  seq-0 tombstone, and audits `recurring_job_cancelled` (`{ id, topic,
  cron }`).
- `bus.reviseRecurringJob(id, patch)` revises a live job in place and
  returns its current `RecurringJobInfo`: `patch.cronExpr` is re-parsed
  fail-fast (an illegal expression throws `RangeError` and leaves the
  job untouched), the next trigger is recomputed from the revision
  moment, the job is re-ordered in the trigger heap and the timer
  re-armed; `patch.payloadFactory` replaces the factory for later
  triggers. The id, topic, `triggerCount`/`errorCount` history, and
  static publish attributes are unchanged. A revision identical to the
  live job is a no-op with no audit; an applied revision writes a fresh
  seq-0 schedule record (no tombstone — a revision is not a cancel) and
  audits `recurring_job_revised` (`{ id, previous_cron, cron }`). Only
  live jobs can be revised: an unknown id or a dormant entry throws
  `RangeError`, and a closed bus refuses with `BusClosedError`.
- `bus.setRecurringJobPaused(id, paused)` (EB-461) pauses or resumes a
  live job without cancelling it: a paused job stays in the map and the
  heap, the sweep skips it without firing or advancing `nextTriggerMs`,
  and a paused heap-top never starves the live jobs behind it; the
  shared timer is re-armed past it, so a paused job never spins the
  timer. Resuming recomputes `nextTriggerMs` from the resume moment —
  triggers missed during the pause are skipped, never backfilled. The
  id, topic, cron, factory, and `triggerCount`/`errorCount` history are
  unchanged, the stats row carries `paused: true` while paused, and
  `active` counts only live, unpaused jobs. An unknown, cancelled, or
  dormant id, or a non-boolean `paused`, throws `RangeError`; setting
  the current state is a no-op with no audit. Pauses and resumes audit
  `recurring_job_paused` / `recurring_job_resumed` (`{ id, topic, cron
  }`); pausing writes no durable-log record (pure live state), and a
  paused job can still be cancelled.

## Topic lifecycle management (EB-126)

`bus.createTopic(name, opts)` provisions a topic — one call that registers
the topic in the lifecycle registry and atomically applies a policy bundle
through the existing per-topic configuration APIs, keyed by the exact
(concrete, namespace-resolved) topic name:

```ts
bus.createTopic('orders.eu', {
  metadata: { owner: 'payments-svc', tags: ['payments'] },
  ttlMs: 60_000, // → setTopicTtl
  compression: { thresholdBytes: 1024 }, // → setTopicCompression
  signing: { keys: [{ kid: 'k1', secret: '…' }] }, // → setTopicSigningKey
  retention: { maxAgeMs: 86_400_000 }, // → setDurableLogMaxAgeMs (bus-global!)
});
```

Every option is validated before the first policy lands — a bad bundle
throws `RangeError` with zero side effects. Re-provisioning a live topic
updates its policies (returns `{ created: false }`); a topic deleted
earlier re-provisions fresh (`{ created: true }`) and admits publishes
again. This registry is independent of the advisory EB-77 catalog:
`createTopic` neither requires nor performs `registerTopic`.

One honest deviation: **retention is bus-global by default** in this codebase (EB-85
`setDurableLogMaxAgeMs`, EB-119 `durableLogMaxBytesPerTopic`) — `createTopic`
applies no per-topic retention rule of its own. `retention.maxAgeMs` therefore
moves the shared durable-log age bound for every topic, exactly like
calling `setDurableLogMaxAgeMs` yourself (same validation, same audit
trail). Pass it only when you mean it. To give one topic its own age
bound instead, use `setTopicDurableLogMaxAgeMs(topic, ms, actor?)`
(EB-388): the topic compacts under its override from its next compact,
`undefined` clears it back to the live global value, and an overridden
topic no longer follows later global moves until cleared — the override
is live-only and a restart clears it.

`bus.deleteTopic(name, { purge })` tears the topic down and leaves a
tombstone:

- **Wildcard subscriptions die with the topic.** Any subscription whose
  pattern contains `*` and whose compiled matcher still hits the topic is
  removed through the normal unsubscribe path (queues, timers, indexes
  disposed; `unsubscribe` audited). For consumer-group members that path
  performs the group leave and fires the **real** `onRebalance`
  (`GroupRebalanceEvent`, trigger `'leave'`) — the membership hook's
  actual scope. Plain wildcard subscriptions get the audit event, not a
  fabricated group event: there is no generic topic-level rebalance hook
  in this codebase. Exact-topic subscriptions are deliberately left
  alone — they idle, and on a soft delete their replay still works.
- **Future publishes are refused.** The tombstone is an admission gate in
  `fanOut` (also `previewPublish` and `publishAtomic`): publishes to a
  deleted topic are rejected with reason `'alias-retired'` — the
  vocabulary's only "this name is retired from service" item, with its
  zero-side-effect contract (no sequence number, no durable-log write,
  no rate-limit budget). The gate is named `'topic-lifecycle'` in
  `previewPublish` so the verdict stays attributable. The retired-alias
  machinery itself is *not* reused: it is TTL-driven on alias links with
  a migration target, while deletion has no successor.
- **`purge: true` destroys durable history**: the live `<topic>.log`
  file, archived segments and their checksum sidecars, the topic's
  archive-index and segment-chain lines, the registered compression
  dictionary (only when no other rule references its id), and every
  sequence counter (`lastSeqs`, per-partition seqs, the bus's `topicSeq`)
  — a re-provisioned topic numbers from 1 again. Without purge the
  history is kept and stays replayable (`resumeFromSeq`,
  `resumeFromTime`), including the retained message.
- Pending delayed schedules and recurring jobs targeting the topic are
  cancelled (a timer firing into a tombstoned topic would only burn
  rejection counts); exact-name policy rules are removed (pattern keys
  may still match other topics).

Not purged, by design: the advisory EB-77 catalog, topic aliases/routes,
committed consumer offsets and dedup journals (consumer/producer identity
state, not topic data), cumulative `TopicStats`, and cross-topic key
sequence cursors. Dictionaries and encryption keys live in memory in this
codebase — there are no per-topic dictionary/key files; the sealed log
lines die with the `.log` file.

Names: empty strings, non-strings, and anything containing `*` throw
`RangeError` — lifecycle manages concrete topics only. Both calls take an
`actor` (default `'system'`) and are audited as `topic_created` /
`topic_deleted` in the subscription lifecycle audit log. Deleting an
unknown topic is a no-op returning `{ deleted: false }`; a soft-deleted
topic deleted again with `purge: true` purges the retained history then.

## Topic rename (EB-142)

`renameTopic(oldTopic, newTopic)` (`src/bus.ts`) moves a topic's entire
runtime state to a new concrete name, synchronously and atomically:

```ts
bus.subscribe('market.btc', handler);
bus.publish('market.btc', tick); // seq 1..3
const r = bus.renameTopic('market.btc', 'market.btc.v2');
// r.subscribersRewritten === 1, r.seqContinuedFrom === 3
bus.publish('market.btc.v2', tick); // seq 4 — numbering never restarts
```

What moves with the topic:

- **Sequence counters** — per-topic (and per-partition) seq numbering
  continues; subscribers observe no gap.
- **Exact-name policy rules** — TTL, retained, partitions, rate limits,
  subscriber caps, schemas, size caps, redaction, lateness, pause rules,
  signing keys, compression rules. Pattern keys are left alone (they may
  match other topics).
- **Subscriptions on the exact old topic** — rewritten via
  `updateSubscriptionPattern`, so queues, ACK state, leases and
  consumer-group membership survive. Wildcard subscriptions are not
  touched; multi-pattern subscriptions (EB-137) get the matching entry
  rewritten in place.
- **Pending delayed schedules and recurring jobs** — retargeted, never
  dropped or re-timed.
- **Consumer checkpoints** — the bus's in-memory offsets, the pluggable
  `OffsetStore` (when it implements the optional `renameTopic` hook),
  and the durable offset journal.
- **The durable log** — the live `<topic>.log` file moves with every
  record's topic field rewritten; archived segments are re-written and
  their checksum chain re-hashed so archived replay stays verifiable;
  archive-index, segment-chain manifest, offset and dedup journals follow.
- **Topic stats and the lifecycle record** (provisioning or tombstone).

The call is audited as `topic_renamed` (queryable via
`getSubscriptionAudit({ action: 'topic_renamed' })`).

Rules: only concrete topics can be renamed — a pattern (anything
containing `*`), an unknown old name, an already-used new name, and
namespaced (`/`-containing) names throw `RangeError`. During the
synchronous call, publishes to either name fail fast with
`TopicRenameInProgressError` (a re-entrant publish from e.g. a rebalance
callback cannot land on a half-moved topic). After the rename the old
name is free again — publishing to it starts a fresh topic.

## Topic fork (EB-224)

`forkTopic(sourceTopic, targetTopic, { fromSeq, fromTime, keyedLatest })`
(`src/bus.ts`, `DurableTopicLog.forkTopic` in `src/durablelog.ts`)
copies a topic's live history into a brand-new topic, once, and then
the two topics evolve independently — no alias, no ongoing sync, no
shared sequence space. The blue-green / topic-evolution primitive:
fork the live topic, point new consumers at the fork, and retire the
source when ready.

```ts
bus.publish('market.btc', tick); // seq 1..3
const r = bus.forkTopic('market.btc', 'market.btc.v2');
// r.copied === 3, r.targetLastSeq === 3, r.sourceLastSeq === 3
bus.publish('market.btc.v2', tick); // seq 4 on the fork, in its own space
bus.publish('market.btc', tick); // seq 4 on the source, unaffected
```

What the fork copies, and what it does not:

- **Live message records only** (`seq >= 1`), re-seqed from 1 per
  partition in source seq order, so the fork reads as a topic that
  was always the fork. The source topic is untouched — its seq
  counters, files and indexes do not move.
- **Filters compose**: `fromSeq` is an exclusive lower bound on the
  source seq, `fromTime` an exclusive lower bound on the publish
  timestamp, `keyedLatest` keeps only the latest record per key
  (keyless records always copy). All three are explicit — the
  fork's contents never depend on the log's key-compaction setting.
- **Message metadata travels** (payload, headers, messageId,
  publisherId, eventTime, partition, lane, key and keySeq, causal
  clock, expiry deadline). `keySeq` is preserved, not renumbered:
  it is global per key across topics, and the bus cursor already
  covers the source's range.
- **Signatures do not travel**: `signature` / `publisherSignature`
  bind (topic, seq, wire bytes), and a re-seqed copy under a new
  topic is a different signed statement. Forked records are
  unsigned, and a verifier on the fork sees exactly that.
- **Not copied**: seq-0 runtime state (delayed-delivery schedules,
  retained messages, pause buffers, recurring jobs, key-TTL
  tombstones — a fork that resurrected another topic's pending
  timers would double-fire them), archived (rotated) segments
  (cold history stays replayable on the source), subscribers,
  rules, or retained state. The target starts with no subscribers
  and no rules: its TTL, schema, rate-limit and compression rules
  are whatever the caller configures afterwards, so the fork's
  future is governed by its own rules, never the source's.

Fail-closed: an unknown source, a source with no durable log, an
already-used target, a same-name fork, a namespaced name, or an
invalid option all throw `RangeError` before any copy; a failed
append mid-copy purges the partial target, so a fork is all copied
records or no fork. The call provisions the target's lifecycle
record, seeds its sequence counters from the forked log (so the
next publish continues the fork's numbering), and is audited as
`topic_forked` with the fork source in the detail — the fork's
provenance record (queryable via
`getSubscriptionAudit({ action: 'topic_forked' })`). Orthogonal to
the EB-44 migration alias (continuous routing/dual-write, not a
copy), to seek (EB-130, a subscriber position, not a topic copy),
and to mirror (cross-bus replication, not a local fork). (Real-time
systems: blue-green migration / topic evolution.)

## Topic merge (EB-226)

`mergeTopics(sourceA, sourceB, targetTopic)` (`src/bus.ts`,
`DurableTopicLog.mergeTopics` in `src/durablelog.ts`) unions two
topics' live histories into a brand-new topic, once, and then
retires both sources — the multi-to-one counterpart of the EB-224
fork, not a variant of it: a fork copies one history and leaves
the source live; a merge unions two histories and tombstones both
sources. The region-consolidation / shard-combining primitive:
merge the regional topics, point consumers at the union, and never
worry about a stale regional name accepting writes again.

```ts
bus.publish('orders.eu', order); // seq 1..2
bus.publish('orders.us', order); // seq 1..2
const r = bus.mergeTopics('orders.eu', 'orders.us', 'orders.all');
// r.copied === 4, r.targetLastSeq === 4, r.sourceLastSeqs === [2, 2]
bus.publish('orders.all', order); // seq 5 on the union, in its own space
bus.publish('orders.eu', order); // refused: 0 delivered, 'alias-retired'
```

What the merge copies, and what it does not:

- **Live message records only** (`seq >= 1`) from both sources,
  re-seqed from 1 per partition in merged publish-timestamp order
  (ties break toward the first source, so neither source's
  internal order ever inverts), so the union reads as a topic
  that was always the union. Message metadata travels like the
  fork's; signatures do not travel, for the same reason.
- **No filter options**: a merge is a whole-history union, and a
  filtered merge would silently drop one source's tail. Seq-0
  runtime state, archived segments, subscribers, rules and
  retained state are not copied, like the fork.
- **The sources are retired, not deleted**: each source keeps its
  durable history replayable but carries a deletion tombstone
  afterwards, so new publishes to a source are refused with
  `'alias-retired'` (the EB-126 publish gate) — merged-away names
  are read-only, never silently writable. Subscribers are never
  moved to the union: a merge that silently moved consumers would
  change delivery without anyone subscribing.

Fail-closed: unknown sources, sources with no durable log, an
already-used target, duplicate names, or a target equal to a
source all throw `RangeError` before any copy; a failed append
mid-copy purges the partial target. The call provisions the
target's lifecycle record, seeds its sequence counters from the
merged log (so the next publish continues the union's numbering),
and is audited as `topics_merged` with `mergeSources` in the
detail — the merge's provenance record (queryable via
`getSubscriptionAudit({ action: 'topics_merged' })`). Orthogonal
to the EB-224 fork (one history, source stays live), to
`renameTopic` (EB-142, one history under a new name), to the
EB-44 migration alias (ongoing dual routing, both names live),
and to EB-90's in-topic partitions (this is topic-level, not
partition-level). (Real-time systems: topic governance.)

## Topic split (EB-227)

`splitTopic(sourceTopic, predicate, targetA, targetB)` (`src/bus.ts`,
`DurableTopicLog.splitTopics` in `src/durablelog.ts`) partitions one
topic's live history into two brand-new topics by a single
predicate — matches to the first target, the rest to the second —
once, and then retires the source. The one-to-two counterpart of
the EB-226 merge, not a variant of it: a merge unions two
histories and retires both sources; a split partitions one history
and retires its one source. The stream-partitioning primitive:
split a mixed topic by severity, region, or tenant, point consumers
at the two clean topics, and never worry about the mixed name
accepting writes again.

```ts
bus.publish('events', { level: 'error', msg: 'e1' }); // seq 1..2
bus.publish('events', { level: 'info', msg: 'i1' });
const r = bus.splitTopic('events', (r) => r.payload.level === 'error', 'events.err', 'events.ok');
// r.copiedA === 1, r.copiedB === 1, r.copied === 2
bus.publish('events.err', err); // seq 2 on the error split, in its own space
bus.publish('events.ok', info); // seq 2 on the ok split, in its own space
bus.publish('events', x); // refused: 0 delivered, 'alias-retired'
```

What the split copies, and what it does not:

- **Every live message exactly once** (`seq >= 1`): the single
  predicate is total — a record goes to A or to B, never both and
  never neither — so the split is lossless and disjoint by
  construction, with no filter that could silently drop a tail.
  Each target is re-seqed from 1 per partition in source seq
  order, so each target reads as a topic that was always that
  target. Message metadata travels like the fork's; signatures do
  not travel, for the same reason.
- **Provenance on the record**: every copied record is stamped
  `splitSource` with the source topic, so either target's history
  carries its origin without consulting the audit log. Seq-0
  runtime state, archived segments, subscribers, rules and
  retained state are not copied, like the fork.
- **The source is retired, not deleted**: it keeps its durable
  history replayable but carries a deletion tombstone afterwards,
  so new publishes to it are refused with `'alias-retired'` (the
  EB-126 publish gate) — split-away names are read-only, never
  silently writable. Subscribers are never moved: a split that
  silently moved consumers would change delivery without anyone
  subscribing. The predicate receives the full log record, so a
  split criterion may judge metadata (key, timestamp, headers) as
  well as payload content.

Fail-closed: an unknown source, an already-retired source, a
source with no durable log, already-used targets, duplicate
names, or a non-function predicate all throw `RangeError` before
any copy; the predicate runs over the whole history before the
first append, so a throwing predicate leaves both targets
untouched, and a failed append mid-copy purges both partial
targets. The call provisions both targets' lifecycle records,
seeds both targets' sequence counters from the split logs (so
each target's next publish continues its own numbering), and is
audited as `topics_split` with `splitSource` in the detail — the
split's provenance record (queryable via
`getSubscriptionAudit({ action: 'topics_split' })`). Orthogonal
to the EB-224 fork (one history copied whole, source stays live),
to the EB-226 merge (two histories into one), to `renameTopic`
(EB-142, one history under a new name), to the EB-44 migration
alias (ongoing dual routing, both names live), and to EB-90's
in-topic partitions (this is topic-level, not partition-level).
(Real-time systems: topic governance.)

## Topic data export/import (EB-228)

`exportTopicData(topic)` / `importTopicData(targetTopic, records)`
(`src/bus.ts`, `src/topic-data-export.ts`) move a topic's history
as portable JSONL — the migration primitive: export one bus's
topic to a file or an object store, import it into a brand-new
topic on another bus, another environment, or under a new name,
with no live connection between the two. The history moves;
neither bus stays up for the other.

```ts
bus.publish('orders', order); // seq 1..3
const jsonl = bus.exportTopicData('orders');
// {"seq":1,"payload":{...},"timestamp":1730000001000}
// {"seq":2,"payload":{...},"key":"eu","timestamp":1730000002000}
const r = otherBus.importTopicData('orders.v2', jsonl);
// r.imported === 3, r.targetLastSeq === 3
otherBus.publish('orders.v2', order); // seq 4 on the target, in its own space
```

What the format carries, and what it does not:

- **Live message records only** (`seq >= 1`), in seq order, one
  JSON object per line with exactly four fields —
  `seq`/`payload`/`key`/`timestamp`. The source seq is
  provenance only: import renumbers from 1 in batch order, so
  the target reads as a topic that was always the target.
  Payloads travel verbatim as stored; keys travel with their
  records. Seq-0 runtime state (delayed schedules, retained
  state, pause buffers, recurring jobs), archived segments,
  subscribers, rules and retained state are not exported, like
  the fork.
- **Signatures never migrate**: `signature` /
  `publisherSignature` (EB-84 / EB-97) bind (topic, seq, wire
  bytes), and an imported record is a new record under a new
  topic with a new seq — a migrated signature would fail
  verification on the target, or worse, look verified until
  checked. Imported records are unsigned, following the
  EB-226/EB-227 convention. Binary records (EB-92) cannot be
  represented in JSONL at all, so an export that meets one
  fails closed instead of emitting a mangled payload.

Fail-closed: an unknown export topic, an already-used import
target, or any bad record (unparseable line, non-object,
missing payload, non-positive-integer seq, invalid timestamp
or key) all throw `RangeError`. The batch validates completely
before the first write, so one bad record rejects the whole
batch with zero records written — a rejected batch leaves no
partial target behind, and the same name imports cleanly
afterwards. A failed append mid-copy purges the partial target.
The import provisions the target's lifecycle record, seeds its
sequence counters from the imported log (so the next publish
continues the target's numbering), and is audited as
`topic_data_imported`. A topic the bus knows but with no
durable records — e.g. the target of an empty import — exports
as the empty string: no history is an empty history, not a
missing topic. Orthogonal to the EB-224 fork, EB-226 merge and
EB-227 split (same-log, in-process history moves with full
record metadata), to EB-82 (subscription snapshots, not
message history), to EB-148 (the pull read path, not a
landable format), to EB-91 (configuration snapshots, not
messages), and to EB-163 (remote segment storage, not an
export interface). (Real-time systems: topic data migration.)

## Versioned filter expressions (EB-229)

`TopicFilterVersions` (`src/filter-version.ts`, re-exported from
`src/bus.ts`) gives a topic's subscription filter predicate a
versioned lifecycle, so a predicate change never silently rewrites
what history meant. The first predicate for a topic is version 1;
`updateTopicFilter(topic, expr)` appends version N+1 and keeps
every older version for audit (`history()`); `rollback(topic,
version)` appends a new version copying that historical version's
source — the counter never rewinds, so the rollback itself is part
of the audit trail. `compileFilterExpression` gains an optional
`version` stamp (EB-123's predicate language is unchanged) so a
compiled predicate carries its version with it.

```ts
const versions = new TopicFilterVersions();
versions.createTopicFilter('trades', 'price > 100');
versions.updateTopicFilter('trades', 'price > 200');
versions.rollback('trades', 1); // v3 copies 'price > 100'
versions.currentVersion('trades'); // 3
```

Replay and backfill never consult the current predicate.
`stamp(topic, payload)` records the version in force at admit
time, and `evaluateRecord(topic, record)` re-evaluates the record
under exactly that version — a record admitted under v1 stays
admitted under v1 even after the predicate tightens to v2. A
stamp for an unknown version fails closed (`false`) instead of
falling back to the current predicate, and a record admitted with
no filter in force stamps version 0, which always evaluates to
admitted: replay must not invent a filter after the fact.
Orthogonal to EB-95 (the schema compatibility gate judges message
structure, not the predicate), to EB-20 (SchemaValidator
validates one schema version, not the predicate), and to EB-147
(the publish-side transform rewrites payloads; this versions the
subscriber-side predicate). (Real-time systems: subscription
filter governance.)

## Subscriber delivery windows (EB-230)

`SubscribeOptions.deliveryWindows` (`src/delivery-window.ts`,
re-exported from `src/bus.ts`) gives a subscriber a recurring
calendar shape: messages published outside its windows wait in a
pre-queue hold and flush in arrival order when a window opens —
on the next arrival for that subscriber, or when the operator
calls `flushDeliveryWindows()`.

```ts
bus.subscribe('market.**', handler, {
  deliveryWindows: {
    windows: [{ start: '09:00', end: '17:00', days: [1, 2, 3, 4, 5], timeZone: 'UTC' }],
    maxHoldMs: 3_600_000,
  },
});
```

Window rules: `start` is inclusive, `end` is exclusive; an
overnight window (`22:00-02:00`) spans midnight, with the
after-midnight hours belonging to the day the window started;
`start` equal to `end` means the whole listed day, never an
empty window; `days` defaults to every weekday and `timeZone`
defaults to `UTC`, and an unknown zone throws `RangeError` at
subscribe time instead of silently falling back to the server's
zone. The hold is pre-queue, like the EB-98 barrier hold: it
consumes no backpressure budget and no throttle credit, and
backpressure, filters and throttles still apply at flush time.
A held message has no delivery handle yet, so a reliable
subscriber's ack timer starts at flush — window waiting never
counts toward an ack timeout — and its TTL is not extended by
the hold, so a message that expires while waiting is dropped
as expired at flush. `maxHoldMs` caps the wait: once the
oldest held message has waited longer than it, new arrivals
are refused fail-closed (counted in
`getStats().deliveryWindow`, never silently dropped) while the
already-held messages still flush on open. Durable-log
replays and backfills bypass the gate (history catch-up is not
live shaping), as do barrier control messages; unsubscribing
discards the hold with the subscriber. Revisable after subscribe
(EB-263, via `setDeliveryWindow(subId, windows | null)`): a
windowed subscriber's windows can be changed without
re-subscribing — the gate is replaced, so the new windows take
effect immediately, and `null` clears the windows back to all-day
delivery. Held messages move into the new gate in arrival order
(their max-hold clock keeps running from the original arrival);
when the new windows are already open they flush at once, and on
a clear they are released immediately — a revision never drops a
held message or recalls one already delivered. It is fail-closed
(an unknown subscriber, a subscriber that never opted into
windows, or an illegal window set throws `RangeError` with the
live gate and the audit log untouched; `undefined` is not a clear,
only `null` is), and every success is audited as
`delivery_window_revised` (`{ deliveryWindows, oldDeliveryWindows }`,
each the resolved windows, or `null` for a clear). Orthogonal to
`delayed.ts` (a one-shot future fan-out, not a recurring
window) and to WR-52 (the relay's inbound quiet hours, not a
bus subscriber window). Bus default (EB-509, via
`setDefaultDeliveryWindows(opts | null)`): future subscribers
that opt into `deliveryWindows` without an explicit `windows` /
`maxHoldMs` take the live bus default field by field —
`{ windows: [{ start: '09:00', end: '18:00' }], maxHoldMs: 60000 }`
to give every new opt-in subscriber the same business-hours shape
with one call, `null` to clear back to no default; `{}` opts in
and takes the whole default. The chain is explicit > bus default >
required (with no default installed a missing `windows` still
throws), and an explicit `windows: []` still means all-day
delivery while an explicit `maxHoldMs: 0` still means no holding
slack. The default never enables windowing — a subscriber that
does not opt into `deliveryWindows` is untouched by it. A
revision never moves an already-subscribed gate, its hold queue,
or a held message's `heldAtMs` clock. There is no
construction-time option and the revision is live-only (a restart
restores the unset default); a revision identical to the current
default is a no-op with no audit. Audited as
`default_delivery_windows_revised` (`{ previous, deliveryWindows }`).
(Real-time systems: subscriber-side traffic shaping.)

## Key-range subscriptions (EB-232)

`SubscribeOptions.keyRange` narrows a subscription to one slice of
the key space: only keyed messages (`PublishOptions.key`, EB-36)
whose key falls in `[start, end)` under string lexicographic
comparison are delivered. Either end may be omitted for an unbounded
side, and `{}` matches every keyed message.

```ts
bus.subscribe('orders.**', handler, {
  keyRange: { start: 'b', end: 'd' }, // 'b', 'c' — never 'a', 'd', or keyless
});
```

Only keyed delivery is affected: a keyless message has no key to
compare, so it never matches a key-range subscription, and a
subscription without `keyRange` receives keyed and keyless messages
exactly as before. The range decision runs before delivery — before
the window hold, the causal gate and the keyed ordering gate — so an
out-of-range message never enters the per-key reorder buffer and
never disturbs per-key `keySeq` order; in-range messages keep the
usual per-key ordering, and the range composes with ack, dedup and
content filters. A skip counts as filtered: never queued, no throttle
or credit budget burned, no ack obligation on reliable subscriptions,
and the per-topic baseline advances over it so it never surfaces as a
sequence gap. Both ends present with `start >= end` throws `RangeError`
at subscribe time, as does a non-string end; a key range cannot be
combined with a shadow subscription. `getStats().keyRangeSubscribers`
counts live key-range subscriptions. (Real-time systems: key-range
subscription.)

Revisable after subscribe (EB-284, via
`setKeyRange(subId, range | null)`): a subscription's key range can
be retuned without re-subscribing — but only subscriptions that
already carry one (the range is opt-in), so a never-set range, and a
range cleared by an earlier revision, both throw `RangeError` until
the subscriber opts in again at subscribe time. `null` clears back
to no narrowing, which is what restores keyless delivery. Only the
subscriber field moves: `deliverToSubscriber` reads the live range on
every delivery decision, so the new range governs from the next
delivery decision, already-delivered messages are untouched, and a
skip keeps the filtered semantics (never queued, no throttle or
credit budget burned, no ack obligation, baseline advances over it).
A revision identical to the current range is a no-op with no audit,
and `{}` counts as a real range — it matches every keyed message
while still excluding keyless ones — not as a clear. It is
fail-closed (an unknown subscriber, an unset range, a non-object
range, a non-string end, `start >= end`, or `undefined` — only an
explicit `null` clears — throws `RangeError` with the live range and
the audit log untouched), and every success is audited as
`key_range_revised` (`{ keyRange: { start?, end? } | null,
oldKeyRange: { start?, end? } }`). Orthogonal to content filtering
(`setFilter`/`setHeaderFilter` revise what matches, this revises
which keys match). (Real-time systems: key-range subscription
governance.)

Bus-level default (EB-508, via `setDefaultKeyRange(range | null,
actor = 'system')` / `getDefaultKeyRange()`): the `start` / `end`
new opt-in `keyRange` subscribers fall back to when they omit an
end. The priority chain is subscriber-explicit > bus default >
unbounded, resolved field by field — `{ start: 'a', end: 'm' }`
narrows every new opt-in subscriber at once, an explicit end always
wins over the default end, and `{}` opts in and takes the whole
default (with no default installed, `{}` still means match every
keyed message). The merged range passes the same subscribe-time
gates, so two ends that meet only after the merge (an explicit `end`
<= the default `start`, or the reverse) still throw `RangeError`
with no half-registered subscriber. The default never enables a
key range: a subscriber that omits `keyRange` receives keyed and
keyless messages exactly as before. A revision only affects
subscribers that join after it — a subscriber keeps the range it
was baked with — and `setKeyRange` still revises one subscriber at
a time with its whole-range / only-set semantics, never consulting
the bus default, so clearing a range never re-applies the default.
`null` clears the default back to no default. A same-value revision
is a no-op with no audit, and every success is audited as
`default_key_range_revised` (`{ previous, keyRange }`, `null` when
the default is unset). There is no construction-time option and the
revision is live-only — a restart restores the unset default — and
it never enters a config snapshot. (Real-time systems: key-range
subscription governance.)

## Dead-letter replay approval (EB-233)

`replayDeadLetter` used to redeliver immediately: any operator
(or any code path) that could call it could push a poison
message straight back into the live stream, with no second
pair of eyes. `DeadLetterOptions.requireApproval` closes it:
with the opt-in on, a replay first parks the entry in a
bounded pending-approval queue (`maxPending`, default 100)
and returns `true` meaning "request accepted", not
"delivered" — the message stays dead-lettered until an
operator calls `approveDeadLetterReplay(subId, seq)`, which
requeues it with a fresh redelivery budget and the usual
dedup bypass. `rejectDeadLetterReplay` sends the entry
back to the DLQ, still dead-lettered, never dropped and
never requeued; a later replay may request approval again.
`getPendingDeadLetterReplays` lists the queue in request
order, and `getDeadLetterStats` gains `pendingApprovals`.
All three transitions audit (`dead_letter_replay_requested`
/ `_approved` / `_rejected`, the last with `reason`:
`operator_rejected` or `approval_queue_full`).

- Default off, so every existing replay behaves exactly as
  before; a full approval queue refuses the new request
  (entry stays in the DLQ) rather than evicting an older
  one. Pending requests age out with the DLQ entry's
  `maxAgeMs` expiry and can no longer be approved, and
  unsubscribe drops them with the subscriber. System
  auto-replay (EB-134) bypasses approval — it is not an
  operator replay. (Backend engineering: dead-letter
  governance.)

`setDeadLetterApproval(subId, { requireApproval, maxPending })`
(EB-377) revises the gate live, without re-subscribing: only
the fields present move. Flipping `requireApproval` on parks
the next replay request (entries already in the DLQ are
untouched, the pending queue starts empty); flipping it off
does not auto-release already-parked requests — they still
need `approveDeadLetterReplay` / `rejectDeadLetterReplay` —
only new requests go straight through. Tightening
`maxPending` keeps already-parked requests beyond the new
bound and gates only new requests; loosening only adds
capacity. A retarget replay (EB-240) composes: flipping
approval on parks the request with its target attached, and
only approval publishes it. Invalid values throw
(`TypeError` for a non-boolean `requireApproval`,
`RangeError` for an illegal `maxPending`) with the live
gate untouched, and a revision identical to the current gate
is a no-op with no audit. Revisions audit as
`dead_letter_approval_revised` (`{ requireApproval,
oldRequireApproval, maxPending, oldMaxPending }`), and
`getDeadLetterStats` reads the live values. (Real-time
systems / backend engineering: dead-letter replay
governance.)

A bus-level default approval gate is live-revisable with
`setDefaultDeadLetterRequireApproval(require)` (EB-531):
new reliable subscribers that opt into `deadLetter` and omit
`requireApproval` take the bus default instead of `false` —
the resolution chain is explicit > bus default > `false`,
so an explicit `false` under a `true` default still replays
straight through, and the default never enables a DLQ for a
subscriber that did not pass `deadLetter`; flipping the
default off does not auto-release already-parked requests —
they still need `approveDeadLetterReplay` /
`rejectDeadLetterReplay` — only new requests go straight
through. `null` clears the default back to `false`, and
setting `false` on a bus with no default installed is a
no-op with no audit. Revisions audit as
`default_dead_letter_require_approval_revised` (`{ previous,
requireApproval }`), and `getDefaultDeadLetterRequireApproval()`
reads the live value. (Real-time systems / backend
engineering: dead-letter replay governance.)

A bus-level default pending-queue capacity is live-revisable
with `setDefaultMaxDeadLetterPending(n)` (EB-529): new
reliable subscribers that opt into `deadLetter` and omit
`maxPending` take the bus default instead of 100 — the
resolution chain is explicit > bus default > 100, the default
never enables a DLQ for a subscriber that did not pass
`deadLetter`, and it never enables the approval gate
(`requireApproval` still defaults to `false`), so the
capacity is only meaningful when `requireApproval` is on;
tightening the default never evicts an existing subscriber's
parked requests (rejection still happens only on the next
replay request). `null` clears the default back to 100, and
setting `100` on a bus with no default installed is a no-op
with no audit. Revisions audit as
`default_max_dead_letter_pending_revised` (`{ previous,
maxPending }`), and `getDefaultMaxDeadLetterPending()` reads
the live value. (Real-time systems / backend engineering:
dead-letter replay governance.)

## Dead-letter replay rate limit (EB-238)

`setDeadLetterReplayRateLimit(subId, { messagesPerSec, burst })`
opts one subscriber into a token-bucket cap on operator replays:
every direct `replayDeadLetter` requeue and every approved
`approveDeadLetterReplay` takes one token, so an approved replay
cannot dodge the limit and approval parking itself is not gated
(parking is not a requeue). An over-budget request is deferred,
never dropped and never jumping the queue — the entry stays
exactly where it was (in the DLQ for a direct replay, parked in
request order for an approval) until a later request inside budget
requeues it, and each deferral counts in
`getDeadLetterStats().replayRateLimited`. Rejecting a parked replay
is never gated. The bucket runs on the bus clock, so window refills
are deterministic under an injected `now`; re-setting the limit
replaces the bucket with a fresh burst. Invalid limits throw
`RangeError`, unknown subscribers and DLQ-less subscribers throw.
System auto-replay (EB-134) is not an operator replay and is not
gated. (Backend engineering: dead-letter governance.)

## Dead-letter replay to a repair topic (EB-240)

`replayDeadLetter(subId, seq, { targetTopic })` retargets a
dead-lettered message instead of requeueing it to the faulty
subscriber: the entry is republished to the repair topic as a
normal publish — the target topic's admission gates run, the
admitted message consumes the target topic's sequence number,
and the original payload, `messageId`, `key`, and trace id ride
along (the trace id continues as a `traceparent` with a fresh
span id, the bridge-forward convention, and the origin topic
rides as the message lineage). Without `targetTopic` the
pre-EB-240 requeue semantics are unchanged. A retarget is still
an operator replay, so it composes with approval (EB-233: the
request parks with its target attached and only approval
publishes it) and with the replay rate limit (EB-238: the
publish attempt takes one token). A refused repair-topic
admission restores the entry to the DLQ in arrival order and
returns `false` — a refused repair never drops the message —
and an invalid `targetTopic` throws `RangeError` before
anything is mutated. (Real-time systems: dead-letter
governance.)

## Payload size histograms (EB-143)

`setTopicPayloadHistogram(topicPattern, { buckets })` opts topics into
payload-size distribution sampling — the capacity-planning signal for
which topics carry the bytes and where the oversized-message tail
lives:

```ts
bus.setTopicPayloadHistogram('market.*', { buckets: [1024, 65536, 1048576] });
bus.publish('market.btc', tick);
const h = bus.getStats().topics.find((t) => t.topic === 'market.btc')?.payloadHistogram;
// h.buckets -> [{ le: 1024, count: 1 }, { le: 65536, count: 1 }, { le: 1048576, count: 1 }]
// h.count -> 1, h.sum -> <bytes>, h.mean -> <bytes>, h.p50 -> 1024, h.p99 -> 1024
```

Sampling point and rules:

- **Sampled once per admitted publish**, after every admission gate
  (pause, publisher rate limit, ACL, schema, size caps, adaptive
  sampling, topic rate limit). Rejected and shed publishes are never
  sampled — the histogram describes the real fan-out distribution.
- **Sample value** is the `payloadByteSize` estimator: JSON UTF-8 bytes
  (`Uint8Array` payloads measure as wire bytes); unserializable
  payloads count as 0.
- **Rule resolution** mirrors `setTopicTtl`: an exact-topic rule wins
  over any pattern; between patterns the earliest-registered rule wins
  (independent matcher cache — never inflates `patternCacheSize`).
- **Bucket config validation**: `buckets` must be a non-empty array of
  strictly increasing positive finite numbers (`RangeError` otherwise);
  the rule stores a defensive copy. Re-setting a rule replaces it and
  resets the topic's counts; `clearTopicPayloadHistogram(pattern)`
  stops sampling and drops the per-topic counts (returns whether a rule
  existed).
- **Stats**: `TopicStats.payloadHistogram` is present only when a rule
  currently matches the topic — zero-filled until the first sample.
  `BusStats.payloadHistogram` is the bus-wide aggregate (exact
  `count`/`sum`; buckets span the sorted union of every boundary ever
  sampled), present once at least one payload has been sampled.
- **Quantile semantics**: bucket counts are cumulative
  (`count` = samples with size `<= le`); `p50`/`p99` are
  bucket-boundary estimates by nearest-rank — the smallest `le` whose
  cumulative count reaches `ceil(q * count)` — so a p50 of 1024 means
  "at least half the sampled payloads were ≤ 1024 bytes".
- **Prometheus**: `eventbus_payload_bytes_bucket{topic,le}` (cumulative,
  `le="+Inf"` included), `eventbus_payload_bytes_count{topic}`,
  `eventbus_payload_bytes_sum{topic}` — only for topics with a matching
  rule.

Orthogonal to `SubscribeOptions.queueMaxBytes` (live queue byte
waterline) and `setTopicMaxMessageBytes` (per-message hard cap): the
histogram observes, the caps enforce.

## Message projection (EB-144)

`SubscribeOptions.project(payload => ...)` opts a subscription into a
subscriber-side payload mapping — field masking, redaction, or shape
narrowing per subscriber — evaluated just before the handler runs:

```ts
bus.subscribe('orders', (msg) => store(msg.payload), {
  project: (payload) => {
    const { ssn, ...safe } = payload;
    return safe; // the handler never sees `ssn`
  },
});
```

Evaluation point and semantics:

- **Evaluated in `drainSubscriber`, after the content `filter` and
  before the handler** — a filtered message is never projected. The
  projection sees the inflated (decompressed) payload.
- **A delivery-time view, not a mutation**: the queue entry, the
  durable log, sequence numbers and every other subscriber on the same
  topic see the original payload. A second subscription without
  `project` receives the message untouched.
- **Throwing projections ride the handler's failure path**: health-probe
  `consecutiveFailures` accounting and degradation, DLQ nack on
  reliable subscriptions — the drain itself is never interrupted.
- **Batch**: each message in the batch is projected independently.
- **Reliable**: the at-least-once machinery (ack tracker, redelivery
  counters, DLQ entries, requeues) stays keyed on the original
  envelope; only the consumer-held `Delivery.msg` carries the projected
  view. Redeliveries re-project, so the projection should be
  deterministic for stable redelivery views.
- **Stats**: `BusStats.projectedMessages` counts every invocation
  (including ones that threw), `BusStats.projectErrors` counts the
  throws, and `BusStats.projections` carries one row per live
  projecting subscription.
- **Validation**: a non-function `project` throws `TypeError` from
  `subscribe`.

Composes orthogonally with `filter` (narrow first, then shape),
`verifySignature` (verified before projection, on the wire bytes),
and admission-time `setTopicRedaction` (redaction already applied at
publish; projection shapes the redacted payload per subscriber).

## Hot-topic fan-out chunking (EB-150)

`EventBusOptions.fanOutChunkSize` opts a bus into chunked fan-out: the
maximum number of subscriber deliveries one synchronous `publish`
performs before yielding. When a publish's matched deliveries exceed
the chunk size, the first chunk runs synchronously and the rest run in
chained `queueMicrotask` steps — a 10k-subscriber fan-out stops
blocking the event loop. Absent or `Infinity` (the default) keeps the
fully-synchronous fan-out with zero added per-subscriber overhead.
Any other non-positive-integer value throws `RangeError` at bus
construction.

Semantics:

- **`publish` stays synchronous and still returns a number** — but on a
  chunked publish it returns the *matched* subscriber count, not the
  accepted count. The synchronous accepted count is unknowable until the
  microtask chunks drain; every matched subscriber is visited in order
  across the chunks, so the matched count is the honest synchronous
  answer. On a non-chunked publish (chunking off, or matched deliveries
  at/below the chunk size) the return is the accepted count exactly as
  before.
- **Ordering within one publish is preserved**: the scan collects
  deliveries in today's order (shadow and plain deliveries in
  subscriber-iteration position, group competing sets after the scan),
  and the chunks replay that order — group assignment and
  `assignGroupMember` round-robin state advance in the same sequence as
  the synchronous path.
- **Everything else is unchanged**: per-subscriber FIFO, backpressure,
  content filters, signing, keyed ordering, causal clocks, and shadow
  mirrors behave identically — only the timing of later chunks moves to
  microtasks. Across publishes, deliveries interleave in microtask
  order; same-topic FIFO with a stable subscriber set is preserved.
- **Barrier control messages (EB-98) bypass chunking**: a cut marker is
  control-plane and must reach subscriber barrier gates in strict
  publish order relative to surrounding data publishes, so it always
  fans out fully synchronously. Diagnostic publishes ride the chunked
  path like any other data publish.
- **Stats**: `getStats().fanOutYields` counts the `queueMicrotask`
  yields performed by chunked fan-outs (one per scheduled step after the
  synchronous first chunk). It is not exported to Prometheus — it is a
  `getStats()`-only diagnostic.
- **Retune the chunk size live.** `setFanOutChunkSize({ fanOutChunkSize })`
  (EB-320) revises the chunk size without restarting the bus: only the
  size moves, the fan-out itself is untouched, and the new size governs
  from the next publish — a chain already in flight keeps the size it
  started with and runs its scheduled microtask chunks to completion at
  that size. `Infinity` restores the fully-synchronous fan-out (the
  spelled-out default). Illegal values fail closed with the live size
  untouched; an identical or empty revision is a no-op with no audit.
  Audited as `fan_out_chunk_size_revised` (old and new size, `null`
  when fully-synchronous). `getFanOutChunkSize()` (EB-650) reads back
  the live effective size — `undefined` when fully-synchronous (a
  spelled-out `Infinity` is stored normalized and never returned) —
  so a retune can be confirmed without replaying the audit log.

## Explicit idempotency keys (EB-151)

`publish(topic, payload, { idempotencyKey })` opts a publish into
explicit-key idempotency: within `EventBusOptions.idempotencyWindowMs`
(measured on the bus clock), the `(topic, idempotencyKey)` pair is
published at most once. A retry carrying the same key on the same topic
returns the first publish's result (its accepted-delivery count) with
zero side effects — no sequence number consumed, nothing written to the
durable log, no rate-limit budget burned, no fan-out — while a retry
carrying the same key with a *different* payload throws
`IdempotencyKeyConflictError` (naming the key and the topic) instead of
silently overwriting or double-delivering. The payload identity is the
SHA-256 of the canonical payload bytes, compared against the first
claim's recorded hash.

Semantics:

- **Opt-in, fail-fast validation.** The key must be 1–128 visible ASCII
  characters; anything else throws `RangeError` at the publish entry
  point before anything is mutated. Every publish entry point
  (`publish`, `publishWithConfirmation`, `publishIdempotent`,
  `publishDedupedByContent`, `publishBatch` / `publishAtomic` per entry,
  `previewPublish`) validates it.
- **Gate order.** The key is checked after the broker-level ACL and
  before every other admission gate — the duplicate decision looks at
  identity alone, mirroring `publishIdempotent` / EB-146. Only an
  *admitted* publish claims a key slot: a denied, rejected or shed first
  attempt leaves the retry free, and a retry arriving after the window
  expired is a fresh publish that overwrites the old claim.
- **Composition with EB-146 content-hash dedup.** The explicit key wins
  over the content hash: in `publishDedupedByContent` the key gate runs
  first, and an admitted keyed publish claims both the key slot and the
  content slot. Key claims reuse EB-146's claim table and the shared
  `__publish_dedup.jsonl` journal (messageId slot `key:<idempotencyKey>`,
  a reserved prefix — the `key:` prefix also distinguishes key slots
  from content-hash slots in the table), so the window survives
  restarts, bad journal lines are skipped, and the table stays bounded
  by `idempotencyMaxEntries`.
- **Atomic batches.** `publishAtomic` shadow admission rejects a batch
  that claims one key twice — or collides with a live in-window claim —
  as a whole-batch `idempotency-conflict` (no partial claims); the
  admitted entries claim their keys at commit. `previewPublish`
  validates the key but never consults or claims it.
- **Observability.** Suppressed retries are counted in
  `TopicStats.idempotentHits` / `BusStats.idempotentHits` — distinct
  from EB-27/EB-146's `duplicateMessages` — and rendered as the
  activity-gated `eventbus_idempotent_hits_total{topic}` Prometheus
  series.

## Subscriber-side delivery sampling (EB-152)

`subscribe(pattern, handler, { deliverySampleRate: N })` opts a
subscription into deterministic per-message downsampling: a positive
integer `N` keeps the messages whose per-topic sequence number satisfies
`seq % N === 0` and skips the rest. `1` keeps everything (the default —
current behavior is unchanged). The decision is a pure function of the
publish-assigned `seq` (EB-13), so it is identical across live fan-out,
durable-log replay and reconnects: a resubscribing consumer replays
exactly the subsequence it would have seen live.

Semantics:

- **Opt-in, fail-fast validation.** The rate must be a positive integer;
  anything else throws `RangeError` at subscribe time before anything
  registers. `setDeliverySampleRate(subId, rate)` hot-updates the divisor
  — the new rate applies to the very next fanned-out message — returning
  `false` for an unknown subscription id (the `renewLease` convention)
  and throwing `RangeError` for an illegal rate. Every change is recorded
  in the subscription audit log as `delivery_sample_rate_updated` with
  `{ from, to }`.
- **Bus-level default.** A live bus-level default (EB-499, via
  `setDefaultDeliverySampleRate(n | null, actor = 'system')` +
  `getDefaultDeliverySampleRate()`) decides the divisor new
  subscribers fall back to when they pass no explicit
  `deliverySampleRate` — `10` to admit only every tenth message to
  every new subscriber with one call, `null` to clear back to no
  default (new subscribers go back to 1, keep everything). The
  resolution chain is subscriber-explicit > bus default > 1, and an
  explicit `1` still opts a subscriber back out of sampling
  entirely. Unlike the EB-491/493/498 defaults, which fill in an
  omitted field of an opt-in option, this default has no opt-in form
  to fill in: it applies to ALL new subscribers that pass no
  explicit value, so one call is a fleet-wide delivery-narrowing
  policy — a subscriber that never asked for sampling still gets
  sampled. The revision only affects subscribers that join after it;
  an already-subscribed rate is frozen at subscribe time, and
  `setDeliverySampleRate` still retunes one subscriber at a time
  without touching the bus default. Out of the box there is no
  default; there is no construction-time option, the default never
  enters a config snapshot, and a restart restores the unset
  default. An invalid rate throws `RangeError` with the live default
  untouched, a same-value revision is a silent no-op with no audit,
  and every success is audited as
  `default_delivery_sample_rate_revised`
  (`{ previous, deliverySampleRate }`, `null` when the default is
  unset).
- **Pipeline position.** The gate runs at fan-out, after signature
  verification and before the content `filter` / `filterExpr` / composite
  narrowing. A skipped message is a deliberate skip with filter-like
  semantics: never queued (no backpressure budget), no throttle / shaping
  / credit budget burned, no ack obligation on reliable subscriptions (it
  never reaches the ack tracker), never the DLQ, the per-topic gap
  baseline advances over it (never a sequence gap), and consumer-group
  offsets are not recorded for it. Barrier control messages (EB-98) carry
  no business seq and bypass the gate.
- **Replay.** Durable-log replay (`resumeFromSeq` / `resumeFromTime`)
  applies the same modulo decision to each record's original seq, so the
  replayed stream matches the live sampled subsequence — this is what
  makes the sampling consistent across reconnects. The retained snapshot
  (EB-87) is not sampled: it is a latest-value snapshot, not stream
  fan-out. Shadow mirrors bypass the gate (they validate against full
  production traffic).
- **Orthogonal to EB-38 publish-side adaptive sampling.**
  `setTopicSampleRate` sheds load at the *publisher* before fan-out
  (probabilistic, pre-sequence-assignment, for tail-latency protection);
  `deliverySampleRate` narrows delivery per *subscriber* after fan-out
  (deterministic, post-sequence-assignment, for canary consumers and
  delivery cost control). The two compose — a hot topic can shed at the
  publisher while a canary subscriber samples what remains — and each is
  counted separately.
- **Migration.** The rate is a plain serializable option: it travels in
  `exportSubscription` snapshots and survives `seek` repositioning
  untouched. `importSubscription` re-validates it like any subscribe
  option.
- **Observability.** Admissions and skips count into
  `TopicStats.sampledDeliveries` / `TopicStats.sampleDropped` and the
  `BusStats` globals of the same names — distinct from EB-38's
  `sampledMessages` — and render as the activity-gated
  `eventbus_delivery_sampled_messages_total{topic}` /
  `eventbus_delivery_sample_dropped_total{topic}` Prometheus series (no
  series at all when nothing is sampled, so idle exposition is
  byte-identical to before).

## Subscriber header filters (EB-153)

`publish(topic, payload, { headers })` stamps a string-to-string routing
map onto the message envelope — tenant, region, schema version, canary
cohort — and `subscribe(pattern, handler, { headerFilter })` routes on
it instead of payload content:

```ts
const sub = bus.subscribe('orders.**', handle, {
  headerFilter: [
    { key: 'tenant', op: 'eq', value: 'acme' },
    { key: 'region', op: 'prefix', value: 'us-' },
  ],
});
bus.publish('orders.created', order, { headers: { tenant: 'acme', region: 'us-west' } });
```

The four operators are `eq`, `ne`, `prefix`, and `regex`
(precompiled at subscribe time; a partial match counts, like the `=~`
operator of `filterExpr`). Rules compose with **AND**: every rule must
match for the message to reach the subscriber.

Semantics:

- **Fail-closed.** A rule never matches a missing header — not even
  `ne`. A message missing a routing header is skipped, never silently
  passed: absence is not a value.
- **Never throws.** Header-filter evaluation cannot take down a publish
  call (unlike a throwing `filter` predicate, which propagates by
  design). An illegal rule (empty key, unknown op, invalid regex)
  throws `RangeError`/`TypeError` from `subscribe` (or
  `setHeaderFilter`) before anything registers instead.
- **Pipeline position.** Evaluated at fan-out, next to the content
  `filter` — both must accept. Composes with `filterExpr` and
  composite patterns the same way. A rejected message is never queued
  (no backpressure budget, no throttle/shaping/credit budget), creates
  no ack obligation on reliable subscriptions, never enters a DLQ, and
  never counts as a sequence gap (the per-topic baseline advances over
  it, exactly like a `filter` rejection).
- **Orthogonal to EB-144 projection.** The header filter decides
  *routing*; `project` reshapes the *payload*. A projected subscriber
  projects only messages its headers admitted — the two share no state.
- **End to end.** Headers ride the envelope through the durable log,
  replay (`resumeFromSeq` / `resumeFromTime`), redeliveries and the
  retained snapshot — a resumed subscriber judges a replayed message on
  the same headers the live fan-out saw.
- **Hot-updatable.** `setHeaderFilter(subId, rules)` replaces the rules
  effective on the very next fanned-out message (`undefined` clears the
  filter), returns `false` for an unknown subscription id (the
  `renewLease` convention), and is recorded in the subscription audit
  log as `header_filter_updated` with the rule count.
- **Observability.** Rejections count into `TopicStats.headerFilteredMessages`
  / `BusStats.headerFilteredMessages` — separate from `filteredMessages`,
  so content-filter and header-routing rejections stay independently
  observable — and render as `eventbus_header_filtered_messages_total`
  plus the activity-gated per-topic
  `eventbus_header_filtered_messages_total{topic="..."}` Prometheus
  series.

## Graceful shutdown (EB-154)

`close({ drainTimeoutMs })` shuts the bus down in order and resolves with a
`BusCloseResult`:

```ts
const result = await bus.close({ drainTimeoutMs: 5000 });
// { drained: true, pendingMessages: 0, unackedDeliveries: 0,
//   cancelledDelayed: 0, cancelledRecurring: 0 }
```

Semantics:

- **Admission stops first.** From the moment `close()` is called, every
  publish entry point (`publish`, `publishWithConfirmation`,
  `publishIdempotent`, `publishDedupedByContent`, `publishBatch`,
  `publishAtomic`, `publishDelayed`) and every subscribe-family entry point
  (`subscribe`, `subscribeMany`, `subscribeReliable`, `subscribeToGroup`)
  throws `BusClosedError` synchronously — a closed bus never silently
  queues. `scheduleRecurring` throws as well: a closed bus never arms a
  new timer.
- **Subscribers drain.** Every live subscription enters the EB-128 graceful
  drain: new publishes skip its queue, the backlog pumps to its handlers,
  and in-flight reliable (at-least-once) deliveries settle
  (ack / nack / ack-timeout) before its teardown runs. The promise resolves
  when the last drain completes.
- **Schedules die.** Pending delayed deliveries are cancelled — a delayed
  message whose due time has not arrived is cancelled, never published
  after close (counted in `cancelledDelayed`, tombstoned to the durable
  log so a restart never resurrects it) — and recurring jobs are cancelled
  (`cancelledRecurring`). Waiting out arbitrary future due times would make
  `close()` hang indefinitely, so cancellation (not waiting) is the
  documented semantic.
- **Timeout forces.** Past `drainTimeoutMs` (default 30s, the EB-128 bound
  — the live bus default, revisable via `setDefaultDrainTimeout`,
  EB-405; a per-call value always wins over the default)
  every still-draining subscriber is force-torn-down and the result reports
  `drained: false` with the uncompleted `pendingMessages` /
  `unackedDeliveries` counts. A forced teardown clears each subscriber's
  ack tracker without requeueing: a post-close `ack()` / `nack()` on an
  orphaned delivery handle is a silent no-op — never redelivered, never a
  throw.
- **Flush, then release.** Group offset auto-commit checkpoints flush, then
  the durable log is flushed to stable storage (fsync semantics) before
  anything else releases resources; buffered OTLP spans export; WebSocket
  gateways registered via `attachGateway` close last — their connections'
  subscriptions drained above, so every pending frame reached its client
  before the sockets drop and the listener stops.
- **Idempotent.** A second `close()` returns the same promise — the same
  result — without re-running anything. An illegal `drainTimeoutMs` throws
  `RangeError` before anything is closed.

## Pre-DLQ retry ladder (EB-155)

```ts
const sub = bus.subscribeReliable('orders.created', handle, {
  deadLetter: { maxRedeliveries: 3, retryLadder: [1000, 5000, 30000] },
});
```

The instant redelivery budget (`maxRedeliveries`, EB-28) covers messages
that fail fast — but a downstream that only hiccups for a few seconds
should not pay the DLQ price for a true poison message. The retry ladder
is the opt-in middle ground: after the instant budget is exhausted, the
message walks a ladder of *delayed* single retries — one delivery per
rung, spaced by the configured rung delays — and only enters the DLQ when
every rung has failed too.

Semantics:

- **Opt-in, backward compatible.** Absent or an empty array disables the
  ladder: budget exhaustion dead-letters immediately, the pre-EB-155
  behavior. Illegal values (non-array, negative/`NaN`/non-finite delays)
  throw `RangeError` from `subscribeReliable` before anything registers.
- **Identity preserved.** Each rung requeues the identical message object
  — original per-topic `seq`, original TTL deadline. A message whose TTL
  expired while waiting is judged expired at the rung's hand-off and
  dropped, never resurrected and never dead-lettered.
- **No budget reset.** The per-message redelivery budget is not reset by
  the ladder — rungs are extra chances layered on the exhausted budget,
  not a new one. Batch subscriptions walk the ladder per message: the
  whole batch retries per rung through the normal batch drain.
- **DLQ only when spent.** `getDeadLetterMessages` semantics are
  unchanged — entries appear only via the normal dead-lettering path,
  with `redeliveries` counting every attempt including the rungs.
- **In-memory by design.** Rungs arm on unref'd timers (a pending ladder
  never keeps the process alive); a process restart loses armed rungs.
  The message itself is never lost — a rung that fired is either acked,
  requeued, expired, or dead-lettered through the normal paths.
- **Health-probe pause.** A rung that fires while the subscriber is
  degraded (EB-18) is re-armed instead of delivering — the ladder pauses
  while the subscriber is auto-paused and resumes when the probe clears.
- **Ack exits.** A rung delivery the consumer acks leaves the ladder
  (each rung gets a fresh ACK envelope, EB-11); a stale handle's no-op
  ack never cancels a pending rung. Unsubscribing clears armed rungs.
- **Observability.** `getStats()` exposes `ladderPending` (messages with
  an armed rung) and `ladderAttempts` (cumulative rung deliveries fired).
- **Revisable — and now enableable — after subscribe (EB-270, enable
  half EB-539, via
  `setRetryLadder(subId, delays | null)`).** Only a reliable subscriber
  that already opted into a ladder can be revised, and a reliable
  subscriber that opted into a dead-letter queue without a ladder can
  gain one live — only the ladder instance is replaced (delays are
  defensively copied): an already-armed rung still fires once on its
  old delay, and the next rung arms from the new ladder — a degraded
  pause re-arms the same rung from the live ladder too — while pending
  rungs, messages, sequences, TTL deadlines, and redelivery counts are
  untouched. `null` or an empty array clears the ladder back to
  immediate dead-lettering on budget exhaustion, except that an
  already-armed rung still fires once and dead-letters on its failure.
  A clear is no longer terminal: a later call with a non-empty array
  installs a fresh ladder, and `null` or an empty array on a subscriber
  that never had a ladder is a silent no-op with no audit. An enable
  only arms budget exhaustions after it lands — a message that already
  dead-lettered while ladderless stays dead-lettered. Fail-closed
  (unknown, non-reliable, or DLQ-less subscribers, illegal delays, and
  `undefined` all throw `RangeError` with the live ladder and audit log
  untouched); every success is audited as `retry_ladder_revised`
  (`{ retryLadder: number[] | null, oldRetryLadder: number[] | null }`,
  `null` for `oldRetryLadder` on an enable).
  (Real-time systems: reliable delivery.)
- **Bus-level default (EB-525, via
  `setDefaultRetryLadder(delays | null)` / `getDefaultRetryLadder()`).**
  A fleet-wide default ladder for new reliable subscribers that opt
  into a dead-letter queue and omit `retryLadder` — one call retunes
  the pre-DLQ rhythm for every future subscriber. The priority chain
  is explicit `retryLadder` > bus default > disabled, and an explicit
  empty array still disables the ladder even while a default is
  installed. The default never enables a dead-letter queue: a
  subscriber that does not pass `deadLetter` still has none. A
  revision only affects subscribers created after it — a subscriber
  keeps the ladder it was baked with, and `setRetryLadder` still
  revises one subscriber at a time without touching the bus default
  (a default-baked subscriber can still be revised per subscriber,
  and a clear can still be followed by a fresh enable, EB-539). Fail-closed
  (illegal rungs and `undefined` throw `RangeError` with the live
  default untouched); a re-affirmed default is a silent no-op.
  Every success is audited as `default_retry_ladder_revised`
  (`{ previous: number[] | null, retryLadder: number[] | null }`).
- **Orthogonal to EB-47 hotspot detection.** A rung redelivery re-enters
  the normal pipeline, so a keyed message that keeps missing its
  predecessor keeps tripping the hotspot threshold per rung — expected:
  the hotspot still describes the ordering stall, not the ladder.

## Bus-wide fan-out pressure budget (EB-156)

```ts
const bus = new EventBus({ maxPendingMessages: 100_000 });
```

Per-subscriber queue waterlines (EB-02) bound each slow consumer, and
per-topic publish rate limits (EB-19) bound each hot producer — but a
hot topic times a large subscriber base can still pile unbounded backlog
*bus-wide* and OOM the process. The pressure budget is the third layer of
the defense: subscriber waterline → topic rate limit → bus budget.

Semantics:

- **Atomic admission shed.** When admitting a publish would push the live
  subscriber-queue backlog past the budget, the whole publish is shed in
  the admission phase: it returns 0, fans out to nobody, writes nothing
  to the durable log, consumes no sequence number (subscribers see no
  gap), and burns no rate-limit token. Internal health traffic
  (admission-DLQ records, EB-139) bypasses the budget — it must never be
  shed by the load it reports on.
- **Conservative width.** The gate estimates each publish's queue
  insertions as the matched production deliveries (one per matched
  subscriber; one per matched consumer group — the assignee takes it, so
  group/namespace/bridge members count through their assignee's queue;
  shadow mirrors excluded). Filters and sampling can only reduce the real
  insertions, so the budget errs on the safe side. A publish that matches
  nobody is never shed. The live backlog is read off the lane counters —
  zero scan cost — and the width scan runs only when a budget is
  configured, so the unlimited default pays nothing.
- **Atomic batches.** `publishAtomic` checks the batch's total width
  after shadow admission and before anything commits: the whole batch is
  admitted or the whole batch is rejected (`rejected.reason 'pressure'`),
  zero partial fan-out.
- **Runtime tunable.** `setMaxPendingMessages(n)` retunes live
  (`undefined` restores unlimited); lowering the budget never discards
  in-flight backlog — it drains naturally while new publishes shed.
  Illegal values throw `RangeError`. `getMaxPendingMessages()`
  (EB-650) reads back the live effective budget — `undefined` when
  unlimited, `0` for the shed-everything budget — so a retune can be
  confirmed without replaying the audit log.
- **Reconcilable.** The shed counts in the topic's `rejectedMessages` and
  in `BusStats.pendingPressure`, and fires `onAdmissionRejected` with
  reason `'pressure'` — the EB-39 reconciliation channel, with its own
  vocabulary entry alongside the other admission gates.

## Bridge transport health probe (EB-168)

**Opt-in.** The cross-process bridge (EB-51) swallows mirror failures by
design — the bus keeps serving locally — which leaves operators blind: a
dead transport looks exactly like a healthy one until the peer stops
receiving. The health monitor adds the signal:

```ts
const bus = new EventBus({
  bridge: {
    transport,
    health: {
      intervalMs: 30_000, // probe interval (default 30000)
      failureThreshold: 3, // consecutive failures before pausing (default 3)
    },
  },
});
```

Every mirror outcome feeds the monitor (success resets the
consecutive-failure counter, failure increments it), and a periodic probe
runs on top: the transport's own `probe()` when it implements one, else an
envelope round-trip — a real probe envelope published through
`transport.publish`, where the transport's accept vs. reject is the
signal. At the threshold the bridge is marked `unhealthy` and outbound
mirroring pauses; the next successful probe marks it `healthy` again and
mirroring resumes for new publishes. `getStats().bridge.health` reports
`{ state, lastProbeAt?, consecutiveFailures }` (`'disabled'` when
unconfigured), and the transitions are audited as `bridge_unhealthy` /
`bridge_recovered` in the subscription audit log.

Semantics notes:

- Pausing is outbound-only: local delivery is unaffected, and paused
  mirrors are not queued — mirroring is best-effort, so the outage window
  simply is not mirrored. Recovery is probe-driven (a paused bridge
  attempts no mirrors).
- Probe envelopes are real envelopes on the `__bridge.probe` topic: peers
  admit them through the normal path and fan them out to zero subscribers
  (a `**` subscriber would observe them — the topic name is the
  contract). With a custom `probe()` no envelope is ever sent.
- Honesty note: the envelope round-trip only measures the transport's
  publish path — a transport that swallows broker failures internally will
  always look healthy. Production transports should implement `probe()`.
- The probe timer is unref'd (never holds the process open) and stops on
  `bus.close()`. Disabled by default: without `bridge.health` the mirror
  path is byte-for-byte the EB-51 behavior. Invalid options throw
  `RangeError` from the constructor.

Retune live with `bus.setBridgeHealth({ intervalMs?, failureThreshold? })`
(EB-305): only the fields provided move, the rest keep their live values —
a moved interval clears and re-arms the probe timer at the new interval
with no extra probe fired (a probe already in flight re-arms itself at the
new interval, and a threshold-only revision leaves the pending probe's
countdown untouched), and a revised threshold governs from the next
failure onward (a tightened threshold trips on the next failure past it,
a loosened one needs more failures from here on); the health state is
untouched — the consecutive-failure counter, the last-probe timestamp,
and the healthy/unhealthy state all survive a revision. A bus whose
`bridge` is configured but never opted into `bridge.health` gains a
monitor live on the first call (EB-550): `{}` takes the construction
defaults (30000ms / 3), the fresh monitor starts healthy with zero
consecutive failures, mirror failures before the enable are never
counted, and the first probe fires after one full interval; the old
values in the audit are `null`. A bus with no `bridge` at all still
refuses (`RangeError`), as does a closed bus; `null` on a
never-enabled bus is a silent no-op. Illegal values fail closed with
the live tuning untouched; an identical or empty revision is a no-op
with no audit. Audited as `bridge_health_revised` (old and new values).

## Rebalance debounce: storm protection for consumer groups (EB-169)

**Opt-in.** A group whose members flap — rolling restarts, deploy waves,
autoscaler churn — fires one rebalance event per membership change, and
every event makes each member re-derive its local assignment state. Pass
`rebalanceDebounceMs` in `GroupSubscribeOptions` (`src/rebounce.ts`) and
the window merges them, Kafka-`rebalance-delay`-style:

```ts
const member = bus.subscribeToGroup('orders', 'orders.events', onOrder, {
  rebalanceDebounceMs: 500, // merge changes within 500ms into one rebalance
  onRebalance: (e) => {
    // e.suppressedRebalances: how many changes were absorbed into this window
  },
});
```

The first change opens the window; further changes inside it are
absorbed (counted, not fired); when the window ends a single merged
rebalance event fires, built from the then-current roster. The merged
event's `trigger`/`memberId` name the latest absorbed change, and
`suppressedRebalances` counts the changes absorbed after the
window-opening one (`0` for a lone change).

Semantics notes:

- Only the event stream is merged. Roster mutation, partition-assignment
  recomputation, backlog replay to new owners and handoff-linger windows
  still run eagerly per change — the final assignment after a window is
  identical to what sequential rebalances would have produced. For
  partitioned groups the merged event's `partitionRebalance` carries the
  post-window assignment plus the *net* migration since the previous
  emission.
- Static membership (EB-104) composes cleanly: a static member's
  session-takeover reclaim fires no rebalance at all, so it is never
  counted as churn. Static session *expiry* is a real leave and is
  debounced like any other.
- The window is group-level, fixed by the first member that specifies
  it: a later member specifying a different value throws `RangeError`
  and its subscription is rolled back (members that omit it inherit the
  group's window). A non-finite or negative value throws `RangeError` at
  `subscribeToGroup`, before anything registers.
- Retune live with `bus.setGroupRebalanceDebounce(groupId, pattern,
  windowMs | undefined)` (EB-333): only the window moves — the roster,
  the partition assignment, the assignor, and the member subscriptions
  are untouched, and no rebalance fires for the revision itself. A
  window already armed keeps the timer it was armed with and flushes at
  the old value; the new window governs the next window opened after
  the revision. Passing `undefined` (or `0`, the construction-time "no
  debounce" spelling) clears the window back to immediate rebalances,
  and a group that never debounced can be opted in this way. It is
  fail-closed (an empty groupId or pattern, a non-finite or negative
  window, or a group the bus does not currently hold — never joined, or
  fully drained — throws `RangeError` with the live window and the
  audit log untouched), and a revision identical to the current window
  (including clearing an already-undebounced group) is a no-op with no
  audit. Audited as `group_rebalance_debounce_revised` (`{ windowMs:
  <number> | null, oldWindowMs: <number> | null }`, `null` when the
  group is undebounced; `groupId` / `pattern` ride on the event
  itself, like `rebalance`).
- Bus-level default (EB-469, via
  `setGroupDefaultRebalanceDebounce(windowMs | null, actor =
  'system')`): a new group whose joining member omits
  `rebalanceDebounceMs` takes the live bus default instead of
  running with immediate rebalances — `null` (or `0`, the "no
  debounce" spelling) clears it back to unset. An explicit window
  always wins, including explicit `0`; a live group keeps the window
  it was configured with, and a drained group recreated later takes
  the default then in effect. Audited as
  `group_default_rebalance_debounce_revised` (`{ previous, windowMs
  }`, `null` when unset).
- If the group fully drains mid-window, the pending window is dropped
  without flushing — a window never fires into the next generation's
  roster. The membership facts remain in the per-change
  `group_join`/`group_leave` audit entries.
- The window timer is unref'd wall-clock time (same rationale as
  `sessionTimeoutMs`: a liveness bound must fire while the bus is idle)
  and is dropped on `bus.close()`. Without the opt-in, rebalance events
  and their audit entries are byte-identical to before — the
  `suppressedRebalances` field is only present on debounced events.

## CEP sequence detection (EB-170)

Flink-CEP-style sequence patterns over admitted publishes:

```ts
bus.defineSequence({
  id: 'login-flow',
  steps: [{ topic: 'user.login' }, { topic: 'user.purchase' }],
  withinMs: 10_000,
});
bus.subscribe('cep.login-flow', (msg) => {
  const { patternId, key, events, durationMs, at } = msg.payload;
  // events: the matched messages in step order
});
```

Semantics notes:

- Steps match against the alias-resolved concrete topic (`*` one segment,
  `**` any run of segments, other segments literal).
- Correlation defaults to the publish key (`msg.key ?? ''`), so "the same
  key saw A then B" is the primitive; pass `keyOf` to correlate on a
  payload field or a header instead.
- One observation per admitted publish — after the admission gates and
  sequence assignment, before compression rewrites the envelope — so the
  engine sees the raw application payload with a final sequence number.
  Rejected or shed publishes never feed pattern detection.
- A partial older than `withinMs` can never complete: it is dropped lazily
  on the next observation (no background timer — an idle bus burns no
  CPU). Memory is bounded per pattern by `maxPartialMatches` (default
  1000): the oldest partial is evicted first.
- A completed match is emitted on `cep.<patternId>` as a first-class
  admitted publish (sequence number, durable log, subscriber fan-out).
  Match events never re-enter pattern detection (`cepDerived`) — a match
  can never trigger itself, and patterns never observe each other's
  derived traffic. A *direct* publish to `cep.<id>` is ordinary traffic
  and matches normally.
- **Absence / negation steps (EB-174)** — a step with `absence: true`
  fires when the awaited event does *not* arrive. Order placed but never
  paid:

  ```ts
  bus.defineSequence({
    id: 'unpaid-order',
    steps: [
      { topic: 'order.placed' },
      { topic: 'order.paid', absence: true, absenceMs: 3_600_000 },
    ],
    withinMs: 3_600_000,
  });
  bus.subscribe('cep.unpaid-order', (msg) => {
    const { patternId, key, absences } = msg.payload;
    // absences: [{ stepIndex: 1, topic: 'order.paid', windowMs: 3600000 }]
  });
  ```

  When a partial reaches an absence step, the engine arms an unref'd
  deadline timer (`absenceMs`, default: the pattern's `withinMs`). If a
  message matching the step's topic arrives for the key first, the
  partial is killed — the absence can never fire. If the deadline
  passes event-free, the absence is recorded and the partial advances
  (completing the pattern when the absence step was last); the derived
  match carries `absences` (absent for purely positive matches).
  Absence steps compose with positive steps mid-pattern (`A, NOT B, C`)
  and chain (`A, NOT B, NOT C`); per-key state machines keep keys
  isolated. The deadline guard compares the ARMED window against the
  LIVE `withinMs` (EB-379), not the fire time: when the bus was idle and
  the timer fires late (millisecond rounding / event-loop jitter), the
  absence still derives — the event-free window really elapsed, only
  delivery was late — and `durationMs` records the actual late-fire
  time. The same deadline is evaluated on every observation (EB-380):
  a message arriving after the armed deadline but before the late timer
  fired settles the absence first (disarming the timer, so a stale fire
  records nothing twice), then is matched against the advanced step —
  only an arrival before the deadline kills. A message arriving after
  both the deadline and the live `withinMs` is swept first and derives
  nothing. A partial drops only when its armed window exceeds the live
  window (an explicit `absenceMs` wider than `withinMs`, or a live
  shrink under EB-297); `absences[].windowMs` records the armed value.
  The first step can never be an absence step
  (`RangeError` — there is no anchor to start the window from), and a
  non-positive `absenceMs` throws `RangeError`.
- `defineSequence` validates eagerly: fewer than two steps, a non-positive
  `withinMs`, an invalid id (must match `/^[A-Za-z0-9_-]{1,64}$/` so the
  derived topic stays one dot-segment) or a duplicate id throw `RangeError`
  before anything is registered. `clearSequence(id)` removes a pattern,
  drops its partials, and disarms pending absence deadlines.
- Retune live with `updateCepSequencePattern(id, { withinMs?,
  maxPartialMatches? })` (EB-297): only the fields provided move, the
  steps / correlation key / id are immutable, and the new values govern
  from the next observation — shrinking `withinMs` expires in-flight
  partials on the next observation's lazy sweep, widening it extends
  their life, and tightening `maxPartialMatches` evicts the oldest
  partials on the next new partial. An absence step without an explicit
  `absenceMs` follows the live `withinMs` from the next arming; an
  already-armed deadline is guarded by its armed window against the
  live window on fire (EB-379) — it derives when the armed window still
  fits, even if the timer fires late, and drops only when the live
  window shrank below it — and the same deadline is evaluated on
  observation (EB-380): a message arriving after the armed deadline but
  before the late timer fired settles first, then is matched against the
  advanced step. Unknown
  ids and illegal values throw `RangeError` with the live values
  untouched; an identical or empty revision is a no-op with no audit.
  Audited as `cep_sequence_pattern_revised` (the `pattern` field carries
  the pattern id; old and new values in `detail`).
- Retune one absence step's window live with
  `updateCepAbsenceWindow(id, stepIndex, absenceMs)` (EB-382): the last
  define-time knob that previously needed a clear + define rebuild
  (and its in-flight partials lost) — an operator retuning "order
  placed, never paid" from a misfiring 50 ms window without dropping
  the partials already waiting. `null` clears the explicit value, so
  the step follows the live `withinMs` from the next arming. Only that
  step's `absenceMs` moves — the steps, the topic, the absence switch,
  the correlation key, and the id are immutable, and `withinMs` /
  `maxPartialMatches` still move only through
  `updateCepSequencePattern` (EB-297). The new value governs from the
  next arming: an already-armed deadline keeps its armed window
  (EB-379 — no timer is reset, no armed deadline rewritten), a chained
  absence step re-arms at the new value when the previous absence
  settles, and the EB-379 guard is unchanged — an explicit `absenceMs`
  wider than the live `withinMs` still drops at settle instead of
  deriving. A paused pattern revises like any other, and the new value
  governs the re-arm on resume. `getCepAbsenceWindow(id, stepIndex)`
  reads the live explicit value, or `undefined` while the step follows
  `withinMs`. Unknown ids, out-of-range steps, non-absence steps, and
  illegal values (the define-time rule: a positive finite number, or
  `null` to clear) throw `RangeError` with the live value untouched; a
  same-value revision is a no-op with no audit; a closed bus refuses
  the revision (EB-154). Audited as `cep_absence_window_revised` (the
  `pattern` field carries the pattern id; `{ stepIndex, absenceMs,
  oldAbsenceMs }` in `detail`).
- Pause live with `setCepSequencePatternPaused(id, paused)` (EB-381):
  the silence switch for a noisy pattern in an alert storm, no clear +
  define rebuild. While paused the pattern is skipped wholesale — no
  sweep, no advance, no new partial, no absence evaluation — so its
  in-flight partials freeze in place (a partial past `withinMs` stays
  frozen until the next observation after resume settles it against the
  live window) and its armed absence deadlines are disarmed without
  killing the partials; resume re-arms the deadlines of partials
  waiting at absence steps from the resume moment, at the step's
  `absenceMs` or the live `withinMs` (a revision made while paused
  governs the re-arm), and derives nothing itself — only the next
  message evaluates again. Pause is not protection: `clearSequence`
  still discards a paused pattern's partials, and
  `updateCepSequencePattern` still retunes a paused pattern.
  `isCepSequencePatternPaused(id)` reads the switch. Unknown ids and a
  non-boolean `paused` throw `RangeError`; setting the value the
  pattern already has is a no-op with no audit. Audited as
  `cep_sequence_pattern_paused` (the `pattern` field carries the pattern
  id; `{ paused }` in `detail`).
- `getStats().cep` → `{ activePatterns, partialMatches, matches,
  absencePatterns, absenceMatches, pausedPatterns }` (present once a
  pattern was defined; the engine persists for the bus's lifetime, so
  clearing every pattern leaves zero counts).
- Prometheus: `eventbus_cep_patterns`, `eventbus_cep_partial_matches`,
  `eventbus_cep_matches_total`, `eventbus_cep_absence_patterns`,
  `eventbus_cep_absence_matches_total`, `eventbus_cep_paused_patterns` —
  rendered only once a pattern was defined.

## Stream joins (EB-187)

Flink-interval-join-style correlation of two streams by key inside a
sliding time window — the order/payment reconciliation primitive:

```ts
const joinId = bus.joinTopics(
  { left: 'orders.*', right: 'payments.*' },
  {
    on: (msg) => msg.payload.orderId, // correlation key
    windowMs: 60_000,
    how: 'inner', // or 'left'
    outputTopic: 'recon.joined',
  },
);
bus.subscribe('recon.joined', (msg) => {
  const { key, left, right, leftSeq, rightSeq, windowStart } = msg.payload;
});
bus.leaveJoin(joinId); // stops the sweep timer, drops buffered state
```

Semantics notes:

- Every admitted publish is observed once: the arrival probes the
  *opposite* side's buffer for same-key entries whose effective
  timestamp (`msg.eventTime ??` observation time) falls in
  `[arrivalTs - windowMs, arrivalTs]`. Each matching pair emits exactly
  once — the arrival probes before buffering itself, so a pair is never
  double-emitted.
- `how: 'inner'` emits only on a hit; `how: 'left'` also emits left
  arrivals with no in-window right peer (`right: null`,
  `rightSeq: null`).
- Window buffers are bounded per key per side by `maxBufferedPerKey`
  (default 1000): the oldest entry is evicted first, counted in
  `joinEvicted`. Entries older than `now - windowMs` are swept lazily
  on every observation and by an unref'd periodic timer, so an idle bus
  holds no stale state and never holds the process open.
- An arrival whose effective time is older than `now - windowMs` can
  never match — it is dropped and counted in `joinLate`, never
  buffered.
- Join outputs are first-class admitted publishes (sequence number,
  durable log, subscriber fan-out) carrying lineage metadata
  (`{ joinId, key, left, right, leftSeq, rightSeq, windowStart,
  joinedAt }`). They never re-enter join observation (`joinDerived`) —
  one hop, so a join can never trigger itself — while CEP sequence
  patterns still observe them.
- A throwing key function is error-isolated: the message is skipped and
  counted in `keyErrors`.
- Orthogonality: EB-73's subscriber-side tumbling aggregation composes
  freely (it runs per subscriber at delivery time; a join output topic
  can itself be window-aggregated), and EB-59's watermark is a
  per-topic lateness *measure* while the join window is an
  arrival-pairing *predicate* — both read `eventTime` when present,
  neither changes the other's semantics.
- Validation (`RangeError` before anything registers): empty
  topics/outputTopic, non-function `on`, non-positive-finite
  `windowMs`, `how` outside `'inner'|'left'`, non-positive-integer
  `maxBufferedPerKey`, duplicate join ids.
- Retune live with `bus.setStreamJoinWindow(joinId, windowMs)`
  (EB-336): only the window moves — the join's topics, key function,
  flavor, output topic, and `maxBufferedPerKey` are untouched, and the
  buffered entries stay put. The new value governs only arrivals after
  the revision: widening expands the pairing range and the lateness
  horizon, narrowing shrinks both but does not evict buffered entries
  immediately (the next observation or sweep trims them against the new
  horizon), and the sweep timer is re-armed at `min(new windowMs,
  60s)`. A pair already derived is never re-derived or withdrawn. It is
  fail-closed (an empty or unknown join id, or a non-positive-finite
  window, throws `RangeError` with the live window and the audit log
  untouched), and a revision identical to the current window is a no-op
  with no audit. Audited as `stream_join_window_revised`
  (`{ joinId: <string>, windowMs: <number>, oldWindowMs: <number> }`).
  `getStats().joins` reports the live window immediately.
- Retune the memory bound live with
  `bus.setStreamJoinMaxBufferedPerKey(joinId, maxBufferedPerKey)`
  (EB-345): only the cap moves — the join's topics, key function,
  flavor, output topic, and `windowMs` are untouched, and the buffered
  entries stay put. The new value governs only arrivals after the
  revision: tightening does not evict immediately (the capacity loop
  trims the key's list down to the new bound, oldest first, only on
  that key's next arrival), while loosening expands the capacity at
  once — so an operator can shed memory pressure on a hot
  order/payment reconciliation key without dropping in-flight
  correlation state, then raise the bound again when the burst passes.
  The sweep timer is untouched (its interval depends only on
  `windowMs`). A pair already derived is never re-derived or
  withdrawn. It is fail-closed (an empty or unknown join id, or a
  non-positive-integer bound, throws `RangeError` with the live bound
  and the audit log untouched), and a revision identical to the current
  bound is a no-op with no audit. Audited as
  `stream_join_max_buffered_per_key_revised`
  (`{ joinId: <string>, maxBufferedPerKey: <number>,
  oldMaxBufferedPerKey: <number> }`).
  `getStats().joins` reports the live bound immediately.
- Retune the join flavor live with
  `bus.setStreamJoinHow(joinId, how)` (EB-383): only the flavor
  moves — the join's topics, key function, output topic, `windowMs`,
  and `maxBufferedPerKey` are untouched, and the buffered entries
  stay put. The new value governs only arrivals after the revision:
  flipping inner→left makes the next unmatched left arrival derive a
  `right: null` row (a buffered left entry is never backfilled — a
  left-outer row is derived only at arrival time), while flipping
  left→inner makes the next unmatched left arrival only buffer, so an
  operator can open the tap on unmatched orders while the payments
  stream stalls and close it again when the flood of null rows is no
  longer wanted. A right arrival never derives a null row on either
  side of a flip. A pair already derived is never re-derived or
  withdrawn, and pairing itself is unaffected — a buffered left entry
  still pairs with its later right arrival under either flavor. The
  sweep timer is untouched (its interval depends only on `windowMs`).
  It is fail-closed (an empty or unknown join id, or a flavor outside
  `'inner'`/`'left'`, throws `RangeError` with the live flavor and the
  audit log untouched), and a revision identical to the current flavor
  is a no-op with no audit. Audited as `stream_join_how_revised`
  (`{ joinId: <string>, how: <string>, oldHow: <string> }`).
  `getStats().joins` reports the live flavor immediately.
- `getStats().joins` → per-join `{ joined, joinLate, joinEvicted,
  keyErrors, bufferedLeft, bufferedRight }` (present once a join was
  defined); globals `totalStreamJoinMatches` / `totalStreamJoinLate` /
  `totalStreamJoinEvicted` feed the Prometheus exposition as
  `eventbus_stream_join_matches_total`,
  `eventbus_stream_join_late_total`, and
  `eventbus_stream_join_evicted_total`.

## Materialized state store / KTable (EB-171)

The query side of keyed publish — every admitted keyed publish updates the
per-(topic, key) latest value, readable without touching subscriber queues
(the EB-26 keyed-compaction dual: the log keeps the latest per key on
disk, the store keeps it in memory for reads):

```ts
bus.enableStateStore({ maxKeys: 10_000, changelogTopic: 'state.changelog' });
bus.publish('orders', { status: 'paid' }, { key: 'o1' });
bus.getState('orders', 'o1');
// → { topic: 'orders', key: 'o1', value: { status: 'paid' },
//     seq: 2, at: <bus clock>, version: 2 }
bus.scanState('orders', 'o'); // deterministic (topic, key) order
```

Semantics notes:

- One update per admitted keyed publish, at the same admission point as
  CEP (raw payload, final sequence number). Rejected or shed publishes
  never touch the table; unkeyed publishes never create rows.
- `version` is a per-(topic, key) update counter starting at 1 — the
  changelog consumer's ordering key.
- `maxKeys` (default 10000) bounds the table: the least-recently-updated
  key is evicted first, counted in `getStats().stateStore.evictedKeys`.
  Retune the bound live with `setStateStoreMaxKeys(maxKeys, actor?)`
  (EB-329): only the bound moves — surviving rows keep their content,
  `version` and `seq`, and the changelog topic is untouched. Tightening
  evicts the least-recently-updated rows down to the new bound
  immediately (counted in `evictedKeys`); loosening only raises the
  ceiling. A bus whose state store is not enabled throws `RangeError`,
  as does a non-positive-integer bound; an identical revision is a
  no-op with no audit. Audited as `state_store_max_keys_revised`
  (`{ maxKeys, oldMaxKeys, evictedKeys }`).
- `changelogTopic` (opt-in) receives one record per update:
  `{ topic, key, value, oldValue, seq, at, version }`. Changelog records
  are *unkeyed* — they can never feed back into the store (the key rides
  in the payload instead) — but are otherwise ordinary admitted publishes
  (counted, logged, fanned out).
- Retune the changelog destination live with
  `setStateStoreChangelogTopic(topic, actor?)` (EB-463): only the
  destination moves — rows, `version`, `seq`, and `maxKeys` are untouched,
  records already fanned out stay on the old topic, and the new topic
  governs from the next update. A store with no changelog topic can opt
  in live; passing `null` clears the topic so updates still land in the
  table but no changelog record is fanned out. A bus whose state store is
  not enabled throws `RangeError`, as does a non-string or empty topic;
  an identical revision is a no-op with no audit. Audited as
  `state_store_changelog_topic_revised`
  (`{ changelogTopic, oldChangelogTopic }`, `null` on either side meaning
  "no topic"). `getStateStoreChangelogTopic()` returns the live topic
  (or `undefined`).
- Restart recovery: with `durableLogDir`, `enableStateStore` rebuilds the
  table from the log's latest per-(topic, key) records (live segments
  only — archived segments predate them; TTL-expired records stay dead;
  compressed envelopes inflate exactly like replay; namespace child logs
  are rebuilt too). Restore replays history, so a rebuilt row's `version`
  counts the replayed updates. A record whose preset dictionary is not
  registered on the restoring bus fails closed, exactly like replay — and
  the enable itself aborts with zero partial state.
- Enabling twice throws `RangeError` (fail-fast); invalid options throw
  before anything is enabled.
- `getStats().stateStore` → `{ keys, evictedKeys, maxKeys }` (present only when
  enabled; `maxKeys` is the live bound).
- Prometheus: `eventbus_statestore_keys`,
  `eventbus_statestore_evicted_keys_total` (rendered only when enabled).

## Conditional publish — compare-and-set (EB-212)

`publishCompareAndSet(topic, key, expected, payload)` reads the
materialized state store (EB-171) for `(topic, key)` and only runs the
normal publish pipeline when the row matches `expected` — the
lock-free primitive for distributed config rollout and keyed state
synchronization (read value + version, compute next, publish only if
the key did not move):

```ts
bus.enableStateStore();
bus.publish('cfg.service', { replicas: 1 }, { key: 'deploy' }); // version 1
bus.publishCompareAndSet('cfg.service', 'deploy', { version: 1 }, { replicas: 2 });
// → { admitted: true, accepted: 1, seq: 2 } — row is now version 2
bus.publishCompareAndSet('cfg.service', 'deploy', { version: 1 }, { replicas: 3 });
// → { admitted: false, reason: 'cas-mismatch', accepted: 0,
//     expectedVersion: 1, actualVersion: 2 }
```

`expected` takes two forms (or both — they AND): `{ version: n }`
(the row's update counter; a missing row reads as version 0, so
`{ version: 0 }` is the create-if-absent guard) and `{ value: v }`
(structural equality against the row's latest value — object key
order insignificant, typed arrays byte-wise, `NaN` equals `NaN`; a
missing row reads as `undefined`).

The compare and the publish run synchronously in one call stack — no
await, no event-loop turn in between — so the check and the admission
share a critical section (TOCTOU-safe on the event-loop model). On a
match the publish is an ordinary keyed publish: it advances the row's
version and composes with EB-26 keyed compaction and EB-36 keyed
ordering, and every admission gate still applies (a matching compare
followed by a schema rejection reports `reason: 'schema'`, not
`'cas-mismatch'`).

A mismatch is a publish-side admission rejection: no sequence number
consumed, nothing written to the durable log, no rate-limit budget
burned. It counts in `TopicStats.casMismatches` /
`BusStats.casMismatches` and fires `onAdmissionRejected` with reason
`'cas-mismatch'` (the EB-39 unified channel); a version-predicate
mismatch also reports `expectedVersion` / `actualVersion` for retry.
Prometheus: `eventbus_cas_mismatch_total`. Requires
`enableStateStore` (`RangeError` fail-fast without it); `key` is
required and non-empty. Namespace publishes address the
namespace-scoped row.

## In-memory lookback for late joiners (EB-176)

`setTopicLookback(topicPattern, { lookbackCount?, lookbackMs? })` retains
the most recent admitted messages per matching topic in a bounded
in-memory ring buffer — no `durableLogDir` needed. A subscriber that
joins later immediately receives the retained history at subscribe time,
in true publish order:

```ts
bus.setTopicLookback('market.*', { lookbackCount: 100 }); // last 100 per topic
bus.setTopicLookback('alerts', { lookbackMs: 60_000 }); // last 60s
bus.publish('market.btc', tick); // ... ticks flow ...
// A consumer joining now gets the last 100 ticks instantly:
bus.subscribe('market.*', onTick);
```

Semantics:

- **Opt-in per topic.** Only topics matching a rule retain anything;
  unconfigured topics pay a single map-size check per publish. At least
  one bound is required; illegal values (`lookbackCount` not a positive
  integer, `lookbackMs` not a positive finite number, empty pattern)
  throw `RangeError` before anything is mutated.
- **Match resolution mirrors `setTopicTtl`**: an exact-topic rule wins
  over any pattern; between patterns the earliest-registered rule wins.
  Re-setting a rule replaces it and immediately re-trims (or drops) the
  affected buffers; `clearTopicLookback(pattern)` removes the rule and
  drops buffers of topics that no longer match any rule.
- **Live semantics on replay.** Buffered records walk the same
  `admitReplayRecords` path as a durable-log resume: original sequence
  numbers (no false gaps), TTL deadlines (expired records are dropped as
  expired, never resurrected), content/header filters, compression
  (replayed inflated), keyed/causal baselines, the retained-snapshot
  dedup, and the subscriber's backpressure policy all apply unchanged.
- **Orthogonal to durable resume.** The replay runs only when the
  subscription carries no `resumeFromSeq`/`resumeFromTime` cursor — the
  two backfill sources never double-deliver. Shadow subscribers (EB-63)
  are live-traffic taps and never backfill.
- **Observability.** `getStats().lookbackBuffers` reports
  `{ rules, topics, messages }`.

Memory note: each retained message holds its (wire) payload by
reference, bounded per topic by the rule — but topic cardinality is
unbounded, so a broad rule (e.g. `**`) retains up to `lookbackCount`
messages for every distinct topic ever published. Size the rule for the
topics you actually backfill.

## Per-message delivery deadline (EB-177)

`PublishOptions.deadlineAt` sets an absolute delivery deadline for one
message, in milliseconds on the bus clock (`EventBusOptions.now`) — the
end-to-end counterpart of the relative `ttlMs` (EB-149). `deadlineMs`
without `deadlineAt` is a different opt-in: EDF scheduling (EB-204, next
section) — `deadlineAt` wins when both are given. The hard deadline is
absolute, so it rides every hop verbatim: fan-out, backpressure queues,
redeliveries, delayed fan-out, the pre-DLQ retry ladder, durable-log
replay, and the bridge/cluster forwards all enforce the same instant. A
message past its deadline is dropped before delivery and counted in
`expiredMessages` (per-topic and global), exactly like TTL expiry —
drain-time, not an admission rejection, so `onAdmissionRejected` never
fires for it, and the drop surfaces as a sequence gap on the next
delivery.

```ts
// A market quote that is worthless after 500ms, wherever it travels:
bus.publish('market.btc', quote, { deadlineAt: Date.now() + 500 });
```

Semantics:

- **Absolute, never re-stamped.** Unlike `ttlMs`, the deadline is not
  recomputed at any hop — a delayed delivery's wait eats the message's
  life, which is the point. A schedule whose deadline passes before its
  due time is dropped as expired at sweep time, never delivered.
- **Orthogonal to topic TTL.** When both a deadline and a topic TTL
  rule (or a per-message `ttlMs`) apply, the earlier instant wins.
  `deadlineAt` wins over `deadlineMs` when both are given.
- **A past deadline is legal.** The message is admitted, then dropped
  as expired at the first drain — useful for callers computing
  deadlines that may already have passed.
- **Durable.** The effective deadline rides the durable-log record, so
  replay enforces it and a restart never resurrects an expired
  message. Delayed schedules persist it on the schedule record.
- **Composes.** Keyed ordering, compression, filters, and the
  in-memory lookback (EB-176) all see the same deadline; the retry
  ladder requeues the identical message object, so its deadline
  survives redelivery.

Invalid values (non-number, `NaN`, infinite) throw `RangeError` from
the publish entry point before anything is mutated — the same
zero-side-effect convention as the schema rejection. `publishDelayed`
validates `deadlineAt`/`deadlineMs` the same way at schedule time.

## EDF deadline scheduling (EB-204)

`PublishOptions.deadlineMs` **without** `deadlineAt` opts one message
into earliest-deadline-first delivery — the scheduling counterpart of
the hard deadline above. Where the hard deadline says "drop me if I am
late", the EDF deadline says "deliver me as early as you can, and tell
the subscriber when I am late". It is a queue-ordering policy, not an
expiry: the deadline never drops the message — only the topic/message
TTL chain can expire it.

```ts
// Three quotes published out of order; the subscriber sees them
// earliest-deadline-first, not in publish order:
bus.publish('market.btc', q3, { deadlineMs: now + 300 });
bus.publish('market.btc', q1, { deadlineMs: now + 100 });
bus.publish('market.btc', q2, { deadlineMs: now + 200 });
// q1 -> q2 -> q3 at the subscriber, even though q3 was published first.
```

Semantics:

- **Opt-in per message.** Only messages carrying `deadlineMs` (and no
  `deadlineAt`) join EDF scheduling. Messages without a deadline keep
  plain FIFO order — among themselves, and behind the deadline-carrying
  messages (a real-time message always outranks best-effort traffic in
  the drain). `deadlineAt` wins when both are given: the message is then
  a hard-deadline message (EB-177), never EDF.
- **Within-lane, orthogonal to priority lanes (EB-122).** Each
  subscriber's queue drains deadline-carrying messages
  earliest-deadline-first inside its lane; lanes still win across lanes
  — an urgent message with no deadline still beats a normal message
  with an earlier deadline. The drain budget (shaping, throttle,
  credits) is unchanged: EDF reorders which messages the budget covers,
  it never exceeds it.
- **Missed-deadline marking, not dropping.** A message handed to a
  handler at or past its EDF deadline is still delivered, stamped
  `BusMessage.missedDeadline = true` so the subscriber can observe the
  miss (skip a stale quote, flag an SLO breach), and counted in
  `missedDeadlineMessages` (per-topic and global) and the
  `eventbus_missed_deadline_messages_total` Prometheus counter. A
  message delivered before its deadline carries no mark.
- **TTL still wins.** A topic TTL rule or per-message `ttlMs` expiring
  first drops the message as expired (`expiredMessages`) — the drop is
  not a miss and moves no miss counter.
- **Delayed schedules.** `publishDelayed` with `deadlineMs` (and no
  `deadlineAt`) never drops the schedule for passing its deadline at
  sweep time — only the TTL deadline can expire it — and the due-time
  fan-out re-admits the message as EDF-class, so a late fan-out still
  arrives marked `missedDeadline`.
- **Scope.** EDF is a live-delivery-queue policy: it applies to the
  plain and batched drain paths (reliable subscribers included — the
  mark rides `delivery.msg`), but not to the topic-fair drain (EB-135,
  which keeps its own scheduler), shadow drains, or bridge/cluster
  ingress, which re-admit through their own admission. The EDF class
  does not cross the durable log or the wire — replay and remote nodes
  enforce TTL only.
- **Zero-cost when unused.** Queues holding no deadline-carrying
  message drain byte-identically to plain FIFO; the queue's physical
  order never changes (EDF is a drain-time view), so `peekOldest` and
  migration snapshots keep their FIFO meaning.
- **Sequence numbers stay publish-order.** `seq` is assigned at
  admission, so EDF reordering surfaces as out-of-order `seq` at the
  subscriber — the gap detector sees it as redelivery-order, never a
  phantom gap. Keep one deadline class per causal chain if strict
  in-order processing matters.

## Per-subscriber redelivery backoff (EB-220)

`ReliableSubscribeOptions.redeliveryBackoff` spaces a reliable
subscriber's in-budget redeliveries: instead of requeueing a nacked /
ack-timed-out message immediately, the bus waits an exponentially
growing delay — first redelivery `baseMs`, then `baseMs * 2`,
`baseMs * 4`, … capped at `capMs` — before the message is requeued.
A downstream that flaps (up just long enough to accept a delivery,
down again before it can process it) gets breathing room between
attempts instead of being hammered by its own redeliveries at full
speed.

```ts
const sub = bus.subscribeReliable('orders', (d) => {
  try {
    process(d.message);
    d.ack();
  } catch {
    d.nack(); // redelivery 1 waits 100ms, then 200ms, then 400ms, …
  }
}, { redeliveryBackoff: { baseMs: 100, capMs: 5000 } });
```

Semantics:

- **Opt-in per reliable subscription, disabled by default.** Without
  the option, `nack()` / ack timeout requeues immediately, exactly as
  before. The option is validated at subscribe time (`RangeError` for
  a missing/illegal `baseMs`, a `capMs` below `baseMs`, or a
  non-boolean `jitter`).
- **Budget-internal only, orthogonal to the retry ladder (EB-155).**
  The backoff spaces redeliveries *inside* the instant redelivery
  budget (`deadLetter.maxRedeliveries`); once the budget is exhausted
  the message walks the ladder's rungs (or dead-letters immediately
  without a ladder) with no extra backoff delay — the backoff never
  delays a dead-lettering.
- **Full jitter, opt-in.** With `jitter: true` each delay is a uniform
  draw from `[0, computed delay)`, so a fleet of subscribers hammering
  the same downstream does not re-synchronize.
- **Same guarantees as an immediate redelivery.** The delayed requeue
  carries the identical message object through the normal pipeline:
  original per-topic `seq` and TTL deadline preserved, dedup bypassed,
  fresh ACK envelope per attempt. A message whose TTL expires while
  waiting is dropped as expired at the hand-off — never resurrected,
  never dead-lettered.
- **In-memory, unref'd timers, cancelled on unsubscribe.** A pending
  backoff never keeps the process alive and never fires for a gone
  subscriber. A graceful drain (`unsubscribe({ drain: true })`) stays
  open while a backoff is pending, so the redelivery still settles
  before teardown. Unlike the ladder, a degraded subscriber (EB-18)
  does not re-arm the delay: the message is already queued by the
  requeue and simply waits out the pause in the backlog.
- **Revisable after subscribe (EB-261, via
  `setRedeliveryBackoff(subId, config | null)`).** A reliable
  subscriber's backoff policy for future redeliveries can be changed
  without re-subscribing — including adding a policy to a subscriber
  created without one — and `null` clears it back to immediate
  requeueing. Delays already armed keep the delay they were armed
  with (a revision never shortens or lengthens a countdown already
  running), mirroring `setAckTimeout` (EB-259) for ack timers. It is
  fail-closed like the others (an unknown or non-reliable subscriber,
  or an illegal config under the EB-220 rules, throws `RangeError`
  with the live policy and the audit log untouched; `undefined` is
  not a clear, only `null` is), and every success is audited as
  `redelivery_backoff_revised`
  (`{ redeliveryBackoff, oldRedeliveryBackoff }`, each the
  normalized config or `null`).
- **Bus-level default (EB-519, via
  `setDefaultRedeliveryBackoff(config | null, actor?)`).** A reliable
  subscriber that omits its own `redeliveryBackoff` falls back to the
  bus default — the precedence chain is subscriber-explicit > bus
  default > immediate redelivery (unset by default, so omitting the
  config still means immediate requeueing). The explicit config is
  taken whole-object, never merged field by field, and `null` at
  subscribe time still throws. The default is baked at subscribe
  time: a later revision never moves an already-subscribed
  subscriber's scheduler or an armed timer, and
  `setRedeliveryBackoff` still revises one live reliable subscriber
  at a time without touching the bus default. Plain subscriptions
  never read it. The config is stored normalized (`capMs` defaulted
  to Infinity, `jitter` to `false`) and the getter returns a copy.
  It is fail-closed (an illegal actor or config throws `RangeError`
  with the live default untouched), a revision identical to the
  current default (compared on the normalized values) is a no-op
  with no audit, and every success is audited as
  `default_redelivery_backoff_revised`
  (`{ previous, redeliveryBackoff }`, each the normalized config or
  `null` when unset).

## Per-key TTL for the keyed-compacted durable log (EB-221)

`setTopicKeyTtl(topicPattern, ttlMs)` reclaims cold state keys from a
keyed-compacted durable log (EB-26): without it, every `(topic, key)`
lives forever, so a state-snapshot log grows with its key space even
when most keys are long dead. With a TTL, a key whose latest message
record is older than `ttlMs` is evicted — its records leave the file
at the next compact, and `readSince` replay skips it even before that
compact runs, so a resubscribing consumer (`resumeFromSeq`) never
resurrects a cold value.

```ts
// State snapshots per device; a device silent for 24h loses its slot.
bus.setTopicKeyTtl('device.state', 24 * 60 * 60 * 1000);
```

Semantics:

- **Opt-in per topic pattern, disabled by default.** Pattern
  resolution mirrors the partition rules: an exact-topic rule wins
  over patterns, and between patterns the earliest-registered rule
  wins. `clearTopicKeyTtl(pattern)` removes a rule; topics that only
  matched it stop expiring keys on their next compact. Rules are
  runtime-only (a restart forgets them — re-set them, like the
  partition rules).
- **Requires a keyed-compacted durable log.** `setTopicKeyTtl`
  throws `RangeError` without `durableLogDir` or without
  `durableLogKeyCompaction`: without latest-per-key semantics there
  is no cold key to evict. Without keyed compaction the TTL is fully
  inert — no eviction, no replay filtering, no counter movement.
- **Eviction at compact time, filtering at read time.** The compact
  drops every record of an evicted key (latest plus superseded dead
  weight) and counts the key in `getStats().durableLog.keyTtlEvicted`.
  `readSince` applies the same cutoff to its merged latest-per-key
  set, so an archived value whose live successor was already evicted
  stays skipped too. A key exactly on the cutoff is kept.
- **Seq baselines survive eviction (EB-36).** Each evicted key leaves
  one seq-0 tombstone carrying the evicted record's `keySeq`, so
  restart recovery reseeds the bus's per-key cursors and a later
  publish for the same key continues its numbering instead of
  renumbering from 1 — per-key publish order never breaks across an
  eviction. Re-eviction replaces the stale tombstone; churned keys
  leave at most one each. Pending delayed-delivery schedules for an
  evicted key are timer intents, not values, and survive compaction
  untouched.
- **Composes with age retention (`maxAgeMs`).** Key-TTL eviction runs
  before age retention in a compact, so a key older than its TTL leaves
  a tombstone even when it would also age out. A key older than
  `maxAgeMs` but younger than its key TTL is retention-dropped
  without a tombstone (the pre-existing `maxAgeMs` behavior) — set the
  key TTL at or below `maxAgeMs` to keep the baseline guarantee for
  every key.

## Request–reply RPC (EB-178)

`EventBus.requestResponse(topic, payload, { timeoutMs })` turns the bus
into an RPC transport: it publishes a request carrying a
`correlationId` and a `replyTo` topic (the reserved `_bus.replies`
inbox), and resolves with the first response's payload. A responder
answers with `EventBus.reply(requestMsg, responsePayload)` — one line,
no manual topic plumbing:

```ts
// Responder: serve RPC on a topic like any other subscription.
bus.subscribe('billing.quote', (msg) => {
  bus.reply(msg, { total: price(msg.payload.items) });
});

// Requester: resolves with { total }, or rejects with RequestTimeoutError.
const quote = await bus.requestResponse('billing.quote', { items }, { timeoutMs: 2000 });
```

Semantics:

- **First response wins.** The bus keeps one lazily-created router
  subscription on `_bus.replies` (shared by every request) that settles
  the pending request for a correlation id exactly once. Duplicate
  responses and late responses (arriving after the request settled or
  timed out) are discarded by correlation id — never delivered twice,
  counted in `getStats().rpc.discardedResponses`.
- **`RequestTimeoutError`.** Rejects when nothing arrives within
  `timeoutMs`; the error carries `correlationId` and `timeoutMs` for
  log correlation. A request whose publish is not admitted (schema
  rejection, rate-limit shed, …) rejects fast with the admission reason
  instead of waiting out the timeout.
- **Bus-level default timeout.** `timeoutMs` (and the whole `opts`
  object) is optional: a bare `requestResponse(topic, payload)` waits
  the live bus default — 5000ms at factory, readable via
  `getRpcDefaultTimeoutMs()` and live-revisable via
  `setRpcDefaultTimeoutMs(timeoutMs, actor = 'system')` (EB-462). A
  revision takes effect only for calls started after it — a request
  already pending keeps the timer it was armed with — and a
  caller-explicit `timeoutMs` always wins over the bus default, in
  both directions. The error of a timed-out call carries the effective
  timeout (the resolved value, per-call or default). There is no
  construction-time option — a restart restores 5000 — and restoring
  the factory default is `setRpcDefaultTimeoutMs(5000)`; a revision
  identical to the current default is a silent no-op. Every real
  change is audited as `rpc_default_timeout_revised`
  (`{ previous_timeout_ms, timeout_ms }`).
- **Manual handshake.** `publish` accepts `correlationId` / `replyTo`
  directly (`PublishOptions`), stamped on `BusMessage.correlationId` /
  `BusMessage.replyTo` for hand-rolled RPC. The lenient `messageId`
  absent-rule applies: non-string/empty/over-1024-char values are
  treated as absent. RPC fields ride the live envelope only — they are
  deliberately not persisted to the durable log (a restarted bus has no
  pending requests to settle).
- **Composes with reliable delivery.** `requestResponse(…, { reliable:
  true })` (or `{ reliable: { ackTimeoutMs } }`) makes the router an
  at-least-once subscription: a response is acked on receipt, so a lost
  ack redelivers instead of losing the reply. Pairs with a responder
  serving the request topic through `subscribeReliable`. The first
  request's reliability choice wins for the bus's lifetime — the router
  is never re-created, which would drop in-flight replies.
- **Settled ids are a bounded ring.** Recently settled correlation ids
  (4096 max, 5-minute TTL) keep discarding late duplicates; older ids
  are forgotten and their stragglers drop as unknown. Both bounds are
  live-tunable without restarting the bus (EB-391):
  `setRpcSettledRetention({ ringSize?, ttlMs? })` retunes the ring
  bound and the TTL from the next prune — a widened ring only affects
  future evictions, a tightened TTL forgets entries older than the new
  TTL at the next read, and entries already settled keep the
  `settledAt` they were recorded with. `getRpcSettledRetention()`
  reads the live values. Partial revisions keep the unmoved field; an
  illegal value throws `RangeError` with the live retention untouched;
  a no-change revision is a silent no-op. Every real change is audited
  as `rpc_settled_retention_revised`
  (`{ previous: { ringSize, ttlMs }, current: { ringSize, ttlMs } }`).
  There is no construction-time option — a restart restores the
  defaults. The per-call `timeoutMs`, the response routing decision,
  and `rpcPending` are untouched.
- **Lifecycle.** The timeout timer is `unref`'d — a pending RPC never
  holds the process open. `close()` rejects every pending request with
  `BusClosedError` instead of leaving it to time out. Stats live under
  `getStats().rpc`: `{ pending, requests, responses, timeouts,
  discardedResponses }`.

A duplicate of an already-pending `correlationId` throws `RangeError`
(the caller's bug — ids must be unique while pending); a non-positive
`timeoutMs` throws `RangeError`.

## Per-topic payload encryption with DEK rotation (EB-179)

Opt-in publish-side confidentiality for sensitive topics
(`src/encrypt.ts`, zero new dependencies — `node:crypto` only): every
admitted publish to a matching topic has its wire bytes sealed with
AES-256-GCM under the topic's data-encryption key (DEK), after
compression. The sealed envelope `{ alg, keyId, iv, data, tag }` is
what hits the durable log and the subscriber queues — payloads are
ciphertext at rest — and delivery decrypts transparently, so handlers
always see the original payload:

```ts
import { randomAes256Key } from 'realtime-event-bus';

bus.setTopicEncryptionKey('payments.*', {
  keys: [{ keyId: 'k1', key: randomAes256Key() }], // keys[0] is the live DEK
  graceMs: 60_000,
});
bus.publish('payments.auth', { pan: '…', amount: 100 }); // sealed on disk

// Rotate: mints a fresh random DEK, retires k1 as of now.
const newKeyId = bus.rotateTopicKey('payments.*'); // -> 'k2'
```

Semantics:

- **Versioned envelopes.** `RotatingDekEncryptor` seals with the live
  key and stamps its `keyId`; decryption selects the key by `keyId`
  and fails loudly on an unknown key id, a keyless envelope, or a
  tampered envelope — never guessing, never returning garbage (the
  WR-11 convention).
- **Graceful rotation.** Retired keys keep decrypting inside `graceMs`
  from their retirement, so in-flight messages sealed just before
  rotation still open. `rotateTopicKey` files a `topic_key_rotated`
  audit event `{ oldKeyId, newKeyId, rotatedAtMs }`; re-setting a rule
  follows the `signing.ts` rotation-stamping convention (dropped keys
  retire as of now, already-retired keys keep their stamp — rotation
  never extends a grace window). The window itself is revisable live
  on a directly-held ring via `RotatingDekEncryptor.setGraceMs(graceMs)`
  (EB-354; the `graceMs` getter reads the live value): widening does
  not resurrect a key already pruned, narrowing refuses on the next
  decrypt, illegal values throw `RangeError`, and re-affirming the
  current window is a no-op. A bus-hosted rule's window is revised by
  re-setting the rule with `setTopicEncryptionKey`, never by calling
  `setGraceMs` on the rule's ring directly (the bus keeps its own
  `graceMs` copy for registration-time pruning and stats export).
- **Fail-closed delivery.** A message that cannot be decrypted (unknown
  key id, retired past grace, no rule, tampered envelope) is dropped —
  never delivered as ciphertext, never as garbage — counted in
  `TopicStats.decryptFailures` (plus the global total) with a
  `decrypt_failed` audit event `{ seq, keyId, reason }`. The loss
  surfaces as a sequence gap: a genuine loss, not a deliberate skip.
- **Pipeline order.** Sealing runs after compression (ciphertext is
  incompressible) and before signing: a per-topic HMAC signature
  (`setTopicSigningKey`), when also configured, covers the sealed
  bytes (encrypt-then-sign), and a `verifySignature` subscriber checks
  those same sealed bytes before decryption. Content filters still
  judge the plaintext — on the live path they run pre-queue on the raw
  payload, and replay opens sealed records before filter evaluation.
- **Per-bus, like signing.** The bridge/mirror re-admits under the
  destination bus's rules, so a hop re-seals under the destination's
  DEK (or travels unsealed when it has none). Match resolution mirrors
  signing: exact-topic rule wins, earliest-registered pattern wins.
- **Observability.** `getStats()` exposes `encryptedMessages` /
  `decryptFailures` globally and per topic; each topic row also
  carries `encryption: { keyIds, liveKeyId, graceMs }` when a rule
  matches — key ids only, never key material.

`setTopicEncryptionKey` throws `RangeError` on an empty pattern, an
empty key list, a malformed/duplicate `keyId`, a non-32-byte key, or a
negative `graceMs`. `rotateTopicKey` targets the registered rule (not
a topic it matches) and throws when none is registered under exactly
that pattern. Clearing a rule (`clearTopicEncryption`) makes queued or
logged sealed messages undecryptable — rotate first and let the grace
window drain when that loss is unacceptable.

## Publish admission latency (EB-182)

Opt-in publish-side admission observability (`src/publishlatency.ts`):
how long the *admission phase* costs per publish, decomposed per
admission gate. The span runs from the first admission gate to the
admission decision (admitted or rejected) — sequence-number
assignment, the durable log, compression and fan-out are past the
decision point and never sampled, so this never double-samples the
EB-31/EB-40/EB-53 delivery-side distributions:

```ts
const bus = new EventBus({
  publishLatency: { windowSize: 1024, slowAdmissionThresholdMs: 50 },
});

bus.setTopicSchema('orders', heavyValidator); // 25ms of validator work
bus.publish('orders', { id: 1 });

const stats = bus.getStats();
stats.publishLatency; // per-topic p50/p95/p99, min/max/mean, slowCount
stats.publishLatencyGates; // per-(topic, gate) breakdown
stats.slowAdmissionTopics; // hotspot ranking by total-span p99 (top 5)
```

Semantics:

- **Total span + per-gate breakdown.** One total-span sample per
  admission decision per topic, plus one sample per executed gate into
  a per-(topic, gate) window. Gates: `webhook`,
  `publisher-rate-limit`, `acl`, `schema`, `size`, `sampling`,
  `pressure`, `tenant-quota`, `global-rate-limit`, `topic-rate-limit`,
  `idempotency-dedup`.
- **All five publish entry points.** `publish`, `publishBatch` (per
  entry), `publishIdempotent` (the pre-`fanOut` ACL check and the
  dedup-table probe, then the admitted path), `publishDelayed` (the
  schedule-time fail-fast gates; the due-time fan-out is pre-admitted,
  so only the topic-rate-limit gate re-runs), and `publishAtomic`
  (one total-span sample per entry through the shadow admission
  verdict).
- **Hotspot identification.** A topic whose schema validator is heavy
  shows a hot `schema` gate while its `acl` gate stays flat; the
  `slowAdmissionTopics` ranking (by total-span p99) is the admission
  equivalent of `slowestSubscribers`.
- **Prometheus.** `eventbus_publish_admission_latency_ms{quantile,topic}`
  (p50/p95/p99), `eventbus_publish_admission_latency_samples{topic}`,
  `eventbus_publish_admission_slow_total{topic}` (samples at or above
  the slow threshold), and
  `eventbus_publish_admission_gate_latency_ms{quantile,topic,gate}`.
- **Zero-cost when off.** Disabled by default: the publish path pays
  one branch per gate and zero clock reads. Latencies come from the bus
  clock (`EventBusOptions.now`), so tests drive deterministic values
  with a controllable clock; a backwards clock clamps samples at 0.

Retune live with `bus.setAdmissionLatency({ windowSize?,
gateWindowSize?, slowAdmissionThresholdMs? })` (EB-304): only the
fields provided move, the rest keep their live values — a tightened
window truncates the oldest samples down to the new bound at the next
recorded sample, and a revised slow threshold counts from the next
sample onward (samples already counted keep the verdict they were
recorded under). A bus that never enabled `publishLatency` gains the
tracker live on the first call instead (EB-549): `{}` takes every
construction default (windows 1024/1024, slow threshold 100ms), a
partial object falls back per field, the fresh tracker starts with an
empty window — publishes admitted before the enable were never
sampled — and the enable is live-only (a restart restores the
unconfigured state). `null` on a never-enabled bus is a silent no-op.
A closed bus refuses the revision and the enable; illegal values fail
closed with the live tuning untouched; an identical or empty revision
is a no-op with no audit. Audited as `admission_latency_revised`
(old and new values — `oldWindowSize` / `oldGateWindowSize` /
`oldSlowAdmissionThresholdMs` are `null` on the first enable).

Enable the admission webhook live with `bus.setAdmissionWebhook({
url, timeoutMs?, failureMode?, headers? })` (EB-555): a bus that
never enabled `admissionWebhook` gains the hook live on the first
call — the `url` is required, `timeoutMs` / `failureMode` /
`headers` fall back to the construction defaults (1000ms /
`'fail-closed'` / none); the next decision POSTs to the new endpoint,
decisions already dispatched keep the url and timeout they started
with; `null` on a never-enabled bus is a silent no-op; a closed bus
refuses the enable; the enable is live-only (a restart restores the
unconfigured state). Audited as `admission_webhook_revised` with
`oldTimeoutMs` / `oldFailureMode` `null` and `headersChanged`
recording whether headers were given. Retune the admission webhook
live with `bus.setAdmissionWebhook({
timeoutMs?, failureMode?, headers? })` (EB-308): only the fields
provided move — the `url` moves via `setAdmissionWebhookUrl`
(below); the new timeout governs from the next decision, the new
failure mode from the next timeout or transport failure, and the new
headers from the next decision request; illegal values fail closed
with the live tuning untouched; an identical or empty revision is a
no-op with no audit. Audited as
`admission_webhook_revised` (`{ timeoutMs, oldTimeoutMs, failureMode,
oldFailureMode, headersChanged }`) — header values are never written
to the audit log (they may carry bearer tokens).

Repoint the admission webhook live with
`bus.setAdmissionWebhookUrl(url)` (EB-408): moves the policy endpoint
the next decision POSTs to without restarting the bus — only a bus
that already enabled `admissionWebhook` can be repointed, and a
closed bus refuses. Only the URL moves: the timeout, failure mode,
and headers keep their live values, and a decision already dispatched
keeps the URL it started with. Illegal URLs fail closed with
`RangeError` and leave the live URL untouched; an identical URL is a
no-op with no audit. Audited as `admission_webhook_url_revised`
(`{ url, oldUrl }`, URL strings only).

## Subscriber lag forecasting (EB-183)

Opt-in predictive lag monitoring (`src/forecast.ts`): where the lag
monitor (EB-35) reports how far behind a consumer is *right now*, the
forecaster predicts *when* the watermark will reach the threshold — the
early warning before the lag alert fires:

```ts
bus.subscribe('orders', handler, {
  lagForecast: {
    thresholdMs: 5000,
    forecastHorizonMs: 2000, // only warn when the crossing is ≤2s out
    onLagForecast: (e) => {
      // e = { subscriberId, pattern, forecastMsAtThreshold, confidence,
      //         watermarkMs, thresholdMs, at }
      pageOncall(`lag hits 5s in ~${e.forecastMsAtThreshold}ms (R²=${e.confidence})`);
    },
  },
});
```

Semantics:

- **Watermark samples.** Every accepted enqueue records one
  `(atMs, watermarkMs)` sample — the queue-head dwell — into a bounded
  window (default 64). The forecaster keeps its own per-subscriber
  stamp map, independent of the lag monitor's: it works with or without
  `lagMonitor`, and never disturbs it.
- **Least-squares extrapolation.** The tracker fits
  `lag = slope·t + intercept` over the window and solves for the
  crossing time of `thresholdMs`. The event carries the predicted
  remaining time (`forecastMsAtThreshold`) and the fit's R² as
  `confidence` (0..1).
- **Early, once per excursion.** The callback fires only while the
  watermark is still *below* the threshold and the predicted crossing
  is within `forecastHorizonMs` (defaults to `thresholdMs`) — never a
  second alarm for an excursion `onLag` already reported. It re-arms
  when the prediction clears. A flat or shrinking trend predicts no
  crossing: a consumer keeping up gets no warning.
- **Backlog episodes.** The forecast is evaluated on every accepted
  enqueue and every drain. When the queue drains empty the sample
  window resets — the backlog episode is over, and its watermark
  history would poison the next episode's trend fit.
- **Observability.** `getStats().lagForecast` exposes the per-subscriber
  forecast state: current watermark, sample count, fitted slope,
  predicted time-to-threshold, confidence, and the alert latch.
- **Revisable after subscribe** (EB-278, via
  `setLagForecast(subId, opts | null)`): a forecast-enabled
  subscriber's window, minimum-sample bar, threshold, horizon, and
  alert callback can be retuned without re-subscribing — the revision
  is partial (a field left out keeps its value), and only those five
  parameters move, in place: the enqueue stamps and the `alerted`
  latch are untouched, so shrinking the window evicts only the oldest
  samples (via `LagForecastTracker.resize`, which splices in place and
  never replaces the sample array), widening restores nothing, and the
  new parameters apply from the next accepted enqueue's forecast
  evaluation, with the latch clearing or re-arming self-consistently
  under them. A revision identical to the current parameters is a
  no-op with no audit. `null` clears forecasting entirely, and a
  revision after a clear is refused until the subscriber opts in again
  at subscribe time. It is fail-closed (an unknown subscriber, a
  subscriber that never opted into forecasting, or an illegal merged
  value throws `RangeError` with the live parameters, samples,
  stamps, latch, and audit log untouched; `undefined` is not a clear,
  only `null` is), and every success is audited as
  `lag_forecast_revised` (`{ lagForecast: { windowSize, minSamples,
  thresholdMs?, forecastHorizonMs?, onLagForecast: 'set'? } | null,
  oldLagForecast: { ... } }`, the callback recorded by presence only).
  Orthogonal to `setLagMonitor` (EB-273, that revises the
  current-waterlevel monitor, this revises the trend forecast).
- **Bus-level default** (EB-495, via
  `setDefaultLagForecast(opts | null, actor = 'system')` +
  `getDefaultLagForecast()`): the `windowSize` / `minSamples` /
  `thresholdMs` / `forecastHorizonMs` / `onLagForecast` future opt-in
  subscribers fall back to when they omit a field — `{ windowSize: 5,
  minSamples: 3 }` to bound every new forecast's window and fit bar
  with one call, `{ thresholdMs: 1000, onLagForecast }` to arm every
  new forecast's early alert with one call, `null` to clear back to no
  default. The resolution chain is subscriber-explicit > bus default >
  built-in (windowSize 64, minSamples 4, horizon defaults to
  `thresholdMs`), and the default never enables forecasting: a
  subscriber that does not opt into `lagForecast` gets no tracker. The
  revision only affects subscribers that join after it; an
  already-subscribed forecast keeps the window, minimum-sample bar,
  threshold, horizon, callback, and samples it was baked with, and
  `setLagForecast(subId, null)` still clears a subscriber back to no
  forecasting without the default re-applying. Out of the box there is
  no default (omitting a field means 64 / 4 / no threshold / no alert,
  as before); there is no construction-time option, the default never
  enters a config snapshot, and a restart restores the unset default.
- **Orthogonality.** EB-35 (current waterlevel) and EB-48 (group lag)
  observe; this predicts. Sampling costs one clock read per accepted
  enqueue for forecast-enabled subscribers only, and the clock is the
  bus's injected `EventBusOptions.now` — tests drive deterministic
  forecasts with a controllable clock.

## Message lineage (EB-184)

Opt-in end-to-end provenance (`src/lineage.ts`): a publish can carry its
forwarding history — `{ originTopic, parentMessageId?, hops: [{ topic,
at }] }` — and the bus extends it at every processing boundary the
message crosses, so an operator can reconstruct the full chain any
delivered message traveled:

```ts
bus.publish('orders', payload, { lineage: { originTopic: 'orders', hops: [] } });
// downstream: msg.lineage.hops == [{ topic: 'orders', at: 1719... }]
```

Semantics:

- **Hop append points.** Admission stamps the origin hop first (the
  alias-resolved topic, on the bus clock), then each transform
  middleware invocation (EB-147) appends one hop, then topic-route
  forwards (EB-50), cross-bus forwards (EB-56), bridge hops (EB-51) and
  mirror ingress (EB-37) each extend the chain at the destination
  admission. `originTopic` defaults to the publish topic and
  `parentMessageId` defaults to the publish's `messageId` when omitted.
- **Cycle detection.** At admission, a lineage that already contains the
  target topic *and left it* is rejected — the message looped back to a
  topic it visited before, a forwarding loop the registration-time
  checks cannot see (e.g. across independently configured bridge
  peers). The trailing run of the target topic is exempt: those hops are
  transform stages of the current admission, or a legitimate same-topic
  re-admission (a bridge/mirror hop onto the same topic name on another
  bus). A hop count already at `EventBusOptions.maxLineageHops`
  (default 32, must be a positive integer) is rejected too — the
  backstop for runaway chains, including same-topic republish loops the
  cycle rule deliberately permits.
- **Retune the cap live.** `setLineage({ maxLineageHops })` (EB-317)
  revises the hop cap without restarting the bus: only the cap moves,
  the lineage records themselves are never rewritten, and every
  admission check reads the cap live, so a tightened cap rejects a
  chain that already reached the new bound at the next admission and a
  widened one admits a chain the old cap would have depth-rejected.
  Messages already admitted keep their lineage — an in-flight message
  is never re-judged, and a rejected one is never revived. Illegal
  values fail closed with the live cap untouched; an identical or empty
  revision is a no-op with no audit. Audited as `lineage_revised` (old
  and new cap).
- **Zero-side-effect rejection.** Both rejections consume no sequence
  number (subscribers see no gap), write nothing to the durable log,
  burn no rate-limit budget, and surface on `onAdmissionRejected` with
  reason `'lineage-cycle'` / `'lineage-depth'`. An invalid lineage shape
  throws `RangeError`/`TypeError` fail-fast at the publish entry point,
  before anything is mutated.
- **Observability.** `getStats()` exposes `lineageCycleRejections`
  (bus total; per-topic on each `topics[]` entry) and the hop-depth
  distribution `lineageDepthP50` / `lineageDepthP95` (nearest-rank over
  the last 1024 lineage-carrying admissions, 0 when empty).
- **Cross-bus.** Bridge envelopes (`BridgeEnvelope.lineage`) and forward
  frames (`ForwardFrame.lineage`) carry the chain; the receiving side
  validates the shape (a malformed lineage rejects the envelope) and
  extends it. Delayed schedules carry lineage in memory to the due-time
  fan-out (like `traceparent`, a restart drops it).
- **Orthogonality.** Lineage answers "which topics did this message pass
  through" — a per-message forwarding history. `traceparent` (EB-45)
  carries the request-scoped trace id and `correlationId` (EB-178) is
  RPC-scoped; the three compose without interfering. The hop clock is
  the bus's injected `EventBusOptions.now`, so tests drive deterministic
  hops with a controllable clock.

## GraphQL subscription gateway (EB-185)

Opt-in graphql-ws protocol server (`src/graphql-gw.ts`) that exposes
bus topics as GraphQL subscriptions — GraphQL clients (Apollo, urql,
graphql-ws) subscribe with field selection, variables and filter
expressions, zero new dependencies (`node:net` + `node:crypto` only):

```graphql
subscription ($t: String!) {
  events(topic: $t, filter: "price > 100") { topic payload seq }
}
```

Semantics:

- **Wire protocol.** Raw-TCP server implementing the graphql-ws
  message flow: `connection_init` → `connection_ack` (must arrive
  within `connectionInitTimeoutMs` or the connection closes with 4429),
  `subscribe` / `next` / `complete` per operation id, `ping` ↔ `pong`
  keepalive. The RFC 6455 codec mirrors the one in `gateway-ws.ts`
  (same opcodes, masking rules, incremental parsing). Standard close
  codes: 4400 bad request, 4401 unauthorized, 4409 duplicate
  subscription id, 4429 connection-init timeout.
- **permessage-deflate (EB-562).** Opt-in: pass `permessageDeflate:
  true` (defaults: threshold 1024 bytes, window bits 15, bomb cap
  8 MiB) or a `PerMessageDeflateOptions` object to tune it. When
  enabled and the client offers `permessage-deflate` in
  `Sec-WebSocket-Extensions`, the handshake selects it and answers
  `permessage-deflate; client_no_context_takeover` (plus agreed
  window-bits parameters) — the same strict model and the same shared
  helpers (`src/gateway-deflate.ts`) as the WS gateway (EB-206):
  client context takeover is never used, every message compresses and
  decompresses with a fresh context, payloads below
  `compressThresholdBytes` and payloads whose compressed form is not
  smaller go out plaintext (RSV1 only on the first frame of a
  fragmented message), control frames (ping/pong/close) are never
  compressed, and an inflated message past `maxInflatedBytes` fails
  the connection with 1009 (corrupt input 1007, a compressed frame on
  a connection that never negotiated the extension 1002). A client
  that offers nothing, or a gateway with the extension disabled,
  connects normally in plaintext. Invalid option values throw
  `RangeError` at construction; an invalid offer fails the handshake
  with 400. `maxFrameBytes` bounds the compressed wire frame, while
  `maxInflatedBytes` caps the decompressed message (the EB-206
  precedent).
- **Live permessage-deflate revision (EB-563).**
  `gw.setGraphqlGatewayDeflate({ compressThresholdBytes?,
  serverMaxWindowBits?, clientMaxWindowBits?, maxInflatedBytes? })`
  retunes the opt-in permessage-deflate tuning without restarting the
  server: only the fields provided move, an illegal value throws
  `RangeError` with the live tuning untouched, and an empty or
  identical revision is a no-op. The threshold and the bomb cap govern
  from the next message / frame on every connection, existing ones
  included; the window bits bind only connections established after
  the revision — a connection that is already open keeps the window
  bits its handshake negotiated until it reconnects. The extension can
  never be cleared or disabled through a revision (an explicitly
  `undefined` field keeps its live value — clearing it would make
  already-negotiated connections' inbound compressed frames fail with
  a 1002 protocol error). There is no audit event for this revision;
  `gw.getStats().deflate` reports the live tuning (`undefined` when
  disabled).
- **Live permessage-deflate enable (EB-564).**
  `gw.setGraphqlGatewayDeflate(true)` — or a partial object — gains
  the extension live on a gateway that never enabled it, without
  restarting the server: `true` takes every construction default
  (threshold 1024, both window bits 15, bomb cap 8 MiB), a partial
  object falls back per field to those defaults, and an illegal value
  throws `RangeError` with the gateway still disabled, so a later
  valid call still enables it. Only handshakes that start after the
  enable negotiate — a connection that is already open stays
  plaintext, and RFC 7692 has no mid-connection renegotiation. The
  enable is one-way (there is no path to clear or disable the
  extension through this setter) and live-only: a restart drops it.
  `true` on an already-enabled gateway is a no-op — it does not reset
  the tuning, which moves only through an object revision. `null` /
  `undefined` are silent no-ops. There is no audit event for the
  enable; `gw.getStats().deflate` flips from `undefined` to the live
  four fields, and each `connectionsDetail` row reports whether that
  connection negotiated the extension.
- **Query mapping.** Only `subscription` operations with a single root
  field are accepted. The root field takes `topic: String!` (required
  topic pattern) and `filter: String` (optional `filterexpr`
  expression, compiled with `compileFilterExpression`). `$variables`
  are substituted from the subscribe payload; `operationName` picks one
  operation out of a multi-operation document. The selection set shapes
  each `next` frame — one of `topic`, `payload`, `seq`, `messageId`,
  `key`, `eventTime`. Unknown fields/arguments, a missing `topic`, a
  non-subscription operation or an uncompilable filter all produce
  `error` frames; the connection stays open.
- **Delivery.** Subscriptions ride the normal bus subscriber path —
  `bus.subscribe` with the compiled filter — so the subscriber's
  backpressure policy applies unchanged. `complete` and connection
  teardown unsubscribe.
- **Auth.** Opt-in: with `authToken` set, `connection_init`'s payload
  must carry `authorization: "Bearer <token>"` (constant-time compare);
  otherwise the connection closes with 4401. It rotates live with
  `setAuthToken(token)` (EB-350) — see the WS gateway's Auth bullet.
- **Disconnect hook (live-revisable).** `GraphqlGateway`'s `onDisconnect`
  hook (EB-517) fires once per initialized connection teardown with
  `{ id, remoteAddress? }` — the id `getStats().connectionsDetail`
  exposes — and is available as the construction option `onDisconnect`
  or swapped live with `setDisconnectCallback(cb)` (a function installs
  it, `null` clears back to no hook). Replacement is total: the new hook
  does not automatically chain `bus.noteGatewayDisconnect()`, so a hook
  that does not call it leaves the EB-132 disconnect-storm detector
  blind — chain it yourself (`onDisconnect: () =>
  bus.noteGatewayDisconnect()`) when the detector must keep seeing
  disconnects. Only an initialized connection's teardown fires it (an
  init timeout or a pre-handshake disconnect never does), a throwing
  hook is swallowed and teardown still unsubscribes, and re-installing
  the same hook reference (including `null` on a gateway with no hook)
  is a no-op with no audit. Every real change is audited as
  `gateway_disconnect_callback_revised` (`{ gateway: 'graphql',
  changed: 'set' | 'cleared' }`, the function itself never logged).
  There is no getter exposing the live hook.
- **Observability.** `GraphqlGateway.getStats()` reports
  `{ connections, subscriptions, messagesSent, protocolErrors,
  authFailures, authEnabled, limits, connectionsDetail, deflate }`, where
  `limits` snapshots the live connection limits (`{ maxConnections,
  connectionInitTimeoutMs, maxFrameBytes, handshakeTimeoutMs,
  maxHandshakeBytes, maxSubscriptionsPerConnection }`),
  `connectionsDetail` lists one row per live connection (`{ id,
  remoteAddress, subscriptions, initialized, deflate }`) — the id
  `disconnectGraphqlConnection` (EB-515) takes, and `deflate` flags
  whether that connection negotiated permessage-deflate (EB-562) —
  and `deflate` reports the resolved permessage-deflate tuning
  (`undefined` when the extension is disabled). `connections` stays
  the cumulative count of accepted sockets.
- **Live limit revision (EB-349; EB-358 adds `maxFrameBytes`).**
  `setGraphqlGatewayLimits({ maxConnections?,
  connectionInitTimeoutMs?, maxFrameBytes? })` retunes the three
  connection limits without restarting the server: only the fields
  provided move, an explicitly `undefined` cap clears it back to
  unlimited, and illegal values throw `RangeError` with the live
  limits untouched. The new cap governs from the next connection
  (already-open connections are never dropped); the new init timeout
  arms only handshakes that start after the revision; the new frame
  bound (default 1 MiB, past it a connection closes with 4400) governs
  only connections established after the revision — each connection's
  `FrameParser` captures the bound once, at connect time. No audit event
  — the live tuning is observable in `getStats().limits`.
- **Live handshake-admission revision (EB-390).**
  `setGraphqlGatewayHandshake({ handshakeTimeoutMs?,
  maxHandshakeBytes? })` retunes the raw HTTP upgrade handshake
  admission — how long a fresh socket may take to complete the upgrade
  (default 10_000ms) and how large an upgrade head is accepted
  (default 8 KiB) — without restarting the server: only the fields
  provided move, an illegal value throws `RangeError` with the live
  bounds untouched (the timeout must be a positive finite number, the
  head cap a positive integer), and an empty or identical revision is a
  no-op. Both bounds govern from the next connection — a connection
  whose handshake timer is already armed, or whose head is already
  buffered, keeps the values it started with until it reconnects. This
  revises only the raw handshake; the `connection_init` timeout stays
  with `setGraphqlGatewayLimits` (EB-349). No audit event — the live
  values are observable in `getStats().limits`.
- **Per-connection subscription cap (EB-402).**
  `setGraphqlGatewayMaxSubscriptionsPerConnection({
  maxSubscriptionsPerConnection? })` retunes the opt-in cap on live bus
  subscriptions per connection without restarting the server (also
  available as the construction option `maxSubscriptionsPerConnection`;
  unset means unlimited, the historical behavior). The new cap governs
  from the next `subscribe` frame on every connection, existing ones
  included: tightening denies only new subscribes — a connection that
  already holds more subscriptions than the new cap keeps them — and
  loosening admits the next subscribe on an over-cap connection at once.
  A denied subscribe gets an `error` frame (`subscription limit reached
  (maxSubscriptionsPerConnection=<cap>)`) and the connection stays open,
  so the client can `complete` a subscription and retry; a duplicate
  subscription id still closes with 4409 first, and a subscribe before
  `connection_init` still closes with 4401 first. An explicitly
  `undefined` revision clears the cap back to unlimited; an illegal
  value throws `RangeError` with the live cap untouched, and an empty or
  identical revision is a no-op. No audit event — the live value is
  observable in `getStats().limits`. This mirrors the WS gateway's
  `setGatewayMaxSubscriptionsPerConnection` (EB-327); before EB-402 the
  GraphQL gateway had no per-connection subscription limit at all.
- **Single-connection disconnect (EB-515).**
  `gw.disconnectGraphqlConnection(id)` drops one live connection by
  its gateway-assigned id — the id
  `gw.getStats().connectionsDetail` exposes per row — without
  touching the others: the single-connection counterpart of
  `gw.stop()`. Ids are handed out monotonically from 1 at accept,
  never reused, never persisted, never put on the wire. The teardown
  is the shared one: a clean close frame first (the normal WebSocket
  close code 1000, `'operator disconnect'` — not one of the 44xx
  graphql-ws protocol codes), then unsubscribe of all the
  connection's bus subscriptions and socket destroy. A connection
  that has not sent `connection_init` yet can be dropped too, and a
  connection still mid-handshake as well. An unknown id — including
  a stale id for a connection that already disconnected — throws
  `RangeError` fail-closed. There is no per-address bulk disconnect
  (several connections may share one remote address) and no audit
  event; observability is `gw.getStats().connectionsDetail` plus the
  cumulative `gw.getStats().connections` count. This mirrors the WS
  gateway's `disconnectGatewayConnection` (EB-514); `stop()` still
  drops every connection.
- **Orthogonality.** `gateway-ws.ts` speaks the bus's own framing; this
  speaks the graphql-ws wire protocol. A text-frame-only WebSocket
  client is all a subscriber needs.

## JSON Patch incremental publish (EB-202)

For keyed state that changes in small steps (device shadows, config
documents, presence maps), republishing the whole payload on every
change wastes bandwidth and forces subscribers to diff. Register the
key once, then publish RFC 6902 patches — only the operations travel
the wire:

```ts
bus.registerPatchKey('state.devices', 'thermostat-1', { temp: 21, mode: 'auto' });
bus.publishPatch('state.devices', 'thermostat-1', [
  { op: 'replace', path: '/temp', value: 23 },
]);

bus.subscribePatch('state.devices', 'thermostat-1', (snapshot, msg) => {
  console.log(snapshot); // { temp: 23, mode: 'auto' }
});
```

- **One version counter per key.** Full publishes and patches share it:
  a full publish with the key establishes a new baseline snapshot and
  bumps the version; a patch validates against the baseline and bumps
  only once admitted. Subscribers apply patches in version order and
  detect gaps (a missed full publish or patch) via `onPatchGap` — an
  out-of-order patch is never applied, so the snapshot cannot corrupt.
- **Fail-fast.** A structurally malformed patch throws `RangeError`; a
  patch that cannot apply (missing path, type conflict) throws
  `JsonPatchApplyError` with zero side effects — no version consumed,
  nothing published.
- **Durable.** Patch envelopes are ordinary durable-log records, so
  `rebuildPatchSnapshot(topic, key)` replays the log and restores the
  snapshot after a restart. Only the RFC 6902 subset `add` / `remove` /
  `replace` is supported (`move`, `copy`, `test` are rejected).
- **Live revision (EB-458).** The observation callbacks are revisable
  without re-subscribing via `revisePatchCallbacks(subId, patch)`:
  either of `onPatchGap` / `onPatchApplyError` can be replaced or
  cleared with an explicit `null`, and a patch subscription that
  installed no callback can gain one after the fact — the new
  callbacks govern from the next gap / apply failure, while the
  tracker's version count, snapshot, and `applyErrors` are untouched
  (a cleared callback leaves the gap skipped and the apply failure
  counted, just with nobody receiving). The gate is the subscription
  kind: a plain `subscribe` has no patch holder and is refused with
  `RangeError` until it re-subscribes via `subscribePatch` to opt in.
  An unknown subscriber, a patch with neither field, or a non-function
  non-`null` callback also throws `RangeError` with the live callbacks
  untouched, and a revision identical to the live callbacks is a
  no-op with no audit. Every success is audited as
  `patch_callbacks_revised` (`{ onPatchGap: 'set' | 'cleared' |
  'unchanged', oldOnPatchGap: 'set' | 'absent', onPatchApplyError:
  'set' | 'cleared' | 'unchanged', oldOnPatchApplyError: 'set' |
  'absent' }`).

## Durable-log time-travel accelerated replay (EB-203)

Catch-up and backtest without re-publishing: `replayRange` reads a
topic's history from the durable log (or the in-memory pull ring when
no durable log is configured) and delivers it to subscribers at an
accelerated pace:

```ts
const report = await bus.replayRange('market.ticks', { from: 1, to: 10_000, speed: 50 });
// { requested: 10000, delivered: 10000, handlerErrors: 0, durationMs: 842, … }
```

- **Key filter (EB-343).** Pass `key` to replay only one entity's
  history — a single-entity projection rebuild: `replayRange('orders',
  { key: 'order-42' })` delivers just that key's records; non-keyed
  records and other keys never match. It composes with `from`/`to`/
  `speed`, `subscribers`, and `namespace`, and pacing uses the matched
  messages' original gaps only, so a sparse key converges fast. The
  report adds `matched` (records actually replayed); `requested` still
  counts every record scanned in the range.
- **Accelerated pacing.** The original inter-message gaps are compressed
  by `speed` — a history spaced 1 second apart replays with 20ms
  between messages at `speed: 50`.
- **Catch-up mode.** Subscribers that opt in via
  `subscribe('t', handler, { catchUpOnReplay: true })` pause their live
  drain for the replay's duration; the live backlog stays queued and
  drains when the replay finishes, so catch-up is lossless and seamless.
  **Live revision (EB-457).** The switch is revisable without
  re-subscribing via `setCatchUpOnReplay(subId, enabled)`: there is no
  opt-in gate — every subscription always carries the switch (default
  `false`) — and the next `replayRange` start reads the live value, so
  a revision landing mid-replay never touches the replay already
  running (opening it does not pause the in-progress replay's live
  drain; closing it does not early-release an already-paused
  subscriber). An unknown subscriber or a non-boolean value throws
  `RangeError` with the live switch untouched, and a revision
  identical to the live switch is a no-op with no audit. Every success
  is audited as `catch_up_on_replay_revised`
  (`{ catchUpOnReplay: <boolean>, oldCatchUpOnReplay: <boolean> }`).
  **Bus-level default (EB-518).** `setDefaultCatchUpOnReplay(enabled |
  null, actor?)` installs the switch future subscribers without an
  explicit `catchUpOnReplay` fall back to — the precedence chain is
  subscriber-explicit > bus default > `false` (unset by default, so
  omitting the switch still means `false`). The default is baked at
  subscribe time: a later revision never moves an already-subscribed
  subscriber's switch, and `setCatchUpOnReplay` still revises one live
  subscriber at a time without touching the bus default. A revision
  landing mid-replay never touches the replay already running (its
  paused set was fixed at its start). It is fail-closed (an illegal
  actor or a non-boolean value throws `RangeError` with the live
  default untouched), a revision identical to the current default is
  a no-op with no audit, and every success is audited as
  `default_catch_up_on_replay_revised`
  (`{ previous, catchUpOnReplay }`, `null` when unset).
- **Clean stats.** Replayed messages carry `replayed: true`: they never
  move the sequence-gap baseline and never pollute `sequenceGaps`, are
  never re-appended to the durable log, and skip reliable-delivery ack
  tracking. A throwing replay handler is counted in the report, not
  fatal. Two replays on one topic cannot run concurrently (fail-fast).
