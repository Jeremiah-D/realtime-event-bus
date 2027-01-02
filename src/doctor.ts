/**
 * Bus health doctor (EB-101).
 *
 * One-shot structured diagnosis of an `EventBus`: `diagnoseBusHealth`
 * folds one read-only snapshot into a graded report
 * `{ status: 'healthy' | 'degraded' | 'critical', checks: [...] }`.
 *
 * The function itself is pure — it takes a `DoctorInput` snapshot and
 * returns a fresh report, touching no bus state. The `EventBus` method
 * `bus.exportBusHealth()` (see `src/bus.ts`) assembles that snapshot
 * from `getStats()` plus a few read-only internal views (DLQ sizes,
 * per-subscriber lag thresholds) and delegates here, so the whole call
 * is read-only: no publishes, no durable-log writes, no callbacks fired,
 * no state mutated.
 *
 * Grading: every check reports `pass` / `warn` / `fail`; the overall
 * status is `healthy` when all checks pass, `degraded` when any check
 * warns, `critical` when any check fails.
 */
import type { BusStats, TenantQuotaUsage } from './bus.ts';
import type { GroupLagStat } from './grouplag.ts';

/** Overall bus health grade. */
export type HealthStatus = 'healthy' | 'degraded' | 'critical';

/** Per-check grade. */
export type CheckStatus = 'pass' | 'warn' | 'fail';

/** One diagnostic check in the health report. */
export interface HealthCheck {
  /** Stable machine-readable check name. */
  name: string;
  /** The check's grade. */
  status: CheckStatus;
  /** Human-readable evidence: what was observed, with numbers. */
  detail: string;
  /** What the operator should do about a non-pass. */
  suggestion: string;
}

/** The structured diagnosis report returned by `exportBusHealth()`. */
export interface BusHealthReport {
  /** Overall grade: all pass → healthy, any warn → degraded, any fail → critical. */
  status: HealthStatus;
  /** Bus-clock reading (ms) the snapshot was taken at. */
  at: number;
  /** The checks, in a stable order. */
  checks: HealthCheck[];
}

/** One row of the EB-31 top-slowest subscriber ranking. */
export interface SlowSubscriberInput {
  subscriberId: string;
  pattern: string;
  p99Ms: number;
  samples: number;
}

/** One monitored subscriber's live lag watermark (EB-35 `lag` stats row). */
export interface LagWatermarkInput {
  subscriberId: string;
  pattern: string;
  watermarkMs: number;
}

/** One EB-53 latency-SLO-breaching subscriber (windowed p99 above its own threshold). */
export interface BreachingSubscriberInput {
  subscriberId: string;
  pattern: string;
  p99Ms: number;
  thresholdMs: number;
}

/** Best-effort persistence failure counters (EB-637), copied from `getStats()`. */
export interface PersistenceWriteErrorsInput {
  /** Publish-audit journal (EB-138) disk write/rotation failures. */
  publishAuditWriteErrors: number;
  /** Trace span archive journal (EB-167) disk write/rotation failures. */
  traceArchiveWriteErrors: number;
  /** Trace span archive corrupt JSONL lines skipped on recovery. */
  traceArchiveCorruptLines: number;
  /** Failed external `OffsetStore.set` calls (EB-114). */
  offsetStoreWriteErrors: number;
}

/**
 * Best-effort OTLP export failure counters (EB-642), copied from
 * `getStats().otlp` / `getStats().otlpMetrics`. Counts only — never
 * the endpoint, service name, or headers, so a health report cannot
 * leak collector configuration. Each lane is present only when that
 * exporter is configured.
 */
export interface OtlpExportInput {
  spans?: {
    /** Spans dropped because their export POST failed (never retried). */
    failedSpans: number;
    /** Spans dropped because the buffer was full (drop-oldest). */
    droppedSpans: number;
    /** Spans currently buffered, awaiting flush. Evidence only. */
    bufferedSpans: number;
    /** Spans successfully POSTed. Evidence only. */
    exportedSpans?: number;
  };
  metrics?: {
    /** Export POSTs dropped because the collector was unreachable. */
    failedExports: number;
    /** Epoch ms of the last successful export; 0 when never. Evidence only. */
    lastExportAtMs: number;
    /** Metric data points successfully POSTed. Evidence only. */
    exportedMetrics?: number;
  };
}

/** One reliable subscriber's current dead-letter queue occupancy. */
export interface DlqBacklogInput {
  subscriberId: string;
  pattern: string;
  /** Entries currently held in the DLQ. */
  entries: number;
  /** `DeadLetterOptions.maxEntries`: the queue is full (evicting oldest) at this size. */
  maxEntries: number;
}

/** One subscriber whose delivery is paused by a fault-isolation mechanism (EB-639). */
export interface SubscriberDeliveryPauseInput {
  subscriberId: string;
  pattern: string;
  /**
   * Which mechanism paused delivery: health-probe degradation (EB-18),
   * handler fault-isolation quarantine (EB-197), or the subscriber-side
   * auto circuit breaker (EB-215). One subscriber can hold several
   * pauses at once, so it can appear once per kind.
   */
  kind: 'degraded' | 'quarantined' | 'breaker-tripped';
  /** Consecutive handler failures that tripped the pause, when known. */
  consecutiveFailures?: number;
  /** Messages currently queued behind the pause, when known. */
  pendingMessages?: number;
}

/**
 * The read-only snapshot `diagnoseBusHealth` folds into a report.
 * `EventBus.exportBusHealth()` builds this from `getStats()` and
 * read-only internal views; tests may construct it directly for
 * deterministic fault injection.
 */
export interface DoctorInput {
  /** Bus-clock reading (ms) the snapshot was taken at; reported as `BusHealthReport.at`. */
  at: number;
  aliases: BusStats['aliases'];
  slowestSubscribers: SlowSubscriberInput[];
  /**
   * Every lag-monitored subscriber's live watermark (EB-35 `lag` rows).
   * The watermark — not the top-5 drain-dwell ranking — is the right
   * signal here: a subscriber whose handler is stuck shows a watermark
   * that keeps growing while nothing is ever drained.
   */
  lagWatermarks: LagWatermarkInput[];
  breachingSubscribers: BreachingSubscriberInput[];
  /**
   * Per-subscriber EB-35 `lagMonitor.thresholdMs`, for subscribers that
   * configured one. Absent entries fall back to
   * `DoctorOptions.lagWatermarkDefaultMs`.
   */
  lagThresholdMs: Map<string, number>;
  dlqBacklog: DlqBacklogInput[];
  groupLag: GroupLagStat[];
  /** Effective EB-48 threshold for a group (per-group override, else the bus default). */
  groupLagThresholdFor: (groupId: string) => number;
  consumerGroups: BusStats['consumerGroups'];
  namespaces?: BusStats['namespaces'];
  /**
   * Per-rule tenant-quota usage vs. limit (EB-162), in registration
   * order. Absent on snapshots taken before EB-592 wired it through —
   * treated exactly like "no quotas configured".
   */
  namespaceQuotas?: BusStats['namespaceQuotas'];
  /**
   * Live per-topic publish circuit breakers (EB-116), in registration
   * order. Absent on snapshots taken before EB-622 wired it through —
   * treated exactly like "no breakers configured".
   */
  circuitBreakers?: BusStats['circuitBreakers'];
  /**
   * Active topic-pause rules (EB-88), in registration order. Absent on
   * snapshots taken before EB-625 wired it through — treated exactly
   * like "no topics paused".
   */
  pausedTopics?: BusStats['pausedTopics'];
  /**
   * Live maintenance-mode state (EB-158). Absent on snapshots taken
   * before EB-638 wired it through — treated exactly like inactive.
   */
  maintenance?: BusStats['maintenance'];
  /**
   * Subscribers whose delivery is currently paused by fault isolation
   * (EB-639), in subscription order. Absent on snapshots taken before
   * EB-639 wired it through — treated exactly like none paused.
   * Operator `pauseSubscriber` pauses are deliberately excluded: a
   * deliberate pause is not a fault.
   */
  subscriberDeliveryPauses?: SubscriberDeliveryPauseInput[];
  /**
   * Delivery-window gate state (EB-643), copied from
   * `getStats().deliveryWindow` (aggregate across subscribers; the
   * stats surface carries no per-subscriber rows). Absent on
   * snapshots taken before EB-643 wired it through — treated exactly
   * like all counters at zero.
   */
  deliveryWindow?: BusStats['deliveryWindow'];
  /**
   * Live cluster / bridge connectivity (EB-641), copied from the same
   * `getStats()` snapshot: the cluster row (absent when not joined to
   * a hub) and the bridge transport health. Absent on snapshots taken
   * before EB-641 wired it through — treated exactly like "not joined
   * and bridge monitoring disabled".
   */
  connectivity?: {
    cluster?: BusStats['cluster'];
    bridgeHealth?: BusStats['bridge']['health'];
  };
  durableLog?: BusStats['durableLog'];
  /**
   * Best-effort persistence failure counters (EB-637). Absent on
   * snapshots taken before EB-637 wired them through — treated exactly
   * like all four counters at zero.
   */
  persistenceWriteErrors?: PersistenceWriteErrorsInput;
  /**
   * Best-effort OTLP span/metrics export failure counters (EB-642).
   * Absent on snapshots taken before EB-642 wired them through —
   * treated exactly like "neither exporter configured"; the two cases
   * are indistinguishable from the snapshot alone.
   */
  otlpExport?: OtlpExportInput;
  /**
   * Ops-alert delivery counters (EB-644), copied from
   * `getStats().opsAlert`. Live stats always carry this field (all
   * zero when the outlet is disabled), so absent means only an old
   * snapshot — there is no disabled/absent ambiguity. Counts only:
   * never the sink, secret, or key id.
   */
  opsAlert?: BusStats['opsAlert'];
  /**
   * HMAC signature verification failures (EB-646): the global
   * `getStats().signatureFailures` total plus the per-topic rows
   * (`TopicStats.signatureFailures`) that are above zero. Live stats
   * always carry the total (zero when no `verifySignature`
   * subscriber has dropped a message), so absent means only an old
   * snapshot. Counts and topic names only: never signing keys or
   * message payloads.
   */
  signatureFailures?: {
    total: number;
    byTopic: Array<{ topic: string; failures: number }>;
  };
  /**
   * Schema migration failures (EB-649): the global
   * `getStats().migrationFailures` total plus the per-topic rows
   * (`TopicStats.migrationFailures`) that are above zero. Live stats
   * always carry the total (zero when no `schemaVersion` subscriber
   * has dropped a message for want of a migration path), so absent
   * means only an old snapshot. Counts and topic names only: never
   * message payloads.
   */
  migrationFailures?: {
    total: number;
    byTopic: Array<{ topic: string; failures: number }>;
  };
  /**
   * Decryption failures (EB-651): the global
   * `getStats().decryptFailures` total plus the per-topic rows
   * (`TopicStats.decryptFailures`) that are above zero. Live stats
   * always carry the total (zero when no sealed message has been
   * dropped fail-closed at delivery), so absent means only an old
   * snapshot. Counts and topic names only: never key ids or
   * payloads.
   */
  decryptFailures?: {
    total: number;
    byTopic: Array<{ topic: string; failures: number }>;
  };
  /**
   * Rebalance listener errors (EB-652): the global
   * `getStats().rebalanceListenerErrors` total — isolated throws
   * from `GroupSubscribeOptions.rebalanceListener` callbacks
   * (EB-209), which never block the rebalance itself. Live stats
   * always carry it (zero when no listener callback has thrown),
   * so absent means only an old snapshot. Count only: the snapshot
   * carries no member, group, or error detail.
   */
  rebalanceListenerErrors?: number;
  /**
   * ACL authorization denials (EB-656): the global
   * `getStats().authzDenied` total — publish/subscribe operations
   * denied by the broker-level ACL (`setAclRules`/`setAclPolicies`).
   * Live stats always carry it (zero when no operation has been
   * denied), so absent means only an old snapshot. Count only:
   * never the pattern, publisher, or payload of a denied operation.
   */
  authzDenied?: number;
  /**
   * Publish-side transform middleware errors (EB-658): the global
   * `getStats().transformErrors` total plus the per-topic rows
   * (`TopicStats.transformErrors`) that are above zero. Live stats
   * always carry the total (zero when no `setTopicTransforms` chain
   * has thrown), so absent means only an old snapshot. Counts and
   * topic names only: never payloads, error objects, or transform
   * functions.
   */
  transformErrors?: {
    total: number;
    byTopic: Array<{ topic: string; failures: number }>;
  };
  /**
   * Delivery-side projection middleware errors (EB-662): the global
   * `getStats().projectErrors` total plus the per-subscriber rows
   * (`ProjectionStat.projectErrors`) that are above zero. Live stats
   * always carry the total (zero when no `SubscribeOptions.project`
   * function has thrown), so absent means only an old snapshot.
   * Counts, subscriber ids, and patterns only: never payloads,
   * error objects, or project functions.
   */
  projectErrors?: {
    total: number;
    bySubscriber: Array<{ subscriberId: string; pattern: string; failures: number }>;
  };
  /**
   * Lineage cycle/depth admission rejections (EB-665): the global
   * `getStats().lineageCycleRejections` total plus the per-topic rows
   * (`TopicStats.lineageCycleRejections`) that are above zero — a
   * publish whose lineage already visited its topic and left it
   * (forwarding loop) or whose hop count reached `maxLineageHops`.
   * Live stats always carry the total (zero when no publish has been
   * lineage-rejected), so absent means only an old snapshot. Counts
   * and topic names only: never payloads or lineage hops.
   */
  lineageCycleRejections?: {
    total: number;
    byTopic: Array<{ topic: string; failures: number }>;
  };
  /**
   * Subscriber sequence gaps (EB-668): the global
   * `getStats().sequenceGaps` total plus the per-topic rows
   * (`TopicStats.sequenceGaps`) that are above zero — sequence
   * numbers a subscriber observed missing when a later delivery
   * arrived, summed across subscribers. Messages shed by
   * backpressure, expired by TTL, or shed by topic rate limiting
   * surface here; redeliveries never count. Live stats always carry
   * the total (zero when no subscriber has observed a missing
   * sequence number), so absent means only an old snapshot. Counts
   * and topic names only: never payloads.
   */
  sequenceGaps?: {
    total: number;
    byTopic: Array<{ topic: string; gaps: number }>;
  };
  /**
   * Subscriber oversize drops (EB-672): the global
   * `getStats().subscriberOversizeDropped` total plus the per-topic
   * rows (`TopicStats.subscriberOversizeDropped`) that are above
   * zero — deliveries skipped whole because they exceeded a
   * subscriber's payload-size cap
   * (`SubscribeOptions.subscriberMaxPayloadBytes`, EB-208). The
   * subscriber's per-topic baseline advances over the skip, so it
   * is invisible to sequence-gap detection (EB-668) and needs its
   * own grading. Live stats always carry the total (zero when no
   * delivery has been oversize-skipped), so absent means only an
   * old snapshot. Counts and topic names only: never payloads.
   */
  subscriberOversizeDropped?: {
    total: number;
    byTopic: Array<{ topic: string; dropped: number }>;
  };
  /**
   * Dead-letter auto-replay budget exhaustion (EB-675): the global
   * `getStats().autoReplayExhausted` total — messages whose
   * dead-letter auto-replay budget
   * (`DeadLetterOptions.autoReplay.maxAutoReplayAttempts`, EB-134)
   * ran out and were marked poisoned, the terminal loss point of
   * the reliable-delivery path. No per-topic or per-subscriber rows
   * exist for this counter, so none are invented here. Live stats
   * always carry the total (zero when no message has exhausted its
   * budget), so absent means only an old snapshot. Count only:
   * never payloads. `poisoned` currently equals this total (the
   * only poisoning path is budget exhaustion), so it is not graded
   * separately.
   */
  autoReplayExhausted?: { total: number };
  /**
   * Dead-letter TTL expirations (EB-677), copied from
   * `getStats().dlqExpiredMessages`: entries dropped by the lazy
   * `DeadLetterOptions.maxAgeMs` sweep (EB-145), including pending
   * approvals that aged out awaiting approval (EB-233). No
   * per-topic or per-subscriber rows exist for this counter, so
   * none are invented here. Live stats always carry the total
   * (zero when no entry has expired), so absent means only an old
   * snapshot. Count only: never payloads.
   */
  dlqExpired?: { total: number };
  /**
   * Publish pressure sheds (EB-679), copied from
   * `getStats().pendingPressure`: publishes shed whole at admission
   * because the bus-wide fan-out pressure budget
   * (`EventBusOptions.maxPendingMessages`, EB-156) was full — the
   * matched subscribers never saw them. No per-topic rows exist for
   * this counter, so none are invented here. Live stats always
   * carry the total (zero when no budget is configured or nothing
   * has shed), so absent means only an old snapshot. Count only:
   * never payloads.
   */
  pressureShed?: { total: number };
  /**
   * Causal reorder-buffer drops (EB-680), copied from
   * `getStats().causalBuffer.droppedMessages` (with the live
   * `depth` as context only): early arrivals dropped drop-oldest
   * from a full per-source reorder buffer
   * (`causal.maxBufferPerSource`) whose dependencies never
   * arrived, the expectation advancing past them — happens-before
   * order given up for those messages. Grading looks at the
   * cumulative total only; `depth` (messages currently buffered
   * awaiting dependencies) never warns by itself, since a deep
   * buffer that is still draining is legitimate. No per-source or
   * per-subscriber rows exist for this counter, so none are
   * invented here. Live stats always carry the total (zero when
   * no subscriber opted into causal delivery or nothing has
   * dropped), so absent means only an old snapshot. Count only:
   * never payloads. `regressedMessages` is graded separately
   * by `causal-regressed-messages` (EB-698).
   */
  causalBufferDropped?: { total: number; depth?: number };
  /**
   * Barrier hold overflows (EB-681), copied from
   * `getStats().barrier.overflowedHolds`: holds abandoned by
   * fail-open overflow — the hold buffer hit `maxHeldMessages`, so
   * everything held behind the armed barrier was released at once
   * and the barrier disarmed, abandoning the cross-topic
   * consistency cut. Grading looks at the cumulative total only.
   * No per-subscriber rows exist for this counter, so none are
   * invented here. Live stats always carry the total (zero when
   * no subscriber opted into barrier delivery or nothing has
   * overflowed), so absent means only an old snapshot. Count only:
   * never payloads. `droppedBarriers` is graded separately by
   * `barrier-dropped` (EB-699); `heldMessages` is not graded
   * here (a separate case).
   */
  barrierOverflowed?: { total: number };
  /**
   * Subscription dedup drops (EB-682), copied from
   * `getStats().dedupDropped`: duplicate deliveries suppressed by
   * a `deduplicateMessages` subscriber's dedup window — the same
   * `messageId` arrived again and was dropped instead of being
   * delivered twice. Grading looks at the cumulative total only.
   * Live stats always carry the total (zero when no subscriber
   * opted into dedup or no duplicate has arrived), so absent
   * means only an old snapshot. Count only: never messageIds or
   * payloads. Per-topic `TopicStats.dedupDropped` rows are not
   * graded here (separate case).
   */
  dedupDropped?: { total: number };
  /**
   * Backpressure rejections (EB-683), copied from
   * `getStats().backpressureRejected`: `tryPublish` calls shed
   * before admission because a matched subscriber's live queue
   * sat at or above its high-water mark (EB-193). Grading looks
   * at the cumulative total only. Live stats always carry the
   * total (zero when no producer used `tryPublish` or no queue
   * has reached its mark), so absent means only an old snapshot.
   * Count only: never payloads or subscriber identities.
   * Per-topic `TopicStats.backpressureRejected` rows are not
   * graded here (separate case).
   */
  backpressureRejected?: { total: number };
  /**
   * Hot-key shed messages (EB-684), copied from
   * `getStats().hotKeyShedMessages`: keyed messages dropped at
   * fan-out because their (subscriber, key) stream was under
   * hot-key auto-mitigation (EB-115). Grading looks at the
   * cumulative total only. Live stats always carry the total
   * (zero when no subscriber enabled auto-mitigation or no
   * mitigated stream has shed), so absent means only an old
   * snapshot. Count only: never key names or payloads.
   */
  hotKeyShed?: { total: number };
  /**
   * Missed EDF deadlines (EB-685), copied from
   * `getStats().missedDeadlineMessages`: messages handed to a
   * handler at or past their EDF scheduling deadline
   * (`PublishOptions.deadlineMs` without `deadlineAt`, EB-204).
   * They were still delivered, stamped `missedDeadline` — the
   * delivery missed its scheduling target. Grading looks at the
   * cumulative total only (the per-topic sum, counting each
   * hand-off once). Live stats always carry the total (zero when
   * no EDF deadline was ever published or missed), so absent
   * means only an old snapshot. Count only: never topic names
   * or payloads. Per-topic `TopicStats.missedDeadlineMessages`
   * rows are not graded here (separate case).
   */
  missedDeadline?: { total: number };
  /**
   * Delayed-capacity rejections (EB-686), copied from
   * `getStats().delayedCapacityRejected` /
   * `.topicDelayedCapacityRejected` /
   * `.keyDelayedCapacityRejected`: `publishDelayed` schedules
   * refused because a pending-delayed capacity budget was full
   * (bus-wide EB-384, per-topic EB-385, per-key EB-389; a
   * refusal is attributed to the earliest exhausted gate).
   * Those schedules were never admitted and will not deliver.
   * Grading looks at the three cumulative tiers. Live stats
   * always carry them (zero when no budget ever refused a
   * schedule), so absent means only an old snapshot. Counts
   * only: never topic names, key names, or payloads.
   */
  delayedCapacityRejected?: {
    total: number;
    topicTotal: number;
    keyTotal: number;
  };
  /**
   * Mirror write conflicts (EB-687), copied from
   * `getStats().mirrorConflicts` / `.mirrorConflictsByTopic`:
   * mirrored writes discarded as stale by per-key
   * last-writer-wins arbitration (EB-131) because the incoming
   * HLC did not beat the per-(topic, key) register. Live stats
   * always carry them (zero when no mirror is registered or no
   * write has lost arbitration), so absent means only an old
   * snapshot. Topic names and counts only: never keys or
   * payloads.
   */
  mirrorConflicts?: {
    total: number;
    byTopic: Array<{ topic: string; conflicts: number }>;
  };
  /**
   * Payload structural drift (EB-688), copied from
   * `getStats().schemaDrifts`: drift events detected by per-topic
   * payload fingerprint watchers (EB-200,
   * `setTopicSchemaFingerprint` + `promoteTopicSchemaFingerprint`)
   * when an admitted publish's field-path set differs from the
   * promoted baseline. Detection is observe-only — drift never
   * blocks the publish — so this is the early-warning signal for
   * a producer silently changing payload shape. Grading looks at
   * the cumulative total only; it does not auto-clear. Live stats
   * always carry the total (zero when no watcher ever fired), so
   * absent means only an old snapshot. Count only: never topic
   * names or payloads.
   */
  schemaDrifts?: { total: number };
  /**
   * Global publish rate-limit shed (EB-689), copied from
   * `getStats().globalRateLimitedMessages` /
   * `.globalPublishRateLimit`: publishes shed at admission
   * because the bus-wide token bucket (EB-180) was exhausted.
   * Those publishes were never admitted and will not deliver.
   * `configured` distinguishes a bus with no limit (total is
   * always zero) from a configured limit that has shed nothing.
   * Grading looks at the cumulative total only; it does not
   * auto-clear when the bucket refills. Live stats always carry
   * both (zero / null when unconfigured), so absent means only
   * an old snapshot. Counts only: never topic names or payloads.
   */
  globalRateLimited?: { total: number; configured: boolean };
  /**
   * Per-publisher / per-key publish rate-limit shed (EB-690),
   * copied from `getStats().publisherRateLimited` /
   * `.keyRateLimited`: publishes shed at admission because a
   * per-publisher token bucket (`setPublisherRateLimit`) or a
   * per-(topic, key) token bucket (`setKeyRateLimit`, EB-234)
   * was exhausted. Those publishes were never admitted and will
   * not deliver. Grading looks at the two cumulative totals
   * only; it does not auto-clear when the buckets refill. Live
   * stats always carry both (zero when no rule ever shed), so
   * absent means only an old snapshot. Counts only: never
   * publisher identities, key names, topic names, or payloads.
   */
  publishRateLimited?: { publisherTotal: number; keyTotal: number };
  /**
   * Subscription lease / idle expiry auto-unsubscribes (EB-691),
   * copied from `getStats().expiredLeases` / `.idleExpired`:
   * subscriptions the bus removed on its own because a lease
   * (`leaseMs`, EB-69) ran out or an idle window (`maxIdleMs`,
   * EB-72) elapsed with no qualifying activity. Those
   * subscribers receive nothing further, exactly as if
   * `unsubscribe()` had been called. Grading looks at the two
   * cumulative totals only; it does not auto-clear when the
   * subscriber re-subscribes. Live stats always carry both
   * (zero when no lease or idle window ever expired), so absent
   * means only an old snapshot. Counts only: never subscriber
   * identities, patterns, or payloads.
   */
  subscriptionExpiry?: { leaseTotal: number; idleTotal: number };
  /**
   * Publishes to topics with no live catalog registration
   * (EB-692), copied from `getStats().unregisteredTopicPublishes`:
   * the topic catalog (EB-77, `registerTopic`) is advisory — such
   * publishes are never blocked and deliver normally to any
   * matching subscriber — so this counter is the only trace of a
   * typo'd topic name or a producer that forgot to register,
   * whose intended consumers may never see the messages. Grading
   * looks at the cumulative total plus `catalogTopics` (topics
   * ever registered, tombstones included): a bus that never
   * registered any topic is not using the advisory catalog, so
   * its unregistered publishes are normal operation and pass
   * with the count as evidence — only a catalog in use makes a
   * miss a typo/forgot-to-register signal. It does not
   * auto-clear when the topic is registered later. Live stats
   * always carry the total (zero when every published topic was
   * registered), so absent means only an old snapshot. Counts
   * only: never topic names or payloads.
   */
  unregisteredTopicPublishes?: { total: number; catalogTopics: number };
  /**
   * Publishes rejected because the target topic's migration
   * alias expired (EB-693), copied from
   * `getStats().aliasRetiredMessages`: after the `setTopicAlias`
   * migration window closes the old topic is read-only, so a
   * publish naming it is refused before admission — no sequence
   * number consumed, nothing in the durable log, no rate-limit
   * budget burned — and surfaced on `onAdmissionRejected` with
   * reason `'alias-retired'`. Grading looks at the cumulative
   * total: any count means a producer was still writing to the
   * old topic after the window closed and lost those messages
   * outright. It does not auto-clear when the producer switches
   * to the new topic. Live stats always carry the total (zero
   * when no publish hit a retired alias), so absent means only
   * an old snapshot. Counts only: never topic names or
   * payloads.
   */
  aliasRetired?: { total: number };
  /**
   * Messages admitted with a business event time older than
   * their topic's event-time watermark (EB-694), copied from
   * `getStats().lateMessages`: the watermark trails the peak
   * event time by `allowedLatenessMs` (EB-59), so a message
   * strictly below it arrived after its window had already
   * closed — upstream clock drift, a stale producer, or a
   * replay feeding old events into live aggregates. Late
   * messages are still delivered normally; this counter (and
   * the per-message `onLate` hook) is the only trace, so an
   * unwired hook leaves the pollution silent. Grading looks
   * at the cumulative total: any count warns and does not
   * auto-clear when producers resync. Live stats always carry
   * the total (zero when no message ever arrived late), so
   * absent means only an old snapshot. Counts only: never
   * topic names, event times, or payloads.
   */
  lateMessages?: { total: number };
  /**
   * Dual-stream join arrivals that never produced a combined
   * message (EB-695), copied from
   * `getStats().totalStreamJoinLate` /
   * `.totalStreamJoinEvicted`: a `joinTopics` join (EB-187)
   * drops an arrival whose effective time is older than
   * `now - windowMs` (its whole pairing window has already
   * been swept, counted `joinLate`) and evicts the oldest
   * buffered entry when a hot key fills its per-key buffer
   * (`maxBufferedPerKey`, counted `joinEvicted`) before its
   * peer arrives. Either way the combined messages are
   * silently fewer than the two input streams imply — timing
   * drift between the sides or a hot key outrunning its
   * buffer — with no downstream failure to notice. Grading
   * looks at the two cumulative totals only; it does not
   * auto-clear when the sides resync. Live stats always carry
   * both (zero when no join arrival was ever dropped or
   * evicted), so absent means only an old snapshot. Counts
   * only: never join ids, keys, topic names, or payloads.
   */
  streamJoinDropped?: { lateTotal: number; evictedTotal: number };
  /**
   * Messages shed or refused by subscriber backpressure
   * queues (EB-696), copied from `getStats().droppedMessages`
   * / `.blockedMessages`: a slow consumer's queue saturates
   * (count `queueSize` or byte `queueMaxBytes`) and whole
   * queued messages are shed per the backpressure tier, while
   * the `'block'` tier (EB-83) instead refuses new arrivals
   * to preserve the backlog — those refusals are the
   * `blockedTotal` subset, already included in `total` and
   * never added again. Either way a consumer silently never
   * receives those messages, and once the queue drains no
   * live signal remains. Grading looks at the cumulative
   * total only; it does not auto-clear when queues drain.
   * Live stats always carry both (zero when no subscriber
   * queue ever shed or refused a message), so absent means
   * only an old snapshot. Counts only: never subscriber ids,
   * topic names, or payloads. Shadow-queue sheds are graded
   * separately by `shadow-dropped-messages` (EB-707) and
   * per-lane drops are not graded here, to avoid double
   * counting.
   */
  subscriberQueueDropped?: { total: number; blockedTotal: number };
  /**
   * Messages discarded because their TTL expired before
   * delivery (EB-697), copied from
   * `getStats().expiredMessages` and the per-topic
   * `TopicStats.expiredMessages` rows: a queued message whose
   * deadline (topic TTL via `setTopicTtl`, per-message
   * `ttlMs`, or the subscriber cap `subscriberTtlMs`) passes
   * while a slow consumer's backlog drains is dropped whole
   * and never delivered. The count is queue-entry-level:
   * each discarded queue entry counts once, so a message
   * fanned out to N subscribers whose queues all expire it
   * contributes N. Grading looks at the cumulative total
   * only; it does not auto-clear when consumers catch up.
   * Live stats always carry them (zero / no rows when no
   * queued message ever expired), so absent means only an
   * old snapshot. Topic names and counts only: never
   * payloads or event times. Retained-snapshot expiry
   * (`retainedExpiredMessages`), expiring-soon alerts, DLQ
   * expiry, and subscription-lease expiry are different
   * expiry surfaces and are not graded here.
   */
  ttlExpiredMessages?: {
    total: number;
    byTopic: Array<{ topic: string; expired: number }>;
  };
  /**
   * Causal clock-regression deliveries (EB-698), copied from
   * `getStats().causalBuffer.regressedMessages`: messages whose
   * causal clock was below the source's expectation (a
   * duplicate, or a late arrival from before the subscriber's
   * horizon), delivered immediately without moving the
   * expectation backwards — the happens-before wait was
   * bypassed, but the message itself was not lost. Grading
   * looks at the cumulative total only; it does not auto-clear
   * when producers fix their clocks. No per-source or
   * per-subscriber rows exist for this counter, so none are
   * invented here. Live stats always carry the total (zero
   * when no subscriber opted into causal delivery or nothing
   * has regressed), so absent means only an old snapshot.
   * Count only: never source names, subscriber ids, or
   * payloads. Causal reorder-buffer drops
   * (`causal-buffer-dropped`, EB-680) are a different surface
   * and are not graded here.
   */
  causalRegressedMessages?: { total: number };
  /**
   * Out-of-order barrier cut-markers dropped (EB-699), copied
   * from `getStats().barrier.droppedBarriers`: barrier control
   * messages discarded because their epoch was at or below the
   * highest epoch the subscriber had already seen — the
   * coordinator's epoch went backwards, or a cut-marker arrived
   * out of order, so the cross-topic consistency cut it carried
   * never armed. The dropped marker is not a lost data message:
   * data keeps flowing, only that cut is silently given up.
   * Grading looks at the cumulative total only; it does not
   * auto-clear when the coordinator's epochs recover. No
   * per-subscriber rows exist for this counter, so none are
   * invented here. Live stats always carry the total (zero
   * when no subscriber opted into barrier delivery or nothing
   * has dropped), so absent means only an old snapshot. Count
   * only: never epochs, topic names, subscriber ids, or
   * payloads. Barrier hold overflows (`barrier-overflowed`,
   * EB-681) are a different surface and are not graded here;
   * `heldMessages`/`publishedBarriers`/`releasedMessages` are
   * not graded either.
   */
  barrierDropped?: { total: number };
  /**
   * Publishes admitted under a superseded schema version
   * inside its `graceMs` migration window (EB-700), copied
   * from `getStats().deprecatedSchemaVersions` and the
   * per-topic `TopicStats.deprecatedSchemaVersions` rows:
   * the payload validated against an older validator that a
   * newer `setTopicSchemaVersion` registration superseded.
   * These publishes were accepted, not lost — the warning
   * is that producers still speaking the old schema will
   * be rejected wholesale once the grace window closes.
   * Grading looks at the cumulative total only; it does
   * not auto-clear when producers migrate. Live stats
   * always carry them (zero / no rows when no publish was
   * ever admitted under a superseded version), so absent
   * means only an old snapshot. Topic names and counts
   * only: never payloads or schema-version details.
   * Payload-structure drift (`schema-drift`) and
   * retired-alias rejections (`alias-retired-publishes`,
   * EB-693) are different surfaces and are not graded
   * here.
   */
  deprecatedSchemaPublishes?: {
    total: number;
    byTopic: Array<{ topic: string; deprecated: number }>;
  };
  /**
   * Cumulative dead-letter enqueues (EB-701), copied from
   * `getStats().deadLetteredMessages`: every reliable-
   * subscription message that exhausted its redelivery budget
   * and was moved into a dead-letter queue. Grading looks at
   * the cumulative total only; it does not auto-clear when the
   * DLQ drains — `dead-letter-backlog` grades only the live
   * stock still held, so once entries are replayed, expired,
   * or evicted, the historical enqueue volume would otherwise
   * leave no trace in the report. No per-subscriber rows are
   * carried here, so none are invented. Live stats always
   * carry the total (zero when no message has ever been
   * dead-lettered), so absent means only an old snapshot.
   * Count only: never payloads, subscriber ids, or topics.
   * DLQ TTL expiry (`dlq-expired`, EB-677) and auto-replay
   * exhaustion are different surfaces and are not graded here.
   */
  deadLetteredMessages?: { total: number };
  /**
   * Per-topic publish rate-limit shed (EB-702), copied from
   * `getStats().rateLimitedMessages` and the per-topic
   * `TopicStats.rateLimitedMessages` rows: publishes shed
   * because the topic's token bucket (`setTopicRateLimit`)
   * was empty. Those publishes were never fanned out and
   * `publish` returned 0, but unlike the bus-wide
   * (`global-rate-limited`, EB-689) and per-publisher/per-key
   * (`publish-rate-limited`, EB-690) admission sheds, each
   * per-topic shed consumes a sequence number, so subscribers
   * observe the loss as a sequence gap. Grading looks at the
   * cumulative total only; it does not auto-clear when the
   * bucket refills or the rule is cleared. Live stats always
   * carry them (zero / no rows when no per-topic limit ever
   * shed), so absent means only an old snapshot. Topic names
   * and counts only: never publisher identities or payloads.
   */
  topicRateLimited?: {
    total: number;
    byTopic: Array<{ topic: string; rateLimited: number }>;
  };
  /**
   * Adaptive publish-side throttling shed (EB-703), copied from
   * `getStats().throttledMessages`: messages shed before enqueue
   * because an opt-in throttled subscriber's queue was over its
   * high-water mark (`SubscribeOptions.throttle`). Those messages
   * never reached the queue and surface as sequence gaps.
   * Grading looks at the cumulative total only; it does not
   * auto-clear when throttling disengages or the queue drains.
   * Live stats always carry the total (zero when no adaptive
   * throttling ever shed), so absent means only an old snapshot.
   * Count only: never payloads or subscriber ids. Post-enqueue
   * queue shed (`subscriber-queue-dropped`) is a different
   * surface and is not graded here, so the two never
   * double-count. The live `throttledSubscribers` count is
   * evidence for the suggestion, not graded itself.
   */
  throttledMessages?: { total: number };
  /**
   * Consumer-group lag SLO breach episodes (EB-704), copied from
   * `getStats().lagSloBreaches`: edge-triggered episodes where a
   * group's lag held past the `groupLag.slo` bounds
   * (`maxLagMessages` / `maxLagMs`) for `breachSamples`
   * consecutive samples. Episode-level count only — not a
   * message count and not the current lag; the
   * `consumer-group-lag` check grades current lag over
   * threshold separately, so the two never double-count.
   * Grading looks at the cumulative total only; it does not
   * auto-clear when lag falls back and the latch rearms. Live
   * stats always carry the total (zero when no SLO is
   * configured or none ever breached), so absent means only an
   * old snapshot. Count only: never group ids, topics, or
   * payloads. The live `groupLag` rows and
   * `lagSloHasBreachCallback` are evidence for the suggestion,
   * not graded themselves.
   */
  lagSloBreaches?: { total: number };
  /**
   * Processing-latency SLO miss excursions (EB-705), copied from
   * `getStats().sloMisses`: edge-triggered excursions where a
   * latency-SLO subscriber's windowed handler p99 crossed its
   * `latencySlo.p99ThresholdMs` while `processingLatencySloAlert`
   * attribution was armed. Excursion-level count only — not a
   * count of over-threshold messages and not the current p99;
   * the `slow-subscribers` check grades current p99 breaches
   * separately, so the two never double-count. Grading looks at
   * the cumulative total only; it does not auto-clear when p99
   * falls back and the latch rearms. Live stats always carry the
   * total (zero when attribution was never armed or no excursion
   * ever fired), so absent means only an old snapshot. Count
   * only: never subscriber ids, patterns, or payloads. The live
   * `sloMissesByPhase` rows are evidence for the suggestion, not
   * graded themselves.
   */
  sloMisses?: { total: number };
  /**
   * Operator-paused consumer groups (EB-706), copied from
   * `getStats().pausedGroups`: groupIds held by `pauseGroup`
   * (EB-141), sorted. Live grading, not cumulative: the check
   * warns while any group is paused and self-clears on
   * `resumeGroup`. The pause is sticky across member churn —
   * a group dissolved and re-created under the same groupId
   * stays paused, and only `resumeGroup` clears it (which
   * itself needs a live competing set under that groupId).
   * Absent on snapshots taken before EB-706 wired it through —
   * treated exactly like no groups paused. Group ids only:
   * never member ids, patterns, or payloads. The live
   * `groupLag` rows are evidence for the suggestion, not
   * graded themselves.
   */
  pausedGroups?: string[];
  /**
   * Mirrored copies shed by shadow subscribers' independent
   * backpressure queues (EB-707), copied from
   * `getStats().shadowDroppedMessages`: a shadow subscription
   * (EB-63) receives a full copy of production traffic in its
   * own queue for new-handler validation, and a saturated
   * shadow sheds only its own copy per its own drop policy.
   * The shed copies are not lost production deliveries —
   * `subscriber-queue-dropped` (EB-696) grades production
   * queue shed separately, so the two never double-count —
   * but the validation sample is systematically missing them,
   * and once the shadow queue drains no live signal remains.
   * Grading looks at the cumulative total only; it does not
   * auto-clear when shadow queues drain. Live stats always
   * carry the total (zero when no shadow queue ever shed), so
   * absent means only an old snapshot. Count only: never
   * subscriber ids, topic names, or payloads. The live
   * per-shadow `getStats().shadows` rows are evidence for the
   * suggestion, not graded themselves; `shadowedMessages`
   * itself is not graded.
   */
  shadowDroppedMessages?: { total: number };
  /**
   * Publish payload bytes rejected by per-topic payload-size
   * caps (EB-708), copied from `getStats().payloadRejectedBytes`
   * and the per-topic `TopicStats.payloadRejectedBytes` rows:
   * the sum of the JSON UTF-8 byte sizes of every publish the
   * `setTopicMaxPayloadBytes` admission gate refused. This is a
   * byte total, not a message count — one huge rejected payload
   * moves it more than many small ones — and each rejected
   * publish was never admitted: it consumed no sequence number
   * and was never delivered, so subscribers see no gap and no
   * other live signal remains once producers slim down.
   * Grading looks at the cumulative byte total only; it does
   * not auto-clear when payloads shrink or the cap is raised.
   * Live stats always carry them (zero / no rows when no
   * publish was ever rejected by a payload-size cap), so absent
   * means only an old snapshot. Topic names and byte counts
   * only: never payloads or publisher identities. The shared
   * `rejectedMessages` admission total is not graded here, and
   * message-size-cap (`setTopicMaxMessageBytes`) rejections do
   * not move this counter.
   */
  payloadRejectedBytes?: {
    totalBytes: number;
    byTopic: Array<{ topic: string; bytes: number }>;
  };
  /**
   * Subscribers currently out of delivery credit (EB-709),
   * copied from `getStats().creditExhaustedSubscribers`: a
   * credit-based flow-control subscriber (`grantCredits`,
   * EB-117) whose balance reached zero through deliveries, so
   * further delivery is held while its backlog stays queued
   * under its normal backpressure policy. Live grading, not
   * cumulative: the check warns while any subscriber sits
   * exhausted and self-clears as soon as credit is granted
   * again — unlike the cumulative shed/rejection totals, a
   * re-grant removes the condition itself, not just its
   * cause. Subscribers never granted credit are unlimited
   * and never counted. Live stats always carry the count
   * (zero when no subscriber is exhausted), so absent means
   * only an old snapshot. Count only: never subscriber ids,
   * patterns, or payloads. The pacing live counts
   * (`shapedSubscribers`, `rampingSubscribers`) are not
   * graded here.
   */
  creditExhaustedSubscribers?: { count: number };
  /**
   * Transactional outbox relay state (EB-645), copied from the
   * `getStats()` outbox fields. Live stats always carry them (all
   * zero when no relay is attached), so absent means only an old
   * snapshot. Counts only: never record payloads.
   */
  outbox?: { pending: number; lagMs: number; cursor: number; relayed: number };
  /**
   * Admission-webhook denial counters (EB-648), copied from
   * `getStats().webhookDeniedMessages` / `.webhookErrorMessages`:
   * `denied` counts every publish the external admission webhook
   * shed (explicit `{"allowed": false}` plus fail-closed fault
   * denials), `errors` the fault subset (timeout / transport error /
   * malformed response under `failureMode: 'fail-closed'`). Live
   * stats always carry both (zero when no webhook is configured), so
   * absent means only an old snapshot. Counts only: never the
   * webhook URL, headers, or credentials.
   */
  admissionWebhook?: { denied: number; errors: number };
  /**
   * Request-reply RPC counters (EB-710), copied from
   * `getStats().rpc` (`requestResponse`, EB-178): `timeouts`
   * counts calls that rejected waiting for a response,
   * `discardedResponses` responses dropped as late, duplicate,
   * or unknown-correlation. Both are cumulative since start,
   * so once either is above zero the check warns and does not
   * clear when responders recover — after the waiters drain,
   * no live signal remains. `requests` / `responses` /
   * `pending` are evidence only: pending waiters are a normal
   * in-flight state and are never graded. Live stats always
   * carry the counters (all zero before any timeout or
   * discard), so absent means only an old snapshot. Counts
   * only: never correlation ids or payloads.
   */
  rpc?: {
    timeouts: number;
    discardedResponses: number;
    requests: number;
    responses: number;
    pending: number;
  };
  /**
   * Dormant recurring jobs (EB-711), copied from
   * `getStats().recurringJobs.jobs` rows flagged `dormant`:
   * cron jobs rebuilt from the durable log after a restart
   * whose payload factory (in-process state) could not be
   * restored, so they have no timer and never fire until the
   * application re-registers the same (topic, cron) with
   * `scheduleRecurring`, which supersedes the dormant entry.
   * Live grading, not cumulative: the check warns while any
   * dormant entry exists and self-clears on re-registration.
   * Paused jobs are deliberate operator holds and are never
   * counted here; error/trigger counts are not graded. Live
   * stats always carry the rows (empty when none are
   * dormant), so absent means only an old snapshot. Rows
   * carry id / topic / cron only — never payloads or
   * factories.
   */
  dormantRecurringJobs?: {
    count: number;
    rows: Array<{ id: string; topic: string; cron: string }>;
  };
  /**
   * Slow-handler synchronous-blocking invocations (EB-712),
   * copied from `getStats().slowHandlers` (EB-191): `count` is
   * the cumulative number of handler invocations whose
   * synchronous execution exceeded their subscriber's
   * slow-handler threshold (default 100ms), each moving the
   * rest of its drain to a macrotask; `lastMs` is the most
   * recent such invocation's elapsed time, evidence only and
   * never graded on its own. Cumulative since start, so once
   * `count` is above zero the check warns and does not clear
   * when handlers speed up again — and without an
   * `onSlowHandler` callback the repeated event-loop blocking
   * is otherwise silent (`slow-subscribers` grades queue-dwell
   * p99, not a handler's own synchronous execution). Live stats
   * always carry both (all zero when none has fired), so absent
   * means only an old snapshot. Counts only: never subscriber
   * ids, patterns, or payloads.
   */
  slowHandlers?: { count: number; lastMs: number };
  /**
   * Failed durable-log replay passes (EB-713), copied from
   * `getStats().replayProgress` rows flagged `failed`: a resume
   * replay (`resumeFromSeq` / `resumeFromTime`, EB-71) that
   * aborted fail-closed part-way (for example a
   * dictionary-compressed record whose dictionary is not
   * registered, or a throwing content filter), leaving the
   * subscriber with only part of its history. The state lives
   * on the subscriber after the pass, and a throttled pass
   * that fails in a later chunk has no caller left to rethrow
   * to — without an `onReplayProgress` callback the abort is
   * otherwise silent. Live grading, not cumulative: the check
   * warns while any failed row exists and self-clears when
   * that subscriber unsubscribes (its row goes with it).
   * In-progress passes (`done` and `failed` both false) are a
   * normal state and deliberately skipped records (content
   * filter / TTL / sampling) are not failures; neither is
   * graded. Live stats always carry the rows (empty when no
   * pass has failed), so absent means only an old snapshot.
   * Rows carry subscriber id / pattern / counts / error
   * message only — never payloads.
   */
  replayFailures?: {
    count: number;
    rows: Array<{
      subscriberId: string;
      pattern: string;
      total: number;
      replayed: number;
      skipped: number;
      error?: string;
    }>;
  };
  /**
   * Set lag-forecast alert latches (EB-714), copied from
   * `getStats().lagForecast` rows flagged `alerted`: the
   * least-squares watermark trend (EB-183) predicts the queue
   * will reach its lag `thresholdMs` within
   * `forecastHorizonMs` while still below it. The latch only
   * sets when an `onLagForecast` callback is installed, and
   * that callback fires once per predicted excursion — an
   * operator polling the health report afterwards still saw
   * healthy until an actual breach. Live grading, not
   * cumulative: the check warns while any latch is set and
   * self-clears when the trend flattens or the queue drains
   * and the latch re-arms. Trend rows without a set latch
   * (including threshold-less reporting rows) are not graded,
   * and neither slope nor confidence is graded on its own.
   * This is a prediction, distinct from `lag-slo-breaches`,
   * which grades breaches that already happened, so the two
   * do not double-count. Live stats always carry the rows
   * (empty when no latch is set), so absent means only an old
   * snapshot. Rows carry subscriber id / pattern / watermark /
   * predicted crossing / confidence only — never payloads.
   */
  lagForecastAlerts?: {
    count: number;
    rows: Array<{
      subscriberId: string;
      pattern: string;
      watermarkMs: number;
      forecastMsAtThreshold?: number;
      confidence: number;
    }>;
  };
  /**
   * Saturated maxInflight subscribers (EB-715), copied from
   * `getStats().inFlightUsage` rows where `inFlight` has
   * reached `maxInflight`: the opt-in cap (EB-67) on
   * simultaneously unsettled handler invocations is full, so
   * drain stops taking new messages for that subscriber and
   * further messages stay queued in FIFO order, never
   * dropped, until a handler settles and a slot frees. The
   * usage rows already existed in stats, but the doctor never
   * graded saturation, so a subscriber wedged at its cap by
   * slow (or never-settling) handlers still left the health
   * report healthy while its backlog only grew. Live
   * grading, not cumulative: the check warns while any
   * subscriber sits at its cap and self-clears once handlers
   * settle and slots free. Rows below their cap are not
   * graded, and neither is `deliveryConcurrency` — that caps
   * simultaneously *executing* handler invocations (execution
   * concurrency, EB-159) and carries an always-present row
   * per subscriber, so grading it would flag ordinary serial
   * execution; this check grades unsettled-invocation
   * saturation only. Live stats always carry the rows (empty
   * when no subscriber is at its cap), so absent means only
   * an old snapshot. Rows carry subscriber id / pattern /
   * cap / unsettled count only — never payloads.
   */
  inflightSaturation?: {
    count: number;
    rows: Array<{
      subscriberId: string;
      pattern: string;
      maxInflight: number;
      inFlight: number;
    }>;
  };
  /**
   * Saturated per-topic subscriber caps (EB-716), copied from
   * `getStats().topicSubscriberLimits` rows where
   * `currentSubscribers` has reached `maxSubscribers`: the
   * opt-in cap (EB-81, `setTopicMaxSubscribers`) is full, so
   * new subscribe-family registrations matching the rule
   * throw `SubscriptionLimitError` before registering, while
   * existing subscribers keep receiving — lowering a cap
   * never kicks them, so `currentSubscribers` can also sit
   * above `maxSubscribers` after a lowering. The limit rows
   * already existed in stats, but the doctor never graded
   * saturation, so a topic whose new consumers were being
   * rejected (subscription storm guard firing, or capacity
   * planned too small) still left the health report healthy;
   * `tenant-quotas` grades tenant quotas and
   * `inflight-saturation` grades per-subscriber unsettled
   * slots, neither sees topic-level subscriber capacity.
   * Live grading, not cumulative: the check warns while any
   * rule is at or over its cap and self-clears once an
   * unsubscribe frees a slot or the rule is raised/cleared.
   * Live stats always carry the rows (empty when no rule is
   * saturated), so absent means only an old snapshot. Rows
   * carry rule / cap / live count only — never subscriber
   * ids or payloads.
   */
  topicSubscriberLimitSaturation?: {
    count: number;
    rows: Array<{
      rule: string;
      maxSubscribers: number;
      currentSubscribers: number;
    }>;
  };
  /**
   * Subscribers whose ack-latency window holds over-SLO
   * samples (EB-717), copied from `getStats().ackLatency`
   * rows where `samples > 0` and `withinSlo < samples`: the
   * opt-in end-to-end ack-latency sampling (EB-40,
   * `SubscribeOptions.ackLatency` / `ackSloMs`) found
   * accepted→ack round trips slower than the subscriber's
   * SLO, so its windowed SLO attainment has dropped below
   * 100% — the consumer is slow somewhere across queue wait,
   * handler and downstream before `ack()`. The summary rows
   * already existed in stats (and in Prometheus/OTLP), but
   * the doctor never graded attainment, so a consumer
   * chronically acking past its SLO still left the health
   * report healthy; `slo-misses` grades handler processing
   * p99 excursions and `slow-subscribers` queue dwell,
   * neither sees the full accepted→ack round trip. Window
   * grading, not cumulative: the check warns while any
   * window still holds over-SLO samples and self-clears
   * once they age out of the rolling window (or a
   * `setAckLatency` revision recomputes attainment). Live
   * stats always carry the rows (empty when every window is
   * fully within SLO), so absent means only an old
   * snapshot. Rows carry subscriber id / pattern / sample
   * counts / attainment / p99 only — never payloads, and
   * not the `ackSloMs` threshold itself, which the stats
   * rows do not carry.
   */
  ackLatencySlo?: {
    count: number;
    rows: Array<{
      subscriberId: string;
      pattern: string;
      samples: number;
      withinSlo: number;
      sloAttainment: number;
      p99Ms: number;
    }>;
  };
  /**
   * Ack-timeout redeliveries per reliable subscriber
   * (EB-718), copied from `getStats().nackReasons` rows
   * (EB-129) where `ackTimeout > 0`, with `total` the sum
   * across rows: the ack-timeout timer requeued deliveries
   * that were never acked within `ackTimeoutMs`, so a
   * consumer may be stuck, a downstream dependency hung, or
   * `ackTimeoutMs` tighter than handler latency. The
   * per-subscriber nack-reason rows already existed in
   * stats (and in Prometheus as
   * `eventbus_nack_reasons_total{reason="ack_timeout"}`),
   * but the doctor never graded them, so a consumer that
   * never acks — redelivered by the timer again and again —
   * still left the health report healthy;
   * `dead-lettered-messages` grades only the end state
   * (redeliveries exhausted into the DLQ) and
   * `ack-latency-slo` only deliveries that did ack, just
   * late. Cumulative grading, not a window: counters never
   * decrement, so the check warns while `total > 0` and
   * does not self-clear on recovery — a flat total is
   * history, a climbing one is ongoing. The sibling
   * `handlerThrow` / `explicitNack` counters are normal
   * retry signals and are deliberately not graded (they
   * appear in the suggestion as evidence only), so rows
   * carrying only those never reach this field. Live stats
   * always carry the rows (empty when no delivery has
   * timed out), so absent means only an old snapshot. Rows
   * carry subscriber id / pattern / count only — never
   * payloads or message ids.
   */
  ackTimeouts?: {
    total: number;
    rows: Array<{
      subscriberId: string;
      pattern: string;
      ackTimeout: number;
    }>;
  };
  /**
   * Slow publish-admission samples per topic (EB-719),
   * copied from `getStats().publishLatency` rows where
   * `slowCount > 0`, with `totalSlow` the sum across rows:
   * publish admission (first gate to admission decision)
   * took at or above `slowAdmissionThresholdMs` for those
   * samples, so an admission gate (schema validation, ACL,
   * admission webhook) on the topic may be chronically
   * slow. The per-topic rows already existed in stats (and
   * in Prometheus as
   * `eventbus_publish_admission_slow_total`), but the
   * doctor never graded them, so a topic whose publish
   * p99 kept crossing the threshold still left the health
   * report healthy; `slow-handler-invocations` grades
   * only handler synchronous blocking and `slo-misses`
   * only handler processing p99 — neither sees the
   * admission segment. Windowed grading, not cumulative:
   * `slowCount` counts samples in the topic's rolling
   * publishLatency window, so the check warns while
   * `totalSlow > 0` and self-clears once slow samples age
   * out of the window. Deliberately sourced from the full
   * `publishLatency` rows, not `slowAdmissionTopics` —
   * that is only a top-5 p99 ranking, so a slow-sample
   * topic could be truncated away. Live stats always
   * carry the rows (empty when sampling is disabled or no
   * topic has slow samples), so absent means only an old
   * snapshot. Rows carry topic / counts / p99 only —
   * never payloads, and not the `slowAdmissionThresholdMs`
   * value itself, which the stats rows do not carry.
   */
  slowAdmission?: {
    totalSlow: number;
    rows: Array<{
      topic: string;
      slowCount: number;
      samples: number;
      p99Ms: number;
    }>;
  };
  /**
   * Delayed-delivery fan-out schedule skew (EB-720), copied
   * from `getStats().delayedScheduleSkew` (EB-136) plus the
   * live `alertThresholdMs` from the bus's resolved
   * schedule-skew options: delayed messages fan out on the
   * first sweep at or after `deliverAt`, so the skew
   * (`fanOutAt - deliverAt`) distribution is the
   * timer-fidelity signal — a p99 persistently over the
   * operator's own `alertThresholdMs` means sweep lag
   * (event-loop blocking or sweep backlog) is making
   * delayed fan-out systematically late. The summary
   * already existed in stats (and in Prometheus as
   * `eventbus_delayed_schedule_skew_ms{quantile}`), but
   * the doctor never graded it, so that drift still left
   * the health report healthy; `missed-deadline` grades
   * only the end state (deadline passed, message lost)
   * and `delayed-capacity-rejected` only admission
   * rejection — neither sees timing-precision drift, and
   * with no `onScheduleSkew` callback configured the
   * per-sample alert is silent too. Windowed grading:
   * the check warns while p99 exceeds the threshold and
   * self-clears once skewed samples age out of the
   * rolling window. `alertThresholdMs` is the operator's
   * own per-sample alert threshold, reused as the
   * grading bar; when it is not configured the check
   * passes ungraded — no default threshold is invented
   * (the EB-717 rule). Live stats always carry the
   * summary (zeroed when sampling is disabled), so absent
   * means only an old snapshot. Carries distribution
   * numbers and the threshold only — never delay ids or
   * topics.
   */
  delayedScheduleSkew?: {
    samples: number;
    p50Ms: number;
    p99Ms: number;
    maxMs: number;
    alertThresholdMs?: number;
  };
  /**
   * Materialized state-store evictions (EB-721), copied
   * from `getStats().stateStore` (EB-171): `keys` tracked
   * under the live `maxKeys` bound (EB-329) and the
   * cumulative `evictedKeys` count of
   * least-recently-updated keys the bound has evicted.
   * The counters already existed in stats (and in
   * Prometheus as
   * `eventbus_statestore_evicted_keys_total`), but the
   * doctor never graded them, so key cardinality
   * outgrowing `maxKeys` — materialized state silently
   * evicted, downstream reads missing or stale until
   * rebuilt from source — still left the health report
   * healthy; the existing cumulative family grades only
   * message-side shedding/drops, never state-side loss.
   * Cumulative grading: any eviction warns, never
   * fails, and does not self-clear — raising `maxKeys`
   * stops future evictions but does not clear the
   * historical count. `keys == maxKeys` with zero
   * evictions still passes; no saturation ratio is
   * invented. Absent means the store is not enabled or
   * an old snapshot — indistinguishable here, and the
   * detail says so. Carries the three counters only —
   * never key names or values.
   */
  stateStore?: {
    keys: number;
    evictedKeys: number;
    maxKeys: number;
  };
  /**
   * Durable replay-throttle pauses (EB-722), copied from
   * `getStats().replayThrottled` (EB-164): `count`
   * subscriptions whose durable-log resume replay is
   * currently paused by the replay rate limit, waiting
   * for admission budget. The live count already
   * existed in stats, but the doctor never graded it,
   * so a rate bound set too low — or a durable backlog
   * too large — left subscribers stuck in catch-up,
   * not yet caught up to the live tail, while the
   * health report stayed healthy. Unlike the
   * steady-state delivery pacing counts
   * (`shapedSubscribers` / `rampingSubscribers`, EB-709,
   * deliberately ungraded: their queues keep draining),
   * this is recovery-time replay pause — the
   * subscription has not caught up and recovery is
   * unfinished; unlike `replay-failures` (EB-713) the
   * pass has not failed, it is only throttle-paused.
   * Live grading: any paused subscriber warns, never
   * fails, and self-clears once budget refills, replay
   * resumes and catches up, and the count returns to
   * zero. Absent means only an old snapshot. Carries
   * the count only — never subscriber ids or patterns.
   */
  replayThrottled?: {
    count: number;
  };
  /**
   * Subscribers currently refusing new arrivals under
   * the 'block' backpressure tier (EB-723), copied
   * from `getStats().blockedSubscribers` (EB-83):
   * `count` saturated subscribers whose preserved
   * backlog is refusing new arrivals right now. The
   * live count already existed in stats, but the
   * doctor never graded it — `subscriber-queue-dropped`
   * (EB-696) grades only the cumulative dropped /
   * blocked totals and never auto-clears, so it cannot
   * distinguish "refusing arrivals right now" from
   * "refused some in the past": a queue that has
   * drained and a queue still saturated look the same.
   * Live grading: any currently blocked subscriber
   * warns, never fails, and self-clears once the
   * queue drains below its high-water mark and the
   * count returns to zero. Absent means only an old
   * snapshot. Carries the count only — never
   * subscriber ids or patterns.
   */
  blockedSubscribers?: {
    count: number;
  };
  /**
   * Per-subscriber sliding-window rate-limit backlog
   * (EB-724), copied from
   * `getStats().rateLimitedWaiting`: one row per
   * subscriber with `rateLimit` enabled, carrying the
   * messages currently held back for lack of window
   * budget. Only sliding-window holds count — a
   * backlog held back by shaping or the health probe
   * does not appear here. The live rows already
   * existed in stats, but the doctor never graded
   * them, so delivery actively being paced by the
   * window — messages waiting, latency accruing —
   * still left the health report healthy;
   * `throttled-messages` (EB-703) grades only the
   * cumulative adaptive publish-side shed total and
   * never auto-clears, so it cannot show a live
   * rate-limit backlog (nothing is shed here, the
   * messages wait). Live grading: any row with
   * `waiting > 0` warns, never fails, and self-clears
   * as the window slides and the held messages
   * deliver. Empty/all-zero passes; absent means only
   * an old snapshot. Carries subscriber id, pattern
   * and waiting count per row — never payloads.
   */
  rateLimitedWaiting?: Array<{
    subscriberId: string;
    pattern: string;
    waiting: number;
  }>;
  /**
   * Dual-stream join key-function throws (EB-727),
   * assembled from `getStats().joins`: one row per
   * live join whose `on` key function has thrown
   * (`keyErrors > 0`), plus their summed `total`.
   * A throw is error-isolated — the arrival is
   * skipped and counted — so a payload-shape change
   * that breaks the key function's assumptions
   * silently shrinks combined output while the
   * health report stayed healthy; the count lived
   * only on the per-join stats row, with no bus-wide
   * total and no callback to hang. Distinct from
   * `stream-join-dropped` (EB-695), which grades
   * late/evicted timing-and-buffer drops: here the
   * arrival never even got a key. Cumulative while
   * the join lives — the count does not fall back
   * when payloads heal, and only `leaveJoin`
   * removing the row clears it. `total > 0` warns,
   * never fails; empty/all-zero passes; absent
   * means only an old snapshot. Carries join id and
   * count per row — never keys, topics or payloads.
   */
  streamJoinKeyErrors?: {
    total: number;
    rows: Array<{
      joinId: string;
      keyErrors: number;
    }>;
  };
  /**
   * CEP sequence-pattern `keyOf` throws (EB-732),
   * assembled from the CEP engine's per-pattern rows:
   * one row per live pattern whose `keyOf` has thrown
   * (`keyErrors > 0`), plus their summed `total` (the
   * same sum `getStats().cep.keyErrors` reports). A
   * throw is error-isolated — the pattern skips the
   * message wholesale and its partials do not advance
   * — so a payload-shape change that breaks the
   * extractor silently shrinks sequence matching, or
   * ends it, while the health report stayed healthy;
   * before EB-732 the throw was not counted anywhere.
   * Distinct from `stream-join-key-errors` (EB-727),
   * which grades a dual-stream join's `on` key
   * function: here a sequence pattern never even gets
   * a correlation key for the message. Cumulative
   * while the pattern lives — the count does not fall
   * back when payloads heal, a paused pattern is not
   * observed so it does not grow, and only
   * `clearSequence` removing the pattern clears it.
   * `total > 0` warns, never fails; empty/all-zero
   * passes; absent means only an old snapshot.
   * Carries pattern id and count per row — never
   * keys, topics or payloads.
   */
  cepKeyErrors?: {
    total: number;
    rows: Array<{
      patternId: string;
      keyErrors: number;
    }>;
  };
  /**
   * CEP sequence-pattern `emitMatch` throws (EB-733),
   * assembled from the CEP engine's per-pattern rows:
   * one row per live pattern whose match emission has
   * thrown (`emitErrors > 0`), plus their summed
   * `total` (the same sum `getStats().cep.emitErrors`
   * reports). Emission is the bus publish pipeline for
   * the derived `cep.<patternId>` message, and the
   * match is counted before it runs — so a throw means
   * the pattern fully matched and `matches` includes
   * it, yet the derived message never landed on the
   * bus and downstream subscribers silently miss it.
   * Distinct from `cep-key-errors` (EB-732), where a
   * `keyOf` throw keeps the message out of the pattern
   * and partials do not advance: here the pattern
   * completed. Cumulative while the pattern lives —
   * the count does not fall back when publishing heals,
   * and only `clearSequence` removing the pattern
   * clears it. `total > 0` warns, never fails;
   * empty/all-zero passes; absent means only an old
   * snapshot. Carries pattern id and count per row —
   * never keys, topics or payloads.
   */
  cepEmitErrors?: {
    total: number;
    rows: Array<{
      patternId: string;
      emitErrors: number;
    }>;
  };
  /**
   * Dual-stream join derived-message emission throws
   * (EB-735), assembled from `getStats().joins`: one
   * row per live join whose emission has thrown
   * (`emitErrors > 0`), plus their summed `total`.
   * Emission is the bus publish pipeline for the
   * derived `outputTopic` message, and the pair is
   * counted (`joined`) before it runs — so a throw
   * means the two sides matched and `joined` includes
   * it, yet the combined message never landed on the
   * bus and downstream subscribers silently miss it;
   * before EB-735 the throw was swallowed uncounted.
   * Distinct from `stream-join-key-errors` (EB-727),
   * where a key-function throw skips the arrival
   * before it enters the join and `joined` is not
   * counted: here the pair completed. Cumulative
   * while the join lives — the count does not fall
   * back when publishing heals, and only `leaveJoin`
   * removing the join clears it. `total > 0` warns,
   * never fails; empty/all-zero passes; absent means
   * only an old snapshot. Carries join id and count
   * per row — never keys, topics or payloads.
   */
  streamJoinEmitErrors?: {
    total: number;
    rows: Array<{
      joinId: string;
      emitErrors: number;
    }>;
  };
  /**
   * Cumulative CAS conditional-publish compare failures
   * (EB-738), assembled from `getStats()`: one row per
   * topic whose `publishCompareAndSet` writes have been
   * rejected for a stale expected version/value
   * (`casMismatches > 0`), plus the bus-wide `total`
   * (`BusStats.casMismatches`). A mismatch rejects the
   * whole publish — no seq consumed, nothing written to
   * the durable log, nothing delivered — so a non-zero
   * count proves some writer is writing from an
   * out-of-date view of the stored row (optimistic-
   * concurrency contention or a desynchronised state
   * writer). Distinct from `dedup-dropped` /
   * `idempotentHits`, where a duplicate is suppressed
   * but the first copy was already delivered: here the
   * conditional write itself was refused and never
   * landed. Cumulative and non-decreasing — the count
   * does not fall back when writers resynchronise.
   * `total > 0` warns, never fails; empty/all-zero
   * passes; absent means only an old snapshot. Carries
   * topic and count per row — never keys or payloads.
   */
  casMismatches?: {
    total: number;
    rows: Array<{
      topic: string;
      casMismatches: number;
    }>;
  };
}

/** Tuning for `diagnoseBusHealth` / `exportBusHealth()`. */
export interface DoctorOptions {
  /**
   * p99 queue-dwell (ms) above which a top-slowest subscriber warns.
   * Default 1000: a full second of queue dwell means the consumer is
   * starved behind its own backlog. No module defines a bus-wide
   * threshold for this ranking, so the doctor owns the default —
   * per-subscriber handler-p99 SLOs (EB-53) are reused where configured.
   */
  slowSubscriberP99Ms?: number;
  /**
   * Lag watermark (ms) above which a lag-monitored subscriber warns when
   * it configured no `lagMonitor.thresholdMs` of its own. Default 30000:
   * EB-35 deliberately leaves the threshold absent (no alerting) unless
   * the subscriber opts in, so the doctor needs its own fallback for
   * diagnosis.
   */
  lagWatermarkDefaultMs?: number;
  /**
   * Oldest-unrelayed outbox record age (ms) above which a relay with
   * pending records warns. Default 30000: the relay defines no stall
   * threshold of its own (a climbing lag with a stuck cursor is the
   * documented stall signal), so the doctor owns the default, at the
   * same magnitude as `lagWatermarkDefaultMs`.
   */
  outboxLagWarnMs?: number;
}

/**
 * Default p99 queue-dwell (ms) flagging a slow subscriber. See
 * `DoctorOptions.slowSubscriberP99Ms`.
 */
export const DEFAULT_SLOW_SUBSCRIBER_P99_MS = 1000;

/**
 * Default lag-watermark (ms) flagging a lagging subscriber without its
 * own configured threshold. See `DoctorOptions.lagWatermarkDefaultMs`.
 */
export const DEFAULT_LAG_WATERMARK_MS = 30_000;

/**
 * Default oldest-unrelayed outbox age (ms) flagging a stalled relay.
 * See `DoctorOptions.outboxLagWarnMs`.
 */
export const DEFAULT_OUTBOX_LAG_WARN_MS = 30_000;

/** A DLQ is "nearly full" at this occupancy fraction — eviction is imminent. */
const DLQ_NEAR_FULL_FRACTION = 0.9;

function fmt(n: number): string {
  return Number.isInteger(n) ? String(n) : n.toFixed(1);
}

function checkSlowSubscribers(
  input: DoctorInput,
  opts: Required<Pick<DoctorOptions, 'slowSubscriberP99Ms'>>,
): HealthCheck {
  const slow = input.slowestSubscribers.filter((s) => s.p99Ms >= opts.slowSubscriberP99Ms);
  const parts: string[] = [];
  for (const s of slow) {
    parts.push(`${s.subscriberId} (pattern "${s.pattern}"): p99 queue dwell ${fmt(s.p99Ms)}ms over ${s.samples} samples`);
  }
  for (const b of input.breachingSubscribers) {
    parts.push(
      `${b.subscriberId} (pattern "${b.pattern}"): handler p99 ${fmt(b.p99Ms)}ms breaching its latency-SLO threshold ${fmt(b.thresholdMs)}ms`,
    );
  }
  if (parts.length === 0) {
    return {
      name: 'slow-subscribers',
      status: 'pass',
      detail: `no slow subscribers: top-${input.slowestSubscribers.length} p99 queue dwell all below ${opts.slowSubscriberP99Ms}ms and no latency-SLO breaches`,
      suggestion: 'none',
    };
  }
  return {
    name: 'slow-subscribers',
    status: 'warn',
    detail: `${parts.length} slow subscriber(s): ${parts.join('; ')}`,
    suggestion:
      'inspect the handler throughput of the listed subscribers; consider maxInflight / backpressure tuning, or scaling consumers',
  };
}

function checkSubscriberLag(
  input: DoctorInput,
  opts: Required<Pick<DoctorOptions, 'lagWatermarkDefaultMs'>>,
): HealthCheck {
  const over = input.lagWatermarks.filter(
    (s) => s.watermarkMs >= (input.lagThresholdMs.get(s.subscriberId) ?? opts.lagWatermarkDefaultMs),
  );
  if (over.length === 0) {
    return {
      name: 'subscriber-lag',
      status: 'pass',
      detail: `${input.lagWatermarks.length} lag-monitored subscriber(s), all watermarks within threshold`,
      suggestion: 'none',
    };
  }
  const parts = over.map((s) => {
    const threshold = input.lagThresholdMs.get(s.subscriberId) ?? opts.lagWatermarkDefaultMs;
    return `${s.subscriberId} (pattern "${s.pattern}"): watermark ${fmt(s.watermarkMs)}ms >= threshold ${fmt(threshold)}ms`;
  });
  return {
    name: 'subscriber-lag',
    status: 'warn',
    detail: `${over.length} subscriber(s) over lag threshold: ${parts.join('; ')}`,
    suggestion:
      'drain the backlog: check whether the handler is stuck (healthProbe), unblock the queue, or add consumer parallelism',
  };
}

function checkDeadLetterBacklog(input: DoctorInput): HealthCheck {
  const holding = input.dlqBacklog.filter((d) => d.entries > 0);
  const full = holding.filter((d) => d.entries >= d.maxEntries);
  const nearFull = holding.filter(
    (d) => d.entries < d.maxEntries && d.entries >= d.maxEntries * DLQ_NEAR_FULL_FRACTION,
  );
  const total = holding.reduce((acc, d) => acc + d.entries, 0);
  if (holding.length === 0) {
    return {
      name: 'dead-letter-backlog',
      status: 'pass',
      detail: 'no messages held in any dead-letter queue',
      suggestion: 'none',
    };
  }
  const parts = holding.map(
    (d) => `${d.subscriberId} (pattern "${d.pattern}"): ${d.entries}/${d.maxEntries} entries`,
  );
  if (full.length > 0) {
    return {
      name: 'dead-letter-backlog',
      status: 'fail',
      detail: `${total} dead-lettered message(s) held; DLQ FULL for ${full.map((d) => d.subscriberId).join(', ')} — oldest entries are being evicted: ${parts.join('; ')}`,
      suggestion:
        'raise deadLetter.maxEntries or drain urgently: inspect getDeadLetterMessages(subId), fix the poison payloads, replayDeadLetter the recoverable ones',
    };
  }
  return {
    name: 'dead-letter-backlog',
    status: 'warn',
    detail: `${total} dead-lettered message(s) held${nearFull.length > 0 ? `; nearly full: ${nearFull.map((d) => d.subscriberId).join(', ')}` : ''}: ${parts.join('; ')}`,
    suggestion:
      'inspect getDeadLetterMessages(subId) for the poison messages, fix the root cause, replayDeadLetter the recoverable ones',
  };
}

function checkConsumerGroupLag(input: DoctorInput): HealthCheck {
  const over = input.groupLag.filter((row) => row.lag > input.groupLagThresholdFor(row.groupId));
  if (over.length === 0) {
    return {
      name: 'consumer-group-lag',
      status: 'pass',
      detail: `${input.groupLag.length} group-lag row(s), all within threshold`,
      suggestion: 'none',
    };
  }
  const shown = over.slice(0, 5);
  const parts = shown.map((row) => {
    const threshold = input.groupLagThresholdFor(row.groupId);
    const where = row.partition !== undefined ? `partition ${row.partition} of ` : '';
    return `group "${row.groupId}" ${where}topic "${row.topic}": lag ${row.lag} > threshold ${threshold}`;
  });
  return {
    name: 'consumer-group-lag',
    status: 'warn',
    detail: `${over.length} group-lag row(s) over threshold${over.length > shown.length ? ` (showing ${shown.length})` : ''}: ${parts.join('; ')}`,
    suggestion:
      'add consumers to the lagging groups, or commit offsets for work already done; tune thresholds via setGroupLagThreshold',
  };
}

function checkTopicAliases(input: DoctorInput): HealthCheck {
  // Re-verify the alias table is acyclic: EB-44 already prevents cycles
  // at registration, so this is a defense-in-depth re-check, not new
  // logic. Walk every oldTopic -> newTopic chain.
  const target = new Map<string, string>();
  for (const a of input.aliases) target.set(a.oldTopic, a.newTopic);
  let maxDepth = 0;
  for (const start of target.keys()) {
    const seen = new Set<string>();
    let cur: string | undefined = start;
    let depth = 0;
    while (cur !== undefined && target.has(cur)) {
      if (cur === target.get(cur)) {
        return {
          name: 'topic-aliases',
          status: 'fail',
          detail: `alias self-loop: "${cur}" aliases to itself`,
          suggestion: 'remove the self-referencing alias; alias targets must be real topics',
        };
      }
      if (seen.has(cur)) {
        return {
          name: 'topic-aliases',
          status: 'fail',
          detail: `alias cycle detected: ${[...seen, cur].join(' -> ')}`,
          suggestion: 'break the cycle by deleting one alias in the loop; EB-44 prevents new cycles at registration',
        };
      }
      seen.add(cur);
      cur = target.get(cur);
      depth += 1;
    }
    maxDepth = Math.max(maxDepth, depth);
  }
  return {
    name: 'topic-aliases',
    status: 'pass',
    detail: `${input.aliases.length} alias(es) verified, longest chain ${maxDepth}, no cycles (re-verified; EB-44 prevents cycles at registration)`,
    suggestion: 'none',
  };
}

function checkNamespaces(input: DoctorInput): HealthCheck {
  const namespaces = input.namespaces ?? [];
  if (namespaces.length === 0) {
    return {
      name: 'namespaces',
      status: 'pass',
      detail: 'no namespaces registered',
      suggestion: 'none',
    };
  }
  const empty = namespaces.filter(
    (n) => n.topics === 0 && n.subscribers === 0 && n.publishedMessages === 0,
  );
  if (empty.length === 0) {
    return {
      name: 'namespaces',
      status: 'pass',
      detail: `${namespaces.length} namespace(s), all have topics, subscribers, or published traffic`,
      suggestion: 'none',
    };
  }
  return {
    name: 'namespaces',
    status: 'warn',
    detail: `${empty.length} empty namespace(s): ${empty.map((n) => `"${n.namespace}"`).join(', ')} — registered but with no topics, subscribers, or published messages`,
    suggestion: 'delete the unused namespaces or check the tenant wiring that should be publishing into them',
  };
}

function checkTenantQuotas(input: DoctorInput): HealthCheck {
  const quotas = input.namespaceQuotas ?? [];
  if (quotas.length === 0) {
    return {
      name: 'tenant-quotas',
      status: 'pass',
      detail: 'no namespace tenant quotas configured',
      suggestion: 'none',
    };
  }
  // EB-592: grade on current-window usage only. Lifetime sheds and
  // warnings are evidence in the detail, never the grade — a warn must
  // clear once usage drops back under the thresholds, so a tenant that
  // shed once last week does not warn forever.
  const atHard: TenantQuotaUsage[] = [];
  const atSoft: TenantQuotaUsage[] = [];
  for (const q of quotas) {
    const overHard =
      (q.messageLimit !== undefined && q.usedMessages >= q.messageLimit) ||
      (q.byteLimit !== undefined && q.usedBytes >= q.byteLimit);
    if (overHard) {
      atHard.push(q);
      continue;
    }
    const overSoft =
      (q.softMessages !== undefined && q.usedMessages >= q.softMessages) ||
      (q.softBytes !== undefined && q.usedBytes >= q.softBytes);
    if (overSoft) atSoft.push(q);
  }
  if (atHard.length === 0 && atSoft.length === 0) {
    return {
      name: 'tenant-quotas',
      status: 'pass',
      detail: `${quotas.length} namespace tenant quota(s), all within soft and hard limits`,
      suggestion: 'none',
    };
  }
  const describe = (q: TenantQuotaUsage): string => {
    const messages =
      q.messageLimit !== undefined
        ? `${q.usedMessages}/${q.messageLimit} messages`
        : `${q.usedMessages} messages (no message limit)`;
    const bytes =
      q.byteLimit !== undefined
        ? `${q.usedBytes}/${q.byteLimit} bytes`
        : `${q.usedBytes} bytes (no byte limit)`;
    return `namespace "${q.namespace}" pattern "${q.pattern}": ${messages}, ${bytes}, ${q.sheds} shed(s), ${q.warnings} warning(s) lifetime`;
  };
  const parts: string[] = [];
  if (atHard.length > 0) {
    parts.push(
      `${atHard.length} tenant quota(s) at the hard limit (publishes are being shed): ${atHard.map(describe).join('; ')}`,
    );
  }
  if (atSoft.length > 0) {
    parts.push(
      `${atSoft.length} tenant quota(s) at the soft threshold (shedding starts at the hard limit): ${atSoft.map(describe).join('; ')}`,
    );
  }
  return {
    name: 'tenant-quotas',
    status: 'warn',
    detail: parts.join('; '),
    suggestion:
      'raise the limit with setNamespaceQuota (or remove the rule with clearNamespaceQuota) and compare getStats().namespaceQuotas',
  };
}

function checkCircuitBreakers(input: DoctorInput): HealthCheck {
  const breakers = input.circuitBreakers ?? [];
  if (breakers.length === 0) {
    return {
      name: 'circuit-breakers',
      status: 'pass',
      detail: 'no publish circuit breakers configured',
      suggestion: 'none',
    };
  }
  // EB-622: grade on the live gate state only. The cumulative trip
  // counter (`circuitBreakerTrips`) is never the criterion — a breaker
  // that tripped last week and closed again must not fail forever.
  // Open means publishes are being fast-fail refused right now (fail);
  // half-open means the gate is probing a possibly-still-sick downstream
  // (warn). No new threshold is introduced.
  const open = breakers.filter((b) => b.state === 'open');
  const halfOpen = breakers.filter((b) => b.state === 'half-open');
  if (open.length === 0 && halfOpen.length === 0) {
    return {
      name: 'circuit-breakers',
      status: 'pass',
      detail: `${breakers.length} publish circuit breaker(s), all closed`,
      suggestion: 'none',
    };
  }
  const describe = (b: (typeof breakers)[number]): string =>
    `topic "${b.topic}": state ${b.state}, ${b.rejectedMessages} rejected message(s)`;
  const parts: string[] = [];
  if (open.length > 0) {
    parts.push(
      `${open.length} publish circuit breaker(s) open (publishes are being fast-fail refused): ${open.map(describe).join('; ')}`,
    );
  }
  if (halfOpen.length > 0) {
    parts.push(
      `${halfOpen.length} publish circuit breaker(s) half-open (probing the downstream): ${halfOpen.map(describe).join('; ')}`,
    );
  }
  return {
    name: 'circuit-breakers',
    status: open.length > 0 ? 'fail' : 'warn',
    detail: parts.join('; '),
    suggestion:
      'check the downstream subscribers of the listed topic(s) for the fault that tripped the breaker; retune thresholds with revisePublishCircuitBreaker only once the downstream is healthy, and compare getStats().circuitBreakers',
  };
}

function checkPausedTopics(input: DoctorInput): HealthCheck {
  const paused = input.pausedTopics ?? [];
  if (paused.length === 0) {
    return {
      name: 'paused-topics',
      status: 'pass',
      detail: 'no topics paused',
      suggestion: 'none',
    };
  }
  // EB-625: grade on the live pause rules only. A shed-mode pause
  // refuses publishes right now (and burns a sequence number per
  // refusal), so it fails like an open circuit breaker. A queue-mode
  // pause holds publishes for the resume — degraded, not refused —
  // so it warns, unless its EB-401 buffer bound is reached, at which
  // point further publishes shed exactly like shed mode and it fails.
  // No new threshold: the bound compared against is the rule's own.
  const shedding = paused.filter(
    (p) =>
      p.mode === 'shed' ||
      (p.maxBuffered !== undefined && p.bufferedMessages >= p.maxBuffered),
  );
  const describe = (p: (typeof paused)[number]): string =>
    p.mode === 'shed'
      ? `topic "${p.topicPattern}": mode shed (publishes are being rejected)`
      : `topic "${p.topicPattern}": mode queue, ${p.bufferedMessages}${
          p.maxBuffered === undefined ? '' : `/${p.maxBuffered}`
        } buffered message(s)${p.maxBuffered !== undefined && p.bufferedMessages >= p.maxBuffered ? ' — buffer bound reached, further publishes are being shed' : ''}`;
  const parts: string[] = [];
  if (shedding.length > 0) {
    parts.push(
      `${shedding.length} paused topic(s) shedding publishes: ${shedding.map(describe).join('; ')}`,
    );
  }
  const holding = paused.filter((p) => !shedding.includes(p));
  if (holding.length > 0) {
    parts.push(
      `${holding.length} paused topic(s) holding publishes for resume: ${holding.map(describe).join('; ')}`,
    );
  }
  return {
    name: 'paused-topics',
    status: shedding.length > 0 ? 'fail' : 'warn',
    detail: parts.join('; '),
    suggestion:
      'if the pause is no longer intended, resumeTopic the listed pattern(s); if it is, compare getStats().pausedTopics and watch bufferedMessages against maxBuffered',
  };
}

function checkMaintenance(input: DoctorInput): HealthCheck {
  const maintenance = input.maintenance;
  // EB-638: grade on the live flag only. Maintenance refuses every
  // fresh publish bus-wide, so a forgotten window fails like a
  // shed-mode topic pause — only wider. The cumulative
  // `rejectedMessages` counter is evidence in the detail, never the
  // criterion (the EB-622 trips rule): a window that already exited
  // must not fail forever for the publishes it shed while intended.
  if (maintenance === undefined || !maintenance.active) {
    const rejected = maintenance?.rejectedMessages ?? 0;
    return {
      name: 'maintenance-mode',
      status: 'pass',
      detail: `maintenance mode inactive: fresh publishes are admitted normally (${rejected} publish(es) shed by maintenance since start)`,
      suggestion: 'none',
    };
  }
  return {
    name: 'maintenance-mode',
    status: 'fail',
    detail: `maintenance mode ACTIVE${maintenance.reason !== undefined ? `: reason "${maintenance.reason}"` : ''}: all fresh publishes are being rejected (${maintenance.rejectedMessages} shed since start)`,
    suggestion:
      'if the maintenance window is over, exitMaintenance() to admit publishes again; if it is intended, compare getStats().maintenance and watch rejectedMessages',
  };
}

function checkSubscriberDeliveryPauses(input: DoctorInput): HealthCheck {
  const pauses = input.subscriberDeliveryPauses ?? [];
  // EB-639: three fault-isolation mechanisms pause a subscriber's
  // delivery — health-probe degradation (EB-18), fault-isolation
  // quarantine (EB-197), and the subscriber breaker (EB-215) — and
  // none of them reached the doctor, so a bus whose consumers were
  // all quarantined still reported healthy until the lag check
  // noticed the queueing after the fact. Grade on the live pause
  // state only, no new threshold. Warn, never fail: unlike a
  // shed-mode topic pause or maintenance, nothing is refused —
  // messages queue behind the pause under the normal backpressure
  // policy and deliver on resume. Operator `pauseSubscriber` pauses
  // are excluded at snapshot assembly: a deliberate pause is not a
  // fault and must not warn.
  if (pauses.length === 0) {
    return {
      name: 'subscriber-delivery-pauses',
      status: 'pass',
      detail:
        'no subscribers paused by fault isolation: no health-probe-degraded, quarantined, or breaker-tripped subscribers',
      suggestion: 'none',
    };
  }
  const describe = (row: SubscriberDeliveryPauseInput): string => {
    const evidence: string[] = [];
    if (row.consecutiveFailures !== undefined) {
      evidence.push(`${row.consecutiveFailures} consecutive failure(s)`);
    }
    if (row.pendingMessages !== undefined) {
      evidence.push(`${row.pendingMessages} pending message(s)`);
    }
    return `${row.subscriberId} (pattern "${row.pattern}")${evidence.length > 0 ? `: ${evidence.join(', ')}` : ''}`;
  };
  const kinds: Array<{
    kind: SubscriberDeliveryPauseInput['kind'];
    label: string;
    recovery: string;
  }> = [
    {
      kind: 'degraded',
      label: 'health-probe-degraded',
      recovery:
        'resume(subId) the health-probe-degraded subscriber(s) once the handler is fixed (or wait for an armed auto-resume cooldown)',
    },
    {
      kind: 'quarantined',
      label: 'quarantined',
      recovery:
        'resumeQuarantined(subId) the quarantined subscriber(s) once the fault is fixed',
    },
    {
      kind: 'breaker-tripped',
      label: 'breaker-tripped',
      recovery:
        'resumeSubscriber(subId) the breaker-tripped subscriber(s) once the handler is healthy',
    },
  ];
  const parts: string[] = [];
  const recoveries: string[] = [];
  for (const { kind, label, recovery } of kinds) {
    const rows = pauses.filter((row) => row.kind === kind);
    if (rows.length === 0) continue;
    parts.push(
      `${rows.length} ${label} subscriber(s) (delivery paused, messages queueing): ${rows.map(describe).join('; ')}`,
    );
    recoveries.push(recovery);
  }
  return {
    name: 'subscriber-delivery-pauses',
    status: 'warn',
    detail: parts.join('; '),
    suggestion: `${recoveries.join('; ')}; compare getStats().degradedSubscribers, getStats().quarantinedSubscribers, and getStats().subscriberBreaker.tripped`,
  };
}

function checkDeliveryWindowOverlong(input: DoctorInput): HealthCheck {
  const dw = input.deliveryWindow;
  const held = dw?.heldMessages ?? 0;
  const overlong = dw?.overlongMessages ?? 0;
  const rejected = dw?.rejectedMessages ?? 0;
  // EB-643: a delivery window (EB-230) whose oldest held message is
  // past the subscriber's maxHoldMs refuses every new arrival
  // fail-closed until the window opens — live traffic rejection the
  // doctor never read, so the bus reported healthy while a
  // subscriber was actively refusing. Fail, at the same level as a
  // shed-mode paused topic or an open circuit breaker: publishes
  // are being refused right now. No new threshold — maxHoldMs
  // already defines "overlong". Held-but-not-overlong is the normal
  // closed-window hold and passes. The cumulative rejectedMessages
  // is evidence in the detail, never the criterion (the EB-622
  // rule), so the check self-clears once the window opens and the
  // hold flushes.
  if (overlong === 0) {
    return {
      name: 'delivery-window-overlong',
      status: 'pass',
      detail: `no delivery-window holds past maxHoldMs: ${held} held message(s) behind closed windows, 0 overlong, ${rejected} rejected since start`,
      suggestion: 'none',
    };
  }
  return {
    name: 'delivery-window-overlong',
    status: 'fail',
    detail: `delivery-window max-hold exceeded: ${overlong} overlong held message(s) past maxHoldMs (${held} held total) — new arrivals are being refused fail-closed until the window opens (${rejected} rejected since start)`,
    suggestion:
      'widen the window or raise maxHoldMs via setDeliveryWindow(subId, ...) for the affected subscriber(s), or flushDeliveryWindows() to release the hold now; compare getStats().deliveryWindow',
  };
}

function checkConnectivity(input: DoctorInput): HealthCheck {
  const cluster = input.connectivity?.cluster;
  const bridgeHealth = input.connectivity?.bridgeHealth;
  // EB-641: two live connectivity faults never reached the doctor —
  // a cluster link that connected then dropped (the bus serves
  // local-only on cached routes) and an unhealthy bridge transport
  // (outbound mirroring paused). Grade on the live state only:
  // `cluster.degraded` (connected once, now dropped) and bridge
  // `state === 'unhealthy'` warn; a cluster link that has not
  // connected yet (initial join, not degraded) and a healthy bridge
  // with a nonzero consecutive-failure count still pass. Cumulative
  // forwardErrors / receiveDropped are evidence in the detail, never
  // the criterion (the EB-622 trips rule). Warn, never fail: local
  // delivery continues in both faults, unlike maintenance refusing
  // every fresh publish.
  const clusterDegraded = cluster?.degraded === true;
  const bridgeUnhealthy = bridgeHealth?.state === 'unhealthy';
  if (!clusterDegraded && !bridgeUnhealthy) {
    const clusterPart =
      cluster === undefined
        ? 'not joined to a cluster hub'
        : cluster.connected
          ? `cluster node "${cluster.nodeId}" connected (${cluster.remoteMembers} remote member(s))`
          : `cluster node "${cluster.nodeId}" not yet connected (initial join, not degraded)`;
    const bridgePart =
      bridgeHealth === undefined || bridgeHealth.state === 'disabled'
        ? 'bridge health monitoring disabled'
        : 'bridge transport healthy';
    return {
      name: 'cluster-bridge-connectivity',
      status: 'pass',
      detail: `connectivity healthy: ${clusterPart}; ${bridgePart}`,
      suggestion: 'none',
    };
  }
  const parts: string[] = [];
  const suggestions: string[] = [];
  if (clusterDegraded && cluster !== undefined) {
    parts.push(
      `cluster node "${cluster.nodeId}" DEGRADED: hub link dropped after connecting, serving local-only on cached routes (${cluster.remoteMembers} remote member(s) last known, ${cluster.forwardErrors} forward error(s), ${cluster.receiveDropped} receive drop(s) since start)`,
    );
    suggestions.push(
      'check the hub transport and reconnect path for the cluster link and compare getStats().cluster',
    );
  }
  if (bridgeUnhealthy && bridgeHealth !== undefined) {
    parts.push(
      `bridge transport UNHEALTHY: outbound mirroring paused (${bridgeHealth.consecutiveFailures} consecutive failure(s))`,
    );
    suggestions.push(
      'check the bridge transport and its health probe and compare getStats().bridge.health',
    );
  }
  return {
    name: 'cluster-bridge-connectivity',
    status: 'warn',
    detail: parts.join('; '),
    suggestion: suggestions.join('; '),
  };
}

function checkDurableLog(input: DoctorInput): HealthCheck {
  const log = input.durableLog;
  if (log === undefined) {
    return {
      name: 'durable-log',
      status: 'pass',
      detail: 'durable log disabled',
      suggestion: 'none',
    };
  }
  const evidence: string[] = [];
  if (log.corruptSegments > 0) evidence.push(`${log.corruptSegments} corrupt segment(s) isolated by checksum (EB-94 sidecar)`);
  if (log.corruptArchives > 0) evidence.push(`${log.corruptArchives} corrupt archive(s)`);
  if (log.corruptLines > 0) evidence.push(`${log.corruptLines} malformed line(s) skipped`);
  // EB-635: the root log's own offload failures were the mirror image
  // of the EB-588 gap — namespace rows warned, but a root log whose
  // STS credentials expired (every offload failing) still reported
  // healthy, even though the counter rides the stats spread into this
  // snapshot. Warn at the same level as a namespace's failures; the
  // field is optional on older snapshots, so absent reads as 0.
  const rootOffloadFailed = log.offloadFailed ?? 0;
  if (rootOffloadFailed > 0) evidence.push(`root log: ${rootOffloadFailed} failed offload(s)`);
  // EB-588: per-namespace durable-log faults are invisible in the root
  // row — a tenant whose STS credentials expired (every offload failing)
  // or whose child log has a corrupt segment would leave
  // `exportBusHealth()` reporting healthy while that tenant is broken.
  // Read the namespace rows EB-584/EB-587 already snapshot into
  // `log.namespaces`: corrupt child segments fail like root ones,
  // failed offloads warn. No new threshold: any count above zero reports.
  const namespaces = log.namespaces ?? {};
  const corruptNamespaces = Object.entries(namespaces).filter(([, row]) => row.corruptSegments > 0);
  // EB-636: the child log's corrupt archives and malformed lines were
  // the remaining root/child asymmetry — the root row fails on corrupt
  // archives and warns on skipped lines, but a tenant whose archive
  // files no longer decompress (data unavailable for replay) or whose
  // lines keep being skipped still reported healthy, because the
  // namespace row did not even carry the two counters. Grade them at
  // the root levels: archives hard, lines warn. The fields are
  // optional on older snapshots, so absent reads as 0.
  const corruptArchiveNamespaces = Object.entries(namespaces).filter(
    ([, row]) => (row.corruptArchives ?? 0) > 0,
  );
  const corruptLineNamespaces = Object.entries(namespaces).filter(
    ([, row]) => (row.corruptLines ?? 0) > 0,
  );
  const failedOffloads = Object.entries(namespaces).filter(([, row]) => row.offloadFailed > 0);
  for (const [prefix, row] of corruptNamespaces) {
    evidence.push(`namespace "${prefix}": ${row.corruptSegments} corrupt segment(s)`);
  }
  for (const [prefix, row] of corruptArchiveNamespaces) {
    evidence.push(`namespace "${prefix}": ${row.corruptArchives ?? 0} corrupt archive(s)`);
  }
  for (const [prefix, row] of corruptLineNamespaces) {
    evidence.push(`namespace "${prefix}": ${row.corruptLines ?? 0} malformed line(s) skipped`);
  }
  for (const [prefix, row] of failedOffloads) {
    evidence.push(`namespace "${prefix}": ${row.offloadFailed} failed offload(s)`);
  }
  if (evidence.length === 0) {
    return {
      name: 'durable-log',
      status: 'pass',
      detail: `durable log healthy: ${log.entries} entries across ${log.topics} topic(s), no corrupt segments/lines/archives`,
      suggestion: 'none',
    };
  }
  const hard =
    log.corruptSegments > 0 ||
    log.corruptArchives > 0 ||
    corruptNamespaces.length > 0 ||
    corruptArchiveNamespaces.length > 0;
  const suggestions: string[] = [];
  if (log.corruptSegments > 0 || log.corruptArchives > 0) {
    suggestions.push('investigate disk/hardware health: corrupt segments were skipped and their data is unavailable for replay — restore from backup if the data matters');
  }
  if (corruptNamespaces.length > 0) {
    suggestions.push(
      `locate the damaged segment(s) with verifyNamespaceDurableLogSegmentChain(${corruptNamespaces.map(([prefix]) => `"${prefix}"`).join(', ')}) (EB-578)`,
    );
  }
  if (corruptArchiveNamespaces.length > 0) {
    suggestions.push(
      `locate the damaged archive(s) with verifyNamespaceDurableLogSegmentChain(${corruptArchiveNamespaces.map(([prefix]) => `"${prefix}"`).join(', ')}) (EB-578): corrupt archives were skipped and their data is unavailable for replay — restore from backup if the data matters`,
    );
  }
  if (corruptLineNamespaces.length > 0) {
    suggestions.push(
      `malformed lines were skipped during recovery in ${corruptLineNamespaces.map(([prefix]) => `"${prefix}"`).join(', ')}; check the producer encoding for that namespace if the count keeps growing`,
    );
  }
  if (rootOffloadFailed > 0) {
    suggestions.push(
      'check the STS credentials / bucket permissions for the root log and compare getStats().durableLog',
    );
  }
  if (failedOffloads.length > 0) {
    suggestions.push(
      `check the STS credentials / bucket permissions for ${failedOffloads.map(([prefix]) => `"${prefix}"`).join(', ')} and compare getStats().durableLog.namespaces`,
    );
  }
  if (suggestions.length === 0) {
    suggestions.push('malformed lines were skipped during recovery; check the producer encoding if the count keeps growing');
  }
  return {
    name: 'durable-log',
    status: hard ? 'fail' : 'warn',
    detail: `durable log integrity: ${evidence.join('; ')} (${log.entries} entries across ${log.topics} topic(s))`,
    suggestion: suggestions.join('; '),
  };
}

function checkPersistenceWriteErrors(input: DoctorInput): HealthCheck {
  // EB-637: three persistence lanes are deliberately best-effort — the
  // publish-audit journal (EB-138), the trace span archive (EB-167),
  // and the external offset store (EB-114) count failures instead of
  // throwing into the publish/commit path. Those counters sat in
  // getStats() where nobody watches them, so a full disk or a dead
  // offset store left exportBusHealth() reporting healthy until a
  // restart exposed the audit-chain gaps / rolled-back offsets. Any
  // count above zero warns, per lane, like durable-log malformed
  // lines; the counters are monotonic since start, so the warn is a
  // "this happened, go look" signal, not a live-state grade. Absent
  // field (old snapshot) reads as all zero.
  const errors = input.persistenceWriteErrors;
  const publishAudit = errors?.publishAuditWriteErrors ?? 0;
  const traceArchive = errors?.traceArchiveWriteErrors ?? 0;
  const traceCorrupt = errors?.traceArchiveCorruptLines ?? 0;
  const offsetStore = errors?.offsetStoreWriteErrors ?? 0;
  if (publishAudit === 0 && traceArchive === 0 && traceCorrupt === 0 && offsetStore === 0) {
    return {
      name: 'persistence-write-errors',
      status: 'pass',
      detail: 'no persistence write errors: publish-audit, trace-archive, and offset-store writes are all landing',
      suggestion: 'none',
    };
  }
  const evidence: string[] = [];
  const suggestions: string[] = [];
  if (publishAudit > 0) {
    evidence.push(`publish-audit journal: ${publishAudit} write error(s) — audit entries never reached disk`);
    suggestions.push(
      'check disk space and permissions for the publish-audit journal directory (the on-disk audit chain has gaps) and compare getStats().publishAuditWriteErrors',
    );
  }
  if (traceArchive > 0) {
    evidence.push(`trace-archive journal: ${traceArchive} write error(s) — spans never reached disk`);
    suggestions.push(
      'check disk space and permissions for the trace-archive journal directory and compare getStats().traceArchiveWriteErrors',
    );
  }
  if (traceCorrupt > 0) {
    evidence.push(`trace-archive journal: ${traceCorrupt} corrupt line(s) skipped on recovery`);
    suggestions.push(
      'inspect the trace-archive journal around the corrupt line(s); check disk health and producer encoding if the count keeps growing',
    );
  }
  if (offsetStore > 0) {
    evidence.push(
      `offset store: ${offsetStore} write error(s) — committed offsets are memory-only until the store recovers`,
    );
    suggestions.push(
      'check external offset store connectivity and credentials (offsets committed while it is down roll back on restart) and compare getStats().offsetStoreWriteErrors',
    );
  }
  return {
    name: 'persistence-write-errors',
    status: 'warn',
    detail: `persistence write failures since start: ${evidence.join('; ')}`,
    suggestion: suggestions.join('; '),
  };
}

function checkOtlpExportFailures(input: DoctorInput): HealthCheck {
  // EB-642: both telemetry exporters are deliberately best-effort —
  // the span exporter (EB-105) drops a batch whose POST failed and
  // drop-oldests a full buffer, the metrics exporter (EB-370) drops
  // a snapshot whose POST failed; neither retries, so a collector
  // outage or an expired credential manifests only as rising
  // counters in getStats(). Those counters never reached the
  // doctor, so observability could silently disappear entirely
  // while exportBusHealth() still reported healthy. Same family as
  // EB-637: any cumulative failure count above zero warns, per
  // lane, and does not auto-clear. bufferedSpans is evidence only —
  // spans awaiting the next flush are normal, not a fault — and no
  // staleness threshold is invented for lastExportAtMs.
  const spans = input.otlpExport?.spans;
  const metrics = input.otlpExport?.metrics;
  if (spans === undefined && metrics === undefined) {
    return {
      name: 'otlp-export-failures',
      status: 'pass',
      detail:
        'no OTLP export failures: neither span nor metrics export is configured (or the snapshot predates EB-642; the two are indistinguishable)',
      suggestion: 'none',
    };
  }
  const failedSpans = spans?.failedSpans ?? 0;
  const droppedSpans = spans?.droppedSpans ?? 0;
  const failedExports = metrics?.failedExports ?? 0;
  if (failedSpans === 0 && droppedSpans === 0 && failedExports === 0) {
    const parts: string[] = [];
    if (spans !== undefined) {
      parts.push(
        `span export 0 failed, 0 dropped (${spans.bufferedSpans} buffered)`,
      );
    }
    if (metrics !== undefined) {
      parts.push('metrics export 0 failed export(s)');
    }
    return {
      name: 'otlp-export-failures',
      status: 'pass',
      detail: `no OTLP export failures: ${parts.join('; ')}`,
      suggestion: 'none',
    };
  }
  const evidence: string[] = [];
  const compare: string[] = [];
  if (spans !== undefined && (failedSpans > 0 || droppedSpans > 0)) {
    const spanParts: string[] = [];
    if (failedSpans > 0) {
      spanParts.push(`${failedSpans} span(s) dropped after failed export POST(s)`);
    }
    if (droppedSpans > 0) {
      spanParts.push(`${droppedSpans} span(s) dropped from a full buffer`);
    }
    spanParts.push(`${spans.bufferedSpans} span(s) currently buffered`);
    if (spans.exportedSpans !== undefined) {
      spanParts.push(`${spans.exportedSpans} span(s) exported since start`);
    }
    evidence.push(`span export: ${spanParts.join(', ')}`);
    compare.push('getStats().otlp');
  }
  if (metrics !== undefined && failedExports > 0) {
    const lastExport =
      metrics.lastExportAtMs > 0
        ? `last successful export at ${metrics.lastExportAtMs}ms`
        : 'never exported successfully';
    const exported =
      metrics.exportedMetrics !== undefined
        ? `, ${metrics.exportedMetrics} metric data point(s) exported since start`
        : '';
    evidence.push(
      `metrics export: ${failedExports} failed export(s) dropped, ${lastExport}${exported}`,
    );
    compare.push('getStats().otlpMetrics');
  }
  return {
    name: 'otlp-export-failures',
    status: 'warn',
    detail: `OTLP export failures since start: ${evidence.join('; ')}`,
    suggestion: `check collector reachability, credentials, and endpoint configuration (failed exports are dropped, never retried) and compare ${compare.join(' and ')}`,
  };
}

function checkOpsAlertFailures(input: DoctorInput): HealthCheck {
  // EB-644: the ops-alert outlet (EB-132) is deliberately
  // best-effort — bounded retries, then the alert is dropped and
  // counted, never thrown into the publish path. Those counters
  // never reached the doctor, so a dead alert channel (lag-SLO /
  // DLQ / disconnect-storm alerts retrying into the void) still
  // left exportBusHealth() reporting healthy: the pager path had
  // no dead-man's switch. Same family as EB-637/642, different
  // outlet (in-process ops alerts vs telemetry export): any
  // cumulative failed count above zero warns and does not
  // auto-clear. sent/suppressed are evidence only — suppressed
  // above zero alone means the dedup window is doing its job.
  const opsAlert = input.opsAlert;
  if (opsAlert === undefined) {
    return {
      name: 'ops-alert-failures',
      status: 'pass',
      detail:
        'no ops-alert delivery failures: no counters in this snapshot (it predates EB-644; live stats always carry them, all zero when the outlet is disabled)',
      suggestion: 'none',
    };
  }
  const { sent, failed, suppressed } = opsAlert;
  if (failed === 0) {
    return {
      name: 'ops-alert-failures',
      status: 'pass',
      detail: `no ops-alert delivery failures: 0 failed (${sent} sent, ${suppressed} suppressed by dedup)`,
      suggestion: 'none',
    };
  }
  return {
    name: 'ops-alert-failures',
    status: 'warn',
    detail: `ops-alert delivery failures since start: ${failed} alert(s) dropped after exhausting retries (${sent} sent, ${suppressed} suppressed by dedup) — lag-SLO, DLQ, and disconnect-storm alerts may never have reached the ops endpoint`,
    suggestion:
      'check the ops-alert sink endpoint and credentials, or repoint delivery with setOpsAlertSink(...) to a live endpoint, and compare getStats().opsAlert',
  };
}

function checkSignatureFailures(input: DoctorInput): HealthCheck {
  // EB-646: a `verifySignature` subscriber (EB-84) silently drops
  // every message whose HMAC signature is missing or invalid — the
  // message never enters its queue. Those drops were counted in
  // getStats() and exported to Prometheus, but never reached the
  // doctor, so a misconfigured/rotated signing key or forged traffic
  // left exportBusHealth() reporting healthy while messages were
  // being lost (and surfacing downstream only as sequence gaps).
  // Same cumulative family as EB-637/642/644: any total above zero
  // warns and does not auto-clear — even a handful during a key
  // rotation is worth a human look, so there is no threshold — and
  // it never fails: the bus itself is serving, only unverifiable
  // deliveries are dropped. Detail lists the worst topics first,
  // truncated like checkConsumerGroupLag so a forged-traffic flood
  // across many topics cannot bloat the report. Counts and topic
  // names only — never keys or payloads.
  const signatureFailures = input.signatureFailures;
  if (signatureFailures === undefined) {
    return {
      name: 'signature-failures',
      status: 'pass',
      detail:
        'no signature verification failures: no counters in this snapshot (it predates EB-646; live stats always carry them, zero when no verifySignature subscriber has dropped a message)',
      suggestion: 'none',
    };
  }
  const { total } = signatureFailures;
  if (total === 0) {
    return {
      name: 'signature-failures',
      status: 'pass',
      detail:
        'no signature verification failures: 0 message(s) dropped by verifySignature subscribers since start',
      suggestion: 'none',
    };
  }
  const byTopic = signatureFailures.byTopic
    .filter((row) => row.failures > 0)
    .sort((a, b) => b.failures - a.failures || a.topic.localeCompare(b.topic));
  const shown = byTopic.slice(0, 5);
  const parts = shown.map((row) => `topic "${row.topic}": ${row.failures} failure(s)`);
  const topicDetail =
    parts.length === 0
      ? ''
      : `${byTopic.length > shown.length ? ` (showing ${shown.length} of ${byTopic.length} topic(s))` : ''}: ${parts.join('; ')}`;
  return {
    name: 'signature-failures',
    status: 'warn',
    detail: `signature verification failures since start: ${total} message(s) dropped by verifySignature subscribers — messages with missing or invalid HMAC signatures never reached those subscribers${topicDetail}`,
    suggestion:
      'check the publisher signing key and the verifySignature configuration (a misconfigured or rotated key, or forged traffic, drops messages silently) and compare getStats().signatureFailures',
  };
}

function checkMigrationFailures(input: DoctorInput): HealthCheck {
  // EB-649: a `schemaVersion` subscriber (EB-186) silently drops
  // every message whose write version cannot reach its declared
  // version — a missing migration hop or a throwing transform — and
  // the message never enters its queue. Those drops were counted in
  // getStats() and exported to Prometheus, but never reached the
  // doctor, so a publisher schema bump with a gap in the migration
  // chain left exportBusHealth() reporting healthy while older
  // subscribers lost messages (surfacing downstream only as
  // sequence gaps). Same cumulative family as EB-646: any total
  // above zero warns and does not auto-clear — even a handful means
  // the chain has a hole, so there is no threshold — and it never
  // fails: the bus itself is serving, only unmigratable deliveries
  // are dropped. Detail lists the worst topics first, truncated
  // like checkSignatureFailures. Counts and topic names only —
  // never payloads.
  const migrationFailures = input.migrationFailures;
  if (migrationFailures === undefined) {
    return {
      name: 'migration-failures',
      status: 'pass',
      detail:
        'no schema migration failures: no counters in this snapshot (it predates EB-649; live stats always carry them, zero when no schemaVersion subscriber has dropped a message)',
      suggestion: 'none',
    };
  }
  const { total } = migrationFailures;
  if (total === 0) {
    return {
      name: 'migration-failures',
      status: 'pass',
      detail:
        'no schema migration failures: 0 message(s) dropped for schemaVersion subscribers since start',
      suggestion: 'none',
    };
  }
  const byTopic = migrationFailures.byTopic
    .filter((row) => row.failures > 0)
    .sort((a, b) => b.failures - a.failures || a.topic.localeCompare(b.topic));
  const shown = byTopic.slice(0, 5);
  const parts = shown.map((row) => `topic "${row.topic}": ${row.failures} failure(s)`);
  const topicDetail =
    parts.length === 0
      ? ''
      : `${byTopic.length > shown.length ? ` (showing ${shown.length} of ${byTopic.length} topic(s))` : ''}: ${parts.join('; ')}`;
  return {
    name: 'migration-failures',
    status: 'warn',
    detail: `schema migration failures since start: ${total} message(s) dropped for schemaVersion subscribers — no migration path reached the declared schema version (missing hop or throwing transform), so those messages never entered the subscribers' queues${topicDetail}`,
    suggestion:
      'check the schema migration chain for the listed topics (setSchemaMigration hops between the published and declared schema versions) and compare getStats().migrationFailures',
  };
}

function checkDecryptFailures(input: DoctorInput): HealthCheck {
  // EB-651: a sealed message (EB-179 topic encryption) whose
  // envelope cannot be opened at delivery — unknown key id, elapsed
  // rotation grace, a cleared encryption rule, or a tampered
  // envelope — is dropped fail-closed and never enters the
  // subscriber's queue. Those drops were counted in getStats() and
  // exported to Prometheus, but never reached the doctor, so a
  // pruned key or an expired grace window left exportBusHealth()
  // reporting healthy while subscribers silently lost messages
  // (surfacing downstream only as sequence gaps). Same cumulative
  // family as EB-646/649: any total above zero warns and does not
  // auto-clear — even a handful means a key is gone or traffic is
  // forged, so there is no threshold — and it never fails: the bus
  // itself is serving, only undecryptable deliveries are dropped.
  // Detail lists the worst topics first, truncated like
  // checkSignatureFailures. Counts and topic names only — never key
  // ids or payloads.
  const decryptFailures = input.decryptFailures;
  if (decryptFailures === undefined) {
    return {
      name: 'decrypt-failures',
      status: 'pass',
      detail:
        'no decryption failures: no counters in this snapshot (it predates EB-651; live stats always carry them, zero when no sealed message has been dropped)',
      suggestion: 'none',
    };
  }
  const { total } = decryptFailures;
  if (total === 0) {
    return {
      name: 'decrypt-failures',
      status: 'pass',
      detail:
        'no decryption failures: 0 sealed message(s) dropped fail-closed at delivery since start',
      suggestion: 'none',
    };
  }
  const byTopic = decryptFailures.byTopic
    .filter((row) => row.failures > 0)
    .sort((a, b) => b.failures - a.failures || a.topic.localeCompare(b.topic));
  const shown = byTopic.slice(0, 5);
  const parts = shown.map((row) => `topic "${row.topic}": ${row.failures} failure(s)`);
  const topicDetail =
    parts.length === 0
      ? ''
      : `${byTopic.length > shown.length ? ` (showing ${shown.length} of ${byTopic.length} topic(s))` : ''}: ${parts.join('; ')}`;
  return {
    name: 'decrypt-failures',
    status: 'warn',
    detail: `decryption failures since start: ${total} sealed message(s) dropped fail-closed at delivery — the envelope could not be opened (unknown key id, elapsed rotation grace, cleared encryption rule, or tampered envelope), so those messages never entered the subscribers' queues${topicDetail}`,
    suggestion:
      'check the topic encryption keys for the listed topics (setTopicEncryptionKey key ring and rotation grace; a cleared rule or pruned key drops sealed messages silently) and compare getStats().decryptFailures',
  };
}

function checkRebalanceListenerErrors(input: DoctorInput): HealthCheck {
  // EB-652: a throwing GroupSubscribeOptions.rebalanceListener
  // callback (EB-209) is isolated so it never blocks the rebalance,
  // and each throw is counted in getStats().rebalanceListenerErrors.
  // That counter was the last *Errors total in stats the doctor did
  // not cover (EB-637 took the persistence lanes), so a listener
  // that throws on every rebalance — e.g. its onPartitionsRevoked
  // commitOffsetsSync checkpoint never running — left
  // exportBusHealth() reporting healthy. Same cumulative family as
  // EB-637/646/649/651: any count above zero warns and does not
  // auto-clear, with no threshold, and it never fails: the
  // rebalance itself completed, only the callback did not. Absent
  // field (old snapshot) reads as zero. Read-only: the listener
  // isolation semantics are unchanged and nothing is reset.
  const errors = input.rebalanceListenerErrors;
  if (errors === undefined) {
    return {
      name: 'rebalance-listener-errors',
      status: 'pass',
      detail:
        'no rebalance listener errors: no counter in this snapshot (it predates EB-652; live stats always carry it, zero when no GroupSubscribeOptions.rebalanceListener callback has thrown)',
      suggestion: 'none',
    };
  }
  if (errors === 0) {
    return {
      name: 'rebalance-listener-errors',
      status: 'pass',
      detail:
        'no rebalance listener errors: 0 rebalance listener callback(s) threw since start',
      suggestion: 'none',
    };
  }
  return {
    name: 'rebalance-listener-errors',
    status: 'warn',
    detail: `rebalance listener errors since start: ${errors} rebalance listener callback(s) threw and were isolated — the rebalance itself completed, but the throwing GroupSubscribeOptions.rebalanceListener never ran to completion (e.g. its onPartitionsRevoked commitOffsetsSync checkpoint may not have happened)`,
    suggestion:
      'find and fix the throwing GroupSubscribeOptions.rebalanceListener (onPartitionsAssigned/onPartitionsRevoked) — the counter is cumulative and does not auto-clear — and compare getStats().rebalanceListenerErrors',
  };
}

function checkAuthzDenied(input: DoctorInput): HealthCheck {
  // EB-656: publish/subscribe operations denied by the broker-level
  // ACL are counted in getStats().authzDenied, whose own doc calls it
  // "the security-relevant counter: a spike here is an
  // unauthorized-access probe worth alerting on" — yet it never
  // reached the doctor, so an unauthorized-access probe (or a
  // misconfigured rule refusing legitimate traffic) left
  // exportBusHealth() reporting healthy, unlike the signature /
  // decrypt failure counters that already grade here. Same
  // cumulative family as EB-646/652: any count above zero warns and
  // does not auto-clear, with no threshold, and it never fails: the
  // ACL is doing its job, only the denied operations were refused.
  // Absent field (old snapshot) reads as zero. Detail carries the
  // count only — never the pattern, publisher, or payload of a
  // denied operation, and stats carries no per-topic/per-pattern
  // breakdown to report. Read-only: ACL verdicts and the
  // onAuthzDenied audit semantics are unchanged, nothing is reset.
  const denied = input.authzDenied;
  if (denied === undefined) {
    return {
      name: 'authz-denied',
      status: 'pass',
      detail:
        'no ACL authorization denials: no counter in this snapshot (it predates EB-656; live stats always carry it, zero when no publish/subscribe operation has been denied by the ACL)',
      suggestion: 'none',
    };
  }
  if (denied === 0) {
    return {
      name: 'authz-denied',
      status: 'pass',
      detail:
        'no ACL authorization denials: 0 publish/subscribe operation(s) denied by the ACL since start',
      suggestion: 'none',
    };
  }
  return {
    name: 'authz-denied',
    status: 'warn',
    detail: `ACL authorization denials since start: ${denied} publish/subscribe operation(s) denied by the broker-level ACL — a spike can be an unauthorized-access probe (or a misconfigured rule refusing legitimate traffic); denied publishes never reached subscribers and denied subscribes never registered`,
    suggestion:
      'review the ACL rules (setAclRules/setAclPolicies) and the onAuthzDenied audit events to tell an unauthorized-access probe from a misconfigured rule refusing legitimate traffic — the counter is cumulative and does not auto-clear — and compare getStats().authzDenied',
  };
}

function checkTransformErrors(input: DoctorInput): HealthCheck {
  // EB-658: a throwing publish-side transform middleware
  // (setTopicTransforms, EB-147) is counted in
  // getStats().transformErrors / TopicStats.transformErrors and then
  // rethrown, so the publish fails fast with zero side effects. Those
  // failures never reached the doctor, so a transform that throws on
  // every matching publish silently refused all traffic on its topic
  // while exportBusHealth() reported healthy, unlike the signature /
  // migration / decrypt failure counters that already grade here.
  // Same cumulative family as EB-646/649/651/652/656: any total above
  // zero warns and does not auto-clear, with no threshold, and it
  // never fails: the bus itself is serving, only publishes on the
  // affected topics are refused. Detail lists the worst topics first,
  // truncated like checkDecryptFailures. Counts and topic names only
  // — never payloads, error objects, or transform functions.
  // Read-only: transform execution and rethrow semantics unchanged.
  const transformErrors = input.transformErrors;
  if (transformErrors === undefined) {
    return {
      name: 'transform-errors',
      status: 'pass',
      detail:
        'no transform middleware errors: no counters in this snapshot (it predates EB-658; live stats always carry them, zero when no setTopicTransforms chain has thrown)',
      suggestion: 'none',
    };
  }
  const { total } = transformErrors;
  if (total === 0) {
    return {
      name: 'transform-errors',
      status: 'pass',
      detail:
        'no transform middleware errors: 0 publish(es) refused by a throwing setTopicTransforms chain since start',
      suggestion: 'none',
    };
  }
  const byTopic = transformErrors.byTopic
    .filter((row) => row.failures > 0)
    .sort((a, b) => b.failures - a.failures || a.topic.localeCompare(b.topic));
  const shown = byTopic.slice(0, 5);
  const parts = shown.map((row) => `topic "${row.topic}": ${row.failures} failure(s)`);
  const topicDetail =
    parts.length === 0
      ? ''
      : `${byTopic.length > shown.length ? ` (showing ${shown.length} of ${byTopic.length} topic(s))` : ''}: ${parts.join('; ')}`;
  return {
    name: 'transform-errors',
    status: 'warn',
    detail: `transform middleware errors since start: ${total} publish(es) refused fail-fast by a throwing setTopicTransforms chain — the error is rethrown to the publisher with zero side effects, so matching publishes never reached subscribers${topicDetail}`,
    suggestion:
      'inspect the setTopicTransforms middleware registered for the listed topics and fix the throwing transform — the counter is cumulative and does not auto-clear — and compare getStats().transformErrors',
  };
}

function checkProjectErrors(input: DoctorInput): HealthCheck {
  // EB-662: a throwing delivery-side projection middleware
  // (SubscribeOptions.project, EB-144) is counted in
  // getStats().projectErrors / ProjectionStat.projectErrors and rides
  // the same failure path as a throwing handler. Those failures never
  // reached the doctor, so a projection that throws on every delivery
  // starved its subscriber of usable payloads while
  // exportBusHealth() reported healthy (with no health probe armed,
  // nothing graded it at all) — the delivery-side twin of the
  // publish-side gap EB-658 closed for transform middleware. Same
  // cumulative family as EB-646/649/651/652/656/658: any total above
  // zero warns and does not auto-clear, with no threshold, and it
  // never fails: the bus itself is serving, only the affected
  // subscribers' deliveries are failing. Detail lists the worst
  // subscribers first, truncated like checkTransformErrors. Counts,
  // subscriber ids, and patterns only — never payloads, error
  // objects, or project functions. Read-only: projection evaluation
  // and redelivery/DLQ-nack semantics are unchanged.
  const projectErrors = input.projectErrors;
  if (projectErrors === undefined) {
    return {
      name: 'project-errors',
      status: 'pass',
      detail:
        'no projection middleware errors: no counters in this snapshot (it predates EB-662; live stats always carry them, zero when no SubscribeOptions.project function has thrown)',
      suggestion: 'none',
    };
  }
  const { total } = projectErrors;
  if (total === 0) {
    return {
      name: 'project-errors',
      status: 'pass',
      detail:
        'no projection middleware errors: 0 deliverie(s) failed in a throwing SubscribeOptions.project function since start',
      suggestion: 'none',
    };
  }
  const bySubscriber = projectErrors.bySubscriber
    .filter((row) => row.failures > 0)
    .sort(
      (a, b) =>
        b.failures - a.failures || a.subscriberId.localeCompare(b.subscriberId),
    );
  const shown = bySubscriber.slice(0, 5);
  const parts = shown.map(
    (row) =>
      `subscriber "${row.subscriberId}" (pattern "${row.pattern}"): ${row.failures} failure(s)`,
  );
  const subscriberDetail =
    parts.length === 0
      ? ''
      : `${bySubscriber.length > shown.length ? ` (showing ${shown.length} of ${bySubscriber.length} subscriber(s))` : ''}: ${parts.join('; ')}`;
  return {
    name: 'project-errors',
    status: 'warn',
    detail: `projection middleware errors since start: ${total} deliverie(s) failed in a throwing SubscribeOptions.project function — the throw rides the same failure path as a throwing handler, so the affected subscribers never received a usable payload${subscriberDetail}`,
    suggestion:
      'inspect the SubscribeOptions.project function registered for the listed subscribers and fix the throwing projection — the counter is cumulative and does not auto-clear — and compare getStats().projectErrors',
  };
}

function checkLineageCycleRejections(input: DoctorInput): HealthCheck {
  // EB-665: a publish rejected at admission because its lineage
  // already visited the topic and left it (a forwarding loop) or its
  // hop count reached maxLineageHops is counted in
  // getStats().lineageCycleRejections /
  // TopicStats.lineageCycleRejections with zero side effects. Those
  // rejections never reached the doctor, so a misconfigured forwarding
  // topology that loops every message back to a visited topic kept
  // refusing publishes while exportBusHealth() reported healthy,
  // unlike the signature / migration / decrypt / transform / project
  // failure counters that already grade here. Same cumulative family
  // as EB-646/649/651/652/656/658/662: any total above zero warns and
  // does not auto-clear, with no threshold, and it never fails: the
  // bus itself is serving, only looped or over-deep publishes are
  // refused. Detail lists the worst topics first, truncated like
  // checkTransformErrors. Counts and topic names only — never
  // payloads or lineage hops. Read-only: lineage admission and
  // counting semantics are unchanged.
  const lineageCycleRejections = input.lineageCycleRejections;
  if (lineageCycleRejections === undefined) {
    return {
      name: 'lineage-cycle-rejections',
      status: 'pass',
      detail:
        'no lineage cycle rejections: no counters in this snapshot (it predates EB-665; live stats always carry them, zero when no publish has been lineage-rejected)',
      suggestion: 'none',
    };
  }
  const { total } = lineageCycleRejections;
  if (total === 0) {
    return {
      name: 'lineage-cycle-rejections',
      status: 'pass',
      detail:
        'no lineage cycle rejections: 0 publish(es) refused for a lineage cycle or hop-depth limit since start',
      suggestion: 'none',
    };
  }
  const byTopic = lineageCycleRejections.byTopic
    .filter((row) => row.failures > 0)
    .sort((a, b) => b.failures - a.failures || a.topic.localeCompare(b.topic));
  const shown = byTopic.slice(0, 5);
  const parts = shown.map((row) => `topic "${row.topic}": ${row.failures} rejection(s)`);
  const topicDetail =
    parts.length === 0
      ? ''
      : `${byTopic.length > shown.length ? ` (showing ${shown.length} of ${byTopic.length} topic(s))` : ''}: ${parts.join('; ')}`;
  return {
    name: 'lineage-cycle-rejections',
    status: 'warn',
    detail: `lineage cycle rejections since start: ${total} publish(es) refused at admission because the lineage already visited the topic (forwarding loop) or the hop count reached maxLineageHops — refused with zero side effects, so those publishes never reached subscribers${topicDetail}`,
    suggestion:
      'inspect the forwarding topology for the listed topics and break the loop (or raise maxLineageHops via setLineage if the chain is legitimately deep) — the counter is cumulative and does not auto-clear — and compare getStats().lineageCycleRejections',
  };
}

function checkSequenceGaps(input: DoctorInput): HealthCheck {
  // EB-668: a sequence number a subscriber never received — shed by
  // backpressure, expired by TTL, or shed by topic rate limiting —
  // is counted in getStats().sequenceGaps /
  // TopicStats.sequenceGaps when a later delivery exposes the jump
  // (redeliveries never count). Those gaps never reached the doctor,
  // so a subscriber silently losing messages to a too-small queue
  // kept exportBusHealth() reporting healthy, unlike the signature /
  // migration / decrypt / transform / project / lineage counters
  // that already grade here. Same cumulative family as
  // EB-646/649/651/652/656/658/662/665: any total above zero warns
  // and does not auto-clear, with no threshold, and it never fails:
  // the bus itself is serving, only the affected subscribers missed
  // messages. Detail lists the worst topics first, truncated like
  // checkLineageCycleRejections. Counts and topic names only —
  // never payloads. Read-only: gap detection, baselines, and epoch
  // semantics are unchanged.
  const sequenceGaps = input.sequenceGaps;
  if (sequenceGaps === undefined) {
    return {
      name: 'sequence-gaps',
      status: 'pass',
      detail:
        'no sequence gaps: no counters in this snapshot (it predates EB-668; live stats always carry them, zero when no subscriber has observed a missing sequence number)',
      suggestion: 'none',
    };
  }
  const { total } = sequenceGaps;
  if (total === 0) {
    return {
      name: 'sequence-gaps',
      status: 'pass',
      detail:
        'no sequence gaps: 0 missing sequence number(s) observed by subscribers since start',
      suggestion: 'none',
    };
  }
  const byTopic = sequenceGaps.byTopic
    .filter((row) => row.gaps > 0)
    .sort((a, b) => b.gaps - a.gaps || a.topic.localeCompare(b.topic));
  const shown = byTopic.slice(0, 5);
  const parts = shown.map((row) => `topic "${row.topic}": ${row.gaps} gap(s)`);
  const topicDetail =
    parts.length === 0
      ? ''
      : `${byTopic.length > shown.length ? ` (showing ${shown.length} of ${byTopic.length} topic(s))` : ''}: ${parts.join('; ')}`;
  return {
    name: 'sequence-gaps',
    status: 'warn',
    detail: `sequence gaps since start: ${total} missing sequence number(s) observed by subscribers — messages shed by backpressure, expired by TTL, or shed by topic rate limiting never reached the affected subscribers${topicDetail}`,
    suggestion:
      'inspect the listed topics for backpressure shedding, TTL expiry, or topic rate limiting — compare droppedMessages, expiredMessages, and rateLimitedMessages for the cause; the counter is cumulative and does not auto-clear — and compare getStats().sequenceGaps',
  };
}

function checkSubscriberOversizeDropped(input: DoctorInput): HealthCheck {
  // EB-672: a delivery that exceeds a subscriber's payload-size cap
  // (SubscribeOptions.subscriberMaxPayloadBytes, EB-208) is skipped
  // whole and the subscriber's per-topic baseline advances over it,
  // so it is invisible to sequence-gap detection — the EB-668
  // sequence-gaps check can never see this loss. The cumulative
  // counter (getStats().subscriberOversizeDropped /
  // TopicStats.subscriberOversizeDropped) never reached the doctor,
  // so a subscriber whose cap is configured too small, silently
  // losing whole messages, kept exportBusHealth() reporting
  // healthy. Same cumulative family as
  // EB-646/649/651/652/656/658/662/665/668: any total above zero
  // warns and does not auto-clear, with no threshold, and it never
  // fails: the bus itself is serving, only the capped subscribers
  // missed messages. Detail lists the worst topics first, truncated
  // like checkSequenceGaps. Counts and topic names only — never
  // payloads. Read-only: cap evaluation, baseline advancement, and
  // counting semantics are unchanged. Content filtering
  // (filteredMessages / headerFilteredMessages) is deliberately not
  // graded here: it is the subscriber's own narrowing choice, not
  // loss.
  const subscriberOversizeDropped = input.subscriberOversizeDropped;
  if (subscriberOversizeDropped === undefined) {
    return {
      name: 'subscriber-oversize-dropped',
      status: 'pass',
      detail:
        'no subscriber oversize drops: no counters in this snapshot (it predates EB-672; live stats always carry them, zero when no delivery has exceeded a subscriber payload-size cap)',
      suggestion: 'none',
    };
  }
  const { total } = subscriberOversizeDropped;
  if (total === 0) {
    return {
      name: 'subscriber-oversize-dropped',
      status: 'pass',
      detail:
        'no subscriber oversize drops: 0 delivery(ies) skipped for exceeding a subscriber payload-size cap since start',
      suggestion: 'none',
    };
  }
  const byTopic = subscriberOversizeDropped.byTopic
    .filter((row) => row.dropped > 0)
    .sort((a, b) => b.dropped - a.dropped || a.topic.localeCompare(b.topic));
  const shown = byTopic.slice(0, 5);
  const parts = shown.map((row) => `topic "${row.topic}": ${row.dropped} dropped`);
  const topicDetail =
    parts.length === 0
      ? ''
      : `${byTopic.length > shown.length ? ` (showing ${shown.length} of ${byTopic.length} topic(s))` : ''}: ${parts.join('; ')}`;
  return {
    name: 'subscriber-oversize-dropped',
    status: 'warn',
    detail: `subscriber oversize drops since start: ${total} delivery(ies) skipped whole for exceeding a subscriber payload-size cap (subscriberMaxPayloadBytes) — the baseline advances over each skip, so these losses produce no sequence gap and stay invisible to sequence-gap detection${topicDetail}`,
    suggestion:
      'inspect the listed topics for subscribers whose subscriberMaxPayloadBytes cap is configured too small for the payloads being published and raise the cap if the skips are unintended; the counter is cumulative and does not auto-clear — and compare getStats().subscriberOversizeDropped',
  };
}

function checkAutoReplayExhausted(input: DoctorInput): HealthCheck {
  // EB-675: a dead letter whose auto-replay budget
  // (DeadLetterOptions.autoReplay.maxAutoReplayAttempts, EB-134)
  // runs out is marked poisoned — the terminal loss point of the
  // reliable-delivery path: no further automatic attempt will ever
  // deliver it. The cumulative counter
  // (getStats().autoReplayExhausted, incremented in lockstep with
  // poisoned at the poisoning point) never reached the doctor:
  // checkDeadLetterBacklog grades only the live DLQ stock, so once
  // the poisoned entry is replayed by hand, purged, or its
  // subscriber unsubscribes, exportBusHealth() reports healthy
  // again and the terminal loss leaves no trace in the report.
  // Same cumulative family as
  // EB-646/649/651/652/656/658/662/665/668/672: any total above
  // zero warns and does not auto-clear, with no threshold, and it
  // never fails: the bus itself is serving, only the poisoned
  // messages are lost to automatic delivery. No per-topic or
  // per-subscriber rows exist for this counter, so the detail
  // carries the count only — never payloads. poisoned is not
  // graded separately: it currently equals this total exactly.
  // Read-only: replay scheduling, budget, and poisoning semantics
  // are unchanged.
  const autoReplayExhausted = input.autoReplayExhausted;
  if (autoReplayExhausted === undefined) {
    return {
      name: 'auto-replay-exhausted',
      status: 'pass',
      detail:
        'no auto-replay budget exhaustion: no counters in this snapshot (it predates EB-675; live stats always carry them, zero when no dead letter has exhausted its auto-replay budget)',
      suggestion: 'none',
    };
  }
  const { total } = autoReplayExhausted;
  if (total === 0) {
    return {
      name: 'auto-replay-exhausted',
      status: 'pass',
      detail:
        'no auto-replay budget exhaustion: 0 dead letter(s) exhausted their auto-replay budget and were marked poisoned since start',
      suggestion: 'none',
    };
  }
  return {
    name: 'auto-replay-exhausted',
    status: 'warn',
    detail: `auto-replay budget exhaustion since start: ${total} dead letter(s) exhausted their auto-replay budget (maxAutoReplayAttempts) and were marked poisoned — no further automatic attempt will deliver them, and clearing the dead-letter queue does not clear this counter`,
    suggestion:
      'inspect the poisoned entries with getDeadLetterMessages(subId) and replay or discard them deliberately, and review the autoReplay budget (maxAutoReplayAttempts and backoff) if exhaustion is unintended; the counter is cumulative and does not auto-clear — and compare getStats().autoReplayExhausted',
  };
}

function checkDlqExpired(input: DoctorInput): HealthCheck {
  // EB-677: a dead letter that outlives its TTL
  // (DeadLetterOptions.maxAgeMs, EB-145) is dropped by the lazy
  // sweep — including entries that expired while awaiting approval
  // (EB-233) — and can never be replayed: another terminal loss
  // point of the reliable-delivery path, reachable without any
  // auto-replay configuration. The cumulative counter
  // (getStats().dlqExpiredMessages) never reached the doctor:
  // checkDeadLetterBacklog grades only the live DLQ stock, so once
  // the expired entries are swept the backlog check passes again
  // and exportBusHealth() reports healthy with no trace of the
  // loss — the same blind spot EB-675 closed for auto-replay
  // exhaustion, on the TTL path. Same cumulative family as
  // EB-646/649/651/652/656/658/662/665/668/672/675: any total
  // above zero warns and does not auto-clear, with no threshold,
  // and it never fails: the bus itself is serving, only the
  // expired messages are lost. No per-topic or per-subscriber
  // rows exist for this counter, so the detail carries the count
  // only — never payloads. Read-only: TTL, sweep, and replay
  // semantics are unchanged; the doctor does not sweep.
  const dlqExpired = input.dlqExpired;
  if (dlqExpired === undefined) {
    return {
      name: 'dlq-expired',
      status: 'pass',
      detail:
        'no dead-letter TTL expirations: no counters in this snapshot (it predates EB-677; live stats always carry them, zero when no dead letter has expired past its maxAgeMs TTL)',
      suggestion: 'none',
    };
  }
  const { total } = dlqExpired;
  if (total === 0) {
    return {
      name: 'dlq-expired',
      status: 'pass',
      detail:
        'no dead-letter TTL expirations: 0 dead letter(s) expired past their maxAgeMs TTL and were dropped since start',
      suggestion: 'none',
    };
  }
  return {
    name: 'dlq-expired',
    status: 'warn',
    detail: `dead-letter TTL expirations since start: ${total} dead letter(s) expired past their maxAgeMs TTL and were dropped — expired entries can never be replayed, and draining the dead-letter queue does not clear this counter`,
    suggestion:
      'review the DeadLetterOptions.maxAgeMs TTL against how quickly dead letters are actually triaged, and replay entries before they expire if the loss is unintended; the counter is cumulative and does not auto-clear — and compare getStats().dlqExpiredMessages',
  };
}

function checkPressureShed(input: DoctorInput): HealthCheck {
  // EB-679: a publish that would push the bus-wide pending backlog
  // past the fan-out pressure budget
  // (EventBusOptions.maxPendingMessages, EB-156) is shed whole at
  // admission — deliberately, to protect the bus from a slow
  // subscriber's backlog — and its matched subscribers never see
  // it. The cumulative counter (getStats().pendingPressure) never
  // reached the doctor: subscriber-lag grades the live watermark
  // and slow-subscribers the live dwell ranking, so once the
  // backlog drains both pass again and exportBusHealth() reports
  // healthy with no trace that publishes were dropped to shed
  // load. Same cumulative family as
  // EB-646/649/651/652/656/658/662/665/668/672/675/677: any total
  // above zero warns and does not auto-clear, with no threshold,
  // and it never fails: the bus itself is serving, only the shed
  // publishes are lost. No per-topic rows exist for this counter,
  // so the detail carries the count only — never payloads.
  // Read-only: the budget, shed policy, and admission semantics
  // are unchanged.
  const pressureShed = input.pressureShed;
  if (pressureShed === undefined) {
    return {
      name: 'pressure-shed',
      status: 'pass',
      detail:
        'no publish pressure sheds: no counters in this snapshot (it predates EB-679; live stats always carry them, zero when no publish has been shed by the fan-out pressure budget)',
      suggestion: 'none',
    };
  }
  const { total } = pressureShed;
  if (total === 0) {
    return {
      name: 'pressure-shed',
      status: 'pass',
      detail:
        'no publish pressure sheds: 0 publish(es) shed by the bus-wide fan-out pressure budget (maxPendingMessages) since start',
      suggestion: 'none',
    };
  }
  return {
    name: 'pressure-shed',
    status: 'warn',
    detail: `publish pressure sheds since start: ${total} publish(es) shed by the bus-wide fan-out pressure budget (maxPendingMessages) — matched subscribers never saw them, and draining the pending backlog does not clear this counter`,
    suggestion:
      'inspect the slowest subscribers for the backlog that filled the pending budget, scale consumers or raise maxPendingMessages if the sheds are unintended; the counter is cumulative and does not auto-clear — and compare getStats().pendingPressure',
  };
}

function checkCausalBufferDropped(input: DoctorInput): HealthCheck {
  // EB-680: a causal (happens-before) subscriber holds early
  // arrivals in a bounded per-source reorder buffer
  // (causal.maxBufferPerSource, default 1000). When a dependency
  // never arrives the buffer fills and the oldest wait is dropped
  // drop-oldest, the expectation advancing past it — the stream
  // keeps moving, but happens-before order was given up for that
  // message and its subscriber never sees it. The cumulative
  // counter (getStats().causalBuffer.droppedMessages) never
  // reached the doctor: no other check grades the causal gate, so
  // once the buffer drains exportBusHealth() reports healthy with
  // no trace that ordering was abandoned. Same cumulative family
  // as EB-646/649/651/652/656/658/662/665/668/672/675/677/679:
  // any total above zero warns and does not auto-clear, with no
  // threshold, and it never fails: the bus itself is serving, only
  // the dropped waits are lost. The live depth rides along as
  // context in the detail but never grades — a deep buffer still
  // awaiting dependencies is legitimate until it starts dropping.
  // No per-source or per-subscriber rows exist for this counter,
  // so the detail carries counts only — never payloads.
  // Read-only: buffer bound and drop policy are unchanged;
  // regressedMessages is graded separately by EB-698.
  const causalBufferDropped = input.causalBufferDropped;
  if (causalBufferDropped === undefined) {
    return {
      name: 'causal-buffer-dropped',
      status: 'pass',
      detail:
        'no causal-buffer drops: no counters in this snapshot (it predates EB-680; live stats always carry them, zero when no causal message has been dropped from a full reorder buffer)',
      suggestion: 'none',
    };
  }
  const { total, depth } = causalBufferDropped;
  const depthNote =
    depth === undefined
      ? ''
      : `; ${depth} message(s) currently buffered awaiting dependencies`;
  if (total === 0) {
    return {
      name: 'causal-buffer-dropped',
      status: 'pass',
      detail: `no causal-buffer drops: 0 causal message(s) dropped from a full per-source reorder buffer (maxBufferPerSource) since start${depthNote}`,
      suggestion: 'none',
    };
  }
  return {
    name: 'causal-buffer-dropped',
    status: 'warn',
    detail: `causal-buffer drops since start: ${total} causal message(s) dropped from a full per-source reorder buffer (maxBufferPerSource) — the oldest waits were abandoned and the expectation advanced past them, so happens-before order was given up for those messages and draining the buffer does not clear this counter${depthNote}`,
    suggestion:
      'inspect the causal sources whose dependencies never arrive (a stalled or lossy producer leaves gaps the buffer must abandon), and raise causal.maxBufferPerSource if the drops are unintended; the counter is cumulative and does not auto-clear — and compare getStats().causalBuffer.droppedMessages',
  };
}

function checkBarrierOverflowed(input: DoctorInput): HealthCheck {
  // EB-681: a barrier (cut-marker) subscriber holds post-cut
  // messages behind an armed barrier, bounded by maxHeldMessages
  // (default 1000). When a new arrival would exceed the bound the
  // gate fails open: everything held is released at once, the
  // barrier is disarmed, and the cut is abandoned — losing the cut
  // is safer than losing the data, but the cross-topic consistency
  // cut the subscriber asked for no longer holds. The cumulative
  // counter (getStats().barrier.overflowedHolds) never reached the
  // doctor: no other check grades the barrier gate, so once the
  // released messages drain exportBusHealth() reports healthy with
  // no trace that a cut was abandoned. Same cumulative family as
  // EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680:
  // any total above zero warns and does not auto-clear, with no
  // threshold, and it never fails: the bus itself is serving and
  // no message was lost, only the cut. No per-subscriber rows
  // exist for this counter, so the detail carries the count only —
  // never payloads. Read-only: barrier semantics and the hold
  // bound are unchanged; droppedBarriers is graded separately
  // by EB-699, and heldMessages is not graded here.
  const barrierOverflowed = input.barrierOverflowed;
  if (barrierOverflowed === undefined) {
    return {
      name: 'barrier-overflowed',
      status: 'pass',
      detail:
        'no barrier hold overflows: no counters in this snapshot (it predates EB-681; live stats always carry them, zero when no barrier hold has overflowed its maxHeldMessages bound)',
      suggestion: 'none',
    };
  }
  const { total } = barrierOverflowed;
  if (total === 0) {
    return {
      name: 'barrier-overflowed',
      status: 'pass',
      detail:
        'no barrier hold overflows: 0 barrier hold(s) abandoned by fail-open overflow (maxHeldMessages) since start',
      suggestion: 'none',
    };
  }
  return {
    name: 'barrier-overflowed',
    status: 'warn',
    detail: `barrier hold overflows since start: ${total} barrier hold(s) abandoned by fail-open overflow (maxHeldMessages) — everything held was released at once and the barrier disarmed, so the cross-topic consistency cut was given up and draining the hold does not clear this counter`,
    suggestion:
      'inspect why post-cut messages pile up behind armed barriers (a slow cut drain or a burst after the cut), and raise barrier.maxHeldMessages if the abandoned cuts are unintended; the counter is cumulative and does not auto-clear — and compare getStats().barrier.overflowedHolds',
  };
}

function checkDedupDropped(input: DoctorInput): HealthCheck {
  // EB-682: a deduplicateMessages subscriber suppresses a repeat
  // arrival of the same messageId inside its dedup window, and
  // each suppression increments the cumulative counter
  // (getStats().dedupDropped). The drop itself is dedup working
  // as configured — the first copy was delivered, nothing is
  // lost — but a nonzero total proves duplicates are reaching
  // the bus (an upstream redelivery or a double publish), and
  // no other check grades that: once the duplicates stop,
  // exportBusHealth() reports healthy with no trace they ever
  // arrived. Same cumulative family as
  // EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681:
  // any total above zero warns and does not auto-clear, with no
  // threshold, and it never fails: the bus itself is serving
  // and the suppressed copies were duplicates, not losses.
  // Count only — never messageIds or payloads. Read-only: the
  // dedup window semantics and TopicStats rows are unchanged.
  const dedupDropped = input.dedupDropped;
  if (dedupDropped === undefined) {
    return {
      name: 'dedup-dropped',
      status: 'pass',
      detail:
        'no dedup drops: no counters in this snapshot (it predates EB-682; live stats always carry them, zero when no duplicate delivery has been suppressed)',
      suggestion: 'none',
    };
  }
  const { total } = dedupDropped;
  if (total === 0) {
    return {
      name: 'dedup-dropped',
      status: 'pass',
      detail:
        'no dedup drops: 0 duplicate deliveries suppressed by subscription dedup windows since start',
      suggestion: 'none',
    };
  }
  return {
    name: 'dedup-dropped',
    status: 'warn',
    detail: `dedup drops since start: ${total} duplicate deliveries suppressed by subscription dedup windows — dedup worked as configured and the first copy was delivered, but duplicates are reaching the bus and the counter does not auto-clear when they stop`,
    suggestion:
      'inspect why the same messageId arrives more than once (an upstream redelivery or a double publish) if the duplicates are unintended; the counter is cumulative and does not auto-clear — and compare getStats().dedupDropped',
  };
}

function checkBackpressureRejected(input: DoctorInput): HealthCheck {
  // EB-683: tryPublish sheds a publish before admission when a
  // matched subscriber's live queue sits at or above its
  // high-water mark, and each shed increments the cumulative
  // counter (getStats().backpressureRejected). The producer is
  // told synchronously ({ admitted: false, reason:
  // 'backpressure' }) and can back off, so the shed is signalled,
  // not silent — but a nonzero total proves a slow consumer
  // forced publish-side shedding, and no other check grades
  // that: once the queue drains, exportBusHealth() reports
  // healthy with no trace producers were turned away. Same
  // cumulative family as
  // EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681/682:
  // any total above zero warns and does not auto-clear, with no
  // threshold, and it never fails: the bus itself is serving
  // and shedding under backpressure is the designed signal.
  // Count only — never payloads or subscriber identities.
  // Read-only: tryPublish semantics and TopicStats rows are
  // unchanged.
  const backpressureRejected = input.backpressureRejected;
  if (backpressureRejected === undefined) {
    return {
      name: 'backpressure-rejected',
      status: 'pass',
      detail:
        'no backpressure rejections: no counters in this snapshot (it predates EB-683; live stats always carry them, zero when no tryPublish has been shed)',
      suggestion: 'none',
    };
  }
  const { total } = backpressureRejected;
  if (total === 0) {
    return {
      name: 'backpressure-rejected',
      status: 'pass',
      detail:
        'no backpressure rejections: 0 tryPublish calls shed since start because a matched subscriber queue sat at or above its high-water mark',
      suggestion: 'none',
    };
  }
  return {
    name: 'backpressure-rejected',
    status: 'warn',
    detail: `backpressure rejections since start: ${total} tryPublish calls shed because a matched subscriber queue sat at or above its high-water mark — the producer was told synchronously and could back off, but a slow consumer forced publish-side shedding and the counter does not auto-clear when the queue drains`,
    suggestion:
      'find the slow subscriber behind the high-water mark (its handler speed, queueSize, or highWaterMarkRatio) and check producers retry shed publishes instead of dropping them; the counter is cumulative and does not auto-clear — and compare getStats().backpressureRejected',
  };
}

function checkHotKeyShed(input: DoctorInput): HealthCheck {
  // EB-684: when a (subscriber, key) stream's reorder buffer
  // reaches the hotspot threshold with auto-mitigation enabled,
  // out-of-order arrivals for that stream are dropped at fan-out
  // instead of piling onto the buffer (their keySeqs are marked
  // skipped so the stream never hangs on the gap), and each drop
  // increments the cumulative counter
  // (getStats().hotKeyShedMessages). The shed is by design, but
  // those arrivals never reached the subscriber, and no other
  // check grades that: once the stream recovers,
  // exportBusHealth() reports healthy with no trace messages
  // were shed. Same cumulative family as
  // EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681/682/683:
  // any total above zero warns and does not auto-clear, with no
  // threshold, and it never fails: the bus itself is serving
  // and shedding under mitigation is the designed protection.
  // Count only — never key names or payloads. Read-only:
  // hotspot detection and mitigation thresholds are unchanged.
  const hotKeyShed = input.hotKeyShed;
  if (hotKeyShed === undefined) {
    return {
      name: 'hot-key-shed',
      status: 'pass',
      detail:
        'no hot-key shed messages: no counters in this snapshot (it predates EB-684; live stats always carry them, zero when no mitigated stream has shed)',
      suggestion: 'none',
    };
  }
  const { total } = hotKeyShed;
  if (total === 0) {
    return {
      name: 'hot-key-shed',
      status: 'pass',
      detail:
        'no hot-key shed messages: 0 keyed messages shed since start by hot-key auto-mitigation',
      suggestion: 'none',
    };
  }
  return {
    name: 'hot-key-shed',
    status: 'warn',
    detail: `hot-key shed messages since start: ${total} keyed messages dropped at fan-out because their (subscriber, key) stream was under hot-key auto-mitigation — their keySeqs were marked skipped so the stream never hangs on the gap, but those arrivals never reached the subscriber and the counter does not auto-clear when the stream recovers`,
    suggestion:
      'find the mitigated stream behind the shed (getStats().hotKeys, its thresholdDepth/recoverDepth, and why one key piles up out of order) and check whether shed arrivals need replay from elsewhere; the counter is cumulative and does not auto-clear — and compare getStats().hotKeyShedMessages',
  };
}

function checkMissedDeadline(input: DoctorInput): HealthCheck {
  // EB-685: a message published with an EDF scheduling deadline
  // (`PublishOptions.deadlineMs` without `deadlineAt`, EB-204)
  // that is handed to a handler at or past that deadline is
  // still delivered, stamped `missedDeadline`, and each such
  // hand-off increments the cumulative counter
  // (getStats().missedDeadlineMessages, the per-topic sum). The
  // delivery happened, but it missed its scheduling target, and
  // no other check grades that: once later deliveries land on
  // time, exportBusHealth() reports healthy with no trace
  // deadlines were missed. Same cumulative family as
  // EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681/682/683/684:
  // any total above zero warns and does not auto-clear, with no
  // threshold, and it never fails: the bus itself is serving
  // and EDF misses are a scheduling signal, not an outage.
  // Count only — never topic names or payloads. Read-only: EDF
  // scheduling and deadline semantics are unchanged.
  const missedDeadline = input.missedDeadline;
  if (missedDeadline === undefined) {
    return {
      name: 'missed-deadline',
      status: 'pass',
      detail:
        'no missed EDF deadlines: no counters in this snapshot (it predates EB-685; live stats always carry them, zero when no EDF deadline was ever published or missed)',
      suggestion: 'none',
    };
  }
  const { total } = missedDeadline;
  if (total === 0) {
    return {
      name: 'missed-deadline',
      status: 'pass',
      detail:
        'no missed EDF deadlines: 0 messages handed to a handler at or past their EDF scheduling deadline since start',
      suggestion: 'none',
    };
  }
  return {
    name: 'missed-deadline',
    status: 'warn',
    detail: `missed EDF deadlines since start: ${total} messages handed to a handler at or past their EDF scheduling deadline — they were still delivered, stamped missedDeadline, but the delivery missed its scheduling target and the counter does not auto-clear when later deliveries land on time`,
    suggestion:
      'investigate why EDF hand-offs are landing late (queue backlog ahead of deadline-carrying messages, slow handlers, deadlines set tighter than the drain can meet, or delayed publishes eating the deadline); the counter is cumulative and does not auto-clear — and compare getStats().missedDeadlineMessages',
  };
}

function checkDelayedCapacityRejected(input: DoctorInput): HealthCheck {
  // EB-686: a `publishDelayed` schedule refused by a pending-
  // delayed capacity budget (bus-wide EB-384, per-topic EB-385,
  // per-key EB-389; attributed to the earliest exhausted gate)
  // was never admitted and will not deliver, and each refusal
  // increments one of the three cumulative counters
  // (getStats().delayedCapacityRejected /
  // .topicDelayedCapacityRejected /
  // .keyDelayedCapacityRejected). The budgets are by design,
  // but no other check grades the loss: once capacity frees up,
  // exportBusHealth() reports healthy with no trace schedules
  // were refused. Same cumulative family as
  // EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681/682/683/684/685:
  // any tier above zero warns and does not auto-clear, with no
  // threshold, and it never fails: the bus itself is serving
  // and capacity refusal is the designed protection. Counts
  // only — never topic names, key names, or payloads.
  // Read-only: capacity budgets and refusal semantics are
  // unchanged, and nothing auto-expands a budget.
  const delayedCapacityRejected = input.delayedCapacityRejected;
  if (delayedCapacityRejected === undefined) {
    return {
      name: 'delayed-capacity-rejected',
      status: 'pass',
      detail:
        'no delayed-capacity rejections: no counters in this snapshot (it predates EB-686; live stats always carry them, zero when no delayed schedule has been refused by a capacity budget)',
      suggestion: 'none',
    };
  }
  const { total, topicTotal, keyTotal } = delayedCapacityRejected;
  if (total === 0 && topicTotal === 0 && keyTotal === 0) {
    return {
      name: 'delayed-capacity-rejected',
      status: 'pass',
      detail:
        'no delayed-capacity rejections: 0 delayed schedules refused by a capacity budget since start (bus-wide 0, per-topic 0, per-key 0)',
      suggestion: 'none',
    };
  }
  const refused = total + topicTotal + keyTotal;
  return {
    name: 'delayed-capacity-rejected',
    status: 'warn',
    detail: `delayed-capacity rejections since start: ${refused} delayed schedules refused by a capacity budget (bus-wide ${total}, per-topic ${topicTotal}, per-key ${keyTotal}) — those schedules were never admitted and will not deliver, and the counters do not auto-clear when capacity frees up`,
    suggestion:
      'check the delayed-capacity budgets behind the refusals (getDelayedCapacity() and the per-topic/per-key capacity revisions, pendingDelayed depth, and whether refused schedules need re-publishing from elsewhere); the counters are cumulative and do not auto-clear — and compare getStats().delayedCapacityRejected, getStats().topicDelayedCapacityRejected, and getStats().keyDelayedCapacityRejected',
  };
}

function checkMirrorConflicts(input: DoctorInput): HealthCheck {
  // EB-687: a mirrored write discarded as stale by per-key
  // last-writer-wins arbitration (EB-131: the incoming HLC did
  // not beat the per-(topic, key) register) increments the
  // cumulative counters (getStats().mirrorConflicts /
  // .mirrorConflictsByTopic). Arbitration is by design, but no
  // other check grades the loss: an active-active pair whose
  // clocks skew or whose writers race the same key keeps
  // discarding writes on this bus while exportBusHealth()
  // reports healthy. Same cumulative family as
  // EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681/682/683/684/685/686:
  // any total above zero warns and does not auto-clear, with no
  // threshold, and it never fails: the bus itself is serving
  // and convergence on the winning write is the designed
  // outcome. Detail lists the worst topics first, truncated
  // like checkLineageCycleRejections. Topic names and counts
  // only — never keys or payloads. Read-only: HLC arbitration
  // and loop-drop semantics are unchanged.
  const mirrorConflicts = input.mirrorConflicts;
  if (mirrorConflicts === undefined) {
    return {
      name: 'mirror-conflicts',
      status: 'pass',
      detail:
        'no mirror conflicts: no counters in this snapshot (it predates EB-687; live stats always carry them, zero when no mirrored write has been discarded as stale)',
      suggestion: 'none',
    };
  }
  const { total } = mirrorConflicts;
  if (total === 0) {
    return {
      name: 'mirror-conflicts',
      status: 'pass',
      detail:
        'no mirror conflicts: 0 mirrored writes discarded as stale by per-key last-writer-wins arbitration since start',
      suggestion: 'none',
    };
  }
  const byTopic = mirrorConflicts.byTopic
    .filter((row) => row.conflicts > 0)
    .sort((a, b) => b.conflicts - a.conflicts || a.topic.localeCompare(b.topic));
  const shown = byTopic.slice(0, 5);
  const parts = shown.map((row) => `topic "${row.topic}": ${row.conflicts} conflict(s)`);
  const topicDetail =
    parts.length === 0
      ? ''
      : `${byTopic.length > shown.length ? ` (showing ${shown.length} of ${byTopic.length} topic(s))` : ''}: ${parts.join('; ')}`;
  return {
    name: 'mirror-conflicts',
    status: 'warn',
    detail: `mirror conflicts since start: ${total} mirrored writes discarded as stale by per-key last-writer-wins arbitration (the incoming HLC did not beat the per-(topic, key) register) — those writes never reached subscribers on this bus and the counter does not auto-clear when mirroring converges${topicDetail}`,
    suggestion:
      'check the active-active writers behind the listed topics (clock skew between buses, concurrent writes to the same key, or looped-back writes arbitrating twice); the counter is cumulative and does not auto-clear — and compare getStats().mirrorConflicts and getStats().mirrorConflictsByTopic',
  };
}

function checkSchemaDrift(input: DoctorInput): HealthCheck {
  // EB-688: a per-topic payload fingerprint watcher (EB-200:
  // setTopicSchemaFingerprint + promoteTopicSchemaFingerprint)
  // that sees an admitted publish whose field-path set differs
  // from the promoted baseline fires onDrift and increments the
  // cumulative counter (getStats().schemaDrifts). Detection is
  // observe-only — drift never blocks the publish — and no other
  // check grades it: a producer silently changing payload shape
  // keeps publishing while exportBusHealth() reports healthy.
  // Same cumulative family as
  // EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681/682/683/684/685/686/687:
  // any total above zero warns and does not auto-clear, with no
  // threshold, and it never fails: the bus itself is serving and
  // the drifted publishes were delivered. Count only — never
  // topic names or payloads. Read-only: fingerprint watching and
  // admission semantics are unchanged.
  const schemaDrifts = input.schemaDrifts;
  if (schemaDrifts === undefined) {
    return {
      name: 'schema-drift',
      status: 'pass',
      detail:
        'no payload schema drift: no counters in this snapshot (it predates EB-688; live stats always carry them, zero when no fingerprint watcher ever detected drift)',
      suggestion: 'none',
    };
  }
  const { total } = schemaDrifts;
  if (total === 0) {
    return {
      name: 'schema-drift',
      status: 'pass',
      detail:
        'no payload schema drift: 0 payload structural drift events detected by fingerprint watchers since start',
      suggestion: 'none',
    };
  }
  return {
    name: 'schema-drift',
    status: 'warn',
    detail: `payload schema drift since start: ${total} payload structural drift events detected by fingerprint watchers (an admitted publish's field-path set differed from the promoted baseline) — detection is observe-only and never blocked those publishes, so a producer may have silently changed payload shape, and the counter does not auto-clear when later publishes match the baseline again`,
    suggestion:
      'check the producers behind the watched topics for a silent payload shape change (fields added or removed against the promoted fingerprint baseline) and whether the baseline should be re-promoted via setTopicSchemaFingerprint/promoteTopicSchemaFingerprint once the new shape is intended; the counter is cumulative and does not auto-clear — and compare getStats().schemaDrifts',
  };
}

function checkGlobalRateLimited(input: DoctorInput): HealthCheck {
  // EB-689: the bus-wide global publish rate limit (EB-180,
  // live-tunable via setGlobalPublishRateLimit) sheds publishes
  // at admission when its token bucket is exhausted, counted in
  // the cumulative getStats().globalRateLimitedMessages. No
  // other check grades it: a limit set below offered load keeps
  // shedding publishes that will never deliver while
  // exportBusHealth() reports healthy. Same cumulative family as
  // EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681/682/683/684/685/686/687/688:
  // any total above zero warns and does not auto-clear, with no
  // threshold, and it never fails: the bus itself is serving
  // and the shed is the configured limit doing its job — the
  // warning is that it is biting. A zero total passes, with the
  // detail distinguishing no limit configured (total always
  // zero) from a configured limit with zero shed. Counts only —
  // never topic names or payloads. Read-only: the limiter and
  // admission semantics are unchanged.
  const globalRateLimited = input.globalRateLimited;
  if (globalRateLimited === undefined) {
    return {
      name: 'global-rate-limited',
      status: 'pass',
      detail:
        'no global rate-limited publishes: no counters in this snapshot (it predates EB-689; live stats always carry them, zero when no global publish rate limit is configured or none ever shed)',
      suggestion: 'none',
    };
  }
  const { total, configured } = globalRateLimited;
  if (total === 0) {
    return {
      name: 'global-rate-limited',
      status: 'pass',
      detail: configured
        ? 'no global rate-limited publishes: 0 publish(es) shed by the global publish rate limit since start (global publish rate limit configured, zero shed)'
        : 'no global rate-limited publishes: 0 publish(es) shed by the global publish rate limit since start (no global publish rate limit configured)',
      suggestion: 'none',
    };
  }
  return {
    name: 'global-rate-limited',
    status: 'warn',
    detail: `global rate-limited publishes since start: ${total} publish(es) shed at admission because the global publish rate limit token bucket was exhausted — those publishes were never admitted and will not deliver, and the counter does not auto-clear when the bucket refills`,
    suggestion:
      'check whether the global publish rate limit still matches offered load and raise it via setGlobalPublishRateLimit if the shed is unintended (or shed load upstream); the counter is cumulative and does not auto-clear — and compare getStats().globalRateLimitedMessages',
  };
}

function checkPublishRateLimited(input: DoctorInput): HealthCheck {
  // EB-690: the per-publisher publish rate limit
  // (setPublisherRateLimit) and the per-(topic, key) publish
  // rate limit (setKeyRateLimit, EB-234) shed publishes at
  // admission when their token buckets are exhausted, counted
  // in the cumulative getStats().publisherRateLimited /
  // .keyRateLimited. The bus-wide lane is graded separately by
  // EB-689, but no check graded these two: a single noisy
  // publisher or hot key set below its offered load keeps
  // shedding publishes that will never deliver while
  // exportBusHealth() reports healthy. Same cumulative family
  // as EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681/682/683/684/685/686/687/688/689:
  // either total above zero warns and does not auto-clear, with
  // no threshold, and it never fails: the bus itself is serving
  // and the shed is the configured limit doing its job — the
  // warning is that it is biting, and the detail says which
  // lane(s) shed. A 0/0 pair passes. Counts only — never
  // publisher identities, key names, topic names, or payloads.
  // Read-only: the limiters and admission semantics are
  // unchanged.
  const publishRateLimited = input.publishRateLimited;
  if (publishRateLimited === undefined) {
    return {
      name: 'publish-rate-limited',
      status: 'pass',
      detail:
        'no per-publisher/per-key rate-limited publishes: no counters in this snapshot (it predates EB-690; live stats always carry them, zero when no per-publisher or per-key publish rate limit ever shed)',
      suggestion: 'none',
    };
  }
  const { publisherTotal, keyTotal } = publishRateLimited;
  if (publisherTotal === 0 && keyTotal === 0) {
    return {
      name: 'publish-rate-limited',
      status: 'pass',
      detail:
        'no per-publisher/per-key rate-limited publishes: 0 publish(es) shed by a per-publisher or per-key publish rate limit since start (per-publisher 0, per-key 0)',
      suggestion: 'none',
    };
  }
  const shed = publisherTotal + keyTotal;
  return {
    name: 'publish-rate-limited',
    status: 'warn',
    detail: `per-publisher/per-key rate-limited publishes since start: ${shed} publish(es) shed at admission (per-publisher ${publisherTotal}, per-key ${keyTotal}) because a per-publisher or per-key publish rate limit token bucket was exhausted — those publishes were never admitted and will not deliver, and the counters do not auto-clear when the buckets refill`,
    suggestion:
      'check whether the per-publisher and per-key publish rate limits still match offered load and raise them via setPublisherRateLimit/setKeyRateLimit if the shed is unintended (or shed load upstream); the counters are cumulative and do not auto-clear — and compare getStats().publisherRateLimited and getStats().keyRateLimited',
  };
}

function checkSubscriptionExpiry(input: DoctorInput): HealthCheck {
  // EB-691: a subscription lease (leaseMs, EB-69) and the idle
  // reclamation window (maxIdleMs, EB-72) auto-unsubscribe the
  // subscriber when they elapse, counted in the cumulative
  // getStats().expiredLeases / .idleExpired. No check graded
  // either: a subscriber that forgets to renew its lease, or
  // goes quiet past its idle window, silently stops receiving
  // while exportBusHealth() reports healthy. Same cumulative
  // family as EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681/682/683/684/685/686/687/688/689/690:
  // either total above zero warns and does not auto-clear, with
  // no threshold, and it never fails: the bus itself is serving
  // and the expiry is the configured lease/idle behaviour doing
  // its job — the warning is that a subscriber disappeared, and
  // the detail says which lane(s) expired. A 0/0 pair passes.
  // Counts only — never subscriber identities or patterns.
  // Read-only: lease/idle semantics and callbacks are unchanged.
  const subscriptionExpiry = input.subscriptionExpiry;
  if (subscriptionExpiry === undefined) {
    return {
      name: 'subscription-expiry',
      status: 'pass',
      detail:
        'no subscription lease/idle expiries: no counters in this snapshot (it predates EB-691; live stats always carry them, zero when no subscription lease or idle window ever expired)',
      suggestion: 'none',
    };
  }
  const { leaseTotal, idleTotal } = subscriptionExpiry;
  if (leaseTotal === 0 && idleTotal === 0) {
    return {
      name: 'subscription-expiry',
      status: 'pass',
      detail:
        'no subscription lease/idle expiries: 0 subscription(s) auto-unsubscribed by lease or idle expiry since start (lease 0, idle 0)',
      suggestion: 'none',
    };
  }
  const expired = leaseTotal + idleTotal;
  return {
    name: 'subscription-expiry',
    status: 'warn',
    detail: `subscription lease/idle expiries since start: ${expired} subscription(s) auto-unsubscribed (lease ${leaseTotal}, idle ${idleTotal}) because a subscription lease ran out or an idle window elapsed — those subscribers receive nothing further, and the counters do not auto-clear when a subscriber re-subscribes`,
    suggestion:
      'check whether the expired subscribers meant to disappear: renew leases via renewLease before they run out, or widen maxIdleMs / check idleActivity if a quiet-but-live subscriber was reclaimed; the counters are cumulative and do not auto-clear — and compare getStats().expiredLeases and getStats().idleExpired',
  };
}

function checkUnregisteredTopicPublishes(input: DoctorInput): HealthCheck {
  // EB-692: publishes to a topic with no live catalog
  // registration (EB-77) are counted in the cumulative
  // getStats().unregisteredTopicPublishes. The catalog is
  // advisory — the publish is never blocked and delivers
  // normally to any matching subscriber — so no check graded
  // it: a producer publishing to a typo'd topic name, or one
  // that forgot registerTopic, keeps flowing while its
  // intended consumers see nothing and exportBusHealth()
  // reports healthy. Same cumulative family as
  // EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681/682/683/684/685/686/687/688/689/690/691:
  // any total above zero warns and does not auto-clear, with
  // no threshold, and it never fails: the bus itself is
  // serving and admission/delivery semantics are unchanged —
  // the warning is that traffic may be misrouted by name. A
  // zero total passes. One twist, like EB-648's explicit
  // denials: a bus that never registered any topic is not
  // using the advisory catalog at all, so every publish is
  // "unregistered" by construction and grading it would
  // degrade every catalog-less bus forever — that case passes
  // with the count as evidence, and only a catalog in use
  // (catalogTopics > 0, tombstones included) makes a miss
  // warn. Counts only — never topic names or payloads.
  // Read-only: the catalog and the onUnregisteredTopic hook
  // are unchanged.
  const unregisteredTopicPublishes = input.unregisteredTopicPublishes;
  if (unregisteredTopicPublishes === undefined) {
    return {
      name: 'unregistered-topic-publishes',
      status: 'pass',
      detail:
        'no unregistered-topic publishes: no counters in this snapshot (it predates EB-692; live stats always carry them, zero when every published topic had a live catalog registration)',
      suggestion: 'none',
    };
  }
  const { total, catalogTopics } = unregisteredTopicPublishes;
  if (total === 0) {
    return {
      name: 'unregistered-topic-publishes',
      status: 'pass',
      detail:
        'no unregistered-topic publishes: 0 publish(es) to a topic with no live catalog registration since start',
      suggestion: 'none',
    };
  }
  if (catalogTopics === 0) {
    return {
      name: 'unregistered-topic-publishes',
      status: 'pass',
      detail: `no unregistered-topic publishes graded: ${total} publish(es) to a topic with no live catalog registration since start, but no topic was ever registered — the advisory catalog is not in use on this bus, so unregistered publishes are normal operation, not a typo signal`,
      suggestion: 'none',
    };
  }
  return {
    name: 'unregistered-topic-publishes',
    status: 'warn',
    detail: `unregistered-topic publishes since start: ${total} publish(es) to a topic with no live catalog registration (catalog holds ${catalogTopics} registered topic(s)) — the catalog is advisory so those publishes were admitted and delivered normally to any matching subscriber, but a typo'd topic name or a producer that forgot to register means the intended consumers may never see them, and the counter does not auto-clear when the topic is registered later`,
    suggestion:
      'check producer topic names against the catalog and register intended topics via registerTopic (or fix the typo at the producer); the counter is cumulative and does not auto-clear — and compare getStats().unregisteredTopicPublishes',
  };
}

function checkAliasRetired(input: DoctorInput): HealthCheck {
  // EB-693: publishes to a topic whose migration alias expired
  // (setTopicAlias TTL lapsed) are rejected before admission and
  // counted in the cumulative getStats().aliasRetiredMessages.
  // The rejection has zero side effects — no sequence number,
  // no durable-log entry, no rate-limit budget — so nothing in
  // the delivery path shows a gap: a producer that never
  // switched to the new topic keeps losing every message while
  // exportBusHealth() reports healthy, and the per-rejection
  // onAdmissionRejected hook is silent if nobody wired it.
  // checkTopicAliases only re-verifies the alias table is
  // acyclic; it never graded the rejection counter. Same
  // cumulative family as
  // EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681/682/683/684/685/686/687/688/689/690/691/692:
  // any total above zero warns and does not auto-clear, with
  // no threshold, and it never fails: the bus itself is
  // serving and the read-only old topic is the configured
  // migration end-state — the warning is that a producer is
  // still writing to it. A zero total passes. Counts only —
  // never topic names or payloads. Read-only: alias expiry and
  // rejection semantics are unchanged.
  const aliasRetired = input.aliasRetired;
  if (aliasRetired === undefined) {
    return {
      name: 'alias-retired-publishes',
      status: 'pass',
      detail:
        'no alias-retired publishes: no counters in this snapshot (it predates EB-693; live stats always carry them, zero when no publish hit a retired migration alias)',
      suggestion: 'none',
    };
  }
  const { total } = aliasRetired;
  if (total === 0) {
    return {
      name: 'alias-retired-publishes',
      status: 'pass',
      detail:
        'no alias-retired publishes: 0 publish(es) rejected for a retired migration alias since start',
      suggestion: 'none',
    };
  }
  return {
    name: 'alias-retired-publishes',
    status: 'warn',
    detail: `alias-retired publishes since start: ${total} publish(es) rejected because the target topic's migration alias expired and the old topic is read-only — each was refused before admission (no sequence number consumed, nothing in the durable log, no rate-limit budget burned), so a producer still writing to the old topic after the migration window closed is losing those messages outright, and the counter does not auto-clear when the producer switches`,
    suggestion:
      'check whether producers have switched from the old topic to the new topic (or extend/re-register the alias via setTopicAlias if the migration is still open); the counter is cumulative and does not auto-clear — and compare getStats().aliasRetiredMessages',
  };
}

function checkLateMessages(input: DoctorInput): HealthCheck {
  // EB-694: messages admitted with an event time older than
  // their topic's watermark (peak event time minus
  // allowedLatenessMs, EB-59) are counted in the cumulative
  // getStats().lateMessages and still delivered normally.
  // That delivery is the trap: nothing downstream fails, yet
  // window aggregates already closed over newer event times
  // silently absorb stale data when an upstream clock drifts
  // or a replay feeds old events into a live topic, and the
  // per-message onLate hook is silent if nobody wired it.
  // Same cumulative family as
  // EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681/682/683/684/685/686/687/688/689/690/691/692/693:
  // any total above zero warns and does not auto-clear, with
  // no threshold, and it never fails: the bus delivered the
  // messages as configured — the warning is that producer
  // event times no longer agree with the watermark. A zero
  // total passes. Counts only — never topic names, event
  // times, or payloads. Read-only: watermark advance and
  // late-delivery semantics are unchanged.
  const lateMessages = input.lateMessages;
  if (lateMessages === undefined) {
    return {
      name: 'late-messages',
      status: 'pass',
      detail:
        'no late messages: no counters in this snapshot (it predates EB-694; live stats always carry them, zero when no message ever arrived behind its topic watermark)',
      suggestion: 'none',
    };
  }
  const { total } = lateMessages;
  if (total === 0) {
    return {
      name: 'late-messages',
      status: 'pass',
      detail:
        'no late messages: 0 message(s) admitted behind their topic event-time watermark since start',
      suggestion: 'none',
    };
  }
  return {
    name: 'late-messages',
    status: 'warn',
    detail: `late messages since start: ${total} message(s) admitted with an event time older than their topic watermark (peak event time minus allowedLatenessMs) — late messages are still delivered normally, so nothing downstream failed, but window aggregates that already closed over newer event times may have absorbed stale data, and the counter does not auto-clear when producers resync`,
    suggestion:
      'check producer clocks and event-time assignment for drift or replayed old events (or widen allowedLatenessMs if the lateness is expected); the counter is cumulative and does not auto-clear — and compare getStats().lateMessages',
  };
}

function checkStreamJoinDropped(input: DoctorInput): HealthCheck {
  // EB-695: a dual-stream join (joinTopics, EB-187) correlates
  // two topic patterns by key inside windowMs. Two arrival
  // fates silently shrink the output: an arrival older than
  // now - windowMs can never match (its whole window has been
  // swept) and is dropped counted joinLate, and a hot key
  // filling its per-key buffer (maxBufferedPerKey) evicts the
  // oldest buffered entry counted joinEvicted before its peer
  // arrives. The cumulative getStats().totalStreamJoinLate /
  // .totalStreamJoinEvicted held both totals, but no check
  // graded them: timing drift between the join sides or a hot
  // key outrunning its buffer leaves combined messages fewer
  // than the inputs imply while exportBusHealth() reports
  // healthy. Same cumulative family as
  // EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681/682/683/684/685/686/687/688/689/690/691/692/693/694:
  // either total above zero warns and does not auto-clear,
  // with no threshold, and it never fails: the join behaved as
  // configured — the warning is that its window or buffer no
  // longer matches the two sides, and the detail says which
  // lane(s) dropped. A 0/0 pair passes. Counts only — never
  // join ids, keys, topic names, or payloads. Read-only: join
  // window, eviction, and matching semantics are unchanged,
  // and totalStreamJoinMatches is not graded.
  const streamJoinDropped = input.streamJoinDropped;
  if (streamJoinDropped === undefined) {
    return {
      name: 'stream-join-dropped',
      status: 'pass',
      detail:
        'no stream-join drops: no counters in this snapshot (it predates EB-695; live stats always carry them, zero when no join arrival was ever dropped late or evicted from a per-key buffer)',
      suggestion: 'none',
    };
  }
  const { lateTotal, evictedTotal } = streamJoinDropped;
  if (lateTotal === 0 && evictedTotal === 0) {
    return {
      name: 'stream-join-dropped',
      status: 'pass',
      detail:
        'no stream-join drops: 0 arrival(s) dropped by a dual-stream join since start (late 0, evicted 0)',
      suggestion: 'none',
    };
  }
  const dropped = lateTotal + evictedTotal;
  return {
    name: 'stream-join-dropped',
    status: 'warn',
    detail: `stream-join drops since start: ${dropped} arrival(s) never produced a combined message (late ${lateTotal}, evicted ${evictedTotal}) — a late arrival lands after its whole join window has been swept and an evicted entry is pushed out of a full per-key buffer before its peer arrives, so combined messages are silently fewer than the two input streams imply, and the counters do not auto-clear when the sides resync`,
    suggestion:
      'check the two join sides for timing drift and widen windowMs if the late drops are unintended, and raise maxBufferedPerKey (or shed the hot key upstream) if the evicted drops are unintended; the counters are cumulative and do not auto-clear — and compare getStats().totalStreamJoinLate and getStats().totalStreamJoinEvicted',
  };
}

function checkSubscriberQueueDropped(input: DoctorInput): HealthCheck {
  // EB-696: subscriber backpressure queues shed whole queued
  // messages when a slow consumer saturates them (count or
  // byte budget), and the 'block' tier (EB-83) refuses new
  // arrivals instead of churning the preserved backlog. The
  // cumulative getStats().droppedMessages held the shed +
  // refused total (blockedMessages its 'block' subset), but
  // no check graded it: a consumer can lose messages to its
  // own queue and, once the queue drains, exportBusHealth()
  // reports healthy with no live trace. Same cumulative
  // family as
  // EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681/682/683/684/685/686/687/688/689/690/691/692/693/694/695:
  // a total above zero warns and does not auto-clear, with
  // no threshold, and it never fails: the queue behaved as
  // configured — the warning is that a consumer is slower
  // than its queue budget. The blocked subset is reported
  // inside the total, never added again. Counts only —
  // never subscriber ids, topic names, or payloads.
  // Read-only: backpressure drop/block semantics are
  // unchanged; shadowDroppedMessages is graded separately
  // (EB-707) and lanes.dropped is not graded.
  const subscriberQueueDropped = input.subscriberQueueDropped;
  if (subscriberQueueDropped === undefined) {
    return {
      name: 'subscriber-queue-dropped',
      status: 'pass',
      detail:
        'no subscriber-queue drops: no counters in this snapshot (it predates EB-696; live stats always carry them, zero when no subscriber queue ever shed or refused a message)',
      suggestion: 'none',
    };
  }
  const { total, blockedTotal } = subscriberQueueDropped;
  if (total === 0) {
    return {
      name: 'subscriber-queue-dropped',
      status: 'pass',
      detail:
        'no subscriber-queue drops: 0 message(s) shed or refused by subscriber backpressure queues since start (blocked 0)',
      suggestion: 'none',
    };
  }
  return {
    name: 'subscriber-queue-dropped',
    status: 'warn',
    detail: `subscriber-queue drops since start: ${total} message(s) shed or refused by subscriber backpressure queues (of which ${blockedTotal} refused under the 'block' tier) — each is a whole queued message a slow consumer never received, the blocked count is already included in the total and is not added again, and the counters do not auto-clear when the queues drain`,
    suggestion:
      'find the slow consumer(s) behind the saturated queues and raise queueSize or queueMaxBytes (or revisit the backpressure tier) if the drops are unintended; the counters are cumulative and do not auto-clear — and compare getStats().droppedMessages and getStats().blockedMessages',
  };
}

function checkTtlExpiredMessages(input: DoctorInput): HealthCheck {
  // EB-697: a queued message whose TTL deadline passes before
  // delivery (topic TTL, per-message ttlMs, or the
  // subscriberTtlMs cap) is discarded whole and counted in
  // the cumulative getStats().expiredMessages / per-topic
  // TopicStats.expiredMessages, but no check graded it: a
  // consumer too slow for its TTL silently loses whole
  // messages and, once it catches up, exportBusHealth()
  // reports healthy with no live trace. Distinct from
  // dlq-expired (dead-letter retention) and
  // subscription-expiry (lease/idle unsubscribe). Same
  // cumulative family as
  // EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681/682/683/684/685/686/687/688/689/690/691/692/693/694/695/696:
  // a total above zero warns and does not auto-clear, with
  // no threshold, and it never fails: expiry behaved as
  // configured — the warning is that a consumer is slower
  // than its TTL budget. The count is queue-entry-level
  // (fan-out to N expiring queues contributes N), stated in
  // the detail so it is not read as distinct messages.
  // Detail lists the worst topics first, truncated like
  // checkMirrorConflicts. Topic names and counts only —
  // never payloads or event times. Read-only: TTL expiry
  // semantics are unchanged, and retainedExpiredMessages
  // and expiring-soon alerts are not graded.
  const ttlExpiredMessages = input.ttlExpiredMessages;
  if (ttlExpiredMessages === undefined) {
    return {
      name: 'ttl-expired-messages',
      status: 'pass',
      detail:
        'no TTL-expired messages: no counters in this snapshot (it predates EB-697; live stats always carry them, zero when no queued message ever expired before delivery)',
      suggestion: 'none',
    };
  }
  const { total } = ttlExpiredMessages;
  if (total === 0) {
    return {
      name: 'ttl-expired-messages',
      status: 'pass',
      detail:
        'no TTL-expired messages: 0 queued message(s) discarded because their TTL expired before delivery since start',
      suggestion: 'none',
    };
  }
  const byTopic = ttlExpiredMessages.byTopic
    .filter((row) => row.expired > 0)
    .sort((a, b) => b.expired - a.expired || a.topic.localeCompare(b.topic));
  const shown = byTopic.slice(0, 5);
  const parts = shown.map((row) => `topic "${row.topic}": ${row.expired} expired`);
  const topicDetail =
    parts.length === 0
      ? ''
      : `${byTopic.length > shown.length ? ` (showing ${shown.length} of ${byTopic.length} topic(s))` : ''}: ${parts.join('; ')}`;
  return {
    name: 'ttl-expired-messages',
    status: 'warn',
    detail: `TTL-expired messages since start: ${total} queued message(s) discarded because their TTL expired before delivery — each is a whole message a too-slow consumer never received, counted per discarded queue entry (a message fanned out to N subscribers whose queues all expire it contributes N), and the counter does not auto-clear when consumers catch up${topicDetail}`,
    suggestion:
      'check the listed topics against consumer speed: widen the topic TTL (setTopicTtl), the per-message ttlMs, or the subscriberTtlMs cap if the expiries are unintended, or speed up / scale out the slow consumer(s); the counter is cumulative and does not auto-clear — and compare getStats().expiredMessages and the per-topic expiredMessages rows',
  };
}

function checkCausalRegressedMessages(input: DoctorInput): HealthCheck {
  // EB-698: a causal subscriber's gate delivers a message
  // immediately when its clock is below the source's
  // expectation (a duplicate, or a late arrival from before
  // the horizon), counting it in the cumulative
  // getStats().causalBuffer.regressedMessages, but no check
  // graded it: a producer whose Lamport clock goes backwards,
  // or a replay source re-feeding old messages, silently
  // bypasses the happens-before wait and exportBusHealth()
  // still reports healthy. Distinct from causal-buffer-dropped
  // (EB-680, buffered waits abandoned drop-oldest): here the
  // message is delivered, not lost — only the ordering
  // guarantee was given up for it. Same cumulative family as
  // EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681/682/683/684/685/686/687/688/689/690/691/692/693/694/695/696/697:
  // a total above zero warns and does not auto-clear, with
  // no threshold, and it never fails: the gate behaved as
  // designed — the warning is that ordering was bypassed.
  // No per-source or per-subscriber rows exist for this
  // counter, so the detail carries the count only — never
  // source names, subscriber ids, or payloads. Read-only:
  // regression delivery and expectation semantics are
  // unchanged, and causalBuffer.depth is not graded.
  const causalRegressedMessages = input.causalRegressedMessages;
  if (causalRegressedMessages === undefined) {
    return {
      name: 'causal-regressed-messages',
      status: 'pass',
      detail:
        'no causal-regressed messages: no counters in this snapshot (it predates EB-698; live stats always carry them, zero when no causal message has been delivered immediately on clock regression)',
      suggestion: 'none',
    };
  }
  const { total } = causalRegressedMessages;
  if (total === 0) {
    return {
      name: 'causal-regressed-messages',
      status: 'pass',
      detail:
        'no causal-regressed messages: 0 message(s) delivered immediately on causal clock regression since start',
      suggestion: 'none',
    };
  }
  return {
    name: 'causal-regressed-messages',
    status: 'warn',
    detail: `causal-regressed messages since start: ${total} message(s) delivered immediately because their causal clock was below the source expectation (a duplicate or a late arrival from before the horizon) — the messages were delivered, not lost, but the happens-before wait was bypassed and the expectation was not moved backwards, and the counter does not auto-clear`,
    suggestion:
      'check producer Lamport-clock monotonicity and look for duplicate or late replays from before the subscriber horizon; the counter is cumulative and does not auto-clear — and compare getStats().causalBuffer.regressedMessages',
  };
}

function checkBarrierDropped(input: DoctorInput): HealthCheck {
  // EB-699: a barrier subscriber's gate discards a cut-marker
  // whose epoch is at or below the highest epoch already seen
  // (epoch monotonicity), counting it in the cumulative
  // getStats().barrier.droppedBarriers and auditing it as
  // barrier_dropped, but no check graded it: a coordinator
  // whose epoch goes backwards, or a cut-marker arriving out of
  // order, silently loses the cross-topic consistency cut it
  // carried while exportBusHealth() still reports healthy.
  // Distinct from barrier-overflowed (EB-681, an armed hold
  // abandoned fail-open): here the marker never arms at all.
  // The dropped cut-marker is not a lost data message — data
  // keeps flowing, only that cut was given up. Same cumulative
  // family as
  // EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681/682/683/684/685/686/687/688/689/690/691/692/693/694/695/696/697/698:
  // a total above zero warns and does not auto-clear, with no
  // threshold, and it never fails: the gate behaved as
  // designed — the warning is that a cut was silently dropped.
  // No per-subscriber rows exist for this counter, so the
  // detail carries the count only — never epochs, topic names,
  // subscriber ids, or payloads. Read-only: epoch monotonicity
  // and drop semantics are unchanged, and
  // heldMessages/publishedBarriers/releasedMessages are not
  // graded.
  const barrierDropped = input.barrierDropped;
  if (barrierDropped === undefined) {
    return {
      name: 'barrier-dropped',
      status: 'pass',
      detail:
        'no dropped barrier cut-markers: no counters in this snapshot (it predates EB-699; live stats always carry them, zero when no out-of-order barrier cut-marker has been dropped)',
      suggestion: 'none',
    };
  }
  const { total } = barrierDropped;
  if (total === 0) {
    return {
      name: 'barrier-dropped',
      status: 'pass',
      detail:
        'no dropped barrier cut-markers: 0 barrier cut-marker(s) dropped as out-of-order (epoch at or below the highest seen) since start',
      suggestion: 'none',
    };
  }
  return {
    name: 'barrier-dropped',
    status: 'warn',
    detail: `dropped barrier cut-markers since start: ${total} barrier cut-marker(s) dropped as out-of-order (epoch at or below the highest seen) — the cut-markers were discarded and never armed, so the cross-topic consistency cut they carried was silently given up; no data message was lost, and the counter does not auto-clear`,
    suggestion:
      'check the barrier publisher for epoch monotonicity (a coordinator restart or replay can re-emit old epochs) and inspect the subscription audit log barrier_dropped entries for the dropped epochs; the counter is cumulative and does not auto-clear — and compare getStats().barrier.droppedBarriers',
  };
}

function checkDeprecatedSchemaPublishes(input: DoctorInput): HealthCheck {
  // EB-700: a publish admitted under a superseded schema
  // version inside its graceMs migration window is counted
  // in the cumulative getStats().deprecatedSchemaVersions /
  // per-topic TopicStats.deprecatedSchemaVersions, but no
  // check graded it: producers that never migrate keep
  // publishing happily until the window closes, then their
  // publishes are rejected wholesale with no prior health
  // signal. Distinct from schema-drift (payload structure
  // drift) and alias-retired-publishes (EB-693, publishes
  // rejected after a migration alias expired): here the
  // message was accepted, not lost. Same cumulative family
  // as
  // EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681/682/683/684/685/686/687/688/689/690/691/692/693/694/695/696/697/698/699:
  // a total above zero warns and does not auto-clear, with
  // no threshold, and it never fails: admission behaved as
  // configured — the warning is the closing window. Detail
  // lists the worst topics first, truncated like
  // checkTtlExpiredMessages. Topic names and counts only —
  // never payloads or schema-version details. Read-only:
  // grace-window admission and rejection semantics are
  // unchanged.
  const deprecatedSchemaPublishes = input.deprecatedSchemaPublishes;
  if (deprecatedSchemaPublishes === undefined) {
    return {
      name: 'deprecated-schema-publishes',
      status: 'pass',
      detail:
        'no deprecated-schema publishes: no counters in this snapshot (it predates EB-700; live stats always carry them, zero when no publish has been admitted under a superseded schema version inside its grace window)',
      suggestion: 'none',
    };
  }
  const { total } = deprecatedSchemaPublishes;
  if (total === 0) {
    return {
      name: 'deprecated-schema-publishes',
      status: 'pass',
      detail:
        'no deprecated-schema publishes: 0 publish(es) admitted under a superseded schema version inside its graceMs migration window since start',
      suggestion: 'none',
    };
  }
  const byTopic = deprecatedSchemaPublishes.byTopic
    .filter((row) => row.deprecated > 0)
    .sort((a, b) => b.deprecated - a.deprecated || a.topic.localeCompare(b.topic));
  const shown = byTopic.slice(0, 5);
  const parts = shown.map((row) => `topic "${row.topic}": ${row.deprecated} deprecated`);
  const topicDetail =
    parts.length === 0
      ? ''
      : `${byTopic.length > shown.length ? ` (showing ${shown.length} of ${byTopic.length} topic(s))` : ''}: ${parts.join('; ')}`;
  return {
    name: 'deprecated-schema-publishes',
    status: 'warn',
    detail: `deprecated-schema publishes since start: ${total} publish(es) admitted under a superseded schema version inside its graceMs migration window — the messages were accepted, not lost, but producers still speaking the old schema will be rejected once the window closes, and the counter does not auto-clear${topicDetail}`,
    suggestion:
      'check producer schema migration progress on the listed topics and how much of the graceMs window remains before old-version publishes start being rejected; the counter is cumulative and does not auto-clear — and compare getStats().deprecatedSchemaVersions and the per-topic deprecatedSchemaVersions rows',
  };
}

function checkDeadLetteredMessages(input: DoctorInput): HealthCheck {
  // EB-701: a reliable-subscription message that exhausts its
  // redelivery budget is moved into the dead-letter queue and
  // counted in the cumulative getStats().deadLetteredMessages,
  // but no check graded it: dead-letter-backlog grades only
  // the live stock still held, so once the DLQ drains (replay,
  // TTL expiry, eviction) exportBusHealth() reports healthy
  // again and the historical enqueue volume — handlers failing
  // often enough to exhaust redelivery — leaves no trace.
  // Distinct from dlq-expired (EB-677, entries dropped past
  // their TTL) and auto-replay exhaustion: here the enqueue
  // itself is the signal. Same cumulative family as
  // EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681/682/683/684/685/686/687/688/689/690/691/692/693/694/695/696/697/698/699/700:
  // a total above zero warns and does not auto-clear, with
  // no threshold, and it never fails: dead-lettering behaved
  // as configured — the warning is that deliveries kept
  // failing. Detail carries the count only and distinguishes
  // cumulative enqueues from the live backlog — never
  // payloads, subscriber ids, or topics. Read-only: DLQ
  // enqueue, replay, and eviction semantics are unchanged.
  const deadLetteredMessages = input.deadLetteredMessages;
  if (deadLetteredMessages === undefined) {
    return {
      name: 'dead-lettered-messages',
      status: 'pass',
      detail:
        'no dead-lettered messages: no counters in this snapshot (it predates EB-701; live stats always carry them, zero when no message has exhausted its redelivery budget and been moved into a dead-letter queue)',
      suggestion: 'none',
    };
  }
  const { total } = deadLetteredMessages;
  if (total === 0) {
    return {
      name: 'dead-lettered-messages',
      status: 'pass',
      detail:
        'no dead-lettered messages: 0 message(s) exhausted their redelivery budget and were moved into a dead-letter queue since start',
      suggestion: 'none',
    };
  }
  return {
    name: 'dead-lettered-messages',
    status: 'warn',
    detail: `dead-lettered messages since start: ${total} message(s) exhausted their redelivery budget and were moved into a dead-letter queue — this is the cumulative enqueue count, not the live backlog (dead-letter-backlog grades what is still held), and draining the queue does not clear this counter`,
    suggestion:
      'check why handlers keep failing through the whole redelivery budget (poison payloads, a broken downstream), inspect getDeadLetterMessages(subId) for what is still held, and replayDeadLetter the recoverable entries once fixed; the counter is cumulative and does not auto-clear — and compare getStats().deadLetteredMessages',
  };
}

function checkTopicRateLimited(input: DoctorInput): HealthCheck {
  // EB-702: the per-topic publish rate limit
  // (setTopicRateLimit) sheds publishes when the topic's
  // token bucket is exhausted, counted in the cumulative
  // getStats().rateLimitedMessages / per-topic
  // TopicStats.rateLimitedMessages. The bus-wide lane
  // (EB-689) and the per-publisher/per-key lanes (EB-690)
  // are graded, but no check graded this one: a topic limit
  // set below offered load keeps shedding publishes that
  // will never deliver while exportBusHealth() reports
  // healthy (the sequence-gaps suggestion only mentions
  // rateLimitedMessages as a possible cause to compare).
  // Unlike the EB-689/690 admission sheds, each per-topic
  // shed consumes a sequence number, so subscribers observe
  // a gap. Same cumulative family as
  // EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681/682/683/684/685/686/687/688/689/690/691/692/693/694/695/696/697/698/699/700/701:
  // a total above zero warns and does not auto-clear, with
  // no threshold, and it never fails: the bus itself is
  // serving and the shed is the configured limit doing its
  // job — the warning is that it is biting. Detail lists
  // the worst topics first, truncated like
  // checkDeprecatedSchemaPublishes. Topic names and counts
  // only — never publisher identities or payloads.
  // Read-only: the limiter, sequence-number consumption,
  // and admission semantics are unchanged.
  const topicRateLimited = input.topicRateLimited;
  if (topicRateLimited === undefined) {
    return {
      name: 'topic-rate-limited',
      status: 'pass',
      detail:
        'no topic rate-limited publishes: no counters in this snapshot (it predates EB-702; live stats always carry them, zero when no per-topic publish rate limit ever shed)',
      suggestion: 'none',
    };
  }
  const { total } = topicRateLimited;
  if (total === 0) {
    return {
      name: 'topic-rate-limited',
      status: 'pass',
      detail:
        'no topic rate-limited publishes: 0 publish(es) shed by a per-topic publish rate limit since start',
      suggestion: 'none',
    };
  }
  const byTopic = topicRateLimited.byTopic
    .filter((row) => row.rateLimited > 0)
    .sort((a, b) => b.rateLimited - a.rateLimited || a.topic.localeCompare(b.topic));
  const shown = byTopic.slice(0, 5);
  const parts = shown.map((row) => `topic "${row.topic}": ${row.rateLimited} rate-limited`);
  const topicDetail =
    parts.length === 0
      ? ''
      : `${byTopic.length > shown.length ? ` (showing ${shown.length} of ${byTopic.length} topic(s))` : ''}: ${parts.join('; ')}`;
  return {
    name: 'topic-rate-limited',
    status: 'warn',
    detail: `topic rate-limited publishes since start: ${total} publish(es) shed because a per-topic publish rate limit token bucket was exhausted — those publishes were never fanned out and will not deliver, each shed consumed a sequence number so subscribers observe a gap, and the counter does not auto-clear when the bucket refills${topicDetail}`,
    suggestion:
      'check whether the per-topic publish rate limits on the listed topics still match offered load and raise them via setTopicRateLimit if the shed is unintended (or shed load upstream) — this is the per-topic lane, distinct from the bus-wide global-rate-limited and per-publisher/per-key publish-rate-limited lanes; the counter is cumulative and does not auto-clear — and compare getStats().rateLimitedMessages and the per-topic rateLimitedMessages rows',
  };
}

function checkThrottledMessages(input: DoctorInput): HealthCheck {
  // EB-703: opt-in adaptive publish-side throttling
  // (SubscribeOptions.throttle) sheds messages before enqueue
  // when a slow subscriber's queue is over its high-water
  // mark, counted in the cumulative
  // getStats().throttledMessages, but no check graded it: a
  // consumer too slow for its offered load kept losing
  // messages at the publish side (surfacing as sequence gaps)
  // while exportBusHealth() reported healthy. Distinct from
  // subscriber-queue-dropped (post-enqueue queue shed): the
  // throttled shed never reaches the queue, so the two
  // counters never double-count the same message. Same
  // cumulative family as
  // EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681/682/683/684/685/686/687/688/689/690/691/692/693/694/695/696/697/698/699/700/701/702:
  // a total above zero warns and does not auto-clear, with
  // no threshold, and it never fails: throttling behaved as
  // configured — the warning is that a slow consumer forced
  // it to shed. Detail carries the count only — never
  // payloads or subscriber ids — and the live
  // throttledSubscribers count is suggestion evidence, not
  // graded itself. Read-only: throttle engage, bucket, and
  // disengage semantics are unchanged.
  const throttledMessages = input.throttledMessages;
  if (throttledMessages === undefined) {
    return {
      name: 'throttled-messages',
      status: 'pass',
      detail:
        'no throttled messages: no counters in this snapshot (it predates EB-703; live stats always carry them, zero when no adaptive publish-side throttling ever shed)',
      suggestion: 'none',
    };
  }
  const { total } = throttledMessages;
  if (total === 0) {
    return {
      name: 'throttled-messages',
      status: 'pass',
      detail:
        'no throttled messages: 0 message(s) shed by adaptive publish-side throttling before enqueue since start',
      suggestion: 'none',
    };
  }
  return {
    name: 'throttled-messages',
    status: 'warn',
    detail: `throttled messages since start: ${total} message(s) shed by adaptive publish-side throttling before enqueue because a slow subscriber queue was over its high-water mark — those messages never reached the queue and surface as sequence gaps, this shed is distinct from subscriber-queue-dropped (post-enqueue queue shed) so the two do not double-count, and the counter does not auto-clear when throttling disengages`,
    suggestion:
      'check slow consumers whose queues cross the high-water mark and whether their throttle bounds still match drain speed, tuning via setThrottle if the shed is unintended (or speed up / scale the consumer); compare getStats().throttledSubscribers for how many subscribers are throttled right now and getStats().throttledMessages over time — the counter is cumulative and does not auto-clear',
  };
}

function checkLagSloBreaches(input: DoctorInput): HealthCheck {
  // EB-704: the consumer-group lag SLO (groupLag.slo
  // maxLagMessages/maxLagMs + breachSamples sustained sampling)
  // counts edge-triggered breach episodes in the cumulative
  // getStats().lagSloBreaches, but no check graded it:
  // consumer-group-lag only grades current lag over threshold,
  // so once lag fell back and the latch rearmed, a breached SLO
  // left no live signal and exportBusHealth() reported healthy.
  // Episodes are only counted while an onLagSloBreach callback
  // is installed (check() returns early without one), so the
  // suggestion also surfaces lagSloHasBreachCallback: false
  // means new breaches go uncounted and unpaged. Episode-level count
  // only: not a message count, not the current lag, and
  // consumer-group-lag grades the current excursion separately,
  // so the two never double-count. Same cumulative family as
  // EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681/682/683/684/685/686/687/688/689/690/691/692/693/694/695/696/697/698/699/700/701/702/703:
  // a total above zero warns and does not auto-clear, with no
  // threshold, and it never fails: the SLO fired as configured
  // — the warning is that consumers fell behind it. Detail
  // carries the count only — never group ids, topics, or
  // payloads — and the live groupLag rows and
  // lagSloHasBreachCallback are suggestion evidence, not graded
  // themselves. Read-only: LagSloMonitor latch and
  // breachSamples semantics are unchanged.
  const lagSloBreaches = input.lagSloBreaches;
  if (lagSloBreaches === undefined) {
    return {
      name: 'lag-slo-breaches',
      status: 'pass',
      detail:
        'no lag SLO breaches: no counters in this snapshot (it predates EB-704; live stats always carry them, zero when no consumer-group lag SLO ever breached)',
      suggestion: 'none',
    };
  }
  const { total } = lagSloBreaches;
  if (total === 0) {
    return {
      name: 'lag-slo-breaches',
      status: 'pass',
      detail:
        'no lag SLO breaches: 0 consumer-group lag SLO breach episode(s) since start',
      suggestion: 'none',
    };
  }
  return {
    name: 'lag-slo-breaches',
    status: 'warn',
    detail: `lag SLO breaches since start: ${total} consumer-group lag SLO breach episode(s) fired — each is one edge-triggered episode (the groupLag.slo maxLagMessages/maxLagMs bound held for breachSamples consecutive samples), not a message count and not the current lag; consumer-group-lag grades current lag over threshold separately, so the two do not double-count, and the counter does not auto-clear when lag falls back and the latch rearms`,
    suggestion:
      'scale the lagging consumer groups or commit offsets for work already done, and check whether the SLO bounds still match drain speed, tuning via setLagSlo if the breaches are unintended; compare getStats().groupLag for current per-group lag and getStats().lagSloHasBreachCallback — episodes are only counted while a breach callback is installed, so false there means new breaches go uncounted and unpaged (install one via setLagSloBreachCallback) — and getStats().lagSloBreaches over time; the counter is cumulative and does not auto-clear',
  };
}

function checkSloMisses(input: DoctorInput): HealthCheck {
  // EB-705: the processing-latency SLO (per-subscriber
  // latencySlo.p99ThresholdMs over the windowed handler p99,
  // EB-53) counts edge-triggered miss excursions in the
  // cumulative getStats().sloMisses while
  // processingLatencySloAlert attribution is armed (EB-133), but
  // no check graded it and metrics.ts has no series for it:
  // slow-subscribers only grades the current p99 window, so once
  // p99 fell back and the alerted latch rearmed, a fired miss
  // left no live signal and exportBusHealth() reported healthy.
  // Excursion-level count only: not a count of over-threshold
  // messages, not the current p99, and slow-subscribers grades
  // the current breach separately, so the two never
  // double-count. Same cumulative family as
  // EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681/682/683/684/685/686/687/688/689/690/691/692/693/694/695/696/697/698/699/700/701/702/703/704:
  // a total above zero warns and does not auto-clear, with no
  // threshold, and it never fails: the SLO fired as configured
  // — the warning is that handlers fell behind it. Detail
  // carries the count only — never subscriber ids, patterns, or
  // payloads — and the live sloMissesByPhase rows are suggestion
  // evidence, not graded themselves. Read-only: p99 window,
  // alerted latch, and phase-attribution semantics are
  // unchanged, and no Prometheus series is added.
  const sloMisses = input.sloMisses;
  if (sloMisses === undefined) {
    return {
      name: 'slo-misses',
      status: 'pass',
      detail:
        'no SLO misses: no counters in this snapshot (it predates EB-705; live stats always carry them, zero when processing-latency SLO attribution was never armed or no excursion ever fired)',
      suggestion: 'none',
    };
  }
  const { total } = sloMisses;
  if (total === 0) {
    return {
      name: 'slo-misses',
      status: 'pass',
      detail:
        'no SLO misses: 0 processing-latency SLO miss excursion(s) since start',
      suggestion: 'none',
    };
  }
  return {
    name: 'slo-misses',
    status: 'warn',
    detail: `SLO misses since start: ${total} processing-latency SLO miss excursion(s) fired — each is one edge-triggered excursion (a latency-SLO subscriber's windowed handler p99 crossed its latencySlo.p99ThresholdMs for a subscriber created while processingLatencySloAlert attribution was armed), not a count of over-threshold messages and not the current p99; slow-subscribers grades current p99 breaches separately, so the two do not double-count, and the counter does not auto-clear when p99 falls back and the latch rearms`,
    suggestion:
      'inspect the slow handlers behind the misses and check whether their latencySlo p99 thresholds still match handler speed, tuning the per-subscriber latencySlo options or the attribution arming via setProcessingLatencySloAlert if the misses are unintended; compare getStats().sloMissesByPhase for per-subscriber phase attribution (queue wait vs handler time) and getStats().sloMisses over time — excursions are only counted for subscribers created while processingLatencySloAlert attribution is armed (setProcessingLatencySloAlert governs new subscriptions; already-armed subscribers keep counting), so a zero total may mean attribution was never armed for them and their misses go uncounted; the counter is cumulative and does not auto-clear',
  };
}

function checkPausedGroups(input: DoctorInput): HealthCheck {
  const paused = input.pausedGroups ?? [];
  // EB-706: grade on the live pause set only. A group pause
  // (EB-141) holds delivery to every member while per-member
  // backlogs keep queueing under their normal backpressure
  // policies — nothing is shed by the pause itself, exactly
  // like a queue-mode topic pause (EB-625) — so it warns and
  // never fails, and it self-clears on resumeGroup. The pause
  // is sticky across member churn: a group dissolved and
  // re-created under a paused groupId stays paused, and only
  // resumeGroup clears it (resumeGroup itself needs a live
  // competing set, so a dissolved group's pause cannot be
  // cleared until the group exists again). Without this check
  // a forgotten resume left exportBusHealth() healthy while
  // the group's backlog only grew. Detail carries group ids
  // only — never member ids, patterns, or payloads — and the
  // live groupLag rows are suggestion evidence, not graded
  // themselves. Read-only: pause/resume/sticky semantics are
  // unchanged, subscriber manuallyPaused pauses are not
  // graded (EB-639 exclusion stands), and no audit action is
  // added.
  if (paused.length === 0) {
    return {
      name: 'paused-groups',
      status: 'pass',
      detail: 'no consumer groups paused',
      suggestion: 'none',
    };
  }
  return {
    name: 'paused-groups',
    status: 'warn',
    detail: `${paused.length} consumer group(s) paused by the operator: ${paused.map((g) => `"${g}"`).join(', ')} — delivery to every member is held while per-member backlogs keep queueing (the pause itself sheds nothing), so group lag grows until resumed; the pause is sticky across member churn: a group dissolved and re-created under a paused groupId stays paused, and only resumeGroup clears it`,
    suggestion:
      'if the pause is no longer intended, resumeGroup the listed groupId(s) (resumeGroup needs a live competing set under the groupId, so a dissolved group must be re-created before its sticky pause can be cleared); if it is intended, compare getStats().pausedGroups and watch getStats().groupLag for the held groups\' backlog growth',
  };
}

function checkShadowDroppedMessages(input: DoctorInput): HealthCheck {
  // EB-707: a shadow subscription (EB-63) mirrors production
  // traffic into its own independent backpressure queue for
  // new-handler validation, and a saturated shadow sheds only
  // its own copy per its own drop policy, counted in the
  // cumulative getStats().shadowDroppedMessages. EB-696
  // deliberately excluded it from subscriber-queue-dropped to
  // avoid double counting, but nothing graded it either: a
  // shadow queue shedding through a whole validation run left
  // exportBusHealth() healthy while the validation sample was
  // systematically missing messages, and once the queue
  // drained no live signal remained. Same cumulative family as
  // EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681/682/683/684/685/686/687/688/689/690/691/692/693/694/695/696/697/698/699/700/701/702/703/704/705:
  // a total above zero warns and does not auto-clear, with no
  // threshold, and it never fails: production delivery itself
  // was not lost and the shadow queue behaved as configured —
  // the warning is that the validation sample has holes.
  // subscriber-queue-dropped grades production queue shed
  // separately, so the two never double-count. Detail carries
  // the count only — never subscriber ids, topic names, or
  // payloads — and the live per-shadow getStats().shadows rows
  // are suggestion evidence, not graded themselves. Read-only:
  // shadow backpressure/drop semantics are unchanged,
  // shadowedMessages itself is not graded, and no Prometheus
  // series is added.
  const shadowDropped = input.shadowDroppedMessages;
  if (shadowDropped === undefined) {
    return {
      name: 'shadow-dropped-messages',
      status: 'pass',
      detail:
        'no shadow-dropped messages: no counters in this snapshot (it predates EB-707; live stats always carry them, zero when no shadow queue ever shed a mirrored copy)',
      suggestion: 'none',
    };
  }
  const { total } = shadowDropped;
  if (total === 0) {
    return {
      name: 'shadow-dropped-messages',
      status: 'pass',
      detail:
        'no shadow-dropped messages: 0 mirrored message(s) shed by shadow subscriber queues since start',
      suggestion: 'none',
    };
  }
  return {
    name: 'shadow-dropped-messages',
    status: 'warn',
    detail: `shadow-dropped messages since start: ${total} mirrored message(s) shed by shadow subscriber backpressure queues — each is a production-traffic copy a shadow subscriber never received, so the new-handler validation sample is systematically missing those messages; production delivery itself was not lost, subscriber-queue-dropped grades production queue shed separately so the two do not double-count, and the counter does not auto-clear when the shadow queues drain`,
    suggestion:
      'inspect the shadow subscriber(s) behind the saturated mirror queue(s) and raise the shadow queueSize or revisit its dropPolicy (ShadowSubscribeOptions at subscribe time, or the bus default via setDefaultShadow) if the shed is unintended; compare getStats().shadows per-shadow rows (shadowed/dropped) and getStats().shadowDroppedMessages over time — the counter is cumulative and does not auto-clear',
  };
}

function checkPayloadRejectedBytes(input: DoctorInput): HealthCheck {
  // EB-708: a publish over its topic's payload-size cap
  // (setTopicMaxPayloadBytes, EB-120) is refused at admission
  // and its JSON UTF-8 byte size is summed into the cumulative
  // getStats().payloadRejectedBytes / per-topic
  // TopicStats.payloadRejectedBytes, but no check graded it:
  // producers persistently sending oversized payloads lose
  // every such publish — never admitted, no sequence number
  // consumed, never delivered, invisible to gap detection —
  // while exportBusHealth() reports healthy, and once they
  // slim down no live signal remains. Same cumulative family
  // as
  // EB-646/649/651/652/656/658/662/665/668/672/675/677/679/680/681/682/683/684/685/686/687/688/689/690/691/692/693/694/695/696/697/698/699/700/701/702/703/704/705/707:
  // a byte total above zero warns and does not auto-clear,
  // with no threshold, and it never fails: the cap behaved as
  // configured — the warning is that producer traffic is
  // being shed at admission. The total is bytes, not a
  // message count, stated in the detail so it is not read as
  // a rejection count; the shared rejectedMessages admission
  // total is deliberately not graded here. Detail lists the
  // worst topics first, truncated like
  // checkTtlExpiredMessages. Topic names and byte counts only
  // — never payloads or publisher identities. Read-only:
  // payload-cap admission semantics are unchanged, no
  // per-publisher rows are invented, and no Prometheus series
  // is added.
  const payloadRejected = input.payloadRejectedBytes;
  if (payloadRejected === undefined) {
    return {
      name: 'payload-rejected-bytes',
      status: 'pass',
      detail:
        'no payload-rejected bytes: no counters in this snapshot (it predates EB-708; live stats always carry them, zero when no publish was ever rejected by a per-topic payload-size cap)',
      suggestion: 'none',
    };
  }
  const { totalBytes } = payloadRejected;
  if (totalBytes === 0) {
    return {
      name: 'payload-rejected-bytes',
      status: 'pass',
      detail:
        'no payload-rejected bytes: 0 byte(s) of publish payload rejected by per-topic payload-size caps since start',
      suggestion: 'none',
    };
  }
  const byTopic = payloadRejected.byTopic
    .filter((row) => row.bytes > 0)
    .sort((a, b) => b.bytes - a.bytes || a.topic.localeCompare(b.topic));
  const shown = byTopic.slice(0, 5);
  const parts = shown.map((row) => `topic "${row.topic}": ${row.bytes} byte(s)`);
  const topicDetail =
    parts.length === 0
      ? ''
      : `${byTopic.length > shown.length ? ` (showing ${shown.length} of ${byTopic.length} topic(s))` : ''}: ${parts.join('; ')}`;
  return {
    name: 'payload-rejected-bytes',
    status: 'warn',
    detail: `payload-rejected bytes since start: ${totalBytes} byte(s) of publish payload rejected at admission by per-topic payload-size caps (setTopicMaxPayloadBytes) — this is a byte total (the JSON UTF-8 sizes of the rejected payloads), not a message count, and each rejected publish was never admitted: it consumed no sequence number and was never delivered; the counter does not auto-clear when producers slim down or the cap is raised${topicDetail}`,
    suggestion:
      'slim the producer payloads on the listed topics (drop or compress the oversized fields) or revisit the setTopicMaxPayloadBytes cap if the limit sits below legitimate payload sizes; the counter is cumulative and does not auto-clear — and compare getStats().payloadRejectedBytes and the per-topic payloadRejectedBytes rows',
  };
}

function checkCreditExhaustedSubscribers(input: DoctorInput): HealthCheck {
  // EB-709: credit-based flow control (grantCredits, EB-117)
  // holds delivery once a subscriber's balance reaches zero,
  // counted live in getStats().creditExhaustedSubscribers.
  // The doctor already graded the other operator holds —
  // paused-topics (EB-625), maintenance-mode (EB-638),
  // paused-groups (EB-706) — but not this one: a subscriber
  // whose credit nobody re-grants keeps its backlog queued
  // and growing toward backpressure shed while
  // exportBusHealth() reports healthy, and with no
  // onCreditExhausted callback installed (EB-438) the hold
  // is completely silent. Live-state grading like
  // paused-groups, not cumulative: the hold itself sheds
  // nothing, so any exhausted subscriber warns and never
  // fails, and granting credit again self-clears the check
  // because it removes the condition itself. Detail carries
  // the live count only — never subscriber ids, patterns,
  // or payloads. Read-only: credit balance, hold, and
  // callback semantics are unchanged, the pacing live counts
  // (shapedSubscribers, rampingSubscribers) are not graded,
  // and no audit action is added.
  const creditExhausted = input.creditExhaustedSubscribers;
  if (creditExhausted === undefined) {
    return {
      name: 'credit-exhausted-subscribers',
      status: 'pass',
      detail:
        'no credit-exhausted subscribers: no counters in this snapshot (it predates EB-709; live stats always carry them, zero when no subscriber is out of delivery credit)',
      suggestion: 'none',
    };
  }
  const { count } = creditExhausted;
  if (count === 0) {
    return {
      name: 'credit-exhausted-subscribers',
      status: 'pass',
      detail:
        'no credit-exhausted subscribers: 0 subscriber(s) currently out of delivery credit',
      suggestion: 'none',
    };
  }
  return {
    name: 'credit-exhausted-subscribers',
    status: 'warn',
    detail: `${count} subscriber(s) currently out of delivery credit: their credit balance reached zero through deliveries, so further delivery is held while their backlog stays queued under their normal backpressure policy — the hold itself sheds nothing, but the backlog only grows until credit is granted again; this is a live count, so re-granting credit clears it (unlike the cumulative shed totals)`,
    suggestion:
      'grantCredits the exhausted subscriber(s) more credit if the hold is no longer intended, or confirm the hold is intended and watch their backlog growth before it reaches backpressure shed; compare getStats().creditExhaustedSubscribers and check whether an onCreditExhausted callback is installed, since without one the exhaustion is silent',
  };
}

function checkOutboxRelayLag(
  input: DoctorInput,
  opts: Required<Pick<DoctorOptions, 'outboxLagWarnMs'>>,
): HealthCheck {
  // EB-645: the transactional outbox relay (EB-102) is the
  // dual-write safety net — records committed with the business
  // transaction must reach subscribers exactly once. Its stall
  // signal (climbing outboxLagMs with a stuck cursor = wedged on a
  // poison record) lived only in getStats() and the Prometheus
  // series, so a wedged relay still left exportBusHealth()
  // reporting healthy while committed events silently never
  // arrived. Live-state grading (the EB-643 family), never
  // cumulative: pending records whose oldest age exceeds the
  // threshold warn, and the check self-clears once the relay
  // drains. Pending count alone never warns — a bulk backlog that
  // is draining is legitimate — and cursor/relayed are evidence in
  // the detail, never the criterion. Warn, never fail: the bus
  // itself still serves live publishes; only relayed records stall.
  const outbox = input.outbox;
  if (outbox === undefined) {
    return {
      name: 'outbox-relay-lag',
      status: 'pass',
      detail:
        'no outbox relay lag: no counters in this snapshot (it predates EB-645; live stats always carry them, all zero when no relay is attached)',
      suggestion: 'none',
    };
  }
  const { pending, lagMs, cursor, relayed } = outbox;
  if (pending === 0) {
    return {
      name: 'outbox-relay-lag',
      status: 'pass',
      detail: `no outbox relay lag: 0 pending record(s), lag ${fmt(lagMs)}ms, cursor ${cursor}, ${relayed} relayed since attach`,
      suggestion: 'none',
    };
  }
  if (lagMs <= opts.outboxLagWarnMs) {
    return {
      name: 'outbox-relay-lag',
      status: 'pass',
      detail: `outbox relay draining: ${pending} pending record(s), oldest lag ${fmt(lagMs)}ms within ${opts.outboxLagWarnMs}ms threshold (cursor ${cursor}, ${relayed} relayed since attach)`,
      suggestion: 'none',
    };
  }
  return {
    name: 'outbox-relay-lag',
    status: 'warn',
    detail: `outbox relay lag: ${pending} pending record(s), oldest lag ${fmt(lagMs)}ms over ${opts.outboxLagWarnMs}ms threshold (cursor ${cursor}, ${relayed} relayed since attach) — the relay may be wedged on a poison record and committed events are not reaching subscribers`,
    suggestion:
      'inspect the oldest pending outbox record for a poison payload and check the relay onRelayError hook; compare getStats().outboxPending and getStats().outboxLagMs',
  };
}

function checkAdmissionWebhookDenials(input: DoctorInput): HealthCheck {
  // EB-648: the external admission webhook (EB-157) is a synchronous
  // dependency on the publish path. When the policy service is down
  // and failureMode is fail-closed, every publish is shed as a
  // fault denial — counted in getStats() (webhookDeniedMessages /
  // webhookErrorMessages) but never graded by the doctor, so
  // exportBusHealth() reported healthy while all traffic was being
  // refused by a dependency that never answered. Cumulative family
  // (EB-637/642/644/646) with a twist: only the fault subset warns.
  // Explicit {"allowed": false} denials are the policy working as
  // configured, so errors === 0 passes however large denied is (the
  // count still shows in the detail as evidence). Any fault denial
  // above zero warns and does not auto-clear; never fails — the bus
  // itself is serving, only admission decisions are faulting.
  // Counts only — never the webhook URL, headers, or credentials.
  const admissionWebhook = input.admissionWebhook;
  if (admissionWebhook === undefined) {
    return {
      name: 'admission-webhook-denials',
      status: 'pass',
      detail:
        'no admission webhook fault denials: no counters in this snapshot (it predates EB-648; live stats always carry them, all zero when no admission webhook is configured)',
      suggestion: 'none',
    };
  }
  const { denied, errors } = admissionWebhook;
  if (errors === 0) {
    return {
      name: 'admission-webhook-denials',
      status: 'pass',
      detail:
        denied === 0
          ? 'no admission webhook fault denials: 0 publish(es) denied by the admission webhook since start (0 explicit denials, 0 fault denials)'
          : `no admission webhook fault denials: ${denied} publish(es) denied by the admission webhook since start, all explicit policy denials (0 fault denials) — the admission policy is answering and refusing, which is the webhook working as configured`,
      suggestion: 'none',
    };
  }
  return {
    name: 'admission-webhook-denials',
    status: 'warn',
    detail: `admission webhook fault denials since start: ${denied} publish(es) denied (${errors} fault denial(s) from timeouts, transport errors, or malformed responses under fail-closed, ${denied - errors} explicit policy denial(s)) — the admission policy service may be down and fail-closed is shedding publishes it never decided on`,
    suggestion:
      'check the admission webhook service availability and its failureMode (fail-closed sheds every publish while the policy service is unreachable; fail-open admits instead) and compare getStats().webhookDeniedMessages and getStats().webhookErrorMessages',
  };
}

function checkPartitionCoverage(input: DoctorInput): HealthCheck {
  // EB-101 asks for a "quorum" check. This bus has no quorum concept at
  // all (verified: the word "quorum" appears nowhere in src/) — there is
  // no consensus layer to fall short of. The honest mapping is EB-90
  // partition coverage: a partitioned consumer group configures P
  // partitions but runs M live members; when M < P no partition has a
  // dedicated owner and partitions must share consumers, which is the
  // closest analog to "not reaching the expected parallel consumer
  // count". This check flags exactly that.
  const partitioned = input.consumerGroups.filter((g) => g.partitions !== undefined);
  const thin = partitioned.filter((g) => g.members < (g.partitions ?? 0));
  if (thin.length === 0) {
    return {
      name: 'partition-coverage',
      status: 'pass',
      detail:
        partitioned.length === 0
          ? 'no partitioned consumer groups (no quorum concept exists on this bus; mapped to EB-90 partition coverage)'
          : `${partitioned.length} partitioned group(s), every group has at least as many live members as partitions (no quorum concept exists on this bus; mapped to EB-90 partition coverage)`,
      suggestion: 'none',
    };
  }
  const parts = thin.map(
    (g) => `group "${g.groupId}" (pattern "${g.pattern}"): ${g.partitions} partitions but only ${g.members} live member(s) — no partition has a dedicated owner`,
  );
  return {
    name: 'partition-coverage',
    status: 'warn',
    detail: `${thin.length} partitioned group(s) under-covered (no quorum concept exists on this bus; mapped to EB-90 partition coverage): ${parts.join('; ')}`,
    suggestion: 'add group members until members >= partitions, or reduce the group partition count',
  };
}

function checkRpcTimeouts(input: DoctorInput): HealthCheck {
  // EB-710: request-reply RPC (requestResponse, EB-178) counts
  // timeouts and discarded (late / duplicate / unknown) responses
  // cumulatively in getStats().rpc, but the doctor never graded
  // them and metrics/OTLP carry no rpc series — a dead responder,
  // a too-tight timeout, or duplicate responders left only rising
  // counters while exportBusHealth() reported healthy, and once
  // the waiters drained no live signal remained at all. Cumulative
  // family (EB-701/702): timeouts + discardedResponses above zero
  // warns, never fails, and does not clear on recovery. The two
  // counters are reported separately (they point at different
  // causes) with requests / responses / pending as evidence;
  // pending itself is not graded — in-flight waiters are normal.
  // Counts only — never correlation ids or payloads. Read-only:
  // timeout, settled-ring, and routing semantics are unchanged
  // and no Prometheus series is added.
  const rpc = input.rpc;
  if (rpc === undefined) {
    return {
      name: 'rpc-timeouts',
      status: 'pass',
      detail:
        'no RPC timeouts or discarded responses: no counters in this snapshot (it predates EB-710; live stats always carry them, all zero when no requestResponse call has timed out or had a response discarded)',
      suggestion: 'none',
    };
  }
  const { timeouts, discardedResponses, requests, responses, pending } = rpc;
  if (timeouts + discardedResponses === 0) {
    return {
      name: 'rpc-timeouts',
      status: 'pass',
      detail: `no RPC timeouts or discarded responses: 0 requestResponse call(s) timed out and 0 response(s) discarded as late, duplicate, or unknown since start (${requests} request(s), ${responses} settled response(s), ${pending} pending)`,
      suggestion: 'none',
    };
  }
  return {
    name: 'rpc-timeouts',
    status: 'warn',
    detail: `RPC timeouts/discarded responses since start: ${timeouts} requestResponse call(s) timed out waiting for a response and ${discardedResponses} response(s) were discarded as late, duplicate, or unknown (${requests} request(s), ${responses} settled response(s), ${pending} pending) — a responder may be down or slower than the timeout, the timeout may be too tight, or duplicate responders may be answering the same request; these are cumulative totals, so they do not clear when responders recover`,
    suggestion:
      'check responder liveness and latency on the request topics, compare timeoutMs / setRpcDefaultTimeoutMs against responder p99, and look for duplicate responders answering one request; compare getStats().rpc over time — a flat total is history, a climbing one is ongoing',
  };
}

function checkDormantRecurringJobs(input: DoctorInput): HealthCheck {
  // EB-711: recurring cron jobs (scheduleRecurring) survive a
  // restart only as dormant durable-log entries — the payload
  // factory is in-process state, so the rebuilt entry has no
  // timer and never fires. getStats().recurringJobs.jobs has
  // always carried the dormant flag, but the doctor never
  // graded it and assemble never wired it, so an application
  // that forgot to re-register its cron jobs at startup lost
  // them silently while exportBusHealth() reported healthy.
  // Live family (EB-706/709): any dormant entry warns, never
  // fails, and self-clears when the same (topic, cron) is
  // re-registered (supersede). Paused jobs are deliberate
  // holds and are not graded; error/trigger totals are not
  // graded either. Rows carry id / topic / cron only (at most
  // five listed) — never payloads or factories. Read-only:
  // dormant rebuild / supersede / cancel semantics are
  // unchanged and no cancel action surface is added.
  const dormant = input.dormantRecurringJobs;
  if (dormant === undefined) {
    return {
      name: 'dormant-recurring-jobs',
      status: 'pass',
      detail:
        'no dormant recurring jobs: no rows in this snapshot (it predates EB-711; live stats always carry them, empty when no restart-rebuilt cron job is waiting for re-registration)',
      suggestion: 'none',
    };
  }
  if (dormant.count === 0) {
    return {
      name: 'dormant-recurring-jobs',
      status: 'pass',
      detail:
        'no dormant recurring jobs: every recurring cron job is live or deliberately paused (paused jobs are operator holds and are not graded here)',
      suggestion: 'none',
    };
  }
  const listed = dormant.rows
    .slice(0, 5)
    .map((row) => `id "${row.id}" topic "${row.topic}" cron "${row.cron}"`);
  const overflow =
    dormant.count > listed.length ? `; and ${dormant.count - listed.length} more` : '';
  return {
    name: 'dormant-recurring-jobs',
    status: 'warn',
    detail: `${dormant.count} dormant recurring job(s) rebuilt from the durable log after a restart have no timer and will never fire — the payload factory is in-process state and could not be restored, and cancelRecurringJob returns false while reviseRecurringJob / setRecurringJobPaused throw for dormant ids, so re-registration is the only way back: ${listed.join('; ')}${overflow}`,
    suggestion:
      're-register each dormant job at startup with scheduleRecurring on the same (topic, cron) so it supersedes the dormant entry, and reconcile the startup registration list against the durableLogDir recovery inventory (getStats().recurringJobs.jobs) so no cron job is silently dropped across a restart',
  };
}

function checkSlowHandlerInvocations(input: DoctorInput): HealthCheck {
  // EB-712: slow-handler offload (EB-191) counts handler
  // invocations whose synchronous execution exceeded their
  // subscriber's threshold (default 100ms) cumulatively in
  // getStats().slowHandlers, but the doctor never graded them
  // and metrics/OTLP carry only the lastMs gauge — without an
  // onSlowHandler callback, an event loop repeatedly blocked
  // by synchronous handlers was completely silent while
  // exportBusHealth() reported healthy (slow-subscribers only
  // grades queue-dwell p99, not the handler's own synchronous
  // blocking). Cumulative family (EB-703/707): count above zero
  // warns, never fails, and does not clear when handlers speed
  // up again; lastMs is evidence only and never graded on its
  // own. Counts only — never subscriber ids, patterns, or
  // payloads. Read-only: slow-handler threshold / offload
  // semantics are unchanged and no Prometheus count series is
  // added.
  const slowHandlers = input.slowHandlers;
  if (slowHandlers === undefined) {
    return {
      name: 'slow-handler-invocations',
      status: 'pass',
      detail:
        'no slow-handler synchronous-blocking invocations: no counters in this snapshot (it predates EB-712; live stats always carry them, all zero when no handler invocation has exceeded its slow-handler threshold)',
      suggestion: 'none',
    };
  }
  const { count, lastMs } = slowHandlers;
  if (count === 0) {
    return {
      name: 'slow-handler-invocations',
      status: 'pass',
      detail: `no slow-handler synchronous-blocking invocations: 0 handler invocation(s) exceeded their slow-handler threshold since start (last ${fmt(lastMs)}ms is evidence only and is not graded on its own)`,
      suggestion: 'none',
    };
  }
  return {
    name: 'slow-handler-invocations',
    status: 'warn',
    detail: `slow-handler synchronous-blocking invocations since start: ${count} handler invocation(s) exceeded their slow-handler threshold (most recent ${fmt(lastMs)}ms) — each one blocked the event loop synchronously for its full handler run before the rest of its drain moved to a macrotask (no messages are dropped by the offload; the remaining messages keep their order and are delivered on the continuation), which is distinct from slow-subscribers queue-dwell p99: that grades time messages spent waiting in queue, not time a handler itself spent blocking synchronously; these are cumulative totals, so they do not clear when handlers speed up again`,
    suggestion:
      'locate the synchronously blocking handler(s) (install onSlowHandler to attribute them per subscriber) and split the synchronous work or make it asynchronous so one invocation cannot hold the event loop, and review the slow-handler thresholds via setSlowHandler / setDefaultSlowHandler against normal handler runtimes; compare getStats().slowHandlers over time — a flat total is history, a climbing one is ongoing',
  };
}

function checkReplayFailures(input: DoctorInput): HealthCheck {
  // EB-713: durable-log resume replay (EB-71) records each
  // subscriber's latest pass in getStats().replayProgress,
  // including a `failed` flag and error when the pass aborted
  // fail-closed part-way (unregistered compression dictionary,
  // throwing filter, corrupt record). The doctor never graded
  // it and assemble never wired it, so a subscriber that
  // received only part of its history still reported healthy —
  // and a throttled pass failing in a later chunk has no
  // caller to rethrow to, so without onReplayProgress the
  // abort was completely silent. Live family (EB-706/709/711):
  // any failed row warns, never fails, and self-clears when
  // the subscriber unsubscribes and its row goes with it.
  // In-progress passes and deliberately skipped records
  // (filter / TTL / sampling) are not failures and are not
  // graded. Rows carry id / pattern / counts / error only
  // (at most five listed) — never payloads. Read-only:
  // replay fail-closed / throttle / progress-callback
  // semantics are unchanged and no Prometheus series is added.
  const failures = input.replayFailures;
  if (failures === undefined) {
    return {
      name: 'replay-failures',
      status: 'pass',
      detail:
        'no failed durable-log replay passes: no rows in this snapshot (it predates EB-713; live stats always carry them, empty when no subscriber replay pass has aborted)',
      suggestion: 'none',
    };
  }
  if (failures.count === 0) {
    return {
      name: 'replay-failures',
      status: 'pass',
      detail:
        'no failed durable-log replay passes: every tracked resume replay finished or is still running (in-progress passes and deliberately skipped records are not graded here)',
      suggestion: 'none',
    };
  }
  const listed = failures.rows.slice(0, 5).map((row) => {
    const gap = Math.max(0, row.total - row.replayed - row.skipped);
    const error = row.error === undefined ? '(no message recorded)' : row.error;
    return `subscriber "${row.subscriberId}" pattern "${row.pattern}" replayed ${row.replayed} + skipped ${row.skipped} of ${row.total} (gap ${gap}) error "${error}"`;
  });
  const overflow =
    failures.count > listed.length ? `; and ${failures.count - listed.length} more` : '';
  return {
    name: 'replay-failures',
    status: 'warn',
    detail: `${failures.count} subscriber(s) have a failed durable-log replay pass — the pass aborted fail-closed part-way, so each received only part of its history and the unreplayed remainder is a silent gap unless onReplayProgress was installed: ${listed.join('; ')}${overflow}`,
    suggestion:
      'fix the abort cause named in each error (for example register the missing compression dictionary, or repair the durable log or the filter that threw), then unsubscribe the affected subscriber and re-subscribe it with resumeFromSeq / resumeFromTime so a fresh replay pass replaces the failed row — or leave it unsubscribed if the history is no longer needed; confirm via getStats().replayProgress that no failed row remains',
  };
}

function checkLagForecastAlerts(input: DoctorInput): HealthCheck {
  // EB-714: lag forecasting (EB-183) extrapolates each opted-in
  // subscriber's watermark trend and sets an `alerted` latch in
  // getStats().lagForecast when the fitted trend predicts the
  // queue will reach its lag threshold within the forecast
  // horizon. The latch only sets with an onLagForecast callback
  // installed and that callback fires once per excursion, but
  // the doctor never graded the latch and assemble never wired
  // it, so the health report stayed healthy while a queue was
  // forecast to breach — the early warning was invisible to
  // anyone polling exportBusHealth(), which only turned colour
  // at the actual breach (lag-slo-breaches). Live family
  // (EB-706/709/711/713): any set latch warns, never fails, and
  // self-clears when the trend flattens or the queue drains and
  // the latch re-arms. Trend rows without a set latch are not
  // graded, and neither slope nor confidence is graded on its
  // own; this prediction is distinct from lag-slo-breaches
  // (breaches that already happened), so the two do not
  // double-count. Rows carry id / pattern / watermark /
  // predicted crossing / confidence only (at most five
  // listed) — never payloads. Read-only: forecast fit, latch
  // set/clear, and callback semantics are unchanged and no
  // Prometheus series is added.
  const alerts = input.lagForecastAlerts;
  if (alerts === undefined) {
    return {
      name: 'lag-forecast-alerts',
      status: 'pass',
      detail:
        'no lag-forecast alerts: no rows in this snapshot (it predates EB-714; live stats always carry them, empty when no subscriber forecast alert latch is set)',
      suggestion: 'none',
    };
  }
  if (alerts.count === 0) {
    return {
      name: 'lag-forecast-alerts',
      status: 'pass',
      detail:
        'no lag-forecast alerts: no subscriber queue is forecast to reach its lag threshold within its forecast horizon (trend rows without a set alert latch are not graded here)',
      suggestion: 'none',
    };
  }
  const listed = alerts.rows.slice(0, 5).map((row) => {
    const crossing =
      row.forecastMsAtThreshold === undefined
        ? 'forecast threshold crossing time unavailable'
        : `forecast threshold crossing in ${fmt(row.forecastMsAtThreshold)}ms`;
    return `subscriber "${row.subscriberId}" pattern "${row.pattern}" watermark ${fmt(row.watermarkMs)}ms ${crossing} confidence ${row.confidence.toFixed(2)}`;
  });
  const overflow =
    alerts.count > listed.length ? `; and ${alerts.count - listed.length} more` : '';
  return {
    name: 'lag-forecast-alerts',
    status: 'warn',
    detail: `${alerts.count} subscriber(s) have a set lag-forecast alert latch — the fitted watermark trend predicts each queue will reach its lag threshold within its forecast horizon, an early warning before any actual breach (distinct from lag-slo-breaches, which grades breaches that already happened, so the two do not double-count): ${listed.join('; ')}${overflow}`,
    suggestion:
      'scale or speed up the slow consumer(s) or slow the producer(s) feeding each pattern before the predicted crossing, and review the forecast threshold and horizon via setLagForecast against normal watermark growth; confirm via getStats().lagForecast that each alerted latch has cleared as the queue drains',
  };
}

function checkInflightSaturation(input: DoctorInput): HealthCheck {
  // EB-715: maxInflight (EB-67) caps simultaneously unsettled
  // handler invocations per opt-in subscriber; once inFlight
  // reaches the cap, drain stops taking new messages and they
  // stay queued FIFO, never dropped, until a handler settles.
  // getStats().inFlightUsage already carried the per-
  // subscriber usage, but the doctor never graded saturation
  // and assemble never wired it, so a subscriber wedged at
  // its cap by slow handlers left exportBusHealth() healthy
  // while its backlog only grew. Live family
  // (EB-706/709/711/713/714): any saturated subscriber warns,
  // never fails — saturation itself drops nothing — and
  // self-clears once handlers settle and slots free. Rows
  // below their cap are not graded, and deliveryConcurrency
  // saturation is deliberately not graded either: that caps
  // simultaneously executing invocations (execution
  // concurrency, EB-159) with an always-present row per
  // subscriber, so it would flag ordinary serial execution.
  // Rows carry id / pattern / cap / unsettled count only (at
  // most five listed) — never payloads. Read-only: maxInflight
  // take/settle semantics are unchanged and no Prometheus
  // series is added.
  const saturation = input.inflightSaturation;
  if (saturation === undefined) {
    return {
      name: 'inflight-saturation',
      status: 'pass',
      detail:
        'no inflight saturation: no rows in this snapshot (it predates EB-715; live stats always carry them, empty when no maxInflight subscriber is at its cap)',
      suggestion: 'none',
    };
  }
  const saturated = saturation.rows.filter((row) => row.inFlight >= row.maxInflight);
  if (saturation.count === 0 || saturated.length === 0) {
    return {
      name: 'inflight-saturation',
      status: 'pass',
      detail:
        'no inflight saturation: no maxInflight subscriber is at its cap (rows below their cap are not graded here, and deliveryConcurrency execution-concurrency rows are not graded here either)',
      suggestion: 'none',
    };
  }
  const listed = saturated
    .slice(0, 5)
    .map(
      (row) =>
        `subscriber "${row.subscriberId}" pattern "${row.pattern}" inFlight ${row.inFlight} of maxInflight ${row.maxInflight}`,
    );
  const overflow =
    saturation.count > listed.length ? `; and ${saturation.count - listed.length} more` : '';
  return {
    name: 'inflight-saturation',
    status: 'warn',
    detail: `${saturation.count} subscriber(s) are at their maxInflight cap — unsettled handler invocations have reached the cap, so drain has stopped taking new messages for each and further messages stay queued in FIFO order, not dropped, until a handler settles and a slot frees; this grades maxInflight unsettled-invocation saturation only, distinct from deliveryConcurrency (execution concurrency, whose always-present rows are not graded here): ${listed.join('; ')}${overflow}`,
    suggestion:
      'raise maxInflight via setMaxInflight for the saturated subscriber(s) if they can absorb more unsettled invocations, or fix or speed up the slow handler(s) holding the slots (including ack/nack latency on reliable subscriptions); confirm via getStats().inFlightUsage that inFlight has dropped below maxInflight as handlers settle',
  };
}

function checkTopicSubscriberLimitSaturation(input: DoctorInput): HealthCheck {
  // EB-716: setTopicMaxSubscribers (EB-81) caps live
  // subscriptions per topic rule as a fail-fast guard against
  // subscription storms; once currentSubscribers reaches
  // maxSubscribers, new subscribe-family registrations throw
  // SubscriptionLimitError before registering, while existing
  // subscribers keep receiving (lowering a cap never kicks
  // them, so current can sit above max). getStats()
  // .topicSubscriberLimits already carried the per-rule rows,
  // but the doctor never graded saturation and assemble never
  // wired it, so new consumers being rejected left
  // exportBusHealth() healthy. Live family (EB-714/715): any
  // saturated rule warns, never fails — the cap is doing its
  // job — and self-clears once an unsubscribe frees a slot or
  // the rule is raised/cleared. Distinct from tenant-quotas
  // (tenant quota saturation) and inflight-saturation
  // (per-subscriber unsettled slots). Rows carry rule / cap /
  // live count only (at most five listed), distinguishing
  // exactly-at-cap from over-cap after a lowering — never
  // subscriber ids or payloads. Read-only: cap matching,
  // counting and rejection semantics are unchanged and no
  // Prometheus series is added.
  const saturation = input.topicSubscriberLimitSaturation;
  if (saturation === undefined) {
    return {
      name: 'topic-subscriber-limit-saturation',
      status: 'pass',
      detail:
        'no topic subscriber-limit saturation: no rows in this snapshot (it predates EB-716; live stats always carry them, empty when no setTopicMaxSubscribers rule is at its cap)',
      suggestion: 'none',
    };
  }
  const saturated = saturation.rows.filter(
    (row) => row.currentSubscribers >= row.maxSubscribers,
  );
  if (saturation.count === 0 || saturated.length === 0) {
    return {
      name: 'topic-subscriber-limit-saturation',
      status: 'pass',
      detail:
        'no topic subscriber-limit saturation: no setTopicMaxSubscribers rule is at its cap (rules below their cap are not graded here, and tenant-quota or inflight saturation are graded by their own checks)',
      suggestion: 'none',
    };
  }
  const listed = saturated.slice(0, 5).map((row) => {
    const state =
      row.currentSubscribers > row.maxSubscribers
        ? 'over cap after lowering — existing subscribers kept'
        : 'at cap';
    return `rule "${row.rule}" currentSubscribers ${row.currentSubscribers} of maxSubscribers ${row.maxSubscribers} (${state})`;
  });
  const overflow =
    saturation.count > listed.length ? `; and ${saturation.count - listed.length} more` : '';
  return {
    name: 'topic-subscriber-limit-saturation',
    status: 'warn',
    detail: `${saturation.count} topic subscriber-limit rule(s) are saturated — live subscriptions have reached each setTopicMaxSubscribers cap, so new subscribe-family registrations matching each rule throw SubscriptionLimitError before registering while existing subscribers keep receiving (lowering a cap never kicks them); this grades per-topic subscriber-cap saturation only, distinct from tenant-quotas (tenant quota saturation) and inflight-saturation (per-subscriber unsettled slots): ${listed.join('; ')}${overflow}`,
    suggestion:
      'raise the cap via setTopicMaxSubscribers (or clear it via clearTopicMaxSubscribers) for the saturated rule(s) if the topic legitimately needs more consumers, or hunt the subscription storm or leaked subscriptions holding the slots; confirm via getStats().topicSubscriberLimits that currentSubscribers has dropped below maxSubscribers',
  };
}

function checkAckLatencySlo(input: DoctorInput): HealthCheck {
  // EB-717: ackLatency sampling (EB-40) measures the full
  // accepted→ack round trip per reliable subscriber against
  // its ackSloMs; getStats().ackLatency already carried
  // samples / withinSlo / sloAttainment / p99Ms per window,
  // but the doctor never graded attainment and assemble
  // never wired it, so a consumer chronically acking past
  // its SLO left exportBusHealth() healthy. Window family
  // (EB-714/715/716 live grading): any window holding
  // over-SLO samples warns, never fails, and self-clears
  // once those samples age out of the rolling window or a
  // setAckLatency revision recomputes attainment — it is
  // not a cumulative latch. Distinct from slo-misses
  // (handler processing p99 excursions) and from ack
  // timeouts (deliveries never acked within their ack
  // window — these samples did ack, just late). Rows carry
  // id / pattern / counts / attainment / p99 only (at most
  // five listed) — never payloads, and the detail reports
  // over-SLO sample counts and attainment rather than
  // inventing the ackSloMs threshold, which stats rows do
  // not carry. Read-only: sampling, window and SLO
  // semantics are unchanged and no Prometheus series is
  // added (one already exists).
  const slo = input.ackLatencySlo;
  if (slo === undefined) {
    return {
      name: 'ack-latency-slo',
      status: 'pass',
      detail:
        'no ack-latency SLO misses: no rows in this snapshot (it predates EB-717; live stats always carry them, empty when no ackLatency subscriber window holds an over-SLO sample)',
      suggestion: 'none',
    };
  }
  const missing = slo.rows.filter((row) => row.samples > 0 && row.withinSlo < row.samples);
  if (slo.count === 0 || missing.length === 0) {
    return {
      name: 'ack-latency-slo',
      status: 'pass',
      detail:
        'no ack-latency SLO misses: every ackLatency subscriber window is fully within its ackSloMs (empty windows and full-attainment rows are not graded here, and handler processing p99 excursions are graded by slo-misses)',
      suggestion: 'none',
    };
  }
  const listed = missing
    .slice(0, 5)
    .map(
      (row) =>
        `subscriber "${row.subscriberId}" pattern "${row.pattern}" ${row.samples - row.withinSlo} of ${row.samples} samples over SLO (attainment ${fmt(row.sloAttainment * 100)}%, p99 ${fmt(row.p99Ms)}ms)`,
    );
  const overflow = slo.count > listed.length ? `; and ${slo.count - listed.length} more` : '';
  return {
    name: 'ack-latency-slo',
    status: 'warn',
    detail: `${slo.count} subscriber(s) have over-SLO ack-latency samples in their current window — end-to-end accepted→ack latency exceeded each subscriber's ackSloMs for some sampled deliveries, so windowed SLO attainment has dropped below 100% across queue wait, handler and downstream before ack(); this grades windowed ack-latency attainment only, distinct from slo-misses (handler processing p99 excursions) and ack timeouts (deliveries never acked within their ack window — these did ack, just late), and it self-clears once over-SLO samples age out of the rolling window: ${listed.join('; ')}${overflow}`,
    suggestion:
      'inspect the slow consumer end to end for the listed subscriber(s) — queue wait vs handler time vs downstream calls before ack() — or review whether ackSloMs still matches the consumer speed via setAckLatency; confirm via getStats().ackLatency that sloAttainment returns to 1 as over-SLO samples leave the window',
  };
}

function checkAckTimeouts(input: DoctorInput): HealthCheck {
  // EB-718: nack-reason aggregation (EB-129) counts, per
  // reliable subscriber, redeliveries by mutually exclusive
  // cause — handlerThrow / explicitNack / ackTimeout — in
  // getStats().nackReasons, but the doctor never graded
  // them and assemble never wired them, so a consumer that
  // never acks within ackTimeoutMs (stuck handler, hung
  // downstream, or a timeout tighter than handler latency)
  // was redelivered by the ack-timeout timer again and
  // again while exportBusHealth() reported healthy.
  // Cumulative family (EB-710 rpc-timeouts): any ackTimeout
  // total above zero warns, never fails, and does not
  // self-clear when consumers recover — the detail says to
  // watch whether the total keeps climbing (ongoing) or
  // stays flat (history). Only ackTimeout is graded:
  // handlerThrow / explicitNack are normal retry signals
  // and appear in the suggestion as evidence only, never
  // as a grade. Distinct from ack-latency-slo (deliveries
  // that did ack, just late) and dead-lettered-messages
  // (redeliveries exhausted into the DLQ — this is the
  // earlier redelivery-storm precursor). Rows carry id /
  // pattern / count only (at most five listed) — never
  // payloads or message ids. Read-only: ack-timeout,
  // redelivery and DLQ semantics are unchanged and no
  // Prometheus series is added (one already exists).
  const timeouts = input.ackTimeouts;
  if (timeouts === undefined) {
    return {
      name: 'ack-timeouts',
      status: 'pass',
      detail:
        'no ack-timeout redeliveries: no rows in this snapshot (it predates EB-718; live stats always carry them, empty when no reliable subscriber has had a delivery requeued by the ack-timeout timer)',
      suggestion: 'none',
    };
  }
  const timedOut = timeouts.rows.filter((row) => row.ackTimeout > 0);
  if (timeouts.total === 0 || timedOut.length === 0) {
    return {
      name: 'ack-timeouts',
      status: 'pass',
      detail:
        'no ack-timeout redeliveries: no reliable subscriber has had a delivery requeued by the ack-timeout timer since start (handlerThrow and explicitNack redeliveries in getStats().nackReasons are normal retry signals and are not graded here)',
      suggestion: 'none',
    };
  }
  const listed = timedOut
    .slice(0, 5)
    .map(
      (row) =>
        `subscriber "${row.subscriberId}" pattern "${row.pattern}" ${row.ackTimeout} ack timeout(s)`,
    );
  const overflow =
    timedOut.length > listed.length ? `; and ${timedOut.length - listed.length} more` : '';
  return {
    name: 'ack-timeouts',
    status: 'warn',
    detail: `${timeouts.total} ack-timeout redelivery(ies) since start across ${timedOut.length} subscriber(s) — the ack-timeout timer requeued deliveries that were never acked within ackTimeoutMs, so a consumer may be stuck, a downstream dependency hung, or ackTimeoutMs may be tighter than handler latency; distinct from ack-latency-slo (deliveries that did ack, just late) and dead-lettered-messages (redeliveries exhausted into the DLQ); these are cumulative totals and do not clear when consumers recover, so watch whether the total keeps climbing (ongoing) or stays flat (history): ${listed.join('; ')}${overflow}`,
    suggestion:
      'check the listed consumer(s) for a stuck handler or hung downstream dependency, and compare ackTimeoutMs against handler p99 latency; use the handlerThrow / explicitNack columns in getStats().nackReasons as evidence only (normal retry signals, not graded here), and compare the ackTimeout total over time — a flat total is history, a climbing one is an ongoing redelivery storm',
  };
}

function checkSlowAdmission(input: DoctorInput): HealthCheck {
  // EB-719: per-topic publish-admission latency sampling
  // counts, in getStats().publishLatency, the samples in
  // each topic's rolling window at or above
  // slowAdmissionThresholdMs (slowCount), but the doctor
  // never graded them and assemble never wired them, so a
  // topic whose admission gate (schema validation, ACL,
  // admission webhook) had gone chronically slow — publish
  // p99 persistently over the threshold — still left
  // exportBusHealth() healthy. Windowed family (EB-717):
  // any slow total above zero warns, never fails, and
  // self-clears once slow samples age out of the rolling
  // window; sampling disabled reads as empty rows and
  // passes, with no doctor-invented default threshold.
  // Distinct from slow-handler-invocations (handler
  // synchronous blocking) and slo-misses (handler
  // processing p99) — neither sees the admission segment.
  // Rows carry topic / counts / p99 only (at most five
  // listed) — never payloads. Read-only: admission
  // sampling, window and threshold semantics are unchanged
  // and no Prometheus series is added (one already exists);
  // per-gate publishLatencyGates rows are suggestion
  // evidence for hot-gate localization, not graded.
  const slow = input.slowAdmission;
  if (slow === undefined) {
    return {
      name: 'slow-admission',
      status: 'pass',
      detail:
        'no slow publish admissions: no rows in this snapshot (it predates EB-719; live stats always carry them, empty when publishLatency sampling is disabled or no topic has slow samples in its current window)',
      suggestion: 'none',
    };
  }
  const slowRows = slow.rows.filter((row) => row.slowCount > 0);
  if (slow.totalSlow === 0 || slowRows.length === 0) {
    return {
      name: 'slow-admission',
      status: 'pass',
      detail:
        'no slow publish admissions: no topic has admission samples at or above slowAdmissionThresholdMs in its current publishLatency window (sampling disabled also reads empty and passes — no default threshold is invented)',
      suggestion: 'none',
    };
  }
  const listed = slowRows
    .slice(0, 5)
    .map(
      (row) =>
        `topic "${row.topic}" ${row.slowCount} of ${row.samples} samples slow (p99 ${fmt(row.p99Ms)}ms)`,
    );
  const overflow =
    slowRows.length > listed.length ? `; and ${slowRows.length - listed.length} more` : '';
  return {
    name: 'slow-admission',
    status: 'warn',
    detail: `${slow.totalSlow} slow publish admission sample(s) in the current window across ${slowRows.length} topic(s) — publish admission (first gate to admission decision) took at or above slowAdmissionThresholdMs for those samples, so an admission gate (schema validation, ACL, admission webhook) on the listed topic(s) may be chronically slow; distinct from slow-handler-invocations (handler synchronous blocking) and slo-misses (handler processing p99); windowed grading, not cumulative — it self-clears once slow samples age out of the rolling publishLatency window: ${listed.join('; ')}${overflow}`,
    suggestion:
      'locate the hot admission gate for the listed topic(s) via getStats().publishLatencyGates (per-gate p99), then review that gate (schema validator, ACL, admission webhook) or whether slowAdmissionThresholdMs still matches admission cost via setAdmissionLatency; confirm via getStats().publishLatency that slowCount returns to 0 as slow samples leave the window',
  };
}

function checkDelayedScheduleSkew(input: DoctorInput): HealthCheck {
  // EB-720: delayed-delivery schedule-skew sampling
  // (EB-136) keeps a rolling window of fan-out skew
  // (fanOutAt - deliverAt) in
  // getStats().delayedScheduleSkew, with the operator's
  // own alertThresholdMs as the per-sample alert bar, but
  // the doctor never graded the distribution and assemble
  // never wired it, so sweep lag (event-loop blocking or
  // sweep backlog) making delayed fan-out systematically
  // late — p99 persistently over the threshold — still
  // left exportBusHealth() healthy, silently so when no
  // onScheduleSkew callback is configured. Windowed
  // family (EB-717): p99 strictly above the operator's
  // threshold warns, never fails, and self-clears once
  // skewed samples age out of the rolling window; no
  // samples (sampling disabled reads zeroed) passes, and
  // no configured threshold passes ungraded — no
  // doctor-invented default. Only p99 is graded; maxMs is
  // detail evidence, not a single-spike trigger. Distinct
  // from missed-deadline (deadline passed, message lost)
  // and delayed-capacity-rejected (admission rejection).
  // Read-only: sampling, sweep and alert-callback
  // semantics are unchanged and no Prometheus series is
  // added (one already exists).
  const skew = input.delayedScheduleSkew;
  if (skew === undefined) {
    return {
      name: 'delayed-schedule-skew',
      status: 'pass',
      detail:
        'no delayed schedule skew: no summary in this snapshot (it predates EB-720; live stats always carry it, zeroed when scheduleSkew sampling is disabled)',
      suggestion: 'none',
    };
  }
  if (skew.samples === 0) {
    return {
      name: 'delayed-schedule-skew',
      status: 'pass',
      detail:
        'no delayed schedule skew: no fan-out samples in the current window (scheduleSkew sampling disabled also reads zeroed and passes)',
      suggestion: 'none',
    };
  }
  const evidence = `p50 ${fmt(skew.p50Ms)}ms, p99 ${fmt(skew.p99Ms)}ms, max ${fmt(skew.maxMs)}ms over ${skew.samples} sample(s)`;
  if (skew.alertThresholdMs === undefined) {
    return {
      name: 'delayed-schedule-skew',
      status: 'pass',
      detail: `delayed schedule skew not graded: ${evidence}, but no alertThresholdMs is configured, so there is no operator threshold to grade p99 against — no default threshold is invented`,
      suggestion: 'none',
    };
  }
  if (skew.p99Ms <= skew.alertThresholdMs) {
    return {
      name: 'delayed-schedule-skew',
      status: 'pass',
      detail: `delayed schedule skew within threshold: ${evidence}, p99 at or below alertThresholdMs ${fmt(skew.alertThresholdMs)}ms`,
      suggestion: 'none',
    };
  }
  return {
    name: 'delayed-schedule-skew',
    status: 'warn',
    detail: `delayed schedule skew p99 over threshold: ${evidence}, p99 above alertThresholdMs ${fmt(skew.alertThresholdMs)}ms — delayed messages are fanning out systematically later than deliverAt, so sweep lag (event-loop blocking or sweep backlog) may be eroding timer fidelity; distinct from missed-deadline (deadline passed, message lost) and delayed-capacity-rejected (admission rejection); windowed grading, not cumulative — it self-clears once skewed samples age out of the rolling window`,
    suggestion:
      'investigate event-loop blocking or sweep backlog delaying the delayed-delivery sweep, or review whether alertThresholdMs still matches the sweep period via setScheduleSkew; confirm via getStats().delayedScheduleSkew that p99 returns to at or below alertThresholdMs as skewed samples leave the window',
  };
}

function checkStateStoreEvictedKeys(input: DoctorInput): HealthCheck {
  // EB-721: the materialized state store (EB-171) bounds
  // its table by maxKeys (live-retunable, EB-329) and
  // counts least-recently-updated evictions in
  // getStats().stateStore.evictedKeys, but the doctor
  // never graded it and assemble never wired it, so key
  // cardinality outgrowing the bound — state silently
  // evicted, downstream reads missing or stale until
  // rebuilt from source — still left exportBusHealth()
  // healthy. Cumulative family: any eviction warns,
  // never fails, and does not self-clear; raising
  // maxKeys stops future evictions but does not clear
  // the historical count. keys == maxKeys with zero
  // evictions passes — no saturation threshold is
  // invented. Absent passes: store not enabled and old
  // snapshots are indistinguishable. Read-only:
  // eviction policy, maxKeys semantics and
  // setStateStoreMaxKeys are unchanged and no Prometheus
  // series is added (one already exists).
  const store = input.stateStore;
  if (store === undefined) {
    return {
      name: 'state-store-evicted-keys',
      status: 'pass',
      detail:
        'no state store evicted keys: no state store summary in this snapshot (the state store is not enabled, or the snapshot predates EB-721; the two are indistinguishable here)',
      suggestion: 'none',
    };
  }
  if (store.evictedKeys === 0) {
    return {
      name: 'state-store-evicted-keys',
      status: 'pass',
      detail: `no state store evicted keys: 0 key(s) evicted, ${store.keys} key(s) tracked under maxKeys ${store.maxKeys} — materialized state has not been lost to the capacity bound`,
      suggestion: 'none',
    };
  }
  return {
    name: 'state-store-evicted-keys',
    status: 'warn',
    detail: `${store.evictedKeys} state store key(s) evicted: ${store.keys} key(s) tracked under maxKeys ${store.maxKeys} — key cardinality exceeded the materialized state store bound, so least-recently-updated state was silently evicted and downstream reads may miss or see stale state until rebuilt from source; cumulative grading, not windowed — raising maxKeys stops future evictions but does not clear this historical count`,
    suggestion:
      'investigate key cardinality growth feeding the state store, or raise the bound via setStateStoreMaxKeys if the working set legitimately exceeds maxKeys; confirm via getStats().stateStore that evictedKeys stops climbing (the cumulative count itself does not clear)',
  };
}

function checkReplayThrottledSubscribers(input: DoctorInput): HealthCheck {
  // EB-722: durable-log resume replay paused by the
  // replay rate limit (EB-164) is counted live in
  // getStats().replayThrottled, but the doctor never
  // graded it and assemble never wired it, so a rate
  // bound set too low or a durable backlog too large —
  // subscribers stuck in catch-up, recovery unfinished,
  // not yet at the live tail — still left
  // exportBusHealth() healthy. Distinct from the
  // steady-state delivery pacing counts
  // (shapedSubscribers / rampingSubscribers, EB-709,
  // deliberately ungraded: their queues keep draining)
  // and from replay-failures (EB-713: the pass already
  // failed; here it has not, it is only throttle-
  // paused). Live grading, not cumulative: any paused
  // subscriber warns, never fails, and self-clears
  // once budget refills, replay resumes and catches
  // up, and the count returns to zero. Absent passes
  // (old snapshot). Read-only: replay admission/budget
  // semantics and setReplayThrottle are unchanged, no
  // per-subscriber detail is carried, and no doctor-
  // owned rate threshold is invented.
  const throttled = input.replayThrottled;
  if (throttled === undefined) {
    return {
      name: 'replay-throttled-subscribers',
      status: 'pass',
      detail:
        'no replay-throttled subscribers: no replay throttle summary in this snapshot (the snapshot predates EB-722)',
      suggestion: 'none',
    };
  }
  if (throttled.count === 0) {
    return {
      name: 'replay-throttled-subscribers',
      status: 'pass',
      detail:
        'no replay-throttled subscribers: 0 subscription(s) paused by the replay rate limit — no durable resume replay is waiting for admission budget',
      suggestion: 'none',
    };
  }
  return {
    name: 'replay-throttled-subscribers',
    status: 'warn',
    detail: `${throttled.count} replay-throttled subscriber(s): durable-log resume replay is paused by the replay rate limit waiting for admission budget, so recovery is unfinished and the subscription(s) have not caught up to the live tail; distinct from steady-state delivery pacing (shaped/ramping subscribers, ungraded) and from replay-failures (the pass has not failed, it is only throttle-paused); live grading, not cumulative — it self-clears once budget refills, replay resumes and catches up, and the count returns to 0`,
    suggestion:
      'raise the replay rate bound via setReplayThrottle if it is set too low for the durable backlog, or investigate the durable backlog size feeding the resume replay; confirm via getStats().replayThrottled that the count returns to 0 as replay catches up',
  };
}

function checkBlockedSubscribers(input: DoctorInput): HealthCheck {
  // EB-723: subscribers currently refusing new arrivals
  // under the 'block' backpressure tier (EB-83) are
  // counted live in getStats().blockedSubscribers, but
  // the doctor never graded it and assemble never wired
  // it. subscriber-queue-dropped (EB-696) grades only
  // the cumulative dropped/blocked totals and does not
  // auto-clear, so it cannot distinguish "refusing
  // arrivals right now" from "refused some in the
  // past" — a drained queue and a still-saturated one
  // look the same while new arrivals are being turned
  // away. Live grading, not cumulative: any currently
  // blocked subscriber warns, never fails, and
  // self-clears once the queue drains below its
  // high-water mark and the count returns to zero.
  // Absent passes (old snapshot). Read-only:
  // backpressure block semantics are unchanged, no
  // per-subscriber detail is carried, and no doctor-
  // owned threshold is invented.
  const blocked = input.blockedSubscribers;
  if (blocked === undefined) {
    return {
      name: 'blocked-subscribers',
      status: 'pass',
      detail:
        'no blocked subscribers: no blocked-subscriber summary in this snapshot (the snapshot predates EB-723)',
      suggestion: 'none',
    };
  }
  if (blocked.count === 0) {
    return {
      name: 'blocked-subscribers',
      status: 'pass',
      detail:
        "no blocked subscribers: 0 subscriber(s) currently refusing new arrivals under the 'block' backpressure tier",
      suggestion: 'none',
    };
  }
  return {
    name: 'blocked-subscribers',
    status: 'warn',
    detail: `${blocked.count} blocked subscriber(s): saturated subscriber queue(s) are currently refusing new arrivals under the 'block' backpressure tier to preserve their backlog, so new messages for those subscription(s) are being turned away right now; distinct from subscriber-queue-dropped, which grades the cumulative dropped/blocked totals and does not auto-clear — this check is live, not cumulative, and self-clears once the queue(s) drain below their high-water mark and the count returns to 0`,
    suggestion:
      'find the slow consumer(s) behind the saturated queues and raise queueSize or queueMaxBytes (or revisit the backpressure tier) if the refusals are unintended; confirm via getStats().blockedSubscribers that the count returns to 0 as the queues drain',
  };
}

function checkRateLimitedWaiting(input: DoctorInput): HealthCheck {
  // EB-724: per-subscriber sliding-window rate-limit
  // backlog is counted live in
  // getStats().rateLimitedWaiting (only messages held
  // back for lack of window budget — shaping or
  // health-probe backlog does not count), but the
  // doctor never graded it and assemble never wired
  // it, so delivery actively being paced by the
  // window still left exportBusHealth() healthy.
  // throttled-messages (EB-703) grades only the
  // cumulative adaptive publish-side shed total and
  // does not auto-clear; here nothing is shed, the
  // messages wait. Live grading, not cumulative: any
  // row with waiting > 0 warns, never fails, and
  // self-clears as the window slides and the held
  // messages deliver. Empty/all-zero passes; absent
  // passes (old snapshot). Read-only: rate-limit
  // window semantics are unchanged and no doctor-
  // owned threshold is invented.
  const rows = input.rateLimitedWaiting;
  if (rows === undefined) {
    return {
      name: 'rate-limited-waiting',
      status: 'pass',
      detail:
        'no rate-limited waiting: no rate-limited-waiting rows in this snapshot (the snapshot predates EB-724)',
      suggestion: 'none',
    };
  }
  const backlogged = rows.filter((r) => r.waiting > 0);
  if (backlogged.length === 0) {
    return {
      name: 'rate-limited-waiting',
      status: 'pass',
      detail: `no rate-limited waiting: 0 message(s) held back by the sliding-window rate limit across ${rows.length} rate-limited subscriber(s)`,
      suggestion: 'none',
    };
  }
  const total = backlogged.reduce((sum, r) => sum + r.waiting, 0);
  const listing = backlogged
    .map((r) => `${r.subscriberId} (pattern "${r.pattern}"): ${r.waiting} waiting`)
    .join('; ');
  return {
    name: 'rate-limited-waiting',
    status: 'warn',
    detail: `${total} rate-limited message(s) waiting across ${backlogged.length} subscriber(s): ${listing}; delivery is being paced by the sliding-window rate limit right now — these messages are held back for lack of window budget (shaping or health-probe backlog is not counted here), so their latency accrues until the window slides; distinct from throttled-messages, which grades the cumulative adaptive publish-side shed total and does not auto-clear — nothing is shed here, and this check is live, not cumulative, and self-clears as the window slides, the held messages deliver, and waiting returns to 0`,
    suggestion:
      'raise the rate limit via setRateLimit (maxMessages/perWindowMs) if the pacing is unintended, or reduce the publish rate / investigate the burst feeding the backlogged subscription(s); confirm via getStats().rateLimitedWaiting that waiting returns to 0 as the window slides',
  };
}

function checkStreamJoinKeyErrors(input: DoctorInput): HealthCheck {
  // EB-727: a dual-stream join's `on` key function
  // throwing is error-isolated — the arrival is
  // skipped and counted in the per-join
  // StreamJoinStats.keyErrors row exposed via
  // getStats().joins — but the doctor never graded
  // it and assemble never wired it, so a payload-
  // shape change breaking the key function silently
  // shrinks combined output while exportBusHealth()
  // reports healthy, with no callback to hang.
  // Distinct from stream-join-dropped (EB-695),
  // which grades late/evicted timing-and-buffer
  // drops: here the arrival never even got a key.
  // Cumulative while the join lives: any total above
  // zero warns, never fails, and does not fall back
  // when payloads heal — only leaveJoin removing the
  // row clears it. Empty/all-zero passes; absent
  // passes (old snapshot). Detail lists at most five
  // rows plus an overflow count. Read-only: join
  // window, eviction and error-isolation semantics
  // are unchanged, and joined/buffered counts are
  // not graded.
  const summary = input.streamJoinKeyErrors;
  if (summary === undefined) {
    return {
      name: 'stream-join-key-errors',
      status: 'pass',
      detail:
        'no stream-join key errors: no stream-join-key-errors summary in this snapshot (the snapshot predates EB-727)',
      suggestion: 'none',
    };
  }
  const errored = summary.rows.filter((r) => r.keyErrors > 0);
  if (summary.total === 0 || errored.length === 0) {
    return {
      name: 'stream-join-key-errors',
      status: 'pass',
      detail:
        'no stream-join key errors: 0 arrival(s) skipped because a dual-stream join key function threw across the live join(s) in this snapshot',
      suggestion: 'none',
    };
  }
  const listed = errored
    .slice(0, 5)
    .map((r) => `${r.joinId}: ${r.keyErrors} key error(s)`)
    .join('; ');
  const overflow =
    errored.length > 5 ? `; and ${errored.length - 5} more join(s) with key errors` : '';
  return {
    name: 'stream-join-key-errors',
    status: 'warn',
    detail: `${summary.total} stream-join key error(s) across ${errored.length} join(s): ${listed}${overflow}; each throw error-isolates and skips that arrival, so combined messages are silently fewer than the two input streams imply — distinct from stream-join-dropped, which grades late/evicted timing-and-buffer drops where the arrival did get a key; the count accumulates while the join lives and does not fall back when payloads heal, clearing only when leaveJoin removes the join row`,
    suggestion:
      "check the join's on key function against the current payload shape on both sides (a renamed or newly-optional field it dereferences is the usual cause) and make it total over the shapes producers actually send; confirm via getStats().joins that keyErrors stops growing — the existing count stays until the join is removed with leaveJoin",
  };
}


function checkCepKeyErrors(input: DoctorInput): HealthCheck {
  // EB-732: a CEP sequence pattern's `keyOf` throwing
  // is error-isolated — the pattern skips the message
  // wholesale and its partials do not advance — and
  // is now counted per pattern (CepStats.keyErrors
  // total, per-pattern rows via the engine's row
  // view), but the doctor never graded it and
  // assemble never wired it, so a payload-shape change
  // breaking the extractor silently shrinks sequence
  // matching, or ends it, while exportBusHealth()
  // reports healthy, with no callback to hang.
  // Distinct from stream-join-key-errors (EB-727),
  // which grades a dual-stream join's `on` key
  // function skipping one arrival: here the whole
  // pattern skips the message and no partial advances
  // toward a match. Cumulative while the pattern
  // lives: any total above zero warns, never fails,
  // and does not fall back when payloads heal — a
  // paused pattern is not observed so its count does
  // not grow, and only clearSequence removing the
  // pattern clears it. Empty/all-zero passes; absent
  // passes (old snapshot). Detail lists at most five
  // rows plus an overflow count. Read-only: CEP
  // observe, error-isolation and partial-advance
  // semantics are unchanged, and partialMatches /
  // pausedPatterns / absenceMatches are not graded.
  const summary = input.cepKeyErrors;
  if (summary === undefined) {
    return {
      name: 'cep-key-errors',
      status: 'pass',
      detail:
        'no CEP key errors: no cep-key-errors summary in this snapshot (the snapshot predates EB-732)',
      suggestion: 'none',
    };
  }
  const errored = summary.rows.filter((r) => r.keyErrors > 0);
  if (summary.total === 0 || errored.length === 0) {
    return {
      name: 'cep-key-errors',
      status: 'pass',
      detail:
        'no CEP key errors: 0 message(s) skipped because a sequence pattern keyOf threw across the live pattern(s) in this snapshot',
      suggestion: 'none',
    };
  }
  const listed = errored
    .slice(0, 5)
    .map((r) => `${r.patternId}: ${r.keyErrors} key error(s)`)
    .join('; ');
  const overflow =
    errored.length > 5 ? `; and ${errored.length - 5} more pattern(s) with key errors` : '';
  return {
    name: 'cep-key-errors',
    status: 'warn',
    detail: `${summary.total} CEP key error(s) across ${errored.length} pattern(s): ${listed}${overflow}; each throw error-isolates and the pattern skips that message wholesale — its partials do not advance — so sequence matches are silently fewer, or never complete, than the input topics imply — distinct from stream-join-key-errors, which grades a dual-stream join on key function skipping one arrival; the count accumulates while the pattern lives and does not fall back when payloads heal, a paused pattern is not observed so it does not grow, and it clears only when clearSequence removes the pattern`,
    suggestion:
      "check the pattern's keyOf against the current payload shape (a renamed or newly-optional field it dereferences is the usual cause) and make it total over the shapes producers actually send; confirm via getStats().cep.keyErrors that the count stops growing — the existing count stays until the pattern is removed with clearSequence",
  };
}

function checkCepEmitErrors(input: DoctorInput): HealthCheck {
  // EB-733: a CEP match's emission throwing is
  // error-isolated — complete() counts the match
  // first, then emits through the bus publish
  // pipeline — and is now counted per pattern
  // (CepStats.emitErrors total, per-pattern rows via
  // the engine's row view), but the doctor never
  // graded it and assemble never wired it, so a
  // publish-side rejection of the derived
  // cep.<patternId> message (admission, quota or
  // payload surface) silently drops a completed
  // match while getStats().cep.matches already
  // includes it and exportBusHealth() reports
  // healthy. Distinct from cep-key-errors (EB-732):
  // a keyOf throw keeps the message out of the
  // pattern and partials do not advance, whereas an
  // emit throw means the pattern fully matched and
  // matches was already counted, but the derived
  // message never landed on the bus. Cumulative
  // while the pattern lives: any total above zero
  // warns, never fails, and does not fall back when
  // publishing heals — only clearSequence removing
  // the pattern clears it. Empty/all-zero passes;
  // absent passes (old snapshot). Detail lists at
  // most five rows plus an overflow count.
  // Read-only: matches-first counting and
  // error-isolation are unchanged (no retry, no
  // partial rollback), and partialMatches /
  // pausedPatterns / absenceMatches are not graded.
  const summary = input.cepEmitErrors;
  if (summary === undefined) {
    return {
      name: 'cep-emit-errors',
      status: 'pass',
      detail:
        'no CEP emit errors: no cep-emit-errors summary in this snapshot (the snapshot predates EB-733)',
      suggestion: 'none',
    };
  }
  const errored = summary.rows.filter((r) => r.emitErrors > 0);
  if (summary.total === 0 || errored.length === 0) {
    return {
      name: 'cep-emit-errors',
      status: 'pass',
      detail:
        'no CEP emit errors: 0 completed match(es) whose derived cep.<patternId> publish threw across the live pattern(s) in this snapshot',
      suggestion: 'none',
    };
  }
  const listed = errored
    .slice(0, 5)
    .map((r) => `${r.patternId}: ${r.emitErrors} emit error(s)`)
    .join('; ');
  const overflow =
    errored.length > 5 ? `; and ${errored.length - 5} more pattern(s) with emit errors` : '';
  return {
    name: 'cep-emit-errors',
    status: 'warn',
    detail: `${summary.total} CEP emit error(s) across ${errored.length} pattern(s): ${listed}${overflow}; each throw error-isolates after the pattern fully matched and matches was already counted, so the derived cep.<patternId> message never landed on the bus and downstream subscribers silently miss matches that getStats().cep.matches claims — distinct from cep-key-errors, where a keyOf throw keeps the message out of the pattern and partials do not advance; the count accumulates while the pattern lives and does not fall back when publishing heals, and it clears only when clearSequence removes the pattern`,
    suggestion:
      'check why publishing the derived cep.<patternId> message is being rejected (admission, quota or payload surface) and fix that rejection; confirm via getStats().cep.emitErrors that the count stops growing — the existing count stays until the pattern is removed with clearSequence',
  };
}

function checkStreamJoinEmitErrors(input: DoctorInput): HealthCheck {
  // EB-735: a dual-stream join's derived-message
  // emission throwing is error-isolated — emitJoined
  // counts joined first, then emits through the bus
  // publish pipeline — and is now counted per join
  // (StreamJoinStats.emitErrors via getStats().joins),
  // but the doctor never graded it and assemble never
  // wired it, so a publish-side rejection of the
  // derived outputTopic message (admission, quota or
  // payload surface) silently drops a paired combined
  // message while joined already includes it and
  // exportBusHealth() reports healthy. Distinct from
  // stream-join-key-errors (EB-727): a key-function
  // throw skips the arrival before it enters the join
  // and joined is not counted, whereas an emit throw
  // means the pair matched and joined was already
  // counted, but the derived message never landed on
  // the bus. Cumulative while the join lives: any
  // total above zero warns, never fails, and does not
  // fall back when publishing heals — only leaveJoin
  // removing the join row clears it. Empty/all-zero
  // passes; absent passes (old snapshot). Detail
  // lists at most five rows plus an overflow count.
  // Read-only: joined-first counting and
  // error-isolation are unchanged (no retry, no
  // buffer rollback), and joined / bufferedLeft /
  // bufferedRight are not graded.
  const summary = input.streamJoinEmitErrors;
  if (summary === undefined) {
    return {
      name: 'stream-join-emit-errors',
      status: 'pass',
      detail:
        'no stream-join emit errors: no stream-join-emit-errors summary in this snapshot (the snapshot predates EB-735)',
      suggestion: 'none',
    };
  }
  const errored = summary.rows.filter((r) => r.emitErrors > 0);
  if (summary.total === 0 || errored.length === 0) {
    return {
      name: 'stream-join-emit-errors',
      status: 'pass',
      detail:
        'no stream-join emit errors: 0 paired join(s) whose derived outputTopic publish threw across the live join(s) in this snapshot',
      suggestion: 'none',
    };
  }
  const listed = errored
    .slice(0, 5)
    .map((r) => `${r.joinId}: ${r.emitErrors} emit error(s)`)
    .join('; ');
  const overflow =
    errored.length > 5 ? `; and ${errored.length - 5} more join(s) with emit errors` : '';
  return {
    name: 'stream-join-emit-errors',
    status: 'warn',
    detail: `${summary.total} stream-join emit error(s) across ${errored.length} join(s): ${listed}${overflow}; each throw error-isolates after the pair already matched and joined was already counted, so the derived message never landed on the bus and downstream subscribers silently miss combined messages that getStats().joins joined counts claim — distinct from stream-join-key-errors, where a key function throw skips the arrival before it enters the join and joined is not counted; the count accumulates while the join lives and does not fall back when publishing heals, and it clears only when leaveJoin removes the join row`,
    suggestion:
      'check why publishing the derived message to the join outputTopic is being rejected (admission, quota or payload surface) and fix that rejection; confirm via getStats().joins that emitErrors stops growing — the existing count stays until the join is removed with leaveJoin',
  };
}

function checkCasMismatches(input: DoctorInput): HealthCheck {
  // EB-738: publishCompareAndSet compare failures are
  // counted per topic (TopicStats.casMismatches, summed
  // into BusStats.casMismatches), but the doctor never
  // graded them and assemble never wired them, so a
  // writer repeatedly CAS-failing on a stale expected
  // version (optimistic-concurrency contention or a
  // desynchronised state writer) left exportBusHealth()
  // reporting healthy. Each mismatch rejects the whole
  // publish: no seq consumed, nothing in the durable
  // log, nothing delivered. Distinct from
  // dedup-dropped / idempotentHits, where a duplicate
  // is suppressed but the first copy was already
  // delivered — here the conditional write itself was
  // refused and never landed on the bus. Cumulative
  // and non-decreasing: any total above zero warns,
  // never fails, and does not fall back when writers
  // resynchronise. Empty/all-zero passes; absent
  // passes (old snapshot). Detail lists at most five
  // rows plus an overflow count. Read-only: the
  // compare/reject semantics and the counting point
  // are unchanged, and idempotentHits /
  // duplicateMessages are not graded here.
  const summary = input.casMismatches;
  if (summary === undefined) {
    return {
      name: 'cas-mismatches',
      status: 'pass',
      detail:
        'no CAS mismatches: no cas-mismatches summary in this snapshot (the snapshot predates EB-738)',
      suggestion: 'none',
    };
  }
  const mismatched = summary.rows.filter((r) => r.casMismatches > 0);
  if (summary.total === 0 || mismatched.length === 0) {
    return {
      name: 'cas-mismatches',
      status: 'pass',
      detail:
        'no CAS mismatches: 0 conditional publish(es) rejected for a stale expected version/value across the topic(s) in this snapshot',
      suggestion: 'none',
    };
  }
  const listed = mismatched
    .slice(0, 5)
    .map((r) => `${r.topic}: ${r.casMismatches} CAS mismatch(es)`)
    .join('; ');
  const overflow =
    mismatched.length > 5 ? `; and ${mismatched.length - 5} more topic(s) with CAS mismatches` : '';
  return {
    name: 'cas-mismatches',
    status: 'warn',
    detail: `${summary.total} CAS mismatch(es) across ${mismatched.length} topic(s): ${listed}${overflow}; each mismatch means a publishCompareAndSet conditional write was rejected because the writer's expected version/value no longer matched the stored row, so that publish never landed on the bus (no seq consumed, nothing delivered) — distinct from dedup-dropped/idempotentHits, where a duplicate is suppressed but the first copy was already delivered; the count is cumulative and does not fall back when writers resynchronise`,
    suggestion:
      'check for stale writers holding an old expected version: re-read the current row/version (compare expectedVersion against actualVersion on the cas-mismatch rejection) before retrying the conditional write; confirm via getStats().casMismatches that the count stops growing — the existing cumulative count does not fall back',
  };
}

/**
 * Folds one read-only `DoctorInput` snapshot into a graded health
 * report. Pure: no bus state is read or written here — the caller
 * supplies the snapshot.
 */
export function diagnoseBusHealth(input: DoctorInput, options?: DoctorOptions): BusHealthReport {
  const opts = {
    slowSubscriberP99Ms: options?.slowSubscriberP99Ms ?? DEFAULT_SLOW_SUBSCRIBER_P99_MS,
    lagWatermarkDefaultMs: options?.lagWatermarkDefaultMs ?? DEFAULT_LAG_WATERMARK_MS,
    outboxLagWarnMs: options?.outboxLagWarnMs ?? DEFAULT_OUTBOX_LAG_WARN_MS,
  };
  const checks: HealthCheck[] = [
    checkSlowSubscribers(input, opts),
    checkSubscriberLag(input, opts),
    checkDeadLetterBacklog(input),
    checkConsumerGroupLag(input),
    checkTopicAliases(input),
    checkNamespaces(input),
    checkTenantQuotas(input),
    checkCircuitBreakers(input),
    checkPausedTopics(input),
    checkMaintenance(input),
    checkSubscriberDeliveryPauses(input),
    checkDeliveryWindowOverlong(input),
    checkConnectivity(input),
    checkDurableLog(input),
    checkPersistenceWriteErrors(input),
    checkOtlpExportFailures(input),
    checkOpsAlertFailures(input),
    checkSignatureFailures(input),
    checkMigrationFailures(input),
    checkDecryptFailures(input),
    checkRebalanceListenerErrors(input),
    checkAuthzDenied(input),
    checkTransformErrors(input),
    checkProjectErrors(input),
    checkLineageCycleRejections(input),
    checkSequenceGaps(input),
    checkSubscriberOversizeDropped(input),
    checkAutoReplayExhausted(input),
    checkDlqExpired(input),
    checkPressureShed(input),
    checkCausalBufferDropped(input),
    checkBarrierOverflowed(input),
    checkDedupDropped(input),
    checkBackpressureRejected(input),
    checkHotKeyShed(input),
    checkMissedDeadline(input),
    checkDelayedCapacityRejected(input),
    checkMirrorConflicts(input),
    checkSchemaDrift(input),
    checkGlobalRateLimited(input),
    checkPublishRateLimited(input),
    checkSubscriptionExpiry(input),
    checkUnregisteredTopicPublishes(input),
    checkAliasRetired(input),
    checkLateMessages(input),
    checkStreamJoinDropped(input),
    checkSubscriberQueueDropped(input),
    checkTtlExpiredMessages(input),
    checkCausalRegressedMessages(input),
    checkBarrierDropped(input),
    checkDeprecatedSchemaPublishes(input),
    checkDeadLetteredMessages(input),
    checkTopicRateLimited(input),
    checkThrottledMessages(input),
    checkLagSloBreaches(input),
    checkSloMisses(input),
    checkPausedGroups(input),
    checkShadowDroppedMessages(input),
    checkPayloadRejectedBytes(input),
    checkCreditExhaustedSubscribers(input),
    checkOutboxRelayLag(input, opts),
    checkAdmissionWebhookDenials(input),
    checkPartitionCoverage(input),
    checkRpcTimeouts(input),
    checkDormantRecurringJobs(input),
    checkSlowHandlerInvocations(input),
    checkReplayFailures(input),
    checkLagForecastAlerts(input),
    checkInflightSaturation(input),
    checkTopicSubscriberLimitSaturation(input),
    checkAckLatencySlo(input),
    checkAckTimeouts(input),
    checkSlowAdmission(input),
    checkDelayedScheduleSkew(input),
    checkStateStoreEvictedKeys(input),
    checkReplayThrottledSubscribers(input),
    checkBlockedSubscribers(input),
    checkRateLimitedWaiting(input),
    checkStreamJoinKeyErrors(input),
    checkCepKeyErrors(input),
    checkCepEmitErrors(input),
    checkStreamJoinEmitErrors(input),
    checkCasMismatches(input),
  ];
  const status: HealthStatus = checks.some((c) => c.status === 'fail')
    ? 'critical'
    : checks.some((c) => c.status === 'warn')
      ? 'degraded'
      : 'healthy';
  return { status, at: input.at, checks };
}
