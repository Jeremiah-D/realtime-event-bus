/**
 * Declarative bus configuration snapshots (EB-91).
 *
 * Operators need configuration as data: capture everything that shapes how
 * the bus admits, routes and delivers traffic, diff it, apply a desired
 * state, and notice when the runtime drifted away from the last applied
 * state. This module holds the snapshot schema and the pure
 * diff/validate/compare logic; the `EventBus` methods
 * (`exportBusConfig` / `applyConfig` / `detectConfigDrift` in `bus.ts`)
 * do the actual reading and writing because they need the bus's private
 * rule tables.
 *
 * What a snapshot covers (exactly the operator surface named by EB-91):
 * - global: ACL rules, namespace registrations, tenant namespace
 *   quota rules (`namespaceQuotas`, EB-726), per-key delayed-delivery
 *   priority rules (`delayedKeyPriorities`, EB-730), per-publisher
 *   rate limits, durable-log retention (`durableLogMaxAgeMs`);
 * - per topic pattern: TTL, retained-message rule, publish rate limit,
 *   max subscribers, allowed lateness, compression rule, signing-key
 *   *metadata* (key ids + grace window — never key material), topic
 *   alias, topic route, partition count, publish sampling rate
 *   (`sampleRate`, EB-657), admission dead-letter rule
 *   (`admissionDlq`, EB-659), per-topic message/payload byte caps
 *   (`maxMessageBytes` / `maxPayloadBytes`, EB-660), retained-snapshot
 *   freshness bound (`retainedTtlMs`, EB-661), per-key publish rate
 *   limit (`keyRateLimit`, EB-666), watermark idle-advancement rule
 *   (`watermarkIdleMs`, EB-667), sensitive-field redaction rule
 *   (`redactionFields`, EB-670), in-memory lookback retention rule
 *   (`lookback`, EB-671), per-key TTL rule for keyed-compacted
 *   durable logs (`keyTtlMs`, EB-673), payload-size histogram rule
 *   (`payloadHistogram`, EB-674), delayed-delivery topic priority
 *   rule (`delayedTopicPriority`, EB-676), per-topic durable-log
 *   age-retention override (`topicDurableLogMaxAgeMs`, EB-678),
 *   per-topic publish circuit breaker rule (`publishCircuitBreaker`,
 *   EB-725), per-topic delayed-delivery capacity budget
 *   (`topicDelayedCapacity`, EB-728), per-topic durable-log
   retained-entry override (`topicDurableLogMaxEntries`, EB-731),
 *   per-topic durable-log publish-dedup journal override
 *   (`topicDurableLogPublishDedupMaxEntries`, EB-734), per-topic
 *   durable-log key-compaction switch override
 *   (`topicDurableLogKeyCompaction`, EB-736), per-topic
 *   durable-log segment-rotation trigger override
 *   (`topicDurableLogSegmentRotation`, EB-737), per-topic
 *   durable-log S3 readback-cache bounds override
 *   (`topicDurableLogReadbackCache`, EB-739), per-topic
 *   durable-log S3 offload local-retain segment-count override
 *   (`topicDurableLogRetainLocalSegments`, EB-740).
 *   The bus-level
 *   default byte caps are a separate layer and are not snapshotted.
 *
 * Deliberately NOT covered: schema validators and route predicates are
 * functions and cannot be serialized — a snapshot round-trips data, never
 * code. Per-subscriber runtime state (queues, health, offsets) is
 * operational state, not configuration.
 *
 * Security invariant: `exportBusConfig` never includes key material. The
 * signing-key section carries only `{ keyIds, graceMs }`, and
 * `applyConfig` refuses to *change* signing keys from a snapshot
 * (fail-closed `ConfigApplyError`): keys are restored with
 * `setTopicSigningKey`, which takes the actual secrets. The same
 * fail-closed rule applies to compression dictionaries (referenced by id
 * only) and routes carrying a predicate.
 */

import type { AclRule } from './bus.ts';
import { validateNamespacePrefix } from './namespace.ts';

/** Snapshot format version. Bumped only for breaking schema changes. */
export const BUS_CONFIG_SNAPSHOT_VERSION = 1;

/** Per-topic publish rate-limit rule, as stored by `setTopicRateLimit`. */
export interface TopicRateLimitConfig {
  messagesPerSec: number;
  burst: number;
}

/** Per-topic compression rule metadata (see `setTopicCompression`). */
export interface TopicCompressionConfig {
  thresholdBytes: number;
  level: number;
  /**
   * SHA-256 id of the preset deflate dictionary, when the rule uses one.
   * The dictionary *bytes* are never exported — only the id, so drift
   * detection can tell a dictionary change apart from a threshold change.
   */
  dictionaryId?: string;
}

/**
 * Signing-key *metadata* for a topic pattern. The secret bytes are never
 * part of a snapshot — this is an inventory list, not a backup.
 */
export interface TopicSigningKeyConfig {
  keyIds: string[];
  graceMs: number;
}

/** Topic alias rule, as stored by `setTopicAlias`. */
export interface TopicAliasConfig {
  newTopic: string;
  /** Absolute bus-clock expiry, when the alias was registered with a TTL. */
  expiresAt?: number;
}

/** Topic route rule (predicate-bearing routes are never exported). */
export interface TopicRouteConfig {
  dst: string;
}

/**
 * Admission dead-letter rule, as stored by `setTopicDeadLetterTopic`
 * (EB-139): rejected publishes' diagnostic records fan out to
 * `dlqTopic`, optionally with an independent per-record retention.
 * Pure data — no function, no secret — so it round-trips in a snapshot
 * (EB-659).
 */
export interface TopicAdmissionDlqConfig {
  dlqTopic: string;
  /** Independent DLQ-record retention, when the rule was set with one. */
  retentionMs?: number;
}

/**
 * In-memory lookback retention rule, as stored by `setTopicLookback`
 * (EB-176): the ring-buffer bounds a late-joining subscriber replays
 * from. Pure data — the bounds only, never the buffered messages
 * themselves (runtime state) — so it round-trips in a snapshot
 * (EB-671). At least one bound is present.
 */
export interface TopicLookbackConfig {
  /** Maximum messages retained per concrete topic (positive integer). */
  lookbackCount?: number;
  /** Maximum retained-message age in milliseconds (positive finite). */
  lookbackMs?: number;
}

/**
 * Payload-size histogram rule, as stored by
 * `setTopicPayloadHistogram` (EB-143): the bucket boundaries admitted
 * publishes' payload sizes are sampled into. Pure data — the
 * boundaries only, never the accumulated counts (runtime state) — so
 * it round-trips in a snapshot (EB-674).
 */
export interface TopicPayloadHistogramConfig {
  /** Strictly increasing positive finite bucket boundaries (bytes). */
  buckets: number[];
}

/**
 * Per-topic publish circuit breaker rule, as stored by
 * `setPublishCircuitBreaker` (EB-116): the trip threshold and the
 * half-open probe interval. Pure data — both thresholds only, never
 * the live gate state or counters — so it round-trips in a snapshot
 * (EB-725). Both fields are required in a snapshot: the setter's
 * defaults (5 / 1000) are materialized at export time, so a snapshot
 * always states the exact thresholds it restores.
 */
export interface TopicPublishCircuitBreakerConfig {
  /** Consecutive all-degraded/shedding publishes that trip the breaker (positive integer). */
  consecutiveShedPublishes: number;
  /** Milliseconds an open breaker waits before admitting a half-open probe (positive finite). */
  halfOpenProbeIntervalMs: number;
}

/**
 * Per-topic durable-log segment-rotation triggers, as stored by
 * `setTopicDurableLogSegmentRotation` (EB-615): the entry-count
 * and/or segment-age triggers that close one concrete topic's live
 * segment. Pure data — the triggers only, never the sealed-segment
 * list or segment-chain state — so it round-trips in a snapshot
 * (EB-737). At least one trigger is present; an absent trigger is
 * not inherited from the bus-global triggers on apply.
 */
export interface TopicDurableLogSegmentRotationConfig {
  /** Live-segment entry budget that seals the segment (positive integer). */
  maxEntriesPerSegment?: number;
  /** Live-segment age budget in milliseconds that seals it (positive finite). */
  maxSegmentAgeMs?: number;
}

/**
 * Per-topic durable-log S3 readback-cache bounds, as stored by
 * `setTopicDurableLogReadbackCache` (EB-617): how many
 * remotely-pulled segments and how many downloaded bytes the
 * local LRU cache may hold for one concrete topic. Pure data —
 * the bounds only, never the cached-segment list or LRU state —
 * so it round-trips in a snapshot (EB-739). Both bounds are
 * required: the setter stores the merged full bounds, so a
 * snapshot always states the exact pair it restores, and a `0`
 * bound (that topic's cache disabled) is written out, never
 * omitted.
 */
export interface TopicDurableLogReadbackCacheConfig {
  /** Max cached segments for the topic (non-negative integer; 0 disables). */
  readbackCacheMaxSegments: number;
  /** Max downloaded bytes held for the topic (non-negative integer; 0 disables). */
  readbackCacheMaxBytes: number;
}

/**
 * The declarative rule set for one topic pattern. Every field is
 * optional — absent means "no rule of this kind".
 */
export interface TopicRuleConfig {
  ttlMs?: number;
  retained?: boolean;
  rateLimit?: TopicRateLimitConfig;
  maxSubscribers?: number;
  allowedLatenessMs?: number;
  compression?: TopicCompressionConfig;
  signingKeys?: TopicSigningKeyConfig;
  alias?: TopicAliasConfig;
  route?: TopicRouteConfig;
  partitions?: number;
  /**
   * Publish-side adaptive sampling drop rate in `[0, 1]`, as stored by
   * `setTopicSampleRate` (EB-657). Absent means no sampling rule.
   */
  sampleRate?: number;
  /**
   * Admission dead-letter rule (EB-659), as stored by
   * `setTopicDeadLetterTopic`. Absent means no admission DLQ routing.
   */
  admissionDlq?: TopicAdmissionDlqConfig;
  /**
   * Per-topic message-size cap in bytes (EB-660), as stored by
   * `setTopicMaxMessageBytes`. Absent means no per-topic cap; the
   * bus-level default cap is not part of a snapshot.
   */
  maxMessageBytes?: number;
  /**
   * Per-topic payload-size cap in bytes (EB-660), as stored by
   * `setTopicMaxPayloadBytes`. Absent means no per-topic cap; the
   * bus-level default cap is not part of a snapshot.
   */
  maxPayloadBytes?: number;
  /**
   * Retained-snapshot freshness bound in milliseconds (EB-661), as
   * stored by `setTopicRetainedTtl`. Absent means no freshness bound;
   * `0` is a real rule (store-then-immediately-expire) and must
   * round-trip, so export/apply distinguish it from absence.
   */
  retainedTtlMs?: number;
  /**
   * Per-(topic, key) publish rate limit (EB-666), as stored by
   * `setKeyRateLimit`. Pure data (`{ messagesPerSec, burst }` with the
   * burst default already filled in), so it round-trips exactly.
   * Absent means no per-key limit; the per-topic `rateLimit` is a
   * separate gate and may coexist on the same pattern.
   */
  keyRateLimit?: TopicRateLimitConfig;
  /**
   * Watermark idle-advancement timeout in milliseconds (EB-667), as
   * stored by `setTopicWatermarkIdle`: a quiet event-time source
   * advances its watermark after this much silence. Pure data (a
   * positive finite number), so it round-trips exactly. Absent means
   * no idle advancement; the sibling event-time rule
   * `allowedLatenessMs` is a separate setting and may coexist on the
   * same pattern.
   */
  watermarkIdleMs?: number;
  /**
   * Sensitive-field redaction rule (EB-670), as stored by
   * `setTopicRedaction`: the dot-separated payload field paths whose
   * values are replaced with `"***"` at admission. Pure data (the
   * path list only — never any masked value), so it round-trips
   * exactly. Absent means no redaction rule; an empty list is a real
   * registered rule that masks nothing and must round-trip, so
   * export/apply distinguish it from absence.
   */
  redactionFields?: string[];
  /**
   * In-memory lookback retention rule (EB-671), as stored by
   * `setTopicLookback`: the count/age bounds of the per-topic ring
   * buffer a late-joining subscriber replays from. Only the bounds
   * travel — the buffered messages are runtime state, not
   * configuration. Absent means no lookback rule; only the bounds
   * actually set are written out.
   */
  lookback?: TopicLookbackConfig;
  /**
   * Per-key TTL rule (EB-673), as stored by `setTopicKeyTtl`: in a
   * keyed-compacted durable log, a key whose latest record is older
   * than this many milliseconds is evicted at compact time and
   * skipped by replay. Pure data (a positive finite number), so it
   * round-trips exactly; the already-evicted keys and their
   * tombstones are log state, not configuration, and never travel.
   * Absent means no per-key TTL. Applying a rule requires the target
   * bus to have a durable log with keyed compaction — without one
   * the setter throws and the apply rolls back (fail-closed) rather
   * than silently dropping the rule.
   */
  keyTtlMs?: number;
  /**
   * Payload-size histogram rule (EB-674), as stored by
   * `setTopicPayloadHistogram`: admitted publishes' payload sizes
   * (JSON UTF-8 bytes) are sampled into cumulative buckets at these
   * boundaries, feeding the per-topic and bus-wide histograms. Pure
   * data (a non-empty, strictly increasing list of positive finite
   * boundaries), so it round-trips exactly; the accumulated counts
   * are runtime state, not configuration, and never travel. Absent
   * means no histogram sampling. Re-applying the same boundaries is
   * a diff no-op, so live counts are never reset by a restore that
   * changes nothing.
   */
  payloadHistogram?: TopicPayloadHistogramConfig;
  /**
   * Delayed-delivery topic priority rule (EB-676), as stored by
   * `setDelayedTopicPriority`: when one sweep pass finds several
   * delayed schedules due at once, higher-priority topics fan out
   * first, so a burst of low-priority delayed traffic cannot starve
   * a high-priority topic due in the same pass. Pure data (any
   * finite number — negative and fractional values are legal), so
   * it round-trips exactly; the pending schedules themselves are
   * runtime state, not configuration, and never travel. Absent
   * means no rule (the topic resolves to priority 0, or to a
   * matching wildcard rule); a registered `0` is a real rule — an
   * exact-topic `0` still wins over a wildcard rule — and must
   * round-trip distinct from absence, hence the `!== undefined`
   * tests in export/apply. The key-level form
   * (`setDelayedPriorityByKey`, EB-253) is a separate rule table
   * and travels as the top-level `delayedKeyPriorities` list
   * (EB-730), not nested here — cross-pattern registration order
   * decides which wildcard rule wins, and a per-pattern record
   * could not carry it.
   */
  delayedTopicPriority?: number;
  /**
   * Per-topic durable-log age-retention override (EB-678), as stored
   * by `setTopicDurableLogMaxAgeMs`: this concrete topic's own
   * retention bound in milliseconds, pinned so later moves of the
   * bus-global `durableLogMaxAgeMs` do not move it. The field name
   * deliberately differs from the global snapshot field so the two
   * layers never collide in a diff path. Pure data (a positive
   * finite number), so it round-trips exactly; the already-evicted
   * history is log state, not configuration, and never travels.
   * Absent means no override — the topic follows the live global
   * bound. Applying an override (or clearing one) requires the
   * target bus to have a durable log — without one the setter
   * throws and the apply rolls back (fail-closed) rather than
   * silently dropping the pin. The retained-entry dimension
   * travels as `topicDurableLogMaxEntries` below (EB-731), the
   * publish-dedup journal dimension as
   * `topicDurableLogPublishDedupMaxEntries` (EB-734), and the
   * key-compaction switch dimension as
   * `topicDurableLogKeyCompaction` (EB-736), and the
   * segment-rotation trigger dimension as
   * `topicDurableLogSegmentRotation` (EB-737), and the
   * readback-cache bounds dimension as
   * `topicDurableLogReadbackCache` (EB-739), and the
   * local-retain segment-count dimension as
   * `topicDurableLogRetainLocalSegments` (EB-740); the other
   * per-topic durable-log dimension (byte bound) is a
   * separate rule table and is not snapshotted here.
   */
  topicDurableLogMaxAgeMs?: number;
  /**
   * Per-topic publish circuit breaker rule (EB-725), as stored by
   * `setPublishCircuitBreaker`: the trip threshold and half-open
   * probe interval, with the setter's defaults already materialized
   * (both fields always present). Only explicitly armed rules
   * travel — a record materialized on demand from the bus-level
   * default (`setDefaultPublishCircuitBreaker`, EB-533) is not an
   * explicit rule and is never exported, and the bus-level default
   * itself is not part of a snapshot. The live gate state
   * (closed/open/half-open) and counters are runtime state, not
   * configuration, and never travel: applying new thresholds to an
   * already-armed breaker revises them in place, so an open breaker
   * stays open with its counters intact. Absent means no explicit
   * breaker rule for this topic.
   */
  publishCircuitBreaker?: TopicPublishCircuitBreakerConfig;
  /**
   * Per-topic delayed-delivery capacity budget (EB-728), as stored
   * by `setTopicDelayedCapacity`: the maximum number of pending
   * `publishDelayed` schedules this concrete topic may hold. Pure
   * data (a non-negative integer), so it round-trips exactly; the
   * pending schedules themselves and the rejection counters are
   * runtime state, not configuration, and never travel. Absent
   * means no budget (unlimited); a registered `0` refuses every
   * new schedule and is a real rule that must round-trip distinct
   * from absence, hence the `!== undefined` tests in export/apply.
   * Applying a tighter budget never evicts schedules already
   * pending — they drain naturally (setter semantics). The
   * bus-wide budget (`setDelayedCapacity`, EB-384, restorable from
   * its construction option) is a separate layer and is not
   * snapshotted here; the per-key budget travels as
   * `keyDelayedCapacity` below (EB-729).
   */
  topicDelayedCapacity?: number;
  /**
   * Per-key delayed-delivery capacity budgets (EB-729), as stored
   * by `setKeyDelayedCapacity`: message key -> maximum number of
   * pending `publishDelayed` schedules that (this concrete topic,
   * key) pair may hold. Pure data (non-negative integers), so it
   * round-trips exactly; the pending schedules themselves and the
   * rejection counters are runtime state, not configuration, and
   * never travel. Absent means no per-key budget for this topic
   * (every key unlimited); a registered `0` refuses every new
   * schedule for that key and is a real rule that must round-trip
   * distinct from the key's absence, hence the `!== undefined`
   * tests in export/apply. An empty record is never written by
   * export (the live table drops a topic's entry when its last key
   * clears) and is rejected on apply so it cannot pose as a rule.
   * Applying a tighter budget never evicts schedules already
   * pending — they drain naturally (setter semantics).
   */
  keyDelayedCapacity?: Record<string, number>;
  /**
   * Per-topic durable-log retained-entry override (EB-731), as
   * stored by `setTopicDurableLogMaxEntriesPerTopic`: this concrete
   * topic's own retained-entry bound, pinned so later moves of the
   * bus-global entry bound (`setDurableLogMaxEntriesPerTopic`,
   * EB-322) do not move it. The field name deliberately drops the
   * `PerTopic` suffix of the global bound so the two layers never
   * collide in a diff path. Pure data (a positive integer), so it
   * round-trips exactly; the already-evicted history is log state,
   * not configuration, and never travels, and applying a tighter
   * bound does not force an immediate compact (the next
   * append-triggered compact enforces it — setter semantics).
   * Absent means no override — the topic follows the live global
   * bound. Applying an override (or clearing one) requires the
   * target bus to have a durable log — without one the setter
   * throws and the apply rolls back (fail-closed) rather than
   * silently dropping the pin. The bus-wide entry bound itself is
   * a separate layer (restorable from its construction option)
   * and is not snapshotted here; the publish-dedup journal
   * dimension travels as `topicDurableLogPublishDedupMaxEntries` below
   * (EB-734), the key-compaction switch dimension as
   * `topicDurableLogKeyCompaction` (EB-736), and the
   * segment-rotation trigger dimension as
   * `topicDurableLogSegmentRotation` (EB-737), and the
   * readback-cache bounds dimension as
   * `topicDurableLogReadbackCache` (EB-739), and the
   * local-retain segment-count dimension as
   * `topicDurableLogRetainLocalSegments` (EB-740), and the
   * other per-topic durable-log dimension (byte bound) is a
   * separate rule table and is not snapshotted here either.
   */
  topicDurableLogMaxEntries?: number;
  /**
   * Per-topic durable-log publish-dedup journal override
   * (EB-734), as stored by
   * `setTopicDurableLogPublishDedupMaxEntries`: this concrete
   * topic's own retained-claim bound in the shared publish-dedup
   * journal, pinned so later moves of the bus-global journal
   * bound (`setDurableLogPublishDedupMaxEntries`, EB-328) do not
   * move it. Pure data (a positive integer), so it round-trips
   * exactly; the already-trimmed claims are journal state, not
   * configuration, and never travel, and applying a tighter
   * bound does not force an immediate journal rewrite (the next
   * claim-triggered trim enforces it — setter semantics).
   * Absent means no override — the topic follows the live
   * global bound. Applying an override (or clearing one)
   * requires the target bus to have a durable log — without one
   * the setter throws and the apply rolls back (fail-closed)
   * rather than silently dropping the pin. The bus-wide journal
   * bound itself is a separate layer (restorable from its
   * construction option) and is not snapshotted here; the
   * key-compaction switch dimension travels as
   * `topicDurableLogKeyCompaction` below (EB-736) and the
   * segment-rotation trigger dimension as
   * `topicDurableLogSegmentRotation` (EB-737), and the
   * readback-cache bounds dimension as
   * `topicDurableLogReadbackCache` (EB-739), and the
   * local-retain segment-count dimension as
   * `topicDurableLogRetainLocalSegments` (EB-740), and the
   * other per-topic durable-log dimension (byte bound) is a
   * separate rule table and is not snapshotted here either.
   */
  topicDurableLogPublishDedupMaxEntries?: number;
  /**
   * Per-topic durable-log key-compaction switch override
   * (EB-736), as stored by `setTopicDurableLogKeyCompaction`:
   * this concrete topic's own keyed-compaction switch, pinned so
   * later moves of the bus-global switch
   * (`setDurableLogKeyCompaction`, EB-364) do not move it. Pure
   * data (a boolean), so it round-trips exactly; the compacted
   * records and key index are log state, not configuration, and
   * never travel, and applying a switch does not re-seal
   * segments (the read view flips at once — setter semantics).
   * Absent means no override — the topic follows the live
   * global switch; a registered `false` is a real pin (full
   * history even while the global switch is on) and must
   * round-trip distinct from absence, hence the
   * `!== undefined` tests in export/apply. Applying an override
   * (or clearing one) requires the target bus to have a durable
   * log — without one the setter throws and the apply rolls
   * back (fail-closed) rather than silently dropping the pin.
   * The bus-wide switch itself is a separate layer (restorable
   * from its construction option) and is not snapshotted here;
   * the segment-rotation trigger dimension travels as
   * `topicDurableLogSegmentRotation` below (EB-737) and the
   * readback-cache bounds dimension as
   * `topicDurableLogReadbackCache` (EB-739), and the
   * local-retain segment-count dimension as
   * `topicDurableLogRetainLocalSegments` (EB-740), and the
   * other per-topic durable-log dimension (byte bound) is a
   * separate rule table and is not snapshotted here either.
   */
  topicDurableLogKeyCompaction?: boolean;
  /**
   * Per-topic durable-log segment-rotation trigger override
   * (EB-737), as stored by `setTopicDurableLogSegmentRotation`:
   * this concrete topic's own segment-sealing triggers (a hot
   * topic cutting small segments while a cold one keeps large
   * ones). Pure data (at least one of a positive-integer entry
   * budget and a positive-finite age budget), so it round-trips
   * exactly; the sealed-segment list, segment-chain state, and
   * the in-flight segment's counted entries are log state, not
   * configuration, and never travel, and applying new triggers
   * does not recount or immediately rotate the live segment
   * (setter semantics). Absent means no override — the topic
   * follows the live global triggers; a trigger absent from a
   * present override is a real absence and must not be inherited
   * from the target bus's global triggers on apply (the setter
   * is patch-merge, so apply installs exactly — see the apply
   * case). Applying an override (or clearing one) requires the
   * target bus to have a durable log — without one the setter
   * throws and the apply rolls back (fail-closed) rather than
   * silently dropping the pin. On a target bus with no global
   * rotation yet, installing the override enables rotation with
   * those triggers as the new global triggers (the setter's
   * EB-566 enable semantics, pinned by tests). The bus-wide
   * triggers themselves are a separate layer (restorable from
   * their construction option) and are not snapshotted here;
   * the readback-cache bounds dimension travels as
   * `topicDurableLogReadbackCache` below (EB-739) and the
   * local-retain segment-count dimension as
   * `topicDurableLogRetainLocalSegments` (EB-740), and the
   * other per-topic durable-log dimension (byte bound) is a
   * separate rule table and is not snapshotted here either.
   */
  topicDurableLogSegmentRotation?: TopicDurableLogSegmentRotationConfig;
  /**
   * Per-topic durable-log S3 readback-cache bounds override
   * (EB-739), as stored by `setTopicDurableLogReadbackCache`:
   * this concrete topic's own remote-segment cache bounds (a
   * hot topic holding a large cache while a cold one disables
   * caching entirely). Pure data (both bounds non-negative
   * integers — the merged full pair the setter stores), so it
   * round-trips exactly; the cached-segment list and LRU state
   * are cache state, not configuration, and never travel, and
   * applying tighter bounds prunes that topic's cache at once
   * (setter semantics). Absent means no override — the topic
   * follows the live global bounds; a `0` bound is a real
   * override (cache disabled for that topic) and must
   * round-trip distinct from absence, hence the
   * `!== undefined` tests in export/apply. Applying an
   * override (or clearing one) requires the target bus to
   * have a durable log with segment offload installed —
   * without either the setter throws and the apply rolls back
   * (fail-closed) rather than silently dropping the pin. The
   * bus-wide bounds themselves are a separate layer
   * (restorable from their construction option) and are not
   * snapshotted here; the local-retain segment-count
   * dimension travels as
   * `topicDurableLogRetainLocalSegments` below (EB-740), and
   * the other per-topic durable-log dimensions (byte bound
   * and the segment-offload channel override, which carries
   * an S3 client function) are separate rule tables and are
   * not snapshotted here either.
   */
  topicDurableLogReadbackCache?: TopicDurableLogReadbackCacheConfig;
  /**
   * Per-topic durable-log S3 offload local-retain segment-count
   * override (EB-740), as stored by
   * `setTopicDurableLogRetainLocalSegments`: how many newest
   * archived segments of this concrete topic stay local after
   * upload (a compliance topic keeping every local copy while a
   * cold one keeps none and reads back remotely). Pure data, so
   * it round-trips exactly; the uploaded-segment list and
   * manifest state are log state, not configuration, and never
   * travel, and applying a tighter count trims that topic's
   * local segments at once (setter semantics). Three states are
   * distinct: absent means no override — the topic follows the
   * live global count; `0` is a real override (keep nothing
   * local); and `null` encodes the `Infinity` full-retention
   * pin, since JSON has no `Infinity` (the same encoding the
   * audit detail uses) — hence the `!== undefined` tests in
   * export/apply so `0` and `null` never collapse into absence.
   * Applying an override (or clearing one) requires the target
   * bus to have a durable log with segment offload installed —
   * without either the setter throws and the apply rolls back
   * (fail-closed) rather than silently dropping the pin. The
   * bus-wide count itself is a separate layer (restorable from
   * its construction option) and is not snapshotted here; the
   * other per-topic durable-log dimensions (byte bound and the
   * segment-offload channel override, which carries an S3
   * client function) are separate rule tables and are not
   * snapshotted here either.
   */
  topicDurableLogRetainLocalSegments?: number | null;
}

/** Namespace registration, as stored by `createNamespace`. */
export interface NamespaceConfig {
  allowPublish: boolean;
  allowSubscribe: boolean;
}

/**
 * Tenant namespace quota rule, as stored by `setNamespaceQuota`
 * (EB-162): a per-tenant publish budget over a sliding window, keyed
 * by `(namespace, pattern)`. Pure data — the limits/thresholds only,
 * never the accumulated usage, buckets, or shed/warning counters — so
 * it round-trips in a snapshot (EB-726). At least one of
 * `messageLimit` / `byteLimit` / `softMessages` / `softBytes` is
 * present (the setter's requirement); `windowMs` is always present
 * because export materializes the setter's 60000 default, so a
 * snapshot always states the exact window it restores. The
 * `namespace` may be `'*'` (matches every namespace, including the
 * global bus). Registration order is part of the configuration —
 * between matching patterns the earliest-registered rule wins — so
 * snapshot rule lists are ordered, never sorted.
 */
export interface NamespaceQuotaConfig {
  /** Tenant namespace this rule scopes (`'*'` matches every namespace). */
  namespace: string;
  /** Topic pattern matched against the namespace-resolved concrete topic. */
  pattern: string;
  /** Hard limit: admitted publishes per window (non-negative integer). */
  messageLimit?: number;
  /** Hard limit: admitted payload bytes per window (non-negative integer). */
  byteLimit?: number;
  /** Soft threshold: admitted publishes per window that warn (non-negative integer). */
  softMessages?: number;
  /** Soft threshold: admitted payload bytes per window that warn (non-negative integer). */
  softBytes?: number;
  /** Sliding window length in milliseconds (positive finite, default materialized). */
  windowMs: number;
}

/**
 * Per-key delayed-delivery priority rule, as stored by
 * `setDelayedPriorityByKey` (EB-253): the same-tick fan-out
 * priority for delayed schedules carrying one compaction key on one
 * topic or topic pattern, keyed by `(topicPattern, key)`. Pure
 * data (any finite number — negative and fractional values are
 * legal, and a registered `0` is a real rule: an exact-topic `0`
 * still wins over a wildcard rule) — never the pending schedules
 * or their effective priorities — so it round-trips in a snapshot
 * (EB-730). Registration order is part of the configuration —
 * between matching wildcard patterns the earliest-registered rule
 * wins — so snapshot rule lists are ordered, never sorted, and the
 * list is top-level rather than nested under `topicRules`, whose
 * per-pattern diff could not carry cross-pattern order.
 */
export interface DelayedKeyPriorityConfig {
  /** Concrete topic name or wildcard pattern the rule scopes. */
  topicPattern: string;
  /** Compaction key the rule applies to. */
  key: string;
  /** Same-tick fan-out priority (any finite number; higher fans out first). */
  priority: number;
}

/**
 * A declarative snapshot of the bus's configuration. JSON-safe by
 * construction (validated by `assertValidSnapshot`), so it can be
 * written to disk, checked into version control, or shipped to another
 * process.
 */
export interface BusConfigSnapshot {
  v: typeof BUS_CONFIG_SNAPSHOT_VERSION;
  /** Bus-clock millisecond timestamp of the export. */
  exportedAt: number;
  acl: AclRule[];
  namespaces: Record<string, NamespaceConfig>;
  /**
   * Tenant namespace quota rules (EB-726) in registration order —
   * order is priority, so the list is never sorted. Export always
   * writes the section (empty when no rule is registered). Absent
   * only in snapshots written before EB-726; applying such a
   * snapshot treats the section as empty, so live rules absent from
   * the snapshot are cleared, exactly like a rule kind missing from
   * an old snapshot's `topicRules`. Usage/buckets/shed/warning state
   * never travels: applying revised limits to a live rule preserves
   * its accumulated usage and counters.
   */
  namespaceQuotas?: NamespaceQuotaConfig[];
  /**
   * Per-key delayed-delivery priority rules (EB-730) in
   * registration order — order decides which matching wildcard
   * rule wins, so the list is never sorted. Export always writes
   * the section (empty when no rule is registered). Absent only in
   * snapshots written before EB-730; applying such a snapshot
   * treats the section as empty, so live rules absent from the
   * snapshot are cleared, exactly like `namespaceQuotas`. Pending
   * schedules and effective priorities never travel.
   */
  delayedKeyPriorities?: DelayedKeyPriorityConfig[];
  publisherRateLimits: Record<string, TopicRateLimitConfig>;
  /** Absent when no retention policy is configured. */
  durableLogMaxAgeMs?: number;
  topicRules: Record<string, TopicRuleConfig>;
}

/** Which configuration section a change belongs to. */
export type ConfigChangeKind =
  | 'acl'
  | 'namespace'
  | 'namespaceQuota'
  | 'delayedKeyPriority'
  | 'publisherRateLimit'
  | 'retention'
  | 'topicRule';

/**
 * One atomic configuration change between two snapshots.
 * `before`/`after` are `undefined` for removals/additions respectively.
 * `path` is a stable dotted address, e.g. `acl`,
 * `namespaces["t1"]`, `namespaceQuotas["t1"]["t1/orders.**"]` (a bare
 * `namespaceQuotas` path is a pure registration-order change, whose
 * `before`/`after` are the ordered `{ namespace, pattern }` key
 * lists), `delayedKeyPriorities["orders.*"]["k-1"]` (a bare
 * `delayedKeyPriorities` path is likewise a pure registration-order
 * change, whose `before`/`after` are the ordered
 * `{ topicPattern, key }` lists), `publisherRateLimits["svc-a"]`,
 * `durableLogMaxAgeMs`,
 * `topicRules["market.**"].ttlMs`.
 */
export interface ConfigChange {
  path: string;
  kind: ConfigChangeKind;
  before: unknown;
  after: unknown;
}

/** One drifted setting: what the baseline says vs. what the bus has now. */
export interface ConfigDrift {
  path: string;
  expected: unknown;
  actual: unknown;
}

/** Successful outcome of `applyConfig`. */
export interface ConfigApplyResult {
  /** Paths applied, in application order. Empty on a no-op. */
  applied: string[];
  /** True for a dry run — nothing was mutated. */
  dryRun: boolean;
  /** The computed change list; present only on a dry run. */
  changes?: ConfigChange[];
}

/**
 * Thrown by `applyConfig` when a change fails partway. The bus first
 * rolls every already-applied change back to the pre-apply state, so the
 * bus is left exactly as it was before the call — never half-configured.
 */
export class ConfigApplyError extends Error {
  /** Paths successfully applied before the failure (all rolled back). */
  readonly applied: string[];
  /** The change path whose application failed. */
  readonly failedPath: string;
  /** Whether the rollback restored the pre-apply state. */
  readonly rolledBack: boolean;
  constructor(
    failedPath: string,
    cause: unknown,
    applied: string[],
    rolledBack: boolean,
  ) {
    const reason = cause instanceof Error ? cause.message : String(cause);
    super(
      `applyConfig failed at ${failedPath}: ${reason} ` +
        `(rolled back ${applied.length} applied change(s): ${rolledBack ? 'ok' : 'FAILED'})`,
    );
    this.name = 'ConfigApplyError';
    this.applied = applied;
    this.failedPath = failedPath;
    this.rolledBack = rolledBack;
  }
}

/**
 * Recursively sorts object keys so `JSON.stringify` comparisons are
 * order-insensitive. Arrays keep their order (ACL rule order is
 * semantically significant).
 */
function canonicalize(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(canonicalize);
  if (value !== null && typeof value === 'object') {
    const out: Record<string, unknown> = {};
    for (const key of Object.keys(value).sort()) {
      out[key] = canonicalize((value as Record<string, unknown>)[key]);
    }
    return out;
  }
  return value;
}

/** Order-insensitive deep equality for snapshot fragments. */
export function configValueEqual(a: unknown, b: unknown): boolean {
  return JSON.stringify(canonicalize(a)) === JSON.stringify(canonicalize(b));
}

/** Deep-clones a snapshot (snapshots are JSON-safe by construction). */
export function cloneSnapshot(snapshot: BusConfigSnapshot): BusConfigSnapshot {
  return JSON.parse(JSON.stringify(snapshot)) as BusConfigSnapshot;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function assertFiniteNumber(value: unknown, where: string): void {
  if (typeof value !== 'number' || !Number.isFinite(value)) {
    throw new TypeError(`invalid bus config snapshot: ${where} must be a finite number`);
  }
}

/**
 * Fail-fast shape validation for an inbound snapshot. Throws
 * `TypeError`/`RangeError` on anything malformed — `applyConfig`
 * validates before mutating a single rule, so a bad snapshot can never
 * leave the bus half-configured.
 */
export function assertValidSnapshot(snapshot: unknown): asserts snapshot is BusConfigSnapshot {
  if (!isRecord(snapshot)) {
    throw new TypeError('invalid bus config snapshot: must be an object');
  }
  if (snapshot.v !== BUS_CONFIG_SNAPSHOT_VERSION) {
    throw new RangeError(
      `unsupported bus config snapshot version: ${String(snapshot.v)} (expected ${BUS_CONFIG_SNAPSHOT_VERSION})`,
    );
  }
  assertFiniteNumber(snapshot.exportedAt, 'exportedAt');
  if (!Array.isArray(snapshot.acl)) {
    throw new TypeError('invalid bus config snapshot: acl must be an array');
  }
  for (const section of ['namespaces', 'publisherRateLimits', 'topicRules'] as const) {
    if (!isRecord(snapshot[section])) {
      throw new TypeError(`invalid bus config snapshot: ${section} must be an object`);
    }
  }
  if (
    snapshot.durableLogMaxAgeMs !== undefined &&
    (typeof snapshot.durableLogMaxAgeMs !== 'number' ||
      !Number.isFinite(snapshot.durableLogMaxAgeMs) ||
      snapshot.durableLogMaxAgeMs <= 0)
  ) {
    throw new TypeError('invalid bus config snapshot: durableLogMaxAgeMs must be a positive finite number');
  }
  const rateLimits = snapshot.publisherRateLimits as Record<string, unknown>;
  for (const [id, rule] of Object.entries(rateLimits)) {
    assertRateLimit(rule, `publisherRateLimits[${JSON.stringify(id)}]`);
  }
  const topicRules = snapshot.topicRules as Record<string, unknown>;
  for (const [pattern, rule] of Object.entries(topicRules)) {
    assertTopicRule(rule, `topicRules[${JSON.stringify(pattern)}]`);
  }
  const namespaces = snapshot.namespaces as Record<string, unknown>;
  for (const [prefix, ns] of Object.entries(namespaces)) {
    if (!isRecord(ns) || typeof ns.allowPublish !== 'boolean' || typeof ns.allowSubscribe !== 'boolean') {
      throw new TypeError(
        `invalid bus config snapshot: namespaces[${JSON.stringify(prefix)}] must have boolean allowPublish/allowSubscribe`,
      );
    }
  }
  if (snapshot.namespaceQuotas !== undefined) {
    if (!Array.isArray(snapshot.namespaceQuotas)) {
      throw new TypeError('invalid bus config snapshot: namespaceQuotas must be an array');
    }
    const seen = new Set<string>();
    snapshot.namespaceQuotas.forEach((rule, i) => {
      assertNamespaceQuota(rule, `namespaceQuotas[${i}]`);
      const q = rule as NamespaceQuotaConfig;
      const key = `${q.namespace}\0${q.pattern}`;
      if (seen.has(key)) {
        throw new RangeError(
          `invalid bus config snapshot: namespaceQuotas[${i}] duplicates the (namespace, pattern) rule ` +
            `(${JSON.stringify(q.namespace)}, ${JSON.stringify(q.pattern)})`,
        );
      }
      seen.add(key);
    });
  }
  if (snapshot.delayedKeyPriorities !== undefined) {
    if (!Array.isArray(snapshot.delayedKeyPriorities)) {
      throw new TypeError('invalid bus config snapshot: delayedKeyPriorities must be an array');
    }
    const seen = new Set<string>();
    snapshot.delayedKeyPriorities.forEach((rule, i) => {
      assertDelayedKeyPriority(rule, `delayedKeyPriorities[${i}]`);
      const r = rule as DelayedKeyPriorityConfig;
      const key = JSON.stringify([r.topicPattern, r.key]);
      if (seen.has(key)) {
        throw new RangeError(
          `invalid bus config snapshot: delayedKeyPriorities[${i}] duplicates the ` +
            `(topicPattern, key) rule (${JSON.stringify(r.topicPattern)}, ` +
            `${JSON.stringify(r.key)})`,
        );
      }
      seen.add(key);
    });
  }
}

function assertDelayedKeyPriority(rule: unknown, where: string): void {
  // Mirrors `setDelayedPriorityByKey`: a non-empty topic pattern and
  // key, and any finite priority (negative and fractional values
  // are legal; a registered 0 is a real rule, not an absence).
  if (!isRecord(rule)) throw new TypeError(`invalid bus config snapshot: ${where} must be an object`);
  const r = rule as Record<string, unknown>;
  if (typeof r.topicPattern !== 'string' || r.topicPattern.length === 0) {
    throw new RangeError(
      `invalid bus config snapshot: ${where}.topicPattern must be a non-empty string`,
    );
  }
  if (typeof r.key !== 'string' || r.key.length === 0) {
    throw new RangeError(`invalid bus config snapshot: ${where}.key must be a non-empty string`);
  }
  assertFiniteNumber(r.priority, `${where}.priority`);
}

function assertNamespaceQuota(rule: unknown, where: string): void {
  // Mirrors `setNamespaceQuota`: a non-empty namespace (`'*'` allowed,
  // otherwise a valid namespace prefix) and pattern, at least one
  // limit/threshold, every limit/threshold a non-negative integer,
  // and a positive finite window (required — export materializes the
  // setter's default, so a snapshot always states its window).
  if (!isRecord(rule)) throw new TypeError(`invalid bus config snapshot: ${where} must be an object`);
  const q = rule as Record<string, unknown>;
  if (typeof q.namespace !== 'string' || q.namespace.length === 0) {
    throw new RangeError(
      `invalid bus config snapshot: ${where}.namespace must be a non-empty string`,
    );
  }
  if (q.namespace !== '*') {
    try {
      validateNamespacePrefix(q.namespace);
    } catch {
      throw new RangeError(
        `invalid bus config snapshot: ${where}.namespace must be '*' or a valid namespace prefix`,
      );
    }
  }
  if (typeof q.pattern !== 'string' || q.pattern.length === 0) {
    throw new RangeError(`invalid bus config snapshot: ${where}.pattern must be a non-empty string`);
  }
  let anyLimit = false;
  for (const key of ['messageLimit', 'byteLimit', 'softMessages', 'softBytes'] as const) {
    if (q[key] === undefined) continue;
    anyLimit = true;
    if (!Number.isInteger(q[key]) || (q[key] as number) < 0) {
      throw new RangeError(
        `invalid bus config snapshot: ${where}.${key} must be a non-negative integer`,
      );
    }
  }
  if (!anyLimit) {
    throw new RangeError(
      `invalid bus config snapshot: ${where} requires at least one of ` +
        'messageLimit/byteLimit/softMessages/softBytes',
    );
  }
  assertFiniteNumber(q.windowMs, `${where}.windowMs`);
  if ((q.windowMs as number) <= 0) {
    throw new RangeError(
      `invalid bus config snapshot: ${where}.windowMs must be a positive finite number`,
    );
  }
}

function assertRateLimit(rule: unknown, where: string): void {
  if (!isRecord(rule)) throw new TypeError(`invalid bus config snapshot: ${where} must be an object`);
  assertFiniteNumber(rule.messagesPerSec, `${where}.messagesPerSec`);
  assertFiniteNumber(rule.burst, `${where}.burst`);
  if ((rule.messagesPerSec as number) <= 0 || (rule.burst as number) <= 0) {
    throw new RangeError(`invalid bus config snapshot: ${where} budgets must be positive`);
  }
}

function assertTopicRule(rule: unknown, where: string): void {
  if (!isRecord(rule)) throw new TypeError(`invalid bus config snapshot: ${where} must be an object`);
  const r = rule as Record<string, unknown>;
  if (r.ttlMs !== undefined) assertFiniteNumber(r.ttlMs, `${where}.ttlMs`);
  if (r.retained !== undefined && typeof r.retained !== 'boolean') {
    throw new TypeError(`invalid bus config snapshot: ${where}.retained must be a boolean`);
  }
  if (r.rateLimit !== undefined) assertRateLimit(r.rateLimit, `${where}.rateLimit`);
  if (r.keyRateLimit !== undefined) assertRateLimit(r.keyRateLimit, `${where}.keyRateLimit`);
  if (r.maxSubscribers !== undefined) assertFiniteNumber(r.maxSubscribers, `${where}.maxSubscribers`);
  if (r.allowedLatenessMs !== undefined) assertFiniteNumber(r.allowedLatenessMs, `${where}.allowedLatenessMs`);
  if (r.partitions !== undefined) assertFiniteNumber(r.partitions, `${where}.partitions`);
  if (r.sampleRate !== undefined) {
    assertFiniteNumber(r.sampleRate, `${where}.sampleRate`);
    if ((r.sampleRate as number) < 0 || (r.sampleRate as number) > 1) {
      throw new RangeError(`invalid bus config snapshot: ${where}.sampleRate must be in [0, 1]`);
    }
  }
  if (r.compression !== undefined) {
    if (!isRecord(r.compression)) throw new TypeError(`invalid bus config snapshot: ${where}.compression must be an object`);
    assertFiniteNumber((r.compression as Record<string, unknown>).thresholdBytes, `${where}.compression.thresholdBytes`);
    const level = (r.compression as Record<string, unknown>).level;
    if (level !== undefined && (!Number.isInteger(level) || (level as number) < 0 || (level as number) > 9)) {
      throw new RangeError(`invalid bus config snapshot: ${where}.compression.level must be an integer in 0-9`);
    }
    const dictionaryId = (r.compression as Record<string, unknown>).dictionaryId;
    if (dictionaryId !== undefined && typeof dictionaryId !== 'string') {
      throw new TypeError(`invalid bus config snapshot: ${where}.compression.dictionaryId must be a string`);
    }
  }
  if (r.signingKeys !== undefined) {
    if (!isRecord(r.signingKeys)) throw new TypeError(`invalid bus config snapshot: ${where}.signingKeys must be an object`);
    const sk = r.signingKeys as Record<string, unknown>;
    if (!Array.isArray(sk.keyIds) || !sk.keyIds.every((k) => typeof k === 'string')) {
      throw new TypeError(`invalid bus config snapshot: ${where}.signingKeys.keyIds must be a string array`);
    }
    assertFiniteNumber(sk.graceMs, `${where}.signingKeys.graceMs`);
  }
  if (r.alias !== undefined) {
    if (!isRecord(r.alias) || typeof (r.alias as Record<string, unknown>).newTopic !== 'string') {
      throw new TypeError(`invalid bus config snapshot: ${where}.alias must have a string newTopic`);
    }
    const expiresAt = (r.alias as Record<string, unknown>).expiresAt;
    if (expiresAt !== undefined) assertFiniteNumber(expiresAt, `${where}.alias.expiresAt`);
  }
  if (r.route !== undefined) {
    if (!isRecord(r.route) || typeof (r.route as Record<string, unknown>).dst !== 'string') {
      throw new TypeError(`invalid bus config snapshot: ${where}.route must have a string dst`);
    }
  }
  if (r.admissionDlq !== undefined) {
    if (!isRecord(r.admissionDlq)) {
      throw new TypeError(`invalid bus config snapshot: ${where}.admissionDlq must be an object`);
    }
    const dlq = r.admissionDlq as Record<string, unknown>;
    if (typeof dlq.dlqTopic !== 'string' || dlq.dlqTopic.length === 0) {
      throw new TypeError(
        `invalid bus config snapshot: ${where}.admissionDlq.dlqTopic must be a non-empty string`,
      );
    }
    if (dlq.retentionMs !== undefined) {
      assertFiniteNumber(dlq.retentionMs, `${where}.admissionDlq.retentionMs`);
      if ((dlq.retentionMs as number) <= 0) {
        throw new RangeError(
          `invalid bus config snapshot: ${where}.admissionDlq.retentionMs must be a positive finite number`,
        );
      }
    }
  }
  if (r.watermarkIdleMs !== undefined) {
    assertFiniteNumber(r.watermarkIdleMs, `${where}.watermarkIdleMs`);
    if ((r.watermarkIdleMs as number) <= 0) {
      throw new RangeError(
        `invalid bus config snapshot: ${where}.watermarkIdleMs must be a positive finite number`,
      );
    }
  }
  if (r.redactionFields !== undefined) {
    // Shape only: each path must be a non-empty string. Segment-level
    // validation (empty segments, prototype-polluting names) is the
    // setter's `parseRedactionFieldPath`, reused at apply time.
    if (
      !Array.isArray(r.redactionFields) ||
      !r.redactionFields.every((f) => typeof f === 'string' && f.length > 0)
    ) {
      throw new TypeError(
        `invalid bus config snapshot: ${where}.redactionFields must be an array of non-empty strings`,
      );
    }
  }
  if (r.lookback !== undefined) {
    // Mirrors `validateLookbackOptions` in bus.ts: at least one
    // bound, count a positive integer, ms a positive finite number.
    if (!isRecord(r.lookback)) {
      throw new TypeError(`invalid bus config snapshot: ${where}.lookback must be an object`);
    }
    const lb = r.lookback as Record<string, unknown>;
    if (lb.lookbackCount === undefined && lb.lookbackMs === undefined) {
      throw new RangeError(
        `invalid bus config snapshot: ${where}.lookback requires at least one of lookbackCount/lookbackMs`,
      );
    }
    if (
      lb.lookbackCount !== undefined &&
      (!Number.isInteger(lb.lookbackCount) || (lb.lookbackCount as number) <= 0)
    ) {
      throw new RangeError(
        `invalid bus config snapshot: ${where}.lookback.lookbackCount must be a positive integer`,
      );
    }
    if (lb.lookbackMs !== undefined) {
      assertFiniteNumber(lb.lookbackMs, `${where}.lookback.lookbackMs`);
      if ((lb.lookbackMs as number) <= 0) {
        throw new RangeError(
          `invalid bus config snapshot: ${where}.lookback.lookbackMs must be a positive finite number`,
        );
      }
    }
  }
  if (r.keyTtlMs !== undefined) {
    // Mirrors `setTopicKeyTtl`: a positive finite number. The
    // durable-log/keyed-compaction preconditions are the setter's,
    // enforced at apply time (fail-closed rollback).
    assertFiniteNumber(r.keyTtlMs, `${where}.keyTtlMs`);
    if ((r.keyTtlMs as number) <= 0) {
      throw new RangeError(
        `invalid bus config snapshot: ${where}.keyTtlMs must be a positive finite number`,
      );
    }
  }
  if (r.payloadHistogram !== undefined) {
    // Mirrors `setTopicPayloadHistogram`: a non-empty array of
    // strictly increasing positive finite bucket boundaries.
    if (!isRecord(r.payloadHistogram)) {
      throw new TypeError(
        `invalid bus config snapshot: ${where}.payloadHistogram must be an object`,
      );
    }
    const buckets = (r.payloadHistogram as Record<string, unknown>).buckets;
    if (!Array.isArray(buckets) || buckets.length === 0) {
      throw new RangeError(
        `invalid bus config snapshot: ${where}.payloadHistogram.buckets must be a non-empty array of bucket boundaries`,
      );
    }
    for (const b of buckets) {
      if (typeof b !== 'number' || !Number.isFinite(b) || b <= 0) {
        throw new RangeError(
          `invalid bus config snapshot: ${where}.payloadHistogram.buckets must contain only positive finite numbers`,
        );
      }
    }
    for (let i = 1; i < buckets.length; i += 1) {
      if ((buckets[i] as number) <= (buckets[i - 1] as number)) {
        throw new RangeError(
          `invalid bus config snapshot: ${where}.payloadHistogram.buckets must be strictly increasing`,
        );
      }
    }
  }
  if (r.delayedTopicPriority !== undefined) {
    // Mirrors `setDelayedTopicPriority`: any finite number. Negative
    // and zero are legal — 0 is a registered rule, distinct from
    // absence — so there is no sign/range check beyond finiteness.
    assertFiniteNumber(r.delayedTopicPriority, `${where}.delayedTopicPriority`);
  }
  if (r.topicDurableLogMaxAgeMs !== undefined) {
    // Mirrors `setTopicDurableLogMaxAgeMs`: a positive finite
    // number. The durable-log precondition is the setter's,
    // enforced at apply time (fail-closed rollback).
    assertFiniteNumber(r.topicDurableLogMaxAgeMs, `${where}.topicDurableLogMaxAgeMs`);
    if ((r.topicDurableLogMaxAgeMs as number) <= 0) {
      throw new RangeError(
        `invalid bus config snapshot: ${where}.topicDurableLogMaxAgeMs must be a positive finite number`,
      );
    }
  }
  if (r.publishCircuitBreaker !== undefined) {
    // Mirrors `setPublishCircuitBreaker`: both thresholds required
    // (export materializes the defaults), the trip threshold a
    // positive integer, the probe interval a positive finite number.
    if (!isRecord(r.publishCircuitBreaker)) {
      throw new TypeError(
        `invalid bus config snapshot: ${where}.publishCircuitBreaker must be an object`,
      );
    }
    const cb = r.publishCircuitBreaker as Record<string, unknown>;
    if (!Number.isInteger(cb.consecutiveShedPublishes) || (cb.consecutiveShedPublishes as number) < 1) {
      throw new RangeError(
        `invalid bus config snapshot: ${where}.publishCircuitBreaker.consecutiveShedPublishes must be a positive integer`,
      );
    }
    assertFiniteNumber(
      cb.halfOpenProbeIntervalMs,
      `${where}.publishCircuitBreaker.halfOpenProbeIntervalMs`,
    );
    if ((cb.halfOpenProbeIntervalMs as number) <= 0) {
      throw new RangeError(
        `invalid bus config snapshot: ${where}.publishCircuitBreaker.halfOpenProbeIntervalMs must be a positive finite number`,
      );
    }
  }
  if (r.topicDelayedCapacity !== undefined) {
    // Mirrors `setTopicDelayedCapacity`: a non-negative integer.
    // 0 is legal — it refuses every new schedule — and distinct
    // from absence (unlimited).
    if (!Number.isInteger(r.topicDelayedCapacity) || (r.topicDelayedCapacity as number) < 0) {
      throw new RangeError(
        `invalid bus config snapshot: ${where}.topicDelayedCapacity must be a non-negative integer`,
      );
    }
  }
  if (r.keyDelayedCapacity !== undefined) {
    // Mirrors `setKeyDelayedCapacity`: a non-empty record of
    // non-empty message keys to non-negative integer budgets.
    // 0 is legal — it refuses every new schedule for that key —
    // and distinct from the key's absence (unlimited).
    if (!isRecord(r.keyDelayedCapacity)) {
      throw new TypeError(
        `invalid bus config snapshot: ${where}.keyDelayedCapacity must be an object`,
      );
    }
    const entries = Object.entries(r.keyDelayedCapacity);
    if (entries.length === 0) {
      throw new RangeError(
        `invalid bus config snapshot: ${where}.keyDelayedCapacity must not be empty`,
      );
    }
    for (const [key, budget] of entries) {
      if (key.length === 0) {
        throw new RangeError(
          `invalid bus config snapshot: ${where}.keyDelayedCapacity keys must be non-empty strings`,
        );
      }
      if (!Number.isInteger(budget) || (budget as number) < 0) {
        throw new RangeError(
          `invalid bus config snapshot: ${where}.keyDelayedCapacity[${JSON.stringify(key)}] must be a non-negative integer`,
        );
      }
    }
  }
  if (r.topicDurableLogMaxEntries !== undefined) {
    // Mirrors `setTopicDurableLogMaxEntriesPerTopic`: a positive
    // integer. The durable-log precondition is the setter's,
    // enforced at apply time (fail-closed rollback).
    if (!Number.isInteger(r.topicDurableLogMaxEntries) || (r.topicDurableLogMaxEntries as number) < 1) {
      throw new RangeError(
        `invalid bus config snapshot: ${where}.topicDurableLogMaxEntries must be a positive integer`,
      );
    }
  }
  if (r.topicDurableLogPublishDedupMaxEntries !== undefined) {
    // Mirrors `setTopicDurableLogPublishDedupMaxEntries`: a
    // positive integer. The durable-log precondition is the
    // setter's, enforced at apply time (fail-closed rollback).
    if (
      !Number.isInteger(r.topicDurableLogPublishDedupMaxEntries) ||
      (r.topicDurableLogPublishDedupMaxEntries as number) < 1
    ) {
      throw new RangeError(
        `invalid bus config snapshot: ${where}.topicDurableLogPublishDedupMaxEntries must be a positive integer`,
      );
    }
  }
  if (r.topicDurableLogKeyCompaction !== undefined) {
    // Mirrors `setTopicDurableLogKeyCompaction`: a boolean
    // (`false` is a real pin, distinct from absence). The
    // durable-log precondition is the setter's, enforced at
    // apply time (fail-closed rollback).
    if (typeof r.topicDurableLogKeyCompaction !== 'boolean') {
      throw new RangeError(
        `invalid bus config snapshot: ${where}.topicDurableLogKeyCompaction must be a boolean`,
      );
    }
  }
  if (r.topicDurableLogSegmentRotation !== undefined) {
    // Mirrors `resolveSegmentRotationOptions` (the setter's gate):
    // an object holding at least one trigger, the entry budget a
    // positive integer, the age budget a positive finite number.
    // The durable-log precondition is the setter's, enforced at
    // apply time (fail-closed rollback).
    if (!isRecord(r.topicDurableLogSegmentRotation)) {
      throw new TypeError(
        `invalid bus config snapshot: ${where}.topicDurableLogSegmentRotation must be an object`,
      );
    }
    const rotation = r.topicDurableLogSegmentRotation as Record<string, unknown>;
    if (
      rotation.maxEntriesPerSegment === undefined &&
      rotation.maxSegmentAgeMs === undefined
    ) {
      throw new RangeError(
        `invalid bus config snapshot: ${where}.topicDurableLogSegmentRotation needs at least one of maxEntriesPerSegment / maxSegmentAgeMs`,
      );
    }
    if (
      rotation.maxEntriesPerSegment !== undefined &&
      (!Number.isInteger(rotation.maxEntriesPerSegment) ||
        (rotation.maxEntriesPerSegment as number) < 1)
    ) {
      throw new RangeError(
        `invalid bus config snapshot: ${where}.topicDurableLogSegmentRotation.maxEntriesPerSegment must be a positive integer`,
      );
    }
    if (rotation.maxSegmentAgeMs !== undefined) {
      assertFiniteNumber(
        rotation.maxSegmentAgeMs,
        `${where}.topicDurableLogSegmentRotation.maxSegmentAgeMs`,
      );
      if ((rotation.maxSegmentAgeMs as number) <= 0) {
        throw new RangeError(
          `invalid bus config snapshot: ${where}.topicDurableLogSegmentRotation.maxSegmentAgeMs must be a positive finite number`,
        );
      }
    }
  }
  if (r.topicDurableLogReadbackCache !== undefined) {
    // Mirrors `assertValidReadbackCacheLimits` (the setter's
    // gate): an object holding both bounds, each a non-negative
    // integer (0 disables that topic's cache and is legal). A
    // missing bound is rejected — export always writes the
    // merged full pair, so a partial object cannot pose as a
    // rule and inherit the target bus's global bound on apply.
    // The durable-log/offload preconditions are the setter's,
    // enforced at apply time (fail-closed rollback).
    if (!isRecord(r.topicDurableLogReadbackCache)) {
      throw new TypeError(
        `invalid bus config snapshot: ${where}.topicDurableLogReadbackCache must be an object`,
      );
    }
    const cache = r.topicDurableLogReadbackCache as Record<string, unknown>;
    if (
      !Number.isInteger(cache.readbackCacheMaxSegments) ||
      (cache.readbackCacheMaxSegments as number) < 0
    ) {
      throw new RangeError(
        `invalid bus config snapshot: ${where}.topicDurableLogReadbackCache.readbackCacheMaxSegments must be a non-negative integer`,
      );
    }
    if (
      !Number.isInteger(cache.readbackCacheMaxBytes) ||
      (cache.readbackCacheMaxBytes as number) < 0
    ) {
      throw new RangeError(
        `invalid bus config snapshot: ${where}.topicDurableLogReadbackCache.readbackCacheMaxBytes must be a non-negative integer`,
      );
    }
  }
  if (r.topicDurableLogRetainLocalSegments !== undefined) {
    // Mirrors `assertValidRetainLocalSegments` (the setter's
    // gate), with `null` encoding the `Infinity` full-retention
    // pin (JSON has no `Infinity`): null or a non-negative
    // integer (0 keeps nothing local and is legal); negative,
    // fractional, NaN, string, and raw `Infinity` values are
    // rejected. The durable-log/offload preconditions are the
    // setter's, enforced at apply time (fail-closed rollback).
    if (
      r.topicDurableLogRetainLocalSegments !== null &&
      (!Number.isInteger(r.topicDurableLogRetainLocalSegments) ||
        (r.topicDurableLogRetainLocalSegments as number) < 0)
    ) {
      throw new RangeError(
        `invalid bus config snapshot: ${where}.topicDurableLogRetainLocalSegments must be null or a non-negative integer`,
      );
    }
  }
  if (r.retainedTtlMs !== undefined) {
    assertFiniteNumber(r.retainedTtlMs, `${where}.retainedTtlMs`);
    if ((r.retainedTtlMs as number) < 0) {
      throw new RangeError(
        `invalid bus config snapshot: ${where}.retainedTtlMs must be a non-negative finite number`,
      );
    }
  }
  for (const key of ['maxMessageBytes', 'maxPayloadBytes'] as const) {
    if (r[key] !== undefined && (!Number.isInteger(r[key]) || (r[key] as number) <= 0)) {
      throw new RangeError(
        `invalid bus config snapshot: ${where}.${key} must be a positive integer number of bytes`,
      );
    }
  }
}

/**
 * Computes the granular change list that turns `before` into `after`.
 * Pure — no bus access. Changes are ordered: global sections first
 * (acl, namespaces, namespace quotas, delayed key priorities,
 * publisher rate limits, retention), then per-topic
 * rules in sorted pattern order with a stable per-rule key order, so
 * application order is deterministic.
 */
export function diffConfigSnapshots(
  before: BusConfigSnapshot,
  after: BusConfigSnapshot,
): ConfigChange[] {
  const changes: ConfigChange[] = [];
  if (!configValueEqual(before.acl, after.acl)) {
    changes.push({ path: 'acl', kind: 'acl', before: before.acl, after: after.acl });
  }
  diffRecords(before.namespaces, after.namespaces, 'namespaces', 'namespace', changes);
  diffNamespaceQuotas(before.namespaceQuotas ?? [], after.namespaceQuotas ?? [], changes);
  diffDelayedKeyPriorities(
    before.delayedKeyPriorities ?? [],
    after.delayedKeyPriorities ?? [],
    changes,
  );
  diffRecords(
    before.publisherRateLimits,
    after.publisherRateLimits,
    'publisherRateLimits',
    'publisherRateLimit',
    changes,
  );
  if (!configValueEqual(before.durableLogMaxAgeMs, after.durableLogMaxAgeMs)) {
    changes.push({
      path: 'durableLogMaxAgeMs',
      kind: 'retention',
      before: before.durableLogMaxAgeMs,
      after: after.durableLogMaxAgeMs,
    });
  }
  const patterns = new Set([...Object.keys(before.topicRules), ...Object.keys(after.topicRules)]);
  const ruleKeyOrder: (keyof TopicRuleConfig)[] = [
    'ttlMs',
    'retained',
    'rateLimit',
    'maxSubscribers',
    'allowedLatenessMs',
    'compression',
    'signingKeys',
    'alias',
    'route',
    'partitions',
    'sampleRate',
    'admissionDlq',
    'maxMessageBytes',
    'maxPayloadBytes',
    'retainedTtlMs',
    'keyRateLimit',
    'watermarkIdleMs',
    'redactionFields',
    'lookback',
    'keyTtlMs',
    'payloadHistogram',
    'delayedTopicPriority',
    // Tail-appended (EB-678): the global `durableLogMaxAgeMs`
    // retention change diffs before every topic rule, so on apply
    // the global bound lands first and the per-topic override then
    // pins its topic against that very move.
    'topicDurableLogMaxAgeMs',
    'publishCircuitBreaker',
    'topicDelayedCapacity',
    'keyDelayedCapacity',
    'topicDurableLogMaxEntries',
    'topicDurableLogPublishDedupMaxEntries',
    'topicDurableLogKeyCompaction',
    'topicDurableLogSegmentRotation',
    'topicDurableLogReadbackCache',
    'topicDurableLogRetainLocalSegments',
  ];
  for (const pattern of [...patterns].sort()) {
    const b = before.topicRules[pattern] as TopicRuleConfig | undefined;
    const a = after.topicRules[pattern] as TopicRuleConfig | undefined;
    for (const key of ruleKeyOrder) {
      const bv = b?.[key];
      const av = a?.[key];
      if (!configValueEqual(bv, av)) {
        changes.push({
          path: `topicRules[${JSON.stringify(pattern)}].${key}`,
          kind: 'topicRule',
          before: bv,
          after: av,
        });
      }
    }
  }
  return changes;
}

/**
 * Diffs the tenant namespace quota rule lists. Per-rule changes come
 * first — additions/revisions in `after` (registration) order, then
 * removals in `before` order — keyed by `(namespace, pattern)`.
 * Registration order is priority, so order itself is configuration:
 * when applying those per-rule changes through the setters would not
 * land on `after`'s order (a pure reorder, or a new rule inserted
 * ahead of surviving ones — the setter only ever appends), a final
 * bare-`namespaceQuotas` order change carries the ordered key lists
 * so apply can re-sequence the live table without touching any
 * rule's accumulated usage.
 */
function diffNamespaceQuotas(
  before: NamespaceQuotaConfig[],
  after: NamespaceQuotaConfig[],
  changes: ConfigChange[],
): void {
  const keyOf = (q: NamespaceQuotaConfig): string => `${q.namespace}\0${q.pattern}`;
  const pathOf = (q: NamespaceQuotaConfig): string =>
    `namespaceQuotas[${JSON.stringify(q.namespace)}][${JSON.stringify(q.pattern)}]`;
  const beforeByKey = new Map(before.map((q) => [keyOf(q), q]));
  const afterKeys = new Set(after.map(keyOf));
  for (const q of after) {
    const b = beforeByKey.get(keyOf(q));
    if (!configValueEqual(b, q)) {
      changes.push({ path: pathOf(q), kind: 'namespaceQuota', before: b, after: q });
    }
  }
  for (const q of before) {
    if (!afterKeys.has(keyOf(q))) {
      changes.push({ path: pathOf(q), kind: 'namespaceQuota', before: q, after: undefined });
    }
  }
  // The order the per-rule changes alone would produce: surviving
  // rules keep their slots (a revision replaces in place), removals
  // drop out, additions append in `after` order.
  const landed = [
    ...before.filter((q) => afterKeys.has(keyOf(q))).map(keyOf),
    ...after.filter((q) => !beforeByKey.has(keyOf(q))).map(keyOf),
  ];
  const wanted = after.map(keyOf);
  if (!configValueEqual(landed, wanted)) {
    const keysOf = (rules: NamespaceQuotaConfig[]) =>
      rules.map((q) => ({ namespace: q.namespace, pattern: q.pattern }));
    changes.push({
      path: 'namespaceQuotas',
      kind: 'namespaceQuota',
      before: keysOf(before),
      after: keysOf(after),
    });
  }
}

/**
 * Diffs the per-key delayed-delivery priority rule lists. Per-rule
 * changes come first — additions/revisions in `after`
 * (registration) order, then removals in `before` order — keyed by
 * `(topicPattern, key)`. Registration order decides which matching
 * wildcard rule wins, so order itself is configuration: when
 * applying those per-rule changes through the setters would not
 * land on `after`'s order (a pure reorder, or a new rule inserted
 * ahead of surviving ones — the setter only ever appends), a final
 * bare-`delayedKeyPriorities` order change carries the ordered key
 * lists so apply can re-sequence the live table without touching
 * any rule's priority value.
 */
function diffDelayedKeyPriorities(
  before: DelayedKeyPriorityConfig[],
  after: DelayedKeyPriorityConfig[],
  changes: ConfigChange[],
): void {
  const keyOf = (r: DelayedKeyPriorityConfig): string =>
    JSON.stringify([r.topicPattern, r.key]);
  const pathOf = (r: DelayedKeyPriorityConfig): string =>
    `delayedKeyPriorities[${JSON.stringify(r.topicPattern)}][${JSON.stringify(r.key)}]`;
  const beforeByKey = new Map(before.map((r) => [keyOf(r), r]));
  const afterKeys = new Set(after.map(keyOf));
  for (const r of after) {
    const b = beforeByKey.get(keyOf(r));
    if (!configValueEqual(b, r)) {
      changes.push({ path: pathOf(r), kind: 'delayedKeyPriority', before: b, after: r });
    }
  }
  for (const r of before) {
    if (!afterKeys.has(keyOf(r))) {
      changes.push({ path: pathOf(r), kind: 'delayedKeyPriority', before: r, after: undefined });
    }
  }
  // The order the per-rule changes alone would produce: surviving
  // rules keep their slots (a revision replaces in place), removals
  // drop out, additions append in `after` order.
  const landed = [
    ...before.filter((r) => afterKeys.has(keyOf(r))).map(keyOf),
    ...after.filter((r) => !beforeByKey.has(keyOf(r))).map(keyOf),
  ];
  const wanted = after.map(keyOf);
  if (!configValueEqual(landed, wanted)) {
    const keysOf = (rules: DelayedKeyPriorityConfig[]) =>
      rules.map((r) => ({ topicPattern: r.topicPattern, key: r.key }));
    changes.push({
      path: 'delayedKeyPriorities',
      kind: 'delayedKeyPriority',
      before: keysOf(before),
      after: keysOf(after),
    });
  }
}

function diffRecords(
  before: Record<string, unknown>,
  after: Record<string, unknown>,
  section: string,
  kind: ConfigChangeKind,
  changes: ConfigChange[],
): void {
  const keys = new Set([...Object.keys(before), ...Object.keys(after)]);
  for (const key of [...keys].sort()) {
    const bv = before[key];
    const av = after[key];
    if (!configValueEqual(bv, av)) {
      changes.push({ path: `${section}[${JSON.stringify(key)}]`, kind, before: bv, after: av });
    }
  }
}
