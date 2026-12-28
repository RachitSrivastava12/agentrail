import type { ReopenRange } from '../../ports/linking-engine.js';

/** One pending call, as the count of what a whole link of it alone would hold reads it. */
export interface CallToCount {
  readonly receivedAtMs: number;
  /** The events it brought that no run has linked. */
  readonly newEvents: number;
  /** Where a journey those events could join without a shared key lies. */
  readonly ranges: readonly ReopenRange[];
  /** The join keys its events hold, by their SHA-256. */
  readonly keySha256s: readonly string[];
}

/** An open journey near these calls, by its row's own counts. */
export interface JourneyNearby {
  readonly id: string;
  readonly start_ms: number;
  readonly end_ms: number;
  readonly last_received_at: Date;
  readonly events: number;
}

/** A journey holding a join key, open when the first of these calls was received. */
export interface KeyHolder {
  readonly journey_id: string;
  readonly last_received_at: Date;
}

/**
 * How many of these calls, in order from the first, one run may link by
 * proofs: the first, which a whole link refused, and those right behind it
 * that linking one at a time would link by proofs too, to the same journeys.
 * The run ends before the first call that might not be:
 *
 * - One that might fit a whole link when its turn came, which gives it the
 *   inferred layer. It would not while the open journeys near it, and the
 *   call, hold more events than a run takes. A journey an earlier call joins
 *   is not counted: that call rebuilds it by proofs, which can take it apart.
 * - One that shares a join key with an earlier call, or whose journeys share
 *   one with that call's. Alone, each reads its own journeys; together, the
 *   proofs would weigh all that hold the key at once, and may judge it another
 *   way, as where two people sent it.
 * - One joining a journey that had settled by the time it was received. The
 *   run reads what is open from its first call, so it would reopen that
 *   journey, and proofs alone would drop its guessed steps.
 */
export function crowdedCalls(input: {
  readonly calls: readonly CallToCount[];
  readonly nearby: readonly JourneyNearby[];
  /** The open journeys holding each of the calls' keys. */
  readonly holdersOf: ReadonlyMap<string, readonly KeyHolder[]>;
  /** Every key each of those journeys holds. */
  readonly keysOf: ReadonlyMap<
    string,
    readonly { readonly key_sha256: string }[]
  >;
  readonly windowMs: number;
  readonly eventsPerRun: number;
}): number {
  const { calls, nearby, holdersOf, keysOf, windowMs, eventsPerRun } = input;
  const [first, ...behind] = calls;
  // A call with no event of its own is one a proof may have nothing to join
  // by (frames alone): it is tried, and reported, by itself.
  if (first === undefined || first.newEvents === 0)
    return Math.min(calls.length, 1);
  const joinedBy = (call: CallToCount) =>
    call.keySha256s.flatMap((key) => holdersOf.get(key) ?? []);
  const keysReached = (call: CallToCount, joined: readonly KeyHolder[]) => [
    ...call.keySha256s,
    ...joined.flatMap(({ journey_id }) =>
      (keysOf.get(journey_id) ?? []).map((row) => row.key_sha256),
    ),
  ];
  const rebuilt = new Set<string>();
  const reached = new Set<string>();
  const take = (keys: readonly string[], joined: readonly KeyHolder[]) => {
    for (const key of keys) reached.add(key);
    for (const { journey_id } of joined) rebuilt.add(journey_id);
  };
  const firstJoins = joinedBy(first);
  take(keysReached(first, firstJoins), firstJoins);
  let crowded = 1;
  for (const call of behind) {
    const settledBeforeMs = call.receivedAtMs - windowMs;
    const joined = joinedBy(call);
    const keys = keysReached(call, joined);
    if (
      keys.some((key) => reached.has(key)) ||
      joined.some(
        (journey) => journey.last_received_at.getTime() < settledBeforeMs,
      )
    )
      return crowded;
    let held = call.newEvents;
    for (const journey of nearby)
      if (
        !rebuilt.has(journey.id) &&
        journey.last_received_at.getTime() >= settledBeforeMs &&
        call.ranges.some(
          (range) =>
            journey.end_ms >= range.fromMs && journey.start_ms <= range.toMs,
        )
      )
        held += journey.events;
    if (held <= eventsPerRun) return crowded;
    take(keys, joined);
    crowded += 1;
  }
  return crowded;
}
