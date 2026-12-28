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
  readonly proven: number;
}

/** Whether linking by proofs alone could take this journey apart: some of it is there by inference. */
export function mayComeApart(journey: JourneyNearby): boolean {
  return journey.proven < journey.events;
}

/**
 * How many of these calls, in order from the first, one run may link by
 * proofs: the first, which a whole link refused, and those right behind it
 * that a whole link would refuse too, each on its own when its turn came. It
 * would for as long as the open journeys near a call, and the call, hold more
 * events than a run takes. The first call that might fit ends the run of
 * them, so none loses the inferred layer that would have had it.
 *
 * The calls before it are linked by then, by proofs, so what they rebuild is
 * counted only where it stays whole: a journey sharing a key with one of
 * them, and holding a step by inference, could come apart, and its parts lie
 * out of this call's reach. The rest can only grow.
 */
export function crowdedCalls(input: {
  readonly calls: readonly CallToCount[];
  readonly nearby: readonly JourneyNearby[];
  /** The journeys nearby that `mayComeApart` holding each of the calls' keys. */
  readonly holdersOf: ReadonlyMap<
    string,
    readonly { readonly journey_id: string }[]
  >;
  readonly windowMs: number;
  readonly eventsPerRun: number;
}): number {
  const { calls, nearby, holdersOf, windowMs, eventsPerRun } = input;
  const [first, ...behind] = calls;
  // A call with no event of its own is one a proof may have nothing to join
  // by (frames alone): it is tried, and reported, by itself.
  if (first === undefined || first.newEvents === 0)
    return Math.min(calls.length, 1);
  const rebuilt = new Set<string>();
  const rebuildAt = (call: CallToCount) => {
    for (const key of call.keySha256s)
      for (const holder of holdersOf.get(key) ?? [])
        rebuilt.add(holder.journey_id);
  };
  rebuildAt(first);
  let crowded = 1;
  for (const call of behind) {
    const settledBeforeMs = call.receivedAtMs - windowMs;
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
    rebuildAt(call);
    crowded += 1;
  }
  return crowded;
}
