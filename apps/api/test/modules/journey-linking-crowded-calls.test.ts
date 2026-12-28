import { describe, expect, it } from 'vitest';

import {
  crowdedCalls,
  mayComeApart,
  type CallToCount,
  type JourneyNearby,
} from '../../src/modules/journey-linking/crowded-calls.js';

const MINUTE = 60_000;

/** A call of one event at `atMs`, reaching a second either side of it. */
function call(atMs: number, overrides: Partial<CallToCount> = {}): CallToCount {
  return {
    receivedAtMs: atMs,
    newEvents: 1,
    ranges: [{ fromMs: atMs - 1_000, toMs: atMs + 1_000 }],
    keySha256s: [],
    ...overrides,
  };
}

/** A journey of proven steps from 0 to `endMs`, last received as it ended. */
function journey(
  id: string,
  events: number,
  endMs: number,
  overrides: Partial<JourneyNearby> = {},
): JourneyNearby {
  return {
    id,
    events,
    proven: events,
    start_ms: 0,
    end_ms: endMs,
    last_received_at: new Date(endMs),
    ...overrides,
  };
}

function crowded(
  calls: readonly CallToCount[],
  nearby: readonly JourneyNearby[],
  holdersOf: Parameters<typeof crowdedCalls>[0]['holdersOf'] = new Map(),
) {
  return crowdedCalls({
    calls,
    nearby,
    holdersOf,
    windowMs: 30 * MINUTE,
    eventsPerRun: 10,
  });
}

describe('which calls one proofs-only run may link', () => {
  // Fails if someone takes calls past the first that fits (it would lose the
  // inferred layer), skips over it, or counts a call as crowded when it and
  // the journeys near it come to exactly what a run takes.
  it('takes the calls that cannot fit a run on their own, up to the first that can', () => {
    const near = [journey('a', 6, 10_000), journey('b', 4, 5_000)];
    // 1 + 6 + 4 = 11 at 1 s and 2 s; 1 + 6 = 7 at 8 s; 11 again at 3 s.
    expect(
      crowded([call(1_000), call(2_000), call(8_000), call(3_000)], near),
    ).toBe(2);
    expect(crowded([call(1_000), call(2_000)], [journey('a', 9, 9_000)])).toBe(
      1,
    );
  });

  // Fails if someone reads each call's quiet time from the first call: a
  // journey that settled before a later call is not reopened by it, so that
  // call may fit.
  it('leaves out a journey that had settled when a later call was received', () => {
    const settled = journey('a', 10, MINUTE);
    const at = (receivedAtMs: number) => call(MINUTE, { receivedAtMs });
    expect(crowded([at(MINUTE), at(31 * MINUTE)], [settled])).toBe(2);
    expect(crowded([at(MINUTE), at(31 * MINUTE + 1)], [settled])).toBe(1);
  });

  // Fails if someone counts a journey an earlier call of the run rebuilds by
  // proofs though part of it is there by inference: it can come apart, and a
  // call that then fits would lose the inferred layer.
  it('does not count on a journey an earlier call may take apart', () => {
    const guessed = journey('a', 10, 10_000, { proven: 7 });
    expect(mayComeApart(guessed)).toBe(true);
    expect(mayComeApart(journey('b', 10, 10_000))).toBe(false);
    const calls = [
      call(1_000, { keySha256s: ['other'] }),
      call(2_000, { keySha256s: ['k'] }),
      call(3_000),
    ];
    const holders = new Map([['k', [{ journey_id: 'a' }]]]);
    expect(crowded(calls, [guessed], holders)).toBe(2);
    expect(crowded(calls, [guessed])).toBe(3);
  });

  // Fails if someone links calls beside one that brought no event: a call of
  // frames alone is skipped and reported by itself, and in a run with others
  // its frames would be dropped without a word.
  it('tries a call that brought no event by itself', () => {
    const near = [journey('a', 10, 10_000)];
    expect(
      crowded([call(1_000, { newEvents: 0, ranges: [] }), call(2_000)], near),
    ).toBe(1);
  });
});
