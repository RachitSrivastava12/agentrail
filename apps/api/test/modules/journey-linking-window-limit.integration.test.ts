import { sql, type DatabaseRuntime } from '@agentrail/db';
import type { IngestEvent } from '@agentrail/capture-schema';
import { describe, expect, it } from 'vitest';

import { createJourneyLinkingEngine } from '../../src/adapters/journey-linking/journey-linker-engine.js';
import { pipelineModeCaptureRouting } from '../../src/adapters/raw-store/capture-routing.js';
import { DatabaseQueryError } from '../../src/errors/database-error.js';
import { createJourneyIngestService } from '../../src/modules/journey-ingest/ingest-service.js';
import { insertSource } from '../../src/modules/journey-ingest/repository.js';
import { storedSecret } from '../../src/modules/journey-ingest/service.js';
import {
  JourneyLinkRefusedError,
  JourneyLinkingWindowLimitError,
  createJourneyLinkingService,
} from '../../src/modules/journey-linking/service.js';
import type { LinkingEngine } from '../../src/ports/linking-engine.js';
import {
  insertActiveOrganizationGraph,
  workspaceBuilder,
} from '../support/auth-tenancy-builders.js';
import { withApiDatabaseTestFixture } from '../support/database.js';
import { baseEvent } from '../support/journey-paired-fixture.js';

const NOW = new Date('2026-09-22T12:00:00.000Z');
const SECOND = 1_000;
const MINUTE = 60_000;
const COMPONENT = {
  name: '@agentrail/edge',
  version: '0.1.0',
  surfaces: ['edge'],
  hashKeyId: '0123456789abcdef',
} as const;
const EVENT_TEMPLATE: IngestEvent = {
  schemaVersion: 1,
  id: '',
  surface: 'edge',
  kind: 'http.request',
  start: 0,
  end: 0,
  clock: 'edge',
  emittedBy: 'argus',
  resource: baseEvent.resource,
  span: null,
  session: null,
  http: baseEvent.http,
  actor: {
    egress: baseEvent.actor.egress,
    userAgent: baseEvent.actor.userAgent,
    client: null,
    clientVersion: null,
    protocol: null,
    accept: null,
    fetchMetadata: null,
    network: null,
    signature: null,
    verifiedBot: null,
    transport: null,
  },
  principal: null,
  registration: null,
  markers: baseEvent.markers,
  content: null,
  redactions: [],
};

interface WorkspaceOptions {
  readonly engine?: LinkingEngine;
  readonly maxCallsPerRun?: number;
  readonly eventsPerRun?: number;
  readonly reportFailure?: (error: Error) => void;
  readonly inOrg?: { readonly orgId: string; readonly userId: string };
}

/** A workspace with one edge source, its collector, and its linking service. */
async function workspace(
  runtime: DatabaseRuntime,
  name: string,
  clock: { now: Date },
  options?: WorkspaceOptions,
) {
  let scope: { orgId: string; workspaceId: string };
  let userId: string;
  if (options?.inOrg === undefined) {
    const graph = await insertActiveOrganizationGraph(runtime.db, {
      userExternalAuthId: `external-window-limit-${name}`,
      orgExternalAuthId: `external-window-limit-${name}-org`,
    });
    scope = { orgId: graph.organization.id, workspaceId: graph.workspace.id };
    userId = graph.user.id;
  } else {
    const ws = await workspaceBuilder({
      orgId: options.inOrg.orgId,
      createdBy: options.inOrg.userId,
      name,
    }).insert(runtime.db);
    scope = { orgId: options.inOrg.orgId, workspaceId: ws.id };
    userId = options.inOrg.userId;
  }
  const row = await insertSource(runtime.db, {
    ...scope,
    kind: 'edge',
    label: 'www edge',
    ...storedSecret('edge', `ajs_${name.padEnd(43, 'x')}`),
    createdBy: userId,
    now: clock.now,
  });
  const source = {
    ...scope,
    sourceId: row.id,
    kind: row.kind,
    payloadCapture: false,
  };
  const throwError = (error: Error) => {
    throw error;
  };
  const ingest = createJourneyIngestService({
    routing: pipelineModeCaptureRouting,
    observeAccepted: () => undefined,
    observeNotification: () => undefined,
    database: runtime.db,
    linkRequests: { eventsArrived: () => Promise.resolve() },
    reportFailure: throwError,
    now: () => clock.now,
  });
  const linking = createJourneyLinkingService({
    reportFailure: options?.reportFailure ?? throwError,
    database: runtime.db,
    engine: options?.engine ?? createJourneyLinkingEngine(),
    ...(options?.maxCallsPerRun === undefined
      ? {}
      : { maxCallsPerRun: options.maxCallsPerRun }),
    ...(options?.eventsPerRun === undefined
      ? {}
      : { eventsPerRun: options.eventsPerRun }),
    now: () => clock.now,
  });
  const sendCalls = async (
    prefix: string,
    count: number,
    startAt: number,
    sharedSession?: string,
  ) => {
    for (let i = 0; i < count; i += 1) {
      const event: IngestEvent = {
        ...EVENT_TEMPLATE,
        id: `${prefix}-${String(i)}`,
        start: startAt + i * 100,
        end: startAt + i * 100 + 12.5,
        session: {
          id: sharedSession ?? `${prefix}-s-${String(i)}`,
          previousId: null,
        },
      };
      await ingest.ingest(
        source,
        {
          component: { ...COMPONENT, surfaces: [...COMPONENT.surfaces] },
          events: [event],
        },
        0,
      );
    }
  };
  return { scope, userId, sendCalls, linking };
}

async function seedLimit(
  runtime: DatabaseRuntime,
  scope: { readonly orgId: string; readonly workspaceId: string },
  maxCalls: number,
  holdUntil: Date,
) {
  await runtime.db
    .insertInto('journey_linking_window_limits')
    .values({
      org_id: scope.orgId,
      workspace_id: scope.workspaceId,
      max_calls: maxCalls,
      hold_until: holdUntil,
    })
    .onConflict((conflict) =>
      conflict.columns(['org_id', 'workspace_id']).doUpdateSet({
        max_calls: maxCalls,
        hold_until: holdUntil,
      }),
    )
    .execute();
}

async function windowLimitOf(
  runtime: DatabaseRuntime,
  scope: { readonly orgId: string; readonly workspaceId: string },
) {
  const row = await runtime.db
    .selectFrom('journey_linking_window_limits')
    .select(['max_calls', 'hold_until'])
    .where('org_id', '=', scope.orgId)
    .where('workspace_id', '=', scope.workspaceId)
    .executeTakeFirst();
  return row ?? null;
}

describe('remembering a workspace’s linking window size after a refusal', () => {
  // Fails if someone ignores the saved cap on a fresh run or on an explicit
  // whole attempt from another chain taking turns (repeating 128 after 64 was
  // saved), ignores an explicit smaller in-flight continuation when no row
  // exists, or lets a saved cap exceed `maxCallsPerRun`.
  it('starts from the smaller of attempt and saved size across interleaved chains, in-flight continuations, and capped rows', async () => {
    await withApiDatabaseTestFixture(async ({ runtime }) => {
      const clock = { now: NOW };
      const base = createJourneyLinkingEngine();
      const seenEventCounts: number[] = [];
      const engine: LinkingEngine = {
        ...base,
        link: (input) => {
          seenEventCounts.push(input.events.length);
          if (input.events.length > 64)
            return Promise.resolve({
              kind: 'refused',
              refusal: 'too-large',
              detail: 'window exceeded test limit',
            });
          return base.link(input);
        },
      };
      const { scope, sendCalls, linking } = await workspace(
        runtime,
        'turns',
        clock,
        { engine, maxCallsPerRun: 256 },
      );
      await sendCalls('turns', 256, NOW.getTime() - 5 * MINUTE);

      // Chain A refused at 256 -> saves 128, hands 128 to Chain A.
      const chainA1 = await linking.link(scope);
      expect(chainA1).toMatchObject({
        kind: 'fall-back',
        maxCalls: 256,
        next: { kind: 'whole', maxCalls: 128 },
      });
      // Chain B (fresh run) starts at 128 -> refused -> saves 64.
      const chainB1 = await linking.link(scope);
      expect(chainB1).toMatchObject({
        kind: 'fall-back',
        maxCalls: 128,
        next: { kind: 'whole', maxCalls: 64 },
      });
      // Chain A resumes with its stale { kind: 'whole', maxCalls: 128 }:
      // must start from min(128, 64) = 64 instead of repeating 128.
      if (chainA1.kind !== 'fall-back') throw new Error('expected fall-back');
      const chainA2 = await linking.link(scope, chainA1.next);
      expect(chainA2).toMatchObject({
        kind: 'linked',
        maxCalls: 64,
        newEvents: 64,
        hasMoreCalls: true,
      });
      expect(seenEventCounts).toEqual([256, 128, 64]);

      // An in-flight continuation carrying an explicit smaller whole cap still
      // works when no remembered row exists, and a saved value above
      // maxCallsPerRun is capped at maxCallsPerRun.
      const capped = await workspace(runtime, 'capped', clock, {
        maxCallsPerRun: 20,
      });
      await capped.sendCalls('capped', 24, NOW.getTime() - 5 * MINUTE);
      expect(
        await capped.linking.link(capped.scope, { kind: 'whole', maxCalls: 4 }),
      ).toMatchObject({ kind: 'linked', maxCalls: 4, newEvents: 4 });
      expect(await windowLimitOf(runtime, capped.scope)).toBeNull();

      await seedLimit(
        runtime,
        capped.scope,
        40,
        new Date(NOW.getTime() - MINUTE),
      );
      expect(await capped.linking.link(capped.scope)).toMatchObject({
        kind: 'linked',
        maxCalls: 20,
        newEvents: 20,
        hasMoreCalls: false,
      });
      expect(await windowLimitOf(runtime, capped.scope)).toBeNull();
    });
  });

  // Fails if someone saves a remembered cap below 16 on a refused two-call
  // window, alters `next` away from 1, or saves when `maxCallsPerRun <= 16`.
  it('clamps remembered sizes at 16 when a two-call window is refused while still handing on 1', async () => {
    await withApiDatabaseTestFixture(async ({ runtime }) => {
      const clock = { now: NOW };
      const base = createJourneyLinkingEngine();
      let refuse = true;
      const engine: LinkingEngine = {
        ...base,
        link: (input) =>
          refuse
            ? Promise.resolve({
                kind: 'refused',
                refusal: 'too-large',
                detail: 'two-call window refused',
              })
            : base.link(input),
      };
      const { scope, sendCalls, linking } = await workspace(
        runtime,
        'floor',
        clock,
        { engine, maxCallsPerRun: 32 },
      );
      await sendCalls('floor', 18, NOW.getTime() - 5 * MINUTE);

      expect(
        await linking.link(scope, { kind: 'whole', maxCalls: 2 }),
      ).toMatchObject({
        kind: 'fall-back',
        maxCalls: 2,
        next: { kind: 'whole', maxCalls: 1 },
      });
      expect((await windowLimitOf(runtime, scope))?.max_calls).toBe(16);

      refuse = false;
      expect(await linking.link(scope)).toMatchObject({
        kind: 'linked',
        maxCalls: 16,
        newEvents: 16,
        hasMoreCalls: true,
      });

      refuse = true;
      const smallCap = await workspace(runtime, 'smallcap', clock, {
        engine,
        maxCallsPerRun: 16,
      });
      await smallCap.sendCalls('smallcap', 16, NOW.getTime() - 5 * MINUTE);
      expect(await smallCap.linking.link(smallCap.scope)).toMatchObject({
        kind: 'fall-back',
        maxCalls: 16,
        next: { kind: 'whole', maxCalls: 8 },
      });
      expect(await windowLimitOf(runtime, smallCap.scope)).toBeNull();
    });
  });

  // Fails if someone does not hold for 3x the refusal duration, lets a shorter
  // refusal overwrite a longer hold_until (omitting GREATEST), touches
  // hold_until when raising so the next full run waits again, fails to double
  // after hold_until, doubles on a partial run, or leaves the row at normal.
  it('holds for 3x refusal duration, keeps the longer hold on a shorter refusal, then doubles on consecutive full runs and leaves partial runs alone', async () => {
    await withApiDatabaseTestFixture(async ({ runtime }) => {
      const clock = { now: NOW };
      const base = createJourneyLinkingEngine();
      let maxAllowed = 16;
      let refuseDurationMs = 5 * MINUTE;
      const engine: LinkingEngine = {
        ...base,
        link: (input) => {
          if (input.events.length > maxAllowed) {
            clock.now = new Date(clock.now.getTime() + refuseDurationMs);
            return Promise.resolve({
              kind: 'refused',
              refusal: 'too-large',
              detail: 'window exceeded test limit',
            });
          }
          return base.link(input);
        },
      };
      const { scope, sendCalls, linking } = await workspace(
        runtime,
        'hold',
        clock,
        { engine, maxCallsPerRun: 64 },
      );
      await sendCalls('hold', 66, NOW.getTime() - 5 * MINUTE);

      // Long refusal (5m) at 64 -> saves 32, hold_until = (NOW + 5m) + 15m = NOW + 20m.
      expect(await linking.link(scope)).toMatchObject({
        kind: 'fall-back',
        maxCalls: 64,
        next: { kind: 'whole', maxCalls: 32 },
      });
      const longHoldUntil = new Date(NOW.getTime() + 20 * MINUTE);
      expect(await windowLimitOf(runtime, scope)).toEqual({
        max_calls: 32,
        hold_until: longHoldUntil,
      });

      // Short refusal (10s) at 32 -> saves 16, but GREATEST keeps NOW + 20m
      // instead of shortening hold_until to (NOW + 5m10s) + 30s.
      refuseDurationMs = 10 * SECOND;
      expect(await linking.link(scope)).toMatchObject({
        kind: 'fall-back',
        maxCalls: 32,
        next: { kind: 'whole', maxCalls: 16 },
      });
      expect(await windowLimitOf(runtime, scope)).toEqual({
        max_calls: 16,
        hold_until: longHoldUntil,
      });

      // Full run past the short refusal's 30s hold but before longHoldUntil:
      // must NOT raise 16 -> 32.
      maxAllowed = 64;
      clock.now = new Date(NOW.getTime() + 10 * MINUTE);
      expect(await linking.link(scope)).toMatchObject({
        kind: 'linked',
        maxCalls: 16,
        newEvents: 16,
        hasMoreCalls: true,
      });
      expect(await windowLimitOf(runtime, scope)).toEqual({
        max_calls: 16,
        hold_until: longHoldUntil,
      });

      // Full run at longHoldUntil doubles 16 -> 32 without touching hold_until.
      clock.now = longHoldUntil;
      expect(await linking.link(scope)).toMatchObject({
        kind: 'linked',
        maxCalls: 16,
        newEvents: 16,
        hasMoreCalls: true,
      });
      expect(await windowLimitOf(runtime, scope)).toEqual({
        max_calls: 32,
        hold_until: longHoldUntil,
      });

      // Next full run immediately doubles 32 -> 64 and removes the row.
      expect(await linking.link(scope)).toMatchObject({
        kind: 'linked',
        maxCalls: 32,
        newEvents: 32,
        hasMoreCalls: true,
      });
      expect(await windowLimitOf(runtime, scope)).toBeNull();

      // Remaining 2 calls run at normal size 64.
      expect(await linking.link(scope)).toMatchObject({
        kind: 'linked',
        maxCalls: 64,
        newEvents: 2,
        hasMoreCalls: false,
      });

      // Partial run past hold_until leaves the saved size alone.
      const partial = await workspace(runtime, 'partial', clock, {
        maxCallsPerRun: 64,
      });
      await seedLimit(runtime, partial.scope, 32, NOW);
      await partial.sendCalls('partial', 4, clock.now.getTime() - 2 * MINUTE);
      expect(await partial.linking.link(partial.scope)).toMatchObject({
        kind: 'linked',
        maxCalls: 32,
        newEvents: 4,
        hasMoreCalls: false,
      });
      expect(await windowLimitOf(runtime, partial.scope)).toEqual({
        max_calls: 32,
        hold_until: NOW,
      });
    });
  });

  // Fails if someone leaves a floor-sized (16) row behind after a `proofs-only`
  // or `skip` run resolves a single bad call, or deletes a saved size above 16
  // when a read-budget `fittingStretch` ends in `proofs-only`.
  it.each(['proofs-only', 'skip'] as const)(
    'clears a floor-sized row when a single bad call ends as %s',
    async (ending) => {
      await withApiDatabaseTestFixture(async ({ runtime }) => {
        const clock = { now: NOW };
        const base = createJourneyLinkingEngine();
        const reported: Error[] = [];
        const engine: LinkingEngine = {
          ...base,
          link: (input) => {
            const hasPoison = input.events.some(
              (event) => event.id === `bad-${ending}-0`,
            );
            if (hasPoison && input.layer === 'inference')
              return Promise.resolve({
                kind: 'refused',
                refusal:
                  ending === 'proofs-only' ? 'too-large' : 'duplicate-span',
                detail: 'poison call refused',
              });
            return base.link(input);
          },
        };
        const { scope, sendCalls, linking } = await workspace(
          runtime,
          `bad-${ending}`,
          clock,
          {
            engine,
            maxCallsPerRun: 32,
            reportFailure: (error) => {
              reported.push(error);
            },
          },
        );
        await sendCalls(`bad-${ending}`, 33, NOW.getTime() - 5 * MINUTE);

        let attempt = undefined;
        let singleCallAttempt = undefined;
        for (let step = 0; step < 6; step += 1) {
          const outcome = await linking.link(scope, attempt);
          expect(outcome.kind).toBe('fall-back');
          if (outcome.kind !== 'fall-back')
            throw new Error('expected fall-back');
          if (outcome.next.kind === 'whole') attempt = outcome.next;
          else {
            singleCallAttempt = outcome.next;
            break;
          }
        }
        expect(singleCallAttempt?.kind).toBe(ending);
        expect((await windowLimitOf(runtime, scope))?.max_calls).toBe(16);

        const resolved = await linking.link(scope, singleCallAttempt);
        expect(resolved.kind).toBe(
          ending === 'proofs-only' ? 'linked' : 'skipped',
        );
        expect(await windowLimitOf(runtime, scope)).toBeNull();
        if (ending === 'skip')
          expect(reported).toEqual([expect.any(JourneyLinkRefusedError)]);

        expect(await linking.link(scope)).toMatchObject({
          kind: 'linked',
          maxCalls: 32,
          newEvents: 32,
          hasMoreCalls: false,
        });
      });
    },
  );

  // Fails if `proofs-only` deletes a saved window size above the floor (16)
  // that the read-budget fallback had nothing to do with.
  it('preserves a saved size above 16 when a call ends proofs-only by read budget', async () => {
    await withApiDatabaseTestFixture(async ({ runtime }) => {
      const clock = { now: NOW };
      const { scope, sendCalls, linking } = await workspace(
        runtime,
        'budget-po',
        clock,
        { maxCallsPerRun: 64, eventsPerRun: 2 },
      );
      // Link a 2-event journey first, then seed a saved cap of 32 (> 16).
      await sendCalls('bpo-a', 2, NOW.getTime() - 5 * MINUTE, 'shared-bpo');
      expect(await linking.link(scope)).toMatchObject({
        kind: 'linked',
        journeys: 1,
      });
      const holdUntil = new Date(NOW.getTime() + 10 * MINUTE);
      await seedLimit(runtime, scope, 32, holdUntil);

      // Next call reopens the 2-event journey -> 1 + 2 > eventsPerRun (2), so
      // fittingStretch halves to 1 call without a worker refusal and returns
      // proofs-only, which then stores standalone.
      await sendCalls('bpo-b', 1, NOW.getTime() - 4 * MINUTE, 'shared-bpo');
      const fallback = await linking.link(scope);
      expect(fallback).toMatchObject({
        kind: 'fall-back',
        refusal: 'too-large',
        next: { kind: 'proofs-only' },
      });
      if (fallback.kind !== 'fall-back') throw new Error('expected fall-back');
      expect(await linking.link(scope, fallback.next)).toMatchObject({
        kind: 'linked',
        newEvents: 1,
      });
      expect(await windowLimitOf(runtime, scope)).toEqual({
        max_calls: 32,
        hold_until: holdUntil,
      });
    });
  });

  // Fails if someone omits `workspace_id` when reading, raising, or deleting
  // a remembered window size within the same organization.
  it('isolates remembered window sizes across workspaces in the same organization', async () => {
    await withApiDatabaseTestFixture(async ({ runtime }) => {
      const clock = { now: NOW };
      const expired = new Date(NOW.getTime() - MINUTE);
      const one = await workspace(runtime, 'sameorg-1', clock, {
        maxCallsPerRun: 64,
      });
      const two = await workspace(runtime, 'sameorg-2', clock, {
        maxCallsPerRun: 64,
        inOrg: { orgId: one.scope.orgId, userId: one.userId },
      });
      await one.sendCalls('s1', 48, NOW.getTime() - 5 * MINUTE);
      await two.sendCalls('s2', 32, NOW.getTime() - 5 * MINUTE);

      // 1. Read isolation: both rows seeded with different sizes (16 vs 32) in
      // the same org, hold still active so neither changes on link.
      const future = new Date(NOW.getTime() + 10 * MINUTE);
      await seedLimit(runtime, two.scope, 32, future);
      await seedLimit(runtime, one.scope, 16, future);
      expect(await one.linking.link(one.scope)).toMatchObject({
        kind: 'linked',
        maxCalls: 16,
        newEvents: 16,
      });
      expect(await two.linking.link(two.scope)).toMatchObject({
        kind: 'linked',
        maxCalls: 32,
        newEvents: 32,
      });

      // 2. Raise isolation: both rows at 16 past hold_until; raising one must
      // leave two at 16.
      await seedLimit(runtime, one.scope, 16, expired);
      await seedLimit(runtime, two.scope, 16, expired);
      expect(await one.linking.link(one.scope)).toMatchObject({
        kind: 'linked',
        maxCalls: 16,
        newEvents: 16,
      });
      expect((await windowLimitOf(runtime, one.scope))?.max_calls).toBe(32);
      expect((await windowLimitOf(runtime, two.scope))?.max_calls).toBe(16);

      // 3. Delete isolation: both rows at 32 past hold_until; one reaches 64
      // and deletes its row, while two must keep its row at 32.
      await seedLimit(runtime, two.scope, 32, expired);
      await one.sendCalls('s1-more', 16, NOW.getTime() - 4 * MINUTE);
      expect(await one.linking.link(one.scope)).toMatchObject({
        kind: 'linked',
        maxCalls: 32,
        newEvents: 32,
      });
      expect(await windowLimitOf(runtime, one.scope)).toBeNull();
      expect((await windowLimitOf(runtime, two.scope))?.max_calls).toBe(32);
    });
  });

  // Fails if someone doubles unconditionally on every stored run instead of
  // checking `linkedCalls >= effectiveSaved`, or omits the CAS predicate
  // `WHERE max_calls = expectedMaxCalls` when raising a remembered cap.
  it('does not double twice when a step retries after committing or when max_calls already changed', async () => {
    await withApiDatabaseTestFixture(async ({ runtime }) => {
      const clock = { now: NOW };
      const expired = new Date(NOW.getTime() - MINUTE);
      const { scope, sendCalls, linking } = await workspace(
        runtime,
        'retry',
        clock,
        { maxCallsPerRun: 64 },
      );
      await seedLimit(runtime, scope, 16, expired);
      await sendCalls('retry', 34, NOW.getTime() - 5 * MINUTE);

      expect(
        await linking.link(scope, { kind: 'whole', maxCalls: 16 }),
      ).toMatchObject({ kind: 'linked', maxCalls: 16, newEvents: 16 });
      expect(await windowLimitOf(runtime, scope)).toEqual({
        max_calls: 32,
        hold_until: expired,
      });

      // Retrying the same step links 16 (< saved 32) and must NOT double to 64.
      expect(
        await linking.link(scope, { kind: 'whole', maxCalls: 16 }),
      ).toMatchObject({ kind: 'linked', maxCalls: 16, newEvents: 16 });
      expect(await windowLimitOf(runtime, scope)).toEqual({
        max_calls: 32,
        hold_until: expired,
      });

      // Concurrent change between read and post-commit raise: CAS keeps 16.
      const base = createJourneyLinkingEngine();
      const casScope: { current?: { orgId: string; workspaceId: string } } = {};
      const casEngine: LinkingEngine = {
        ...base,
        link: async (input) => {
          if (casScope.current !== undefined)
            await runtime.db
              .updateTable('journey_linking_window_limits')
              .set({ max_calls: 16 })
              .where('org_id', '=', casScope.current.orgId)
              .where('workspace_id', '=', casScope.current.workspaceId)
              .execute();
          return base.link(input);
        },
      };
      const cas = await workspace(runtime, 'cas', clock, {
        engine: casEngine,
        maxCallsPerRun: 128,
      });
      casScope.current = cas.scope;
      await seedLimit(runtime, cas.scope, 32, expired);
      await cas.sendCalls('cas', 32, NOW.getTime() - 2 * MINUTE);

      expect(await cas.linking.link(cas.scope)).toMatchObject({
        kind: 'linked',
        maxCalls: 32,
        newEvents: 32,
      });
      expect((await windowLimitOf(runtime, cas.scope))?.max_calls).toBe(16);
    });
  });

  // Fails if a database error while saving or clearing the remembered window
  // size throws out of `link()` (losing a refusal's outcome or a stored run)
  // or is swallowed without reporting a `JourneyLinkingWindowLimitError`.
  it('reports a failure to save or clear the window size without losing the refusal or stored run', async () => {
    await withApiDatabaseTestFixture(async ({ runtime }) => {
      const clock = { now: NOW };
      const base = createJourneyLinkingEngine();
      let refuse = true;
      const reported: Error[] = [];
      const engine: LinkingEngine = {
        ...base,
        link: (input) =>
          refuse
            ? Promise.resolve({
                kind: 'refused',
                refusal: 'too-large',
                detail: 'refused while limit table write fails',
              })
            : base.link(input),
      };
      const { scope, sendCalls, linking } = await workspace(
        runtime,
        'err',
        clock,
        {
          engine,
          maxCallsPerRun: 32,
          reportFailure: (error) => {
            reported.push(error);
          },
        },
      );
      await sendCalls('err', 18, NOW.getTime() - 5 * MINUTE);
      await seedLimit(runtime, scope, 16, new Date(NOW.getTime() - MINUTE));

      await sql`
        create or replace function fail_window_limit_write() returns trigger as $$
        begin
          raise exception 'window limit table write blocked by test';
        end;
        $$ language plpgsql;
        create trigger block_window_limit_write
          before insert or update or delete on journey_linking_window_limits
          for each row execute function fail_window_limit_write();
      `.execute(runtime.db);

      expect(await linking.link(scope)).toMatchObject({
        kind: 'fall-back',
        maxCalls: 16,
        next: { kind: 'whole', maxCalls: 8 },
      });
      expect(reported).toHaveLength(1);
      expect(reported[0]).toBeInstanceOf(JourneyLinkingWindowLimitError);
      expect(reported[0]?.cause).toBeInstanceOf(DatabaseQueryError);

      refuse = false;
      const stored = await linking.link(scope);
      expect(stored).toMatchObject({
        kind: 'linked',
        maxCalls: 16,
        newEvents: 16,
        hasMoreCalls: true,
      });
      if (stored.kind !== 'linked') throw new Error('expected linked');
      const runRow = await runtime.db
        .selectFrom('journey_linking_runs')
        .select('id')
        .where('org_id', '=', scope.orgId)
        .where('workspace_id', '=', scope.workspaceId)
        .where('id', '=', stored.runId)
        .executeTakeFirst();
      expect(runRow?.id).toBe(stored.runId);
      expect(reported).toHaveLength(2);
      expect(reported[1]).toBeInstanceOf(JourneyLinkingWindowLimitError);
      expect(reported[1]?.cause).toBeInstanceOf(DatabaseQueryError);
    });
  });
});
