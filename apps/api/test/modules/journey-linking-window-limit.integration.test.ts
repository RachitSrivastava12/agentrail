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
import { insertActiveOrganizationGraph } from '../support/auth-tenancy-builders.js';
import { withApiDatabaseTestFixture } from '../support/database.js';
import { baseEvent } from '../support/journey-paired-fixture.js';

const NOW = new Date('2026-09-22T12:00:00.000Z');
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

/** A workspace with one edge source, its collector, and its linking service. */
async function workspace(
  runtime: DatabaseRuntime,
  name: string,
  clock: { now: Date },
  options?: {
    readonly engine?: LinkingEngine;
    readonly maxCallsPerRun?: number;
    readonly reportFailure?: (error: Error) => void;
  },
) {
  const graph = await insertActiveOrganizationGraph(runtime.db, {
    userExternalAuthId: `external-window-limit-${name}`,
    orgExternalAuthId: `external-window-limit-${name}-org`,
  });
  const scope = {
    orgId: graph.organization.id,
    workspaceId: graph.workspace.id,
  };
  const row = await insertSource(runtime.db, {
    ...scope,
    kind: 'edge',
    label: 'www edge',
    ...storedSecret('edge', `ajs_${name.padEnd(43, 'x')}`),
    createdBy: graph.user.id,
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
    now: () => clock.now,
  });
  const sendCalls = async (prefix: string, count: number, startAt: number) => {
    for (let i = 0; i < count; i += 1) {
      const event: IngestEvent = {
        ...EVENT_TEMPLATE,
        id: `${prefix}-${String(i)}`,
        start: startAt + i * 100,
        end: startAt + i * 100 + 12.5,
        session: { id: `${prefix}-s-${String(i)}`, previousId: null },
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
  return { scope, sendCalls, linking };
}

async function windowLimitOf(
  runtime: DatabaseRuntime,
  scope: { readonly orgId: string; readonly workspaceId: string },
) {
  const row = await runtime.db
    .selectFrom('journey_linking_window_limits')
    .select(['max_calls', 'refused_at'])
    .where('org_id', '=', scope.orgId)
    .where('workspace_id', '=', scope.workspaceId)
    .executeTakeFirst();
  return row ?? null;
}

describe('remembering a workspace’s linking window size after a refusal', () => {
  // Fails if someone forgets to save the halved call cap on a refused whole
  // attempt, ignores the saved cap on a fresh run with no explicit attempt,
  // or lets a saved cap exceed the normal size (`maxCallsPerRun`).
  it('starts a fresh run small after a refusal and caps any saved value at the normal size', async () => {
    await withApiDatabaseTestFixture(async ({ runtime }) => {
      const clock = { now: NOW };
      const base = createJourneyLinkingEngine();
      const seenEventCounts: number[] = [];
      const engine: LinkingEngine = {
        ...base,
        link: (input) => {
          seenEventCounts.push(input.events.length);
          if (input.events.length > 16)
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
        'small',
        clock,
        { engine, maxCallsPerRun: 32 },
      );
      await sendCalls('small', 32, NOW.getTime() - 5 * MINUTE);

      const refused = await linking.link(scope);
      expect(refused).toMatchObject({
        kind: 'fall-back',
        maxCalls: 32,
        next: { kind: 'whole', maxCalls: 16 },
      });
      expect(await windowLimitOf(runtime, scope)).toEqual({
        max_calls: 16,
        refused_at: NOW,
      });

      // Fresh run (no explicit attempt) starts from the saved size, not 32.
      const fresh = await linking.link(scope);
      expect(fresh).toMatchObject({
        kind: 'linked',
        maxCalls: 16,
        newEvents: 16,
        hasMoreCalls: true,
      });
      expect(seenEventCounts).toEqual([32, 16]);

      // A saved value above maxCallsPerRun is capped at maxCallsPerRun.
      const capped = await workspace(runtime, 'capped', clock, {
        maxCallsPerRun: 20,
      });
      await runtime.db
        .insertInto('journey_linking_window_limits')
        .values({
          org_id: capped.scope.orgId,
          workspace_id: capped.scope.workspaceId,
          max_calls: 40,
          refused_at: new Date(NOW.getTime() - 20 * MINUTE),
        })
        .execute();
      await capped.sendCalls('capped', 22, NOW.getTime() - 5 * MINUTE);

      const cappedRun = await capped.linking.link(capped.scope);
      expect(cappedRun).toMatchObject({
        kind: 'linked',
        maxCalls: 20,
        newEvents: 20,
        hasMoreCalls: true,
      });
      expect(await windowLimitOf(runtime, capped.scope)).toBeNull();
    });
  });

  // Fails if someone saves a remembered cap below the floor of 16 (clamping
  // a refused two-call window to 1 instead of 16), changes `next` away from 1,
  // or saves a row when `maxCallsPerRun` is already at or below 16.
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

      // Refused two-call window hands on 1, but remembers 16 for fresh runs.
      expect(
        await linking.link(scope, { kind: 'whole', maxCalls: 2 }),
      ).toMatchObject({
        kind: 'fall-back',
        maxCalls: 2,
        next: { kind: 'whole', maxCalls: 1 },
      });
      expect(await windowLimitOf(runtime, scope)).toEqual({
        max_calls: 16,
        refused_at: NOW,
      });

      refuse = false;
      expect(await linking.link(scope)).toMatchObject({
        kind: 'linked',
        maxCalls: 16,
        newEvents: 16,
        hasMoreCalls: true,
      });

      // When maxCallsPerRun is at or below the floor (16), nothing is saved.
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

  // Fails if someone doubles inside the 15-minute hold after the last refusal,
  // fails to double after 15 minutes, resets `refused_at` on raise so the next
  // full run waits another 15 minutes, fails to reset the 15 minutes on a new
  // refusal, doubles on a partial run, or leaves the row behind at normal size.
  it('holds the saved size for 15 minutes after refusal, then doubles on consecutive full runs and leaves partial runs alone', async () => {
    await withApiDatabaseTestFixture(async ({ runtime }) => {
      const clock = { now: NOW };
      const base = createJourneyLinkingEngine();
      let maxAllowed = 16;
      const engine: LinkingEngine = {
        ...base,
        link: (input) => {
          if (input.events.length > maxAllowed)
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
        'grow',
        clock,
        { engine, maxCallsPerRun: 64 },
      );
      await sendCalls('grow', 66, NOW.getTime() - 5 * MINUTE);

      // Refusals walk down 64 -> 32 -> 16 at NOW.
      expect(await linking.link(scope)).toMatchObject({
        kind: 'fall-back',
        maxCalls: 64,
        next: { kind: 'whole', maxCalls: 32 },
      });
      expect(await linking.link(scope)).toMatchObject({
        kind: 'fall-back',
        maxCalls: 32,
        next: { kind: 'whole', maxCalls: 16 },
      });
      expect(await windowLimitOf(runtime, scope)).toEqual({
        max_calls: 16,
        refused_at: NOW,
      });

      // Full run inside the 15-minute hold (14m later) leaves size at 16.
      maxAllowed = 64;
      clock.now = new Date(NOW.getTime() + 14 * MINUTE);
      expect(await linking.link(scope)).toMatchObject({
        kind: 'linked',
        maxCalls: 16,
        newEvents: 16,
        hasMoreCalls: true,
      });
      expect(await windowLimitOf(runtime, scope)).toEqual({
        max_calls: 16,
        refused_at: NOW,
      });

      // Full run at 15 minutes doubles 16 -> 32 and does not touch refused_at.
      clock.now = new Date(NOW.getTime() + 15 * MINUTE);
      expect(await linking.link(scope)).toMatchObject({
        kind: 'linked',
        maxCalls: 16,
        newEvents: 16,
        hasMoreCalls: true,
      });
      expect(await windowLimitOf(runtime, scope)).toEqual({
        max_calls: 32,
        refused_at: NOW,
      });

      // Next full run immediately (same timestamp) doubles 32 -> 64 and removes row.
      expect(await linking.link(scope)).toMatchObject({
        kind: 'linked',
        maxCalls: 32,
        newEvents: 32,
        hasMoreCalls: true,
      });
      expect(await windowLimitOf(runtime, scope)).toBeNull();

      // Next fresh run starts at normal size 64 and links the remaining 2 calls.
      expect(await linking.link(scope)).toMatchObject({
        kind: 'linked',
        maxCalls: 64,
        newEvents: 2,
        hasMoreCalls: false,
      });

      // A new refusal starts a fresh 15-minute hold from the new refusal time.
      const reRefused = await workspace(runtime, 'reref', clock, {
        engine,
        maxCallsPerRun: 64,
      });
      await reRefused.sendCalls('reref', 32, clock.now.getTime() - 2 * MINUTE);
      await runtime.db
        .insertInto('journey_linking_window_limits')
        .values({
          org_id: reRefused.scope.orgId,
          workspace_id: reRefused.scope.workspaceId,
          max_calls: 32,
          refused_at: NOW,
        })
        .execute();
      maxAllowed = 16;
      const secondRefusalAt = new Date(NOW.getTime() + 20 * MINUTE);
      clock.now = secondRefusalAt;
      expect(await reRefused.linking.link(reRefused.scope)).toMatchObject({
        kind: 'fall-back',
        maxCalls: 32,
        next: { kind: 'whole', maxCalls: 16 },
      });
      expect(await windowLimitOf(runtime, reRefused.scope)).toEqual({
        max_calls: 16,
        refused_at: secondRefusalAt,
      });
      maxAllowed = 64;
      clock.now = new Date(secondRefusalAt.getTime() + 10 * MINUTE);
      expect(await reRefused.linking.link(reRefused.scope)).toMatchObject({
        kind: 'linked',
        maxCalls: 16,
        newEvents: 16,
      });
      expect(await windowLimitOf(runtime, reRefused.scope)).toEqual({
        max_calls: 16,
        refused_at: secondRefusalAt,
      });

      // A partial run after 15 minutes leaves the saved size alone.
      const partial = await workspace(runtime, 'partial', clock, {
        maxCallsPerRun: 64,
      });
      await runtime.db
        .insertInto('journey_linking_window_limits')
        .values({
          org_id: partial.scope.orgId,
          workspace_id: partial.scope.workspaceId,
          max_calls: 32,
          refused_at: NOW,
        })
        .execute();
      await partial.sendCalls('partial', 4, clock.now.getTime() - 2 * MINUTE);
      expect(await partial.linking.link(partial.scope)).toMatchObject({
        kind: 'linked',
        maxCalls: 32,
        newEvents: 4,
        hasMoreCalls: false,
      });
      expect(await windowLimitOf(runtime, partial.scope)).toEqual({
        max_calls: 32,
        refused_at: NOW,
      });
    });
  });

  // Fails if someone leaves a workspace's remembered cap small after a
  // `proofs-only` or `skip` run resolves a single bad call.
  it.each(['proofs-only', 'skip'] as const)(
    'clears the remembered size when a single bad call ends as %s',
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

        // Halve 32 -> 16 -> 8 -> 4 -> 2 -> 1 -> proofs-only/skip for call 0.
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

        // Remaining 32 healthy calls link in one normal-sized run.
        expect(await linking.link(scope)).toMatchObject({
          kind: 'linked',
          maxCalls: 32,
          newEvents: 32,
          hasMoreCalls: false,
        });
      });
    },
  );

  // Fails if someone omits `org_id` or `workspace_id` when reading, saving,
  // or clearing the remembered window size, letting one workspace's refusal
  // shrink another.
  it('isolates remembered window sizes across workspaces', async () => {
    await withApiDatabaseTestFixture(async ({ runtime }) => {
      const clock = { now: NOW };
      const base = createJourneyLinkingEngine();
      const refuseAll: LinkingEngine = {
        ...base,
        link: () =>
          Promise.resolve({
            kind: 'refused',
            refusal: 'too-large',
            detail: 'refused for workspace one',
          }),
      };
      const one = await workspace(runtime, 'iso-one', clock, {
        engine: refuseAll,
        maxCallsPerRun: 32,
      });
      const two = await workspace(runtime, 'iso-two', clock, {
        maxCallsPerRun: 32,
      });
      await one.sendCalls('iso-one', 32, NOW.getTime() - 5 * MINUTE);
      await two.sendCalls('iso-two', 32, NOW.getTime() - 5 * MINUTE);

      expect(await one.linking.link(one.scope)).toMatchObject({
        kind: 'fall-back',
        next: { kind: 'whole', maxCalls: 16 },
      });
      expect((await windowLimitOf(runtime, one.scope))?.max_calls).toBe(16);
      expect(await windowLimitOf(runtime, two.scope)).toBeNull();

      expect(await two.linking.link(two.scope)).toMatchObject({
        kind: 'linked',
        maxCalls: 32,
        newEvents: 32,
        hasMoreCalls: false,
      });
      expect((await windowLimitOf(runtime, one.scope))?.max_calls).toBe(16);
      expect(await windowLimitOf(runtime, two.scope)).toBeNull();
    });
  });

  // Fails if someone doubles unconditionally on every stored run instead of
  // checking `linkedCalls >= effectiveSaved`, or omits the CAS predicate
  // `WHERE max_calls = expectedMaxCalls` when raising a remembered cap.
  it('does not double twice when a step retries after committing or when max_calls already changed', async () => {
    await withApiDatabaseTestFixture(async ({ runtime }) => {
      const clock = { now: new Date(NOW.getTime() + 15 * MINUTE) };
      const { scope, sendCalls, linking } = await workspace(
        runtime,
        'retry',
        clock,
        { maxCallsPerRun: 64 },
      );
      await runtime.db
        .insertInto('journey_linking_window_limits')
        .values({
          org_id: scope.orgId,
          workspace_id: scope.workspaceId,
          max_calls: 16,
          refused_at: NOW,
        })
        .execute();
      await sendCalls('retry', 34, clock.now.getTime() - 5 * MINUTE);

      // Past the 15-minute hold: explicit { kind: 'whole', maxCalls: 16 } doubles 16 -> 32.
      expect(
        await linking.link(scope, { kind: 'whole', maxCalls: 16 }),
      ).toMatchObject({
        kind: 'linked',
        maxCalls: 16,
        newEvents: 16,
        hasMoreCalls: true,
      });
      expect(await windowLimitOf(runtime, scope)).toEqual({
        max_calls: 32,
        refused_at: NOW,
      });

      // Retrying the same step with { kind: 'whole', maxCalls: 16 } still past
      // the hold links 16 calls (< saved 32) and must NOT double 32 -> 64.
      expect(
        await linking.link(scope, { kind: 'whole', maxCalls: 16 }),
      ).toMatchObject({
        kind: 'linked',
        maxCalls: 16,
        newEvents: 16,
        hasMoreCalls: true,
      });
      expect(await windowLimitOf(runtime, scope)).toEqual({
        max_calls: 32,
        refused_at: NOW,
      });

      // Verify CAS: if max_calls changed in DB between read and post-commit
      // raise (e.g. lowered to 16), the finishing run must not clobber it.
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
      await runtime.db
        .insertInto('journey_linking_window_limits')
        .values({
          org_id: cas.scope.orgId,
          workspace_id: cas.scope.workspaceId,
          max_calls: 32,
          refused_at: NOW,
        })
        .execute();
      await cas.sendCalls('cas', 32, clock.now.getTime() - 2 * MINUTE);

      expect(await cas.linking.link(cas.scope)).toMatchObject({
        kind: 'linked',
        maxCalls: 32,
        newEvents: 32,
      });
      expect((await windowLimitOf(runtime, cas.scope))?.max_calls).toBe(16);
    });
  });

  // Fails if someone ignores an explicit whole attempt from an in-flight
  // continuation or breaks when no remembered row exists yet.
  it('honors an in-flight continuation attempt with or without a saved row', async () => {
    await withApiDatabaseTestFixture(async ({ runtime }) => {
      const clock = { now: NOW };
      const base = createJourneyLinkingEngine();
      let refuse = false;
      const engine: LinkingEngine = {
        ...base,
        link: (input) =>
          refuse
            ? Promise.resolve({
                kind: 'refused',
                refusal: 'too-large',
                detail: 'continuation refused',
              })
            : base.link(input),
      };
      const { scope, sendCalls, linking } = await workspace(
        runtime,
        'cont',
        clock,
        { engine, maxCallsPerRun: 64 },
      );
      await sendCalls('cont', 38, NOW.getTime() - 5 * MINUTE);

      expect(
        await linking.link(scope, { kind: 'whole', maxCalls: 4 }),
      ).toMatchObject({
        kind: 'linked',
        maxCalls: 4,
        newEvents: 4,
        hasMoreCalls: true,
      });
      expect(await windowLimitOf(runtime, scope)).toBeNull();

      refuse = true;
      expect(
        await linking.link(scope, { kind: 'whole', maxCalls: 34 }),
      ).toMatchObject({
        kind: 'fall-back',
        maxCalls: 34,
        next: { kind: 'whole', maxCalls: 17 },
      });
      expect((await windowLimitOf(runtime, scope))?.max_calls).toBe(17);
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

      await runtime.db
        .insertInto('journey_linking_window_limits')
        .values({
          org_id: scope.orgId,
          workspace_id: scope.workspaceId,
          max_calls: 16,
          refused_at: new Date(NOW.getTime() - 20 * MINUTE),
        })
        .execute();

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

      // 1. Refusal outcome survives a save failure and reports the error.
      const refused = await linking.link(scope);
      expect(refused).toMatchObject({
        kind: 'fall-back',
        maxCalls: 16,
        next: { kind: 'whole', maxCalls: 8 },
      });
      expect(reported).toHaveLength(1);
      expect(reported[0]).toBeInstanceOf(JourneyLinkingWindowLimitError);
      expect(reported[0]?.cause).toBeInstanceOf(DatabaseQueryError);

      // 2. Stored run (past the 15-minute hold) survives a clear failure and reports.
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
