import { sql, type DatabaseRuntime } from '@agentrail/db';
import type { IngestEvent } from '@agentrail/capture-schema';
import { describe, expect, it } from 'vitest';

import { createJourneyLinkingEngine } from '../../src/adapters/journey-linking/journey-linker-engine.js';
import { pipelineModeCaptureRouting } from '../../src/adapters/raw-store/capture-routing.js';
import { DatabaseQueryError } from '../../src/errors/database-error.js';
import { createJourneyIngestService } from '../../src/modules/journey-ingest/ingest-service.js';
import { insertSource } from '../../src/modules/journey-ingest/repository.js';
import { storedSecret } from '../../src/modules/journey-ingest/service.js';
import { linkedJourneyDetailSchema } from '../../src/modules/journey-linking/output.js';
import {
  JourneyLinkRefusedError,
  JourneyLinkingWindowLimitError,
  createJourneyLinkingService,
} from '../../src/modules/journey-linking/service.js';
import type { LinkingEngine } from '../../src/ports/linking-engine.js';
import { insertActiveOrganizationGraph } from '../support/auth-tenancy-builders.js';
import { withApiDatabaseTestFixture } from '../support/database.js';

// Exercise the default journey linker through the database-backed job.

const NOW = new Date('2026-09-22T12:00:00.000Z');
const MINUTE = 60_000;
const COMPONENT = {
  name: '@agentrail/edge',
  version: '0.1.0',
  surfaces: ['edge'],
  hashKeyId: '0123456789abcdef',
} as const;

/** A workspace with one live edge source, its collector and its linking job. */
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
    userExternalAuthId: `external-deterministic-${name}`,
    orgExternalAuthId: `external-deterministic-${name}-org`,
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
  const ingest = createJourneyIngestService({
    routing: pipelineModeCaptureRouting,
    observeAccepted: () => undefined,
    observeNotification: () => undefined,
    database: runtime.db,
    linkRequests: { eventsArrived: () => Promise.resolve() },
    reportFailure: (error) => {
      throw error;
    },
    now: () => clock.now,
  });
  const linking = createJourneyLinkingService({
    reportFailure:
      options?.reportFailure ??
      ((error) => {
        throw error;
      }),
    database: runtime.db,
    engine: options?.engine ?? createJourneyLinkingEngine(),
    ...(options?.maxCallsPerRun === undefined
      ? {}
      : { maxCallsPerRun: options.maxCallsPerRun }),
    now: () => clock.now,
  });
  const send = (events: readonly IngestEvent[]) =>
    ingest.ingest(
      source,
      {
        component: { ...COMPONENT, surfaces: [...COMPONENT.surfaces] },
        events: [...events],
      },
      0,
    );
  return { scope, send, linking };
}

/**
 * One request our edge saw. Every one comes from the same address with the
 * same User-Agent, so nothing but the session can tell two journeys apart.
 */
function edgeEvent(id: string, start: number, session: string): IngestEvent {
  return {
    schemaVersion: 1,
    id,
    surface: 'edge',
    kind: 'http.request',
    start,
    end: start + 12.5,
    clock: 'edge',
    emittedBy: 'argus',
    resource: { serviceName: 'www', serviceInstanceId: null },
    span: null,
    session: { id: session, previousId: null },
    http: {
      method: 'GET',
      host: 'www.example.com',
      path: `/${id}`,
      status: 200,
      location: null,
      contentType: 'text/html',
      linksOut: [],
      requestBytes: null,
      responseBytes: null,
      tool: null,
    },
    actor: {
      egress: 'egress-hash-1',
      userAgent: 'Claude-User',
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
    markers: { served: [], seen: [] },
    content: null,
    redactions: [],
  };
}

/** The workspace's journeys with their members, in id order. */
async function journeysOf(
  runtime: DatabaseRuntime,
  scope: { readonly orgId: string; readonly workspaceId: string },
) {
  const journeys = await runtime.db
    .selectFrom('linked_journeys')
    .select(['id', 'events', 'proven', 'inferred', 'actor_harness', 'detail'])
    .where('org_id', '=', scope.orgId)
    .where('workspace_id', '=', scope.workspaceId)
    .orderBy('id')
    .execute();
  const members = await runtime.db
    .selectFrom('linked_journey_members')
    .select(['event_id', 'journey_id', 'state'])
    .where('org_id', '=', scope.orgId)
    .where('workspace_id', '=', scope.workspaceId)
    .orderBy('event_id')
    .execute();
  return { journeys, members };
}

describe('the linking job on Core’s journey linker', () => {
  // Fails if someone links Core's journeys on anything but explicit keys
  // (here the address and User-Agent every step shares), stores an inferred
  // link or a behaviour read, or stops writing members with their journeys.
  it('joins a session’s steps into one proven journey, and never steps that share only an address and a User-Agent', async () => {
    await withApiDatabaseTestFixture(async ({ runtime }) => {
      const clock = { now: NOW };
      const { scope, send, linking } = await workspace(runtime, 'a', clock);
      const at = NOW.getTime() - 5 * MINUTE;
      await send([
        edgeEvent('a-1', at, 'session-a'),
        edgeEvent('a-2', at + 1_000, 'session-a'),
        edgeEvent('b-1', at + 2_000, 'session-b'),
      ]);

      const outcome = await linking.link(scope);

      expect(outcome).toMatchObject({ kind: 'linked', journeys: 2 });
      const { journeys, members } = await journeysOf(runtime, scope);
      expect(
        journeys.map(({ id, events, proven, inferred, actor_harness }) => ({
          id,
          events,
          proven,
          inferred,
          actor_harness,
        })),
      ).toEqual([
        {
          id: 'journey:a-1',
          events: 2,
          proven: 2,
          inferred: 0,
          actor_harness: null,
        },
        {
          id: 'journey:b-1',
          events: 1,
          proven: 1,
          inferred: 0,
          actor_harness: null,
        },
      ]);
      expect(members).toEqual([
        { event_id: 'a-1', journey_id: 'journey:a-1', state: 'proven' },
        { event_id: 'a-2', journey_id: 'journey:a-1', state: 'proven' },
        { event_id: 'b-1', journey_id: 'journey:b-1', state: 'proven' },
      ]);
      const detail = linkedJourneyDetailSchema.parse(journeys[0]?.detail);
      expect(detail.links.map((link) => [link.rule, link.status])).toEqual([
        ['session', 'active'],
      ]);
      const run = await runtime.db
        .selectFrom('journey_linking_runs')
        .select(['model', 'inference'])
        .where('workspace_id', '=', scope.workspaceId)
        .executeTakeFirstOrThrow();
      expect(run).toEqual({ model: null, inference: null });
    });
  });

  // Fails if someone stops reopening a stored journey by the keys a late
  // step shares with it (the step would start a journey of its own), or
  // links a pending call twice.
  it('reopens the stored journey a late step shares a session with, and links nothing again once nothing is pending', async () => {
    await withApiDatabaseTestFixture(async ({ runtime }) => {
      const clock = { now: NOW };
      const { scope, send, linking } = await workspace(runtime, 'late', clock);
      const at = NOW.getTime() - 5 * MINUTE;
      await send([edgeEvent('first', at, 'session-late')]);
      expect(await linking.link(scope)).toMatchObject({ kind: 'linked' });

      clock.now = new Date(NOW.getTime() + 2 * MINUTE);
      await send([edgeEvent('second', at + 3 * MINUTE, 'session-late')]);
      const reopened = await linking.link(scope);

      expect(reopened).toMatchObject({
        kind: 'linked',
        journeys: 1,
        newEvents: 1,
        events: 2,
      });
      const { journeys, members } = await journeysOf(runtime, scope);
      expect(journeys.map(({ id, events }) => ({ id, events }))).toEqual([
        { id: 'journey:first', events: 2 },
      ]);
      expect(members.map((member) => member.journey_id)).toEqual([
        'journey:first',
        'journey:first',
      ]);
      expect(await linking.link(scope)).toEqual({ kind: 'up-to-date' });
      expect((await journeysOf(runtime, scope)).journeys).toHaveLength(1);
    });
  });

  // Fails if someone lets a run read or reopen another workspace's journeys
  // by a key they share: two tenants' sessions may carry the same id.
  it('keeps two workspaces’ journeys apart when their steps carry the same session id', async () => {
    await withApiDatabaseTestFixture(
      async ({ runtime }) => {
        const clock = { now: NOW };
        const one = await workspace(runtime, 'one', clock);
        const two = await workspace(runtime, 'two', clock);
        const at = NOW.getTime() - 5 * MINUTE;
        await one.send([edgeEvent('one-1', at, 'shared-session')]);
        await two.send([edgeEvent('two-1', at + 1_000, 'shared-session')]);
        await one.linking.link(one.scope);
        await two.linking.link(two.scope);

        clock.now = new Date(NOW.getTime() + MINUTE);
        await two.send([edgeEvent('two-2', at + 2_000, 'shared-session')]);
        await two.linking.link(two.scope);

        const first = await journeysOf(runtime, one.scope);
        const second = await journeysOf(runtime, two.scope);
        expect(first.members.map((member) => member.event_id)).toEqual([
          'one-1',
        ]);
        expect(
          second.members.map((member) => [member.event_id, member.journey_id]),
        ).toEqual([
          ['two-1', 'journey:two-1'],
          ['two-2', 'journey:two-1'],
        ]);
      },
      { maxConnections: 2 },
    );
  });
});

/** The workspace's remembered whole-window call cap, as committed in PostgreSQL. */
async function windowLimitOf(
  runtime: DatabaseRuntime,
  scope: { readonly orgId: string; readonly workspaceId: string },
): Promise<number | null> {
  const row = await runtime.db
    .selectFrom('journey_linking_window_limits')
    .select('max_calls')
    .where('org_id', '=', scope.orgId)
    .where('workspace_id', '=', scope.workspaceId)
    .executeTakeFirst();
  return row?.max_calls ?? null;
}

/** Sends `count` separate calls, one unique-session event each, so call count equals new event count. */
async function sendCalls(
  send: (events: readonly IngestEvent[]) => Promise<unknown>,
  prefix: string,
  count: number,
  startAt: number,
) {
  for (let i = 0; i < count; i += 1) {
    await send([
      edgeEvent(
        `${prefix}-${String(i)}`,
        startAt + i * 100,
        `${prefix}-s-${String(i)}`,
      ),
    ]);
  }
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
          if (input.events.length > 4)
            return Promise.resolve({
              kind: 'refused',
              refusal: 'too-large',
              detail: 'window exceeded test limit',
            });
          return base.link(input);
        },
      };
      const { scope, send, linking } = await workspace(
        runtime,
        'small',
        clock,
        {
          engine,
          maxCallsPerRun: 8,
        },
      );
      await sendCalls(send, 'small', 8, NOW.getTime() - 5 * MINUTE);

      const refused = await linking.link(scope);
      expect(refused).toMatchObject({
        kind: 'fall-back',
        maxCalls: 8,
        next: { kind: 'whole', maxCalls: 4 },
      });
      expect(await windowLimitOf(runtime, scope)).toBe(4);

      // Fresh run (no explicit attempt) starts from the saved size, not 8.
      const fresh = await linking.link(scope);
      expect(fresh).toMatchObject({
        kind: 'linked',
        maxCalls: 4,
        newEvents: 4,
        hasMoreCalls: true,
      });
      expect(seenEventCounts).toEqual([8, 4]);

      // A saved value above maxCallsPerRun is capped at maxCallsPerRun.
      const capped = await workspace(runtime, 'capped', clock, {
        maxCallsPerRun: 4,
      });
      await runtime.db
        .insertInto('journey_linking_window_limits')
        .values({
          org_id: capped.scope.orgId,
          workspace_id: capped.scope.workspaceId,
          max_calls: 20,
        })
        .execute();
      await sendCalls(capped.send, 'capped', 6, NOW.getTime() - 5 * MINUTE);

      const cappedRun = await capped.linking.link(capped.scope);
      expect(cappedRun).toMatchObject({
        kind: 'linked',
        maxCalls: 4,
        newEvents: 4,
        hasMoreCalls: true,
      });
      expect(await windowLimitOf(runtime, capped.scope)).toBeNull();
    });
  });

  // Fails if someone does not double the remembered cap after a full stored
  // whole run, doubles it on a partial run that took fewer calls than the
  // saved cap, or leaves the row behind once doubling reaches the normal cap.
  it('doubles after a full stored run, leaves a partial run alone, and removes the value at normal size', async () => {
    await withApiDatabaseTestFixture(async ({ runtime }) => {
      const clock = { now: NOW };
      const base = createJourneyLinkingEngine();
      let maxAllowed = 2;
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
      const { scope, send, linking } = await workspace(runtime, 'grow', clock, {
        engine,
        maxCallsPerRun: 8,
      });
      await sendCalls(send, 'grow', 14, NOW.getTime() - 5 * MINUTE);

      // Refusals walk down 8 -> 4 -> 2.
      expect(await linking.link(scope)).toMatchObject({
        kind: 'fall-back',
        maxCalls: 8,
        next: { kind: 'whole', maxCalls: 4 },
      });
      expect(await windowLimitOf(runtime, scope)).toBe(4);
      expect(await linking.link(scope)).toMatchObject({
        kind: 'fall-back',
        maxCalls: 4,
        next: { kind: 'whole', maxCalls: 2 },
      });
      expect(await windowLimitOf(runtime, scope)).toBe(2);

      // Full run at 2 doubles 2 -> 4.
      maxAllowed = 8;
      expect(await linking.link(scope)).toMatchObject({
        kind: 'linked',
        maxCalls: 2,
        newEvents: 2,
        hasMoreCalls: true,
      });
      expect(await windowLimitOf(runtime, scope)).toBe(4);

      // Full run at 4 doubles 4 -> 8 (>= maxCallsPerRun), removing the row.
      expect(await linking.link(scope)).toMatchObject({
        kind: 'linked',
        maxCalls: 4,
        newEvents: 4,
        hasMoreCalls: true,
      });
      expect(await windowLimitOf(runtime, scope)).toBeNull();

      // Next fresh run starts at normal size 8 and links the remaining 8 calls.
      expect(await linking.link(scope)).toMatchObject({
        kind: 'linked',
        maxCalls: 8,
        newEvents: 8,
        hasMoreCalls: false,
      });

      // A partial run taking fewer calls than the saved size leaves it alone.
      const partial = await workspace(runtime, 'partial', clock, {
        maxCallsPerRun: 8,
      });
      await runtime.db
        .insertInto('journey_linking_window_limits')
        .values({
          org_id: partial.scope.orgId,
          workspace_id: partial.scope.workspaceId,
          max_calls: 4,
        })
        .execute();
      await sendCalls(partial.send, 'partial', 2, NOW.getTime() - 5 * MINUTE);

      expect(await partial.linking.link(partial.scope)).toMatchObject({
        kind: 'linked',
        maxCalls: 4,
        newEvents: 2,
        hasMoreCalls: false,
      });
      expect(await windowLimitOf(runtime, partial.scope)).toBe(4);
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
        const { scope, send, linking } = await workspace(
          runtime,
          `bad-${ending}`,
          clock,
          {
            engine,
            maxCallsPerRun: 4,
            reportFailure: (error) => {
              reported.push(error);
            },
          },
        );
        await sendCalls(send, `bad-${ending}`, 5, NOW.getTime() - 5 * MINUTE);

        // Halve 4 -> 2 -> 1 -> proofs-only/skip for call 0.
        const first = await linking.link(scope);
        expect(first).toMatchObject({
          kind: 'fall-back',
          next: { kind: 'whole', maxCalls: 2 },
        });
        const second = await linking.link(scope);
        expect(second).toMatchObject({
          kind: 'fall-back',
          next: { kind: 'whole', maxCalls: 1 },
        });
        expect(await windowLimitOf(runtime, scope)).toBe(1);

        const third = await linking.link(scope);
        expect(third.kind).toBe('fall-back');
        if (third.kind !== 'fall-back') throw new Error('expected fall-back');
        expect(third.next.kind).toBe(ending);
        // Still 1 before the single-call resolution stores.
        expect(await windowLimitOf(runtime, scope)).toBe(1);

        const resolved = await linking.link(scope, third.next);
        expect(resolved.kind).toBe(
          ending === 'proofs-only' ? 'linked' : 'skipped',
        );
        // Cleared once the single bad call is stored.
        expect(await windowLimitOf(runtime, scope)).toBeNull();
        if (ending === 'skip')
          expect(reported).toEqual([expect.any(JourneyLinkRefusedError)]);

        // The remaining 4 healthy calls link in one normal-sized run.
        expect(await linking.link(scope)).toMatchObject({
          kind: 'linked',
          maxCalls: 4,
          newEvents: 4,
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
        maxCallsPerRun: 4,
      });
      const two = await workspace(runtime, 'iso-two', clock, {
        maxCallsPerRun: 4,
      });
      await sendCalls(one.send, 'iso-one', 4, NOW.getTime() - 5 * MINUTE);
      await sendCalls(two.send, 'iso-two', 4, NOW.getTime() - 5 * MINUTE);

      expect(await one.linking.link(one.scope)).toMatchObject({
        kind: 'fall-back',
        next: { kind: 'whole', maxCalls: 2 },
      });
      expect(await windowLimitOf(runtime, one.scope)).toBe(2);
      expect(await windowLimitOf(runtime, two.scope)).toBeNull();

      expect(await two.linking.link(two.scope)).toMatchObject({
        kind: 'linked',
        maxCalls: 4,
        newEvents: 4,
        hasMoreCalls: false,
      });
      expect(await windowLimitOf(runtime, one.scope)).toBe(2);
      expect(await windowLimitOf(runtime, two.scope)).toBeNull();
    });
  });

  // Fails if someone doubles the stored value unconditionally on every stored
  // run instead of comparing against the saved size, letting a retried step
  // double twice for one stored run.
  it('does not double twice when a step retries after committing', async () => {
    await withApiDatabaseTestFixture(async ({ runtime }) => {
      const clock = { now: NOW };
      const { scope, send, linking } = await workspace(
        runtime,
        'retry',
        clock,
        {
          maxCallsPerRun: 8,
        },
      );
      await runtime.db
        .insertInto('journey_linking_window_limits')
        .values({
          org_id: scope.orgId,
          workspace_id: scope.workspaceId,
          max_calls: 2,
        })
        .execute();
      await sendCalls(send, 'retry', 6, NOW.getTime() - 5 * MINUTE);

      // Step runs with explicit { kind: 'whole', maxCalls: 2 } and doubles 2 -> 4.
      expect(
        await linking.link(scope, { kind: 'whole', maxCalls: 2 }),
      ).toMatchObject({
        kind: 'linked',
        maxCalls: 2,
        newEvents: 2,
        hasMoreCalls: true,
      });
      expect(await windowLimitOf(runtime, scope)).toBe(4);

      // Retrying the same step with { kind: 'whole', maxCalls: 2 } only links 2
      // calls (< saved 4) and must NOT double 4 -> 8.
      expect(
        await linking.link(scope, { kind: 'whole', maxCalls: 2 }),
      ).toMatchObject({
        kind: 'linked',
        maxCalls: 2,
        newEvents: 2,
        hasMoreCalls: true,
      });
      expect(await windowLimitOf(runtime, scope)).toBe(4);

      // Retrying once nothing is pending returns up-to-date and leaves 4 alone.
      expect(await linking.link(scope)).toMatchObject({
        kind: 'linked',
        maxCalls: 4,
        newEvents: 2,
        hasMoreCalls: false,
      });
      expect(await linking.link(scope)).toEqual({ kind: 'up-to-date' });
      expect(await windowLimitOf(runtime, scope)).toBe(4);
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
      const { scope, send, linking } = await workspace(runtime, 'cont', clock, {
        engine,
        maxCallsPerRun: 8,
      });
      await sendCalls(send, 'cont', 6, NOW.getTime() - 5 * MINUTE);

      // In-flight continuation arrives with no saved row: links exactly 3 calls.
      expect(
        await linking.link(scope, { kind: 'whole', maxCalls: 3 }),
      ).toMatchObject({
        kind: 'linked',
        maxCalls: 3,
        newEvents: 3,
        hasMoreCalls: true,
      });
      expect(await windowLimitOf(runtime, scope)).toBeNull();

      // In-flight continuation refused at 3 saves ceil(3/2) = 2 and hands it on.
      refuse = true;
      expect(
        await linking.link(scope, { kind: 'whole', maxCalls: 3 }),
      ).toMatchObject({
        kind: 'fall-back',
        maxCalls: 3,
        next: { kind: 'whole', maxCalls: 2 },
      });
      expect(await windowLimitOf(runtime, scope)).toBe(2);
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
      const { scope, send, linking } = await workspace(runtime, 'err', clock, {
        engine,
        maxCallsPerRun: 4,
        reportFailure: (error) => {
          reported.push(error);
        },
      });
      await sendCalls(send, 'err', 4, NOW.getTime() - 5 * MINUTE);

      // Seed a saved row first so the later stored run attempts to clear it.
      await runtime.db
        .insertInto('journey_linking_window_limits')
        .values({
          org_id: scope.orgId,
          workspace_id: scope.workspaceId,
          max_calls: 2,
        })
        .execute();

      // Make every write to journey_linking_window_limits fail in PostgreSQL.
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
        maxCalls: 2,
        next: { kind: 'whole', maxCalls: 1 },
      });
      expect(reported).toHaveLength(1);
      expect(reported[0]).toBeInstanceOf(JourneyLinkingWindowLimitError);
      expect(reported[0]?.cause).toBeInstanceOf(DatabaseQueryError);

      // 2. Stored run survives a clear failure (committed in DB + returned) and reports the error.
      refuse = false;
      const stored = await linking.link(scope);
      expect(stored).toMatchObject({
        kind: 'linked',
        maxCalls: 2,
        newEvents: 2,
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
