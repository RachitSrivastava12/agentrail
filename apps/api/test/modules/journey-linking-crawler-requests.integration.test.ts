import { sql, type DatabaseRuntime } from '@agentrail/db';
import { ingestEventSchema, type IngestEvent } from '@agentrail/capture-schema';
import { describe, expect, it } from 'vitest';

import { createJourneyLinkingEngine } from '../../src/adapters/journey-linking/journey-linker-engine.js';
import { pipelineModeCaptureRouting } from '../../src/adapters/raw-store/capture-routing.js';
import { createPostgresRawStore } from '../../src/adapters/raw-store/postgres.js';
import { createJourneyIngestService } from '../../src/modules/journey-ingest/ingest-service.js';
import { insertSource } from '../../src/modules/journey-ingest/repository.js';
import { storedSecret } from '../../src/modules/journey-ingest/service.js';
import { createJourneyLinkingService } from '../../src/modules/journey-linking/service.js';
import {
  withDatabaseHooks,
  type DatabaseHooks,
} from '../../src/ports/database-hooks.js';
import type { RawEventStore } from '../../src/ports/raw-event-store.js';
import type { RawPipelineMode } from '../../src/ports/raw-pipeline.js';
import { insertActiveOrganizationGraph } from '../support/auth-tenancy-builders.js';
import { withApiDatabaseTestFixture } from '../support/database.js';
import { pairedEvent } from '../support/journey-paired-fixture.js';
import {
  addRawModeColumns,
  rawModeStorage as storage,
} from '../support/raw-mode-storage.js';

const NOW = new Date('2026-09-22T12:00:00.000Z');
const TEN_MINUTES = 10 * 60_000;
const CRAWLER = 'facebookexternalhit/1.1';

const crawled = '1'.repeat(32);
const signedIn = '2'.repeat(32);
const linkedAtTheEdge = '3'.repeat(32);
const proxied = '4'.repeat(32);

/** An app server's step inside a request something else received first. */
function appStep(
  id: string,
  traceId: string,
  userAgent: string,
  extra: Partial<IngestEvent> = {},
): IngestEvent {
  const base = pairedEvent(id, 0);
  // `strip` takes off what the collector fills in.
  return ingestEventSchema.strip().parse({
    ...base,
    start: NOW.getTime() - 60_000,
    end: NOW.getTime() - 59_980,
    actor: { ...base.actor, userAgent },
    span: {
      traceId,
      spanId: Buffer.from(id).toString('hex').padEnd(16, '0').slice(0, 16),
      parentSpanId: 'f'.repeat(16),
      kind: 'server',
      publicEntry: false,
      subtreeSpanIds: [],
      links: [],
    },
    ...extra,
  });
}

const edge = appStep('edge', linkedAtTheEdge, 'curl/8.7.1');
const EVENTS: readonly IngestEvent[] = [
  appStep('visit', crawled, CRAWLER),
  appStep('helper', crawled, 'node'),
  appStep('page', crawled, CRAWLER, { surface: 'browser' }),
  appStep('signed-in', signedIn, CRAWLER, {
    principal: { kind: 'user', id: 'user-1', actingUserId: null },
  }),
  appStep('its-helper', signedIn, 'node'),
  { ...edge, surface: 'edge', span: { ...edge.span!, parentSpanId: null } },
  appStep('behind-edge', linkedAtTheEdge, 'curl/8.7.1'),
  appStep('behind-proxy', proxied, CRAWLER),
];

/** Sends the events in one call, links them, and says what the run did. */
async function linkIn(core: DatabaseRuntime, mode: RawPipelineMode) {
  const graph = await insertActiveOrganizationGraph(core.db, {
    userExternalAuthId: `crawler-requests-${mode}`,
    orgExternalAuthId: `crawler-requests-${mode}-org`,
  });
  const scope = {
    orgId: graph.organization.id,
    workspaceId: graph.workspace.id,
  };
  const source = await insertSource(core.db, {
    ...scope,
    kind: 'edge',
    label: 'www edge',
    ...storedSecret('edge', `ajs_${mode.padEnd(43, 'x')}`),
    createdBy: graph.user.id,
    now: NOW,
  });
  await createJourneyIngestService({
    routing: pipelineModeCaptureRouting,
    observeAccepted: () => undefined,
    observeNotification: () => undefined,
    database: core.db,
    linkRequests: { eventsArrived: () => Promise.resolve() },
    reportFailure: (error) => {
      throw error;
    },
    now: () => NOW,
  }).ingest(
    { ...scope, sourceId: source.id, kind: source.kind, payloadCapture: false },
    {
      component: {
        name: 'agentrail-node',
        version: '0.1.0',
        surfaces: ['edge', 'http', 'browser'],
        hashKeyId: '0123456789abcdef',
      },
      events: [...EVENTS],
    },
    0,
  );
  await sql`
    update journey_ingest_calls set test_stored_at = received_at
    where org_id = ${scope.orgId} and workspace_id = ${scope.workspaceId}
  `.execute(core.db);
  await sql`
    update workspaces set test_raw_mode = ${mode}
    where org_id = ${scope.orgId} and id = ${scope.workspaceId}
  `.execute(core.db);

  const asked: unknown[] = [];
  // Every trace here but the proxy\x27s has an edge step stamped a crawler\x27s.
  const crawlerTraces: RawEventStore['crawlerTraces'] = (askedScope, input) => {
    asked.push({ ...askedScope, ...input });
    return Promise.resolve(
      new Set(input.traceIds.filter((traceId) => traceId !== proxied)),
    );
  };
  const outcome = await createJourneyLinkingService({
    database: withDatabaseHooks(core, { storage } as DatabaseHooks).db,
    engine: createJourneyLinkingEngine(),
    rawReader: {
      query: () => Promise.reject(new Error('not used')),
      streamQuery: () => {
        throw new Error('not used');
      },
      openRawStore: (executor) => ({
        ...createPostgresRawStore(executor),
        crawlerTraces,
      }),
    },
    reportFailure: (error) => {
      throw error;
    },
    now: () => NOW,
  }).link(scope);
  expect(outcome).toMatchObject({ kind: 'linked' });
  const members = await core.db
    .selectFrom('linked_journey_members')
    .select('event_id')
    .where('org_id', '=', scope.orgId)
    .where('workspace_id', '=', scope.workspaceId)
    .execute();
  const run = await core.db
    .selectFrom('journey_linking_runs')
    .select('telemetry')
    .where('org_id', '=', scope.orgId)
    .where('workspace_id', '=', scope.workspaceId)
    .executeTakeFirstOrThrow();
  return {
    scope,
    linked: members.map((member) => member.event_id).sort(),
    asked,
    telemetry: run.telemetry,
  };
}

describe("a crawler's request, once its edge step is dropped", () => {
  // Fails if someone links the app server's half of a crawler's visit again,
  // or drops with it a browser's step, a request with a sign-in, one whose
  // edge step this run links (a stamp made by an older rule), or one that only
  // a proxy opened; reads the store without its workspace or a time range; or
  // stops counting the steps dropped this way.
  it("drops the app server's steps of that request and no other", async () => {
    await withApiDatabaseTestFixture(async ({ runtime }) => {
      await addRawModeColumns(runtime.db);
      const run = await linkIn(runtime, 'clickhouse');
      expect(run.linked).toEqual([
        'behind-edge',
        'behind-proxy',
        'edge',
        'its-helper',
        'page',
        'signed-in',
      ]);
      expect(run.asked).toEqual([
        {
          ...run.scope,
          traceIds: [proxied, crawled],
          receivedFrom: new Date(NOW.getTime() - TEN_MINUTES),
          receivedTo: new Date(NOW.getTime() + TEN_MINUTES),
        },
      ]);
      expect(run.telemetry).toMatchObject({
        crawler_events: 0,
        crawler_server_events: 2,
      });
    });
  });

  // Fails if someone drops a crawler's steps in a mode that links them.
  it('links every step in every other mode, and asks nothing', async () => {
    await withApiDatabaseTestFixture(async ({ runtime }) => {
      await addRawModeColumns(runtime.db);
      for (const mode of ['postgres', 'dual', 'clickhouse_reads'] as const) {
        const run = await linkIn(runtime, mode);
        expect(run.linked).toEqual(EVENTS.map((event) => event.id).sort());
        expect(run.asked).toEqual([]);
        expect(run.telemetry).not.toHaveProperty('crawler_server_events');
      }
    });
  });
});
