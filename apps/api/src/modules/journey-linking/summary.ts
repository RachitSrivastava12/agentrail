import { type LinkageEvent } from '@agentrail/capture-schema';
import type { JourneyAttribution } from '@agentrail/contracts';

import {
  NO_BEHAVIOUR,
  type JourneyBehaviour,
  type LinkingEngine,
} from '../../ports/linking-engine.js';
import { actorStepOf, signedInOf, type ActorStep } from './actors.js';
import { identityOf, namedAgentOf, type JourneyIdentity } from './identity.js';
import {
  InconsistentLinkageError,
  type LinkedJourneyDetail,
} from './output.js';
import { provenGroupsOf, provenMembersOf } from './proof-path.js';
import { stepsOf } from './views.js';

export interface JourneySummary {
  readonly entryEventId: string;
  readonly identity: JourneyIdentity;
  /** The behaviour read, including any fallback-harness observed model. */
  readonly read: JourneyBehaviour;
  /** Its proven steps, as who walked it is read from them. */
  readonly proven: readonly ActorStep[];
}

/** The events under these ids, which a journey's members name. */
function eventsUnder(
  eventIds: readonly string[],
  eventById: ReadonlyMap<string, LinkageEvent>,
): LinkageEvent[] {
  return eventIds.map((eventId) => {
    const event = eventById.get(eventId);
    if (event === undefined)
      throw new InconsistentLinkageError(
        'A linked journey holds an event the run did not read.',
      );
    return event;
  });
}

/** Reads a journey's event as naming does, with who drove it. */
function stepReaderOf(detail: LinkedJourneyDetail) {
  // Stored without drivers: none of its steps was read for one.
  const drivers = new Map(
    (detail.drivers ?? []).map((driver) => [driver.eventId, driver.kind]),
  );
  return (event: LinkageEvent) =>
    actorStepOf(event, drivers.get(event.id) ?? null);
}

/**
 * Where a journey begins and who walked it, as its row keeps them for the
 * members' list, worked out once when it is linked: its first step in the
 * journey's order, which is not its anchor when a later step signed in, and
 * who it is (`identity.ts`), from its proven steps alone, their drivers
 * among them: those joined to its anchor by proof, held or not. A step
 * joined by inference shows in the journey and names nothing of it. Where
 * its harness is named and its behaviour read named no model, the engine
 * may still name the one its proven steps show (`observedModel`).
 */
export function summaryOf(
  detail: LinkedJourneyDetail,
  eventById: ReadonlyMap<string, LinkageEvent>,
  read: JourneyBehaviour | undefined,
  engine: Pick<LinkingEngine, 'observedModel'>,
): JourneySummary {
  if (read === undefined)
    throw new InconsistentLinkageError(
      'A linked journey came back from the linker with no behaviour read.',
    );
  const members = eventsUnder(
    detail.journey.events.map(({ eventId }) => eventId),
    eventById,
  );
  const [entry] = stepsOf(detail, members);
  // The engine makes no journey without a member.
  if (entry === undefined)
    throw new InconsistentLinkageError('A linked journey has no steps.');
  const stepOf = stepReaderOf(detail);
  const byProof = provenMembersOf(detail.journey, detail.links);
  const every = members.map(stepOf);
  const provenEvents = members.filter(({ id }) => byProof.has(id));
  const proven = provenEvents.map(stepOf);
  let identity = identityOf(proven, read, every);
  let resolvedRead = read;
  if (
    read.model === null &&
    identity.harness?.state === 'named' &&
    identity.harness.name !== null
  ) {
    const observed = engine.observedModel({
      provenEvents,
      clockOffsets: detail.clockOffsets,
      harness: identity.harness.name,
    });
    if (observed !== null) {
      resolvedRead = { ...read, model: observed };
      identity = {
        ...identity,
        model: { name: observed.name, basis: 'observed', p: observed.p },
      };
    }
  }
  return {
    entryEventId: entry.eventId,
    identity,
    read: resolvedRead,
    proven,
  };
}

/**
 * What the journey's own name does not say, as it covers only the steps
 * proven to its anchor: how many those are, whatever their state; the agents
 * its other proven groups name, each group named by the same rules from its
 * own steps; and whether its sign-in (`signedIn`, its row's) is on a step
 * proven to its anchor. Groups of one name and basis are counted together.
 * The engine read the wire of the anchor's group alone, so the others are
 * named without it.
 */
export function attributionOf(
  detail: LinkedJourneyDetail,
  eventById: ReadonlyMap<string, LinkageEvent>,
  signedIn: boolean,
): JourneyAttribution {
  const stepOf = stepReaderOf(detail);
  const { eventId: anchor } = detail.journey.anchor;
  const groups = provenGroupsOf(detail.journey, detail.links);
  const own = groups.find((group) => group.includes(anchor));
  if (own === undefined)
    throw new InconsistentLinkageError(
      'A stored journey does not hold its anchor.',
    );
  const signInProven =
    signedIn && signedInOf(eventsUnder(own, eventById).map(stepOf));
  const others = new Map<string, JourneyAttribution['otherAgents'][number]>();
  for (const group of groups) {
    if (group === own) continue;
    const steps = eventsUnder(group, eventById).map(stepOf);
    const named = namedAgentOf(identityOf(steps, NO_BEHAVIOUR, steps));
    if (named === null) continue;
    const key = JSON.stringify([named.name, named.basis]);
    const held = others.get(key);
    if (held === undefined) others.set(key, { ...named, steps: steps.length });
    else held.steps += steps.length;
  }
  return {
    steps: own.length,
    otherAgents: [...others.values()],
    signedIn: signedIn ? (signInProven ? 'proven' : 'inferred') : null,
  };
}
