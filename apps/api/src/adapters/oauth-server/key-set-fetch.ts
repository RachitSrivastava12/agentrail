import { lru } from 'tiny-lru';

/**
 * How a sign-in server reads the key sets its clients publish (`jwks_uri`).
 * The library fetches one again on every request of a client it read from a
 * metadata document, and after every failure, however large the answer is.
 * Here each address is asked once in a while, whichever client names it. No
 * budget per host: one host's key set serves all of an app's users, so a
 * budget would refuse them together. One memory per process.
 */

/** As long as the library itself holds a key set it read. */
const ANSWER_MS = 60_000;
/** Short, so a key set that fails for a moment does not keep its app out. */
const FAILURE_MS = 10_000;
/** A key set of a few keys is under 2 KB. */
const MAX_BYTES = 64 * 1024;
const REMEMBERED_ADDRESSES = 500;

interface Answer {
  readonly status: number;
  readonly headers: Headers;
  readonly body: Buffer;
}

interface Asked {
  /** When this address may be asked again. */
  until: number;
  readonly answer: Promise<Answer>;
}

export class KeySetTooLargeError extends Error {
  override readonly name = 'KeySetTooLargeError';
  constructor() {
    super(`A client's key set is larger than ${String(MAX_BYTES)} bytes`);
  }
}

/** The library's `fetch` option, over `options.fetch` or Node's own. */
export function createKeySetFetch(options: {
  readonly now: () => number;
  readonly fetch?: typeof fetch | undefined;
}): typeof fetch {
  const send = options.fetch ?? fetch;
  const remembered = lru<Asked>(REMEMBERED_ADDRESSES);

  async function read(url: string, init: RequestInit): Promise<Answer> {
    // The keys are the ones at the address the client named, nowhere else.
    const response = await send(url, { ...init, redirect: 'error' });
    const sent: AsyncIterable<Uint8Array> | [] = response.body ?? [];
    const chunks: Uint8Array[] = [];
    let size = 0;
    for await (const chunk of sent) {
      size += chunk.length;
      if (size > MAX_BYTES) throw new KeySetTooLargeError();
      chunks.push(chunk);
    }
    // What the library reads the key set's freshness from.
    const headers = new Headers();
    for (const name of ['cache-control', 'expires']) {
      const value = response.headers.get(name);
      if (value !== null) headers.set(name, value);
    }
    return { status: response.status, headers, body: Buffer.concat(chunks) };
  }

  function ask(url: string, init: RequestInit): Asked {
    const settle = async () => {
      let keep = FAILURE_MS;
      try {
        const answer = await read(url, init);
        if (answer.status === 200) keep = ANSWER_MS;
        return answer;
      } finally {
        asked.until = options.now() + keep;
      }
    };
    // Requests that come while it is being read wait for the same answer.
    const asked: Asked = { until: Infinity, answer: settle() };
    return asked;
  }

  return async (input, init = {}) => {
    // A client's metadata document: the library reads those without following
    // a redirect, and keeps its own memory and budget of them.
    if (init.redirect === 'manual') return send(input, init);
    const url = input instanceof Request ? input.url : String(input);
    let asked = remembered.get(url);
    if (asked === undefined || asked.until <= options.now()) {
      asked = ask(url, init);
      remembered.set(url, asked);
    }
    const { status, headers, body } = await asked.answer;
    // A status other than 200 is all the library needs of a refusal.
    return new Response(status === 200 ? new Uint8Array(body) : null, {
      status,
      headers,
    });
  };
}
