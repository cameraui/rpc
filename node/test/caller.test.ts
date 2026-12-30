import { setTimeout as sleep } from 'node:timers/promises';
import { describe, expect, it, vi } from 'vitest';

import { decode, encode } from '../src/codec.js';
import { RPCException } from '../src/errors.js';
import { caller, CALLER_ACCESS_HEADER, CALLER_CONN_HEADER, CALLER_ROLE_HEADER, CALLER_USER_HEADER, callerIsViewer } from '../src/handler.js';
import { chunkedMessages, createClient, drainMicrotasks, headersWith } from './mock-nc.js';

import type { RPCClient } from '../src/client.js';
import type { AuthorizeCall, RPCCaller } from '../src/types.js';

const VIEWER = headersWith({ [CALLER_ROLE_HEADER]: 'viewer' });

async function ask(headers?: ReturnType<typeof headersWith>, chunked = false, options?: Parameters<RPCClient['registerHandler']>[2]) {
  const ctx = createClient();
  await ctx.client.registerHandler(
    'who',
    {
      viewer: async () => {
        await Promise.resolve();
        return callerIsViewer();
      },
    },
    options,
  );
  const sub = ctx.nc.subs.find((s) => s.pattern === 'rpc.who.viewer' || s.pattern === 'rpc.who.>')!;
  const request = { id: 'a.1', method: 'call', params: [] };
  if (chunked) {
    const { header, chunks } = chunkedMessages('rpc.who.viewer', request, 't1', 8);
    sub.callback(null, { ...header, headers: headersWith({ 'x-chunked-transfer': 'header', 'x-chunk-id': 't1', [CALLER_ROLE_HEADER]: 'viewer' }) });
    for (const chunk of chunks) sub.callback(null, chunk);
  } else {
    sub.callback(null, { subject: 'rpc.who.viewer', data: encode(request), headers });
  }
  await drainMicrotasks();
  return (decode(ctx.nc.published.find((p) => p.subject === 'rpc.reply.a.1')!.data) as { result: boolean }).result;
}

async function until(condition: () => boolean, ms = 1000): Promise<void> {
  const deadline = performance.now() + ms;
  while (!condition()) {
    if (performance.now() > deadline) throw new Error('condition not met in time');
    await sleep(1);
  }
}

describe('the caller of a handler', () => {
  it('is no viewer without the role header', async () => {
    expect(await ask()).toBe(false);
  });

  it('is a viewer with the role header, even next to a forged one', async () => {
    expect(await ask(headersWith({ [CALLER_ROLE_HEADER]: ['admin', 'viewer'] }))).toBe(true);
  });

  it('is a viewer for a chunked request', async () => {
    expect(await ask(undefined, true)).toBe(true);
  });

  it.each([{ namespaceSubscription: true }, { dropExpired: true }])('is told apart with %o', async (options) => {
    expect(await ask(VIEWER, false, options)).toBe(true);
    expect(await ask(undefined, false, options)).toBe(false);
  });

  it('is a viewer on every step of a pull session', async () => {
    const { client, nc } = createClient();
    const seen: boolean[] = [];
    await client.registerHandler('who', {
      async *pull() {
        seen.push(callerIsViewer());
        yield 1;
        seen.push(callerIsViewer());
        yield 2;
      },
    });
    const deliver = (subject: string, message: unknown, headers?: ReturnType<typeof headersWith>) => {
      nc.subs.find((s) => s.pattern === subject && !s.closed)!.callback(null, { subject, data: encode(message), headers });
    };
    const responses = () => nc.published.filter((p) => p.subject === '_rpc.iterator.p1.response').length;

    deliver('rpc.who.pull', { id: 'p1', method: 'call', params: [{ __pullIterator: true, __iteratorId: 'p1', args: [] }] }, VIEWER);
    await until(() => nc.published.some((p) => p.subject === 'rpc.reply.p1'));
    for (const step of [1, 2]) {
      deliver('_rpc.iterator.p1.request', { id: 'p1', type: 'next' });
      await until(() => responses() === step);
    }
    expect(seen).toEqual([true, true]);
  });

  it('is unknown outside a handler', () => {
    expect(callerIsViewer()).toBe(false);
  });
});

describe('a viewer call', () => {
  const ON_C1 = headersWith({ [CALLER_ROLE_HEADER]: 'viewer', [CALLER_CONN_HEADER]: 'c1' });

  async function served(request: Record<string, unknown>, headers = ON_C1, options?: Parameters<RPCClient['registerHandler']>[2]): Promise<string[]> {
    const { client, nc } = createClient();
    await client.registerHandler(
      'who',
      {
        viewer: async () => true,
        async *pull() {
          yield 1;
        },
        watch: async (_cb: unknown) => () => {},
      },
      options,
    );
    const method = String(request.method);
    const sub = nc.subs.find((s) => s.pattern === `rpc.who.${method}` || s.pattern === 'rpc.who.>')!;
    sub.callback(null, { subject: `rpc.who.${method}`, data: encode({ ...request, method: 'call' }), headers });
    await drainMicrotasks();
    await sleep(5);
    return nc.published.map((p) => p.subject);
  }

  it.each([
    ['a call', { id: 'c1.1', method: 'viewer', params: [] }, 'rpc.reply.c1.1'],
    ['a pull session', { id: 'c1.2', method: 'pull', params: [{ __pullIterator: true, __iteratorId: 'c1.2', args: [] }] }, 'rpc.reply.c1.2'],
    ['a callback session', { id: 'c1.3', method: 'watch', params: { __callback: true, __callbackSubject: 'rpc.cb.c1.3', args: [] } }, 'rpc.reply.c1.3'],
    ['a stream', { id: 'c1.4', method: 'pull', params: { __stream: true, __streamSubject: 'stream.x.c1.4', args: [] } }, 'stream.x.c1.4'],
  ])('is answered for %s under its own connection', async (_label, request, reply) => {
    expect(await served(request, ON_C1, { namespaceSubscription: true })).toContain(reply);
  });

  it.each([
    ['an id of another connection', { id: 'c2.1', method: 'viewer', params: [] }],
    ['a wildcard in the id', { id: 'c1.>', method: 'viewer', params: [] }],
    ['an unknown method with an id of another connection', { id: 'c2.1', method: 'missing', params: [] }],
    ['an iterator of another connection', { id: 'c1.2', method: 'pull', params: [{ __pullIterator: true, __iteratorId: 'c2.2', args: [] }] }],
    ['a callback subject of another connection', { id: 'c1.3', method: 'watch', params: { __callback: true, __callbackSubject: 'rpc.cb.c2.3', args: [] } }],
    ['a stream of another connection', { id: 'c1.4', method: 'viewer', params: { __stream: true, __streamSubject: 'stream.x.c2.4', args: [] } }],
    ['a stream of another call', { id: 'c1.4', method: 'viewer', params: { __stream: true, __streamSubject: 'stream.x.c1.5', args: [] } }],
    ['a stream without an id', { method: 'viewer', params: { __stream: true, __streamSubject: 'stream.x.c1.4', args: [] } }],
  ])('is dropped for %s', async (_label, request) => {
    expect(await served(request, ON_C1, { namespaceSubscription: true })).toEqual([]);
  });

  it.each([1, 'viewer', null])('does not run for a payload that can not carry its caller: %j', async (payload) => {
    const { client, nc } = createClient();
    const run = vi.fn(async () => true);
    await client.registerHandler('who', { run });
    const { callback } = nc.subs.find((s) => s.pattern === 'rpc.who.run')!;

    callback(null, { subject: 'rpc.who.run', data: encode(payload), headers: ON_C1 });
    await sleep(5);
    expect(run).not.toHaveBeenCalled();
    callback(null, { subject: 'rpc.who.run', data: encode({ id: 'c1.1', method: 'call', params: [] }), headers: ON_C1 });
    await sleep(5);
    expect(run).toHaveBeenCalledOnce();
  });

  it('is served as before from a proxy that sends no connection', async () => {
    expect(await served({ id: 'c2.1', method: 'viewer', params: [] }, VIEWER)).toContain('rpc.reply.c2.1');
  });
});

const USER = headersWith({ [CALLER_ROLE_HEADER]: 'viewer', [CALLER_USER_HEADER]: 'u1', [CALLER_ACCESS_HEADER]: 'h1' });

const KINDS: [kind: string, method: string, params: unknown, reply: string][] = [
  ['a call', 'call', ['cam1'], 'rpc.reply.r1'],
  ['a pull session', 'items', [{ __pullIterator: true, args: ['cam1'] }], 'rpc.reply.r1'],
  ['a callback session', 'watch', [{ __callback: true, __callbackSubject: 'rpc.cb.r1', args: ['cam1'] }], 'rpc.reply.r1'],
  ['a pull-callback session', 'frames', [{ __pullCallback: true, __callbackSubject: '_rpc.cb.r1', __callbackMethods: ['frame'], args: ['cam1'] }], 'rpc.reply.r1'],
  ['a stream', 'items', { __stream: true, __streamSubject: 'stream.r1', args: ['cam1'] }, 'stream.r1'],
];

async function serveWho(options?: Parameters<RPCClient['registerHandler']>[2]) {
  const { client, nc } = createClient();
  const seen: (RPCCaller | undefined)[] = [];
  const note = () => seen.push(caller());
  await client.registerHandler(
    'who',
    {
      call: async (_cameraId: string) => {
        await Promise.resolve();
        note();
        return 'ran';
      },
      async *items(_cameraId: string) {
        note();
        yield 1;
      },
      watch: async (_cameraId: string, _cb: unknown) => {
        note();
        return () => {};
      },
      async *frames(_cameraId: string, _callbacks: unknown) {
        note();
        yield;
      },
    },
    options,
  );
  const send = async (method: string, params: unknown, reply: string, headers?: ReturnType<typeof headersWith>, id = 'r1') => {
    const sub = nc.subs.find((s) => s.pattern === `rpc.who.${method}` || s.pattern === 'rpc.who.>')!;
    sub.callback(null, { subject: `rpc.who.${method}`, data: encode({ id, method: 'call', params }), headers });
    await until(() => nc.published.some((p) => p.subject === reply));
    return decode(nc.published.find((p) => p.subject === reply)!.data) as { result?: unknown; error?: { code: string } };
  };
  return { nc, seen, send };
}

describe('caller()', () => {
  it.each([
    ['the server', undefined, undefined],
    ['an access key without a user', headersWith({ [CALLER_ACCESS_HEADER]: 'h1' }), undefined],
    ['an admin', headersWith({ [CALLER_USER_HEADER]: 'u1' }), { viewer: false, userId: 'u1' }],
    ['a viewer', USER, { viewer: true, userId: 'u1', access: 'h1' }],
    ['a viewer of an old server', VIEWER, { viewer: true }],
    [
      'a viewer with forged values in front',
      headersWith({ [CALLER_ROLE_HEADER]: ['admin', 'viewer'], [CALLER_USER_HEADER]: ['boss', 'u1'], [CALLER_ACCESS_HEADER]: ['all', 'h1'] }),
      { viewer: true, userId: 'u1', access: 'h1' },
    ],
  ])('names %s', async (_label, headers, expected) => {
    const { seen, send } = await serveWho();
    await send('call', ['cam1'], 'rpc.reply.r1', headers);
    expect(seen).toEqual([expected]);
  });

  it('keeps two calls at once apart', async () => {
    const { seen, send } = await serveWho({ concurrency: { call: 2 } });
    const as = (user: string) => headersWith({ [CALLER_ROLE_HEADER]: 'viewer', [CALLER_USER_HEADER]: user });
    await Promise.all([send('call', ['cam1'], 'rpc.reply.a', as('u1'), 'a'), send('call', ['cam1'], 'rpc.reply.b', as('u2'), 'b')]);
    expect(seen.map((who) => who?.userId).sort()).toEqual(['u1', 'u2']);
  });
});

describe('a call on behalf of a user', () => {
  it('names the user on every call of the proxy, and none without it', async () => {
    const { client, nc } = createClient({ timeout: 20 });
    const sent = (method: string) => nc.published.find((p) => p.subject === `rpc.tools.${method}`)?.opts?.headers;
    const user = { userId: 'u1', access: 'h1' };
    client
      .createProxy<any>('tools', { onBehalfOf: user })
      .run('a')
      .catch(() => {});
    client
      .createProxy<any>('tools', { onBehalfOf: user })
      .nested.run('a')
      .catch(() => {});
    client
      .createProxy<any>('tools')
      .plain('a')
      .catch(() => {});
    await until(() => sent('nested.run') !== undefined && nc.published.some((p) => p.subject === 'rpc.tools.plain'));

    for (const method of ['run', 'nested.run']) {
      expect([sent(method)!.get(CALLER_USER_HEADER), sent(method)!.get(CALLER_ACCESS_HEADER)]).toEqual(['u1', 'h1']);
    }
    expect(sent('plain')).toBeUndefined();
  });
});

describe('authorize', () => {
  const refuse = () => {
    throw new RPCException('FORBIDDEN', 'no');
  };

  describe.each([
    ['at once', {}],
    ['on a namespace subscription', { namespaceSubscription: true }],
  ])('%s', (_label, options) => {
    it.each(KINDS)('lets %s through with its caller', async (_kind, method, params, reply) => {
      const asked: unknown[] = [];
      const { seen, send } = await serveWho({ ...options, authorize: (name, args, who) => void asked.push([name, args[0], who]) });
      expect((await send(method, params, reply, USER)).error).toBeUndefined();
      const who = { viewer: true, userId: 'u1', access: 'h1' };
      expect(asked).toEqual([[method, 'cam1', who]]);
      if (method === 'call' || method === 'watch') expect(seen).toEqual([who]);
    });

    it.each(KINDS)('refuses %s before it runs', async (_kind, method, params, reply) => {
      const { seen, send } = await serveWho({ ...options, authorize: refuse });
      expect((await send(method, params, reply, USER)).error?.code).toBe('FORBIDDEN');
      expect(seen).toEqual([]);
    });
  });

  it.each(KINDS)('waits for an answer that takes time, for %s', async (_kind, method, params, reply) => {
    const slow = (verdict: () => void): AuthorizeCall => {
      return async () => {
        await sleep(5);
        verdict();
      };
    };
    const refused = await serveWho({ authorize: slow(refuse) });
    expect((await refused.send(method, params, reply, USER)).error?.code).toBe('FORBIDDEN');
    expect(refused.seen).toEqual([]);

    const admitted = await serveWho({ authorize: slow(() => {}) });
    expect((await admitted.send(method, params, reply, USER)).error).toBeUndefined();
  });

  it('is not asked for a call of the server', async () => {
    const { send } = await serveWho({ authorize: refuse });
    expect((await send('call', ['cam1'], 'rpc.reply.r1')).result).toBe('ran');
  });
});

describe('the caller without AsyncLocalStorage', () => {
  it('is still known in a method that runs after a slow authorize', async () => {
    vi.resetModules();
    vi.spyOn(process, 'getBuiltinModule').mockReturnValue(undefined);
    const handler = await import('../src/handler.js');
    vi.restoreAllMocks();

    const guarded = handler.authorized(
      'call',
      () => handler.caller()?.userId,
      async () => {
        await sleep(1);
      },
    );
    expect(await handler.asCaller({ viewer: true, userId: 'u1' }, () => guarded('cam1'))).toBe('u1');
    expect(handler.caller()).toBeUndefined();
  });

  it('is a viewer until the first await of the handler', async () => {
    vi.resetModules();
    vi.spyOn(process, 'getBuiltinModule').mockReturnValue(undefined);
    const handler = await import('../src/handler.js');
    vi.restoreAllMocks();

    const seen: boolean[] = [];
    await handler.asCaller({ viewer: true }, async () => {
      seen.push(handler.callerIsViewer());
      handler.outsideSession(() => seen.push(handler.callerIsViewer()));
      await Promise.resolve();
      seen.push(handler.callerIsViewer());
    });

    expect(seen).toEqual([true, false, false]);
    expect(handler.callerIsViewer()).toBe(false);
  });
});
