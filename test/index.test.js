import { describe, it, expect, vi, beforeEach, afterEach } from 'vitest';
import { installFakeWebSocket } from './fakeWebSocket.js';
import { createResilientSocket } from '../src/index.js';

let harness;
let handles;

const flush = async (ms = 0) => {
  await vi.advanceTimersByTimeAsync(ms);
};

const make = (opts = {}) => {
  const handle = createResilientSocket({ url: 'ws://test/ws/x/', ...opts });
  handles.push(handle);
  return handle;
};

describe('createResilientSocket', () => {
  beforeEach(() => {
    handles = [];
    harness = installFakeWebSocket();
    vi.useFakeTimers();
  });

  afterEach(() => {
    handles.forEach((h) => h.close());
    vi.useRealTimers();
    harness.restore();
  });

  it('connects and sends hello messages on open', async () => {
    make({
      buildHelloMessages: async () => [{ action: 'hello', a: 1 }, { action: 'join' }],
    });
    expect(harness.sockets.length).toBe(1);
    const ws = harness.sockets[0];
    ws.open();
    await flush(5);
    expect(ws.sent.map((m) => JSON.parse(m).action)).toEqual(['hello', 'join']);
  });

  it('reconnects with backoff after an unintentional drop', async () => {
    make();
    harness.sockets[0].open();
    await flush(5);
    harness.sockets[0].drop();
    await flush(1100); // attempt 1 at ~1s
    expect(harness.sockets.length).toBe(2);
    harness.sockets[1].drop();
    await flush(1100); // attempt 2 needs ~2s: not yet
    expect(harness.sockets.length).toBe(2);
    await flush(1100);
    expect(harness.sockets.length).toBe(3);
  });

  it('close() is terminal: goodbye sent, no reconnect, wake events inert', async () => {
    const handle = make();
    const ws = harness.sockets[0];
    ws.open();
    await flush(5);
    handle.close({ goodbye: { action: 'offline' } });
    expect(ws.sent.map((m) => JSON.parse(m).action)).toContain('offline');
    expect(ws.readyState).toBe(global.WebSocket.CLOSED);
    window.dispatchEvent(new Event('online'));
    await flush(15000);
    expect(harness.sockets.length).toBe(1);
  });

  it('gives up after the window and goes dead (onGiveUp once, no zombie retries)', async () => {
    const onGiveUp = vi.fn();
    make({ giveUpAfterMs: 5000, backoff: { baseMs: 1000, maxMs: 2000 }, onGiveUp });
    harness.sockets[0].open();
    await flush(5);
    // Fail every attempt until the window elapses.
    for (let i = 0; i < 10 && !onGiveUp.mock.calls.length; i += 1) {
      const last = harness.sockets[harness.sockets.length - 1];
      if (last.readyState !== global.WebSocket.CLOSED) last.drop();
      await flush(2500);
    }
    expect(onGiveUp).toHaveBeenCalledTimes(1);
    const count = harness.sockets.length;
    window.dispatchEvent(new Event('online'));
    await flush(15000);
    expect(harness.sockets.length).toBe(count); // engine is dead
  });

  it('beforeReconnect=false aborts the retry cycle', async () => {
    const beforeReconnect = vi.fn(async () => false);
    make({ beforeReconnect });
    harness.sockets[0].open();
    await flush(5);
    harness.sockets[0].drop();
    await flush(5000);
    expect(beforeReconnect).toHaveBeenCalled();
    expect(harness.sockets.length).toBe(1); // no new socket
  });

  it('zombie detection: an unacked heartbeat force-closes within the grace', async () => {
    make({
      heartbeat: {
        intervalMs: 15000,
        ackGraceMs: 12000,
        buildMessage: () => ({ action: 'beat' }),
        isAck: (d) => d.type === 'ack',
      },
    });
    const ws = harness.sockets[0];
    ws.open();
    await flush(5); // first beat goes out, never acked
    await flush(15100); // next tick sees a 15s-old unacked beat > 12s grace
    expect(ws.readyState).toBe(global.WebSocket.CLOSED);
    await flush(1100);
    expect(harness.sockets.length).toBe(2); // reconnected
  });

  it('acked heartbeats keep the socket alive indefinitely', async () => {
    make({
      heartbeat: {
        intervalMs: 15000,
        ackGraceMs: 12000,
        buildMessage: () => ({ action: 'beat' }),
        isAck: (d) => d.type === 'ack',
      },
    });
    const ws = harness.sockets[0];
    ws.open();
    await flush(5);
    for (let i = 0; i < 4; i += 1) {
      ws.message({ type: 'ack' });
      await flush(15000);
    }
    expect(ws.readyState).toBe(global.WebSocket.OPEN);
    expect(harness.sockets.length).toBe(1);
  });

  it('ack-less heartbeats (keepalive pings) never trip the zombie watchdog', async () => {
    make({
      heartbeat: { intervalMs: 15000, buildMessage: () => ({ action: 'ping' }) },
    });
    const ws = harness.sockets[0];
    ws.open();
    await flush(60000); // four unacked pings: fine, no isAck contract
    expect(ws.readyState).toBe(global.WebSocket.OPEN);
    expect(harness.sockets.length).toBe(1);
  });

  it('an online event retries immediately instead of waiting out the backoff', async () => {
    make({ backoff: { baseMs: 30000, maxMs: 30000 } });
    harness.sockets[0].open();
    await flush(5);
    harness.sockets[0].drop();
    await flush(100); // retry is ~30s away
    expect(harness.sockets.length).toBe(1);
    window.dispatchEvent(new Event('online'));
    await flush(5);
    expect(harness.sockets.length).toBe(2);
  });

  it('a stuck CONNECTING socket times out into the retry path', async () => {
    make({ connectTimeoutMs: 10000 });
    // Never open the socket.
    await flush(11100); // timeout at 10s → close → retry at ~1s
    expect(harness.sockets.length).toBe(2);
  });

  it('close() while hello messages are being built leaves nothing running', async () => {
    const onOpen = vi.fn();
    let release;
    const handle = make({
      onOpen,
      buildHelloMessages: () => new Promise((resolve) => { release = resolve; }),
      heartbeat: { buildMessage: () => ({ action: 'beat' }) },
    });
    harness.sockets[0].open();
    handle.close();
    release([]);
    await flush(5);
    expect(onOpen).not.toHaveBeenCalled();
    expect(vi.getTimerCount()).toBe(0);
  });

  it('a wake event during beforeReconnect does not open a second socket', async () => {
    let release;
    make({ beforeReconnect: () => new Promise((resolve) => { release = resolve; }) });
    harness.sockets[0].open();
    await flush(5);
    harness.sockets[0].drop();
    await flush(1100); // the hook is now pending
    window.dispatchEvent(new Event('online'));
    expect(harness.sockets.length).toBe(2);
    release(true);
    await flush(5);
    expect(harness.sockets.length).toBe(2);
  });
});
