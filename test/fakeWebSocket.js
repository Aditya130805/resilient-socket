/** A recording stand-in for the browser WebSocket, driven by hand from tests. */
export class FakeWebSocket {
  static CONNECTING = 0;
  static OPEN = 1;
  static CLOSING = 2;
  static CLOSED = 3;

  constructor(url) {
    this.url = url;
    this.readyState = FakeWebSocket.CONNECTING;
    this.onopen = null;
    this.onclose = null;
    this.onerror = null;
    this.onmessage = null;
    this.sent = [];
  }

  send(data) {
    this.sent.push(data);
  }

  close() {
    this.drop();
  }

  // Test controls
  open() {
    this.readyState = FakeWebSocket.OPEN;
    this.onopen?.();
  }

  message(obj) {
    this.onmessage?.({ data: typeof obj === 'string' ? obj : JSON.stringify(obj) });
  }

  drop(code = 1006) {
    if (this.readyState === FakeWebSocket.CLOSED) return;
    this.readyState = FakeWebSocket.CLOSED;
    this.onclose?.({ code });
  }
}

/** Swap in the fake. Returns every socket created, and a restore function. */
export function installFakeWebSocket() {
  const sockets = [];
  const real = globalThis.WebSocket;
  globalThis.WebSocket = class extends FakeWebSocket {
    constructor(url) {
      super(url);
      sockets.push(this);
    }
  };
  return { sockets, restore: () => { globalThis.WebSocket = real; } };
}
