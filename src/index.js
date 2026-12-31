/**
 * A WebSocket that survives bad networks: connect timeout, exponential backoff
 * with an optional give-up window, heartbeats that detect dead sockets, and an
 * immediate retry when the network or the tab comes back.
 */

const noop = () => {};

/**
 * @param {object} opts
 * @param {string|() => string} opts.url
 * @param {() => (Promise<object[]>|object[])} [opts.buildHelloMessages]
 *   Messages to send on every open (auth handshake, queue join, …).
 * @param {(data: object, ctx: {socket: WebSocket}) => void} [opts.onMessage]
 *   Parsed JSON messages. Non-JSON frames are dropped.
 * @param {(ctx: {socket: WebSocket}) => void} [opts.onOpen]
 * @param {(ctx: {intentional: boolean}) => void} [opts.onClose]
 * @param {() => void} [opts.onGiveUp]
 *   Fired when giveUpAfterMs elapses without a successful open. The socket is
 *   finished afterwards: create a new one to try again.
 * @param {() => (Promise<boolean>|boolean)} [opts.beforeReconnect]
 *   Runs before each retry attempt. Return false to abort the cycle (e.g. the
 *   session has moved to another tab).
 * @param {object} [opts.heartbeat]
 * @param {number} [opts.heartbeat.intervalMs=15000]
 * @param {() => (Promise<object|null>|object|null)} opts.heartbeat.buildMessage
 * @param {(data: object) => boolean} [opts.heartbeat.isAck]
 *   When provided, an unacked beat older than ackGraceMs force-closes the
 *   socket (zombie detection). This measures the oldest unacked beat, not the time
 *   since the last ack: browsers slow timers in hidden tabs to about one a
 *   minute, so checking ack age would close healthy sockets in the background.
 * @param {number} [opts.heartbeat.ackGraceMs=12000]
 * @param {{baseMs?: number, maxMs?: number}} [opts.backoff]
 * @param {number|null} [opts.giveUpAfterMs=null]  null = retry forever
 * @param {number} [opts.connectTimeoutMs=10000]
 * @param {boolean} [opts.wakeOnOnline=true]
 *   online → immediate retry; tab-visible → heartbeat probe when open,
 *   immediate retry when closed.
 * @param {(event: string, extra?: object) => void} [opts.log]
 */
export function createResilientSocket({
  url,
  buildHelloMessages,
  onMessage,
  onOpen,
  onClose,
  onGiveUp,
  beforeReconnect,
  heartbeat,
  backoff = {},
  giveUpAfterMs = null,
  connectTimeoutMs = 10000,
  wakeOnOnline = true,
  log = noop,
}) {
  const baseMs = backoff.baseMs ?? 1000;
  const maxMs = backoff.maxMs ?? 10000;
  const heartbeatIntervalMs = heartbeat?.intervalMs ?? 15000;
  const ackGraceMs = heartbeat?.ackGraceMs ?? 12000;

  let ws = null;
  let terminated = false; // close() called or give-up reached: engine is dead
  let attempt = 0;
  let cycleStartedAt = null; // first failure of the current reconnect cycle
  let reconnectTimer = null;
  let connectTimer = null;
  let heartbeatInterval = null;
  let pendingBeatSentAt = 0;

  const isOpen = () => !!ws && ws.readyState === WebSocket.OPEN;

  const send = (obj) => {
    if (!isOpen()) return false;
    try {
      ws.send(JSON.stringify(obj));
      return true;
    } catch {
      return false;
    }
  };

  const clearHeartbeat = () => {
    if (heartbeatInterval) {
      clearInterval(heartbeatInterval);
      heartbeatInterval = null;
    }
  };

  const sendHeartbeat = async () => {
    if (!heartbeat || !isOpen()) return;
    if (pendingBeatSentAt && Date.now() - pendingBeatSentAt > ackGraceMs) {
      // A beat went out and its ack never came back: this OPEN socket is a
      // zombie. Force-close so onclose schedules a reconnect.
      log('zombie_close', { unackedForMs: Date.now() - pendingBeatSentAt });
      try { ws.close(); } catch { /* already closing */ }
      return;
    }
    let msg = null;
    try {
      msg = await heartbeat.buildMessage();
    } catch {
      msg = null;
    }
    if (!msg || !isOpen()) return;
    // Only stamp a NEW pending beat when acks are expected and none is
    // outstanding: re-stamping every tick would keep the age below the
    // interval forever and blind the watchdog.
    if (heartbeat.isAck && !pendingBeatSentAt) pendingBeatSentAt = Date.now();
    try { ws.send(JSON.stringify(msg)); } catch { /* dropped; watchdog covers it */ }
  };

  const scheduleReconnect = () => {
    if (terminated || reconnectTimer) return;
    if (!cycleStartedAt) cycleStartedAt = Date.now();
    if (giveUpAfterMs != null && Date.now() - cycleStartedAt > giveUpAfterMs) {
      log('give_up', { attempts: attempt });
      terminated = true;
      removeWakeListeners();
      if (onGiveUp) onGiveUp();
      return;
    }
    attempt += 1;
    const delay = Math.min(baseMs * 2 ** (attempt - 1), maxMs);
    log('reconnect_scheduled', { attempt, delay });
    reconnectTimer = setTimeout(async () => {
      reconnectTimer = null;
      if (terminated) return;
      if (beforeReconnect) {
        let proceed = true;
        try {
          proceed = await beforeReconnect();
        } catch {
          proceed = true; // hook failure (e.g. offline fetch) → still try the socket
        }
        // A wake event may have connected already while the hook was running.
        if (terminated || ws) return;
        if (proceed === false) {
          log('reconnect_aborted_by_hook', {});
          return;
        }
      }
      connect();
    }, delay);
  };

  const connect = () => {
    if (terminated) return;
    const target = typeof url === 'function' ? url() : url;
    let socket;
    try {
      socket = new WebSocket(target);
    } catch {
      log('construct_failed', {});
      scheduleReconnect();
      return;
    }
    ws = socket;
    connectTimer = setTimeout(() => {
      connectTimer = null;
      if (socket.readyState === WebSocket.CONNECTING) {
        // Black-holed handshake: force it through the close path so the
        // backoff engine owns the retry.
        log('connect_timeout', { waitedMs: connectTimeoutMs });
        try { socket.close(); } catch { /* ignore */ }
      }
    }, connectTimeoutMs);

    socket.onopen = async () => {
      if (connectTimer) {
        clearTimeout(connectTimer);
        connectTimer = null;
      }
      attempt = 0;
      cycleStartedAt = null;
      pendingBeatSentAt = 0;
      log('open', {});
      if (buildHelloMessages) {
        let hellos = [];
        try {
          hellos = (await buildHelloMessages()) || [];
        } catch {
          hellos = [];
        }
        // The socket may have closed while the messages were being built.
        if (ws !== socket || socket.readyState !== WebSocket.OPEN) return;
        for (const m of hellos) {
          try { socket.send(JSON.stringify(m)); } catch { /* close path handles it */ }
        }
      }
      if (onOpen) onOpen({ socket });
      if (heartbeat) {
        sendHeartbeat();
        clearHeartbeat();
        heartbeatInterval = setInterval(sendHeartbeat, heartbeatIntervalMs);
      }
    };

    socket.onmessage = (event) => {
      let data;
      try {
        data = JSON.parse(event.data);
      } catch {
        return;
      }
      if (heartbeat?.isAck?.(data)) {
        pendingBeatSentAt = 0; // proof of life: clear the outstanding beat
      }
      if (onMessage) onMessage(data, { socket });
    };

    socket.onerror = () => {
      log('socket_error', {});
      // onclose always follows onerror; the reconnect engine owns recovery.
    };

    socket.onclose = () => {
      if (connectTimer) {
        clearTimeout(connectTimer);
        connectTimer = null;
      }
      clearHeartbeat();
      if (ws === socket) ws = null;
      const intentional = terminated;
      log('close', { intentional });
      if (onClose) onClose({ intentional });
      if (!intentional) scheduleReconnect();
    };
  };

  const reconnectNow = (trigger) => {
    if (terminated) return;
    if (ws && (ws.readyState === WebSocket.OPEN || ws.readyState === WebSocket.CONNECTING)) return;
    if (reconnectTimer) {
      clearTimeout(reconnectTimer);
      reconnectTimer = null;
    }
    log('reconnect_now', { trigger });
    attempt = 0;
    connect();
  };

  const heartbeatNow = () => { sendHeartbeat(); };

  let onOnlineFn = null;
  let onVisibilityFn = null;
  const removeWakeListeners = () => {
    if (typeof window === 'undefined') return;
    if (onOnlineFn) window.removeEventListener('online', onOnlineFn);
    if (onVisibilityFn) document.removeEventListener('visibilitychange', onVisibilityFn);
    onOnlineFn = null;
    onVisibilityFn = null;
  };
  if (wakeOnOnline && typeof window !== 'undefined') {
    onOnlineFn = () => reconnectNow('online');
    onVisibilityFn = () => {
      if (document.visibilityState !== 'visible') return;
      if (isOpen()) {
        // Wake-up probe: a socket that died while backgrounded looks OPEN.
        // The probe beat participates in the watchdog, so a dead socket is
        // detected within one interval instead of lingering.
        heartbeatNow();
      } else {
        reconnectNow('visible');
      }
    };
    window.addEventListener('online', onOnlineFn);
    document.addEventListener('visibilitychange', onVisibilityFn);
  }

  const close = ({ goodbye } = {}) => {
    terminated = true;
    removeWakeListeners();
    if (reconnectTimer) {
      clearTimeout(reconnectTimer);
      reconnectTimer = null;
    }
    if (connectTimer) {
      clearTimeout(connectTimer);
      connectTimer = null;
    }
    clearHeartbeat();
    const socket = ws;
    ws = null;
    if (socket) {
      socket.onclose = null;
      socket.onerror = null;
      if (socket.readyState === WebSocket.OPEN) {
        if (goodbye) {
          try { socket.send(JSON.stringify(goodbye)); } catch { /* best-effort */ }
        }
        try { socket.close(); } catch { /* ignore */ }
      } else if (socket.readyState === WebSocket.CONNECTING) {
        try { socket.close(); } catch { /* ignore */ }
      }
    }
  };

  connect();

  return { send, close, isOpen, reconnectNow, heartbeatNow };
}
