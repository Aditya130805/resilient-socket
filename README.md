# resilient-socket

[![Tests](https://github.com/Aditya130805/resilient-socket/actions/workflows/test.yml/badge.svg)](https://github.com/Aditya130805/resilient-socket/actions/workflows/test.yml)

A WebSocket that survives bad networks. One small file, no dependencies.

I wrote it for [Cardigarch](https://github.com/Aditya130805/how-cardigarch-works), a multiplayer card game where people play on phones that lock, switch networks and lose signal.

## What it handles

- **Dropped connections:** retries with a growing delay, and can give up after a time you set.
- **Sockets that look open but are dead:** sends a heartbeat, and reconnects if no reply comes back.
- **Connections that never finish opening:** times out and tries again.
- **Coming back:** retries at once when the network returns or the tab is shown again, instead of waiting out the delay.

## Use it

```sh
npm install github:Aditya130805/resilient-socket
```

```js
import { createResilientSocket } from 'resilient-socket';

const socket = createResilientSocket({
  url: 'wss://example.com/ws',
  // Sent every time a connection opens, including after a reconnect
  buildHelloMessages: async () => [{ type: 'hello', token: await getToken() }],
  onMessage: (data) => console.log(data),
  heartbeat: {
    intervalMs: 15000,
    buildMessage: () => ({ type: 'ping' }),
    isAck: (data) => data.type === 'pong',
  },
  giveUpAfterMs: 120000,
  onGiveUp: () => console.log('Could not reconnect'),
});

socket.send({ type: 'move', card: 7 }); // false if not connected
socket.close();
```

Messages are JSON in both directions. Every option is described at the top of [`src/index.js`](src/index.js).

## Why it checks for missed replies, not old ones

The obvious way to spot a dead socket is to ask how long ago the last reply arrived. That goes wrong in browsers: a hidden tab's timers slow to about one a minute, so a healthy socket looks silent and gets closed. This library times the oldest heartbeat that has had no reply. If nothing was sent, nothing is overdue.

## Limits

- Messages sent while disconnected are not queued. `send` returns `false`, and you decide what to do.
- It does not replay what you missed. Have the server send the current state after the hello message.

## Tests

```sh
npm install
npm test
```

MIT licensed.
