# Playground Stream tests

The e2e tests of Telefunc's streams and channels: each test file starts one server setup of this app and runs suites of
cases against it in a browser.

## Concepts

- **Lane**: one server setup. Where it runs (`dev`, `preview`, `docker`), its runtime (`node`, `bun`, `deno`), how Node
  serves `/_telefunc` (`web`, `req-res`, `readable`), the page's stream mode (`binary-inline`, `sse-inline`, `channel`),
  the page's channel transport (`sse`, `ws`, or `upgrade`: SSE, then a WebSocket) and the server's `config.channel`
  settings. One test file declares one lane with `runLane({ ... })` (`lane.ts`) and starts one server setup: one server
  process, or for the Docker lanes a Compose stack.
- **Group**: lanes that share a CI job and run one after another in one `test-e2e` process (`groups` in
  `test-e2e.config.mjs`). `runLane()` sets or clears its five lane settings before starting the server.
- **Suite**: a function that registers cases for a lane, `testX(lane)`. It reads the lane from its `LaneView`, never from
  `process.env`.
- **Fault**: something done to the path between the page and the server, named by what the page experiences.
- **Probe**: the test reads what the server saw: `serverState()`, `serverMemory()`, the stall clocks.
- **Server action**: a callable a telefunction leaves for the test with `onServerAction()`, which the test runs with
  `runServerAction()`.
- **Expected error**: a log line a case causes on purpose, claimed by that case with `expectLog()`. **Noise**: a log line
  of the toolchain or the topology, tolerated in `runLane()`'s `tolerateError` or in `docker.ts`.

## Modules

The core holds what a lane is, the test's calls to the server, and the page driving. The edges hold what knows the
details of a tool or of Telefunc's framing, and change when they do.

| Module                                                                 | What it does                                                                                        | Core or edge                                                 |
| ---------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------- | ------------------------------------------------------------ |
| `lane.ts`                                                              | `Lane`, `LaneView`, `runLane()`: the env, the server command, its readiness, its log policy, suites | core                                                         |
| `laneEnv.ts`                                                           | Decodes the lane's env for the page, the server and the test process alike                          | core                                                         |
| `control.ts`                                                           | The test's calls to the server's test routes: probes, server actions, server faults                 | core                                                         |
| `testControl.ts`                                                       | Those routes, on the server, and their state                                                        | core; its SSE POST parser is an edge                         |
| `faulty-link.ts`                                                       | A TCP hop the test owns between the page and the server, for the faults neither can make            | core                                                         |
| `e2e-utils.ts`                                                         | Page driving: `navigate()`, `getResult()`, `withRoute()`, `countConnections()`, `withPacedLink()`   | core                                                         |
| `stalls.ts`, `slowLinkCard.ts`                                         | The clocks that make a slow-link run void instead of failed where a process stalled                 | core                                                         |
| `cleanup-state.ts`, `server-actions.ts`, `wire-sockets.ts`, `redis.ts` | The server's record of outcomes, its server actions, its sockets, its Redis client                  | core                                                         |
| `.test-*.test.ts`                                                      | One `runLane()` each                                                                                | core                                                         |
| `docker.ts`                                                            | Compose's stack: its readiness, its log noise, the proxy controls                                   | edge                                                         |
| `+server.ts`                                                           | The app's server: adapters, TLS, `onCreate`                                                         | core; the Bun, Deno and `TELEFUNC_NATIVE` branches are edges |
| `channel-memory.ts`                                                    | Measures the server's channel memory by patching package internals                                  | edge                                                         |
| `package.json` scripts                                                 | Each runtime's flags: `--expose-gc`, Deno's `-A`, Bun                                               | edge                                                         |

## Faults

Where a fault is made decides the lanes it works on.

| What the page experiences                            | Fault                                                                                                         | Place   | Lanes             |
| ---------------------------------------------------- | ------------------------------------------------------------------------------------------------------------- | ------- | ----------------- |
| Its connections drop                                 | `cutWire()`                                                                                                   | server  | `lane.canCutWire` |
| Its next WebSocket drops before it opens             | `dropNextWebSocket()`                                                                                         | server  | `lane.canCutWire` |
| Its upgrade gets no answer, the server holds it open | `swallowNextWebSocketAnswer()`                                                                                | server  | `lane.canCutWire` |
| Every connection closes, as at a shutdown            | `closeAllConnections()`                                                                                       | server  | `lane.canCutWire` |
| Its next SSE POST waits, or is refused               | `holdNextSsePost()`, `holdNextSseWire()`, `holdNextSseOpen()`, `refuseNextSsePost()`, `releaseHeldSsePosts()` | server  | `lane.canCutWire` |
| Its upgrade gets no answer, the server never sees it | `holdNextWebSocket()`                                                                                         | link    | preview           |
| Its WebSockets go silent                             | `blackHoleWebSockets()`, `muteNextWebSocket()`                                                                | link    | preview           |
| A slow or late link                                  | `pace()`, `delayFirstByte()`, `withPacedLink()`                                                               | link    | preview           |
| The reverse proxy goes away                          | `stopProxy()`, `startProxy()`, `restartProxy()`                                                               | Docker  | `lane.inDocker`   |
| Offline, throttled or intercepted                    | `setOffline()`, `withNetworkConditions()`, `withRoute()`                                                      | browser | all               |

## Results

The page shows its state in `#channel-state` and `#wire-state`, typed by the `ChannelState` and `WireState` that
`pages/channel/Channel.tsx` and `Wire.tsx` export; a test imports the type and reads it with `getResult()`. What the
server saw is in `serverState()`, written by the telefunctions to `cleanup-state.ts`.

## Run locally

Build Telefunc first (`pnpm run build` at the root). Then, from the root, a lane:

```bash
TEST_FILES='test/playground-stream/.test-preview.channel.sse.test.ts' pnpm exec test-e2e
```

or a CI group, its lanes one after another in one process, as CI runs it:

```bash
TEST_FILES='test/playground-stream/.test-preview.channel.sse.test.ts test/playground-stream/.test-preview.channel-short-reconnect.sse.test.ts test/playground-stream/.test-preview.channel-slow-post.sse.test.ts test/playground-stream/.test-preview.channel-max-memory.sse.test.ts' pnpm exec test-e2e
```

`test-e2e` runs the files in the same order locally and stops at the first failing file. Locally the Docker lanes skip
when `docker info` fails.
