# Playground Stream tests

Browser e2e tests for Telefunc streams and channels.

## Structure

- **Lanes (`.test-*.test.ts`):** Each file calls `runLane()` (`lane.ts`) to start one server setup (`dev`, `preview`, or `docker`; `node`, `bun`, or `deno`; stream mode and channel transport) and register test suites.
- **Groups (`test-e2e.config.mjs`):** Lanes that share a CI job and run sequentially in one `test-e2e` process.
- **Test control (`control.ts`, `testControl.ts`, `faulty-link.ts`, `docker.ts`):** Server probes (`serverState()`, `serverMemory()`), server actions (`onServerAction()` / `runServerAction()`), and fault injection (wire cuts, held/refused SSE POSTs, TCP pacing/blackholes, Docker proxy restarts).

## Run locally

Build Telefunc at the repo root first (`pnpm run build`), then run a lane:

```bash
TEST_FILES='test/playground-stream/.test-preview.channel.sse.test.ts' pnpm exec test-e2e
```

Or run a CI group sequentially:

```bash
TEST_FILES='test/playground-stream/.test-preview.channel.sse.test.ts test/playground-stream/.test-preview.channel-short-reconnect.sse.test.ts test/playground-stream/.test-preview.channel-slow-post.sse.test.ts test/playground-stream/.test-preview.channel-max-memory.sse.test.ts' pnpm exec test-e2e
```

Docker lanes skip automatically when `docker info` fails.
