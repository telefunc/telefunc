Fix a small program together: a shared editor with TypeScript's help, and tests that everyone sees run. It runs on [Cloudflare Workers](https://workers.cloudflare.com/) with Durable Objects. Open it in two tabs, type in both, and press Run.

- **One function on the server:** `openRoom()` in [`src/worker.ts`](src/worker.ts) returns the room, your place in it, its two documents, and what your page may do. Telefunc keeps all of it live in the browser.
- **The code is a [Yjs document](https://telefunc.com/yjs):** everyone edits the same text, and `doc.awareness(me)` shows their carets in [CodeMirror](https://codemirror.net). The open problem and the last runs are in a second document, which only the server writes, so a page that opens later sees them.
- **People are in a [room](https://telefunc.com/room):** the server gives each one a name and a color, and `Room.allow()` checks what they change.
- **Nothing is lost:** a Durable Object keeps each room's documents ([`src/savedDoc.ts`](src/savedDoc.ts)), and what you write without a connection is merged when it's back. After a long outage, press "Reconnect".

## What runs where

The code in the editor runs in the browser of the person who presses Run, never on the server. Others wrote some of it, so it runs in a sandbox ([`src/sandbox/`](src/sandbox/)):

- An `<iframe sandbox="allow-scripts">` has an origin of its own. The code can't read this page, its cookies or its storage.
- The frame's Content Security Policy allows no network.
- The code runs in a worker inside the frame, so an endless loop doesn't freeze the page. Removing the frame ends the worker: after 5 seconds, or when anyone in the room presses Stop.
- What it prints is shown as text, never as HTML.

Edited code runs only when you press Run. A problem's own code, which nobody has changed yet, runs once when it opens.

## What the server checks

The demo is public, so a page can send anything. The server checks the type, the size and the rate of every call. It takes out of the code what isn't text or is too long ([`src/checks.ts`](src/checks.ts)). A page can show only its own caret, under the name that the room knows. A room takes 8 people and is deleted a day after its last edit. All limits are in [`src/limits.ts`](src/limits.ts) and [`cloudflare.config.ts`](cloudflare.config.ts).

## How the code is organized

| File | Role |
|---|---|
| [`src/worker.ts`](src/worker.ts) | The server: `openRoom()`, and what each person may do. |
| [`src/checks.ts`](src/checks.ts) | What the server accepts from a page. |
| [`src/savedDoc.ts`](src/savedDoc.ts) | Keeps a room's documents while nobody is in it. |
| [`src/problems.ts`](src/problems.ts) | The problems and their tests. |
| [`src/session.ts`](src/session.ts) | Opens the room, and opens it again when you press "Reconnect". |
| [`src/run.ts`](src/run.ts) | Runs the tests and shares how it goes. |
| [`src/Workspace.tsx`](src/Workspace.tsx) | The page. |
| [`src/Editor.tsx`](src/Editor.tsx), [`src/typescript/`](src/typescript/) | CodeMirror with everyone's carets, and TypeScript in a worker. |
| [`src/ui/`](src/ui/) | [shadcn/ui](https://ui.shadcn.com) components. |

## Run it locally

```bash
git clone git@github.com:telefunc/telefunc
cd telefunc/
pnpm install
pnpm run build
cd examples/pair-programming/
pnpm run dev
```

Then open http://localhost:3000 in two tabs.

To run the production build on your machine, without a Cloudflare account:

```bash
pnpm run preview
```

## Deploy

```bash
pnpm exec cf auth login
pnpm run deploy
```
