[Excalidraw](https://github.com/excalidraw/excalidraw), made live with Telefunc on [Cloudflare Workers](https://workers.cloudflare.com/). Open a board in two tabs: a stroke shows in the other tab while you draw it, with the other person's cursor beside it.

- **The board is a Yjs document,** with [`@telefunc/yjs`](https://telefunc.com/yjs). `onOpenBoard()` returns it, and from then on every page gets every change. Pages can only read it: they draw through the function `draw()`, which `onOpenBoard()` returns too, so the server checks each shape before anyone sees it.
- **The people are a room,** with [`@telefunc/room`](https://telefunc.com/room). Everyone shares where they point, what they selected and which part of the board they see, with `me.updatePresence()`. The cursors use the same colors as the people in the bar. Open the list of people and choose someone to follow their view.
- **The API is one function,** in [`Whiteboard.telefunc.ts`](src/Whiteboard.telefunc.ts).

## How the code is organized

| File | Role |
|---|---|
| [`src/Whiteboard.telefunc.ts`](src/Whiteboard.telefunc.ts) | Opens a board: joins its room, and returns its document and `draw()`. |
| [`src/client/useSession.ts`](src/client/useSession.ts) | Calls it, and again when you press "Reconnect" after a long time offline. |
| [`src/client/collaborate.ts`](src/client/collaborate.ts) | Connects Excalidraw to the document and to the room. |
| [`src/server/`](src/server/) | `Board.ts` opens a board with `Doc.open()`, and checks what people draw by the rules in `BoardElement.ts`. `BoardStorage.ts` keeps each board in a Durable Object of its own. |
| [`src/limits.ts`](src/limits.ts) | How much a board may hold, how much one person may draw, and for how long a board is kept. |
| [`public/_headers`](public/_headers) | What the page may load, and which sites may frame it. |

## Run it locally

```bash
git clone git@github.com:telefunc/telefunc
cd telefunc/
pnpm install
pnpm run build
cd examples/whiteboard/
pnpm run dev
```

Then open http://localhost:3000, and choose "Share" to open the board in a second tab.

To run the production build on your computer, without a Cloudflare account:

```bash
pnpm run preview
```

## Deploy

```bash
pnpm exec cf auth login
pnpm run deploy
```
