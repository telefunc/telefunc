A collaborative Kanban board on [Cloudflare Workers](https://workers.cloudflare.com/), with D1 and Durable Objects. Open it in two tabs: cards you move sync automatically across tabs, you see each other's cursors and dragged cards, and opening the same issue lets you edit its title and rich-text description together with TipTap, `@telefunc/yjs`, and live colored selections and carets.

- **Live SQL queries with [`@telefunc/live`](https://telefunc.com/live):** One Drizzle query ends with `.live()`. When someone creates, edits, moves, or deletes a card, every open tab viewing that board refetches automatically.
- **Presence and live cursors with [`@telefunc/room`](https://telefunc.com/room):** Each tab joins a room with a name and a color that the server picks, can change its name with `me.updateMeta()`, and shares its cursor, the place where its dragged card will land, and its active-editor badge via `me.updatePresence()`.
- **Collaborative rich-text editing with [`@telefunc/yjs`](https://telefunc.com/yjs) + TipTap:** `openTask` opens a task's document in the board's room with `Doc.open()`, whose `load` and `save` keep it in D1, and returns it as a Yjs `Y.Doc`. `doc.awareness(me)` gives TipTap everyone's selections and carets, with their name and color.
- **Explicit typed RPC with [`createClient()`](https://telefunc.com/createClient) and `new Telefunc({ telefunctions })`:** Call server functions defined in `src/worker.ts` directly with full TypeScript inference and no codegen or REST routes.
- **Runtime input validation with [`shield()`](https://telefunc.com/shield) and Zod:** RPC arguments are validated at the server boundary before any telefunction runs.

Everyone who opens the app gets a board of their own, and shares it with its link. On Cloudflare, an hourly cron trigger deletes the boards that nobody opened or changed for a day.

## How the code is organized

| File | Role |
|---|---|
| [`src/worker.ts`](src/worker.ts) | Worker entry point: live D1 read (`.live()`), Room join (`Room.getOrCreate`), the tasks' documents (`Doc.open`), and `shield()`-validated Drizzle CRUD. |
| [`src/useBoard.ts`](src/useBoard.ts) | Browser data hook wiring TanStack Query + `@telefunc/live` + optimistic updates. |
| [`src/Presence.tsx`](src/Presence.tsx) | Room join, online avatar stack, remote cursors interpolated at display refresh rate, drag previews, and active-editor badges. |
| [`src/Board.tsx`](src/Board.tsx), [`src/TaskModal.tsx`](src/TaskModal.tsx), [`src/TaskCard.tsx`](src/TaskCard.tsx), [`src/RichTextField.tsx`](src/RichTextField.tsx) | React board, collaborative TipTap issue editor modal and card. |
| [`src/schema.ts`](src/schema.ts), [`src/board.ts`](src/board.ts) | Drizzle D1 schema, starter tasks, and shared types. |
| [`src/utils/`](src/utils/) | Focused one-per-file hooks and helpers: `useTaskSession.ts`, `useBoardDnd.ts`, `useOthersDrags.ts`, `useFlipCards.ts`, `cursorAt.ts`, `taskDoc.ts`, `taskStore.ts`, `openBoard.ts`, `memory.ts`, and `guardrails.ts`. |

## Run it locally

```bash
git clone git@github.com:telefunc/telefunc
cd telefunc/
pnpm install
pnpm run build
cd examples/kanban-board/
pnpm run dev
```

Then open http://localhost:3000, press **Share**, and open the link in a second tab. `pnpm run dev` creates the local D1 tables.

To run the production build in Wrangler's local runtime (no Cloudflare account needed):

```bash
pnpm run preview
```

Open the local URL Wrangler prints, press **Share**, and open the link in a second tab. It uses the same local D1 setup.

## Deploy

1. Sign in to your Cloudflare account:
   ```bash
   pnpm exec wrangler login
   ```
2. Create the D1 database:
   ```bash
   pnpm exec wrangler d1 create kanban-board
   ```
3. Replace `d1_databases[0].database_id` in `wrangler.jsonc` with the `database_id` it prints.
4. Create the tables:
   ```bash
   pnpm run db:migrate:remote
   ```
5. Build and deploy the Worker:
   ```bash
   pnpm run deploy
   ```
   Open the `workers.dev` URL Wrangler prints, press **Share**, and open the link in a second tab.
