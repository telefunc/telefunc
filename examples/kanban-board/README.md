A collaborative Kanban board on [Cloudflare Workers](https://workers.cloudflare.com/), with D1 and Durable Objects. Open it in two tabs: a card you move in one moves in the other, and you see each other's cursor and the card being dragged.

- Live updates with [`@telefunc/live`](https://telefunc.com/live): the board reads from one Drizzle query ending with `.live()`. When someone changes a card, every open tab fetches the updated board automatically.
- Presence and cursors with [`@telefunc/room`](https://telefunc.com/room): each open tab joins a room with a server-picked name and color, shares its cursor and dragged card via ephemeral presence (`me.updatePresence()`, `room.onPresence()`), and automatically coalesces updates in memory (~30/s) with instant state for late joiners.
- Plain-object telefunctions with [`createClient()`](https://telefunc.com/createClient) and `new Telefunc({ telefunctions })`: call server functions defined in `src/worker.ts` without `.telefunc.ts` files.
- Argument validation with [`shield()`](https://telefunc.com/shield) and Zod schemas: invalid inputs are rejected before a telefunction runs.
- Public-board limits: each board holds up to 40 tasks, a word filter rejects blocked words in task text, and each visitor is limited to 30 writes a minute per Worker isolate.

The code is in `src/worker.ts` (server) and `src/useBoard.ts` (browser). The board's "Code" button shows both.

## Run it locally

```bash
git clone git@github.com:telefunc/telefunc
cd telefunc/
pnpm install
pnpm run build
cd examples/kanban-board/
pnpm run dev
```

Then open http://localhost:3000 in two tabs. `pnpm run dev` applies the local D1 migration and seeds the demo tasks automatically.

To run the production build in Wrangler's local runtime (no Cloudflare account needed):

```bash
pnpm run preview
```

Open the local URL Wrangler prints in two tabs. It uses the same local D1 setup.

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
4. Create the tables and the demo tasks:
   ```bash
   pnpm run db:migrate:remote
   ```
5. Build and deploy the Worker:
   ```bash
   pnpm run deploy
   ```
   Open the `workers.dev` URL Wrangler prints in two tabs.
