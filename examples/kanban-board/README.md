A collaborative Kanban board on [Cloudflare Workers](https://workers.cloudflare.com/), with D1 and Durable Objects. Open it in two tabs: a card you move in one moves in the other, and you see each other's cursor and the card being dragged.

What it shows:

- [`@telefunc/live`](https://telefunc.com/live): the board is one Drizzle query ending with `.live()`. Every open tab fetches it again when a write changes it, without invalidating anything by hand.
- [`@telefunc/room`](https://telefunc.com/room): who is on the board, with a name and color the server picks, and everyone's cursor on a lossy track.
- [`createClient()`](https://telefunc.com/createClient) and `new Telefunc({ telefunctions })`: telefunctions in a plain object, no `.telefunc.ts` files.
- [`shield()`](https://telefunc.com/shield) with Zod schemas: every argument is validated before a telefunction runs.
- Guardrails for a public board: at most 40 tasks per board, a word filter, and a light write limit: 30 writes a minute per visitor, counted in each Worker isolate.

The code is in `src/telefunctions.ts` (server) and `src/useBoard.ts` (browser). The board's "Code" button shows both.

## Run it locally

```bash
git clone git@github.com:telefunc/telefunc
cd telefunc/
pnpm install
pnpm run build
cd examples/kanban-board/
pnpm run dev
```

Then open http://localhost:3000 in two tabs. The first visit creates the D1 tables and the demo tasks in a local database.

To run the production build in Wrangler's local runtime:

```bash
pnpm run preview
```

## Deploy

1. Create the D1 database:
   ```bash
   pnpm exec wrangler d1 create kanban-board
   ```
2. Paste the `database_id` it prints into `wrangler.jsonc`.
3. Create the tables and the demo tasks:
   ```bash
   pnpm run db:migrate:remote
   ```
4. Build and deploy the Worker:
   ```bash
   pnpm run deploy
   ```
