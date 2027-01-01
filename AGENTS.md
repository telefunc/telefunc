## Updating Telefunc

Any two 0.5.x versions must work together, even after skipping releases or rolling back.
Only add to what Telefunc stores or sends. Keep existing names, meanings and `WIRE_VERSION`.
Make new fields optional. Ignore unknown fields and preserve them when rewriting Redis records.
For Postgres and Durable Objects, append a numbered SQL migration in `packages/postgres/src/migrations/`
or `packages/room/src/cloudflare/migrations/` and list it last in the corresponding `index.ts`.
Never edit, remove or reorder a released migration. Add only tables, non-unique indexes or columns
that allow NULL or have a default. Older servers must still be able to write.
Version 0.6 may change formats, use new storage names and start rooms over automatically.
After building, run `pnpm run test:updates` with Docker running.
