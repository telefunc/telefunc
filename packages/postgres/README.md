# `@telefunc/postgres`

Use Postgres to share [broadcasts](https://telefunc.com/channel#broadcast) and [rooms](https://telefunc.com/room) across your Telefunc servers. This also works for [collaborative documents](https://telefunc.com/yjs) and [live queries](https://telefunc.com/live).

## Install

To use [node-postgres](https://node-postgres.com/), install both packages.

```bash
npm install @telefunc/postgres pg
```

Call `installPostgres()` in your server entry before using Broadcast or Room. You can pass your existing pool.

```ts
import pg from 'pg'
import { installPostgres } from '@telefunc/postgres'

const pool = new pg.Pool({ connectionString: process.env.DATABASE_URL })
installPostgres(pool)
```

With [Postgres.js](https://github.com/porsager/postgres), install `@telefunc/postgres` and `postgres` and pass your SQL client.

```ts
import postgres from 'postgres'
import { installPostgres } from '@telefunc/postgres'

const sql = postgres(process.env.DATABASE_URL)
installPostgres(sql)
```

## Connection

Point every server at the same Postgres database (14 or later). Use a direct address so your server can receive notifications. Avoid transaction pooling, including Supabase's port 6543 and Neon addresses containing `-pooler`.

Allow up to five extra connections per server (one for notifications and up to four for queries). Telefunc uses your client's connection settings and leaves your pool available to your app. On first use, Telefunc creates a schema called `telefunc`. If your database role can't create schemas, ask the database owner to run `CREATE SCHEMA telefunc AUTHORIZATION your_role` with your role's name.

For browser connections, configure [sticky sessions](https://telefunc.com/stream/scale#sticky-sessions).

## If Postgres restarts

After a normal restart, your servers catch up within the [replay limits](https://telefunc.com/broadcast-config). A crash clears the messages kept for replay. With the default Postgres settings, you can also lose up to about 0.6 seconds of recent messages and room changes. Telefunc leaves the durability of your app's own writes unchanged.

For voice, video or a high volume of messages, use [Redis](https://telefunc.com/redis).
