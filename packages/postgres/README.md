# `@telefunc/postgres`

Use Postgres to share [broadcasts](https://telefunc.com/broadcast) and [rooms](https://telefunc.com/room) across your Telefunc servers. This also works for [collaborative documents](https://telefunc.com/yjs) and [live queries](https://telefunc.com/live).

For a high volume of messages, use [Redis](https://telefunc.com/redis).

## Install

```bash
npm install @telefunc/postgres pg
```

Call `installPostgres()` with your existing pool in each server entry before using Broadcast or Room.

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

const url = process.env.DATABASE_URL
if (!url) throw new Error('Set DATABASE_URL')
const sql = postgres(url)
installPostgres(sql)
```

Enable [sticky sessions](https://telefunc.com/stream/scale) for browser connections across servers. Room calls wait up to [`reconnectTimeout`](https://telefunc.com/broadcast-config) for Postgres to come back.

See the [Postgres guide](https://telefunc.com/postgres) for connection requirements, restart recovery, errors and limits.
