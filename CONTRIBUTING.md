# Contributing

To develop Telefunc's documentation (`https://telefunc.com`):

- [Docs](#docs)

To develop Telefunc's source code:

- [Get started](#get-started)
- [Run tests](#run-tests)
- [Updating Telefunc](#updating-telefunc)

<br/>


## Get started

**1. Install**

```shell
git clone git@github.com:telefunc/telefunc
cd telefunc/ # Go to the monorepo root
pnpm install
```

> [!NOTE]
> See [System requirements](#system-requirements) for how to install pnpm.

**2. Build**

To build Telefunc's source code:

```shell
pnpm run build # At the monorepo root
```

Or, if you want to watch & re-build upon modifications:

```shell
pnpm run dev # At the monorepo root
```

> [!NOTE]
> When switching Git branches, you may need to run `$ pnpm reset` (at the monorepo root): it will re-install and re-build everything. It's required when switching to a branch that, for example, changes the `dependencies` list of `package.json`.

**3. Try**

To try your modifications, open a second shell and run:

```shell
cd examples/some-example/
pnpm run dev
```

<br/>


## Run tests

**Run all**

At the monorepo root:

```shell
# Run the unit tests /**/*.spec.js
pnpm exec vitest

# Run the end-to-end tests /**/*.test.js
pnpm exec test-e2e
```

> [!TIP]
> The end-to-end tests can take a lot of time. We therefore recommend the following:
> - Instead of running all end-to-end tests, run only the end-to-end tests of one example.
> - Instead of running all end-to-end tests locally, run them on GitHub: push your changes to your Telefunc fork (`github.com/your-username/telefunc`) and see the result of all end-to-end tests on the GitHub actions of your fork. On GitHub, the tests run in parallel and thus *much* faster than locally.

> [!NOTE]
> On Debian, [these additional steps](https://github.com/vikejs/vike/issues/283#issuecomment-1072974554) are required.

**Run subset**

To run the end-to-end tests of only one example:

```shell
cd examples/some-example/ # From the monorepo root
pnpm exec test-e2e
```

Or:

```shell
# Filter
pnpm exec test-e2e ome-exampl # At the monorepo root
```

<br/>


## Updating Telefunc

Any two 0.5.x versions must work together, even after skipping releases or rolling back.
Only add to what Telefunc stores or sends. Keep existing names, meanings and `WIRE_VERSION`.
Make new fields optional. Ignore unknown fields and preserve them when rewriting Redis records.
Keep counters and Redis room heads in their current format and store new data in a separate field or key.
For Postgres and Durable Objects, append a numbered SQL migration in `packages/postgres/src/migrations/`
or `packages/room/src/cloudflare/migrations/` and list it last in the corresponding `index.ts`.
Never edit, remove or reorder a released migration. Add only tables, non-unique indexes or columns
that allow NULL or have a default. Older servers must still be able to write.
Version 0.6 may change formats, use new storage names and start rooms over automatically.
After building, run `pnpm run test:updates` with Docker running.

<br/>


## Docs

To develop Telefunc's documentation (`https://telefunc.com`):

**1. Install**

```shell
git clone git@github.com:telefunc/telefunc
cd telefunc/ # Go to the monorepo root
pnpm install
```

> [!NOTE]
> See [System requirements](#system-requirements) for how to install pnpm.

**2. Develop**

```shell
cd docs/ # From the monorepo root
pnpm run dev
```

<br/>


## System requirements

- Node.js `>=22.12.0`
- [pnpm](https://pnpm.io)

> [!NOTE]
> To install [pnpm](https://pnpm.io) run:
> ```shell
> npm install -g pnpm
> ```
> (Or see [pnpm Docs > Installation](https://pnpm.io/installation) for alternative methods.)

> [!NOTE]
> These requirements are only needed for developing the source code of Telefunc. The npm package `telefunc` itself can be used with any package manager.
