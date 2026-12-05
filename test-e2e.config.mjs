export default {
  ci: {
    jobs: getCiJobs(),
  },
  tolerateError,
  // The dockerized e2e suite (`.test-docker.*`) hits Caddy at https://localhost:8443 with a
  // cert from Caddy's auto-generated local CA — Chromium has no reason to trust that CA, so
  // we tell it to skip cert validation. Same flag is harmless for non-docker tests that
  // already speak HTTP or have a real cert chain.
  // The fake camera, granted without a prompt, feeds the playground's video chat page.
  chromiumLaunchOptions: {
    args: ['--ignore-certificate-errors', '--use-fake-ui-for-media-stream', '--use-fake-device-for-media-stream'],
  },
}

function getCiJobs() {
  const ubuntu = {
    os: 'ubuntu-latest',
    node_version: '26',
  }
  const win = {
    os: 'windows-latest',
    node_version: '26',
  }
  // The oldest Node.js Telefunc supports.
  const ubuntuOldest = {
    os: 'ubuntu-latest',
    node_version: '22',
  }
  const setups = [ubuntu, win]
  const setupModern = [ubuntu]

  return [
    // Vitest
    {
      name: 'Vitest',
      command: 'pnpm run test:units',
      setups: [ubuntu, ubuntuOldest],
    },

    // TypeScript
    {
      name: 'TypeScript',
      command: 'pnpm run test:types',
      setups: [ubuntu],
    },
    {
      name: 'Released API',
      command: 'pnpm run test:released-api',
      setups: [ubuntu],
    },
    // @telefunc/redis against Redis 7.0.0 and 7.4.12, Valkey 7.2.5 and 8.1.1, each store in Docker
    {
      name: 'Redis stores',
      command: 'pnpm run test:redis-stores',
      setups: [ubuntu],
    },

    // @brillout/test-e2e
    {
      name: 'Vite',
      setups,
    },
    {
      name: 'Playground Stream',
      // Tests use bash-only syntax (`fuser`, `rm -rf`, `2>/dev/null`) and the docker test needs Linux containers => Ubuntu-only
      setups: setupModern,
      // One CI job per group, its files one after another, each with its own server
      groups: {
        'dev, SSE': [
          '.test-dev.binary-inline.sse.test.ts',
          '.test-dev.channel.sse.test.ts',
          '.test-dev.sse-inline.sse.test.ts',
        ],
        'dev, WebSocket': [
          '.test-dev.binary-inline.upgrade.test.ts',
          '.test-dev.channel.ws.test.ts',
          '.test-dev.sse-inline.ws.test.ts',
        ],
        'binary-inline, SSE and Node adapters': [
          '.test-preview.binary-inline.sse.test.ts',
          '.test-preview.binary-inline.node.test.ts',
          '.test-preview.binary-inline.readable.test.ts',
        ],
        'binary-inline, upgrade': ['.test-preview.binary-inline.upgrade.test.ts'],
        'sse-inline, SSE': ['.test-preview.sse-inline.sse.test.ts'],
        'sse-inline, WebSocket': ['.test-preview.sse-inline.ws.test.ts'],
        'channel, SSE': [
          '.test-preview.channel.sse.test.ts',
          '.test-preview.channel-short-reconnect.sse.test.ts',
          '.test-preview.channel-slow-post.sse.test.ts',
          '.test-preview.channel-max-memory.sse.test.ts',
        ],
        'channel, WebSocket': [
          '.test-preview.channel.ws.test.ts',
          '.test-preview.channel-short-reconnect.ws.test.ts',
          '.test-preview.channel-slow-ping.ws.test.ts',
          '.test-preview.channel-max-memory.ws.test.ts',
        ],
        'Bun and Deno': [
          '.test-preview.channel.bun.test.ts',
          '.test-preview.channel.deno.test.ts',
          '.test-preview.room.bun.test.ts',
          '.test-preview.room.deno.test.ts',
        ],
        'Room and publish': [
          '.test-preview.room-redis.ws.test.ts',
          '.test-preview.room-timeouts.ws.test.ts',
          '.test-preview.publish.ws.test.ts',
        ],
        'Cloudflare, SSE': [
          '.test-preview.binary-inline.sse.cloudflare.test.ts',
          '.test-preview.channel.sse.cloudflare.test.ts',
        ],
        'Cloudflare, WebSocket': [
          '.test-preview.binary-inline.upgrade.cloudflare.test.ts',
          '.test-preview.sse-inline.ws.cloudflare.test.ts',
          '.test-preview.channel.ws.cloudflare.test.ts',
        ],
        Docker: ['.test-docker.binary-inline.sse.test.ts', '.test-docker.binary-inline.ws.test.ts'],
        'Docker, Redis': ['.test-docker.redis-room.test.ts', '.test-docker.redis-cluster.test.ts'],
      },
    },
    {
      name: 'React Native',
      setups,
    },
    {
      name: 'Cloudflare',
      setups: setupModern,
    },
    {
      name: 'Cloudflare Links',
      command: 'pnpm --dir test/@cloudflare_vite-plugin run test:links',
      setups: setupModern,
    },
    {
      name: 'Next.js',
      setups,
    },
    {
      name: 'SvelteKit',
      setups,
    },
    {
      name: 'https://telefunc.com',
      setups: setupModern,
    },
  ]
}

function tolerateError({ logSource, logText }) {
  return (
    // TO-DO/eventually: move everything to this array
    [
      // [18:13:12.528][/.test-docker.binary-inline.sse.test.ts][pnpm test:docker][stderr] [PLUGIN_TIMINGS] Your build spent significant time in plugins. Here is a breakdown:
      //   - telefunc:pluginTransformTelefuncFiles (77%)
      //   - vike:pluginVirtualFiles (8%)
      //   - vite:css (7%)
      //   - ud:catch-all (7%)
      // See https://rolldown.rs/options/checks#plugintimings for more details.
      '[PLUGIN_TIMINGS] Your build spent significant time in plugin',
      // [22:41:29.864][\examples\next][npm run dev][stderr] Watchpack Error (initial scan): Error: EINVAL: invalid argument, lstat 'D:\DumpStack.log.tmp'
      'Watchpack Error (initial scan)',
      // Error: [DocPress][Warning] prop `text` is deprecated
      'prop `text` is deprecated',

      // [18:54:59.547][/docs/.test-preview.test.ts][pnpm run preview][stderr] warnings when minifying css:
      // Warning: G] Transforming this CSS nesting syntax is not supported in the configured target environment ("chrome87", "edge88", "es2020", "firefox78", "safari14") [unsupported-css-nesting]
      'CSS nesting syntax is not supported in the configured target environment',

      // [05:16:40.038][/examples/next][pnpm run dev][stderr] (node:2650) ExperimentalWarning: localStorage is not available because --localstorage-file was not provided.
      'localStorage is not available because --localstorage-file was not provided',

      // [11:03:16.814][/docs/.test-dev.test.ts][pnpm run dev][stderr] Cannot optimize dependency: @brillout/docpress/renderer/onRenderClient, present in 'optimizeDeps.include'
      'Cannot optimize dependency: @brillout/docpress/renderer/onRenderClient',

      // [21:29:57.330][/docs/.test-dev.test.ts][pnpm run dev][stderr] Cannot optimize dependency: @brillout/docpress/Layout, present in 'optimizeDeps.include'
      'Cannot optimize dependency: @brillout/docpress/Layout',
    ].some((t) => logText.includes(t)) ||
    isRollupEmptyChunkWarning() ||
    isSveltekitTypesGenWarning() ||
    isCJSVikeWarning() ||
    isCJSViteWarning() ||
    isVikeDeprecatedDesignWarning() ||
    isNextJsEslintWarning()
  )

  function isRollupEmptyChunkWarning() {
    return logSource === 'stderr' && logText.includes('Generated an empty chunk: "hooks"')
  }

  function isSveltekitTypesGenWarning() {
    return logSource === 'stderr' && logText.includes('Cannot find base config file "./.svelte-kit/tsconfig.json"')
  }

  function isCJSVikeWarning() {
    return (
      logSource === 'stderr' &&
      logText.includes('We recommend setting ') &&
      logText.includes('/package.json#type to "module", see https://vike.dev/CJS')
    )
  }
  function isCJSViteWarning() {
    return (
      logSource === 'stderr' &&
      logText.includes(
        "The CJS build of Vite's Node API is deprecated. See https://vitejs.dev/guide/troubleshooting.html#vite-cjs-node-api-deprecated for more details.",
      )
    )
  }

  function isVikeDeprecatedDesignWarning() {
    return (
      logSource === 'stderr' &&
      (logText.includes(
        // Old warning
        'You are using the old deprecated design, update to the new V1 design, see https://vike.dev/migration/v1-design',
      ) ||
        logText.includes(
          // New warning
          "You are using Vike's deprecated design. Update to the new V1 design, see https://vike.dev/migration/v1-design for how to migrate.",
        ))
    )
  }

  function isNextJsEslintWarning() {
    return (
      logSource === 'stderr' &&
      logText.includes(
        "DeprecationWarning: 'originalKeywordKind' has been deprecated since v5.0.0 and will no longer be usable after v5.2.0. Use 'identifierToKeywordKind(identifier)' instead.",
      )
    )
  }
}
