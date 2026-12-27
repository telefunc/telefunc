import adapter from '@sveltejs/adapter-auto'
import { sveltekit } from '@sveltejs/kit/vite'
import { vitePreprocess } from '@sveltejs/vite-plugin-svelte'
import { defineConfig } from 'vite'
import { telefunc } from 'telefunc/vite'

export default defineConfig({
  plugins: [sveltekit({ adapter: adapter(), preprocess: vitePreprocess() }), telefunc()],

  // [Telefunc CI] Avoid hard page reload upon Vite discovering new dependencies to optimize: hard reloads cause random browser errors breaking the CI.
  optimizeDeps: { include: ['clsx', 'devalue'] },

  // [Telefunc CI] Test robust loading of telefunctions.
  // @ts-expect-error
  vitePluginServerEntry: {
    disableAutoImport: true,
  },

  // [Telefunc CI] Workaround for what seems to be a SvelteKit issue
  ssr: { external: ['telefunc'] },
})
