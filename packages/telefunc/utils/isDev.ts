export { isDevCheck }
export { applyDev }
export { applyPreview }

import type { ConfigEnv } from 'vite'

// slopzero-ignore deleted-invariant: Astro leaves `isPreview` out, and `assertViteVersion()` checks the version
function isDevCheck(configEnv: ConfigEnv): boolean {
  const { isPreview, command } = configEnv
  return command === 'serve' && !isPreview
}

function applyDev(_: unknown, env: ConfigEnv): boolean {
  return isDevCheck(env)
}

function applyPreview(_: unknown, env: ConfigEnv): boolean {
  return env.command == 'serve' && !isDevCheck(env)
}
