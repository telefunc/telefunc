export { resolveTelefuncUrl, assertTelefuncUrl }

import { assertUsage } from '../../utils/assert.js'

const ABSOLUTE_HTTP_URL_RE = /^https?:\/\/[^/\s?#]+/i

function assertTelefuncUrl(url: string): void {
  assertUsage(
    ABSOLUTE_HTTP_URL_RE.test(url) || url.startsWith('/'),
    `The Telefunc URL "${url}" must start with "/" or include "http://" or "https://". See https://telefunc.com/telefuncUrl.`,
  )
}

function resolveTelefuncUrl(url: string): string {
  if (ABSOLUTE_HTTP_URL_RE.test(url)) return url
  assertTelefuncUrl(url)
  const location = globalThis.location?.href
  const base = location && ABSOLUTE_HTTP_URL_RE.test(location) ? location : globalThis.document?.baseURI
  assertUsage(
    base && ABSOLUTE_HTTP_URL_RE.test(base),
    'There is no HTTP origin for this relative Telefunc URL. Pass a full URL to createClient({ url: "https://api.example.com/_telefunc" }) or set config.telefuncUrl.',
  )
  return new URL(url, base).href
}
