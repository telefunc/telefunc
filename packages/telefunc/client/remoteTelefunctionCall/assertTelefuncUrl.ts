export { assertTelefuncUrl, assertTelefuncUrlOrigin, getHttpBaseUrl }

import { assertUsage } from '../../utils/assert.js'

const ABSOLUTE_HTTP_URL_RE = /^https?:\/\//i

function assertTelefuncUrl(url: string): void {
  assertUsage(
    typeof url === 'string' && (url.startsWith('/') || ABSOLUTE_HTTP_URL_RE.test(url)),
    `The Telefunc URL ${JSON.stringify(url)} should start with "/", "http://" or "https://", see https://telefunc.com/telefuncUrl`,
  )
}

/** A relative URL needs the page's origin, unless a custom `fetch` takes it. */
function assertTelefuncUrlOrigin({ telefuncUrl, fetch }: { telefuncUrl: string; fetch: unknown }): void {
  assertUsage(
    !telefuncUrl.startsWith('/') || fetch !== undefined || getHttpBaseUrl() !== undefined,
    `There is no HTTP origin for the relative Telefunc URL ${JSON.stringify(telefuncUrl)}: pass a full URL or a custom \`fetch\` to \`createClient()\`, or bind the client with \`new Telefunc({ telefunctions, client })\`, see https://telefunc.com/createClient`,
  )
}

/** The URL a relative URL resolves against: the page's. */
function getHttpBaseUrl(): string | undefined {
  const base = globalThis.document?.baseURI ?? globalThis.location?.href
  return base !== undefined && ABSOLUTE_HTTP_URL_RE.test(base) ? base : undefined
}
