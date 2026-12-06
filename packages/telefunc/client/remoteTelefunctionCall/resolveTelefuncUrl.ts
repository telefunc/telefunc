export { resolveTelefuncUrl, assertTelefuncUrl, getHttpBaseUrl }

import { assertUsage } from '../../utils/assert.js'

const ABSOLUTE_HTTP_URL_RE = /^https?:\/\/[^/\s?#]+/i

function assertTelefuncUrl(url: string): void {
  assertUsage(
    ABSOLUTE_HTTP_URL_RE.test(url) || url.startsWith('/'),
    `The Telefunc URL "${url}" must start with "/" or include "http://" or "https://". See https://telefunc.com/telefuncUrl.`,
  )
}

function resolveTelefuncUrl(url: string, customFetch: boolean): string {
  assertTelefuncUrl(url)
  assertUsage(
    !url.startsWith('/') || customFetch || getHttpBaseUrl(),
    'There is no HTTP origin for this relative Telefunc URL. Pass a full URL or a custom `fetch`, or bind the client with `new Telefunc({ telefunctions, client })`.',
  )
  return url
}

function getHttpBaseUrl(): string | undefined {
  const href = globalThis.location?.href
  if (href && ABSOLUTE_HTTP_URL_RE.test(href)) return href
  const baseURI = globalThis.document?.baseURI
  if (baseURI && ABSOLUTE_HTTP_URL_RE.test(baseURI)) return baseURI
}
