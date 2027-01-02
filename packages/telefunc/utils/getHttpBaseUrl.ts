export { getHttpBaseUrl, ABSOLUTE_HTTP_URL_RE }

const ABSOLUTE_HTTP_URL_RE = /^https?:\/\//i

/** The URL a relative URL resolves against: the page's. */
function getHttpBaseUrl(): string | undefined {
  const base = globalThis.document?.baseURI ?? globalThis.location?.href
  return base !== undefined && ABSOLUTE_HTTP_URL_RE.test(base) ? base : undefined
}
