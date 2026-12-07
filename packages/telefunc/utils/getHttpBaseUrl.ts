export { getHttpBaseUrl, ABSOLUTE_HTTP_URL_RE }

const ABSOLUTE_HTTP_URL_RE = /^https?:\/\/[^/\s?#]+/i

function getHttpBaseUrl(): string | undefined {
  const baseURI = globalThis.document?.baseURI
  if (baseURI && ABSOLUTE_HTTP_URL_RE.test(baseURI)) return baseURI
  const href = globalThis.location?.href
  if (href && ABSOLUTE_HTTP_URL_RE.test(href)) return href
}
