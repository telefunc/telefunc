export { assertTelefuncUrl, assertTelefuncUrlOrigin }

import { assertUsage } from '../../utils/assert.js'
import { ABSOLUTE_HTTP_URL_RE, getHttpBaseUrl } from '../../utils/getHttpBaseUrl.js'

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
    `There is no HTTP origin for the relative Telefunc URL ${JSON.stringify(telefuncUrl)}: pass a full URL or a custom \`fetch\` to \`createClient()\`, or bind the client with \`new Telefunc({ telefunctions, client })\`, see https://telefunc.com/createClient#options`,
  )
}
