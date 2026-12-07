export { assertTelefuncUrl, assertTelefuncUrlOrigin }

import { assertUsage } from '../../utils/assert.js'

import { getHttpBaseUrl, ABSOLUTE_HTTP_URL_RE } from '../../utils/getHttpBaseUrl.js'

function assertTelefuncUrl(url: string): void {
  assertUsage(
    typeof url === 'string' && (url.startsWith('/') || ABSOLUTE_HTTP_URL_RE.test(url)),
    `The Telefunc URL "${url}" must start with "/" or include "http://" or "https://". See https://telefunc.com/telefuncUrl.`,
  )
}

function assertTelefuncUrlOrigin(url: string, customFetch: boolean): void {
  if (!url.startsWith('/') || customFetch || getHttpBaseUrl()) return
  assertUsage(
    !url.startsWith('//'),
    'There is no HTTP origin for this protocol-relative Telefunc URL. Pass a full URL or a custom `fetch`.',
  )
  assertUsage(
    false,
    'There is no HTTP origin for this relative Telefunc URL. Pass a full URL or a custom `fetch`, or bind the client with `new Telefunc({ telefunctions, client })`.',
  )
}
