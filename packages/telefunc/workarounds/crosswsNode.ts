// crossws prepends the origin to the request target, so it needs origin-form here.
// TODO: remove once https://github.com/h3js/crossws/commit/442ba0b23a204e8ce8d1445f3fb3b5fcb9768561 is released.
export { normalizeCrosswsUpgradeUrl }

import type { IncomingMessage } from 'node:http'

function normalizeCrosswsUpgradeUrl(request: IncomingMessage, url: URL): void {
  if (request.url && !request.url.startsWith('/')) request.url = `${url.pathname}${url.search}`
}
