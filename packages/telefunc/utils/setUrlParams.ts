export { setUrlParams }

const PLUS_RE = /\+/g

function setUrlParams(url: string, params: Record<string, string>): string {
  const remaining = new Map(Object.entries(params))
  if (remaining.size === 0) return url
  const hashAt = url.indexOf('#')
  const hash = hashAt === -1 ? '' : url.slice(hashAt)
  const beforeHash = hashAt === -1 ? url : url.slice(0, hashAt)
  const queryAt = beforeHash.indexOf('?')
  const path = queryAt === -1 ? beforeHash : beforeHash.slice(0, queryAt)
  const query = queryAt === -1 ? '' : beforeHash.slice(queryAt + 1)
  const marked: string[] = []
  for (const entry of query.split('&')) {
    if (!entry) continue
    const name = decodeName(entry.split('=', 1)[0]!)
    if (!Object.prototype.hasOwnProperty.call(params, name)) {
      marked.push(entry)
    } else if (remaining.delete(name)) {
      marked.push(encodeParam(name, params[name]!))
    }
  }
  for (const [name, value] of remaining) marked.push(encodeParam(name, value))
  return `${path}?${marked.join('&')}${hash}`
}

function decodeName(name: string): string {
  try {
    return decodeURIComponent(name.replace(PLUS_RE, ' '))
  } catch {
    return name
  }
}

function encodeParam(name: string, value: string): string {
  return `${encodeURIComponent(name)}=${encodeURIComponent(value)}`
}
