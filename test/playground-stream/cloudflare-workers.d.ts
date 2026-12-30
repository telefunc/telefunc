// What server.cloudflare.ts reads of Cloudflare's runtime. Cloudflare's own types would replace the DOM's `Request` and
// `Response` in the whole app.
declare module 'cloudflare:workers' {
  import type { DurableObjectId } from '@cloudflare/workers-types/experimental'

  export const exports: {
    TelefuncDurableObject: {
      idFromName(name: string): DurableObjectId
      get(id: DurableObjectId): { fetch(request: Request): Promise<Response> }
    }
  }
}
