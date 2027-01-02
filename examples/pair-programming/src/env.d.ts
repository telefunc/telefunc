/** The bindings of `cloudflare.config.ts` */
declare namespace Cloudflare {
  interface Env {
    SavedDoc: DurableObjectNamespace<import('./savedDoc').SavedDoc>
    Openings: RateLimit
    Requests: RateLimit
  }
}
