/** The bindings of `cloudflare.config.ts` */
declare namespace Cloudflare {
  interface Env {
    BoardStorage: DurableObjectNamespace<import('./server/BoardStorage').BoardStorage>
    OpenLimit: RateLimit
  }
}
