/** The bindings of `cloudflare.config.ts` */
interface Env extends Cloudflare.Env {}

declare namespace Cloudflare {
  interface Env {
    TelefuncDurableObject: DurableObjectNamespace
    BoardStorage: DurableObjectNamespace<import('./server/BoardStorage').BoardStorage>
    OpenLimit: RateLimit
  }
}
