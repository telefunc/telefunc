import{n}from"../chunks/chunk-BLXQ4ufn.js";import{n as t,t as e}from"../chunks/chunk-Tflsgghl.js";import{c,j as i,t as o}from"../chunks/chunk-BIMmAgUh.js";import{a}from"../chunks/chunk-CHaKyXoj.js";var s=n({default:()=>d,pageSectionsExport:()=>l}),r=i(),l=[{pageSectionId:`sticky-sessions`,pageSectionLevel:2,pageSectionTitle:`Sticky sessions`},{pageSectionId:`nginx-ip-hash`,pageSectionLevel:3,pageSectionTitle:"Nginx — `ip_hash`"},{pageSectionId:`haproxy-cookie`,pageSectionLevel:3,pageSectionTitle:`HAProxy — cookie`},{pageSectionId:`caddy-lb-policy-cookie`,pageSectionLevel:3,pageSectionTitle:"Caddy — `lb_policy cookie`"},{pageSectionId:`check-it`,pageSectionLevel:3,pageSectionTitle:`Check it`},{pageSectionId:`aws-alb-target-group-stickiness`,pageSectionLevel:3,pageSectionTitle:`AWS ALB — target-group stickiness`},{pageSectionId:`broadcast`,pageSectionLevel:2,pageSectionTitle:`Broadcast`},{pageSectionId:`cloudflare`,pageSectionLevel:2,pageSectionTitle:`Cloudflare`},{pageSectionId:`see-also`,pageSectionLevel:2,pageSectionTitle:`See also`}];function u(n){let t={a:`a`,code:`code`,figure:`figure`,li:`li`,p:`p`,pre:`pre`,span:`span`,strong:`strong`,ul:`ul`,...o(),...n.components};return r.jsxs(r.Fragment,{children:[r.jsxs(t.p,{children:[r.jsx(t.strong,{children:`Environment`}),`: server.`]}),`
`,r.jsx(a,{}),`
`,r.jsxs(t.p,{children:[`To run `,r.jsx(c,{href:`/stream`,children:`Telefunc Stream`}),` behind a load balancer:`]}),`
`,r.jsxs(t.ul,{children:[`
`,r.jsxs(t.li,{children:[`Use `,r.jsx(c,{href:`#sticky-sessions`,children:`sticky sessions`}),` for browser channels, rooms, and callbacks.`]}),`
`,r.jsxs(t.li,{children:[`Install `,r.jsx(c,{href:`/redis`,children:r.jsx(t.code,{children:`@telefunc/redis`})}),` or `,r.jsx(c,{href:`/postgres`,children:r.jsx(t.code,{children:`@telefunc/postgres`})}),` to share broadcasts and rooms across servers.`]}),`
`]}),`
`,r.jsx(`h2`,{id:`sticky-sessions`,children:`Sticky sessions`}),`
`,r.jsxs(t.p,{children:[`Route every `,r.jsx(t.code,{children:`/_telefunc`}),` request from a given client to the same server so channels can reconnect. A stream that completes in one HTTP response, such as a returned `,r.jsx(t.code,{children:`AsyncGenerator`}),`, works on any server.`]}),`
`,r.jsxs(t.p,{children:[`Behind a reverse proxy, set Node.js's `,r.jsx(t.a,{href:`https://nodejs.org/api/http.html#serverkeepalivetimeout`,children:r.jsx(t.code,{children:`server.keepAliveTimeout`})}),` above your proxy's idle timeout to avoid 502 responses.`]}),`
`,r.jsxs(`h3`,{id:`nginx-ip-hash`,children:[`Nginx — `,r.jsx(`code`,{children:`ip_hash`})]}),`
`,r.jsx(t.figure,{"data-rehype-pretty-code-figure":``,children:r.jsx(t.pre,{tabIndex:`0`,"data-language":`nginx`,"data-theme":`docpress-light docpress-dark`,children:r.jsxs(t.code,{"data-language":`nginx`,"data-theme":`docpress-light docpress-dark`,style:{display:`grid`},children:[r.jsx(t.span,{"data-line":``,children:r.jsx(t.span,{style:{"--shiki-light":`#5C646C`,"--shiki-dark":`#8B949E`},children:`# Inside the http block, e.g. /etc/nginx/conf.d/my-app.conf`})}),`
`,r.jsx(t.span,{"data-line":``,children:` `}),`
`,r.jsxs(t.span,{"data-line":``,children:[r.jsx(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:`upstream`}),r.jsx(t.span,{style:{"--shiki-light":`#953800`,"--shiki-dark":`#FFA657`},children:` telefunc `}),r.jsx(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:`{`})]}),`
`,r.jsxs(t.span,{"data-line":``,children:[r.jsx(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:`  ip_hash`}),r.jsx(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:`;`})]}),`
`,r.jsxs(t.span,{"data-line":``,children:[r.jsx(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:`  server`}),r.jsx(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:` app1:3000;`})]}),`
`,r.jsxs(t.span,{"data-line":``,children:[r.jsx(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:`  server`}),r.jsx(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:` app2:3000;`})]}),`
`,r.jsx(t.span,{"data-line":``,children:r.jsx(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:`}`})}),`
`,r.jsx(t.span,{"data-line":``,children:` `}),`
`,r.jsxs(t.span,{"data-line":``,children:[r.jsx(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:`map`}),r.jsx(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:` $`}),r.jsx(t.span,{style:{"--shiki-light":`#953800`,"--shiki-dark":`#FFA657`},children:`http_upgrade`}),r.jsx(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:` $connection_upgrade {`})]}),`
`,r.jsxs(t.span,{"data-line":``,children:[r.jsx(t.span,{style:{"--shiki-light":`#0550AE`,"--shiki-dark":`#79C0FF`},children:`  default`}),r.jsx(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:` upgrade;`})]}),`
`,r.jsxs(t.span,{"data-line":``,children:[r.jsx(t.span,{style:{"--shiki-light":`#0A3069`,"--shiki-dark":`#A5D6FF`},children:`  ''`}),r.jsx(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:` close;`})]}),`
`,r.jsx(t.span,{"data-line":``,children:r.jsx(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:`}`})}),`
`,r.jsx(t.span,{"data-line":``,children:` `}),`
`,r.jsxs(t.span,{"data-line":``,children:[r.jsx(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:`server`}),r.jsx(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:` {`})]}),`
`,r.jsxs(t.span,{"data-line":``,children:[r.jsx(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:`  listen `}),r.jsx(t.span,{style:{"--shiki-light":`#0550AE`,"--shiki-dark":`#79C0FF`},children:`80`}),r.jsx(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:`;`})]}),`
`,r.jsx(t.span,{"data-line":``,children:` `}),`
`,r.jsxs(t.span,{"data-line":``,children:[r.jsx(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:`  location`}),r.jsx(t.span,{style:{"--shiki-light":`#953800`,"--shiki-dark":`#FFA657`},children:` / `}),r.jsx(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:`{`})]}),`
`,r.jsxs(t.span,{"data-line":``,children:[r.jsx(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:`    proxy_pass `}),r.jsx(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:`http://telefunc;`})]}),`
`,r.jsx(t.span,{"data-line":``,children:r.jsx(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:`  }`})}),`
`,r.jsx(t.span,{"data-line":``,children:` `}),`
`,r.jsxs(t.span,{"data-line":``,children:[r.jsx(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:`  location`}),r.jsx(t.span,{style:{"--shiki-light":`#953800`,"--shiki-dark":`#FFA657`},children:` /_telefunc `}),r.jsx(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:`{`})]}),`
`,r.jsxs(t.span,{"data-line":``,children:[r.jsx(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:`    proxy_pass `}),r.jsx(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:`http://telefunc;`})]}),`
`,r.jsxs(t.span,{"data-line":``,children:[r.jsx(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:`    proxy_http_version `}),r.jsx(t.span,{style:{"--shiki-light":`#0550AE`,"--shiki-dark":`#79C0FF`},children:`1.1`}),r.jsx(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:`;`})]}),`
`,r.jsxs(t.span,{"data-line":``,children:[r.jsx(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:`    proxy_set_header `}),r.jsx(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:`Upgrade $http_upgrade; `}),r.jsx(t.span,{style:{"--shiki-light":`#5C646C`,"--shiki-dark":`#8B949E`},children:`# WebSocket`})]}),`
`,r.jsxs(t.span,{"data-line":``,children:[r.jsx(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:`    proxy_set_header `}),r.jsx(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:`Connection $connection_upgrade;`})]}),`
`,r.jsxs(t.span,{"data-line":``,children:[r.jsx(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:`    proxy_set_header `}),r.jsx(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:`X-Forwarded-Host $http_host; `}),r.jsx(t.span,{style:{"--shiki-light":`#5C646C`,"--shiki-dark":`#8B949E`},children:`# WebSocket origin check`})]}),`
`,r.jsxs(t.span,{"data-line":``,children:[r.jsx(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:`    proxy_buffering `}),r.jsx(t.span,{style:{"--shiki-light":`#0550AE`,"--shiki-dark":`#79C0FF`},children:`off`}),r.jsx(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:`; `}),r.jsx(t.span,{style:{"--shiki-light":`#5C646C`,"--shiki-dark":`#8B949E`},children:`# SSE`})]}),`
`,r.jsxs(t.span,{"data-line":``,children:[r.jsx(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:`    proxy_read_timeout `}),r.jsx(t.span,{style:{"--shiki-light":`#0550AE`,"--shiki-dark":`#79C0FF`},children:`1h`}),r.jsx(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:`;`})]}),`
`,r.jsx(t.span,{"data-line":``,children:r.jsx(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:`  }`})}),`
`,r.jsx(t.span,{"data-line":``,children:r.jsx(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:`}`})})]})})}),`
`,r.jsx(`h3`,{id:`haproxy-cookie`,children:`HAProxy — cookie`}),`
`,r.jsx(t.pre,{children:r.jsx(t.code,{children:`frontend web
  mode http
  bind :80
  default_backend telefunc

backend telefunc
  mode http
  timeout tunnel 1h
  cookie SERVERID insert indirect nocache
  server app1 app1:3000 check cookie app1
  server app2 app2:3000 check cookie app2
`})}),`
`,r.jsxs(`h3`,{id:`caddy-lb-policy-cookie`,children:[`Caddy — `,r.jsx(`code`,{children:`lb_policy cookie`})]}),`
`,r.jsx(t.pre,{children:r.jsx(t.code,{children:`# Caddyfile

example.com {
  reverse_proxy app1:3000 app2:3000 {
    lb_policy cookie
  }
}
`})}),`
`,r.jsx(`h3`,{id:`check-it`,children:`Check it`}),`
`,r.jsxs(t.p,{children:[`Add a response header with the server's name. In the browser's network tab, check that `,r.jsx(t.code,{children:`/_telefunc`}),` requests reach the same server, including after going offline briefly and reconnecting.`]}),`
`,r.jsx(`h3`,{id:`aws-alb-target-group-stickiness`,children:`AWS ALB — target-group stickiness`}),`
`,r.jsxs(t.p,{children:[`In the target group's attributes, enable `,r.jsx(t.strong,{children:`Stickiness`}),` with type `,r.jsx(t.strong,{children:`Load balancer generated cookie`}),`.`]}),`
`,r.jsx(`h2`,{id:`broadcast`,children:`Broadcast`}),`
`,r.jsxs(t.p,{children:[`To use your own broker for Broadcast across servers, set `,r.jsx(c,{href:`/broadcast-config#custom-transports`,children:r.jsx(t.code,{children:`config.broadcast.transport`})}),`. Rooms need Redis, `,r.jsx(c,{href:`/postgres`,children:`Postgres`}),` or the Cloudflare adapter.`]}),`
`,r.jsx(`h2`,{id:`cloudflare`,children:`Cloudflare`}),`
`,r.jsxs(t.p,{children:[`The `,r.jsx(c,{href:`/stream/cloudflare`,children:`Cloudflare adapter`}),` handles session routing and delivers broadcasts and room messages across regions. Increase capacity with `,r.jsx(c,{href:`/stream/cloudflare#scaling`,children:r.jsx(t.code,{children:`scale`})}),`.`]}),`
`,r.jsx(`h2`,{id:`see-also`,children:`See also`}),`
`,r.jsxs(t.ul,{children:[`
`,r.jsxs(t.li,{children:[`
`,r.jsx(c,{href:`/stream`}),`
`]}),`
`,r.jsxs(t.li,{children:[`
`,r.jsx(c,{href:`/redis`}),`
`]}),`
`,r.jsxs(t.li,{children:[`
`,r.jsx(c,{href:`/stream/cloudflare`}),`
`]}),`
`]})]})}function d(n={}){let{wrapper:t}={...o(),...n.components};return t?r.jsx(t,{...n,children:r.jsx(u,{...n})}):u(n)}var f={hasServerOnlyHook:{type:`computed`,definedAtData:null,valueSerialized:{type:`js-serialized`,value:!1}},isClientRuntimeLoaded:{type:`computed`,definedAtData:null,valueSerialized:{type:`js-serialized`,value:!0}},onBeforeRenderEnv:{type:`computed`,definedAtData:null,valueSerialized:{type:`js-serialized`,value:null}},dataEnv:{type:`computed`,definedAtData:null,valueSerialized:{type:`js-serialized`,value:null}},guardEnv:{type:`computed`,definedAtData:null,valueSerialized:{type:`js-serialized`,value:null}},onRenderClient:{type:`standard`,definedAtData:{filePathToShowToUser:`@brillout/docpress/renderer/onRenderClient`,fileExportPathToShowToUser:[]},valueSerialized:{type:`pointer-import`,value:t}},onCreatePageContext:{type:`cumulative`,definedAtData:[{filePathToShowToUser:`@brillout/docpress/renderer/onCreatePageContext`,fileExportPathToShowToUser:[]}],valueSerialized:[{type:`pointer-import`,value:e}]},Page:{type:`standard`,definedAtData:{filePathToShowToUser:`/pages/stream/scale/+Page.mdx`,fileExportPathToShowToUser:[]},valueSerialized:{type:`plus-file`,exportValues:s}},hydrationCanBeAborted:{type:`standard`,definedAtData:{filePathToShowToUser:`@brillout/docpress/config`,fileExportPathToShowToUser:[`default`,`hydrationCanBeAborted`]},valueSerialized:{type:`js-serialized`,value:!0}}};export{f as configValuesSerialized};