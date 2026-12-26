import{n as e}from"../chunks/chunk-QTnfLwEv.js";import{M as t,c as n,t as r}from"../chunks/chunk-BXnDzBCD.js";import{n as i,t as a}from"../chunks/chunk-iqX1WvVU.js";import{a as o}from"../chunks/chunk-CUnINtFA.js";var s=e({default:()=>d,pageSectionsExport:()=>l}),c=t(),l=[{pageSectionId:`sticky-sessions`,pageSectionLevel:2,pageSectionTitle:`Sticky sessions`},{pageSectionId:`nginx-ip-hash`,pageSectionLevel:3,pageSectionTitle:"Nginx — `ip_hash`"},{pageSectionId:`haproxy-cookie`,pageSectionLevel:3,pageSectionTitle:`HAProxy — cookie`},{pageSectionId:`caddy-lb-policy-cookie`,pageSectionLevel:3,pageSectionTitle:"Caddy — `lb_policy cookie`"},{pageSectionId:`check-it`,pageSectionLevel:3,pageSectionTitle:`Check it`},{pageSectionId:`aws-alb-target-group-stickiness`,pageSectionLevel:3,pageSectionTitle:`AWS ALB — target-group stickiness`},{pageSectionId:`broadcast`,pageSectionLevel:2,pageSectionTitle:`Broadcast`},{pageSectionId:`cloudflare`,pageSectionLevel:2,pageSectionTitle:`Cloudflare`},{pageSectionId:`see-also`,pageSectionLevel:2,pageSectionTitle:`See also`}];function u(e){let t={a:`a`,code:`code`,figure:`figure`,li:`li`,p:`p`,pre:`pre`,span:`span`,strong:`strong`,ul:`ul`,...r(),...e.components};return(0,c.jsxs)(c.Fragment,{children:[(0,c.jsxs)(t.p,{children:[(0,c.jsx)(t.strong,{children:`Environment`}),`: server.`]}),`
`,(0,c.jsx)(o,{}),`
`,(0,c.jsxs)(t.p,{children:[`To run `,(0,c.jsx)(n,{href:`/stream`,children:`Telefunc Stream`}),` behind a load balancer:`]}),`
`,(0,c.jsxs)(t.ul,{children:[`
`,(0,c.jsxs)(t.li,{children:[`Use `,(0,c.jsx)(n,{href:`#sticky-sessions`,children:`sticky sessions`}),` for browser channels, rooms, and callbacks.`]}),`
`,(0,c.jsxs)(t.li,{children:[`Install `,(0,c.jsx)(n,{href:`/redis`,children:(0,c.jsx)(t.code,{children:`@telefunc/redis`})}),` to share broadcasts and rooms across servers.`]}),`
`]}),`
`,(0,c.jsx)(`h2`,{id:`sticky-sessions`,children:`Sticky sessions`}),`
`,(0,c.jsxs)(t.p,{children:[`Route every `,(0,c.jsx)(t.code,{children:`/_telefunc`}),` request from a given client to the same server so channels can reconnect. A stream that completes in one HTTP response, such as a returned `,(0,c.jsx)(t.code,{children:`AsyncGenerator`}),`, works on any server.`]}),`
`,(0,c.jsxs)(t.p,{children:[`Behind a reverse proxy, set Node.js's `,(0,c.jsx)(t.a,{href:`https://nodejs.org/api/http.html#serverkeepalivetimeout`,children:(0,c.jsx)(t.code,{children:`server.keepAliveTimeout`})}),` above your proxy's idle timeout to avoid 502 responses.`]}),`
`,(0,c.jsxs)(`h3`,{id:`nginx-ip-hash`,children:[`Nginx — `,(0,c.jsx)(`code`,{children:`ip_hash`})]}),`
`,(0,c.jsx)(t.figure,{"data-rehype-pretty-code-figure":``,children:(0,c.jsx)(t.pre,{tabIndex:`0`,"data-language":`nginx`,"data-theme":`docpress-light docpress-dark`,children:(0,c.jsxs)(t.code,{"data-language":`nginx`,"data-theme":`docpress-light docpress-dark`,style:{display:`grid`},children:[(0,c.jsx)(t.span,{"data-line":``,children:(0,c.jsx)(t.span,{style:{"--shiki-light":`#5C646C`,"--shiki-dark":`#8B949E`},children:`# Inside the http block, e.g. /etc/nginx/conf.d/my-app.conf`})}),`
`,(0,c.jsx)(t.span,{"data-line":``,children:` `}),`
`,(0,c.jsxs)(t.span,{"data-line":``,children:[(0,c.jsx)(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:`upstream`}),(0,c.jsx)(t.span,{style:{"--shiki-light":`#953800`,"--shiki-dark":`#FFA657`},children:` telefunc `}),(0,c.jsx)(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:`{`})]}),`
`,(0,c.jsxs)(t.span,{"data-line":``,children:[(0,c.jsx)(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:`  ip_hash`}),(0,c.jsx)(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:`;`})]}),`
`,(0,c.jsxs)(t.span,{"data-line":``,children:[(0,c.jsx)(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:`  server`}),(0,c.jsx)(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:` app1:3000;`})]}),`
`,(0,c.jsxs)(t.span,{"data-line":``,children:[(0,c.jsx)(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:`  server`}),(0,c.jsx)(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:` app2:3000;`})]}),`
`,(0,c.jsx)(t.span,{"data-line":``,children:(0,c.jsx)(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:`}`})}),`
`,(0,c.jsx)(t.span,{"data-line":``,children:` `}),`
`,(0,c.jsxs)(t.span,{"data-line":``,children:[(0,c.jsx)(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:`map`}),(0,c.jsx)(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:` $`}),(0,c.jsx)(t.span,{style:{"--shiki-light":`#953800`,"--shiki-dark":`#FFA657`},children:`http_upgrade`}),(0,c.jsx)(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:` $connection_upgrade {`})]}),`
`,(0,c.jsxs)(t.span,{"data-line":``,children:[(0,c.jsx)(t.span,{style:{"--shiki-light":`#0550AE`,"--shiki-dark":`#79C0FF`},children:`  default`}),(0,c.jsx)(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:` upgrade;`})]}),`
`,(0,c.jsxs)(t.span,{"data-line":``,children:[(0,c.jsx)(t.span,{style:{"--shiki-light":`#0A3069`,"--shiki-dark":`#A5D6FF`},children:`  ''`}),(0,c.jsx)(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:` close;`})]}),`
`,(0,c.jsx)(t.span,{"data-line":``,children:(0,c.jsx)(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:`}`})}),`
`,(0,c.jsx)(t.span,{"data-line":``,children:` `}),`
`,(0,c.jsxs)(t.span,{"data-line":``,children:[(0,c.jsx)(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:`server`}),(0,c.jsx)(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:` {`})]}),`
`,(0,c.jsxs)(t.span,{"data-line":``,children:[(0,c.jsx)(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:`  listen `}),(0,c.jsx)(t.span,{style:{"--shiki-light":`#0550AE`,"--shiki-dark":`#79C0FF`},children:`80`}),(0,c.jsx)(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:`;`})]}),`
`,(0,c.jsx)(t.span,{"data-line":``,children:` `}),`
`,(0,c.jsxs)(t.span,{"data-line":``,children:[(0,c.jsx)(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:`  location`}),(0,c.jsx)(t.span,{style:{"--shiki-light":`#953800`,"--shiki-dark":`#FFA657`},children:` / `}),(0,c.jsx)(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:`{`})]}),`
`,(0,c.jsxs)(t.span,{"data-line":``,children:[(0,c.jsx)(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:`    proxy_pass `}),(0,c.jsx)(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:`http://telefunc;`})]}),`
`,(0,c.jsx)(t.span,{"data-line":``,children:(0,c.jsx)(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:`  }`})}),`
`,(0,c.jsx)(t.span,{"data-line":``,children:` `}),`
`,(0,c.jsxs)(t.span,{"data-line":``,children:[(0,c.jsx)(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:`  location`}),(0,c.jsx)(t.span,{style:{"--shiki-light":`#953800`,"--shiki-dark":`#FFA657`},children:` /_telefunc `}),(0,c.jsx)(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:`{`})]}),`
`,(0,c.jsxs)(t.span,{"data-line":``,children:[(0,c.jsx)(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:`    proxy_pass `}),(0,c.jsx)(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:`http://telefunc;`})]}),`
`,(0,c.jsxs)(t.span,{"data-line":``,children:[(0,c.jsx)(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:`    proxy_http_version `}),(0,c.jsx)(t.span,{style:{"--shiki-light":`#0550AE`,"--shiki-dark":`#79C0FF`},children:`1.1`}),(0,c.jsx)(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:`;`})]}),`
`,(0,c.jsxs)(t.span,{"data-line":``,children:[(0,c.jsx)(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:`    proxy_set_header `}),(0,c.jsx)(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:`Upgrade $http_upgrade; `}),(0,c.jsx)(t.span,{style:{"--shiki-light":`#5C646C`,"--shiki-dark":`#8B949E`},children:`# WebSocket`})]}),`
`,(0,c.jsxs)(t.span,{"data-line":``,children:[(0,c.jsx)(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:`    proxy_set_header `}),(0,c.jsx)(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:`Connection $connection_upgrade;`})]}),`
`,(0,c.jsxs)(t.span,{"data-line":``,children:[(0,c.jsx)(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:`    proxy_set_header `}),(0,c.jsx)(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:`X-Forwarded-Host $http_host; `}),(0,c.jsx)(t.span,{style:{"--shiki-light":`#5C646C`,"--shiki-dark":`#8B949E`},children:`# WebSocket origin check`})]}),`
`,(0,c.jsxs)(t.span,{"data-line":``,children:[(0,c.jsx)(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:`    proxy_buffering `}),(0,c.jsx)(t.span,{style:{"--shiki-light":`#0550AE`,"--shiki-dark":`#79C0FF`},children:`off`}),(0,c.jsx)(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:`; `}),(0,c.jsx)(t.span,{style:{"--shiki-light":`#5C646C`,"--shiki-dark":`#8B949E`},children:`# SSE`})]}),`
`,(0,c.jsxs)(t.span,{"data-line":``,children:[(0,c.jsx)(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:`    proxy_read_timeout `}),(0,c.jsx)(t.span,{style:{"--shiki-light":`#0550AE`,"--shiki-dark":`#79C0FF`},children:`1h`}),(0,c.jsx)(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:`;`})]}),`
`,(0,c.jsx)(t.span,{"data-line":``,children:(0,c.jsx)(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:`  }`})}),`
`,(0,c.jsx)(t.span,{"data-line":``,children:(0,c.jsx)(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:`}`})})]})})}),`
`,(0,c.jsx)(`h3`,{id:`haproxy-cookie`,children:`HAProxy — cookie`}),`
`,(0,c.jsx)(t.pre,{children:(0,c.jsx)(t.code,{children:`frontend web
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
`,(0,c.jsxs)(`h3`,{id:`caddy-lb-policy-cookie`,children:[`Caddy — `,(0,c.jsx)(`code`,{children:`lb_policy cookie`})]}),`
`,(0,c.jsx)(t.pre,{children:(0,c.jsx)(t.code,{children:`# Caddyfile

example.com {
  reverse_proxy app1:3000 app2:3000 {
    lb_policy cookie
  }
}
`})}),`
`,(0,c.jsx)(`h3`,{id:`check-it`,children:`Check it`}),`
`,(0,c.jsxs)(t.p,{children:[`Add a response header with the server's name. In the browser's network tab, check that `,(0,c.jsx)(t.code,{children:`/_telefunc`}),` requests reach the same server, including after going offline briefly and reconnecting.`]}),`
`,(0,c.jsx)(`h3`,{id:`aws-alb-target-group-stickiness`,children:`AWS ALB — target-group stickiness`}),`
`,(0,c.jsxs)(t.p,{children:[`In the target group's attributes, enable `,(0,c.jsx)(t.strong,{children:`Stickiness`}),` with type `,(0,c.jsx)(t.strong,{children:`Load balancer generated cookie`}),`.`]}),`
`,(0,c.jsx)(`h2`,{id:`broadcast`,children:`Broadcast`}),`
`,(0,c.jsxs)(t.p,{children:[`To use your own broker for Broadcast across servers, set `,(0,c.jsx)(n,{href:`/broadcast-config#custom-transports`,children:(0,c.jsx)(t.code,{children:`config.broadcast.transport`})}),`. Rooms need Redis or the Cloudflare adapter.`]}),`
`,(0,c.jsx)(`h2`,{id:`cloudflare`,children:`Cloudflare`}),`
`,(0,c.jsxs)(t.p,{children:[`The `,(0,c.jsx)(n,{href:`/stream/cloudflare`,children:`Cloudflare adapter`}),` handles session routing and delivers broadcasts and room messages across regions. Increase capacity with `,(0,c.jsx)(n,{href:`/stream/cloudflare#scaling`,children:(0,c.jsx)(t.code,{children:`scale`})}),`.`]}),`
`,(0,c.jsx)(`h2`,{id:`see-also`,children:`See also`}),`
`,(0,c.jsxs)(t.ul,{children:[`
`,(0,c.jsxs)(t.li,{children:[`
`,(0,c.jsx)(n,{href:`/stream`}),`
`]}),`
`,(0,c.jsxs)(t.li,{children:[`
`,(0,c.jsx)(n,{href:`/redis`}),`
`]}),`
`,(0,c.jsxs)(t.li,{children:[`
`,(0,c.jsx)(n,{href:`/stream/cloudflare`}),`
`]}),`
`]})]})}function d(e={}){let{wrapper:t}={...r(),...e.components};return t?(0,c.jsx)(t,{...e,children:(0,c.jsx)(u,{...e})}):u(e)}var f={hasServerOnlyHook:{type:`computed`,definedAtData:null,valueSerialized:{type:`js-serialized`,value:!1}},isClientRuntimeLoaded:{type:`computed`,definedAtData:null,valueSerialized:{type:`js-serialized`,value:!0}},onBeforeRenderEnv:{type:`computed`,definedAtData:null,valueSerialized:{type:`js-serialized`,value:null}},dataEnv:{type:`computed`,definedAtData:null,valueSerialized:{type:`js-serialized`,value:null}},guardEnv:{type:`computed`,definedAtData:null,valueSerialized:{type:`js-serialized`,value:null}},onRenderClient:{type:`standard`,definedAtData:{filePathToShowToUser:`@brillout/docpress/renderer/onRenderClient`,fileExportPathToShowToUser:[]},valueSerialized:{type:`pointer-import`,value:i}},onCreatePageContext:{type:`cumulative`,definedAtData:[{filePathToShowToUser:`@brillout/docpress/renderer/onCreatePageContext`,fileExportPathToShowToUser:[]}],valueSerialized:[{type:`pointer-import`,value:a}]},Page:{type:`standard`,definedAtData:{filePathToShowToUser:`/pages/stream/scale/+Page.mdx`,fileExportPathToShowToUser:[]},valueSerialized:{type:`plus-file`,exportValues:s}},hydrationCanBeAborted:{type:`standard`,definedAtData:{filePathToShowToUser:`@brillout/docpress/config`,fileExportPathToShowToUser:[`default`,`hydrationCanBeAborted`]},valueSerialized:{type:`js-serialized`,value:!0}}};export{f as configValuesSerialized};