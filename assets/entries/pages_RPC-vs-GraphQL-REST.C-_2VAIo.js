import{n}from"../chunks/chunk-BLXQ4ufn.js";import{n as t,t as e}from"../chunks/chunk-Tflsgghl.js";import{c,j as i,n as a,r,t as s}from"../chunks/chunk-BIMmAgUh.js";var o=n({default:()=>f,pageSectionsExport:()=>u}),l=i(),u=[{pageSectionId:`third-parties`,pageSectionLevel:2,pageSectionTitle:`Third Parties`},{pageSectionId:`decoupled-frontend-backend`,pageSectionLevel:2,pageSectionTitle:`Decoupled frontend-backend`},{pageSectionId:`telefunc-server`,pageSectionLevel:2,pageSectionTitle:`Telefunc Server`},{pageSectionId:`multiple-frontends`,pageSectionLevel:2,pageSectionTitle:`Multiple Frontends`},{pageSectionId:`complex-databases`,pageSectionLevel:2,pageSectionTitle:`Complex Databases`},{pageSectionId:`which-one-to-choose`,pageSectionLevel:2,pageSectionTitle:`Which one to choose?`}];function d(n){let t={blockquote:`blockquote`,code:`code`,em:`em`,figure:`figure`,li:`li`,p:`p`,pre:`pre`,span:`span`,ul:`ul`,...s(),...n.components};return l.jsxs(l.Fragment,{children:[l.jsxs(t.blockquote,{children:[`
`,l.jsxs(t.p,{children:[`See `,l.jsx(c,{href:`/RPC`}),` if you don't know what RPC is.`]}),`
`]}),`
`,l.jsxs(r,{children:[l.jsx(`b`,{children:`TL;DR`}),l.jsx(t.p,{children:`A GraphQL/RESTful API is only needed if:`}),l.jsxs(t.ul,{children:[`
`,l.jsx(t.li,{children:`You want to give third parties access to your database.`}),`
`,l.jsx(t.li,{children:`You are a very large company with very complex databases.`}),`
`]}),l.jsx(t.p,{children:`Otherwise, you can use RPC for a significant increase in development speed.`}),l.jsx(t.p,{children:`Contrary to common belief, you can use RPC while having
a decoupled frontend-backend development.`})]}),`
`,l.jsx(`h2`,{id:`third-parties`,children:`Third Parties`}),`
`,l.jsx(t.p,{children:`The most eminent use case for REST and GraphQL is giving
third parties access to your database.`}),`
`,l.jsx(t.p,{children:`For example, Facebook's API is used by ~200k third parties.
It makes sense that Facebook uses (and invented) GraphQL,
as GraphQL enables any third-party developer to extensively access Facebook's database,
thus enabling all kinds of applications to be built on top of Facebook's data.`}),`
`,l.jsx(t.p,{children:`GraphQL/RESTful APIs are generic:
they are meant to serve frontends without knowing the frontends' data query/mutation requirements.`}),`
`,l.jsxs(t.p,{children:[`In contrast,
as discussed in `,l.jsx(c,{href:`/event-based`}),`,
telefunctions (RPC endpoints) are tailored to your frontend's UI components.
This means that your telefunctions are only useful for your frontend and
third parties cannot use them to build third-party frontends.`]}),`
`,l.jsx(a,{icon:l.jsx(t.span,{style:{fontSize:`1.1em`},children:`⚗️`}),children:l.jsxs(t.p,{children:[l.jsx(`b`,{children:`Research Area`}),`.
It's theoretically possible to also use RPC to give third parties access to your database,
but this hasn't been done so far.
Reach out to the Telefunc maintainers if you're interested in exploring this topic.`]})}),`
`,l.jsx(`h2`,{id:`decoupled-frontend-backend`,children:`Decoupled frontend-backend`}),`
`,l.jsx(t.p,{children:`A common misbelief is that GraphQL/REST is required to decouple the frontend development from the backend development.`}),`
`,l.jsx(t.p,{children:`It is true that GraphQL/REST induces a decoupling:
as seen in the last section,
a GraphQL/RESTful API is generic which
means that the frontend team can develop independently of the backend team.`}),`
`,l.jsxs(t.p,{children:[`But you can as well achieve a decoupled frontend-backend development with RPC by using what we call a `,l.jsx(t.em,{children:`Telefunc Server`}),`.`]}),`
`,l.jsx(`h2`,{id:`telefunc-server`,children:`Telefunc Server`}),`
`,l.jsx(t.p,{children:`You usually install Telefunc as a Node.js server middleware.
This induces a tight coupling between your frontend and your Node.js server.`}),`
`,l.jsx(t.p,{children:`For example, let's consider this telefunction:`}),`
`,l.jsx(t.figure,{"data-rehype-pretty-code-figure":``,children:l.jsx(t.pre,{tabIndex:`0`,"data-language":`js`,"data-theme":`docpress-light docpress-dark`,children:l.jsxs(t.code,{"data-language":`js`,"data-theme":`docpress-light docpress-dark`,style:{display:`grid`},children:[l.jsx(t.span,{"data-line":``,children:l.jsx(t.span,{style:{"--shiki-light":`#5C646C`,"--shiki-dark":`#8B949E`},children:`// TodoList.telefunc.js`})}),`
`,l.jsx(t.span,{"data-line":``,children:l.jsx(t.span,{style:{"--shiki-light":`#5C646C`,"--shiki-dark":`#8B949E`},children:`// Environment: server`})}),`
`,l.jsx(t.span,{"data-line":``,children:` `}),`
`,l.jsxs(t.span,{"data-line":``,children:[l.jsx(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:`import`}),l.jsx(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:` { getContext } `}),l.jsx(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:`from`}),l.jsx(t.span,{style:{"--shiki-light":`#0A3069`,"--shiki-dark":`#A5D6FF`},children:` 'telefunc'`})]}),`
`,l.jsx(t.span,{"data-line":``,children:` `}),`
`,l.jsx(t.span,{"data-line":``,children:l.jsx(t.span,{style:{"--shiki-light":`#5C646C`,"--shiki-dark":`#8B949E`},children:`// This telefunction is tightly coupled to the frontend: it returns exactly and`})}),`
`,l.jsx(t.span,{"data-line":``,children:l.jsx(t.span,{style:{"--shiki-light":`#5C646C`,"--shiki-dark":`#8B949E`},children:`// only what the <TodoList /> component needs.`})}),`
`,l.jsx(t.span,{"data-line":``,children:` `}),`
`,l.jsxs(t.span,{"data-line":``,children:[l.jsx(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:`export`}),l.jsx(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:` async`}),l.jsx(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:` function`}),l.jsx(t.span,{style:{"--shiki-light":`#7548C9`,"--shiki-dark":`#D2A8FF`},children:` getInitialData`}),l.jsx(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:`() {`})]}),`
`,l.jsxs(t.span,{"data-line":``,children:[l.jsx(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:`  const`}),l.jsx(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:` { `}),l.jsx(t.span,{style:{"--shiki-light":`#0550AE`,"--shiki-dark":`#79C0FF`},children:`user`}),l.jsx(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:` } `}),l.jsx(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:`=`}),l.jsx(t.span,{style:{"--shiki-light":`#7548C9`,"--shiki-dark":`#D2A8FF`},children:` getContext`}),l.jsx(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:`()`})]}),`
`,l.jsxs(t.span,{"data-line":``,children:[l.jsx(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:`  if`}),l.jsx(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:` (`}),l.jsx(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:`!`}),l.jsx(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:`user) {`})]}),`
`,l.jsxs(t.span,{"data-line":``,children:[l.jsx(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:`    return`}),l.jsx(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:` { isNotLoggedIn: `}),l.jsx(t.span,{style:{"--shiki-light":`#0550AE`,"--shiki-dark":`#79C0FF`},children:`true`}),l.jsx(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:` }`})]}),`
`,l.jsx(t.span,{"data-line":``,children:l.jsx(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:`  }`})}),`
`,l.jsxs(t.span,{"data-line":``,children:[l.jsx(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:`  const`}),l.jsx(t.span,{style:{"--shiki-light":`#0550AE`,"--shiki-dark":`#79C0FF`},children:` todoItems`}),l.jsx(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:` =`}),l.jsx(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:` await`}),l.jsx(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:` database.`}),l.jsx(t.span,{style:{"--shiki-light":`#7548C9`,"--shiki-dark":`#D2A8FF`},children:`query`}),l.jsx(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:`(`})]}),`
`,l.jsxs(t.span,{"data-line":``,children:[l.jsx(t.span,{style:{"--shiki-light":`#0A3069`,"--shiki-dark":`#A5D6FF`},children:`    'SELECT id, text FROM todos WHERE authorId = :authorId'`}),l.jsx(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:`,`})]}),`
`,l.jsx(t.span,{"data-line":``,children:l.jsx(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:`    { authorId: user.id }`})}),`
`,l.jsx(t.span,{"data-line":``,children:l.jsx(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:`  )`})}),`
`,l.jsxs(t.span,{"data-line":``,children:[l.jsx(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:`  const`}),l.jsx(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:` { `}),l.jsx(t.span,{style:{"--shiki-light":`#0550AE`,"--shiki-dark":`#79C0FF`},children:`firstName`}),l.jsx(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:` } `}),l.jsx(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:`=`}),l.jsx(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:` user`})]}),`
`,l.jsxs(t.span,{"data-line":``,children:[l.jsx(t.span,{style:{"--shiki-light":`#C1202B`,"--shiki-dark":`#FF7B72`},children:`  return`}),l.jsx(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:` {`})]}),`
`,l.jsx(t.span,{"data-line":``,children:l.jsx(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:`    user: { firstName },`})}),`
`,l.jsx(t.span,{"data-line":``,children:l.jsx(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:`    todoItems`})}),`
`,l.jsx(t.span,{"data-line":``,children:l.jsx(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:`  }`})}),`
`,l.jsx(t.span,{"data-line":``,children:l.jsx(t.span,{style:{"--shiki-light":`#1F2328`,"--shiki-dark":`#E6EDF3`},children:`}`})})]})})}),`
`,l.jsxs(t.p,{children:[`If you change your `,l.jsx(t.code,{children:`<TodoList>`}),` component to also show the to-do items' creation date,
then you need to change the SQL query of your `,l.jsx(t.code,{children:`getInitialData()`}),` telefunction from `,l.jsx(t.code,{children:`SELECT id, text`}),` to `,l.jsx(t.code,{children:`SELECT id, text, created_at`}),`.`]}),`
`,l.jsx(t.p,{children:`This means that the frontend developers need to make changes to the Node.js server and re-deploy it.`}),`
`,l.jsx(t.p,{children:`If you are a small team of full-stack developers, then such frontend-backend coupling is not a problem.
But, as you grow, you may want to have a frontend team that develops independently of a backend team.`}),`
`,l.jsx(t.p,{children:`You can achieve a decoupling by using a Telefunc Server: a dedicated Node.js server with the sole purpose of serving telefunctions.`}),`
`,l.jsx(t.p,{children:`The frontend and the Telefunc server are developed & deployed hand-in-hand,
while the backend (another Node.js server, Ruby on Rails, ...) can be developed & deployed independently.`}),`
`,l.jsx(`h2`,{id:`multiple-frontends`,children:`Multiple Frontends`}),`
`,l.jsx(t.p,{children:`Another common misbelief is that GraphQL/REST is required to develop several frontends.`}),`
`,l.jsxs(t.p,{children:[`You can develop multiple frontends as well with RPC by having one `,l.jsx(c,{href:`#telefunc-server`,children:`Telefunc Server`}),` per frontend.`]}),`
`,l.jsxs(t.blockquote,{children:[`
`,l.jsx(t.p,{children:`The rise of edge computing,
such as Cloudflare Workers,
makes Telefunc Servers
very performant,
cheap (with generous free tiers),
and easy to set up.`}),`
`]}),`
`,l.jsx(`h2`,{id:`complex-databases`,children:`Complex Databases`}),`
`,l.jsx(t.p,{children:`A less common but nonetheless widespread use case is the usage of GraphQL in very large companies.`}),`
`,l.jsx(t.p,{children:`The databases of large companies can become too complex for
the frontend team.`}),`
`,l.jsx(t.p,{children:`Instead of the frontend team directly accessing the databases with Telefunc & SQL/ORM queries,
you create a GraphQL API that is simpler to use.
You essentially use GraphQL to abstract away the complexities of your databases.`}),`
`,l.jsx(t.p,{children:`For performance-critical apps deployed at large scale,
such as Twitter or Facebook,
it is common to use several database technologies at once.
You can then even use GraphQL to simplify the life of
not only the frontend developers but also the backend developers:
the backend developers then also use the GraphQL API instead of directly accessing your databases.`}),`
`,l.jsx(t.p,{children:`A GraphQL API enables an independent database development
which can become a crucial strategy at scale.`}),`
`,l.jsxs(t.blockquote,{children:[`
`,l.jsx(t.p,{children:`GraphQL is the state-of-the-art for this use case;
a RESTful API would be too limiting.`}),`
`]}),`
`,l.jsx(`h2`,{id:`which-one-to-choose`,children:`Which one to choose?`}),`
`,l.jsx(t.p,{children:`RPC enables your frontend to directly use ORM/SQL queries which is not only a fundamentally simpler approach,
but also more powerful (you can achieve more with ORM/SQL queries than with GraphQL/RESTful queries).
So you should use RPC whenever you can for a significant increase in development speed.`}),`
`,l.jsx(t.p,{children:`Also, RPC is a natural fit for the increasingly ubiquitous practice of full-stack development with frameworks such as Next.js.`}),`
`,l.jsx(t.p,{children:`On the other hand, you need GraphQL/REST if you need to
give third parties access to your database.`}),`
`,l.jsx(t.p,{children:`Also, using a GraphQL API can be a crucial strategy for very large companies with very complex databases.`}),`
`,l.jsx(t.p,{children:`In general, a sensible default is to start with RPC and use GraphQL/REST only when the need arises.`})]})}function f(n={}){let{wrapper:t}={...s(),...n.components};return t?l.jsx(t,{...n,children:l.jsx(d,{...n})}):d(n)}var p={hasServerOnlyHook:{type:`computed`,definedAtData:null,valueSerialized:{type:`js-serialized`,value:!1}},isClientRuntimeLoaded:{type:`computed`,definedAtData:null,valueSerialized:{type:`js-serialized`,value:!0}},onBeforeRenderEnv:{type:`computed`,definedAtData:null,valueSerialized:{type:`js-serialized`,value:null}},dataEnv:{type:`computed`,definedAtData:null,valueSerialized:{type:`js-serialized`,value:null}},guardEnv:{type:`computed`,definedAtData:null,valueSerialized:{type:`js-serialized`,value:null}},onRenderClient:{type:`standard`,definedAtData:{filePathToShowToUser:`@brillout/docpress/renderer/onRenderClient`,fileExportPathToShowToUser:[]},valueSerialized:{type:`pointer-import`,value:t}},onCreatePageContext:{type:`cumulative`,definedAtData:[{filePathToShowToUser:`@brillout/docpress/renderer/onCreatePageContext`,fileExportPathToShowToUser:[]}],valueSerialized:[{type:`pointer-import`,value:e}]},Page:{type:`standard`,definedAtData:{filePathToShowToUser:`/pages/RPC-vs-GraphQL-REST/+Page.mdx`,fileExportPathToShowToUser:[]},valueSerialized:{type:`plus-file`,exportValues:o}},hydrationCanBeAborted:{type:`standard`,definedAtData:{filePathToShowToUser:`@brillout/docpress/config`,fileExportPathToShowToUser:[`default`,`hydrationCanBeAborted`]},valueSerialized:{type:`js-serialized`,value:!0}}};export{p as configValuesSerialized};