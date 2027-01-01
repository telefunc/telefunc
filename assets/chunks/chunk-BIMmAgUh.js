const __vite__mapDeps=(i,m=__vite__mapDeps,d=(m.f||(m.f=["assets/chunks/chunk-CuwwmWku.js","assets/chunks/chunk-D8Y4V122.js","assets/chunks/chunk-BLXQ4ufn.js"])))=>i.map(i=>d[i]);
import{r as e,t}from"./chunk-BLXQ4ufn.js";/* empty css              *//* empty css              *//* empty css              *//* empty css              *//* empty css              *//* empty css              *//* empty css              *//* empty css              *//* empty css              *//* empty css              *//* empty css              *//* empty css              *//* empty css              *//* empty css              *//* empty css              *//* empty css              *//* empty css              *//* empty css              */var a=t((e=>{var t=Symbol.for(`react.transitional.element`);function n(e,n,r){var i=null;if(r!==void 0&&(i=``+r),n.key!==void 0&&(i=``+n.key),`key`in n)for(var a in r={},n)a!==`key`&&(r[a]=n[a]);else r=n;return n=r.ref,{$$typeof:t,type:e,key:i,ref:n===void 0?null:n,props:r}}e.Fragment=Symbol.for(`react.fragment`),e.jsx=n,e.jsxs=n})),n=t(((e,t)=>{t.exports=a()})),i=t((e=>{var t=Symbol.for(`react.transitional.element`),n=Symbol.for(`react.portal`),r=Symbol.for(`react.fragment`),i=Symbol.for(`react.strict_mode`),a=Symbol.for(`react.profiler`),o=Symbol.for(`react.consumer`),s=Symbol.for(`react.context`),c=Symbol.for(`react.forward_ref`),l=Symbol.for(`react.suspense`),u=Symbol.for(`react.memo`),d=Symbol.for(`react.lazy`),f=Symbol.for(`react.activity`),p=Symbol.for(`react.view_transition`),m=Symbol.iterator,h={isMounted:function(){return!1},enqueueForceUpdate:function(){},enqueueReplaceState:function(){},enqueueSetState:function(){}},g=Object.assign,_={};function v(e,t,n){this.props=e,this.context=t,this.refs=_,this.updater=n||h}function y(){}v.prototype.isReactComponent={},v.prototype.setState=function(e,t){if(typeof e!=`object`&&typeof e!=`function`&&e!=null)throw Error(`takes an object of state variables to update or a function which returns an object of state variables.`);this.updater.enqueueSetState(this,e,t,`setState`)},v.prototype.forceUpdate=function(e){this.updater.enqueueForceUpdate(this,e,`forceUpdate`)},y.prototype=v.prototype;function b(e,t,n){this.props=e,this.context=t,this.refs=_,this.updater=n||h}var x=b.prototype=new y;x.constructor=b,g(x,v.prototype),x.isPureReactComponent=!0;var S=Array.isArray;function C(){}var w={H:null,A:null,T:null,S:null},T=Object.prototype.hasOwnProperty;function E(e,n,r){var i=r.ref;return{$$typeof:t,type:e,key:n,ref:i===void 0?null:i,props:r}}function D(e){return typeof e==`object`&&!!e&&e.$$typeof===t}var O=/\/+/g;function k(e,t){return typeof e==`object`&&e&&e.key!=null?function(e){var t={"=":`=0`,":":`=2`};return`$`+e.replace(/[=:]/g,function(e){return t[e]})}(``+e.key):t.toString(36)}function A(e,r,i,a,o){var s=typeof e;(s===`undefined`||s===`boolean`)&&(e=null);var c=!1;if(e===null)c=!0;else switch(s){case`bigint`:case`string`:case`number`:c=!0;break;case`object`:switch(e.$$typeof){case t:case n:c=!0;break;case d:return c=e._init,A(c(e._payload),r,i,a,o)}}if(c)return o=o(e),c=a===``?`.`+k(e,0):a,S(o)?(i=``,c!=null&&(i=c.replace(O,`$&/`)+`/`),A(o,r,i,``,function(e){return e})):o!=null&&(D(o)&&(o=function(e,t){return E(e.type,t,e.props)}(o,i+(o.key==null||e&&e.key===o.key?``:(``+o.key).replace(O,`$&/`)+`/`)+c)),r.push(o)),1;c=0;var l=a===``?`.`:a+`:`;if(S(e))for(var u=0;u<e.length;u++)a=e[u],s=l+k(a,u),c+=A(a,r,i,s,o);else if(typeof(u=function(e){return typeof e!=`object`||!e?null:typeof(e=m&&e[m]||e[`@@iterator`])==`function`?e:null}(e))==`function`)for(e=u.call(e),u=0;!(a=e.next()).done;)a=a.value,s=l+k(a,u++),c+=A(a,r,i,s,o);else if(s===`object`){if(typeof e.then==`function`)return A(function(e){switch(e.status){case`fulfilled`:return e.value;case`rejected`:throw e.reason;default:switch(typeof e.status==`string`?e.then(C,C):(e.status=`pending`,e.then(function(t){e.status===`pending`&&(e.status=`fulfilled`,e.value=t)},function(t){e.status===`pending`&&(e.status=`rejected`,e.reason=t)})),e.status){case`fulfilled`:return e.value;case`rejected`:throw e.reason}}throw e}(e),r,i,a,o);throw r=String(e),Error(`Objects are not valid as a React child (found: `+(r===`[object Object]`?`object with keys {`+Object.keys(e).join(`, `)+`}`:r)+`). If you meant to render a collection of children, use an array instead.`)}return c}function j(e,t,n){if(e==null)return e;var r=[],i=0;return A(e,r,``,``,function(e){return t.call(n,e,i++)}),r}function ee(e){if(e._status===-1){var t=(0,e._result)();t.then(function(n){(e._status===0||e._status===-1)&&(e._status=1,e._result=n,t.status===void 0&&(t.status=`fulfilled`,t.value=n))},function(n){(e._status===0||e._status===-1)&&(e._status=2,e._result=n,t.status===void 0&&(t.status=`rejected`,t.reason=n))}),e._status===-1&&(e._status=0,e._result=t)}if(e._status===1)return e._result.default;throw e._result}var M=typeof reportError==`function`?reportError:function(e){if(typeof window==`object`&&typeof window.ErrorEvent==`function`){var t=new window.ErrorEvent(`error`,{bubbles:!0,cancelable:!0,message:typeof e==`object`&&e&&typeof e.message==`string`?String(e.message):String(e),error:e});if(!window.dispatchEvent(t))return}else if(typeof process==`object`&&typeof process.emit==`function`){process.emit(`uncaughtException`,e);return}console.error(e)};function N(e){var t=w.T,n={};n.types=t===null?null:t.types,w.T=n;try{var r=e(),i=w.S;i!==null&&i(n,r),typeof r==`object`&&r&&typeof r.then==`function`&&r.then(C,M)}catch(e){M(e)}finally{t!==null&&n.types!==null&&(t.types=n.types),w.T=t}}function te(e){var t=w.T;if(t!==null){var n=t.types;n===null?t.types=[e]:n.indexOf(e)===-1&&n.push(e)}else N(te.bind(null,e))}var P={map:j,forEach:function(e,t,n){j(e,function(){t.apply(this,arguments)},n)},count:function(e){var t=0;return j(e,function(){t++}),t},toArray:function(e){return j(e,function(e){return e})||[]},only:function(e){if(!D(e))throw Error(`React.Children.only expected to receive a single React element child.`);return e}};e.Activity=f,e.Children=P,e.Component=v,e.Fragment=r,e.Profiler=a,e.PureComponent=b,e.StrictMode=i,e.Suspense=l,e.ViewTransition=p,e.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE=w,e.__COMPILER_RUNTIME={__proto__:null,c:function(e){return w.H.useMemoCache(e)}},e.addTransitionType=te,e.cache=function(e){return function(){return e.apply(null,arguments)}},e.cacheSignal=function(){return null},e.cloneElement=function(e,t,n){if(e==null)throw Error(`The argument must be a React element, but you passed `+e+`.`);var r=g({},e.props),i=e.key;if(t!=null)for(a in t.key!==void 0&&(i=``+t.key),t)!T.call(t,a)||a===`key`||a===`__self`||a===`__source`||a===`ref`&&t.ref===void 0||(r[a]=t[a]);var a=arguments.length-2;if(a===1)r.children=n;else if(1<a){for(var o=Array(a),s=0;s<a;s++)o[s]=arguments[s+2];r.children=o}return E(e.type,i,r)},e.createContext=function(e){return e={$$typeof:s,_currentValue:e,_currentValue2:e,_threadCount:0,Provider:null,Consumer:null},e.Provider=e,e.Consumer={$$typeof:o,_context:e},e},e.createElement=function(e,t,n){var r,i={},a=null;if(t!=null)for(r in t.key!==void 0&&(a=``+t.key),t)T.call(t,r)&&r!==`key`&&r!==`__self`&&r!==`__source`&&(i[r]=t[r]);var o=arguments.length-2;if(o===1)i.children=n;else if(1<o){for(var s=Array(o),c=0;c<o;c++)s[c]=arguments[c+2];i.children=s}if(e&&e.defaultProps)for(r in o=e.defaultProps)i[r]===void 0&&(i[r]=o[r]);return E(e,a,i)},e.createRef=function(){return{current:null}},e.forwardRef=function(e){return{$$typeof:c,render:e}},e.isValidElement=D,e.lazy=function(e){return{$$typeof:d,_payload:{_status:-1,_result:e},_init:ee}},e.memo=function(e,t){return{$$typeof:u,type:e,compare:t===void 0?null:t}},e.startTransition=N,e.unstable_useCacheRefresh=function(){return w.H.useCacheRefresh()},e.use=function(e){return w.H.use(e)},e.useActionState=function(e,t,n){return w.H.useActionState(e,t,n)},e.useCallback=function(e,t){return w.H.useCallback(e,t)},e.useContext=function(e){return w.H.useContext(e)},e.useDebugValue=function(){},e.useDeferredValue=function(e,t){return w.H.useDeferredValue(e,t)},e.useEffect=function(e,t){return w.H.useEffect(e,t)},e.useEffectEvent=function(e){return w.H.useEffectEvent(e)},e.useId=function(){return w.H.useId()},e.useImperativeHandle=function(e,t,n){return w.H.useImperativeHandle(e,t,n)},e.useInsertionEffect=function(e,t){return w.H.useInsertionEffect(e,t)},e.useLayoutEffect=function(e,t){return w.H.useLayoutEffect(e,t)},e.useMemo=function(e,t){return w.H.useMemo(e,t)},e.useOptimistic=function(e,t){return w.H.useOptimistic(e,t)},e.useReducer=function(e,t,n){return w.H.useReducer(e,t,n)},e.useRef=function(e){return w.H.useRef(e)},e.useState=function(e){return w.H.useState(e)},e.useSyncExternalStore=function(e,t,n){return w.H.useSyncExternalStore(e,t,n)},e.useTransition=function(){return w.H.useTransition()},e.version=`19.3.1`})),r=t(((e,t)=>{t.exports=i()})),o=n(),s=e(r(),1);function c(e,t){let n=globalThis[l]=globalThis[l]||{};return n[e]=n[e]||t}var l=`_docpress`,u=`__docpress_dev_mode`;c(`utils/assert.ts`,{alreadyLogged:new Set}),p()&&(window.toggleDevMode=function(){if(h())throw Error(`On localhost DEV MODE is always on.`);let e=()=>window.localStorage[u];e()?delete window.localStorage[u]:window.localStorage[u]=`true`,console.log(`DEV MODE ${e()?`enabled`:`disabled`}`)},console.log([`[@brillout/docpress] DEV MODE`,m()?`enabled`:`disabled`,!h()&&`— run window.toggleDevMode() to toggle DEV MODE`].filter(Boolean).join(` `))),m()&&(window.onerror=e=>{window.alert(e),window.onerror=null});function d(e,t){if(e)return;let n=t!==void 0;n&&(console.log(t),typeof t==`object`&&(t=JSON.stringify(t)));let r=`[DocPress] Bug. Contact DocPress maintainer.`;throw n&&(r+=` Debug info: `+String(t)),Error(r)}function f(e,t){if(!e)throw Error(`[DocPress][Wrong Usage] `+t)}function p(){return typeof window<`u`}function m(){return p()&&(!!window.localStorage[u]||h())}function h(){return window?.location?.port!==``}function g(e,t,{onlyOnce:n=!0,showStackTrace:r}={}){if(!e)throw Error(t)}var _=c(`usePageContext.ts`,{Ctx:s.createContext(void 0)});function v(){let e=s.useContext(_.Ctx);return d(e!==void 0),e}function y({pageContext:e,children:t}){let{Ctx:n}=_;return o.jsx(n.Provider,{value:e,children:t})}function b(e){if([`string`,`number`].includes(typeof e))return String(e);if(e instanceof Array)return e.map(b).join(``);if(typeof e==`object`&&e)return b(e.props.children);d(!1)}function x(e){let t=[],n;return e.split(``).forEach(e=>{e==="`"?n?.nodeType===`code`?(t.push(n),n=void 0):(n&&t.push(n),n={nodeType:`code`,content:``}):(n||={nodeType:`text`,content:``},n.content+=e)}),n&&t.push(n),s.createElement(s.Fragment,{},...t.map((e,t)=>s.createElement(e.nodeType===`code`?`code`:s.Fragment,{key:t},e.content)))}function S({navItem:e}){d([1,2,3,4].includes(e.level),e);let t=x(e.title),n=x(e.titleInNav),r=e.titleIcon&&o.jsx(`img`,{src:e.titleIcon,alt:``});if(e.level===1||e.level===4)d(e.url===void 0);else{let r=b(t);g(e.url,[`${b(n)} is missing a URL hash.`,`Add a URL hash with: \`## ${r}{#some-hash}\`.`].join(` `))}let i=n;e.level===1&&(i=o.jsxs(o.Fragment,{children:[r,i,o.jsx(w,{className:`collapsible-icon`,height:9,style:{color:`var(--dp-color-subtle)`}})]}));let a=e.url!==void 0&&e.url!==null&&e.url!==``,s={href:e.url??void 0,children:i,"aria-current":a&&e.isActive?`page`:void 0,className:[`nav-item`,`nav-item-level-`+e.level,a&&e.isActive&&`is-active`].filter(Boolean).join(` `)};return e.level===1&&(s.style={"--color-category":e.color}),e.level===2||e.level===3?o.jsx(`a`,{...s}):o.jsx(`span`,{...s})}function C(e,t){let n,r=e.map((e,r)=>{d([1,2,3,4].includes(e.level),e);let i=!1;return e.url===t&&(d(e.level===2,{currentUrl:t}),d(n===void 0),n=r,i=!0),{...e,isActive:i,isRelevant:!1}});if(n!==void 0){for(let e=n;e>=0;e--){let t=r[e];if(t.isRelevant=!0,t.level===1)break}for(let e=n;e<r.length;e++){let t=r[e];if(t.level===1)break;t.isRelevant=!0}}return r}function w(e){return o.jsx(`svg`,{viewBox:`0 0 512 292.52`,xmlns:`http://www.w3.org/2000/svg`,...e,children:o.jsx(`path`,{fill:`currentColor`,d:`M10.725 82.42L230.125 261.82c6.8 6.8 16.2 10.7 25.9 10.7s19.1-3.9 25.9-10.7l219.4-179.4c14.3-14.3 14.3-37.4 0-51.7s-37.4-14.3-51.7 0l-193.6 153.6-193.6-153.6c-14.3-14.3-37.4-14.3-51.7 0s-14.3 37.5 0 51.7z`})})}var T=1016,E=1061,D=1131,O=1160,k=1340,A=`-${k}px 0 0 var(--dp-color-bg), ${k}px 0 0 var(--dp-color-bg)`,j=[`0 1px 0 var(--dp-color-border)`,A,`-${k}px 1px 0 var(--dp-color-border)`,`${k}px 1px 0 var(--dp-color-border)`].join(`, `),ee=`/assets/static/github.DMhKVcme.svg`,M=c(`applyTheme.ts`,{});`${N.toString()}`;function N(e){let t;try{t=e??localStorage.getItem(`docpress:theme`)??`system`}catch(n){if(!(n instanceof DOMException))throw n;t=e??`system`}let n=t===`dark`||t!==`light`&&window.matchMedia(`(prefers-color-scheme: dark)`).matches;document.documentElement.classList.toggle(`dark`,n)}function te(){let e=!document.documentElement.classList.contains(`dark`);{let t=e===window.matchMedia(`(prefers-color-scheme: dark)`).matches?`system`:e?`dark`:`light`;M.preferenceInMemory=t;try{t===`system`?localStorage.removeItem(`docpress:theme`):localStorage.setItem(`docpress:theme`,t),M.preferenceInMemory=void 0}catch(e){if(!(e instanceof DOMException))throw e}P()}}function P(){let{classList:e}=document.documentElement;e.add(`dp-theme-switching`);let t=()=>requestAnimationFrame(()=>requestAnimationFrame(()=>e.remove(`dp-theme-switching`))),n=()=>N(M.preferenceInMemory),r=window.matchMedia(`(prefers-reduced-motion: reduce)`).matches;typeof document.startViewTransition!=`function`||r?(n(),t()):document.startViewTransition(n).finished.finally(t)}function ne(){M.isListening||(M.isListening=!0,window.matchMedia(`(prefers-color-scheme: dark)`).addEventListener(`change`,P),window.addEventListener(`storage`,e=>{(e.key===`docpress:theme`||e.key===null)&&P()}))}function F(e){return(Array.isArray(e)?e:[e]).filter(Boolean).join(` `)}function re({className:e}){let t=function(){let[e,t]=s.useState(void 0);return s.useEffect(()=>{let e=document.documentElement,n=()=>t(e.classList.contains(`dark`));n();let r=new MutationObserver(n);return r.observe(e,{attributes:!0,attributeFilter:[`class`]}),()=>r.disconnect()},[]),e}();return o.jsxs(`button`,{type:`button`,role:`switch`,"aria-checked":t,className:F([`theme-toggle scale-on-press`,e]),onClick:te,"aria-label":`Dark mode`,"data-label-position":`bottom-right`,children:[o.jsxs(`svg`,{...ie,className:`theme-toggle-light`,children:[o.jsx(`circle`,{cx:`12`,cy:`12`,r:`4`}),o.jsx(`path`,{d:`M12 2v2M12 20v2M4.93 4.93l1.41 1.41M17.66 17.66l1.41 1.41M2 12h2M20 12h2M6.34 17.66l-1.41 1.41M19.07 4.93l-1.41 1.41`})]}),o.jsx(`svg`,{...ie,className:`theme-toggle-dark`,children:o.jsx(`path`,{d:`M12 3a6 6 0 0 0 9 9 9 9 0 1 1-9-9Z`})})]})}var ie={xmlns:`http://www.w3.org/2000/svg`,viewBox:`0 0 24 24`,width:18,height:18,fill:`none`,stroke:`currentColor`,strokeWidth:2,strokeLinecap:`round`,strokeLinejoin:`round`,"aria-hidden":!0};function ae(e){let{github:t,discord:n,bluesky:r,linkedin:i,i18n:a,twitter:s,changelog:c,darkMode:l}=v().globalContext.config.docpress,{withThemeToggle:u=!0,atRightEdge:d,...f}=e;return o.jsxs(`div`,{...f,style:{display:`flex`,alignItems:`center`,...e.style},children:[o.jsx(I,{icon:ee,href:t,label:`GitHub`}),a&&o.jsx(I,{icon:`data:image/svg+xml,%3csvg%20xmlns='http://www.w3.org/2000/svg'%20aria-hidden='true'%20focusable='false'%20viewBox='0%200%2024%2024'%20class='option-icon'%20data-v-fe4c30c3=''%3e%3cpath%20d='M0%200h24v24H0z'%20fill='none'%3e%3c/path%3e%3cpath%20d='%20M12.87%2015.07l-2.54-2.51.03-.03c1.74-1.94%202.98-4.17%203.71-6.53H17V4h-7V2H8v2H1v1.99h11.17C11.5%207.92%2010.44%209.75%209%2011.35%208.07%2010.32%207.3%209.19%206.69%208h-2c.73%201.63%201.73%203.17%202.98%204.56l-5.09%205.02L4%2019l5-5%203.11%203.11.76-2.04zM18.5%2010h-2L12%2022h2l1.12-3h4.75L21%2022h2l-4.5-12zm-2.62%207l1.62-4.33L19.12%2017h-3.24z%20'%20class='css-c4d79v'%3e%3c/path%3e%3c/svg%3e`,href:`/languages`,label:`Languages`}),n&&o.jsx(I,{icon:`data:image/svg+xml,%3csvg%20width='71'%20height='55'%20viewBox='0%200%2071%2055'%20fill='none'%20xmlns='http://www.w3.org/2000/svg'%3e%3cg%20clip-path='url(%23clip0)'%3e%3cpath%20d='M60.1045%204.8978C55.5792%202.8214%2050.7265%201.2916%2045.6527%200.41542C45.5603%200.39851%2045.468%200.440769%2045.4204%200.525289C44.7963%201.6353%2044.105%203.0834%2043.6209%204.2216C38.1637%203.4046%2032.7345%203.4046%2027.3892%204.2216C26.905%203.0581%2026.1886%201.6353%2025.5617%200.525289C25.5141%200.443589%2025.4218%200.40133%2025.3294%200.41542C20.2584%201.2888%2015.4057%202.8186%2010.8776%204.8978C10.8384%204.9147%2010.8048%204.9429%2010.7825%204.9795C1.57795%2018.7309%20-0.943561%2032.1443%200.293408%2045.3914C0.299005%2045.4562%200.335386%2045.5182%200.385761%2045.5576C6.45866%2050.0174%2012.3413%2052.7249%2018.1147%2054.5195C18.2071%2054.5477%2018.305%2054.5139%2018.3638%2054.4378C19.7295%2052.5728%2020.9469%2050.6063%2021.9907%2048.5383C22.0523%2048.4172%2021.9935%2048.2735%2021.8676%2048.2256C19.9366%2047.4931%2018.0979%2046.6%2016.3292%2045.5858C16.1893%2045.5041%2016.1781%2045.304%2016.3068%2045.2082C16.679%2044.9293%2017.0513%2044.6391%2017.4067%2044.3461C17.471%2044.2926%2017.5606%2044.2813%2017.6362%2044.3151C29.2558%2049.6202%2041.8354%2049.6202%2053.3179%2044.3151C53.3935%2044.2785%2053.4831%2044.2898%2053.5502%2044.3433C53.9057%2044.6363%2054.2779%2044.9293%2054.6529%2045.2082C54.7816%2045.304%2054.7732%2045.5041%2054.6333%2045.5858C52.8646%2046.6197%2051.0259%2047.4931%2049.0921%2048.2228C48.9662%2048.2707%2048.9102%2048.4172%2048.9718%2048.5383C50.038%2050.6034%2051.2554%2052.5699%2052.5959%2054.435C52.6519%2054.5139%2052.7526%2054.5477%2052.845%2054.5195C58.6464%2052.7249%2064.529%2050.0174%2070.6019%2045.5576C70.6551%2045.5182%2070.6887%2045.459%2070.6943%2045.3942C72.1747%2030.0791%2068.2147%2016.7757%2060.1968%204.9823C60.1772%204.9429%2060.1437%204.9147%2060.1045%204.8978ZM23.7259%2037.3253C20.2276%2037.3253%2017.3451%2034.1136%2017.3451%2030.1693C17.3451%2026.225%2020.1717%2023.0133%2023.7259%2023.0133C27.308%2023.0133%2030.1626%2026.2532%2030.1066%2030.1693C30.1066%2034.1136%2027.28%2037.3253%2023.7259%2037.3253ZM47.3178%2037.3253C43.8196%2037.3253%2040.9371%2034.1136%2040.9371%2030.1693C40.9371%2026.225%2043.7636%2023.0133%2047.3178%2023.0133C50.9%2023.0133%2053.7545%2026.2532%2053.6986%2030.1693C53.6986%2034.1136%2050.9%2037.3253%2047.3178%2037.3253Z'%20fill='%235865F2'/%3e%3c/g%3e%3cdefs%3e%3cclipPath%20id='clip0'%3e%3crect%20width='71'%20height='55'%20fill='white'/%3e%3c/clipPath%3e%3c/defs%3e%3c/svg%3e`,href:n,label:`Discord`,brandColor:`#5865f2`}),s&&o.jsx(I,{icon:`data:image/svg+xml,%3csvg%20xmlns='http://www.w3.org/2000/svg'%20viewBox='0%200%2024%2024'%3e%3cpath%20d='M18.901%201.153h3.68l-8.04%209.19L24%2022.846h-7.406l-5.8-7.584-6.638%207.584H.474l8.6-9.83L0%201.154h7.594l5.243%206.932ZM17.61%2020.644h2.039L6.486%203.24H4.298Z'/%3e%3c/svg%3e`,href:`https://x.com/${s.slice(1)}`,label:`X`}),r&&o.jsx(I,{icon:`data:image/svg+xml,%3csvg%20xmlns='http://www.w3.org/2000/svg'%20viewBox='0%200%20360%20320'%3e%3cpath%20fill='%230085ff'%20d='M180%20142c-16.3-31.7-60.7-90.8-102-120C38.5-5.9%2023.4-1%2013.5%203.4%202.1%208.6%200%2026.2%200%2036.5c0%2010.4%205.7%2084.8%209.4%2097.2%2012.2%2041%2055.7%2055%2095.7%2050.5-58.7%208.6-110.8%2030-42.4%20106.1%2075.1%2077.9%20103-16.7%20117.3-64.6%2014.3%2048%2030.8%20139%20116%2064.6%2064-64.6%2017.6-97.5-41.1-106.1%2040%204.4%2083.5-9.5%2095.7-50.5%203.7-12.4%209.4-86.8%209.4-97.2%200-10.3-2-27.9-13.5-33C336.5-1%20321.5-6%20282%2022c-41.3%2029.2-85.7%2088.3-102%20120Z'/%3e%3c/svg%3e`,href:`https://bsky.app/profile/${r}`,label:`Bluesky`,brandColor:`#0085ff`}),i&&o.jsx(I,{icon:`data:image/svg+xml,%3csvg%20width='80.17'%20height='80.17'%20version='1.1'%20viewBox='0%200%2080.17%2080.17'%20xmlns='http://www.w3.org/2000/svg'%3e%3cdefs%3e%3cstyle%3e.cls-1{fill:%230a66c2;}%3c/style%3e%3c/defs%3e%3cpath%20class='cls-1'%20d='m68.32%2068.315h-11.88v-18.6c0-4.44-0.08-10.15-6.18-10.15s-7.14%204.83-7.14%209.83v18.92h-11.88v-38.25h11.41v5.23h0.16c1.59-3.01%205.47-6.18%2011.25-6.18%2012.04%200%2014.27%207.92%2014.27%2018.22v20.98zm-50.48-43.49c-3.81%200-6.89-3.09-6.89-6.9s3.08-6.89%206.89-6.89%206.89%203.09%206.89%206.89-3.09%206.9-6.89%206.9m5.94%2043.49h-11.89v-38.26h11.89zm50.46-68.31h-68.32c-3.27%200-5.92%202.59-5.92%205.78v68.6c0%203.19%202.65%205.78%205.92%205.78h68.32c3.27%200%205.93-2.59%205.93-5.78v-68.6c0-3.19-2.66-5.78-5.93-5.78'/%3e%3c/svg%3e`,href:`https://www.linkedin.com/company/${i}`,label:`LinkedIn`,brandColor:`#0a66c2`}),c!==!1&&o.jsx(oe,{atRightEdge:d}),l&&u&&o.jsx(re,{className:`icon-button`})]})}function oe({atRightEdge:e}){let{version:t,github:n,changelog:r}=v().globalContext.config.docpress,i=typeof r==`string`?r:`${n}/blob/main/CHANGELOG.md`;return o.jsxs(`a`,{href:i,className:`version-badge scale-on-press`,"aria-label":`Changelog (v${t})`,"data-label-position":e?`bottom-right`:void 0,children:[`v`,t]})}function I({icon:e,href:t,label:n,brandColor:r}){return o.jsx(`a`,{className:`icon-button scale-on-press`,href:t,"aria-label":n,style:{"--icon":`url("${e}")`,"--icon-brand-color":r},children:o.jsx(`span`,{className:`icon-button-glyph`})})}function se(){let e,t;return{promise:new Promise((n,r)=>{e=n,t=r}),resolve:e,reject:t}}var ce=c(`onRenderClient.ts`,(()=>{let{promise:e,resolve:t}=se();return{hydrationPromise:e,hydrationPromiseResolve:t}})());function le(){ce.hydrationPromiseResolve(),window.__docpress_hydrationFinished=!0}var L=`menu-modal-show`,ue=c(`toggleMenuModal.ts`,{});async function de(e){if(z){e===void 0?(clearTimeout(z?.timeoutAction),z=void 0):z.idToOpen=e;return}let t=window.innerWidth>document.documentElement.clientWidth,{classList:n}=document.documentElement;if(n.contains(`menu-modal-display-only-one`)?n.remove(`menu-modal-display-only-one`):n.contains(L)||at(),H()&&t&&(document.documentElement.style.scrollbarGutter=`stable`),n.add(L),rt(),H()&&function(){let e=document.getElementById(`menu-modal-wrapper`);d(e);let t=e.parentElement?.getBoundingClientRect().top??0;e.style.top=t<0?`${-t}px`:``,e.setAttribute(`role`,`dialog`),e.setAttribute(`aria-modal`,`true`),e.setAttribute(`aria-label`,`Menu`),e.addEventListener(`keydown`,nt);let n=e.querySelector(`.menu-modal-close`);d(n),getComputedStyle(n).visibility,n.focus({preventScroll:!0})}(),e!==void 0){(function(e){let t=document.querySelector(`.menu-toggle-${e}`),n=document.getElementById(`menu-modal-wrapper`),r=n?.offsetParent;if(!t||!n||!r)return;let i=t.getBoundingClientRect(),a=i.left+i.width/2-r.getBoundingClientRect().left;n.style.setProperty(`--menu-anchor`,`${a}px`)})(e),!H()&&document.documentElement.dataset.input===`keyboard`&&tt(e);let t=B();if(t===e)return;t!==null&&n.remove(`menu-modal-show-${t}`),n.add(`menu-modal-show-${e}`),rt(),await ce.hydrationPromise,function(e){ue.heightObserver??=new ResizeObserver(([e])=>{let t=document.getElementById(`menu-navigation-container`);t&&e&&t.style.setProperty(`--menu-height`,window.getComputedStyle(e.target).height)}),ue.heightObserver.disconnect();let t=document.getElementById(`menu-navigation-${e}`);t&&ue.heightObserver.observe(t)}(e)}}function R(){clearTimeout(z?.timeoutAction),z=void 0;let{classList:e}=document.documentElement;e.contains(L)&&(at(),e.remove(L),rt(),function(){let e=document.getElementById(`menu-modal-wrapper`);d(e),e.style.top=``,document.documentElement.style.scrollbarGutter=``,e.removeAttribute(`role`),e.removeAttribute(`aria-modal`),e.removeAttribute(`aria-label`),e.removeEventListener(`keydown`,nt)}())}function et(){let e=document.querySelector(`.menu-toggle-${B()}`),t=document.getElementById(`menu-modal-wrapper`);d(t);let n=t.contains(document.activeElement);R(),n&&e?.focus()}function tt(e){requestAnimationFrame(()=>{if(!document.documentElement.classList.contains(L)||B()!==e)return;let t=document.getElementById(`menu-navigation-${e}`);t&&(t.checkVisibility({visibilityProperty:!0})?(Array.from(t.querySelectorAll(`a[href]`)).find(e=>e.checkVisibility({visibilityProperty:!0}))??Array.from(t.querySelectorAll(`button`)).find(e=>e.checkVisibility({visibilityProperty:!0})))?.focus():tt(e))})}function nt(e){if(e.key!==`Tab`||!(e.currentTarget instanceof HTMLElement))return;let t=e.currentTarget,n=Array.from(t.querySelectorAll(`a[href], button`)).filter(e=>e.checkVisibility({visibilityProperty:!0})),r=n[0],i=n[n.length-1];r&&i&&(e.shiftKey&&document.activeElement===r?(e.preventDefault(),i.focus()):!e.shiftKey&&document.activeElement===i&&(e.preventDefault(),r.focus()))}function rt(){let e=document.documentElement.classList.contains(L),t=B();document.querySelectorAll(`.menu-toggle`).forEach(n=>{let r=n.classList.contains(`menu-toggle-${t}`);n.setAttribute(`aria-expanded`,String(e&&r))})}var it;function at(){let{classList:e}=document.documentElement;e.add(`menu-modal-display-only-one`),clearTimeout(it),it=setTimeout(()=>{e.remove(`menu-modal-display-only-one`)},430)}var z;function ot(){if(!z)return;let{idCurrent:e,idToOpen:t}=z;z=void 0,t!==e&&(t===void 0?R():de(t))}function st(e){!V()&&document.documentElement.classList.contains(L)&&(clearTimeout(z?.timeoutAction),z={idCurrent:e,idToOpen:void 0,timeoutAction:setTimeout(ot,100)})}function B(){let{classList:e}=document.documentElement,t=Array.from(e).find(e=>e.startsWith(`menu-modal-show-`));return t?parseInt(t.slice(16),10):null}function ct(){window.addEventListener(`scroll`,R,{passive:!0}),window.matchMedia(`(width <= ${T}px)`).addEventListener(`change`,R),document.addEventListener(`focusin`,e=>{e.target instanceof Element&&!e.target.closest(`.nav-head, #menu-modal-wrapper`)&&R()})}function lt(e){let{classList:t}=document.documentElement;t.contains(L)&&t.contains(`menu-modal-show-${e}`)?R():(de(e),H()&&function(){let e=document.querySelector(`#menu-modal-wrapper .navigation-content`);d(e);let t=window.location.pathname,n=e.querySelector(`a[href="${t}"]`);if(!n)return;let r=n.closest(`.collapsible`);if(d(r),r.classList.contains(`collapsible-collapsed`))return;let i=document.getElementById(`menu-modal-scroll-container`);d(i);let a=n.getBoundingClientRect();i.scrollTop+=a.top-i.getBoundingClientRect().top-(i.clientHeight-a.height)/2}())}function ut(){if(V())return;let e=B();e===null?R():st(e)}function dt(){V()||de()}var en;function tn(){en=setTimeout(()=>{en=void 0},1e3)}function V(){return en||H()}function H(){return window.matchMedia(`(width <= ${T}px)`).matches}function U(e,...t){let n=e.map((n,r)=>{let i=n;return r!==e.length-1&&(i+=t[r]),i}).join(``);return n=n.replace(/\s+/g,` `).replace(/\s*([{}:;])\s*/g,`$1`).trim()}function nn({head:e,children:t,disabled:n=!1,collapsedInit:r,marginBottomOnExpand:i}){let[a,c]=s.useState(r),l=s.useId(),[u,d]=s.useState(!1),f=s.useRef(null),p=()=>{d(!0);let e=f.current;!a&&e&&(e.style.height=`${e.scrollHeight}px`,e.offsetHeight),c(e=>!e)},m=()=>{d(!1)},h=n?!0:!a,g=rn({showContent:h,isAnimating:u,scrollHeight:f.current?.scrollHeight??0,marginBottomOnExpand:i});return o.jsxs(`div`,{className:F([`collapsible`,!n&&(h?`collapsible-expanded`:`collapsible-collapsed`)]),children:[n?e:o.jsx(`button`,{type:`button`,className:`collapsible-head scale-on-press-subtle`,"aria-expanded":h,"aria-controls":l,onClick:p,children:e}),o.jsx(`div`,{id:l,ref:f,onTransitionEnd:m,style:g,children:t})]})}function rn({showContent:e,isAnimating:t,scrollHeight:n,marginBottomOnExpand:r}){return{height:e?t?n:`auto`:0,overflow:!e||t?`hidden`:void 0,visibility:!e&&!t?`hidden`:void 0,marginBottom:e?r:void 0}}function W({children:e}){return o.jsx(`style`,{dangerouslySetInnerHTML:{__html:e}})}var an=15,on=240,sn=40,cn=e=>e*on+(e-1)*sn+56;function ln(e){let t=v(),n=C(e.navItems,t.urlPathname),[r,i]=s.useState(),a=()=>i(document.documentElement.scrollWidth);s.useEffect(()=>{a();let e,t=()=>{clearTimeout(e),e=setTimeout(a,150)};return window.addEventListener(`resize`,t,{passive:!0}),()=>{window.removeEventListener(`resize`,t),clearTimeout(e)}},[]);let c=tr(n,r&&Math.min(r,1340)),l=Math.max(...c.map(e=>e.columns.length),1),u=l*390;return o.jsxs(o.Fragment,{children:[o.jsx(W,{children:U`
.menu-columns {
  display: flex;
}
.menu-column {
  display: flex;
  flex-direction: column;
}
.menu-navigation-content {
  --transition-menu-content-duration: 0.2s;
  transition: opacity var(--transition-menu-content-duration) var(--dp-ease-out), transform
    var(--transition-menu-content-duration) var(--dp-ease-out), visibility var(--transition-menu-content-duration)
    var(--dp-ease-out);
}
@media (width <= ${T}px) {
  .columns-wrapper {
    width: 100%;
    max-width: min(100%, ${u}px);
    margin: auto;
    padding-left: 3px;
  }
  .menu-columns {
    justify-content: space-between;
  }
  .menu-column {
    flex-grow: 1;
    max-width: ${370}px;
  }
}
@media (width > ${T}px) {
  .menu-navigation-content {
    position: absolute;
    width: 100%;
  }
  ${``}
  ${c.map((e,t)=>U`
  html.menu-modal-show-${t} #menu-modal-wrapper {
    --menu-width: min(${cn(e.columns.length)}px, 100% - 32px);
  }`).join(``)}
  .menu-columns {
    gap: ${sn}px;
  }
  .menu-column {
    flex: 0 1 ${on}px;
    min-width: 0;
  }
  #menu-navigation-container {
    --transition-menu-height-duration: 250ms;
    position: relative;
    overflow: hidden;
    transition: height var(--transition-menu-height-duration) var(--dp-ease-out);
  }
  ${``}
  html.menu-modal-show #menu-navigation-container {
    height: var(--menu-height);
  }
  html:not(.menu-modal-show) #menu-navigation-container {
    height: 0;
  }
 ${c.map((e,t)=>{let n=t===0,r=t===c.length-1;return U`
#menu-navigation-${t} {
  ${``}
  html:not(.menu-modal-show-${t}) & {
    opacity: 0;
    pointer-events: none;
    visibility: hidden;
  }
  ${``}
  html:not(.menu-modal-show-${t}).menu-modal-show & {
    ${!n&&!r?``:`transform: translate(${n?`-`:``}50px, 0);`}
  }
  ${``}
  ${``}
  ${``}
  html:not(.menu-modal-show-${t}).menu-modal-display-only-one & {
    display: none;
  }
}
`}).join(``)}
}
`}),o.jsx(`div`,{id:`menu-navigation-container`,className:`navigation-content`,children:c.map((e,t)=>o.jsx(un,{columnLayout:e,index:t,maxColumns:l},t))})]})}function un({columnLayout:e,index:t,maxColumns:n}){return o.jsx(`div`,{id:`menu-navigation-${t}`,className:`menu-navigation-content`,children:e.isFullWidthCategory?o.jsx(`div`,{className:`columns-wrapper`,children:o.jsx(nn,{head:o.jsx(S,{navItem:e.navItemLevel1}),disabled:n>1,collapsedInit:!e.navItemLevel1.isRelevant,marginBottomOnExpand:an,children:o.jsxs(`div`,{className:`menu-columns collapsible`,children:[e.columns.map((e,t)=>o.jsx(`div`,{className:`menu-column`,children:e.navItems.map((e,t)=>o.jsx(S,{navItem:e},t))},t)),o.jsx(er,{navItemLevel1:e.navItemLevel1})]})})}):o.jsx(`div`,{className:`columns-wrapper`,children:o.jsx(`div`,{className:`menu-columns`,children:e.columns.map((e,t)=>o.jsx(dn,{categories:e.categories,maxColumns:n},t))})})})}function dn({categories:e,maxColumns:t}){return o.jsx(`div`,{className:`menu-column`,children:e.map((e,n)=>o.jsxs(nn,{head:o.jsx(S,{navItem:e.navItemLevel1}),disabled:t>1,collapsedInit:!e.navItemLevel1.isRelevant,marginBottomOnExpand:an,children:[e.navItems.map((e,t)=>o.jsx(S,{navItem:e},t)),o.jsx(er,{navItemLevel1:e.navItemLevel1})]},n))})}function er({navItemLevel1:e}){return d(e.level===1),o.jsx(`div`,{className:`category-border`,style:{background:e.color}})}function tr(e,t=0){let n=function(e){let t=[],n=[],r,i;return e.forEach(e=>{if(e.level===1){i&&d(e.menuModalFullWidth);let r=!!i;e.menuModalFullWidth?(i=!0,t.push({columnEntries:n,isFullWidthCategory:r}),n=[]):i=!1}d(i!==void 0),e.isPotentialColumn?(d(e.level===1||e.level===4),r={navItems:[e],columnMap:e.isPotentialColumn},n.push(r)):(d(e.level!==1),r.navItems.push(e))}),d(i!==void 0),t.push({columnEntries:n,isFullWidthCategory:i}),t}(e),r=Math.floor(t/300)||1;return n.map(({columnEntries:e,isFullWidthCategory:t})=>{let n=function(e,t){let n={1:43,4:40,2:31,3:0},r=e=>e.navItems.reduce((e,t)=>e+(n[t.level]??0),0),i=t=>{let n=[];return e.forEach(e=>{let i=nr(e,t),a=n[i];n[i]=a===void 0?r(e):a+26+r(e)}),Math.max(0,...n.map(e=>e??0))},a=Array.from({length:t},(e,t)=>i(t+1)),o=Math.min(...a);return a.findIndex(e=>e<=o)+1}(e,Math.min(r,e.length));if(t){let r,i=[];return e.forEach((e,t)=>{let a=nr(e,n);d(a>=0),i[a]??={navItems:[]};let{navItems:o}=e;t===0&&(r=o[0],o=o.slice(1)),i[a].navItems.push(...o)}),{columns:i,navItemLevel1:r,isFullWidthCategory:t}}{let r=[];return e.forEach(e=>{let t=nr(e,n);d(t>=0),r[t]??={categories:[]};let i=e.navItems[0],a=e.navItems.slice(1);r[t].categories.push({navItemLevel1:i,navItems:a})}),{columns:r,isFullWidthCategory:t}}})}function nr(e,t){return t===1?0:e.columnMap[t]}function rr(e,t,n=!1){let r=t.startsWith(`/`)?t:`/${t}`,i=`${e}/${r.endsWith(`/`)&&!n?`tree`:`blob`}/main${r}`;return n?`${i}?plain=1`:i}function ir({className:e,children:t}){let{github:n}=v().globalContext.config.docpress,r=rr(n,function(){let e=v(),t=e.globalContext.config.docpress.docsDir??`docs`,n=e.configEntries.Page?.[0]?.configDefinedByFile;return d(n!==void 0&&n!==``),`/${t}${n}`}(),!0);return o.jsxs(`a`,{href:r,className:F([`edit-link`,e]),children:[o.jsx(`svg`,{viewBox:`0 0 24 24`,width:`14`,height:`14`,fill:`none`,stroke:`currentColor`,strokeWidth:`2`,strokeLinecap:`round`,strokeLinejoin:`round`,"aria-hidden":`true`,children:o.jsx(`path`,{d:`M12 20h9M16.5 3.5a2.1 2.1 0 0 1 3 3L7 19l-4 1 1-4Z`})}),t]})}function ar(){let e=v();return o.jsxs(o.Fragment,{children:[o.jsx(W,{children:U`
.menu-edit-link {
  margin: 8px 0 20px;
}
${``}
#menu-modal-wrapper {
  position: absolute;
  z-index: 199;
}
${``}
html:not(.menu-modal-show) #menu-modal-wrapper {
  visibility: hidden;
}

@media (width > ${T}px) {
  ${``}
  ${``}
  #menu-modal-wrapper {
    --transition-menu-close-duration: 250ms;
    top: calc(var(--nav-head-height) + 8px);
    width: var(--menu-width, calc(100% - 32px));
    left: clamp(
      16px,
      var(--menu-anchor, 50%) - var(--menu-width, calc(100% - 32px)) / 2,
      100% - var(--menu-width, calc(100% - 32px)) - 16px
    );
    border-radius: var(--dp-radius-lg);
    background: var(--dp-color-surface-elevated);
    box-shadow: var(--dp-shadow-popover);
  }
  #menu-modal-scroll-container {
    ${``}
    max-height: calc(100vh - var(--nav-head-height) - 24px);
    ${``}
    overscroll-behavior: contain;
    border-radius: inherit;
  }
  ${``}
  #menu-modal-wrapper::before {
    content: '';
    position: absolute;
    left: 0;
    right: 0;
    bottom: 100%;
    height: 9px;
  }
  .menu-navigation-content {
    padding: 20px ${28}px 24px;
  }
  html:not(.menu-modal-show) #menu-modal-wrapper {
    pointer-events: none;
    transition: opacity var(--transition-menu-close-duration) ease, visibility var(--transition-menu-close-duration) ease;
  }
  ${``}
  html.menu-modal-show.menu-modal-display-only-one #menu-modal-wrapper {
    transition: opacity var(--dp-duration-reveal) var(--dp-ease-out);
  }
  ${``}
  html.menu-modal-show:not(.menu-modal-display-only-one) #menu-modal-wrapper {
    transition: opacity var(--dp-duration-reveal) var(--dp-ease-out), visibility var(--dp-duration-reveal) var(--dp-ease-out),
      left var(--dp-duration-reveal) var(--dp-ease-out), width var(--dp-duration-reveal) var(--dp-ease-out);
  }
}
@media (width <= ${T}px) {
  ${``}
  #menu-modal-wrapper {
    top: 0;
    left: 50%;
    width: 100%;
    transform: translateX(-50%);
    background: var(--dp-color-bg);
  }
  .menu-modal-close {
    position: fixed;
    top: 12px;
    right: 12px;
    z-index: 10;
    display: flex;
    align-items: center;
    justify-content: center;
    width: 40px;
    height: 40px;
    padding: 0;
    border: 0;
    border-radius: var(--dp-radius-md);
    background: var(--dp-color-bg);
    color: var(--dp-color-muted);
    cursor: pointer;
  }
  #menu-modal-scroll-container {
    ${``}
    height: 100dvh;
    ${``}
    display: flex;
    flex-direction: column;
    justify-content: space-between;
  }
  ${``}
  @media (width <= ${450}px) {
    #menu-modal-scroll-container {
      padding-top: 10px;
    }
  }
  ${``}
  @media (width > ${450}px) {
    #menu-modal-scroll-container {
      padding-top: 5.5px;
    }
  }
  ${``}
  html:not(.menu-modal-show) #menu-modal-wrapper {
    opacity: 0;
    pointer-events: none;
    transition: opacity var(--dp-duration) ease, visibility var(--dp-duration) ease;
  }
  ${``}
  html.menu-modal-show #menu-modal-wrapper {
    transition: opacity var(--dp-duration-reveal) var(--dp-ease-out);
  }
  ${``}
  html.menu-modal-show {
    overflow: hidden;
  }
}

${``}
@container container-viewport (width >= ${E}px) {
  #menu-modal-wrapper .nav-item-level-3 {
    display: none;
  }
}
`}),o.jsxs(`div`,{id:`menu-modal-wrapper`,className:`link-hover-animation`,onMouseOver:dt,onMouseLeave:ut,children:[o.jsx(or,{className:`show-only-on-mobile`}),o.jsxs(`div`,{id:`menu-modal-scroll-container`,className:`scroll-fade`,style:{overflowX:`hidden`,overflowY:`auto`,container:`container-viewport / inline-size`},children:[o.jsx(ln,{navItems:e.resolved.navItemsAll}),o.jsxs(`div`,{className:`show-only-on-mobile`,children:[o.jsx(ae,{style:{height:50,marginTop:10,justifyContent:`center`},withThemeToggle:!1}),o.jsx(`div`,{style:{display:`flex`,justifyContent:`center`},children:o.jsx(ir,{className:`menu-edit-link`,children:`Edit this page`})})]})]})]})]})}function or({className:e}){return o.jsx(`button`,{type:`button`,className:`menu-modal-close scale-on-press ${e}`,onClick:et,"aria-label":`Close menu`,"data-label-position":`bottom-right`,children:o.jsx(`svg`,{viewBox:`0 0 24 24`,width:`20`,height:`20`,fill:`none`,stroke:`currentColor`,strokeWidth:`2`,strokeLinecap:`round`,"aria-hidden":`true`,children:o.jsx(`path`,{d:`M18 6 6 18M6 6l12 12`})})})}var sr=`autoScrollNav();${cr.toString()}`;function cr(e=!1){let t=document.querySelector(`#nav-left .navigation-content`),n=t?.querySelector(`a[href="${window.location.pathname}"]`),r=t?.closest(`#navigation-container`);if(!n||!r)return;let i=n.getBoundingClientRect(),a=r.getBoundingClientRect(),o=e?0:20;if(i.top>=a.top+o&&i.bottom<=a.bottom-o)return;let s=e&&i.bottom>a.top&&i.top<a.bottom,c=i.bottom-(a.bottom-20),l=c>0?c:-(a.top+20-i.top),u=i.top-a.top-(r.clientHeight-i.height)/2;r.scrollTop+=s?l:u}var lr=`docpress`;function G(e,t){return function(e,t,n){let r=s.useCallback(t=>{let n=n=>{n.key===e&&t()};return window.addEventListener(`storage`,n),()=>window.removeEventListener(`storage`,n)},[e]),i=s.useCallback(()=>localStorage.getItem(e)||t,[e,t]);return[s.useSyncExternalStore(r,i,()=>t),t=>{localStorage.setItem(e,t),window.dispatchEvent(new StorageEvent(`storage`,{key:e}))}]}(`${lr}:choice:${e}`,t)}var ur=`initializeChoiceGroup();${function(){let e=[...document.querySelectorAll(`select[data-choice-group]`),...document.querySelectorAll(`div[data-choice-group]`)];for(let t of e){let e=t.getAttribute(`data-choice-group`);if(!e)continue;let n=`docpress:choice:${e}`,r=localStorage.getItem(n);if(r)switch(t.tagName){case`SELECT`:let e=t,i=[...e.options].find(e=>e.value===r);i?i.hasAttribute(`data-absent`)||(e.value=r):localStorage.removeItem(n);break;case`DIV`:let a=t.querySelector(`input[type="radio"][value="${r}"]`);a&&(a.checked=!0)}}}.toString()};`;function dr(){ni()||ti()}function ei(){ni()&&ti()}function ti(){window.dispatchEvent(new KeyboardEvent(`keydown`,{key:`k`,ctrlKey:!0}))}function ni(){let e=!document.body.classList.contains(`DocSearch--active`),t=document.getElementsByClassName(`DocSearch-Modal`).length===0;return d(e===t),e||t}function ri(){let e=null;document.addEventListener(`focusin`,t=>{t.target instanceof HTMLElement&&(t.target.closest(`.DocSearch-Container`)||(e=t.target))});let t=!1;new MutationObserver(()=>{let n=document.body.classList.contains(`DocSearch--active`);if(t&&!n){let{activeElement:t}=document;if((!t||t===document.body)&&e){let t=!!e.closest(`#menu-modal-wrapper`);(!t||document.documentElement.classList.contains(`menu-modal-show`))&&e.isConnected&&e.checkVisibility({visibilityProperty:!0})?e.focus({preventScroll:!0}):t&&Array.from(document.querySelectorAll(`.nav-head-menu-toggle, .menu-toggle`)).find(e=>e.checkVisibility({visibilityProperty:!0}))?.focus({preventScroll:!0})}}t=n}).observe(document.body,{attributes:!0,attributeFilter:[`class`]})}function ii({label:e=`Search`,...t}){return o.jsx(`a`,{...t,className:F([`search-link`,t.className]),onClick:e=>{e.preventDefault(),ei()},role:`button`,tabIndex:0,"aria-label":e,"aria-keyshortcuts":`Control+K Meta+K`,onKeyDown:e=>{(e.key===`Enter`||e.key===` `)&&(e.preventDefault(),ei())},children:o.jsxs(`span`,{className:`search-box`,children:[o.jsx(oi,{}),o.jsx(`span`,{className:`search-box-text`,children:e}),o.jsx(ai,{})]})})}function ai(){return o.jsxs(`kbd`,{className:`search-box-kbd`,children:[o.jsx(`span`,{className:`search-box-kbd-other`,children:`Ctrl K`}),o.jsx(`span`,{className:`search-box-kbd-apple`,children:`⌘K`})]})}function oi(){return o.jsxs(`svg`,{xmlns:`http://www.w3.org/2000/svg`,viewBox:`0 0 24 24`,width:`16`,height:`16`,fill:`none`,stroke:`currentColor`,strokeWidth:`2`,strokeLinecap:`round`,"aria-hidden":`true`,children:[o.jsx(`circle`,{cx:`11`,cy:`11`,r:`7`}),o.jsx(`path`,{d:`m20 20-3.5-3.5`})]})}var si=`/assets/static/books.LeCPY7ME.svg`;function ci(){let[e,t]=s.useState(`idle`),n=s.useRef(void 0);return s.useEffect(()=>()=>clearTimeout(n.current),[]),{status:e,copy:async e=>{try{await navigator.clipboard.writeText(e),t(`copied`)}catch(e){console.error(e),t(`failed`)}clearTimeout(n.current),n.current=setTimeout(()=>t(`idle`),2e3)}}}function li({status:e}){return o.jsx(`span`,{className:`sr-only`,"aria-live":`polite`,children:e===`copied`?`Copied`:e===`failed`?`Copy failed`:``})}function ui({status:e}){return o.jsx(`svg`,{"data-status":e,viewBox:`0 0 24 24`,fill:`none`,stroke:e===`copied`?`var(--dp-color-success)`:e===`failed`?`var(--dp-color-danger)`:`currentColor`,strokeWidth:e===`copied`?3:2,strokeLinecap:`round`,strokeLinejoin:`round`,"aria-hidden":`true`,children:e===`copied`?o.jsx(`path`,{d:`M20 6 9 17l-5-5`}):e===`failed`?o.jsx(`path`,{d:`M18 6 6 18M6 6l12 12`}):o.jsxs(o.Fragment,{children:[o.jsx(`rect`,{x:`9`,y:`9`,width:`13`,height:`13`,rx:`2`}),o.jsx(`path`,{d:`M5 15H4a2 2 0 0 1-2-2V4a2 2 0 0 1 2-2h9a2 2 0 0 1 2 2v1`})]})},e)}var di=`diff-entire-file diff-entire-file-removed`,ea=`diff-entire-file diff-entire-file-added`;function ta({children:e}){return o.jsxs(`div`,{className:ea,children:[` `,e,` `]})}function na({children:e,...t}){let{className:n,...r}=t,i=t[`data-language`],a=i!==void 0&&i!==``?aa(i)||i===`yaml`||i===`yml`?null:ia[i]??i:null,{isLandingPage:s}=v().resolved;return o.jsxs(`pre`,{className:F([n,t[`file-added`]&&ea,t[`file-removed`]&&di]),...r,children:[a!==null&&!s&&o.jsx(`div`,{className:`code-block-header`,children:o.jsx(`span`,{className:`code-block-language`,children:a})}),e,!t[`hide-menu`]&&o.jsx(ra,{})]})}function ra(){let{status:e,copy:t}=ci();return o.jsxs(o.Fragment,{children:[o.jsx(`button`,{className:`copy-button scale-on-press`,"aria-label":e===`idle`?`Copy to clipboard`:e===`copied`?`Copied`:`Failed`,"data-label-position":`top-left`,type:`button`,onClick:e=>{let n=e.currentTarget.parentElement?.querySelector(`code`)?.textContent??``;t(n.split(`
`).map(e=>e.trimEnd()).join(`
`))},children:o.jsx(ui,{status:e})}),o.jsx(li,{status:e})]})}var ia={js:`JavaScript`,javascript:`JavaScript`,jsx:`JSX`,ts:`TypeScript`,typescript:`TypeScript`,tsx:`TSX`,vue:`Vue`,svelte:`Svelte`,json:`JSON`,jsonc:`JSON`,html:`HTML`,css:`CSS`,md:`Markdown`,mdx:`MDX`,toml:`TOML`,sh:`Shell`,shell:`Shell`,bash:`Shell`,zsh:`Shell`,diff:`Diff`,sql:`SQL`,graphql:`GraphQL`,dockerfile:`Dockerfile`};function aa(e){return e===`plaintext`||e===`text`||e===`txt`}var oa=/^H[1-6]$/,sa=/\s+$/,ca=/\n$/,la=new Set(`ADDRESS.ARTICLE.ASIDE.BLOCKQUOTE.DETAILS.DIV.DL.FIELDSET.FIGCAPTION.FIGURE.FOOTER.H1.H2.H3.H4.H5.H6.HEADER.HR.LI.MAIN.NAV.OL.P.PRE.SECTION.SUMMARY.TABLE.UL`.split(`.`)),ua=new Set([`BUTTON`,`INPUT`,`NOSCRIPT`,`SCRIPT`,`SELECT`,`STYLE`,`SVG`,`TEMPLATE`,`TEXTAREA`]),da=`.page-header, .page-footer, .code-block-header, .choice-group__selects, .search-link, [role="radiogroup"], [role="tablist"], .sr-only, [aria-hidden="true"]`;function K(e){if(ua.has(e.tagName.toUpperCase())||e.matches(da))return!0;let{display:t}=getComputedStyle(e);return t===`contents`?!1:e.parentElement?.closest(`details:not([open])`)?t===`none`:!e.checkVisibility()}function q(e){let t=[],n=``,r=()=>{t.push(n.replace(/[ \t]+\n/g,`
`).trim()),n=``};return e.childNodes.forEach(e=>{e.nodeType===Node.TEXT_NODE?n+=ao(e.textContent??``):e instanceof Element&&!K(e)&&(la.has(e.tagName.toUpperCase())?(r(),t.push(function(e){let t=e.tagName.toUpperCase();if(oa.test(t))return`${`#`.repeat(Number(t[1]))} ${J(e).trim().replace(/\s*\n\s*/g,` `)}`;if(t===`P`||t===`SUMMARY`){let n=J(e).trim();return n!==``&&t===`SUMMARY`?`**${n}**`:n}return t===`UL`||t===`OL`?function(e){let t=e.tagName.toUpperCase()===`OL`,n=Number(e.getAttribute(`start`)??1),r=[];return Array.from(e.children).forEach(e=>{if(e.tagName.toUpperCase()!==`LI`||K(e))return;let i=t?`${n++}. `:`- `,a=q(e).split(`
`).map((e,t)=>t===0||e===``?e:`${` `.repeat(i.length)}${e}`).join(`
`);r.push(`${i}${a}`)}),r.join(`
`)}(e):t===`PRE`?function(e){let t=e.querySelector(`code`)??e,n=e.getAttribute(`data-language`)??t.getAttribute(`data-language`)??``;aa(n)&&(n=``);let r=Array.from(t.querySelectorAll(`[data-line]`)),i=r.length>0?r.map(e=>e.textContent.replace(sa,``)):t.textContent.replace(ca,``).split(`
`),a=e.closest(`.diff-entire-file-added`)?`+`:e.closest(`.diff-entire-file-removed`)?`-`:null,o=r.map(e=>e.classList.contains(`add`)?`+`:e.classList.contains(`remove`)?`-`:null);(a!==null||o.some(e=>e!==null))&&(n=`diff`,i=i.map((e,t)=>`${a??o[t]??` `} ${e}`.replace(sa,``)));let s=i.join(`
`),c="`".repeat(Math.max(3,oo(s,"`")+1));return`${c}${n}
${s}
${c}`}(e):t===`BLOCKQUOTE`?function(e){let t=Object.entries(eo).find(([t])=>e.classList.contains(t))?.[1],n=q(e);return n===``?``:(t===void 0?n:`[!${t}]
${n}`).split(`
`).map(e=>e===``?`>`:`> ${e}`).join(`
`)}(e):t===`TABLE`&&e instanceof HTMLTableElement?function(e){let t=Array.from(e.rows).filter(e=>!K(e));if(t.length===0)return``;let n=t.map(e=>Array.from(e.children).filter(e=>!K(e)).map(e=>J(e).trim().replace(/\|/g,`\\|`).replace(/\n+/g,` `))),r=Math.max(...n.map(e=>e.length)),i=e=>`| ${Array.from({length:r},(t,n)=>e[n]??``).join(` | `)} |`,[a,...o]=n;if(!a)return``;let s=Array.from({length:r},()=>`---`);return[i(a),i(s),...o.map(i)].join(`
`)}(e):t===`HR`?`---`:q(e)}(e))):to(e)?(r(),n=Y(e),r()):n+=Y(e))}),r(),t.filter(Boolean).join(`

`)}var eo={"callout-warning":`WARNING`,"callout-danger":`CAUTION`};function J(e){let t=``;return e.childNodes.forEach(e=>{e.nodeType===Node.TEXT_NODE?t+=ao(e.textContent??``):e instanceof Element&&!K(e)&&(t+=to(e)?`
${Y(e)}
`:Y(e))}),t}function to(e){let{display:t}=getComputedStyle(e);return!t.startsWith(`inline`)&&t!==`contents`}function Y(e){let t=e.tagName.toUpperCase();if(t===`BR`)return`
`;if(t===`CODE`)return function(e){let t=e.textContent,n="`".repeat(oo(t,"`")+1);return n.length>1?`${n} ${t} ${n}`:`${n}${t}${n}`}(e);if(t===`IMG`)return function(e){let t=e.getAttribute(`src`),n=e.getAttribute(`alt`)??``,r=e.getBoundingClientRect(),i=n===``&&r.width<=40&&r.height<=40;return t===null||t===``||i?``:`![${n}](${io(t)})`}(e);let n=J(e);if(t===`A`)return function(e,t){let n=e.getAttribute(`href`);if(n===null||n===``)return t;let r=io(n),[i=r,...a]=t.split(`
`).map(e=>e.trim()).filter(e=>e!==``);return`[${i}](${r})${a.length>0?`: ${a.join(` `)}`:``}`}(e,n);if(n.trim()===``)return n;let r=no[t];return r===void 0?n:function(e,t){let n=ro.exec(e);return n?`${n[1]}${t}${n[2]}${t}${n[3]}`:`${t}${e}${t}`}(n,r)}var no={STRONG:`**`,B:`**`,EM:`*`,I:`*`,DEL:`~~`,S:`~~`},ro=/^(\s*)([\s\S]*?)(\s*)$/;function io(e){return URL.canParse(e,window.location.href)?new URL(e,window.location.href).href:e}function ao(e){return e.replace(/\s+/g,` `)}function oo(e,t){let n=0,r=0;for(let i of e)r=i===t?r+1:0,n=Math.max(n,r);return n}function so({title:e}){let t=v(),{breadcrumb:n}=t.resolved;return o.jsxs(`header`,{className:`page-header`,children:[n.length>0&&o.jsx(`nav`,{className:`page-breadcrumb`,"aria-label":`Breadcrumb`,children:n.map((e,t)=>o.jsx(`span`,{children:x(e)},t))}),o.jsxs(`div`,{className:`page-title-row`,children:[o.jsx(`h1`,{children:e}),o.jsx(co,{},t.urlPathname)]})]})}function co(){let{status:e,copy:t}=ci();return o.jsxs(o.Fragment,{children:[o.jsxs(`button`,{type:`button`,className:`copy-page-button scale-on-press`,onClick:()=>{t(function(){let e=document.querySelector(`.page-content`);d(e);let t=e.querySelector(`.page-header h1`),n=t?t.textContent.trim():void 0;return`${[n!==void 0&&n!==``?`# ${n}`:void 0,`Source: ${window.location.origin}${window.location.pathname}`,q(e)].filter(e=>e!==void 0&&e!==``).join(`

`)}
`}())},children:[o.jsx(ui,{status:e}),o.jsx(`span`,{className:`copy-page-label`,children:`Copy page`})]}),o.jsx(li,{status:e})]})}function lo(){let{pagePrev:e,pageNext:t}=v().resolved;return o.jsxs(`footer`,{className:`page-footer`,children:[(e!==null||t!==null)&&o.jsxs(`nav`,{className:`page-pagination`,"aria-label":`Pagination`,children:[e?o.jsxs(`a`,{href:e.url,rel:`prev`,className:`page-pagination-link scale-on-press-subtle`,children:[o.jsx(`span`,{className:`page-pagination-label`,children:`Previous`}),o.jsx(`span`,{className:`page-pagination-title`,children:x(e.title)})]}):o.jsx(`span`,{}),t&&o.jsxs(`a`,{href:t.url,rel:`next`,className:`page-pagination-link page-pagination-next scale-on-press-subtle`,children:[o.jsx(`span`,{className:`page-pagination-label`,children:`Next`}),o.jsx(`span`,{className:`page-pagination-title`,children:x(t.title)})]})]}),o.jsx(ir,{className:`page-edit-link`,children:`Edit this page`})]})}function uo(){let e=v(),{tocItems:t}=e.resolved,{tocProgress:n}=e.globalContext.config.docpress,r=function(e,t){let[n,r]=s.useState(null),{urlPathname:i}=v(),a=e.map(e=>e.id),o=a.join(` `);return s.useEffect(()=>{if(a.length===0)return;let e=null,n=null,i=null,o=0,s=()=>{e??=requestAnimationFrame(d)},c=()=>{let e=function(e){try{return decodeURIComponent(e.slice(1))}catch(e){if(e instanceof URIError)return``;throw e}}(window.location.hash),t=e===``?-1:a.indexOf(e);n=t===-1?null:{index:t,scrollY:window.scrollY},s()},l=e=>{e.target instanceof Element&&e.target.closest(`.top-nav-sticky`)&&s()},u=({rail:e,list:t,items:n,listTop:r,page:a})=>{let c=n.map(e=>{let t=e.getBoundingClientRect();return{top:t.top-r,height:t.height}}),l=document.documentElement.scrollHeight-window.innerHeight,u=l>0?Math.min(1,Math.max(0,window.scrollY/l)):1,d=performance.now(),{thumb:f,isSettled:p}=function(e,t,n){let r=window.matchMedia(`(prefers-reduced-motion: reduce)`).matches?1:1-Math.exp(-(n>50?1e3/60:n)/ts),i=(e,t)=>e+(t-e)*r,a={top:i(e.top,t.top),height:i(e.height,t.height)},o=(e,t)=>Math.abs(e-t)<.1;return o(a.top,t.top)&&o(a.height,t.height)?{thumb:t,isSettled:!0}:{thumb:a,isSettled:!1}}(i??{top:ns(t.style.getPropertyValue(`--thumb-top`)),height:ns(t.style.getPropertyValue(`--thumb-height`))},function(e,t){let n=null,r=0;if(e.sections.forEach((i,a)=>{let o=t[a];if(o&&i&&i.onScreen>0){let t=Math.max(1,i.end-i.start);n??=o.top+(Math.max(i.start,e.viewTop)-i.start)/t*o.height,r=o.top+(Math.min(i.end,e.viewBottom)-i.start)/t*o.height}}),n===null)return{top:0,height:0};let i=r-n;if(i>=X)return{top:n,height:i};let a=t[t.length-1];if(!a)return{top:n,height:X};let o=a.top+a.height;return{top:Math.max(r-X,n*(o-X)/o),height:X}}(a,c),d-o);o=d,i=f,n.forEach((e,t)=>e.toggleAttribute(`data-visible`,(a.sections[t]?.onScreen??0)>0)),rs(t,f),e.style.setProperty(`--page-progress`,String(u)),p||s()},d=()=>{e=null;let i=document.querySelector(`#toc-rail .toc-rail-sticky`),o=i?.querySelector(`.toc-list`);if(!i||!o||i.getClientRects().length===0)return;n&&Math.abs(window.scrollY-n.scrollY)>=8&&(n=null);let s=n?n.index:-1,c=function(e,t,n){let r=e.map(e=>{let t=document.getElementById(e);return t&&t.getClientRects().length>0?t:null}),i=r.map(e=>e?e.getBoundingClientRect().top:null),a=r[n],o=a?parseFloat(getComputedStyle(a).scrollMarginTop)+1:parseFloat(getComputedStyle(t).getPropertyValue(`--nav-head-shown-height`))+17,s=window.innerHeight,c=[],l=document.querySelector(`.page-content`)?.getBoundingClientRect().bottom??0;for(let e=i.length-1;e>=0;e--){let t=i[e];t==null?c[e]=null:(c[e]={start:t,end:l,onScreen:Math.max(0,Math.min(l,s)-Math.max(t,o))},l=t)}let u=o+80,d=document.documentElement.scrollHeight-window.innerHeight-window.scrollY;return{sections:c,viewTop:o,viewBottom:s,line:u+(window.innerHeight-u)*Math.max(0,1-d/window.innerHeight)}}(a,i,s),l=function(e,t){if(t!==-1)return t;let n=0;return e.sections.forEach((t,r)=>{t&&t.start<=e.line&&(n=r)}),n}(c,s);r(l);let d=Array.from(o.querySelectorAll(`.toc-item`)),f=o.getBoundingClientRect().top;if(t)u({rail:i,list:o,items:d,listTop:f,page:c});else{let e=d[l]?.getBoundingClientRect();rs(o,{top:e?e.top-f:0,height:e?.height??0})}i.toggleAttribute(`data-scrolled`,window.scrollY>200)};c(),window.addEventListener(`scroll`,s,{passive:!0}),window.addEventListener(`resize`,s,{passive:!0}),window.addEventListener(`hashchange`,c),document.addEventListener(`focusin`,l),document.addEventListener(`focusout`,l);let f=new ResizeObserver(s),p=document.querySelector(`.page-content`);return p&&f.observe(p),()=>{f.disconnect(),window.removeEventListener(`scroll`,s),window.removeEventListener(`resize`,s),window.removeEventListener(`hashchange`,c),document.removeEventListener(`focusin`,l),document.removeEventListener(`focusout`,l),e!==null&&cancelAnimationFrame(e)}},[o,i,t]),n}(t,!!n);return t.length===0?o.jsx(`div`,{id:`toc-rail`}):o.jsx(`div`,{id:`toc-rail`,children:o.jsxs(`nav`,{className:F([`toc-rail-sticky`,`scroll-fade`,n&&`toc-progress`]),"aria-labelledby":`toc-rail-title`,children:[o.jsx(`div`,{id:`toc-rail-title`,className:`toc-rail-title`,children:`On this page`}),o.jsxs(`div`,{className:`toc-list`,children:[o.jsx(`ul`,{children:t.map((e,t)=>o.jsx(`li`,{children:o.jsx(`a`,{href:`#${e.id}`,className:F([`toc-item`,`toc-item-level-${e.level}`,t===r&&`toc-item-active`]),"aria-current":t===r?`location`:void 0,children:x(e.title)})},t))}),o.jsx(`div`,{className:`toc-thumb`,"aria-hidden":`true`})]}),o.jsx(es,{withProgress:!!n})]})})}function es({withProgress:e}){return o.jsxs(`button`,{type:`button`,className:`toc-back-to-top`,onClick:()=>{let e=window.matchMedia(`(prefers-reduced-motion: reduce)`).matches;window.dispatchEvent(new Event(`dp:scroll-to-top`)),window.scrollTo({top:0,behavior:e?`auto`:`smooth`})},children:[e?o.jsxs(`svg`,{className:`toc-progress-ring`,viewBox:`0 0 16 16`,"aria-hidden":`true`,children:[o.jsx(`circle`,{cx:`8`,cy:`8`,r:`6.25`,pathLength:1,className:`toc-progress-ring-track`}),o.jsx(`circle`,{cx:`8`,cy:`8`,r:`6.25`,pathLength:1,className:`toc-progress-ring-fill`})]}):o.jsx(`svg`,{className:`toc-back-to-top-icon`,viewBox:`0 0 16 16`,"aria-hidden":`true`,children:o.jsx(`path`,{d:`M8 12.5v-9M4 7.5l4-4 4 4`})}),`Back to top`]})}var X=16,ts=60;function ns(e){let t=parseFloat(e);return Number.isFinite(t)?t:0}function rs(e,t){e.style.setProperty(`--thumb-top`,`${t.top}px`),e.style.setProperty(`--thumb-height`,`${t.height}px`)}function is(){let{categories:e}=v().resolved;return o.jsx(`nav`,{className:`category-tabs`,"aria-label":`Categories`,style:{boxShadow:j},children:o.jsx(`div`,{className:`category-tabs-content`,style:{maxWidth:k,margin:`0 auto`,boxSizing:`border-box`},children:e.map(({title:e,titleIcon:t,color:n,pages:r,isCurrent:i},a)=>r[0]&&o.jsxs(`a`,{href:r[0].url,className:F([`category-tab`,i&&`is-current`]),"aria-current":i?`true`:void 0,style:{"--color-category":n},children:[t!==void 0&&t!==``&&o.jsx(`img`,{src:t,alt:``,className:`category-tab-icon`}),x(e)]},a))})})}function as(){let e=v().resolved.categories.find(e=>e.isCurrent);if(!e?.pages[0])return null;let{title:t,titleIcon:n,color:r,pages:i}=e;return o.jsxs(`a`,{href:i[0].url,className:`category-tab is-current nav-head-category`,style:{"--color-category":r},children:[n!==void 0&&n!==``&&o.jsx(`img`,{src:n,alt:``}),x(t)]})}var os=`modulepreload`,ss={},cs={},ls=function(e,t,n){if(t in e)return e[t];let r=n();if(!r){e[t]=void 0;return}let i=r.then(()=>{e[t]=void 0},n=>{throw delete e[t],n});return e[t]=i,i},us=function(e,t,n){let r=Promise.resolve();if(t&&t.length>0){let e,i=document.querySelector(`meta[property=csp-nonce]`),a=i?.nonce||i?.getAttribute(`nonce`);r=function(e){return Promise.all(e.map(e=>Promise.resolve(e).then(e=>({status:`fulfilled`,value:e}),e=>({status:`rejected`,reason:e}))))}(t.map(t=>{var r;t=function(e){return`/`+e}(t,n);let i=(r=t,import.meta.resolve?new URL(import.meta.resolve(r)):new URL(r,import.meta.url)),o=i.pathname.endsWith(`.css`);return ls(ss,i.href,()=>{if(e===void 0){e={all:new Set,styles:new Set};let t=document.getElementsByTagName(`link`);for(let n=t.length-1;n>=0;n--){let r=t[n];e.all.add(r.href),r.rel===`stylesheet`&&e.styles.add(r.href)}}let t=o?e.styles:e.all,n=o?cs[i.href]:void 0;if(!n&&t.has(i.href))return;let r=document.createElement(`link`);if(r.rel=o?`stylesheet`:os,o||(r.as=`script`),r.crossOrigin=``,r.href=i.href,a&&r.setAttribute(`nonce`,a),n&&delete cs[i.href],n?.isConnected?n.replaceWith(r):document.head.appendChild(r),o)return new Promise((e,t)=>{let n=a=>{r.removeEventListener(`load`,n),r.removeEventListener(`error`,n),a.type===`error`?(cs[i.href]=r,t(Error(`Unable to preload CSS for ${i}`))):e(a)};r.addEventListener(`load`,n),r.addEventListener(`error`,n)})})}).filter(e=>e!==void 0))}function i(e){let t=new Event(`vite:preloadError`,{cancelable:!0});if(t.payload=e,window.dispatchEvent(t),!t.defaultPrevented)throw e}return r.then(t=>{for(let e of t||[])e.status===`rejected`&&i(e.reason);return e().catch(i)})},ds=63,ec=900,tc=700,nc=1150,rc=463,ic={minHeight:`100vh`,display:`flex`,flexDirection:`column`},ac={flexGrow:1};function oc({isTopNavSticky:e,hasSeveralCategories:t,isCategoryTabsShown:n}){return o.jsxs(`header`,{className:e?`top-nav-sticky`:void 0,style:{position:e?`sticky`:`relative`,top:0,zIndex:100},children:[o.jsx(rl,{hasSeveralCategories:t,hasCategoryInBar:n&&e}),n&&o.jsx(is,{}),o.jsx(ar,{})]})}function sc({children:e}){let t=v(),{isLandingPage:n,pageDesign:r,navItemsDetached:i}=t.resolved,a=!n&&(r?.topNavSticky??!0),s=n||!!r?.hideMenuLeft||i!==void 0&&i.length<=1,c=t.resolved.categories.length>1,l=c&&!n;return o.jsxs(`div`,{className:l?`has-category-tabs`:void 0,style:{"--block-margin":`1px`,"--nav-head-height":`${ds}px`,"--nav-head-sticky-offset":a?`calc(var(--nav-head-height) + var(--nav-tabs-height, 0px))`:`0px`,"--nav-head-shown-height":a?`calc(var(--nav-head-height) + var(--nav-tabs-shown-height, 0px))`:`0px`,"--main-view-padding":`20px`,container:`container-viewport / inline-size`,maxWidth:s?void 0:k,margin:`auto`},children:[o.jsx(W,{children:function(e){let t=``;t+=U`
.nav-head {
  box-shadow: ${j};
}
.nav-head-content {
  display: flex;
}
.nav-head-start {
  display: flex;
  height: 100%;
}
.nav-head-logo {
  display: flex;
  align-items: center;
  height: 100%;
  padding-left: var(--nav-head-indent);
  padding-right: var(--padding-side);
  color: inherit;
}
.nav-head-docs-link {
  height: 100%;
  align-items: center;
  color: inherit;
}
.nav-head-content > :is(.search-link, .nav-head-docs-link) {
  justify-content: center;
}
.nav-head-secondary {
  height: 100%;
  /* The site's own top nav links (\`topNavigation\`) don't wrap */
  white-space: nowrap;
}
/* The logo and the first category tab's icon line up with the left navigation's text (also on pages without it: the
   logo doesn't move between pages) */
@container container-viewport (width < ${E}px) {
  :is(.doc-page, .landing-page) {
    --nav-head-indent: var(--main-view-padding);
  }
}
@container container-viewport (width >= ${E}px) {
  :is(.doc-page, .landing-page) {
    --nav-head-indent: var(--nav-indent);
  }
}`;let n=`.nav-left-sticky, .nav-left-height, .toc-rail-sticky`,r=U`
    .nav-left-sticky {
      top: calc(var(--nav-head-sticky-offset) - max(0px, var(--nav-top-hide) - var(--nav-mid-reveal)));
      animation: dp-top-hide linear both;
      animation-duration: 1ms;
      animation-timeline: scroll(root);
      animation-range: 0px var(--nav-hideable);
      transition: --nav-mid-reveal var(--dp-duration-reveal) var(--dp-ease-out);
    }
    .nav-left-height {
      height: calc(
        100vh - var(--nav-head-sticky-offset) + max(0px, var(--nav-top-hide) - var(--nav-mid-reveal)) - var(--block-margin)
      );
      animation: dp-top-hide linear both;
      animation-duration: 1ms;
      animation-timeline: scroll(root);
      animation-range: 0px var(--nav-hideable);
      transition: --nav-mid-reveal var(--dp-duration-reveal) var(--dp-ease-out);
    }
    .toc-rail-sticky {
      top: calc(var(--nav-head-sticky-offset) - max(0px, var(--nav-top-hide) - var(--nav-mid-reveal)));
      max-height: calc(100vh - var(--nav-head-sticky-offset) + max(0px, var(--nav-top-hide) - var(--nav-mid-reveal)));
      animation: dp-fade-top linear both, dp-fade-bottom linear both, dp-top-hide linear both;
      animation-duration: 1ms;
      animation-timeline: scroll(self), scroll(self), scroll(root);
      animation-range: 0 20px, calc(100% - 20px) 100%, 0px var(--nav-hideable);
      transition: --nav-mid-reveal var(--dp-duration-reveal) var(--dp-ease-out);
    }
  `;return t+=U`
.nav-left-sticky {
  position: sticky;
  top: var(--nav-head-sticky-offset);
}
.nav-left-height {
  height: calc(100vh - var(--nav-head-sticky-offset) - var(--block-margin));
}
@supports (animation-timeline: scroll()) {
  @keyframes dp-top-hide-transform {
    to {
      transform: translateY(calc(-1 * var(--nav-hide-by, var(--nav-hideable))));
    }
  }
  @keyframes dp-top-hide {
    to {
      --nav-top-hide: var(--nav-hide-by, var(--nav-hideable));
    }
  }
  @media (height < ${ec}px) {
    /* Let clicks pass through the exposed strip as header rows slide away (both partly and fully hidden) */
    .top-nav-sticky {
      pointer-events: none;
    }
    .top-nav-sticky > :is(.nav-head, .category-tabs),
    html.menu-modal-show #menu-modal-wrapper {
      pointer-events: auto;
    }
  }
  @media (${tc}px <= height < ${ec}px) {
    .has-category-tabs .doc-page:has(> .top-nav-sticky) {
      --nav-hideable: var(--nav-tabs-height, 0px);
      .category-tabs {
        top: min(var(--nav-top-hide), var(--nav-mid-reveal));
        animation: dp-top-hide-transform linear both, dp-top-hide linear both;
        animation-duration: 1ms;
        animation-timeline: scroll(root), scroll(root);
        animation-range: 0px var(--nav-hideable), 0px var(--nav-hideable);
        transition: --nav-mid-reveal var(--dp-duration-reveal) var(--dp-ease-out);
      }
      ${r}
      .category-tabs,
      ${n} {
        html.nav-revealed:not(:has(.nav-head-category:focus-visible)) & {
          --nav-mid-reveal: var(--nav-hideable);
        }
        /* At scrollY <= 0, reset --nav-mid-reveal immediately (visually a no-op) so the next scroll down rides 1:1 from 0 */
        html.nav-at-top & {
          transition: none;
        }
        html:has(.category-tabs a:focus-visible) & {
          --nav-mid-reveal: var(--nav-hideable);
          transition: none;
        }
      }
    }
    html.nav-past-top:is(.nav-hidden, :has(.nav-head-category:focus-visible)):not(:has(.category-tabs a:focus-visible)) {
      .has-category-tabs {
        --nav-tabs-shown-height: 0px;
      }
      .top-nav-sticky {
        .category-tabs-content {
          opacity: 0;
        }
        .nav-head-category {
          opacity: 1;
          visibility: visible;
        }
      }
    }
    html:not(.nav-past-top) .top-nav-sticky .nav-head-category:focus-visible {
      opacity: 1;
      visibility: visible;
    }
  }
  @media (height < ${tc}px) {
    .doc-page:has(> .top-nav-sticky) {
      --nav-hideable: var(--nav-head-sticky-offset);
    }
    .top-nav-sticky > :is(.nav-head, .category-tabs) {
      --nav-hide-by: calc(var(--nav-hideable) + var(--block-margin));
      top: min(var(--nav-top-hide), var(--nav-mid-reveal));
      animation: dp-top-hide-transform linear both, dp-top-hide linear both;
      animation-duration: 1ms;
      animation-timeline: scroll(root), scroll(root);
      animation-range: 0px var(--nav-hide-by), 0px var(--nav-hide-by);
      transition: --nav-mid-reveal var(--dp-duration-reveal) var(--dp-ease-out);
      html.nav-revealed & {
        --nav-mid-reveal: var(--nav-hide-by);
      }
      html.nav-at-top & {
        transition: none;
      }
      html:is(.menu-modal-show, :has(.top-nav-sticky *:focus-visible)) & {
        --nav-mid-reveal: var(--nav-hide-by);
        transition: none;
      }
    }
    .top-nav-sticky ~ * {
      ${r}
      ${n} {
        html.nav-revealed & {
          --nav-mid-reveal: var(--nav-hideable);
        }
        html.nav-at-top & {
          transition: none;
        }
        html:is(.menu-modal-show, :has(.top-nav-sticky *:focus-visible)) & {
          --nav-mid-reveal: var(--nav-hideable);
          transition: none;
        }
      }
    }
    html.nav-hidden:not(.menu-modal-show) .top-nav-sticky:not(:has(:focus-visible)) ~ * {
      --nav-head-shown-height: 0px;
    }
  }
}`,t+=U`
@media (width <= ${450}px) {
  .nav-head-content {
    --icon-text-padding: min(8px, 1.3cqw);
    justify-content: flex-end;
  }
  /* The items share the width. With the theme toggle (four items): the logo on the left, the others grouped on the
     right, evenly spaced. */
  .nav-head-content:not(:has(> .nav-head-theme-toggle)) > * {
    flex-grow: 1;
  }
  .nav-head-content:has(> .nav-head-theme-toggle) > :is(.nav-head-logo, .nav-head-start) {
    flex-grow: 1;
  }
  /* The logo's link takes its cell (the category after it shows only on desktop) */
  .nav-head-start > .nav-head-logo {
    flex-grow: 1;
  }
  .nav-head .nav-head-menu-toggle {
    justify-content: flex-end;
    padding: 0 var(--main-view-padding) 0 0;
  }
  .nav-head-theme-toggle {
    margin-inline: 6px;
  }
}
@media (width > ${450}px) {
  .nav-head-content {
    justify-content: center;
  }
  .nav-head-content > :is(.search-link, .nav-head-docs-link) {
    padding: 0 var(--padding-side);
  }
}`,t+=U`
@media (width <= ${T}px) {
  .nav-head-secondary,
  .nav-head-docs-link,
  .desktop-grow,
  .text-docs,
  .caret-icon,
  .category-tabs,
  .nav-head-category {
    display: none;
  }
  /* The ring hugs the icon and the label (the cell is tight here) */
  .nav-head-menu-toggle:focus-visible {
    outline: none;
    .text-menu {
      outline: 2px solid var(--dp-color-primary);
      outline-offset: 4px;
      border-radius: var(--dp-radius-sm);
    }
  }
  .nav-head-theme-toggle {
    align-self: center;
  }
}`,t+=U`
@media (${450}px < width <= ${T}px) {
  .nav-head-content {
    --icon-text-padding: 8px;
    --padding-side: 20px;
  }
}`,t+=U`
@container container-viewport (width <= ${rc}px) {
  .nav-head-content .search-box {
    padding: 0 10px;
  }
  .nav-head-content .search-box-kbd {
    display: none;
  }
}
/* The tablet bar has no room for the field's width: the search hugs its label */
@media (width > ${450}px) {
  @container container-viewport (width <= ${rc}px) {
    .nav-head-content .search-box {
      min-width: 0;
    }
  }
}
/* The icon alone: narrow phones (the top nav also holds the logo, the theme toggle and the menu) */
@container container-viewport (width <= 400px) {
  .nav-head-content .search-box {
    min-width: 0;
  }
  .nav-head-content .search-box-text {
    display: none;
  }
}
/* The narrow desktop bar: the icon alone (not the search-centered bar) */
@media (width > ${T}px) {
  @container container-viewport (width < ${nc}px) {
    .nav-head-content:not(.nav-head-content-search-centered) .search-box {
      min-width: 0;
      padding: 0 10px;
    }
    .nav-head-content:not(.nav-head-content-search-centered) .search-box-kbd,
    .nav-head-content:not(.nav-head-content-search-centered) .search-box-text {
      display: none;
    }
  }
}`,t+=U`
@media (width > ${T}px) {
  .nav-head-content {
    --icon-text-padding: min(8px, 0.5cqw);
  }
  /* Tighter gaps in the narrow desktop bar (with 1.2cqw gaps, the touch bar with the "Docs" link needs 1028px on the
     landing page, and the desktop bar starts at 1002px beside a classic scrollbar) */
  @container container-viewport (width < ${nc}px) {
    .nav-head-content {
      --padding-side: 9px;
    }
  }
  @container container-viewport (width >= ${nc}px) {
    .nav-head-content {
      --padding-side: min(20px, 1.2cqw);
    }
  }
  .nav-head-secondary,
  .nav-head-docs-link,
  .text-docs {
    display: flex;
  }
  .text-menu,
  .nav-head .nav-head-theme-toggle,
  .show-only-on-mobile {
    display: none;
  }
  /* A menu's toggle while its menu is open */
  .menu-toggle[aria-expanded='true'] {
    color: var(--dp-color-text);
    [class^='decolorize-'],
    [class*=' decolorize-'] {
      filter: grayscale(0) opacity(1);
    }
    &::before {
      clip-path: inset(0);
    }
    & .caret-icon-left {
      transform: rotate(-90deg);
    }
    & .caret-icon-right {
      transform: rotate(90deg);
    }
  }
  .desktop-grow,
  .has-max-width .nav-head-secondary {
    flex-grow: 1;
  }
  /* Category tabs (CategoryTabs.tsx) */
  .has-category-tabs {
    --nav-tabs-height: 44px;
    /* The tabs have the hairline, also when they slide up under the bar */
    .nav-head {
      box-shadow: ${A};
    }
    /* The left navigation lists the category's pages (where it's hidden, see getStyleMenuToggleShown()) */
    .nav-head-menu-toggle {
      display: none;
    }
  }
  .nav-head-content-search-centered {
    display: grid;
    grid-template-columns: 1fr auto 1fr;
    & > .nav-head-logo {
      justify-self: start;
    }
    /* "Docs" and the links share the last cell */
    & > :is(.nav-head-docs-link, .nav-head-menu-toggle) {
      grid-area: 1 / 3;
      justify-self: start;
    }
    & > .nav-head-secondary {
      grid-area: 1 / 3;
      justify-self: end;
    }
  }
}`,t+=U`
@media (width <= ${T}px) {
  /* https://stackoverflow.com/questions/36230944/prevent-flex-items-from-overflowing-a-container/66689926#66689926 */
  .page-wrapper {
    min-width: 0;
  }
}
${e?U`
@media (width > ${T}px) {
  .page-wrapper {
    min-width: ${760}px;
  }
}`:U`
@media (width > ${T}px) {
  @container container-viewport (width < ${O}px) {
    .page-wrapper {
      min-width: ${760}px;
    }
  }
}`}`,t+=e?il():U`
@container container-viewport (width < ${E}px) {
  #nav-left, #nav-left-margin {
    display: none;
  }
  ${il()}
}
`}(s)}),a&&o.jsx(W,{children:U`
:where(a, button, input, select, textarea, summary, [tabindex]):where(:not(.doc-page > header *)):focus {
  scroll-margin-top: calc(var(--nav-head-sticky-offset) + 16px);
}`}),o.jsx(`a`,{className:`skip-link`,href:`#main-content`,children:`Skip to content`}),o.jsxs(`div`,{className:n?`landing-page`:`doc-page`,style:ic,children:[o.jsx(oc,{isTopNavSticky:a,hasSeveralCategories:c,isCategoryTabsShown:l}),n?o.jsx(lc,{children:e}):o.jsx(cc,{isNavLeftAlwaysHidden:s,children:e})]}),o.jsx(`script`,{dangerouslySetInnerHTML:{__html:`${ur}`}})]})}function cc({children:e,isNavLeftAlwaysHidden:t}){let{navItemsDetached:n,tocItems:r}=v().resolved,i=!!n&&r.length>0;return o.jsxs(o.Fragment,{children:[o.jsx(W,{children:U`
@container container-viewport (width < ${D}px) {
  #nav-left {
    flex-grow: 1;
    min-width: ${301}px;
  }
}
@container container-viewport (${D}px <= width < ${O}px) {
  .low-prio-grow {
    flex-grow: 1;
  }
  #nav-left {
    min-width: ${371}px;
  }
}
.page-content {
  --hash-offset: 24px;
}
@container container-viewport (${E}px <= width < ${D}px) {
  .page-content {
    --hash-offset: 27px;
  }
}
${t?``:U`
@container container-viewport (width < ${O}px) {
  #toc-rail {
    display: none;
  }
}
@container container-viewport (width >= ${O}px) {
  /* The left navigation and the rail share the width the content leaves equally: the content is in the middle */
  #nav-left, #toc-rail {
    flex: 1 1 0;
    min-width: ${260}px;
  }
  /* The navigation fits the narrower column (beats getStyleNavLeft(), which comes later in the page) */
  #nav-left #navigation-container {
    min-width: 0;
  }
  /* As wide as the left navigation's hairline (a flex item never shrinks below its border) */
  #toc-rail {
    border-left: var(--block-margin) solid transparent;
  }
  /* The page content gives up some width to the rail */
  .page-wrapper {
    min-width: ${640}px;
  }
  /* The rail lists the page's sections: don't also expand them in the left navigation */
  #nav-left .nav-item-level-3 {
    display: none;
  }
  #nav-left-margin {
    display: none;
  }
  .page-content {
    margin-inline: auto;
  }
}
@container container-viewport (${O}px <= width < ${1280}px) {
  /* Some air between the three columns (the measure is still ~70 characters) */
  .page-content {
    --main-view-padding: 32px;
  }
}`}
${i?U`
@container container-viewport (width >= ${O}px) {
  /* Its column stays, empty: the content stays in the middle */
  #nav-left {
    visibility: hidden;
  }
  ${al()}
}`:``}
`}),o.jsxs(`div`,{style:{display:`flex`,...ac},children:[!t&&o.jsxs(o.Fragment,{children:[o.jsx(uc,{}),o.jsx(`div`,{id:`nav-left-margin`,className:`low-prio-grow`,style:{width:0,maxWidth:50}})]}),!t&&o.jsx(uo,{}),o.jsx(lc,{children:e})]})]})}function lc({children:e}){let t=v(),{isLandingPage:n,pageTitle:r}=t.resolved,i=r&&x(r),a=e=>n?{}:e,s=t.resolved.pageDesign?.contentMaxWidth??720;return o.jsx(`main`,{id:`main-content`,tabIndex:-1,className:`page-wrapper low-prio-grow`,style:a({paddingBottom:50}),children:o.jsxs(`div`,{className:`page-content`,style:{...a({width:`calc(${s}px + 2 * var(--main-view-padding))`,maxWidth:`100%`,padding:`20px var(--main-view-padding)`})},children:[i&&!t.resolved.pageDesign?.hideTitle&&o.jsx(so,{title:i}),e,!n&&o.jsx(lo,{})]})})}function uc(){let{navItemsAll:e,navItemsDetached:t}=v().resolved;return o.jsxs(o.Fragment,{children:[o.jsx(W,{children:U`
#navigation-container {
  min-width: ${300}px;
}
.nav-item {
  box-sizing: content-box;
  max-width: ${370}px;
}`}),o.jsx(`nav`,{id:`nav-left`,"aria-label":`Docs`,className:`link-hover-animation`,style:{borderRight:`var(--block-margin) solid var(--dp-color-border)`,zIndex:1},children:o.jsx(`div`,{className:`nav-left-sticky`,children:o.jsx(`div`,{className:`nav-left-height`,style:{contain:`layout style`},children:o.jsx(`div`,{id:`navigation-container`,className:`scroll-fade`,style:{height:`100%`,overflowY:`auto`,overscrollBehavior:`contain`,paddingBottom:40,width:`100%`},children:t?o.jsx(dc,{navItems:t}):o.jsx(dc,{navItems:e,showOnlyRelevant:!0})})})})}),o.jsx(`script`,{dangerouslySetInnerHTML:{__html:sr}})]})}function dc(e){let t=v(),n=C(e.navItems,t.urlPathname),r=e.showOnlyRelevant?n.filter(e=>e.isRelevant):n;return o.jsx(`div`,{className:`navigation-content`,style:{marginTop:10},children:r.map((e,t)=>o.jsx(S,{navItem:e},t))})}function el({hasCategoryInBar:e,hideNavHeadLogo:t}){return e?o.jsxs(`div`,{className:`nav-head-start`,children:[o.jsx(ol,{}),o.jsx(as,{})]}):t?null:o.jsx(ol,{})}function tl({algolia:e,darkMode:t,docsUrl:n}){let r=n!==void 0&&n!==``;return o.jsxs(o.Fragment,{children:[e&&o.jsx(ii,{}),t&&o.jsx(re,{className:`icon-button nav-head-theme-toggle`}),r&&o.jsx(cl,{href:n}),o.jsx(ll,{className:F([`nav-head-menu-toggle`,r&&`show-only-on-mobile`])})]})}function nl({topNavigation:e,hasNavMaxWidth:t}){return o.jsxs(`div`,{className:`nav-head-secondary`,children:[e,t&&o.jsx(`div`,{className:`desktop-grow`}),o.jsx(ae,{atRightEdge:!0,style:{display:`inline-flex`,fontSize:`1.06em`,paddingRight:`var(--main-view-padding)`,paddingLeft:`var(--padding-side)`}})]})}function rl({hasSeveralCategories:e,hasCategoryInBar:t}){let n=v(),{navMaxWidth:r,name:i,algolia:a,darkMode:s,docsUrl:c,topNavigation:l}=n.globalContext.config.docpress,{isLandingPage:u}=n.resolved,d=r!==void 0&&r>0,f=l!=null&&l!==!1,p=e&&u?c??n.resolved.categories.find(e=>e.pages.length>0)?.pages[0]?.url:void 0,m=d&&e&&!f&&!!a;return o.jsx(`nav`,{"aria-label":`Main`,className:F([`nav-head link-hover-animation`,d&&`has-max-width`]),style:{backgroundColor:`var(--dp-color-bg)`,position:`relative`},children:o.jsx(`div`,{style:{container:`container-nav-head / inline-size`,width:`100%`,maxWidth:k,margin:`0 auto`},children:o.jsxs(`div`,{className:F([`nav-head-content`,m&&`nav-head-content-search-centered`]),style:{width:`100%`,maxWidth:k,margin:`auto`,height:`var(--nav-head-height)`,fontSize:`min(14.2px, ${sl(i)?`4.8cqw`:`4.5cqw`})`,color:`var(--dp-color-muted)`},children:[o.jsx(el,{hasCategoryInBar:t,hideNavHeadLogo:u&&!d}),d&&!m&&o.jsx(`div`,{className:`desktop-grow`}),o.jsx(tl,{algolia:!!a,darkMode:!!s,docsUrl:p}),o.jsx(nl,{topNavigation:l,hasNavMaxWidth:d})]})})})}function il(){return U`
${al()}
.page-wrapper {
  flex-grow: 1;
}
.page-content {
  margin: auto;
}
`}function al(){return U`
/* The "Docs" menu, also beside the category tabs */
.has-category-tabs .nav-head-menu-toggle {
  display: flex;
}`}function ol(){let e=v(),{navLogo:t}=e.globalContext.config.docpress,n=t;if(!n){let t=e.globalContext.config.docpress.navLogoSize??39,{name:i,logo:a,navLogoStyle:s,navLogoTextStyle:c}=e.globalContext.config.docpress;n=o.jsxs(o.Fragment,{children:[o.jsx(`img`,{src:a,alt:``,style:{height:t,width:t,...s},onContextMenu:r}),o.jsx(`span`,{style:{marginLeft:`calc(var(--icon-text-padding) + 2px)`,fontSize:sl(i)?`1.65em`:`1.3em`,...c},children:i})]})}return o.jsx(`a`,{className:`nav-head-logo`,href:`/`,onContextMenu:t?r:void 0,children:n});function r(t){e.globalContext.config.docpress.pressKit&&window.location.pathname!==`/press`&&(t.preventDefault(),(async()=>{let{navigate:e}=await us(async()=>{let{navigate:e}=await import(`./chunk-CuwwmWku.js`);return{navigate:e}},__vite__mapDeps([0,1,2]));await e(`/press#logo`)})())}}function sl(e){return e.length<=4}function cl({href:e}){return o.jsx(`a`,{href:e,className:`colorize-on-hover nav-head-docs-link`,children:o.jsxs(`span`,{className:`text-docs`,children:[o.jsx(eu,{}),` Docs`]})})}function ll(e){return o.jsxs(ul,{menuId:0,...e,children:[o.jsxs(`span`,{className:`text-docs`,children:[o.jsx(eu,{}),` Docs`]}),o.jsxs(`span`,{className:`text-menu`,children:[o.jsx(tu,{}),` Menu`]})]})}function ul({menuId:e,...t}){return o.jsxs(`div`,{...t,className:[`colorize-on-hover menu-toggle menu-toggle-${e}`,t.className].filter(Boolean).join(` `),role:`button`,tabIndex:0,"aria-expanded":!1,"aria-controls":`menu-modal-wrapper`,onClick:t=>{t.preventDefault(),lt(e)},onKeyDown:t=>{(t.key===`Enter`||t.key===` `)&&(t.preventDefault(),lt(e))},onMouseEnter:()=>{{let t=e;V()||de(t)}},onMouseLeave:()=>{st(e)},onTouchStart:tn,children:[t.children,o.jsx(dl,{style:{width:11,marginLeft:`calc(var(--icon-text-padding) - 1px)`,flexShrink:0,color:`var(--dp-color-subtle)`,position:`relative`,top:1}})]})}function dl({style:e}){return o.jsxs(`svg`,{xmlns:`http://www.w3.org/2000/svg`,viewBox:`0 0 9.24 5.858`,style:{overflow:`visible`,...e},className:`caret-icon`,children:[o.jsx(`g`,{className:`caret-icon-left`,children:o.jsx(`path`,{fill:`currentColor`,d:`m4.001 5.24.619.618 1.237-1.237-.618-.619L4 5.241zm-4-4 4 4L5.24 4.001l-4-4L0 1.241z`})}),o.jsx(`g`,{className:`caret-icon-right`,children:o.jsx(`path`,{fill:`currentColor`,d:`m5.239 5.239-.619.618L3.383 4.62l.618-.619L5.24 5.24Zm4-4-4 4L4 4l4-4z`})})]})}function eu(){return o.jsx(`img`,{src:si,alt:``,width:18,style:{marginRight:`calc(var(--icon-text-padding) + 2px)`,position:`relative`,top:2},className:`decolorize-5`})}function tu(){let e=[18,11,14];return o.jsx(`div`,{style:{display:`inline-block`,position:`relative`,top:2,marginRight:3,direction:`rtl`},children:[,,,].fill(0).map((t,n)=>o.jsx(`div`,{style:{background:`currentColor`,width:e[n],height:2,opacity:`0.8`,marginTop:n===0?0:4}},n))})}var Z=new Proxy({},{get:(e,t)=>e=>t===`code`?`\`${e}\``:t===`string`?`'${e}'`:e});function nu(e){return Object.fromEntries(Object.entries(e).map(([e,t])=>[e,{...t,choices:t.choices.map(ru)}]))}function ru(e){return typeof e==`string`?{name:e}:e}function iu({href:e,text:t,noBreadcrumb:n,doNotInferSectionTitle:r,noWarning:i,children:a,...s}){let c=v();f(e.startsWith(`/`)||e.startsWith(`#`),`<Link href /> prop \`href==='${e}'\` but should start with '/' or '#'`),f(!t,'The `text` prop of `<Link>` is deprecated, use `<Link>...</Link>` instead of `<Link text="..." />`'),t=a;let l=ou({href:e,pageContext:c,doNotInferSectionTitle:r,noWarning:i});return t||=l?au({noBreadcrumb:n,...l}):`LINK-TARGET-NOT-FOUND`,o.jsx(`a`,{...s,href:e,children:t})}function au({noBreadcrumb:e,linkData:t,sectionTitle:n,isLinkOnSamePage:r}){let i=[];return t.linkBreadcrumb&&i.push(...(t.linkBreadcrumb??[]).slice().reverse().map(x)),i.push(x(t.title)),n&&i.push(n),e||r?i[i.length-1]:o.jsx(o.Fragment,{children:i.map((e,t)=>{let n=t===0?o.jsx(o.Fragment,{}):` > `;return o.jsxs(s.Fragment,{children:[n,e]},t)})})}function ou({href:e,pageContext:t,doNotInferSectionTitle:n,noWarning:r}){let{hrefPathname:i,hrefHash:a}=function(e){let t=null,n=null;if(!e.includes(`#`))n=e;else{let[r,...i]=e.split(`#`);r&&(n=r),t=i.join(`#`)}return d(n!==null||t!==null),d(n||t),t&&=t.split(`:~:text`)[0],{hrefPathname:n,hrefHash:t}}(e),s=su(i||t.urlPathname,{pageContext:t,noWarning:r});if(!s)return null;let c=s.url===t.urlPathname;i||d(c);let l=null;if(a){if(d(!a.startsWith(`#`)),c){let e=su(`#${a}`,{pageContext:t,noWarning:r});if(!e)return null;l=x(e.title)}else`sectionTitles`in s&&s.sectionTitles&&s.sectionTitles.forEach(e=>{(function(e){e=e.toLowerCase(),e=e.normalize(`NFD`).replace(/[\u0300-\u036f]/g,``);let t=e.split(/[^a-z0-9\u4E00-\u9FA5]+/).filter(Boolean).join(`-`);return t===``?null:t})(e)===a&&(l=x(e))});if(!l){if(n)return g(!1,`Page section title not found for <Link href="\`${e}\`" doNotInferSectionTitle={true} />.`),null;l=o.jsx(o.Fragment,{children:function(e){return d(e.includes(`#`),{urlWithHash:e}),e.split(`#`)[1].split(`-`).map((e,t)=>t===0?e[0].toUpperCase()+e.slice(1):e).join(` `)}(e)})}}return{linkData:s,sectionTitle:l,isLinkOnSamePage:c}}function su(e,{pageContext:t,noWarning:n}){d(e.startsWith(`/`)||e.startsWith(`#`));let{linksAll:r}=t.resolved,i=r.find(({url:t})=>e===t);return e.startsWith(`#`)?n||g(i,`Couldn't find ${e} in ${t.urlPathname}, does it exist?`):n||g(i,[`Couldn't find page with URL ${Z.bold(e)}`,`— did you define it in`,[Z.cyan(`docpress.config.js`),Z.dim(`#{`),Z.cyan(`headings`),Z.dim(`,`),Z.cyan(`headingsDetached`),Z.dim(`}`),`?`].join(``)].join(` `)),i??null}function cu({path:e,text:t}){let{github:n}=v().globalContext.config.docpress;return o.jsx(`a`,{href:rr(n,e),children:t??e})}function lu({children:e,lineBreak:t}){d(t===`white-space`||t===`break-word`,"`lineBreak` is currently the only use case for <CodeBlockTransformer>");let n=`with-line-break_${t}`;return o.jsx(`div`,{className:n,children:e})}function uu(e){let t=s.useRef(null);return s.useEffect(()=>{if(!t.current)return;let{top:e,el:n}=t.current,r=n.getBoundingClientRect().top-e;r!==0&&(window.dispatchEvent(new Event(`dp:scroll-suppress`)),window.scrollBy(0,r)),t.current=null},e),e=>{t.current={top:e.getBoundingClientRect().top,el:e}}}function Q(e,t,n,r){let i=e=>!n.includes(e);return i(e)?e:i(r)?r:t.map(ru).find(e=>i(e.name))?.name??e}function du({choice:e,hide:t=[]}){let n=s.useId(),r=v().resolved.choices;f(r&&r[e],`${e} is unknown`);let{choices:i,default:a}=r[e],[c,l]=G(e,a),u=Q(c,i,t,a),d=uu([u]);return o.jsx(`div`,{className:`choice-tabs`,children:o.jsx(`div`,{className:`choice-tabs__tab-list`,role:`radiogroup`,"data-choice-group":e,children:i.map(({name:e,icon:r,iconMono:i,iconStyle:a,iconStyleTab:s})=>o.jsxs(`label`,{className:`choice-tabs__tab scale-on-press`,style:{display:(e=>t.includes(e))(e)?`none`:void 0},children:[o.jsx(`input`,{className:`choice-tabs__radio sr-only`,type:`radio`,name:`radio-${n}`,value:e,checked:u===e,onChange:t=>{d(t.currentTarget),l(e)}}),o.jsxs(`span`,{className:`choice-tabs__tab-content`,children:[r&&o.jsx(`img`,{src:r,alt:``,"aria-hidden":`true`,className:i?`dp-icon-mono`:void 0,style:{...a,...s}}),o.jsx(`span`,{className:`choice-tabs__tab-label`,children:e})]})]},e))})})}function ed(e){return o.jsx(rd,{type:`warning`,...e})}function td(e){return o.jsx(rd,{icon:null,...e})}function nd(e){let{icon:t}=e;if(!t)throw Error(`<NoteWithCustomIcon icon={/*...*/}> property 'icon' is \`${t}\` which is forbidden`);return o.jsx(rd,{...e})}function rd({type:e,icon:t,children:n,style:r}){d(t===null||t||e,{icon:t,type:e});let i=F([`callout`,e!==void 0&&`callout-${e}`,t===null&&`callout-no-icon`]),a;return t===void 0?(d(e),d(id[e]!==``),a=function(e){switch(e){case`warning`:return o.jsxs(`svg`,{...$,children:[o.jsx(`path`,{d:`M10.3 3.9 1.8 18a2 2 0 0 0 1.7 3h17a2 2 0 0 0 1.7-3L13.7 3.9a2 2 0 0 0-3.4 0Z`}),o.jsx(`path`,{d:`M12 9v4M12 17h.01`})]});case`danger`:return o.jsxs(`svg`,{...$,children:[o.jsx(`path`,{d:`M7.9 2h8.2L22 7.9v8.2L16.1 22H7.9L2 16.1V7.9Z`}),o.jsx(`path`,{d:`m15 9-6 6M9 9l6 6`})]});case`construction`:return o.jsxs(`svg`,{...$,children:[o.jsx(`rect`,{x:`2`,y:`6`,width:`20`,height:`8`,rx:`1`}),o.jsx(`path`,{d:`m7 6-4 8M13 6l-4 8M19 6l-4 8M5 14v5M19 14v5`})]});case`contribution`:return o.jsx(`svg`,{...$,children:o.jsx(`path`,{d:`M19 14c1.5-1.5 3-3.2 3-5.5A5.5 5.5 0 0 0 16.5 3c-1.8 0-3 .5-4.5 2-1.5-1.5-2.7-2-4.5-2A5.5 5.5 0 0 0 2 8.5c0 2.3 1.5 4 3 5.5l7 7Z`})});case`advanced`:return o.jsx(`svg`,{...$,children:o.jsx(`path`,{d:`M9 18h6M10 22h4M15.1 14c.2-1 .7-1.7 1.4-2.5A4.6 4.6 0 0 0 18 8 6 6 0 0 0 6 8c0 1 .2 2.2 1.5 3.5.7.7 1.3 1.5 1.5 2.5`})})}}(e)):a=t,o.jsxs(`blockquote`,{className:i,style:r,children:[a!==null&&a!==``&&o.jsx(`span`,{className:F([`callout-icon`,!!t&&`callout-icon-custom`]),"aria-hidden":`true`,children:a}),e!==void 0&&o.jsxs(`span`,{className:`sr-only`,children:[id[e],`: `]}),o.jsx(`div`,{className:`blockquote-content`,children:n})]})}var id={warning:`Warning`,danger:`Danger`,construction:`Work in progress`,contribution:`Contributions welcome`,advanced:`Advanced`},$={xmlns:`http://www.w3.org/2000/svg`,viewBox:`0 0 24 24`,width:18,height:18,fill:`none`,stroke:`currentColor`,strokeWidth:2,strokeLinecap:`round`,strokeLinejoin:`round`};function ad({children:e,choiceGroupAll:t}){let n=t.some(e=>e.lvl===0&&!e.hidden),r=t.some(e=>n&&!!e.alwaysShow);return o.jsxs(`div`,{className:F([`choice-group-container`,r&&`always-show`]),children:[e,n&&o.jsx(`div`,{className:`choice-group__selects`,children:t.map(e=>o.jsx(cd,{choiceGroup:e},e.name))})]})}function od({children:e,choiceGroup:t}){let{name:n,choices:r,default:i,emptyChoices:a,absentChoices:s}=t,[c]=G(n,i),l=Q(c,r,s,i);return o.jsxs(`div`,{className:`choice-group`,children:[o.jsx(`select`,{"data-choice-group":n,value:l,hidden:!0,disabled:!0,children:r.map(({name:e})=>o.jsx(`option`,{value:e,"data-absent":s.includes(e)?``:void 0,"data-empty":a.includes(e)?``:void 0,children:e},e))}),e]})}var sd=26;function cd({choiceGroup:e}){let t=s.useId(),n=v().resolved.choices,{name:r,emptyChoices:i,absentChoices:a,default:c,hidden:l,parentChoiceGroup:u,isBuiltIn:f}=e,p=f?e:n?.[r];d(p);let{choices:m}=p,[h,g]=G(r,c),_=Q(h,m,a,c),[y,b]=s.useState(!1),[x,S]=s.useState(!1),C=s.useRef(`mouse`);s.useEffect(()=>{if(!y)return;let e=e=>{e.key===`Escape`&&b(!1)};return window.addEventListener(`keydown`,e),()=>window.removeEventListener(`keydown`,e)},[y]);let[w]=G(u?.name??``,u?.default??``),T=l,E=uu([_]);u&&(w=Q(w,u.choices,u.absentChoices,u.default),T=!u.choices.includes(w));let D=e=>i.includes(e),O=m.filter(e=>!D(e.name)),k=O.findIndex(e=>e.name===_);return o.jsxs(`div`,{"aria-expanded":y,role:`radiogroup`,className:F([`choice-select__list`,(T||D(_))&&`hidden`,x&&`hovered`]),style:{"--option-height":`${sd}px`,"--choice-count":O.length},onPointerDownCapture:e=>C.current=e.pointerType,onPointerEnter:e=>{C.current=e.pointerType,C.current===`mouse`&&(b(!0),S(!0))},onMouseLeave:()=>b(!1),onTransitionEnd:()=>{y||S(!1)},onClick:()=>{C.current===`mouse`&&!y&&A()},"data-choice-group":r,children:[O.map(({name:e,icon:n,iconMono:r,iconStyle:i,iconStyleDropdown:a})=>o.jsxs(`label`,{id:`choice-${e}`,className:`choice-select__option`,onClick:t=>function(e,t){if(e.preventDefault(),!y){b(!0),S(!0);return}let n=e.currentTarget;E(n),_===t?A():g(t),C.current!==`mouse`&&b(!1)}(t,e),children:[o.jsx(`input`,{type:`radio`,className:`choice-select__radio sr-only`,name:`radio-${t}`,value:e,checked:_===e,onChange:t=>{let n=t.currentTarget.closest(`label`);n&&E(n),g(e)},onClick:e=>e.stopPropagation()}),o.jsxs(`span`,{className:`choice-select__option-content`,children:[o.jsx(`span`,{className:F([`choice-select__option-icon`,r===!0&&`dp-icon-mono`]),children:n!==void 0&&n!==``&&o.jsx(`img`,{src:n,alt:``,"aria-hidden":`true`,style:{...i,...a}})}),o.jsx(`span`,{className:`choice-select__option-label`,"data-label":e,children:e})]})]},e)),o.jsx(`div`,{className:`choice-select__border`})]});function A(){let e=(k+1)%O.length,t=O[e];t&&g(t.name)}}var ld=()=>({ChoiceGroup:od,ChoiceGroupContainer:ad,pre:e=>o.jsx(na,{...e})});export{r as A,x as C,d as D,v as E,f as O,ne as S,y as T,R as _,du as a,le as b,iu as c,sc as d,us as f,cr as g,ri as h,ed as i,n as j,c as k,nu as l,dr as m,nd as n,lu as o,ta as p,td as r,cu as s,ld as t,Z as u,et as v,b as w,se as x,ct as y};