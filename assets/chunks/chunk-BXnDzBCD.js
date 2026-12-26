const __vite__mapDeps=(i,m=__vite__mapDeps,d=(m.f||(m.f=["assets/chunks/chunk-DJEgbUkm.js","assets/chunks/chunk-CDNMGpHf.js","assets/chunks/chunk-QTnfLwEv.js"])))=>i.map(i=>d[i]);
import{r as e,t}from"./chunk-QTnfLwEv.js";/* empty css              *//* empty css              *//* empty css              *//* empty css              *//* empty css              *//* empty css              *//* empty css              *//* empty css              *//* empty css              *//* empty css              *//* empty css              *//* empty css              *//* empty css              *//* empty css              *//* empty css              *//* empty css              *//* empty css              *//* empty css              */var n=t((e=>{var t=Symbol.for(`react.transitional.element`),n=Symbol.for(`react.fragment`);function r(e,n,r){var i=null;if(r!==void 0&&(i=``+r),n.key!==void 0&&(i=``+n.key),`key`in n)for(var a in r={},n)a!==`key`&&(r[a]=n[a]);else r=n;return n=r.ref,{$$typeof:t,type:e,key:i,ref:n===void 0?null:n,props:r}}e.Fragment=n,e.jsx=r,e.jsxs=r})),r=t(((e,t)=>{t.exports=n()})),i=t((e=>{var t=Symbol.for(`react.transitional.element`),n=Symbol.for(`react.portal`),r=Symbol.for(`react.fragment`),i=Symbol.for(`react.strict_mode`),a=Symbol.for(`react.profiler`),o=Symbol.for(`react.consumer`),s=Symbol.for(`react.context`),c=Symbol.for(`react.forward_ref`),l=Symbol.for(`react.suspense`),u=Symbol.for(`react.memo`),d=Symbol.for(`react.lazy`),f=Symbol.for(`react.activity`),p=Symbol.iterator;function m(e){return typeof e!=`object`||!e?null:(e=p&&e[p]||e[`@@iterator`],typeof e==`function`?e:null)}var h={isMounted:function(){return!1},enqueueForceUpdate:function(){},enqueueReplaceState:function(){},enqueueSetState:function(){}},g=Object.assign,_={};function v(e,t,n){this.props=e,this.context=t,this.refs=_,this.updater=n||h}v.prototype.isReactComponent={},v.prototype.setState=function(e,t){if(typeof e!=`object`&&typeof e!=`function`&&e!=null)throw Error(`takes an object of state variables to update or a function which returns an object of state variables.`);this.updater.enqueueSetState(this,e,t,`setState`)},v.prototype.forceUpdate=function(e){this.updater.enqueueForceUpdate(this,e,`forceUpdate`)};function y(){}y.prototype=v.prototype;function b(e,t,n){this.props=e,this.context=t,this.refs=_,this.updater=n||h}var x=b.prototype=new y;x.constructor=b,g(x,v.prototype),x.isPureReactComponent=!0;var S=Array.isArray;function C(){}var w={H:null,A:null,T:null,S:null},T=Object.prototype.hasOwnProperty;function E(e,n,r){var i=r.ref;return{$$typeof:t,type:e,key:n,ref:i===void 0?null:i,props:r}}function D(e,t){return E(e.type,t,e.props)}function O(e){return typeof e==`object`&&!!e&&e.$$typeof===t}function k(e){var t={"=":`=0`,":":`=2`};return`$`+e.replace(/[=:]/g,function(e){return t[e]})}var A=/\/+/g;function j(e,t){return typeof e==`object`&&e&&e.key!=null?k(``+e.key):t.toString(36)}function M(e){switch(e.status){case`fulfilled`:return e.value;case`rejected`:throw e.reason;default:switch(typeof e.status==`string`?e.then(C,C):(e.status=`pending`,e.then(function(t){e.status===`pending`&&(e.status=`fulfilled`,e.value=t)},function(t){e.status===`pending`&&(e.status=`rejected`,e.reason=t)})),e.status){case`fulfilled`:return e.value;case`rejected`:throw e.reason}}throw e}function N(e,r,i,a,o){var s=typeof e;(s===`undefined`||s===`boolean`)&&(e=null);var c=!1;if(e===null)c=!0;else switch(s){case`bigint`:case`string`:case`number`:c=!0;break;case`object`:switch(e.$$typeof){case t:case n:c=!0;break;case d:return c=e._init,N(c(e._payload),r,i,a,o)}}if(c)return o=o(e),c=a===``?`.`+j(e,0):a,S(o)?(i=``,c!=null&&(i=c.replace(A,`$&/`)+`/`),N(o,r,i,``,function(e){return e})):o!=null&&(O(o)&&(o=D(o,i+(o.key==null||e&&e.key===o.key?``:(``+o.key).replace(A,`$&/`)+`/`)+c)),r.push(o)),1;c=0;var l=a===``?`.`:a+`:`;if(S(e))for(var u=0;u<e.length;u++)a=e[u],s=l+j(a,u),c+=N(a,r,i,s,o);else if(u=m(e),typeof u==`function`)for(e=u.call(e),u=0;!(a=e.next()).done;)a=a.value,s=l+j(a,u++),c+=N(a,r,i,s,o);else if(s===`object`){if(typeof e.then==`function`)return N(M(e),r,i,a,o);throw r=String(e),Error(`Objects are not valid as a React child (found: `+(r===`[object Object]`?`object with keys {`+Object.keys(e).join(`, `)+`}`:r)+`). If you meant to render a collection of children, use an array instead.`)}return c}function P(e,t,n){if(e==null)return e;var r=[],i=0;return N(e,r,``,``,function(e){return t.call(n,e,i++)}),r}function F(e){if(e._status===-1){var t=e._result;t=t(),t.then(function(t){(e._status===0||e._status===-1)&&(e._status=1,e._result=t)},function(t){(e._status===0||e._status===-1)&&(e._status=2,e._result=t)}),e._status===-1&&(e._status=0,e._result=t)}if(e._status===1)return e._result.default;throw e._result}var ee=typeof reportError==`function`?reportError:function(e){if(typeof window==`object`&&typeof window.ErrorEvent==`function`){var t=new window.ErrorEvent(`error`,{bubbles:!0,cancelable:!0,message:typeof e==`object`&&e&&typeof e.message==`string`?String(e.message):String(e),error:e});if(!window.dispatchEvent(t))return}else if(typeof process==`object`&&typeof process.emit==`function`){process.emit(`uncaughtException`,e);return}console.error(e)},te={map:P,forEach:function(e,t,n){P(e,function(){t.apply(this,arguments)},n)},count:function(e){var t=0;return P(e,function(){t++}),t},toArray:function(e){return P(e,function(e){return e})||[]},only:function(e){if(!O(e))throw Error(`React.Children.only expected to receive a single React element child.`);return e}};e.Activity=f,e.Children=te,e.Component=v,e.Fragment=r,e.Profiler=a,e.PureComponent=b,e.StrictMode=i,e.Suspense=l,e.__CLIENT_INTERNALS_DO_NOT_USE_OR_WARN_USERS_THEY_CANNOT_UPGRADE=w,e.__COMPILER_RUNTIME={__proto__:null,c:function(e){return w.H.useMemoCache(e)}},e.cache=function(e){return function(){return e.apply(null,arguments)}},e.cacheSignal=function(){return null},e.cloneElement=function(e,t,n){if(e==null)throw Error(`The argument must be a React element, but you passed `+e+`.`);var r=g({},e.props),i=e.key;if(t!=null)for(a in t.key!==void 0&&(i=``+t.key),t)!T.call(t,a)||a===`key`||a===`__self`||a===`__source`||a===`ref`&&t.ref===void 0||(r[a]=t[a]);var a=arguments.length-2;if(a===1)r.children=n;else if(1<a){for(var o=Array(a),s=0;s<a;s++)o[s]=arguments[s+2];r.children=o}return E(e.type,i,r)},e.createContext=function(e){return e={$$typeof:s,_currentValue:e,_currentValue2:e,_threadCount:0,Provider:null,Consumer:null},e.Provider=e,e.Consumer={$$typeof:o,_context:e},e},e.createElement=function(e,t,n){var r,i={},a=null;if(t!=null)for(r in t.key!==void 0&&(a=``+t.key),t)T.call(t,r)&&r!==`key`&&r!==`__self`&&r!==`__source`&&(i[r]=t[r]);var o=arguments.length-2;if(o===1)i.children=n;else if(1<o){for(var s=Array(o),c=0;c<o;c++)s[c]=arguments[c+2];i.children=s}if(e&&e.defaultProps)for(r in o=e.defaultProps,o)i[r]===void 0&&(i[r]=o[r]);return E(e,a,i)},e.createRef=function(){return{current:null}},e.forwardRef=function(e){return{$$typeof:c,render:e}},e.isValidElement=O,e.lazy=function(e){return{$$typeof:d,_payload:{_status:-1,_result:e},_init:F}},e.memo=function(e,t){return{$$typeof:u,type:e,compare:t===void 0?null:t}},e.startTransition=function(e){var t=w.T,n={};w.T=n;try{var r=e(),i=w.S;i!==null&&i(n,r),typeof r==`object`&&r&&typeof r.then==`function`&&r.then(C,ee)}catch(e){ee(e)}finally{t!==null&&n.types!==null&&(t.types=n.types),w.T=t}},e.unstable_useCacheRefresh=function(){return w.H.useCacheRefresh()},e.use=function(e){return w.H.use(e)},e.useActionState=function(e,t,n){return w.H.useActionState(e,t,n)},e.useCallback=function(e,t){return w.H.useCallback(e,t)},e.useContext=function(e){return w.H.useContext(e)},e.useDebugValue=function(){},e.useDeferredValue=function(e,t){return w.H.useDeferredValue(e,t)},e.useEffect=function(e,t){return w.H.useEffect(e,t)},e.useEffectEvent=function(e){return w.H.useEffectEvent(e)},e.useId=function(){return w.H.useId()},e.useImperativeHandle=function(e,t,n){return w.H.useImperativeHandle(e,t,n)},e.useInsertionEffect=function(e,t){return w.H.useInsertionEffect(e,t)},e.useLayoutEffect=function(e,t){return w.H.useLayoutEffect(e,t)},e.useMemo=function(e,t){return w.H.useMemo(e,t)},e.useOptimistic=function(e,t){return w.H.useOptimistic(e,t)},e.useReducer=function(e,t,n){return w.H.useReducer(e,t,n)},e.useRef=function(e){return w.H.useRef(e)},e.useState=function(e){return w.H.useState(e)},e.useSyncExternalStore=function(e,t,n){return w.H.useSyncExternalStore(e,t,n)},e.useTransition=function(){return w.H.useTransition()},e.version=`19.2.4`})),a=t(((e,t)=>{t.exports=i()})),o=r(),s=e(a(),1);function c(e,t){let n=globalThis[l]=globalThis[l]||{};return n[e]=n[e]||t}var l=`_docpress`,u=`__docpress_dev_mode`;c(`utils/assert.ts`,{alreadyLogged:new Set}),p()&&(window.toggleDevMode=g,console.log([`[@brillout/docpress] DEV MODE`,m()?`enabled`:`disabled`,!h()&&`— run window.toggleDevMode() to toggle DEV MODE`].filter(Boolean).join(` `))),m()&&(window.onerror=e=>{window.alert(e),window.onerror=null});function d(e,t){if(e)return;let n=t!==void 0;n&&(console.log(t),typeof t==`object`&&(t=JSON.stringify(t)));let r=`[DocPress] Bug. Contact DocPress maintainer.`;throw n&&(r+=` Debug info: `+String(t)),Error(r)}function f(e,t){if(!e)throw Error(`[DocPress][Wrong Usage] `+t)}function p(){return typeof window<`u`}function m(){return p()&&(!!window.localStorage[u]||h())}function h(){return window?.location?.port!==``}function g(){if(h())throw Error(`On localhost DEV MODE is always on.`);let e=()=>window.localStorage[u];e()?delete window.localStorage[u]:window.localStorage[u]=`true`,console.log(`DEV MODE ${e()?`enabled`:`disabled`}`)}function _(e,t,{onlyOnce:n=!0,showStackTrace:r}={}){if(!e)throw Error(t)}var v=c(`usePageContext.ts`,{Ctx:s.createContext(void 0)});function y(){let e=(0,s.useContext)(v.Ctx);return d(e!==void 0),e}function b({pageContext:e,children:t}){let{Ctx:n}=v;return(0,o.jsx)(n.Provider,{value:e,children:t})}function x(){return typeof window<`u`}function S(e){e=e.toLowerCase(),e=C(e);let t=e.split(/[^a-z0-9\u4E00-\u9FA5]+/).filter(Boolean).join(`-`);return t===``?null:t}function C(e){return e.normalize(`NFD`).replace(/[\u0300-\u036f]/g,``)}function w(e){return d(e.includes(`#`),{urlWithHash:e}),e.split(`#`)[1].split(`-`).map((e,t)=>t===0?T(e):e).join(` `)}function T(e){return e[0].toUpperCase()+e.slice(1)}function E(e){if([`string`,`number`].includes(typeof e))return String(e);if(e instanceof Array)return e.map(E).join(``);if(typeof e==`object`&&e)return E(e.props.children);d(!1)}function D(e){let t=[],n;return e.split(``).forEach(e=>{e==="`"?n?.nodeType===`code`?(t.push(n),n=void 0):(n&&t.push(n),n={nodeType:`code`,content:``}):(n||={nodeType:`text`,content:``},n.content+=e)}),n&&t.push(n),s.createElement(s.Fragment,{},...t.map((e,t)=>s.createElement(e.nodeType===`code`?`code`:s.Fragment,{key:t},e.content)))}function O({navItem:e}){d([1,2,3,4].includes(e.level),e);let t=D(e.title),n=D(e.titleInNav),r=e.titleIcon&&(0,o.jsx)(`img`,{src:e.titleIcon,alt:``});if(e.level===1||e.level===4)d(e.url===void 0);else{let r=E(t);_(e.url,[`${E(n)} is missing a URL hash.`,`Add a URL hash with: \`## ${r}{#some-hash}\`.`].join(` `))}let i=n;e.level===1&&(i=(0,o.jsxs)(o.Fragment,{children:[r,i,(0,o.jsx)(A,{className:`collapsible-icon`,height:9,style:{color:`var(--dp-color-subtle)`}})]}));let a=e.url!==void 0&&e.url!==null&&e.url!==``,s={href:e.url??void 0,children:i,"aria-current":a&&e.isActive?`page`:void 0,className:[`nav-item`,`nav-item-level-`+e.level,a&&e.isActive&&`is-active`].filter(Boolean).join(` `)};return e.level===1&&(s.style={"--color-category":e.color}),e.level===2||e.level===3?(0,o.jsx)(`a`,{...s}):(0,o.jsx)(`span`,{...s})}function k(e,t){let n,r=e.map((e,r)=>{d([1,2,3,4].includes(e.level),e);let i=!1;return e.url===t&&(d(e.level===2,{currentUrl:t}),d(n===void 0),n=r,i=!0),{...e,isActive:i,isRelevant:!1}});if(n!==void 0){for(let e=n;e>=0;e--){let t=r[e];if(t.isRelevant=!0,t.level===1)break}for(let e=n;e<r.length;e++){let t=r[e];if(t.level===1)break;t.isRelevant=!0}}return r}function A(e){return(0,o.jsx)(`svg`,{viewBox:`0 0 512 292.52`,xmlns:`http://www.w3.org/2000/svg`,...e,children:(0,o.jsx)(`path`,{fill:`currentColor`,d:`M10.725 82.42L230.125 261.82c6.8 6.8 16.2 10.7 25.9 10.7s19.1-3.9 25.9-10.7l219.4-179.4c14.3-14.3 14.3-37.4 0-51.7s-37.4-14.3-51.7 0l-193.6 153.6-193.6-153.6c-14.3-14.3-37.4-14.3-51.7 0s-14.3 37.5 0 51.7z`})})}var j=1016,M=1061,N=1131,P=1160,F=1340,ee=`-${F}px 0 0 var(--dp-color-bg), ${F}px 0 0 var(--dp-color-bg)`,te=[`0 1px 0 var(--dp-color-border)`,ee,`-${F}px 1px 0 var(--dp-color-border)`,`${F}px 1px 0 var(--dp-color-border)`].join(`, `),ne=`/assets/static/github.DMhKVcme.svg`,I=c(`applyTheme.ts`,{});`${re.toString()}`;function re(e){let t;try{t=e??localStorage.getItem(`docpress:theme`)??`system`}catch(n){if(!(n instanceof DOMException))throw n;t=e??`system`}let n=t===`dark`||t!==`light`&&window.matchMedia(`(prefers-color-scheme: dark)`).matches;document.documentElement.classList.toggle(`dark`,n)}function ie(){let e=!document.documentElement.classList.contains(`dark`),t=window.matchMedia(`(prefers-color-scheme: dark)`).matches;ae(e===t?`system`:e?`dark`:`light`)}function ae(e){I.preferenceInMemory=e;try{e===`system`?localStorage.removeItem(`docpress:theme`):localStorage.setItem(`docpress:theme`,e),I.preferenceInMemory=void 0}catch(e){if(!(e instanceof DOMException))throw e}oe()}function oe(){let{classList:e}=document.documentElement;e.add(`dp-theme-switching`);let t=()=>requestAnimationFrame(()=>requestAnimationFrame(()=>e.remove(`dp-theme-switching`))),n=()=>re(I.preferenceInMemory),r=window.matchMedia(`(prefers-reduced-motion: reduce)`).matches;if(typeof document.startViewTransition!=`function`||r){n(),t();return}document.startViewTransition(n).finished.finally(t)}function se(){I.isListening||(I.isListening=!0,window.matchMedia(`(prefers-color-scheme: dark)`).addEventListener(`change`,oe),window.addEventListener(`storage`,e=>{(e.key===`docpress:theme`||e.key===null)&&oe()}))}function L(e){return(Array.isArray(e)?e:[e]).filter(Boolean).join(` `)}function ce({className:e}){return(0,o.jsxs)(`button`,{type:`button`,role:`switch`,"aria-checked":le(),className:L([`theme-toggle scale-on-press`,e]),onClick:ie,"aria-label":`Dark mode`,"data-label-position":`bottom-right`,children:[(0,o.jsxs)(`svg`,{...ue,className:`theme-toggle-light`,children:[(0,o.jsx)(`circle`,{cx:`12`,cy:`12`,r:`4`}),(0,o.jsx)(`path`,{d:`M12 2v2M12 20v2M4.93 4.93l1.41 1.41M17.66 17.66l1.41 1.41M2 12h2M20 12h2M6.34 17.66l-1.41 1.41M19.07 4.93l-1.41 1.41`})]}),(0,o.jsx)(`svg`,{...ue,className:`theme-toggle-dark`,children:(0,o.jsx)(`path`,{d:`M12 3a6 6 0 0 0 9 9 9 9 0 1 1-9-9Z`})})]})}function le(){let[e,t]=(0,s.useState)(void 0);return(0,s.useEffect)(()=>{let e=document.documentElement,n=()=>t(e.classList.contains(`dark`));n();let r=new MutationObserver(n);return r.observe(e,{attributes:!0,attributeFilter:[`class`]}),()=>r.disconnect()},[]),e}var ue={xmlns:`http://www.w3.org/2000/svg`,viewBox:`0 0 24 24`,width:18,height:18,fill:`none`,stroke:`currentColor`,strokeWidth:2,strokeLinecap:`round`,strokeLinejoin:`round`,"aria-hidden":!0};function de(e){let{github:t,discord:n,bluesky:r,linkedin:i,i18n:a,twitter:s,changelog:c,darkMode:l}=y().globalContext.config.docpress,{withThemeToggle:u=!0,atRightEdge:d,...f}=e;return(0,o.jsxs)(`div`,{...f,style:{display:`flex`,alignItems:`center`,...e.style},children:[(0,o.jsx)(R,{icon:ne,href:t,label:`GitHub`}),a&&(0,o.jsx)(R,{icon:`data:image/svg+xml,%3csvg%20xmlns='http://www.w3.org/2000/svg'%20aria-hidden='true'%20focusable='false'%20viewBox='0%200%2024%2024'%20class='option-icon'%20data-v-fe4c30c3=''%3e%3cpath%20d='M0%200h24v24H0z'%20fill='none'%3e%3c/path%3e%3cpath%20d='%20M12.87%2015.07l-2.54-2.51.03-.03c1.74-1.94%202.98-4.17%203.71-6.53H17V4h-7V2H8v2H1v1.99h11.17C11.5%207.92%2010.44%209.75%209%2011.35%208.07%2010.32%207.3%209.19%206.69%208h-2c.73%201.63%201.73%203.17%202.98%204.56l-5.09%205.02L4%2019l5-5%203.11%203.11.76-2.04zM18.5%2010h-2L12%2022h2l1.12-3h4.75L21%2022h2l-4.5-12zm-2.62%207l1.62-4.33L19.12%2017h-3.24z%20'%20class='css-c4d79v'%3e%3c/path%3e%3c/svg%3e`,href:`/languages`,label:`Languages`}),n&&(0,o.jsx)(R,{icon:`data:image/svg+xml,%3csvg%20width='71'%20height='55'%20viewBox='0%200%2071%2055'%20fill='none'%20xmlns='http://www.w3.org/2000/svg'%3e%3cg%20clip-path='url(%23clip0)'%3e%3cpath%20d='M60.1045%204.8978C55.5792%202.8214%2050.7265%201.2916%2045.6527%200.41542C45.5603%200.39851%2045.468%200.440769%2045.4204%200.525289C44.7963%201.6353%2044.105%203.0834%2043.6209%204.2216C38.1637%203.4046%2032.7345%203.4046%2027.3892%204.2216C26.905%203.0581%2026.1886%201.6353%2025.5617%200.525289C25.5141%200.443589%2025.4218%200.40133%2025.3294%200.41542C20.2584%201.2888%2015.4057%202.8186%2010.8776%204.8978C10.8384%204.9147%2010.8048%204.9429%2010.7825%204.9795C1.57795%2018.7309%20-0.943561%2032.1443%200.293408%2045.3914C0.299005%2045.4562%200.335386%2045.5182%200.385761%2045.5576C6.45866%2050.0174%2012.3413%2052.7249%2018.1147%2054.5195C18.2071%2054.5477%2018.305%2054.5139%2018.3638%2054.4378C19.7295%2052.5728%2020.9469%2050.6063%2021.9907%2048.5383C22.0523%2048.4172%2021.9935%2048.2735%2021.8676%2048.2256C19.9366%2047.4931%2018.0979%2046.6%2016.3292%2045.5858C16.1893%2045.5041%2016.1781%2045.304%2016.3068%2045.2082C16.679%2044.9293%2017.0513%2044.6391%2017.4067%2044.3461C17.471%2044.2926%2017.5606%2044.2813%2017.6362%2044.3151C29.2558%2049.6202%2041.8354%2049.6202%2053.3179%2044.3151C53.3935%2044.2785%2053.4831%2044.2898%2053.5502%2044.3433C53.9057%2044.6363%2054.2779%2044.9293%2054.6529%2045.2082C54.7816%2045.304%2054.7732%2045.5041%2054.6333%2045.5858C52.8646%2046.6197%2051.0259%2047.4931%2049.0921%2048.2228C48.9662%2048.2707%2048.9102%2048.4172%2048.9718%2048.5383C50.038%2050.6034%2051.2554%2052.5699%2052.5959%2054.435C52.6519%2054.5139%2052.7526%2054.5477%2052.845%2054.5195C58.6464%2052.7249%2064.529%2050.0174%2070.6019%2045.5576C70.6551%2045.5182%2070.6887%2045.459%2070.6943%2045.3942C72.1747%2030.0791%2068.2147%2016.7757%2060.1968%204.9823C60.1772%204.9429%2060.1437%204.9147%2060.1045%204.8978ZM23.7259%2037.3253C20.2276%2037.3253%2017.3451%2034.1136%2017.3451%2030.1693C17.3451%2026.225%2020.1717%2023.0133%2023.7259%2023.0133C27.308%2023.0133%2030.1626%2026.2532%2030.1066%2030.1693C30.1066%2034.1136%2027.28%2037.3253%2023.7259%2037.3253ZM47.3178%2037.3253C43.8196%2037.3253%2040.9371%2034.1136%2040.9371%2030.1693C40.9371%2026.225%2043.7636%2023.0133%2047.3178%2023.0133C50.9%2023.0133%2053.7545%2026.2532%2053.6986%2030.1693C53.6986%2034.1136%2050.9%2037.3253%2047.3178%2037.3253Z'%20fill='%235865F2'/%3e%3c/g%3e%3cdefs%3e%3cclipPath%20id='clip0'%3e%3crect%20width='71'%20height='55'%20fill='white'/%3e%3c/clipPath%3e%3c/defs%3e%3c/svg%3e`,href:n,label:`Discord`,brandColor:`#5865f2`}),s&&(0,o.jsx)(R,{icon:`data:image/svg+xml,%3csvg%20xmlns='http://www.w3.org/2000/svg'%20viewBox='0%200%2024%2024'%3e%3cpath%20d='M18.901%201.153h3.68l-8.04%209.19L24%2022.846h-7.406l-5.8-7.584-6.638%207.584H.474l8.6-9.83L0%201.154h7.594l5.243%206.932ZM17.61%2020.644h2.039L6.486%203.24H4.298Z'/%3e%3c/svg%3e`,href:`https://x.com/${s.slice(1)}`,label:`X`}),r&&(0,o.jsx)(R,{icon:`data:image/svg+xml,%3csvg%20xmlns='http://www.w3.org/2000/svg'%20viewBox='0%200%20360%20320'%3e%3cpath%20fill='%230085ff'%20d='M180%20142c-16.3-31.7-60.7-90.8-102-120C38.5-5.9%2023.4-1%2013.5%203.4%202.1%208.6%200%2026.2%200%2036.5c0%2010.4%205.7%2084.8%209.4%2097.2%2012.2%2041%2055.7%2055%2095.7%2050.5-58.7%208.6-110.8%2030-42.4%20106.1%2075.1%2077.9%20103-16.7%20117.3-64.6%2014.3%2048%2030.8%20139%20116%2064.6%2064-64.6%2017.6-97.5-41.1-106.1%2040%204.4%2083.5-9.5%2095.7-50.5%203.7-12.4%209.4-86.8%209.4-97.2%200-10.3-2-27.9-13.5-33C336.5-1%20321.5-6%20282%2022c-41.3%2029.2-85.7%2088.3-102%20120Z'/%3e%3c/svg%3e`,href:`https://bsky.app/profile/${r}`,label:`Bluesky`,brandColor:`#0085ff`}),i&&(0,o.jsx)(R,{icon:`data:image/svg+xml,%3csvg%20width='80.17'%20height='80.17'%20version='1.1'%20viewBox='0%200%2080.17%2080.17'%20xmlns='http://www.w3.org/2000/svg'%3e%3cdefs%3e%3cstyle%3e.cls-1{fill:%230a66c2;}%3c/style%3e%3c/defs%3e%3cpath%20class='cls-1'%20d='m68.32%2068.315h-11.88v-18.6c0-4.44-0.08-10.15-6.18-10.15s-7.14%204.83-7.14%209.83v18.92h-11.88v-38.25h11.41v5.23h0.16c1.59-3.01%205.47-6.18%2011.25-6.18%2012.04%200%2014.27%207.92%2014.27%2018.22v20.98zm-50.48-43.49c-3.81%200-6.89-3.09-6.89-6.9s3.08-6.89%206.89-6.89%206.89%203.09%206.89%206.89-3.09%206.9-6.89%206.9m5.94%2043.49h-11.89v-38.26h11.89zm50.46-68.31h-68.32c-3.27%200-5.92%202.59-5.92%205.78v68.6c0%203.19%202.65%205.78%205.92%205.78h68.32c3.27%200%205.93-2.59%205.93-5.78v-68.6c0-3.19-2.66-5.78-5.93-5.78'/%3e%3c/svg%3e`,href:`https://www.linkedin.com/company/${i}`,label:`LinkedIn`,brandColor:`#0a66c2`}),c!==!1&&(0,o.jsx)(fe,{atRightEdge:d}),l&&u&&(0,o.jsx)(ce,{className:`icon-button`})]})}function fe({atRightEdge:e}){let{version:t,github:n,changelog:r}=y().globalContext.config.docpress;return(0,o.jsxs)(`a`,{href:typeof r==`string`?r:`${n}/blob/main/CHANGELOG.md`,className:`version-badge scale-on-press`,"aria-label":`Changelog (v${t})`,"data-label-position":e?`bottom-right`:void 0,children:[`v`,t]})}function R({icon:e,href:t,label:n,brandColor:r}){return(0,o.jsx)(`a`,{className:`icon-button scale-on-press`,href:t,"aria-label":n,style:{"--icon":`url("${e}")`,"--icon-brand-color":r},children:(0,o.jsx)(`span`,{className:`icon-button-glyph`})})}function pe(){let e,t;return{promise:new Promise((n,r)=>{e=n,t=r}),resolve:e,reject:t}}var me=c(`onRenderClient.ts`,(()=>{let{promise:e,resolve:t}=pe();return{hydrationPromise:e,hydrationPromiseResolve:t}})());function he(){return me.hydrationPromise}function ge(){me.hydrationPromiseResolve(),window.__docpress_hydrationFinished=!0}var z=`menu-modal-show`,_e=c(`toggleMenuModal.ts`,{});async function B(e){if(H){e===void 0?(clearTimeout(H?.timeoutAction),H=void 0):H.idToOpen=e;return}let t=window.innerWidth>document.documentElement.clientWidth,{classList:n}=document.documentElement;if(n.contains(`menu-modal-display-only-one`)?n.remove(`menu-modal-display-only-one`):n.contains(z)||Ee(),G()&&t&&(document.documentElement.style.scrollbarGutter=`stable`),n.add(z),we(),G()&&xe(),e!==void 0){Le(e),!G()&&document.documentElement.dataset.input===`keyboard`&&be(e);let t=U();if(t===e)return;t!==null&&n.remove(`menu-modal-show-${t}`),n.add(`menu-modal-show-${e}`),we(),await he(),ve(e)}}function ve(e){_e.heightObserver??=new ResizeObserver(([e])=>{let t=document.getElementById(`menu-navigation-container`);!t||!e||t.style.setProperty(`--menu-height`,window.getComputedStyle(e.target).height)}),_e.heightObserver.disconnect();let t=document.getElementById(`menu-navigation-${e}`);t&&_e.heightObserver.observe(t)}function V(){clearTimeout(H?.timeoutAction),H=void 0;let{classList:e}=document.documentElement;e.contains(z)&&(Ee(),e.remove(z),we(),Se())}function ye(){let e=document.querySelector(`.menu-toggle-${U()}`),t=document.getElementById(`menu-modal-wrapper`);d(t);let n=t.contains(document.activeElement);V(),n&&e?.focus()}function be(e){requestAnimationFrame(()=>{if(!document.documentElement.classList.contains(z)||U()!==e)return;let t=document.getElementById(`menu-navigation-${e}`);if(t){if(!t.checkVisibility({visibilityProperty:!0})){be(e);return}(Array.from(t.querySelectorAll(`a[href]`)).find(e=>e.checkVisibility({visibilityProperty:!0}))??Array.from(t.querySelectorAll(`button`)).find(e=>e.checkVisibility({visibilityProperty:!0})))?.focus()}})}function xe(){let e=document.getElementById(`menu-modal-wrapper`);d(e);let t=e.parentElement?.getBoundingClientRect().top??0;e.style.top=t<0?`${-t}px`:``,e.setAttribute(`role`,`dialog`),e.setAttribute(`aria-modal`,`true`),e.setAttribute(`aria-label`,`Menu`),e.addEventListener(`keydown`,Ce);let n=e.querySelector(`.menu-modal-close`);d(n),getComputedStyle(n).visibility,n.focus({preventScroll:!0})}function Se(){let e=document.getElementById(`menu-modal-wrapper`);d(e),e.style.top=``,document.documentElement.style.scrollbarGutter=``,e.removeAttribute(`role`),e.removeAttribute(`aria-modal`),e.removeAttribute(`aria-label`),e.removeEventListener(`keydown`,Ce)}function Ce(e){if(e.key!==`Tab`||!(e.currentTarget instanceof HTMLElement))return;let t=e.currentTarget,n=Array.from(t.querySelectorAll(`a[href], button`)).filter(e=>e.checkVisibility({visibilityProperty:!0})),r=n[0],i=n[n.length-1];!r||!i||(e.shiftKey&&document.activeElement===r?(e.preventDefault(),i.focus()):!e.shiftKey&&document.activeElement===i&&(e.preventDefault(),r.focus()))}function we(){let e=document.documentElement.classList.contains(z),t=U();document.querySelectorAll(`.menu-toggle`).forEach(n=>{let r=n.classList.contains(`menu-toggle-${t}`);n.setAttribute(`aria-expanded`,String(e&&r))})}var Te;function Ee(){let{classList:e}=document.documentElement;e.add(`menu-modal-display-only-one`),clearTimeout(Te),Te=setTimeout(()=>{e.remove(`menu-modal-display-only-one`)},430)}var H;function De(){if(!H)return;let{idCurrent:e,idToOpen:t}=H;H=void 0,t!==e&&(t===void 0?V():B(t))}function Oe(e){W()||!document.documentElement.classList.contains(z)||(clearTimeout(H?.timeoutAction),H={idCurrent:e,idToOpen:void 0,timeoutAction:setTimeout(De,100)})}function U(){let{classList:e}=document.documentElement,t=Array.from(e).find(e=>e.startsWith(`menu-modal-show-`));return t?parseInt(t.slice(16),10):null}function ke(){window.addEventListener(`scroll`,V,{passive:!0}),window.matchMedia(`(width <= ${j}px)`).addEventListener(`change`,V),document.addEventListener(`focusin`,e=>{e.target instanceof Element&&!e.target.closest(`.nav-head, #menu-modal-wrapper`)&&V()})}function Ae(e){let{classList:t}=document.documentElement;t.contains(z)&&t.contains(`menu-modal-show-${e}`)?V():(B(e),G()&&je())}function je(){let e=document.querySelector(`#menu-modal-wrapper .navigation-content`);d(e);let t=window.location.pathname,n=e.querySelector(`a[href="${t}"]`);if(!n)return;let r=n.closest(`.collapsible`);if(d(r),r.classList.contains(`collapsible-collapsed`))return;let i=document.getElementById(`menu-modal-scroll-container`);d(i);let a=n.getBoundingClientRect();i.scrollTop+=a.top-i.getBoundingClientRect().top-(i.clientHeight-a.height)/2}function Me(){if(W())return;let e=U();if(e===null){V();return}Oe(e)}function Ne(){W()||B()}var Pe;function Fe(){Pe=setTimeout(()=>{Pe=void 0},1e3)}function Ie(e){W()||B(e)}function W(){return Pe||G()}function G(){return window.matchMedia(`(width <= ${j}px)`).matches}function Le(e){let t=document.querySelector(`.menu-toggle-${e}`),n=document.getElementById(`menu-modal-wrapper`),r=n?.offsetParent;if(!t||!n||!r)return;let i=t.getBoundingClientRect(),a=i.left+i.width/2-r.getBoundingClientRect().left;n.style.setProperty(`--menu-anchor`,`${a}px`)}function K(e,...t){let n=e.map((n,r)=>{let i=n;return r!==e.length-1&&(i+=t[r]),i}).join(``);return n=n.replace(/\s+/g,` `).replace(/\s*([{}:;])\s*/g,`$1`).trim(),n}function Re(){return document.documentElement.scrollWidth}function ze({head:e,children:t,disabled:n=!1,collapsedInit:r,marginBottomOnExpand:i}){let[a,c]=(0,s.useState)(r),l=(0,s.useId)(),[u,d]=(0,s.useState)(!1),f=(0,s.useRef)(null),p=()=>{d(!0);let e=f.current;!a&&e&&(e.style.height=`${e.scrollHeight}px`,e.offsetHeight),c(e=>!e)},m=()=>{d(!1)},h=n?!0:!a,g=Be({showContent:h,isAnimating:u,scrollHeight:f.current?.scrollHeight??0,marginBottomOnExpand:i});return(0,o.jsxs)(`div`,{className:L([`collapsible`,!n&&(h?`collapsible-expanded`:`collapsible-collapsed`)]),children:[n?e:(0,o.jsx)(`button`,{type:`button`,className:`collapsible-head scale-on-press-subtle`,"aria-expanded":h,"aria-controls":l,onClick:p,children:e}),(0,o.jsx)(`div`,{id:l,ref:f,onTransitionEnd:m,style:g,children:t})]})}function Be({showContent:e,isAnimating:t,scrollHeight:n,marginBottomOnExpand:r}){return{height:e?t?n:`auto`:0,overflow:!e||t?`hidden`:void 0,visibility:!e&&!t?`hidden`:void 0,marginBottom:e?r:void 0}}function q({children:e}){return(0,o.jsx)(`style`,{dangerouslySetInnerHTML:{__html:e}})}var Ve=15,He=240,Ue=40,We=e=>e*He+(e-1)*Ue+56;function Ge(e){let t=y(),n=k(e.navItems,t.urlPathname),[r,i]=(0,s.useState)(),a=()=>i(Re());(0,s.useEffect)(()=>{a();let e,t=()=>{clearTimeout(e),e=setTimeout(a,150)};return window.addEventListener(`resize`,t,{passive:!0}),()=>{window.removeEventListener(`resize`,t),clearTimeout(e)}},[]);let c=Ye(n,r&&Math.min(r,1340)),l=Math.max(...c.map(e=>e.columns.length),1),u=l*390;return(0,o.jsxs)(o.Fragment,{children:[(0,o.jsx)(q,{children:d()}),(0,o.jsx)(`div`,{id:`menu-navigation-container`,className:`navigation-content`,children:c.map((e,t)=>(0,o.jsx)(Ke,{columnLayout:e,index:t,maxColumns:l},t))})]});function d(){return K`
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
@media (width <= ${j}px) {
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
@media (width > ${j}px) {
  .menu-navigation-content {
    position: absolute;
    width: 100%;
  }
  ${``}
  ${c.map((e,t)=>K`
  html.menu-modal-show-${t} #menu-modal-wrapper {
    --menu-width: min(${We(e.columns.length)}px, 100% - 32px);
  }`).join(``)}
  .menu-columns {
    gap: ${Ue}px;
  }
  .menu-column {
    flex: 0 1 ${He}px;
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
 ${c.map((e,t)=>{let n=t===0,r=t===c.length-1;return K`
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
`}}function Ke({columnLayout:e,index:t,maxColumns:n}){return(0,o.jsx)(`div`,{id:`menu-navigation-${t}`,className:`menu-navigation-content`,children:e.isFullWidthCategory?(0,o.jsx)(`div`,{className:`columns-wrapper`,children:(0,o.jsx)(ze,{head:(0,o.jsx)(O,{navItem:e.navItemLevel1}),disabled:n>1,collapsedInit:!e.navItemLevel1.isRelevant,marginBottomOnExpand:Ve,children:(0,o.jsxs)(`div`,{className:`menu-columns collapsible`,children:[e.columns.map((e,t)=>(0,o.jsx)(`div`,{className:`menu-column`,children:e.navItems.map((e,t)=>(0,o.jsx)(O,{navItem:e},t))},t)),(0,o.jsx)(Je,{navItemLevel1:e.navItemLevel1})]})})}):(0,o.jsx)(`div`,{className:`columns-wrapper`,children:(0,o.jsx)(`div`,{className:`menu-columns`,children:e.columns.map((e,t)=>(0,o.jsx)(qe,{categories:e.categories,maxColumns:n},t))})})})}function qe({categories:e,maxColumns:t}){return(0,o.jsx)(`div`,{className:`menu-column`,children:e.map((e,n)=>(0,o.jsxs)(ze,{head:(0,o.jsx)(O,{navItem:e.navItemLevel1}),disabled:t>1,collapsedInit:!e.navItemLevel1.isRelevant,marginBottomOnExpand:Ve,children:[e.navItems.map((e,t)=>(0,o.jsx)(O,{navItem:e},t)),(0,o.jsx)(Je,{navItemLevel1:e.navItemLevel1})]},n))})}function Je({navItemLevel1:e}){return d(e.level===1),(0,o.jsx)(`div`,{className:`category-border`,style:{background:e.color}})}function Ye(e,t=0){let n=Qe(e),r=Math.floor(t/300)||1;return n.map(({columnEntries:e,isFullWidthCategory:t})=>{let n=Xe(e,Math.min(r,e.length));if(t){let r,i=[];return e.forEach((e,t)=>{let a=Ze(e,n);d(a>=0),i[a]??={navItems:[]};let{navItems:o}=e;t===0&&(r=o[0],o=o.slice(1)),i[a].navItems.push(...o)}),{columns:i,navItemLevel1:r,isFullWidthCategory:t}}else{let r=[];return e.forEach(e=>{let t=Ze(e,n);d(t>=0),r[t]??={categories:[]};let i=e.navItems[0],a=e.navItems.slice(1);r[t].categories.push({navItemLevel1:i,navItems:a})}),{columns:r,isFullWidthCategory:t}}})}function Xe(e,t){let n={1:43,4:40,2:31,3:0},r=e=>e.navItems.reduce((e,t)=>e+(n[t.level]??0),0),i=t=>{let n=[];return e.forEach(e=>{let i=Ze(e,t),a=n[i];n[i]=a===void 0?r(e):a+26+r(e)}),Math.max(0,...n.map(e=>e??0))},a=Array.from({length:t},(e,t)=>i(t+1)),o=Math.min(...a);return a.findIndex(e=>e<=o)+1}function Ze(e,t){return t===1?0:e.columnMap[t]}function Qe(e){let t=[],n=[],r,i;return e.forEach(e=>{if(e.level===1){i&&d(e.menuModalFullWidth);let r=!!i;e.menuModalFullWidth?(i=!0,t.push({columnEntries:n,isFullWidthCategory:r}),n=[]):i=!1}d(i!==void 0),e.isPotentialColumn?(d(e.level===1||e.level===4),r={navItems:[e],columnMap:e.isPotentialColumn},n.push(r)):(d(e.level!==1),r.navItems.push(e))}),d(i!==void 0),t.push({columnEntries:n,isFullWidthCategory:i}),t}function $e(e,t,n=!1){let r=t.startsWith(`/`)?t:`/${t}`,i=`${e}/${r.endsWith(`/`)&&!n?`tree`:`blob`}/main${r}`;return n?`${i}?plain=1`:i}function et({className:e,children:t}){let{github:n}=y().globalContext.config.docpress;return(0,o.jsxs)(`a`,{href:$e(n,tt(),!0),className:L([`edit-link`,e]),children:[(0,o.jsx)(`svg`,{viewBox:`0 0 24 24`,width:`14`,height:`14`,fill:`none`,stroke:`currentColor`,strokeWidth:`2`,strokeLinecap:`round`,strokeLinejoin:`round`,"aria-hidden":`true`,children:(0,o.jsx)(`path`,{d:`M12 20h9M16.5 3.5a2.1 2.1 0 0 1 3 3L7 19l-4 1 1-4Z`})}),t]})}function tt(){let e=y(),t=e.globalContext.config.docpress.docsDir??`docs`,n=e.configEntries.Page?.[0]?.configDefinedByFile;return d(n!==void 0&&n!==``),`/${t}${n}`}function nt(){let e=y();return(0,o.jsxs)(o.Fragment,{children:[(0,o.jsx)(q,{children:rt()}),(0,o.jsxs)(`div`,{id:`menu-modal-wrapper`,className:`link-hover-animation`,onMouseOver:Ne,onMouseLeave:Me,children:[(0,o.jsx)(it,{className:`show-only-on-mobile`}),(0,o.jsxs)(`div`,{id:`menu-modal-scroll-container`,className:`scroll-fade`,style:{overflowX:`hidden`,overflowY:`auto`,container:`container-viewport / inline-size`},children:[(0,o.jsx)(Ge,{navItems:e.resolved.navItemsAll}),(0,o.jsxs)(`div`,{className:`show-only-on-mobile`,children:[(0,o.jsx)(de,{style:{height:50,marginTop:10,justifyContent:`center`},withThemeToggle:!1}),(0,o.jsx)(`div`,{style:{display:`flex`,justifyContent:`center`},children:(0,o.jsx)(et,{className:`menu-edit-link`,children:`Edit this page`})})]})]})]})]})}function rt(){return K`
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

@media (width > ${j}px) {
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
@media (width <= ${j}px) {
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
@container container-viewport (width >= ${M}px) {
  #menu-modal-wrapper .nav-item-level-3 {
    display: none;
  }
}
`}function it({className:e}){return(0,o.jsx)(`button`,{type:`button`,className:`menu-modal-close scale-on-press ${e}`,onClick:ye,"aria-label":`Close menu`,"data-label-position":`bottom-right`,children:(0,o.jsx)(`svg`,{viewBox:`0 0 24 24`,width:`20`,height:`20`,fill:`none`,stroke:`currentColor`,strokeWidth:`2`,strokeLinecap:`round`,"aria-hidden":`true`,children:(0,o.jsx)(`path`,{d:`M18 6 6 18M6 6l12 12`})})})}var at=`autoScrollNav();${ot.toString()}`;function ot(e=!1){let t=document.querySelector(`#nav-left .navigation-content`),n=t?.querySelector(`a[href="${window.location.pathname}"]`),r=t?.closest(`#navigation-container`);if(!n||!r)return;let i=n.getBoundingClientRect(),a=r.getBoundingClientRect(),o=e?0:20;if(i.top>=a.top+o&&i.bottom<=a.bottom-o)return;let s=e&&i.bottom>a.top&&i.top<a.bottom,c=i.bottom-(a.bottom-20),l=c>0?c:-(a.top+20-i.top),u=i.top-a.top-(r.clientHeight-i.height)/2;r.scrollTop+=s?l:u}function st(e,t,n){let r=(0,s.useCallback)(t=>{let n=n=>{n.key===e&&t()};return window.addEventListener(`storage`,n),()=>window.removeEventListener(`storage`,n)},[e]),i=(0,s.useCallback)(()=>localStorage.getItem(e)||t,[e,t]);return[(0,s.useSyncExternalStore)(r,i,()=>n||t),t=>{localStorage.setItem(e,t),window.dispatchEvent(new StorageEvent(`storage`,{key:e}))}]}var ct=`docpress`;function J(e,t){return st(`${ct}:choice:${e}`,t)}var lt=`initializeChoiceGroup();${ut.toString()};`;function ut(){let e=[...document.querySelectorAll(`select[data-choice-group]`),...document.querySelectorAll(`div[data-choice-group]`)];for(let t of e){let e=t.getAttribute(`data-choice-group`);if(!e)continue;let n=`docpress:choice:${e}`,r=localStorage.getItem(n);if(r)switch(t.tagName){case`SELECT`:let e=t,i=[...e.options].find(e=>e.value===r);i?i.hasAttribute(`data-absent`)||(e.value=r):localStorage.removeItem(n);break;case`DIV`:let a=t.querySelector(`input[type="radio"][value="${r}"]`);a&&(a.checked=!0);break;default:break}}}function dt(){mt()||pt()}function ft(){mt()&&pt()}function pt(){window.dispatchEvent(new KeyboardEvent(`keydown`,{key:`k`,ctrlKey:!0}))}function mt(){let e=!document.body.classList.contains(`DocSearch--active`),t=document.getElementsByClassName(`DocSearch-Modal`).length===0;return d(e===t),e||t}function ht(){let e=null;document.addEventListener(`focusin`,t=>{t.target instanceof HTMLElement&&(t.target.closest(`.DocSearch-Container`)||(e=t.target))});let t=!1;new MutationObserver(()=>{let n=document.body.classList.contains(`DocSearch--active`);if(t&&!n){let{activeElement:t}=document;if((!t||t===document.body)&&e){let t=!!e.closest(`#menu-modal-wrapper`);!(t&&!document.documentElement.classList.contains(`menu-modal-show`))&&e.isConnected&&e.checkVisibility({visibilityProperty:!0})?e.focus({preventScroll:!0}):t&&Array.from(document.querySelectorAll(`.nav-head-menu-toggle, .menu-toggle`)).find(e=>e.checkVisibility({visibilityProperty:!0}))?.focus({preventScroll:!0})}}t=n}).observe(document.body,{attributes:!0,attributeFilter:[`class`]})}function gt({label:e=`Search`,...t}){return(0,o.jsx)(`a`,{...t,className:L([`search-link`,t.className]),onClick:e=>{e.preventDefault(),ft()},role:`button`,tabIndex:0,"aria-label":e,"aria-keyshortcuts":`Control+K Meta+K`,onKeyDown:e=>{e.key!==`Enter`&&e.key!==` `||(e.preventDefault(),ft())},children:(0,o.jsxs)(`span`,{className:`search-box`,children:[(0,o.jsx)(vt,{}),(0,o.jsx)(`span`,{className:`search-box-text`,children:e}),(0,o.jsx)(_t,{})]})})}function _t(){return(0,o.jsxs)(`kbd`,{className:`search-box-kbd`,children:[(0,o.jsx)(`span`,{className:`search-box-kbd-other`,children:`Ctrl K`}),(0,o.jsx)(`span`,{className:`search-box-kbd-apple`,children:`⌘K`})]})}function vt(){return(0,o.jsxs)(`svg`,{xmlns:`http://www.w3.org/2000/svg`,viewBox:`0 0 24 24`,width:`16`,height:`16`,fill:`none`,stroke:`currentColor`,strokeWidth:`2`,strokeLinecap:`round`,"aria-hidden":`true`,children:[(0,o.jsx)(`circle`,{cx:`11`,cy:`11`,r:`7`}),(0,o.jsx)(`path`,{d:`m20 20-3.5-3.5`})]})}var yt=`/assets/static/books.LeCPY7ME.svg`;function bt(){let[e,t]=(0,s.useState)(`idle`),n=(0,s.useRef)(void 0);return(0,s.useEffect)(()=>()=>clearTimeout(n.current),[]),{status:e,copy:async e=>{try{await navigator.clipboard.writeText(e),t(`copied`)}catch(e){console.error(e),t(`failed`)}clearTimeout(n.current),n.current=setTimeout(()=>t(`idle`),2e3)}}}function xt({status:e}){return(0,o.jsx)(`span`,{className:`sr-only`,"aria-live":`polite`,children:e===`copied`?`Copied`:e===`failed`?`Copy failed`:``})}function St({status:e}){return(0,o.jsx)(`svg`,{"data-status":e,viewBox:`0 0 24 24`,fill:`none`,stroke:e===`copied`?`var(--dp-color-success)`:e===`failed`?`var(--dp-color-danger)`:`currentColor`,strokeWidth:e===`copied`?3:2,strokeLinecap:`round`,strokeLinejoin:`round`,"aria-hidden":`true`,children:e===`copied`?(0,o.jsx)(`path`,{d:`M20 6 9 17l-5-5`}):e===`failed`?(0,o.jsx)(`path`,{d:`M18 6 6 18M6 6l12 12`}):(0,o.jsxs)(o.Fragment,{children:[(0,o.jsx)(`rect`,{x:`9`,y:`9`,width:`13`,height:`13`,rx:`2`}),(0,o.jsx)(`path`,{d:`M5 15H4a2 2 0 0 1-2-2V4a2 2 0 0 1 2-2h9a2 2 0 0 1 2 2v1`})]})},e)}var Ct=[`diff-entire-file`,`diff-entire-file-removed`].join(` `),wt=[`diff-entire-file`,`diff-entire-file-added`].join(` `);function Tt({children:e}){return(0,o.jsxs)(`div`,{className:wt,children:[` `,e,` `]})}function Et({children:e,...t}){let{className:n,...r}=t,i=t[`data-language`],a=i!==void 0&&i!==``?At(i):null,{isLandingPage:s}=y().resolved;return(0,o.jsxs)(`pre`,{className:L([n,t[`file-added`]&&wt,t[`file-removed`]&&Ct]),...r,children:[a!==null&&!s&&(0,o.jsx)(`div`,{className:`code-block-header`,children:(0,o.jsx)(`span`,{className:`code-block-language`,children:a})}),e,!t[`hide-menu`]&&(0,o.jsx)(Dt,{})]})}function Dt(){let{status:e,copy:t}=bt();return(0,o.jsxs)(o.Fragment,{children:[(0,o.jsx)(`button`,{className:`copy-button scale-on-press`,"aria-label":e===`idle`?`Copy to clipboard`:e===`copied`?`Copied`:`Failed`,"data-label-position":`top-left`,type:`button`,onClick:e=>{t(jt(e.currentTarget.parentElement?.querySelector(`code`)?.textContent??``))},children:(0,o.jsx)(St,{status:e})}),(0,o.jsx)(xt,{status:e})]})}var Ot={js:`JavaScript`,javascript:`JavaScript`,jsx:`JSX`,ts:`TypeScript`,typescript:`TypeScript`,tsx:`TSX`,vue:`Vue`,svelte:`Svelte`,json:`JSON`,jsonc:`JSON`,html:`HTML`,css:`CSS`,md:`Markdown`,mdx:`MDX`,toml:`TOML`,sh:`Shell`,shell:`Shell`,bash:`Shell`,zsh:`Shell`,diff:`Diff`,sql:`SQL`,graphql:`GraphQL`,dockerfile:`Dockerfile`};function kt(e){return e===`plaintext`||e===`text`||e===`txt`}function At(e){return kt(e)||e===`yaml`||e===`yml`?null:Ot[e]??e}function jt(e){return e.split(`
`).map(e=>e.trimEnd()).join(`
`)}var Mt=/^H[1-6]$/,Nt=/\s+$/,Pt=/\n$/;function Ft(){let e=document.querySelector(`.page-content`);d(e);let t=e.querySelector(`.page-header h1`),n=t?t.textContent.trim():void 0;return`${[n!==void 0&&n!==``?`# ${n}`:void 0,`Source: ${window.location.origin}${window.location.pathname}`,X(e)].filter(e=>e!==void 0&&e!==``).join(`

`)}\n`}var It=new Set(`ADDRESS.ARTICLE.ASIDE.BLOCKQUOTE.DETAILS.DIV.DL.FIELDSET.FIGCAPTION.FIGURE.FOOTER.H1.H2.H3.H4.H5.H6.HEADER.HR.LI.MAIN.NAV.OL.P.PRE.SECTION.SUMMARY.TABLE.UL`.split(`.`)),Lt=new Set([`BUTTON`,`INPUT`,`NOSCRIPT`,`SCRIPT`,`SELECT`,`STYLE`,`SVG`,`TEMPLATE`,`TEXTAREA`]),Rt=[`.page-header`,`.page-footer`,`.code-block-header`,`.choice-group__selects`,`.search-link`,`[role="radiogroup"]`,`[role="tablist"]`,`.sr-only`,`[aria-hidden="true"]`].join(`, `);function Y(e){if(Lt.has(e.tagName.toUpperCase())||e.matches(Rt))return!0;let{display:t}=getComputedStyle(e);return t===`contents`?!1:e.parentElement?.closest(`details:not([open])`)?t===`none`:!e.checkVisibility()}function X(e){let t=[],n=``,r=()=>{t.push(n.replace(/[ \t]+\n/g,`
`).trim()),n=``};return e.childNodes.forEach(e=>{if(e.nodeType===Node.TEXT_NODE){n+=tn(e.textContent??``);return}if(!(!(e instanceof Element)||Y(e))){if(It.has(e.tagName.toUpperCase())){r(),t.push(zt(e));return}if(Kt(e)){r(),n=qt(e),r();return}n+=qt(e)}}),r(),t.filter(Boolean).join(`

`)}function zt(e){let t=e.tagName.toUpperCase();if(Mt.test(t))return`${`#`.repeat(Number(t[1]))} ${Gt(e).trim().replace(/\s*\n\s*/g,` `)}`;if(t===`P`||t===`SUMMARY`){let n=Gt(e).trim();return n!==``&&t===`SUMMARY`?`**${n}**`:n}return t===`UL`||t===`OL`?Bt(e):t===`PRE`?Vt(e):t===`BLOCKQUOTE`?Ut(e):t===`TABLE`&&e instanceof HTMLTableElement?Wt(e):t===`HR`?`---`:X(e)}function Bt(e){let t=e.tagName.toUpperCase()===`OL`,n=Number(e.getAttribute(`start`)??1),r=[];return Array.from(e.children).forEach(e=>{if(e.tagName.toUpperCase()!==`LI`||Y(e))return;let i=t?`${n++}. `:`- `,a=X(e).split(`
`).map((e,t)=>t===0||e===``?e:`${` `.repeat(i.length)}${e}`).join(`
`);r.push(`${i}${a}`)}),r.join(`
`)}function Vt(e){let t=e.querySelector(`code`)??e,n=e.getAttribute(`data-language`)??t.getAttribute(`data-language`)??``;kt(n)&&(n=``);let r=Array.from(t.querySelectorAll(`[data-line]`)),i=r.length>0?r.map(e=>e.textContent.replace(Nt,``)):t.textContent.replace(Pt,``).split(`
`),a=e.closest(`.diff-entire-file-added`)?`+`:e.closest(`.diff-entire-file-removed`)?`-`:null,o=r.map(e=>e.classList.contains(`add`)?`+`:e.classList.contains(`remove`)?`-`:null);(a!==null||o.some(e=>e!==null))&&(n=`diff`,i=i.map((e,t)=>`${a??o[t]??` `} ${e}`.replace(Nt,``)));let s=i.join(`
`),c="`".repeat(Math.max(3,nn(s,"`")+1));return`${c}${n}\n${s}\n${c}`}var Ht={"callout-warning":`WARNING`,"callout-danger":`CAUTION`};function Ut(e){let t=Object.entries(Ht).find(([t])=>e.classList.contains(t))?.[1],n=X(e);return n===``?``:(t===void 0?n:`[!${t}]\n${n}`).split(`
`).map(e=>e===``?`>`:`> ${e}`).join(`
`)}function Wt(e){let t=Array.from(e.rows).filter(e=>!Y(e));if(t.length===0)return``;let n=t.map(e=>Array.from(e.children).filter(e=>!Y(e)).map(e=>Gt(e).trim().replace(/\|/g,`\\|`).replace(/\n+/g,` `))),r=Math.max(...n.map(e=>e.length)),i=e=>`| ${Array.from({length:r},(t,n)=>e[n]??``).join(` | `)} |`,[a,...o]=n;if(!a)return``;let s=Array.from({length:r},()=>`---`);return[i(a),i(s),...o.map(i)].join(`
`)}function Gt(e){let t=``;return e.childNodes.forEach(e=>{e.nodeType===Node.TEXT_NODE?t+=tn(e.textContent??``):e instanceof Element&&!Y(e)&&(t+=Kt(e)?`\n${qt(e)}\n`:qt(e))}),t}function Kt(e){let{display:t}=getComputedStyle(e);return!t.startsWith(`inline`)&&t!==`contents`}function qt(e){let t=e.tagName.toUpperCase();if(t===`BR`)return`
`;if(t===`CODE`)return Yt(e);if(t===`IMG`)return Xt(e);let n=Gt(e);if(t===`A`)return Zt(e,n);if(n.trim()===``)return n;let r=Jt[t];return r===void 0?n:$t(n,r)}var Jt={STRONG:`**`,B:`**`,EM:`*`,I:`*`,DEL:`~~`,S:`~~`};function Yt(e){let t=e.textContent,n="`".repeat(nn(t,"`")+1);return n.length>1?`${n} ${t} ${n}`:`${n}${t}${n}`}function Xt(e){let t=e.getAttribute(`src`),n=e.getAttribute(`alt`)??``,r=e.getBoundingClientRect(),i=n===``&&r.width<=40&&r.height<=40;return t===null||t===``||i?``:`![${n}](${en(t)})`}function Zt(e,t){let n=e.getAttribute(`href`);if(n===null||n===``)return t;let r=en(n),[i=r,...a]=t.split(`
`).map(e=>e.trim()).filter(e=>e!==``);return`[${i}](${r})${a.length>0?`: ${a.join(` `)}`:``}`}var Qt=/^(\s*)([\s\S]*?)(\s*)$/;function $t(e,t){let n=Qt.exec(e);return n?`${n[1]}${t}${n[2]}${t}${n[3]}`:`${t}${e}${t}`}function en(e){return URL.canParse(e,window.location.href)?new URL(e,window.location.href).href:e}function tn(e){return e.replace(/\s+/g,` `)}function nn(e,t){let n=0,r=0;for(let i of e)r=i===t?r+1:0,n=Math.max(n,r);return n}function rn({title:e}){let t=y(),{breadcrumb:n}=t.resolved;return(0,o.jsxs)(`header`,{className:`page-header`,children:[n.length>0&&(0,o.jsx)(`nav`,{className:`page-breadcrumb`,"aria-label":`Breadcrumb`,children:n.map((e,t)=>(0,o.jsx)(`span`,{children:D(e)},t))}),(0,o.jsxs)(`div`,{className:`page-title-row`,children:[(0,o.jsx)(`h1`,{children:e}),(0,o.jsx)(an,{},t.urlPathname)]})]})}function an(){let{status:e,copy:t}=bt();return(0,o.jsxs)(o.Fragment,{children:[(0,o.jsxs)(`button`,{type:`button`,className:`copy-page-button scale-on-press`,onClick:()=>{t(Ft())},children:[(0,o.jsx)(St,{status:e}),(0,o.jsx)(`span`,{className:`copy-page-label`,children:`Copy page`})]}),(0,o.jsx)(xt,{status:e})]})}function on(){let{pagePrev:e,pageNext:t}=y().resolved;return(0,o.jsxs)(`footer`,{className:`page-footer`,children:[(e!==null||t!==null)&&(0,o.jsxs)(`nav`,{className:`page-pagination`,"aria-label":`Pagination`,children:[e?(0,o.jsxs)(`a`,{href:e.url,rel:`prev`,className:`page-pagination-link scale-on-press-subtle`,children:[(0,o.jsx)(`span`,{className:`page-pagination-label`,children:`Previous`}),(0,o.jsx)(`span`,{className:`page-pagination-title`,children:D(e.title)})]}):(0,o.jsx)(`span`,{}),t&&(0,o.jsxs)(`a`,{href:t.url,rel:`next`,className:`page-pagination-link page-pagination-next scale-on-press-subtle`,children:[(0,o.jsx)(`span`,{className:`page-pagination-label`,children:`Next`}),(0,o.jsx)(`span`,{className:`page-pagination-title`,children:D(t.title)})]})]}),(0,o.jsx)(et,{className:`page-edit-link`,children:`Edit this page`})]})}function sn(){let e=y(),{tocItems:t}=e.resolved,{tocProgress:n}=e.globalContext.config.docpress,r=ln(t,!!n);return t.length===0?(0,o.jsx)(`div`,{id:`toc-rail`}):(0,o.jsx)(`div`,{id:`toc-rail`,children:(0,o.jsxs)(`nav`,{className:L([`toc-rail-sticky`,`scroll-fade`,n&&`toc-progress`]),"aria-labelledby":`toc-rail-title`,children:[(0,o.jsx)(`div`,{id:`toc-rail-title`,className:`toc-rail-title`,children:`On this page`}),(0,o.jsxs)(`div`,{className:`toc-list`,children:[(0,o.jsx)(`ul`,{children:t.map((e,t)=>(0,o.jsx)(`li`,{children:(0,o.jsx)(`a`,{href:`#${e.id}`,className:L([`toc-item`,`toc-item-level-${e.level}`,t===r&&`toc-item-active`]),"aria-current":t===r?`location`:void 0,children:D(e.title)})},t))}),(0,o.jsx)(`div`,{className:`toc-thumb`,"aria-hidden":`true`})]}),(0,o.jsx)(cn,{withProgress:!!n})]})})}function cn({withProgress:e}){return(0,o.jsxs)(`button`,{type:`button`,className:`toc-back-to-top`,onClick:()=>{let e=window.matchMedia(`(prefers-reduced-motion: reduce)`).matches;window.dispatchEvent(new Event(`dp:scroll-to-top`)),window.scrollTo({top:0,behavior:e?`auto`:`smooth`})},children:[e?(0,o.jsxs)(`svg`,{className:`toc-progress-ring`,viewBox:`0 0 16 16`,"aria-hidden":`true`,children:[(0,o.jsx)(`circle`,{cx:`8`,cy:`8`,r:`6.25`,pathLength:1,className:`toc-progress-ring-track`}),(0,o.jsx)(`circle`,{cx:`8`,cy:`8`,r:`6.25`,pathLength:1,className:`toc-progress-ring-fill`})]}):(0,o.jsx)(`svg`,{className:`toc-back-to-top-icon`,viewBox:`0 0 16 16`,"aria-hidden":`true`,children:(0,o.jsx)(`path`,{d:`M8 12.5v-9M4 7.5l4-4 4 4`})}),`Back to top`]})}function ln(e,t){let[n,r]=(0,s.useState)(null),{urlPathname:i}=y(),a=e.map(e=>e.id);return(0,s.useEffect)(()=>{if(a.length===0)return;let e=null,n=null,i=null,o=0,s=()=>{e??=requestAnimationFrame(d)},c=()=>{let e=un(window.location.hash),t=e===``?-1:a.indexOf(e);n=t===-1?null:{index:t,scrollY:window.scrollY},s()},l=e=>{e.target instanceof Element&&e.target.closest(`.top-nav-sticky`)&&s()},u=({rail:e,list:t,items:n,listTop:r,page:a})=>{let c=n.map(e=>{let t=e.getBoundingClientRect();return{top:t.top-r,height:t.height}}),l=document.documentElement.scrollHeight-window.innerHeight,u=l>0?Math.min(1,Math.max(0,window.scrollY/l)):1,d=performance.now(),{thumb:f,isSettled:p}=mn(i??_n(t),pn(a,c),d-o);o=d,i=f,n.forEach((e,t)=>e.toggleAttribute(`data-visible`,(a.sections[t]?.onScreen??0)>0)),vn(t,f),e.style.setProperty(`--page-progress`,String(u)),p||s()},d=()=>{e=null;let i=document.querySelector(`#toc-rail .toc-rail-sticky`),o=i?.querySelector(`.toc-list`);if(!i||!o||i.getClientRects().length===0)return;n&&Math.abs(window.scrollY-n.scrollY)>=8&&(n=null);let s=n?n.index:-1,c=fn(a,i,s),l=dn(c,s);r(l);let d=Array.from(o.querySelectorAll(`.toc-item`)),f=o.getBoundingClientRect().top;if(t)u({rail:i,list:o,items:d,listTop:f,page:c});else{let e=d[l]?.getBoundingClientRect();vn(o,{top:e?e.top-f:0,height:e?.height??0})}i.toggleAttribute(`data-scrolled`,window.scrollY>200)};c(),window.addEventListener(`scroll`,s,{passive:!0}),window.addEventListener(`resize`,s,{passive:!0}),window.addEventListener(`hashchange`,c),document.addEventListener(`focusin`,l),document.addEventListener(`focusout`,l);let f=new ResizeObserver(s),p=document.querySelector(`.page-content`);return p&&f.observe(p),()=>{f.disconnect(),window.removeEventListener(`scroll`,s),window.removeEventListener(`resize`,s),window.removeEventListener(`hashchange`,c),document.removeEventListener(`focusin`,l),document.removeEventListener(`focusout`,l),e!==null&&cancelAnimationFrame(e)}},[a.join(` `),i,t]),n}function un(e){try{return decodeURIComponent(e.slice(1))}catch(e){if(e instanceof URIError)return``;throw e}}function dn(e,t){if(t!==-1)return t;let n=0;return e.sections.forEach((t,r)=>{t&&t.start<=e.line&&(n=r)}),n}function fn(e,t,n){let r=e.map(e=>{let t=document.getElementById(e);return t&&t.getClientRects().length>0?t:null}),i=r.map(e=>e?e.getBoundingClientRect().top:null),a=r[n],o=a?parseFloat(getComputedStyle(a).scrollMarginTop)+1:parseFloat(getComputedStyle(t).getPropertyValue(`--nav-head-shown-height`))+17,s=window.innerHeight,c=[],l=document.querySelector(`.page-content`)?.getBoundingClientRect().bottom??0;for(let e=i.length-1;e>=0;e--){let t=i[e];if(t==null){c[e]=null;continue}c[e]={start:t,end:l,onScreen:Math.max(0,Math.min(l,s)-Math.max(t,o))},l=t}let u=o+80,d=document.documentElement.scrollHeight-window.innerHeight-window.scrollY;return{sections:c,viewTop:o,viewBottom:s,line:u+(window.innerHeight-u)*Math.max(0,1-d/window.innerHeight)}}function pn(e,t){let n=null,r=0;if(e.sections.forEach((i,a)=>{let o=t[a];if(o&&i&&i.onScreen>0){let t=Math.max(1,i.end-i.start);n??=o.top+(Math.max(i.start,e.viewTop)-i.start)/t*o.height,r=o.top+(Math.min(i.end,e.viewBottom)-i.start)/t*o.height}}),n===null)return{top:0,height:0};let i=r-n;if(i>=Z)return{top:n,height:i};let a=t[t.length-1];if(!a)return{top:n,height:Z};let o=a.top+a.height;return{top:Math.max(r-Z,n*(o-Z)/o),height:Z}}var Z=16;function mn(e,t,n){let r=window.matchMedia(`(prefers-reduced-motion: reduce)`).matches?1:1-Math.exp(-(n>50?1e3/60:n)/hn),i=(e,t)=>e+(t-e)*r,a={top:i(e.top,t.top),height:i(e.height,t.height)},o=(e,t)=>Math.abs(e-t)<.1;return o(a.top,t.top)&&o(a.height,t.height)?{thumb:t,isSettled:!0}:{thumb:a,isSettled:!1}}var hn=60;function gn(e){let t=parseFloat(e);return Number.isFinite(t)?t:0}function _n(e){return{top:gn(e.style.getPropertyValue(`--thumb-top`)),height:gn(e.style.getPropertyValue(`--thumb-height`))}}function vn(e,t){e.style.setProperty(`--thumb-top`,`${t.top}px`),e.style.setProperty(`--thumb-height`,`${t.height}px`)}function yn(){let{categories:e}=y().resolved;return(0,o.jsx)(`nav`,{className:`category-tabs`,"aria-label":`Categories`,style:{boxShadow:te},children:(0,o.jsx)(`div`,{className:`category-tabs-content`,style:{maxWidth:F,margin:`0 auto`,boxSizing:`border-box`},children:e.map(({title:e,titleIcon:t,color:n,pages:r,isCurrent:i},a)=>r[0]&&(0,o.jsxs)(`a`,{href:r[0].url,className:L([`category-tab`,i&&`is-current`]),"aria-current":i?`true`:void 0,style:{"--color-category":n},children:[t!==void 0&&t!==``&&(0,o.jsx)(`img`,{src:t,alt:``,className:`category-tab-icon`}),D(e)]},a))})})}function bn(){let e=y().resolved.categories.find(e=>e.isCurrent);if(!e?.pages[0])return null;let{title:t,titleIcon:n,color:r,pages:i}=e;return(0,o.jsxs)(`a`,{href:i[0].url,className:`category-tab is-current nav-head-category`,style:{"--color-category":r},children:[n!==void 0&&n!==``&&(0,o.jsx)(`img`,{src:n,alt:``}),D(t)]})}var xn=`modulepreload`,Sn=function(e){return`/`+e},Cn={},wn=function(e,t,n){let r=Promise.resolve();if(t&&t.length>0){let e=document.getElementsByTagName(`link`),i=document.querySelector(`meta[property=csp-nonce]`),a=i?.nonce||i?.getAttribute(`nonce`);function o(e){return Promise.all(e.map(e=>Promise.resolve(e).then(e=>({status:`fulfilled`,value:e}),e=>({status:`rejected`,reason:e}))))}r=o(t.map(t=>{if(t=Sn(t,n),t in Cn)return;Cn[t]=!0;let r=t.endsWith(`.css`),i=r?`[rel="stylesheet"]`:``;if(n)for(let n=e.length-1;n>=0;n--){let i=e[n];if(i.href===t&&(!r||i.rel===`stylesheet`))return}else if(document.querySelector(`link[href="${t}"]${i}`))return;let o=document.createElement(`link`);if(o.rel=r?`stylesheet`:xn,r||(o.as=`script`),o.crossOrigin=``,o.href=t,a&&o.setAttribute(`nonce`,a),document.head.appendChild(o),r)return new Promise((e,n)=>{o.addEventListener(`load`,e),o.addEventListener(`error`,()=>n(Error(`Unable to preload CSS for ${t}`)))})}))}function i(e){let t=new Event(`vite:preloadError`,{cancelable:!0});if(t.payload=e,window.dispatchEvent(t),!t.defaultPrevented)throw e}return r.then(t=>{for(let e of t||[])e.status===`rejected`&&i(e.reason);return e().catch(i)})},Tn=63,En=900,Dn=700,On=1150,kn=463,An={minHeight:`100vh`,display:`flex`,flexDirection:`column`},jn={flexGrow:1};function Mn(e,t){return{"--block-margin":`1px`,"--nav-head-height":`${Tn}px`,"--nav-head-sticky-offset":e?`calc(var(--nav-head-height) + var(--nav-tabs-height, 0px))`:`0px`,"--nav-head-shown-height":e?`calc(var(--nav-head-height) + var(--nav-tabs-shown-height, 0px))`:`0px`,"--main-view-padding":`20px`,container:`container-viewport / inline-size`,maxWidth:t?void 0:F,margin:`auto`}}function Nn({isTopNavSticky:e,hasSeveralCategories:t,isCategoryTabsShown:n}){return(0,o.jsxs)(`header`,{className:e?`top-nav-sticky`:void 0,style:{position:e?`sticky`:`relative`,top:0,zIndex:100},children:[(0,o.jsx)(Un,{hasSeveralCategories:t,hasCategoryInBar:n&&e}),n&&(0,o.jsx)(yn,{}),(0,o.jsx)(nt,{})]})}function Pn({children:e}){let t=y(),{isLandingPage:n,pageDesign:r,navItemsDetached:i}=t.resolved,a=!n&&(r?.topNavSticky??!0),s=n||!!r?.hideMenuLeft||i!==void 0&&i.length<=1,c=t.resolved.categories.length>1,l=c&&!n;return(0,o.jsxs)(`div`,{className:l?`has-category-tabs`:void 0,style:Mn(a,s),children:[(0,o.jsx)(q,{children:Wn(s)}),a&&(0,o.jsx)(q,{children:K`
:where(a, button, input, select, textarea, summary, [tabindex]):where(:not(.doc-page > header *)):focus {
  scroll-margin-top: calc(var(--nav-head-sticky-offset) + 16px);
}`}),(0,o.jsx)(`a`,{className:`skip-link`,href:`#main-content`,children:`Skip to content`}),(0,o.jsxs)(`div`,{className:n?`landing-page`:`doc-page`,style:An,children:[(0,o.jsx)(Nn,{isTopNavSticky:a,hasSeveralCategories:c,isCategoryTabsShown:l}),n?(0,o.jsx)(In,{children:e}):(0,o.jsx)(Fn,{isNavLeftAlwaysHidden:s,children:e})]}),(0,o.jsx)(`script`,{dangerouslySetInnerHTML:{__html:`${lt}`}})]})}function Fn({children:e,isNavLeftAlwaysHidden:t}){let{navItemsDetached:n,tocItems:r}=y().resolved,i=!!n&&r.length>0;return(0,o.jsxs)(o.Fragment,{children:[(0,o.jsx)(q,{children:K`
@container container-viewport (width < ${N}px) {
  #nav-left {
    flex-grow: 1;
    min-width: ${301}px;
  }
}
@container container-viewport (${N}px <= width < ${P}px) {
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
@container container-viewport (${M}px <= width < ${N}px) {
  .page-content {
    --hash-offset: 27px;
  }
}
${t?``:K`
@container container-viewport (width < ${P}px) {
  #toc-rail {
    display: none;
  }
}
@container container-viewport (width >= ${P}px) {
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
@container container-viewport (${P}px <= width < ${1280}px) {
  /* Some air between the three columns (the measure is still ~70 characters) */
  .page-content {
    --main-view-padding: 32px;
  }
}`}
${i?K`
@container container-viewport (width >= ${P}px) {
  /* Its column stays, empty: the content stays in the middle */
  #nav-left {
    visibility: hidden;
  }
  ${Kn()}
}`:``}
`}),(0,o.jsxs)(`div`,{style:{display:`flex`,...jn},children:[!t&&(0,o.jsxs)(o.Fragment,{children:[(0,o.jsx)(Ln,{}),(0,o.jsx)(`div`,{id:`nav-left-margin`,className:`low-prio-grow`,style:{width:0,maxWidth:50}})]}),!t&&(0,o.jsx)(sn,{}),(0,o.jsx)(In,{children:e})]})]})}function In({children:e}){let t=y(),{isLandingPage:n,pageTitle:r}=t.resolved,i=r&&D(r),a=e=>n?{}:e,s=t.resolved.pageDesign?.contentMaxWidth??720;return(0,o.jsx)(`main`,{id:`main-content`,tabIndex:-1,className:`page-wrapper low-prio-grow`,style:a({paddingBottom:50}),children:(0,o.jsxs)(`div`,{className:`page-content`,style:{...a({width:`calc(${s}px + 2 * var(--main-view-padding))`,maxWidth:`100%`,padding:`20px var(--main-view-padding)`})},children:[i&&!t.resolved.pageDesign?.hideTitle&&(0,o.jsx)(rn,{title:i}),e,!n&&(0,o.jsx)(on,{})]})})}function Ln(){let{navItemsAll:e,navItemsDetached:t}=y().resolved;return(0,o.jsxs)(o.Fragment,{children:[(0,o.jsx)(q,{children:Rn()}),(0,o.jsx)(`nav`,{id:`nav-left`,"aria-label":`Docs`,className:`link-hover-animation`,style:{borderRight:`var(--block-margin) solid var(--dp-color-border)`,zIndex:1},children:(0,o.jsx)(`div`,{className:`nav-left-sticky`,children:(0,o.jsx)(`div`,{className:`nav-left-height`,style:{contain:`layout style`},children:(0,o.jsx)(`div`,{id:`navigation-container`,className:`scroll-fade`,style:{height:`100%`,overflowY:`auto`,overscrollBehavior:`contain`,paddingBottom:40,width:`100%`},children:t?(0,o.jsx)(zn,{navItems:t}):(0,o.jsx)(zn,{navItems:e,showOnlyRelevant:!0})})})})}),(0,o.jsx)(`script`,{dangerouslySetInnerHTML:{__html:at}})]})}function Rn(){return K`
#navigation-container {
  min-width: ${300}px;
}
.nav-item {
  box-sizing: content-box;
  max-width: ${370}px;
}`}function zn(e){let t=y(),n=k(e.navItems,t.urlPathname);return(0,o.jsx)(`div`,{className:`navigation-content`,style:{marginTop:10},children:(e.showOnlyRelevant?n.filter(e=>e.isRelevant):n).map((e,t)=>(0,o.jsx)(O,{navItem:e},t))})}function Bn({hasCategoryInBar:e,hideNavHeadLogo:t}){return e?(0,o.jsxs)(`div`,{className:`nav-head-start`,children:[(0,o.jsx)(qn,{}),(0,o.jsx)(bn,{})]}):t?null:(0,o.jsx)(qn,{})}function Vn({algolia:e,darkMode:t,docsUrl:n}){let r=n!==void 0&&n!==``;return(0,o.jsxs)(o.Fragment,{children:[e&&(0,o.jsx)(gt,{}),t&&(0,o.jsx)(ce,{className:`icon-button nav-head-theme-toggle`}),r&&(0,o.jsx)(Yn,{href:n}),(0,o.jsx)(Xn,{className:L([`nav-head-menu-toggle`,r&&`show-only-on-mobile`])})]})}function Hn({topNavigation:e,hasNavMaxWidth:t}){return(0,o.jsxs)(`div`,{className:`nav-head-secondary`,children:[e,t&&(0,o.jsx)(`div`,{className:`desktop-grow`}),(0,o.jsx)(de,{atRightEdge:!0,style:{display:`inline-flex`,fontSize:`1.06em`,paddingRight:`var(--main-view-padding)`,paddingLeft:`var(--padding-side)`}})]})}function Un({hasSeveralCategories:e,hasCategoryInBar:t}){let n=y(),{navMaxWidth:r,name:i,algolia:a,darkMode:s,docsUrl:c,topNavigation:l}=n.globalContext.config.docpress,{isLandingPage:u}=n.resolved,d=r!==void 0&&r>0,f=l!=null&&l!==!1,p=e&&u?c??n.resolved.categories.find(e=>e.pages.length>0)?.pages[0]?.url:void 0,m=d&&e&&!f&&!!a;return(0,o.jsx)(`nav`,{"aria-label":`Main`,className:L([`nav-head link-hover-animation`,d&&`has-max-width`]),style:{backgroundColor:`var(--dp-color-bg)`,position:`relative`},children:(0,o.jsx)(`div`,{style:{container:`container-nav-head / inline-size`,width:`100%`,maxWidth:F,margin:`0 auto`},children:(0,o.jsxs)(`div`,{className:L([`nav-head-content`,m&&`nav-head-content-search-centered`]),style:{width:`100%`,maxWidth:F,margin:`auto`,height:`var(--nav-head-height)`,fontSize:`min(14.2px, ${Jn(i)?`4.8cqw`:`4.5cqw`})`,color:`var(--dp-color-muted)`},children:[(0,o.jsx)(Bn,{hasCategoryInBar:t,hideNavHeadLogo:u&&!d}),d&&!m&&(0,o.jsx)(`div`,{className:`desktop-grow`}),(0,o.jsx)(Vn,{algolia:!!a,darkMode:!!s,docsUrl:p}),(0,o.jsx)(Hn,{topNavigation:l,hasNavMaxWidth:d})]})})})}function Wn(e){let t=``;t+=K`
.nav-head {
  box-shadow: ${te};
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
@container container-viewport (width < ${M}px) {
  :is(.doc-page, .landing-page) {
    --nav-head-indent: var(--main-view-padding);
  }
}
@container container-viewport (width >= ${M}px) {
  :is(.doc-page, .landing-page) {
    --nav-head-indent: var(--nav-indent);
  }
}`;let n=`.nav-left-sticky, .nav-left-height, .toc-rail-sticky`,r=K`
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
  `;return t+=K`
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
  @media (height < ${En}px) {
    /* Let clicks pass through the exposed strip as header rows slide away (both partly and fully hidden) */
    .top-nav-sticky {
      pointer-events: none;
    }
    .top-nav-sticky > :is(.nav-head, .category-tabs),
    html.menu-modal-show #menu-modal-wrapper {
      pointer-events: auto;
    }
  }
  @media (${Dn}px <= height < ${En}px) {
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
  @media (height < ${Dn}px) {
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
}`,t+=K`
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
}`,t+=K`
@media (width <= ${j}px) {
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
}`,t+=K`
@media (${450}px < width <= ${j}px) {
  .nav-head-content {
    --icon-text-padding: 8px;
    --padding-side: 20px;
  }
}`,t+=K`
@container container-viewport (width <= ${kn}px) {
  .nav-head-content .search-box {
    padding: 0 10px;
  }
  .nav-head-content .search-box-kbd {
    display: none;
  }
}
/* The tablet bar has no room for the field's width: the search hugs its label */
@media (width > ${450}px) {
  @container container-viewport (width <= ${kn}px) {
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
@media (width > ${j}px) {
  @container container-viewport (width < ${On}px) {
    .nav-head-content:not(.nav-head-content-search-centered) .search-box {
      min-width: 0;
      padding: 0 10px;
    }
    .nav-head-content:not(.nav-head-content-search-centered) .search-box-kbd,
    .nav-head-content:not(.nav-head-content-search-centered) .search-box-text {
      display: none;
    }
  }
}`,t+=K`
@media (width > ${j}px) {
  .nav-head-content {
    --icon-text-padding: min(8px, 0.5cqw);
  }
  /* Tighter gaps in the narrow desktop bar (with 1.2cqw gaps, the touch bar with the "Docs" link needs 1028px on the
     landing page, and the desktop bar starts at 1002px beside a classic scrollbar) */
  @container container-viewport (width < ${On}px) {
    .nav-head-content {
      --padding-side: 9px;
    }
  }
  @container container-viewport (width >= ${On}px) {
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
      box-shadow: ${ee};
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
}`,t+=K`
@media (width <= ${j}px) {
  /* https://stackoverflow.com/questions/36230944/prevent-flex-items-from-overflowing-a-container/66689926#66689926 */
  .page-wrapper {
    min-width: 0;
  }
}
${e?K`
@media (width > ${j}px) {
  .page-wrapper {
    min-width: ${760}px;
  }
}`:K`
@media (width > ${j}px) {
  @container container-viewport (width < ${P}px) {
    .page-wrapper {
      min-width: ${760}px;
    }
  }
}`}`,e?t+=Gn():t+=K`
@container container-viewport (width < ${M}px) {
  #nav-left, #nav-left-margin {
    display: none;
  }
  ${Gn()}
}
`,t}function Gn(){return K`
${Kn()}
.page-wrapper {
  flex-grow: 1;
}
.page-content {
  margin: auto;
}
`}function Kn(){return K`
/* The "Docs" menu, also beside the category tabs */
.has-category-tabs .nav-head-menu-toggle {
  display: flex;
}`}function qn(){let e=y(),{navLogo:t}=e.globalContext.config.docpress,n=t;if(!n){let t=e.globalContext.config.docpress.navLogoSize??39,{name:i,logo:a,navLogoStyle:s,navLogoTextStyle:c}=e.globalContext.config.docpress;n=(0,o.jsxs)(o.Fragment,{children:[(0,o.jsx)(`img`,{src:a,alt:``,style:{height:t,width:t,...s},onContextMenu:r}),(0,o.jsx)(`span`,{style:{marginLeft:`calc(var(--icon-text-padding) + 2px)`,fontSize:Jn(i)?`1.65em`:`1.3em`,...c},children:i})]})}return(0,o.jsx)(`a`,{className:`nav-head-logo`,href:`/`,onContextMenu:t?r:void 0,children:n});function r(t){e.globalContext.config.docpress.pressKit&&window.location.pathname!==`/press`&&(t.preventDefault(),(async()=>{let{navigate:e}=await wn(async()=>{let{navigate:e}=await import(`./chunk-DJEgbUkm.js`);return{navigate:e}},__vite__mapDeps([0,1,2]));await e(`/press#logo`)})())}}function Jn(e){return e.length<=4}function Yn({href:e}){return(0,o.jsx)(`a`,{href:e,className:`colorize-on-hover nav-head-docs-link`,children:(0,o.jsxs)(`span`,{className:`text-docs`,children:[(0,o.jsx)($n,{}),` Docs`]})})}function Xn(e){return(0,o.jsxs)(Zn,{menuId:0,...e,children:[(0,o.jsxs)(`span`,{className:`text-docs`,children:[(0,o.jsx)($n,{}),` Docs`]}),(0,o.jsxs)(`span`,{className:`text-menu`,children:[(0,o.jsx)(er,{}),` Menu`]})]})}function Zn({menuId:e,...t}){return(0,o.jsxs)(`div`,{...t,className:[`colorize-on-hover menu-toggle menu-toggle-${e}`,t.className].filter(Boolean).join(` `),role:`button`,tabIndex:0,"aria-expanded":!1,"aria-controls":`menu-modal-wrapper`,onClick:t=>{t.preventDefault(),Ae(e)},onKeyDown:t=>{t.key!==`Enter`&&t.key!==` `||(t.preventDefault(),Ae(e))},onMouseEnter:()=>{Ie(e)},onMouseLeave:()=>{Oe(e)},onTouchStart:Fe,children:[t.children,(0,o.jsx)(Qn,{style:{width:11,marginLeft:`calc(var(--icon-text-padding) - 1px)`,flexShrink:0,color:`var(--dp-color-subtle)`,position:`relative`,top:1}})]})}function Qn({style:e}){return(0,o.jsxs)(`svg`,{xmlns:`http://www.w3.org/2000/svg`,viewBox:`0 0 9.24 5.858`,style:{overflow:`visible`,...e},className:`caret-icon`,children:[(0,o.jsx)(`g`,{className:`caret-icon-left`,children:(0,o.jsx)(`path`,{fill:`currentColor`,d:`m4.001 5.24.619.618 1.237-1.237-.618-.619L4 5.241zm-4-4 4 4L5.24 4.001l-4-4L0 1.241z`})}),(0,o.jsx)(`g`,{className:`caret-icon-right`,children:(0,o.jsx)(`path`,{fill:`currentColor`,d:`m5.239 5.239-.619.618L3.383 4.62l.618-.619L5.24 5.24Zm4-4-4 4L4 4l4-4z`})})]})}function $n(){return(0,o.jsx)(`img`,{src:yt,alt:``,width:18,style:{marginRight:`calc(var(--icon-text-padding) + 2px)`,position:`relative`,top:2},className:`decolorize-5`})}function er(){let e=[18,11,14];return(0,o.jsx)(`div`,{style:{display:`inline-block`,position:`relative`,top:2,marginRight:3,direction:`rtl`},children:[,,,].fill(0).map((t,n)=>(0,o.jsx)(`div`,{style:{background:`currentColor`,width:e[n],height:2,opacity:`0.8`,marginTop:n===0?0:4}},n))})}var Q=new Proxy({},{get:(e,t)=>e=>t===`code`?`\`${e}\``:t===`string`?`'${e}'`:e});function tr(e){return Object.fromEntries(Object.entries(e).map(([e,t])=>[e,{...t,choices:t.choices.map(nr)}]))}function nr(e){return typeof e==`string`?{name:e}:e}function rr({href:e,text:t,noBreadcrumb:n,doNotInferSectionTitle:r,noWarning:i,children:a,...s}){let c=y();f(e.startsWith(`/`)||e.startsWith(`#`),`<Link href /> prop \`href==='${e}'\` but should start with '/' or '#'`),f(!t,'The `text` prop of `<Link>` is deprecated, use `<Link>...</Link>` instead of `<Link text="..." />`'),t=a;let l=ar({href:e,pageContext:c,doNotInferSectionTitle:r,noWarning:i});return t||=l?ir({noBreadcrumb:n,...l}):`LINK-TARGET-NOT-FOUND`,(0,o.jsx)(`a`,{...s,href:e,children:t})}function ir({noBreadcrumb:e,linkData:t,sectionTitle:n,isLinkOnSamePage:r}){let i=[];return t.linkBreadcrumb&&i.push(...(t.linkBreadcrumb??[]).slice().reverse().map(D)),i.push(D(t.title)),n&&i.push(n),e||r?i[i.length-1]:(0,o.jsx)(o.Fragment,{children:i.map((e,t)=>{let n=t===0?(0,o.jsx)(o.Fragment,{}):` > `;return(0,o.jsxs)(s.Fragment,{children:[n,e]},t)})})}function ar({href:e,pageContext:t,doNotInferSectionTitle:n,noWarning:r}){let{hrefPathname:i,hrefHash:a}=sr(e),s=or(i||t.urlPathname,{pageContext:t,noWarning:r});if(!s)return null;let c=s.url===t.urlPathname;i||d(c);let l=null;if(a){if(d(!a.startsWith(`#`)),c){let e=or(`#${a}`,{pageContext:t,noWarning:r});if(!e)return null;l=D(e.title)}else `sectionTitles`in s&&s.sectionTitles&&s.sectionTitles.forEach(e=>{S(e)===a&&(l=D(e))});if(!l){if(n)return _(!1,`Page section title not found for <Link href="\`${e}\`" doNotInferSectionTitle={true} />.`),null;l=(0,o.jsx)(o.Fragment,{children:w(e)})}}return{linkData:s,sectionTitle:l,isLinkOnSamePage:c}}function or(e,{pageContext:t,noWarning:n}){d(e.startsWith(`/`)||e.startsWith(`#`));let{linksAll:r}=t.resolved,i=r.find(({url:t})=>e===t);return e.startsWith(`#`)?n||_(i,`Couldn't find ${e} in ${t.urlPathname}, does it exist?`):n||_(i,[`Couldn't find page with URL ${Q.bold(e)}`,`— did you define it in`,[Q.cyan(`docpress.config.js`),Q.dim(`#{`),Q.cyan(`headings`),Q.dim(`,`),Q.cyan(`headingsDetached`),Q.dim(`}`),`?`].join(``)].join(` `)),i??null}function sr(e){let t=null,n=null;if(!e.includes(`#`))n=e;else{let[r,...i]=e.split(`#`);r&&(n=r),t=i.join(`#`)}return d(n!==null||t!==null),d(n||t),t&&=t.split(`:~:text`)[0],{hrefPathname:n,hrefHash:t}}function cr({path:e,text:t}){let{github:n}=y().globalContext.config.docpress;return(0,o.jsx)(`a`,{href:$e(n,e),children:t??e})}function lr({children:e,lineBreak:t}){return d(t===`white-space`||t===`break-word`,"`lineBreak` is currently the only use case for <CodeBlockTransformer>"),(0,o.jsx)(`div`,{className:`with-line-break_${t}`,children:e})}function ur(e){let t=(0,s.useRef)(null);return(0,s.useEffect)(()=>{if(!t.current)return;let{top:e,el:n}=t.current,r=n.getBoundingClientRect().top-e;r!==0&&(window.dispatchEvent(new Event(`dp:scroll-suppress`)),window.scrollBy(0,r)),t.current=null},e),e=>{t.current={top:e.getBoundingClientRect().top,el:e}}}function dr(e,t,n,r){let i=e=>!n.includes(e);return i(e)?e:i(r)?r:t.map(nr).find(e=>i(e.name))?.name??e}function fr({choice:e,hide:t=[]}){let n=(0,s.useId)(),r=e,i=y().resolved.choices;f(i&&i[r],`${r} is unknown`);let{choices:a,default:c}=i[r],[l,u]=J(r,c),d=dr(l,a,t,c),p=ur([d]),m=e=>t.includes(e);return(0,o.jsx)(`div`,{className:`choice-tabs`,children:(0,o.jsx)(`div`,{className:`choice-tabs__tab-list`,role:`radiogroup`,"data-choice-group":r,children:a.map(({name:e,icon:t,iconMono:r,iconStyle:i,iconStyleTab:a})=>(0,o.jsxs)(`label`,{className:`choice-tabs__tab scale-on-press`,style:{display:m(e)?`none`:void 0},children:[(0,o.jsx)(`input`,{className:`choice-tabs__radio sr-only`,type:`radio`,name:`radio-${n}`,value:e,checked:d===e,onChange:t=>{p(t.currentTarget),u(e)}}),(0,o.jsxs)(`span`,{className:`choice-tabs__tab-content`,children:[t&&(0,o.jsx)(`img`,{src:t,alt:``,"aria-hidden":`true`,className:r?`dp-icon-mono`:void 0,style:{...i,...a}}),(0,o.jsx)(`span`,{className:`choice-tabs__tab-label`,children:e})]})]},e))})})}function pr(e){return(0,o.jsx)(gr,{type:`warning`,...e})}function mr(e){return(0,o.jsx)(gr,{icon:null,...e})}function hr(e){let{icon:t}=e;if(!t)throw Error(`<NoteWithCustomIcon icon={/*...*/}> property 'icon' is \`${t}\` which is forbidden`);return(0,o.jsx)(gr,{...e})}function gr({type:e,icon:t,children:n,style:r}){d(t===null||t||e,{icon:t,type:e});let i=L([`callout`,e!==void 0&&`callout-${e}`,t===null&&`callout-no-icon`]),a;return t===void 0?(d(e),d(_r[e]!==``),a=vr(e)):a=t,(0,o.jsxs)(`blockquote`,{className:i,style:r,children:[a!==null&&a!==``&&(0,o.jsx)(`span`,{className:L([`callout-icon`,!!t&&`callout-icon-custom`]),"aria-hidden":`true`,children:a}),e!==void 0&&(0,o.jsxs)(`span`,{className:`sr-only`,children:[_r[e],`: `]}),(0,o.jsx)(`div`,{className:`blockquote-content`,children:n})]})}var _r={warning:`Warning`,danger:`Danger`,construction:`Work in progress`,contribution:`Contributions welcome`,advanced:`Advanced`},$={xmlns:`http://www.w3.org/2000/svg`,viewBox:`0 0 24 24`,width:18,height:18,fill:`none`,stroke:`currentColor`,strokeWidth:2,strokeLinecap:`round`,strokeLinejoin:`round`};function vr(e){switch(e){case`warning`:return(0,o.jsxs)(`svg`,{...$,children:[(0,o.jsx)(`path`,{d:`M10.3 3.9 1.8 18a2 2 0 0 0 1.7 3h17a2 2 0 0 0 1.7-3L13.7 3.9a2 2 0 0 0-3.4 0Z`}),(0,o.jsx)(`path`,{d:`M12 9v4M12 17h.01`})]});case`danger`:return(0,o.jsxs)(`svg`,{...$,children:[(0,o.jsx)(`path`,{d:`M7.9 2h8.2L22 7.9v8.2L16.1 22H7.9L2 16.1V7.9Z`}),(0,o.jsx)(`path`,{d:`m15 9-6 6M9 9l6 6`})]});case`construction`:return(0,o.jsxs)(`svg`,{...$,children:[(0,o.jsx)(`rect`,{x:`2`,y:`6`,width:`20`,height:`8`,rx:`1`}),(0,o.jsx)(`path`,{d:`m7 6-4 8M13 6l-4 8M19 6l-4 8M5 14v5M19 14v5`})]});case`contribution`:return(0,o.jsx)(`svg`,{...$,children:(0,o.jsx)(`path`,{d:`M19 14c1.5-1.5 3-3.2 3-5.5A5.5 5.5 0 0 0 16.5 3c-1.8 0-3 .5-4.5 2-1.5-1.5-2.7-2-4.5-2A5.5 5.5 0 0 0 2 8.5c0 2.3 1.5 4 3 5.5l7 7Z`})});case`advanced`:return(0,o.jsx)(`svg`,{...$,children:(0,o.jsx)(`path`,{d:`M9 18h6M10 22h4M15.1 14c.2-1 .7-1.7 1.4-2.5A4.6 4.6 0 0 0 18 8 6 6 0 0 0 6 8c0 1 .2 2.2 1.5 3.5.7.7 1.3 1.5 1.5 2.5`})})}}function yr({children:e,choiceGroupAll:t}){let n=t.some(e=>e.lvl===0&&!e.hidden);return(0,o.jsxs)(`div`,{className:L([`choice-group-container`,t.some(e=>n&&!!e.alwaysShow)&&`always-show`]),children:[e,n&&(0,o.jsx)(`div`,{className:`choice-group__selects`,children:t.map(e=>(0,o.jsx)(Sr,{choiceGroup:e},e.name))})]})}function br({children:e,choiceGroup:t}){let{name:n,choices:r,default:i,emptyChoices:a,absentChoices:s}=t,[c]=J(n,i);return(0,o.jsxs)(`div`,{className:`choice-group`,children:[(0,o.jsx)(`select`,{"data-choice-group":n,value:dr(c,r,s,i),hidden:!0,disabled:!0,children:r.map(({name:e})=>(0,o.jsx)(`option`,{value:e,"data-absent":s.includes(e)?``:void 0,"data-empty":a.includes(e)?``:void 0,children:e},e))}),e]})}var xr=26;function Sr({choiceGroup:e}){let t=(0,s.useId)(),n=y().resolved.choices,{name:r,emptyChoices:i,absentChoices:a,default:c,hidden:l,parentChoiceGroup:u,isBuiltIn:f}=e,p=f?e:n?.[r];d(p);let{choices:m}=p,[h,g]=J(r,c),_=dr(h,m,a,c),[v,b]=(0,s.useState)(!1),[x,S]=(0,s.useState)(!1),C=(0,s.useRef)(`mouse`);(0,s.useEffect)(()=>{if(!v)return;let e=e=>{e.key===`Escape`&&b(!1)};return window.addEventListener(`keydown`,e),()=>window.removeEventListener(`keydown`,e)},[v]);let[w]=J(u?.name??``,u?.default??``),T=l,E=ur([_]);u&&(w=dr(w,u.choices,u.absentChoices,u.default),T=!u.choices.includes(w));let D=e=>i.includes(e),O=m.filter(e=>!D(e.name)),k=O.findIndex(e=>e.name===_);return(0,o.jsxs)(`div`,{"aria-expanded":v,role:`radiogroup`,className:L([`choice-select__list`,(T||D(_))&&`hidden`,x&&`hovered`]),style:{"--option-height":`${xr}px`,"--choice-count":O.length},onPointerDownCapture:e=>C.current=e.pointerType,onPointerEnter:e=>{C.current=e.pointerType,C.current===`mouse`&&(b(!0),S(!0))},onMouseLeave:()=>b(!1),onTransitionEnd:()=>{v||S(!1)},onClick:()=>{C.current===`mouse`&&!v&&A()},"data-choice-group":r,children:[O.map(({name:e,icon:n,iconMono:r,iconStyle:i,iconStyleDropdown:a})=>(0,o.jsxs)(`label`,{id:`choice-${e}`,className:`choice-select__option`,onClick:t=>j(t,e),children:[(0,o.jsx)(`input`,{type:`radio`,className:`choice-select__radio sr-only`,name:`radio-${t}`,value:e,checked:_===e,onChange:t=>{let n=t.currentTarget.closest(`label`);n&&E(n),g(e)},onClick:e=>e.stopPropagation()}),(0,o.jsxs)(`span`,{className:`choice-select__option-content`,children:[(0,o.jsx)(`span`,{className:L([`choice-select__option-icon`,r===!0&&`dp-icon-mono`]),children:n!==void 0&&n!==``&&(0,o.jsx)(`img`,{src:n,alt:``,"aria-hidden":`true`,style:{...i,...a}})}),(0,o.jsx)(`span`,{className:`choice-select__option-label`,"data-label":e,children:e})]})]},e)),(0,o.jsx)(`div`,{className:`choice-select__border`})]});function A(){let e=O[(k+1)%O.length];e&&g(e.name)}function j(e,t){if(e.preventDefault(),!v){b(!0),S(!0);return}let n=e.currentTarget;E(n),_===t?A():g(t),C.current!==`mouse`&&b(!1)}}var Cr=()=>({ChoiceGroup:br,ChoiceGroupContainer:yr,pre:e=>(0,o.jsx)(Et,{...e})});export{c as A,D as C,y as D,b as E,r as M,d as O,se as S,x as T,V as _,fr as a,ge as b,rr as c,Pn as d,wn as f,ot as g,ht as h,pr as i,a as j,f as k,tr as l,dt as m,hr as n,lr as o,Tt as p,mr as r,cr as s,Cr as t,Q as u,ye as v,E as w,pe as x,ke as y};