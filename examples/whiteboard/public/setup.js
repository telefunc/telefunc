// `?theme=` of a page that embeds the board. Without it, the board follows the system.
document.documentElement.dataset.theme = new URLSearchParams(location.search).get('theme') ?? ''
// Where Excalidraw loads its fonts from
window.EXCALIDRAW_ASSET_PATH = '/excalidraw/'
