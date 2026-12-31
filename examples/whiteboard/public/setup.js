{
  let theme = new URLSearchParams(location.search).get('theme')
  try {
    theme ??= localStorage.getItem('theme')
  } catch {}
  if (theme === 'dark' || theme === 'light') document.documentElement.dataset.theme = theme
}
window.EXCALIDRAW_ASSET_PATH = '/excalidraw/'
