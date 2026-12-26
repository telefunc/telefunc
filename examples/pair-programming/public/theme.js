// Runs before the page is drawn. A page that embeds this one can pass `?theme=`, else the system decides.
{
  let theme = new URLSearchParams(location.search).get('theme')
  try {
    theme ??= localStorage.getItem('theme')
  } catch {}
  if (theme === 'dark' || theme === 'light') document.documentElement.dataset.theme = theme
}
