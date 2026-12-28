// Keep the site's player tree connected. Moving a video or iframe can restart it.
((selector) => {
  if (window !== window.top) return;
  const path = 'data-mediacore-stage';
  const css = `
    html[${path}], body[${path}] { overflow:hidden!important; background:#000!important }
    [${path}="parent"] > :not([${path}]) { display:none!important }
    [${path}="parent"] {
      display:block!important; position:static!important; transform:none!important;
      margin:0!important; padding:0!important; min-width:0!important; max-width:none!important;
      width:100%!important; height:100%!important; overflow:visible!important;
    }
    [${path}="player"] {
      position:fixed!important; inset:0!important; margin:0!important;
      width:100vw!important; height:100vh!important; max-width:none!important;
      max-height:none!important; z-index:1!important; background:#000!important;
    }
    [${path}="player"] video { object-fit:contain!important }
  `;
  let active;
  const style = document.createElement('style');
  style.textContent = css;
  function update() {
    if (!document.head || !document.body) return;
    const matches = document.querySelectorAll(selector);
    const player = matches.length === 1 ? matches[0] : null;
    if (player === active && (!player || (style.isConnected && player.parentElement?.hasAttribute(path)))) return;
    document.querySelectorAll(`[${path}]`).forEach(node => node.removeAttribute(path));
    active = player;
    if (!player) return; // A login or verification page must remain usable.
    if (!style.isConnected) document.head.append(style);
    player.setAttribute(path, 'player');
    for (let node = player.parentElement; node; node = node.parentElement) {
      node.setAttribute(path, 'parent');
    }
  }
  new MutationObserver(update).observe(document, {subtree:true, childList:true, attributes:true, attributeFilter:['class','id']});
  update();
})(/*selector*/);
