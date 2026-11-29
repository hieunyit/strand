// Applies the colour theme before first paint (loaded synchronously in <head>; no inline script because of the CSP).
// Signed in: the page carries the account's theme (html[data-theme-pref], data-theme already set by the server);
// it is mirrored into localStorage so the sign-in page matches. Otherwise the browser's last choice applies.
(function () {
  var root = document.documentElement;
  var pref = root.getAttribute('data-theme-pref');
  try {
    if (pref === 'auto' || pref === 'light' || pref === 'dark') {
      if (pref === 'auto') { localStorage.removeItem('strand-theme'); } else { localStorage.setItem('strand-theme', pref); }
      return;
    }
    var t = localStorage.getItem('strand-theme');
    if (t === 'light' || t === 'dark') { root.setAttribute('data-theme', t); }
  } catch (e) { /* storage blocked: follow the server or the system setting */ }
}());
