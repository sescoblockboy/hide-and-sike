# Hide & Sike

A 3D hide and seek game with hens, in the browser. Plain JavaScript and three.js r128. No build step.

**Play:** open `index.html` from any web host (GitHub Pages works). Friends join with the link from the friends button.

- `index.html` screens and styles
- `game.js` rules, bots, menus, friends (`NET`)
- `fun.js` how-to pictures, hen jobs, surprises, replay, daily goals, special hens
- `emotes.js` how the winner celebrates
- `net.js` direct connection between friends outside Claude. For your own server, set `window.HS_PEER = { host, port, path, secure }` before it
- `world.js`, `maps.js`, `hen.js`, `hens.js`, `people.js`, `crowd.js`, `fx.js` the 3D world
- `a`, `b`, `t` pictures

Solo version: put `<script>window.SOLO=true</script>` before the other scripts in `index.html`.

The ብር in the game is only pretend money. Photos: Poly Haven (CC0).
