/* Friends outside Claude. The first player opens a room with a 5-digit number, the others come in with the link or the number.
   Everything goes through small public message relays (MQTT), so it works on every internet, also where phones cannot reach each other.
   As soon as two phones can also reach each other directly (PeerJS), the quick direct way is used and the relay stays as the safety net.
   This file only offers the same small "room" that Claude offers (peers, onPeers, presence), so NET in game.js does not know the difference.
   For your own server later: set window.HS_RELAY = ['wss://your.server/mqtt'] before this file, or replace this file. */
const LINK = { on: !(window.claude && window.claude.use) && !window.SOLO, code: '', hub: false, me: '', P: {}, G: {}, cbs: [], ready: null, seen: 0, st: 'conn' };
if (LINK.on) {
  const RELAY = window.HS_RELAY || ['wss://broker.emqx.io:8084/mqtt', 'wss://broker.hivemq.com:8884/mqtt', 'wss://test.mosquitto.org:8081/mqtt'], LIM = 24000, inst = Math.random().toString(36).slice(2, 10), TE = new TextEncoder(), TD = new TextDecoder();
  const store = { get: () => { try { return localStorage.getItem('hs-room') || ''; } catch (e) { return ''; } }, set: (c) => { try { localStorage.setItem('hs-room', c); } catch (e) {} } };
  const inHash = () => { const m = /^#([A-Z0-9]{5})$/i.exec(location.hash); return m ? m[1].toUpperCase() : ''; }, fresh = () => String(10000 + Math.random() * 90000 | 0);
  { const h = inHash(); LINK.guest = !!h && h !== store.get(); LINK.code = h || fresh(); }
  const top = (x) => 'hidesike2/' + LINK.code + '/' + x, hubId = () => 'h' + LINK.code, url = () => location.href.split('#')[0] + '#' + LINK.code;
  const O = {}, list = () => Object.keys(LINK.P).map((k) => Object.assign(O[k] || (O[k] = {}), { peer: k, kind: 'viewer', sameTab: k === LINK.me, presence: LINK.P[k] })), fire = () => { const l = list(); for (const f of LINK.cbs) try { f({ peers: l }); } catch (e) {} LINK.show && LINK.show(); };
  const ok = (o) => o && typeof o === 'object' && !Array.isArray(o) && JSON.stringify(o).length < LIM;

  /* ---------- a very small MQTT client: connect, listen, send ---------- */
  const relay = (u) => {
    const r = { up: false, ws: null, wait: 800, at: 0 }; let buf = new Uint8Array(0);
    const str = (s) => { const b = TE.encode(s); return [b.length >> 8, b.length & 255, ...b]; }, pack = (h, a, b) => { let n = a.length + (b ? b.length : 0); const l = []; do { let x = n & 127; n >>= 7; if (n) x |= 128; l.push(x); } while (n); const o = new Uint8Array(1 + l.length + a.length + (b ? b.length : 0)); o[0] = h; o.set(l, 1); o.set(a, 1 + l.length); if (b) o.set(b, 1 + l.length + a.length); return o; };
    const raw = (x) => { try { if (r.ws && r.ws.readyState === 1) r.ws.send(x); } catch (e) {} };
    r.listen = () => { const t = LINK.hub ? ['h', 'b'] : ['a', 'g/' + LINK.me]; raw(pack(0x82, [0, 1, ...t.flatMap((x) => [...str(top(x)), 0])])); };
    r.send = (t, o) => { if (r.up) raw(pack(0x30, str(top(t)), TE.encode(JSON.stringify(o)))); };
    r.open = () => { if (r.ws && r.ws.readyState < 2) return; let w; try { w = r.ws = new WebSocket(u, 'mqtt'); } catch (e) { return; } w.binaryType = 'arraybuffer'; buf = new Uint8Array(0); const slow = setTimeout(() => { if (!r.up && r.ws === w) w.close(); }, 12000);
      w.onopen = () => raw(pack(0x10, [...str('MQTT'), 4, 2, 0, 50, ...str('hs' + Math.random().toString(36).slice(2, 14))]));
      w.onmessage = (e) => { if (r.ws !== w) return; r.at = Date.now(); const a = new Uint8Array(e.data), b = new Uint8Array(buf.length + a.length); b.set(buf); b.set(a, buf.length); buf = b;
        for (;;) { let n = 0, m = 1, i = 1, x; if (buf.length < 2) return; do { if (i >= buf.length) return; x = buf[i++]; n += (x & 127) * m; m *= 128; } while (x & 128); if (buf.length < i + n) return; const t = buf[0] >> 4, p = buf.slice(i, i + n); buf = buf.slice(i + n);
          if (t === 2) { if (p[1] === 0) r.listen(); else w.close(); } else if (t === 9) { const first = !r.up; r.up = true; r.wait = 800; clearTimeout(slow); if (first) up(r); } else if (t === 3 && n < LIM * 2) { const l = p[0] << 8 | p[1], q = TD.decode(p.slice(2, 2 + l)).split('/').slice(2).join('/'); let o = null; try { o = JSON.parse(TD.decode(p.slice(2 + l))); } catch (z) {} if (o && typeof o === 'object') got(r, q, o); } } };
      w.onclose = w.onerror = () => { if (r.ws !== w) return; clearTimeout(slow); r.up = false; r.ws = null; try { w.close(); } catch (e) {} setTimeout(r.open, r.wait); r.wait = Math.min(15000, r.wait * 1.8); }; };
    r.ping = () => { if (r.up) { raw(new Uint8Array([0xc0, 0])); if (Date.now() - r.at > 50000) { const w = r.ws; w && w.close(); } } };
    r.cut = () => { const w = r.ws; r.up = false; r.ws = null; if (w) { w.onclose = w.onerror = w.onmessage = null; try { w.close(); } catch (e) {} } }; return r;
  };
  let R0 = [];

  /* ---------- sending: directly when possible, else through the relay (changes of 60 ms go together) ---------- */
  let pend = null, seq = 0;
  const flush = () => { const m = pend; pend = null; if (!m) return; m.n = ++seq; if (LINK.hub) { const via = new Set(); for (const k in LINK.G) if (!direct(LINK.G[k])) via.add(LINK.G[k].via); for (const r of via) r && r.send('a', m); } else if (LINK.via) LINK.via.send('h', Object.assign(m, { f: LINK.me })); };
  const direct = (g) => g && g.dc && g.dc.open, dsend = (c, m) => { try { if (!(c.dataChannel && c.dataChannel.bufferedAmount > 60000)) c.send(m); } catch (e) {} };
  const tell = (id, p, not) => { const m = { u: { [id]: p }, n: ++seq }; let slow = false; if (LINK.hub) { for (const k in LINK.G) if (k !== not) { if (direct(LINK.G[k])) dsend(LINK.G[k].dc, m); else slow = true; } } else if (LINK.dc && LINK.dc.open) return dsend(LINK.dc, m); else slow = true; if (!slow) return; if (!pend) { pend = { u: {} }; setTimeout(flush, 60); } Object.assign(pend.u[id] || (pend.u[id] = {}), p); };
  const room = { peers: list, onPeers(f) { LINK.cbs.push(f); fire(); }, async presence(o) { Object.assign(LINK.P[LINK.me] || (LINK.P[LINK.me] = {}), o); tell(LINK.me, o); fire(); } };
  const gone = (k) => { const g = LINK.G[k]; delete LINK.G[k]; delete LINK.P[k]; if (g && g.dc) try { g.dc.close(); } catch (e) {} for (const r of R0) r.send('a', { x: k }); for (const q in LINK.G) if (direct(LINK.G[q])) dsend(LINK.G[q].dc, { x: k }); fire(); };

  /* ---------- what arrives ---------- */
  const up = (r) => { if (LINK.hub) { settle(); r.send('a', { hub: inst }); } else hello(r); };
  const hello = (r) => r.send('h', { f: LINK.me, hello: 1, u: { [LINK.me]: Object.assign({}, LINK.P[LINK.me], { g: undefined }) } });
  const fromGuest = (k, m, via) => { let g = LINK.G[k]; if (!g) { if (Object.keys(LINK.G).length > 7) return; g = LINK.G[k] = { via }; LINK.P[k] = {}; m.hello = 1; } if (via) g.via = via; g.heard = Date.now(); if (m.bye) return gone(k); if (m.u && ok(m.u[k])) { Object.assign(LINK.P[k], m.u[k]); tell(k, m.u[k], k); } if (m.hello && via) via.send('g/' + k, { all: LINK.P, n: ++seq }); if (m.u || m.hello) fire(); };
  const fromHub = (m) => { LINK.heard = Date.now(); if (m.bye) { LINK.heard = Date.now() - 1e5; LINK.left = true; return; } LINK.left = false; if (m.hub && LINK.joined && LINK.hubI && LINK.hubI !== m.hub) { LINK.hubI = m.hub; return R0.forEach((r) => r.up && hello(r)); } if (m.hub) LINK.hubI = m.hub;
    if (m.all && ok(m.all)) { const me = LINK.P[LINK.me] || {}; LINK.P = { [LINK.me]: me }; for (const k in m.all) if (k !== LINK.me && ok(m.all[k])) LINK.P[k] = m.all[k]; LINK.n = m.n || 0; const first = !LINK.joined; LINK.joined = true; if (first) settle(); return fire(); } if (!LINK.joined) return;
    if (typeof m.x === 'string' && m.x !== LINK.me) delete LINK.P[m.x]; if (m.u && typeof m.u === 'object') { const old = m.n < LINK.n; LINK.n = Math.max(LINK.n, m.n || 0); for (const k in m.u) if (k !== LINK.me && ok(m.u[k])) { if (old) delete m.u[k].g; Object.assign(LINK.P[k] || (LINK.P[k] = {}), m.u[k]); } } if (m.x || m.u) fire(); };
  const got = (r, t, m) => { if (LINK.hub) { if (t === 'h' && typeof m.f === 'string' && /^g[a-z0-9]{6,14}$/.test(m.f)) fromGuest(m.f, m, r); if (t === 'b' && m.hub && m.hub !== inst && (m.t < LINK.born || m.t === LINK.born && m.hub < inst)) sit(false); } else if (t === 'a' || t === 'g/' + LINK.me) { if (!LINK.via || !LINK.via.up || m.all) LINK.via = r; if (r === LINK.via || m.x) fromHub(m); } };
  const settle = () => { LINK.st = 'on'; if (LINK.ready) { const f = LINK.ready; LINK.ready = null; f(room); } else LINK.enter(); quick(); };

  /* the quick direct way, tried quietly in the background */
  const quick = () => { if (window.HS_NODIRECT || LINK.pj || !window.RTCPeerConnection) return; const go = () => { const p = LINK.pj = new Peer(undefined, Object.assign({ debug: 0 }, window.HS_PEER || {})); p.on('error', () => {}); p.on('open', (i) => { if (LINK.hub) room.presence({ pj: i }); else dial(); }); p.on('connection', (c) => { const k = c.metadata && c.metadata.id; if (!LINK.hub || !LINK.G[k]) return c.close(); c.on('open', () => { if (LINK.G[k]) { LINK.G[k].dc = c; dsend(c, { all: LINK.P, n: ++seq }); } }); c.on('data', (m) => { if (m && typeof m === 'object' && LINK.G[k]) fromGuest(k, m); }); c.on('close', () => { if (LINK.G[k] && LINK.G[k].dc === c) LINK.G[k].dc = null; }); c.on('error', () => {}); }); p.on('disconnected', () => setTimeout(() => { try { if (!p.destroyed && p.disconnected) p.reconnect(); } catch (e) {} }, 4000)); };
    if (window.Peer) return go(); LINK.pj = 1; const s = document.createElement('script'); s.src = 'https://cdn.jsdelivr.net/npm/peerjs@1.5.5/dist/peerjs.min.js'; s.onload = () => { LINK.pj = null; go(); }; s.onerror = () => {}; document.head.append(s); };
  const dial = () => { const h = LINK.P[hubId()], p = LINK.pj; if (LINK.hub || !h || typeof h.pj !== 'string' || !p || !p.open || LINK.dc && LINK.dcTo === h.pj) return; LINK.dcTo = h.pj; let c; try { c = p.connect(h.pj, { reliable: true, serialization: 'json', metadata: { id: LINK.me } }); } catch (e) { return; } LINK.dc = c; c.on('data', (m) => { if (m && typeof m === 'object') fromHub(m); }); c.on('close', () => { if (LINK.dc === c) LINK.dc = null; }); c.on('error', () => {}); };

  /* ---------- sit down: as the one who keeps the room, or as a guest ---------- */
  const sit = (hub) => { const mine = Object.assign({}, LINK.P[LINK.me] || {}, { g: null, pj: undefined }); LINK.hub = hub; LINK.born = Date.now(); LINK.me = hub ? hubId() : 'g' + inst; LINK.P = { [LINK.me]: mine }; LINK.G = {}; LINK.joined = false; LINK.via = null; LINK.dc = null; LINK.dcTo = ''; LINK.heard = Date.now(); LINK.sat = Date.now(); if (LINK.pj && LINK.pj.destroy) { try { LINK.pj.destroy(); } catch (e) {} LINK.pj = null; } if (hub) { store.set(LINK.code); try { history.replaceState(null, '', '#' + LINK.code); } catch (e) {} } for (const r of R0) if (r.up) { r.up = false; r.listen(); } if (NET.room) { if (NET.host) { NET.host = null; } NET.me = LINK.me; if (hub) LINK.enter(); } LINK.show && LINK.show(); };
  LINK.enter = () => { if (!NET.room) return; NET.me = LINK.me; NET.gone = 0; if (LINK.hub) { NET.host = LINK.me; NET.set({ n: NET.name(), rm: LINK.me, mp: S.map, gm: MODE.sel, sk: S.stake, se: S.seats, inv: null, g: null }); } else { NET.host = hubId(); NET.set({ n: NET.name(), rm: hubId(), inv: null }); } FUN.tell(); NET.draw(); LINK.show && LINK.show(); };
  LINK.go = () => { if (LINK.began) return; LINK.began = true; sit(!LINK.guest); R0 = RELAY.map(relay); R0.forEach((r) => r.open()); };
  /* another room, by number */
  LINK.join = (c) => { c = String(c).toUpperCase(); if (!/^[A-Z0-9]{5}$/.test(c) || c === LINK.code) return false; if (LINK.hub) R0.forEach((r) => r.send('a', { bye: 1 })); R0.forEach((r) => r.cut()); LINK.code = c; LINK.guest = true; LINK.st = 'conn'; try { history.replaceState(null, '', '#' + c); } catch (e) {} if (!LINK.began) LINK.go(); else { sit(false); R0.forEach((r) => { r.wait = 800; r.open(); }); } return true; };

  /* signs of life. Somebody who only looked at Telegram for a moment comes back to the same room */
  let beat = Date.now(); const wake = () => { for (const r of R0) if (!r.ws) { r.wait = 800; r.open(); } if (!LINK.hub) for (const r of R0) if (r.up) hello(r); };
  setInterval(() => { if (!LINK.began) return; const t = Date.now(), slept = t - beat > 6000; beat = t; if (slept) { LINK.heard = t; for (const k in LINK.G) LINK.G[k].heard = t; wake(); }
    LINK.c = (LINK.c || 0) + 1; if (LINK.c % 10 === 0) R0.forEach((r) => r.ping());
    if (LINK.hub) { for (const r of R0) { r.send('a', { hub: inst }); r.send('b', { hub: inst, t: LINK.born }); } for (const k in LINK.G) if (t - LINK.G[k].heard > (S.on ? 12000 : 25000)) gone(k); }
    else { if (LINK.joined && t - LINK.heard < 7000) LINK.via && LINK.via.send('h', { f: LINK.me, hi: 1 }); else for (const r of R0) if (r.up) hello(r); dial();
      if (LINK.joined && t - LINK.heard > (LINK.left ? 3000 : 25000) + (parseInt(inst.slice(0, 2), 36) % 20) * 150) { LINK.guest = false; sit(true); } } LINK.show && LINK.show(); }, 2000);
  document.addEventListener('visibilitychange', () => { if (!document.hidden && LINK.began) wake(); }); addEventListener('online', () => LINK.began && wake()); addEventListener('pagehide', () => { if (LINK.hub) R0.forEach((r) => r.send('a', { bye: 1 })); else if (LINK.via) LINK.via.send('h', { f: LINK.me, bye: 1 }); });
  addEventListener('hashchange', () => { const h = inHash(); if (h && h !== LINK.code) { LINK.join(h); NET.open(); } });
  window.claude = { use: (n) => n === 'room' ? new Promise((y) => { LINK.ready = (r) => { y(r); setTimeout(LINK.enter, 50); }; }) : Promise.resolve(null) };

  /* ---------- the friends screen: a number, a link, and one line that always says what to do ---------- */
  const X = { am: { code: 'የክፍል ቁጥር', send: 'ሊንክ ላክ', ok: 'ተቀድቷል ✓', or: 'የጓደኛህ ቁጥር አለህ?', join: 'ግባ', conn: 'በመገናኘት ላይ…', bad: 'ኢንተርኔት የለም። እንደገና እየሞከርኩ ነው…', wait: '1. ሊንኩን ላክ   2. ጓደኛህ ሲገባ ተጫወት ንካ', in: (n) => '✓ ' + n + ' ገብቷል! አሁን ተጫወት ንካ', host: 'ጓደኛህ ጨዋታውን እስኪከፍት እየጠበቅን ነው…', me: '✓ ገብተሃል! ጓደኛህ ሲጀምር ይጀምራል', away: 'ጓደኛህ ለጊዜው ወጥቷል፣ ይመለሳል…', msg: 'ከእኔ ጋር Hide & Sike ተጫወት! የክፍል ቁጥር ' },
    en: { code: 'Room number', send: 'Send link', ok: 'Copied ✓', or: 'Have a friend\'s number?', join: 'Join', conn: 'Connecting…', bad: 'No internet. Trying again…', wait: '1. Send the link   2. When your friend is in, tap play', in: (n) => '✓ ' + n + ' joined! Tap play now', host: 'Waiting for your friend to open the game…', me: '✓ You are in! It starts when your friend taps play', away: 'Your friend is away for a moment…', msg: 'Play Hide & Sike with me! Room number ' } }, x = (k) => X[L][k];
  LINK.ui = () => { for (const l of ['am', 'en']) Object.assign(W[l], { shareP: '', nobody: '', off: '' });
    const w = document.createElement('div'); w.id = 'lnk'; w.innerHTML = '<small></small><b></b><button type="button" id="lnkS"></button><p id="lnkT"></p><form id="lnkF"><small></small><input inputmode="numeric" maxlength="5" autocomplete="off" placeholder="12345"><button type="submit"></button></form>'; const [sm, num, btn, st, fm] = w.children, inp = fm.children[1];
    const label = (t) => { btn.innerHTML = svg('send'); const s = document.createElement('span'); s.textContent = t; btn.append(s); };
    LINK.words = () => { sm.textContent = x('code'); label(x('send')); fm.children[0].textContent = x('or'); fm.children[2].textContent = x('join'); LINK.show(); };
    LINK.show = () => { num.textContent = LINK.code; const up = R0.some((r) => r.up), o = Object.keys(LINK.G).map((k) => LINK.P[k]).filter((p) => p && p.n), t = !up ? (Date.now() - (LINK.sat || Date.now()) > 9000 ? x('bad') : x('conn')) : LINK.hub ? (o.length ? x('in')(o.map((p) => String(p.n).slice(0, 12)).join(', ')) : x('wait')) : !LINK.joined ? x('host') : Date.now() - LINK.heard > 7000 ? x('away') : x('me'); if (st.textContent !== t) st.textContent = t; st.className = t[0] === '✓' ? 'ok' : ''; if (LINK.hub && o.length > (LINK.had || 0) && !S.on) { SFX.got(2); au(); } LINK.had = o.length; w.classList.toggle('guest', !LINK.hub && !!LINK.joined); };
    btn.onclick = async () => { au(); const u = url(); try { if (navigator.share && !matchMedia('(pointer:fine)').matches) return await navigator.share({ title: 'Hide & Sike', text: x('msg') + LINK.code, url: u }); } catch (e) { if (e && e.name === 'AbortError') return; } try { await navigator.clipboard.writeText(u); label(x('ok')); } catch (e) { label(u); } setTimeout(() => label(x('send')), 2500); };
    fm.onsubmit = (e) => { e.preventDefault(); au(); inp.blur(); if (LINK.join(inp.value.trim())) inp.value = ''; else SFX.bad(); };
    document.body.classList.add('linked'); document.querySelector('claude-share').replaceWith(w); LINK.words(); $('pals').addEventListener('click', () => { if (!LINK.began) LINK.go(); else if (!NET.host && (LINK.hub || LINK.joined)) LINK.enter(); }); if (LINK.guest) { LINK.go(); setTimeout(() => { if (!S.on) NET.open(); }, 300); } };
}
