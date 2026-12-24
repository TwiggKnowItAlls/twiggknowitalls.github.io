// Shared by the big screen (index.html) and the phones (play.html).
// 1) KiaNet: live messages between them. No server of our own and no accounts: messages go through
//    free public MQTT relays. Every message is sent through all of them at once and duplicates are
//    dropped, so the game keeps working while at least one relay is up.
//    Messages are encrypted with a key made from the room code.
// 2) kiaFace: the cartoon contestants.

const KIA_RELAYS = [
  'wss://broker.emqx.io:8084/mqtt',
  'wss://broker.hivemq.com:8884/mqtt',
  'wss://test.mosquitto.org:8081/mqtt',
];

const KiaNet = {
  LETTERS: 'BCDFGHJKMNPQRSTVWXZ', // no vowels (no accidental words), no L

  newCode() {
    return [...crypto.getRandomValues(new Uint32Array(4))].map(n => this.LETTERS[n % this.LETTERS.length]).join('');
  },
  id() {
    return [...crypto.getRandomValues(new Uint8Array(9))].map(b => b.toString(16).padStart(2, '0')).join('');
  },

  // role: 'host' or 'player'. onMsg(object) for each message, onStatus(number of relays connected).
  async open(code, role, onMsg, onStatus = () => {}) {
    const te = new TextEncoder(), td = new TextDecoder();
    const base = await crypto.subtle.importKey('raw', te.encode(code), 'PBKDF2', false, ['deriveBits']);
    const bits = new Uint8Array(await crypto.subtle.deriveBits(
      { name: 'PBKDF2', hash: 'SHA-256', salt: te.encode('know-it-alls/1'), iterations: 100000 }, base, 384));
    const room = [...bits.slice(0, 16)].map(b => b.toString(16).padStart(2, '0')).join('');
    const key = await crypto.subtle.importKey('raw', bits.slice(16), 'AES-GCM', false, ['encrypt', 'decrypt']);
    const topics = { host: `kia1/${room}/h`, player: `kia1/${room}/p` };
    const hear = topics[role], speak = topics[role === 'host' ? 'player' : 'host'];

    // --- just enough MQTT 3.1.1 (QoS 0) for this game
    const str = s => { const b = te.encode(s); return [b.length >> 8, b.length & 255, ...b]; };
    const packet = (type, head, body = new Uint8Array(0)) => {
      let n = head.length + body.length; const len = [];
      do { let d = n % 128; n = Math.floor(n / 128); if (n) d |= 128; len.push(d); } while (n);
      const out = new Uint8Array(1 + len.length + head.length + body.length);
      out.set([type, ...len, ...head]); out.set(body, 1 + len.length + head.length);
      return out;
    };

    const seen = new Set();
    async function receive(bytes) {
      try {
        const plain = await crypto.subtle.decrypt({ name: 'AES-GCM', iv: bytes.slice(0, 12) }, key, bytes.slice(12));
        const m = JSON.parse(td.decode(plain));
        if (!m || typeof m !== 'object' || seen.has(m.$)) return;
        seen.add(m.$);
        if (seen.size > 600) for (const k of [...seen].slice(0, 300)) seen.delete(k);
        onMsg(m);
      } catch (e) { if (e instanceof TypeError || e instanceof ReferenceError) console.error(e); }
    }

    let closed = false;
    const links = KIA_RELAYS.map(url => {
      const L = { ready: false, ws: null, tries: 0, last: 0, timer: 0 };
      L.start = () => {
        clearTimeout(L.timer);
        if (closed) return;
        let buf = new Uint8Array(0), ws;
        try { ws = L.ws = new WebSocket(url, 'mqtt'); } catch { return L.retry(); }
        ws.binaryType = 'arraybuffer';
        const slow = setTimeout(() => { if (L.ws === ws && !L.ready) { L.drop(); L.retry(); } }, 9000);
        ws.onopen = () => ws.send(packet(0x10, [...str('MQTT'), 4, 2, 0, 40, ...str('kia' + KiaNet.id().slice(0, 16))]));
        ws.onmessage = e => {
          if (L.ws !== ws) return;
          L.last = Date.now();
          const add = new Uint8Array(e.data), all = new Uint8Array(buf.length + add.length);
          all.set(buf); all.set(add, buf.length); buf = all;
          for (;;) { // a frame can hold several packets, or part of one
            let n = 0, p = 1, mul = 1, d;
            do { if (p >= buf.length) return; d = buf[p++]; n += (d & 127) * mul; mul *= 128; } while (d & 128);
            if (buf.length < p + n) return;
            const type = buf[0] >> 4, body = buf.slice(p, p + n);
            buf = buf.slice(p + n);
            if (type === 2) { if (body[1] === 0) ws.send(packet(0x82, [0, 1, ...str(hear), 0])); else ws.close(); }
            else if (type === 9) { clearTimeout(slow); L.ready = true; L.tries = 0; status(); }
            else if (type === 3) receive(body.slice(2 + (body[0] << 8 | body[1])));
          }
        };
        ws.onclose = () => { clearTimeout(slow); if (L.ws === ws) { L.drop(); L.retry(); } };
      };
      L.drop = () => { const ws = L.ws; L.ws = null; L.ready = false; try { ws?.close(); } catch {} status(); };
      L.retry = () => { clearTimeout(L.timer); L.timer = setTimeout(L.start, Math.min(10000, 700 * 2 ** L.tries++) + Math.random() * 300); };
      return L;
    });
    let shown = -1;
    function status() { const n = links.filter(l => l.ready).length; if (n !== shown && !closed) onStatus(shown = n); }

    const beat = setInterval(() => links.forEach(l => {
      if (!l.ready) return;
      if (Date.now() - l.last > 50000) { l.drop(); l.retry(); }
      else l.ws.send(new Uint8Array([0xC0, 0]));
    }), 18000);
    // after sleep or a network change: keep links that still answer, replace the ones that don't
    const wake = () => links.forEach(l => {
      l.tries = 0;
      if (!l.ready) { l.drop(); return l.start(); }
      const ws = l.ws, asked = Date.now(); try { ws.send(new Uint8Array([0xC0, 0])); } catch {}
      setTimeout(() => { if (l.ws === ws && l.last < asked) { l.drop(); l.start(); } }, 1500);
    });
    links.forEach(l => l.start());

    return {
      code,
      wake,
      get up() { return links.filter(l => l.ready).length; },
      async send(m) {
        const iv = crypto.getRandomValues(new Uint8Array(12));
        const body = new Uint8Array(await crypto.subtle.encrypt({ name: 'AES-GCM', iv }, key, te.encode(JSON.stringify({ ...m, $: KiaNet.id() }))));
        const all = new Uint8Array(12 + body.length); all.set(iv); all.set(body, 12);
        const p = packet(0x30, str(speak), all);
        let n = 0;
        for (const l of links) if (l.ready) try { l.ws.send(p); n++; } catch {}
        return n;
      },
      close() { closed = true; clearInterval(beat); links.forEach(l => { clearTimeout(l.timer); const w = l.ws; l.ws = null; try { w?.close(); } catch {} }); },
    };
  },
};

const kiaEsc = s => String(s).replace(/[&<>"']/g, c => '&#' + c.charCodeAt(0) + ';');
const kiaMoney = n => (n < 0 ? '-$' : '$') + Math.abs(n).toLocaleString('en-US');

const KIA_COL = ['#ff6b4a', '#4b9bff', '#ffb300', '#b768ff', '#ff7ab8', '#1fc7b2', '#8ac926', '#c9b8a8'];
const KIA_BODY = ['M50 8C80 8 94 30 94 56S78 96 50 96 6 82 6 56 20 8 50 8Z', 'M24 10H76Q92 10 92 26V80Q92 96 76 96H24Q8 96 8 80V26Q8 10 24 10Z', 'M50 6Q58 6 63 16L95 80Q100 96 84 96H16Q0 96 5 80L37 16Q42 6 50 6Z', 'M50 5L63 17 81 15 84 33 97 46 88 62 91 80 73 84 62 97 50 90 38 97 27 84 9 80 12 62 3 46 16 33 19 15 37 17Z', 'M28 12Q36 2 50 8 64 2 72 12 90 12 88 32 100 44 92 60 98 80 80 88 70 100 50 94 30 100 20 88 2 80 8 60 0 44 12 32 10 12 28 12Z', 'M10 96V46A40 38 0 0 1 90 46V96L77 86 63 96 50 86 37 96 23 86Z', 'M50 4Q60 22 78 34 94 48 94 64 92 96 50 96 8 96 6 64 6 48 22 34 40 22 50 4Z', 'M27 10H73L96 50 73 96H27L4 50Z'];
const KIA_MOUTH = {
  ok: '<path d="M38 72Q50 80 62 72" fill="none" stroke="#2a1238" stroke-width="4" stroke-linecap="round"/>',
  yay: '<path d="M34 68H66Q64 88 50 88T34 68Z" fill="#2a1238"/><path d="M42 82Q50 76 58 82 54 88 50 88T42 82Z" fill="#ff5a4e"/>',
  sad: '<path d="M38 80Q50 68 62 80" fill="none" stroke="#2a1238" stroke-width="4" stroke-linecap="round"/>',
};
let kiaFaceN = 0;
function kiaFace(i, m = 'ok') {
  const body = KIA_BODY[i % 8], col = KIA_COL[(i + (i / 8 | 0) * 3) % 8], r = i % 3 === 1 ? 6 : 15, id = 'kf' + kiaFaceN++;
  return `<svg viewBox="0 0 100 100" aria-hidden="true"><clipPath id="${id}"><path d="${body}"/></clipPath><path d="${body}" fill="${col}"/><g clip-path="url(#${id})"><path d="M78 0H100V100H20Q84 92 78 0Z" fill="#2a1238" opacity=".16"/><ellipse cx="28" cy="22" rx="14" ry="7" fill="#fff" opacity=".4" transform="rotate(-35 28 22)"/></g>${[33, 67].map(x => `<rect x="${x - 15}" y="35" width="30" height="28" rx="${r}" fill="#fff" stroke="#2a1238" stroke-width="4"/><circle cx="${x + (m === 'sad' ? 0 : 2)}" cy="${m === 'sad' ? 54 : 49}" r="5.5" fill="#2a1238"/>`).join('')}<path d="M47 47Q50 43 53 47" fill="none" stroke="#2a1238" stroke-width="4"/>${KIA_MOUTH[m]}</svg>`;
}
