/* CozyLink: the private peer-to-peer link between two people.
 * Shared by the extension (offscreen page) and the phone/companion app, so both behave identically.
 * Free PeerJS broker only introduces the two devices; data then flows directly, encrypted. */
class CozyLink {
  constructor(o) {
    this.uid = o.uid || null;
    this.ice = o.ice || CozyLink.ICE;
    this.peerOpts = o.peerOpts || {};
    this.cb = Object.assign({ status() {}, data() {}, rtt() {}, intruder() {}, moved() {} }, o.on || {});
    this.room = this.lastRoom = this.hostId = this.peer = this.conn = this.role = this.timer = null;
    this.gen = 0; this.lastRx = 0; this.tries = 0; this.connUid = null;
    this.hbT = setInterval(() => this._heartbeat(), 4000);
  }
  static async roomId(code) {
    const buf = await crypto.subtle.digest('SHA-256', new TextEncoder().encode('cozy-watch:' + code));
    return 'cw-' + [...new Uint8Array(buf)].slice(0, 12).map((b) => b.toString(16).padStart(2, '0')).join('');
  }
  get connected() { return !!(this.conn && this.conn.open); }
  _alive() { return this.conn && this.conn.open && Date.now() - this.lastRx < CozyLink.STALE; }
  _peer(id) { const o = Object.assign({ debug: 0, config: { iceServers: this.ice } }, this.peerOpts); return id ? new Peer(id, o) : new Peer(o); }

  async start(room, ice) {
    const newIce = Array.isArray(ice) && ice.length ? ice : this.ice;
    if (room && room === this.room && this.peer && JSON.stringify(newIce) === JSON.stringify(this.ice)) return;
    this._stop(true); this.ice = newIce;
    this.room = this.lastRoom = room || null;
    if (!this.room) return;
    this.hostId = await CozyLink.roomId(this.room);
    this._host(this.gen);
  }
  resume() { return this.start(this.lastRoom); }
  stop() { this._stop(); this.room = null; }
  send(d) { if (this.conn && this.conn.open) { try { this.conn.send(d); } catch {} } }

  _stop(quiet) {
    this.gen++; clearTimeout(this.timer);
    const c = this.conn, p = this.peer;
    this.conn = this.peer = this.role = this.connUid = null; this.tries = 0;
    try { c && c.close(); } catch {}
    try { p && p.destroy(); } catch {}
    if (!quiet) this.cb.status(false);
  }
  _restart(g) {
    if (g !== this.gen) return;
    const room = this.room;
    this._stop(); this.room = room;
    this.timer = setTimeout(() => this.room && this._host(this.gen), 2000);
  }
  _stepAside() { // my other device took over this session
    this._stop(); this.room = null; this.cb.moved();
  }

  _adopt(c, g, helloUid) {
    const opened = () => {
      if (g !== this.gen) return c.close();
      this.conn = c; this.lastRx = Date.now(); this.tries = 0;
      if (helloUid !== undefined) this.connUid = helloUid;
      try { c.send({ __hello: this.uid }); } catch {}
      this.cb.status(true);
    };
    c.on('data', (d) => {
      this.lastRx = Date.now();
      if (d && d.__hb) return c.open && c.send({ __pong: d.__hb });
      if (d && d.__pong) return this.cb.rtt(Date.now() - d.__pong);
      if (d && d.__hello !== undefined) { this.connUid = d.__hello; return; }
      if (d && d.__moved) { this._stop(); this.room = null; return this.cb.moved(); } // told: my other device replaced me
      this.cb.data(d);
    });
    c.on('close', () => {
      if (this.conn !== c) return;
      this.conn = null; this.cb.status(false);
      if (this.role === 'guest') this._retryGuest(g);
    });
    c.on('error', () => {});
    if (c.open) opened(); else c.on('open', opened);
  }
  _incoming(c, g) { // wait for "who are you" before deciding
    let done = false;
    const decide = (uid) => {
      if (done) return; done = true;
      if (g !== this.gen) return c.close();
      if (uid && uid === this.uid) return this._stepAside();                        // my own other device: it takes over
      if (this._alive() && !(uid && uid === this.connUid)) { c.close(); return this.cb.intruder(); } // a stranger while paired
      const old = this.conn; this.conn = null;                                       // free slot, or their newer device replaces their older one
      if (old) { try { old.send({ __moved: 1 }); } catch {} setTimeout(() => { try { old.close(); } catch {} }, 200); }
      this._adopt(c, g, uid);
    };
    c.on('data', (d) => { if (d && d.__hello !== undefined) decide(d.__hello); });
    setTimeout(() => decide(undefined), 2500);
  }
  _host(g) {
    this.role = 'host';
    const p = (this.peer = this._peer(this.hostId));
    p.on('connection', (c) => (g !== this.gen ? c.close() : this._incoming(c, g)));
    p.on('error', (e) => {
      if (g !== this.gen) return;
      if (e.type === 'unavailable-id') { p.destroy(); this._guest(g); } else this._restart(g);
    });
    p.on('disconnected', () => { if (g === this.gen && !p.destroyed) p.reconnect(); });
  }
  _guest(g) {
    this.role = 'guest';
    const p = (this.peer = this._peer());
    p.on('open', () => {
      if (g !== this.gen) return;
      this._adopt(p.connect(this.hostId, { reliable: true }), g);
      this.timer = setTimeout(() => g === this.gen && !this.connected && this._retryGuest(g), 8000);
    });
    p.on('error', () => g === this.gen && this._restart(g));
    p.on('disconnected', () => { if (g === this.gen && !p.destroyed) p.reconnect(); });
  }
  _retryGuest(g) { // PeerJS drops a data connection on any short ICE blip: reconnect on the same peer first
    clearTimeout(this.timer);
    this.timer = setTimeout(() => {
      if (g !== this.gen || this.role !== 'guest') return;
      if (++this.tries > 4) return this._restart(g);
      if (this.peer && !this.peer.destroyed && !this.peer.disconnected) {
        this._adopt(this.peer.connect(this.hostId, { reliable: true }), g);
        this.timer = setTimeout(() => g === this.gen && !this.connected && this._retryGuest(g), 8000);
      } else this._restart(g);
    }, 1200);
  }
  _heartbeat() {
    if (!this.conn || !this.conn.open) return;
    if (Date.now() - this.lastRx > CozyLink.STALE) {
      const c = this.conn; this.conn = null; this.cb.status(false);
      try { c.close(); } catch {}
      if (this.role === 'guest') this._retryGuest(this.gen);
      return;
    }
    try { this.conn.send({ __hb: Date.now() }); } catch {}
  }
}
CozyLink.STALE = 14000;
CozyLink.ICE = [
  { urls: 'stun:stun.l.google.com:19302' },
  { urls: ['turn:eu-0.turn.peerjs.com:3478', 'turn:us-0.turn.peerjs.com:3478'], username: 'peerjs', credential: 'peerjsp' }
];
if (typeof self !== 'undefined') self.CozyLink = CozyLink;
