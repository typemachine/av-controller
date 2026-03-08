#!/usr/bin/env node
// bridge.js v2 — AV Controller Bridge
// Single TCP connection per device, WebSocket hub, full state broadcast

const { WebSocketServer } = require('ws');
const net        = require('net');
const http       = require('http');
const https      = require('https');
const fs         = require('fs');
const url        = require('url');
const path       = require('path');
const { execFile } = require('child_process');

const PORT        = 8765;
const CONFIG_FILE = path.join(__dirname, 'config.json');

// ── Config ────────────────────────────────────────────────────────────────────

const MDA_ZONES = 4; // MDX-8 supports zones 1–4

const DEFAULT_CONFIG = {
  anthem:      { host: '192.168.1.165', port: 14999, name: 'Anthem MRX 540' },
  mda:         { host: '192.168.1.216', port: 14999, name: 'MartinLogan MDA-8' },
  zoneNames:   { '1':'Zone 1','2':'Zone 2','3':'Zone 3','4':'Zone 4' },
  hiddenZones: [],
  customZones: [],
  presets:     []
};

function loadConfig() {
  try {
    if (fs.existsSync(CONFIG_FILE)) {
      const saved = JSON.parse(fs.readFileSync(CONFIG_FILE, 'utf8'));
      return {
        anthem:      { ...DEFAULT_CONFIG.anthem,    ...saved.anthem },
        mda:         { ...DEFAULT_CONFIG.mda,       ...saved.mda },
        zoneNames:   { ...DEFAULT_CONFIG.zoneNames, ...(saved.zoneNames || {}) },
        hiddenZones: saved.hiddenZones || [],
        customZones: saved.customZones || [],
        presets:     saved.presets     || []
      };
    }
  } catch (e) { console.error('Config load error:', e.message); }
  return JSON.parse(JSON.stringify(DEFAULT_CONFIG));
}

function saveConfig() {
  try { fs.writeFileSync(CONFIG_FILE, JSON.stringify(cfg, null, 2)); }
  catch (e) { console.error('Config save error:', e.message); }
}

let cfg = loadConfig();

// ── Live state ────────────────────────────────────────────────────────────────

const state = {
  anthem: { connected: false, power: false, muted: false, volume: -30, input: 1 },
  mda: {
    connected: false,
    zones: Array.from({ length: MDA_ZONES }, (_, i) => ({
      number: i + 1, volume: 50, muted: false, powered: false
    }))
  }
};

let activePresetId = null;

// ── TCP connections ───────────────────────────────────────────────────────────

const sockets  = { anthem: null, mda: null };
const buffers  = { anthem: '',   mda: ''   };
const retimers = { anthem: null, mda: null };

function tcpConnect(device) {
  if (retimers[device]) { clearTimeout(retimers[device]); retimers[device] = null; }
  if (sockets[device])  { try { sockets[device].destroy(); } catch(_){} sockets[device] = null; }

  const { host, port } = cfg[device];
  console.log(`[${device.toUpperCase()}] Connecting → ${host}:${port}`);

  const sock = new net.Socket();
  sockets[device] = sock;
  buffers[device] = '';

  sock.connect(port, host, () => {
    console.log(`[${device.toUpperCase()}] TCP connected`);
    state[device].connected = true;
    broadcast({ type: 'deviceStatus', device, connected: true });
    queryAll(device);
  });

  sock.on('data', buf => {
    buffers[device] += buf.toString('utf8');
    const parts = buffers[device].split(';');
    buffers[device] = parts.pop(); // keep partial tail
    parts.forEach(t => { t = t.trim(); if (t) handleTCPMsg(device, t); });
  });

  sock.on('error', err => {
    console.error(`[${device.toUpperCase()}] TCP error: ${err.message}`);
    tcpDisconnect(device);
  });

  sock.on('close', () => {
    console.log(`[${device.toUpperCase()}] TCP closed`);
    tcpDisconnect(device);
  });
}

function tcpDisconnect(device) {
  sockets[device] = null;
  state[device].connected = false;
  broadcast({ type: 'deviceStatus', device, connected: false });
  if (!retimers[device]) {
    retimers[device] = setTimeout(() => { retimers[device] = null; tcpConnect(device); }, 5000);
  }
}

function tcpSend(device, cmd) {
  const raw = cmd.endsWith(';') ? cmd : cmd + ';';
  console.log(`[${device.toUpperCase()}] ▶ ${raw.trim()}`);
  const sock = sockets[device];
  if (sock && !sock.destroyed) sock.write(raw);
  else console.warn(`[${device.toUpperCase()}] Not connected — dropped: ${raw.trim()}`);
}

function queryAll(device) {
  if (device === 'anthem') {
    tcpSend('anthem', 'Z1POW1');
    ['Z1VOL?', 'Z1MUT?', 'Z1INP?'].forEach(c => tcpSend('anthem', c));
  } else {
    tcpSend('mda', 'Z0POW1');
    for (let z = 1; z <= MDA_ZONES; z++) {
      [`Z${z}VOL?`, `Z${z}MUT?`].forEach(c => tcpSend('mda', c));
    }
  }
}

// ── Response parser ───────────────────────────────────────────────────────────

function handleTCPMsg(device, token) {
  console.log(`[${device.toUpperCase()}] ◀ ${token}`);
  let m;

  if (device === 'anthem') {
    if ((m = token.match(/^Z1VOL(-?\d+(?:\.\d+)?)$/))) {
      state.anthem.volume = parseFloat(m[1]);
      broadcast({ type: 'stateUpdate', device: 'anthem', payload: { volume: state.anthem.volume } });
    } else if ((m = token.match(/^Z1MUT(\d)$/))) {
      state.anthem.muted = m[1] === '1';
      broadcast({ type: 'stateUpdate', device: 'anthem', payload: { muted: state.anthem.muted } });
    } else if ((m = token.match(/^Z1POW(\d)$/))) {
      state.anthem.power = m[1] === '1';
      broadcast({ type: 'stateUpdate', device: 'anthem', payload: { power: state.anthem.power } });
    } else if ((m = token.match(/^Z1INP(\d+)$/))) {
      state.anthem.input = parseInt(m[1]);
      broadcast({ type: 'stateUpdate', device: 'anthem', payload: { input: state.anthem.input } });
    }
  } else {
    // Global mute notification
    if ((m = token.match(/^GMUT(\d)$/))) {
      const muted = m[1] === '1';
      for (let z = 0; z < MDA_ZONES; z++) state.mda.zones[z].muted = muted;
      broadcast({ type: 'stateUpdate', device: 'mda', payload: { zones: state.mda.zones } });
      return;
    }
    for (let z = 1; z <= MDA_ZONES; z++) {
      if ((m = token.match(new RegExp(`^Z${z}VOL(\\d+(?:\\.\\d+)?)$`)))) {
        state.mda.zones[z - 1].volume = parseFloat(m[1]);
        broadcast({ type: 'stateUpdate', device: 'mda', payload: { zones: state.mda.zones } });
        return;
      } else if ((m = token.match(new RegExp(`^Z${z}MUT(\\d)$`)))) {
        state.mda.zones[z - 1].muted = m[1] === '1';
        broadcast({ type: 'stateUpdate', device: 'mda', payload: { zones: state.mda.zones } });
        return;
      } else if ((m = token.match(new RegExp(`^Z${z}POW(\\d)$`)))) {
        state.mda.zones[z - 1].powered = m[1] === '1';
        broadcast({ type: 'stateUpdate', device: 'mda', payload: { zones: state.mda.zones } });
        return;
      }
    }
  }
}

// ── WebSocket hub ─────────────────────────────────────────────────────────────

const clients = new Set();

function broadcast(msg) {
  const data = JSON.stringify(msg);
  for (const ws of clients) {
    if (ws.readyState === 1) try { ws.send(data); } catch(_) {}
  }
}

function sendSnapshot(ws) {
  ws.send(JSON.stringify({ type: 'snapshot', state, config: cfg, activePresetId, nowPlaying }));
}

// ── Preset application ────────────────────────────────────────────────────────

function applyPreset(preset) {
  // Apply inputs first, then mute, then volume (per spec)
  for (const z of preset.zones) {
    if (z.device === 'anthem' && z.input !== undefined) {
      state.anthem.input = z.input; tcpSend('anthem', `Z1INP${z.input}`);
    } else if (z.device === 'mda' && z.zone >= 1 && z.zone <= MDA_ZONES && z.input !== undefined) {
      tcpSend('mda', `Z${z.zone}INP${z.input}`);
    }
  }
  for (const z of preset.zones) {
    if (z.device === 'anthem') {
      if (z.muted  !== undefined) { state.anthem.muted  = z.muted;  tcpSend('anthem', `Z1MUT${z.muted  ? 1 : 0}`); }
      if (z.volume !== undefined) { state.anthem.volume = z.volume; tcpSend('anthem', `Z1VOL${z.volume}`); }
    } else if (z.device === 'mda' && z.zone && z.zone >= 1 && z.zone <= MDA_ZONES) {
      const idx = z.zone - 1;
      if (z.muted  !== undefined) { state.mda.zones[idx].muted  = z.muted;  tcpSend('mda', `Z${z.zone}MUT${z.muted  ? 1 : 0}`); }
      if (z.volume !== undefined) { state.mda.zones[idx].volume = z.volume; tcpSend('mda', `Z${z.zone}VOL${z.volume}`); }
    }
  }
  activePresetId = preset.id;
  broadcast({ type: 'stateUpdate', device: 'anthem', payload: { ...state.anthem } });
  broadcast({ type: 'stateUpdate', device: 'mda',    payload: { zones: state.mda.zones } });
  broadcast({ type: 'presetApplied', presetId: preset.id });
}

// ── Now Playing (Apple Music) ─────────────────────────────────────────────────

const nowPlaying = { track: null, artist: null, album: null, artworkUrl: null };
let _lastTrackKey = '';

function fetchArtwork(artist, album, cb) {
  const term = encodeURIComponent(`${artist} ${album}`);
  https.get(`https://itunes.apple.com/search?term=${term}&entity=album&limit=1&media=music`, res => {
    let body = '';
    res.on('data', d => body += d);
    res.on('end', () => {
      try {
        const result = JSON.parse(body).results?.[0];
        cb(result?.artworkUrl100?.replace('100x100bb', '600x600bb') || null);
      } catch { cb(null); }
    });
  }).on('error', () => cb(null));
}

function pollNowPlaying() {
  execFile('osascript', [
    '-e', 'tell application "Music"',
    '-e', 'if player state is playing then',
    '-e', 'return (get artist of current track) & "||" & (get album of current track) & "||" & (get name of current track)',
    '-e', 'end if',
    '-e', 'end tell'
  ], (err, stdout) => {
    const raw = stdout?.trim();
    if (err || !raw) {
      if (nowPlaying.track !== null) {
        nowPlaying.track = nowPlaying.artist = nowPlaying.album = nowPlaying.artworkUrl = null;
        broadcast({ type: 'nowPlaying', ...nowPlaying });
      }
      setTimeout(pollNowPlaying, 3000);
      return;
    }
    const [artist, album, track] = raw.split('||').map(s => s.trim());
    const key = `${artist}||${album}`;
    if (key === _lastTrackKey) { setTimeout(pollNowPlaying, 3000); return; }
    _lastTrackKey = key;
    nowPlaying.artist = artist; nowPlaying.album = album; nowPlaying.track = track;
    fetchArtwork(artist, album, artworkUrl => {
      nowPlaying.artworkUrl = artworkUrl;
      broadcast({ type: 'nowPlaying', ...nowPlaying });
      setTimeout(pollNowPlaying, 3000);
    });
  });
}

// ── HTTP + WebSocket server ───────────────────────────────────────────────────

const httpServer = http.createServer((req, res) => {
  const { pathname } = url.parse(req.url);
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
  if (req.method === 'OPTIONS') { res.writeHead(204); res.end(); return; }

  if (req.method === 'GET' && (pathname === '/' || pathname === '/index.html')) {
    try {
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
      res.end(fs.readFileSync(path.join(__dirname, 'index.html')));
    } catch { res.writeHead(404); res.end('index.html not found'); }
    return;
  }
  res.writeHead(404); res.end();
});

const wss = new WebSocketServer({ server: httpServer });

wss.on('connection', ws => {
  clients.add(ws);
  console.log(`[WS] +client (${clients.size} total)`);
  broadcast({ type: 'viewers', count: clients.size });
  sendSnapshot(ws);

  ws.on('message', raw => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch { return; }

    switch (msg.type) {

      case 'command':
        if (!msg.device || !msg.command) break;
        activePresetId = null;
        broadcast({ type: 'presetCleared' });
        tcpSend(msg.device, msg.command);
        break;

      case 'applyPreset': {
        const p = cfg.presets.find(x => x.id === msg.presetId);
        if (p) applyPreset(p);
        break;
      }

      case 'saveDeviceConfig':
        if (msg.anthem) { cfg.anthem = { ...cfg.anthem, ...msg.anthem }; tcpConnect('anthem'); }
        if (msg.mda)    { cfg.mda    = { ...cfg.mda,    ...msg.mda    }; tcpConnect('mda'); }
        saveConfig();
        broadcast({ type: 'configUpdate', config: cfg });
        break;

      case 'saveZoneNames':
        if (msg.names) {
          cfg.zoneNames = { ...cfg.zoneNames, ...msg.names };
          saveConfig();
          broadcast({ type: 'configUpdate', config: cfg });
        }
        break;

      case 'saveHiddenZones':
        cfg.hiddenZones = Array.isArray(msg.hiddenZones) ? msg.hiddenZones : [];
        saveConfig();
        broadcast({ type: 'configUpdate', config: cfg });
        break;

      case 'savePreset': {
        if (!msg.preset?.id) break;
        const idx = cfg.presets.findIndex(p => p.id === msg.preset.id);
        if (idx >= 0) cfg.presets[idx] = msg.preset; else cfg.presets.push(msg.preset);
        saveConfig();
        broadcast({ type: 'configUpdate', config: cfg });
        break;
      }

      case 'deletePreset':
        cfg.presets = cfg.presets.filter(p => p.id !== msg.presetId);
        if (activePresetId === msg.presetId) { activePresetId = null; broadcast({ type: 'presetCleared' }); }
        saveConfig();
        broadcast({ type: 'configUpdate', config: cfg });
        break;

      case 'saveCustomZone': {
        if (!msg.customZone?.id) break;
        const idx = cfg.customZones.findIndex(z => z.id === msg.customZone.id);
        if (idx >= 0) cfg.customZones[idx] = msg.customZone; else cfg.customZones.push(msg.customZone);
        saveConfig();
        broadcast({ type: 'configUpdate', config: cfg });
        break;
      }

      case 'deleteCustomZone':
        cfg.customZones = cfg.customZones.filter(z => z.id !== msg.id);
        saveConfig();
        broadcast({ type: 'configUpdate', config: cfg });
        break;

      case 'reconnectAll':
        tcpConnect('anthem');
        tcpConnect('mda');
        break;
    }
  });

  ws.on('close', () => {
    clients.delete(ws);
    console.log(`[WS] -client (${clients.size} total)`);
    broadcast({ type: 'viewers', count: clients.size });
  });

  ws.on('error', err => {
    console.error('[WS] client error:', err.message);
    clients.delete(ws);
  });
});

httpServer.on('error', err => {
  console.error('Server error:', err.message);
  if (err.code === 'EADDRINUSE') { console.error(`Port ${PORT} already in use`); process.exit(1); }
});

httpServer.listen(PORT, () => {
  console.log(`\n╔══════════════════════════════════════════╗`);
  console.log(`║   AV Controller v2 — Bridge Server      ║`);
  console.log(`║   http://localhost:${PORT}                ║`);
  console.log(`╚══════════════════════════════════════════╝\n`);
  console.log(`Anthem: ${cfg.anthem.host}:${cfg.anthem.port}`);
  console.log(`MDA-8:  ${cfg.mda.host}:${cfg.mda.port}\n`);
  tcpConnect('anthem');
  tcpConnect('mda');
  pollNowPlaying();
});

process.on('SIGINT', () => {
  console.log('\nShutting down…');
  Object.values(sockets).forEach(s => { if (s) try { s.destroy(); } catch(_){} });
  httpServer.close(() => process.exit(0));
});
