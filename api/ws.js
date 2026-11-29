import http from 'node:http';
import net from 'node:net';
import { WebSocketServer } from 'ws';
import { pathToFileURL } from 'node:url';

const EXPECTED_UUID = Buffer.from(
  (process.env.VLESS_UUID || '').replace(/-/g, '').toLowerCase(),
  'hex',
);

function parseVlessHeader(buf) {
  if (buf.length < 18) return null;
  if (buf[0] !== 0x00) throw new Error('unsupported VLESS version');
  if (EXPECTED_UUID.length !== 16 || !buf.subarray(1, 17).equals(EXPECTED_UUID)) {
    throw new Error('UUID mismatch');
  }
  let idx = 18 + buf[17];
  if (buf.length < idx + 4) return null;
  const command = buf[idx++];
  if (command !== 0x01) throw new Error('only TCP (command 1) is supported');
  const port = buf.readUInt16BE(idx);
  idx += 2;
  const atyp = buf[idx++];
  let host;
  if (atyp === 0x01) {
    if (buf.length < idx + 4) return null;
    host = [...buf.subarray(idx, idx + 4)].join('.');
    idx += 4;
  } else if (atyp === 0x03) {
    if (buf.length < idx + 1) return null;
    const len = buf[idx++];
    if (buf.length < idx + len) return null;
    host = buf.subarray(idx, idx + len).toString('utf8');
    idx += len;
  } else if (atyp === 0x04) {
    if (buf.length < idx + 16) return null;
    const groups = [];
    for (let i = 0; i < 8; i++) groups.push(buf.readUInt16BE(idx + i * 2).toString(16));
    host = groups.join(':');
    idx += 16;
  } else {
    throw new Error('unknown address type');
  }
  return { host, port, payload: buf.subarray(idx) };
}

function handleConnection(ws, req) {
  console.log('[vless] ws connection headers:', JSON.stringify(req && req.headers));
  let remote = null;
  let headerParsed = false;
  let headerChunks = [];
  let headerBytes = 0;
  let responseHeaderSent = false;
  let closed = false;

  const closeBoth = () => {
    if (closed) return;
    closed = true;
    try { ws.close(); } catch {}
    if (remote) remote.destroy();
  };

  ws.on('message', (data) => {
    if (closed) return;
    const chunk = Buffer.isBuffer(data) ? data : Buffer.from(data);

    if (headerParsed) {
      if (remote && !remote.destroyed) remote.write(chunk);
      return;
    }

    headerChunks.push(chunk);
    headerBytes += chunk.length;
    console.log('[vless] msg', chunk.length, 'bytes');
    if (headerBytes > 64 * 1024) return closeBoth();

    let parsed;
    try {
      parsed = parseVlessHeader(Buffer.concat(headerChunks));
    } catch (e) {
      console.log('[vless] parse error', e && e.message);
      return closeBoth();
    }
    if (!parsed) { console.log('[vless] header incomplete'); return; }
    console.log('[vless] dialing', parsed.host, parsed.port, 'payload', parsed.payload.length);
    headerParsed = true;
    headerChunks = [];

    remote = net.connect({ host: parsed.host, port: parsed.port });
    remote.on('connect', () => console.log('[vless] remote connected'));
    remote.on('end', () => console.log('[vless] remote end'));
    remote.on('data', (remoteChunk) => {
      if (ws.readyState !== ws.OPEN) return closeBoth();
      if (!responseHeaderSent) {
        responseHeaderSent = true;
        ws.send(Buffer.concat([Buffer.from([0x00, 0x00]), remoteChunk]));
      } else {
        ws.send(remoteChunk);
      }
    });
    remote.on('error', (e) => { console.log('[vless] remote error', e && e.message); closeBoth(); });
    remote.on('close', closeBoth);
    if (parsed.payload.length) remote.write(parsed.payload);
  });

  ws.on('close', (code, reason) => { console.log('[vless] ws close', code, String(reason)); closeBoth(); });
  ws.on('error', (err) => { console.log('[vless] ws error', err && err.message); closeBoth(); });
}

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'content-type': 'text/plain; charset=utf-8' });
  res.end('ok\n');
});

const wss = new WebSocketServer({ server });
wss.on('connection', handleConnection);

export default server;

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  const port = Number(process.env.PORT || 8080);
  server.listen(port, () => console.log(`listening on :${port}`));
}
