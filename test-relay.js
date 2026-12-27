import assert from "node:assert/strict";
import net from "node:net";
import { spawn } from "node:child_process";
import { once } from "node:events";
import WebSocket from "ws";

const echo = net.createServer((socket) => {
  socket.setNoDelay(true);
  socket.pipe(socket);
});
const children = new Set();
let relay;
let relayPort = 0;

async function freePort() {
  const probe = net.createServer();
  probe.listen(0, "127.0.0.1");
  await once(probe, "listening");
  const port = probe.address().port;
  probe.close();
  await once(probe, "close");
  return port;
}

async function waitUntilReady() {
  for (let attempt = 0; attempt < 80; attempt += 1) {
    try {
      const response = await fetch(`http://127.0.0.1:${relayPort}/healthz`);
      if (response.status === 200 && await response.text() === "OK") return;
    } catch {
      // Le processus vient de démarrer : nouvel essai court.
    }
    await new Promise((resolve) => setTimeout(resolve, 50));
  }
  throw new Error("Le relais de test n'a pas démarré.");
}

function rawUpgrade(pathname) {
  return new Promise((resolve, reject) => {
    const socket = net.connect(relayPort, "127.0.0.1");
    let text = "";
    socket.setEncoding("utf8");
    socket.setTimeout(3000);
    socket.on("connect", () => {
      socket.write(`GET ${pathname} HTTP/1.1\r\nHost: localhost\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\nSec-WebSocket-Version: 13\r\n\r\n`);
    });
    socket.on("data", (chunk) => { text += chunk; });
    socket.on("end", () => resolve(text));
    socket.on("timeout", () => { socket.destroy(); reject(new Error("Délai dépassé")); });
    socket.on("error", reject);
  });
}

try {
  echo.listen(0, "127.0.0.1");
  await once(echo, "listening");
  echo.on("connection", (socket) => children.add(socket));
  const echoPort = echo.address().port;
  relayPort = await freePort();

  relay = spawn(process.execPath, ["server.js"], {
    cwd: new URL(".", import.meta.url).pathname,
    env: { ...process.env, VPS_HOST: "127.0.0.1", VLESS_PORT: String(echoPort), PORT: String(relayPort) },
    stdio: ["ignore", "pipe", "pipe"],
  });
  let errors = "";
  relay.stderr.on("data", (chunk) => { errors += chunk.toString(); });
  relay.on("exit", (code) => {
    if (code && code !== 0) errors += `Relais arrêté avec le code ${code}\n`;
  });
  await waitUntilReady();

  const home = await fetch(`http://127.0.0.1:${relayPort}/`);
  const publicText = await home.text();
  assert.equal(home.status, 200);
  assert.equal(publicText, "OK");
  assert.equal(publicText.includes("127.0.0.1"), false);
  assert.equal(publicText.includes(String(echoPort)), false);

  const ws = new WebSocket(`ws://127.0.0.1:${relayPort}/vless`, { perMessageDeflate: false });
  await once(ws, "open");
  const expected = Buffer.alloc(512 * 1024);
  for (let i = 0; i < expected.length; i += 1) expected[i] = i % 251;
  const received = new Promise((resolve, reject) => {
    const chunks = [];
    let size = 0;
    const timer = setTimeout(() => reject(new Error("Flux WebSocket incomplet")), 5000);
    ws.on("message", (data, isBinary) => {
      if (!isBinary) {
        clearTimeout(timer);
        reject(new Error("Le flux VLESS doit rester binaire"));
        return;
      }
      chunks.push(Buffer.from(data));
      size += data.length;
      if (size >= expected.length) {
        clearTimeout(timer);
        resolve(Buffer.concat(chunks, size));
      }
    });
    ws.on("error", reject);
  });
  ws.send(expected, { binary: true });
  const actual = await received;
  assert.equal(Buffer.compare(actual, expected), 0, "Le flux binaire doit traverser le relais sans altération");
  ws.terminate();

  const rejected = await rawUpgrade("/ssh");
  assert.match(rejected, /^HTTP\/1\.1 404 Not Found/);
  const rejectedVlessPrefix = await rawUpgrade("/vless-autre");
  assert.match(rejectedVlessPrefix, /^HTTP\/1\.1 404 Not Found/);
  const missing = await fetch(`http://127.0.0.1:${relayPort}/server.js`);
  assert.equal(missing.status, 404);
  assert.equal(errors, "", errors);
  console.log("OK : WebSocket /vless -> TCP, flux binaire, routes fermées, aucune configuration exposée.");
} finally {
  if (relay && relay.exitCode === null) relay.kill("SIGTERM");
  for (const socket of children) socket.destroy();
  if (echo.listening) echo.close();
}
