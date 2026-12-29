#!/usr/bin/env node
"use strict";

const http = require("node:http");
const fs = require("node:fs");
const path = require("node:path");
const crypto = require("node:crypto");
const webpush = require("web-push");
const mqtt = require("mqtt");

const PORT = Number(process.env.PORT || 8090);
const MQTT_URL = process.env.MQTT_URL || "mqtts://broker.hivemq.com:8883";
const MQTT_TOPIC = process.env.MQTT_TOPIC || "marotech/v1/+/msg";
const SITE_URL = (process.env.SITE_URL || "https://miklmirodsjgj.github.io/marotech/").replace(/\/?$/, "/");
const VAPID_PUBLIC_KEY = (process.env.VAPID_PUBLIC_KEY || "").trim();
const VAPID_PRIVATE_KEY = (process.env.VAPID_PRIVATE_KEY || "").trim();
const VAPID_SUBJECT = process.env.VAPID_SUBJECT || "mailto:marotech@example.com";
const DATA_FILE = process.env.DATA_FILE || (fs.existsSync("/data") && (() => { try { fs.accessSync("/data", fs.constants.W_OK); return true; } catch { return false; } })() ? "/data/subscriptions.json" : path.join(__dirname, "data", "subscriptions.json"));
const ALLOW_ORIGIN = process.env.ALLOW_ORIGIN || "*";
const MAX_SUBS = Number(process.env.MAX_SUBS || 500);
const MAX_TEXT = 1500;

if (!VAPID_PUBLIC_KEY || !VAPID_PRIVATE_KEY) {
  console.error("Не заданы VAPID_PUBLIC_KEY и VAPID_PRIVATE_KEY. Запустите: npm run generate-keys");
  process.exit(1);
}

webpush.setVapidDetails(VAPID_SUBJECT, VAPID_PUBLIC_KEY, VAPID_PRIVATE_KEY);

/* ---------- Хранилище подписок ---------- */
let subs = loadSubs();
let saveTimer = null;
let mqttConnected = false;

function loadSubs() {
  try {
    const raw = JSON.parse(fs.readFileSync(DATA_FILE, "utf8"));
    if (Array.isArray(raw)) {
      return raw.filter((s) => s && typeof s.endpoint === "string" && s.keys && typeof s.keys.p256dh === "string" && typeof s.keys.auth === "string");
    }
  } catch {}
  return [];
}
function saveSubsNow() {
  fs.mkdirSync(path.dirname(DATA_FILE), { recursive: true });
  const tmp = DATA_FILE + ".tmp";
  fs.writeFileSync(tmp, JSON.stringify(subs, null, 2));
  fs.renameSync(tmp, DATA_FILE);
}
function saveSubs() {
  if (saveTimer) return;
  saveTimer = setTimeout(() => {
    saveTimer = null;
    try {
      saveSubsNow();
    } catch (err) {
      console.error("Не удалось сохранить подписки:", err.message);
    }
  }, 200);
}

function cleanText(value, max) {
  return String(value == null ? "" : value)
    .replace(/[\u0000-\u0008\u000b\u000c\u000e-\u001f\u007f]/g, "")
    .replace(/\s+/g, " ")
    .trim()
    .slice(0, max);
}

function upsertSub(subscription, nick) {
  const endpoint = String(subscription.endpoint || "");
  if (!/^https:\/\//.test(endpoint) || endpoint.length > 1200) return { error: "Некорректный endpoint подписки" };
  const p256dh = String(subscription.keys && subscription.keys.p256dh || "");
  const auth = String(subscription.keys && subscription.keys.auth || "");
  if (p256dh.length < 20 || auth.length < 8 || p256dh.length > 300 || auth.length > 200) return { error: "Некорректные ключи подписки" };
  const entry = {
    endpoint,
    keys: { p256dh, auth },
    nick: cleanText(nick, 30),
    updatedAt: Date.now()
  };
  const idx = subs.findIndex((s) => s.endpoint === endpoint);
  if (idx >= 0) {
    entry.createdAt = subs[idx].createdAt || Date.now();
    subs[idx] = entry;
  } else {
    if (subs.length >= MAX_SUBS) return { error: "Слишком много подписчиков" };
    entry.createdAt = Date.now();
    subs.push(entry);
  }
  saveSubs();
  return { ok: true };
}

function removeSub(endpoint) {
  const before = subs.length;
  subs = subs.filter((s) => s.endpoint !== endpoint);
  if (subs.length !== before) saveSubs();
  return subs.length !== before;
}

/* ---------- Работа с сообщениями и отправка пушей ---------- */
const seen = new Set();
const seenQueue = [];
function firstTime(id) {
  if (!id) return true;
  if (seen.has(id)) return false;
  seen.add(id);
  seenQueue.push(id);
  if (seenQueue.length > 1500) seen.delete(seenQueue.shift());
  return true;
}

const testTimes = [];
function testAllowed() {
  const now = Date.now();
  while (testTimes.length && now - testTimes[0] > 60000) testTimes.shift();
  if (testTimes.length >= 3) return false;
  testTimes.push(now);
  return true;
}

async function sendToSub(sub, payload, options) {
  try {
    await webpush.sendNotification(
      { endpoint: sub.endpoint, keys: sub.keys },
      JSON.stringify(payload),
      Object.assign({ TTL: 3600, urgency: "high" }, options || {})
    );
    return "ok";
  } catch (err) {
    const code = err && err.statusCode;
    if (code === 404 || code === 410) {
      removeSub(sub.endpoint);
      return "gone";
    }
    if (code === 413) {
      return "too-large";
    }
    console.error("push error", code || (err && err.message), "sub", sub.endpoint.slice(0, 60));
    return "error";
  }
}

async function notifyMessage(roomId, msg) {
  if (!subs.length) return;
  const nick = cleanText(msg.nick, 30) || "Гость";
  const text = cleanText(msg.text, MAX_TEXT);
  if (!text) return;
  const roomUrl = SITE_URL + "#r=" + encodeURIComponent(roomId);
  let sent = 0;
  let failed = 0;
  await Promise.all(
    subs.slice().map(async (sub) => {
      if (sub.nick && sub.nick === nick) return; // не уведомляем автора
      const payload = {
        title: nick + " · marotech",
        body: text.length > 180 ? text.slice(0, 180) + "…" : text,
        url: roomUrl,
        tag: String(msg.id || Date.now()),
        roomId: roomId,
        ts: Number(msg.ts) || Date.now()
      };
      const res = await sendToSub(sub, payload);
      if (res === "ok") sent += 1;
      else if (res !== "gone") failed += 1;
    })
  );
  console.log(`push: room=${roomId} nick="${nick}" sent=${sent} failed=${failed} subs=${subs.length}`);
}

/* ---------- MQTT: слушаем новые сообщения ---------- */
const mqttClient = mqtt.connect(MQTT_URL, {
  clientId: "marotech-push-" + crypto.randomBytes(4).toString("hex"),
  clean: true,
  reconnectPeriod: 5000,
  connectTimeout: 15000
});

mqttClient.on("connect", () => {
  mqttConnected = true;
  mqttClient.subscribe(MQTT_TOPIC, { qos: 0 }, (err) => {
    if (err) console.error("Не удалось подписаться на MQTT:", err.message);
    else console.log("MQTT подключён, слушаем", MQTT_TOPIC);
  });
});
mqttClient.on("close", () => {
  mqttConnected = false;
});
mqttClient.on("error", (err) => {
  console.error("MQTT ошибка:", err.message);
});
mqttClient.on("message", (topic, payload) => {
  const m = /^marotech\/v1\/([^/]+)\/msg$/.exec(topic);
  if (!m) return;
  const roomId = m[1].replace(/[^a-zA-Z0-9_-]/g, "").slice(0, 32);
  if (!roomId) return;
  let msg;
  try {
    msg = JSON.parse(payload.toString("utf8"));
  } catch {
    return;
  }
  if (!msg || typeof msg.text !== "string" || !msg.text.trim()) return;
  if (!firstTime(msg.id)) return;
  notifyMessage(roomId, msg).catch((err) => console.error("notify error:", err.message));
});

/* ---------- HTTP API ---------- */
function corsHeaders() {
  return {
    "Access-Control-Allow-Origin": ALLOW_ORIGIN,
    "Access-Control-Allow-Methods": "GET,POST,OPTIONS",
    "Access-Control-Allow-Headers": "Content-Type",
    "Access-Control-Max-Age": "86400",
    Vary: "Origin"
  };
}
function sendJson(res, status, payload) {
  const body = JSON.stringify(payload);
  res.writeHead(status, Object.assign({
    "Content-Type": "application/json; charset=utf-8",
    "Cache-Control": "no-store",
    "Content-Length": Buffer.byteLength(body)
  }, corsHeaders()));
  res.end(body);
}
function readBody(req, limit = 32 * 1024) {
  return new Promise((resolve, reject) => {
    let size = 0;
    const chunks = [];
    req.on("data", (c) => {
      size += c.length;
      if (size > limit) {
        reject(Object.assign(new Error("too large"), { status: 413 }));
        req.destroy();
        return;
      }
      chunks.push(c);
    });
    req.on("end", () => {
      try {
        const raw = Buffer.concat(chunks).toString("utf8");
        resolve(raw ? JSON.parse(raw) : {});
      } catch {
        reject(Object.assign(new Error("bad json"), { status: 400 }));
      }
    });
    req.on("error", reject);
  });
}

const server = http.createServer(async (req, res) => {
  try {
    const url = new URL(req.url || "/", "http://localhost");
    const method = req.method || "GET";

    if (method === "OPTIONS") {
      res.writeHead(204, corsHeaders());
      res.end();
      return;
    }

    if (url.pathname === "/" || url.pathname === "/health") {
      return sendJson(res, 200, { ok: true, service: "marotech-push", subscribers: subs.length, mqtt: mqttConnected });
    }

    if (url.pathname === "/vapid-public-key" && method === "GET") {
      return sendJson(res, 200, { key: VAPID_PUBLIC_KEY });
    }

    if (url.pathname === "/subscribe" && method === "POST") {
      const body = await readBody(req);
      const result = upsertSub(body.subscription || {}, body.nick);
      if (result.error) return sendJson(res, 400, { error: result.error });
      return sendJson(res, 200, { ok: true, subscribers: subs.length });
    }

    if (url.pathname === "/unsubscribe" && method === "POST") {
      const body = await readBody(req);
      const endpoint = String(body.endpoint || "");
      if (!endpoint) return sendJson(res, 400, { error: "Не указан endpoint" });
      removeSub(endpoint);
      return sendJson(res, 200, { ok: true, subscribers: subs.length });
    }

    if (url.pathname === "/test" && method === "POST") {
      const body = await readBody(req);
      const nick = cleanText(body.nick, 30);
      if (!nick) return sendJson(res, 400, { error: "Не указан nick" });
      if (!testAllowed()) return sendJson(res, 429, { error: "Слишком часто, попробуйте через минуту" });
      const targets = subs.filter((s) => s.nick === nick);
      if (!targets.length) return sendJson(res, 404, { error: "Нет подписок для этого имени" });
      let sent = 0;
      for (const sub of targets) {
        const ok = await sendToSub(sub, {
          title: "marotech",
          body: "Проверка уведомлений: звук и пуш работают.",
          url: SITE_URL,
          tag: "marotech-test-" + Date.now()
        });
        if (ok === "ok") sent += 1;
      }
      return sendJson(res, 200, { ok: true, sent });
    }

    return sendJson(res, 404, { error: "Не найдено" });
  } catch (err) {
    if (!res.headersSent) sendJson(res, err.status || 500, { error: err.status === 413 ? "Слишком большой запрос" : "Ошибка сервера" });
    else {
      try {
        res.end();
      } catch {}
    }
  }
});

server.listen(PORT, "0.0.0.0", () => {
  console.log(`marotech-push backend слушает порт ${PORT}; подписок: ${subs.length}`);
});

function shutdown() {
  try {
    mqttClient.end(true);
  } catch {}
  try {
    if (saveTimer) clearTimeout(saveTimer);
    saveSubsNow();
  } catch {}
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 1500).unref();
}
process.on("SIGTERM", shutdown);
process.on("SIGINT", shutdown);
