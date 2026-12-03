// Aurral plugin: Tidal download source. Node built-ins + fetch only.
import { open, readFile, writeFile, rename, rm, mkdir, readdir, stat, copyFile } from "node:fs/promises";
import { createReadStream, createWriteStream } from "node:fs";
import { dirname, join, resolve, sep } from "node:path";
import { pipeline } from "node:stream/promises";
import { Readable, Transform } from "node:stream";
import { createHash, randomBytes, randomUUID } from "node:crypto";

const AUTH = "https://auth.tidal.com/v1/oauth2";
const API = "https://api.tidal.com/v1";
const SCOPE = "r_usr w_usr w_sub";
const API_TIMEOUT_MS = 15_000;
const SEGMENT_TIMEOUT_MS = 60_000;
const STREAM_IDLE_MS = 60_000;
const STREAM_TOTAL_MS = 25 * 60_000;
const JOB_DEADLINE_MS = 28 * 60_000;
const SEARCH_BUDGET_MS = 45_000;
const ALBUM_CONCURRENCY = 3;
const SEGMENT_WINDOW = 4;
const FLAC_PADDING = 8192;
const CACHE_TTL_MS = 10 * 60_000;
const SEARCH_TTL_MS = 5 * 60_000;
const CACHE_MAX = 200;

export const _config = { baseDelayMs: 1000, streamIdleMs: STREAM_IDLE_MS };

// The process lives until 5 idle minutes, so this saves repeat requests within a burst of jobs.
const memo = new Map();

/** Returns fn()'s promise, shared by every caller for `ttl` ms. A rejection is not cached. */
function cached(key, ttl, fn) {
  const hit = memo.get(key);
  if (hit && hit.expiresAt > Date.now()) return hit.value;
  const value = fn();
  memo.delete(key);
  memo.set(key, { value, expiresAt: Date.now() + ttl });
  while (memo.size > CACHE_MAX) memo.delete(memo.keys().next().value);
  value.catch(() => memo.get(key)?.value === value && memo.delete(key));
  return value;
}

export const _resetCaches = () => {
  memo.clear();
  profileFailure = { at: 0, reason: "" };
  lastProfile = { url: "", profile: null };
  brainzCalls = [];
  brainzLoggedAt = 0;
};

// ---------------------------------------------------------------- utilities

const sleep = (ms, signal) =>
  new Promise((res, rej) => {
    if (signal?.aborted) return rej(signal.reason);
    const t = setTimeout(res, ms);
    signal?.addEventListener("abort", () => (clearTimeout(t), rej(signal.reason)), { once: true });
  });

const withTimeout = (signal, ms) => (signal ? AbortSignal.any([signal, AbortSignal.timeout(ms)]) : AbortSignal.timeout(ms));

function hostOf(url) {
  try {
    return new URL(url).host;
  } catch {
    return "server";
  }
}

function retryAfterMs(res) {
  const h = res.headers.get("retry-after");
  if (!h) return null;
  const s = Number(h);
  const ms = Number.isFinite(s) ? s * 1000 : Date.parse(h) - Date.now();
  return Number.isFinite(ms) ? Math.min(Math.max(ms, 0), 30_000) : null;
}

/** fetch with timeout and retries (GET only by default) on 429, 5xx and network errors. */
export async function tfetch(url, { method = "GET", headers, body, timeout = API_TIMEOUT_MS, retries, signal, deadline } = {}) {
  const max = retries ?? (method === "GET" ? 3 : 0);
  for (let attempt = 0; ; attempt++) {
    let res = null;
    let err = null;
    try {
      res = await fetch(url, { method, headers, body, signal: withTimeout(signal, timeout) });
    } catch (e) {
      if (signal?.aborted) throw signal.reason ?? e;
      err = e;
    }
    const retryable = err || res.status === 429 || res.status >= 500;
    let wait = _config.baseDelayMs * 2 ** attempt;
    if (res && res.status === 429) wait = retryAfterMs(res) ?? wait;
    const last = !retryable || attempt >= max || (deadline && Date.now() + wait > deadline);
    if (last) {
      if (err) throw new Error(`Couldn't reach ${hostOf(url)}: ${err.cause?.code || err.message}`);
      return res;
    }
    await res?.body?.cancel().catch(() => {});
    await sleep(wait, signal);
  }
}

async function errorFrom(res, what) {
  let detail = "";
  try {
    const j = await res.json();
    detail = j.userMessage || j.error_description || j.error || "";
  } catch {}
  return new Error(`${what} answered ${res.status}${detail ? `: ${detail}` : ""}`);
}

// ---------------------------------------------------------------- file names

export function safeName(s) {
  let out = String(s ?? "")
    .replace(/[\/\\:*?"<>|\u0000-\u001f\u007f]/g, "_")
    .replace(/^[.\s]+/, "")
    .replace(/[.\s]+$/, "");
  if (Buffer.byteLength(out) > 180) {
    const chars = [...out];
    while (Buffer.byteLength(chars.join("")) > 180) chars.pop();
    out = chars.join("").replace(/[.\s]+$/, "");
  }
  return out || "_";
}

export function safeJoin(directory, ...parts) {
  const base = resolve(directory);
  const full = resolve(base, ...parts);
  if (!full.startsWith(base + sep)) throw new Error("Refusing to write outside the download folder");
  return full;
}

// ---------------------------------------------------------------- auth

// Same built-in client as tiddl (Tidal's own app); used when Client ID is left empty.
const DEFAULT_CLIENT = Buffer.from("NE4zbjZRMXg5NUxMNUs3cDtvS09YZkpXMzcxY1g2eGFaMFB5aGdHTkJkTkxsQlpkNEFLS1lvdWdNamlrPQ==", "base64")
  .toString()
  .split(";");
const clientId = (ctx) => String(ctx.settings.clientId ?? "").trim() || DEFAULT_CLIENT[0];
const clientSecret = (ctx) => (String(ctx.settings.clientId ?? "").trim() ? String(ctx.settings.clientSecret ?? "") : DEFAULT_CLIENT[1]);

const loginRequired = () =>
  Object.assign(new Error("Not logged in to Tidal. Press Test on the plugin page to log in to Tidal."), { loginRequired: true });

const authFile = (ctx) => join(ctx.dataFolder, "auth.json");

// Last record read or written per auth file; this process is the file's only writer.
const authMemo = new Map();

export async function loadAuth(ctx) {
  const id = clientId(ctx);
  const file = resolve(authFile(ctx));
  try {
    let a = authMemo.get(file);
    if (!a) {
      a = JSON.parse(await readFile(file, "utf8"));
      if (a) authMemo.set(file, a);
    }
    if (a && a.clientId === id) return { ...a };
  } catch {}
  return { clientId: id };
}

export async function saveAuth(ctx, a) {
  await mkdir(ctx.dataFolder, { recursive: true });
  const tmp = `${authFile(ctx)}.${process.pid}.${Math.random().toString(36).slice(2)}.tmp`;
  await writeFile(tmp, JSON.stringify(a), { mode: 0o600 });
  await rename(tmp, authFile(ctx));
  authMemo.set(resolve(authFile(ctx)), JSON.parse(JSON.stringify(a)));
}

async function updateAuth(ctx, patch) {
  const a = { ...(await loadAuth(ctx)), ...patch };
  await saveAuth(ctx, a);
  return a;
}

function basic(ctx) {
  if (!clientSecret(ctx)) return undefined; // public clients (browser login) have no secret
  return "Basic " + Buffer.from(`${clientId(ctx)}:${clientSecret(ctx)}`).toString("base64");
}

function postForm(url, fields, auth) {
  const headers = { "content-type": "application/x-www-form-urlencoded" };
  if (auth) headers.authorization = auth;
  return tfetch(url, { method: "POST", headers, body: new URLSearchParams(fields).toString() });
}

const refreshing = new Map();

/** Returns the auth record with a valid access token. Pass staleToken after a 401 to force one refresh. */
export async function getToken(ctx, { staleToken } = {}) {
  const a = await loadAuth(ctx);
  if (!a.accessToken || !a.refreshToken) throw loginRequired();
  const stale = staleToken !== undefined && a.accessToken === staleToken;
  if (!stale && (a.expiresAt ?? 0) - Date.now() > 60_000) return a;
  const key = resolve(ctx.dataFolder);
  if (!refreshing.has(key)) {
    refreshing.set(
      key,
      refresh(ctx, a).finally(() => refreshing.delete(key)),
    );
  }
  return refreshing.get(key);
}

async function refresh(ctx, a) {
  const res = await postForm(
    `${AUTH}/token`,
    { client_id: clientId(ctx), refresh_token: a.refreshToken, grant_type: "refresh_token", scope: SCOPE },
    basic(ctx),
  );
  if (res.status === 400 || res.status === 401) {
    const { accessToken, refreshToken, expiresAt, ...rest } = a;
    await saveAuth(ctx, rest);
    throw loginRequired();
  }
  if (!res.ok) throw await errorFrom(res, "Tidal login");
  const j = await res.json();
  const next = {
    ...(await loadAuth(ctx)),
    accessToken: j.access_token,
    refreshToken: j.refresh_token || a.refreshToken,
    expiresAt: Date.now() + (j.expires_in ?? 3600) * 1000,
  };
  await saveAuth(ctx, next);
  return next;
}

function countryOf(ctx, a) {
  const s = String(ctx.settings.countryCode ?? "").trim().toUpperCase();
  return s || a.countryCode || "US";
}

/** GET a Tidal API path as JSON, refreshing the token once on 401. */
export async function api(ctx, path, params = {}, opts = {}) {
  let a = await getToken(ctx);
  const qs = new URLSearchParams({ countryCode: countryOf(ctx, a), ...params });
  const url = `${API}${path}?${qs}`;
  const call = (tok) => tfetch(url, { ...opts, headers: { authorization: `Bearer ${tok}` } });
  let res = await call(a.accessToken);
  if (res.status === 401 && (await isTokenError(res))) {
    await res.body?.cancel().catch(() => {});
    a = await getToken(ctx, { staleToken: a.accessToken });
    res = await call(a.accessToken);
  }
  if (!res.ok) throw Object.assign(await errorFrom(res, `Tidal ${path.split("/").slice(0, 2).join("/")}`), { status: res.status });
  return res.json();
}

/** Tidal token errors are subStatus 11xxx; other 401s (4005 asset not ready) won't be fixed by a refresh. */
async function isTokenError(res) {
  try {
    const { subStatus } = await res.clone().json();
    return !subStatus || Math.floor(subStatus / 1000) === 11;
  } catch {
    return true; // unreadable body: keep the refresh-and-retry behaviour
  }
}

// Browser (PKCE) login for client IDs Tidal doesn't allow to use the device flow.
const PKCE_REDIRECT = "https://tidal.com/android/login/auth";
const b64url = (b) => b.toString("base64").replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");

function pkceUrl(ctx, pkce) {
  const q = new URLSearchParams({
    response_type: "code",
    redirect_uri: PKCE_REDIRECT,
    client_id: clientId(ctx),
    lang: "EN",
    appMode: "android",
    client_unique_key: pkce.uniqueKey,
    code_challenge: b64url(createHash("sha256").update(pkce.verifier).digest()),
    code_challenge_method: "S256",
    restrict_signup: "true",
  });
  return `https://login.tidal.com/authorize?${q}`;
}

const pkceMessage = (url, prefix = "") =>
  `${prefix}Open ${url} and sign in. You land on a page that may show an error, which is expected: copy that page's whole address into Login URL, save, then press Test again.`;

async function startPkce(ctx, a, prefix) {
  const pkce = { verifier: b64url(randomBytes(32)), uniqueKey: randomBytes(8).toString("hex"), createdAt: Date.now() };
  const { device, ...rest } = a;
  await saveAuth(ctx, { ...rest, pkce });
  return { message: pkceMessage(pkceUrl(ctx, pkce), prefix) };
}

function loginCode(settings) {
  const v = String(settings.loginUrl ?? "").trim();
  if (!v) return null;
  const m = v.match(/[?&#]code=([^&#\s]+)/);
  if (m) return decodeURIComponent(m[1]);
  return /^[\w.~-]+$/.test(v) ? v : null;
}

async function exchangePkce(ctx, a, code) {
  const res = await postForm(`${AUTH}/token`, {
    code,
    client_id: clientId(ctx),
    grant_type: "authorization_code",
    redirect_uri: PKCE_REDIRECT,
    scope: SCOPE,
    code_verifier: a.pkce.verifier,
    client_unique_key: a.pkce.uniqueKey,
  });
  const j = await res.json().catch(() => ({}));
  if (res.status === 400 || res.status === 401) return startPkce(ctx, a, "That login code didn't work (it may be used or expired). ");
  if (!res.ok) throw new Error(`Tidal login answered ${res.status}${j.error ? ` (${j.error})` : ""}`);
  await saveTokens(ctx, a, j);
  return connected(ctx);
}

async function saveTokens(ctx, a, j) {
  await saveAuth(ctx, {
    clientId: a.clientId,
    accessToken: j.access_token,
    refreshToken: j.refresh_token,
    expiresAt: Date.now() + (j.expires_in ?? 3600) * 1000,
    userId: j.user_id ?? j.user?.userId,
    username: j.user?.username || j.user?.email || undefined,
    countryCode: j.user?.countryCode,
  });
}

async function startDevice(ctx, a) {
  const res = await postForm(`${AUTH}/device_authorization`, { client_id: clientId(ctx), scope: SCOPE });
  if (res.status === 400 || res.status === 401) {
    const err = await errorFrom(res, "Tidal login");
    if (/limited input device/i.test(err.message)) return startPkce(ctx, a);
    throw err;
  }
  if (!res.ok) throw await errorFrom(res, "Tidal login");
  const j = await res.json();
  const link = j.verificationUriComplete || `${j.verificationUri}/${j.userCode}`;
  const url = /^https?:\/\//.test(link) ? link : `https://${link}`;
  const device = { deviceCode: j.deviceCode, userCode: j.userCode, url, expiresAt: Date.now() + (j.expiresIn ?? 300) * 1000, interval: j.interval ?? 2 };
  await saveAuth(ctx, { ...a, device });
  const mins = Math.round((j.expiresIn ?? 300) / 60);
  return { message: `Open ${url}, approve the login, then press Test again. The code expires in ${mins} minutes.` };
}

async function connected(ctx) {
  const s = await api(ctx, "/sessions");
  const a = await loadAuth(ctx);
  if (s.countryCode && s.countryCode !== a.countryCode) await updateAuth(ctx, { countryCode: s.countryCode });
  const quality = await qualityLine(ctx);
  return { message: `Connected to Tidal as ${a.username || s.userId || a.userId}, country ${countryOf(ctx, { countryCode: s.countryCode || a.countryCode })}. ${quality}` };
}

async function test(ctx) {
  let a = await loadAuth(ctx);
  if (a.accessToken) {
    try {
      return await connected(ctx);
    } catch (e) {
      if (!e.loginRequired) throw e;
      a = await loadAuth(ctx);
    }
  }
  if (a.pkce) {
    const code = loginCode(ctx.settings);
    return code ? exchangePkce(ctx, a, code) : { message: pkceMessage(pkceUrl(ctx, a.pkce)) };
  }
  if (!a.device || a.device.expiresAt <= Date.now()) return startDevice(ctx, a);
  const res = await postForm(
    `${AUTH}/token`,
    { client_id: clientId(ctx), device_code: a.device.deviceCode, grant_type: "urn:ietf:params:oauth:grant-type:device_code", scope: SCOPE },
    basic(ctx),
  );
  const j = await res.json().catch(() => ({}));
  if (res.ok) {
    await saveTokens(ctx, a, j);
    return connected(ctx);
  }
  switch (j.error) {
    case "authorization_pending":
    case "slow_down":
      return { message: `Still waiting for approval at ${a.device.url}. Approve the login there, then press Test again.` };
    case "expired_token":
      return startDevice(ctx, { ...a, device: undefined });
    case "access_denied": {
      const { device, ...rest } = a;
      await saveAuth(ctx, rest);
      throw new Error("The Tidal login was denied. Press Test to start again.");
    }
    default:
      throw new Error(`Tidal login answered ${res.status}${j.error ? ` (${j.error})` : ""}`);
  }
}

// ---------------------------------------------------------------- quality

const RANK = { LOW: 0, HIGH: 1, LOSSLESS: 2, HI_RES_LOSSLESS: 3 };
const TIERS = ["flac-hires", "flac-standard", "mp3-320", "m4a-320", "mp3-256", "m4a-256", "mp3-192", "m4a-192", "mp3-128", "m4a-128"];
const TIER_INFO = {
  HI_RES_LOSSLESS: { tier: "flac-hires", format: "flac", bitrate: 2304 },
  LOSSLESS: { tier: "flac-standard", format: "flac", bitrate: 1411 },
  HIGH: { tier: "m4a-320", format: "m4a", bitrate: 320 },
};

export function parseQuality(s) {
  const v = String(s ?? "").trim().toUpperCase().replace(/[-\s]/g, "_");
  if (!v) return "LOSSLESS";
  if (["HI_RES_LOSSLESS", "HIRES_LOSSLESS", "HIRES", "HI_RES", "MAX"].includes(v)) return "HI_RES_LOSSLESS";
  if (["LOSSLESS", "FLAC", "CD"].includes(v)) return "LOSSLESS";
  if (["HIGH", "AAC", "320"].includes(v)) return "HIGH";
  throw new Error("Quality must be HI_RES_LOSSLESS, LOSSLESS or HIGH");
}

export function trackMaxQuality(t) {
  const tags = t?.mediaMetadata?.tags ?? [];
  if (tags.includes("HIRES_LOSSLESS") || t?.audioQuality === "HI_RES_LOSSLESS") return "HI_RES_LOSSLESS";
  if (t?.audioQuality === "LOSSLESS" || t?.audioQuality === "HI_RES" || tags.includes("LOSSLESS")) return "LOSSLESS";
  if (t?.audioQuality === "HIGH") return "HIGH";
  return "LOW";
}

export function isBetter(a, b) {
  if (!a) return false;
  if (b == null) return true;
  const ia = TIERS.indexOf(a);
  const ib = TIERS.indexOf(b);
  return ia !== -1 && (ib === -1 || ia < ib);
}

const TIDAL_QUALITIES = ["HI_RES_LOSSLESS", "LOSSLESS", "HIGH"];
const QUALITY_OF_TIER = Object.fromEntries(Object.entries(TIER_INFO).map(([q, i]) => [i.tier, q]));

/** The typed Quality followed by every quality below it, best first. */
export const typedWanted = (s) => {
  const q = parseQuality(s);
  return TIDAL_QUALITIES.filter((x) => RANK[x] <= RANK[q]);
};

/** The Tidal qualities Aurral's profile enables, in the profile's order. */
export const profileWanted = (profile) =>
  profile.order.filter((t) => profile.enabled.includes(t) && QUALITY_OF_TIER[t]).map((t) => QUALITY_OF_TIER[t]);

/** The first wanted quality the item has (hi-res skipped when the account lacks it), or null. */
export const pickQuality = (wanted, max, hiresCapable) =>
  wanted.find((q) => RANK[q] <= RANK[max] && !(q === "HI_RES_LOSSLESS" && hiresCapable === false)) ?? null;

/** pickQuality, else the best the item has (hi-res capped at LOSSLESS when the account lacks it). */
const qualityOrBest = (wanted, max, hiresCapable) =>
  pickQuality(wanted, max, hiresCapable) ?? (max === "HI_RES_LOSSLESS" && hiresCapable === false ? "LOSSLESS" : max);

/** Port of Aurral's isQualityUpgrade (qualityProfileModel.ts); update together. */
export function isUpgrade(tier, currentTier, profile) {
  const { order, enabled, cutoff } = profile;
  if (!enabled.includes(tier)) return false;
  if (!currentTier) return order.indexOf(tier) !== -1 && order.indexOf(tier) <= order.indexOf(cutoff);
  if (!enabled.includes(currentTier)) return true;
  return order.indexOf(tier) < order.indexOf(currentTier);
}

/** Quality, tier, format and bitrate to advertise for a track or album, or null when no wanted quality fits. */
export function advertisedTier(item, wanted, hiresCapable) {
  const q = pickQuality(wanted, trackMaxQuality(item), hiresCapable);
  return q ? { quality: q, ...TIER_INFO[q] } : null;
}

// ---------------------------------------------------------------- ISO BMFF boxes

export function box(type, ...parts) {
  const body = Buffer.concat(parts);
  const head = Buffer.alloc(8);
  head.writeUInt32BE(8 + body.length);
  head.write(type, 4, "latin1");
  return Buffer.concat([head, body]);
}

export function readBoxes(buf, start = 0, end = buf.length) {
  const out = [];
  let p = start;
  while (p + 8 <= end) {
    let size = buf.readUInt32BE(p);
    const type = buf.toString("latin1", p + 4, p + 8);
    let header = 8;
    if (size === 1) {
      if (p + 16 > end) break;
      size = Number(buf.readBigUInt64BE(p + 8));
      header = 16;
    } else if (size === 0) size = end - p;
    if (size < header || p + size > end) break;
    out.push({ type, start: p, header, end: p + size, size });
    p += size;
  }
  return out;
}

// Bytes to skip inside a box before its children start.
const CONTAINERS = { moov: 0, trak: 0, mdia: 0, minf: 0, stbl: 0, udta: 0, moof: 0, traf: 0, mvex: 0, edts: 0, stsd: 8, fLaC: 28, mp4a: 28, meta: 4, ilst: 0 };

function children(buf, b) {
  return readBoxes(buf, b.start + b.header + (CONTAINERS[b.type] ?? 0), b.end);
}

function findAll(buf, type, start = 0, end = buf.length, out = []) {
  for (const b of readBoxes(buf, start, end)) {
    if (b.type === type) out.push(b);
    if (b.type in CONTAINERS) findAll(buf, type, b.start + b.header + CONTAINERS[b.type], b.end, out);
  }
  return out;
}

// ---------------------------------------------------------------- MPD

const unxml = (s) => s.replace(/&lt;/g, "<").replace(/&gt;/g, ">").replace(/&quot;/g, '"').replace(/&apos;/g, "'").replace(/&amp;/g, "&");
const attr = (tag, name) => {
  const m = tag.match(new RegExp(`\\s${name}="([^"]*)"`));
  return m ? unxml(m[1]) : null;
};

export function parseMpd(xml) {
  if (/<ContentProtection/i.test(xml)) throw new Error("This track is encrypted, which the plugin can't download");
  const rep = xml.match(/<Representation\b[^>]*>/)?.[0] ?? "";
  const tpl = xml.match(/<SegmentTemplate\b[^>]*>/)?.[0];
  if (!tpl) throw new Error("Tidal sent a stream manifest the plugin can't read");
  const codecs = attr(rep, "codecs") ?? attr(xml.match(/<AdaptationSet\b[^>]*>/)?.[0] ?? "", "codecs") ?? "";
  const initUrl = attr(tpl, "initialization");
  const media = attr(tpl, "media");
  const startNumber = Number(attr(tpl, "startNumber") ?? 1);
  let count = 0;
  for (const s of xml.match(/<S\b[^>]*\/?>/g) ?? []) count += 1 + Math.max(0, Number(attr(s, "r") ?? 0));
  if (!initUrl || !media || !count) throw new Error("Tidal sent a stream manifest the plugin can't read");
  const segmentUrls = Array.from({ length: count }, (_, i) => media.replace(/\$Number\$/g, String(startNumber + i)));
  return { codecs, initUrl, segmentUrls, bandwidth: Number(attr(rep, "bandwidth") ?? 0), sampleRate: Number(attr(rep, "audioSamplingRate") ?? 0) };
}

// ---------------------------------------------------------------- FLAC

export function flacBlock(type, data, last) {
  const h = Buffer.alloc(4);
  h[0] = (last ? 0x80 : 0) | type;
  h.writeUIntBE(data.length, 1, 3);
  return Buffer.concat([h, data]);
}

function parseBlocks(buf, p) {
  const blocks = [];
  for (;;) {
    if (p + 4 > buf.length) throw new Error("Truncated FLAC metadata");
    const last = (buf[p] & 0x80) !== 0;
    const type = buf[p] & 0x7f;
    const len = buf.readUIntBE(p + 1, 3);
    blocks.push({ type, data: buf.subarray(p + 4, p + 4 + len) });
    p += 4 + len;
    if (last) return { blocks, end: p };
  }
}

export function parseFlac(buf) {
  if (buf.toString("latin1", 0, 4) !== "fLaC") throw new Error("Not a FLAC file");
  const { blocks, end } = parseBlocks(buf, 4);
  return { blocks, audioStart: end, audio: buf.subarray(end) };
}

function vorbisBlock(tags) {
  const vendor = Buffer.from("aurral-tidal");
  const parts = [u32le(vendor.length), vendor, u32le(tags.length)];
  for (const [k, v] of tags) {
    const s = Buffer.from(`${k}=${v}`, "utf8");
    parts.push(u32le(s.length), s);
  }
  return Buffer.concat(parts);
}

function pictureBlock(img, size) {
  const mime = Buffer.from(img[0] === 0x89 ? "image/png" : "image/jpeg");
  return Buffer.concat([u32be(3), u32be(mime.length), mime, u32be(0), u32be(size), u32be(size), u32be(24), u32be(0), u32be(img.length), img]);
}

function buildFlacHeader(kept, tags, cover, padding, coverSize = 0) {
  const blocks = [...kept.filter((b) => b.type === 0), ...kept.filter((b) => ![0, 1, 4, 6].includes(b.type))];
  if (tags.length) blocks.push({ type: 4, data: vorbisBlock(tags) });
  if (cover) blocks.push({ type: 6, data: pictureBlock(cover, coverSize) });
  if (padding) blocks.push({ type: 1, data: Buffer.alloc(padding) });
  return Buffer.concat([Buffer.from("fLaC"), ...blocks.map((b, i) => flacBlock(b.type, b.data, i === blocks.length - 1))]);
}

export function writeFlacTags(buf, tags, cover, coverSize = 0) {
  const { blocks, audio } = parseFlac(buf);
  return Buffer.concat([buildFlacHeader(blocks, tags, cover, 0, coverSize), audio]);
}

export function readFlacTags(buf) {
  const { blocks } = parseFlac(buf);
  const tags = [];
  for (const b of blocks.filter((x) => x.type === 4)) {
    const d = b.data;
    let p = 4 + d.readUInt32LE(0);
    const n = d.readUInt32LE(p);
    p += 4;
    for (let i = 0; i < n; i++) {
      const len = d.readUInt32LE(p);
      const s = d.toString("utf8", p + 4, p + 4 + len);
      p += 4 + len;
      const eq = s.indexOf("=");
      tags.push([s.slice(0, eq), s.slice(eq + 1)]);
    }
  }
  return { tags, pictures: blocks.filter((x) => x.type === 6).length };
}

/** Rewrites a FLAC file's tags without loading its audio into memory. */
async function retagFlacFile(src, dst, tags, cover, coverSize) {
  const fh = await open(src, "r");
  let audioStart;
  const kept = [];
  try {
    const read = async (pos, len) => {
      const b = Buffer.alloc(len);
      const { bytesRead } = await fh.read(b, 0, len, pos);
      if (bytesRead !== len) throw new Error("Tidal sent a truncated FLAC file");
      return b;
    };
    if ((await read(0, 4)).toString("latin1") !== "fLaC") throw new Error("Tidal sent a file that isn't FLAC");
    let p = 4;
    for (;;) {
      const h = await read(p, 4);
      const type = h[0] & 0x7f;
      const len = h.readUIntBE(1, 3);
      if (![1, 4, 6].includes(type)) kept.push({ type, data: await read(p + 4, len) });
      p += 4 + len;
      if (h[0] & 0x80) break;
    }
    audioStart = p;
  } finally {
    await fh.close();
  }
  await writeFile(dst, buildFlacHeader(kept, tags, cover, FLAC_PADDING, coverSize));
  await pipeline(createReadStream(src, { start: audioStart }), createWriteStream(dst, { flags: "a" }));
}

function streamInfoRate(si) {
  return (si[10] << 12) | (si[11] << 4) | (si[12] >> 4);
}

/** Streams fragmented-MP4 FLAC (Tidal DASH) into a native FLAC stream. */
export class FlacRemuxer {
  constructor(init) {
    const dfla = findAll(init, "dfLa")[0];
    if (!dfla) throw new Error("Tidal sent a FLAC stream without its header");
    this.blocks = parseBlocks(init, dfla.start + dfla.header + 4).blocks;
    const si = this.blocks.find((b) => b.type === 0);
    if (!si) throw new Error("Tidal sent a FLAC stream without STREAMINFO");
    this.streamInfo = Buffer.from(si.data);
    this.rate = streamInfoRate(this.streamInfo);
    const mdhd = findAll(init, "mdhd")[0];
    if (mdhd) {
      const o = mdhd.start + mdhd.header;
      this.timescale = init.readUInt32BE(o + (init[o] === 1 ? 20 : 12));
    }
    if (!this.timescale) this.timescale = this.rate;
    const trex = findAll(init, "trex")[0];
    this.trexDuration = trex && trex.end - trex.start >= trex.header + 16 ? init.readUInt32BE(trex.start + trex.header + 12) : 0;
    this.duration = 0;
  }

  header(tags, cover, padding = FLAC_PADDING, coverSize = 0) {
    return buildFlacHeader(this.blocks, tags, cover, padding, coverSize);
  }

  /** Returns the FLAC frames of one or more moof/mdat pairs and counts their samples. */
  segment(buf) {
    const out = [];
    for (const b of readBoxes(buf)) {
      if (b.type === "mdat") out.push(buf.subarray(b.start + b.header, b.end));
      if (b.type !== "moof") continue;
      for (const traf of children(buf, b).filter((x) => x.type === "traf")) {
        let def = this.trexDuration;
        for (const c of children(buf, traf)) {
          const o = c.start + c.header;
          const flags = buf.readUInt32BE(o) & 0xffffff;
          if (c.type === "tfhd") {
            let q = o + 8;
            if (flags & 0x01) q += 8;
            if (flags & 0x02) q += 4;
            if (flags & 0x08) def = buf.readUInt32BE(q);
          } else if (c.type === "trun") {
            const n = buf.readUInt32BE(o + 4);
            let q = o + 8;
            if (flags & 0x01) q += 4;
            if (flags & 0x04) q += 4;
            const per = [0x100, 0x200, 0x400, 0x800].filter((f) => flags & f).length * 4;
            if (flags & 0x100) for (let i = 0; i < n; i++) this.duration += buf.readUInt32BE(q + i * per);
            else this.duration += n * def;
          }
        }
      }
    }
    return Buffer.concat(out);
  }

  get totalSamples() {
    return Math.round((this.duration * this.rate) / this.timescale);
  }

  /** The 5 STREAMINFO bytes holding total_samples and their file offset. */
  patchBytes() {
    const total = this.totalSamples;
    const b = Buffer.from(this.streamInfo.subarray(13, 18));
    b[0] = (b[0] & 0xf0) | (Math.floor(total / 2 ** 32) & 0x0f);
    b.writeUInt32BE(total >>> 0, 1);
    return { position: 8 + 13, bytes: b };
  }

  patch(target) {
    if (!this.duration) return;
    const { position, bytes } = this.patchBytes();
    bytes.copy(target, position);
  }
}

export function fmp4ToFlac(buf) {
  const first = readBoxes(buf).find((b) => ["moof", "styp", "sidx"].includes(b.type));
  const split = first ? first.start : buf.length;
  const rx = new FlacRemuxer(buf.subarray(0, split));
  const out = Buffer.concat([rx.header([], null, 0), rx.segment(buf.subarray(split))]);
  rx.patch(out);
  return out;
}

// ---------------------------------------------------------------- tags

const fmtGain = (v) => `${Number(v).toFixed(2)} dB`;

export function toVorbis(m) {
  const t = [];
  const add = (k, v) => v != null && v !== "" && t.push([k, String(v)]);
  add("TITLE", m.title);
  add("SUBTITLE", m.subtitle);
  add("ARTIST", m.artist);
  for (const a of m.artists ?? []) add("ARTISTS", a);
  add("ALBUM", m.album);
  add("ALBUMARTIST", m.albumArtist);
  add("TRACKNUMBER", m.trackNumber);
  add("TRACKTOTAL", m.trackTotal);
  add("DISCNUMBER", m.discNumber);
  add("DISCTOTAL", m.discTotal);
  add("DATE", m.date);
  add("ISRC", m.isrc);
  add("COPYRIGHT", m.copyright);
  add("BARCODE", m.upc);
  if (m.replayGain != null) add("REPLAYGAIN_TRACK_GAIN", fmtGain(m.replayGain));
  if (m.peak != null) add("REPLAYGAIN_TRACK_PEAK", Number(m.peak).toFixed(6));
  add("LYRICS", m.lyrics);
  add("MUSICBRAINZ_TRACKID", m.mbids?.trackMbid);
  add("MUSICBRAINZ_ARTISTID", m.mbids?.artistMbid);
  add("MUSICBRAINZ_ALBUMID", m.mbids?.releaseMbid);
  return t;
}

const u32be = (n) => {
  const b = Buffer.alloc(4);
  b.writeUInt32BE(n >>> 0);
  return b;
};
const u32le = (n) => {
  const b = Buffer.alloc(4);
  b.writeUInt32LE(n >>> 0);
  return b;
};
const u16be = (n) => {
  const b = Buffer.alloc(2);
  b.writeUInt16BE(Math.min(Number(n) || 0, 0xffff));
  return b;
};

function ilstItems(m, cover) {
  const items = [];
  const text = (name, v) => v != null && v !== "" && items.push(box(name, box("data", u32be(1), u32be(0), Buffer.from(String(v), "utf8"))));
  const free = (name, v) =>
    v != null &&
    v !== "" &&
    items.push(box("----", box("mean", u32be(0), Buffer.from("com.apple.iTunes")), box("name", u32be(0), Buffer.from(name)), box("data", u32be(1), u32be(0), Buffer.from(String(v), "utf8"))));
  text("©nam", m.title);
  text("©ART", m.artist);
  text("aART", m.albumArtist);
  text("©alb", m.album);
  if (m.trackNumber) items.push(box("trkn", box("data", u32be(0), u32be(0), Buffer.alloc(2), u16be(m.trackNumber), u16be(m.trackTotal), Buffer.alloc(2))));
  if (m.discNumber) items.push(box("disk", box("data", u32be(0), u32be(0), Buffer.alloc(2), u16be(m.discNumber), u16be(m.discTotal))));
  text("©day", m.date);
  text("©lyr", m.lyrics);
  text("cprt", m.copyright);
  if (cover) items.push(box("covr", box("data", u32be(cover[0] === 0x89 ? 14 : 13), u32be(0), cover)));
  free("SUBTITLE", m.subtitle);
  free("ISRC", m.isrc);
  free("BARCODE", m.upc);
  if (m.replayGain != null) free("replaygain_track_gain", fmtGain(m.replayGain));
  if (m.peak != null) free("replaygain_track_peak", Number(m.peak).toFixed(6));
  free("MusicBrainz Track Id", m.mbids?.trackMbid);
  free("MusicBrainz Artist Id", m.mbids?.artistMbid);
  free("MusicBrainz Album Id", m.mbids?.releaseMbid);
  return items;
}

function udtaFor(m, cover) {
  const hdlr = box("hdlr", Buffer.alloc(8), Buffer.from("mdirappl"), Buffer.alloc(9));
  return box("udta", box("meta", Buffer.alloc(4), hdlr, box("ilst", ...ilstItems(m, cover))));
}

export function writeMp4Tags(buf, m, cover) {
  const top = readBoxes(buf);
  const moov = top.find((b) => b.type === "moov");
  if (!moov) throw new Error("Tidal sent an M4A file without a moov box");
  const inner = children(buf, moov);
  const fragmented = top.some((b) => b.type === "moof") || inner.some((b) => b.type === "mvex");
  if (fragmented) {
    for (const tfhd of findAll(buf, "tfhd")) {
      if (buf.readUInt32BE(tfhd.start + tfhd.header) & 0x000001) throw new Error("Unsupported fragmented M4A layout");
    }
  }
  const newMoov = box("moov", ...inner.filter((b) => b.type !== "udta").map((b) => buf.subarray(b.start, b.end)), udtaFor(m, cover));
  const delta = newMoov.length - moov.size;
  if (delta && top.some((b) => b.type === "mdat" && b.start > moov.start)) {
    for (const t of findAll(newMoov, "stco")) {
      const o = t.start + t.header;
      const n = newMoov.readUInt32BE(o + 4);
      for (let i = 0; i < n; i++) {
        const q = o + 8 + i * 4;
        const v = newMoov.readUInt32BE(q);
        if (v >= moov.start) newMoov.writeUInt32BE(v + delta, q);
      }
    }
    for (const t of findAll(newMoov, "co64")) {
      const o = t.start + t.header;
      const n = newMoov.readUInt32BE(o + 4);
      for (let i = 0; i < n; i++) {
        const q = o + 8 + i * 8;
        const v = newMoov.readBigUInt64BE(q);
        if (v >= BigInt(moov.start)) newMoov.writeBigUInt64BE(v + BigInt(delta), q);
      }
    }
  }
  return Buffer.concat([buf.subarray(0, moov.start), newMoov, buf.subarray(moov.end)]);
}

export function readMp4Tags(buf) {
  const tags = [];
  let pictures = 0;
  const ilst = findAll(buf, "ilst")[0];
  if (!ilst) return { tags, pictures };
  for (const item of readBoxes(buf, ilst.start + ilst.header, ilst.end)) {
    const kids = readBoxes(buf, item.start + item.header, item.end);
    const data = kids.find((k) => k.type === "data");
    if (!data) continue;
    const v = buf.subarray(data.start + data.header + 8, data.end);
    if (item.type === "covr") pictures++;
    else if (item.type === "trkn" || item.type === "disk") tags.push([item.type, `${v.readUInt16BE(2)}/${v.readUInt16BE(4)}`]);
    else if (item.type === "----") {
      const name = kids.find((k) => k.type === "name");
      tags.push([buf.toString("utf8", name.start + name.header + 4, name.end), v.toString("utf8")]);
    } else tags.push([item.type, v.toString("utf8")]);
  }
  return { tags, pictures };
}

// ---------------------------------------------------------------- downloads

/** tfetch already retries connection errors, 429 and 5xx; this loop only refetches a body that broke mid-read. */
async function fetchBuffer(url, signal, timeout = SEGMENT_TIMEOUT_MS) {
  for (let attempt = 0; ; attempt++) {
    const res = await tfetch(url, { signal, timeout });
    if (!res.ok) throw Object.assign(new Error(`${hostOf(url)} answered ${res.status}`), { status: res.status });
    try {
      return Buffer.from(await res.arrayBuffer());
    } catch (e) {
      if (signal?.aborted || attempt >= 2) throw signal?.reason ?? e;
      await sleep(_config.baseDelayMs * 2 ** attempt, signal);
    }
  }
}

async function streamToFile(url, file, signal) {
  for (let attempt = 0; ; attempt++) {
    const idle = new AbortController();
    let timer;
    const bump = () => {
      clearTimeout(timer);
      timer = setTimeout(() => idle.abort(new Error("The Tidal stream stalled for 60 seconds")), _config.streamIdleMs);
    };
    const sig = signal ? AbortSignal.any([signal, idle.signal]) : idle.signal;
    bump();
    try {
      const res = await tfetch(url, { signal: sig, timeout: STREAM_TOTAL_MS });
      if (!res.ok) throw Object.assign(new Error(`${hostOf(url)} answered ${res.status}`), { status: res.status });
      const tick = new Transform({
        transform(chunk, _e, cb) {
          bump();
          cb(null, chunk);
        },
      });
      await pipeline(Readable.fromWeb(res.body), tick, createWriteStream(file), { signal: sig });
      return;
    } catch (e) {
      if (signal?.aborted || e.status || attempt >= 2) throw signal?.reason ?? (idle.signal.aborted ? idle.signal.reason : e);
      await sleep(_config.baseDelayMs * 2 ** attempt, signal);
    } finally {
      clearTimeout(timer);
    }
  }
}

function coverSizeOf(settings) {
  const n = Number(settings.coverSize) || 1280;
  return [80, 160, 320, 640, 1280].reduce((best, s) => (Math.abs(s - n) < Math.abs(best - n) ? s : best), 1280);
}

async function bestEffort(what, fn) {
  try {
    return await fn();
  } catch (e) {
    if (e.status !== 404) console.log(`[tidal] ${what} skipped: ${e.message}`);
    return null;
  }
}

// Cached requests are shared across jobs, so they take no job signal and rely on their own timeouts.
const scope = (ctx) => `${resolve(ctx.dataFolder)}|${String(ctx.settings.countryCode ?? "").trim().toUpperCase()}`;

function getAlbum(ctx, id) {
  return cached(`${scope(ctx)}|album|${id}`, CACHE_TTL_MS, () => api(ctx, `/albums/${id}`));
}

function getCover(ctx, album) {
  if (ctx.settings.skipCover || !album.cover) return null;
  const size = coverSizeOf(ctx.settings);
  const url = `https://resources.tidal.com/images/${album.cover.replace(/-/g, "/")}/${size}x${size}.jpg`;
  return bestEffort("cover", () => cached(`cover|${url}`, CACHE_TTL_MS, () => fetchBuffer(url, undefined, 20_000)));
}

function getLyrics(ctx, trackId) {
  if (ctx.settings.skipLyrics) return null;
  return bestEffort("lyrics", () =>
    cached(`${scope(ctx)}|lyrics|${trackId}`, CACHE_TTL_MS, async () => {
      try {
        return (await api(ctx, `/tracks/${trackId}/lyrics`, {}, { timeout: 10_000, retries: 0 })).lyrics || null;
      } catch (e) {
        if (e.status === 404) return null; // remembered: most tracks have no lyrics
        throw e;
      }
    }),
  );
}

/** Fetches urls up to SEGMENT_WINDOW at a time and yields their bodies in order. */
async function* fetchInOrder(urls, signal) {
  const ac = new AbortController();
  const sig = signal ? AbortSignal.any([signal, ac.signal]) : ac.signal;
  const pending = [];
  let next = 0;
  const fill = () => {
    while (next < urls.length && pending.length < SEGMENT_WINDOW) {
      const p = fetchBuffer(urls[next++], sig);
      p.catch(() => {});
      pending.push(p);
    }
  };
  try {
    fill();
    while (pending.length) {
      const buf = await pending.shift();
      fill();
      yield buf;
    }
  } finally {
    ac.abort(); // stop prefetches after a failure
  }
}

const trackTitle = (t) => withVersion(t.title, t.version);

/** ARTIST and ARTISTS: Tidal's, or with `requested` first and Tidal's spellings of it replaced by it. */
function artistTags(track, requested) {
  const tidal = (track.artists ?? []).map((a) => a.name).filter(Boolean);
  if (!requested) return { artist: track.artist?.name || track.artists?.[0]?.name, artists: tidal };
  const names = [requested, ...tidal.map((n) => asRequested(n, requested))];
  return { artist: requested, artists: names.filter((n, i) => names.findIndex((m) => norm(m) === norm(n)) === i) };
}

/** `names` holds the requested track titles and album titles, so a request that has the soundtrack note keeps it. */
function buildMeta(track, album, lyrics, mbids, names = {}, numbered = true) {
  const date = album.releaseDate || track.streamStartDate?.slice(0, 10) || null;
  const albumTitle = album.title || track.album?.title;
  const full = trackTitle(track);
  const requested = names.titles ?? [];
  // A song's requested title is the one its search chose, so an Edit label goes when that title left it off.
  const editOk = requested.some((r) => norm(r) === norm(shownTitle(plainTitle(track), requested)));
  // A result proven by ISRC under another title (`names.title`) is tagged with the requested title, which Aurral checks.
  const title = names.title || titleFor(track, requested, editOk);
  const kept = shownTitle(full, requested);
  return {
    title,
    // The note and label TITLE drops, kept where Navidrome and Picard read them.
    subtitle: [noteOf(title) ? null : noteOf(full), title === kept ? null : labelOf(track)].filter(Boolean).join("; ") || null,
    // A relabeled result (`names.artist`) puts the requested artist first, as its search result did, because
    // Aurral checks these tags after download. Tidal's other names follow.
    ...artistTags(track, names.artist),
    album: albumTitle && shownTitle(albumTitle, names.albums),
    albumArtist: album.artist?.name,
    // Songs go without: Aurral numbers them for the requested edition on import, and Tidal's position can contradict it.
    ...(numbered && { trackNumber: track.trackNumber, trackTotal: album.numberOfTracks, discNumber: track.volumeNumber, discTotal: album.numberOfVolumes }),
    date,
    isrc: track.isrc,
    copyright: track.copyright || album.copyright,
    upc: album.upc,
    replayGain: track.replayGain,
    peak: track.peak,
    lyrics,
    mbids,
  };
}

let loggedHiresCap = false;

/**
 * Downloads one track into `directory`. `nameOf(meta, ext)` returns path parts relative to it.
 * `quality` asks for that quality and fails the track when Tidal sends less, since its name already promised it.
 * Returns the path relative to `directory`.
 */
async function downloadTrack(ctx, trackId, directory, nameOf, { signal, mbids, track, names, numbered = true, quality } = {}) {
  const t0 = Date.now();
  track ??= await api(ctx, `/tracks/${trackId}`, {}, { signal });
  if (!track.allowStreaming || !track.streamReady) throw new Error(`"${track.title}" isn't available to stream`);
  const [album, auth] = await Promise.all([getAlbum(ctx, track.album.id), loadAuth(ctx)]);
  const max = trackMaxQuality(track);
  // No error when nothing wanted fits: an album downloads every track, and Aurral judges each file against its profile.
  const requested = quality ?? qualityOrBest((await qualityPlan(ctx)).wanted, max, auth.hiresCapable);

  const pb = await api(ctx, `/tracks/${track.id}/playbackinfopostpaywall`, { audioquality: requested, playbackmode: "STREAM", assetpresentation: "FULL" }, { signal });
  const delivered = pb.audioQuality;
  if (requested === "HI_RES_LOSSLESS" && delivered !== "HI_RES_LOSSLESS" && max === "HI_RES_LOSSLESS") {
    await updateAuth(ctx, { hiresCapable: false });
    if (!loggedHiresCap) console.log(`[tidal] Tidal delivered ${delivered} for a hi-res track; this account or client ID isn't entitled to hi-res, so results are now capped at LOSSLESS`);
    loggedHiresCap = true;
  }
  if (quality && RANK[delivered] != null && RANK[delivered] < RANK[quality]) throw new Error(`Tidal sent ${delivered} instead of ${quality}`);

  const [lyrics, cover] = await Promise.all([getLyrics(ctx, track.id), getCover(ctx, album)]);
  const meta = buildMeta(track, album, lyrics, mbids, names, numbered);
  const tags = toVorbis(meta);
  const coverSize = coverSizeOf(ctx.settings);
  const manifest = Buffer.from(pb.manifest, "base64").toString("utf8");

  let final;
  let part;
  const target = async (ext) => {
    final = safeJoin(directory, ...nameOf(meta, ext));
    part = `${final}.part`;
    await mkdir(dirname(final), { recursive: true });
  };
  const raw = () => `${part}.raw`;
  try {
    if (pb.manifestMimeType === "application/vnd.tidal.bts") {
      const m = JSON.parse(manifest);
      if (m.encryptionType && m.encryptionType !== "NONE") throw new Error("This track is encrypted, which the plugin can't download");
      const url = m.urls?.[0];
      if (!url) throw new Error("Tidal sent no stream URL");
      const isFlac = /flac/i.test(m.codecs || "") || /flac/i.test(m.mimeType || "");
      if (isFlac && /mp4/i.test(m.mimeType || "")) throw new Error("Tidal sent FLAC in an MP4 container, which the plugin can't handle yet");
      if (isFlac) {
        await target("flac");
        await streamToFile(url, raw(), signal);
        await retagFlacFile(raw(), part, tags, cover, coverSize);
      } else {
        await target("m4a");
        // Streamed to disk first so a stalled CDN trips the idle timer instead of waiting out STREAM_TOTAL_MS.
        await streamToFile(url, raw(), signal);
        await writeFile(part, writeMp4Tags(await readFile(raw()), meta, cover));
      }
    } else if (pb.manifestMimeType === "application/dash+xml") {
      const mpd = parseMpd(manifest);
      const init = await fetchBuffer(mpd.initUrl, signal);
      if (/flac/i.test(mpd.codecs)) {
        await target("flac");
        const rx = new FlacRemuxer(init);
        const fh = await open(part, "w");
        try {
          await fh.write(rx.header(tags, cover, FLAC_PADDING, coverSize));
          for await (const seg of fetchInOrder(mpd.segmentUrls, signal)) await fh.write(rx.segment(seg));
          if (rx.duration) {
            const { position, bytes } = rx.patchBytes();
            await fh.write(bytes, 0, bytes.length, position);
          }
        } finally {
          await fh.close();
        }
      } else if (/mp4a/i.test(mpd.codecs)) {
        await target("m4a");
        const segs = [init];
        for await (const seg of fetchInOrder(mpd.segmentUrls, signal)) segs.push(seg);
        await writeFile(part, writeMp4Tags(Buffer.concat(segs), meta, cover));
      } else throw new Error(`Tidal sent a stream in ${mpd.codecs || "an unknown codec"}, which the plugin can't handle`);
    } else throw new Error(`Tidal sent a ${pb.manifestMimeType} manifest, which the plugin can't read`);

    await rename(part, final);
    const { size } = await stat(final);
    console.log(
      `[tidal] ${meta.artist} - ${meta.title}: ${requested} → ${delivered}, ${size} bytes, ${tags.length} tags, cover ${cover ? "yes" : "no"}, ${Date.now() - t0} ms`,
    );
    return final.slice(resolve(directory).length + 1);
  } finally {
    if (part) {
      await rm(part, { force: true });
      await rm(raw(), { force: true });
    }
  }
}

async function withDeadline(ms, message, fn) {
  const ac = new AbortController();
  const timer = setTimeout(() => ac.abort(Object.assign(new Error(message), { deadline: true })), ms);
  try {
    return await fn(ac);
  } catch (e) {
    throw ac.signal.aborted && ac.signal.reason?.deadline ? ac.signal.reason : e;
  } finally {
    clearTimeout(timer);
  }
}

// ---------------------------------------------------------------- download source

const PROFILE_TTL_MS = 5 * 60_000;
const PROFILE_BACKOFF_MS = 60_000;
let profileFailure = { at: 0, reason: "" };
// The last profile read, used when a reread fails so a short outage doesn't change quality mid-album.
let lastProfile = { url: "", profile: null };

const profileKey = (conn) => `aurral|${conn.url}|qualityProfile`;

/** Aurral's quality profile from its admin `/settings`; nothing else in that answer (it holds other services' secrets) is kept. */
function aurralProfile(ctx) {
  const conn = ctx.api;
  if (!conn?.url || !conn?.key) return Promise.reject(new Error("API access is off"));
  return cached(profileKey(conn), PROFILE_TTL_MS, async () => {
    const res = await tfetch(`${conn.url.replace(/\/+$/, "")}/settings`, { headers: { "X-Api-Key": conn.key }, timeout: 5000, retries: 0 });
    if (!res.ok) throw await errorFrom(res, "Aurral");
    const p = (await res.json().catch(() => null))?.qualityProfile;
    if (!p || typeof p !== "object" || !Array.isArray(p.order) || !Array.isArray(p.enabled) || typeof p.cutoff !== "string") {
      throw new Error("Aurral's answer has no valid quality profile");
    }
    return { order: p.order, enabled: p.enabled, cutoff: p.cutoff };
  });
}

/** Which qualities to ask for, best first, and where that choice came from. */
async function qualityPlan(ctx) {
  const { hiresCapable } = await loadAuth(ctx);
  const typed = (error) => ({ wanted: typedWanted(ctx.settings.quality), hiresCapable, profile: null, source: "Quality setting", error });
  const fromProfile = (profile, error) => ({ wanted: profileWanted(profile), hiresCapable, profile, source: "Aurral profile", error });
  const fallback = (error) =>
    lastProfile.profile && lastProfile.url === ctx.api?.url ? fromProfile(lastProfile.profile, error) : typed(error);
  if (!ctx.settings.autoQuality) return typed();
  if (Date.now() - profileFailure.at < PROFILE_BACKOFF_MS) return fallback(profileFailure.reason);
  try {
    const profile = await aurralProfile(ctx);
    lastProfile = { url: ctx.api.url, profile };
    return fromProfile(profile);
  } catch (e) {
    // Parallel callers share one failed request: log it once.
    if (Date.now() - profileFailure.at >= PROFILE_BACKOFF_MS) {
      profileFailure = { at: Date.now(), reason: e.message };
      const plan = fallback(e.message);
      console.log(`[tidal] Couldn't read Aurral's quality profile (${e.message}); ${plan.profile ? "using the last one read" : `using Quality ${plan.wanted[0]}`}`);
      return plan;
    }
    return fallback(profileFailure.reason);
  }
}

const upgrades = (plan, tier, currentTier) => (plan.profile ? isUpgrade(tier, currentTier, plan.profile) : isBetter(tier, currentTier));

/** The Test message's quality sentence. */
async function qualityLine(ctx) {
  // Test rereads the profile, so a fix or a profile change shows at once.
  profileFailure = { at: 0, reason: "" };
  if (ctx.api?.url) memo.delete(profileKey(ctx.api));
  let plan;
  try {
    plan = await qualityPlan(ctx);
  } catch (e) {
    return `Quality: ${e.message}`;
  }
  const first = plan.wanted.find((q) => !(q === "HI_RES_LOSSLESS" && plan.hiresCapable === false));
  if (plan.profile) {
    const stale = plan.error ? ` — couldn't reread it (${plan.error}), so using the last one read` : "";
    return (first ? `Quality: Aurral profile (${first} first)` : "Quality: Aurral profile — no Tidal quality is enabled, so searches return nothing") + stale;
  }
  return `Quality: Quality setting (${first})${plan.error ? ` — couldn't read Aurral's profile: ${plan.error}` : ""}`;
}

const playable = (x) => x && x.allowStreaming && x.streamReady;

const norm = (s) =>
  String(s ?? "")
    .normalize("NFKD")
    .replace(/\p{M}/gu, "")
    .toLowerCase()
    .replace(/[^\p{L}\p{N}]+/gu, "");

// Tidal adds "(From The ViQueens Soundtrack)" to titles MusicBrainz leaves bare, and Aurral rejects the difference.
// Only a bracketed From … Soundtrack / Motion Picture note goes, never one naming a version.
// So does From "<a quoted name>": Tidal titles James Horner's Aliens theme "Main Title (From "Aliens")".
const NOTE = /\s*[([]\s*from\b(?:[^()[\]]*\b(?:soundtrack|motion picture)\b[^()[\]]*|\s*["“][^"“”()[\]]+["”]\s*)[)\]]/giu;
const VARIANT = /\b(?:live|remix|mix|edit|version|acoustic|instrumental|demo|karaoke|remaster(?:ed)?)\b/iu;
const stripNote = (s) => s.replace(NOTE, (g) => (VARIANT.test(g) ? g : "")).trim() || s;
/** The notes stripNote removes, without brackets: "From The ViQueens Soundtrack". */
const noteOf = (s) =>
  [...s.matchAll(NOTE)].map((m) => m[0]).filter((g) => !VARIANT.test(g)).map((g) => g.trim().slice(1, -1).trim()).join("; ") || null;
/** Tidal's title, without its soundtrack note unless a requested name has the note too. */
const shownTitle = (full, requested = []) => (requested.some((r) => norm(r) === norm(full)) ? full : stripNote(full));
/**
 * Fits a string to Aurral's 500-character limit, which counts UTF-16 units like `.length`.
 * Cuts after the last whole ", "-separated name that fits, else by whole characters.
 */
export function clip(s, max = 500) {
  if (s == null || s.length <= max) return s;
  const at = s.lastIndexOf(", ", max);
  if (at > 0) return s.slice(0, at);
  let out = "";
  for (const c of s) {
    if (out.length + c.length > max) break;
    out += c;
  }
  return out;
}
/** Appends Tidal's version unless the title already holds it in brackets. */
const withVersion = (title, v) =>
  !v || [...String(title ?? "").matchAll(/[([]([^()[\]]*)[)\]]/g)].some((m) => norm(m[1]) === norm(v)) ? title : `${title} (${v})`;

// Tidal's label for the standard cut ("Album Version (Explicit)"), which MusicBrainz leaves off.
// "Single Version" too: Tidal's only Life At Best has "Crazy Girl (Single Version)" as track 2.
// Clean, Radio Edit, Live, Remix, Remastered and any other version never match.
const LABEL = /^(?:(?:album|lp|original|single) version(?: edit)?(?: \(explicit\))?|explicit)$/i;
const labelOf = (t) => (LABEL.test(String(t.version ?? "").trim()) ? t.version.trim() : null);
/** Tidal's title with its version, unless that version is only the standard-cut label. */
const plainTitle = (t) => withVersion(t.title, labelOf(t) ? null : t.version);
/**
 * The title to show and tag: Tidal's, without the soundtrack note and the standard-cut label.
 * An "Edit" or "Single" label may name another cut, so it only goes when `editOk` (lengths agree, or the request names the bare title).
 */
function titleFor(t, requested = [], editOk = false) {
  const full = trackTitle(t);
  const label = labelOf(t);
  if (!label || requested.some((r) => norm(r) === norm(full)) || (/\b(?:edit|single)\b/i.test(label) && !editOk)) return shownTitle(full, requested);
  return shownTitle(plainTitle(t), requested);
}

/** 2 when Tidal's title is the requested one verbatim, 1 when it is once the soundtrack note or standard-cut label goes, else 0. */
const titleMatch = (t, title) => {
  const want = norm(title);
  if (!want) return 0;
  const full = trackTitle(t);
  if (norm(full) === want) return 2;
  return [full, plainTitle(t)].some((s) => norm(shownTitle(s, [title])) === want) ? 1 : 0;
};

/** True when both lengths are known and within 3 seconds of each other. */
const lengthsAgree = (t, track) => !!(t.duration && track.durationMs) && Math.abs(t.duration * 1000 - track.durationMs) <= 3000;

/**
 * 2 when a Tidal artist name is one of `wanted` (normalized names), 1 when it is once Tidal's trailing bracketed
 * note goes ("Bad Meets Evil (Eminem & Royce)"), else 0. Tidal also writes same-named artists that way ("Nirvana (UK)").
 */
const sameArtist = (name, wanted) =>
  wanted.has(norm(name)) ? 2 : wanted.has(norm(String(name ?? "").replace(/\s*[([][^()[\]]*[)\]]\s*$/u, ""))) ? 1 : 0;

const ALBUM_LENGTH_MS = 2000;
/**
 * True when a Tidal track sits on the requested album at the requested position, with the requested title and,
 * when MusicBrainz knows the length, a length within 2 s. Proof of the recording when the artist credit differs and
 * no ISRC settles it. Album titles like "Christmas" repeat across artists, so the position is always required.
 * With no requested length, album and position alone count, as Aurral's own matcher accepts. A missing disc is disc 1.
 */
export function sameAlbumTrack(t, track) {
  if (!titleMatch(t, track.title) || !track.album || !t.album?.title || !track.trackNumber) return false;
  if (norm(shownTitle(t.album.title, [track.album])) !== norm(track.album)) return false;
  if (t.trackNumber !== track.trackNumber || (t.volumeNumber ?? 1) !== (track.discNumber ?? 1)) return false;
  if (!track.durationMs) return true;
  return !!t.duration && Math.abs(t.duration * 1000 - track.durationMs) <= ALBUM_LENGTH_MS;
}

/** True when a Tidal track is the requested recording, so the request's MusicBrainz IDs may be written into it. */
export function matchesRequest(t, track) {
  const artist = new Set([norm(track.artist)].filter(Boolean));
  const how = titleMatch(t, track.title);
  if (!artist.size || !how) return false;
  const by = Math.max(0, ...[t.artist, ...(t.artists ?? [])].map((a) => (a ? sameArtist(a.name, artist) : 0)));
  if (!by) return false;
  const known = !!(t.duration && track.durationMs);
  // A stripped title or a bracket-noted artist is only trusted when both lengths confirm it.
  if ((how === 1 || by === 1) && !known) return false;
  return !known || lengthsAgree(t, track);
}

/** The requested artist, whole and split on joiners ("Timbaland Presents OneRepublic" → both). */
const artistParts = (s) =>
  String(s ?? "").split(/\s*(?:,|&|\+|\/|\b(?:feat|ft)\b\.?|\b(?:featuring|presents|with|and|x|vs)\b\.?)\s*/i).map((p) => p.trim()).filter(Boolean);
const artistNames = (s) => new Set([s, ...artistParts(s)].map(norm).filter(Boolean));

/** Aurral repeats the same search across sources, upgrade passes and Manual Search. */
const searchApi = (ctx, params, deadline) =>
  cached(`${scope(ctx)}|search|${new URLSearchParams(params)}`, SEARCH_TTL_MS, () => api(ctx, "/search", params, { deadline }));

// AurralBrainz, Aurral's daily MusicBrainz copy. It refuses requests without an Aurral/<version> User-Agent,
// and allows 60 uncached lookups a minute per IP, shared with Aurral's own playlist imports.
const BRAINZ = "https://data.aurral.org/v1";
const BRAINZ_UA = "Aurral/3.1.0 aurral-tidal/1.3.5";
const BRAINZ_TIMEOUT_MS = 5000;
const BRAINZ_TTL_MS = 60 * 60_000;
const BRAINZ_PER_MINUTE = 20;
const BRAINZ_LOG_MS = 5 * 60_000;
let brainzCalls = [];
let brainzLoggedAt = 0;

/**
 * MusicBrainz recording IDs for Tidal ISRCs, as a Map of ISRC → recording ID. One request, no retry.
 * Any failure means no evidence: it's logged at most every 5 minutes and never cached, so the next search asks again.
 */
export async function recordingsFor(isrcs, deadline) {
  const keys = [...new Set(isrcs.filter(Boolean).map((s) => String(s).toUpperCase()))].sort();
  if (!keys.length) return new Map();
  try {
    return await cached(`brainz|${keys}`, BRAINZ_TTL_MS, async () => {
      const left = deadline ? deadline - Date.now() : BRAINZ_TIMEOUT_MS;
      if (left <= 0) throw new Error("no search time left");
      const now = Date.now();
      brainzCalls = brainzCalls.filter((at) => now - at < 60_000);
      if (brainzCalls.length >= BRAINZ_PER_MINUTE) throw new Error(`more than ${BRAINZ_PER_MINUTE} lookups this minute`);
      brainzCalls.push(now);
      const url = `${BRAINZ}/ids?keys=${keys.map((k) => `isrc:${encodeURIComponent(k)}`).join(",")}`;
      const res = await tfetch(url, { headers: { "user-agent": BRAINZ_UA, accept: "application/json" }, timeout: Math.min(BRAINZ_TIMEOUT_MS, left), retries: 0 });
      if (!res.ok) {
        await res.body?.cancel().catch(() => {});
        throw new Error(`HTTP ${res.status}`);
      }
      const ids = (await res.json())?.ids ?? {};
      return new Map(keys.flatMap((k) => (ids[`isrc:${k}`]?.recordingId ? [[k, ids[`isrc:${k}`].recordingId]] : [])));
    });
  } catch (e) {
    if (Date.now() - brainzLoggedAt >= BRAINZ_LOG_MS) {
      brainzLoggedAt = Date.now();
      console.log(`[tidal] AurralBrainz ISRC lookup skipped: ${e.message}`);
    }
    return new Map();
  }
}

/** The fields downloadTrack reads, carried in result.data so download needs no /tracks/{id} call. */
const trackSnapshot = (t) => ({
  id: t.id,
  title: t.title,
  version: t.version,
  duration: t.duration,
  allowStreaming: t.allowStreaming,
  streamReady: t.streamReady,
  audioQuality: t.audioQuality,
  mediaMetadata: t.mediaMetadata,
  artist: t.artist,
  artists: t.artists,
  album: t.album && { id: t.album.id, title: t.album.title, cover: t.album.cover },
  trackNumber: t.trackNumber,
  volumeNumber: t.volumeNumber,
  isrc: t.isrc,
  copyright: t.copyright,
  replayGain: t.replayGain,
  peak: t.peak,
  streamStartDate: t.streamStartDate,
});

/**
 * The requested spelling of a Tidal artist name that sameArtist matches ("AnOnYmOuS" → "[anonymous]"), else Tidal's.
 * A match that drops a bracketed note counts only when `loose` (the lengths agree), since "Nirvana (UK)" is another band.
 */
const asRequested = (name, requested, loose = true) =>
  [requested, ...artistParts(requested)].find((r) => r && sameArtist(name, new Set([norm(r)])) >= (loose ? 1 : 2)) ?? name;

/**
 * Tidal's artists joined, each requested one in the requested spelling.
 * A credit too long for Aurral puts the requested names first, so clipping keeps them.
 */
function credit(t, wanted, requested, loose) {
  const names = [...new Set((t.artists ?? []).map((a) => a?.name && asRequested(a.name, requested, loose)).filter(Boolean))];
  const all = names.join(", ");
  if (all.length <= 500) return all || (t.artist?.name ? asRequested(t.artist.name, requested, loose) : "");
  const mine = (n) => wanted.has(norm(n));
  return [...names.filter(mine), ...names.filter((n) => !mine(n))].join(", ");
}

/**
 * The bare-title query returns other artists' songs, so an exact title only counts when it's by the requested artist.
 * 2 for a verbatim title, 1 for one that matches once the soundtrack note goes, so verbatim titles sort first.
 * A bracket-noted artist ("Nirvana (UK)") counts only when the lengths agree too.
 */
const exactMatch = (t, track, wanted) => {
  if (!wanted.size) return titleMatch(t, track.title);
  const by = Math.max(0, ...[t.artist, ...(t.artists ?? [])].map((a) => (a ? sameArtist(a.name, wanted) : 0)));
  return by === 2 || (by === 1 && lengthsAgree(t, track)) ? titleMatch(t, track.title) : 0;
};

const CANDIDATES_MAX = 10;
// Aurral's own limit for an exact title and artist: more than 10 s off is rejected.
const CANDIDATE_LENGTH_MS = 10_000;
/**
 * Results with the requested title by another artist, worth proving the same recording, best title first.
 * Only when no result has the requested title by the requested artist at a length Aurral would accept.
 * Never for "Various Artists", which Aurral matches by each track's own artist.
 * `anyTitle` (for ISRC proof, which doesn't need the title) also keeps other titles of a known length within 10 s,
 * after the title matches, closest length first.
 */
export function candidates(items, track, { anyTitle = false } = {}) {
  const wanted = artistNames(track.artist);
  if (!wanted.size || norm(track.artist) === "variousartists") return [];
  const off = (t) => (t.duration && track.durationMs ? Math.abs(t.duration * 1000 - track.durationMs) : null);
  const near = (t) => off(t) === null || off(t) <= CANDIDATE_LENGTH_MS;
  if (items.some((t) => exactMatch(t, track, wanted) && near(t))) return [];
  return items
    .map((t) => [t, titleMatch(t, track.title)])
    .filter(([t, how]) => (how ? near(t) : anyTitle && off(t) !== null && near(t)))
    .sort((x, y) => y[1] - x[1] || (off(x[0]) ?? 0) - (off(y[0]) ?? 0))
    .slice(0, CANDIDATES_MAX)
    .map(([t]) => t);
}

/**
 * Tidal track IDs proven to be the requested recording although Tidal credits another artist, each mapped to how:
 * "by ISRC" (AurralBrainz names the request's recording) or "by album" (same album and position, never for upgrades,
 * which Aurral doesn't review). Empty when a result already has the requested title and artist.
 */
async function proofs(items, track, upgrade, deadline) {
  const proof = new Map();
  // An ISRC proves the recording whatever Tidal titles it; the album proof still needs the title (sameAlbumTrack).
  const cands = candidates(items, track, { anyTitle: !!track.trackMbid });
  if (!cands.length) return proof;
  const recordings = track.trackMbid ? await recordingsFor(cands.map((t) => t.isrc), deadline) : new Map();
  for (const t of cands) {
    if (track.trackMbid && t.isrc && recordings.get(String(t.isrc).toUpperCase()) === track.trackMbid) proof.set(t.id, "by ISRC");
    else if (!upgrade && sameAlbumTrack(t, track)) proof.set(t.id, "by album");
  }
  return proof;
}

/** The requested artist, then Tidal's other names, for a result proven to be the requested recording. */
function provenCredit(t, requested) {
  const names = [requested, ...(t.artists ?? []).map((a) => a?.name), t.artist?.name].filter(Boolean);
  return names.filter((n, i) => names.findIndex((m) => norm(m) === norm(n)) === i).join(", ");
}

// A featured-artist note ("Be Like That (feat. Swae Lee & Khalid)") on a title the request leaves bare.
const FEAT = /\s*[([]\s*(?:feat|ft|featuring|with)\b\.?[^()[\]]*[)\]]/giu;
/**
 * True when the request names several artists that Aurral reads as one name ("Kane Brown with Swae Lee and Khalid"),
 * Tidal credits every one of them, the lengths agree, and the title matches once a featured-artist note goes.
 * Aurral then compares the file's ARTIST with the whole request, so the tags carry it.
 */
function creditsAll(t, track) {
  const parts = artistParts(track.artist);
  if (parts.length < 2 || !lengthsAgree(t, track)) return false;
  const names = [t.artist, ...(t.artists ?? [])].map((a) => a?.name).filter(Boolean);
  if (!parts.every((p) => names.some((n) => sameArtist(n, new Set([norm(p)]))))) return false;
  return !!titleMatch(t, track.title) || norm(trackTitle(t).replace(FEAT, "")) === norm(track.title);
}

async function searchTracks(input) {
  const { track, upgrade } = input;
  const plan = await qualityPlan(input);
  const deadline = Date.now() + SEARCH_BUDGET_MS;
  // Tidal can miss "Deutschland (Live in Mexico City)" yet find it for "Rammstein Deutschland", so retry without
  // the bracketed version, then the bare title, until a result has the requested title.
  const base = String(track.title ?? "").replace(/\s*[([][^)\]]*[)\]]/g, "").trim();
  const queries = [[track.artist, track.title].filter(Boolean).join(" ")];
  if (track.artist && base && base !== track.title) queries.push(`${track.artist} ${base}`);
  if (track.artist && track.title) queries.push(track.title);
  const wanted = artistNames(track.artist);
  const exact = (t) => exactMatch(t, track, wanted);
  const found = new Map();
  for (const query of queries) {
    if (!query.trim()) continue;
    const r = await searchApi(input, { query, types: "TRACKS", limit: "50" }, deadline);
    for (const t of (r.tracks?.items ?? r.items ?? []).filter(playable)) if (!found.has(t.id)) found.set(t.id, t);
    if ([...found.values()].some(exact)) break;
  }
  const proof = await proofs([...found.values()], track, upgrade, deadline);
  // A proven result first, then exact titles, so the 50-result cap never drops one a later query found.
  const items = [...found.values()].sort((x, y) => proof.has(y.id) - proof.has(x.id) || exact(y) - exact(x));
  const mbids = { trackMbid: track.trackMbid, artistMbid: track.artistMbid, releaseMbid: track.releaseMbid };
  const out = [];
  for (const t of items) {
    const tier = advertisedTier(t, plan.wanted, plan.hiresCapable);
    if (!tier) continue;
    if (upgrade && !upgrades(plan, tier.tier, upgrade.currentTier)) continue;
    const proven = proof.has(t.id);
    // Tidal spelled the requested artist differently ("Bad Meets Evil (Eminem & Royce)"), so the tags respell it too.
    const loose = lengthsAgree(t, track);
    const respelled = (t.artists ?? []).some((a) => a?.name && asRequested(a.name, track.artist, loose) !== a.name);
    // Proven by ISRC under another title ("My Heart Will Go On (Love Theme…)" for "Titanic (1997): My Heart Will Go On"):
    // Aurral rejects a different title, so the result and its tags carry the requested one.
    const retitled = proven && !titleMatch(t, track.title);
    out.push({
      id: String(t.id),
      title: clip(retitled ? track.title : titleFor(t, [track.title], lengthsAgree(t, track))),
      // Aurral splits the credit on commas and matches any name, so a duet matches either artist.
      // A proven result names the requested artist first and keeps Tidal's names after it.
      artist: clip(proven ? provenCredit(t, track.artist) : credit(t, wanted, track.artist, loose)),
      album: t.album?.title ? clip(shownTitle(t.album.title, [track.album])) : null,
      durationMs: t.duration ? t.duration * 1000 : null,
      format: tier.format,
      bitrate: tier.bitrate,
      data: {
        trackId: t.id,
        albumId: t.album?.id ?? null,
        mbids: proven || matchesRequest(t, track) ? mbids : null,
        track: t.album?.id ? trackSnapshot(t) : undefined,
        ...((proven || respelled || creditsAll(t, track)) && { artistAs: track.artist }),
        ...(retitled && { titleAs: track.title }),
      },
    });
  }
  const by = (r) => (proof.has(r.data.trackId) ? ` (confirmed ${proof.get(r.data.trackId)})` : "");
  logSearch("Track", `${track.artist} - ${track.title}`, upgrade, found.size, out, (r) => `${r.id} ${r.artist} - ${r.title} [${r.album}] ${r.durationMs / 1000}s${by(r)}`);
  return out.slice(0, 50);
}

/** One line per search, so Aurral's log shows what Tidal returned when a job fails with "No suitable search results". */
function logSearch(kind, what, upgrade, foundCount, out, describe) {
  const up = upgrade ? `, upgrade from ${upgrade.currentTier ?? "unknown"}` : "";
  const first = out.length ? `; first: ${describe(out[0])} ${out[0].format}` : "";
  console.log(`[tidal] ${kind} search "${what}"${up}: Tidal found ${foundCount}, returned ${Math.min(out.length, 50)}${first}`);
}

async function download(input) {
  const { result, directory } = input;
  const trackId = result.data?.trackId ?? result.id;
  const mbids = result.data?.mbids;
  return withDeadline(JOB_DEADLINE_MS, "Download took longer than 28 minutes", async (ac) => {
    const names = { titles: [result.title], albums: [result.album], artist: result.data?.artistAs, title: result.data?.titleAs };
    const path = await downloadTrack(input, trackId, directory, (m, ext) => [`${safeName(`${m.artist} - ${m.title}`)}.${ext}`], { signal: ac.signal, mbids, track: result.data?.track, names, numbered: false });
    return { path };
  });
}

async function searchAlbum(input) {
  const { album, upgrade } = input;
  const plan = await qualityPlan(input);
  // Tidal credits a compilation to its own name ("Grand Theft Auto VI"), and "Various Artists" in the query buries it
  // under other artists' albums, so a Various Artists album is searched by title and kept only when the title matches.
  const va = norm(album.artist) === "variousartists";
  const query = (va ? [album.title] : [album.artist, album.title]).filter(Boolean).join(" ").trim();
  if (!query) return [];
  // Aurral tries the first albums as listed without matching them, so drop other artists' karaoke and tribute albums,
  // and put albums with the requested title first.
  const wanted = artistNames(album.artist);
  const titled = (a) => !!album.title && norm(shownTitle(a.title, [album.title])) === norm(album.title);
  const byArtist = (a) => (va ? titled(a) : !wanted.size || [a.artist, ...(a.artists ?? [])].some((x) => x && wanted.has(norm(x.name))));
  // Tidal can miss the album for a joined artist ("Timbaland Presents OneRepublic"), so retry with each name on its own.
  const parts = artistParts(album.artist);
  const queries = [query, ...(album.title && parts.length > 1 ? parts.map((p) => `${p} ${album.title}`) : [])];
  const deadline = Date.now() + SEARCH_BUDGET_MS;
  const found = new Map();
  for (const q of queries) {
    const r = await searchApi(input, { query: q, types: "ALBUMS", limit: "50" }, deadline);
    for (const a of (r.albums?.items ?? r.items ?? []).filter(playable).filter(byArtist)) if (!found.has(a.id)) found.set(a.id, a);
    if ([...found.values()].some(titled)) break;
  }
  const albums = [...found.values()].sort((x, y) => titled(y) - titled(x));
  const out = [];
  for (const a of albums) {
    const tier = advertisedTier(a, plan.wanted, plan.hiresCapable);
    if (!tier) continue;
    if (upgrade && !upgrades(plan, tier.tier, upgrade.currentTier)) continue;
    out.push({
      id: String(a.id),
      title: clip(shownTitle(withVersion(a.title, a.version), [album.title])),
      artist: clip(a.artist?.name || a.artists?.[0]?.name || ""),
      year: a.releaseDate ? Number(a.releaseDate.slice(0, 4)) || null : null,
      trackCount: a.numberOfTracks ?? null,
      format: tier.format,
      bitrate: tier.bitrate,
      data: { albumId: a.id },
    });
  }
  logSearch("Album", `${album.artist} - ${album.title}`, upgrade, found.size, out, (r) => `${r.id} ${r.artist} - ${r.title} (${r.trackCount} tracks)`);
  return out.slice(0, 50);
}

async function albumTracks(ctx, albumId, signal) {
  const tracks = [];
  for (let offset = 0; ; offset += 100) {
    const page = await api(ctx, `/albums/${albumId}/items`, { limit: "100", offset: String(offset) }, { signal });
    const items = page.items ?? [];
    for (const it of items) if (it.type === "track" && it.item) tracks.push(it.item);
    if (!items.length || offset + items.length >= (page.totalNumberOfItems ?? 0)) return tracks;
  }
}

// ---------------------------------------------------------------- pending albums (files support)
//
// downloadAlbum only reads the track list and answers { pending }. Aurral lists the files, keeps the ones it wants,
// and polls status every 15 s; only kept tracks are downloaded, into dataFolder/pending/<id>/files. Every call has
// 60 s, so no call waits on a download. State lives on disk because the process stops after 5 idle minutes.

const PENDING_STALE_MS = 24 * 3600_000;
const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
// Aurral reads a file's quality from its name: .flac alone is FLAC standard. The tag goes before the number,
// where Aurral's listing parser drops it, because inside the title it would stop the title from pairing.
const FILE_TIER = {
  HI_RES_LOSSLESS: { ext: "flac", tag: "[24-bit FLAC] - " },
  LOSSLESS: { ext: "flac", tag: "" },
  HIGH: { ext: "m4a", tag: "[AAC 320] - " },
  LOW: { ext: "m4a", tag: "" },
};
const LOW_BITRATE = 96;

const pendingRoot = (ctx) => join(ctx.dataFolder, "pending");
function pendingDir(ctx, id) {
  if (!UUID.test(String(id))) throw new Error("Not a Tidal pending download ID");
  return safeJoin(pendingRoot(ctx), String(id));
}
const stateFile = (ctx, id) => join(pendingDir(ctx, id), "state.json");
const stagingDir = (ctx, id) => join(pendingDir(ctx, id), "files");
const unknownPending = () => new Error("Tidal has no pending download with this ID (it may have been removed after a day untouched)");

// Background downloads by ID: { ac, promise }. Only this process runs them; after a restart status resumes them.
const running = new Map();
// Errors a background run couldn't write to its state file.
const runErrors = new Map();
// One state change at a time per ID.
const locks = new Map();

function withLock(id, fn) {
  const prev = locks.get(id) ?? Promise.resolve();
  const next = prev.then(fn, fn);
  const tail = next.catch(() => {});
  locks.set(id, tail);
  tail.then(() => locks.get(id) === tail && locks.delete(id));
  return next;
}

async function readState(ctx, id) {
  try {
    return JSON.parse(await readFile(stateFile(ctx, id), "utf8"));
  } catch (e) {
    if (e.code === "ENOENT") return null;
    throw e;
  }
}

async function writeState(ctx, id, state) {
  const file = stateFile(ctx, id);
  await mkdir(dirname(file), { recursive: true });
  const tmp = `${file}.${process.pid}.${Math.random().toString(36).slice(2)}.tmp`;
  await writeFile(tmp, JSON.stringify({ ...state, touchedAt: Date.now() }));
  await rename(tmp, file);
}

const exists = (p) => stat(p).then(() => true, () => false);

/** Removes pending albums untouched for a day, except those downloading in this process. Never throws. */
async function sweep(ctx) {
  for (const id of await readdir(pendingRoot(ctx)).catch(() => [])) {
    if (!UUID.test(id) || running.has(id)) continue;
    await withLock(id, async () => {
      const s = await readState(ctx, id).catch(() => null);
      if (running.has(id) || (s && Date.now() - (s.touchedAt ?? 0) < PENDING_STALE_MS)) return;
      if (!s) {
        // A folder with no state is left from a crash; only remove it once it's old too.
        const { mtimeMs } = await stat(pendingDir(ctx, id)).catch(() => ({ mtimeMs: Date.now() }));
        if (Date.now() - mtimeMs < PENDING_STALE_MS) return;
      }
      await rm(pendingDir(ctx, id), { recursive: true, force: true });
    }).catch(() => {});
  }
}

async function downloadAlbum(input) {
  const { result } = input;
  const albumId = result.data?.albumId ?? result.id;
  await sweep(input);
  const [tracks, album, plan] = await Promise.all([albumTracks(input, albumId), getAlbum(input, albumId), qualityPlan(input)]);
  const list = tracks.filter(playable);
  if (!list.length) throw new Error("This album has no tracks available to stream");
  const names = { titles: (input.album?.tracks ?? []).map((t) => t.title), albums: [input.album?.title] };
  // A compilation's files name their own artist, which Aurral reads for a compilation only.
  const va = norm(input.album?.artist) === "variousartists";
  const pad = (n) => String(n ?? 0).padStart(2, "0");
  const files = list.map((t) => {
    const quality = qualityOrBest(plan.wanted, trackMaxQuality(t), plan.hiresCapable);
    const { ext, tag } = FILE_TIER[quality];
    // The same metadata and safeName the download writes, so the listed name is what arrives.
    const m = buildMeta(t, album, null, null, names);
    const by = va ? `${(m.artists?.length ? m.artists : [m.artist]).join(", ")} - ` : "";
    // One safeName over the whole name keeps it, with .part.raw, under the disk's 255-byte limit.
    const path = [safeName(`${m.albumArtist || m.artist || ""} - ${m.album ?? ""}`), `Disc ${m.discNumber || 1}`, `${safeName(`${tag}${pad(m.trackNumber)} - ${by}${m.title}`)}.${ext}`].join("/");
    const kbps = TIER_INFO[quality]?.bitrate ?? LOW_BITRATE;
    return { path, trackId: t.id, quality, ext, label: `${pad(t.trackNumber)} - ${trackTitle(t)}`, size: Math.max(1, Math.round(((t.duration || 1) * kbps * 1000) / 8)), track: trackSnapshot(t) };
  });
  const id = randomUUID();
  const label = `${album.artist?.name ?? ""} - ${album.title ?? ""}`;
  await writeState(input, id, { albumId, label, names, files, kept: null, error: null, createdAt: Date.now() });
  return { pending: id };
}

async function listFiles(input) {
  pendingDir(input, input.id);
  await sweep(input);
  const s = await readState(input, input.id);
  return s ? s.files.map(({ path, size }) => ({ path, size })) : null;
}

async function keepFiles(input) {
  const { id } = input;
  pendingDir(input, id);
  await sweep(input);
  await withLock(id, async () => {
    const s = await readState(input, id);
    if (!s) throw unknownPending();
    if (s.kept) return;
    // The paths are looked up in the saved list, never matched again by name.
    const listed = new Set(s.files.map((f) => f.path));
    const kept = [...new Set(input.paths ?? [])].filter((p) => listed.has(p));
    if (!kept.length) throw new Error("None of the kept files belong to this Tidal album");
    await writeState(input, id, { ...s, kept });
    console.log(`[tidal] Album "${s.label}": kept ${kept.length} of ${s.files.length}`);
  });
  start(input, id);
}

/** Starts the kept tracks that aren't staged yet, in the background, once per ID. */
function start(ctx, id) {
  if (running.has(id)) return;
  const ac = new AbortController();
  const promise = run(ctx, id, ac)
    .catch(async (e) => {
      if (ac.signal.aborted && ac.signal.reason?.discarded) return;
      // Every failure goes to the state file for status to throw; nothing may reach unhandledRejection.
      try {
        await withLock(id, async () => {
          const s = await readState(ctx, id);
          if (s) await writeState(ctx, id, { ...s, error: e.message });
        });
      } catch (w) {
        runErrors.set(id, e.message);
        console.log(`[tidal] Couldn't save a failed album download (${w.message}): ${e.message}`);
      }
    })
    .finally(() => running.get(id)?.promise === promise && running.delete(id));
  running.set(id, { ac, promise });
}

async function removeParts(dir) {
  for (const e of await readdir(dir, { withFileTypes: true }).catch(() => [])) {
    const p = join(dir, e.name);
    if (e.isDirectory()) await removeParts(p);
    else if (/\.part(?:\.raw)?$/.test(e.name)) await rm(p, { force: true });
  }
}

async function run(ctx, id, ac) {
  const s = await readState(ctx, id);
  if (!s?.kept) return;
  const staging = stagingDir(ctx, id);
  await removeParts(staging);
  const byPath = new Map(s.files.map((f) => [f.path, f]));
  const todo = [];
  for (const p of s.kept) if (!(await exists(safeJoin(staging, ...p.split("/"))))) todo.push(byPath.get(p));
  const deadline = Object.assign(new Error("Album took longer than 28 minutes"), { deadline: true });
  const timer = setTimeout(() => ac.abort(deadline), JOB_DEADLINE_MS);
  try {
    let next = 0;
    let failure = null;
    const worker = async () => {
      while (!failure && next < todo.length) {
        const f = todo[next++];
        try {
          const nameOf = (_m, ext) => {
            if (ext !== f.ext) throw new Error(`Tidal sent .${ext} where .${f.ext} was listed`);
            return f.path.split("/");
          };
          await downloadTrack(ctx, f.trackId, staging, nameOf, { signal: ac.signal, track: f.track, names: s.names, quality: f.quality });
        } catch (e) {
          if (!failure) {
            failure = ac.signal.aborted ? ac.signal.reason : new Error(`Couldn't download "${f.label}": ${e.message}`);
            if (!ac.signal.aborted) ac.abort(failure);
          }
        }
      }
    };
    await Promise.all(Array.from({ length: Math.min(ALBUM_CONCURRENCY, todo.length) }, worker));
    if (failure) throw failure;
  } finally {
    clearTimeout(timer);
  }
}

/** Moves a file, copying when it crosses disks. */
async function move(from, to) {
  await mkdir(dirname(to), { recursive: true });
  try {
    await rename(from, to);
  } catch (e) {
    if (e.code !== "EXDEV") throw e;
    await copyFile(from, `${to}.part`);
    await rename(`${to}.part`, to);
    await rm(from, { force: true });
  }
}

async function status(input) {
  const { id, directory } = input;
  pendingDir(input, id);
  await sweep(input);
  return withLock(id, async () => {
    const s = await readState(input, id);
    const error = s?.error ?? runErrors.get(id);
    if (error) {
      runErrors.delete(id);
      await rm(pendingDir(input, id), { recursive: true, force: true });
      throw new Error(error);
    }
    if (!s) throw unknownPending();
    await writeState(input, id, s);
    if (!s.kept || running.has(id)) return { done: false };
    // A track is done once staged, or already handed over by an earlier status that stopped midway.
    const staging = stagingDir(input, id);
    const at = (dir, p) => safeJoin(dir, ...p.split("/"));
    for (const p of s.kept) {
      if (!(await exists(at(staging, p))) && !(await exists(at(directory, p)))) {
        start(input, id);
        return { done: false };
      }
    }
    for (const p of s.kept) if (await exists(at(staging, p))) await move(at(staging, p), at(directory, p));
    await rm(staging, { recursive: true, force: true });
    await rm(stateFile(input, id), { force: true });
    await rm(pendingDir(input, id), { recursive: true, force: true });
    return { done: true };
  });
}

async function discard(input) {
  const { id } = input;
  if (!UUID.test(String(id))) return;
  const job = running.get(id);
  if (job) {
    job.ac.abort(Object.assign(new Error("Discarded"), { discarded: true }));
    await job.promise;
  }
  runErrors.delete(id);
  await withLock(id, () => rm(pendingDir(input, id), { recursive: true, force: true }));
}

/** For tests: the background download of a pending album, if one is running. */
export const _pendingWork = (id) => running.get(id)?.promise;

export default {
  test,
  downloadSource: { search: searchTracks, download, searchAlbum, downloadAlbum, listFiles, keepFiles, status, discard },
};
