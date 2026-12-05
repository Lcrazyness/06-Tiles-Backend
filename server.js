// ============================================================================
// 06-Tiles Backend v3
//   v3: admin-rated levels -> stars, creator points, difficulty beaten, bans/warnings,
//       5-star notifications, battles = rated levels only, first to 3 round wins
//   - REST API: accounts, levels, ratings, stats, leaderboards, admin
//   - Realtime: Socket.IO battle server (presence, quick match, challenges,
//     synced start, live progress, server-computed results, rematch)
// ============================================================================
const http = require("http");
const crypto = require("crypto");
const express = require("express");
const cors = require("cors");
const bcrypt = require("bcryptjs");
const jwt = require("jsonwebtoken");
const { Pool } = require("pg");
const { Server } = require("socket.io");

const app = express();
app.set("trust proxy", 1);
// ---------------------------------------------------------------------------
// bandwidth meter + safety net: counts what the server sends this month (after compression) and sheds the heaviest things first,
// so the free plan's monthly data limit is never hit by surprise. Set BANDWIDTH_BUDGET_MB on Render to change the budget (default 4500 = 4.5 GB).
//   70% "saver": video off    90% "tight": music + decor + video off    100% "paused": only login/admin/health work until the 1st
// ---------------------------------------------------------------------------
const BW_BUDGET = (Number(process.env.BANDWIDTH_BUDGET_MB) || 4500) * 1048576;
const bw = { month: "", cats: {}, dirty: false };
const bwMonth = () => new Date().toISOString().slice(0, 7);
function bwRoll() { const m = bwMonth(); if (bw.month !== m) { bw.month = m; bw.cats = {}; bw.dirty = true; } }
function bwAdd(cat, n) { bwRoll(); bw.cats[cat] = (bw.cats[cat] || 0) + n; bw.dirty = true; }
const bwTotal = () => { bwRoll(); return Object.values(bw.cats).reduce((a, b) => a + b, 0); };
const bwMode = () => { const f = bwTotal() / BW_BUDGET; return f >= 1 ? "paused" : f >= 0.9 ? "tight" : f >= 0.7 ? "saver" : "normal"; };
const bwCat = p => /\/audio$|^\/api\/songs\//.test(p) ? "music" : /^\/api\/videos\/[0-9a-f]{64}$|^\/api\/vods\/\d+\/video$/.test(p) ? "video" : /\/decor$/.test(p) ? "decor" : /\/thumb$/.test(p) ? "thumbs" : /^\/api\/(sync|admin\/backup)/.test(p) ? "backup" : "api";
const BW_MSG = { saver: "Videos are switched off for now to save data.", tight: "Music and extras are switched off for now to save data.", paused: "The server is resting to stay inside its monthly data limit. Back on the 1st." };
const ipHeavy = new Map();   // ip -> { hour, bytes }: nobody gets more than ~400 MB of heavy files per hour
setInterval(() => { const h = Math.floor(Date.now() / 3600000); for (const [k, v] of ipHeavy) if (v.hour !== h) ipHeavy.delete(k); }, 600000).unref();
app.use((req, res, next) => {
    if (req.method === "OPTIONS") return next();
    const cat = bwCat(req.path), mode = bwMode(), heavy = cat === "video" || cat === "music" || cat === "decor";
    const essential = req.path === "/" || req.path === "/api/health" || req.path === "/api/settings" || /^\/api\/(auth|admin)\//.test(req.path);
    if (!essential && (mode === "paused" || (mode === "tight" && heavy) || (mode === "saver" && cat === "video"))) return res.status(503).set("Retry-After", "3600").json({ success: false, saver: true, mode, message: BW_MSG[mode] });
    if (heavy) {
        const h = Math.floor(Date.now() / 3600000), e = ipHeavy.get(req.ip);
        if (e && e.hour === h && e.bytes > 400 * 1048576) return res.status(429).json({ success: false, message: "Slow down - too much music/video from this connection this hour (limit about 400 MB per hour). Offline downloads can simply be continued later." });
    }
    let sent = 0; const w = res.write, en = res.end;
    res.write = function (c, ...a) { if (c && typeof c !== "function") sent += Buffer.byteLength(c); return w.call(this, c, ...a); };
    res.end = function (c, ...a) { if (c && typeof c !== "function") sent += Buffer.byteLength(c); return en.call(this, c, ...a); };
    res.on("close", () => {
        bwAdd(cat, sent + 300);
        if (heavy) { const h = Math.floor(Date.now() / 3600000), e = ipHeavy.get(req.ip); if (e && e.hour === h) e.bytes += sent; else ipHeavy.set(req.ip, { hour: h, bytes: sent }); }
    });
    next();
});
// GET answers are stored by the browser but re-checked with the server each time (ETag): unchanged levels/lists come back as a tiny 304, never stale
app.use((req, res, next) => { if (req.method === "GET" && !req.headers.authorization && req.path.startsWith("/api/")) res.set("Cache-Control", "no-cache"); next(); });
function bwReport() {
    const total = bwTotal(), mb = n => Math.round(n / 104857.6) / 10;
    return { month: bw.month, usedMB: mb(total), budgetMB: mb(BW_BUDGET), percent: Math.round(total / BW_BUDGET * 1000) / 10, mode: bwMode(),
        byType: Object.fromEntries(Object.entries(bw.cats).sort((a, b) => b[1] - a[1]).map(([k, v]) => [k, mb(v)])), note: "Counts what this server sent (after compression), restarts lose up to a minute. Render's own dashboard is the final word." };
}
async function bwLoad() { try { const r = await pool.query("SELECT value FROM app_meta WHERE key = 'bandwidth'"); if (r.rows.length) { const d = JSON.parse(r.rows[0].value); if (d.month === bwMonth()) { bw.month = d.month; bw.cats = d.cats || {}; } } } catch (e) { console.warn("bandwidth load failed", e.message); } bwRoll(); }
async function bwSave() { if (!bw.dirty) return; bw.dirty = false; try { await pool.query("INSERT INTO app_meta (key, value) VALUES ('bandwidth', $1) ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value", [JSON.stringify({ month: bw.month, cats: bw.cats })]); } catch (e) { bw.dirty = true; } }
setInterval(bwSave, 60000).unref();
process.on("SIGTERM", () => { const m = process.memoryUsage(); console.warn("SIGTERM received (Render is stopping this instance) - rss " + Math.round(m.rss / 1e6) + "MB heap " + Math.round(m.heapUsed / 1e6) + "MB ext " + Math.round(m.external / 1e6) + "MB uptime " + Math.round(process.uptime()) + "s"); bwSave().finally(() => process.exit(0)); });
// gzip JSON/text responses (levels carry big JSON; this cuts outgoing bandwidth a lot). Falls back silently if the package is missing.
try { app.use(require("compression")({ threshold: 1024 })); } catch (e) { console.warn("compression not installed; run npm install"); }
const server = http.createServer(app);
const io = new Server(server, {
    cors: { origin: true, credentials: true },
    maxHttpBufferSize: 8e6,
    perMessageDeflate: { threshold: 1024 },
    pingInterval: 25000,     // school / proxy networks stall for a while: be patient before calling a client dead
    pingTimeout: 60000,
    transports: ["polling", "websocket"],
    connectionStateRecovery: { maxDisconnectionDuration: 60000 }
});

const PORT = process.env.PORT || 3000;
const DATABASE_URL = process.env.DATABASE_URL;
const JWT_SECRET = process.env.JWT_SECRET;
// Comma-separated list of admin usernames (case-insensitive). Defaults to the original admin.
const ADMIN_USERNAMES = (process.env.ADMIN_USERNAMES || "wcrazyness").split(",").map(s => s.trim().toLowerCase()).filter(Boolean);

if (!DATABASE_URL) { console.error("DATABASE_URL is not configured."); process.exit(1); }
if (!JWT_SECRET) { console.error("JWT_SECRET is not configured."); process.exit(1); }

const pool = new Pool({
    connectionString: DATABASE_URL,
    ssl: process.env.NODE_ENV === "production" ? { rejectUnauthorized: false } : false,
    max: Number(process.env.PG_POOL_MAX) || 8, idleTimeoutMillis: 30000, connectionTimeoutMillis: 15000, keepAlive: true
});
// A dropped idle DB connection or a stray rejected promise must never kill the process (that is what shows up as a 502 on Render).
pool.on("error", e => console.warn("pg pool error (ignored):", e && e.message));
process.on("unhandledRejection", e => console.error("unhandledRejection (ignored):", e && (e.stack || e.message || e)));
process.on("uncaughtException", e => console.error("uncaughtException (ignored):", e && (e.stack || e.message || e)));

// ---- memory protection (Render free = 512 MB): only a few heavy downloads (full levels, audio, decor, backups) may run at once; the rest wait their turn ----
try { require("v8").setFlagsFromString("--max-old-space-size=300"); } catch (e) {}
// Diagnostics: during the first 3 minutes after a start (and whenever memory is high) every request is logged with the memory it met, so a restart shows what was running.
app.use((req, res, next) => {
    const m = process.memoryUsage();
    if (process.uptime() < 180 || m.rss > 200e6) { console.log("REQ " + req.method + " " + req.originalUrl.slice(0, 90) + " rss " + Math.round(m.rss / 1e6) + "MB up " + Math.round(process.uptime()) + "s"); }
    next();
});
const HEAVY_RE = /^\/api\/(levels\/[0-9a-f-]{36}$|offline\/|cloud|admin\/backup|songs\/[^/]+\/audio)/i;   // video streaming is NOT limited (it is range-based and slow)
let heavyActive = 0; const heavyWait = [];
function heavyNext() { while (heavyActive < 2 && heavyWait.length) { const w = heavyWait.shift(); heavyActive++; w(); } }
app.use((req, res, next) => {
    if (req.method !== "GET" || !HEAVY_RE.test(req.path) || req.query.lite) return next();
    if (heavyWait.length > 400) { res.set("Retry-After", "3"); return res.status(503).json({ success: false, message: "The server is busy - try again in a moment." }); }
    let done = false; const release = () => { if (done) return; done = true; clearTimeout(guard); heavyActive--; heavyNext(); };
    const guard = setTimeout(release, 20000);   // a stalled request can never hold a slot for more than 20 s
    res.on("finish", release); res.on("close", release);
    heavyWait.push(() => next()); heavyNext();
});
setInterval(() => { const m = process.memoryUsage(); if (m.heapUsed > 200e6 || m.rss > 150e6) console.warn("MEM heap " + Math.round(m.heapUsed / 1e6) + "MB rss " + Math.round(m.rss / 1e6) + "MB heavy " + heavyActive + "/" + heavyWait.length); }, 3000).unref();
app.use(cors({ origin: true, credentials: true }));
app.use((req, res, next) => req.path === "/api/admin/backup/import" ? next() : express.json({ limit: "16mb" })(req, res, next));   // the restore route has its own, bigger limit

// ---------------------------------------------------------------------------
// helpers
// ---------------------------------------------------------------------------
const hits = new Map();
// count: "all" (default) counts every request; "success" counts only requests that worked (2xx); "failure" counts only the ones that failed.
// Sign-ups use "success" and logins use "failure", so people sharing one Wi-Fi/school/phone network don't lock each other out.
function rateLimit(name, max, windowMs, count = "all") {
    return (req, res, next) => {
        const key = name + ":" + (req.ip || "");
        const now = Date.now();
        let entry = hits.get(key);
        if (!entry || entry.reset < now) { entry = { count: 0, reset: now + windowMs }; hits.set(key, entry); }
        if (entry.count >= max) {
            const mins = Math.max(1, Math.ceil((entry.reset - now) / 60000));
            return res.status(429).json({ success: false, message: "Too many requests from this network - try again in about " + mins + " minute" + (mins === 1 ? "" : "s") + "." });
        }
        if (count === "all") entry.count++;
        else res.on("finish", () => { const ok = res.statusCode < 400; if ((count === "success") === ok) entry.count++; });
        next();
    };
}
setInterval(() => { const now = Date.now(); for (const [k, v] of hits) if (v.reset < now) hits.delete(k); }, 60000).unref();

const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const isUuid = v => UUID_RE.test(String(v || ""));
// "Owners" are the usernames in ADMIN_USERNAMES (can't be demoted). Any admin can make other players admins;
// only owners can take admin away again.
const isAdminName = name => ADMIN_USERNAMES.includes(String(name || "").trim().toLowerCase());
async function modLog(userId, adminName, action, detail) { try { await pool.query("INSERT INTO mod_log (user_id, admin_name, action, detail) VALUES ($1,$2,$3,$4)", [userId, adminName, action, String(detail || "").slice(0, 400)]); } catch (e) { console.error("modLog", e); } }
const isAdminRow = row => !!row && (isAdminName(row.username) || !!row.is_admin);
const clampInt = (v, lo, hi, d = 0) => { const n = Math.floor(Number(v)); return Number.isFinite(n) ? Math.max(lo, Math.min(hi, n)) : d; };
const DIFFICULTIES = ["Easy", "Normal", "Hard", "Harder", "Insane", "Extreme"];

// Official levels shipped with the server (see ./levels/*.json). Seeded once; admins can delete/edit them afterwards.
async function seedOfficialLevels() {
    const fs = require("fs"), path = require("path");
    const dir = path.join(__dirname, "levels");
    if (!fs.existsSync(dir)) return;
    for (const file of fs.readdirSync(dir).filter(f => f.endsWith(".json")).sort()) {
        const key = "seeded:" + file;
        const done = await pool.query("SELECT 1 FROM app_meta WHERE key = $1", [key]);
        if (done.rows.length) continue;
        try {
            const raw = JSON.parse(fs.readFileSync(path.join(dir, file), "utf8"));
            const clean = sanitizeLevel(raw);
            if (clean.error) { console.error("Seed level " + file + " invalid: " + clean.error); continue; }
            await pool.query(
                `INSERT INTO levels (name, author_id, author, icon, level_data, effects, lives, fps, audio_offset, disable_holds, difficulty, meta, featured, rated_stars)
                 VALUES ($1,NULL,$2,$3,$4::jsonb,$5::jsonb,$6,$7,$8,$9,$10,$11::jsonb,TRUE,$12)`,
                [clean.name, String(raw.author || "06 Tiles").slice(0, 20), clean.icon, JSON.stringify(clean.notes), JSON.stringify(clean.effects),
                 clean.lives, clean.fps, clean.audioOffset, clean.disableHolds, clean.difficulty, JSON.stringify(clean.meta), clampInt(raw.ratedStars, 1, 10, 5)]
            );
            await pool.query("INSERT INTO app_meta (key, value) VALUES ($1, NOW()::text) ON CONFLICT DO NOTHING", [key]);
            console.log("Seeded official level: " + clean.name);
        } catch (error) { console.error("Seeding " + file + " failed:", error); }
    }
}

// ---------------------------------------------------------------------------
// The six Thanksgiving levels (Easy -> Extreme) are generated here, so there are no level files to upload. They are added to the database once
// (see seedThanksgivingLevels), tagged "thanksgiving" and rated. Same seed = same level every time.
// ---------------------------------------------------------------------------
function tgBuild(spec) {
    let st = spec.seed >>> 0;
    const rnd = () => { st = (st + 0x6D2B79F5) >>> 0; let t = st; t = Math.imul(t ^ (t >>> 15), t | 1); t ^= t + Math.imul(t ^ (t >>> 7), t | 61); return ((t ^ (t >>> 14)) >>> 0) / 4294967296; };
    const beat = 60 / spec.bpm, step = beat * spec.step, notes = [];
    const busyUntil = [0, 0, 0, 0];      // a held lane is not used again until the hold ends
    let last = -1, run = 0, t = 2.0;
    const pickLane = (avoid, allowJack) => {
        const opts = [0, 1, 2, 3].filter(l => !avoid.includes(l) && busyUntil[l] <= t - 0.02);
        if (!opts.length) return -1;
        let pool = opts.filter(l => l !== last || (allowJack && run < spec.maxJack));
        if (!pool.length) pool = opts;
        // prefer lanes close to the last one (keeps it playable), sometimes jump
        if (last >= 0 && rnd() > spec.jump) { const near = pool.filter(l => Math.abs(l - last) <= 1); if (near.length) pool = near; }
        return pool[Math.floor(rnd() * pool.length)];
    };
    while (t < spec.length) {
        const bp = (t - 2.0) / beat, phrase = Math.floor(bp / 8), inPhrase = bp - phrase * 8;   // 8-beat phrases: a rest at the end, busier in the middle
        const burst = !!spec.burst && phrase % 5 === 4 && inPhrase < 4;                           // every 5th phrase starts with a double-speed burst
        const rest = inPhrase >= 7 || (phrase % 4 === 3 && inPhrase >= 5.5);
        let d = spec.density * (0.8 + 0.2 * Math.sin(phrase * 1.3));
        if (burst) d = Math.min(1, d + 0.15);
        if (!rest && rnd() < d) {
            const lane = pickLane([], burst);
            if (lane >= 0) {
                const n = { time: t, lane, isHold: false, holdDuration: 0 };
                if (!burst && rnd() < spec.hold && inPhrase < 6) { n.isHold = true; n.holdDuration = Math.round(beat * (1 + Math.floor(rnd() * 2)) * 1000) / 1000; busyUntil[lane] = t + n.holdDuration + 0.05; }
                notes.push(n); run = lane === last ? run + 1 : 0; last = lane;
                if (!n.isHold && !burst && rnd() < spec.chord) {
                    const l2 = pickLane([lane], false);
                    if (l2 >= 0) {
                        notes.push({ time: t, lane: l2, isHold: false, holdDuration: 0 });
                        if (spec.triple && rnd() < spec.triple) { const l3 = pickLane([lane, l2], false); if (l3 >= 0) notes.push({ time: t, lane: l3, isHold: false, holdDuration: 0 }); }
                    }
                }
            }
        }
        t += burst ? step / 2 : step;
    }
    return notes.map(n => ({ time: Math.round(n.time * 1000) / 1000, lane: n.lane, isHold: n.isHold, holdDuration: n.holdDuration }));
}
function buildThanksgivingLevels() {
    const L = [
        { name: "Turkey Trot", difficulty: "Easy", stars: 1, bpm: 72, step: 1, length: 52, density: 0.85, chord: 0, hold: 0.06, jump: 0.15, maxJack: 1, lives: 5, seed: 1101, bg: "#7a4a1e", desc: "A gentle jog around the farm. One tile at a time." },
        { name: "Pumpkin Patch", difficulty: "Normal", stars: 2, bpm: 100, step: 0.5, length: 62, density: 0.58, chord: 0, hold: 0.07, jump: 0.2, maxJack: 1, lives: 4, seed: 1202, bg: "#8a4a12", desc: "Weave between the pumpkins. Steady taps and a few holds." },
        { name: "Cranberry Rush", difficulty: "Hard", stars: 3, bpm: 126, step: 0.5, length: 70, density: 0.66, chord: 0.07, hold: 0.07, jump: 0.3, maxJack: 2, lives: 3, seed: 1303, bg: "#7a1f2e", desc: "Tart, fast and a little sneaky. Watch for the double tiles." },
        { name: "Gravy Train", difficulty: "Harder", stars: 4, bpm: 144, step: 0.5, length: 78, density: 0.74, chord: 0.13, hold: 0.07, jump: 0.35, maxJack: 2, lives: 3, seed: 1404, bg: "#6b3d14", desc: "All aboard! Streams, doubles and no brakes." },
        { name: "Harvest Moon", difficulty: "Insane", stars: 5, bpm: 164, step: 0.5, length: 86, density: 0.82, chord: 0.2, hold: 0.07, jump: 0.4, maxJack: 3, burst: true, lives: 3, seed: 1505, bg: "#3b1f4a", desc: "The field glows under the moon. Bursts of jacks and chords." },
        { name: "Feast Mode", difficulty: "Extreme", stars: 6, bpm: 188, step: 0.5, length: 96, density: 0.9, chord: 0.27, triple: 0.08, hold: 0.06, jump: 0.45, maxJack: 4, burst: true, lives: 3, seed: 1606, bg: "#4a0d0d", desc: "Seconds on everything. Beat this one and the whole table is yours." }
    ];
    return L.map(x => ({ name: x.name, author: "06 Tiles", difficulty: x.difficulty, ratedStars: x.stars, lives: x.lives, bpm: x.bpm, backgroundColor: x.bg, description: "🦃 Thanksgiving event - " + x.desc, data: tgBuild(x) }));
}
async function seedThanksgivingLevels() {
    for (const raw of buildThanksgivingLevels()) {
        const key = "seeded:tg2026:" + raw.name;
        try {
            if ((await pool.query("SELECT 1 FROM app_meta WHERE key = $1", [key])).rows.length) continue;
            const clean = sanitizeLevel(raw);
            if (clean.error) { console.error("Thanksgiving level " + raw.name + " invalid: " + clean.error); continue; }
            clean.meta.tags = ["thanksgiving"];
            await pool.query(
                `INSERT INTO levels (name, author_id, author, icon, level_data, effects, lives, fps, audio_offset, disable_holds, difficulty, meta, featured, rated_stars)
                 VALUES ($1,NULL,$2,NULL,$3::jsonb,'[]'::jsonb,$4,$5,0,FALSE,$6,$7::jsonb,TRUE,$8)`,
                [clean.name, raw.author, JSON.stringify(clean.notes), clean.lives, clean.fps, clean.difficulty, JSON.stringify(clean.meta), raw.ratedStars]);
            await pool.query("INSERT INTO app_meta (key, value) VALUES ($1, NOW()::text) ON CONFLICT DO NOTHING", [key]);
            console.log("Seeded Thanksgiving level: " + clean.name);
        } catch (error) { console.error("Seeding Thanksgiving level " + raw.name + " failed:", error); }
    }
}

async function initializeDatabase() {
    await pool.query("CREATE EXTENSION IF NOT EXISTS pgcrypto");
    await pool.query(`
        CREATE TABLE IF NOT EXISTS users (
            id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            username VARCHAR(20) NOT NULL UNIQUE,
            email VARCHAR(254) NOT NULL UNIQUE,
            password_hash TEXT NOT NULL,
            profile_icon TEXT,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            games_played INTEGER NOT NULL DEFAULT 0,
            games_completed INTEGER NOT NULL DEFAULT 0,
            total_score BIGINT NOT NULL DEFAULT 0,
            best_score BIGINT NOT NULL DEFAULT 0,
            total_notes_hit BIGINT NOT NULL DEFAULT 0,
            battle_wins INTEGER NOT NULL DEFAULT 0,
            battle_losses INTEGER NOT NULL DEFAULT 0
        )
    `);
    await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS profile_icon TEXT");
    await pool.query(`
        CREATE TABLE IF NOT EXISTS levels (
            id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
            name VARCHAR(80) NOT NULL,
            author_id UUID REFERENCES users(id) ON DELETE SET NULL,
            author VARCHAR(20) NOT NULL,
            icon TEXT,
            level_data JSONB NOT NULL DEFAULT '[]'::jsonb,
            effects JSONB NOT NULL DEFAULT '[]'::jsonb,
            lives INTEGER NOT NULL DEFAULT 3,
            fps INTEGER NOT NULL DEFAULT 60,
            audio_offset INTEGER NOT NULL DEFAULT 0,
            disable_holds BOOLEAN NOT NULL DEFAULT FALSE,
            difficulty VARCHAR(20) NOT NULL DEFAULT 'Normal',
            plays INTEGER NOT NULL DEFAULT 0,
            rating_total INTEGER NOT NULL DEFAULT 0,
            rating_count INTEGER NOT NULL DEFAULT 0,
            featured BOOLEAN NOT NULL DEFAULT FALSE,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
    `);
    await pool.query("ALTER TABLE levels ADD COLUMN IF NOT EXISTS featured BOOLEAN NOT NULL DEFAULT FALSE");
    // v2: level appearance + editor grid settings now persist online
    await pool.query("ALTER TABLE levels ADD COLUMN IF NOT EXISTS meta JSONB NOT NULL DEFAULT '{}'::jsonb");
    await pool.query(`
        CREATE TABLE IF NOT EXISTS level_ratings (
            level_id UUID NOT NULL REFERENCES levels(id) ON DELETE CASCADE,
            user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            stars SMALLINT NOT NULL CHECK (stars BETWEEN 1 AND 5),
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            PRIMARY KEY (level_id, user_id)
        )
    `);
    // v3
    await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS banned_until TIMESTAMPTZ");
    await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS ban_reason TEXT");
    await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS pending_warning TEXT");
    await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS warning_at TIMESTAMPTZ");
    await pool.query("ALTER TABLE levels ADD COLUMN IF NOT EXISTS rated_stars SMALLINT NOT NULL DEFAULT 0");
    await pool.query(`
        CREATE TABLE IF NOT EXISTS level_completions (
            user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
            level_id UUID NOT NULL REFERENCES levels(id) ON DELETE CASCADE,
            best_score BIGINT NOT NULL DEFAULT 0,
            completed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            PRIMARY KEY (user_id, level_id)
        )
    `);
    await pool.query(`
        CREATE TABLE IF NOT EXISTS admin_notifications (
            id BIGSERIAL PRIMARY KEY,
            type VARCHAR(30) NOT NULL,
            level_id UUID REFERENCES levels(id) ON DELETE CASCADE,
            user_id UUID REFERENCES users(id) ON DELETE SET NULL,
            message TEXT NOT NULL DEFAULT '',
            read BOOLEAN NOT NULL DEFAULT FALSE,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            UNIQUE (type, level_id, user_id)
        )
    `);
    await pool.query("CREATE INDEX IF NOT EXISTS admin_notifications_unread_idx ON admin_notifications (read, created_at DESC)");
    await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS is_admin BOOLEAN NOT NULL DEFAULT FALSE");
    await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS bonus_stars INTEGER NOT NULL DEFAULT 0");
    await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS bonus_extreme INTEGER NOT NULL DEFAULT 0");
    await pool.query("CREATE TABLE IF NOT EXISTS stat_claims (user_id UUID PRIMARY KEY REFERENCES users(id) ON DELETE CASCADE, data JSONB NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW())");
    await pool.query("CREATE TABLE IF NOT EXISTS device_codes (id SERIAL PRIMARY KEY, user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE, code_hash TEXT NOT NULL UNIQUE, created_by TEXT, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), expires_at TIMESTAMPTZ NOT NULL, used_at TIMESTAMPTZ)");
    await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS bonus_creator INTEGER NOT NULL DEFAULT 0");
    await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS elo INTEGER NOT NULL DEFAULT 1000");
    await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS rank_rp INTEGER NOT NULL DEFAULT 0");
    await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS event_badges TEXT[] NOT NULL DEFAULT '{}'");
    await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS event_days TEXT[] NOT NULL DEFAULT '{}'");
    await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS coins INTEGER NOT NULL DEFAULT 0");
    await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS xmas_items TEXT[] NOT NULL DEFAULT '{}'");
    await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS advent_days TEXT[] NOT NULL DEFAULT '{}'");
    await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS chest_n INTEGER NOT NULL DEFAULT 0");
    await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS chest_p INTEGER NOT NULL DEFAULT 0");
    await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS chest_opened INTEGER NOT NULL DEFAULT 0");
    await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS chest_up INTEGER NOT NULL DEFAULT 0");
    await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS potions_luck INTEGER NOT NULL DEFAULT 0");
    await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS luck_until BIGINT NOT NULL DEFAULT 0");
    await pool.query("CREATE TABLE IF NOT EXISTS chest_pickups (user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE, slot BIGINT NOT NULL, level_id TEXT NOT NULL, tile INTEGER NOT NULL, at TIMESTAMPTZ NOT NULL DEFAULT NOW(), PRIMARY KEY (user_id, slot, level_id, tile))");
    await pool.query("CREATE TABLE IF NOT EXISTS chest_log (id BIGSERIAL PRIMARY KEY, user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE, at TIMESTAMPTZ NOT NULL DEFAULT NOW(), chest TEXT NOT NULL, tier INTEGER NOT NULL, item TEXT NOT NULL, roll NUMERIC(8,4) NOT NULL, need NUMERIC(8,4), dupe BOOLEAN NOT NULL DEFAULT FALSE, lucky BOOLEAN NOT NULL DEFAULT FALSE)");
    await pool.query("CREATE INDEX IF NOT EXISTS chest_log_user ON chest_log (user_id, id DESC)");
    await pool.query("CREATE TABLE IF NOT EXISTS token_log (id BIGSERIAL PRIMARY KEY, sender UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE, target UUID, kind TEXT NOT NULL, at TIMESTAMPTZ NOT NULL DEFAULT NOW())");
    await pool.query("CREATE INDEX IF NOT EXISTS token_log_sender ON token_log (sender, at DESC)");
    await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS ranked_wins INTEGER NOT NULL DEFAULT 0");
    await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS ranked_losses INTEGER NOT NULL DEFAULT 0");
    await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS cosmetics JSONB NOT NULL DEFAULT '{}'::jsonb");
    await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS flags INTEGER NOT NULL DEFAULT 0");
    await pool.query("ALTER TABLE admin_notifications ADD COLUMN IF NOT EXISTS target_user_id UUID REFERENCES users(id) ON DELETE CASCADE");
    await pool.query(`CREATE TABLE IF NOT EXISTS level_records (
        user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE, level_id UUID NOT NULL REFERENCES levels(id) ON DELETE CASCADE,
        best_pct SMALLINT NOT NULL DEFAULT 0, best_score BIGINT NOT NULL DEFAULT 0, completed BOOLEAN NOT NULL DEFAULT FALSE,
        updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), PRIMARY KEY (user_id, level_id))`);
    await pool.query("CREATE INDEX IF NOT EXISTS level_records_board_idx ON level_records (level_id, completed DESC, best_pct DESC, best_score DESC)");
    await pool.query(`CREATE TABLE IF NOT EXISTS daily_claims (user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE, day DATE NOT NULL, level_id UUID, PRIMARY KEY (user_id, day))`);
    await pool.query(`CREATE TABLE IF NOT EXISTS reports (id BIGSERIAL PRIMARY KEY, kind VARCHAR(10) NOT NULL, level_id UUID REFERENCES levels(id) ON DELETE CASCADE,
        target_user_id UUID REFERENCES users(id) ON DELETE CASCADE, reporter_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE, reason TEXT NOT NULL DEFAULT '', created_at TIMESTAMPTZ NOT NULL DEFAULT NOW())`);
    await pool.query(`CREATE TABLE IF NOT EXISTS mod_log (id BIGSERIAL PRIMARY KEY, user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE, admin_name VARCHAR(30) NOT NULL,
        action VARCHAR(20) NOT NULL, detail TEXT NOT NULL DEFAULT '', created_at TIMESTAMPTZ NOT NULL DEFAULT NOW())`);
    await pool.query(`CREATE TABLE IF NOT EXISTS friendships (user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE, friend_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
        status VARCHAR(10) NOT NULL DEFAULT 'pending', created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), PRIMARY KEY (user_id, friend_id))`);
    await pool.query(`CREATE TABLE IF NOT EXISTS level_comments (id BIGSERIAL PRIMARY KEY, level_id UUID NOT NULL REFERENCES levels(id) ON DELETE CASCADE,
        user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE, username VARCHAR(20) NOT NULL, text VARCHAR(300) NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW())`);
    await pool.query("CREATE INDEX IF NOT EXISTS level_comments_idx ON level_comments (level_id, created_at DESC)");
    await pool.query("ALTER TABLE level_comments ADD COLUMN IF NOT EXISTS parent_id BIGINT");
    await pool.query("ALTER TABLE level_comments ADD COLUMN IF NOT EXISTS pinned BOOLEAN NOT NULL DEFAULT FALSE");
    await pool.query("CREATE TABLE IF NOT EXISTS comment_likes (comment_id BIGINT NOT NULL REFERENCES level_comments(id) ON DELETE CASCADE, user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE, PRIMARY KEY (comment_id, user_id))");
    await pool.query(`CREATE TABLE IF NOT EXISTS level_versions (id BIGSERIAL PRIMARY KEY, level_id UUID NOT NULL REFERENCES levels(id) ON DELETE CASCADE, snapshot JSONB NOT NULL, saved_at TIMESTAMPTZ NOT NULL DEFAULT NOW())`);
    await pool.query("CREATE INDEX IF NOT EXISTS level_versions_idx ON level_versions (level_id, saved_at DESC)");
    await pool.query(`CREATE TABLE IF NOT EXISTS drafts (id UUID PRIMARY KEY DEFAULT gen_random_uuid(), owner_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE, owner VARCHAR(20) NOT NULL,
        name VARCHAR(80) NOT NULL, data JSONB NOT NULL, verifier_id UUID REFERENCES users(id) ON DELETE SET NULL, collaborators JSONB NOT NULL DEFAULT '[]'::jsonb,
        verified BOOLEAN NOT NULL DEFAULT FALSE, verified_by VARCHAR(20), rev INTEGER NOT NULL DEFAULT 1, level_id UUID REFERENCES levels(id) ON DELETE SET NULL, updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW())`);
    await pool.query("ALTER TABLE levels ADD COLUMN IF NOT EXISTS audio TEXT");
    await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS username_changed_at TIMESTAMPTZ");
    await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS muted_until TIMESTAMPTZ");
    await pool.query("ALTER TABLE reports ADD COLUMN IF NOT EXISTS handled BOOLEAN NOT NULL DEFAULT FALSE");
    await pool.query(`CREATE TABLE IF NOT EXISTS admin_log (id BIGSERIAL PRIMARY KEY, admin_name VARCHAR(30) NOT NULL, action VARCHAR(30) NOT NULL,
        target TEXT NOT NULL DEFAULT '', detail TEXT NOT NULL DEFAULT '', created_at TIMESTAMPTZ NOT NULL DEFAULT NOW())`);
    await pool.query("ALTER TABLE levels ADD COLUMN IF NOT EXISTS decor JSONB");
    await pool.query("ALTER TABLE levels ADD COLUMN IF NOT EXISTS list_points INTEGER");
    await pool.query(`CREATE TABLE IF NOT EXISTS songs (id BIGSERIAL PRIMARY KEY, name VARCHAR(80) NOT NULL, artist VARCHAR(80) NOT NULL DEFAULT '', bpm INTEGER, size INTEGER NOT NULL DEFAULT 0,
        data TEXT NOT NULL, added_by VARCHAR(30) NOT NULL DEFAULT '', created_at TIMESTAMPTZ NOT NULL DEFAULT NOW())`);
    await pool.query(`CREATE TABLE IF NOT EXISTS news (id BIGSERIAL PRIMARY KEY, title VARCHAR(120) NOT NULL, body TEXT NOT NULL DEFAULT '', image TEXT, author VARCHAR(30) NOT NULL DEFAULT '',
        created_at TIMESTAMPTZ NOT NULL DEFAULT NOW())`);
    await pool.query(`CREATE TABLE IF NOT EXISTS cloud_levels (id BIGSERIAL PRIMARY KEY, owner_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE, owner VARCHAR(20) NOT NULL,
        local_id VARCHAR(60) NOT NULL, name VARCHAR(80) NOT NULL, data JSONB NOT NULL, tile_count INTEGER NOT NULL DEFAULT 0, published_id UUID, updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
        UNIQUE (owner_id, local_id))`);
    // every saved version of every player's device levels (kept even if the player deletes the level, so admins can always recover it)
    await pool.query(`CREATE TABLE IF NOT EXISTS cloud_level_versions (id BIGSERIAL PRIMARY KEY, owner_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE, owner VARCHAR(20) NOT NULL,
        local_id VARCHAR(60) NOT NULL, name VARCHAR(80) NOT NULL, data JSONB NOT NULL, tile_count INTEGER NOT NULL DEFAULT 0, saved_at TIMESTAMPTZ NOT NULL DEFAULT NOW())`);
    await pool.query("CREATE INDEX IF NOT EXISTS cloud_level_versions_idx ON cloud_level_versions (owner_id, local_id, id DESC)");
    // music of device levels: stored once per file (by SHA-256), levels and versions just point at it
    await pool.query("ALTER TABLE cloud_levels ADD COLUMN IF NOT EXISTS audio_sha CHAR(64)");
    await pool.query("ALTER TABLE cloud_level_versions ADD COLUMN IF NOT EXISTS audio_sha CHAR(64)");
    // ---- social features: ghosts/replays, packs & playlists, challenges, activity feed, notifications ----
    await pool.query(`CREATE TABLE IF NOT EXISTS replays (user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE, level_id UUID NOT NULL REFERENCES levels(id) ON DELETE CASCADE,
        pct INTEGER NOT NULL DEFAULT 0, score INTEGER NOT NULL DEFAULT 0, completed BOOLEAN NOT NULL DEFAULT FALSE, data JSONB NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), PRIMARY KEY (user_id, level_id))`);
    await pool.query(`CREATE TABLE IF NOT EXISTS packs (id BIGSERIAL PRIMARY KEY, kind VARCHAR(10) NOT NULL DEFAULT 'playlist', name VARCHAR(60) NOT NULL, description VARCHAR(200) NOT NULL DEFAULT '',
        owner_id UUID REFERENCES users(id) ON DELETE CASCADE, owner VARCHAR(20) NOT NULL DEFAULT '', created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW())`);
    await pool.query(`CREATE TABLE IF NOT EXISTS pack_levels (pack_id BIGINT NOT NULL REFERENCES packs(id) ON DELETE CASCADE, level_id UUID NOT NULL REFERENCES levels(id) ON DELETE CASCADE, position INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (pack_id, level_id))`);
    await pool.query(`CREATE TABLE IF NOT EXISTS challenge_scores (period VARCHAR(1) NOT NULL, period_key VARCHAR(10) NOT NULL, user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE, level_id UUID NOT NULL,
        pct INTEGER NOT NULL DEFAULT 0, score INTEGER NOT NULL DEFAULT 0, completed BOOLEAN NOT NULL DEFAULT FALSE, updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), PRIMARY KEY (period, period_key, user_id))`);
    await pool.query(`CREATE TABLE IF NOT EXISTS weekly_claims (user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE, week DATE NOT NULL, level_id UUID, PRIMARY KEY (user_id, week))`);
    await pool.query(`CREATE TABLE IF NOT EXISTS activity (id BIGSERIAL PRIMARY KEY, user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE, username VARCHAR(20) NOT NULL, type VARCHAR(10) NOT NULL,
        level_id UUID, level_name VARCHAR(80) NOT NULL DEFAULT '', data JSONB NOT NULL DEFAULT '{}', dedupe VARCHAR(90) NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), UNIQUE (user_id, dedupe))`);
    await pool.query("CREATE INDEX IF NOT EXISTS activity_time_idx ON activity (created_at DESC)");
    await pool.query(`CREATE TABLE IF NOT EXISTS notifications (id BIGSERIAL PRIMARY KEY, user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE, type VARCHAR(12) NOT NULL, text VARCHAR(240) NOT NULL,
        level_id UUID, dedupe VARCHAR(90) NOT NULL, read BOOLEAN NOT NULL DEFAULT FALSE, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), UNIQUE (user_id, dedupe))`);
    await pool.query("CREATE INDEX IF NOT EXISTS notifications_user_idx ON notifications (user_id, read, created_at DESC)");
    await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS hide_activity BOOLEAN NOT NULL DEFAULT FALSE");
    // notes pinned to a moment of a shared level
    await pool.query(`CREATE TABLE IF NOT EXISTS draft_notes (id BIGSERIAL PRIMARY KEY, draft_id UUID NOT NULL REFERENCES drafts(id) ON DELETE CASCADE, user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
        username VARCHAR(20) NOT NULL, at_time REAL NOT NULL DEFAULT 0, body VARCHAR(300) NOT NULL, resolved BOOLEAN NOT NULL DEFAULT FALSE, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW())`);
    await pool.query("CREATE INDEX IF NOT EXISTS draft_notes_idx ON draft_notes (draft_id, at_time)");
    await pool.query(`CREATE TABLE IF NOT EXISTS level_videos (sha TEXT PRIMARY KEY, owner_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE, complete BOOLEAN NOT NULL DEFAULT FALSE,
        size BIGINT NOT NULL DEFAULT 0, dur REAL NOT NULL DEFAULT 0, w INTEGER NOT NULL DEFAULT 0, h INTEGER NOT NULL DEFAULT 0, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW())`);
    await pool.query("ALTER TABLE level_videos ADD COLUMN IF NOT EXISTS mime TEXT NOT NULL DEFAULT 'video/mp4'");
    await pool.query("ALTER TABLE level_videos ADD COLUMN IF NOT EXISTS library BOOLEAN NOT NULL DEFAULT FALSE");
    await pool.query("ALTER TABLE level_videos ADD COLUMN IF NOT EXISTS name TEXT NOT NULL DEFAULT ''");
    await pool.query("CREATE TABLE IF NOT EXISTS video_chunks (sha TEXT NOT NULL REFERENCES level_videos(sha) ON DELETE CASCADE, idx INTEGER NOT NULL, data BYTEA NOT NULL, PRIMARY KEY (sha, idx))");
    // creator stats: attempts / clears per level, plus where players die (50 buckets of 2% along the level)
    await pool.query(`CREATE TABLE IF NOT EXISTS level_stats (level_id UUID PRIMARY KEY REFERENCES levels(id) ON DELETE CASCADE, attempts INTEGER NOT NULL DEFAULT 0, completions INTEGER NOT NULL DEFAULT 0,
        deaths INTEGER[] NOT NULL DEFAULT array_fill(0, ARRAY[50]), since TIMESTAMPTZ NOT NULL DEFAULT NOW())`);
    await pool.query(`CREATE TABLE IF NOT EXISTS level_player_stats (level_id UUID NOT NULL REFERENCES levels(id) ON DELETE CASCADE, user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
        attempts INTEGER NOT NULL DEFAULT 0, completed BOOLEAN NOT NULL DEFAULT FALSE, completed_on INTEGER, PRIMARY KEY (level_id, user_id))`);
    await pool.query(`CREATE TABLE IF NOT EXISTS cloud_audio (sha CHAR(64) PRIMARY KEY, owner_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE, mime VARCHAR(60) NOT NULL, size INTEGER NOT NULL, data BYTEA NOT NULL, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW())`);
    await pool.query(`INSERT INTO cloud_level_versions (owner_id, owner, local_id, name, data, tile_count, saved_at)
        SELECT c.owner_id, c.owner, c.local_id, c.name, c.data, c.tile_count, c.updated_at FROM cloud_levels c
        WHERE NOT EXISTS (SELECT 1 FROM cloud_level_versions v WHERE v.owner_id = c.owner_id AND v.local_id = c.local_id)`);
    await pool.query(`CREATE TABLE IF NOT EXISTS news_comments (id BIGSERIAL PRIMARY KEY, news_id BIGINT NOT NULL REFERENCES news(id) ON DELETE CASCADE, user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
        username VARCHAR(20) NOT NULL, text VARCHAR(300) NOT NULL, parent_id BIGINT, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW())`);
    await pool.query("CREATE TABLE IF NOT EXISTS news_likes (news_id BIGINT NOT NULL REFERENCES news(id) ON DELETE CASCADE, user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE, PRIMARY KEY (news_id, user_id))");
    await pool.query(`CREATE TABLE IF NOT EXISTS vods (id BIGSERIAL PRIMARY KEY, user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE, username VARCHAR(20) NOT NULL, title VARCHAR(60) NOT NULL,
        level_label VARCHAR(60) NOT NULL DEFAULT '', format VARCHAR(8) NOT NULL DEFAULT 'short', duration INTEGER NOT NULL DEFAULT 0, size INTEGER NOT NULL DEFAULT 0, mime VARCHAR(40) NOT NULL DEFAULT 'video/webm',
        views INTEGER NOT NULL DEFAULT 0, created_at TIMESTAMPTZ NOT NULL DEFAULT NOW())`);
    await pool.query("ALTER TABLE vods ADD COLUMN IF NOT EXISTS thumb BYTEA");
    await pool.query("CREATE TABLE IF NOT EXISTS vod_blobs (vod_id BIGINT PRIMARY KEY REFERENCES vods(id) ON DELETE CASCADE, data BYTEA NOT NULL)");
    await pool.query("CREATE TABLE IF NOT EXISTS vod_likes (vod_id BIGINT NOT NULL REFERENCES vods(id) ON DELETE CASCADE, user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE, PRIMARY KEY (vod_id, user_id))");
    await pool.query("CREATE TABLE IF NOT EXISTS vod_views (vod_id BIGINT NOT NULL REFERENCES vods(id) ON DELETE CASCADE, viewer_key TEXT NOT NULL, PRIMARY KEY (vod_id, viewer_key))");
    await pool.query("CREATE TABLE IF NOT EXISTS app_meta (key TEXT PRIMARY KEY, value TEXT)");
    await loadAppSettings();
    await pool.query("INSERT INTO app_meta (key, value) VALUES ('list_max', $1) ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value", [String(appSettings.listMaxPoints)]);
    await pool.query("ALTER TABLE levels ADD COLUMN IF NOT EXISTS list_position INTEGER");
    await pool.query("CREATE INDEX IF NOT EXISTS levels_list_idx ON levels (list_position) WHERE list_position IS NOT NULL");
    await pool.query("CREATE TABLE IF NOT EXISTS app_meta (key TEXT PRIMARY KEY, value TEXT)");
    // v3 launch: everyone starts fresh (runs exactly once)
    const reset = await pool.query("INSERT INTO app_meta (key, value) VALUES ('v3_stats_reset', NOW()::text) ON CONFLICT DO NOTHING RETURNING key");
    if (reset.rows.length) {
        await pool.query(`UPDATE users SET games_played = 0, games_completed = 0, total_score = 0, best_score = 0, total_notes_hit = 0, battle_wins = 0, battle_losses = 0`);
        await pool.query("DELETE FROM level_completions");
        console.log("v3: all player statistics were reset");
    }
    // levels you had already featured before v3 become rated levels worth 1-5 stars by difficulty
    await pool.query(`UPDATE levels SET rated_stars = CASE difficulty WHEN 'Easy' THEN 1 WHEN 'Normal' THEN 2 WHEN 'Hard' THEN 3 WHEN 'Harder' THEN 4 WHEN 'Insane' THEN 5 WHEN 'Extreme' THEN 6 ELSE 2 END WHERE featured = TRUE AND rated_stars = 0`);
    await pool.query("CREATE INDEX IF NOT EXISTS levels_rated_idx ON levels (rated_stars) WHERE featured = TRUE");
    await pool.query("CREATE INDEX IF NOT EXISTS levels_created_idx ON levels (created_at DESC)");
    await pool.query("CREATE INDEX IF NOT EXISTS levels_plays_idx ON levels (plays DESC)");
    await pool.query("CREATE INDEX IF NOT EXISTS levels_author_idx ON levels (LOWER(author))");
    await pool.query("CREATE INDEX IF NOT EXISTS levels_author_id_idx ON levels (author_id)");
    await pool.query("CREATE INDEX IF NOT EXISTS levels_featured_idx ON levels (featured) WHERE featured = TRUE");
}

function createToken(user) {
    return jwt.sign({ userId: user.id, username: user.username }, JWT_SECRET, { expiresIn: "30d" });
}

const DIFF_BY_RANK = [null, "Easy", "Normal", "Hard", "Harder", "Insane", "Extreme"];
// Player ranks for RANKED battles use the same six names. Ranked points (RP) decide the rank.
const RANKS = [["Easy", 0], ["Normal", 100], ["Hard", 250], ["Harder", 450], ["Insane", 700], ["Extreme", 1000]];
const rankIdxOf = rp => { let i = 0; RANKS.forEach(([, t], k) => { if ((Number(rp) || 0) >= t) i = k; }); return i; };
const rankInfo = rp => { const i = rankIdxOf(rp), next = RANKS[i + 1]; return { name: RANKS[i][0], idx: i, rp: Number(rp) || 0, from: RANKS[i][1], next: next ? next[1] : null }; };
// The level LIST (admin-ranked, #1 = hardest): beating the level at position p is worth EXTREME POINTS.
//   #1 = 250 pts, each step down is worth 6% less, never below 5.
const LIST_POINTS_SQL = "COALESCE(l.list_points, GREATEST(5, CEIL((SELECT COALESCE(MAX(value::numeric), 250) FROM app_meta WHERE key = 'list_max') * POWER(0.94, l.list_position - 1)))::int)";
const DIFF_RANK_SQL = "CASE l.difficulty WHEN 'Easy' THEN 1 WHEN 'Normal' THEN 2 WHEN 'Hard' THEN 3 WHEN 'Harder' THEN 4 WHEN 'Insane' THEN 5 WHEN 'Extreme' THEN 6 ELSE 0 END";

// Everything about a player in one SELECT (alias the table as "u").
// stars / difficulty beaten come from RATED (admin-featured) levels you completed;
// creator points = how many of YOUR levels are rated.
const USER_FULL = `u.id, u.username, u.email, u.profile_icon, u.created_at, u.games_played, u.games_completed,
    u.total_score, u.best_score, u.total_notes_hit, u.battle_wins, u.battle_losses, u.rank_rp, u.ranked_wins, u.ranked_losses,
    u.banned_until, u.ban_reason, u.pending_warning, u.is_admin, u.muted_until, u.event_badges, u.event_days, u.coins, u.xmas_items, u.advent_days, u.chest_n, u.chest_p, u.chest_opened, u.chest_up, u.potions_luck, u.luck_until,
    (COALESCE((SELECT SUM(l.rated_stars) FROM level_completions c JOIN levels l ON l.id = c.level_id WHERE c.user_id = u.id AND l.featured), 0) + u.bonus_stars)::int AS stars, u.elo, u.cosmetics, u.flags,
    ((SELECT COUNT(*) FROM levels l WHERE l.author_id = u.id AND l.featured) + u.bonus_creator)::int AS creator_points,
    (COALESCE((SELECT SUM(${LIST_POINTS_SQL}) FROM level_completions c JOIN levels l ON l.id = c.level_id WHERE c.user_id = u.id AND l.list_position IS NOT NULL), 0) + u.bonus_extreme)::int AS extreme_points,
    (SELECT COUNT(*) FROM level_completions c JOIN levels l ON l.id = c.level_id WHERE c.user_id = u.id AND l.list_position IS NOT NULL)::int AS list_beaten,
    COALESCE((SELECT MAX(${DIFF_RANK_SQL}) FROM level_completions c JOIN levels l ON l.id = c.level_id WHERE c.user_id = u.id AND l.featured), 0)::int AS hardest_rank,
    COALESCE((SELECT jsonb_object_agg(d, n) FROM (SELECT l.difficulty AS d, COUNT(*)::int AS n FROM level_completions c JOIN levels l ON l.id = c.level_id WHERE c.user_id = u.id AND l.featured GROUP BY l.difficulty) x), '{}'::jsonb) AS difficulty_counts`;

async function fetchUser(id) {
    const r = await pool.query(`SELECT ${USER_FULL} FROM users u WHERE u.id = $1 LIMIT 1`, [id]);
    return r.rows[0] || null;
}

const isBanned = user => !!(user && user.banned_until && new Date(user.banned_until).getTime() > Date.now());

const XP_TITLES = [[1, "Rookie"], [5, "Tapper"], [10, "Rhythm Runner"], [20, "Tile Master"], [35, "Legend"], [50, "Mythic"]];
const xpOf = u => Number(u.total_notes_hit || 0) + (u.games_completed || 0) * 50 + (u.stars || 0) * 100 + (u.extreme_points || 0) * 5 + (u.battle_wins || 0) * 40 + (u.creator_points || 0) * 150;
const levelOfXp = xp => Math.floor(Math.sqrt(xp / 100)) + 1;
const titleOfLevel = lv => XP_TITLES.filter(t => lv >= t[0]).pop()[1];

// ---------------------------------------------------------------------------
// THANKSGIVING EVENT (all times are US Pacific; set EVENT_OFF=1 on Render to switch it off).
//  - levels tagged "thanksgiving" are the feast levels: beat one = Feast Starter badge, beat them all (3+) = Full Banquet badge
//  - play on 3 different days = Thankful badge + the Harvest profile frame
//  - beat any level without losing a heart = Gratitude badge
//  - ranked wins give DOUBLE RP Friday-Sunday
// Badges are kept forever (users.event_badges); the event only controls when they can be earned.
// ---------------------------------------------------------------------------
const EVENT = { id: "thanksgiving2026", tag: "thanksgiving", start: Date.UTC(2026, 10, 20, 8), end: Date.UTC(2026, 10, 30, 22, 30), doubleStart: Date.UTC(2026, 10, 27, 8), doubleEnd: Date.UTC(2026, 10, 30, 8) };
const eventOn = () => !process.env.EVENT_OFF && Date.now() >= EVENT.start && Date.now() < EVENT.end;
const doubleRpOn = () => eventOn() && Date.now() >= EVENT.doubleStart && Date.now() < EVENT.doubleEnd;
// ---- CHRISTMAS 2026: goes live Mon Nov 30 2:30pm Pacific (22:30 UTC), advent calendar Dec 1-30 (Pacific days) ----
const XMAS = { start: Date.UTC(2026, 10, 30, 22, 30), end: Date.UTC(2027, 0, 6, 8), adventFirst: 1, adventLast: 30 };
const xmasOn = () => !process.env.XMAS_OFF && (!!process.env.XMAS_FORCE || Date.now() >= XMAS.start && Date.now() < XMAS.end);
function adventToday() {   // 0 = not started, 1-30 = day, 31 = over
    if (process.env.ADVENT_DAY) return Number(process.env.ADVENT_DAY);
    const d = new Date(Date.now() - 8 * 3600 * 1000);
    if (d.getUTCFullYear() < 2026 || (d.getUTCFullYear() === 2026 && d.getUTCMonth() < 11)) return 0;
    if (d.getUTCFullYear() > 2026 || d.getUTCDate() > XMAS.adventLast) return 31;
    return d.getUTCDate();
}
const eventInfo = () => ({ id: EVENT.id, active: eventOn(), endsAt: EVENT.end, doubleRp: doubleRpOn(), doubleEndsAt: EVENT.doubleEnd, tag: EVENT.tag, xmas: { active: xmasOn(), start: XMAS.start, endsAt: XMAS.end, adventDay: adventToday() } });
const eventDayKey = () => new Date(Date.now() - 8 * 3600 * 1000).toISOString().slice(0, 10);
async function awardBadge(userId, id) {   // true only the first time
    try { const r = await pool.query("UPDATE users SET event_badges = array_append(event_badges, $2) WHERE id = $1 AND NOT ($2 = ANY(event_badges)) RETURNING id", [userId, id]); return r.rows.length > 0; }
    catch (e) { console.error("badge", e.message); return false; }
}
async function syncEventBadges(userId) {   // re-checks the feast badges from the levels the player already beat (safe to run any time)
    try {
        const q = await pool.query(`SELECT COUNT(*)::int AS total,
                COUNT(*) FILTER (WHERE EXISTS (SELECT 1 FROM level_completions c WHERE c.level_id = l.id AND c.user_id = $1)
                    OR EXISTS (SELECT 1 FROM level_records r WHERE r.level_id = l.id AND r.user_id = $1 AND r.completed)
                    OR EXISTS (SELECT 1 FROM level_player_stats p WHERE p.level_id = l.id AND p.user_id = $1 AND p.completed))::int AS done
            FROM levels l WHERE l.meta->'tags' @> to_jsonb($2::text)`, [userId, EVENT.tag]);
        if (q.rows[0].done >= 1) await awardBadge(userId, "tg_feast");
        if (q.rows[0].total >= 3 && q.rows[0].done >= q.rows[0].total) await awardBadge(userId, "tg_banquet");
    } catch (e) { console.error("sync badges", e.message); }
}
async function touchEventDay(userId) {   // a visit on a new event day counts toward the 3-day Thankful badge
    await syncEventBadges(userId);   // always: badges already earned must show even after the event window closes
    if (!eventOn()) return;
    try {
        const r = await pool.query("UPDATE users SET event_days = array_append(event_days, $2) WHERE id = $1 AND NOT ($2 = ANY(event_days)) RETURNING cardinality(event_days) AS n", [userId, eventDayKey()]);
        if (r.rows.length && r.rows[0].n >= 3) await awardBadge(userId, "tg_thankful");
    } catch (e) { console.error("event day", e.message); }
}

const ACHIEVEMENTS = [
    ["first_clear", u => u.games_completed >= 1], ["rated_clear", u => u.stars >= 1], ["insane", u => u.hardest_rank >= 5], ["extreme", u => u.hardest_rank >= 6],
    ["notes_1k", u => Number(u.total_notes_hit) >= 1000], ["notes_10k", u => Number(u.total_notes_hit) >= 10000],
    ["win_1", u => u.battle_wins >= 1], ["win_10", u => u.battle_wins >= 10], ["creator_1", u => u.creator_points >= 1], ["list_1", u => u.list_beaten >= 1],
    ["stars_25", u => u.stars >= 25], ["stars_100", u => u.stars >= 100], ["ep_500", u => u.extreme_points >= 500], ["level_10", u => u.level >= 10], ["elo_1200", u => u.elo >= 1200]
];

// What each cosmetic needs. "default" ones are always available.
const COSMETICS = {
    tile:  { default: () => true, ice: u => u.stars >= 5, gold: u => u.stars >= 25, neon: u => u.extreme_points >= 100, royal: u => u.creator_points >= 1 },
    fx:    { default: () => true, sparkle: u => u.stars >= 10, fire: u => u.extreme_points >= 250, confetti: u => u.battle_wins >= 5 },
    frame: { none: () => true, bronze: u => u.level >= 5, silver: u => u.level >= 15, gold: u => u.level >= 30, creator: u => u.creator_points >= 1, list: u => u.list_beaten >= 1, harvest: u => (u.event_badges || []).includes("tg_thankful") },
    // side buddy: a little companion shown next to your profile picture. "none" is always allowed; new buddies just get added here.
    buddy: { none: () => true, turkey: u => (u.event_badges || []).includes("tg_banquet") }
};
// ---- Christmas catalog: every item is unique to this update. src = shop (coins) | advent day N | reward (finish 85%) ----
const XMAS_ITEMS = [
    ["theme", "frost", "Frostbite Menu", 150], ["theme", "candy", "Candy Cane Menu", 200], ["theme", "cabin", "Cozy Cabin Menu", "advent", 8], ["theme", "aurora", "Aurora Menu", "advent", 22],
    ["tile", "candycane", "Candy Cane Tiles", 120], ["tile", "snowflake", "Snowflake Tiles", 180], ["tile", "ornament", "Ornament Tiles", "advent", 5], ["tile", "holly", "Holly Berry Tiles", "advent", 17],
    ["fx", "flurry", "Flurry Hits", 100], ["fx", "mistletoe", "Mistletoe Hits", "advent", 11], ["fx", "stardust", "Stardust Hits", 160],
    ["frame", "garland", "Twinkle Garland", "advent", 3], ["frame", "frostbite", "Frostbite Ring", 200], ["frame", "inferno", "Inferno Flames", 300], ["frame", "northern", "Northern Lights", 350], ["frame", "starlit", "Starlit Halo", "advent", 19],
    ["buddy", "snowman", "Snowman ⛄", "advent", 7], ["buddy", "tree", "Little Tree 🎄", 220], ["buddy", "reindeer", "Reindeer 🦌", "advent", 14], ["buddy", "elf", "Elf 🧝", 140], ["buddy", "gingerbread", "Gingerbread 🍪", "advent", 26],
    ["death", "snowpoof", "Snow Poof", 100], ["death", "shatter", "Ice Shatter", 150], ["death", "ashes", "Ember Ashes", "advent", 10], ["death", "baubles", "Bauble Pop", "advent", 20],
    ["win", "fireworks", "Midnight Fireworks", 200], ["win", "giftburst", "Gift Burst", 120], ["win", "snowstorm", "Snowstorm", "advent", 13], ["win", "lightshow", "Light Show", "advent", 28]
].map(a => ({ kind: a[0], id: a[1], name: a[2], price: typeof a[3] === "number" ? a[3] : 0, adventDay: a[3] === "advent" ? a[4] : 0 }));
const XMAS_REWARD = { kind: "frame", id: "yuletide", name: "Yuletide Crown (animated)" };
const XMAS_NEED = Math.ceil(XMAS_ITEMS.length * 0.85);
const xmasKey = it => it.kind + ":" + it.id;
const ownsXmas = (u, kind, id) => (u.xmas_items || []).includes(kind + ":" + id);
const ADVENT = Array.from({ length: 30 }, (_, i) => { const day = i + 1; const it = XMAS_ITEMS.find(x => x.adventDay === day);
    return { day, coins: day === 30 ? 200 : day % 10 === 0 ? 100 : day % 5 === 0 ? 60 : 40, item: it ? xmasKey(it) : null }; });
for (const it of XMAS_ITEMS) { (COSMETICS[it.kind] = COSMETICS[it.kind] || { default: () => true })[it.id] = u => ownsXmas(u, it.kind, it.id); }
COSMETICS.frame.yuletide = u => ownsXmas(u, "frame", "yuletide");
// ===================== ARCTIC CHESTS =====================
// Every 3 minutes (a "slot") the server picks a few levels that carry chests; chest tiles are chosen by a seeded hash so
// every player sees the same ones without anything being stored. Tiles are numbered in the order the game plays them.
const CH = { slotMs: 180000, levels: 3, tileChance: 0.20, maxTiles: 100, cap: 50, minTiles: 20, premiumChance: 0.20, skipPrice: 50, skipCooldownMs: 8000, tileUpCosts: [40, 80, 150, 250, 400, 600], tileUpStep: 0.05, luckMs: 15 * 60 * 1000, luckBoost: 1.25, potionPrice: 15, dupeRefund: 1, history: 25 };
const CH_TIERS = ["Common", "Uncommon", "Rare", "Epic", "Legendary", "Mythic", "Celestial", "06-Token"];
const CH_ITEMS = [
    { tier: 0, kind: "tile", id: "glacier", name: "Glacier Tiles", sell: 2 },
    { tier: 1, kind: "fx", id: "icicle", name: "Icicle Spark", sell: 5 },
    { tier: 2, kind: "theme", id: "polarnight", name: "Polar Night Menu", sell: 12 },
    { tier: 3, kind: "death", id: "avalanche", name: "Avalanche", sell: 30 },
    { tier: 4, kind: "buddy", id: "penguin", name: "Penguin 🐧", sell: 70 },
    { tier: 5, kind: "win", id: "auroraburst", name: "Aurora Burst", sell: 150 },
    { tier: 6, kind: "frame", id: "cryocore", name: "Cryo Core (animated)", sell: 350 },
    { tier: 7, kind: "pack", id: "admin", name: "06-Token Pack (animated)", sell: 0 }
];
const CH_ADMIN_PARTS = [["death", "banhammer"], ["win", "unban"], ["tile", "adminglow"], ["frame", "adminhalo"], ["buddy", "adminchest"], ["theme", "adminnight"]];
// odds in parts-per-million for tiers 1..7 (tier 0 = whatever is left, so each chest adds up to exactly 100%)
const CH_PPM = { n: [0, 200000, 100000, 50000, 20000, 10000, 5000, 300], p: [0, 230000, 140000, 90000, 30000, 20000, 9000, 800] };
const CH_NAMES = { n: "Arctic Chest", p: "Premium Arctic Chest" };
for (const it of CH_ITEMS) if (it.kind !== "pack") (COSMETICS[it.kind] = COSMETICS[it.kind] || { default: () => true })[it.id] = u => ownsXmas(u, it.kind, it.id);
for (const [k, id] of CH_ADMIN_PARTS) (COSMETICS[k] = COSMETICS[k] || { default: () => true })[id] = u => ownsXmas(u, "pack", "admin");
const chKey = it => it.kind + ":" + it.id;
function chWeights(type, lucky) {
    const w = CH_PPM[type].slice();
    if (lucky) for (let t = 2; t <= 6; t++) w[t] = Math.round(w[t] * CH.luckBoost);   // luck only lifts the rare tiers, never the Admin tier
    w[0] = 1000000 - w.slice(1).reduce((a, b) => a + b, 0);
    return w;
}
const luckOn = u => Number(u.luck_until) > Date.now();
function chRoll(type, lucky) {
    const w = chWeights(type, lucky), roll = crypto.randomInt(0, 1000000);
    const cumRare = new Array(9).fill(0); for (let t = 7; t >= 0; t--) cumRare[t] = cumRare[t + 1] + w[t];
    let tier = 0; for (let t = 7; t >= 0; t--) if (roll >= cumRare[t + 1] && roll < cumRare[t]) { tier = t; break; }
    const need = tier < 7 ? cumRare[tier + 1] : null;   // the next rarer tier needed a roll BELOW this
    return { tier, roll: roll / 10000, need: need === null ? null : need / 10000, missedBy: need === null ? null : Math.max(0, (roll - need) / 10000), basePct: CH_PPM[type][tier] ? CH_PPM[type][tier] / 10000 : chWeights(type, false)[0] / 10000 };
}
function h32(str) { let h = 2166136261 >>> 0; for (let i = 0; i < str.length; i++) { h ^= str.charCodeAt(i); h = Math.imul(h, 16777619) >>> 0; } h ^= h >>> 16; h = Math.imul(h, 2246822507) >>> 0; h ^= h >>> 13; h = Math.imul(h, 3266489909) >>> 0; h ^= h >>> 16; return h >>> 0; }
const h01 = str => h32(str) / 4294967296;
let chBump = 0, chLastSkip = 0;   // each paid skip moves everybody on to the next set of chests right away (saved, so a restart never repeats old sets)
const chRealSlot = () => Math.floor(Date.now() / CH.slotMs);
const chSlot = () => chRealSlot() + chBump;
const chChance = u => Math.min(0.5, CH.tileChance + CH.tileUpStep * Math.max(0, Math.min(CH.tileUpCosts.length, (u && u.chest_up) || 0)));
let chElig = { at: 0, rows: [] }, chSpawn = { slot: -1, list: [] };
async function chEligible() {
    if (Date.now() - chElig.at > (chElig.rows.length ? 600000 : 30000)) {
        const r = await pool.query("SELECT id::text AS id, jsonb_array_length(level_data) AS n FROM levels WHERE jsonb_typeof(level_data) = 'array' AND jsonb_array_length(level_data) >= $1", [CH.minTiles]);
        chElig = { at: Date.now(), rows: r.rows.map(x => ({ id: x.id, n: Number(x.n) })) };
    }
    return chElig.rows;
}
const chTilesAt = (cand, chance) => cand.filter((x, i) => i === 0 || x[0] < chance).map(x => x[1]).sort((a, b) => a - b);
let chExtra = [], chExtraSeq = 0;   // chests an admin placed by hand: { xid, id (level), type, tiles, n, until }
const chExtras = () => { const now = Date.now(); chExtra = chExtra.filter(x => x.until > now); return chExtra; };
async function chSpawns(slot = chSlot()) {
    if (chSpawn.slot === slot && chSpawn.list.length) return chSpawn.list;
    const rows = await chEligible();
    const picked = rows.map(r => ({ r, h: h32(slot + ":L:" + r.id) })).sort((a, b) => a.h - b.h).slice(0, CH.levels).map(x => x.r);
    const list = picked.map(r => {
        const type = h01(slot + ":T:" + r.id) < CH.premiumChance ? "p" : "n";
        // no limit per level: every tile rolls its own chance (20%, up to 50% with upgrades); everybody sees the same tiles in the same order, and there is always at least 1
        const cand = []; for (let i = 0; i < r.n; i++) { const sc = h01(slot + ":" + r.id + ":" + i); if (sc < 0.5) cand.push([sc, i]); }
        if (!cand.length) cand.push([0, h32(slot + ":F:" + r.id) % r.n]);
        cand.sort((x, y) => x[0] - y[0]);
        return { id: r.id, type, cand, tiles: chTilesAt(cand, CH.tileChance), n: r.n };
    });
    chSpawn = { slot, list };
    return list;
}
const chestFeed = []; let chestFeedSeq = 0;
function chAnnounce(user, type, item, tier, pct) {
    const ev = { id: ++chestFeedSeq, t: Date.now(), user, chest: CH_NAMES[type], item: item.name, tier: CH_TIERS[tier], pct };
    chestFeed.push(ev); if (chestFeed.length > 30) chestFeed.shift();
    try { io.emit("chest_announce", ev); } catch (e) {}
}
setInterval(() => { pool.query("DELETE FROM token_log WHERE at < NOW() - INTERVAL '3 days'").catch(() => {}); pool.query("DELETE FROM chest_pickups WHERE slot >= 0 AND slot < $1", [chSlot() - 20]).catch(() => {}); pool.query("DELETE FROM chest_log WHERE at < NOW() - INTERVAL '14 days'").catch(() => {}); }, 30 * 60 * 1000).unref();
const chSellPrice = key => {
    const c = CH_ITEMS.find(x => chKey(x) === key); if (c) return c.sell;
    const x = XMAS_ITEMS.find(it => xmasKey(it) === key); if (x) return x.price ? Math.max(1, Math.round(x.price / 2)) : 20;
    return 0;
};

COSMETICS.theme = Object.assign({ default: () => true }, COSMETICS.theme); COSMETICS.death = Object.assign({ default: () => true }, COSMETICS.death); COSMETICS.win = Object.assign({ default: () => true }, COSMETICS.win);
const buddyOf = (cosmetics, turkeyUnlocked) => { const w = (cosmetics || {}).buddy; if (w && w !== "none") return w; return turkeyUnlocked && w === undefined ? "turkey" : "none"; };   // for rows that only know the stored choice
function cosmeticState(u) {
    const unlocked = {}, equipped = {};
    for (const kind of Object.keys(COSMETICS)) {
        unlocked[kind] = Object.keys(COSMETICS[kind]).filter(id => COSMETICS[kind][id](u));
        const want = (u.cosmetics || {})[kind];
        equipped[kind] = unlocked[kind].includes(want) ? want : (kind === "buddy" && want === undefined ? (unlocked[kind].filter(x => x !== "none").pop() || "none") : Object.keys(COSMETICS[kind])[0]);   // a new buddy is worn automatically until you choose "none"
    }
    return { unlocked, equipped };
}

function publicUser(user, includeEmail = true) {
    const xp = xpOf(user);
    const level = levelOfXp(xp);
    const u = Object.assign({}, user, { level });
    const cos = cosmeticState(u);
    const out = {
        id: user.id,
        username: user.username,
        email: includeEmail ? user.email : undefined,
        createdAt: user.created_at,
        profileIcon: user.profile_icon || null,
        isAdmin: isAdminRow(user),
        stars: user.stars || 0,
        creatorPoints: user.creator_points || 0,
        extremePoints: user.extreme_points || 0,
        listBeaten: user.list_beaten || 0,
        hardestDifficulty: DIFF_BY_RANK[user.hardest_rank || 0] || null,
        hardestRank: user.hardest_rank || 0,
        difficultyCounts: user.difficulty_counts || {},
        xp, level, title: titleOfLevel(level), xpNext: 100 * level * level,
        elo: user.elo || 1000,
        rankedRp: user.rank_rp || 0, rank: rankInfo(user.rank_rp), rankedWins: user.ranked_wins || 0, rankedLosses: user.ranked_losses || 0,
        cosmetics: cos.equipped,
        coins: user.coins || 0,
        buddy: cos.equipped.buddy,
        achievements: ACHIEVEMENTS.filter(([, f]) => f(u)).map(([id]) => id).concat(user.event_badges || []),
        statistics: {
            gamesPlayed: user.games_played,
            gamesCompleted: user.games_completed,
            totalScore: Number(user.total_score),
            bestScore: Number(user.best_score),
            totalNotesHit: Number(user.total_notes_hit),
            battleWins: user.battle_wins,
            battleLosses: user.battle_losses,
            chestsOpened: user.chest_opened || 0
        }
    };
    if (includeEmail) {
        out.chests = { n: user.chest_n || 0, p: user.chest_p || 0, opened: user.chest_opened || 0, up: user.chest_up || 0 };
        out.potions = { luck: user.potions_luck || 0 }; out.luckUntil = Number(user.luck_until) || 0;
    }
    if (includeEmail) { out.warning = user.pending_warning || null; out.unlocked = cos.unlocked; }
    return out;
}

// Summaries leave out the heavy note data / effect images so Browse stays fast.
const LEVEL_SUMMARY_COLUMNS = `id, name, author_id, author, icon, lives, fps, audio_offset, disable_holds, difficulty,
    plays, rating_total, rating_count, featured, rated_stars, list_position, list_points, created_at, meta,
    CASE WHEN jsonb_typeof(level_data) = 'array' THEN jsonb_array_length(level_data) ELSE 0 END AS tile_count, (audio IS NOT NULL) AS has_audio`;

// ---- global settings the admins can change (stored as JSON in app_meta) ----
const DEFAULT_SETTINGS = { maxBpm: 500, announcement: "", dailyBonusStars: 3, weeklyBonusStars: 10, weeklyOverride: null, commentsOpen: true, registrationOpen: true, dailyOverride: null, listMaxPoints: 250 };
let appSettings = Object.assign({}, DEFAULT_SETTINGS);
async function loadAppSettings() {
    try {
        const r = await pool.query("SELECT value FROM app_meta WHERE key = 'settings'");
        if (r.rows.length) appSettings = Object.assign({}, DEFAULT_SETTINGS, JSON.parse(r.rows[0].value));
    } catch (e) { console.error("settings load", e); }
}
async function saveAppSettings() { await pool.query("INSERT INTO app_meta (key, value) VALUES ('settings', $1) ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value", [JSON.stringify(appSettings)]); }
function adminLog(adminName, action, target, detail) { pool.query("INSERT INTO admin_log (admin_name, action, target, detail) VALUES ($1,$2,$3,$4)", [adminName, action, String(target || "").slice(0, 120), String(detail || "").slice(0, 300)]).catch(() => {}); }
async function setLevelAudio(id, audio, decor) {
    await pool.query("UPDATE levels SET audio = $2 WHERE id = $1", [id, audio || null]);
    if (decor !== undefined) await pool.query("UPDATE levels SET decor = $2::jsonb WHERE id = $1", [id, decor ? JSON.stringify(decor) : null]);
}

// ---- notifications + activity feed helpers (never block the request that caused them) ----
function notify(userId, type, text, opts) {
    opts = opts || {};
    if (!userId || !opts.dedupe) return;
    pool.query(`INSERT INTO notifications (user_id, type, text, level_id, dedupe) VALUES ($1,$2,$3,$4,$5)
        ON CONFLICT (user_id, dedupe) DO UPDATE SET text = EXCLUDED.text, read = FALSE, created_at = NOW()`, [userId, type, String(text).slice(0, 240), opts.levelId && isUuid(opts.levelId) ? opts.levelId : null, String(opts.dedupe).slice(0, 90)])
        .then(() => { socketsOf(userId).forEach(sk => sk.emit("notify", { type, text: String(text).slice(0, 240) })); if (Math.random() < 0.02) pool.query("DELETE FROM notifications WHERE created_at < NOW() - INTERVAL '60 days'").catch(() => {}); })
        .catch(e => console.error("notify", e.message));
}
function logActivity(userId, username, type, levelId, levelName, data, dedupe) {
    pool.query(`INSERT INTO activity (user_id, username, type, level_id, level_name, data, dedupe)
        SELECT id, $2, $3, $4, $5, $6::jsonb, $7 FROM users WHERE id = $1 AND NOT hide_activity
        ON CONFLICT (user_id, dedupe) DO UPDATE SET data = EXCLUDED.data, created_at = NOW()`, [userId, username, type, levelId, String(levelName || "").slice(0, 80), JSON.stringify(data || {}), String(dedupe).slice(0, 90)])
        .then(() => { if (Math.random() < 0.02) pool.query("DELETE FROM activity WHERE created_at < NOW() - INTERVAL '30 days'").catch(() => {}); })
        .catch(e => console.error("activity", e.message));
}
const weekStartKey = (d = new Date()) => { const x = new Date(Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate())); x.setUTCDate(x.getUTCDate() - ((x.getUTCDay() + 6) % 7)); return x.toISOString().slice(0, 10); };
async function getWeeklyLevelRow() {
    const ov = appSettings.weeklyOverride;
    if (ov && ov.week === weekStartKey() && isUuid(String(ov.id))) { const o = await pool.query(`SELECT ${LEVEL_SUMMARY_COLUMNS} FROM levels WHERE id = $1`, [ov.id]); if (o.rows.length) return o.rows[0]; }
    const r = await pool.query(`SELECT ${LEVEL_SUMMARY_COLUMNS} FROM levels WHERE featured = TRUE ORDER BY md5(id::text || 'w' || $1) LIMIT 1`, [weekStartKey()]);
    return r.rows[0] || null;
}

function publicLevel(row, full = false) {
    const meta = row.meta || {};
    const level = {
        id: row.id,
        name: row.name,
        author: row.author,
        authorId: row.author_id,
        icon: row.icon || null,
        lives: row.lives,
        fps: row.fps,
        audioOffset: row.audio_offset,
        disableHolds: row.disable_holds,
        difficulty: row.difficulty,
        plays: row.plays,
        ratingAverage: row.rating_count ? row.rating_total / row.rating_count : 0,
        ratingCount: row.rating_count,
        featured: !!row.featured,
        ratedStars: row.featured ? (row.rated_stars || 0) : 0,
        listPosition: row.list_position || null,
        listPoints: row.list_position ? (row.list_points || Math.max(5, Math.ceil(appSettings.listMaxPoints * Math.pow(0.94, row.list_position - 1)))) : 0,
        description: meta.description || "",
        thumb: meta.thumb ? (full ? meta.thumb : "/api/levels/" + row.id + "/thumb") : null,
        songId: meta.songId || null,
        createdAt: row.created_at,
        tileCount: row.tile_count !== undefined ? Number(row.tile_count) : (row.level_data || []).length,
        backgroundColor: meta.backgroundColor || "#202738",
        backgroundBrightness: meta.backgroundBrightness || 100,
        bpm: meta.bpm || 120,
        gridOffset: meta.gridOffset || 0,
        strictMode: !!meta.strictMode,
        lockCosmetics: !!meta.lockCosmetics,
        hideHitboxes: !!meta.hideHitboxes,
        showLetters: !!meta.showLetters,
        tags: Array.isArray(meta.tags) ? meta.tags : [],
        startPositions: Array.isArray(meta.startPositions) ? meta.startPositions : [],
        hasAudio: !!(row.has_audio || row.audio)
    };
    if (full) {
        level.audio = row.audio || null;
        level.data = row.level_data || [];
        level.effects = row.effects || [];
        level.decor = row.decor || null;
    }
    return level;
}

function sanitizeNotes(data) {
    if (!Array.isArray(data) || data.length === 0 || data.length > 6000) return null;
    const out = [];
    for (const n of data) {
        const lane = Number(n && n.lane);
        const time = Number(n && n.time);
        if (!Number.isInteger(lane) || lane < 0 || lane > 3 || !Number.isFinite(time) || time < 0 || time > 3600) return null;
        const hold = !!n.isHold;
        const t = { lane, time: Math.round(time * 1000) / 1000, isHold: hold, holdDuration: hold ? Math.max(0, Math.min(30, Number(n.holdDuration) || 0)) : 0 };
        if (Number.isInteger(n.preset) && n.preset >= 0 && n.preset < 40) t.preset = n.preset;
        if (!hold && Number.isInteger(n.taps) && n.taps >= 2 && n.taps <= 8) t.taps = n.taps;
        if (hold) {
            if (n.maxHold) t.maxHold = true;
            if (n.hstyle === "block") t.hstyle = "block";
            for (const k of ["barColor", "stemColor", "ringColor", "ringFill"]) if (/^#[0-9a-f]{6}$/i.test(String(n[k] || ""))) t[k] = String(n[k]).toLowerCase();
            const nm = (k, lo, hi) => { const v = Number(n[k]); if (n[k] !== "" && n[k] !== null && n[k] !== undefined && Number.isFinite(v)) t[k] = Math.max(lo, Math.min(hi, Math.round(v * 100) / 100)); };
            nm("barAlpha", 0.1, 1); nm("stemW", 2, 24); nm("ringR", 8, 40); nm("barRadius", 0, 45);
        }
        if (!hold && (n.fake === 1 || n.fake === 2)) { t.fake = n.fake; const fa = Number(n.fakeAlpha); if (n.fakeAlpha !== "" && n.fakeAlpha !== null && Number.isFinite(fa)) t.fakeAlpha = Math.max(0.05, Math.min(1, Math.round(fa * 100) / 100)); }
        if (Array.isArray(n.groups)) t.groups = [...new Set(n.groups.map(Number).filter(g => Number.isInteger(g) && g >= 1 && g <= 99999))].slice(0, 6);
        out.push(t);
    }
    out.sort((a, b) => a.time - b.time || a.lane - b.lane);
    return out;
}

const ALLOWED_TAGS = ["thanksgiving", "speed", "chords", "holds", "memory", "tech", "long", "short", "jumps", "streams", "strict", "beginner"];

function sanitizeEffects(effects) {
    if (!Array.isArray(effects)) return [];
    return effects
        .filter(e => e && typeof e === "object" && typeof e.type === "string" && Number.isFinite(Number(e.time)))
        .filter(e => !e.src || (typeof e.src === "string" && e.src.length < 3000000))
        .filter(e => e.url === undefined || (typeof e.url === "string" && /^https:\/\/[^\s"'<>]{4,490}$/i.test(e.url)))
        .slice(0, 1500);
}

// decor: { objects:[...], images:{id:dataURL}, presets:[...] } - kept in its own column so lists stay light
function sanitizeDecor(d) {
    if (!d || typeof d !== "object") return null;
    const num = (v, lo, hi, def) => { v = Number(v); return Number.isFinite(v) ? Math.max(lo, Math.min(hi, v)) : def; };
    const str = (v, n) => String(v === undefined || v === null ? "" : v).slice(0, n);
    const hex = (v, def) => /^#[0-9a-f]{6}$/i.test(str(v, 9)) ? v : def;
    const images = {};
    let imgBytes = 0;
    if (d.images && typeof d.images === "object") {
        for (const k of Object.keys(d.images).slice(0, 12)) {
            const v = d.images[k];
            if (typeof v === "string" && /^data:image\/(png|jpeg|webp|gif);base64,/.test(v) && v.length <= 600000 && imgBytes + v.length <= 2500000) { images[str(k, 20)] = v; imgBytes += v.length; }
        }
    }
    const objects = (Array.isArray(d.objects) ? d.objects : []).slice(0, 1500).filter(o => o && typeof o === "object").map(o => ({
        id: Math.floor(num(o.id, 1, 1e9, 1)), kind: ["square", "triangle", "circle", "glow", "image", "text", "video"].includes(o.kind) ? o.kind : "square",
        time: num(o.time, 0, 3600, 0), x: num(o.x, -3000, 3000, 180), y: num(o.y, -3000, 3000, 320),
        w: num(o.w, 1, 4000, 60), h: num(o.h, 1, 4000, 60), rot: num(o.rot, -3600, 3600, 0), alpha: num(o.alpha, 0, 1, 1),
        color: hex(o.color, "#ffffff"), color2: o.color2 ? hex(o.color2, "") : "",
        layer: o.layer === "fg" ? "fg" : "bg", z: Math.floor(num(o.z, -50, 50, 0)), add: !!o.add,
        groups: (Array.isArray(o.groups) ? o.groups : []).map(Number).filter(g => Number.isInteger(g) && g >= 1 && g <= 99999).slice(0, 6),
        img: str(o.img, 20), text: str(o.text, 80), font: str(o.font, 40), size: num(o.size, 6, 400, 40), bold: !!o.bold,
        hidden: !!o.hidden, locked: !!o.locked, name: str(o.name, 30), outline: !!o.outline,
        vid: isSha(o.vid) ? o.vid : "", vw: num(o.vw, 0, 8000, 0), vh: num(o.vh, 0, 8000, 0), vdur: num(o.vdur, 0, 100000, 0), vloop: o.vloop !== false, vstart: num(o.vstart, 0, 100000, 0), vspeed: num(o.vspeed, 0.25, 4, 1)
    })).filter(o => o.kind !== "video" || o.vid);
    // a level may use at most 3 different videos
    { const seen = new Set(); for (const o of objects) if (o.kind === "video") { if (!seen.has(o.vid) && seen.size >= 6) o.vid = ""; else seen.add(o.vid); } }
    const objectsOk = objects.filter(o => o.kind !== "video" || o.vid);
    const presets = (Array.isArray(d.presets) ? d.presets : []).slice(0, 40).map(p => {
        p = p && typeof p === "object" ? p : {};
        return { name: str(p.name, 24), style: ["flat", "gradient", "glass", "neon", "outline", "pixel"].includes(p.style) ? p.style : "flat",
            color: hex(p.color, "#ffffff"), color2: hex(p.color2, "#888888"), radius: num(p.radius, 0, 60, 8), border: num(p.border, 0, 12, 0), borderColor: hex(p.borderColor, "#ffffff"),
            glow: num(p.glow, 0, 60, 0), alpha: num(p.alpha, 0.05, 1, 1), holdColor: p.holdColor ? hex(p.holdColor, "") : "", z: Math.floor(num(p.z, -10, 10, 0)),
            wide: num(p.wide, 0.3, 1, 1), tall: num(p.tall, 0.3, 1.4, 1) };
    });
    return { objects: objectsOk, images, presets };
}

function sanitizeLevel(body) {
    const level = body || {};
    const name = String(level.name || "").trim().slice(0, 80);
    const notes = sanitizeNotes(level.data);
    if (!name) return { error: "Give your level a name." };
    if (!notes) return { error: "A level needs between 1 and 6000 valid tiles." };
    const icon = typeof level.icon === "string" && level.icon.startsWith("data:image/") && level.icon.length <= 400000 ? level.icon : null;
    const meta = {};
    if (/^#[0-9a-f]{6}$/i.test(String(level.backgroundColor || ""))) meta.backgroundColor = level.backgroundColor;
    if (Number.isFinite(Number(level.backgroundBrightness))) meta.backgroundBrightness = clampInt(level.backgroundBrightness, 70, 140, 100);
    if (Number.isFinite(Number(level.bpm))) meta.bpm = clampInt(level.bpm, 30, appSettings.maxBpm, 120);
    if (Number.isFinite(Number(level.gridOffset))) meta.gridOffset = Math.max(-5, Math.min(5, Number(level.gridOffset)));
    if (level.strictMode) meta.strictMode = true;
    if (level.lockCosmetics) meta.lockCosmetics = true;
    if (level.hideHitboxes) meta.hideHitboxes = true;
    if (level.showLetters) meta.showLetters = true;
    if (Array.isArray(level.startPositions)) meta.startPositions = [...new Set(level.startPositions.map(Number).filter(n => Number.isFinite(n) && n >= 0 && n <= 3600).map(n => Math.round(n * 1000) / 1000))].sort((a, b) => a - b).slice(0, 20);
    if (Array.isArray(level.tags)) meta.tags = level.tags.map(t => String(t).toLowerCase()).filter((t, i, a) => t !== "thanksgiving" && ALLOWED_TAGS.includes(t) && a.indexOf(t) === i).slice(0, 5);
    if (typeof level.description === "string" && level.description.trim()) meta.description = level.description.trim().slice(0, 400);
    if (typeof level.thumb === "string" && /^data:image\/(jpeg|png|webp);base64,/.test(level.thumb) && level.thumb.length <= 60000) meta.thumb = level.thumb;
    if (Number.isInteger(Number(level.songId)) && Number(level.songId) > 0) meta.songId = Number(level.songId);
    return {
        name, notes, icon, meta, decor: sanitizeDecor(level.decor),
        audio: typeof level.audio === "string" && /^data:audio\//.test(level.audio) && level.audio.length <= 5700000 ? level.audio : null,
        effects: sanitizeEffects(level.effects),
        lives: clampInt(level.lives, 1, 10, 3),
        fps: clampInt(level.fps, 10, 240, 60),
        audioOffset: clampInt(level.audioOffset, -10000, 10000, 0),
        disableHolds: !!level.disableHolds,
        difficulty: DIFFICULTIES.includes(level.difficulty) ? level.difficulty : "Normal"
    };
}

const validEmail = email => /^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(email);
const validUsername = username => /^[A-Za-z0-9_]{3,20}$/.test(username);

// Ban status is cached for a few seconds so every request doesn't hit the database.
const banCache = new Map();
async function getBan(userId) {
    const hit = banCache.get(userId);
    if (hit && hit.exp > Date.now()) return hit.value;
    const r = await pool.query("SELECT banned_until, ban_reason FROM users WHERE id = $1", [userId]);
    let value;
    if (!r.rows.length) value = { missing: true };
    else if (isBanned(r.rows[0])) value = { until: r.rows[0].banned_until, reason: r.rows[0].ban_reason || "" };
    else value = null;
    banCache.set(userId, { value, exp: Date.now() + 8000 });
    return value;
}
function banPayload(ban) {
    const permanent = new Date(ban.until).getFullYear() >= 9000;
    return {
        success: false, banned: true, permanent, bannedUntil: ban.until, reason: ban.reason,
        message: permanent ? "You have been permanently banned." : "You are banned until " + new Date(ban.until).toUTCString() + "."
    };
}

function authenticate(req, res, next) {
    const [scheme, token] = (req.headers.authorization || "").split(" ");
    if (scheme !== "Bearer" || !token) return res.status(401).json({ success: false, message: "Authentication required" });
    let payload;
    try { payload = jwt.verify(token, JWT_SECRET); }
    catch { return res.status(401).json({ success: false, message: "Invalid or expired session" }); }
    getBan(payload.userId).then(ban => {
        if (ban && ban.missing) return res.status(401).json({ success: false, message: "Account not found" });
        if (ban) return res.status(403).json(banPayload(ban));
        req.auth = payload;
        next();
    }).catch(error => {
        console.error("Auth check error:", error);
        res.status(500).json({ success: false, message: "Could not verify your session" });
    });
}

const adminCache = new Map();
async function checkAdmin(userId) {
    const hit = adminCache.get(userId);
    if (hit && hit.exp > Date.now()) return hit.value;
    const r = await pool.query("SELECT username, is_admin FROM users WHERE id = $1", [userId]);
    const value = r.rows.length ? isAdminRow(r.rows[0]) : false;
    adminCache.set(userId, { value, exp: Date.now() + 8000 });
    return value;
}

function requireAdmin(req, res, next) {
    authenticate(req, res, () => {
        checkAdmin(req.auth.userId).then(ok => {
            if (!ok) return res.status(403).json({ success: false, message: "Admin access required" });
            next();
        }).catch(error => {
            console.error("Admin check error:", error);
            res.status(500).json({ success: false, message: "Could not verify admin access" });
        });
    });
}

// ---------------------------------------------------------------------------
// health + auth
// ---------------------------------------------------------------------------
app.get("/", (req, res) => res.json({ success: true, message: "06-Tiles Backend is running", version: 3, realtime: true }));

app.get("/api/ping", (req, res) => res.json({ ok: true }));   // instant, never touches the database (use this as Render's health check path)
app.get("/api/health", async (req, res) => {
    try { await Promise.race([pool.query("SELECT 1"), new Promise((_, no) => setTimeout(() => no(new Error("db slow")), 5000))]); res.json({ success: true, database: "connected", online: lobby.size, bandwidth: bwReport() }); }
    catch (error) { console.error("Health check error:", error); res.status(503).json({ success: false, database: "disconnected" }); }
});

app.post("/api/auth/register", rateLimit("register", Number(process.env.REGISTER_PER_HOUR) || 40, 60 * 60 * 1000, "success"), async (req, res) => {
    try {
        if (!appSettings.registrationOpen) return res.status(403).json({ success: false, message: "New registrations are closed right now." });
        const username = String(req.body.username || "").trim();
        const email = String(req.body.email || "").trim().toLowerCase();
        const password = String(req.body.password || "");
        if (!username || !email || !password) return res.status(400).json({ success: false, message: "Username, email, and password are required" });
        if (!validUsername(username)) return res.status(400).json({ success: false, message: "Username must be 3-20 characters: letters, numbers, underscores" });
        if (!validEmail(email) || email.length > 254) return res.status(400).json({ success: false, message: "Please enter a valid email address" });
        if (password.length < 8 || password.length > 128) return res.status(400).json({ success: false, message: "Password must be 8-128 characters" });

        const existing = await pool.query("SELECT username, email FROM users WHERE LOWER(username) = LOWER($1) OR LOWER(email) = LOWER($2) LIMIT 1", [username, email]);
        if (existing.rows.length > 0) {
            const match = existing.rows[0];
            return res.status(409).json({ success: false, message: match.username.toLowerCase() === username.toLowerCase() ? "That username is already taken" : "That email is already registered" });
        }
        const passwordHash = await bcrypt.hash(password, 12);
        const inserted = await pool.query("INSERT INTO users (username, email, password_hash) VALUES ($1, $2, $3) RETURNING id", [username, email, passwordHash]);
        const user = await fetchUser(inserted.rows[0].id);
        res.status(201).json({ success: true, message: "Account created successfully", token: createToken(user), user: publicUser(user) });
    } catch (error) {
        console.error("Registration error:", error);
        if (error.code === "23505") return res.status(409).json({ success: false, message: "Username or email is already in use" });
        res.status(500).json({ success: false, message: "Could not create account" });
    }
});

app.post("/api/auth/login", rateLimit("login", 40, 15 * 60 * 1000, "failure"), async (req, res) => {
    try {
        const usernameOrEmail = String(req.body.usernameOrEmail || "").trim();
        const password = String(req.body.password || "");
        if (!usernameOrEmail || !password) return res.status(400).json({ success: false, message: "Username/email and password are required" });
        const result = await pool.query("SELECT id, password_hash, banned_until, ban_reason FROM users WHERE LOWER(username) = LOWER($1) OR LOWER(email) = LOWER($1) LIMIT 1", [usernameOrEmail]);
        if (result.rows.length === 0) return res.status(401).json({ success: false, message: "Invalid username/email or password" });
        const row = result.rows[0];
        if (!(await bcrypt.compare(password, row.password_hash))) return res.status(401).json({ success: false, message: "Invalid username/email or password" });
        if (isBanned(row)) return res.status(403).json(banPayload({ until: row.banned_until, reason: row.ban_reason || "" }));
        const user = await fetchUser(row.id);
        await touchEventDay(user.id);
        res.json({ success: true, message: "Logged in successfully", token: createToken(user), user: publicUser(await fetchUser(user.id) || user) });
    } catch (error) {
        console.error("Login error:", error);
        res.status(500).json({ success: false, message: "Could not log in" });
    }
});

app.get("/api/auth/me", authenticate, async (req, res) => {
    try {
        await touchEventDay(req.auth.userId);
        const user = await fetchUser(req.auth.userId);
        if (!user) return res.status(404).json({ success: false, message: "Account not found" });
        res.json({ success: true, user: publicUser(user) });
    } catch (error) {
        console.error("Account lookup error:", error);
        res.status(500).json({ success: false, message: "Could not load account" });
    }
});

// The player pressed "I understand" on a warning screen.
app.post("/api/auth/warning/ack", authenticate, async (req, res) => {
    try {
        await pool.query("UPDATE users SET pending_warning = NULL WHERE id = $1", [req.auth.userId]);
        res.json({ success: true });
    } catch (error) {
        console.error("Warning ack error:", error);
        res.status(500).json({ success: false, message: "Could not clear the warning" });
    }
});

app.patch("/api/profile", authenticate, async (req, res) => {
    try {
        const icon = req.body.profileIcon ? String(req.body.profileIcon) : null;
        if (icon && (!icon.startsWith("data:image/") || icon.length > 400000)) return res.status(400).json({ success: false, message: "Profile icon is too large" });
        const result = await pool.query("UPDATE users SET profile_icon = $2, updated_at = NOW() WHERE id = $1 RETURNING id", [req.auth.userId, icon]);
        if (!result.rows.length) return res.status(404).json({ success: false, message: "Account not found" });
        res.json({ success: true, user: publicUser(await fetchUser(req.auth.userId)) });
    } catch (error) {
        console.error("Profile update error:", error);
        res.status(500).json({ success: false, message: "Could not update profile" });
    }
});

// Stats only count games played on levels from the Browse > Levels tab, and never on
// your own levels. Completing an admin-rated level also records the completion that
// powers stars + "difficulty beaten".
const dailyBonus = () => appSettings.dailyBonusStars;
const todayKey = () => new Date().toISOString().slice(0, 10);
async function getDailyLevelRow() {
    const ov = appSettings.dailyOverride;
    if (ov && ov.day === todayKey() && isUuid(String(ov.id))) { const o = await pool.query(`SELECT ${LEVEL_SUMMARY_COLUMNS} FROM levels WHERE id = $1`, [ov.id]); if (o.rows.length) return o.rows[0]; }
    const r = await pool.query(`SELECT ${LEVEL_SUMMARY_COLUMNS} FROM levels WHERE featured = TRUE ORDER BY md5(id::text || $1) LIMIT 1`, [todayKey()]);
    return r.rows[0] || null;
}
function suspicious(userId, username, levelId, levelName, why) {
    pool.query("UPDATE users SET flags = flags + 1 WHERE id = $1 RETURNING flags", [userId]).then(r => {
        const flags = r.rows[0] ? r.rows[0].flags : 0;
        pool.query(`INSERT INTO admin_notifications (type, level_id, user_id, target_user_id, message) VALUES ('suspicious', $1, $2, $2, $3)
                    ON CONFLICT (type, level_id, user_id) DO UPDATE SET read = FALSE, created_at = NOW(), message = EXCLUDED.message`,
            [levelId, userId, username + " sent an impossible result on \"" + levelName + "\" (" + why + ")"]).catch(() => {});
        if (flags > 0 && flags % 3 === 0) {
            pool.query("INSERT INTO admin_notifications (type, user_id, target_user_id, message) VALUES ('auto_flag', $1, $1, $2)",
                [userId, username + " has been flagged " + flags + " times for suspicious results - consider a ban"]).catch(() => {});
        }
    }).catch(() => {});
}

// Stats only count games played on levels from the Browse tabs, and never on your own levels.
// Results are sanity-checked against the level itself (note count, length) before they count.
app.post("/api/stats/game", authenticate, async (req, res) => {
    try {
        const me = req.auth.userId;
        const levelId = String(req.body.levelId || "");
        let counted = false, dailyBonus = 0; const newBadges = [];
        if (isUuid(levelId)) {
            const lvl = await pool.query(`SELECT author_id, name, meta, featured, jsonb_array_length(level_data) AS notes,
                COALESCE((SELECT MAX((e->>'time')::float) FROM jsonb_array_elements(level_data) e), 0) AS last_time FROM levels WHERE id = $1`, [levelId]);
            const row = lvl.rows[0];
            counted = !!row && row.author_id !== me && !req.auth.imp;   // viewing-as-player sessions never earn stats
            if (counted) {
                let completed = !!req.body.completed;
                let score = Math.max(0, Math.min(1e9, Math.floor(Number(req.body.score) || 0)));
                let notesHit = Math.max(0, Math.min(1e6, Math.floor(Number(req.body.notesHit) || 0)));
                const elapsed = Number(req.body.elapsed) || 0;
                let pct = clampInt(req.body.pct, 0, 100, 0);
                const noteCount = Number(row.notes), lastTime = Number(row.last_time);
                let why = null;
                if (notesHit > noteCount + 5) why = "more notes than the level has";
                else if (score > noteCount * 30 + 1000) why = "score too high for the level";
                else if (completed && elapsed > 0 && elapsed < lastTime * 0.8) why = "finished faster than the level is long";
                else if (completed && notesHit < noteCount * 0.4) why = "completed with too few notes hit";
                if (why) { suspicious(me, req.auth.username, levelId, row.name, why); completed = false; counted = false; }
                if (counted) {
                    if (completed) pct = 100;
                    await pool.query(
                        `UPDATE users SET games_played = games_played + 1, games_completed = games_completed + $2,
                            total_score = total_score + $3, best_score = GREATEST(best_score, $3),
                            total_notes_hit = total_notes_hit + $4, updated_at = NOW() WHERE id = $1`,
                        [me, completed ? 1 : 0, score, notesHit]);
                    await pool.query(
                        `INSERT INTO level_records (user_id, level_id, best_pct, best_score, completed) VALUES ($1,$2,$3,$4,$5)
                         ON CONFLICT (user_id, level_id) DO UPDATE SET best_pct = GREATEST(level_records.best_pct, EXCLUDED.best_pct),
                            best_score = GREATEST(level_records.best_score, EXCLUDED.best_score), completed = level_records.completed OR EXCLUDED.completed, updated_at = NOW()`,
                        [me, levelId, pct, score, completed]);
                    try {   // creator stats
                        const b = Math.min(49, Math.floor(pct / 2));
                        await pool.query("INSERT INTO level_stats (level_id) VALUES ($1) ON CONFLICT DO NOTHING", [levelId]);
                        if (completed) await pool.query("UPDATE level_stats SET attempts = attempts + 1, completions = completions + 1 WHERE level_id = $1", [levelId]);
                        else await pool.query("UPDATE level_stats SET attempts = attempts + 1, deaths[$2] = deaths[$2] + 1 WHERE level_id = $1", [levelId, b + 1]);
                        await pool.query(`INSERT INTO level_player_stats (level_id, user_id, attempts, completed, completed_on) VALUES ($1,$2,1,$3::boolean, CASE WHEN $3::boolean THEN 1 END)
                            ON CONFLICT (level_id, user_id) DO UPDATE SET attempts = level_player_stats.attempts + 1,
                                completed_on = COALESCE(level_player_stats.completed_on, CASE WHEN EXCLUDED.completed THEN level_player_stats.attempts + 1 END),
                                completed = level_player_stats.completed OR EXCLUDED.completed`, [levelId, me, completed]);
                    } catch (e) { console.error("level stats", e.message); }
                    try {   // daily / weekly challenge boards + friends' activity
                        const dRow = await getDailyLevelRow(), wRow = await getWeeklyLevelRow();
                        for (const [per, key, row2] of [["d", todayKey(), dRow], ["w", weekStartKey(), wRow]]) {
                            if (!row2 || row2.id !== levelId) continue;
                            await pool.query(`INSERT INTO challenge_scores (period, period_key, user_id, level_id, pct, score, completed) VALUES ($1,$2,$3,$4,$5,$6,$7)
                                ON CONFLICT (period, period_key, user_id) DO UPDATE SET pct = GREATEST(challenge_scores.pct, EXCLUDED.pct), score = GREATEST(challenge_scores.score, EXCLUDED.score),
                                    completed = challenge_scores.completed OR EXCLUDED.completed, updated_at = NOW()`, [per, key, me, levelId, pct, score, completed]);
                        }
                        if (completed) logActivity(me, req.auth.username, "beat", levelId, row.name, { score }, "beat:" + levelId);
                        else logActivity(me, req.auth.username, "played", levelId, row.name, { pct }, "played:" + levelId + ":" + todayKey());
                    } catch (e) { console.error("challenge score", e.message); }
                    if (completed) {
                        let firstClear = false;
                        try { firstClear = !(await pool.query("SELECT 1 FROM level_completions WHERE user_id = $1 AND level_id = $2", [me, levelId])).rows.length; } catch (e) {}
                        await pool.query(
                            `INSERT INTO level_completions (user_id, level_id, best_score) VALUES ($1, $2, $3)
                             ON CONFLICT (user_id, level_id) DO UPDATE SET best_score = GREATEST(level_completions.best_score, EXCLUDED.best_score), completed_at = NOW()`,
                            [me, levelId, score]);
                        try {
                            const weekly = await getWeeklyLevelRow();
                            if (weekly && weekly.id === levelId) {
                                const wc = await pool.query("INSERT INTO weekly_claims (user_id, week, level_id) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING RETURNING week", [me, weekStartKey(), levelId]);
                                if (wc.rows.length) await pool.query("UPDATE users SET bonus_stars = bonus_stars + $2 WHERE id = $1", [me, appSettings.weeklyBonusStars]);
                            }
                        } catch (e) { console.error("weekly claim", e.message); }
                        if (firstClear && (xmasOn() || await checkAdmin(me))) { try { await pool.query("UPDATE users SET coins = coins + $2 WHERE id = $1", [me, row.featured ? 15 : 5]); } catch (e) { console.error("coins", e.message); } }
                        if (eventOn()) {   // Thanksgiving badges
                            try {
                                if ((((row.meta || {}).tags) || []).includes(EVENT.tag)) {
                                    const before = (await pool.query("SELECT event_badges FROM users WHERE id = $1", [me])).rows[0].event_badges || [];
                                    await syncEventBadges(me);
                                    const after = (await pool.query("SELECT event_badges FROM users WHERE id = $1", [me])).rows[0].event_badges || [];
                                    for (const id of after) if (!before.includes(id)) newBadges.push(id);
                                }
                                if (req.body.flawless === true && await awardBadge(me, "tg_gratitude")) newBadges.push("tg_gratitude");
                            } catch (e) { console.error("event badges", e.message); }
                        }
                        const daily = await getDailyLevelRow();
                        if (daily && daily.id === levelId) {
                            const claim = await pool.query("INSERT INTO daily_claims (user_id, day, level_id) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING RETURNING day", [me, todayKey(), levelId]);
                            if (claim.rows.length) { await pool.query("UPDATE users SET bonus_stars = bonus_stars + $2 WHERE id = $1", [me, dailyBonus()]); dailyBonus = dailyBonus(); }
                        }
                    }
                }
            }
        }
        res.json({ success: true, counted, dailyBonus, newBadges, user: publicUser(await fetchUser(me)) });
    } catch (error) {
        console.error("Game stats update error:", error);
        res.status(500).json({ success: false, message: "Could not update game statistics" });
    }
});

app.get("/api/my/progress", authenticate, async (req, res) => {
    try {
        const r = await pool.query("SELECT level_id, best_pct, best_score, completed FROM level_records WHERE user_id = $1", [req.auth.userId]);
        res.json({ success: true, progress: r.rows.map(x => ({ levelId: x.level_id, bestPct: x.best_pct, bestScore: Number(x.best_score), completed: x.completed })) });
    } catch (error) { res.status(500).json({ success: false, message: "Could not load your progress" }); }
});

app.get("/api/levels/:id/leaderboard", async (req, res) => {
    try {
        if (!isUuid(req.params.id)) return res.status(404).json({ success: false, message: "Level not found" });
        const r = await pool.query(
            `SELECT u.username, u.profile_icon, u.cosmetics, ('tg_banquet' = ANY(u.event_badges)) AS turkey, r.best_pct, r.best_score, r.completed, EXISTS (SELECT 1 FROM replays p WHERE p.user_id = r.user_id AND p.level_id = r.level_id) AS has_replay FROM level_records r JOIN users u ON u.id = r.user_id
             WHERE r.level_id = $1 AND (u.banned_until IS NULL OR u.banned_until < NOW())
             ORDER BY r.completed DESC, r.best_pct DESC, r.best_score DESC LIMIT 25`, [req.params.id]);
        res.json({ success: true, entries: r.rows.map(x => ({ username: x.username, profileIcon: x.profile_icon, frame: (x.cosmetics || {}).frame || "none", buddy: buddyOf(x.cosmetics, x.turkey), pct: x.best_pct, score: Number(x.best_score), completed: x.completed, hasReplay: x.has_replay })) });
    } catch (error) { res.status(500).json({ success: false, message: "Could not load the leaderboard" }); }
});

app.get("/api/daily", async (req, res) => {
    try {
        const row = await getDailyLevelRow();
        let claimed = false;
        const [scheme, token] = (req.headers.authorization || "").split(" ");
        if (row && scheme === "Bearer" && token) {
            try { const p = jwt.verify(token, JWT_SECRET); claimed = (await pool.query("SELECT 1 FROM daily_claims WHERE user_id = $1 AND day = $2", [p.userId, todayKey()])).rows.length > 0; } catch {}
        }
        res.json({ success: true, bonusStars: dailyBonus(), claimed, level: row ? publicLevel(row) : null });
    } catch (error) { res.status(500).json({ success: false, message: "Could not load the daily level" }); }
});


// ---------------------------------------------------------------------------
// CHRISTMAS: locker / shop / advent calendar (all state lives on the users row: coins, xmas_items, advent_days)
// ---------------------------------------------------------------------------
async function xmasCheckComplete(userId) {   // owning 85% of the Christmas items gives the animated Yuletide frame + badge
    const u = await fetchUser(userId); if (!u) return false;
    const have = XMAS_ITEMS.filter(it => ownsXmas(u, it.kind, it.id)).length;
    if (have >= XMAS_NEED) {
        await pool.query("UPDATE users SET xmas_items = array_append(xmas_items, $2) WHERE id = $1 AND NOT ($2 = ANY(xmas_items))", [userId, xmasKey(XMAS_REWARD)]);
        await awardBadge(userId, "xm_complete");
    }
    return have >= XMAS_NEED;
}
async function xmasState(userId) {
    const u = await fetchUser(userId);
    const owned = new Set(u.xmas_items || []), claimed = (u.advent_days || []).map(Number);
    const items = XMAS_ITEMS.map(it => ({ key: xmasKey(it), kind: it.kind, id: it.id, name: it.name, price: it.price, adventDay: it.adventDay, owned: owned.has(xmasKey(it)) }));
    const have = items.filter(i => i.owned).length;
    const adm = await checkAdmin(userId);
    return { success: true, on: xmasOn() || adm, coins: u.coins || 0, items, have, total: XMAS_ITEMS.length, need: XMAS_NEED,
        reward: Object.assign({ key: xmasKey(XMAS_REWARD), owned: owned.has(xmasKey(XMAS_REWARD)) }, XMAS_REWARD),
        advent: { today: Math.max(adventToday(), (!xmasOn() && adm) ? 1 : 0), claimed, days: ADVENT } };
}
app.get("/api/xmas/state", authenticate, async (req, res) => {
    try { await xmasCheckComplete(req.auth.userId); res.json(await xmasState(req.auth.userId)); }
    catch (e) { console.error("xmas state", e.message); res.status(500).json({ success: false, message: "Could not load the Christmas locker" }); }
});
app.post("/api/xmas/advent/claim", authenticate, rateLimit("advent", 60, 60 * 60 * 1000), async (req, res) => {
    try {
        const day = Number(req.body.day), today = Math.max(adventToday(), (!xmasOn() && await checkAdmin(req.auth.userId)) ? 1 : 0);
        const early = !xmasOn() && await checkAdmin(req.auth.userId);   // admins get the update early
        if (!xmasOn() && !early && !process.env.ADVENT_DAY) return res.status(400).json({ success: false, message: "The advent calendar is not open." });
        if (!Number.isInteger(day) || day < 1 || day > 30) return res.status(400).json({ success: false, message: "Pick a day from 1 to 30." });
        if (today < 1) return res.status(400).json({ success: false, message: "The calendar opens on December 1st." });
        if (today > 30) return res.status(400).json({ success: false, message: "The advent calendar has ended." });
        if (day > today) return res.status(400).json({ success: false, message: "That door opens on December " + day + "." });
        const reward = ADVENT[day - 1];
        const r = await pool.query("UPDATE users SET advent_days = array_append(advent_days, $2), coins = coins + $3 WHERE id = $1 AND NOT ($2 = ANY(advent_days)) RETURNING advent_days", [req.auth.userId, String(day), reward.coins]);
        if (!r.rows.length) return res.status(400).json({ success: false, message: "You already opened that door." });
        if (reward.item) await pool.query("UPDATE users SET xmas_items = array_append(xmas_items, $2) WHERE id = $1 AND NOT ($2 = ANY(xmas_items))", [req.auth.userId, reward.item]);
        const n = r.rows[0].advent_days.length, newBadges = [];
        if (n >= 1 && await awardBadge(req.auth.userId, "xm_first")) newBadges.push("xm_first");
        if (n >= 15 && await awardBadge(req.auth.userId, "xm_advent15")) newBadges.push("xm_advent15");
        if (n >= 30 && await awardBadge(req.auth.userId, "xm_advent30")) newBadges.push("xm_advent30");
        const done = await xmasCheckComplete(req.auth.userId);
        res.json(Object.assign(await xmasState(req.auth.userId), { got: { day, coins: reward.coins, item: reward.item }, newBadges, completed: done, user: publicUser(await fetchUser(req.auth.userId)) }));
    } catch (e) { console.error("advent", e.message); res.status(500).json({ success: false, message: "Could not open that door" }); }
});
app.post("/api/xmas/shop/buy", authenticate, rateLimit("shop", 60, 60 * 60 * 1000), async (req, res) => {
    try {
        if (!xmasOn() && !(await checkAdmin(req.auth.userId))) return res.status(400).json({ success: false, message: "The Christmas shop is closed." });
        const it = XMAS_ITEMS.find(x => xmasKey(x) === String(req.body.item));
        if (!it || !it.price) return res.status(400).json({ success: false, message: "That item is not for sale." });
        const r = await pool.query("UPDATE users SET coins = coins - $2, xmas_items = array_append(xmas_items, $3) WHERE id = $1 AND coins >= $2 AND NOT ($3 = ANY(xmas_items)) RETURNING coins", [req.auth.userId, it.price, xmasKey(it)]);
        if (!r.rows.length) {
            const u = await fetchUser(req.auth.userId);
            return res.status(400).json({ success: false, message: ownsXmas(u, it.kind, it.id) ? "You already own that." : "Not enough coins." });
        }
        const done = await xmasCheckComplete(req.auth.userId);
        res.json(Object.assign(await xmasState(req.auth.userId), { bought: xmasKey(it), completed: done, user: publicUser(await fetchUser(req.auth.userId)) }));
    } catch (e) { console.error("shop", e.message); res.status(500).json({ success: false, message: "Could not buy that" }); }
});


// ---------------------------------------------------------------------------
// ARCTIC CHEST routes
// ---------------------------------------------------------------------------
function chMe(u) { const up = Math.max(0, Math.min(CH.tileUpCosts.length, u.chest_up || 0)); return { chestUp: up, chestUpMax: CH.tileUpCosts.length, tileChance: Math.round(chChance(u) * 100), nextUpCost: up < CH.tileUpCosts.length ? CH.tileUpCosts[up] : 0, nextChance: up < CH.tileUpCosts.length ? Math.round(Math.min(0.5, CH.tileChance + CH.tileUpStep * (up + 1)) * 100) : 0, skipPrice: CH.skipPrice, cap: CH.cap, chestN: u.chest_n || 0, chestP: u.chest_p || 0, opened: u.chest_opened || 0, potions: u.potions_luck || 0, luckUntil: Number(u.luck_until) || 0, coins: u.coins || 0 }; }
app.get("/api/chest/state", async (req, res) => {
    try {
        const uid = optionalUserId(req), base = await chSpawns(), slot = chSlot();
        const extra = chExtras(), list = base.filter(x => !extra.some(e => e.id === x.id)).concat(extra.map(e => ({ id: e.id, type: e.type })));
        const since = Number(req.query.since) || 0;
        const out = { success: true, now: Date.now(), slot, nextAt: (chRealSlot() + 1) * CH.slotMs, spawns: list.map(x => ({ id: x.id, type: x.type })), feed: chestFeed.filter(e => e.id > since && Date.now() - e.t < 5 * 60 * 1000), feedSeq: chestFeedSeq };
        for (const [k, v] of chRain) if (v.until > Date.now() && (!out.rain || v.until > out.rain.until)) out.rain = { id: k, type: v.type, n: v.n, until: v.until };
        if (uid) { const u = await fetchUser(uid); if (u) out.me = chMe(u); }
        res.set("Cache-Control", "no-store"); res.json(out);
    } catch (e) { console.error("chest state", e.message); res.status(500).json({ success: false, message: "Could not load chests" }); }
});
app.get("/api/chest/level/:id", async (req, res) => {
    try {
        const slot = chSlot(), ex = chExtras().find(x => x.id === req.params.id);
        res.set("Cache-Control", "no-store");
        if (ex) return res.json({ success: true, slot: -ex.xid, now: Date.now(), nextAt: ex.until, type: ex.type, tiles: ex.tiles, n: ex.n, admin: true });
        const hit = (await chSpawns()).find(x => x.id === req.params.id);
        let tiles = hit ? hit.tiles : [];
        const uid = optionalUserId(req);
        if (hit && uid) { const u = await fetchUser(uid); if (u) tiles = chTilesAt(hit.cand, chChance(u)); }
        res.json({ success: true, slot, now: Date.now(), nextAt: (chRealSlot() + 1) * CH.slotMs, type: hit ? hit.type : null, tiles, n: hit ? hit.n : 0 });
    } catch (e) { res.status(500).json({ success: false, message: "Could not load chests" }); }
});
app.post("/api/chest/pickup", authenticate, rateLimit("chestpick", 3000, 60 * 60 * 1000), async (req, res) => {
    try {
        const slot = Number(req.body.slot), levelId = String(req.body.levelId || ""), tile = Number(req.body.tile), cur = chSlot();
        if (!Number.isInteger(slot) || slot > cur || !Number.isInteger(tile)) return res.status(400).json({ success: false, message: "That chest is gone." });
        let hit;
        if (slot < 0) { const ex = chExtras().find(x => x.xid === -slot && x.id === levelId); hit = ex ? { type: ex.type, tiles: ex.tiles } : null; }   // a chest an admin placed
        else {
            if (slot < cur - 3) return res.status(400).json({ success: false, message: "That chest is gone." });
            const base = (await chSpawns(slot)).find(x => x.id === levelId);
            if (base) { const u = await fetchUser(req.auth.userId); hit = { type: base.type, tiles: chTilesAt(base.cand, chChance(u)) }; }
        }
        if (!hit || !hit.tiles.includes(tile)) return res.status(400).json({ success: false, message: "No chest there." });
        const ins = await pool.query("INSERT INTO chest_pickups (user_id, slot, level_id, tile) VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING RETURNING tile", [req.auth.userId, slot, levelId, tile]);
        if (!ins.rows.length) return res.json({ success: true, already: true });
        const col = hit.type === "p" ? "chest_p" : "chest_n";
        const r = await pool.query(`UPDATE users SET ${col} = ${col} + 1 WHERE id = $1 AND ${col} < $2 RETURNING chest_n, chest_p`, [req.auth.userId, CH.cap]);
        if (!r.rows.length) {   // storage is full: nothing is collected, and the chest stays available for later
            await pool.query("DELETE FROM chest_pickups WHERE user_id = $1 AND slot = $2 AND level_id = $3 AND tile = $4", [req.auth.userId, slot, levelId, tile]).catch(() => {});
            return res.json({ success: true, full: true, type: hit.type, name: CH_NAMES[hit.type], cap: CH.cap });
        }
        const cnt = hit.type === "p" ? r.rows[0].chest_p : r.rows[0].chest_n;
        res.json({ success: true, type: hit.type, name: CH_NAMES[hit.type], chestN: r.rows[0].chest_n, chestP: r.rows[0].chest_p, nowFull: cnt >= CH.cap, cap: CH.cap });
    } catch (e) { console.error("chest pickup", e.message); res.status(500).json({ success: false, message: "Could not pick up the chest" }); }
});
app.get("/api/chest/odds", (req, res) => {
    const tbl = type => ({ name: CH_NAMES[type], base: chWeights(type, false).map(x => x / 10000), lucky: chWeights(type, true).map(x => x / 10000) });
    res.json({ success: true, tiers: CH_TIERS, items: CH_ITEMS.map(it => ({ tier: it.tier, name: it.name, kind: it.kind, id: it.id, sell: it.sell })), luckBoost: CH.luckBoost, n: tbl("n"), p: tbl("p"), announceUnder: 5, adminParts: CH_ADMIN_PARTS });
});
app.post("/api/chest/open", authenticate, rateLimit("chestopen", 200, 60 * 60 * 1000), async (req, res) => {
    const uid = req.auth.userId, type = req.body.type === "p" ? "p" : "n", count = [1, 3, 5, 10].includes(Number(req.body.count)) ? Number(req.body.count) : 1, col = type === "p" ? "chest_p" : "chest_n";
    let taken = false;
    try {
        const dec = await pool.query(`UPDATE users SET ${col} = ${col} - $2 WHERE id = $1 AND ${col} >= $2 RETURNING luck_until`, [uid, count]);
        if (!dec.rows.length) return res.status(400).json({ success: false, message: "You don't have " + count + " " + CH_NAMES[type] + (count > 1 ? "s" : "") + "." });
        taken = true;
        const lucky = Number(dec.rows[0].luck_until) > Date.now();
        const u = await fetchUser(uid), owned = new Set(u.xmas_items || []), results = [], newKeys = []; let refund = 0;
        for (let i = 0; i < count; i++) {
            const r = chRoll(type, lucky), it = CH_ITEMS[r.tier], key = chKey(it), dupe = owned.has(key);
            if (dupe) refund += CH.dupeRefund; else { owned.add(key); newKeys.push(key); }
            results.push({ roll: r.roll, tier: r.tier, tierName: CH_TIERS[r.tier], item: { key, name: it.name, kind: it.kind, id: it.id }, dupe, need: r.need, missedBy: r.missedBy, pct: r.basePct });
        }
        await pool.query("UPDATE users SET xmas_items = (SELECT COALESCE(array_agg(DISTINCT x), '{}') FROM unnest(xmas_items || $2::text[]) x), coins = coins + $3, chest_opened = chest_opened + $4 WHERE id = $1", [uid, newKeys, refund, count]);
        taken = false;
        for (const r of results) {
            pool.query("INSERT INTO chest_log (user_id, chest, tier, item, roll, need, dupe, lucky) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)", [uid, type, r.tier, r.item.name, r.roll, r.need, r.dupe, lucky]).catch(() => {});
            if (r.pct < 5) chAnnounce(u.username, type, CH_ITEMS[r.tier], r.tier, r.pct);
        }
        const fresh = await fetchUser(uid);
        res.json({ success: true, type, count, lucky, refund, results, me: chMe(fresh), user: publicUser(fresh) });
    } catch (e) {
        console.error("chest open", e.message);
        if (taken) pool.query(`UPDATE users SET ${col} = ${col} + $2 WHERE id = $1`, [uid, count]).catch(() => {});
        res.status(500).json({ success: false, message: "Could not open the chest - nothing was used." });
    }
});
app.get("/api/chest/history", authenticate, async (req, res) => {
    try {
        const r = await pool.query("SELECT chest, tier, item, roll::float AS roll, need::float AS need, dupe, lucky, extract(epoch FROM at) * 1000 AS at FROM chest_log WHERE user_id = $1 ORDER BY id DESC LIMIT $2", [req.auth.userId, CH.history]);
        res.json({ success: true, rolls: r.rows.map(x => ({ chest: x.chest, tier: x.tier, tierName: CH_TIERS[x.tier], item: x.item, roll: x.roll, need: x.need, missedBy: x.need === null ? null : Math.max(0, x.roll - x.need), dupe: x.dupe, lucky: x.lucky, at: Number(x.at) })) });
    } catch (e) { res.status(500).json({ success: false, message: "Could not load your rolls" }); }
});
// ---- 06-Token (the Admin Pack toolkit): play effects on other players' screens and send short messages. NEVER touches stats, coins, chests or the game itself. ----
const TOKEN = { everyone: 15, perPlayer: 10, fx: ["banhammer", "unban", "avalanche", "shatter", "snowpoof", "ashes", "baubles", "fireworks", "giftburst", "snowstorm", "lightshow", "auroraburst"] };   // per 24 hours
async function tokenGate(req, res, next) {
    try {
        const u = await fetchUser(req.auth.userId);
        if (!u || !ownsXmas(u, "pack", "admin")) return res.status(403).json({ success: false, message: "You need the 06-Token Pack." });
        req.tokenUser = u; req.tokenUnlimited = false; next();
    } catch (e) { res.status(500).json({ success: false, message: "Could not check your 06-Token Pack." }); }
}
async function tokenUsed(sender, target) {
    const day = "at > NOW() - INTERVAL '24 hours'";
    const every = Number((await pool.query(`SELECT COUNT(*)::int AS n FROM token_log WHERE sender = $1 AND target IS NULL AND ${day}`, [sender])).rows[0].n);
    const per = target ? Number((await pool.query(`SELECT COUNT(*)::int AS n FROM token_log WHERE sender = $1 AND target = $2 AND ${day}`, [sender, target])).rows[0].n) : 0;
    return { every, per };
}
const tokenOnline = exceptId => { const seen = new Map(); for (const s of lobby.values()) if (s.data && s.data.userId && s.data.userId !== exceptId && s.data.name) seen.set(s.data.userId, s.data.name); return [...seen.values()].sort((a, b) => a.localeCompare(b)).slice(0, 300); };
app.get("/api/token/online", authenticate, tokenGate, async (req, res) => {
    try {
        const used = await tokenUsed(req.auth.userId, null);
        res.json({ success: true, players: tokenOnline(req.auth.userId), everyoneLeft: req.tokenUnlimited ? null : Math.max(0, TOKEN.everyone - used.every), everyoneMax: TOKEN.everyone, perPlayerMax: TOKEN.perPlayer, fx: TOKEN.fx, unlimited: req.tokenUnlimited });
    } catch (e) { res.status(500).json({ success: false, message: "Could not load 06-Token." }); }
});
async function tokenTarget(req, res) {
    const name = String(req.body.username || "").trim();
    const r = await pool.query("SELECT id, username FROM users WHERE LOWER(username) = LOWER($1) LIMIT 1", [name]);
    if (!r.rows.length) { res.status(404).json({ success: false, message: "No player called " + name + "." }); return null; }
    const t = r.rows[0], socks = socketsOf(t.id);
    if (!socks.length) { res.status(400).json({ success: false, message: t.username + " isn't online right now." }); return null; }
    if (!req.tokenUnlimited) { const used = await tokenUsed(req.auth.userId, t.id); if (used.per >= TOKEN.perPlayer) { res.status(429).json({ success: false, message: "You already used all " + TOKEN.perPlayer + " 06-Token actions on " + t.username + " today." }); return null; } t.left = TOKEN.perPlayer - used.per - 1; }
    t.socks = socks; return t;
}
app.post("/api/token/fx", authenticate, tokenGate, rateLimit("tokenact", 200, 60 * 60 * 1000), async (req, res) => {
    try {
        const id = String(req.body.id || ""); if (!TOKEN.fx.includes(id)) return res.status(400).json({ success: false, message: "Unknown effect." });
        const t = await tokenTarget(req, res); if (!t) return;
        await pool.query("INSERT INTO token_log (sender, target, kind) VALUES ($1, $2, 'fx')", [req.auth.userId, t.id]);
        t.socks.forEach(sk => sk.emit("token_fx", { from: req.tokenUser.username, id, kind: id === "banhammer" || id === "avalanche" || id === "shatter" || id === "ashes" || id === "snowpoof" ? "death" : "win" }));
        res.json({ success: true, player: t.username, left: req.tokenUnlimited ? null : t.left });
    } catch (e) { res.status(500).json({ success: false, message: "Could not play that." }); }
});
app.post("/api/token/say", authenticate, tokenGate, rateLimit("tokenact", 200, 60 * 60 * 1000), async (req, res) => {
    try {
        if (await isMuted(req.auth.userId)) return res.status(403).json({ success: false, message: "You are muted." });
        const message = String(req.body.message || "").replace(/[\u0000-\u001f\u007f<>]/g, " ").replace(/\s+/g, " ").trim().slice(0, 100);
        if (!message) return res.status(400).json({ success: false, message: "Write a short message first." });
        const from = req.tokenUser.username;
        if (String(req.body.username || "").trim()) {
            const t = await tokenTarget(req, res); if (!t) return;
            await pool.query("INSERT INTO token_log (sender, target, kind) VALUES ($1, $2, 'say')", [req.auth.userId, t.id]);
            t.socks.forEach(sk => sk.emit("token_say", { from, message, to: t.username }));
            return res.json({ success: true, player: t.username, left: req.tokenUnlimited ? null : t.left });
        }
        let left = null;
        if (!req.tokenUnlimited) { const used = await tokenUsed(req.auth.userId, null); if (used.every >= TOKEN.everyone) return res.status(429).json({ success: false, message: "You used all " + TOKEN.everyone + " announcements for today." }); left = TOKEN.everyone - used.every - 1; }
        await pool.query("INSERT INTO token_log (sender, target, kind) VALUES ($1, NULL, 'say')", [req.auth.userId]);
        io.emit("token_say", { from, message });
        res.json({ success: true, left });
    } catch (e) { res.status(500).json({ success: false, message: "Could not send that." }); }
});
app.post("/api/chest/upgrade", authenticate, rateLimit("chestup", 60, 60 * 60 * 1000), async (req, res) => {
    try {
        const u0 = await fetchUser(req.auth.userId), up = (u0 && u0.chest_up) || 0;
        if (up >= CH.tileUpCosts.length) return res.status(400).json({ success: false, message: "Tile odds are already maxed out." });
        const cost = CH.tileUpCosts[up];
        const r = await pool.query("UPDATE users SET coins = coins - $2, chest_up = chest_up + 1 WHERE id = $1 AND chest_up = $3 AND coins >= $2 RETURNING id", [req.auth.userId, cost, up]);
        if (!r.rows.length) return res.status(400).json({ success: false, message: "Not enough coins (this upgrade costs " + cost + ")." });
        const u = await fetchUser(req.auth.userId); res.json({ success: true, me: chMe(u), user: publicUser(u) });
    } catch (e) { res.status(500).json({ success: false, message: "Could not upgrade." }); }
});
app.post("/api/chest/skip", authenticate, rateLimit("chestskip", 60, 60 * 60 * 1000), async (req, res) => {
    try {
        const left = chLastSkip + CH.skipCooldownMs - Date.now();
        if (left > 0) return res.status(429).json({ success: false, message: "Someone just skipped - try again in " + Math.ceil(left / 1000) + "s." });
        const r = await pool.query("UPDATE users SET coins = coins - $2 WHERE id = $1 AND coins >= $2 RETURNING id", [req.auth.userId, CH.skipPrice]);
        if (!r.rows.length) return res.status(400).json({ success: false, message: "Skipping costs " + CH.skipPrice + " coins." });
        chLastSkip = Date.now(); chBump++;
        pool.query("INSERT INTO app_meta (key, value) VALUES ('chest_bump', $1) ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value", [String(chBump)]).catch(() => {});
        const u = await fetchUser(req.auth.userId), who = u.username;
        try { io.emit("chest_refresh", { by: who }); } catch (e) {}
        res.json({ success: true, me: chMe(u), user: publicUser(u), by: who });
    } catch (e) { res.status(500).json({ success: false, message: "Could not skip." }); }
});
// ---- admin chest tools ----
app.post("/api/admin/chest/give", requireAdmin, async (req, res) => {
    try {
        const name = String(req.body.username || "").trim(), type = req.body.type === "p" ? "p" : "n", amt = Math.max(-1000, Math.min(1000, Math.trunc(Number(req.body.amount) || 0))), col = type === "p" ? "chest_p" : "chest_n";
        if (!name || !amt) return res.status(400).json({ success: false, message: "Pick a player and a number (negative takes chests away)." });
        const r = await pool.query(`UPDATE users SET ${col} = LEAST(${CH.cap}, GREATEST(0, ${col} + $2)) WHERE LOWER(username) = LOWER($1) RETURNING username, chest_n, chest_p`, [name, amt]);
        if (!r.rows.length) return res.status(404).json({ success: false, message: "No player called " + name + "." });
        res.json({ success: true, username: r.rows[0].username, chestN: r.rows[0].chest_n, chestP: r.rows[0].chest_p });
    } catch (e) { res.status(500).json({ success: false, message: "Could not change chests." }); }
});
app.post("/api/admin/chest/revoke-token", requireAdmin, async (req, res) => {
    try {
        const name = String(req.body.username || "").trim();
        const r = await pool.query("UPDATE users SET xmas_items = array_remove(xmas_items, 'pack:admin') WHERE LOWER(username) = LOWER($1) RETURNING username, ('pack:admin' = ANY(xmas_items)) AS still", [name]);
        if (!r.rows.length) return res.status(404).json({ success: false, message: "No player called " + name + "." });
        res.json({ success: true, username: r.rows[0].username });
    } catch (e) { res.status(500).json({ success: false, message: "Could not remove it." }); }
});
app.post("/api/admin/chest/spawn", requireAdmin, async (req, res) => {
    try {
        let id = String(req.body.levelId || "").trim();
        if (!isUuid(id)) { const q = String(req.body.name || "").trim(); const r = q ? await pool.query("SELECT id::text AS id FROM levels WHERE LOWER(name) LIKE LOWER($1) ORDER BY plays DESC LIMIT 1", ["%" + q.replace(/[\\%_]/g, m => "\\" + m) + "%"]) : { rows: [] }; if (!r.rows.length) return res.status(404).json({ success: false, message: "No level found." }); id = r.rows[0].id; }
        const lv = await pool.query("SELECT name, CASE WHEN jsonb_typeof(level_data) = 'array' THEN jsonb_array_length(level_data) ELSE 0 END AS n FROM levels WHERE id = $1", [id]);
        if (!lv.rows.length || !lv.rows[0].n) return res.status(404).json({ success: false, message: "That level has no tiles." });
        const n = Number(lv.rows[0].n), type = req.body.type === "p" ? "p" : "n", want = Math.max(1, Math.min(CH.maxTiles, Math.floor(Number(req.body.count) || 5))), mins = Math.max(1, Math.min(30, Math.floor(Number(req.body.minutes) || 10)));
        const set = new Set(); while (set.size < Math.min(want, n)) set.add(crypto.randomInt(0, n));
        chExtra = chExtras().filter(x => x.id !== id);
        const ex = { xid: ++chExtraSeq + Math.floor(Date.now() / 1000), id, type, tiles: [...set].sort((a, b) => a - b), n, until: Date.now() + mins * 60000 };
        chExtra.push(ex);
        try { io.emit("chest_refresh", { by: "an admin" }); } catch (e) {}
        res.json({ success: true, level: lv.rows[0].name, type, tiles: ex.tiles.length, minutes: mins });
    } catch (e) { console.error("chest spawn", e.message); res.status(500).json({ success: false, message: "Could not place chests." }); }
});
const chRain = new Map();   // id -> { type, n, until, got: Set("userId:index") }
app.post("/api/admin/chest/rain", requireAdmin, async (req, res) => {
    try {
        const type = req.body.type === "p" ? "p" : "n", n = Math.max(1, Math.min(30, Math.floor(Number(req.body.count) || 10))), id = String(Date.now());
        for (const [k, v] of chRain) if (v.until < Date.now()) chRain.delete(k);
        chRain.set(id, { type, n, until: Date.now() + 100000, got: new Set() });
        res.json({ success: true, id, type, n, online: io.engine ? io.engine.clientsCount : 0 });
    } catch (e) { res.status(500).json({ success: false, message: "Could not start the rain." }); }
});
app.post("/api/chest/rain/claim", authenticate, rateLimit("chestrain", 600, 60 * 60 * 1000), async (req, res) => {
    try {
        const ev = chRain.get(String(req.body.id || "")), i = Math.floor(Number(req.body.i));
        if (!ev || ev.until < Date.now() || !(i >= 0 && i < ev.n)) return res.status(400).json({ success: false, message: "Too late - that chest is gone." });
        const k = req.auth.userId + ":" + i;
        if (ev.got.has(k)) return res.json({ success: true, already: true });
        const col = ev.type === "p" ? "chest_p" : "chest_n";
        const r = await pool.query(`UPDATE users SET ${col} = ${col} + 1 WHERE id = $1 AND ${col} < $2 RETURNING chest_n, chest_p`, [req.auth.userId, CH.cap]);
        if (!r.rows.length) return res.json({ success: true, full: true, type: ev.type, name: CH_NAMES[ev.type], cap: CH.cap });
        ev.got.add(k);
        const cnt = ev.type === "p" ? r.rows[0].chest_p : r.rows[0].chest_n;
        res.json({ success: true, type: ev.type, name: CH_NAMES[ev.type], chestN: r.rows[0].chest_n, chestP: r.rows[0].chest_p, nowFull: cnt >= CH.cap, cap: CH.cap });
    } catch (e) { res.status(500).json({ success: false, message: "Could not catch it." }); }
});
app.post("/api/potion/buy", authenticate, rateLimit("potionbuy", 60, 60 * 60 * 1000), async (req, res) => {
    try {
        if (req.body.kind !== "luck") return res.status(400).json({ success: false, message: "Unknown potion." });
        const qty = Math.max(1, Math.min(10, Math.floor(Number(req.body.qty) || 1))), cost = CH.potionPrice * qty;
        const r = await pool.query("UPDATE users SET coins = coins - $2, potions_luck = potions_luck + $3 WHERE id = $1 AND coins >= $2 RETURNING id", [req.auth.userId, cost, qty]);
        if (!r.rows.length) return res.status(400).json({ success: false, message: "Not enough coins (a Luck Potion costs " + CH.potionPrice + ")." });
        const u = await fetchUser(req.auth.userId); res.json({ success: true, me: chMe(u), user: publicUser(u) });
    } catch (e) { res.status(500).json({ success: false, message: "Could not buy that." }); }
});
app.post("/api/potion/use", authenticate, async (req, res) => {
    try {
        if (req.body.kind !== "luck") return res.status(400).json({ success: false, message: "Unknown potion." });
        const now = Date.now();
        const r = await pool.query("UPDATE users SET potions_luck = potions_luck - 1, luck_until = $2 WHERE id = $1 AND potions_luck > 0 AND luck_until <= $3 RETURNING id", [req.auth.userId, now + CH.luckMs, now]);
        if (!r.rows.length) {
            const u = await fetchUser(req.auth.userId);
            return res.status(400).json({ success: false, message: Number(u.luck_until) > now ? "Luck is already active." : "You have no Luck Potions." });
        }
        const u = await fetchUser(req.auth.userId); res.json({ success: true, me: chMe(u), user: publicUser(u) });
    } catch (e) { res.status(500).json({ success: false, message: "Could not use that." }); }
});
app.post("/api/locker/sell", authenticate, rateLimit("lockersell", 120, 60 * 60 * 1000), async (req, res) => {
    try {
        const key = String(req.body.key || ""), price = chSellPrice(key);
        if (!price || key === "frame:yuletide" || key === "pack:admin") return res.status(400).json({ success: false, message: "That item can't be sold." });
        const u = await fetchUser(req.auth.userId), [kind, id] = key.split(":");
        if (!(u.xmas_items || []).includes(key)) return res.status(400).json({ success: false, message: "You don't own that." });
        if ((cosmeticState(u).equipped || {})[kind] === id) return res.status(400).json({ success: false, message: "Unequip it first." });
        const r = await pool.query("UPDATE users SET xmas_items = array_remove(xmas_items, $2), coins = coins + $3 WHERE id = $1 AND $2 = ANY(xmas_items) RETURNING coins", [req.auth.userId, key, price]);
        if (!r.rows.length) return res.status(400).json({ success: false, message: "You don't own that." });
        const f = await fetchUser(req.auth.userId); res.json({ success: true, sold: key, price, me: chMe(f), user: publicUser(f) });
    } catch (e) { console.error("sell", e.message); res.status(500).json({ success: false, message: "Could not sell that." }); }
});

app.patch("/api/profile/cosmetics", authenticate, async (req, res) => {
    try {
        const u = await fetchUser(req.auth.userId);
        const pub = publicUser(u);
        const next = {};
        for (const kind of Object.keys(COSMETICS)) {
            const want = String(req.body[kind] || pub.cosmetics[kind]);
            if (!pub.unlocked[kind].includes(want)) return res.status(400).json({ success: false, message: "You haven't unlocked that " + kind + " yet." });
            next[kind] = want;
        }
        await pool.query("UPDATE users SET cosmetics = $2::jsonb WHERE id = $1", [req.auth.userId, JSON.stringify(next)]);
        res.json({ success: true, user: publicUser(await fetchUser(req.auth.userId)) });
    } catch (error) { console.error(error); res.status(500).json({ success: false, message: "Could not save cosmetics" }); }
});

// --- reports ---
app.post("/api/reports", authenticate, rateLimit("report", 15, 60 * 60 * 1000), async (req, res) => {
    try {
        const kind = req.body.kind === "player" ? "player" : "level";
        const reason = String(req.body.reason || "").trim().slice(0, 300);
        if (!reason) return res.status(400).json({ success: false, message: "Tell us what's wrong." });
        let levelId = null, targetId = null, label = "";
        if (kind === "level") {
            if (!isUuid(String(req.body.levelId))) return res.status(404).json({ success: false, message: "Level not found" });
            const l = await pool.query("SELECT id, name, author FROM levels WHERE id = $1", [req.body.levelId]);
            if (!l.rows.length) return res.status(404).json({ success: false, message: "Level not found" });
            levelId = l.rows[0].id; label = "level \"" + l.rows[0].name + "\" by " + l.rows[0].author;
        } else {
            const t = await pool.query("SELECT id, username FROM users WHERE LOWER(username) = LOWER($1)", [String(req.body.username || "")]);
            if (!t.rows.length) return res.status(404).json({ success: false, message: "Player not found" });
            if (t.rows[0].id === req.auth.userId) return res.status(400).json({ success: false, message: "You can't report yourself." });
            targetId = t.rows[0].id; label = "player " + t.rows[0].username;
        }
        await pool.query("INSERT INTO reports (kind, level_id, target_user_id, reporter_id, reason) VALUES ($1,$2,$3,$4,$5)", [kind, levelId, targetId, req.auth.userId, reason]);
        await pool.query(
            `INSERT INTO admin_notifications (type, level_id, user_id, target_user_id, message) VALUES ($1,$2,$3,$4,$5)
             ON CONFLICT (type, level_id, user_id) DO UPDATE SET read = FALSE, created_at = NOW(), message = EXCLUDED.message`,
            [kind === "level" ? "report" : "report_player", levelId, req.auth.userId, targetId, req.auth.username + " reported " + label + ": " + reason]);
        const count = (await pool.query("SELECT COUNT(DISTINCT reporter_id)::int AS n FROM reports WHERE " + (kind === "level" ? "level_id = $1" : "target_user_id = $1"), [kind === "level" ? levelId : targetId])).rows[0].n;
        if (count > 0 && count % 3 === 0) {
            await pool.query("INSERT INTO admin_notifications (type, level_id, user_id, target_user_id, message) VALUES ('auto_flag', $1, NULL, $2, $3)",
                [levelId, targetId, count + " different players have reported " + label + " - review it"]);
        }
        res.json({ success: true });
    } catch (error) { console.error("Report error:", error); res.status(500).json({ success: false, message: "Could not send the report" }); }
});

// --- comments (likes, replies, pinning, sort) ---
function optionalUserId(req) {
    const [scheme, token] = (req.headers.authorization || "").split(" ");
    if (scheme !== "Bearer" || !token) return null;
    try { return jwt.verify(token, JWT_SECRET).userId; } catch { return null; }
}
app.get("/api/levels/:id/comments", async (req, res) => {
    try {
        if (!isUuid(req.params.id)) return res.status(404).json({ success: false, message: "Level not found" });
        const me = optionalUserId(req);
        const lv = await pool.query("SELECT author_id FROM levels WHERE id = $1", [req.params.id]);
        if (!lv.rows.length) return res.status(404).json({ success: false, message: "Level not found" });
        const r = await pool.query(`SELECT c.id, c.user_id, c.username, c.text, c.created_at, c.parent_id, c.pinned,
                (SELECT COUNT(*) FROM comment_likes k WHERE k.comment_id = c.id)::int AS likes,
                EXISTS (SELECT 1 FROM comment_likes k WHERE k.comment_id = c.id AND k.user_id = $2) AS liked,
                COALESCE(u.is_admin, FALSE) AS is_admin, u.username AS uname
            FROM level_comments c LEFT JOIN users u ON u.id = c.user_id
            WHERE c.level_id = $1 ORDER BY c.created_at DESC LIMIT 300`, [req.params.id, me]);
        const authorId = lv.rows[0].author_id;
        const comments = r.rows.map(c => ({
            id: Number(c.id), userId: c.user_id, username: c.username, text: c.text, createdAt: c.created_at,
            parentId: c.parent_id ? Number(c.parent_id) : null, pinned: !!c.pinned, likes: c.likes, liked: !!c.liked,
            isAuthor: !!authorId && c.user_id === authorId,
            isAdmin: isAdminRow({ username: c.uname || c.username, is_admin: c.is_admin })
        }));
        res.json({ success: true, comments, levelAuthorId: authorId || null });
    } catch (error) { console.error("Comments load error:", error); res.status(500).json({ success: false, message: "Could not load comments" }); }
});
app.post("/api/levels/:id/comments", authenticate, rateLimit("comment", 40, 60 * 60 * 1000), async (req, res) => {
    try {
        if (!appSettings.commentsOpen) return res.status(403).json({ success: false, message: "Comments are turned off right now." });
        if (await isMuted(req.auth.userId)) return res.status(403).json({ success: false, message: "You are muted." });
        if (!isUuid(req.params.id)) return res.status(404).json({ success: false, message: "Level not found" });
        const text = String(req.body.text || "").trim().slice(0, 300);
        if (!text) return res.status(400).json({ success: false, message: "Write something first." });
        let parent = null;
        if (req.body.parentId) {
            const p = await pool.query("SELECT id, parent_id FROM level_comments WHERE id = $1 AND level_id = $2", [clampInt(req.body.parentId, 1, 9e15, 0), req.params.id]);
            if (!p.rows.length) return res.status(404).json({ success: false, message: "That comment is gone." });
            parent = p.rows[0].parent_id || p.rows[0].id;   // replies stay one level deep
        }
        const r = await pool.query("INSERT INTO level_comments (level_id, user_id, username, text, parent_id) SELECT id, $2, $3, $4, $5 FROM levels WHERE id = $1 RETURNING id", [req.params.id, req.auth.userId, req.auth.username, text, parent]);
        if (!r.rows.length) return res.status(404).json({ success: false, message: "Level not found" });
        try {
            const lv = (await pool.query("SELECT name, author_id FROM levels WHERE id = $1", [req.params.id])).rows[0];
            if (parent) {
                const po = (await pool.query("SELECT user_id FROM level_comments WHERE id = $1", [parent])).rows[0];
                if (po && po.user_id !== req.auth.userId) notify(po.user_id, "reply", req.auth.username + " replied to your comment on \"" + lv.name + "\"", { levelId: req.params.id, dedupe: "reply:" + r.rows[0].id });
            } else if (lv && lv.author_id !== req.auth.userId) notify(lv.author_id, "comment", req.auth.username + " commented on your level \"" + lv.name + "\"", { levelId: req.params.id, dedupe: "comment:" + r.rows[0].id });
        } catch (e) { console.error("notify comment", e.message); }
        res.json({ success: true, id: Number(r.rows[0].id) });
    } catch (error) { console.error("Comment post error:", error); res.status(500).json({ success: false, message: "Could not post comment" }); }
});
app.post("/api/comments/:id/like", authenticate, rateLimit("clike", 300, 60 * 60 * 1000), async (req, res) => {
    try {
        const id = clampInt(req.params.id, 1, 9e15, 0);
        const ex = await pool.query("DELETE FROM comment_likes WHERE comment_id = $1 AND user_id = $2 RETURNING 1", [id, req.auth.userId]);
        let liked = false;
        if (!ex.rows.length) {
            const ins = await pool.query("INSERT INTO comment_likes (comment_id, user_id) SELECT id, $2 FROM level_comments WHERE id = $1 ON CONFLICT DO NOTHING RETURNING 1", [id, req.auth.userId]);
            if (!ins.rows.length) return res.status(404).json({ success: false, message: "Comment not found" });
            liked = true;
        }
        const n = await pool.query("SELECT COUNT(*)::int AS n FROM comment_likes WHERE comment_id = $1", [id]);
        if (liked) pool.query("SELECT c.user_id, c.level_id, l.name FROM level_comments c JOIN levels l ON l.id = c.level_id WHERE c.id = $1", [id]).then(q => { const c = q.rows[0]; if (c && c.user_id !== req.auth.userId) notify(c.user_id, "like", req.auth.username + " liked your comment on \"" + c.name + "\"", { levelId: c.level_id, dedupe: "clike:" + id + ":" + req.auth.userId }); }).catch(() => {});
        res.json({ success: true, liked, likes: n.rows[0].n });
    } catch (error) { console.error("Like error:", error); res.status(500).json({ success: false, message: "Could not like that" }); }
});
app.post("/api/comments/:id/pin", authenticate, async (req, res) => {
    try {
        const id = clampInt(req.params.id, 1, 9e15, 0);
        const c = await pool.query("SELECT c.id, c.level_id, c.pinned, c.parent_id, l.author_id FROM level_comments c JOIN levels l ON l.id = c.level_id WHERE c.id = $1", [id]);
        if (!c.rows.length) return res.status(404).json({ success: false, message: "Comment not found" });
        const row = c.rows[0];
        const admin = await checkAdmin(req.auth.userId);
        if (!admin && row.author_id !== req.auth.userId) return res.status(403).json({ success: false, message: "Only the level's creator can pin comments." });
        if (row.parent_id) return res.status(400).json({ success: false, message: "Only top comments can be pinned." });
        const pin = !row.pinned;
        if (pin) await pool.query("UPDATE level_comments SET pinned = FALSE WHERE level_id = $1", [row.level_id]);
        await pool.query("UPDATE level_comments SET pinned = $2 WHERE id = $1", [id, pin]);
        res.json({ success: true, pinned: pin });
    } catch (error) { console.error("Pin error:", error); res.status(500).json({ success: false, message: "Could not pin that" }); }
});
app.delete("/api/comments/:id", authenticate, async (req, res) => {
    try {
        const admin = await checkAdmin(req.auth.userId);
        const id = clampInt(req.params.id, 1, 9e15, 0);
        const r = await pool.query(`DELETE FROM level_comments c USING levels l WHERE c.id = $1 AND l.id = c.level_id AND ($2 OR c.user_id = $3 OR l.author_id = $3) RETURNING c.id`, [id, admin, req.auth.userId]);
        if (!r.rows.length) return res.status(404).json({ success: false, message: "Comment not found" });
        await pool.query("DELETE FROM level_comments WHERE parent_id = $1", [id]);
        res.json({ success: true });
    } catch (error) { console.error("Comment delete error:", error); res.status(500).json({ success: false, message: "Could not delete comment" }); }
});

// --- friends ---
app.get("/api/friends", authenticate, async (req, res) => {
    try {
        const me = req.auth.userId;
        const r = await pool.query(
            `SELECT f.user_id, f.friend_id, f.status, u.id AS other_id, u.username, u.profile_icon, u.cosmetics, ('tg_banquet' = ANY(u.event_badges)) AS turkey
             FROM friendships f JOIN users u ON u.id = CASE WHEN f.user_id = $1 THEN f.friend_id ELSE f.user_id END
             WHERE f.user_id = $1 OR f.friend_id = $1`, [me]);
        const online = new Map([...lobby.values()].filter(s => s.data.userId).map(s => [s.data.userId, s]));
        res.json({ success: true, friends: r.rows.map(x => {
            const sock = online.get(x.other_id);
            return { userId: x.other_id, username: x.username, profileIcon: x.profile_icon, frame: (x.cosmetics || {}).frame || "none", buddy: buddyOf(x.cosmetics, x.turkey),
                state: x.status === "accepted" ? "friend" : (x.user_id === me ? "outgoing" : "incoming"),
                online: !!sock, status: sock ? sock.data.status : "offline", socketId: sock ? sock.id : null };
        }) });
    } catch (error) { console.error(error); res.status(500).json({ success: false, message: "Could not load friends" }); }
});
app.post("/api/friends/request", authenticate, rateLimit("friendreq", 30, 60 * 60 * 1000), async (req, res) => {
    try {
        const me = req.auth.userId;
        const t = await pool.query("SELECT id FROM users WHERE LOWER(username) = LOWER($1)", [String(req.body.username || "").trim()]);
        if (!t.rows.length) return res.status(404).json({ success: false, message: "No player with that name." });
        const other = t.rows[0].id;
        if (other === me) return res.status(400).json({ success: false, message: "That's you!" });
        const existing = await pool.query("SELECT user_id, status FROM friendships WHERE (user_id = $1 AND friend_id = $2) OR (user_id = $2 AND friend_id = $1)", [me, other]);
        if (existing.rows.length) {
            const e = existing.rows[0];
            if (e.status === "accepted") return res.status(400).json({ success: false, message: "You're already friends." });
            if (e.user_id === other) { await pool.query("UPDATE friendships SET status = 'accepted' WHERE user_id = $1 AND friend_id = $2", [other, me]); notify(other, "friend", req.auth.username + " accepted your friend request", { dedupe: "fra:" + me }); return res.json({ success: true, accepted: true }); }
            return res.status(400).json({ success: false, message: "Request already sent." });
        }
        await pool.query("INSERT INTO friendships (user_id, friend_id) VALUES ($1,$2)", [me, other]);
        notify(other, "friend", req.auth.username + " sent you a friend request", { dedupe: "fr:" + me });
        socketsOf(other).forEach(sk => sk.emit("friend_request", { from: req.auth.username }));
        res.json({ success: true });
    } catch (error) { console.error(error); res.status(500).json({ success: false, message: "Could not send the request" }); }
});
app.post("/api/friends/respond", authenticate, async (req, res) => {
    try {
        const other = String(req.body.userId || "");
        if (!isUuid(other)) return res.status(404).json({ success: false });
        if (req.body.accept) { await pool.query("UPDATE friendships SET status = 'accepted' WHERE user_id = $1 AND friend_id = $2", [other, req.auth.userId]); notify(other, "friend", req.auth.username + " accepted your friend request", { dedupe: "fra:" + req.auth.userId }); }
        else await pool.query("DELETE FROM friendships WHERE user_id = $1 AND friend_id = $2", [other, req.auth.userId]);
        res.json({ success: true });
    } catch (error) { res.status(500).json({ success: false, message: "Could not update the request" }); }
});
app.delete("/api/friends/:userId", authenticate, async (req, res) => {
    try {
        if (!isUuid(req.params.userId)) return res.status(404).json({ success: false });
        await pool.query("DELETE FROM friendships WHERE (user_id = $1 AND friend_id = $2) OR (user_id = $2 AND friend_id = $1)", [req.auth.userId, req.params.userId]);
        res.json({ success: true });
    } catch (error) { res.status(500).json({ success: false, message: "Could not remove friend" }); }
});

// --- creator profile ---
app.get("/api/creators/:username", async (req, res) => {
    try {
        const u = await pool.query(`SELECT ${USER_FULL} FROM users u WHERE LOWER(u.username) = LOWER($1) AND (u.banned_until IS NULL OR u.banned_until < NOW())`, [String(req.params.username)]);
        if (!u.rows.length) return res.status(404).json({ success: false, message: "Player not found" });
        const l = await pool.query(`SELECT ${LEVEL_SUMMARY_COLUMNS} FROM levels WHERE author_id = $1 ORDER BY featured DESC, created_at DESC LIMIT 100`, [u.rows[0].id]);
        res.json({ success: true, user: publicUser(u.rows[0], false), levels: l.rows.map(r => publicLevel(r)) });
    } catch (error) { res.status(500).json({ success: false, message: "Could not load that creator" }); }
});

// ---------------------------------------------------------------------------
// levels
// ---------------------------------------------------------------------------
app.get("/api/levels", async (req, res) => {
    try {
        const search = String(req.query.search || "").trim().slice(0, 60);
        const tab = String(req.query.tab || "recent");
        const orders = {
            recent: "created_at DESC",
            trending: "plays DESC, created_at DESC",
            rated: "(CASE WHEN rating_count = 0 THEN 0 ELSE rating_total::numeric / rating_count END) DESC, rating_count DESC, created_at DESC",
            featured: "rated_stars DESC, created_at DESC"
        };
        const order = orders[tab] || orders.recent;
        const where = [];
        const values = [];
        if (search) {
            values.push("%" + search.toLowerCase().replace(/[\\%_]/g, m => "\\" + m) + "%");
            where.push(`(LOWER(name) LIKE $${values.length} OR LOWER(author) LIKE $${values.length})`);
        }
        if (tab === "featured") where.push("featured = TRUE");
        const tag = String(req.query.tag || "").toLowerCase();
        if (ALLOWED_TAGS.includes(tag)) { values.push(tag); where.push(`meta->'tags' @> to_jsonb($${values.length}::text)`); }
        if (DIFFICULTIES.includes(String(req.query.difficulty || ""))) { values.push(req.query.difficulty); where.push(`difficulty = $${values.length}`); }
        const result = await pool.query(
            `SELECT ${LEVEL_SUMMARY_COLUMNS} FROM levels ${where.length ? "WHERE " + where.join(" AND ") : ""} ORDER BY ${order} LIMIT 100`,
            values
        );
        res.json(result.rows.map(r => publicLevel(r)));
    } catch (error) {
        console.error("Levels lookup error:", error);
        res.status(500).json({ success: false, message: "Could not load levels" });
    }
});

// Offline mode: a paged index (small rows + size estimates) so the game can work out what is new and how big a download would be.
app.get("/api/offline/index", rateLimit("offidx", 120, 60 * 60 * 1000), async (req, res) => {
    try {
        const after = isUuid(req.query.after) ? String(req.query.after) : null;
        const ratedOnly = String(req.query.scope || "rated") !== "all";
        const r = await pool.query(
            `SELECT l.id, l.name, l.author, l.difficulty, l.featured, l.rated_stars, l.list_position, l.list_points, l.meta,
                    CASE WHEN jsonb_typeof(l.level_data) = 'array' THEN jsonb_array_length(l.level_data) ELSE 0 END AS tile_count,
                    (l.audio IS NOT NULL) AS has_audio,
                    COALESCE(octet_length(l.audio) * 3 / 4, 0) + COALESCE((SELECT s.size FROM songs s WHERE l.meta->>'songId' ~ '^[0-9]+$' AND s.id = (l.meta->>'songId')::bigint), 0) AS audio_bytes,
                    octet_length(l.level_data::text) + octet_length(l.effects::text) + COALESCE(octet_length(l.decor::text), 0) AS data_bytes,
                    COALESCE((SELECT SUM(v.size) FROM level_videos v WHERE v.complete AND l.decor IS NOT NULL
                              AND v.sha IN (SELECT jsonb_array_elements_text(jsonb_path_query_array(l.decor, '$.objects[*] ? (@.kind == "video").vid')))), 0) AS video_bytes,
                    (extract(epoch FROM l.updated_at) * 1000)::bigint AS ver
             FROM levels l WHERE ($1::uuid IS NULL OR l.id > $1::uuid) AND ($2::boolean = FALSE OR l.featured OR l.list_position IS NOT NULL) ORDER BY l.id LIMIT 200`, [after, ratedOnly]);
        res.json({ success: true, levels: r.rows.map(x => ({ id: x.id, name: x.name, author: x.author, difficulty: x.difficulty, stars: x.featured ? (x.rated_stars || 0) : 0, rated: !!x.featured, listPos: x.list_position || null, listPoints: x.list_position ? (x.list_points || Math.max(5, Math.ceil(appSettings.listMaxPoints * Math.pow(0.94, x.list_position - 1)))) : 0, tiles: Number(x.tile_count), songId: (x.meta && x.meta.songId) || null, hasAudio: !!x.has_audio, audioBytes: Number(x.audio_bytes), dataBytes: Number(x.data_bytes), videoBytes: Number(x.video_bytes), ver: Number(x.ver) })), next: r.rows.length === 200 ? r.rows[199].id : null });
    } catch (e) { console.error("offline index error:", e); res.status(500).json({ success: false, message: "Could not build the offline list" }); }
});

let levelColsNoAudio = null;
async function levelCols() {   // every column except the (big) song, so it is only loaded when it is really needed
    if (!levelColsNoAudio) levelColsNoAudio = (await pool.query("SELECT column_name FROM information_schema.columns WHERE table_name = 'levels' AND column_name <> 'audio' ORDER BY ordinal_position")).rows.map(r => '"' + r.column_name + '"').join(", ");
    return levelColsNoAudio;
}
app.get("/api/levels/:id", async (req, res) => {
    try {
        if (!isUuid(req.params.id)) return res.status(404).json({ success: false, message: "Level not found" });
        const result = await pool.query(`SELECT ${await levelCols()}, (audio IS NOT NULL) AS has_audio FROM levels WHERE id = $1`, [req.params.id]);
        if (!result.rows.length) return res.status(404).json({ success: false, message: "Level not found" });
        const full = publicLevel(result.rows[0], true);
        full.audio = null;
        if (req.query.lite) return res.json(full);   // callers that fetch the music separately skip the inline copy
        const a = (await pool.query("SELECT audio FROM levels WHERE id = $1", [req.params.id])).rows[0];
        const song = a && typeof a.audio === "string" && /^data:audio\/[a-z0-9.+-]+;base64,[A-Za-z0-9+\/=]*$/i.test(a.audio) ? a.audio : null;
        if (!song) return res.json(full);
        // write the song straight into the response (a data URL needs no JSON escaping): one copy in memory instead of four, and no gzip buffering
        res.set("Content-Type", "application/json; charset=utf-8"); res.set("Cache-Control", "no-cache, no-transform");
        const head = JSON.stringify(full);
        res.write(head.slice(0, -1) + ',"audio":"'); res.write(song); res.end('"}');
    } catch (error) {
        console.error("Level fetch error:", error);
        res.status(500).json({ success: false, message: "Could not load level" });
    }
});

app.get("/api/my/levels", authenticate, async (req, res) => {
    try {
        const result = await pool.query(`SELECT ${LEVEL_SUMMARY_COLUMNS} FROM levels WHERE author_id = $1 ORDER BY created_at DESC LIMIT 200`, [req.auth.userId]);
        res.json(result.rows.map(r => publicLevel(r)));
    } catch (error) {
        console.error("My levels error:", error);
        res.status(500).json({ success: false, message: "Could not load your published levels" });
    }
});

// Publishing requires an account.
// the person who verified a level beat it: that counts as a completion (stars / extreme points) and a 100% record on its leaderboard
async function grantVerification(levelId, userId, score) {
    try {
        if (!isUuid(String(levelId)) || !isUuid(String(userId))) return;
        const l = (await pool.query("SELECT jsonb_array_length(level_data) AS n FROM levels WHERE id = $1", [levelId])).rows[0];
        if (!l) return;
        const sc = Math.max(0, Math.min(Number(l.n) * 30 + 1000, Math.floor(Number(score) || Number(l.n) * 10)));
        await pool.query("INSERT INTO level_completions (user_id, level_id, best_score) VALUES ($1,$2,$3) ON CONFLICT (user_id, level_id) DO NOTHING", [userId, levelId, sc]);
        await pool.query(`INSERT INTO level_records (user_id, level_id, best_pct, best_score, completed) VALUES ($1,$2,100,$3,TRUE)
            ON CONFLICT (user_id, level_id) DO UPDATE SET best_pct = 100, completed = TRUE, best_score = GREATEST(level_records.best_score, EXCLUDED.best_score), updated_at = NOW()`, [userId, levelId, sc]);
    } catch (e) { console.error("grantVerification", e.message); }
}
app.post("/api/levels", authenticate, rateLimit("publish", 20, 60 * 60 * 1000), async (req, res) => {
    try {
        if (await isMuted(req.auth.userId)) return res.status(403).json({ success: false, message: "You are muted and can't publish right now." });
        const clean = sanitizeLevel(req.body);
        if (clean.error) return res.status(400).json({ success: false, message: clean.error });
        const result = await pool.query(
            `INSERT INTO levels (name, author_id, author, icon, level_data, effects, lives, fps, audio_offset, disable_holds, difficulty, meta)
             VALUES ($1,$2,$3,$4,$5::jsonb,$6::jsonb,$7,$8,$9,$10,$11,$12::jsonb) RETURNING *`,
            [clean.name, req.auth.userId, req.auth.username, clean.icon, JSON.stringify(clean.notes), JSON.stringify(clean.effects),
             clean.lives, clean.fps, clean.audioOffset, clean.disableHolds, clean.difficulty, JSON.stringify(clean.meta)]
        );
        await setLevelAudio(result.rows[0].id, clean.audio, clean.decor);
        await grantVerification(result.rows[0].id, req.auth.userId, req.body && req.body.verifyScore);
        logActivity(req.auth.userId, req.auth.username, "publish", result.rows[0].id, clean.name, {}, "pub:" + result.rows[0].id);
        res.status(201).json({ success: true, level: publicLevel(result.rows[0]) });
    } catch (error) {
        console.error("Level publish error:", error);
        res.status(500).json({ success: false, message: "Could not publish level" });
    }
});

app.post("/api/levels/:id/play", rateLimit("play", 120, 60 * 1000), async (req, res) => {
    try {
        if (!isUuid(req.params.id)) return res.status(404).json({ success: false, message: "Level not found" });
        const result = await pool.query("UPDATE levels SET plays = plays + 1 WHERE id = $1 RETURNING plays", [req.params.id]);
        if (!result.rows.length) return res.status(404).json({ success: false, message: "Level not found" });
        res.json({ success: true, plays: result.rows[0].plays });
    } catch (error) {
        res.status(500).json({ success: false, message: "Could not register play" });
    }
});

// Any logged-in player can rate (one rating each; re-rating replaces it).
// A 5-star rating from someone other than the author drops a notification in the admin panel.
app.post("/api/levels/:id/rate", authenticate, async (req, res) => {
    const client = await pool.connect();
    try {
        if (!isUuid(req.params.id)) return res.status(404).json({ success: false, message: "Level not found" });
        const stars = clampInt(req.body.stars, 1, 5, 0);
        if (!stars) return res.status(400).json({ success: false, message: "Pick 1 to 5 stars" });
        await client.query("BEGIN");
        const level = await client.query("SELECT id, name, author, author_id, featured FROM levels WHERE id = $1 FOR UPDATE", [req.params.id]);
        if (!level.rows.length) { await client.query("ROLLBACK"); return res.status(404).json({ success: false, message: "Level not found" }); }
        const prev = await client.query("SELECT stars FROM level_ratings WHERE level_id = $1 AND user_id = $2", [req.params.id, req.auth.userId]);
        await client.query(
            `INSERT INTO level_ratings (level_id, user_id, stars) VALUES ($1,$2,$3)
             ON CONFLICT (level_id, user_id) DO UPDATE SET stars = EXCLUDED.stars`,
            [req.params.id, req.auth.userId, stars]
        );
        const result = prev.rows.length
            ? await client.query("UPDATE levels SET rating_total = rating_total + $2 WHERE id = $1 RETURNING rating_total, rating_count", [req.params.id, stars - prev.rows[0].stars])
            : await client.query("UPDATE levels SET rating_total = rating_total + $2, rating_count = rating_count + 1 WHERE id = $1 RETURNING rating_total, rating_count", [req.params.id, stars]);
        const lv = level.rows[0];
        if (stars === 5 && lv.author_id !== req.auth.userId && !lv.featured) {
            await client.query(
                `INSERT INTO admin_notifications (type, level_id, user_id, message) VALUES ('five_star', $1, $2, $3)
                 ON CONFLICT (type, level_id, user_id) DO UPDATE SET read = FALSE, created_at = NOW()`,
                [req.params.id, req.auth.userId, req.auth.username + " gave \"" + lv.name + "\" by " + lv.author + " 5 stars"]
            );
        }
        await client.query("COMMIT");
        if (lv.author_id !== req.auth.userId) notify(lv.author_id, "rate", req.auth.username + " rated your level \"" + lv.name + "\" " + stars + " star" + (stars === 1 ? "" : "s"), { levelId: req.params.id, dedupe: "rate:" + req.params.id + ":" + req.auth.userId });
        const row = result.rows[0];
        res.json({ success: true, ratingAverage: row.rating_count ? row.rating_total / row.rating_count : 0, ratingCount: row.rating_count });
    } catch (error) {
        await client.query("ROLLBACK").catch(() => {});
        console.error("Rate error:", error);
        res.status(500).json({ success: false, message: "Could not rate level" });
    } finally {
        client.release();
    }
});

app.delete("/api/levels/:id", authenticate, async (req, res) => {
    try {
        if (!isUuid(req.params.id)) return res.status(404).json({ success: false, message: "Level not found" });
        const result = await pool.query("DELETE FROM levels WHERE id = $1 AND author_id = $2 RETURNING id", [req.params.id, req.auth.userId]);
        if (!result.rows.length) return res.status(404).json({ success: false, message: "Level not found or you do not own it" });
        res.json({ success: true });
    } catch (error) {
        console.error("Level delete error:", error);
        res.status(500).json({ success: false, message: "Could not delete level" });
    }
});

// Keep the last 10 versions of a level so the author can roll back.
async function snapshotLevel(levelId, authorId) {
    const r = await pool.query("SELECT name, icon, level_data, effects, lives, fps, audio_offset, disable_holds, difficulty, meta FROM levels WHERE id = $1 AND author_id IS NOT DISTINCT FROM $2", [levelId, authorId]);
    if (!r.rows.length) return;
    await pool.query("INSERT INTO level_versions (level_id, snapshot) VALUES ($1, $2::jsonb)", [levelId, JSON.stringify(r.rows[0])]);
    await pool.query("DELETE FROM level_versions WHERE level_id = $1 AND id NOT IN (SELECT id FROM level_versions WHERE level_id = $1 ORDER BY saved_at DESC LIMIT 10)", [levelId]);
}
app.get("/api/levels/:id/versions", authenticate, async (req, res) => {
    try {
        if (!isUuid(req.params.id)) return res.status(404).json({ success: false });
        const own = await pool.query("SELECT 1 FROM levels WHERE id = $1 AND author_id = $2", [req.params.id, req.auth.userId]);
        if (!own.rows.length) return res.status(404).json({ success: false, message: "Level not found or you do not own it" });
        const r = await pool.query("SELECT id, saved_at, snapshot->>'name' AS name, jsonb_array_length(snapshot->'level_data') AS tiles FROM level_versions WHERE level_id = $1 ORDER BY saved_at DESC", [req.params.id]);
        res.json({ success: true, versions: r.rows.map(v => ({ id: Number(v.id), savedAt: v.saved_at, name: v.name, tiles: v.tiles })) });
    } catch (error) { res.status(500).json({ success: false, message: "Could not load versions" }); }
});
app.post("/api/levels/:id/rollback", authenticate, async (req, res) => {
    try {
        if (!isUuid(req.params.id)) return res.status(404).json({ success: false });
        const v = await pool.query("SELECT v.snapshot FROM level_versions v JOIN levels l ON l.id = v.level_id WHERE v.id = $1 AND v.level_id = $2 AND l.author_id = $3", [clampInt(req.body.versionId, 1, 9e15, 0), req.params.id, req.auth.userId]);
        if (!v.rows.length) return res.status(404).json({ success: false, message: "Version not found" });
        await snapshotLevel(req.params.id, req.auth.userId);
        const x = v.rows[0].snapshot;
        await pool.query(`UPDATE levels SET name=$2, icon=$3, level_data=$4::jsonb, effects=$5::jsonb, lives=$6, fps=$7, audio_offset=$8, disable_holds=$9, difficulty=$10, meta=$11::jsonb, updated_at=NOW() WHERE id=$1`,
            [req.params.id, x.name, x.icon, JSON.stringify(x.level_data), JSON.stringify(x.effects), x.lives, x.fps, x.audio_offset, x.disable_holds, x.difficulty, JSON.stringify(x.meta || {})]);
        res.json({ success: true });
    } catch (error) { console.error(error); res.status(500).json({ success: false, message: "Could not roll back" }); }
});

// Update one of YOUR published levels in place (ratings, plays, rated status and completions are kept).
// Rated levels also ping the admin so they can re-check the change.
// a "nerf-only" update: every tile is unchanged from the published version (tiles may only be removed) and the
// gameplay effects (speed/hitbox/lane flip) are identical. Music and decoration may change freely.
function isNerfOnly(oldNotes, oldEffects, newNotes, newEffects) {
    const key = n => [n.lane, n.time, n.isHold ? 1 : 0, n.isHold ? (n.holdDuration || 0) : 0, n.taps > 1 ? n.taps : 1].concat(n.fake ? [n.fake] : []).concat(n.isHold && n.maxHold ? ["m"] : []).join("|");
    const gpRandom = x => x && x.type === "random" && (Number(x.gp) === 1 || x.mode === "shuffle") && x.mode !== "reset";
    if ((newEffects || []).some(gpRandom)) return false;   // removing a tile renumbers tiles, changing a gameplay randomizer's result
    const have = new Set((oldNotes || []).map(key));
    if (!(newNotes || []).every(n => have.has(key(n)))) return false;
    const fx = e => JSON.stringify((e || []).filter(x => x && (["speed", "hitbox", "laneflip", "tilefreeze"].includes(x.type) || (x.type === "random" && (Number(x.gp) === 1 || x.mode === "shuffle") && x.mode !== "reset"))));
    return fx(oldEffects) === fx(newEffects);
}
app.put("/api/levels/:id", authenticate, rateLimit("publish", 40, 60 * 60 * 1000), async (req, res) => {
    try {
        if (!isUuid(req.params.id)) return res.status(404).json({ success: false, message: "Level not found" });
        const clean = sanitizeLevel(req.body);
        if (clean.error) return res.status(400).json({ success: false, message: clean.error });
        // Owners edit their own levels; admins can edit ANY published level (official/Thanksgiving ones included) and it updates for everyone.
        const prevRow = (await pool.query("SELECT author_id, name, meta FROM levels WHERE id = $1", [req.params.id])).rows[0];
        if (!prevRow) return res.status(404).json({ success: false, message: "Level not found" });
        const byAdmin = prevRow.author_id !== req.auth.userId;
        if (byAdmin && !(await checkAdmin(req.auth.userId))) return res.status(404).json({ success: false, message: "Level not found or you do not own it" });
        const keepTags = ((prevRow.meta || {}).tags || []).filter(t => t === "thanksgiving");   // the feast tag can't be typed in by creators, but it must survive an edit
        if (keepTags.length) clean.meta.tags = [...new Set([...(clean.meta.tags || []), ...keepTags])];
        if (byAdmin) clean.meta.thumb = clean.meta.thumb || ((prevRow.meta || {}).thumb) || undefined;
        if (req.body && req.body.nerfOnly) {
            const prev = (await pool.query("SELECT level_data, effects FROM levels WHERE id=$1 AND author_id=$2", [req.params.id, req.auth.userId])).rows[0];
            if (prev && !isNerfOnly(prev.level_data, prev.effects, clean.notes, clean.effects)) {
                return res.status(400).json({ success: false, message: "That update changes more than removing tiles or music, so it has to be beaten again." });
            }
        }
        await snapshotLevel(req.params.id, prevRow.author_id);
        const result = await pool.query(
            `UPDATE levels SET name=$3, icon=$4, level_data=$5::jsonb, effects=$6::jsonb, lives=$7, fps=$8, audio_offset=$9,
                disable_holds=$10, difficulty=$11, meta=$12::jsonb, updated_at=NOW()
             WHERE id=$1 AND author_id IS NOT DISTINCT FROM $2 RETURNING *`,
            [req.params.id, prevRow.author_id, clean.name, clean.icon, JSON.stringify(clean.notes), JSON.stringify(clean.effects),
             clean.lives, clean.fps, clean.audioOffset, clean.disableHolds, clean.difficulty, JSON.stringify(clean.meta)]
        );
        if (!result.rows.length) return res.status(404).json({ success: false, message: "Level not found or you do not own it" });
        const row = result.rows[0];
        await setLevelAudio(row.id, clean.audio, clean.decor);
        if (byAdmin) adminLog(req.auth.username, "level-content-edit", row.name, "edited in the editor");
        if (!byAdmin && (row.featured || row.list_position)) {
            await pool.query(
                `INSERT INTO admin_notifications (type, level_id, user_id, message) VALUES ('level_updated', $1, $2, $3)
                 ON CONFLICT (type, level_id, user_id) DO UPDATE SET read = FALSE, created_at = NOW(), message = EXCLUDED.message`,
                [row.id, req.auth.userId, req.auth.username + " updated the rated level \"" + row.name + "\""]
            );
        }
        res.json({ success: true, level: publicLevel(row) });
    } catch (error) {
        console.error("Level update error:", error);
        res.status(500).json({ success: false, message: "Could not update level" });
    }
});

// ---------------------------------------------------------------------------
// shared drafts: edit a level together; a set verifier has to beat it before it can be published
// ---------------------------------------------------------------------------
function draftRole(d, userId) {
    if (d.owner_id === userId) return "owner";
    if (d.verifier_id === userId) return "verifier";
    if ((d.collaborators || []).includes(userId)) return "editor";
    return null;
}
async function draftSummary(d, userId) {
    const ids = [...(d.collaborators || []), d.verifier_id].filter(Boolean);
    const names = ids.length ? (await pool.query("SELECT id, username FROM users WHERE id = ANY($1::uuid[])", [ids])).rows : [];
    const nameOf = id => (names.find(n => n.id === id) || {}).username || "?";
    return { id: d.id, name: d.name, owner: d.owner, role: draftRole(d, userId), verified: d.verified, verifiedBy: d.verified_by, rev: d.rev, updatedAt: d.updated_at,
        tileCount: Array.isArray(d.data && d.data.data) ? d.data.data.length : 0, published: !!d.level_id,
        collaborators: (d.collaborators || []).map(nameOf), verifier: d.verifier_id ? nameOf(d.verifier_id) : null };
}
app.get("/api/drafts", authenticate, async (req, res) => {
    try {
        const me = req.auth.userId;
        const r = await pool.query("SELECT * FROM drafts WHERE owner_id = $1 OR verifier_id = $1 OR collaborators ? $2 ORDER BY updated_at DESC LIMIT 50", [me, me]);
        res.json({ success: true, drafts: await Promise.all(r.rows.map(d => draftSummary(d, me))) });
    } catch (error) { console.error(error); res.status(500).json({ success: false, message: "Could not load shared levels" }); }
});
app.post("/api/drafts", authenticate, rateLimit("draft", 60, 60 * 60 * 1000), async (req, res) => {
    try {
        const clean = sanitizeLevel(req.body);
        if (clean.error) return res.status(400).json({ success: false, message: clean.error });
        const r = await pool.query("INSERT INTO drafts (owner_id, owner, name, data) VALUES ($1,$2,$3,$4::jsonb) RETURNING *", [req.auth.userId, req.auth.username, clean.name, JSON.stringify(req.body)]);
        res.status(201).json({ success: true, draft: await draftSummary(r.rows[0], req.auth.userId) });
    } catch (error) { console.error(error); res.status(500).json({ success: false, message: "Could not share the level" }); }
});
async function loadDraft(req, res, roles) {
    if (!isUuid(req.params.id)) { res.status(404).json({ success: false, message: "Shared level not found" }); return null; }
    const r = await pool.query("SELECT * FROM drafts WHERE id = $1", [req.params.id]);
    const d = r.rows[0];
    const role = d && draftRole(d, req.auth.userId);
    if (!d || !role || (roles && !roles.includes(role))) { res.status(d && role ? 403 : 404).json({ success: false, message: d && role ? "You can't do that on this level." : "Shared level not found" }); return null; }
    d._role = role;
    return d;
}
app.get("/api/drafts/:id", authenticate, async (req, res) => {
    try { const d = await loadDraft(req, res); if (!d) return; res.json({ success: true, draft: await draftSummary(d, req.auth.userId), level: d.data }); }
    catch (error) { res.status(500).json({ success: false, message: "Could not open the shared level" }); }
});
app.put("/api/drafts/:id", authenticate, async (req, res) => {
    try {
        const d = await loadDraft(req, res, ["owner", "editor"]); if (!d) return;
        const clean = sanitizeLevel(req.body.level);
        if (clean.error) return res.status(400).json({ success: false, message: clean.error });
        if (Number(req.body.rev) !== d.rev) return res.status(409).json({ success: false, conflict: true, message: "Someone else saved a newer version. Reload it (your copy is still in My Levels)." });
        const r = await pool.query("UPDATE drafts SET data = $2::jsonb, name = $3, rev = rev + 1, verified = FALSE, verified_by = NULL, updated_at = NOW() WHERE id = $1 RETURNING *", [d.id, JSON.stringify(req.body.level), clean.name]);
        res.json({ success: true, draft: await draftSummary(r.rows[0], req.auth.userId) });
    } catch (error) { console.error(error); res.status(500).json({ success: false, message: "Could not save the shared level" }); }
});
app.post("/api/drafts/:id/share", authenticate, async (req, res) => {
    try {
        const d = await loadDraft(req, res, ["owner"]); if (!d) return;
        const t = await pool.query("SELECT id FROM users WHERE LOWER(username) = LOWER($1)", [String(req.body.username || "").trim()]);
        if (!t.rows.length) return res.status(404).json({ success: false, message: "No player with that name." });
        const other = t.rows[0].id;
        if (other === d.owner_id) return res.status(400).json({ success: false, message: "That's you." });
        const role = String(req.body.role || "editor");
        let collabs = (d.collaborators || []).filter(x => x !== other), verifier = d.verifier_id === other ? null : d.verifier_id;
        if (role === "editor") collabs.push(other);
        else if (role === "verifier") verifier = other;
        else if (role !== "remove") return res.status(400).json({ success: false, message: "Unknown role." });
        await pool.query("UPDATE drafts SET collaborators = $2::jsonb, verifier_id = $3, verified = CASE WHEN $3::uuid IS DISTINCT FROM verifier_id THEN FALSE ELSE verified END WHERE id = $1", [d.id, JSON.stringify(collabs), verifier]);
        res.json({ success: true });
    } catch (error) { console.error(error); res.status(500).json({ success: false, message: "Could not update sharing" }); }
});
// The verifier (or the owner, when no verifier is set) reports a completed verification run of revision `rev`.
app.post("/api/drafts/:id/verified", authenticate, async (req, res) => {
    try {
        const d = await loadDraft(req, res); if (!d) return;
        const allowed = d.verifier_id ? d._role === "verifier" : d._role === "owner";
        if (!allowed) return res.status(403).json({ success: false, message: d.verifier_id ? "Only the assigned verifier can verify this level." : "Only the owner can verify this level." });
        if (Number(req.body.rev) !== d.rev) return res.status(409).json({ success: false, message: "The level changed while you were verifying. Reload it and verify again." });
        await pool.query("UPDATE drafts SET verified = TRUE, verified_by = $2 WHERE id = $1", [d.id, req.auth.username]);
        res.json({ success: true });
    } catch (error) { res.status(500).json({ success: false, message: "Could not record the verification" }); }
});
app.post("/api/drafts/:id/publish", authenticate, async (req, res) => {
    try {
        const d = await loadDraft(req, res, ["owner"]); if (!d) return;
        if (!d.verified) return res.status(400).json({ success: false, message: d.verifier_id ? "Your verifier hasn't verified the latest version yet." : "Verify the level first." });
        const clean = sanitizeLevel(d.data);
        if (clean.error) return res.status(400).json({ success: false, message: clean.error });
        let row;
        if (d.level_id) {
            await snapshotLevel(d.level_id, d.owner_id);
            row = (await pool.query(`UPDATE levels SET name=$3, icon=$4, level_data=$5::jsonb, effects=$6::jsonb, lives=$7, fps=$8, audio_offset=$9, disable_holds=$10, difficulty=$11, meta=$12::jsonb, updated_at=NOW() WHERE id=$1 AND author_id=$2 RETURNING *`,
                [d.level_id, d.owner_id, clean.name, clean.icon, JSON.stringify(clean.notes), JSON.stringify(clean.effects), clean.lives, clean.fps, clean.audioOffset, clean.disableHolds, clean.difficulty, JSON.stringify(clean.meta)])).rows[0];
        }
        if (!row) {
            row = (await pool.query(`INSERT INTO levels (name, author_id, author, icon, level_data, effects, lives, fps, audio_offset, disable_holds, difficulty, meta) VALUES ($1,$2,$3,$4,$5::jsonb,$6::jsonb,$7,$8,$9,$10,$11,$12::jsonb) RETURNING *`,
                [clean.name, d.owner_id, d.owner, clean.icon, JSON.stringify(clean.notes), JSON.stringify(clean.effects), clean.lives, clean.fps, clean.audioOffset, clean.disableHolds, clean.difficulty, JSON.stringify(clean.meta)])).rows[0];
            await pool.query("UPDATE drafts SET level_id = $2 WHERE id = $1", [d.id, row.id]);
        }
        await setLevelAudio(row.id, clean.audio, clean.decor);
        await grantVerification(row.id, d.verifier_id || d.owner_id, 0);
        res.json({ success: true, level: publicLevel(row) });
    } catch (error) { console.error(error); res.status(500).json({ success: false, message: "Could not publish" }); }
});
app.delete("/api/drafts/:id", authenticate, async (req, res) => {
    try { const d = await loadDraft(req, res, ["owner"]); if (!d) return; await pool.query("DELETE FROM drafts WHERE id = $1", [d.id]); res.json({ success: true }); }
    catch (error) { res.status(500).json({ success: false, message: "Could not delete" }); }
});


app.get("/api/songs/:id/audio", async (req, res) => {
    try {
        const id = Number(req.params.id);
        if (!Number.isInteger(id)) return res.status(404).end();
        const r = await pool.query("SELECT data FROM songs WHERE id = $1", [id]);
        if (!r.rows.length) return res.status(404).end();
        const m = /^data:([a-z0-9\/+.-]+);base64,([\s\S]*)$/i.exec(r.rows[0].data);
        if (!m) return res.status(404).end();
        const buf = Buffer.from(m[2], "base64");
        res.set({ "Content-Type": m[1], "Accept-Ranges": "bytes", "Cache-Control": "public, max-age=86400", "Access-Control-Allow-Origin": "*" });
        const rng = /bytes=(\d*)-(\d*)/.exec(req.headers.range || "");
        if (rng) {
            const start = rng[1] ? parseInt(rng[1], 10) : 0, end = rng[2] ? Math.min(parseInt(rng[2], 10), buf.length - 1) : buf.length - 1;
            if (start > end || start >= buf.length) return res.status(416).set("Content-Range", "bytes */" + buf.length).end();
            res.status(206).set({ "Content-Range": `bytes ${start}-${end}/${buf.length}`, "Content-Length": end - start + 1 });
            return res.end(buf.subarray(start, end + 1));
        }
        res.set("Content-Length", buf.length);
        res.end(buf);
    } catch (e) { console.error(e); res.status(500).end(); }
});
// ---------------------------------------------------------------------------
// announcements / update logs (admins post, everyone reads)
// ---------------------------------------------------------------------------
app.get("/api/news", async (req, res) => {
    try {
        const me = optionalUserId(req);
        const r = await pool.query(`SELECT n.id, n.title, n.body, n.image, n.author, n.created_at,
                (SELECT COUNT(*) FROM news_likes k WHERE k.news_id = n.id)::int AS likes,
                EXISTS (SELECT 1 FROM news_likes k WHERE k.news_id = n.id AND k.user_id = $1) AS liked,
                (SELECT COUNT(*) FROM news_comments c WHERE c.news_id = n.id)::int AS comments
            FROM news n ORDER BY n.created_at DESC LIMIT 40`, [me]);
        res.json({ success: true, news: r.rows.map(n => ({ id: Number(n.id), title: n.title, body: n.body, image: n.image, author: n.author, createdAt: n.created_at, likes: n.likes, liked: !!n.liked, comments: n.comments })) });
    } catch (e) { console.error(e); res.status(500).json({ success: false, message: "Could not load announcements" }); }
});
app.post("/api/news/:id/like", authenticate, rateLimit("nlike", 200, 60 * 60 * 1000), async (req, res) => {
    try {
        const id = clampInt(req.params.id, 1, 9e15, 0);
        const ex = await pool.query("DELETE FROM news_likes WHERE news_id = $1 AND user_id = $2 RETURNING 1", [id, req.auth.userId]);
        let liked = false;
        if (!ex.rows.length) {
            const ins = await pool.query("INSERT INTO news_likes (news_id, user_id) SELECT id, $2 FROM news WHERE id = $1 ON CONFLICT DO NOTHING RETURNING 1", [id, req.auth.userId]);
            if (!ins.rows.length) return res.status(404).json({ success: false, message: "Post not found" });
            liked = true;
        }
        const n = await pool.query("SELECT COUNT(*)::int AS n FROM news_likes WHERE news_id = $1", [id]);
        res.json({ success: true, liked, likes: n.rows[0].n });
    } catch (e) { console.error(e); res.status(500).json({ success: false, message: "Could not like that" }); }
});
app.get("/api/news/:id/comments", async (req, res) => {
    try {
        const r = await pool.query(`SELECT c.id, c.user_id, c.username, c.text, c.created_at, c.parent_id, COALESCE(u.is_admin, FALSE) AS is_admin, u.username AS uname
            FROM news_comments c LEFT JOIN users u ON u.id = c.user_id WHERE c.news_id = $1 ORDER BY c.created_at ASC LIMIT 300`, [clampInt(req.params.id, 1, 9e15, 0)]);
        res.json({ success: true, comments: r.rows.map(c => ({ id: Number(c.id), userId: c.user_id, username: c.username, text: c.text, createdAt: c.created_at, parentId: c.parent_id ? Number(c.parent_id) : null, isAdmin: isAdminRow({ username: c.uname || c.username, is_admin: c.is_admin }) })) });
    } catch (e) { console.error(e); res.status(500).json({ success: false, message: "Could not load replies" }); }
});
app.post("/api/news/:id/comments", authenticate, rateLimit("ncomment", 40, 60 * 60 * 1000), async (req, res) => {
    try {
        if (!appSettings.commentsOpen) return res.status(403).json({ success: false, message: "Comments are turned off right now." });
        if (await isMuted(req.auth.userId)) return res.status(403).json({ success: false, message: "You are muted." });
        const text = String(req.body.text || "").trim().slice(0, 300);
        if (!text) return res.status(400).json({ success: false, message: "Write something first." });
        const nid = clampInt(req.params.id, 1, 9e15, 0);
        let parent = null;
        if (req.body.parentId) {
            const p = await pool.query("SELECT id, parent_id FROM news_comments WHERE id = $1 AND news_id = $2", [clampInt(req.body.parentId, 1, 9e15, 0), nid]);
            if (!p.rows.length) return res.status(404).json({ success: false, message: "That reply is gone." });
            parent = p.rows[0].parent_id || p.rows[0].id;
        }
        const r = await pool.query("INSERT INTO news_comments (news_id, user_id, username, text, parent_id) SELECT id, $2, $3, $4, $5 FROM news WHERE id = $1 RETURNING id", [nid, req.auth.userId, req.auth.username, text, parent]);
        if (!r.rows.length) return res.status(404).json({ success: false, message: "Post not found" });
        if (parent) pool.query("SELECT user_id FROM news_comments WHERE id = $1", [parent]).then(q => { const o = q.rows[0]; if (o && o.user_id !== req.auth.userId) notify(o.user_id, "reply", req.auth.username + " replied to your comment on an announcement", { dedupe: "nreply:" + r.rows[0].id }); }).catch(() => {});
        res.json({ success: true, id: Number(r.rows[0].id) });
    } catch (e) { console.error(e); res.status(500).json({ success: false, message: "Could not post" }); }
});
app.delete("/api/news/comments/:id", authenticate, async (req, res) => {
    try {
        const admin = await checkAdmin(req.auth.userId), id = clampInt(req.params.id, 1, 9e15, 0);
        const r = await pool.query("DELETE FROM news_comments WHERE id = $1 AND ($2 OR user_id = $3) RETURNING id", [id, admin, req.auth.userId]);
        if (!r.rows.length) return res.status(404).json({ success: false, message: "Not found" });
        await pool.query("DELETE FROM news_comments WHERE parent_id = $1", [id]);
        res.json({ success: true });
    } catch (e) { console.error(e); res.status(500).json({ success: false, message: "Could not delete" }); }
});
function cleanNews(b) {
    const title = String(b.title || "").trim().slice(0, 120), body = String(b.body || "").slice(0, 5000);
    const image = typeof b.image === "string" && /^data:image\/(png|jpeg|webp|gif);base64,/.test(b.image) && b.image.length <= 1500000 ? b.image : null;
    return { title, body, image };
}
app.post("/api/admin/news", requireAdmin, async (req, res) => {
    try {
        const n = cleanNews(req.body);
        if (!n.title) return res.status(400).json({ success: false, message: "Add a title." });
        const r = await pool.query("INSERT INTO news (title, body, image, author) VALUES ($1,$2,$3,$4) RETURNING id", [n.title, n.body, n.image, req.auth.username]);
        adminLog(req.auth.username, "news_post", n.title, "");
        io.emit("news_posted", { id: Number(r.rows[0].id), title: n.title });
        res.status(201).json({ success: true, id: Number(r.rows[0].id) });
    } catch (e) { console.error(e); res.status(500).json({ success: false, message: "Could not post" }); }
});
app.put("/api/admin/news/:id", requireAdmin, async (req, res) => {
    try {
        const n = cleanNews(req.body);
        if (!n.title) return res.status(400).json({ success: false, message: "Add a title." });
        const id = Number(req.params.id) || 0;
        if (req.body.keepImage === true) await pool.query("UPDATE news SET title=$2, body=$3 WHERE id=$1", [id, n.title, n.body]);
        else await pool.query("UPDATE news SET title=$2, body=$3, image=$4 WHERE id=$1", [id, n.title, n.body, n.image]);
        res.json({ success: true });
    } catch (e) { res.status(500).json({ success: false, message: "Could not save" }); }
});
app.delete("/api/admin/news/:id", requireAdmin, async (req, res) => {
    try { await pool.query("DELETE FROM news WHERE id = $1", [Number(req.params.id) || 0]); res.json({ success: true }); }
    catch (e) { res.status(500).json({ success: false, message: "Could not delete" }); }
});

// ---------------------------------------------------------------------------
// cloud copies of "My Levels" so admins can find and publish unpublished levels
// ---------------------------------------------------------------------------
app.put("/api/sync/levels/:localId", authenticate, rateLimit("sync", 240, 60 * 60 * 1000), async (req, res) => {
    try {
        const localId = String(req.params.localId).slice(0, 60);
        const body = Object.assign({}, req.body, { audio: null });   // music stays on the player's device
        const clean = sanitizeLevel(body);
        if (clean.error) return res.json({ success: true, skipped: true });
        const pub = req.body.onlineId && isUuid(req.body.onlineId) ? req.body.onlineId : null;
        const sha = /^[0-9a-f]{64}$/.test(String(req.body.audioSha || "")) ? String(req.body.audioSha) : null;
        if (!sha) { delete body.audioSha; delete body.audioMime; }
        await pool.query(`INSERT INTO cloud_levels (owner_id, owner, local_id, name, data, tile_count, published_id, audio_sha, updated_at) VALUES ($1,$2,$3,$4,$5::jsonb,$6,$7,$8,NOW())
            ON CONFLICT (owner_id, local_id) DO UPDATE SET name = EXCLUDED.name, data = EXCLUDED.data, tile_count = EXCLUDED.tile_count, published_id = EXCLUDED.published_id, audio_sha = EXCLUDED.audio_sha, owner = EXCLUDED.owner, updated_at = NOW()`,
            [req.auth.userId, req.auth.username, localId, clean.name, JSON.stringify(body), clean.notes.length, pub, sha]);
        try {   // version history (changes within 2 minutes are merged into one version; newest 25 are kept)
            const json = JSON.stringify(body);
            const last = (await pool.query("SELECT id, (data = $3::jsonb) AS same, saved_at > NOW() - INTERVAL '2 minutes' AS fresh FROM cloud_level_versions WHERE owner_id = $1 AND local_id = $2 ORDER BY id DESC LIMIT 1", [req.auth.userId, localId, json])).rows[0];
            if (!last || !last.same) {
                if (last && last.fresh) await pool.query("UPDATE cloud_level_versions SET name = $2, data = $3::jsonb, tile_count = $4, owner = $5, audio_sha = $6, saved_at = NOW() WHERE id = $1", [last.id, clean.name, json, clean.notes.length, req.auth.username, sha]);
                else {
                    await pool.query("INSERT INTO cloud_level_versions (owner_id, owner, local_id, name, data, tile_count, audio_sha) VALUES ($1,$2,$3,$4,$5::jsonb,$6,$7)", [req.auth.userId, req.auth.username, localId, clean.name, json, clean.notes.length, sha]);
                    await pool.query("DELETE FROM cloud_level_versions WHERE owner_id = $1 AND local_id = $2 AND id NOT IN (SELECT id FROM cloud_level_versions WHERE owner_id = $1 AND local_id = $2 ORDER BY id DESC LIMIT 25)", [req.auth.userId, localId]);
                    await pool.query("DELETE FROM cloud_audio a WHERE a.owner_id = $1 AND NOT EXISTS (SELECT 1 FROM cloud_level_versions v WHERE v.audio_sha = a.sha) AND NOT EXISTS (SELECT 1 FROM cloud_levels c WHERE c.audio_sha = a.sha)", [req.auth.userId]);   // drop music no version uses any more
                }
            }
        } catch (e) { console.error("level version save failed", e.message); }
        const needAudio = !!sha && !(await pool.query("SELECT 1 FROM cloud_audio WHERE sha = $1", [sha])).rows.length;
        res.json({ success: true, needAudio });
    } catch (e) { console.error(e); res.status(500).json({ success: false }); }
});
// ---------------------------------------------------------------------------
// level videos: MP4 files (max 150 MB / 3 minutes) used by "video" decor objects. Stored in 2 MB pieces so no request is ever huge.
// ---------------------------------------------------------------------------
const VIDEO_CHUNK = 2 * 1024 * 1024, VIDEO_MAX = 40 * 1024 * 1024, VIDEO_QUOTA = 120 * 1024 * 1024;   // admins have no quota; admin "library" videos are free for everyone to use
const isSha = s => /^[0-9a-f]{64}$/.test(String(s || ""));
app.get("/api/videos/:sha/status", authenticate, async (req, res) => {
    try {
        if (!isSha(req.params.sha)) return res.status(400).json({ success: false });
        const r = await pool.query("SELECT complete, size, owner_id FROM level_videos WHERE sha = $1", [req.params.sha]);
        const v = r.rows[0];
        const have = v ? Number((await pool.query("SELECT COUNT(*)::int AS n FROM video_chunks WHERE sha = $1", [req.params.sha])).rows[0].n) : 0;
        res.json({ success: true, exists: !!v, complete: !!(v && v.complete), chunks: have, mine: !!(v && v.owner_id === req.auth.userId) });
    } catch (e) { console.error(e); res.status(500).json({ success: false }); }
});
app.put("/api/videos/:sha/:idx", authenticate, rateLimit("videochunk", 400, 60 * 60 * 1000), express.raw({ type: () => true, limit: "3mb" }), async (req, res) => {
    try {
        const sha = String(req.params.sha), idx = Number(req.params.idx);
        if (!isSha(sha) || !Number.isInteger(idx) || idx < 0 || idx > Math.ceil(VIDEO_MAX / VIDEO_CHUNK) || !Buffer.isBuffer(req.body) || !req.body.length || req.body.length > VIDEO_CHUNK) return res.status(400).json({ success: false, message: "Bad video piece" });
        if (await isMuted(req.auth.userId)) return res.status(403).json({ success: false, message: "You can't upload right now." });
        let v = (await pool.query("SELECT owner_id, complete FROM level_videos WHERE sha = $1", [sha])).rows[0];
        if (v && v.complete) return res.json({ success: true, done: true });
        if (v && v.owner_id !== req.auth.userId) return res.status(409).json({ success: false, message: "Someone else is uploading this file" });
        if (!v) {
            const used = Number((await pool.query("SELECT COALESCE(SUM(size),0) AS n FROM level_videos WHERE owner_id = $1", [req.auth.userId])).rows[0].n);
            const pending = Number((await pool.query("SELECT COALESCE(SUM(octet_length(c.data)),0) AS n FROM video_chunks c JOIN level_videos v ON v.sha = c.sha WHERE v.owner_id = $1 AND NOT v.complete", [req.auth.userId])).rows[0].n);
            if (used + pending > VIDEO_QUOTA && !(await checkAdmin(req.auth.userId))) return res.status(413).json({ success: false, message: "Video storage limit reached for this account (120 MB)." });
            await pool.query("INSERT INTO level_videos (sha, owner_id) VALUES ($1,$2) ON CONFLICT DO NOTHING", [sha, req.auth.userId]);
        }
        await pool.query("INSERT INTO video_chunks (sha, idx, data) VALUES ($1,$2,$3) ON CONFLICT (sha, idx) DO UPDATE SET data = EXCLUDED.data", [sha, idx, req.body]);
        res.json({ success: true });
    } catch (e) { console.error(e); res.status(500).json({ success: false }); }
});
app.post("/api/videos/:sha/finish", authenticate, async (req, res) => {
    const sha = String(req.params.sha);
    try {
        if (!isSha(sha)) return res.status(400).json({ success: false });
        const v = (await pool.query("SELECT owner_id, complete FROM level_videos WHERE sha = $1", [sha])).rows[0];
        const isAdm = await checkAdmin(req.auth.userId);
        if (!v || (v.owner_id !== req.auth.userId && !isAdm)) return res.status(404).json({ success: false, message: "Upload not found" });
        if (v.complete) return res.json({ success: true });
        const b = req.body || {};
        const dur = Number(b.dur), w = Math.round(Number(b.w)) || 0, h = Math.round(Number(b.h)) || 0;
        const mime = /^video\/[a-z0-9.+-]{1,40}$/i.test(String(b.mime || "")) ? String(b.mime).toLowerCase() : "video/mp4";
        const ids = (await pool.query("SELECT idx, octet_length(data) AS n FROM video_chunks WHERE sha = $1 ORDER BY idx", [sha])).rows;
        const size = ids.reduce((a, r) => a + Number(r.n), 0);
        if (!ids.length || ids.some((r, i) => r.idx !== i) || ids.slice(0, -1).some(r => Number(r.n) !== VIDEO_CHUNK)) throw new Error("The upload has missing pieces - try again.");
        if (size > VIDEO_MAX) throw new Error("Videos can be at most 40 MB.");
        const hash = crypto.createHash("sha256");
        for (const r of ids) hash.update((await pool.query("SELECT data FROM video_chunks WHERE sha = $1 AND idx = $2", [sha, r.idx])).rows[0].data);
        if (hash.digest("hex") !== sha) throw new Error("The upload was damaged - try again.");
        const library = false;
        await pool.query("UPDATE level_videos SET complete = TRUE, size = $2, dur = $3, w = $4, h = $5, mime = $6, library = $7, name = $8 WHERE sha = $1",
            [sha, size, Number.isFinite(dur) && dur > 0 ? dur : 0, w, h, mime, library, String(b.name || "").slice(0, 60)]);
        res.json({ success: true, size });
    } catch (e) {
        const known = /^(Videos|The upload)/.test(e.message || "");
        if (known) { await pool.query("DELETE FROM level_videos WHERE sha = $1 AND NOT complete", [sha]).catch(() => {}); }
        else console.error(e);
        res.status(known ? 400 : 500).json({ success: false, message: known ? e.message : "Could not finish the upload" });
    }
});
app.delete("/api/videos/:sha", requireAdmin, async (req, res) => {
    try {
        if (!isSha(req.params.sha)) return res.status(400).json({ success: false });
        await pool.query("DELETE FROM level_videos WHERE sha = $1", [req.params.sha]);
        adminLog(req.auth.username, "video_delete", req.params.sha.slice(0, 12), "");
        res.json({ success: true });
    } catch (e) { console.error(e); res.status(500).json({ success: false }); }
});
// public (a <video> tag cannot send a login header); supports Range so the player can seek
// free hosting has a monthly bandwidth limit: videos may send at most VIDEO_DAILY_MB per day (set that variable on Render to change it)
const videoBudget = { day: "", bytes: 0 };
const VIDEO_DAILY_BYTES = (Number(process.env.VIDEO_DAILY_MB) || 100) * 1024 * 1024;
app.get("/api/videos/:sha", async (req, res) => {
    try {
        if (!isSha(req.params.sha)) return res.status(400).end();
        const v = (await pool.query("SELECT size, mime FROM level_videos WHERE sha = $1 AND complete", [req.params.sha])).rows[0];
        if (!v) return res.status(404).end();
        const total = Number(v.size);
        let start = 0, end = total - 1, status = 200;
        const m = /^bytes=(\d*)-(\d*)$/.exec(String(req.headers.range || ""));
        if (m && (m[1] || m[2])) {
            if (m[1] === "") { start = Math.max(0, total - Number(m[2])); }
            else { start = Number(m[1]); if (m[2]) end = Math.min(total - 1, Number(m[2])); }
            if (start >= total || start > end) return res.status(416).set("Content-Range", "bytes */" + total).end();
            end = Math.min(end, start + 8 * 1024 * 1024 - 1);
            status = 206;
        }
        const today = new Date().toISOString().slice(0, 10);
        if (videoBudget.day !== today) { videoBudget.day = today; videoBudget.bytes = 0; }
        if (videoBudget.bytes + (end - start + 1) > VIDEO_DAILY_BYTES) return res.status(503).set("Retry-After", "3600").end();
        videoBudget.bytes += end - start + 1;
        res.status(status).set({ "Content-Type": v.mime || "video/mp4", "Accept-Ranges": "bytes", "Content-Length": end - start + 1, "Cache-Control": "public, max-age=31536000, immutable" });
        if (status === 206) res.set("Content-Range", "bytes " + start + "-" + end + "/" + total);
        for (let i = Math.floor(start / VIDEO_CHUNK); i <= Math.floor(end / VIDEO_CHUNK); i++) {
            const from = Math.max(start, i * VIDEO_CHUNK) - i * VIDEO_CHUNK, to = Math.min(end, (i + 1) * VIDEO_CHUNK - 1) - i * VIDEO_CHUNK;
            const r = (await pool.query("SELECT substring(data from $2 for $3) AS d FROM video_chunks WHERE sha = $1 AND idx = $4", [req.params.sha, from + 1, to - from + 1, i])).rows[0];
            if (!r) break;
            if (!res.write(r.d)) await new Promise(ok => res.once("drain", ok));
            if (res.destroyed) return;
        }
        res.end();
    } catch (e) { console.error(e); if (!res.headersSent) res.status(500).end(); else res.end(); }
});
setInterval(() => { pool.query("DELETE FROM level_videos WHERE NOT complete AND created_at < NOW() - INTERVAL '2 hours'").catch(() => {}); }, 30 * 60 * 1000).unref();

app.put("/api/sync/audio/:sha", authenticate, rateLimit("syncaudio", 60, 60 * 60 * 1000), express.raw({ type: () => true, limit: "9mb" }), async (req, res) => {
    try {
        const sha = String(req.params.sha || "");
        if (!/^[0-9a-f]{64}$/.test(sha) || !Buffer.isBuffer(req.body) || !req.body.length) return res.status(400).json({ success: false, message: "Bad audio" });
        if (crypto.createHash("sha256").update(req.body).digest("hex") !== sha) return res.status(400).json({ success: false, message: "Audio did not match its fingerprint" });
        const mime = /^audio\/[a-z0-9.+-]{1,40}$/i.test(String(req.headers["x-mime"] || "")) ? String(req.headers["x-mime"]).toLowerCase() : "audio/mpeg";
        const used = Number((await pool.query("SELECT COALESCE(SUM(size),0) AS n FROM cloud_audio WHERE owner_id = $1", [req.auth.userId])).rows[0].n);
        if (used + req.body.length > 40 * 1024 * 1024) return res.status(413).json({ success: false, message: "Saved-music limit reached for this account" });
        await pool.query("INSERT INTO cloud_audio (sha, owner_id, mime, size, data) VALUES ($1,$2,$3,$4,$5) ON CONFLICT (sha) DO NOTHING", [sha, req.auth.userId, mime, req.body.length, req.body]);
        res.json({ success: true });
    } catch (e) { console.error(e); res.status(500).json({ success: false }); }
});
app.get("/api/admin/audio/:sha", requireAdmin, async (req, res) => {
    try {
        if (!/^[0-9a-f]{64}$/.test(String(req.params.sha))) return res.status(400).end();
        const r = await pool.query("SELECT mime, data FROM cloud_audio WHERE sha = $1", [req.params.sha]);
        if (!r.rows.length) return res.status(404).json({ success: false, message: "No music saved for this level" });
        res.set({ "Content-Type": r.rows[0].mime, "Cache-Control": "private, max-age=3600" }).send(r.rows[0].data);
    } catch (e) { res.status(500).end(); }
});
// a player getting their OWN saved device levels back (e.g. after browser data was cleared)
app.get("/api/sync/levels", authenticate, async (req, res) => {
    try {
        const r = await pool.query("SELECT local_id, name, tile_count, audio_sha, updated_at FROM cloud_levels WHERE owner_id = $1 ORDER BY updated_at DESC LIMIT 500", [req.auth.userId]);
        res.json({ success: true, levels: r.rows.map(x => ({ localId: x.local_id, name: x.name, tileCount: x.tile_count, audioSha: x.audio_sha ? String(x.audio_sha).trim() : null, updatedAt: x.updated_at })) });
    } catch (e) { console.error(e); res.status(500).json({ success: false, message: "Could not load your saved levels" }); }
});
app.get("/api/sync/levels/:localId", authenticate, async (req, res) => {
    try {
        const r = await pool.query("SELECT data FROM cloud_levels WHERE owner_id = $1 AND local_id = $2", [req.auth.userId, String(req.params.localId).slice(0, 60)]);
        if (!r.rows.length) return res.status(404).json({ success: false, message: "Not found" });
        res.json({ success: true, level: r.rows[0].data });
    } catch (e) { console.error(e); res.status(500).json({ success: false, message: "Could not load that level" }); }
});
app.get("/api/sync/audio/:sha", authenticate, async (req, res) => {
    try {
        if (!/^[0-9a-f]{64}$/.test(String(req.params.sha))) return res.status(400).end();
        const r = await pool.query("SELECT mime, data FROM cloud_audio WHERE sha = $1 AND owner_id = $2", [req.params.sha, req.auth.userId]);
        if (!r.rows.length) return res.status(404).json({ success: false, message: "No music saved" });
        res.set({ "Content-Type": r.rows[0].mime, "Cache-Control": "private, max-age=3600" }).send(r.rows[0].data);
    } catch (e) { console.error(e); res.status(500).json({ success: false }); }
});
app.delete("/api/sync/levels/:localId", authenticate, async (req, res) => {
    try { await pool.query("DELETE FROM cloud_levels WHERE owner_id = $1 AND local_id = $2", [req.auth.userId, String(req.params.localId).slice(0, 60)]); res.json({ success: true }); }
    catch (e) { res.status(500).json({ success: false }); }
});
app.get("/api/admin/unpublished", requireAdmin, async (req, res) => {
    try {
        const r = await pool.query("SELECT id, owner_id, owner, local_id, name, tile_count, updated_at FROM cloud_levels WHERE published_id IS NULL ORDER BY updated_at DESC LIMIT 200");
        res.json({ success: true, levels: r.rows.map(x => ({ id: Number(x.id), ownerId: x.owner_id, owner: x.owner, name: x.name, tileCount: x.tile_count, updatedAt: x.updated_at })) });
    } catch (e) { console.error(e); res.status(500).json({ success: false, message: "Could not load unpublished levels" }); }
});
app.get("/api/admin/unpublished/:id", requireAdmin, async (req, res) => {
    try {
        const r = await pool.query("SELECT * FROM cloud_levels WHERE id = $1", [Number(req.params.id) || 0]);
        if (!r.rows.length) return res.status(404).json({ success: false, message: "Not found" });
        res.json({ success: true, owner: r.rows[0].owner, level: r.rows[0].data });
    } catch (e) { res.status(500).json({ success: false, message: "Could not open it" }); }
});
app.post("/api/admin/unpublished/:id/publish", requireAdmin, async (req, res) => {
    try {
        const c = (await pool.query("SELECT * FROM cloud_levels WHERE id = $1", [Number(req.params.id) || 0])).rows[0];
        if (!c) return res.status(404).json({ success: false, message: "Not found" });
        const clean = sanitizeLevel(c.data);
        if (clean.error) return res.status(400).json({ success: false, message: clean.error });
        const row = (await pool.query(
            `INSERT INTO levels (name, author_id, author, icon, level_data, effects, lives, fps, audio_offset, disable_holds, difficulty, meta)
             VALUES ($1,$2,$3,$4,$5::jsonb,$6::jsonb,$7,$8,$9,$10,$11,$12::jsonb) RETURNING *`,
            [clean.name, c.owner_id, c.owner, clean.icon, JSON.stringify(clean.notes), JSON.stringify(clean.effects), clean.lives, clean.fps, clean.audioOffset, clean.disableHolds, clean.difficulty, JSON.stringify(clean.meta)])).rows[0];
        let audioUrl = null;
        if (c.audio_sha) { const a = (await pool.query("SELECT mime, data FROM cloud_audio WHERE sha = $1", [c.audio_sha])).rows[0]; if (a) { const url = "data:" + a.mime + ";base64," + a.data.toString("base64"); if (url.length <= 8600000) audioUrl = url; } }
        await setLevelAudio(row.id, audioUrl, clean.decor);
        await grantVerification(row.id, c.owner_id, 0);
        await pool.query("UPDATE cloud_levels SET published_id = $2 WHERE id = $1", [c.id, row.id]);
        adminLog(req.auth.username, "publish_for", c.owner, c.name);
        res.json({ success: true, level: publicLevel(row) });
    } catch (e) { console.error(e); res.status(500).json({ success: false, message: "Could not publish it" }); }
});
// admin: browse every player's device levels (cloud copies) and every saved version of them
app.get("/api/admin/device-players", requireAdmin, async (req, res) => {
    try {
        const r = await pool.query(`SELECT owner_id, MAX(owner) AS owner, COUNT(DISTINCT local_id)::int AS levels, COUNT(*)::int AS versions, MAX(saved_at) AS last_saved
            FROM cloud_level_versions GROUP BY owner_id ORDER BY MAX(saved_at) DESC LIMIT 500`);
        res.json({ success: true, players: r.rows.map(x => ({ ownerId: x.owner_id, owner: x.owner, levels: x.levels, versions: x.versions, lastSaved: x.last_saved })) });
    } catch (e) { console.error(e); res.status(500).json({ success: false, message: "Could not load players" }); }
});
app.get("/api/admin/device-levels", requireAdmin, async (req, res) => {
    try {
        if (!isUuid(req.query.owner)) return res.status(400).json({ success: false, message: "Bad player" });
        const r = await pool.query(`SELECT v.local_id, COUNT(*)::int AS versions, MAX(v.saved_at) AS last_saved,
                (SELECT name FROM cloud_level_versions x WHERE x.owner_id = v.owner_id AND x.local_id = v.local_id ORDER BY x.id DESC LIMIT 1) AS name,
                (SELECT tile_count FROM cloud_level_versions x WHERE x.owner_id = v.owner_id AND x.local_id = v.local_id ORDER BY x.id DESC LIMIT 1) AS tiles,
                EXISTS (SELECT 1 FROM cloud_levels c WHERE c.owner_id = v.owner_id AND c.local_id = v.local_id) AS on_device,
                (SELECT c.published_id FROM cloud_levels c WHERE c.owner_id = v.owner_id AND c.local_id = v.local_id) AS published_id
            FROM cloud_level_versions v WHERE v.owner_id = $1 GROUP BY v.owner_id, v.local_id ORDER BY MAX(v.saved_at) DESC LIMIT 300`, [req.query.owner]);
        res.json({ success: true, levels: r.rows.map(x => ({ localId: x.local_id, name: x.name, tiles: x.tiles, versions: x.versions, lastSaved: x.last_saved, onDevice: x.on_device, published: !!x.published_id })) });
    } catch (e) { console.error(e); res.status(500).json({ success: false, message: "Could not load levels" }); }
});
app.get("/api/admin/device-versions", requireAdmin, async (req, res) => {
    try {
        if (!isUuid(req.query.owner)) return res.status(400).json({ success: false, message: "Bad player" });
        const r = await pool.query("SELECT v.id, v.name, v.tile_count, v.saved_at, EXISTS (SELECT 1 FROM cloud_audio a WHERE a.sha = v.audio_sha) AS has_audio FROM cloud_level_versions v WHERE v.owner_id = $1 AND v.local_id = $2 ORDER BY v.id DESC", [req.query.owner, String(req.query.local || "").slice(0, 60)]);
        res.json({ success: true, versions: r.rows.map(x => ({ id: Number(x.id), name: x.name, tiles: x.tile_count, savedAt: x.saved_at, audio: x.has_audio })) });
    } catch (e) { console.error(e); res.status(500).json({ success: false, message: "Could not load versions" }); }
});
app.get("/api/admin/device-versions/:id", requireAdmin, async (req, res) => {
    try {
        const r = await pool.query("SELECT owner, name, data, audio_sha FROM cloud_level_versions WHERE id = $1", [Number(req.params.id) || 0]);
        if (!r.rows.length) return res.status(404).json({ success: false, message: "Not found" });
        res.json({ success: true, owner: r.rows[0].owner, level: Object.assign({}, r.rows[0].data, r.rows[0].audio_sha ? { audioSha: r.rows[0].audio_sha } : {}) });
    } catch (e) { res.status(500).json({ success: false, message: "Could not open it" }); }
});
app.post("/api/admin/device-versions/:id/publish", requireAdmin, async (req, res) => {
    try {
        const c = (await pool.query("SELECT v.*, u.username AS current_name FROM cloud_level_versions v JOIN users u ON u.id = v.owner_id WHERE v.id = $1", [Number(req.params.id) || 0])).rows[0];
        if (!c) return res.status(404).json({ success: false, message: "Not found" });
        const clean = sanitizeLevel(c.data);
        if (clean.error) return res.status(400).json({ success: false, message: clean.error });
        const row = (await pool.query(
            `INSERT INTO levels (name, author_id, author, icon, level_data, effects, lives, fps, audio_offset, disable_holds, difficulty, meta)
             VALUES ($1,$2,$3,$4,$5::jsonb,$6::jsonb,$7,$8,$9,$10,$11,$12::jsonb) RETURNING *`,
            [clean.name, c.owner_id, c.current_name, clean.icon, JSON.stringify(clean.notes), JSON.stringify(clean.effects), clean.lives, clean.fps, clean.audioOffset, clean.disableHolds, clean.difficulty, JSON.stringify(clean.meta)])).rows[0];
        let audioUrl = null;
        if (c.audio_sha) { const a = (await pool.query("SELECT mime, data FROM cloud_audio WHERE sha = $1", [c.audio_sha])).rows[0]; if (a) { const url = "data:" + a.mime + ";base64," + a.data.toString("base64"); if (url.length <= 8600000) audioUrl = url; } }
        await setLevelAudio(row.id, audioUrl, clean.decor);
        await pool.query("UPDATE cloud_levels SET published_id = $3 WHERE owner_id = $1 AND local_id = $2", [c.owner_id, c.local_id, row.id]);
        adminLog(req.auth.username, "publish_for", c.current_name, c.name);
        res.json({ success: true, music: !!audioUrl, level: publicLevel(row) });
    } catch (e) { console.error(e); res.status(500).json({ success: false, message: "Could not publish it" }); }
});
app.delete("/api/admin/unpublished/:id", requireAdmin, async (req, res) => {
    try { await pool.query("DELETE FROM cloud_levels WHERE id = $1", [Number(req.params.id) || 0]); res.json({ success: true }); }
    catch (e) { res.status(500).json({ success: false, message: "Could not delete" }); }
});

// ---------------------------------------------------------------------------
// admin: log into a player's account / remove specific stats
// ---------------------------------------------------------------------------
app.post("/api/admin/players/:id/impersonate", requireAdmin, async (req, res) => {
    try {
        const target = await loadTarget(req, res); if (!target) return;
        if (req.auth.imp) return res.status(400).json({ success: false, message: "Return to your own account first." });
        if (isAdminRow(target) && !isAdminName(req.auth.username)) return res.status(403).json({ success: false, message: "Only owners can open another admin's account." });
        const user = await fetchUser(target.id);
        const token = jwt.sign({ userId: user.id, username: user.username, imp: req.auth.username }, JWT_SECRET, { expiresIn: "4h" });
        adminLog(req.auth.username, "impersonate", target.username, "");
        res.json({ success: true, token, user: publicUser(user, true) });
    } catch (e) { console.error(e); res.status(500).json({ success: false, message: "Could not open that account" }); }
});
// ---------------------------------------------------------------------------
// Admin: create accounts, and "device codes" - a one-time code (or link) that logs ANY device straight into an account
// with no password. For when normal sign-in is broken. Codes are stored hashed, work once, and expire after 24 hours.
// ---------------------------------------------------------------------------
const CODE_CHARS = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";   // no 0/O/1/I so it is easy to read out
const randomChars = n => { const b = crypto.randomBytes(n); let o = ""; for (let i = 0; i < n; i++) o += CODE_CHARS[b[i] % CODE_CHARS.length]; return o; };
const codeHash = c => crypto.createHash("sha256").update(String(c || "").toUpperCase().replace(/[^A-Z0-9]/g, "")).digest("hex");
async function makeDeviceCode(userId, adminName) {
    const raw = randomChars(10), code = raw.slice(0, 5) + "-" + raw.slice(5);
    const r = await pool.query("INSERT INTO device_codes (user_id, code_hash, created_by, expires_at) VALUES ($1, $2, $3, NOW() + INTERVAL '24 hours') RETURNING expires_at", [userId, codeHash(code), adminName]);
    return { code, expiresAt: r.rows[0].expires_at };
}
app.post("/api/admin/accounts", requireAdmin, rateLimit("adminacct", 60, 60 * 60 * 1000), async (req, res) => {
    try {
        const username = String(req.body.username || "").trim();
        if (!validUsername(username)) return res.status(400).json({ success: false, message: "Username must be 3-20 characters: letters, numbers, underscores" });
        let email = String(req.body.email || "").trim().toLowerCase();
        if (email && (!validEmail(email) || email.length > 254)) return res.status(400).json({ success: false, message: "That email doesn't look right (or leave it empty)" });
        if (!email) email = username.toLowerCase() + "." + randomChars(5).toLowerCase() + "@no-email.invalid";
        let password = String(req.body.password || ""), generated = false;
        if (!password) { password = randomChars(12); generated = true; }
        if (password.length < 8 || password.length > 128) return res.status(400).json({ success: false, message: "Password must be 8-128 characters" });
        const existing = await pool.query("SELECT username, email FROM users WHERE LOWER(username) = LOWER($1) OR LOWER(email) = LOWER($2) LIMIT 1", [username, email]);
        if (existing.rows.length) return res.status(409).json({ success: false, message: existing.rows[0].username.toLowerCase() === username.toLowerCase() ? "That username is already taken" : "That email is already registered" });
        const inserted = await pool.query("INSERT INTO users (username, email, password_hash) VALUES ($1, $2, $3) RETURNING id", [username, email, await bcrypt.hash(password, 12)]);
        const id = inserted.rows[0].id;
        adminLog(req.auth.username, "create_account", username, "");
        const out = { success: true, user: { id, username, email }, password: generated ? password : null };
        if (req.body.makeCode !== false) Object.assign(out, await makeDeviceCode(id, req.auth.username));
        res.status(201).json(out);
    } catch (e) {
        console.error("admin create account", e);
        if (e.code === "23505") return res.status(409).json({ success: false, message: "Username or email is already in use" });
        res.status(500).json({ success: false, message: "Could not create the account" });
    }
});
app.post("/api/admin/players/:id/device-code", requireAdmin, rateLimit("devcodemake", 120, 60 * 60 * 1000), async (req, res) => {
    try {
        const target = await loadTarget(req, res); if (!target) return;
        if (req.auth.imp) return res.status(400).json({ success: false, message: "Return to your own account first." });
        if (isAdminRow(target) && !isAdminName(req.auth.username)) return res.status(403).json({ success: false, message: "Only owners can make a device code for another admin." });
        const out = await makeDeviceCode(target.id, req.auth.username);
        adminLog(req.auth.username, "device_code", target.username, "");
        modLog(target.id, req.auth.username, "device_code", "device code created");
        res.json(Object.assign({ success: true }, out));
    } catch (e) { console.error(e); res.status(500).json({ success: false, message: "Could not make a code" }); }
});
app.delete("/api/admin/players/:id/device-codes", requireAdmin, async (req, res) => {
    try {
        const target = await loadTarget(req, res); if (!target) return;
        const r = await pool.query("DELETE FROM device_codes WHERE user_id = $1 AND used_at IS NULL", [target.id]);
        adminLog(req.auth.username, "device_code_revoke", target.username, String(r.rowCount));
        res.json({ success: true, revoked: r.rowCount });
    } catch (e) { console.error(e); res.status(500).json({ success: false, message: "Could not revoke codes" }); }
});
// public: a device redeems a code and becomes logged in as that account (same reply as a normal login)
app.post("/api/auth/device-code", rateLimit("devcode", 15, 15 * 60 * 1000, "failure"), async (req, res) => {
    try {
        const code = String(req.body.code || "");
        if (code.replace(/[^A-Za-z0-9]/g, "").length < 8) return res.status(400).json({ success: false, message: "Enter the full device code." });
        const r = await pool.query("UPDATE device_codes SET used_at = NOW() WHERE code_hash = $1 AND used_at IS NULL AND expires_at > NOW() RETURNING user_id", [codeHash(code)]);
        if (!r.rows.length) return res.status(401).json({ success: false, message: "That code is not valid, was already used, or has expired. Ask an admin for a new one." });
        const user = await fetchUser(r.rows[0].user_id);
        if (!user) return res.status(404).json({ success: false, message: "That account no longer exists." });
        if (isBanned(user)) return res.status(403).json(banPayload({ until: user.banned_until, reason: user.ban_reason || "" }));
        modLog(user.id, "system", "device_login", "a device was linked with a code");
        res.json({ success: true, message: "This device is now logged in as " + user.username, token: createToken(user), user: publicUser(user) });
    } catch (e) { console.error("device code", e); res.status(500).json({ success: false, message: "Could not use that code" }); }
});
const STAT_COLUMNS = {
    games_played: "games_played = 0", games_completed: "games_completed = 0", total_score: "total_score = 0", best_score: "best_score = 0",
    total_notes_hit: "total_notes_hit = 0", battle: "battle_wins = 0, battle_losses = 0", bonus_stars: "bonus_stars = 0, bonus_extreme = 0, bonus_creator = 0", elo: "elo = 1000", ranked: "rank_rp = 0, ranked_wins = 0, ranked_losses = 0", flags: "flags = 0"
};
app.post("/api/admin/players/:id/remove-stats", requireAdmin, async (req, res) => {
    try {
        const target = await loadTarget(req, res); if (!target) return;
        const fields = Array.isArray(req.body.fields) ? req.body.fields.map(String) : [];
        const done = [];
        for (const f of fields) {
            if (STAT_COLUMNS[f]) { await pool.query(`UPDATE users SET ${STAT_COLUMNS[f]}, updated_at = NOW() WHERE id = $1`, [target.id]); done.push(f); }
            else if (f === "completions") { await pool.query("DELETE FROM level_completions WHERE user_id = $1", [target.id]); done.push(f); }
            else if (f === "records") { await pool.query("DELETE FROM level_records WHERE user_id = $1", [target.id]); done.push(f); }
            else if (f === "daily") { await pool.query("DELETE FROM daily_claims WHERE user_id = $1", [target.id]); done.push(f); }
        }
        if (isUuid(String(req.body.levelId || ""))) {
            await pool.query("DELETE FROM level_completions WHERE user_id = $1 AND level_id = $2", [target.id, req.body.levelId]);
            await pool.query("DELETE FROM level_records WHERE user_id = $1 AND level_id = $2", [target.id, req.body.levelId]);
            done.push("one level");
        }
        if (!done.length) return res.status(400).json({ success: false, message: "Pick something to remove." });
        modLog(target.id, req.auth.username, "reset", "Removed: " + done.join(", "));
        adminLog(req.auth.username, "remove_stats", target.username, done.join(", "));
        res.json({ success: true, removed: done });
    } catch (e) { console.error(e); res.status(500).json({ success: false, message: "Could not remove those stats" }); }
});
app.get("/api/admin/players/:id/completions", requireAdmin, async (req, res) => {
    try {
        if (!isUuid(req.params.id)) return res.status(404).json({ success: false });
        const r = await pool.query("SELECT l.id, l.name, l.author FROM level_completions c JOIN levels l ON l.id = c.level_id WHERE c.user_id = $1 ORDER BY l.name LIMIT 300", [req.params.id]);
        res.json({ success: true, levels: r.rows });
    } catch (e) { res.status(500).json({ success: false, message: "Could not load" }); }
});

// --- public settings + username change ---
app.get("/api/settings", (req, res) => res.json({ success: true, maxBpm: appSettings.maxBpm, announcement: (bwMode() === "normal" ? "" : BW_MSG[bwMode()] + (appSettings.announcement ? " " : "")) + appSettings.announcement, dataMode: bwMode(), dailyBonusStars: appSettings.dailyBonusStars, commentsOpen: appSettings.commentsOpen, registrationOpen: appSettings.registrationOpen, listMaxPoints: appSettings.listMaxPoints, event: eventInfo() }));

app.patch("/api/profile/username", authenticate, async (req, res) => {
    try {
        if (req.auth.imp) return res.status(403).json({ success: false, message: "You can't change the name while viewing as another player." });
        const name = String(req.body.username || "").trim();
        if (!validUsername(name)) return res.status(400).json({ success: false, message: "Username must be 3-20 characters: letters, numbers, underscores" });
        const me = await pool.query("SELECT username, username_changed_at FROM users WHERE id = $1", [req.auth.userId]);
        const u = me.rows[0];
        if (!u) return res.status(404).json({ success: false, message: "Account not found" });
        if (isAdminName(u.username)) return res.status(400).json({ success: false, message: "Owner accounts can't change their name (it controls admin access)." });
        if (isAdminName(name)) return res.status(400).json({ success: false, message: "That name is reserved." });
        if (u.username === name) return res.status(400).json({ success: false, message: "That's already your name." });
        if (u.username_changed_at && Date.now() - new Date(u.username_changed_at).getTime() < 24 * 3600 * 1000) {
            const hrs = Math.ceil((24 * 3600 * 1000 - (Date.now() - new Date(u.username_changed_at).getTime())) / 3600000);
            return res.status(429).json({ success: false, message: "You can change your username once a day. Try again in about " + hrs + "h." });
        }
        const taken = await pool.query("SELECT 1 FROM users WHERE LOWER(username) = LOWER($1) AND id <> $2", [name, req.auth.userId]);
        if (taken.rows.length) return res.status(409).json({ success: false, message: "That username is already taken" });
        await pool.query("UPDATE users SET username = $2, username_changed_at = NOW(), updated_at = NOW() WHERE id = $1", [req.auth.userId, name]);
        await pool.query("UPDATE levels SET author = $2 WHERE author_id = $1", [req.auth.userId, name]);
        await pool.query("UPDATE level_comments SET username = $2 WHERE user_id = $1", [req.auth.userId, name]);
        await pool.query("UPDATE drafts SET owner = $2 WHERE owner_id = $1", [req.auth.userId, name]);
        const user = await fetchUser(req.auth.userId);
        res.json({ success: true, token: createToken(user), user: publicUser(user) });
    } catch (error) {
        console.error("Username change error:", error);
        res.status(500).json({ success: false, message: "Could not change your username" });
    }
});

// --- version cleanup + unverify ---
app.delete("/api/levels/:id/versions/:vid", authenticate, async (req, res) => {
    try {
        if (!isUuid(req.params.id)) return res.status(404).json({ success: false });
        const own = await pool.query("SELECT 1 FROM levels WHERE id = $1 AND author_id = $2", [req.params.id, req.auth.userId]);
        if (!own.rows.length) return res.status(404).json({ success: false, message: "Level not found or you do not own it" });
        if (req.params.vid === "all") await pool.query("DELETE FROM level_versions WHERE level_id = $1", [req.params.id]);
        else await pool.query("DELETE FROM level_versions WHERE level_id = $1 AND id = $2", [req.params.id, clampInt(req.params.vid, 1, 9e15, 0)]);
        res.json({ success: true });
    } catch (error) { res.status(500).json({ success: false, message: "Could not delete" }); }
});
app.post("/api/drafts/:id/unverify", authenticate, async (req, res) => {
    try {
        const d = await loadDraft(req, res, ["owner", "verifier"]); if (!d) return;
        await pool.query("UPDATE drafts SET verified = FALSE, verified_by = NULL WHERE id = $1", [d.id]);
        res.json({ success: true });
    } catch (error) { res.status(500).json({ success: false, message: "Could not clear the verification" }); }
});

// ---------------------------------------------------------------------------
// MORE ADMIN
// ---------------------------------------------------------------------------
app.get("/api/admin/settings", requireAdmin, (req, res) => res.json({ success: true, settings: appSettings }));
app.put("/api/admin/settings", requireAdmin, async (req, res) => {
    try {
        const b = req.body || {};
        if (b.maxBpm !== undefined) appSettings.maxBpm = clampInt(b.maxBpm, 60, 2000, 500);
        if (b.announcement !== undefined) appSettings.announcement = String(b.announcement).slice(0, 300);
        if (b.dailyBonusStars !== undefined) appSettings.dailyBonusStars = clampInt(b.dailyBonusStars, 0, 50, 3);
        if (b.weeklyBonusStars !== undefined) appSettings.weeklyBonusStars = clampInt(b.weeklyBonusStars, 0, 200, 10);
        if (b.commentsOpen !== undefined) appSettings.commentsOpen = !!b.commentsOpen;
        if (b.registrationOpen !== undefined) appSettings.registrationOpen = !!b.registrationOpen;
        if (b.listMaxPoints !== undefined) {
            appSettings.listMaxPoints = clampInt(b.listMaxPoints, 5, 5000, 250);
            await pool.query("INSERT INTO app_meta (key, value) VALUES ('list_max', $1) ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value", [String(appSettings.listMaxPoints)]);
        }
        await saveAppSettings();
        adminLog(req.auth.username, "settings", "global", JSON.stringify({ maxBpm: appSettings.maxBpm, dailyBonusStars: appSettings.dailyBonusStars, commentsOpen: appSettings.commentsOpen, registrationOpen: appSettings.registrationOpen }));
        io.emit("settings_changed", { announcement: appSettings.announcement, maxBpm: appSettings.maxBpm });
        res.json({ success: true, settings: appSettings });
    } catch (error) { console.error(error); res.status(500).json({ success: false, message: "Could not save settings" }); }
});
app.post("/api/admin/broadcast", requireAdmin, (req, res) => {
    const message = String(req.body.message || "").trim().slice(0, 300);
    if (!message) return res.status(400).json({ success: false, message: "Write a message first." });
    io.emit("announcement", { message });
    adminLog(req.auth.username, "broadcast", "all online", message);
    res.json({ success: true, recipients: lobby.size });
});
app.post("/api/admin/daily", requireAdmin, async (req, res) => {
    try {
        if (req.body.levelId === null) appSettings.dailyOverride = null;
        else {
            if (!isUuid(String(req.body.levelId))) return res.status(404).json({ success: false, message: "Level not found" });
            const l = await pool.query("SELECT name FROM levels WHERE id = $1", [req.body.levelId]);
            if (!l.rows.length) return res.status(404).json({ success: false, message: "Level not found" });
            appSettings.dailyOverride = { id: req.body.levelId, day: todayKey() };
            adminLog(req.auth.username, "daily", l.rows[0].name, "set as today's daily level");
        }
        await saveAppSettings();
        res.json({ success: true });
    } catch (error) { res.status(500).json({ success: false, message: "Could not set the daily level" }); }
});
app.get("/api/admin/log", requireAdmin, async (req, res) => {
    try {
        const r = await pool.query("SELECT admin_name, action, target, detail, created_at FROM admin_log ORDER BY created_at DESC LIMIT 100");
        res.json({ success: true, log: r.rows.map(x => ({ admin: x.admin_name, action: x.action, target: x.target, detail: x.detail, at: x.created_at })) });
    } catch (error) { res.status(500).json({ success: false, message: "Could not load the log" }); }
});
app.get("/api/admin/reports", requireAdmin, async (req, res) => {
    try {
        const r = await pool.query(
            `SELECT r.id, r.kind, r.level_id, r.reason, r.handled, r.created_at, l.name AS level_name, tu.username AS target, ru.username AS reporter
             FROM reports r LEFT JOIN levels l ON l.id = r.level_id LEFT JOIN users tu ON tu.id = r.target_user_id LEFT JOIN users ru ON ru.id = r.reporter_id
             ORDER BY r.handled ASC, r.created_at DESC LIMIT 60`);
        res.json({ success: true, reports: r.rows.map(x => ({ id: Number(x.id), kind: x.kind, levelId: x.level_id, levelName: x.level_name, target: x.target, reporter: x.reporter, reason: x.reason, handled: x.handled, createdAt: x.created_at })) });
    } catch (error) { res.status(500).json({ success: false, message: "Could not load reports" }); }
});
app.post("/api/admin/reports/:id/handle", requireAdmin, async (req, res) => {
    try { await pool.query("UPDATE reports SET handled = TRUE WHERE id = $1", [clampInt(req.params.id, 1, 9e15, 0)]); adminLog(req.auth.username, "report", "#" + req.params.id, "marked handled"); res.json({ success: true }); }
    catch (error) { res.status(500).json({ success: false, message: "Could not update the report" }); }
});
app.patch("/api/admin/levels/:id/edit", requireAdmin, async (req, res) => {
    try {
        if (!isUuid(req.params.id)) return res.status(404).json({ success: false, message: "Level not found" });
        const name = String(req.body.name || "").trim().slice(0, 80);
        const tags = Array.isArray(req.body.tags) ? req.body.tags.map(t => String(t).toLowerCase()).filter((t, i, a) => ALLOWED_TAGS.includes(t) && a.indexOf(t) === i).slice(0, 5) : null;
        const r = await pool.query("UPDATE levels SET name = COALESCE(NULLIF($2,''), name), meta = CASE WHEN $3::jsonb IS NULL THEN meta ELSE jsonb_set(meta, '{tags}', $3::jsonb) END, updated_at = NOW() WHERE id = $1 RETURNING name", [req.params.id, name, tags ? JSON.stringify(tags) : null]);
        if (!r.rows.length) return res.status(404).json({ success: false, message: "Level not found" });
        adminLog(req.auth.username, "level-edit", r.rows[0].name, "name/tags changed");
        res.json({ success: true });
    } catch (error) { console.error(error); res.status(500).json({ success: false, message: "Could not edit the level" }); }
});
app.patch("/api/admin/levels/:id/audio", requireAdmin, async (req, res) => {
    try {
        if (!isUuid(req.params.id)) return res.status(404).json({ success: false, message: "Level not found" });
        const r = await pool.query("UPDATE levels SET audio = NULL WHERE id = $1 RETURNING name", [req.params.id]);
        if (!r.rows.length) return res.status(404).json({ success: false, message: "Level not found" });
        adminLog(req.auth.username, "level-audio", r.rows[0].name, "music removed");
        res.json({ success: true });
    } catch (error) { res.status(500).json({ success: false, message: "Could not remove the music" }); }
});

app.post("/api/admin/players/:id/username", requireAdmin, async (req, res) => {
    try {
        const target = await loadTarget(req, res); if (!target) return;
        if (isAdminName(target.username)) return res.status(400).json({ success: false, message: "Owner accounts can't be renamed." });
        const name = String(req.body.username || "").trim();
        if (!validUsername(name) || isAdminName(name)) return res.status(400).json({ success: false, message: "Invalid username." });
        if ((await pool.query("SELECT 1 FROM users WHERE LOWER(username) = LOWER($1) AND id <> $2", [name, target.id])).rows.length) return res.status(409).json({ success: false, message: "That username is taken." });
        await pool.query("UPDATE users SET username = $2, username_changed_at = NULL WHERE id = $1", [target.id, name]);
        await pool.query("UPDATE levels SET author = $2 WHERE author_id = $1", [target.id, name]);
        await pool.query("UPDATE level_comments SET username = $2 WHERE user_id = $1", [target.id, name]);
        await pool.query("UPDATE drafts SET owner = $2 WHERE owner_id = $1", [target.id, name]);
        modLog(target.id, req.auth.username, "rename", target.username + " -> " + name);
        adminLog(req.auth.username, "rename", target.username, "-> " + name);
        res.json({ success: true });
    } catch (error) { console.error(error); res.status(500).json({ success: false, message: "Could not rename" }); }
});
app.post("/api/admin/players/:id/mute", requireAdmin, async (req, res) => {
    try {
        const target = await loadTarget(req, res); if (!target) return;
        if (isAdminRow(target)) return res.status(400).json({ success: false, message: "You can't mute an admin." });
        const unmute = !!req.body.unmute;
        const minutes = req.body.permanent ? 5256000 : clampInt(req.body.minutes, 1, 5256000, 0);
        if (!unmute && !minutes) return res.status(400).json({ success: false, message: "Pick how long." });
        if (unmute) await pool.query("UPDATE users SET muted_until = NULL WHERE id = $1", [target.id]);
        else await pool.query("UPDATE users SET muted_until = NOW() + make_interval(mins => $2) WHERE id = $1", [target.id, minutes]);
        modLog(target.id, req.auth.username, unmute ? "unmute" : "mute", unmute ? "" : minutes + " min");
        adminLog(req.auth.username, unmute ? "unmute" : "mute", target.username, unmute ? "" : minutes + " min (no comments/publishing)");
        res.json({ success: true });
    } catch (error) { res.status(500).json({ success: false, message: "Could not update the mute" }); }
});
// Give (add) or set any stat for a player. Direct stats are written as-is; stars / extreme points / creator points are adjusted with a bonus on top of what they earned.
const DIRECT_STATS = { games_played: "games_played", games_completed: "games_completed", total_score: "total_score", best_score: "best_score", total_notes_hit: "total_notes_hit", battle_wins: "battle_wins", battle_losses: "battle_losses", elo: "elo", rank_rp: "rank_rp" };
const BONUS_STATS = { stars: ["bonus_stars", "stars"], extreme_points: ["bonus_extreme", "extreme_points"], creator_points: ["bonus_creator", "creator_points"] };
async function applyStat(userId, stat, mode, amount) {
    if (DIRECT_STATS[stat]) {
        const col = DIRECT_STATS[stat];
        await pool.query("UPDATE users SET " + col + " = LEAST(2000000000, GREATEST(0, " + (mode === "set" ? "$2::bigint" : col + " + $2::bigint") + ")) WHERE id = $1", [userId, amount]);
    } else if (BONUS_STATS[stat]) {
        const [bcol, key] = BONUS_STATS[stat];
        const cur = Number((await fetchUser(userId))[key]) || 0, delta = mode === "set" ? amount - cur : amount;
        await pool.query("UPDATE users SET " + bcol + " = LEAST(1000000000, GREATEST(-1000000000, " + bcol + " + $2::bigint)) WHERE id = $1", [userId, delta]);
    } else return false;
    return true;
}
app.post("/api/admin/players/:id/stat", requireAdmin, async (req, res) => {
    try {
        const target = await loadTarget(req, res); if (!target) return;
        const stat = String(req.body.stat || ""), mode = req.body.mode === "set" ? "set" : "add", amount = Math.round(Number(req.body.amount));
        if (!Number.isFinite(amount) || Math.abs(amount) > 1e9) return res.status(400).json({ success: false, message: "Enter a whole number." });
        if (!(await applyStat(target.id, stat, mode, amount))) return res.status(400).json({ success: false, message: "Unknown stat." });
        modLog(target.id, req.auth.username, "stat", stat + " " + (mode === "set" ? "= " : (amount > 0 ? "+" : "")) + amount);
        adminLog(req.auth.username, "stat", target.username, stat + " " + (mode === "set" ? "set to " : "changed by ") + amount);
        res.json({ success: true, player: await fetchUser(target.id) });
    } catch (error) { console.error(error); res.status(500).json({ success: false, message: "Could not change that stat" }); }
});
// After a server reset a player re-creates their account from their device and sends the stats it remembers; an admin approves (or ignores) them.
const CLAIM_KEYS = ["stars", "extreme_points", "creator_points", "games_completed", "games_played", "total_score", "best_score", "total_notes_hit", "battle_wins", "battle_losses", "elo", "rank_rp"];
app.post("/api/me/claim-stats", authenticate, rateLimit("claim", 10, 60 * 60 * 1000), async (req, res) => {
    try {
        const src = (req.body && req.body.stats) || {}, data = {};
        for (const k of CLAIM_KEYS) { const v = Math.round(Number(src[k])); if (Number.isFinite(v) && v > 0 && v <= 1e9) data[k] = v; }
        if (!Object.keys(data).length) return res.json({ success: true, empty: true });
        const r = await pool.query("INSERT INTO stat_claims (user_id, data) VALUES ($1,$2::jsonb) ON CONFLICT (user_id) DO NOTHING", [req.auth.userId, JSON.stringify(data)]);
        if (r.rowCount) pool.query(`INSERT INTO admin_notifications (type, user_id, target_user_id, message) VALUES ('stat_claim', $1, $1, $2) ON CONFLICT DO NOTHING`, [req.auth.userId, req.auth.username + " re-created their account and is asking for their old stats back"]).catch(() => {});
        res.json({ success: true });
    } catch (error) { console.error(error); res.status(500).json({ success: false, message: "Could not send your stats" }); }
});
app.get("/api/admin/players/:id/claim", requireAdmin, async (req, res) => {
    try {
        const target = await loadTarget(req, res); if (!target) return;
        const r = await pool.query("SELECT data, created_at FROM stat_claims WHERE user_id = $1", [target.id]);
        res.json({ success: true, claim: r.rows[0] ? r.rows[0].data : null, at: r.rows[0] ? r.rows[0].created_at : null });
    } catch (error) { res.status(500).json({ success: false, message: "Could not load it" }); }
});
app.post("/api/admin/players/:id/claim/approve", requireAdmin, async (req, res) => {
    try {
        const target = await loadTarget(req, res); if (!target) return;
        const r = await pool.query("SELECT data FROM stat_claims WHERE user_id = $1", [target.id]);
        if (!r.rows[0]) return res.status(404).json({ success: false, message: "No saved stats to approve." });
        for (const k of CLAIM_KEYS) if (r.rows[0].data[k] !== undefined) await applyStat(target.id, k, "set", Number(r.rows[0].data[k]));
        await pool.query("DELETE FROM stat_claims WHERE user_id = $1", [target.id]);
        modLog(target.id, req.auth.username, "stat", "approved device-saved stats");
        adminLog(req.auth.username, "stat_claim", target.username, "approved");
        res.json({ success: true });
    } catch (error) { console.error(error); res.status(500).json({ success: false, message: "Could not approve" }); }
});
app.delete("/api/admin/players/:id/claim", requireAdmin, async (req, res) => {
    try { const target = await loadTarget(req, res); if (!target) return; await pool.query("DELETE FROM stat_claims WHERE user_id = $1", [target.id]); res.json({ success: true }); }
    catch (error) { res.status(500).json({ success: false, message: "Could not remove it" }); }
});
app.post("/api/admin/players/:id/stars", requireAdmin, async (req, res) => {
    try {
        const target = await loadTarget(req, res); if (!target) return;
        const delta = clampInt(req.body.delta, -1000, 1000, 0);
        if (!delta) return res.status(400).json({ success: false, message: "Enter a number of stars (can be negative)." });
        await pool.query("UPDATE users SET bonus_stars = bonus_stars + $2 WHERE id = $1", [target.id, delta]);
        modLog(target.id, req.auth.username, "stars", (delta > 0 ? "+" : "") + delta);
        adminLog(req.auth.username, "stars", target.username, (delta > 0 ? "+" : "") + delta + " bonus stars");
        res.json({ success: true });
    } catch (error) { res.status(500).json({ success: false, message: "Could not adjust stars" }); }
});
app.post("/api/admin/players/:id/password", requireAdmin, async (req, res) => {
    try {
        const target = await loadTarget(req, res); if (!target) return;
        if (isAdminName(target.username)) return res.status(400).json({ success: false, message: "Not for owner accounts." });
        const pw = String(req.body.password || "");
        if (pw.length < 8 || pw.length > 128) return res.status(400).json({ success: false, message: "Password must be 8-128 characters." });
        await pool.query("UPDATE users SET password_hash = $2 WHERE id = $1", [target.id, await bcrypt.hash(pw, 12)]);
        modLog(target.id, req.auth.username, "password", "reset");
        adminLog(req.auth.username, "password", target.username, "reset by admin");
        res.json({ success: true });
    } catch (error) { res.status(500).json({ success: false, message: "Could not reset the password" }); }
});
app.post("/api/admin/players/:id/delete-levels", requireAdmin, async (req, res) => {
    try {
        const target = await loadTarget(req, res); if (!target) return;
        const r = await pool.query("DELETE FROM levels WHERE author_id = $1 RETURNING list_position", [target.id]);
        await pool.query("WITH ranked AS (SELECT id, ROW_NUMBER() OVER (ORDER BY list_position) AS rn FROM levels WHERE list_position IS NOT NULL) UPDATE levels l SET list_position = ranked.rn FROM ranked WHERE l.id = ranked.id");
        modLog(target.id, req.auth.username, "levels", r.rowCount + " levels deleted");
        adminLog(req.auth.username, "delete-levels", target.username, r.rowCount + " levels");
        res.json({ success: true, deleted: r.rowCount });
    } catch (error) { console.error(error); res.status(500).json({ success: false, message: "Could not delete their levels" }); }
});
app.delete("/api/admin/players/:id", requireAdmin, async (req, res) => {
    try {
        const target = await loadTarget(req, res); if (!target) return;
        if (isAdminRow(target)) return res.status(400).json({ success: false, message: "Remove their admin role first." });
        socketsOf(target.id).forEach(s => s.disconnect(true));
        await pool.query("DELETE FROM users WHERE id = $1", [target.id]);
        adminLog(req.auth.username, "delete-account", target.username, "account deleted");
        res.json({ success: true });
    } catch (error) { console.error(error); res.status(500).json({ success: false, message: "Could not delete the account" }); }
});

// The LIST: admin-ranked levels, #1 first.
app.get("/api/list", async (req, res) => {
    try {
        const result = await pool.query(`SELECT ${LEVEL_SUMMARY_COLUMNS} FROM levels WHERE list_position IS NOT NULL ORDER BY list_position ASC LIMIT 200`);
        res.json(result.rows.map(r => publicLevel(r)));
    } catch (error) {
        console.error("List error:", error);
        res.status(500).json({ success: false, message: "Could not load the list" });
    }
});

// ---------------------------------------------------------------------------
// admin
// ---------------------------------------------------------------------------
app.get("/api/admin/check", authenticate, async (req, res) => { try { res.json({ success: true, isAdmin: await checkAdmin(req.auth.userId) }); } catch { res.status(500).json({ success: false }); } });

app.get("/api/admin/overview", requireAdmin, async (req, res) => {
    try {
        const extra = await Promise.all([pool.query("SELECT COUNT(*)::int AS n FROM users WHERE created_at > NOW() - INTERVAL '24 hours'"), pool.query("SELECT COUNT(*)::int AS n FROM levels WHERE created_at > NOW() - INTERVAL '24 hours'"), pool.query("SELECT COUNT(*)::int AS n FROM reports WHERE handled = FALSE"), pool.query("SELECT COUNT(*)::int AS n FROM users WHERE muted_until > NOW()")]);
        const [users, levels, plays, notes, banned] = await Promise.all([
            pool.query("SELECT COUNT(*)::int AS n FROM users"),
            pool.query("SELECT COUNT(*)::int AS n, COUNT(*) FILTER (WHERE featured)::int AS rated FROM levels"),
            pool.query("SELECT COALESCE(SUM(plays),0)::bigint AS n FROM levels"),
            pool.query("SELECT COUNT(*)::int AS n FROM admin_notifications WHERE read = FALSE"),
            pool.query("SELECT COUNT(*)::int AS n FROM users WHERE banned_until > NOW()")
        ]);
        res.json({ success: true, users: users.rows[0].n, levels: levels.rows[0].n, rated: levels.rows[0].rated, featured: levels.rows[0].rated,
            plays: Number(plays.rows[0].n), newUsers24h: extra[0].rows[0].n, newLevels24h: extra[1].rows[0].n, pendingReports: extra[2].rows[0].n, muted: extra[3].rows[0].n, onlineNow: lobby.size, unreadNotifications: notes.rows[0].n, banned: banned.rows[0].n });
    } catch (error) {
        console.error("Admin overview error:", error);
        res.status(500).json({ success: false, message: "Could not load overview" });
    }
});

// --- notifications (5-star ratings etc.) ---
app.get("/api/admin/notifications", requireAdmin, async (req, res) => {
    try {
        const result = await pool.query(
            `SELECT n.id, n.type, n.level_id, n.message, n.read, n.created_at, l.name AS level_name, l.author AS level_author, l.featured AS level_rated, tu.username AS target_username
             FROM admin_notifications n LEFT JOIN levels l ON l.id = n.level_id LEFT JOIN users tu ON tu.id = n.target_user_id
             ORDER BY n.read ASC, n.created_at DESC LIMIT 50`
        );
        res.json({ success: true, notifications: result.rows.map(r => ({
            id: Number(r.id), type: r.type, levelId: r.level_id, message: r.message, read: r.read, createdAt: r.created_at,
            levelName: r.level_name, levelAuthor: r.level_author, levelRated: !!r.level_rated, targetUsername: r.target_username || null
        })) });
    } catch (error) {
        console.error("Admin notifications error:", error);
        res.status(500).json({ success: false, message: "Could not load notifications" });
    }
});
app.post("/api/admin/notifications/read", requireAdmin, async (req, res) => {
    try {
        if (req.body.id) await pool.query("UPDATE admin_notifications SET read = TRUE WHERE id = $1", [clampInt(req.body.id, 1, 9e15, 0)]);
        else await pool.query("UPDATE admin_notifications SET read = TRUE WHERE read = FALSE");
        res.json({ success: true });
    } catch (error) {
        console.error("Admin notifications read error:", error);
        res.status(500).json({ success: false, message: "Could not update notifications" });
    }
});

// --- levels ---
app.get("/api/admin/levels", requireAdmin, async (req, res) => {
    try {
        const search = String(req.query.search || "").trim().slice(0, 60);
        const values = [];
        let where = "";
        if (search) { values.push("%" + search.toLowerCase().replace(/[\\%_]/g, m => "\\" + m) + "%"); where = "WHERE LOWER(name) LIKE $1 OR LOWER(author) LIKE $1"; }
        const result = await pool.query(`SELECT ${LEVEL_SUMMARY_COLUMNS} FROM levels ${where} ORDER BY created_at DESC LIMIT 200`, values);
        res.json({ success: true, levels: result.rows.map(r => publicLevel(r)) });
    } catch (error) {
        console.error("Admin levels error:", error);
        res.status(500).json({ success: false, message: "Could not load admin levels" });
    }
});

// Rate a level: rated=true makes it a rated (featured) level worth `stars` stars with the given difficulty.
// rated=false removes the rating (completions stay, but stop counting until it is rated again).
app.patch("/api/admin/levels/:id/rate", requireAdmin, async (req, res) => {
    try {
        if (!isUuid(req.params.id)) return res.status(404).json({ success: false, message: "Level not found" });
        const rated = req.body.rated !== undefined ? !!req.body.rated : !!req.body.featured;
        const difficulty = DIFFICULTIES.includes(req.body.difficulty) ? req.body.difficulty : null;
        let stars = clampInt(req.body.stars, 0, 10, 0);
        if (rated && !stars) stars = Math.max(1, DIFFICULTIES.indexOf(difficulty || "Normal") + 1);
        const result = await pool.query(
            `UPDATE levels SET featured = $2, rated_stars = $3, difficulty = COALESCE($4, difficulty), updated_at = NOW()
             WHERE id = $1 RETURNING ${LEVEL_SUMMARY_COLUMNS}`,
            [req.params.id, rated, rated ? stars : 0, difficulty]
        );
        if (!result.rows.length) return res.status(404).json({ success: false, message: "Level not found" });
        if (rated) await pool.query("UPDATE admin_notifications SET read = TRUE WHERE level_id = $1", [req.params.id]);
        if (rated && result.rows[0].author_id) await grantVerification(req.params.id, result.rows[0].author_id, 0);
        if (rated && result.rows[0].author_id && result.rows[0].author_id !== req.auth.userId) notify(result.rows[0].author_id, "featured", "Your level \"" + result.rows[0].name + "\" was featured and rated " + stars + " star" + (stars === 1 ? "" : "s") + "!", { levelId: req.params.id, dedupe: "feat:" + req.params.id });
        adminLog(req.auth.username, "rate", result.rows[0].name, rated ? stars + " stars, " + (difficulty || result.rows[0].difficulty) : "rating removed");
        res.json({ success: true, level: publicLevel(result.rows[0]) });
    } catch (error) {
        console.error("Admin rate error:", error);
        res.status(500).json({ success: false, message: "Could not update the level's rating" });
    }
});
// Put a level on the list at a position (1 = top), or take it off with position: null. Others shift to make room.
app.patch("/api/admin/levels/:id/list", requireAdmin, async (req, res) => {
    const client = await pool.connect();
    try {
        if (!isUuid(req.params.id)) return res.status(404).json({ success: false, message: "Level not found" });
        await client.query("BEGIN");
        await client.query("LOCK TABLE levels IN SHARE ROW EXCLUSIVE MODE");
        const cur = await client.query("SELECT list_position FROM levels WHERE id = $1 FOR UPDATE", [req.params.id]);
        if (!cur.rows.length) { await client.query("ROLLBACK"); return res.status(404).json({ success: false, message: "Level not found" }); }
        const old = cur.rows[0].list_position;
        if (old) {   // lift it out and close the gap
            await client.query("UPDATE levels SET list_position = NULL WHERE id = $1", [req.params.id]);
            await client.query("UPDATE levels SET list_position = list_position - 1 WHERE list_position > $1", [old]);
        }
        if (req.body.position !== null && req.body.position !== undefined && req.body.position !== "") {
            const count = (await client.query("SELECT COUNT(*)::int AS n FROM levels WHERE list_position IS NOT NULL")).rows[0].n;
            const pos = clampInt(req.body.position, 1, count + 1, count + 1);
            await client.query("UPDATE levels SET list_position = list_position + 1 WHERE list_position >= $1", [pos]);
            await client.query("UPDATE levels SET list_position = $2, updated_at = NOW() WHERE id = $1", [req.params.id, pos]);
        }
        if (req.body.points !== undefined) {
            const pts = req.body.points === null || req.body.points === "" ? null : clampInt(req.body.points, 1, 100000, 5);
            await client.query("UPDATE levels SET list_points = $2 WHERE id = $1", [req.params.id, pts]);
        }
        await client.query("COMMIT");
        res.json({ success: true });
    } catch (error) {
        await client.query("ROLLBACK").catch(() => {});
        console.error("Admin list error:", error);
        res.status(500).json({ success: false, message: "Could not update the list" });
    } finally { client.release(); }
});

app.delete("/api/admin/levels/:id", requireAdmin, async (req, res) => {
    try {
        if (!isUuid(req.params.id)) return res.status(404).json({ success: false, message: "Level not found" });
        const result = await pool.query("DELETE FROM levels WHERE id = $1 RETURNING id, list_position", [req.params.id]);
        if (!result.rows.length) return res.status(404).json({ success: false, message: "Level not found" });
        if (result.rows[0].list_position) await pool.query("UPDATE levels SET list_position = list_position - 1 WHERE list_position > $1", [result.rows[0].list_position]);
        adminLog(req.auth.username, "delete-level", req.params.id, "deleted");
        res.json({ success: true });
    } catch (error) {
        console.error("Admin delete error:", error);
        res.status(500).json({ success: false, message: "Could not delete level" });
    }
});

// --- players: view, ban (timed), unban, remove stats, warn ---
function adminPlayer(u) {
    return {
        id: u.id, username: u.username, email: u.email, profileIcon: u.profile_icon || null, createdAt: u.created_at,
        isAdmin: isAdminRow(u), owner: isAdminName(u.username), muted: !!(u.muted_until && new Date(u.muted_until) > new Date()), banned: isBanned(u), bannedUntil: isBanned(u) ? u.banned_until : null,
        permanent: isBanned(u) && new Date(u.banned_until).getFullYear() >= 9000, banReason: isBanned(u) ? (u.ban_reason || "") : "",
        pendingWarning: u.pending_warning || null, levelCount: u.level_count || 0, difficultyCounts: u.difficulty_counts || {},
        stars: u.stars || 0, creatorPoints: u.creator_points || 0, extremePoints: u.extreme_points || 0,
        hardestDifficulty: DIFF_BY_RANK[u.hardest_rank || 0] || null,
        statistics: {
            gamesPlayed: u.games_played, gamesCompleted: u.games_completed, totalScore: Number(u.total_score), bestScore: Number(u.best_score),
            totalNotesHit: Number(u.total_notes_hit), battleWins: u.battle_wins, battleLosses: u.battle_losses
        }
    };
}

app.get("/api/admin/players", requireAdmin, async (req, res) => {
    try {
        const search = String(req.query.search || "").trim().slice(0, 30);
        const values = [];
        let where = "";
        if (search) { values.push("%" + search.toLowerCase().replace(/[\\%_]/g, m => "\\" + m) + "%"); where = "WHERE LOWER(u.username) LIKE $1 OR LOWER(u.email) LIKE $1"; }
        const result = await pool.query(
            `SELECT ${USER_FULL}, (SELECT COUNT(*)::int FROM levels l2 WHERE l2.author_id = u.id) AS level_count
             FROM users u ${where} ORDER BY (u.banned_until > NOW()) DESC NULLS LAST, u.created_at DESC LIMIT 100`, values);
        res.json({ success: true, players: result.rows.map(adminPlayer) });
    } catch (error) {
        console.error("Admin players error:", error);
        res.status(500).json({ success: false, message: "Could not load players" });
    }
});

async function isMuted(userId) { const r = await pool.query("SELECT muted_until FROM users WHERE id = $1", [userId]); return !!(r.rows[0] && r.rows[0].muted_until && new Date(r.rows[0].muted_until) > new Date()); }

async function loadTarget(req, res) {
    if (!isUuid(req.params.id)) { res.status(404).json({ success: false, message: "Player not found" }); return null; }
    const r = await pool.query("SELECT id, username, is_admin FROM users WHERE id = $1", [req.params.id]);
    if (!r.rows.length) { res.status(404).json({ success: false, message: "Player not found" }); return null; }
    return r.rows[0];
}
function socketsOf(userId) { return [...lobby.values()].filter(s => s.data && s.data.userId === userId); }

app.get("/api/admin/players/:id/history", requireAdmin, async (req, res) => {
    try {
        const target = await loadTarget(req, res); if (!target) return;
        const [log, reps, flags] = await Promise.all([
            pool.query("SELECT admin_name, action, detail, created_at FROM mod_log WHERE user_id = $1 ORDER BY created_at DESC LIMIT 50", [target.id]),
            pool.query("SELECT COUNT(*)::int AS n FROM reports WHERE target_user_id = $1", [target.id]),
            pool.query("SELECT flags FROM users WHERE id = $1", [target.id])]);
        res.json({ success: true, reports: reps.rows[0].n, flags: flags.rows[0].flags, history: log.rows.map(h => ({ admin: h.admin_name, action: h.action, detail: h.detail, at: h.created_at })) });
    } catch (error) { res.status(500).json({ success: false, message: "Could not load history" }); }
});

app.post("/api/admin/players/:id/ban", requireAdmin, async (req, res) => {
    try {
        const target = await loadTarget(req, res); if (!target) return;
        if (isAdminRow(target)) return res.status(400).json({ success: false, message: "You can't ban an admin. Remove their admin role first." });
        const reason = String(req.body.reason || "").trim().slice(0, 300);
        const permanent = !!req.body.permanent;
        const minutes = clampInt(req.body.minutes, 1, 5256000, 0);
        if (!permanent && !minutes) return res.status(400).json({ success: false, message: "Pick how long the ban lasts." });
        const result = permanent
            ? await pool.query("UPDATE users SET banned_until = '9999-12-31T00:00:00Z', ban_reason = $2 WHERE id = $1 RETURNING banned_until, ban_reason", [target.id, reason])
            : await pool.query("UPDATE users SET banned_until = NOW() + make_interval(mins => $2), ban_reason = $3 WHERE id = $1 RETURNING banned_until, ban_reason", [target.id, minutes, reason]);
        banCache.delete(target.id);
        modLog(target.id, req.auth.username, "ban", (permanent ? "Permanent" : minutes + " min") + (reason ? " - " + reason : ""));
        const payload = banPayload({ until: result.rows[0].banned_until, reason });
        socketsOf(target.id).forEach(s => { s.emit("banned", payload); s.disconnect(true); });
        res.json({ success: true, bannedUntil: result.rows[0].banned_until, permanent });
    } catch (error) {
        console.error("Admin ban error:", error);
        res.status(500).json({ success: false, message: "Could not ban that player" });
    }
});

// Give or take away admin. Any admin can grant it; only owners (ADMIN_USERNAMES) can revoke it.
app.post("/api/admin/players/:id/admin", requireAdmin, async (req, res) => {
    try {
        const target = await loadTarget(req, res); if (!target) return;
        const make = !!req.body.admin;
        if (isAdminName(target.username)) return res.status(400).json({ success: false, message: "That's an owner account; its admin role can't be changed." });
        if (!make && !isAdminName(req.auth.username)) return res.status(403).json({ success: false, message: "Only an owner can remove someone's admin role." });
        if (make && isBanned(await fetchUser(target.id))) return res.status(400).json({ success: false, message: "Lift their ban first." });
        await pool.query("UPDATE users SET is_admin = $2 WHERE id = $1", [target.id, make]);
        modLog(target.id, req.auth.username, make ? "admin+" : "admin-", "");
        adminCache.delete(target.id);
        res.json({ success: true, admin: make });
    } catch (error) {
        console.error("Admin role error:", error);
        res.status(500).json({ success: false, message: "Could not change admin access" });
    }
});

app.post("/api/admin/players/:id/unban", requireAdmin, async (req, res) => {
    try {
        const target = await loadTarget(req, res); if (!target) return;
        await pool.query("UPDATE users SET banned_until = NULL, ban_reason = NULL WHERE id = $1", [target.id]);
        banCache.delete(target.id);
        modLog(target.id, req.auth.username, "unban", "");
        res.json({ success: true });
    } catch (error) {
        console.error("Admin unban error:", error);
        res.status(500).json({ success: false, message: "Could not unban that player" });
    }
});

// Wipes games/score/notes/battle stats AND level completions (so stars + difficulty beaten reset too).
// Creator points come from the player's rated levels, so those are untouched; delete the levels to remove them.
app.post("/api/admin/players/:id/reset-stats", requireAdmin, async (req, res) => {
    try {
        const target = await loadTarget(req, res); if (!target) return;
        await pool.query(
            `UPDATE users SET games_played = 0, games_completed = 0, total_score = 0, best_score = 0, total_notes_hit = 0,
                battle_wins = 0, battle_losses = 0, rank_rp = 0, ranked_wins = 0, ranked_losses = 0, updated_at = NOW() WHERE id = $1`, [target.id]);
        await pool.query("DELETE FROM level_completions WHERE user_id = $1", [target.id]);
        await pool.query("UPDATE users SET bonus_stars = 0, bonus_extreme = 0, bonus_creator = 0, elo = 1000, rank_rp = 0, ranked_wins = 0, ranked_losses = 0, flags = 0 WHERE id = $1", [target.id]);
        await pool.query("DELETE FROM level_records WHERE user_id = $1", [target.id]);
        await pool.query("DELETE FROM daily_claims WHERE user_id = $1", [target.id]);
        modLog(target.id, req.auth.username, "reset", "All statistics removed");
        res.json({ success: true });
    } catch (error) {
        console.error("Admin reset stats error:", error);
        res.status(500).json({ success: false, message: "Could not remove that player's stats" });
    }
});

// Shows a full-screen warning on the player's screen (instantly if they're connected to the battle
// server, otherwise within ~half a minute while they have the game open) until they dismiss it.
app.post("/api/admin/players/:id/warn", requireAdmin, async (req, res) => {
    try {
        const target = await loadTarget(req, res); if (!target) return;
        const message = String(req.body.message || "").trim().slice(0, 600);
        if (!message) return res.status(400).json({ success: false, message: "Write the warning text first." });
        await pool.query("UPDATE users SET pending_warning = $2, warning_at = NOW() WHERE id = $1", [target.id, message]);
        modLog(target.id, req.auth.username, "warn", message);
        socketsOf(target.id).forEach(s => s.emit("warning", { message }));
        res.json({ success: true });
    } catch (error) {
        console.error("Admin warn error:", error);
        res.status(500).json({ success: false, message: "Could not send the warning" });
    }
});

// ---------------------------------------------------------------------------
// players + leaderboards
// ---------------------------------------------------------------------------
const NOT_BANNED = "(u.banned_until IS NULL OR u.banned_until < NOW())";

app.get("/api/players", async (req, res) => {
    try {
        const search = String(req.query.search || "").trim().slice(0, 30);
        const values = [];
        const where = [NOT_BANNED];
        if (search) { values.push("%" + search.toLowerCase().replace(/[\\%_]/g, m => "\\" + m) + "%"); where.push("LOWER(u.username) LIKE $1"); }
        const result = await pool.query(`SELECT ${USER_FULL} FROM users u WHERE ${where.join(" AND ")} ORDER BY games_played DESC, username ASC LIMIT 100`, values);
        res.json(result.rows.map(u => publicUser(u, false)));
    } catch (error) {
        console.error("Players lookup error:", error);
        res.status(500).json({ success: false, message: "Could not load players" });
    }
});

app.get("/api/leaderboards", async (req, res) => {
    try {
        const orderMap = {
            elo: "elo DESC, username ASC",
            ranked: "rank_rp DESC, ranked_wins DESC, username ASC",
            points: "extreme_points DESC, stars DESC, username ASC",
            stars: "stars DESC, hardest_rank DESC, username ASC",
            difficulty: "hardest_rank DESC, stars DESC, username ASC",
            creator: "creator_points DESC, stars DESC, username ASC",
            bestScore: "best_score DESC, username ASC",
            totalScore: "total_score DESC, username ASC",
            notesHit: "total_notes_hit DESC, username ASC",
            gamesPlayed: "games_played DESC, username ASC",
            battleWins: "battle_wins DESC, username ASC"
        };
        const order = orderMap[String(req.query.sort || "points")] || orderMap.points;
        const result = await pool.query(`SELECT ${USER_FULL} FROM users u WHERE ${NOT_BANNED} ORDER BY ${order} LIMIT 100`);
        res.json(result.rows.map(u => publicUser(u, false)));
    } catch (error) {
        console.error("Leaderboard error:", error);
        res.status(500).json({ success: false, message: "Could not load leaderboard" });
    }
});

// ===========================================================================
// REALTIME BATTLES (Socket.IO)
//
// Clients connect only while the Battle screen / a match is open. Identity
// comes from the JWT (logged in) or a per-browser guest id. Everything that
// decides a result lives here, not in the browsers.
// ===========================================================================
const lobby = new Map();              // socket.id -> socket
const queue = [];                     // socket ids waiting for a quick match
const matches = new Map();            // matchId -> match
const challenges = new Map();         // challengeId -> { id, from, to, level }

const newId = prefix => prefix + "_" + crypto.randomBytes(6).toString("hex");

io.use(async (socket, next) => {
    const auth = socket.handshake.auth || {};
    let name = null, userId = null;
    if (auth.token) {
        try { const p = jwt.verify(String(auth.token), JWT_SECRET); name = p.username; userId = p.userId; } catch {}
    }
    if (userId) {
        try {
            const ban = await getBan(userId);
            if (ban && ban.missing) { name = null; userId = null; }
            else if (ban) return next(new Error("banned"));
        } catch (error) { console.error("Socket ban check error:", error); }
    }
    if (!name) {
        const tag = String(auth.guestId || "").replace(/[^a-z0-9]/gi, "").slice(0, 4).toUpperCase() || crypto.randomBytes(2).toString("hex").toUpperCase();
        name = "Guest-" + tag;
    }
    // Two tabs with the same name must still be told apart in the lobby list.
    const taken = new Set([...lobby.values()].map(s => s.data.name));
    let unique = name, n = 2;
    while (taken.has(unique)) unique = name + " (" + (n++) + ")";
    let elo = 1000;
    if (userId) { try { elo = (await pool.query("SELECT elo FROM users WHERE id = $1", [userId])).rows[0].elo; } catch {} }
    socket.data = { name: unique, userId, status: "lobby", matchId: null, elo };
    next();
});

let presenceTimer = null;
function schedulePresence() {
    if (presenceTimer) return;
    presenceTimer = setTimeout(() => {
        presenceTimer = null;
        const list = [...lobby.values()].map(s => ({ id: s.id, name: s.data.name, status: s.data.status, registered: !!s.data.userId }));
        io.emit("presence", list);
    }, 250);
}

function setStatus(socket, status, matchId = null) {
    if (!socket || !socket.data) return;
    socket.data.status = status;
    socket.data.matchId = matchId;
    schedulePresence();
}

function removeFromQueue(id) {
    const i = queue.indexOf(id);
    if (i !== -1) queue.splice(i, 1);
}

// Battles only use RATED (admin-featured) levels.
async function pickRandomLevel() {
    const result = await pool.query(
        `SELECT * FROM levels
         WHERE featured = TRUE AND jsonb_typeof(level_data) = 'array' AND jsonb_array_length(level_data) >= 8
         ORDER BY random() LIMIT 1`
    );
    return result.rows.length ? publicLevel(result.rows[0], true) : null;
}

function levelForMatch(level) {
    return {
        id: level.id || null, name: level.name, author: level.author || null,
        data: level.data, effects: level.effects || [], lives: level.lives, fps: level.fps,
        audioOffset: level.audioOffset || 0, disableHolds: !!level.disableHolds, difficulty: level.difficulty || "Normal",
        backgroundColor: level.backgroundColor || "#202738", backgroundBrightness: level.backgroundBrightness || 100,
        icon: level.icon || null, ratedStars: level.ratedStars || 0,
        // visuals + music: decor/effects ride along once per player; music is NOT sent here, the client streams it from a cacheable endpoint
        songId: level.songId || null, hasDecor: !!level.decor,
        audioUrl: level.songId ? null : (level.hasAudio && level.id ? "/api/levels/" + level.id + "/audio" : null),
        bpm: level.bpm || 120, gridOffset: level.gridOffset || 0, strictMode: !!level.strictMode, lockCosmetics: !!level.lockCosmetics,
        hideHitboxes: !!level.hideHitboxes, showLetters: !!level.showLetters
    };
}

// First to WIN_TARGET round wins takes the match. Each round is a race on the same level:
// the LAST PERSON STANDING wins the round (if you die, your opponent wins it on the spot).
// If both of you finish the level, the higher score wins; equal scores replay the round.
const WIN_TARGET = 3;
const ROUND_PAUSE_MS = 4000;

function createMatch(socketA, socketB, level) {
    const id = newId("m");
    const player = s => ({ sid: s.id, name: s.data.name, userId: s.data.userId, ready: false, result: null, rounds: 0, rematch: false, left: false });
    const match = { id, level: levelForMatch(level), players: { [socketA.id]: player(socketA), [socketB.id]: player(socketB) },
        started: false, done: false, round: 1, roundDone: false, readyTimer: null, nextTimer: null };
    matches.set(id, match);
    setStatus(socketA, "match", id);
    setStatus(socketB, "match", id);
    [[socketA, socketB], [socketB, socketA]].forEach(([me, opp]) => {
        me.emit("match_found", { matchId: id, opponent: { name: opp.data.name }, level: match.level, target: WIN_TARGET });
    });
    // Both clients must finish loading the level; otherwise cancel instead of hanging forever.
    match.readyTimer = setTimeout(() => {
        if (match.started || match.done) return;
        cancelMatch(match, "Your opponent took too long to load the level.");
    }, 30000);
    return match;
}

function otherOf(match, sid) {
    return Object.values(match.players).find(p => p.sid !== sid);
}

function cancelMatch(match, message) {
    clearTimeout(match.readyTimer);
    clearTimeout(match.nextTimer);
    match.done = true;
    Object.values(match.players).forEach(p => {
        const s = lobby.get(p.sid);
        if (s) { s.emit("match_cancelled", { matchId: match.id, message }); setStatus(s, "lobby"); }
    });
    matches.delete(match.id);
}

async function applyBattleStats(winnerUserId, loserUserId) {
    try {
        if (winnerUserId) await pool.query("UPDATE users SET battle_wins = battle_wins + 1 WHERE id = $1", [winnerUserId]);
        if (loserUserId) await pool.query("UPDATE users SET battle_losses = battle_losses + 1 WHERE id = $1", [loserUserId]);
        if (winnerUserId && loserUserId) {   // ELO, K = 32 (only between two registered players)
            const r = await pool.query("SELECT id, elo FROM users WHERE id = ANY($1::uuid[])", [[winnerUserId, loserUserId]]);
            const w = r.rows.find(x => x.id === winnerUserId), l = r.rows.find(x => x.id === loserUserId);
            if (w && l) {
                const exp = 1 / (1 + Math.pow(10, (l.elo - w.elo) / 400));
                const delta = Math.max(1, Math.round(32 * (1 - exp)));
                await pool.query("UPDATE users SET elo = elo + $2 WHERE id = $1", [w.id, delta]);
                await pool.query("UPDATE users SET elo = GREATEST(100, elo - $2) WHERE id = $1", [l.id, delta]);
                return { delta, winner: w.id, loser: l.id };
            }
        }
    } catch (error) { console.error("Battle stats error:", error); }
    return null;
}

// Spectators get a live scoreboard + progress bars for a battle.
function specEmit(match, extra) {
    const [a, b] = Object.values(match.players);
    io.to("spec:" + match.id).emit("spec_state", Object.assign({ matchId: match.id, round: match.round, target: WIN_TARGET, level: match.level.name,
        players: [{ name: a.name, rounds: a.rounds }, { name: b.name, rounds: b.rounds }] }, extra || {}));
}

function startRound(match) {
    if (match.done) return;
    match.started = true;
    match.roundDone = false;
    specEmit(match, { roundStart: true });
    Object.values(match.players).forEach(p => {
        p.result = null;
        const opp = otherOf(match, p.sid);
        const s = lobby.get(p.sid);
        if (s) s.emit("match_go", { matchId: match.id, countdown: 3, round: match.round, target: WIN_TARGET, you: p.rounds, opp: opp.rounds });
    });
}

// winnerSid === null means a tie: nobody scores and the round is replayed.
function endRound(match, winnerSid) {
    if (match.roundDone || match.done) return;
    match.roundDone = true;
    const winner = winnerSid ? match.players[winnerSid] : null;
    if (winner) winner.rounds++;
    if (winner && winner.rounds >= WIN_TARGET) return finishMatch(match, winnerSid);
    const finishedRound = match.round;
    match.round++;
    specEmit(match, { roundWinner: winner ? winner.name : null });
    Object.values(match.players).forEach(p => {
        const opp = otherOf(match, p.sid);
        const s = lobby.get(p.sid);
        if (s) s.emit("round_end", {
            matchId: match.id, round: finishedRound, target: WIN_TARGET,
            outcome: !winner ? "draw" : winner.sid === p.sid ? "win" : "lose",
            you: p.rounds, opp: opp.rounds,
            yourScore: p.result ? p.result.score : 0, oppScore: opp.result ? opp.result.score : 0,
            nextInMs: ROUND_PAUSE_MS
        });
    });
    clearTimeout(match.nextTimer);
    match.nextTimer = setTimeout(() => startRound(match), ROUND_PAUSE_MS);
}

function finishMatch(match, winnerSid, forfeitBy = null) {
    if (match.done) return;
    match.done = true;
    clearTimeout(match.readyTimer);
    clearTimeout(match.nextTimer);
    const [a, b] = Object.values(match.players);
    const send = (me, opp) => {
        const s = lobby.get(me.sid);
        if (s) {
            s.emit("match_result", {
                matchId: match.id, outcome: me.sid === winnerSid ? "win" : "lose", forfeit: !!forfeitBy && forfeitBy !== me.sid, target: WIN_TARGET,
                you: { rounds: me.rounds, score: me.result ? me.result.score : 0 }, opp: { name: opp.name, rounds: opp.rounds, score: opp.result ? opp.result.score : 0 }
            });
            setStatus(s, "lobby");
        }
    };
    send(a, b);
    send(b, a);
    const w = match.players[winnerSid], l = otherOf(match, winnerSid);
    applyBattleStats(w && w.userId, l && l.userId).then(r => {
        if (!r) return;
        [[w, r.delta], [l, -r.delta]].forEach(([pl, d]) => { const sk = pl && lobby.get(pl.sid); if (sk) sk.emit("elo_change", { delta: d }); });
    });
    specEmit(match, { over: true, winner: w && w.name });
    // keep the match around briefly so a rematch can reuse the level
    setTimeout(() => matches.delete(match.id), 10 * 60 * 1000).unref();
}

function forfeit(match, sid) {
    if (match.done) return;
    const me = match.players[sid];
    const opp = otherOf(match, sid);
    me.left = true;
    const oppSocket = opp && lobby.get(opp.sid);
    if (oppSocket) oppSocket.emit("opp_left", { name: me.name });
    finishMatch(match, opp.sid, sid);
}

async function tryPairQueue() {
    while (queue.length >= 2) {
        const a = lobby.get(queue.shift());
        if (!a || a.data.status !== "queue") continue;
        // pair with the waiting player closest in ELO
        let best = -1, bestDiff = Infinity;
        queue.forEach((id, i) => { const c = lobby.get(id); if (c && c.data.status === "queue") { const d = Math.abs((c.data.elo || 1000) - (a.data.elo || 1000)); if (d < bestDiff) { bestDiff = d; best = i; } } });
        if (best === -1) { queue.length = 0; continue; }
        const b = lobby.get(queue.splice(best, 1)[0]);
        try {
            const level = await pickRandomLevel();
            if (!level) {
                [a, b].forEach(s => { s.emit("queue_error", { message: "No rated levels exist yet. Ask the admin to rate some levels!" }); setStatus(s, "lobby"); });
                continue;
            }
            createMatch(a, b, level);
        } catch (error) {
            console.error("Quick match error:", error);
            [a, b].forEach(s => { s.emit("queue_error", { message: "Could not start the match. Try again." }); setStatus(s, "lobby"); });
        }
    }
}

// ===========================================================================
// RANKED + 2v2 (v2 battles)
//
// One run each, no rounds: everybody plays the same RATED level with RUN_LIVES hearts. Your score is the % you reach (100% = you
// finished). Ranked is 1v1: the higher % wins and moves ranked points (RP). 2v2: the team whose two % add up higher wins (no RP).
// When you die while someone is still alive you spectate them until everyone is done - that only costs a few tiny
// messages (the other player's taps), never video. Nothing here sends per-frame data.
// ===========================================================================
const RUN_LIVES = 5;
const RM_PROGRESS_MS = 400;
const rqueue = [];                 // sockets waiting for a ranked match
const tqueue = [];                 // 2v2 queue entries: { sids: [socketId, ...] }
const parties = new Map();         // partyId -> { id, members: [socketId, socketId] }
const partyInvites = new Map();    // inviteId -> { id, from, to, timer }
const rmatches = new Map();        // matchId -> run match

function partyOf(sid) { for (const p of parties.values()) if (p.members.includes(sid)) return p; return null; }
function emitParty(p) {
    const names = p.members.map(id => (lobby.get(id) && lobby.get(id).data.name) || "?");
    p.members.forEach(id => { const s = lobby.get(id); if (s) s.emit("party_update", { partyId: p.id, members: names, queued: tqueue.some(e => e.sids.includes(id)) }); });
}
function leaveParty(sid, quiet) {
    const p = partyOf(sid); if (!p) return;
    removeFromTeamQueue(sid);
    parties.delete(p.id);
    p.members.forEach(id => { const s = lobby.get(id); if (!s) return; s.emit("party_update", { partyId: null, members: [], queued: false }); if (id !== sid && !quiet) s.emit("party_msg", { message: ((lobby.get(sid) && lobby.get(sid).data.name) || "Your partner") + " left the team." }); });
}
function removeFromTeamQueue(sid) {
    for (let i = tqueue.length - 1; i >= 0; i--) {
        if (!tqueue[i].sids.includes(sid)) continue;
        const e = tqueue.splice(i, 1)[0];
        e.sids.forEach(id => { const s = lobby.get(id); if (s && s.data.status === "queue") setStatus(s, "lobby"); if (s) s.emit("team_queue", { queued: false }); });
    }
}
function removeFromRankedQueue(sid) { const i = rqueue.indexOf(sid); if (i !== -1) rqueue.splice(i, 1); }

// Rated levels whose difficulty sits inside the players' rank range (widened until there are a few to spin). No video levels:
// videos are the one thing that costs real bandwidth, so they never appear in matches.
async function wheelLevels(rankIdxs) {
    let lo = Math.min(...rankIdxs), hi = Math.max(...rankIdxs), rows = [];
    for (let k = 0; k < 7; k++) {
        const diffs = DIFFICULTIES.slice(Math.max(0, lo), Math.min(DIFFICULTIES.length - 1, hi) + 1);
        const r = await pool.query(
            `SELECT id, name, difficulty FROM levels
             WHERE featured = TRUE AND difficulty = ANY($1::text[]) AND jsonb_typeof(level_data) = 'array' AND jsonb_array_length(level_data) >= 8
               AND COALESCE(decor::text, '') !~ '"kind":\\s*"video"'
             ORDER BY random() LIMIT 8`, [diffs]);
        rows = r.rows;
        if (rows.length >= 3 || (lo <= 0 && hi >= DIFFICULTIES.length - 1)) break;
        lo--; hi++;
    }
    return rows;
}
const runIdx = (m, sid) => m.order.indexOf(sid);
const runPlayers = m => m.order.map(sid => m.players[sid]);
const runEmit = (m, event, payload) => runPlayers(m).forEach(p => { const s = lobby.get(p.sid); if (s) s.emit(event, payload); });
const cleanBatch = d => ({
    h: (Array.isArray(d && d.h) ? d.h : []).slice(0, 80).map(x => Array.isArray(x) ? [clampInt(x[0], 0, 36e5), clampInt(x[1], 0, 20000), clampInt(x[2], 0, 3)] : [0, 0, 0]),
    w: (Array.isArray(d && d.w) ? d.w : []).slice(0, 40).map(x => clampInt(x, 0, 36e5)),
    t: Math.max(0, Math.min(36000, Number(d && d.t) || 0))
});

async function startRunMatch(kind, sockets, teamOf) {
    const players = sockets.map(s => ({ sid: s.id, name: s.data.name, userId: s.data.userId, rp: s.data.rp || 0 }));
    const rankIdxs = players.map(p => rankIdxOf(p.rp));
    const rows = await wheelLevels(rankIdxs);
    if (!rows.length) { sockets.forEach(s => { s.emit("rm_error", { message: "No rated levels exist yet. Ask the admin to rate some levels!" }); setStatus(s, "lobby"); }); return null; }
    const slices = []; while (slices.length < 8) rows.forEach(r => { if (slices.length < 8) slices.push(r); });
    const pick = crypto.randomInt(0, slices.length);
    const full = await pool.query("SELECT * FROM levels WHERE id = $1", [slices[pick].id]);
    if (!full.rows.length) { sockets.forEach(s => { s.emit("rm_error", { message: "Could not load the level. Try again." }); setStatus(s, "lobby"); }); return null; }
    const level = Object.assign(levelForMatch(publicLevel(full.rows[0], true)), { lives: RUN_LIVES });
    const lastNote = (level.data || []).reduce((m, t) => Math.max(m, Number(t.time) || 0), 1);                                   // what the game's % is measured against
    const endT = (level.data || []).reduce((m, t) => Math.max(m, (Number(t.time) || 0) + (Number(t.holdDuration) || 0)), lastNote);   // when the last hold ends
    const id = newId("r");
    const m = { id, kind, level, lastNote, endT, order: sockets.map(s => s.id), players: {}, started: false, done: false, goAt: 0, timers: [] };
    players.forEach((p, i) => { m.players[p.sid] = Object.assign(p, { team: teamOf ? teamOf[i] : i, ready: false, pct: 0, score: 0, lives: RUN_LIVES, result: null, watching: null, left: false, lastSeen: Date.now(), buf: { h: [], w: [], t: 0 } }); });
    rmatches.set(id, m);
    const info = players.map(p => ({ name: p.name, team: m.players[p.sid].team, rank: rankInfo(p.rp).name, rp: kind === "ranked" ? p.rp : undefined }));
    sockets.forEach((s, i) => {
        setStatus(s, "match", id);
        s.emit("rm_found", { matchId: id, kind, you: i, players: info, wheel: { slices: slices.map(x => ({ name: x.name, difficulty: x.difficulty })), pick }, level, lives: RUN_LIVES });
    });
    m.timers.push(setTimeout(() => { if (!m.started && !m.done) cancelRun(m, "Someone took too long to load the level."); }, 45000));
    return m;
}
function cancelRun(m, message) {
    if (m.done) return;
    m.done = true; m.timers.forEach(clearTimeout); m.timers = [];
    runPlayers(m).forEach(p => { const s = lobby.get(p.sid); if (s) { s.emit("rm_cancel", { matchId: m.id, message }); setStatus(s, "lobby"); } });
    rmatches.delete(m.id);
}
function beginRun(m) {
    m.started = true; m.goAt = Date.now();
    runEmit(m, "rm_go", { matchId: m.id, countdown: 3 });
    m.timers.push(setTimeout(() => forceFinishAll(m, "TIME"), (m.endT + 30) * 1000));
    m.timers.push(setInterval(() => {   // somebody went quiet (closed the tab, lost connection): they are out at the % they had
        const now = Date.now();
        runPlayers(m).forEach(p => { if (!p.result && now - p.lastSeen > 25000) finishPlayer(m, p, { completed: false, reason: "LEFT", left: true }); });
    }, 5000));
}
function forceFinishAll(m, reason) { runPlayers(m).forEach(p => { if (!p.result) finishPlayer(m, p, { completed: false, reason }); }); }

// what % can a player honestly have after this long? (the level runs in real time, so claiming more than the clock allows is ignored)
function pctCap(m) { const secs = (Date.now() - m.goAt) / 1000 + 1; return Math.max(0, Math.min(100, Math.floor(secs / Math.max(1, m.lastNote) * 100) + 8)); }

function finishPlayer(m, p, d) {
    if (m.done || p.result) return;
    const completed = !!d.completed && (Date.now() - m.goAt) / 1000 >= m.lastNote * 0.9;   // you can't finish a level faster than it plays
    const pct = completed ? 100 : Math.max(p.pct, Math.min(99, clampInt(d.pct, 0, 99), pctCap(m)));
    p.pct = pct;
    p.result = { pct, completed, score: Math.min(clampInt(d.score, 0, 1e9), Math.max(p.score, 0) + 1e6), reason: String(d.reason || "").slice(0, 30), left: !!d.left };
    if (d.left) p.left = true;
    runEmit(m, "rm_state", { i: runIdx(m, p.sid), pct, done: true, completed, reason: p.result.reason });
    if (p.left && m.kind === "ranked") {   // walking out of a ranked match ends it on the spot: the other player wins
        runPlayers(m).forEach(x => { if (!x.result) x.result = { pct: x.pct, completed: false, score: x.score, reason: "OPPONENT LEFT", left: false }; });
        return finishRun(m);
    }
    // everyone who was watching this player moves on to someone still alive
    runPlayers(m).forEach(w => { if (w.result && w.watching === p.sid) { w.watching = null; assignWatch(m, w); } });
    if (runPlayers(m).every(x => x.result)) return finishRun(m);
    assignWatch(m, p);
}
// a finished player watches someone who is still playing (a teammate first)
function assignWatch(m, w, wantedIdx) {
    const s = lobby.get(w.sid); if (!s || !w.result || m.done) return;
    const alive = runPlayers(m).filter(x => !x.result && x.sid !== w.sid);
    if (!alive.length) { s.emit("rm_spectate", { i: -1 }); return; }
    const t = (wantedIdx !== undefined && alive.find(x => runIdx(m, x.sid) === wantedIdx)) || alive.find(x => x.team === w.team) || alive[0];
    w.watching = t.sid;
    s.emit("rm_spectate", { i: runIdx(m, t.sid), name: t.name, h: t.buf.h, w: t.buf.w, t: t.buf.t });
}

async function applyRankedResult(m, winner, loser) {
    try {
        const r = await pool.query("SELECT id, rank_rp FROM users WHERE id = ANY($1::uuid[])", [[winner.userId, loser.userId]]);
        const w = r.rows.find(x => x.id === winner.userId), l = r.rows.find(x => x.id === loser.userId);
        if (!w || !l) return null;
        const exp = 1 / (1 + Math.pow(10, (l.rank_rp - w.rank_rp) / 400));
        const bonus = doubleRpOn() ? 2 : 1;   // Thanksgiving weekend: wins are worth double (losses are unchanged)
        const delta = Math.max(8, Math.min(38, Math.round(40 * (1 - exp)))) * bonus;
        const nw = (await pool.query("UPDATE users SET rank_rp = rank_rp + $2, ranked_wins = ranked_wins + 1, battle_wins = battle_wins + 1 WHERE id = $1 RETURNING rank_rp", [w.id, delta])).rows[0].rank_rp;
        const nl = (await pool.query("UPDATE users SET rank_rp = GREATEST(0, rank_rp - $2), ranked_losses = ranked_losses + 1, battle_losses = battle_losses + 1 WHERE id = $1 RETURNING rank_rp", [l.id, delta])).rows[0].rank_rp;
        return { [w.id]: { before: w.rank_rp, after: nw }, [l.id]: { before: l.rank_rp, after: nl } };
    } catch (e) { console.error("ranked result", e); return null; }
}
async function finishRun(m) {
    if (m.done) return;
    m.done = true; m.timers.forEach(clearTimeout); m.timers.forEach(clearInterval); m.timers = [];
    const ps = runPlayers(m);
    const teams = [0, 1].map(t => { const mem = ps.filter(p => p.team === t); return { pct: mem.reduce((a, p) => a + p.result.pct, 0), score: mem.reduce((a, p) => a + p.result.score, 0), n: mem.length }; });
    // a ranked player who walked out / vanished loses outright, whatever the %
    const leaver = m.kind === "ranked" ? ps.find(p => p.result.left) : null;
    let winTeam = null;
    if (leaver) winTeam = 1 - leaver.team;
    else if (teams[0].pct !== teams[1].pct) winTeam = teams[0].pct > teams[1].pct ? 0 : 1;
    else if (teams[0].score !== teams[1].score) winTeam = teams[0].score > teams[1].score ? 0 : 1;
    let rp = null;
    if (m.kind === "ranked" && winTeam !== null && ps.every(p => p.userId)) rp = await applyRankedResult(m, ps.find(p => p.team === winTeam), ps.find(p => p.team !== winTeam));
    else if (m.kind === "team" && winTeam !== null) {
        const win = ps.filter(p => p.team === winTeam && p.userId).map(p => p.userId), lose = ps.filter(p => p.team !== winTeam && p.userId).map(p => p.userId);
        try { if (win.length) await pool.query("UPDATE users SET battle_wins = battle_wins + 1 WHERE id = ANY($1::uuid[])", [win]); if (lose.length) await pool.query("UPDATE users SET battle_losses = battle_losses + 1 WHERE id = ANY($1::uuid[])", [lose]); } catch (e) { console.error("team stats", e); }
    }
    const list = ps.map(p => ({ name: p.name, team: p.team, pct: p.result.pct, score: p.result.score, completed: p.result.completed, reason: p.result.reason }));
    ps.forEach((p, i) => {
        const s = lobby.get(p.sid); if (!s) return;
        const mine = rp && p.userId && rp[p.userId];
        s.emit("rm_result", { matchId: m.id, kind: m.kind, you: i, team: p.team, outcome: winTeam === null ? "draw" : winTeam === p.team ? "win" : "lose", forfeit: !!leaver && leaver.team !== p.team, players: list, teams,
            rp: mine ? { before: mine.before, after: mine.after, delta: mine.after - mine.before, rank: rankInfo(mine.after), oldRank: rankInfo(mine.before) } : null, level: m.level.name });
        if (mine) s.data.rp = mine.after;
        setStatus(s, "lobby");
    });
    setTimeout(() => rmatches.delete(m.id), 60000).unref();
}

async function pairRanked() {
    for (let guard = 0; guard < 20 && rqueue.length >= 2; guard++) {
        const live = rqueue.map(id => lobby.get(id)).filter(s => s && s.data.status === "queue");
        rqueue.length = 0; live.forEach(s => rqueue.push(s.id));
        if (live.length < 2) return;
        // a random opponent (never yourself on another tab)
        const a = live[crypto.randomInt(0, live.length)];
        const others = live.filter(s => s !== a && s.data.userId !== a.data.userId);
        if (!others.length) return;
        const b = others[crypto.randomInt(0, others.length)];
        removeFromRankedQueue(a.id); removeFromRankedQueue(b.id);
        try { await startRunMatch("ranked", [a, b]); }
        catch (e) { console.error("ranked pair", e); [a, b].forEach(s => { s.emit("rm_error", { message: "Could not start the match. Try again." }); setStatus(s, "lobby"); }); }
    }
}
// two teams of two: pre-made pairs stay together, single players are paired up with each other
async function pairTeams() {
    for (let guard = 0; guard < 10; guard++) {
        for (let i = tqueue.length - 1; i >= 0; i--) { const e = tqueue[i]; if (!e.sids.every(id => lobby.get(id) && lobby.get(id).data.status === "queue")) tqueue.splice(i, 1); }
        const duos = tqueue.filter(e => e.sids.length === 2), solos = tqueue.filter(e => e.sids.length === 1);
        const teams = duos.map(e => e.sids.slice());
        for (let i = 0; i + 1 < solos.length; i += 2) teams.push([solos[i].sids[0], solos[i + 1].sids[0]]);
        if (teams.length < 2) return;
        const [t1, t2] = teams;
        [...t1, ...t2].forEach(id => removeFromTeamQueue(id));
        const socks = [...t1, ...t2].map(id => lobby.get(id));
        if (socks.some(s => !s)) continue;
        socks.forEach(s => setStatus(s, "queue"));
        try { await startRunMatch("team", socks, [0, 0, 1, 1]); }
        catch (e) { console.error("team pair", e); socks.forEach(s => { s.emit("rm_error", { message: "Could not start the match. Try again." }); setStatus(s, "lobby"); }); }
    }
}

// ---------------------------------------------------------------------------
// live streams: the streamer's browser sends video/audio straight to each viewer (WebRTC); the server only
// relays the handshake (signaling), keeps the live list, and carries chat. Nothing is recorded server-side -
// the streamer records locally and downloads the file when the stream ends.
// ---------------------------------------------------------------------------
const streams = new Map();            // id -> { id, hostSocket, userId, username, title, levelName, startedAt, viewers:Set, chat:[] }
const MAX_STREAM_VIEWERS = Math.max(1, Math.min(30, Number(process.env.MAX_STREAM_VIEWERS) || 8));
const streamPublic = st => ({ id: st.id, username: st.username, title: st.title, levelName: st.levelName, startedAt: st.startedAt, viewers: st.viewers.size, format: st.format, chatOn: st.chatOn });
const streamList = () => [...streams.values()].map(streamPublic).sort((a, b) => b.viewers - a.viewers || a.startedAt - b.startedAt);
function endStream(st, reason) {
    if (!streams.has(st.id)) return;
    streams.delete(st.id);
    io.to("stream:" + st.id).emit("stream_ended", { id: st.id, reason: reason || "The stream ended." });
    io.in("stream:" + st.id).socketsLeave("stream:" + st.id);
    io.emit("streams_changed", streamList());
}
// ---------------------------------------------------------------------------
// published stream recordings (VODs): the streamer uploads the file after the stream; anyone can rewatch it.
// A view counts once per viewer per day; "Popular" sorts by views, "Most liked" by likes.
// ---------------------------------------------------------------------------
const VOD_MAX_BYTES = 60 * 1024 * 1024, VOD_MAX_PER_USER = 10;
const vodRow = (v, liked) => ({ thumb: v.has_thumb ? "/api/vods/" + Number(v.id) + "/thumb" : null, id: Number(v.id), username: v.username, title: v.title, levelLabel: v.level_label, format: v.format, duration: v.duration, size: v.size, views: v.views, likes: v.likes || 0, liked: !!liked, createdAt: v.created_at });
app.get("/api/vods", async (req, res) => {
    try {
        const sort = String(req.query.sort || "recent");
        const order = sort === "popular" ? "v.views DESC, v.created_at DESC" : sort === "liked" ? "likes DESC, v.created_at DESC" : "v.created_at DESC";
        const me = optionalUserId(req);
        const r = await pool.query(`SELECT v.id, v.username, v.title, v.level_label, v.format, v.duration, v.size, v.views, v.created_at, (v.thumb IS NOT NULL) AS has_thumb,
                (SELECT COUNT(*) FROM vod_likes k WHERE k.vod_id = v.id)::int AS likes,
                EXISTS (SELECT 1 FROM vod_likes k WHERE k.vod_id = v.id AND k.user_id = $1) AS liked
            FROM vods v ORDER BY ${order} LIMIT 50`, [me]);
        res.json({ success: true, vods: r.rows.map(v => vodRow(v, v.liked)) });
    } catch (e) { console.error("vods list", e); res.status(500).json({ success: false, message: "Could not load recordings" }); }
});
app.post("/api/vods", authenticate, rateLimit("vodpub", 8, 60 * 60 * 1000), express.raw({ type: () => true, limit: "62mb" }), async (req, res) => {
    try {
        if (await isMuted(req.auth.userId)) return res.status(403).json({ success: false, message: "You are muted." });
        const buf = req.body;
        if (!Buffer.isBuffer(buf) || buf.length < 1000) return res.status(400).json({ success: false, message: "That recording is empty." });
        if (buf.length > VOD_MAX_BYTES) return res.status(413).json({ success: false, message: "Recording is over 60 MB. Download it instead." });
        const have = await pool.query("SELECT COUNT(*)::int AS n FROM vods WHERE user_id = $1", [req.auth.userId]);
        if (have.rows[0].n >= VOD_MAX_PER_USER) return res.status(400).json({ success: false, message: "You can keep " + VOD_MAX_PER_USER + " recordings. Delete one first." });
        const dec = h => { try { return decodeURIComponent(String(req.headers[h] || "")); } catch { return ""; } };
        const mime = /^video\/(webm|mp4)/.test(dec("x-mime")) ? dec("x-mime").split(";")[0] : "video/webm";
        const title = dec("x-title").trim().slice(0, 60) || (req.auth.username + "'s stream");
        const format = dec("x-format") === "wide" ? "wide" : "short";
        const dur = clampInt(dec("x-duration"), 0, 86400, 0);
        const ins = await pool.query("INSERT INTO vods (user_id, username, title, level_label, format, duration, size, mime) VALUES ($1,$2,$3,$4,$5,$6,$7,$8) RETURNING id",
            [req.auth.userId, req.auth.username, title, dec("x-level").slice(0, 60), format, dur, buf.length, mime]);
        await pool.query("INSERT INTO vod_blobs (vod_id, data) VALUES ($1, $2)", [ins.rows[0].id, buf]);
        res.json({ success: true, id: Number(ins.rows[0].id) });
    } catch (e) { console.error("vod publish", e); res.status(500).json({ success: false, message: "Could not publish the recording" }); }
});
app.get("/api/vods/:id/video", async (req, res) => {
    try {
        const id = clampInt(req.params.id, 1, 9e15, 0);
        const m = await pool.query("SELECT size, mime FROM vods WHERE id = $1", [id]);
        if (!m.rows.length) return res.status(404).end();
        const size = m.rows[0].size;
        res.set({ "Content-Type": m.rows[0].mime, "Accept-Ranges": "bytes", "Cache-Control": "public, max-age=86400", "Access-Control-Allow-Origin": "*" });
        const rng = /bytes=(\d*)-(\d*)/.exec(req.headers.range || "");
        let start = 0, end = size - 1;
        if (rng) {
            start = rng[1] ? parseInt(rng[1], 10) : 0; end = rng[2] ? Math.min(parseInt(rng[2], 10), size - 1) : Math.min(size - 1, start + 2 * 1024 * 1024 - 1);
            if (start > end || start >= size) return res.status(416).set("Content-Range", "bytes */" + size).end();
        }
        const part = await pool.query("SELECT substring(data FROM $2 FOR $3) AS chunk FROM vod_blobs WHERE vod_id = $1", [id, start + 1, end - start + 1]);
        if (!part.rows.length) return res.status(404).end();
        if (rng) res.status(206).set("Content-Range", `bytes ${start}-${end}/${size}`);
        res.set("Content-Length", end - start + 1);
        res.end(part.rows[0].chunk);
    } catch (e) { console.error("vod video", e); res.status(500).end(); }
});
app.post("/api/vods/:id/view", async (req, res) => {
    try {
        const id = clampInt(req.params.id, 1, 9e15, 0), me = optionalUserId(req);
        const key = (me || "ip:" + (req.ip || "")) + ":" + new Date().toISOString().slice(0, 10);
        const ins = await pool.query("INSERT INTO vod_views (vod_id, viewer_key) SELECT id, $2 FROM vods WHERE id = $1 ON CONFLICT DO NOTHING RETURNING 1", [id, key]);
        if (ins.rows.length) await pool.query("UPDATE vods SET views = views + 1 WHERE id = $1", [id]);
        const v = await pool.query("SELECT views FROM vods WHERE id = $1", [id]);
        res.json({ success: true, views: v.rows[0] ? v.rows[0].views : 0 });
    } catch (e) { res.status(500).json({ success: false }); }
});
app.post("/api/vods/:id/like", authenticate, rateLimit("vlike", 200, 60 * 60 * 1000), async (req, res) => {
    try {
        const id = clampInt(req.params.id, 1, 9e15, 0);
        const ex = await pool.query("DELETE FROM vod_likes WHERE vod_id = $1 AND user_id = $2 RETURNING 1", [id, req.auth.userId]);
        let liked = false;
        if (!ex.rows.length) {
            const ins = await pool.query("INSERT INTO vod_likes (vod_id, user_id) SELECT id, $2 FROM vods WHERE id = $1 ON CONFLICT DO NOTHING RETURNING 1", [id, req.auth.userId]);
            if (!ins.rows.length) return res.status(404).json({ success: false, message: "Recording not found" });
            liked = true;
        }
        const n = await pool.query("SELECT COUNT(*)::int AS n FROM vod_likes WHERE vod_id = $1", [id]);
        res.json({ success: true, liked, likes: n.rows[0].n });
    } catch (e) { res.status(500).json({ success: false, message: "Could not like that" }); }
});
app.delete("/api/vods/:id", authenticate, async (req, res) => {
    try {
        const admin = await checkAdmin(req.auth.userId), id = clampInt(req.params.id, 1, 9e15, 0);
        const r = await pool.query("DELETE FROM vods WHERE id = $1 AND ($2 OR user_id = $3) RETURNING id", [id, admin, req.auth.userId]);
        if (!r.rows.length) return res.status(404).json({ success: false, message: "Not found" });
        res.json({ success: true });
    } catch (e) { res.status(500).json({ success: false, message: "Could not delete" }); }
});

app.get("/api/streams", (req, res) => res.json({ success: true, streams: [...streams.values()].map(st => Object.assign(streamPublic(st), { thumb: st.thumb || null })).sort((a, b) => b.viewers - a.viewers || a.startedAt - b.startedAt) }));
app.put("/api/vods/:id/thumb", authenticate, express.raw({ type: () => true, limit: "200kb" }), async (req, res) => {
    try {
        if (!Buffer.isBuffer(req.body) || req.body.length < 200 || req.body.length > 180000) return res.status(400).json({ success: false, message: "Bad picture" });
        const r = await pool.query("UPDATE vods SET thumb = $3 WHERE id = $1 AND user_id = $2 RETURNING id", [clampInt(req.params.id, 1, 9e15, 0), req.auth.userId, req.body]);
        res.json({ success: r.rows.length > 0 });
    } catch (e) { res.status(500).json({ success: false }); }
});
app.get("/api/vods/:id/thumb", async (req, res) => {
    try {
        const r = await pool.query("SELECT thumb FROM vods WHERE id = $1", [clampInt(req.params.id, 1, 9e15, 0)]);
        if (!r.rows.length || !r.rows[0].thumb) return res.status(404).end();
        res.set({ "Content-Type": "image/jpeg", "Cache-Control": "public, max-age=86400" }).send(r.rows[0].thumb);
    } catch (e) { res.status(500).end(); }
});
app.get("/api/streams/config", (req, res) => {
    const iceServers = [{ urls: "stun:stun.l.google.com:19302" }, { urls: "stun:stun1.l.google.com:19302" }];
    if (process.env.TURN_URL) iceServers.push({ urls: String(process.env.TURN_URL).split(","), username: process.env.TURN_USER || "", credential: process.env.TURN_PASS || "" });
    res.json({ success: true, iceServers, maxViewers: MAX_STREAM_VIEWERS });
});

const liveRuns = new Map();   // userId -> the run they are playing right now (for friends to spectate)
io.engine.on("connection", raw => raw.on("packetCreate", p => { if (p && p.data) bwAdd("live", (typeof p.data === "string" ? Buffer.byteLength(p.data) : (p.data.length || p.data.byteLength || 0)) + 8); }));
io.on("connection", socket => {
    lobby.set(socket.id, socket);
    socket.emit("voice_count", (io.sockets.adapter.rooms.get("voice:global") || { size: 0 }).size);
    socket.emit("welcome", { id: socket.id, name: socket.data.name, registered: !!socket.data.userId });
    schedulePresence();

    socket.on("presence_request", () => schedulePresence());

    // --- spectating ---
    socket.on("spectate_list", () => {
        socket.emit("spectate_matches", [...matches.values()].filter(m => m.started && !m.done).slice(0, 20).map(m => {
            const [a, b] = Object.values(m.players);
            return { matchId: m.id, a: a.name, b: b.name, round: m.round, scoreA: a.rounds, scoreB: b.rounds, level: m.level.name };
        }));
    });
    socket.on("spectate_join", payload => {
        const m = matches.get(String(payload && payload.matchId));
        if (!m || m.done || m.players[socket.id]) return socket.emit("spectate_failed", { message: "That match is over." });
        socket.rooms.forEach(r => { if (String(r).startsWith("spec:")) socket.leave(r); });
        socket.join("spec:" + m.id);
        specEmit(m);
    });
    socket.on("spectate_leave", () => socket.rooms.forEach(r => { if (String(r).startsWith("spec:")) socket.leave(r); }));

    // --- globe: see where other players are on the same level ---
    const globePresence = async room => {
        try { const socks = await io.in(room).fetchSockets(); io.to(room).emit("globe_presence", { count: socks.length, names: socks.map(x => x.data.name).slice(0, 12) }); } catch (e) {}
    };
    const leaveGlobe = () => { const rooms = [...socket.rooms].filter(r => String(r).startsWith("globe:")); rooms.forEach(r => socket.leave(r)); rooms.forEach(r => globePresence(r)); };
    socket.on("globe_join", async payload => {
        leaveGlobe();
        if (payload && isUuid(String(payload.levelId))) { const room = "globe:" + payload.levelId; socket.join(room); globePresence(room); }
    });
    socket.on("globe_leave", leaveGlobe);
    socket.on("disconnecting", () => { [...socket.rooms].filter(r => String(r).startsWith("globe:")).forEach(r => setTimeout(() => globePresence(r), 200)); });
    socket.on("globe_tap", payload => {
        const now = Date.now();
        if (socket.data.lastGlobe && now - socket.data.lastGlobe < 80) return;   // ~12 taps/s max
        socket.data.lastGlobe = now;
        if (!payload || !isUuid(String(payload.levelId))) return;
        socket.to("globe:" + payload.levelId).volatile.emit("globe_tap", { name: socket.data.name, idx: clampInt(payload.idx, 0, 100000), lane: clampInt(payload.lane, 0, 3) });
    });

    // --- live streams ---
    const myStream = () => [...streams.values()].find(x => x.hostSocket === socket.id);
    const leaveStreams = () => {
        [...socket.rooms].filter(r => String(r).startsWith("stream:")).forEach(r => {
            const st = streams.get(String(r).slice(7)); socket.leave(r);
            if (st && st.viewers.delete(socket.id)) {
                const host = lobby.get(st.hostSocket); if (host) host.emit("stream_viewer_left", { viewerId: socket.id });
                io.to("stream:" + st.id).emit("stream_viewers", { id: st.id, count: st.viewers.size }); io.emit("streams_changed", streamList());
            }
        });
    };
    socket.on("stream_start", async payload => {
        try {
            if (!socket.data.userId) return socket.emit("stream_error", { message: "Log in to go live." });
            if (await isMuted(socket.data.userId)) return socket.emit("stream_error", { message: "You are muted, so you can't stream." });
            if (myStream()) return socket.emit("stream_error", { message: "You are already live." });
            for (const x of streams.values()) if (x.userId === socket.data.userId) endStream(x, "The streamer started again somewhere else.");
            const id = crypto.randomBytes(5).toString("hex");
            const title = String(payload && payload.title || "").trim().slice(0, 60) || (socket.data.name + "'s stream");
            const st = { id, hostSocket: socket.id, userId: socket.data.userId, username: socket.data.name, title, levelName: String(payload && payload.levelName || "").slice(0, 60), startedAt: Date.now(), viewers: new Set(), chat: [], format: payload && payload.format === "wide" ? "wide" : "short", chatOn: !(payload && payload.chatOn === false) };
            streams.set(id, st);
            socket.join("stream:" + id);
            st.key = crypto.randomBytes(12).toString("hex");
            socket.emit("stream_started", Object.assign(streamPublic(st), { key: st.key }));
            io.emit("streams_changed", streamList());
        } catch (e) { console.error("stream_start", e); socket.emit("stream_error", { message: "Could not start the stream." }); }
    });
    // --- live run spectating (friends only): a runner relays their hits, spectators replay them a moment later ---
    const liveEnd = () => { const r = liveRuns.get(socket.data.userId); if (r && r.sid === socket.id) { liveRuns.delete(socket.data.userId); io.to("run:" + r.userId).emit("run_end", { userId: r.userId, died: null, end: 0, quit: true }); } };
    socket.on("run_start", payload => {
        if (!socket.data.userId || !payload || !isUuid(String(payload.levelId || ""))) return;
        const r = { sid: socket.id, userId: socket.data.userId, username: socket.data.name, levelId: String(payload.levelId), levelName: String(payload.levelName || "").slice(0, 60),
            salt: Number.isFinite(Number(payload.salt)) ? Number(payload.salt) >>> 0 : 0, started: Date.now(), t: 0, h: [], w: [], seen: Date.now() };
        liveRuns.set(r.userId, r);
        io.to("run:" + r.userId).emit("run_start", { userId: r.userId, levelId: r.levelId, levelName: r.levelName, salt: r.salt });
    });
    socket.on("run_batch", payload => {
        const r = liveRuns.get(socket.data.userId); if (!r || r.sid !== socket.id || !payload) return;
        const h = (Array.isArray(payload.h) ? payload.h : []).slice(0, 60).filter(e => Array.isArray(e) && e.length === 3).map(e => [Number(e[0]) | 0, Number(e[1]) | 0, clampInt(e[2], 0, 3, 0)]);
        const w = (Array.isArray(payload.w) ? payload.w : []).slice(0, 30).map(x => Number(x) | 0);
        const t = Math.max(0, Math.min(3600, Number(payload.t) || 0));
        if (r.h.length < 8000) r.h.push(...h); if (r.w.length < 2000) r.w.push(...w); r.t = t; r.seen = Date.now();
        io.to("run:" + r.userId).emit("run_batch", { userId: r.userId, h, w, t });
    });
    socket.on("run_end", payload => {
        const r = liveRuns.get(socket.data.userId); if (!r || r.sid !== socket.id) return;
        liveRuns.delete(r.userId);
        io.to("run:" + r.userId).emit("run_end", { userId: r.userId, died: payload && typeof payload.died === "string" ? payload.died.slice(0, 30) : null, end: Math.max(0, Number(payload && payload.end) | 0), completed: !!(payload && payload.completed) });
    });
    socket.on("run_list", async () => {
        try {
            if (!socket.data.userId) return socket.emit("run_list", { runs: [] });
            const fr = (await pool.query(`SELECT CASE WHEN user_id = $1 THEN friend_id ELSE user_id END AS fid FROM friendships WHERE status = 'accepted' AND (user_id = $1 OR friend_id = $1)`, [socket.data.userId])).rows.map(x => x.fid);
            const now = Date.now();
            socket.emit("run_list", { runs: fr.map(id => liveRuns.get(id)).filter(r => r && now - r.seen < 15000).map(r => ({ userId: r.userId, username: r.username, levelId: r.levelId, levelName: r.levelName, t: r.t })) });
        } catch (e) { socket.emit("run_list", { runs: [] }); }
    });
    socket.on("run_watch", async payload => {
        try {
            const uid = payload && String(payload.userId || ""); if (!isUuid(uid) || !socket.data.userId) return;
            const r = liveRuns.get(uid);
            if (!r || Date.now() - r.seen > 15000) return socket.emit("run_watching", { error: "They are not in a run right now." });
            const ok = (await pool.query(`SELECT 1 FROM friendships WHERE status = 'accepted' AND ((user_id = $1 AND friend_id = $2) OR (user_id = $2 AND friend_id = $1))`, [socket.data.userId, uid])).rows.length || await checkAdmin(socket.data.userId);
            if (!ok) return socket.emit("run_watching", { error: "Only friends can watch your runs." });
            for (const room of socket.rooms) if (room.startsWith("run:")) socket.leave(room);
            socket.join("run:" + uid);
            socket.emit("run_watching", { userId: uid, username: r.username, levelId: r.levelId, levelName: r.levelName, salt: r.salt, t: r.t, h: r.h.slice(-4000), w: r.w.slice(-1000) });
        } catch (e) { socket.emit("run_watching", { error: "Could not start watching." }); }
    });
    socket.on("run_unwatch", () => { for (const room of socket.rooms) if (room.startsWith("run:")) socket.leave(room); });
    socket.on("disconnect", liveEnd);
    // --- shared-level editing: live cursors for the people on the same draft ---
    socket.on("draft_join", async payload => {
        try {
            const id = payload && String(payload.id || "");
            if (!isUuid(id) || !socket.data.userId) return;
            const d = (await pool.query("SELECT owner_id, verifier_id, collaborators FROM drafts WHERE id = $1", [id])).rows[0];
            if (!d || !draftRole(d, socket.data.userId)) return;
            for (const r of socket.rooms) if (r.startsWith("draft:") && r !== "draft:" + id) { socket.leave(r); socket.to(r).emit("draft_peer_leave", { id: socket.id }); }
            socket.join("draft:" + id);
            const peers = [];
            for (const sid of (io.sockets.adapter.rooms.get("draft:" + id) || [])) { if (sid === socket.id) continue; const o = io.sockets.sockets.get(sid); if (o) peers.push({ id: sid, name: o.data.name }); }
            socket.emit("draft_peers", { draftId: id, peers });
            socket.to("draft:" + id).emit("draft_peer_join", { id: socket.id, name: socket.data.name });
        } catch (e) { /* ignore */ }
    });
    socket.on("draft_leave", () => { for (const r of socket.rooms) if (r.startsWith("draft:")) { socket.leave(r); socket.to(r).emit("draft_peer_leave", { id: socket.id }); } });
    socket.on("draft_cursor", payload => {
        const room = [...socket.rooms].find(r => r.startsWith("draft:")); if (!room || !payload) return;
        const now = Date.now(); if (socket.data.lastCur && now - socket.data.lastCur < 50) return; socket.data.lastCur = now;
        const lane = Number(payload.lane), time = Number(payload.time), ph = Number(payload.playhead);
        socket.to(room).emit("draft_cursor", { id: socket.id, name: socket.data.name, lane: Number.isFinite(lane) ? Math.max(-1, Math.min(3, Math.round(lane))) : -1,
            time: Number.isFinite(time) ? Math.max(0, Math.min(3600, time)) : 0, playhead: Number.isFinite(ph) ? Math.max(0, Math.min(3600, ph)) : 0 });
    });
    socket.on("disconnecting", () => { for (const r of socket.rooms) if (r.startsWith("draft:")) socket.to(r).emit("draft_peer_leave", { id: socket.id }); });
    socket.on("stream_thumb", img => {
        const st = myStream(); if (!st || typeof img !== "string" || !/^data:image\/jpeg;base64,/.test(img) || img.length > 70000) return;
        st.thumb = img;
    });
    socket.on("stream_update", payload => {
        const st = myStream(); if (!st) return;
        if (payload && typeof payload.levelName === "string") st.levelName = payload.levelName.slice(0, 60);
        if (payload && typeof payload.title === "string" && payload.title.trim()) st.title = payload.title.trim().slice(0, 60);
        if (payload && typeof payload.chatOn === "boolean" && payload.chatOn !== st.chatOn) { st.chatOn = payload.chatOn; io.to("stream:" + st.id).emit("stream_chatmode", { id: st.id, chatOn: st.chatOn }); }
        io.emit("streams_changed", streamList());
    });
    socket.on("stream_end", async payload => {
        const st = payload && payload.id ? streams.get(String(payload.id)) : myStream();
        if (!st) return;
        if (st.hostSocket !== socket.id) {
            if (!socket.data.userId || !(await checkAdmin(socket.data.userId))) return;
            adminLog(socket.data.name, "stream_end", st.username, st.title);
            return endStream(st, "An admin ended this stream.");
        }
        endStream(st, "The streamer ended the stream.");
    });
    socket.on("stream_join", payload => {
        const st = streams.get(String(payload && payload.id || ""));
        if (!st) return socket.emit("stream_error", { message: "That stream is over." });
        if (st.hostSocket === socket.id) return;
        if (!st.viewers.has(socket.id) && st.viewers.size >= MAX_STREAM_VIEWERS) return socket.emit("stream_error", { message: "This stream is full (" + MAX_STREAM_VIEWERS + " viewers)." });
        leaveStreams();
        socket.join("stream:" + st.id);
        st.viewers.add(socket.id);
        socket.emit("stream_joined", Object.assign(streamPublic(st), { hostId: st.hostSocket, chat: st.chat.slice(-40) }));
        const host = lobby.get(st.hostSocket); if (host) host.emit("stream_viewer", { viewerId: socket.id, name: socket.data.name });
        io.to("stream:" + st.id).emit("stream_viewers", { id: st.id, count: st.viewers.size });
        io.emit("streams_changed", streamList());
    });
    socket.on("stream_leave", leaveStreams);
    // relays WebRTC offers/answers/ICE between the streamer and one viewer (only inside the same stream)
    socket.on("stream_signal", payload => {
        const to = lobby.get(String(payload && payload.to || "")); if (!to || !payload.data) return;
        const mine = myStream(), theirs = [...streams.values()].find(x => x.hostSocket === to.id);
        const ok = (mine && mine.viewers.has(to.id)) || (theirs && theirs.viewers.has(socket.id));
        if (!ok) return;
        const size = JSON.stringify(payload.data).length; if (size > 20000) return;
        to.emit("stream_signal", { from: socket.id, data: payload.data });
    });
    socket.on("stream_chat", async payload => {
        try {
            const st = streams.get(String(payload && payload.id || ""));
            if (!st || !(st.hostSocket === socket.id || st.viewers.has(socket.id))) return;
            if (!socket.data.userId) return socket.emit("stream_error", { message: "Log in to chat." });
            const now = Date.now(); if (socket.data.lastStreamChat && now - socket.data.lastStreamChat < 700) return; socket.data.lastStreamChat = now;
            if (await isMuted(socket.data.userId)) return socket.emit("stream_error", { message: "You are muted." });
            const text = String(payload.text || "").trim().slice(0, 200); if (!text) return;
            const msg = { user: socket.data.name, text, ts: now, host: st.hostSocket === socket.id };
            st.chat.push(msg); if (st.chat.length > 80) st.chat.shift();
            io.to("stream:" + st.id).emit("stream_chat", Object.assign({ id: st.id }, msg));
        } catch (e) {}
    });
    socket.on("stream_list", () => socket.emit("stream_list", streamList()));
    // a dropped streamer gets 45 s to come back (school Wi-Fi hiccups) before the stream is closed
    socket.on("disconnecting", () => {
        const st = myStream();
        if (st) {
            st.hostSocket = null; io.to("stream:" + st.id).emit("stream_host_wait", { id: st.id });
            clearTimeout(st.grace); st.grace = setTimeout(() => endStream(st, "The streamer disconnected."), 45000);
        }
        leaveStreams();
    });
    socket.on("stream_resume", payload => {
        const st = streams.get(String(payload && payload.id || ""));
        if (!st || !socket.data.userId || st.userId !== socket.data.userId || st.key !== String(payload.key || "")) return socket.emit("stream_error", { message: "Your stream was closed.", gone: true });
        clearTimeout(st.grace); st.hostSocket = socket.id; socket.join("stream:" + st.id);
        socket.emit("stream_started", Object.assign(streamPublic(st), { key: st.key, resumed: true }));
        io.to("stream:" + st.id).emit("stream_host_changed", { id: st.id, hostId: socket.id });
        st.viewers.forEach(v => socket.emit("stream_viewer", { viewerId: v }));
    });
    // fallback for networks that block peer-to-peer video: the streamer's video travels through the server
    socket.on("stream_relay", payload => {
        const st = streams.get(String(payload && payload.id || "")); if (!st || !st.viewers.has(socket.id)) return;
        if (payload.on) socket.join("relay:" + st.id); else socket.leave("relay:" + st.id);
        const host = st.hostSocket && lobby.get(st.hostSocket); if (host && payload.on) host.emit("stream_relay_need", { id: st.id });
    });
    socket.on("stream_chunk", payload => {
        const st = streams.get(String(payload && payload.id || "")); if (!st || st.hostSocket !== socket.id || !payload.buf) return;
        socket.to("relay:" + st.id).emit("stream_chunk", { id: st.id, init: !!payload.init, buf: payload.buf });
    });
    // global voice room: tiny PCM frames relayed through the server (works wherever websockets/polling work)
    const voiceMembers = async () => { const socks = await io.in("voice:global").fetchSockets(); return socks.map(x => ({ id: x.id, name: x.data.name })); };
    const voiceBroadcast = async () => { try { const m = await voiceMembers(); io.to("voice:global").emit("voice_members", m); io.emit("voice_count", m.length); } catch (e) {} };
    socket.on("voice_join", async () => {
        if (!socket.data.userId) return socket.emit("voice_error", { message: "Log in to use voice chat." });
        if (await isMuted(socket.data.userId)) return socket.emit("voice_error", { message: "You are muted." });
        const m = await voiceMembers();
        if (m.length >= 12 && !m.find(x => x.id === socket.id)) return socket.emit("voice_error", { message: "The voice room is full (12)." });
        socket.join("voice:global"); voiceBroadcast();
    });
    socket.on("voice_leave", () => { socket.leave("voice:global"); voiceBroadcast(); socket.emit("voice_members", []); });
    socket.on("voice_data", payload => {
        if (!socket.rooms.has("voice:global") || !payload || !payload.buf) return;
        const now = Date.now(); socket.data.vw = (socket.data.vw || []).filter(t => now - t < 1000); if (socket.data.vw.length >= 40) return; socket.data.vw.push(now);
        const n = payload.buf.byteLength || payload.buf.length || 0; if (n > 30000) return;
        socket.to("voice:global").volatile.emit("voice_data", { from: socket.id, name: socket.data.name, rate: Number(payload.rate) || 16000, buf: payload.buf });
    });
    socket.on("disconnect", () => { setTimeout(voiceBroadcast, 300); });

    socket.on("queue_join", () => {
        if (socket.data.status !== "lobby") return;
        setStatus(socket, "queue");
        queue.push(socket.id);
        tryPairQueue();
    });
    socket.on("queue_leave", () => {
        removeFromQueue(socket.id);
        if (socket.data.status === "queue") setStatus(socket, "lobby");
    });

    // --- ranked + 2v2 ---
    socket.on("ranked_join", async () => {
        if (!socket.data.userId) return socket.emit("rm_error", { message: "Log in to play ranked." });
        if (socket.data.status !== "lobby") return;
        try { socket.data.rp = (await pool.query("SELECT rank_rp FROM users WHERE id = $1", [socket.data.userId])).rows[0].rank_rp; } catch { socket.data.rp = 0; }
        if (socket.data.status !== "lobby") return;
        setStatus(socket, "queue"); rqueue.push(socket.id);
        socket.emit("ranked_queue", { queued: true, rank: rankInfo(socket.data.rp) });
        pairRanked();
    });
    socket.on("ranked_leave", () => { removeFromRankedQueue(socket.id); if (socket.data.status === "queue") setStatus(socket, "lobby"); socket.emit("ranked_queue", { queued: false }); });
    socket.on("party_invite", payload => {
        const target = lobby.get(String(payload && payload.toId));
        if (!target || target.id === socket.id) return socket.emit("party_msg", { message: "That player is no longer online." });
        if (socket.data.status !== "lobby" || target.data.status !== "lobby") return socket.emit("party_msg", { message: "That player is busy right now." });
        if (partyOf(socket.id) && partyOf(socket.id).members.length >= 2) return socket.emit("party_msg", { message: "Your team is already full." });
        if (partyOf(target.id)) return socket.emit("party_msg", { message: target.data.name + " is already in a team." });
        const id = newId("pi");
        const inv = { id, from: socket.id, to: target.id, timer: setTimeout(() => { partyInvites.delete(id); }, 30000) };
        partyInvites.set(id, inv);
        socket.emit("party_msg", { message: "Team invite sent to " + target.data.name + "." });
        target.emit("party_invited", { inviteId: id, from: socket.data.name });
    });
    socket.on("party_respond", payload => {
        const inv = partyInvites.get(String(payload && payload.inviteId));
        if (!inv || inv.to !== socket.id) return;
        clearTimeout(inv.timer); partyInvites.delete(inv.id);
        const sender = lobby.get(inv.from);
        if (!sender) return socket.emit("party_msg", { message: "They left." });
        if (!payload.accept) return sender.emit("party_msg", { message: socket.data.name + " declined your team invite." });
        if (partyOf(sender.id) || partyOf(socket.id) || sender.data.status !== "lobby" || socket.data.status !== "lobby") return socket.emit("party_msg", { message: "Could not make the team - someone became busy." });
        const p = { id: newId("p"), members: [sender.id, socket.id] };
        parties.set(p.id, p); emitParty(p);
    });
    socket.on("party_leave", () => leaveParty(socket.id));
    socket.on("team_join", async () => {
        if (socket.data.status !== "lobby") return;
        const p = partyOf(socket.id);
        for (const id of (p ? p.members : [socket.id])) {   // their ranked points decide which levels land on the wheel
            const sk = lobby.get(id);
            if (sk && sk.data.userId) { try { sk.data.rp = (await pool.query("SELECT rank_rp FROM users WHERE id = $1", [sk.data.userId])).rows[0].rank_rp; } catch { sk.data.rp = 0; } }
        }
        if (socket.data.status !== "lobby") return;
        const sids = p ? p.members.filter(id => lobby.get(id) && lobby.get(id).data.status === "lobby") : [socket.id];
        if (p && sids.length < 2) return socket.emit("party_msg", { message: "Your partner is busy." });
        sids.forEach(id => setStatus(lobby.get(id), "queue"));
        tqueue.push({ sids });
        sids.forEach(id => lobby.get(id).emit("team_queue", { queued: true, duo: sids.length === 2 }));
        if (p) emitParty(p);
        pairTeams();
    });
    socket.on("team_leave", () => { const p = partyOf(socket.id); removeFromTeamQueue(socket.id); if (p) emitParty(p); });
    socket.on("rm_ready", payload => {
        const m = rmatches.get(String(payload && payload.matchId)), me = m && m.players[socket.id];
        if (!me || m.started || m.done) return;
        me.ready = true; me.lastSeen = Date.now();
        if (runPlayers(m).every(p => p.ready)) beginRun(m);
    });
    socket.on("rm_progress", payload => {
        const m = rmatches.get(String(payload && payload.matchId)), me = m && m.players[socket.id];
        if (!me || !m.started || m.done || me.result) return;
        me.lastSeen = Date.now();
        me.pct = Math.max(me.pct, Math.min(99, clampInt(payload.pct, 0, 99), pctCap(m)));
        me.score = clampInt(payload.score, 0, 1e9); me.lives = clampInt(payload.lives, 0, RUN_LIVES);
        const msg = { i: runIdx(m, socket.id), pct: me.pct, lives: me.lives };
        runPlayers(m).forEach(p => { if (p.sid !== socket.id) { const s = lobby.get(p.sid); if (s) s.volatile.emit("rm_prog", msg); } });
    });
    socket.on("rm_batch", payload => {
        const m = rmatches.get(String(payload && payload.matchId)), me = m && m.players[socket.id];
        if (!me || !m.started || m.done || me.result) return;
        me.lastSeen = Date.now();
        const b = cleanBatch(payload);
        if (me.buf.h.length < 12000) me.buf.h.push(...b.h);
        if (me.buf.w.length < 600) me.buf.w.push(...b.w);
        me.buf.t = b.t;
        const feed = { i: runIdx(m, socket.id), h: b.h, w: b.w, t: b.t };
        runPlayers(m).forEach(p => { if (p.result && p.watching === socket.id) { const s = lobby.get(p.sid); if (s) s.emit("rm_feed", feed); } });
    });
    socket.on("rm_finish", payload => {
        const m = rmatches.get(String(payload && payload.matchId)), me = m && m.players[socket.id];
        if (!me || !m.started || m.done || me.result) return;
        finishPlayer(m, me, { completed: !!payload.completed, pct: payload.pct, score: payload.score, reason: payload.reason });
    });
    socket.on("rm_watch", payload => {
        const m = rmatches.get(String(payload && payload.matchId)), me = m && m.players[socket.id];
        if (!me || m.done || !me.result) return;
        assignWatch(m, me, clampInt(payload.i, 0, 3, -1));
    });
    socket.on("rm_leave", payload => {
        const m = rmatches.get(String(payload && payload.matchId)), me = m && m.players[socket.id];
        if (!me || m.done) return;
        if (!m.started) return cancelRun(m, me.name + " left.");
        finishPlayer(m, me, { completed: false, reason: "LEFT", left: true });
        setStatus(socket, "lobby");
    });

    // --- challenges ---
    socket.on("challenge_send", async payload => {
        try {
            const target = lobby.get(String(payload && payload.toId));
            if (!target || target.id === socket.id) return socket.emit("challenge_failed", { message: "That player is no longer online." });
            const levelId = String(payload && payload.levelId || "");
            if (!isUuid(levelId)) return socket.emit("challenge_failed", { message: "Pick a rated level to battle on." });
            const row = await pool.query("SELECT * FROM levels WHERE id = $1 AND featured = TRUE", [levelId]);
            if (!row.rows.length) return socket.emit("challenge_failed", { message: "Battles can only use rated levels." });
            // re-check after the database round trip
            if (!lobby.has(target.id) || target.data.status !== "lobby" || socket.data.status !== "lobby") return socket.emit("challenge_failed", { message: "That player is busy right now." });
            const level = publicLevel(row.rows[0], true);
            const id = newId("c");
            const challenge = { id, from: socket.id, to: target.id, level, timer: null };
            challenge.timer = setTimeout(() => {
                if (!challenges.has(id)) return;
                challenges.delete(id);
                socket.emit("challenge_expired", { challengeId: id });
                target.emit("challenge_expired", { challengeId: id });
            }, 30000);
            challenges.set(id, challenge);
            socket.emit("challenge_sent", { challengeId: id, to: target.data.name });
            target.emit("challenge_received", { challengeId: id, from: { name: socket.data.name }, target: WIN_TARGET,
                level: { name: level.name, tileCount: level.data.length, difficulty: level.difficulty, icon: level.icon, ratedStars: level.ratedStars } });
        } catch (error) {
            console.error("Challenge error:", error);
            socket.emit("challenge_failed", { message: "Could not send the challenge." });
        }
    });
    socket.on("challenge_respond", payload => {
        const challenge = challenges.get(String(payload && payload.challengeId));
        if (!challenge || challenge.to !== socket.id) return;
        clearTimeout(challenge.timer);
        challenges.delete(challenge.id);
        const sender = lobby.get(challenge.from);
        if (!sender) return socket.emit("challenge_failed", { message: "The challenger left." });
        if (!payload.accept) return sender.emit("challenge_declined", { name: socket.data.name });
        if (sender.data.status !== "lobby" || socket.data.status !== "lobby") {
            sender.emit("challenge_failed", { message: "Someone became busy. Try again." });
            return socket.emit("challenge_failed", { message: "Someone became busy. Try again." });
        }
        createMatch(sender, socket, challenge.level);
    });
    socket.on("challenge_cancel", payload => {
        const challenge = challenges.get(String(payload && payload.challengeId));
        if (!challenge || challenge.from !== socket.id) return;
        clearTimeout(challenge.timer);
        challenges.delete(challenge.id);
        const target = lobby.get(challenge.to);
        if (target) target.emit("challenge_cancelled", { challengeId: challenge.id });
    });

    // --- the match itself ---
    socket.on("match_ready", payload => {
        const match = matches.get(String(payload && payload.matchId));
        const me = match && match.players[socket.id];
        if (!me || match.started || match.done) return;
        me.ready = true;
        if (Object.values(match.players).every(p => p.ready)) {
            clearTimeout(match.readyTimer);
            startRound(match);
        }
    });
    socket.on("match_progress", payload => {
        const match = matches.get(String(payload && payload.matchId));
        const me = match && match.players[socket.id];
        if (!me || match.done || match.roundDone) return;
        const opp = otherOf(match, socket.id);
        const s = opp && lobby.get(opp.sid);
        io.to("spec:" + match.id).volatile.emit("spec_progress", { matchId: match.id, name: me.name, pct: clampInt(payload.pct, 0, 100), score: clampInt(payload.score, 0, 1e9) });
        if (s) s.volatile.emit("opp_progress", { pct: clampInt(payload.pct, 0, 100), score: clampInt(payload.score, 0, 1e9) });
    });
    socket.on("match_finish", payload => {
        const match = matches.get(String(payload && payload.matchId));
        const me = match && match.players[socket.id];
        if (!me || match.done || match.roundDone || !match.started || me.result) return;
        me.result = { finished: !!payload.finished, score: clampInt(payload.score, 0, 1e9), reason: String(payload.reason || "").slice(0, 30) };
        const opp = otherOf(match, socket.id);
        const s = opp && lobby.get(opp.sid);
        if (s) s.emit("opp_finish", me.result);
        // knocked out -> the other player is the last one standing
        if (!me.result.finished) return endRound(match, opp.sid);
        // finished while the opponent is still racing: wait for them (they win the round only by finishing with a higher score)
        if (!opp.result) return;
        if (me.result.score > opp.result.score) endRound(match, me.sid);
        else if (me.result.score < opp.result.score) endRound(match, opp.sid);
        else endRound(match, null);
    });
    socket.on("match_leave", payload => {
        const match = matches.get(String(payload && payload.matchId));
        if (!match || !match.players[socket.id]) return;
        if (!match.done) forfeit(match, socket.id);
        else { match.players[socket.id].left = true; setStatus(socket, "lobby"); }
    });
    socket.on("rematch_request", payload => {
        const match = matches.get(String(payload && payload.matchId));
        const me = match && match.players[socket.id];
        if (!me || !match.done) return;
        const opp = otherOf(match, socket.id);
        const oppSocket = opp && !opp.left && lobby.get(opp.sid);
        if (!oppSocket || oppSocket.data.status !== "lobby") return socket.emit("challenge_failed", { message: "Your opponent left." });
        me.rematch = true;
        if (opp.rematch) { matches.delete(match.id); createMatch(socket, oppSocket, match.level); }
        else oppSocket.emit("rematch_requested", { name: socket.data.name });
    });

    socket.on("disconnect", () => {
        removeFromQueue(socket.id);
        removeFromRankedQueue(socket.id);
        removeFromTeamQueue(socket.id);
        leaveParty(socket.id);
        for (const m of rmatches.values()) {
            const me = m.players[socket.id]; if (!me || m.done) continue;
            if (!m.started) cancelRun(m, me.name + " disconnected.");
            else finishPlayer(m, me, { completed: false, reason: "LEFT", left: true });
        }
        lobby.delete(socket.id);
        for (const [id, c] of challenges) {
            if (c.from === socket.id || c.to === socket.id) {
                clearTimeout(c.timer);
                challenges.delete(id);
                const other = lobby.get(c.from === socket.id ? c.to : c.from);
                if (other) other.emit("challenge_cancelled", { challengeId: id });
            }
        }
        const matchId = socket.data && socket.data.matchId;
        const match = matchId && matches.get(matchId);
        if (match && !match.done) {
            if (match.started || Object.values(match.players).some(p => p.ready)) forfeit(match, socket.id);
            else cancelMatch(match, "Your opponent disconnected.");
        }
        schedulePresence();
    });
});

// ===========================================================================
// GHOSTS / REPLAYS, CHALLENGES, PACKS & PLAYLISTS, ACTIVITY FEED, NOTIFICATIONS
// ===========================================================================
const cleanReplay = d => {
    if (!d || typeof d !== "object") return null;
    const n = (v, hi) => Math.max(0, Math.min(hi, Math.round(Number(v) || 0)));
    return {
        v: 1,
        h: (Array.isArray(d.h) ? d.h : []).slice(0, 8000).map(x => Array.isArray(x) ? [n(x[0], 36e5), n(x[1], 20000), n(x[2], 3)] : [0, 0, 0]),
        w: (Array.isArray(d.w) ? d.w : []).slice(0, 200).map(x => n(x, 36e5)),
        end: n(d.end, 36e5), died: d.died ? String(d.died).slice(0, 30) : null
    };
};
app.post("/api/levels/:id/replay", authenticate, rateLimit("replay", 150, 60 * 60 * 1000), async (req, res) => {
    try {
        if (!isUuid(req.params.id) || req.auth.imp) return res.json({ success: true, saved: false });
        const data = cleanReplay(req.body.data);
        if (!data || !data.h.length) return res.json({ success: true, saved: false });
        const pct = clampInt(req.body.pct, 0, 100, 0), score = clampInt(req.body.score, 0, 1e9, 0), completed = !!req.body.completed;
        const r = await pool.query(`INSERT INTO replays (user_id, level_id, pct, score, completed, data) SELECT $1, id, $3, $4, $5, $6::jsonb FROM levels WHERE id = $2
            ON CONFLICT (user_id, level_id) DO UPDATE SET pct = EXCLUDED.pct, score = EXCLUDED.score, completed = EXCLUDED.completed, data = EXCLUDED.data, created_at = NOW()
            WHERE (EXCLUDED.completed, EXCLUDED.pct, EXCLUDED.score) > (replays.completed, replays.pct, replays.score) RETURNING 1`, [req.auth.userId, req.params.id, pct, score, completed, JSON.stringify(data)]);
        res.json({ success: true, saved: r.rows.length > 0 });
    } catch (e) { console.error("replay save", e.message); res.status(500).json({ success: false }); }
});
app.get("/api/levels/:id/ghost", async (req, res) => {
    try {
        if (!isUuid(req.params.id)) return res.status(404).json({ success: false, message: "Level not found" });
        const who = String(req.query.who || "top").slice(0, 20);
        const r = who === "top"
            ? await pool.query(`SELECT u.username, p.pct, p.score, p.completed, p.data FROM replays p JOIN users u ON u.id = p.user_id WHERE p.level_id = $1 AND (u.banned_until IS NULL OR u.banned_until < NOW())
                ORDER BY p.completed DESC, p.pct DESC, p.score DESC LIMIT 1`, [req.params.id])
            : await pool.query(`SELECT u.username, p.pct, p.score, p.completed, p.data FROM replays p JOIN users u ON u.id = p.user_id WHERE p.level_id = $1 AND LOWER(u.username) = LOWER($2)`, [req.params.id, who]);
        if (!r.rows.length) return res.status(404).json({ success: false, message: "No replay saved for that player yet." });
        const x = r.rows[0];
        res.json({ success: true, ghost: { username: x.username, pct: x.pct, score: x.score, completed: x.completed, data: x.data } });
    } catch (e) { res.status(500).json({ success: false, message: "Could not load the replay" }); }
});

// ---- daily + weekly challenge ----
const nextUtcMidnight = () => { const d = new Date(); return Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate() + 1); };
const nextMonday = () => { const d = new Date(weekStartKey() + "T00:00:00Z"); return d.getTime() + 7 * 86400000; };
app.get("/api/challenges", async (req, res) => {
    try {
        const me = optionalUserId(req);
        const [dRow, wRow] = [await getDailyLevelRow(), await getWeeklyLevelRow()];
        const claimed = async (tbl, col, key) => me ? (await pool.query(`SELECT 1 FROM ${tbl} WHERE user_id = $1 AND ${col} = $2`, [me, key])).rows.length > 0 : false;
        res.json({ success: true,
            daily: { level: dRow ? publicLevel(dRow) : null, bonusStars: appSettings.dailyBonusStars, claimed: await claimed("daily_claims", "day", todayKey()), endsAt: nextUtcMidnight() },
            weekly: { level: wRow ? publicLevel(wRow) : null, bonusStars: appSettings.weeklyBonusStars, claimed: await claimed("weekly_claims", "week", weekStartKey()), endsAt: nextMonday() } });
    } catch (e) { console.error(e); res.status(500).json({ success: false, message: "Could not load the challenges" }); }
});
app.get("/api/challenges/:kind/leaderboard", async (req, res) => {
    try {
        const per = req.params.kind === "weekly" ? "w" : req.params.kind === "daily" ? "d" : null;
        if (!per) return res.status(404).json({ success: false });
        const key = per === "w" ? weekStartKey() : todayKey(), me = optionalUserId(req);
        const r = await pool.query(`SELECT * FROM (SELECT c.user_id, u.username, u.profile_icon, u.cosmetics, ('tg_banquet' = ANY(u.event_badges)) AS turkey, c.pct, c.score, c.completed,
                RANK() OVER (ORDER BY c.completed DESC, c.pct DESC, c.score DESC) AS rank
            FROM challenge_scores c JOIN users u ON u.id = c.user_id WHERE c.period = $1 AND c.period_key = $2 AND (u.banned_until IS NULL OR u.banned_until < NOW())) x ORDER BY rank, score DESC LIMIT 25`, [per, key]);
        let mine = null;
        if (me) { const m = await pool.query(`SELECT * FROM (SELECT c.user_id, c.pct, c.score, c.completed, RANK() OVER (ORDER BY c.completed DESC, c.pct DESC, c.score DESC) AS rank FROM challenge_scores c WHERE c.period = $1 AND c.period_key = $2) x WHERE user_id = $3`, [per, key, me]); if (m.rows[0]) mine = { rank: Number(m.rows[0].rank), pct: m.rows[0].pct, score: m.rows[0].score, completed: m.rows[0].completed }; }
        res.json({ success: true, entries: r.rows.map(x => ({ rank: Number(x.rank), username: x.username, profileIcon: x.profile_icon, frame: (x.cosmetics || {}).frame || "none", buddy: buddyOf(x.cosmetics, x.turkey), pct: x.pct, score: x.score, completed: x.completed, me: x.user_id === me })), mine });
    } catch (e) { console.error(e); res.status(500).json({ success: false, message: "Could not load the leaderboard" }); }
});
app.post("/api/admin/weekly", requireAdmin, async (req, res) => {
    try {
        if (req.body.levelId === null) appSettings.weeklyOverride = null;
        else {
            if (!isUuid(req.body.levelId)) return res.status(400).json({ success: false, message: "Pick a level" });
            const l = await pool.query("SELECT name FROM levels WHERE id = $1", [req.body.levelId]);
            if (!l.rows.length) return res.status(404).json({ success: false, message: "Level not found" });
            appSettings.weeklyOverride = { week: weekStartKey(), id: req.body.levelId };
            adminLog(req.auth.username, "weekly", l.rows[0].name, "set weekly level");
        }
        await saveAppSettings();
        res.json({ success: true });
    } catch (e) { res.status(500).json({ success: false, message: "Could not set the weekly level" }); }
});

// ---- packs (official, admin-made) and playlists (anyone) ----
const PACK_MAX_LEVELS = 60, PLAYLIST_MAX_PER_USER = 10;
const packOwnerOk = async (req, pack) => pack && (pack.owner_id === req.auth.userId || await checkAdmin(req.auth.userId));
app.get("/api/packs", async (req, res) => {
    try {
        const me = optionalUserId(req), kind = String(req.query.kind || "pack");
        const where = kind === "mine" ? "p.owner_id = $1" : kind === "playlist" ? "p.kind = 'playlist'" : "p.kind = 'pack'";
        const r = await pool.query(`SELECT p.id, p.kind, p.name, p.description, p.owner, p.owner_id, p.updated_at,
                (SELECT COUNT(*) FROM pack_levels x WHERE x.pack_id = p.id)::int AS levels,
                (SELECT COUNT(*) FROM pack_levels x JOIN level_records r ON r.level_id = x.level_id AND r.user_id = $1 AND r.completed WHERE x.pack_id = p.id)::int AS done
            FROM packs p WHERE ${where} ORDER BY p.updated_at DESC LIMIT 100`, [me]);
        res.json({ success: true, packs: r.rows.map(x => ({ id: Number(x.id), kind: x.kind, name: x.name, description: x.description, owner: x.owner, mine: !!me && x.owner_id === me, levels: x.levels, done: x.done, updatedAt: x.updated_at })) });
    } catch (e) { console.error(e); res.status(500).json({ success: false, message: "Could not load packs" }); }
});
app.get("/api/packs/:id", async (req, res) => {
    try {
        const me = optionalUserId(req), id = clampInt(req.params.id, 1, 9e15, 0);
        const p = (await pool.query("SELECT id, kind, name, description, owner, owner_id FROM packs WHERE id = $1", [id])).rows[0];
        if (!p) return res.status(404).json({ success: false, message: "Not found" });
        const order = (await pool.query("SELECT level_id FROM pack_levels WHERE pack_id = $1 ORDER BY position, level_id", [id])).rows.map(x => x.level_id);
        const rows = order.length ? (await pool.query(`SELECT ${LEVEL_SUMMARY_COLUMNS} FROM levels WHERE id = ANY($1::uuid[])`, [order])).rows : [];
        const byId = new Map(rows.map(x => [x.id, x]));
        const prog = me && order.length ? new Map((await pool.query("SELECT level_id, best_pct, completed FROM level_records WHERE user_id = $1 AND level_id = ANY($2::uuid[])", [me, order])).rows.map(x => [x.level_id, x])) : new Map();
        const levels = order.filter(l => byId.has(l)).map(l => Object.assign(publicLevel(byId.get(l)), { myPct: prog.has(l) ? prog.get(l).best_pct : 0, myDone: prog.has(l) ? prog.get(l).completed : false }));
        res.json({ success: true, pack: { id: Number(p.id), kind: p.kind, name: p.name, description: p.description, owner: p.owner, mine: !!me && p.owner_id === me, levels } });
    } catch (e) { console.error(e); res.status(500).json({ success: false, message: "Could not open it" }); }
});
app.post("/api/packs", authenticate, rateLimit("packnew", 30, 60 * 60 * 1000), async (req, res) => {
    try {
        if (await isMuted(req.auth.userId)) return res.status(403).json({ success: false, message: "You are muted." });
        const kind = req.body.kind === "pack" ? "pack" : "playlist", name = String(req.body.name || "").trim().slice(0, 60), description = String(req.body.description || "").trim().slice(0, 200);
        if (name.length < 2) return res.status(400).json({ success: false, message: "Give it a name." });
        if (kind === "pack" && !(await checkAdmin(req.auth.userId))) return res.status(403).json({ success: false, message: "Only admins make official packs." });
        if (kind === "playlist" && Number((await pool.query("SELECT COUNT(*) AS n FROM packs WHERE owner_id = $1 AND kind = 'playlist'", [req.auth.userId])).rows[0].n) >= PLAYLIST_MAX_PER_USER) return res.status(400).json({ success: false, message: "You can have " + PLAYLIST_MAX_PER_USER + " playlists. Delete one first." });
        const r = await pool.query("INSERT INTO packs (kind, name, description, owner_id, owner) VALUES ($1,$2,$3,$4,$5) RETURNING id", [kind, name, description, req.auth.userId, req.auth.username]);
        if (kind === "pack") adminLog(req.auth.username, "pack_new", name, "");
        res.status(201).json({ success: true, id: Number(r.rows[0].id) });
    } catch (e) { console.error(e); res.status(500).json({ success: false, message: "Could not create it" }); }
});
app.put("/api/packs/:id", authenticate, async (req, res) => {
    try {
        const id = clampInt(req.params.id, 1, 9e15, 0), p = (await pool.query("SELECT owner_id FROM packs WHERE id = $1", [id])).rows[0];
        if (!(await packOwnerOk(req, p))) return res.status(403).json({ success: false, message: "Not yours." });
        const name = String(req.body.name || "").trim().slice(0, 60), description = String(req.body.description || "").trim().slice(0, 200);
        if (name.length < 2) return res.status(400).json({ success: false, message: "Give it a name." });
        await pool.query("UPDATE packs SET name = $2, description = $3, updated_at = NOW() WHERE id = $1", [id, name, description]);
        res.json({ success: true });
    } catch (e) { res.status(500).json({ success: false, message: "Could not save it" }); }
});
app.delete("/api/packs/:id", authenticate, async (req, res) => {
    try {
        const id = clampInt(req.params.id, 1, 9e15, 0), p = (await pool.query("SELECT owner_id, kind, name FROM packs WHERE id = $1", [id])).rows[0];
        if (!(await packOwnerOk(req, p))) return res.status(403).json({ success: false, message: "Not yours." });
        await pool.query("DELETE FROM packs WHERE id = $1", [id]);
        if (p.kind === "pack") adminLog(req.auth.username, "pack_delete", p.name, "");
        res.json({ success: true });
    } catch (e) { res.status(500).json({ success: false, message: "Could not delete it" }); }
});
app.post("/api/packs/:id/levels", authenticate, rateLimit("packadd", 200, 60 * 60 * 1000), async (req, res) => {
    try {
        const id = clampInt(req.params.id, 1, 9e15, 0), p = (await pool.query("SELECT owner_id FROM packs WHERE id = $1", [id])).rows[0];
        if (!(await packOwnerOk(req, p))) return res.status(403).json({ success: false, message: "Not yours." });
        if (!isUuid(req.body.levelId)) return res.status(400).json({ success: false, message: "Pick a level" });
        const n = Number((await pool.query("SELECT COUNT(*) AS n FROM pack_levels WHERE pack_id = $1", [id])).rows[0].n);
        if (n >= PACK_MAX_LEVELS) return res.status(400).json({ success: false, message: "That set is full (" + PACK_MAX_LEVELS + " levels)." });
        const r = await pool.query("INSERT INTO pack_levels (pack_id, level_id, position) SELECT $1, id, $3 FROM levels WHERE id = $2 ON CONFLICT DO NOTHING RETURNING 1", [id, req.body.levelId, n]);
        await pool.query("UPDATE packs SET updated_at = NOW() WHERE id = $1", [id]);
        res.json({ success: true, added: r.rows.length > 0 });
    } catch (e) { console.error(e); res.status(500).json({ success: false, message: "Could not add it" }); }
});
app.delete("/api/packs/:id/levels/:levelId", authenticate, async (req, res) => {
    try {
        const id = clampInt(req.params.id, 1, 9e15, 0), p = (await pool.query("SELECT owner_id FROM packs WHERE id = $1", [id])).rows[0];
        if (!(await packOwnerOk(req, p)) || !isUuid(req.params.levelId)) return res.status(403).json({ success: false, message: "Not yours." });
        await pool.query("DELETE FROM pack_levels WHERE pack_id = $1 AND level_id = $2", [id, req.params.levelId]);
        res.json({ success: true });
    } catch (e) { res.status(500).json({ success: false, message: "Could not remove it" }); }
});
app.put("/api/packs/:id/order", authenticate, async (req, res) => {
    try {
        const id = clampInt(req.params.id, 1, 9e15, 0), p = (await pool.query("SELECT owner_id FROM packs WHERE id = $1", [id])).rows[0];
        if (!(await packOwnerOk(req, p)) || !Array.isArray(req.body.levelIds)) return res.status(403).json({ success: false, message: "Not yours." });
        const ids = req.body.levelIds.filter(isUuid).slice(0, PACK_MAX_LEVELS);
        for (let i = 0; i < ids.length; i++) await pool.query("UPDATE pack_levels SET position = $3 WHERE pack_id = $1 AND level_id = $2", [id, ids[i], i]);
        res.json({ success: true });
    } catch (e) { res.status(500).json({ success: false, message: "Could not reorder" }); }
});

// ---- friends' activity feed ----
app.get("/api/activity", authenticate, async (req, res) => {
    try {
        const me = req.auth.userId;
        const r = await pool.query(`SELECT a.id, a.username, a.type, a.level_id, a.level_name, a.data, a.created_at FROM activity a
            WHERE a.created_at > NOW() - INTERVAL '14 days' AND a.user_id IN (SELECT CASE WHEN user_id = $1 THEN friend_id ELSE user_id END FROM friendships WHERE status = 'accepted' AND (user_id = $1 OR friend_id = $1))
            ORDER BY a.created_at DESC LIMIT 60`, [me]);
        const hide = (await pool.query("SELECT hide_activity FROM users WHERE id = $1", [me])).rows[0];
        res.json({ success: true, hidden: !!(hide && hide.hide_activity), items: r.rows.map(x => ({ id: Number(x.id), username: x.username, type: x.type, levelId: x.level_id, levelName: x.level_name, data: x.data, at: x.created_at })) });
    } catch (e) { console.error(e); res.status(500).json({ success: false, message: "Could not load the feed" }); }
});
app.put("/api/activity/privacy", authenticate, async (req, res) => {
    try { await pool.query("UPDATE users SET hide_activity = $2 WHERE id = $1", [req.auth.userId, !!req.body.hidden]); res.json({ success: true }); }
    catch (e) { res.status(500).json({ success: false }); }
});

// ---- player notifications ----
app.get("/api/notifications", authenticate, async (req, res) => {
    try {
        const r = await pool.query("SELECT id, type, text, level_id, read, created_at FROM notifications WHERE user_id = $1 ORDER BY created_at DESC LIMIT 50", [req.auth.userId]);
        res.json({ success: true, unread: r.rows.filter(x => !x.read).length, items: r.rows.map(x => ({ id: Number(x.id), type: x.type, text: x.text, levelId: x.level_id, read: x.read, at: x.created_at })) });
    } catch (e) { res.status(500).json({ success: false, message: "Could not load alerts" }); }
});
app.get("/api/notifications/count", authenticate, async (req, res) => {
    try { res.json({ success: true, unread: Number((await pool.query("SELECT COUNT(*) AS n FROM notifications WHERE user_id = $1 AND NOT read", [req.auth.userId])).rows[0].n) }); }
    catch (e) { res.status(500).json({ success: false }); }
});
app.post("/api/notifications/read", authenticate, async (req, res) => {
    try {
        if (req.body.id) await pool.query("UPDATE notifications SET read = TRUE WHERE user_id = $1 AND id = $2", [req.auth.userId, clampInt(req.body.id, 1, 9e15, 0)]);
        else await pool.query("UPDATE notifications SET read = TRUE WHERE user_id = $1", [req.auth.userId]);
        res.json({ success: true });
    } catch (e) { res.status(500).json({ success: false }); }
});

// notes pinned to a moment of a shared level (everyone on the level can read/add; the author or the owner can resolve/delete)
const noteOut = r => ({ id: Number(r.id), user: r.username, userId: r.user_id, time: r.at_time, text: r.body, resolved: r.resolved, at: r.created_at });
app.get("/api/drafts/:id/notes", authenticate, async (req, res) => {
    try {
        const d = await loadDraft(req, res); if (!d) return;
        const r = await pool.query("SELECT * FROM draft_notes WHERE draft_id = $1 ORDER BY at_time, id LIMIT 300", [d.id]);
        res.json({ success: true, notes: r.rows.map(noteOut) });
    } catch (e) { console.error(e); res.status(500).json({ success: false, message: "Could not load the notes" }); }
});
app.post("/api/drafts/:id/notes", authenticate, rateLimit("draftnote", 120, 60 * 60 * 1000), async (req, res) => {
    try {
        const d = await loadDraft(req, res); if (!d) return;
        if (await isMuted(req.auth.userId)) return res.status(403).json({ success: false, message: "You are muted right now." });
        const text = String((req.body || {}).text || "").trim().slice(0, 300);
        if (!text) return res.status(400).json({ success: false, message: "Write something first" });
        const t = Math.max(0, Math.min(3600, Number((req.body || {}).time) || 0));
        if (Number((await pool.query("SELECT COUNT(*)::int AS n FROM draft_notes WHERE draft_id = $1", [d.id])).rows[0].n) >= 300) return res.status(400).json({ success: false, message: "Too many notes on this level - resolve some first" });
        const r = await pool.query("INSERT INTO draft_notes (draft_id, user_id, username, at_time, body) VALUES ($1,$2,$3,$4,$5) RETURNING *", [d.id, req.auth.userId, req.auth.username, t, text]);
        const note = noteOut(r.rows[0]);
        io.to("draft:" + d.id).emit("draft_note", { draftId: d.id, note });
        res.json({ success: true, note });
    } catch (e) { console.error(e); res.status(500).json({ success: false, message: "Could not add the note" }); }
});
app.patch("/api/drafts/:id/notes/:noteId", authenticate, async (req, res) => {
    try {
        const d = await loadDraft(req, res); if (!d) return;
        const n = (await pool.query("SELECT * FROM draft_notes WHERE id = $1 AND draft_id = $2", [clampInt(req.params.noteId, 1, 9e15, 0), d.id])).rows[0];
        if (!n) return res.status(404).json({ success: false, message: "Note not found" });
        const r = await pool.query("UPDATE draft_notes SET resolved = $2 WHERE id = $1 RETURNING *", [n.id, !!(req.body || {}).resolved]);
        io.to("draft:" + d.id).emit("draft_note_update", { draftId: d.id, note: noteOut(r.rows[0]) });
        res.json({ success: true, note: noteOut(r.rows[0]) });
    } catch (e) { console.error(e); res.status(500).json({ success: false }); }
});
app.delete("/api/drafts/:id/notes/:noteId", authenticate, async (req, res) => {
    try {
        const d = await loadDraft(req, res); if (!d) return;
        const n = (await pool.query("SELECT * FROM draft_notes WHERE id = $1 AND draft_id = $2", [clampInt(req.params.noteId, 1, 9e15, 0), d.id])).rows[0];
        if (!n) return res.status(404).json({ success: false, message: "Note not found" });
        if (n.user_id !== req.auth.userId && d.owner_id !== req.auth.userId) return res.status(403).json({ success: false, message: "Only the author of a note or the level owner can delete it" });
        await pool.query("DELETE FROM draft_notes WHERE id = $1", [n.id]);
        io.to("draft:" + d.id).emit("draft_note_update", { draftId: d.id, note: { id: Number(n.id), deleted: true } });
        res.json({ success: true });
    } catch (e) { console.error(e); res.status(500).json({ success: false }); }
});

// creator stats for one level (its author or an admin)
app.get("/api/levels/:id/stats", authenticate, async (req, res) => {
    try {
        if (!isUuid(req.params.id)) return res.status(404).json({ success: false, message: "Level not found" });
        const lv = (await pool.query("SELECT author_id FROM levels WHERE id = $1", [req.params.id])).rows[0];
        if (!lv) return res.status(404).json({ success: false, message: "Level not found" });
        if (lv.author_id !== req.auth.userId && !(await checkAdmin(req.auth.userId))) return res.status(403).json({ success: false, message: "Only the creator can see these stats" });
        const st = (await pool.query("SELECT attempts, completions, deaths, since FROM level_stats WHERE level_id = $1", [req.params.id])).rows[0];
        const pl = (await pool.query(`SELECT COUNT(*)::int AS players, COUNT(*) FILTER (WHERE completed)::int AS clearers,
            AVG(completed_on) FILTER (WHERE completed) AS avg_clear FROM level_player_stats WHERE level_id = $1`, [req.params.id])).rows[0];
        res.json({ success: true, stats: {
            attempts: st ? st.attempts : 0, completions: st ? st.completions : 0, deaths: st ? st.deaths : new Array(50).fill(0), since: st ? st.since : null,
            players: pl.players, clearers: pl.clearers, passRate: pl.players ? pl.clearers / pl.players : 0, avgAttemptsToClear: pl.avg_clear === null ? null : Number(pl.avg_clear)
        } });
    } catch (e) { console.error("Level stats error:", e); res.status(500).json({ success: false, message: "Could not load stats" }); }
});
app.delete("/api/levels/:id/stats", authenticate, async (req, res) => {
    try {
        if (!isUuid(req.params.id)) return res.status(404).json({ success: false });
        const lv = (await pool.query("SELECT author_id FROM levels WHERE id = $1", [req.params.id])).rows[0];
        if (!lv || (lv.author_id !== req.auth.userId && !(await checkAdmin(req.auth.userId)))) return res.status(403).json({ success: false, message: "Not allowed" });
        await pool.query("DELETE FROM level_stats WHERE level_id = $1", [req.params.id]);
        await pool.query("DELETE FROM level_player_stats WHERE level_id = $1", [req.params.id]);
        res.json({ success: true });
    } catch (e) { console.error(e); res.status(500).json({ success: false }); }
});

// ---------------------------------------------------------------------------
// backup vault (admin only): export every table, paged, and restore it into a new/empty database keeping all ids
// ---------------------------------------------------------------------------
const BLOB_TABLES = new Set(["cloud_audio", "vod_blobs", "songs"]);
const BACKUP_SKIP = new Set(["video_chunks", "level_videos"]);   // 150 MB videos are too big for the device backup
async function backupTables() {
    const t = (await pool.query("SELECT tablename FROM pg_tables WHERE schemaname='public'")).rows.map(r => r.tablename).filter(n => !BACKUP_SKIP.has(n));
    const deps = new Map(t.map(n => [n, new Set()]));
    const fk = await pool.query(`SELECT c.conrelid::regclass::text AS child, c.confrelid::regclass::text AS parent FROM pg_constraint c
        JOIN pg_namespace n ON n.oid = c.connamespace WHERE c.contype='f' AND n.nspname='public'`);
    fk.rows.forEach(r => { const c = r.child.replace(/"/g, ""), p = r.parent.replace(/"/g, ""); if (c !== p && deps.has(c) && deps.has(p)) deps.get(c).add(p); });
    const order = [], done = new Set();
    while (order.length < t.length) {
        const ready = t.filter(n => !done.has(n) && [...deps.get(n)].every(d => done.has(d))).sort();
        if (!ready.length) { t.filter(n => !done.has(n)).sort().forEach(n => { order.push(n); done.add(n); }); break; }
        ready.forEach(n => { order.push(n); done.add(n); });
    }
    const out = [];
    for (const name of order) {
        const pk = (await pool.query(`SELECT a.attname FROM pg_index i JOIN pg_attribute a ON a.attrelid=i.indrelid AND a.attnum = ANY(i.indkey)
            WHERE i.indrelid = $1::regclass AND i.indisprimary ORDER BY a.attnum`, ['"' + name + '"'])).rows.map(r => r.attname);
        const count = Number((await pool.query('SELECT COUNT(*)::int AS n FROM "' + name + '"')).rows[0].n);
        out.push({ name, pk, count, blob: BLOB_TABLES.has(name) });
    }
    return out;
}
app.get("/api/admin/backup/tables", requireAdmin, async (req, res) => {
    try { res.json({ success: true, tables: await backupTables() }); }
    catch (e) { console.error("Backup tables error:", e); res.status(500).json({ success: false, message: "Could not list tables" }); }
});
app.get("/api/admin/backup/table/:name", requireAdmin, async (req, res) => {
    try {
        const t = (await backupTables()).find(x => x.name === req.params.name);
        if (!t) return res.status(404).json({ success: false, message: "Unknown table" });
        const limit = clampInt(req.query.limit, 1, 2000, t.blob ? 3 : 500), offset = clampInt(req.query.offset, 0, 1e9, 0);
        const orderBy = t.pk.length ? t.pk.map(c => '"' + c + '"').join(",") : "ctid";
        const rows = (await pool.query('SELECT row_to_json(x) AS r FROM (SELECT * FROM "' + t.name + '" ORDER BY ' + orderBy + " LIMIT $1 OFFSET $2) x", [limit, offset])).rows.map(r => r.r);
        res.json({ success: true, table: t.name, offset, count: t.count, rows });
    } catch (e) { console.error("Backup read error:", e); res.status(500).json({ success: false, message: "Could not read table" }); }
});
app.post("/api/admin/backup/import", express.json({ limit: "48mb" }), requireAdmin, async (req, res) => {
    try {
        const t = (await backupTables()).find(x => x.name === String((req.body || {}).table));
        const rows = (req.body || {}).rows;
        if (!t || !Array.isArray(rows)) return res.status(400).json({ success: false, message: "Bad import request" });
        let inserted = 0, skipped = 0;
        for (const row of rows) {
            if (t.name === "users" && req.body.replaceUsers && row && row.username && isUuid(row.id)) {
                // a fresh account with the same name would block the restore: replace it only if it owns nothing yet
                await pool.query(`DELETE FROM users u WHERE lower(u.username) = lower($1) AND u.id <> $2
                    AND NOT EXISTS (SELECT 1 FROM levels l WHERE l.author_id = u.id)`, [row.username, row.id]);
            }
            try {
                const r = await pool.query('INSERT INTO "' + t.name + '" SELECT * FROM json_populate_record(NULL::"' + t.name + '", $1::json) ON CONFLICT DO NOTHING', [JSON.stringify(row)]);
                if (r.rowCount) inserted++; else skipped++;
            } catch (e) { skipped++; if (skipped <= 3) console.error("Import row failed in " + t.name + ":", e.message); }
        }
        res.json({ success: true, inserted, skipped });
    } catch (e) { console.error("Backup import error:", e); res.status(500).json({ success: false, message: "Import failed" }); }
});
app.post("/api/admin/backup/finish", requireAdmin, async (req, res) => {
    try {
        const cols = (await pool.query("SELECT table_name, column_name FROM information_schema.columns WHERE table_schema='public'")).rows;
        let fixed = 0;
        for (const c of cols) {
            const seq = (await pool.query("SELECT pg_get_serial_sequence($1, $2) AS s", ['"' + c.table_name + '"', c.column_name])).rows[0].s;
            if (!seq) continue;
            await pool.query('SELECT setval($1, COALESCE((SELECT MAX("' + c.column_name + '") FROM "' + c.table_name + '"), 0) + 1, false)', [seq]);
            fixed++;
        }
        try { await loadAppSettings(); } catch (e) { /* settings table may be empty */ }
        res.json({ success: true, sequences: fixed });
    } catch (e) { console.error("Backup finish error:", e); res.status(500).json({ success: false, message: "Could not finish restore" }); }
});

async function startServer() {
    // Open the port first so Render's proxy always finds the service (no 502 while the database wakes up), then prepare the database with retries.
    server.keepAliveTimeout = 120000; server.headersTimeout = 125000;   // longer than Render's proxy keep-alive, otherwise it sees "connection reset" = 502
    server.listen(PORT, () => console.log(`06-Tiles Backend v3 running on port ${PORT} (rss ${Math.round(process.memoryUsage().rss / 1e6)}MB, node ${process.version})`));
    for (let attempt = 1; ; attempt++) {
        try { await initializeDatabase(); break; }
        catch (error) { console.error("Database initialization failed (attempt " + attempt + "):", error && error.message); await new Promise(r => setTimeout(r, Math.min(30000, 2000 * attempt))); }
    }
    try { await bwLoad(); } catch (e) { console.warn("bwLoad", e.message); }
    try { const r = await pool.query("SELECT value FROM app_meta WHERE key = 'chest_bump'"); if (r.rows.length) chBump = Math.max(0, parseInt(r.rows[0].value, 10) || 0); } catch (e) {}
    try { await seedOfficialLevels(); } catch (e) { console.warn("seedOfficialLevels", e.message); }
    // The Thanksgiving event is over: its levels are never created again and any that exist are deleted (plays/records/comments of those levels go with them).
    try { const d = await pool.query("DELETE FROM levels WHERE meta->'tags' @> '[\"thanksgiving\"]'::jsonb"); if (d.rowCount) console.log("Removed " + d.rowCount + " Thanksgiving level(s)"); } catch (e) { console.warn("remove thanksgiving levels", e.message); }
    // One time only: take the 06-Token Pack away from every player (admins keep their admin tools). Pulling it from a chest later works normally.
    try {
        const done = await pool.query("SELECT 1 FROM app_meta WHERE key = 'token_pack_reset_1'");
        if (!done.rows.length) {
            const r = await pool.query("UPDATE users SET xmas_items = array_remove(xmas_items, 'pack:admin') WHERE 'pack:admin' = ANY(xmas_items)");
            await pool.query("INSERT INTO app_meta (key, value) VALUES ('token_pack_reset_1', $1) ON CONFLICT (key) DO NOTHING", [String(Date.now())]);
            console.log("06-Token Pack removed from " + r.rowCount + " player(s)");
        }
    } catch (e) { console.warn("token pack reset", e.message); }
    console.log("PostgreSQL database initialized; Socket.IO battle server ready");
}

startServer();
