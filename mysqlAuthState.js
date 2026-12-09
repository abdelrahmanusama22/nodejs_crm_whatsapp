/**
 * MySQL-backed Baileys auth state.
 *
 * Replaces `useMultiFileAuthState` (thousands of small JSON files, heavy I/O and file-lock conflicts
 * on Windows) with rows in the `wa_auth_states` table shared with the Laravel CRM:
 *
 *   wa_auth_states(id, tenant_id, session_id, key_id, key_data, created_at, updated_at)
 *     session_id : gateway session ("user_9", "default")
 *     key_id     : "creds", "pre-key-12", "session-2010...", "sender-key-...", "app-state-sync-key-xxx" ...
 *     key_data   : BufferJSON-serialized payload
 *
 * Uses a `mysql2/promise` connection pool with per-session serialized writes (`writeQueues`),
 * stall warnings (> 5s), and bounded query timeouts (30s) so auth I/O can never deadlock Baileys.
 * Read caching is delegated to Baileys' official `makeCacheableSignalKeyStore(state.keys, logger)`
 * in `index.js` (no custom null-miss caching or fire-and-forget dirty buffers).
 *
 * Connection settings (env, defaults match the CRM's local .env):
 *   DB_HOST=127.0.0.1  DB_PORT=3306  DB_DATABASE=inboxhq_db  DB_USERNAME=root  DB_PASSWORD=root
 *   DB_POOL_SIZE=20
 */
const fs = require('fs');
const path = require('path');
const { proto, initAuthCreds, BufferJSON } = require('@whiskeysockets/baileys');

const TABLE = 'wa_auth_states';
const CREDS_KEY = 'creds';
const BATCH_SIZE = 200;
const STALL_WARN_MS = 5000;
const QUERY_TIMEOUT_MS = 30000;

let pool = null;

// session_id -> true when a `creds` row exists (lets sync code answer "is there a saved session?")
const credSessions = new Set();
// session_id -> true when stored creds have `registered === true` or an authenticated `me.id`
const registeredSessions = new Set();
// session_id -> live creds object of the running socket
const credsCache = new Map();
// session_id -> promise chain, serializes writes per session (no deadlocks / out-of-order commits)
const writeQueues = new Map();
// Diagnostic counters for in-flight MySQL auth operations
let totalInFlightWrites = 0;
let totalInFlightReads = 0;
const inFlightWritesBySession = new Map();
const inFlightReadsBySession = new Map();

function bumpCounter(map, sessionId, delta) {
    const next = Math.max(0, (map.get(sessionId) || 0) + delta);
    if (next === 0) {
        map.delete(sessionId);
    } else {
        map.set(sessionId, next);
    }
    return next;
}

function getInFlightWrites(sessionId = null) {
    if (sessionId) {
        return inFlightWritesBySession.get(sessionId) || 0;
    }
    return totalInFlightWrites;
}

function getStats(sessionId = null) {
    if (sessionId) {
        return {
            inFlightWrites: inFlightWritesBySession.get(sessionId) || 0,
            inFlightReads: inFlightReadsBySession.get(sessionId) || 0,
            totalInFlightWrites,
            totalInFlightReads,
            hasQueuedWrite: writeQueues.has(sessionId),
        };
    }
    return {
        totalInFlightWrites,
        totalInFlightReads,
        activeWriteQueues: writeQueues.size,
    };
}

/**
 * Wraps an async MySQL auth operation with:
 * - A diagnostic warning if it waits > 5 seconds (STALL_WARN_MS)
 * - A hard timeout (30s) so a hung socket/lock can never permanently stall Baileys
 */
async function runWithStallGuard(sessionId, label, fn, warnMs = STALL_WARN_MS, timeoutMs = QUERY_TIMEOUT_MS) {
    const startedAt = Date.now();
    let warnTimer = setTimeout(() => {
        console.warn(
            `[${sessionId}] [AuthState STALL WARNING] ${label} still pending after ${Date.now() - startedAt}ms ` +
            `(sessionWrites=${inFlightWritesBySession.get(sessionId) || 0}, sessionReads=${inFlightReadsBySession.get(sessionId) || 0}, ` +
            `totalWrites=${totalInFlightWrites}, totalReads=${totalInFlightReads})`
        );
    }, warnMs);
    if (typeof warnTimer.unref === 'function') warnTimer.unref();

    let timeoutTimer = null;
    try {
        return await Promise.race([
            fn(),
            new Promise((_, reject) => {
                timeoutTimer = setTimeout(() => {
                    reject(new Error(`[AuthState TIMEOUT] ${label} exceeded ${timeoutMs}ms`));
                }, timeoutMs);
                if (typeof timeoutTimer.unref === 'function') timeoutTimer.unref();
            }),
        ]);
    } finally {
        if (warnTimer) clearTimeout(warnTimer);
        if (timeoutTimer) clearTimeout(timeoutTimer);
        const elapsed = Date.now() - startedAt;
        if (elapsed >= warnMs) {
            console.warn(`[${sessionId}] [AuthState SLOW] ${label} completed in ${elapsed}ms`);
        }
    }
}

/**
 * Revives BufferJSON-serialized payloads into real Buffer instances, including legacy
 * `{ type: 'Buffer', data: number[] }` representations if any ever exist.
 */
function bufferReviver(key, value) {
    if (value && typeof value === 'object' && value.type === 'Buffer') {
        if (typeof value.data === 'string') {
            return Buffer.from(value.data, 'base64');
        }
        if (Array.isArray(value.data)) {
            return Buffer.from(value.data);
        }
    }
    return BufferJSON.reviver(key, value);
}

function parseKeyData(raw) {
    if (raw === null || raw === undefined) return null;
    const text = Buffer.isBuffer(raw) ? raw.toString('utf8') : String(raw);
    return JSON.parse(text, bufferReviver);
}

function isCredsRegistered(creds) {
    return Boolean(creds && (creds.registered === true || creds.me?.id));
}

function getPool() {
    if (pool) return pool;

    let mysql;
    try {
        mysql = require('mysql2/promise');
    } catch (err) {
        throw new Error('The "mysql2" package is not installed. Run `npm install mysql2` inside the whatsapp-service folder.');
    }

    pool = mysql.createPool({
        host: process.env.DB_HOST || '127.0.0.1',
        port: Number(process.env.DB_PORT || 3306),
        user: process.env.DB_USERNAME || 'root',
        password: process.env.DB_PASSWORD ?? 'root',
        database: process.env.DB_DATABASE || 'inboxhq_db',
        waitForConnections: true,
        connectionLimit: Number(process.env.DB_POOL_SIZE || 20),
        queueLimit: 0,
        connectTimeout: 10000,
        charset: 'utf8mb4',
        enableKeepAlive: true,
        keepAliveInitialDelay: 10000,
    });

    return pool;
}

function chunk(list, size) {
    const out = [];
    for (let i = 0; i < list.length; i += size) out.push(list.slice(i, i + size));
    return out;
}

function enqueue(sessionId, task, label = 'write') {
    totalInFlightWrites++;
    bumpCounter(inFlightWritesBySession, sessionId, 1);

    const previous = writeQueues.get(sessionId) || Promise.resolve();
    const next = previous
        .catch(() => {})
        .then(async () => {
            try {
                return await runWithStallGuard(sessionId, `enqueue:${label}`, task);
            } catch (err) {
                console.error(`[${sessionId}] [AuthState] Serialized MySQL task (${label}) failed:`, err?.stack || err);
                throw err;
            }
        });

    writeQueues.set(sessionId, next);
    next
        .finally(() => {
            totalInFlightWrites = Math.max(0, totalInFlightWrites - 1);
            bumpCounter(inFlightWritesBySession, sessionId, -1);
            if (writeQueues.get(sessionId) === next) writeQueues.delete(sessionId);
        })
        .catch(() => {});
    return next;
}

async function flushSession(sessionId) {
    const pending = writeQueues.get(sessionId);
    if (!pending) return;
    try {
        await runWithStallGuard(sessionId, 'flushSession', () => pending);
    } catch (_) {
        // Error already logged inside enqueue
    }
}

async function flushAll() {
    const pending = [...writeQueues.values()];
    if (pending.length > 0) {
        await Promise.allSettled(pending);
    }
}

async function withRetry(fn, attempts = 3) {
    let lastErr;
    for (let i = 0; i < attempts; i++) {
        try {
            return await fn();
        } catch (err) {
            lastErr = err;
            // 1213 = deadlock, 1205 = lock wait timeout
            if (err && (err.errno === 1213 || err.errno === 1205) && i < attempts - 1) {
                await new Promise((r) => setTimeout(r, 50 * (i + 1)));
                continue;
            }
            throw err;
        }
    }
    throw lastErr;
}

/**
 * Verifies the DB connection + table and loads the list of sessions that already have creds.
 * Call once on boot; throws a descriptive error when something is wrong.
 */
async function init() {
    const db = getPool();
    try {
        const [rows] = await db.query(`SELECT session_id, key_data FROM ${TABLE} WHERE key_id = ?`, [CREDS_KEY]);
        credSessions.clear();
        registeredSessions.clear();
        for (const row of rows) {
            credSessions.add(row.session_id);
            try {
                const parsed = parseKeyData(row.key_data);
                if (isCredsRegistered(parsed)) {
                    registeredSessions.add(row.session_id);
                }
            } catch (_) {
                // ignore malformed creds row
            }
        }
    } catch (err) {
        if (err && err.code === 'ER_NO_SUCH_TABLE') {
            throw new Error(`Table "${TABLE}" does not exist. Run \`php artisan migrate\` in the Laravel project first.`);
        }
        throw err;
    }
    return [...credSessions];
}

/** users.tenant_id for "user_<id>" sessions (null for "default" / unknown). */
async function resolveTenantId(sessionId) {
    const match = /^user_(\d+)$/.exec(sessionId);
    if (!match) return null;
    try {
        const [rows] = await getPool().query('SELECT tenant_id FROM users WHERE id = ? LIMIT 1', [Number(match[1])]);
        return rows[0]?.tenant_id ?? null;
    } catch (_) {
        return null;
    }
}

// ── Low-level row helpers ────────────────────────────────────────────────────

async function readRows(sessionId, keyIds) {
    const result = new Map();
    if (!Array.isArray(keyIds) || keyIds.length === 0) return result;

    totalInFlightReads++;
    bumpCounter(inFlightReadsBySession, sessionId, 1);
    try {
        await runWithStallGuard(sessionId, `readRows(${keyIds.length})`, async () => {
            for (const ids of chunk(keyIds, 500)) {
                const [rows] = await withRetry(() =>
                    getPool().query(
                        `SELECT key_id, key_data FROM ${TABLE} WHERE session_id = ? AND key_id IN (?)`,
                        [sessionId, ids],
                    ),
                );
                for (const row of rows) {
                    try {
                        result.set(row.key_id, parseKeyData(row.key_data));
                    } catch (parseErr) {
                        console.error(
                            `[${sessionId}] [AuthState] Failed parsing key_data for "${row.key_id}":`,
                            parseErr?.message || parseErr,
                        );
                    }
                }
            }
        });
    } finally {
        totalInFlightReads = Math.max(0, totalInFlightReads - 1);
        bumpCounter(inFlightReadsBySession, sessionId, -1);
    }
    return result;
}

async function writeRows(sessionId, tenantId, entries) {
    if (entries.length === 0) return;
    const now = new Date();
    // Sorted by key so concurrent writers always lock rows in the same order
    const sorted = [...entries].sort((a, b) => (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0));
    for (const part of chunk(sorted, BATCH_SIZE)) {
        const values = part.map(([keyId, data]) => [
            tenantId,
            sessionId,
            keyId,
            JSON.stringify(data, BufferJSON.replacer),
            now,
            now,
        ]);
        await withRetry(() =>
            getPool().query(
                `INSERT INTO ${TABLE} (tenant_id, session_id, key_id, key_data, created_at, updated_at) VALUES ?
                 ON DUPLICATE KEY UPDATE
                    key_data = VALUES(key_data),
                    tenant_id = COALESCE(VALUES(tenant_id), tenant_id),
                    updated_at = VALUES(updated_at)`,
                [values],
            ),
        );
    }
}

async function deleteRows(sessionId, keyIds) {
    if (keyIds.length === 0) return;
    for (const ids of chunk(keyIds, 500)) {
        await withRetry(() =>
            getPool().query(`DELETE FROM ${TABLE} WHERE session_id = ? AND key_id IN (?)`, [sessionId, ids]),
        );
    }
}

/** Reads one key directly from MySQL (never caches null misses). */
async function readKey(sessionId, keyId) {
    const rows = await readRows(sessionId, [keyId]);
    return rows.has(keyId) ? rows.get(keyId) : null;
}

/** Deletes the whole auth state of a session (logout / invalid credentials). */
async function removeSession(sessionId) {
    credSessions.delete(sessionId);
    registeredSessions.delete(sessionId);
    credsCache.delete(sessionId);
    await enqueue(
        sessionId,
        () => withRetry(() => getPool().query(`DELETE FROM ${TABLE} WHERE session_id = ?`, [sessionId])),
        'removeSession',
    );
}

/**
 * One-time migration: imports an existing `useMultiFileAuthState` folder into MySQL.
 * Only runs when the DB has no creds for the session yet. The folder is left untouched.
 */
async function importFromFolder(sessionId, folder, tenantId = null) {
    const credsFile = path.join(folder, 'creds.json');
    if (!fs.existsSync(credsFile)) return 0;

    const entries = [];
    for (const name of fs.readdirSync(folder)) {
        if (!name.endsWith('.json')) continue;
        let parsed;
        try {
            const raw = fs.readFileSync(path.join(folder, name), 'utf8');
            parsed = parseKeyData(raw);
        } catch (_) {
            continue;
        }
        const base = name.slice(0, -'.json'.length);
        // Reverse Baileys' fixFileName(): "/" -> "__", ":" -> "-"  ("::" separators became "--")
        const keyId = base === 'creds' ? CREDS_KEY : base.replace(/__/g, '/').replace(/--/g, '::');
        entries.push([keyId, parsed]);
    }

    await enqueue(sessionId, () => writeRows(sessionId, tenantId, entries), `importFromFolder(${entries.length})`);
    credSessions.add(sessionId);
    console.log(`[${sessionId}] Imported ${entries.length} auth files from disk into MySQL (${TABLE}).`);
    return entries.length;
}

/**
 * Drop-in replacement for `useMultiFileAuthState(folder)`.
 *
 * @param {string} sessionId  e.g. "user_9" or "default"
 * @param {{ legacyFolder?: string }} [options]  folder of a previous file-based session to import once
 * @returns {Promise<{ state: object, saveCreds: () => Promise<void>, flush: () => Promise<void>, readData, writeData, removeData }>}
 */
async function useMySQLAuthState(sessionId, options = {}) {
    const tenantId = await resolveTenantId(sessionId);

    // --- readData / writeData / removeData: map 1:1 to wa_auth_states rows ---
    const readData = async (keyId) => {
        try {
            return await readKey(sessionId, keyId);
        } catch (err) {
            console.warn(`[${sessionId}] readData(${keyId}) failed:`, err?.stack || err);
            return null;
        }
    };

    const writeData = (data, keyId) => {
        return enqueue(sessionId, () => writeRows(sessionId, tenantId, [[keyId, data]]), `writeData(${keyId})`);
    };

    const removeData = (keyId) => {
        return enqueue(sessionId, () => deleteRows(sessionId, [keyId]), `removeData(${keyId})`);
    };

    // One-time import of the old on-disk session so nobody has to re-scan the QR code
    if (options.legacyFolder && !(await readRows(sessionId, [CREDS_KEY])).has(CREDS_KEY)) {
        try {
            await importFromFolder(sessionId, options.legacyFolder, tenantId);
        } catch (err) {
            console.error(`[${sessionId}] Failed importing legacy auth folder:`, err?.stack || err);
        }
    }

    const creds = (await readData(CREDS_KEY)) || initAuthCreds();
    credsCache.set(sessionId, creds);

    return {
        state: {
            creds,
            keys: {
                get: async (type, ids) => {
                    const data = {};
                    if (!Array.isArray(ids) || ids.length === 0) return data;

                    const keyIds = ids.map((id) => `${type}-${id}`);
                    const rows = await readRows(sessionId, keyIds);

                    for (let i = 0; i < ids.length; i++) {
                        const id = ids[i];
                        const keyId = keyIds[i];
                        let value = rows.has(keyId) ? rows.get(keyId) : null;
                        if (type === 'app-state-sync-key' && value) {
                            value = proto.Message.AppStateSyncKeyData.fromObject(value);
                        }
                        data[id] = value;
                    }

                    return data;
                },
                set: async (data) => {
                    if (!data || typeof data !== 'object') return;

                    const upserts = [];
                    const removals = [];

                    for (const category in data) {
                        const bucket = data[category];
                        if (!bucket || typeof bucket !== 'object') continue;
                        for (const id in bucket) {
                            const value = bucket[id];
                            const keyId = `${category}-${id}`;
                            if (value) {
                                upserts.push([keyId, value]);
                            } else {
                                removals.push(keyId);
                            }
                        }
                    }

                    if (upserts.length === 0 && removals.length === 0) return;

                    await enqueue(
                        sessionId,
                        async () => {
                            if (upserts.length > 0) {
                                await writeRows(sessionId, tenantId, upserts);
                            }
                            if (removals.length > 0) {
                                await deleteRows(sessionId, removals);
                            }
                        },
                        `keys.set(+${upserts.length}/-${removals.length})`,
                    );
                },
            },
        },
        saveCreds: async () => {
            await writeData(creds, CREDS_KEY);
            credSessions.add(sessionId);
            if (isCredsRegistered(creds)) {
                registeredSessions.add(sessionId);
            } else {
                registeredSessions.delete(sessionId);
            }
        },
        flush: () => flushSession(sessionId),
        readData,
        writeData,
        removeData,
    };
}

module.exports = {
    useMySQLAuthState,
    init,
    getPool,
    readKey,
    removeSession,
    importFromFolder,
    flushSession,
    flushDirtyKeys: flushSession,
    flushAll,
    getInFlightWrites,
    getStats,
    hasCreds: (sessionId) => credSessions.has(sessionId),
    isRegistered: (sessionId) => registeredSessions.has(sessionId),
    listCredSessions: () => [...credSessions],
    listRegisteredSessions: () => [...registeredSessions],
    getCachedCreds: (sessionId) => credsCache.get(sessionId) || null,
    close: async () => {
        await flushAll();
        if (pool) {
            await pool.end();
            pool = null;
        }
    },
};
