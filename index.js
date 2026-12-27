const fs = require('fs');
const path = require('path');

try {
    require('dotenv').config({ path: path.join(__dirname, '.env') });
} catch (_) {
    const envPath = path.join(__dirname, '.env');
    if (fs.existsSync(envPath)) {
        try {
            const lines = fs.readFileSync(envPath, 'utf8').split(/\r?\n/);
            for (const line of lines) {
                const trimmed = line.trim();
                if (!trimmed || trimmed.startsWith('#')) continue;
                const eqIdx = trimmed.indexOf('=');
                if (eqIdx === -1) continue;
                const k = trimmed.slice(0, eqIdx).trim();
                const v = trimmed.slice(eqIdx + 1).trim().replace(/^['"]|['"]$/g, '');
                if (k && process.env[k] === undefined) {
                    process.env[k] = v;
                }
            }
        } catch (_) {}
    }
}

const crypto = require('crypto');
const express = require('express');
const {
    default: makeWASocket,
    Browsers,
    DisconnectReason,
    downloadContentFromMessage,
    downloadMediaMessage,
    fetchLatestBaileysVersion,
    fetchLatestWaWebVersion,
    makeCacheableSignalKeyStore,
    normalizeMessageContent,
    proto,
} = require('@whiskeysockets/baileys');
const pino = require('pino');
const authStore = require('./mysqlAuthState');
const qrcode = require('qrcode-terminal');
const QRCodeCore = require('qrcode-terminal/vendor/QRCode');
const QRErrorCorrectLevel = require('qrcode-terminal/vendor/QRCode/QRErrorCorrectLevel');
const axios = require('axios');
const Redis = require('ioredis');
const { Readable, PassThrough } = require('stream');
const ffmpeg = require('fluent-ffmpeg');
const ffmpegPath = require('@ffmpeg-installer/ffmpeg').path;

ffmpeg.setFfmpegPath(ffmpegPath);

process.on('uncaughtException', (err) => {
    console.error('[UncaughtException] Fatal error:', err?.stack || err);
    setTimeout(() => process.exit(1), 500);
});
process.on('unhandledRejection', (reason) => {
    console.error('[UnhandledRejection]', reason?.message || reason);
});

const app = express();
app.use(express.json({ limit: '50mb' }));

const PORT = Number(process.env.PORT) || 3000;
const HOST = process.env.HOST || '127.0.0.1';
const sessionsRootDir = path.join(__dirname, 'sessions');
const legacyAuthFolder = path.join(__dirname, 'auth_info_baileys');

// Baileys auth state lives in MySQL (table `wa_auth_states`); the old on-disk folders are only
// read once to import existing sessions (see mysqlAuthState.js) and are never written to anymore.
function sessionIdFromAuthFolder(folder) {
    if (!folder) return null;
    if (folder === legacyAuthFolder) return 'default';
    const base = path.basename(folder);
    return base.startsWith('user_') ? base : null;
}

// True when a saved session exists in MySQL or still on disk (not imported yet)
function hasSavedSession(sessionId, folder) {
    return authStore.hasCreds(sessionId) || fs.existsSync(path.join(folder, 'creds.json'));
}

// ── Live WhatsApp Web Version Cache (6-hour TTL) ─────────────────────────────
const WA_VERSION_CACHE_TTL_MS = 6 * 60 * 60 * 1000;
let cachedWaVersion = null;
let cachedWaVersionAt = 0;
let waVersionInFlight = null;

function invalidateWaVersionCache() {
    cachedWaVersion = null;
    cachedWaVersionAt = 0;
}

function isValidVersionTuple(v) {
    return Array.isArray(v) && v.length === 3 && v.every((n) => Number.isFinite(Number(n)) && Number(n) > 0);
}

async function getLatestWaVersion(forceRefresh = false) {
    if (!forceRefresh && cachedWaVersion && Date.now() - cachedWaVersionAt < WA_VERSION_CACHE_TTL_MS) {
        return cachedWaVersion;
    }

    if (!forceRefresh && waVersionInFlight) {
        return waVersionInFlight;
    }

    waVersionInFlight = (async () => {
        // 1. Live WA Web revision directly from web.whatsapp.com/sw.js (most reliable)
        if (typeof fetchLatestWaWebVersion === 'function') {
            try {
                const res = await withTimeout(fetchLatestWaWebVersion(), 8000);
                if (res?.isLatest && isValidVersionTuple(res.version)) {
                    cachedWaVersion = res.version.map(Number);
                    cachedWaVersionAt = Date.now();
                    console.log(`[WAVersion] Fetched live WhatsApp Web version via sw.js: [${cachedWaVersion.join(', ')}]`);
                    return cachedWaVersion;
                }
            } catch (err) {
                console.warn('[WAVersion] fetchLatestWaWebVersion failed:', err?.message || err);
            }
        }

        // 2. Fallback: WhatsApp check-update JSON endpoint
        try {
            const resp = await axios.get('https://web.whatsapp.com/check-update?version=0&platform=web', {
                timeout: 6000,
                headers: {
                    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36',
                },
            });
            const verStr = String(resp?.data?.currentVersion || '').trim();
            const parts = verStr.split('.').map((p) => parseInt(p, 10));
            if (isValidVersionTuple(parts)) {
                cachedWaVersion = parts;
                cachedWaVersionAt = Date.now();
                console.log(`[WAVersion] Fetched live WhatsApp Web version via check-update: [${cachedWaVersion.join(', ')}]`);
                return cachedWaVersion;
            }
        } catch (err) {
            console.warn('[WAVersion] check-update fallback failed:', err?.message || err);
        }

        // 3. Fallback: Baileys GitHub version fetcher (or bundled default)
        if (typeof fetchLatestBaileysVersion === 'function') {
            try {
                const res = await withTimeout(fetchLatestBaileysVersion(), 8000);
                if (isValidVersionTuple(res?.version)) {
                    cachedWaVersion = res.version.map(Number);
                    cachedWaVersionAt = Date.now();
                    console.log(`[WAVersion] Using Baileys version fallback: [${cachedWaVersion.join(', ')}] (isLatest=${Boolean(res.isLatest)})`);
                    return cachedWaVersion;
                }
            } catch (err) {
                console.warn('[WAVersion] fetchLatestBaileysVersion fallback failed:', err?.message || err);
            }
        }

        return cachedWaVersion || undefined;
    })();

    try {
        return await waVersionInFlight;
    } finally {
        waVersionInFlight = null;
    }
}

function formatDisconnectReason(statusCode, rawMessage = null) {
    const code = Number(statusCode);
    const knownLabels = {
        401: '401 Logged Out',
        403: '403 Forbidden / Banned',
        405: '405 WA Version Outdated',
        408: '408 Connection Timeout',
        411: '411 Multidevice Mismatch',
        428: '428 Connection Closed',
        440: '440 Connection Replaced',
        500: '500 Bad Session',
        503: '503 Service Unavailable',
        515: '515 Restart Required',
    };
    if (Number.isFinite(code) && knownLabels[code]) {
        return knownLabels[code];
    }
    const cleanMsg = rawMessage ? String(rawMessage).trim() : '';
    if (Number.isFinite(code) && code > 0) {
        return cleanMsg ? `${code} ${cleanMsg}` : `Status ${code}`;
    }
    return cleanMsg || 'Connection Closed';
}

if (!fs.existsSync(sessionsRootDir)) {
    fs.mkdirSync(sessionsRootDir, { recursive: true });
}

// ── Security & Gateway Configuration ──
const API_SECRET = String(process.env.BAILEYS_API_SECRET || '').trim();
if (!API_SECRET) {
    console.warn('[Security] WARNING: BAILEYS_API_SECRET is not set; gateway HTTP API will fail closed (401).');
}

// ── Authentication Middleware ──
function authenticate(req, res, next) {
    const authHeader = req.headers['authorization'] || '';
    const token = authHeader.startsWith('Bearer ') ? authHeader.slice(7).trim() : '';

    if (!API_SECRET || !token) {
        return res.status(401).json({
            success: false,
            error: 'Unauthorized: Invalid or missing Bearer token.',
        });
    }

    const expectedBuf = Buffer.from(API_SECRET, 'utf8');
    const providedBuf = Buffer.from(token, 'utf8');
    if (expectedBuf.length !== providedBuf.length || !crypto.timingSafeEqual(expectedBuf, providedBuf)) {
        return res.status(401).json({
            success: false,
            error: 'Unauthorized: Invalid or missing Bearer token.',
        });
    }
    next();
}

/**
 * Pure-JS SVG QR code generator using qrcode-terminal's bundled QRCode matrix.
 * Returns a `data:image/svg+xml;base64,...` data URI with zero external dependencies.
 */
function generateQrSvgDataUri(text) {
    try {
        const qr = new QRCodeCore(-1, QRErrorCorrectLevel.M);
        qr.addData(text);
        qr.make();

        const count = qr.getModuleCount();
        const margin = 2;
        const size = count + margin * 2;
        let paths = '';

        for (let r = 0; r < count; r++) {
            for (let c = 0; c < count; c++) {
                if (qr.isDark(r, c)) {
                    paths += `M${c + margin},${r + margin}h1v1h-1z`;
                }
            }
        }

        const svg =
            `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 ${size} ${size}" shape-rendering="crispEdges">` +
            `<rect width="100%" height="100%" fill="#ffffff"/>` +
            `<path d="${paths}" fill="#09090b"/>` +
            `</svg>`;

        return `data:image/svg+xml;base64,${Buffer.from(svg).toString('base64')}`;
    } catch (err) {
        console.error('Failed to generate QR SVG:', err.message);
        return null;
    }
}

/**
 * Format uptime seconds into human-readable string (e.g. "2d 4h 12m 30s").
 */
function formatUptime(seconds) {
    const sec = Math.floor(Number(seconds) || 0);
    const d = Math.floor(sec / 86400);
    const h = Math.floor((sec % 86400) / 3600);
    const m = Math.floor((sec % 3600) / 60);
    const s = sec % 60;
    const parts = [];
    if (d > 0) parts.push(`${d}d`);
    if (h > 0 || d > 0) parts.push(`${h}h`);
    if (m > 0 || h > 0 || d > 0) parts.push(`${m}m`);
    parts.push(`${s}s`);
    return parts.join(' ');
}

/**
 * Format memory usage metrics in MB.
 */
function getMemoryMetrics() {
    const mem = process.memoryUsage();
    return {
        rss_mb: Math.round((mem.rss / 1024 / 1024) * 100) / 100,
        heap_used_mb: Math.round((mem.heapUsed / 1024 / 1024) * 100) / 100,
        heap_total_mb: Math.round((mem.heapTotal / 1024 / 1024) * 100) / 100,
        external_mb: Math.round((mem.external / 1024 / 1024) * 100) / 100,
    };
}

/**
 * Extract the connected WhatsApp phone number from a socket's user.id or persisted authState.creds.me.id
 * (e.g. "201012345678:12@s.whatsapp.net" -> "+201012345678").
 */
function getConnectedIdentity(targetSock, fallbackCreds = null) {
    const rawId =
        targetSock?.user?.id ||
        targetSock?.authState?.creds?.me?.id ||
        targetSock?.authState?.state?.creds?.me?.id ||
        fallbackCreds?.me?.id ||
        '';
    if (!rawId) return null;
    const digits = String(rawId).split('@')[0].split(':')[0].replace(/\D/g, '');
    return digits ? `+${digits}` : rawId;
}

function getAccountInfo(targetSock, fallbackCreds = null) {
    const me =
        targetSock?.user ||
        targetSock?.authState?.creds?.me ||
        targetSock?.authState?.state?.creds?.me ||
        fallbackCreds?.me ||
        null;
    return {
        phone: getConnectedIdentity(targetSock, fallbackCreds),
        name: me?.name || me?.notify || null,
        jid: me?.id || null,
    };
}

/**
 * Determine whether a Baileys socket's underlying WebSocket is actively OPEN (readyState === 1).
 */
function isSocketOpen(targetSock) {
    if (!targetSock || !targetSock.ws) return false;
    if (targetSock.ws.readyState === 1) return true;
    if (targetSock.ws.isOpen === true) return true;
    if (targetSock.ws.socket && targetSock.ws.socket.readyState === 1) return true;
    return false;
}

// ── Webhook configuration ──
// Primary transport: Redis list (RPUSH here -> `php artisan wa:redis-listen` BLPOPs it in Laravel).
// The old HTTP webhook is kept ONLY as a fallback so no event is lost while Redis is unreachable.
const WA_REDIS_URL = process.env.WA_REDIS_URL || 'redis://127.0.0.1:1980';
const WA_REDIS_QUEUE = 'wa_webhook_queue';

const redis = new Redis(WA_REDIS_URL, {
    enableOfflineQueue: false,      // fail fast while disconnected instead of buffering in memory
    maxRetriesPerRequest: 1,
    connectTimeout: 5000,
    retryStrategy: (times) => Math.min(times * 250, 3000), // keep reconnecting forever, max every 3s
});

let lastRedisErrorLog = 0;
redis.on('error', (err) => {
    // ioredis emits 'error' on every failed reconnect: log at most every 10s, never throw
    const now = Date.now();
    if (now - lastRedisErrorLog > 10000) {
        lastRedisErrorLog = now;
        console.error(`[Redis] connection error: ${err?.message || err}`);
    }
});
redis.on('ready', () => console.log(`[Redis] connected to ${WA_REDIS_URL}`));
redis.on('end', () => console.warn('[Redis] connection closed'));

const LARAVEL_WEBHOOK_URL = process.env.WEBHOOK_URL || 'http://127.0.0.1:8000/webhooks/baileys';
const WEBHOOK_SECRET = String(process.env.BAILEYS_WEBHOOK_SECRET || '').trim();
const LARAVEL_WEBHOOK_HEADERS = {
    'Content-Type': 'application/json',
    'Accept': 'application/json',
    ...(WEBHOOK_SECRET ? { 'X-Webhook-Secret': WEBHOOK_SECRET } : {}),
};

function forwardToLaravel(payload, label = payload.event || 'event', timeout = 4000, userId = null) {
    const enrichedPayload = { ...payload };
    if (userId !== null && userId !== undefined && userId !== 'default') {
        const numericId = Number(userId);
        enrichedPayload.user_id = !Number.isNaN(numericId) && String(numericId) === String(userId) ? numericId : userId;
        enrichedPayload.session_id = `user_${userId}`;
    }

    return new Promise((resolve) => {
        setImmediate(async () => {
            const who = `user_${userId ?? 'default'}`;

            try {
                await redis.rpush(WA_REDIS_QUEUE, JSON.stringify(enrichedPayload));
                console.log(`[${who}] Queued ${label} to Redis (${WA_REDIS_QUEUE})`);
                resolve({ queued: true });
                return;
            } catch (redisError) {
                console.error(`[${who}] Redis push failed for ${label}: ${redisError.message} - falling back to HTTP webhook`);
            }

            // Fallback: direct HTTP webhook so the event is not dropped
            try {
                const response = await axios.post(LARAVEL_WEBHOOK_URL, enrichedPayload, {
                    headers: LARAVEL_WEBHOOK_HEADERS,
                    timeout,
                });
                console.log(`[${who}] Forwarded ${label} to Laravel webhook (fallback, Status: ${response.status})`);
                resolve(response.data);
            } catch (error) {
                console.error(`[${who}] Failed to forward ${label} to Laravel webhook:`, error.message);
                resolve(null);
            }
        });

    });
}

// ── Media ──
const MAX_LIVE_MEDIA_BYTES = Math.max(1, Number(process.env.MAX_LIVE_MEDIA_MB) || 5) * 1024 * 1024; // 5MB default auto-download cap for live messages
const MAX_MEDIA_BYTES = MAX_LIVE_MEDIA_BYTES;
const MAX_ON_DEMAND_MEDIA_BYTES = 50 * 1024 * 1024; // 50MB ceiling for explicit on-demand downloads
const MAX_THUMBNAIL_BYTES = 50 * 1024; // 50KB strict cap on inline thumbnails
const MEDIA_TYPES = ['image', 'video', 'audio', 'document', 'sticker', 'contact'];

const silentLogger = pino({ level: 'silent' });
const baseBaileysLogger = pino({ level: process.env.BAILEYS_LOG_LEVEL || 'warn' });

/**
 * Real Pino child logger for Baileys sockets (`level: 'warn'` by default).
 * Provides full `.child()`, `.trace()`, `.debug()`, `.info()`, `.warn()`, `.error()`, `.fatal()` support.
 */
function createBaileysLogger(sessionId) {
    return baseBaileysLogger.child({ session: sessionId });
}

/**
 * Parse a single vCard 3.0 string into { name, phone, phones, vcard }.
 */
function parseVcardString(rawVcard, fallbackName = null) {
    const vcard = String(rawVcard || '').trim();
    let name = String(fallbackName || '').trim();

    if (!name && vcard) {
        const fnMatch = vcard.match(/^FN(?:;[^:]*)?:(.+)$/im);
        if (fnMatch && fnMatch[1]) {
            name = fnMatch[1].trim();
        } else {
            const nMatch = vcard.match(/^N(?:;[^:]*)?:([^;\r\n]*);([^;\r\n]*)/im);
            if (nMatch) {
                name = `${(nMatch[2] || '').trim()} ${(nMatch[1] || '').trim()}`.trim();
            }
        }
    }

    const phones = [];
    if (vcard) {
        const lines = vcard.split(/\r?\n/);
        for (const line of lines) {
            if (!/^(?:item\d+\.)?TEL/i.test(line)) continue;
            const waidMatch = line.match(/waid=(\d+)/i);
            const valuePart = line.includes(':') ? line.split(':').slice(1).join(':').trim() : '';
            const rawDigits = waidMatch?.[1] || valuePart.replace(/\D/g, '');
            if (rawDigits) {
                const formatted = `+${rawDigits}`;
                if (!phones.includes(formatted)) {
                    phones.push(formatted);
                }
            } else if (valuePart && !phones.includes(valuePart)) {
                phones.push(valuePart);
            }
        }
    }

    return {
        name: name || phones[0] || 'Contact',
        phone: phones[0] || '',
        phones,
        vcard,
    };
}

/**
 * Extract contact card(s) if the unwrapped message is contactMessage or contactsArrayMessage.
 */
function extractIncomingContacts(content) {
    if (content?.contactMessage) {
        const node = content.contactMessage;
        const parsed = parseVcardString(node.vcard, node.displayName);
        return {
            contacts: [parsed],
            displayName: parsed.name,
            contextInfo: node.contextInfo || null,
        };
    }

    if (content?.contactsArrayMessage) {
        const node = content.contactsArrayMessage;
        const rawList = Array.isArray(node.contacts) ? node.contacts : [];
        const contacts = rawList
            .map(c => parseVcardString(c?.vcard, c?.displayName))
            .filter(c => c.name || c.phone || c.vcard);

        if (contacts.length === 0) return null;
        return {
            contacts,
            displayName: node.displayName || contacts[0]?.name || 'Contacts',
            contextInfo: node.contextInfo || null,
        };
    }

    return null;
}

/**
 * Build a WhatsApp-compatible vCard 3.0 string from { name, phone, vcard? }.
 */
function buildVcardString(contactObj = {}) {
    if (contactObj?.vcard && /BEGIN:VCARD/i.test(String(contactObj.vcard))) {
        return String(contactObj.vcard).trim();
    }

    const cleanName = String(contactObj?.name || contactObj?.displayName || 'Contact').replace(/[\r\n]+/g, ' ').trim() || 'Contact';
    let digits = String(contactObj?.phone || '').replace(/\D/g, '');
    if (digits.length === 11 && digits.startsWith('01')) {
        digits = `2${digits}`;
    } else if (digits.startsWith('00') && digits.length > 4) {
        digits = digits.slice(2);
    }
    const displayPhone = digits ? `+${digits}` : String(contactObj?.phone || '').trim();

    const lines = [
        'BEGIN:VCARD',
        'VERSION:3.0',
        `FN:${cleanName}`,
        `N:;${cleanName};;;`,
    ];
    if (digits) {
        lines.push(`TEL;type=CELL;type=VOICE;waid=${digits}:${displayPhone}`);
    } else if (displayPhone) {
        lines.push(`TEL;type=CELL:${displayPhone}`);
    }
    lines.push('END:VCARD');
    return lines.join('\n');
}

const HD_DUAL_UPLOAD_ASSOCIATION_TYPES = new Set([
    5,  // proto.MessageAssociation.AssociationType.HD_VIDEO_DUAL_UPLOAD
    10, // proto.MessageAssociation.AssociationType.HD_IMAGE_DUAL_UPLOAD
    19, // proto.MessageAssociation.AssociationType.HEVC_VIDEO_DUAL_UPLOAD
    'HD_VIDEO_DUAL_UPLOAD',
    'HD_IMAGE_DUAL_UPLOAD',
    'HEVC_VIDEO_DUAL_UPLOAD',
]);

const ALBUM_ASSOCIATION_TYPES = new Set([
    1, // proto.MessageAssociation.AssociationType.MEDIA_ALBUM
    'MEDIA_ALBUM',
]);

/**
 * Inspect rawMessage (and any container wrappers such as associatedChildMessage / deviceSent / ephemeral)
 * BEFORE unwrapping, returning messageAssociation metadata if present.
 */
function extractMessageAssociation(rawMessage) {
    if (!rawMessage || typeof rawMessage !== 'object') return null;
    let current = rawMessage;
    let isAssociatedChild = false;
    let foundAssociation = null;

    for (let i = 0; i < 6; i++) {
        if (!current || typeof current !== 'object') break;
        if (current.associatedChildMessage) {
            isAssociatedChild = true;
        }
        const assoc = current.messageContextInfo?.messageAssociation;
        if (assoc && !foundAssociation) {
            foundAssociation = assoc;
        }
        const inner =
            current?.associatedChildMessage?.message ||
            current?.deviceSentMessage?.message ||
            current?.ephemeralMessage?.message ||
            current?.viewOnceMessage?.message ||
            current?.viewOnceMessageV2?.message ||
            current?.viewOnceMessageV2Extension?.message ||
            current?.documentWithCaptionMessage?.message ||
            current?.groupMentionedMessage?.message ||
            current?.botInvokeMessage?.message ||
            current?.groupStatusMessage?.message ||
            current?.groupStatusMessageV2?.message;
        if (!inner) break;
        current = inner;
    }

    if (!foundAssociation && current?.messageContextInfo?.messageAssociation) {
        foundAssociation = current.messageContextInfo.messageAssociation;
    }

    if (!foundAssociation && !isAssociatedChild) return null;
    return {
        isAssociatedChild,
        associationType: foundAssociation?.associationType ?? null,
        parentMessageKey: foundAssociation?.parentMessageKey || null,
        parentMessageId: foundAssociation?.parentMessageKey?.id || null,
        messageIndex: foundAssociation?.messageIndex ?? null,
    };
}

/** Unwrap nested WhatsApp container nodes (ephemeral, viewOnce, documentWithCaption, botInvoke, groupMentioned, lottieSticker, associatedChild, deviceSent). */
function unwrapMessageContent(rawMessage) {
    if (!rawMessage || typeof rawMessage !== 'object') return rawMessage;
    let current = normalizeMessageContent(rawMessage) || rawMessage;
    for (let i = 0; i < 6; i++) {
        const inner =
            current?.deviceSentMessage?.message ||
            current?.botInvokeMessage?.message ||
            current?.groupMentionedMessage?.message ||
            current?.lottieStickerMessage?.message ||
            current?.associatedChildMessage?.message ||
            current?.groupStatusMessage?.message ||
            current?.groupStatusMessageV2?.message ||
            current?.ephemeralMessage?.message ||
            current?.viewOnceMessage?.message ||
            current?.viewOnceMessageV2?.message ||
            current?.viewOnceMessageV2Extension?.message ||
            current?.documentWithCaptionMessage?.message ||
            current?.editedMessage?.message;
        if (!inner) break;
        current = normalizeMessageContent(inner) || inner;
    }
    return current;
}

const SYSTEM_ONLY_MESSAGE_KEYS = new Set([
    'senderKeyDistributionMessage',
    'messageContextInfo',
    'fastRatchetKeySenderKeyDistributionMessage',
]);

/**
 * Unwrap a message and determine its real content type without letting co-occurring
 * `senderKeyDistributionMessage` or `messageContextInfo` keys mask actual content.
 */
function classifyMessageContent(rawMessage) {
    const content = unwrapMessageContent(rawMessage) || rawMessage || {};
    const contentKeys = Object.keys(content || {}).filter(
        (k) => content[k] !== undefined && content[k] !== null
    );
    const rawKeys = Object.keys(rawMessage || {}).filter(
        (k) => rawMessage[k] !== undefined && rawMessage[k] !== null
    );
    const primaryKeys = contentKeys.filter((k) => !SYSTEM_ONLY_MESSAGE_KEYS.has(k) && k !== 'protocolMessage');
    const msgType =
        primaryKeys[0] ||
        (content.protocolMessage ? 'protocolMessage' : null) ||
        contentKeys[0] ||
        rawKeys.find((k) => !SYSTEM_ONLY_MESSAGE_KEYS.has(k) && k !== 'protocolMessage') ||
        rawKeys[0] ||
        null;

    const prot = content.protocolMessage || rawMessage?.protocolMessage;
    const isRevokeOrEdit = Boolean(
        prot && (
            prot.type === 0 ||
            prot.type === 'REVOKE' ||
            prot.type === 14 ||
            prot.type === 'MESSAGE_EDIT' ||
            prot.editedMessage
        )
    );
    const isSilentSystemOnly = primaryKeys.length === 0 && !isRevokeOrEdit && !content.editedMessage;

    return { content, msgType, isSilentSystemOnly };
}

/** Return { mediaType, node } if the (already unwrapped) message content is image/video/ptv/audio/document/sticker. */
function detectIncomingMedia(content) {
    if (content?.imageMessage) return { mediaType: 'image', node: content.imageMessage };
    if (content?.videoMessage) return { mediaType: 'video', node: content.videoMessage };
    if (content?.ptvMessage) return { mediaType: 'video', node: content.ptvMessage };
    if (content?.audioMessage) return { mediaType: 'audio', node: content.audioMessage };
    if (content?.documentMessage) return { mediaType: 'document', node: content.documentMessage };
    if (content?.stickerMessage) return { mediaType: 'sticker', node: content.stickerMessage };
    if (content?.lottieStickerMessage?.message?.stickerMessage) {
        return { mediaType: 'sticker', node: content.lottieStickerMessage.message.stickerMessage };
    }
    return null;
}

/** Extract readable text from standard, interactive, button, list, template, poll, location, or event messages. */
function extractTextFromContent(content, mediaInfo = null) {
    if (!content || typeof content !== 'object') return '';
    const direct =
        content.conversation ||
        content.extendedTextMessage?.text ||
        mediaInfo?.node?.caption;
    if (direct && String(direct).trim() !== '') {
        return String(direct).trim();
    }

    // Button / List / Template / Interactive responses (customer taps)
    const replyText =
        content.buttonsResponseMessage?.selectedDisplayText ||
        content.templateButtonReplyMessage?.selectedDisplayText ||
        content.listResponseMessage?.title ||
        content.listResponseMessage?.singleSelectReply?.selectedRowId ||
        content.interactiveResponseMessage?.body?.text;
    if (replyText && String(replyText).trim() !== '') {
        return String(replyText).trim();
    }

    // Business / Bot interactive, button, list, or template messages
    const interactive = content.interactiveMessage;
    if (interactive) {
        const parts = [
            interactive.header?.title,
            interactive.body?.text,
            interactive.footer?.text,
        ].filter(Boolean).map(s => String(s).trim()).filter(Boolean);
        if (parts.length > 0) return parts.join('\n');
    }

    if (content.buttonsMessage) {
        const parts = [content.buttonsMessage.contentText, content.buttonsMessage.footerText]
            .filter(Boolean).map(s => String(s).trim()).filter(Boolean);
        if (parts.length > 0) return parts.join('\n');
    }

    if (content.listMessage) {
        const parts = [content.listMessage.title, content.listMessage.description, content.listMessage.footerText]
            .filter(Boolean).map(s => String(s).trim()).filter(Boolean);
        if (parts.length > 0) return parts.join('\n');
    }

    const tpl =
        content.templateMessage?.hydratedFourRowTemplate ||
        content.templateMessage?.hydratedTemplate ||
        content.templateMessage?.fourRowTemplate;
    if (tpl) {
        const tplText = tpl.hydratedContentText || tpl.content || tpl.hydratedTitleText || '';
        if (String(tplText).trim() !== '') return String(tplText).trim();
    }

    // Location & Live Location
    const loc = content.locationMessage || content.liveLocationMessage;
    if (loc) {
        const lat = loc.degreesLatitude;
        const lng = loc.degreesLongitude;
        const label = [loc.name, loc.address].filter(Boolean).join(' — ');
        const mapUrl = (lat !== undefined && lng !== undefined) ? `https://maps.google.com/?q=${lat},${lng}` : '';
        return ['📍 Location', label, mapUrl].filter(Boolean).join('\n');
    }

    // Polls & Events
    const poll = content.pollCreationMessage || content.pollCreationMessageV2 || content.pollCreationMessageV3;
    if (poll?.name) {
        const opts = Array.isArray(poll.options) ? poll.options.map(o => `• ${o.optionName}`).filter(Boolean).join('\n') : '';
        return opts ? `📊 ${poll.name}\n${opts}` : `📊 ${poll.name}`;
    }

    if (content.eventMessage?.name) {
        return `📅 ${content.eventMessage.name}${content.eventMessage.description ? '\n' + content.eventMessage.description : ''}`;
    }

    if (content.orderMessage) {
        return `🛒 Order (${content.orderMessage.itemCount || 1} items)${content.orderMessage.message ? ': ' + content.orderMessage.message : ''}`;
    }

    if (content.productMessage?.product?.title) {
        return `🛍️ ${content.productMessage.product.title}`;
    }

    return '';
}

/**
 * Parse WhatsApp media fileLength (number, string, BigInt, or protobuf Long).
 */
function parseMediaFileLength(node) {
    const raw = node?.fileLength;
    if (raw === undefined || raw === null) return 0;
    if (typeof raw === 'number') return Number.isFinite(raw) && raw > 0 ? Math.floor(raw) : 0;
    if (typeof raw === 'bigint') return raw > 0n ? Number(raw) : 0;
    if (typeof raw === 'string') {
        const parsed = Number(raw);
        return Number.isFinite(parsed) && parsed > 0 ? Math.floor(parsed) : 0;
    }
    if (typeof raw === 'object') {
        if (typeof raw.toNumber === 'function') {
            try {
                const n = raw.toNumber();
                return Number.isFinite(n) && n > 0 ? Math.floor(n) : 0;
            } catch (_) {}
        }
        if (typeof raw.toString === 'function') {
            const parsed = Number(raw.toString());
            if (Number.isFinite(parsed) && parsed > 0) return Math.floor(parsed);
        }
        if (typeof raw.low === 'number') {
            const high = typeof raw.high === 'number' ? raw.high : 0;
            const n = high * 4294967296 + (raw.low >>> 0);
            return Number.isFinite(n) && n > 0 ? Math.floor(n) : 0;
        }
    }
    return 0;
}

/**
 * Safely encode a Buffer / Uint8Array / serialized Buffer / string into base64.
 */
function toBase64String(val) {
    if (!val) return null;
    try {
        if (Buffer.isBuffer(val)) {
            return val.length > 0 ? val.toString('base64') : null;
        }
        if (val instanceof Uint8Array || Array.isArray(val)) {
            const buf = Buffer.from(val);
            return buf.length > 0 ? buf.toString('base64') : null;
        }
        if (typeof val === 'object' && Array.isArray(val.data)) {
            const buf = Buffer.from(val.data);
            return buf.length > 0 ? buf.toString('base64') : null;
        }
        if (typeof val === 'string') {
            const trimmed = val.trim();
            return trimmed !== '' ? trimmed : null;
        }
    } catch (_) {}
    return null;
}

/**
 * Build a compact (< 1KB) wa_media_meta descriptor for on-demand media download via Baileys.
 * Returns null if the message lacks the encryption key or WhatsApp CDN path required to download it later.
 */
function buildWaMediaMeta(mediaInfo, msgKey = null) {
    const node = mediaInfo?.node;
    const mediaType = mediaInfo?.mediaType;
    if (!node || !mediaType) return null;

    const mediaKey = toBase64String(node.mediaKey);
    const directPath = typeof node.directPath === 'string' && node.directPath.trim() !== '' ? node.directPath.trim() : null;
    const url = typeof node.url === 'string' && node.url.trim() !== '' ? node.url.trim() : null;
    if (!mediaKey || (!directPath && !url)) {
        return null;
    }

    const isSticker = mediaType === 'sticker';
    const fileLength = parseMediaFileLength(node);
    const meta = {
        mediaType,
        mimetype: node.mimetype || (isSticker ? 'image/webp' : null),
        fileName: node.fileName || (isSticker ? 'sticker.webp' : null),
        fileLength: fileLength > 0 ? fileLength : null,
        url,
        directPath,
        mediaKey,
        fileEncSha256: toBase64String(node.fileEncSha256),
        fileSha256: toBase64String(node.fileSha256),
    };

    if (msgKey && (msgKey.id || msgKey.remoteJid)) {
        meta.key = {
            id: msgKey.id || null,
            remoteJid: msgKey.remoteJid || null,
            fromMe: Boolean(msgKey.fromMe),
            ...(msgKey.participant ? { participant: msgKey.participant } : {}),
        };
    }

    return meta;
}

/**
 * Download + base64-encode an incoming live media message (capped at MAX_LIVE_MEDIA_BYTES = 5MB by default).
 * Guarded by an AbortController + hard timeout so a stalled CDN stream can NEVER hang the handler.
 * Never throws: failures or >5MB files are reported as { error } so the message + wa_media_meta still reach Laravel.
 */
async function downloadIncomingMedia(targetSock, msg, { mediaType, node }, timeoutMs = 20000, maxBytes = MAX_LIVE_MEDIA_BYTES) {
    const declaredSize = parseMediaFileLength(node);
    if (declaredSize > maxBytes) {
        console.log(`Deferring ${mediaType} to on-demand download: ${declaredSize} bytes exceeds live cap (${maxBytes} bytes)`);
        return { error: 'too_large', fileLength: declaredSize };
    }

    const controller = new AbortController();
    let timer = null;

    try {
        const timeoutPromise = new Promise((_, reject) => {
            timer = setTimeout(() => {
                const timeoutErr = new Error(`media_download_timeout (${timeoutMs}ms)`);
                timeoutErr.code = 'ABORT_ERR';
                try { controller.abort(timeoutErr); } catch (_) {}
                reject(timeoutErr);
            }, timeoutMs);
            if (typeof timer.unref === 'function') timer.unref();
        });

        const downloadPromise = downloadMediaMessage(
            msg,
            'buffer',
            { options: { signal: controller.signal } },
            { logger: silentLogger, reuploadRequest: targetSock?.updateMediaMessage }
        );

        const buffer = await Promise.race([downloadPromise, timeoutPromise]);

        if (!buffer || buffer.length === 0) return { error: 'empty_buffer', fileLength: declaredSize || null };
        if (buffer.length > maxBytes) {
            console.log(`Deferring ${mediaType} to on-demand download after fetch: ${buffer.length} bytes exceeds live cap (${maxBytes} bytes)`);
            return { error: 'too_large', fileLength: buffer.length };
        }

        return {
            base64: buffer.toString('base64'),
            mimetype: node.mimetype || null,
            fileLength: buffer.length,
        };
    } catch (error) {
        console.error(`Failed to download incoming ${mediaType}:`, error?.message || error);
        return { error: error?.code === 'ABORT_ERR' ? 'download_timeout' : 'download_failed', fileLength: declaredSize || null };
    } finally {
        if (timer) clearTimeout(timer);
    }
}

/** Run async tasks with a strict concurrency cap so media downloads never flood the event loop. */
async function runWithConcurrency(items, concurrency, worker) {
    if (!Array.isArray(items) || items.length === 0) return;
    let index = 0;
    const workers = Array.from({ length: Math.min(concurrency, items.length) }, async () => {
        while (index < items.length) {
            const currentIdx = index++;
            try {
                await worker(items[currentIdx], currentIdx);
            } catch (err) {
                console.error(`[runWithConcurrency] Worker error at index ${currentIdx}:`, err?.stack || err);
            }
        }
    });
    await Promise.all(workers);
}

/**
 * Extract lightweight inline jpegThumbnail base64, strictly capped at <= MAX_THUMBNAIL_BYTES (50KB).
 */
function extractInlineThumbnailBase64(mediaInfo) {
    const rawThumb = mediaInfo?.node?.jpegThumbnail;
    if (!rawThumb) return null;
    try {
        let buf = null;
        if (Buffer.isBuffer(rawThumb)) {
            buf = rawThumb;
        } else if (rawThumb instanceof Uint8Array || Array.isArray(rawThumb)) {
            buf = Buffer.from(rawThumb);
        } else if (typeof rawThumb === 'object' && Array.isArray(rawThumb.data)) {
            buf = Buffer.from(rawThumb.data);
        } else if (typeof rawThumb === 'string') {
            const trimmed = rawThumb.trim();
            if (!trimmed) return null;
            const clean = trimmed.includes(',') ? trimmed.split(',', 2)[1] : trimmed;
            buf = Buffer.from(clean, 'base64');
        }
        if (!buf || buf.length === 0 || buf.length > MAX_THUMBNAIL_BYTES) {
            return null;
        }
        return buf.toString('base64');
    } catch (_) {}
    return null;
}

/** Default mimetypes for outgoing media when the caller doesn't supply one. */
function defaultMimetype(mediaType, isVoiceNote) {
    if (mediaType === 'audio') return isVoiceNote ? 'audio/ogg; codecs=opus' : 'audio/mpeg';
    if (mediaType === 'video') return 'video/mp4';
    if (mediaType === 'image') return 'image/jpeg';
    if (mediaType === 'sticker') return 'image/webp';
    return 'application/octet-stream';
}

/**
 * Convert an audio buffer or URL to an OPUS-encoded OGG buffer in memory for WhatsApp PTT voice notes.
 */
function convertToOpusVoiceNote(input) {
    return new Promise((resolve, reject) => {
        const inSource = Buffer.isBuffer(input) ? Readable.from(input) : input;
        const outStream = new PassThrough();
        const chunks = [];

        outStream.on('data', chunk => chunks.push(chunk));
        outStream.on('end', () => resolve(Buffer.concat(chunks)));
        outStream.on('error', reject);

        ffmpeg(inSource)
            .noVideo()
            .audioCodec('libopus')
            .audioChannels(1)
            .audioFrequency(48000)
            .audioBitrate('48k')
            .format('ogg')
            .outputOptions(['-avoid_negative_ts make_zero'])
            .on('error', err => reject(new Error(`FFmpeg voice note conversion failed: ${err.message}`)))
            .pipe(outStream, { end: true });
    });
}

function withTimeout(promise, ms) {
    return Promise.race([
        promise,
        new Promise((_, reject) => setTimeout(() => reject(new Error('timeout')), ms)),
    ]);
}

/**
 * Map Baileys' proto.WebMessageInfo.Status (number or enum name) to the CRM status.
 * ERROR=0, PENDING=1, SERVER_ACK=2, DELIVERY_ACK=3, READ=4, PLAYED=5
 */
function mapReceiptStatus(status) {
    const names = ['ERROR', 'PENDING', 'SERVER_ACK', 'DELIVERY_ACK', 'READ', 'PLAYED'];
    const name = typeof status === 'number' ? names[status] : String(status || '').toUpperCase();

    switch (name) {
        case 'ERROR': return 'failed';
        case 'SERVER_ACK': return 'sent';
        case 'DELIVERY_ACK': return 'delivered';
        case 'READ':
        case 'PLAYED': return 'read';
        default: return null; // PENDING / unknown: nothing to report
    }
}

/** Safely normalize msg.messageTimestamp (handles numbers, strings, BigInt, and Protobuf Long objects). */
function normalizeMessageTimestamp(ts) {
    if (ts === undefined || ts === null) return 0;
    if (typeof ts === 'object' && typeof ts.toNumber === 'function') {
        try {
            const n = ts.toNumber();
            if (Number.isFinite(n)) return n;
        } catch (_) {}
    }
    const n = Number(ts?.low ?? ts ?? 0);
    return Number.isFinite(n) ? n : 0;
}

/** Convert any timestamp (number, Long, or string) strictly to raw UNIX epoch integer seconds. */
function toEpochSeconds(value) {
    const n = normalizeMessageTimestamp(value);
    if (!n || n <= 0) return Math.floor(Date.now() / 1000);
    return n > 1e12 ? Math.floor(n / 1000) : Math.floor(n);
}

// ── LRU Cache with TTL support and maximum capacity bounds ──
class LRUCache {
    constructor(maxSize = 1000, defaultTtlMs = null) {
        this.maxSize = maxSize;
        this.defaultTtlMs = defaultTtlMs;
        this.cache = new Map();
    }

    get(key) {
        if (!this.cache.has(key)) return undefined;
        const entry = this.cache.get(key);
        if (entry.expiry && Date.now() > entry.expiry) {
            this.cache.delete(key);
            return undefined;
        }
        this.cache.delete(key);
        this.cache.set(key, entry);
        return entry.value;
    }

    set(key, value, ttlMs = this.defaultTtlMs) {
        if (this.cache.has(key)) {
            this.cache.delete(key);
        } else if (this.cache.size >= this.maxSize) {
            const oldestKey = this.cache.keys().next().value;
            this.cache.delete(oldestKey);
        }
        const expiry = ttlMs ? Date.now() + ttlMs : null;
        this.cache.set(key, { value, expiry });
    }

    has(key) {
        return this.get(key) !== undefined;
    }

    del(key) {
        return this.cache.delete(key);
    }

    delete(key) {
        return this.cache.delete(key);
    }

    clear() {
        this.cache.clear();
    }

    flushAll() {
        this.cache.clear();
    }

    close() {
        this.cache.clear();
    }

    get size() {
        return this.cache.size;
    }

    purgeExpired() {
        const now = Date.now();
        for (const [key, entry] of this.cache.entries()) {
            if (entry.expiry && now > entry.expiry) {
                this.cache.delete(key);
            }
        }
    }
}

// ── Presence & Profile Picture Caches ──
const PRESENCE_RESUBSCRIBE_MS = 60 * 1000;
const presenceSubscriptions = new LRUCache(1000, PRESENCE_RESUBSCRIBE_MS);
const lastForwardedPresence = new LRUCache(1000, 4000);

async function subscribeToPresence(targetSock, jid, userId = 'default') {
    if (!targetSock) return;
    const cacheKey = `${userId}:${jid}`;
    const last = presenceSubscriptions.get(cacheKey);
    if (last && Date.now() - last < PRESENCE_RESUBSCRIBE_MS) return;

    try {
        await targetSock.presenceSubscribe(jid);
        presenceSubscriptions.set(cacheKey, Date.now(), PRESENCE_RESUBSCRIBE_MS);
    } catch (error) {
        console.error(`presenceSubscribe failed for ${jid}:`, error.message);
    }
}

const isLidJid = (jid) => {
    if (!jid || typeof jid !== 'string') return false;
    const clean = jid.trim();
    return clean.endsWith('@lid') || clean.endsWith('@hosted.lid');
};

const isPhoneJid = (jid) => {
    if (!jid || typeof jid !== 'string') return false;
    const clean = jid.trim();
    return clean.endsWith('@s.whatsapp.net') || clean.endsWith('@c.us') || clean.endsWith('@hosted');
};

const isStatusOrBroadcastJid = (jid) => {
    if (!jid || typeof jid !== 'string') return true;
    const clean = jid.trim();
    return clean === 'status@broadcast' || clean.endsWith('@broadcast') || clean.endsWith('@newsletter');
};

const isJidIgnored = (jid) => {
    // Never ignore @lid / @hosted.lid JIDs; only ignore statuses, broadcasts, and newsletters
    return isStatusOrBroadcastJid(jid);
};

const AVATAR_TTL_FOUND_MS = 60 * 60 * 1000;
const AVATAR_TTL_MISSING_MS = 15 * 60 * 1000;
const GROUP_META_TTL_MS = 30 * 60 * 1000;
const GROUP_META_FAIL_TTL_MS = 5 * 60 * 1000;
const avatarCache = new LRUCache(1000);
const groupMetadataCache = new LRUCache(500, GROUP_META_TTL_MS);
const inFlightGroupMetadata = new Map();
const sharedMsgRetryCache = new LRUCache(1000, 60 * 60 * 1000);

function sanitizeGroupSubject(raw) {
    if (typeof raw !== 'string') return null;
    const trimmed = raw.trim();
    if (!trimmed) return null;
    const lower = trimmed.toLowerCase();
    if (lower === 'whatsapp group' || lower === 'unknown' || lower === 'null' || lower === 'undefined') {
        return null;
    }
    if (trimmed.includes('@')) return null;
    return trimmed;
}

/**
 * Retrieve group metadata from the 30-minute in-memory TTL cache.
 * When `allowNetworkFetch` is false (e.g. offline catch-up), NEVER sends a WhatsApp IQ query.
 * Deduplicates concurrent fetches and negatively caches failures for 5 minutes to prevent rate-limits.
 */
async function getGroupMetadataCached(targetSock, userKey, remoteJid, allowNetworkFetch = true) {
    if (!remoteJid || !remoteJid.endsWith('@g.us')) return null;
    const cacheKey = `${userKey}:${remoteJid}`;
    const cached = groupMetadataCache.get(cacheKey);
    if (cached) {
        return cached;
    }
    if (!allowNetworkFetch || !targetSock || typeof targetSock.groupMetadata !== 'function') {
        return null;
    }

    if (inFlightGroupMetadata.has(cacheKey)) {
        return inFlightGroupMetadata.get(cacheKey);
    }

    const fetchPromise = (async () => {
        try {
            const metadata = await withTimeout(targetSock.groupMetadata(remoteJid), 4000);
            if (metadata) {
                const participants = metadata.participants || [];
                const entry = {
                    id: metadata.id || remoteJid,
                    subject: sanitizeGroupSubject(metadata.subject),
                    participants,
                };
                groupMetadataCache.set(cacheKey, entry, GROUP_META_TTL_MS);

                // Harvest any LID <-> PN pairs exposed by group metadata into signalRepository
                const lidPairs = [];
                for (const p of participants) {
                    if (p?.id && isLidJid(p.id) && p?.phoneNumber && isPhoneJid(p.phoneNumber)) {
                        lidPairs.push({ lid: p.id, pn: p.phoneNumber });
                    } else if (p?.lid && isLidJid(p.lid) && p?.id && isPhoneJid(p.id)) {
                        lidPairs.push({ lid: p.lid, pn: p.id });
                    }
                }
                if (lidPairs.length > 0) {
                    targetSock.signalRepository?.lidMapping?.storeLIDPNMappings?.(lidPairs).catch(() => {});
                }
                return entry;
            }
        } catch (err) {
            console.warn(`[user_${userKey}] groupMetadata(${remoteJid}) failed (negatively cached 5m):`, err?.message || err);
        }

        const fallback = {
            id: remoteJid,
            subject: null,
            participants: [],
            _failed: true,
        };
        groupMetadataCache.set(cacheKey, fallback, GROUP_META_FAIL_TTL_MS);
        return fallback;
    })();

    inFlightGroupMetadata.set(cacheKey, fetchPromise);
    try {
        return await fetchPromise;
    } finally {
        if (inFlightGroupMetadata.get(cacheKey) === fetchPromise) {
            inFlightGroupMetadata.delete(cacheKey);
        }
    }
}

/**
 * Fetch ALL participating WhatsApp groups in a SINGLE IQ call (`groupFetchAllParticipating`),
 * warm the 30-minute `groupMetadataCache`, harvest participant LID <-> PN mappings,
 * and dispatch one `groups.sync` event to Redis so Laravel restores all real group names.
 */
async function syncAllGroupSubjects(targetSock, userKey, session) {
    if (!targetSock || typeof targetSock.groupFetchAllParticipating !== 'function') return;
    if (session.sock && session.sock !== targetSock) return;
    if (!isSocketOpen(targetSock)) return;

    session._syncingAllGroups = true;
    try {
        const allGroups = await withTimeout(targetSock.groupFetchAllParticipating(), 20000);
        if (!allGroups || typeof allGroups !== 'object') return;

        const groupsPayload = [];
        const lidPairs = [];

        for (const [jid, meta] of Object.entries(allGroups)) {
            const groupJid = meta?.id || jid;
            if (!groupJid || !groupJid.endsWith('@g.us')) continue;

            const subject = sanitizeGroupSubject(meta?.subject);
            const participants = Array.isArray(meta?.participants) ? meta.participants : [];

            groupMetadataCache.set(`${userKey}:${groupJid}`, {
                id: groupJid,
                subject,
                participants,
            }, GROUP_META_TTL_MS);

            if (subject) {
                groupsPayload.push({
                    jid: groupJid,
                    id: groupJid,
                    subject,
                    name: subject,
                });
            }

            for (const p of participants) {
                if (p?.id && isLidJid(p.id) && p?.phoneNumber && isPhoneJid(p.phoneNumber)) {
                    lidPairs.push({ lid: p.id, pn: p.phoneNumber });
                } else if (p?.lid && isLidJid(p.lid) && p?.id && isPhoneJid(p.id)) {
                    lidPairs.push({ lid: p.lid, pn: p.id });
                }
            }
        }

        if (lidPairs.length > 0) {
            targetSock.signalRepository?.lidMapping?.storeLIDPNMappings?.(lidPairs).catch(() => {});
        }

        console.log(
            `[${session.sessionId}] groupFetchAllParticipating synced ${Object.keys(allGroups).length} group(s) ` +
            `(${groupsPayload.length} with subjects, ${lidPairs.length} LID pairs)`
        );

        if (groupsPayload.length > 0) {
            await forwardToLaravel({
                event: 'groups.sync',
                groups: groupsPayload,
                user_id: userKey,
                session_id: session.sessionId,
            }, `groups.sync (${groupsPayload.length} groups)`, 15000, userKey);
        }
    } catch (err) {
        console.warn(`[${session.sessionId}] groupFetchAllParticipating failed:`, err?.message || err);
    } finally {
        session._syncingAllGroups = false;
    }
}

async function fetchProfilePicture(targetSock, jid, resolvedPhone = null) {
    if (!targetSock || !jid || isJidIgnored(jid)) {
        return null;
    }

    const isGroup = jid.endsWith('@g.us');
    const digits = (!isGroup && resolvedPhone)
        ? String(resolvedPhone).replace(/\D/g, '')
        : (!isGroup && jid.includes('@s.whatsapp.net'))
            ? jid.split('@')[0].split(':')[0].replace(/\D/g, '')
            : '';
    const canonicalJid = (!isGroup && digits) ? `${digits}@s.whatsapp.net` : jid;

    const cached = avatarCache.get(canonicalJid) ?? avatarCache.get(jid);
    if (cached !== undefined) {
        return cached;
    }

    let avatarUrl = null;
    const primaryTarget = canonicalJid || jid;
    try {
        avatarUrl = await withTimeout(targetSock.profilePictureUrl(primaryTarget, 'image'), 5000);
    } catch (err) {
        avatarUrl = null;
    }

    if (!avatarUrl && jid !== primaryTarget) {
        try {
            avatarUrl = await withTimeout(targetSock.profilePictureUrl(jid, 'image'), 5000);
        } catch (err) {
            avatarUrl = null;
        }
    }

    const ttl = avatarUrl ? AVATAR_TTL_FOUND_MS : AVATAR_TTL_MISSING_MS;
    avatarCache.set(canonicalJid, avatarUrl || null, ttl);
    if (jid !== canonicalJid) {
        avatarCache.set(jid, avatarUrl || null, ttl);
    }
    return avatarUrl || null;
}

setInterval(() => {
    presenceSubscriptions.purgeExpired();
    lastForwardedPresence.purgeExpired();
    avatarCache.purgeExpired();
    groupMetadataCache.purgeExpired();
    sharedMsgRetryCache.purgeExpired();
    if (typeof sessionManager !== 'undefined' && sessionManager?.sessions) {
        for (const s of sessionManager.sessions.values()) {
            s.messageCache?.purgeExpired();
            s.msgRetryCounterCache?.purgeExpired();
            s.recentMediaMessageIds?.purgeExpired();
            s.recentMessageIds?.purgeExpired();
        }
    }
}, 5 * 60 * 1000).unref();

/**
 * Resolve a WhatsApp @lid JID to its standard phone number digits (e.g. "+201061701474")
 * using message key alt fields, Baileys signalRepository, cached group metadata, or MySQL lid-mapping.
 */
async function resolvePhoneFromJid(jid, msg = null, targetSock = null, targetAuthFolder = null) {
    if (!jid || typeof jid !== 'string') return null;
    const cleanJid = jid.trim();
    if (isStatusOrBroadcastJid(cleanJid) || cleanJid.endsWith('@g.us')) {
        return null;
    }

    // If jid is already a standard phone JID (@s.whatsapp.net, @c.us, @hosted), extract digits directly
    if (isPhoneJid(cleanJid)) {
        const digits = cleanJid.split('@')[0].split(':')[0].replace(/\D/g, '');
        if (digits) return `+${digits}`;
    }

    const baseUser = (j) => String(j || '').trim().split('@')[0].split(':')[0];
    const isParticipantLookup = Boolean(
        msg?.key?.participant &&
        (cleanJid === msg.key.participant || baseUser(cleanJid) === baseUser(msg.key.participant))
    );

    const altCandidates = isParticipantLookup
        ? [msg?.key?.participantAlt, msg?.participantAlt, msg?.key?.participantPn, msg?.participantPn].filter(Boolean)
        : [
            msg?.key?.remoteJidAlt,
            msg?.remoteJidAlt,
            (!msg?.key?.remoteJid?.endsWith('@g.us') ? (msg?.key?.senderPn || msg?.senderPn) : null),
        ].filter(Boolean);

    for (const candidate of altCandidates) {
        if (typeof candidate === 'string' && !isLidJid(candidate) && !candidate.endsWith('@g.us')) {
            const digits = candidate.split('@')[0].split(':')[0].replace(/\D/g, '');
            if (digits) return `+${digits}`;
        }
    }

    if (isLidJid(cleanJid)) {
        const lidId = cleanJid.split('@')[0].split(':')[0].replace(/\D/g, '');
        const normalizedLid = lidId ? `${lidId}@lid` : cleanJid;

        try {
            const getPn = targetSock?.signalRepository?.lidMapping?.getPNForLID?.bind(targetSock.signalRepository.lidMapping);
            if (getPn) {
                const pnJid = (await getPn(cleanJid)) || (normalizedLid !== cleanJid ? await getPn(normalizedLid) : null);
                if (pnJid) {
                    const digits = String(pnJid).split('@')[0].split(':')[0].replace(/\D/g, '');
                    if (digits) return `+${digits}`;
                }
            }
        } catch (_) {}

        if (lidId) {
            // 1. MySQL auth state (key "lid-mapping-<lid>_reverse" of this session)
            const sessionIdForLookup = sessionIdFromAuthFolder(targetAuthFolder);
            if (sessionIdForLookup) {
                try {
                    const mapped = await authStore.readKey(sessionIdForLookup, `lid-mapping-${lidId}_reverse`);
                    const digits = String(mapped ?? '').replace(/\D/g, '');
                    if (digits) return `+${digits}`;
                } catch (_) {}
            }

            // 2. Check cached group metadata participants if this came from a group
            const remoteGroupJid = msg?.key?.remoteJid;
            if (remoteGroupJid && remoteGroupJid.endsWith('@g.us')) {
                const userKey = sessionIdForLookup ? sessionIdForLookup.replace(/^user_/, '') : 'default';
                const cachedMeta = groupMetadataCache.get(`${userKey}:${remoteGroupJid}`);
                const match = cachedMeta?.participants?.find(
                    (p) => p && (baseUser(p.id) === lidId || baseUser(p.lid) === lidId) && p.phoneNumber
                );
                if (match?.phoneNumber) {
                    const digits = String(match.phoneNumber).split('@')[0].split(':')[0].replace(/\D/g, '');
                    if (digits) return `+${digits}`;
                }
            }

            // 3. Legacy on-disk auth folders (sessions that were not migrated yet)
            const foldersToCheck = [targetAuthFolder, legacyAuthFolder].filter(Boolean);
            for (const folder of foldersToCheck) {
                const reverseFile = path.join(folder, `lid-mapping-${lidId}_reverse.json`);
                if (fs.existsSync(reverseFile)) {
                    try {
                        const mapped = JSON.parse(fs.readFileSync(reverseFile, 'utf8'));
                        const digits = String(mapped).replace(/\D/g, '');
                        if (digits) return `+${digits}`;
                    } catch (_) {}
                }
            }
        }
    }

    return null;
}

// ============================================================================
// Multi-Session Manager (Stores { [userId]: SessionState } in a Map)
// ============================================================================
class SessionManager {
    constructor() {
        /** @type {Map<string, object>} */
        this.sessions = new Map();
        /** @type {Map<string, NodeJS.Timeout>} */
        this.reconnectTimers = new Map();
    }

    clearReconnectTimer(key) {
        const timer = this.reconnectTimers.get(key);
        if (timer) {
            clearTimeout(timer);
            this.reconnectTimers.delete(key);
        }
    }

    scheduleReconnect(key, delayMs, task) {
        this.clearReconnectTimer(key);
        const timer = setTimeout(() => {
            this.reconnectTimers.delete(key);
            task();
        }, delayMs);
        this.reconnectTimers.set(key, timer);
        return timer;
    }

    closeSocket(session, reason = undefined) {
        if (!session) return;
        if (session.diagTimer) {
            clearInterval(session.diagTimer);
            session.diagTimer = null;
        }
        if (session.groupSyncTimer) {
            clearTimeout(session.groupSyncTimer);
            session.groupSyncTimer = null;
        }
        if (session.offlinePumpTimer) {
            clearTimeout(session.offlinePumpTimer);
            session.offlinePumpTimer = null;
        }
        if (!session.sock) return;
        const oldSock = session.sock;
        session.sock = null;
        try {
            oldSock.ev?.removeAllListeners?.('connection.update');
            oldSock.ev?.removeAllListeners?.('creds.update');
            oldSock.ev?.removeAllListeners?.('messages.upsert');
        } catch (_) {}
        try {
            oldSock.end(reason);
        } catch (_) {}
    }

    normalizeKey(userId) {
        if (userId === undefined || userId === null || String(userId).trim() === '') {
            return 'default';
        }
        return String(userId).trim().replace(/^user_/, '');
    }

    getAuthFolder(key) {
        if (key === 'default') {
            return legacyAuthFolder;
        }
        return path.join(sessionsRootDir, `user_${key}`);
    }

    getContactsCachePath(key) {
        const authFolder = this.getAuthFolder(key);
        if (!fs.existsSync(authFolder)) {
            try { fs.mkdirSync(authFolder, { recursive: true }); } catch (_) {}
        }
        return path.join(authFolder, 'contacts_cache.json');
    }

    loadCachedContacts(key) {
        try {
            const filePath = this.getContactsCachePath(key);
            if (fs.existsSync(filePath)) {
                const raw = fs.readFileSync(filePath, 'utf8');
                return JSON.parse(raw) || {};
            }
        } catch (e) {
            console.warn(`[user_${key}] Error reading contacts cache:`, e.message);
        }
        return {};
    }

    saveCachedContacts(key, newContacts) {
        if (!Array.isArray(newContacts) || newContacts.length === 0) return;
        try {
            const cache = this.loadCachedContacts(key);
            let updated = false;
            for (const c of newContacts) {
                const id = c?.id || c?.jid;
                if (!id || isJidIgnored(id) || id.endsWith('@g.us')) continue;

                const existing = cache[id] || {};
                const name = c.name || existing.name || null;
                const notify = c.notify || existing.notify || null;
                const verifiedName = c.verifiedName || existing.verifiedName || null;
                const imgUrl = c.imgUrl || existing.imgUrl || null;

                cache[id] = {
                    id,
                    name,
                    notify,
                    verifiedName,
                    imgUrl,
                    isGroup: false,
                    updatedAt: Date.now(),
                };
                updated = true;
            }

            if (updated) {
                const filePath = this.getContactsCachePath(key);
                fs.writeFileSync(filePath, JSON.stringify(cache, null, 2), 'utf8');
            }
        } catch (e) {
            console.warn(`[user_${key}] Error saving contacts cache:`, e.message);
        }
    }

    getSession(userId) {
        const key = this.normalizeKey(userId);
        return this.sessions.get(key) || null;
    }

    /**
     * Find the active socket for sending/actions:
     * 1. When `userId` is explicitly provided, STRICTLY resolve only that user's connected session
     *    (never fall back to another agent's or team leader's WhatsApp session).
     * 2. When `userId` is omitted/null, fall back to `default` or any connected session.
     */
    resolveActiveSession(userId = null) {
        if (userId !== undefined && userId !== null && String(userId).trim() !== '') {
            const session = this.getSession(userId);
            if (!session || !session.sock) {
                return null;
            }
            const socketReady = session.sock.ws?.readyState === 1 || isSocketOpen(session.sock);
            if (session.status === 'connected' || (socketReady && !session.qr)) {
                return session;
            }
            return null;
        }

        const defaultSession = this.sessions.get('default');
        if (defaultSession && defaultSession.status === 'connected' && defaultSession.sock) {
            return defaultSession;
        }

        for (const session of this.sessions.values()) {
            if (session.status === 'connected' && session.sock) {
                return session;
            }
        }

        return null;
    }

    notifyWaiters(session) {
        if (!session.waiters || session.waiters.length === 0) return;
        const waiters = session.waiters.splice(0, session.waiters.length);
        for (const resolve of waiters) {
            try {
                resolve(session);
            } catch (_) {}
        }
    }

    waitForQrOrOpen(session, timeoutMs = 4500) {
        if (session.status === 'connected' || (session.status === 'qr_ready' && session.qr)) {
            return Promise.resolve(session);
        }
        return new Promise((resolve) => {
            const timer = setTimeout(() => {
                session.waiters = (session.waiters || []).filter(w => w !== onReady);
                resolve(session);
            }, timeoutMs);

            const onReady = (s) => {
                clearTimeout(timer);
                resolve(s);
            };

            session.waiters = session.waiters || [];
            session.waiters.push(onReady);
        });
    }

    async initSession(userId, options = { waitForQrMs: 0, forceNew: false }) {
        const key = this.normalizeKey(userId);
        const sessionId = key === 'default' ? 'default' : `user_${key}`;
        const authFolder = this.getAuthFolder(key);
        const forceNew = Boolean(options?.forceNew);
        const waitForQrMs = Number(options?.waitForQrMs || 0);

        let session = this.sessions.get(key);

        if (forceNew) {
            // Never destroy an already connected session
            if (session && session.sock && session.status === 'connected' && (session.sock.ws?.readyState === 1 || isSocketOpen(session.sock))) {
                return session;
            }

            this.clearReconnectTimer(key);

            if (session) {
                session.isRestarting = true;
                this.closeSocket(session, new Error('Force new QR session'));
                session.initPromise = null;
                session.qr = null;
                session.credsMe = null;
                session.lastDisconnect = null;
                session.reconnectAttempts = 0;
                session.status = 'connecting';
                session.isRestarting = false;
            }

            try {
                await authStore.removeSession(sessionId);
                console.log(`[${sessionId}] Cleared stale auth state from MySQL for fresh QR generation.`);
            } catch (dbErr) {
                console.warn(`[${sessionId}] Failed clearing stale auth state on forceNew:`, dbErr.message);
            }

            if (fs.existsSync(authFolder)) {
                try {
                    fs.rmSync(authFolder, { recursive: true, force: true });
                } catch (_) {}
            }
        } else {
            if (session && session.initPromise) {
                await session.initPromise;
                if (waitForQrMs > 0) {
                    await this.waitForQrOrOpen(session, waitForQrMs);
                }
                return session;
            }

            if (session && session.sock && (session.status === 'connected' || session.status === 'qr_ready' || session.status === 'connecting')) {
                if (waitForQrMs > 0) {
                    await this.waitForQrOrOpen(session, waitForQrMs);
                }
                return session;
            }
        }

        // Always cancel any pending reconnect timer and close any stale socket before opening a new one
        this.clearReconnectTimer(key);
        if (session && session.sock) {
            this.closeSocket(session, new Error('Replacing stale socket'));
        }

        // Auth state is stored in MySQL (wa_auth_states) - no on-disk session folder is created anymore

        if (!session) {
            session = {
                userId: key,
                sessionId,
                authFolder,
                sock: null,
                status: 'connecting',
                qr: null,
                credsMe: null,
                lastDisconnect: null,
                isRestarting: false,
                initPromise: null,
                waiters: [],
                startedAt: Date.now(),
                reconnectAttempts: 0,
                messageCache: new LRUCache(2000, 12 * 60 * 60 * 1000),
                msgRetryCounterCache: new LRUCache(1000, 60 * 60 * 1000),
                recentMediaMessageIds: new LRUCache(2000, 10 * 60 * 1000),
                recentMessageIds: new LRUCache(3000, 10 * 60 * 1000),
                onDemandOldestByJid: new Map(),
            };
            this.sessions.set(key, session);
        } else {
            session.status = 'connecting';
            session.authFolder = authFolder;
            if (!session.messageCache) {
                session.messageCache = new LRUCache(2000, 12 * 60 * 60 * 1000);
            }
            if (!session.msgRetryCounterCache) {
                session.msgRetryCounterCache = new LRUCache(1000, 60 * 60 * 1000);
            }
            if (!session.recentMediaMessageIds) {
                session.recentMediaMessageIds = new LRUCache(2000, 10 * 60 * 1000);
            }
            if (!session.recentMessageIds) {
                session.recentMessageIds = new LRUCache(3000, 10 * 60 * 1000);
            }
            if (!session.onDemandOldestByJid) {
                session.onDemandOldestByJid = new Map();
            }
        }

        const markConnected = (activeSock) => {
            if (session.sock && session.sock !== activeSock) return;
            const wasConnected = session.status === 'connected';
            session.status = 'connected';
            session.qr = null;
            session.lastDisconnect = null;
            session.reconnectAttempts = 0;
            this.notifyWaiters(session);

            if (!wasConnected) {
                const account = getAccountInfo(activeSock, { me: session.credsMe });
                if (account.phone) {
                    session.phone = account.phone;
                }
                console.log(`[${session.sessionId}] WhatsApp session connected (${account.phone || 'ready'})!`);
                if (key !== 'default') {
                    forwardToLaravel({
                        event: 'session.status',
                        status: 'connected',
                        whatsapp_status: 'connected',
                        whatsapp_session_id: session.sessionId,
                        whatsapp_number: account.phone,
                        account,
                    }, 'session.status', 5000, key);
                }
            }
        };

        session.initPromise = (async () => {
            try {
                // MySQL auth state; imports a legacy ./sessions/user_X folder into the DB once
                const { state, saveCreds } = await authStore.useMySQLAuthState(session.sessionId, {
                    legacyFolder: authFolder,
                });
                if (state?.creds?.me?.id) {
                    session.credsMe = state.creds.me;
                }

                // Always fetch live WhatsApp Web version (cached 6h) so WhatsApp never rejects with HTTP 405
                const waVersion = await getLatestWaVersion(forceNew);
                const baileysLogger = createBaileysLogger(session.sessionId);
                const auth = {
                    creds: state.creds,
                    keys: makeCacheableSignalKeyStore(state.keys, baileysLogger),
                };

                const sock = makeWASocket({
                    ...(waVersion ? { version: waVersion } : {}),
                    auth,
                    logger: baileysLogger,
                    printQRInTerminal: false,
                    syncFullHistory: true,
                    markOnlineOnConnect: true,
                    browser: Browsers.macOS('Chrome'),
                    keepAliveIntervalMs: 25000,
                    defaultQueryTimeoutMs: 20000,
                    shouldIgnoreJid: (jid) => isJidIgnored(jid),
                    shouldSyncHistoryMessage: () => true,
                    msgRetryCounterCache: session.msgRetryCounterCache,
                    retryRequestDelayMs: 250,
                    maxMsgRetryCount: 5,
                    enableAutoSessionRecreation: true,
                    enableRecentMessageCache: true,
                    getMessage: async (msgKey) => {
                        if (!msgKey?.id || !session.messageCache) return undefined;
                        return session.messageCache.get(String(msgKey.id));
                    },
                    cachedGroupMetadata: async (jid) => {
                        const cached = groupMetadataCache.get(`${key}:${jid}`);
                        return cached && !cached._failed ? cached : undefined;
                    },
                });

                if (typeof sock.sendMessage === 'function') {
                    const origSendMessage = sock.sendMessage.bind(sock);
                    sock.sendMessage = async (...args) => {
                        const sent = await origSendMessage(...args);
                        if (sent?.key?.id && sent?.message && session.messageCache) {
                            session.messageCache.set(String(sent.key.id), sent.message);
                        }
                        return sent;
                    };
                }

                if (sock.authState && !sock.authState.state) {
                    sock.authState.state = state;
                }

                if (sock.ws && !('readyState' in sock.ws)) {
                    Object.defineProperty(sock.ws, 'readyState', {
                        get() {
                            if (this.socket && typeof this.socket.readyState === 'number') {
                                return this.socket.readyState;
                            }
                            return this.isOpen ? 1 : 0;
                        },
                        configurable: true,
                    });
                }

                session.sock = sock;

                // Per-socket low-level stanza diagnostics + automatic offline batch pump
                const diag = {
                    rawMessagesTotal: 0,
                    rawOfflineMessagesTotal: 0,
                    upsertsTotal: 0,
                    windowRawMessages: 0,
                    windowUpserts: 0,
                    windowIb: 0,
                    windowOfflineStanzas: 0,
                    offlineCounts: { message: 0, receipt: 0, notification: 0, call: 0, total: 0 },
                    lastOfflineStanzaAt: 0,
                    offlineBatchNum: 1,
                    countAtLastPump: 0,
                    consecutiveEmptyBatches: 0,
                    fallbackAckAttempted: false,
                    recentBatchStanzas: [],
                    offlinePreview: null,
                    offlineComplete: null,
                    hadActivity: false,
                    idleSummaryLogged: false,
                    groupSyncScheduled: false,
                };
                session.diag = diag;

                if (session.diagTimer) {
                    clearInterval(session.diagTimer);
                    session.diagTimer = null;
                }
                if (session.groupSyncTimer) {
                    clearTimeout(session.groupSyncTimer);
                    session.groupSyncTimer = null;
                }
                if (session.offlinePumpTimer) {
                    clearTimeout(session.offlinePumpTimer);
                    session.offlinePumpTimer = null;
                }

                const clearOfflinePumpTimer = () => {
                    if (session.offlinePumpTimer) {
                        clearTimeout(session.offlinePumpTimer);
                        session.offlinePumpTimer = null;
                    }
                };

                const requestNextOfflineBatch = async () => {
                    if (session.sock !== sock || !isSocketOpen(sock)) return;
                    if (!diag.offlinePreview || diag.offlineComplete) return;

                    // If MySQL auth writes for the just-finished batch are still committing, defer 1s
                    const authStats = authStore.getStats(session.sessionId);
                    if (authStats.inFlightWrites > 0) {
                        scheduleOfflinePump(1000);
                        return;
                    }

                    const expectedTotal = diag.offlinePreview?.count || '?';
                    const receivedNow = diag.offlineCounts.total;

                    if (diag.offlineBatchNum > 1 && receivedNow === diag.countAtLastPump) {
                        diag.consecutiveEmptyBatches++;
                    } else {
                        diag.consecutiveEmptyBatches = 0;
                    }

                    if (diag.consecutiveEmptyBatches >= 3) {
                        console.warn(
                            `[${session.sessionId}] [Offline Pump] Circuit breaker tripped after 3 consecutive empty offline_batch requests ` +
                            `(received ${receivedNow}/~${expectedTotal}: msg=${diag.offlineCounts.message}, receipt=${diag.offlineCounts.receipt}, ` +
                            `notif=${diag.offlineCounts.notification}, call=${diag.offlineCounts.call}, ` +
                            `recentNonMsgBatchTail=${diag.recentBatchStanzas.length})`
                        );

                        // Missing-ACK protection: if an unhandled offline notification/receipt/call in the stalled batch wasn't ACKed,
                        // send fallback ACKs for the tail and probe one final offline_batch.
                        if (!diag.fallbackAckAttempted && diag.recentBatchStanzas.length > 0 && typeof sock.sendMessageAck === 'function') {
                            diag.fallbackAckAttempted = true;
                            const tail = diag.recentBatchStanzas.slice(-10);
                            let ackedCount = 0;
                            for (const stanza of tail) {
                                try {
                                    await sock.sendMessageAck(stanza);
                                    ackedCount++;
                                } catch (ackErr) {
                                    console.warn(`[${session.sessionId}] [Offline Pump] Fallback ACK failed for ${stanza?.tag}:${stanza?.attrs?.id}:`, ackErr?.message || ackErr);
                                }
                            }
                            console.warn(
                                `[${session.sessionId}] [Offline Pump] Sent ${ackedCount} fallback ACK(s) for stalled batch tail ` +
                                `(${tail.map((s) => `${s?.tag}:${s?.attrs?.type || 'default'}`).join(', ')}) — probing one final offline_batch...`
                            );
                            diag.recentBatchStanzas = [];
                            diag.consecutiveEmptyBatches = 2; // Allows exactly 1 final probe before stopping
                            try {
                                await sock.sendNode({
                                    tag: 'ib',
                                    attrs: {},
                                    content: [{ tag: 'offline_batch', attrs: { count: '100' } }],
                                });
                                scheduleOfflinePump(3000);
                            } catch (probeErr) {
                                console.error(`[${session.sessionId}] [Offline Pump] Final offline_batch probe failed:`, probeErr?.stack || probeErr);
                            }
                        }
                        return;
                    }

                    const finishedBatch = diag.offlineBatchNum;
                    diag.offlineBatchNum++;
                    diag.countAtLastPump = receivedNow;
                    diag.recentBatchStanzas = [];

                    console.log(
                        `[${session.sessionId}] Offline batch #${finishedBatch} stalled/finished ` +
                        `(received ${receivedNow}/~${expectedTotal} offline stanzas: msg=${diag.offlineCounts.message}, ` +
                        `receipt=${diag.offlineCounts.receipt}, notif=${diag.offlineCounts.notification}, call=${diag.offlineCounts.call}) ` +
                        `— requesting next offline_batch...`
                    );

                    try {
                        await sock.sendNode({
                            tag: 'ib',
                            attrs: {},
                            content: [{ tag: 'offline_batch', attrs: { count: '100' } }],
                        });
                        // Re-arm timer so if WhatsApp sends 0 new stanzas, the circuit breaker advances after 3s
                        scheduleOfflinePump(3000);
                    } catch (pumpErr) {
                        console.error(`[${session.sessionId}] [Offline Pump] Failed sending offline_batch:`, pumpErr?.stack || pumpErr);
                    }
                };

                const scheduleOfflinePump = (delayMs = 3000) => {
                    if (session.sock !== sock || !diag.offlinePreview || diag.offlineComplete) return;
                    clearOfflinePumpTimer();
                    session.offlinePumpTimer = setTimeout(() => {
                        session.offlinePumpTimer = null;
                        requestNextOfflineBatch().catch((err) => {
                            console.error(`[${session.sessionId}] [Offline Pump] Unexpected error:`, err?.stack || err);
                        });
                    }, delayMs);
                    if (typeof session.offlinePumpTimer.unref === 'function') {
                        session.offlinePumpTimer.unref();
                    }
                };

                const recordOfflineStanza = (tag, node) => {
                    if (node?.attrs?.offline === undefined) return;
                    diag.offlineCounts[tag] = (diag.offlineCounts[tag] || 0) + 1;
                    diag.offlineCounts.total++;
                    diag.windowOfflineStanzas++;
                    diag.lastOfflineStanzaAt = Date.now();
                    diag.hadActivity = true;
                    diag.idleSummaryLogged = false;
                    if (tag !== 'message') {
                        diag.recentBatchStanzas.push(node);
                        if (diag.recentBatchStanzas.length > 120) {
                            diag.recentBatchStanzas.shift();
                        }
                    }
                    if (diag.offlinePreview && !diag.offlineComplete) {
                        scheduleOfflinePump(3000);
                    }
                };

                const scheduleInitialGroupSync = () => {
                    if (diag.groupSyncScheduled) return;
                    diag.groupSyncScheduled = true;
                    session.groupSyncTimer = setTimeout(() => {
                        session.groupSyncTimer = null;
                        syncAllGroupSubjects(sock, key, session).catch((err) => {
                            console.warn(`[${session.sessionId}] Initial group sync error:`, err?.message || err);
                        });
                    }, 3000);
                    if (typeof session.groupSyncTimer.unref === 'function') {
                        session.groupSyncTimer.unref();
                    }
                };

                // Immediately mark connected when WhatsApp emits CB:success (before slow pre-key/digest queries)
                if (sock.ws && typeof sock.ws.on === 'function') {
                    sock.ws.on('CB:success', () => {
                        markConnected(sock);
                    });
                    sock.ws.on('CB:stream:error', (node) => {
                        console.error(`[${session.sessionId}] WhatsApp stream error:`, JSON.stringify(node?.attrs || node));
                    });
                    sock.ws.on('CB:ib', (node) => {
                        diag.windowIb++;
                        const children = Array.isArray(node?.content) ? node.content : [];
                        const summary = children.map((c) => ({ tag: c?.tag, attrs: c?.attrs || {} }));
                        console.log(`[${session.sessionId}] [WS CB:ib]`, JSON.stringify({ attrs: node?.attrs || {}, children: summary }));
                        for (const c of children) {
                            if (c?.tag === 'offline_preview') {
                                diag.offlinePreview = c.attrs || {};
                                diag.offlineComplete = null;
                                diag.hadActivity = true;
                                diag.idleSummaryLogged = false;
                                console.log(`[${session.sessionId}] [Offline] WhatsApp offline_preview:`, JSON.stringify(diag.offlinePreview));
                                scheduleOfflinePump(3000);
                            } else if (c?.tag === 'offline') {
                                diag.offlineComplete = c.attrs || {};
                                clearOfflinePumpTimer();
                                console.log(
                                    `[${session.sessionId}] [Offline] WhatsApp declared offline delivery finished: ${JSON.stringify(diag.offlineComplete)} ` +
                                    `(batches=${diag.offlineBatchNum}, total=${diag.offlineCounts.total}: msg=${diag.offlineCounts.message}, ` +
                                    `receipt=${diag.offlineCounts.receipt}, notif=${diag.offlineCounts.notification}, call=${diag.offlineCounts.call})`
                                );
                            }
                        }
                    });
                    sock.ws.on('CB:message', (node) => {
                        diag.rawMessagesTotal++;
                        diag.windowRawMessages++;
                        diag.hadActivity = true;
                        diag.idleSummaryLogged = false;
                        if (node?.attrs?.offline !== undefined) {
                            diag.rawOfflineMessagesTotal++;
                            recordOfflineStanza('message', node);
                        }
                    });
                    sock.ws.on('CB:receipt', (node) => {
                        recordOfflineStanza('receipt', node);
                    });
                    sock.ws.on('CB:notification', (node) => {
                        recordOfflineStanza('notification', node);
                    });
                    sock.ws.on('CB:call', (node) => {
                        recordOfflineStanza('call', node);
                    });
                }

                // Lightweight 20-second diagnostic heartbeat (active only during catch-up/traffic + 1 idle summary)
                session.diagTimer = setInterval(() => {
                    if (session.sock !== sock) {
                        clearInterval(session.diagTimer);
                        session.diagTimer = null;
                        return;
                    }
                    const authStats = authStore.getStats(session.sessionId);
                    const wsReady = sock.ws?.readyState ?? (isSocketOpen(sock) ? 1 : 0);
                    const hasWindowActivity =
                        diag.windowRawMessages > 0 ||
                        diag.windowUpserts > 0 ||
                        diag.windowIb > 0 ||
                        diag.windowOfflineStanzas > 0 ||
                        authStats.inFlightWrites > 0 ||
                        authStats.inFlightReads > 0;

                    if (hasWindowActivity) {
                        diag.idleSummaryLogged = false;
                        console.log(
                            `[${session.sessionId}] [Heartbeat 20s] ws.readyState=${wsReady} | ` +
                            `CB:message=+${diag.windowRawMessages} (total=${diag.rawMessagesTotal}, offline=${diag.rawOfflineMessagesTotal}) | ` +
                            `offlineAll=+${diag.windowOfflineStanzas} (total=${diag.offlineCounts.total}: msg=${diag.offlineCounts.message}, r=${diag.offlineCounts.receipt}, n=${diag.offlineCounts.notification}, c=${diag.offlineCounts.call}) | ` +
                            `messages.upsert=+${diag.windowUpserts} (total=${diag.upsertsTotal}) | ` +
                            `inFlightMySQLAuthWrites=${authStats.inFlightWrites} (global=${authStats.totalInFlightWrites}, reads=${authStats.inFlightReads}) | ` +
                            `offlineComplete=${diag.offlineComplete ? JSON.stringify(diag.offlineComplete) : 'pending'}`
                        );
                        if (diag.windowRawMessages > 0 && diag.windowUpserts === 0) {
                            console.warn(
                                `[${session.sessionId}] [DIAG WARNING] Received ${diag.windowRawMessages} raw CB:message stanzas in 20s ` +
                                `but 0 messages.upsert emitted — possible internal Baileys processingMutex/decrypt stall!`
                            );
                        }
                    } else if (diag.hadActivity && !diag.idleSummaryLogged) {
                        diag.idleSummaryLogged = true;
                        console.log(
                            `[${session.sessionId}] [Heartbeat IDLE] Traffic dropped to 0 for 20s | ws.readyState=${wsReady} | ` +
                            `CB:message total=${diag.rawMessagesTotal} (offline=${diag.rawOfflineMessagesTotal}) | ` +
                            `offlineAll total=${diag.offlineCounts.total} (msg=${diag.offlineCounts.message}, r=${diag.offlineCounts.receipt}, n=${diag.offlineCounts.notification}, c=${diag.offlineCounts.call}) | ` +
                            `messages.upsert total=${diag.upsertsTotal} | ` +
                            `inFlightMySQLAuthWrites=${authStats.inFlightWrites} (global=${authStats.totalInFlightWrites}) | ` +
                            `offlinePreview=${diag.offlinePreview ? JSON.stringify(diag.offlinePreview) : 'none'} | ` +
                            `offlineComplete=${diag.offlineComplete ? JSON.stringify(diag.offlineComplete) : 'NOT_RECEIVED'}`
                        );
                        if (diag.offlinePreview && !diag.offlineComplete) {
                            console.warn(
                                `[${session.sessionId}] [DIAG WARNING] Offline traffic stopped BEFORE WhatsApp sent <ib><offline/></ib>! ` +
                                `offline_preview=${JSON.stringify(diag.offlinePreview)}, offlineAll=${diag.offlineCounts.total}, upserts=${diag.upsertsTotal}`
                            );
                        }
                    }

                    diag.windowRawMessages = 0;
                    diag.windowUpserts = 0;
                    diag.windowIb = 0;
                    diag.windowOfflineStanzas = 0;
                }, 20000);
                if (typeof session.diagTimer.unref === 'function') {
                    session.diagTimer.unref();
                }

                sock.ev.on('creds.update', async (credsUpdate) => {
                    if (credsUpdate?.me?.id) {
                        session.credsMe = { ...(session.credsMe || {}), ...credsUpdate.me };
                    }
                    try {
                        await saveCreds();
                    } catch (err) {
                        console.error(`[${session.sessionId}] Failed to save creds:`, err?.stack || err);
                    }
                });

                sock.ev.on('connection.update', async (update) => {
                    try {
                        if (session.sock && session.sock !== sock) {
                            return;
                        }

                        const { connection, lastDisconnect, qr, receivedPendingNotifications } = update;

                        if (lastDisconnect?.error && connection !== 'close') {
                            console.error(
                                `[${session.sessionId}] connection.update error (connection=${connection || 'n/a'}):`,
                                lastDisconnect.error?.stack || lastDisconnect.error
                            );
                        }

                    if (qr) {
                        console.log(`[${session.sessionId}] QR code generated for user ${key}:`);
                        qrcode.generate(qr, { small: true });
                        session.qr = generateQrSvgDataUri(qr);
                        session.status = 'qr_ready';
                        this.notifyWaiters(session);

                        if (key !== 'default') {
                            forwardToLaravel({
                                event: 'session.status',
                                status: 'qr_ready',
                                whatsapp_status: 'qr_ready',
                                whatsapp_session_id: session.sessionId,
                                whatsapp_number: null,
                            }, 'session.status', 5000, key);
                        }
                    }

                    if (connection === 'open' || (receivedPendingNotifications && isSocketOpen(sock))) {
                        markConnected(sock);
                        if (connection === 'open') {
                            scheduleInitialGroupSync();
                        }
                    } else if (connection === 'connecting') {
                        if (isSocketOpen(sock) && (sock.user?.id || state?.creds?.me?.id) && !session.qr) {
                            markConnected(sock);
                        } else if (session.status !== 'qr_ready' && session.status !== 'connected') {
                            session.status = 'connecting';
                        }
                    } else if (connection === 'close') {
                        if (session.diagTimer) {
                            clearInterval(session.diagTimer);
                            session.diagTimer = null;
                        }
                        if (session.groupSyncTimer) {
                            clearTimeout(session.groupSyncTimer);
                            session.groupSyncTimer = null;
                        }
                        clearOfflinePumpTimer();
                        const statusCode = lastDisconnect?.error?.output?.statusCode ?? lastDisconnect?.error?.statusCode ?? null;
                        const disconnectReason = formatDisconnectReason(statusCode, lastDisconnect?.error?.message);
                        const isRegistered = Boolean(state?.creds?.registered || state?.creds?.me?.id || session.credsMe?.id);
                        const attempts = session.reconnectAttempts || 0;

                        if (Number(statusCode) === 405) {
                            invalidateWaVersionCache();
                        }

                        session.lastDisconnect = disconnectReason;
                        session.qr = null;

                        const isLoggedOut = Number(statusCode) === DisconnectReason.loggedOut || Number(statusCode) === 401;
                        const stopUnauthenticated = !isRegistered && (
                            Number(statusCode) === 405 ||
                            Number(statusCode) === 401 ||
                            attempts >= 3
                        );
                        const stopVersionFailure = isRegistered && Number(statusCode) === 405 && attempts >= 3;
                        const shouldReconnect = !isLoggedOut && !session.isRestarting && !stopUnauthenticated && !stopVersionFailure;

                        if (!shouldReconnect) {
                            this.clearReconnectTimer(key);
                            session.status = 'disconnected';
                            session.sock = null;
                            if (isLoggedOut) {
                                session.credsMe = null;
                            }
                            this.notifyWaiters(session);

                            if (isLoggedOut) {
                                // Clean up invalidated auth credentials so a fresh QR can be generated cleanly
                                authStore.removeSession(session.sessionId).catch((err) =>
                                    console.warn(`[${session.sessionId}] Failed to delete auth state from MySQL:`, err.message)
                                );
                                // Also drop any legacy on-disk copy, otherwise it would be re-imported on next boot
                                if (fs.existsSync(authFolder)) {
                                    try {
                                        fs.rmSync(authFolder, { recursive: true, force: true });
                                    } catch (_) {}
                                }
                            }

                            if (key !== 'default') {
                                forwardToLaravel({
                                    event: 'session.status',
                                    status: 'disconnected',
                                    whatsapp_status: 'disconnected',
                                    whatsapp_session_id: session.sessionId,
                                    whatsapp_number: null,
                                }, 'session.status', 5000, key);
                            }
                        } else {
                            session.status = 'connecting';
                        }

                        console.log(
                            `[${session.sessionId}] Connection closed due to:`,
                            disconnectReason,
                            `| Registered: ${isRegistered} | Reconnecting:`,
                            shouldReconnect
                        );
                        if (lastDisconnect?.error) {
                            console.error(
                                `[${session.sessionId}] Disconnect error details (status=${statusCode ?? 'unknown'}):`,
                                lastDisconnect.error?.message || lastDisconnect.error,
                                lastDisconnect.error?.data ? JSON.stringify(lastDisconnect.error.data) : ''
                            );
                        }

                        if (shouldReconnect) {
                            session.sock = null;
                            const baseDelay = Math.min(2000 * Math.pow(2, attempts), 60000);
                            const jitter = Math.floor(Math.random() * 1000);
                            const delay = baseDelay + jitter;
                            session.reconnectAttempts = attempts + 1;
                            console.log(`[${session.sessionId}] Scheduling reconnect attempt #${session.reconnectAttempts} in ${delay}ms`);
                            this.scheduleReconnect(key, delay, () => {
                                if (!session.isRestarting) {
                                    this.initSession(key).catch(err =>
                                        console.error(`[${session.sessionId}] Reconnect failed:`, err?.stack || err)
                                    );
                                }
                            });
                        }
                    }
                    } catch (connErr) {
                        console.error(`[${session.sessionId}] Error in connection.update handler:`, connErr?.stack || connErr);
                    }
                });

                // Listen for incoming messages on this user's socket (NEVER block Baileys' event emitter)
                sock.ev.on('messages.upsert', (event) => {
                    const { type, messages } = event || {};
                    const msgCount = Array.isArray(messages) ? messages.length : 0;
                    diag.upsertsTotal += msgCount;
                    diag.windowUpserts += msgCount;
                    if (msgCount > 0) {
                        diag.hadActivity = true;
                        diag.idleSummaryLogged = false;
                    }
                    console.log(`[${session.sessionId}] RAW messages.upsert type=${type} count=${msgCount}`);

                    try {
                        if (session.status !== 'connected' && (!session.sock || session.sock === sock)) {
                            markConnected(sock);
                        }
                        const upsertType = type || 'notify';
                        if (upsertType !== 'notify' && upsertType !== 'append') {
                            return;
                        }
                        const incomingMessages = Array.isArray(messages) ? messages : [];
                        if (incomingMessages.length === 0) {
                            return;
                        }
                        if (upsertType === 'append') {
                            console.log(`[${session.sessionId}] Queuing offline/catch-up messages.upsert (type=append, count=${incomingMessages.length})`);
                        }

                        // Detach message processing from Baileys' event loop tick so slow media/network calls never stall decryption
                        setImmediate(() => {
                            const processUpsertedMessage = async (msg) => {
                                try {
                                if (msg?.key?.id && msg?.message && session.messageCache) {
                                    session.messageCache.set(String(msg.key.id), msg.message);
                                }

                                if (!msg?.message) {
                                    if (msg?.messageStubType === 2 || msg?.messageStubType === proto?.WebMessageInfo?.StubType?.CIPHERTEXT) {
                                        console.warn(
                                            `[${session.sessionId}] CIPHERTEXT stub for ${msg?.key?.remoteJid} ` +
                                            `(id=${msg?.key?.id}, participant=${msg?.key?.participant || 'N/A'}, ` +
                                            `reason=${msg?.messageStubParameters?.[0] || 'unknown'}) - waiting for Baileys Signal retry`
                                        );
                                    }
                                    return;
                                }

                                // Inspect MessageAssociation BEFORE unwrapping associatedChildMessage
                                const msgAssociation = extractMessageAssociation(msg.message);
                                const msgKeyId = msg.key?.id ? String(msg.key.id) : null;

                                const { content, msgType, isSilentSystemOnly } = classifyMessageContent(msg.message);
                                if (isSilentSystemOnly) {
                                    return; // Drop silent system/encryption/protocol messages only when no real content is present
                                }

                                // Track albumMessage containers so MEDIA_ALBUM children are never mistaken for HD dual-uploads
                                if (content?.albumMessage || msg.message?.albumMessage) {
                                    if (msgKeyId && session.recentMediaMessageIds) {
                                        session.recentMediaMessageIds.set(msgKeyId, 'album');
                                    }
                                    return;
                                }

                                // Per-session 10-minute dedup guard so identical msg.key.id retries are never queued twice to Redis
                                if (msgKeyId && session.recentMessageIds) {
                                    if (session.recentMessageIds.has(msgKeyId)) {
                                        console.log(`[${session.sessionId}] Skipped duplicate messages.upsert retry for id=${msgKeyId}`);
                                        return;
                                    }
                                    session.recentMessageIds.set(msgKeyId, true);
                                }

                                const isFromMe = Boolean(msg.key?.fromMe);
                                const remoteJid = msg.key.remoteJid;

                                // Ignore WhatsApp Statuses (Stories), broadcast lists, and Channels (@newsletter) immediately (NEVER ignore @lid)
                                if (!remoteJid || isStatusOrBroadcastJid(remoteJid)) {
                                    return;
                                }

                                const msgTs = toEpochSeconds(msg.messageTimestamp);
                                const nowSec = Math.floor(Date.now() / 1000);
                                const isOfflineCatchUp = upsertType === 'append' || (msgTs > 0 && (nowSec - msgTs) > 300);

                                const sender = remoteJid;
                                const isGroup = remoteJid.endsWith('@g.us');
                                let groupName = null;
                                const rawParticipantJid = msg.key.participant || remoteJid;
                                let participant = rawParticipantJid; // The actual person who sent it
                                let resolvedParticipantPhone = null;

                                if (isGroup) {
                                    // Offline catch-up NEVER fires live groupMetadata IQ queries; live messages use the 30-min cache
                                    const groupMeta = await getGroupMetadataCached(sock, key, remoteJid, !isOfflineCatchUp);
                                    groupName = sanitizeGroupSubject(groupMeta?.subject);

                                    resolvedParticipantPhone = await resolvePhoneFromJid(rawParticipantJid, msg, sock, authFolder);
                                    if (resolvedParticipantPhone) {
                                        participant = resolvedParticipantPhone;
                                    } else if (rawParticipantJid && isPhoneJid(rawParticipantJid)) {
                                        const pDigits = rawParticipantJid.split('@')[0].split(':')[0].replace(/\D/g, '');
                                        if (pDigits) participant = `+${pDigits}`;
                                    }
                                    // Note: If rawParticipantJid is an unresolved @lid, keep participant as rawParticipantJid (do NOT fake a +phone)
                                }

                                const resolvedRemoteJidAlt = msg.key?.remoteJidAlt || null;
                                const resolvedParticipantAlt = isGroup
                                    ? (msg.key?.participantAlt || (resolvedParticipantPhone && isLidJid(rawParticipantJid) ? `${resolvedParticipantPhone.replace(/\D/g, '')}@s.whatsapp.net` : null))
                                    : null;

                                // 1. Incoming / Outbound reaction
                                const reactionMsg = content.reactionMessage || msg.message?.reactionMessage || content.encReactionMessage || msg.message?.encReactionMessage;
                                if (reactionMsg) {
                                    const targetKey = reactionMsg.key;
                                    const emoji = reactionMsg.text || '';
                                    const resolvedPhone = isGroup ? null : await resolvePhoneFromJid(sender, msg, sock, authFolder);

                                    console.log(`[${session.sessionId}] Reaction received: "${emoji || '[removed]'}" for message ${targetKey?.id} from ${sender}`);

                                    await forwardToLaravel({
                                        event: 'reaction',
                                        from: isGroup ? remoteJid : (resolvedPhone || sender),
                                        phone: isGroup ? remoteJid : (resolvedPhone || sender),
                                        remoteJid: remoteJid,
                                        remoteJidAlt: resolvedRemoteJidAlt || (resolvedPhone && isLidJid(sender) ? `${resolvedPhone.replace(/\D/g, '')}@s.whatsapp.net` : null),
                                        senderJid: isGroup ? rawParticipantJid : sender,
                                        resolved_phone: resolvedPhone,
                                        resolved_participant_phone: resolvedParticipantPhone,
                                        isGroup,
                                        groupName,
                                        participant: isGroup ? participant : (resolvedPhone || sender),
                                        participantJid: isGroup ? rawParticipantJid : (resolvedPhone || sender),
                                        participantAlt: resolvedParticipantAlt,
                                        targetMessageId: targetKey?.id || null,
                                        target_id: targetKey?.id || null,
                                        target_key: targetKey || null,
                                        emoji,
                                        key: msg.key,
                                        is_from_me: isFromMe,
                                        fromMe: isFromMe,
                                        direction: isFromMe ? 'out' : 'in',
                                        timestamp: msgTs,
                                    }, 'reaction', 5000, key);
                                    return;
                                }

                                // 2. Incoming / Outbound message revocation (delete for everyone)
                                if (content.protocolMessage && (content.protocolMessage.type === 0 || content.protocolMessage.type === 'REVOKE')) {
                                    const targetKey = content.protocolMessage.key;
                                    const resolvedPhone = isGroup ? null : await resolvePhoneFromJid(sender, msg, sock, authFolder);

                                    await forwardToLaravel({
                                        event: 'message.delete',
                                        target_id: targetKey?.id || null,
                                        target_key: targetKey || null,
                                        remoteJid: sender,
                                        remoteJidAlt: resolvedRemoteJidAlt || (resolvedPhone && isLidJid(sender) ? `${resolvedPhone.replace(/\D/g, '')}@s.whatsapp.net` : null),
                                        from: isGroup ? remoteJid : (resolvedPhone || sender),
                                        phone: isGroup ? remoteJid : (resolvedPhone || sender),
                                        resolved_phone: resolvedPhone,
                                        resolved_participant_phone: resolvedParticipantPhone,
                                        isGroup,
                                        groupName,
                                        participant: isGroup ? participant : (resolvedPhone || sender),
                                        participantJid: isGroup ? rawParticipantJid : (resolvedPhone || sender),
                                        participantAlt: resolvedParticipantAlt,
                                        key: msg.key,
                                        is_from_me: isFromMe,
                                        fromMe: isFromMe,
                                        direction: isFromMe ? 'out' : 'in',
                                        timestamp: msgTs,
                                    }, 'message.delete', 5000, key);
                                    return;
                                }

                                // 3. Incoming / Outbound edited message
                                const editedNode = content.protocolMessage?.editedMessage || content.editedMessage;
                                if (editedNode || (content.protocolMessage && (content.protocolMessage.type === 14 || content.protocolMessage.type === 'MESSAGE_EDIT'))) {
                                    const targetKey = content.protocolMessage?.key || msg.key;
                                    const unwrappedEdited = unwrapMessageContent(editedNode) || editedNode;
                                    const newText =
                                        unwrappedEdited?.conversation ||
                                        unwrappedEdited?.extendedTextMessage?.text ||
                                        unwrappedEdited?.imageMessage?.caption ||
                                        unwrappedEdited?.videoMessage?.caption ||
                                        unwrappedEdited?.documentMessage?.caption ||
                                        '';
                                    const resolvedPhone = isGroup ? null : await resolvePhoneFromJid(sender, msg, sock, authFolder);

                                    await forwardToLaravel({
                                        event: 'message.edit',
                                        target_id: targetKey?.id || null,
                                        target_key: targetKey || null,
                                        new_text: newText,
                                        remoteJid: sender,
                                        remoteJidAlt: resolvedRemoteJidAlt || (resolvedPhone && isLidJid(sender) ? `${resolvedPhone.replace(/\D/g, '')}@s.whatsapp.net` : null),
                                        from: isGroup ? remoteJid : (resolvedPhone || sender),
                                        phone: isGroup ? remoteJid : (resolvedPhone || sender),
                                        resolved_phone: resolvedPhone,
                                        resolved_participant_phone: resolvedParticipantPhone,
                                        isGroup,
                                        groupName,
                                        participant: isGroup ? participant : (resolvedPhone || sender),
                                        participantJid: isGroup ? rawParticipantJid : (resolvedPhone || sender),
                                        participantAlt: resolvedParticipantAlt,
                                        key: msg.key,
                                        is_from_me: isFromMe,
                                        fromMe: isFromMe,
                                        direction: isFromMe ? 'out' : 'in',
                                        timestamp: msgTs,
                                    }, 'message.edit', 5000, key);
                                    return;
                                }

                                const mediaInfo = detectIncomingMedia(content);
                                const contactInfo = !mediaInfo ? extractIncomingContacts(content) : null;
                                const text = contactInfo
                                    ? JSON.stringify({ type: 'vcard_contacts', contacts: contactInfo.contacts })
                                    : extractTextFromContent(content, mediaInfo);

                                // Detect WhatsApp HD Dual-Upload companion message (distinct from MEDIA_ALBUM children)
                                const assocType = msgAssociation?.associationType ?? null;
                                const assocParentId = msgAssociation?.parentMessageId ? String(msgAssociation.parentMessageId) : null;
                                const isExplicitAlbum = Boolean(msgAssociation && ALBUM_ASSOCIATION_TYPES.has(assocType));
                                const isExplicitHdDualUpload = Boolean(msgAssociation && HD_DUAL_UPLOAD_ASSOCIATION_TYPES.has(assocType));
                                const cachedParentKind = (assocParentId && session.recentMediaMessageIds)
                                    ? session.recentMediaMessageIds.get(assocParentId)
                                    : null;
                                const isInferredHdDualUpload = Boolean(
                                    msgAssociation &&
                                    !isExplicitAlbum &&
                                    assocParentId &&
                                    (cachedParentKind === 'image' || cachedParentKind === 'video') &&
                                    mediaInfo &&
                                    (mediaInfo.mediaType === 'image' || mediaInfo.mediaType === 'video')
                                );
                                const isHdUpgrade = Boolean(assocParentId && mediaInfo && (isExplicitHdDualUpload || isInferredHdDualUpload));

                                if (!isHdUpgrade && msgKeyId && mediaInfo && (mediaInfo.mediaType === 'image' || mediaInfo.mediaType === 'video') && session.recentMediaMessageIds) {
                                    session.recentMediaMessageIds.set(msgKeyId, mediaInfo.mediaType);
                                }

                                // Safety fallback: if extracted text body is empty, dot, or null AND there is no valid media/contact attached, drop with warning
                                if (!sender || (!mediaInfo && !contactInfo && (!text || text === '.' || text === 'null'))) {
                                    if (sender && msgType !== 'senderKeyDistributionMessage' && msgType !== 'protocolMessage') {
                                        console.warn(`[${session.sessionId}] Dropped empty/unhandled message type="${msgType}" from=${sender} (id=${msg.key?.id})`);
                                    }
                                    return;
                                }

                                const contextInfo =
                                    content?.extendedTextMessage?.contextInfo ||
                                    content?.imageMessage?.contextInfo ||
                                    content?.videoMessage?.contextInfo ||
                                    content?.audioMessage?.contextInfo ||
                                    content?.documentMessage?.contextInfo ||
                                    content?.stickerMessage?.contextInfo ||
                                    contactInfo?.contextInfo ||
                                    content?.contextInfo;

                                const quotedWaId = contextInfo?.stanzaId || null;
                                const resolvedPhone = isGroup ? null : await resolvePhoneFromJid(sender, msg, sock, authFolder);
                                if (!isGroup && resolvedPhone) {
                                    participant = resolvedPhone;
                                }

                                if (isHdUpgrade) {
                                    console.log(
                                        `[${session.sessionId}] HD Dual-Upload detected (${mediaInfo.mediaType}, assocType=${assocType}): ` +
                                        `upgrading parent ${assocParentId} with child ${msgKeyId || 'n/a'} in ${sender}`
                                    );
                                } else {
                                    console.log(
                                        `[${session.sessionId}] ${isOfflineCatchUp ? '[CatchUp] ' : ''}${isFromMe ? 'Outbound' : 'Incoming'} ${mediaInfo ? mediaInfo.mediaType : 'message'} ${isFromMe ? 'to' : 'from'} ${sender} ` +
                                        `(${isGroup ? `group: "${groupName}", participant: ${participant}` : `resolved: ${resolvedPhone || 'N/A'}`}${quotedWaId ? ', replying to ' + quotedWaId : ''}): ${text || '[no text]'}`
                                    );
                                }

                                // Smart Catch-Up Policy:
                                // - Offline catch-up / backlog messages (type === 'append' or > 5 min old): ZERO media downloads, ZERO avatar/presence IQ lookups.
                                // - Live messages: bounded AbortController media download (<= 5MB) + cached avatar/presence lookup.
                                let avatarUrl = null;
                                let media = null;
                                if (!isOfflineCatchUp) {
                                    const results = await Promise.allSettled([
                                        isHdUpgrade ? Promise.resolve(null) : fetchProfilePicture(sock, remoteJid, resolvedPhone),
                                        mediaInfo ? downloadIncomingMedia(sock, msg, mediaInfo, 20000, MAX_LIVE_MEDIA_BYTES) : Promise.resolve(null),
                                        (isGroup || isHdUpgrade) ? Promise.resolve(null) : subscribeToPresence(sock, resolvedPhone ? `${resolvedPhone.replace(/\D/g, '')}@s.whatsapp.net` : sender, key),
                                    ]);
                                    avatarUrl = results[0]?.status === 'fulfilled' ? (results[0].value || null) : null;
                                    media = results[1]?.status === 'fulfilled' ? (results[1].value || null) : null;
                                }

                                const payload = {
                                    event: isHdUpgrade ? 'media.upgrade' : 'messages.upsert',
                                    ...(isHdUpgrade ? {
                                        is_hd_upgrade: true,
                                        parent_wa_message_id: assocParentId,
                                        association_type: assocType,
                                    } : {}),
                                    upsert_type: upsertType,
                                    is_offline_catchup: isOfflineCatchUp,
                                    from: isGroup ? remoteJid : (resolvedPhone || sender),
                                    phone: isGroup ? remoteJid : (resolvedPhone || sender),
                                    remoteJid: sender,
                                    remoteJidAlt: resolvedRemoteJidAlt || (resolvedPhone && isLidJid(sender) ? `${resolvedPhone.replace(/\D/g, '')}@s.whatsapp.net` : null),
                                    lid: isLidJid(sender) ? sender : (resolvedRemoteJidAlt && isLidJid(resolvedRemoteJidAlt) ? resolvedRemoteJidAlt : null),
                                    resolved_phone: resolvedPhone,
                                    resolved_participant_phone: resolvedParticipantPhone,
                                    isGroup,
                                    groupName,
                                    participant: isFromMe ? (session.phone || `user_${key}`) : participant,
                                    participantJid: isFromMe ? (session.phone || `user_${key}`) : (isGroup ? rawParticipantJid : sender),
                                    participantAlt: resolvedParticipantAlt,
                                    is_from_me: isFromMe,
                                    fromMe: isFromMe,
                                    direction: isFromMe ? 'out' : 'in',
                                    message: text,
                                    pushName: isFromMe ? null : (msg.pushName || null),
                                    avatarUrl: avatarUrl || null,
                                    avatar_url: avatarUrl || null,
                                    quoted_wa_id: quotedWaId,
                                    key: msg.key,
                                    timestamp: msgTs,
                                    data: {
                                        key: msg.key,
                                        is_from_me: isFromMe,
                                        fromMe: isFromMe,
                                        direction: isFromMe ? 'out' : 'in',
                                        pushName: isFromMe ? null : (msg.pushName || null),
                                        messageTimestamp: msgTs,
                                        message: text,
                                        isGroup,
                                        groupName,
                                        participant: isFromMe ? (session.phone || `user_${key}`) : participant,
                                        participantAlt: resolvedParticipantAlt,
                                        remoteJidAlt: resolvedRemoteJidAlt || null,
                                        avatarUrl: avatarUrl || null,
                                        avatar_url: avatarUrl || null,
                                    },
                                };

                                if (mediaInfo) {
                                    const isSticker = mediaInfo.mediaType === 'sticker';
                                    const hasAutoDownloadedMedia = !isOfflineCatchUp && Boolean(media?.base64);
                                    const fallbackThumb = !hasAutoDownloadedMedia ? extractInlineThumbnailBase64(mediaInfo) : null;
                                    const waMediaMeta = !hasAutoDownloadedMedia ? buildWaMediaMeta(mediaInfo, msg.key) : null;
                                    const fileLength = media?.fileLength || parseMediaFileLength(mediaInfo.node) || null;
                                    Object.assign(payload, {
                                        mediaType: mediaInfo.mediaType,
                                        mimetype: media?.mimetype || mediaInfo.node.mimetype || (isSticker ? 'image/webp' : null),
                                        fileName: mediaInfo.node.fileName || (isSticker ? 'sticker.webp' : null),
                                        fileLength,
                                        is_voice_note: mediaInfo.mediaType === 'audio' && !!mediaInfo.node.ptt,
                                        is_animated: isSticker && !!mediaInfo.node.isAnimated,
                                        mediaBase64: hasAutoDownloadedMedia ? media.base64 : null,
                                        thumbnailBase64: fallbackThumb,
                                        wa_media_meta: waMediaMeta,
                                        media_error: isOfflineCatchUp ? 'deferred_catchup' : (media?.error || null),
                                    });
                                } else if (contactInfo) {
                                    Object.assign(payload, {
                                        mediaType: 'contact',
                                        mimetype: 'text/vcard',
                                        fileName: contactInfo.displayName,
                                        contacts: contactInfo.contacts,
                                    });
                                } else {
                                    payload.raw = msg;
                                }

                                await forwardToLaravel(
                                    payload,
                                    isHdUpgrade ? 'media.upgrade' : (mediaInfo ? 'media message' : 'messages.upsert'),
                                    mediaInfo ? 30000 : 5000,
                                    key
                                );
                            } catch (msgErr) {
                                console.error(`[${session.sessionId}] Error processing upserted message ${msg?.key?.id || ''}:`, msgErr?.stack || msgErr);
                            }
                        };

                        runWithConcurrency(incomingMessages, 4, processUpsertedMessage).catch((batchErr) => {
                            console.error(`[${session.sessionId}] Error in messages.upsert batch worker:`, batchErr?.stack || batchErr);
                        });
                    });
                    } catch (upsertErr) {
                        console.error(`[${session.sessionId}] Error in messages.upsert listener:`, upsertErr?.stack || upsertErr);
                    }
                });

        // Update or invalidate cached group metadata when group subject or participants change
        sock.ev.on('groups.update', (updates) => {
            const updatedSubjects = [];
            for (const g of (updates || [])) {
                if (!g?.id) continue;
                const cacheKey = `${key}:${g.id}`;
                const cleanSubject = sanitizeGroupSubject(g.subject);
                if (cleanSubject) {
                    const existing = groupMetadataCache.get(cacheKey);
                    groupMetadataCache.set(cacheKey, {
                        id: g.id,
                        subject: cleanSubject,
                        participants: Array.isArray(g.participants) ? g.participants : (existing?.participants || []),
                    }, GROUP_META_TTL_MS);
                    updatedSubjects.push({ jid: g.id, id: g.id, subject: cleanSubject, name: cleanSubject });
                } else {
                    groupMetadataCache.del(cacheKey);
                }
            }
            if (updatedSubjects.length > 0 && !session._syncingAllGroups) {
                forwardToLaravel({
                    event: 'groups.sync',
                    groups: updatedSubjects,
                    user_id: key,
                    session_id: session.sessionId,
                }, `groups.update (${updatedSubjects.length} groups)`, 10000, key);
            }
        });

        sock.ev.on('group-participants.update', ({ id }) => {
            if (id) {
                groupMetadataCache.del(`${key}:${id}`);
            }
        });


        const normalizeContactEvents = (rawItems) => {
            const clean = [];
            const lidPairs = [];
            for (const c of (rawItems || [])) {
                const rawId = c?.id || c?.jid;
                let jid = rawId;
                const pnAlt = c?.phoneNumber || c?.pnJid;
                const lidAlt = c?.lid || c?.lidJid;
                if (jid && isLidJid(jid) && pnAlt) {
                    const digits = String(pnAlt).split('@')[0].split(':')[0].replace(/\D/g, '');
                    if (digits) {
                        const pnJid = `${digits}@s.whatsapp.net`;
                        lidPairs.push({ lid: jid, pn: pnJid });
                        jid = pnJid;
                    }
                } else if (jid && isPhoneJid(jid) && lidAlt && isLidJid(lidAlt)) {
                    lidPairs.push({ lid: lidAlt, pn: jid });
                }
                if (!jid || isJidIgnored(jid) || jid.endsWith('@g.us')) continue;
                clean.push({
                    id: jid,
                    lid: isLidJid(rawId) ? rawId : (lidAlt || null),
                    phoneNumber: pnAlt || (isPhoneJid(jid) ? jid : null),
                    name: c.name || null,
                    notify: c.notify || c.verifiedName || null,
                    verifiedName: c.verifiedName || null,
                    imgUrl: c.imgUrl || null,
                    isGroup: false,
                });
            }
            if (lidPairs.length > 0) {
                sock.signalRepository?.lidMapping?.storeLIDPNMappings?.(lidPairs).catch(() => {});
            }
            return clean;
        };

        // Sync contacts and names from WhatsApp address book
        sock.ev.on('contacts.upsert', async (rawContacts) => {
            try {
                const cleanContacts = normalizeContactEvents(rawContacts);
                if (cleanContacts.length > 0) {
                    this.saveCachedContacts(key, cleanContacts);
                    await forwardToLaravel({
                        event: 'contacts.upsert',
                        contacts: cleanContacts,
                        user_id: key,
                        session_id: session.sessionId,
                    }, 'contacts.upsert', 10000, key);
                }
            } catch (err) {
                console.error(`[${session.sessionId}] Error handling contacts.upsert:`, err?.message || err);
            }
        });

        sock.ev.on('contacts.update', async (updates) => {
            try {
                const cleanUpdates = normalizeContactEvents(updates);
                if (cleanUpdates.length > 0) {
                    this.saveCachedContacts(key, cleanUpdates);
                    await forwardToLaravel({
                        event: 'contacts.update',
                        contacts: cleanUpdates,
                        user_id: key,
                        session_id: session.sessionId,
                    }, 'contacts.update', 10000, key);
                }
            } catch (err) {
                console.error(`[${session.sessionId}] Error handling contacts.update:`, err?.message || err);
            }
        });


        // Delivery / read receipts & reaction updates for messages
        sock.ev.on('messages.update', async (updates) => {
            try {
                for (const { key: msgKey, update } of (updates || [])) {
                    try {
                        if (!msgKey?.id || !update) {
                            continue;
                        }

                        if (
                            update.status === 0 ||
                            update.status === 'ERROR' ||
                            update.messageStubType !== undefined ||
                            (Array.isArray(update.messageStubParameters) && update.messageStubParameters.length > 0)
                        ) {
                            console.warn(
                                `[${session.sessionId}] messages.update diagnostic for ${msgKey.remoteJid} ` +
                                `(id=${msgKey.id}, fromMe=${Boolean(msgKey.fromMe)}):`,
                                JSON.stringify({
                                    status: update.status,
                                    messageStubType: update.messageStubType,
                                    messageStubParameters: update.messageStubParameters,
                                })
                            );
                        }

                        const jid = msgKey.remoteJid;
                        if (!jid || isStatusOrBroadcastJid(jid)) {
                            continue;
                        }

                        const isGroup = jid.endsWith('@g.us');

                        // 1. Reactions dispatch via messages.update
                        const reactionsList = update.reactions || (update.reaction ? [update.reaction] : null);
                        if (Array.isArray(reactionsList) && reactionsList.length > 0) {
                            const latestReaction = reactionsList[reactionsList.length - 1];
                            const emoji = latestReaction?.text || '';
                            const rKey = latestReaction?.key || {};
                            const isFromMe = rKey.fromMe !== undefined ? Boolean(rKey.fromMe) : false;
                            const participant = rKey.participant || msgKey.participant || jid;
                            const resolvedPhone = isGroup ? null : await resolvePhoneFromJid(jid, { key: msgKey }, sock, authFolder);

                            console.log(`[${session.sessionId}] Reaction update for message ${msgKey.id}: "${emoji || '[removed]'}"`);

                            await forwardToLaravel({
                                event: 'reaction',
                                targetMessageId: msgKey.id,
                                target_id: msgKey.id,
                                target_key: msgKey,
                                emoji,
                                reactions: reactionsList,
                                remoteJid: jid,
                                senderJid: rKey.participant || rKey.remoteJid || msgKey.participant || jid,
                                from: isGroup ? jid : (resolvedPhone || jid),
                                phone: isGroup ? jid : (resolvedPhone || jid),
                                resolved_phone: resolvedPhone,
                                participant: isGroup ? participant : (resolvedPhone || jid),
                                isGroup,
                                is_from_me: isFromMe,
                                fromMe: isFromMe,
                                direction: isFromMe ? 'out' : 'in',
                                key: rKey.id ? rKey : msgKey,
                                timestamp: Math.floor(Date.now() / 1000),
                            }, 'reaction (update)', 5000, key);
                            continue;
                        }

                        // 2. Receipts: status updates for outbound messages
                        if (msgKey.fromMe === false || update.status === undefined || update.status === null) {
                            continue;
                        }

                        const status = mapReceiptStatus(update.status);
                        if (!status) continue;

                        const resolvedPhone = isGroup ? null : await resolvePhoneFromJid(jid, { key: msgKey }, sock, authFolder);
                        console.log(`[${session.sessionId}] Message ${msgKey.id} to ${jid} is now: ${status}`);

                        await forwardToLaravel({
                            event: 'message.status',
                            id: msgKey.id,
                            wa_message_id: msgKey.id,
                            status,
                            remoteJid: jid,
                            from: isGroup ? jid : (resolvedPhone || jid),
                            phone: isGroup ? jid : (resolvedPhone || jid),
                            resolved_phone: resolvedPhone,
                            isGroup,
                            key: msgKey,
                            timestamp: Math.floor(Date.now() / 1000),
                        }, 'message status', 5000, key);
                    } catch (itemErr) {
                        console.error(`[${session.sessionId}] Error handling messages.update item ${msgKey?.id || ''}:`, itemErr?.stack || itemErr);
                    }
                }
            } catch (updatesErr) {
                console.error(`[${session.sessionId}] Error in messages.update handler:`, updatesErr?.stack || updatesErr);
            }
        });

        // Reactions emitted via messages.reaction in Baileys
        sock.ev.on('messages.reaction', async (reactions) => {
            for (const item of (reactions || [])) {
                const targetKey = item?.key;
                const reaction = item?.reaction;
                if (!targetKey?.id) continue;

                const jid = targetKey.remoteJid || reaction?.key?.remoteJid;
                if (!jid || isStatusOrBroadcastJid(jid)) continue;

                const isGroup = jid.endsWith('@g.us');
                const emoji = reaction?.text || '';
                const rKey = reaction?.key || {};
                const isFromMe = rKey.fromMe !== undefined ? Boolean(rKey.fromMe) : false;
                const participant = rKey.participant || targetKey.participant || jid;
                const resolvedPhone = isGroup ? null : await resolvePhoneFromJid(jid, { key: targetKey }, sock, authFolder);

                console.log(`[${session.sessionId}] Reaction (event) for message ${targetKey.id}: "${emoji || '[removed]'}"`);

                await forwardToLaravel({
                    event: 'reaction',
                    targetMessageId: targetKey.id,
                    target_id: targetKey.id,
                    target_key: targetKey,
                    emoji,
                    reactions: [reaction],
                    remoteJid: jid,
                    senderJid: rKey.participant || rKey.remoteJid || targetKey.participant || jid,
                    from: isGroup ? jid : (resolvedPhone || jid),
                    phone: isGroup ? jid : (resolvedPhone || jid),
                    resolved_phone: resolvedPhone,
                    participant: isGroup ? participant : (resolvedPhone || jid),
                    isGroup,
                    is_from_me: isFromMe,
                    fromMe: isFromMe,
                    direction: isFromMe ? 'out' : 'in',
                    key: rKey.id ? rKey : targetKey,
                    timestamp: Math.floor(Date.now() / 1000),
                }, 'reaction (messages.reaction)', 5000, key);
            }
        });

        // Delivery / read receipts emitted via message-receipt.update in Baileys
        sock.ev.on('message-receipt.update', async (receipts) => {
            for (const item of (receipts || [])) {
                const msgKey = item?.key;
                const receipt = item?.receipt;
                if (!msgKey?.id) continue;

                const jid = msgKey.remoteJid;
                if (!jid || jid === 'status@broadcast' || jid.endsWith('@broadcast') || jid.endsWith('@newsletter')) {
                    continue;
                }

                let status = 'delivered';
                if (receipt?.readTimestamp || receipt?.playedTimestamp) {
                    status = 'read';
                }

                const isGroup = jid.endsWith('@g.us');
                const resolvedPhone = isGroup ? null : await resolvePhoneFromJid(jid, { key: msgKey }, sock, authFolder);
                console.log(`[${session.sessionId}] Receipt for ${msgKey.id} to ${jid} is now: ${status}`);

                await forwardToLaravel({
                    event: 'message.status',
                    id: msgKey.id,
                    wa_message_id: msgKey.id,
                    status,
                    remoteJid: jid,
                    from: isGroup ? jid : (resolvedPhone || jid),
                    phone: isGroup ? jid : (resolvedPhone || jid),
                    resolved_phone: resolvedPhone,
                    isGroup,
                    key: msgKey,
                    timestamp: toEpochSeconds(receipt?.playedTimestamp || receipt?.readTimestamp || receipt?.receiptTimestamp || Date.now()),
                }, 'message receipt', 5000, key);
            }
        });


        // Online / typing / last seen of contacts subscribed on this user's socket
        sock.ev.on('presence.update', async ({ id, presences }) => {
            if (!id || id === 'status@broadcast' || id.endsWith('@broadcast') || id.endsWith('@newsletter') || id.endsWith('@g.us')) return;

            for (const [jid, data] of Object.entries(presences || {})) {
                const presence = data?.lastKnownPresence;
                if (!presence) continue;

                const dedupeKey = `${key}:${jid}`;
                const last = lastForwardedPresence.get(dedupeKey);
                const minAgeMs = (presence === 'composing' || presence === 'recording') ? 4000 : 8000;
                if (last && last.presence === presence && Date.now() - last.at < minAgeMs) continue;
                lastForwardedPresence.set(dedupeKey, { presence, at: Date.now() });

                const resolvedPhone = await resolvePhoneFromJid(jid, null, sock, authFolder);
                const lastSeenVal = data.lastSeen ? toEpochSeconds(data.lastSeen) : null;

                await forwardToLaravel({
                    event: 'presence',
                    remoteJid: id || jid,
                    participant: resolvedPhone || jid,
                    from: resolvedPhone || jid,
                    phone: resolvedPhone || jid,
                    resolved_phone: resolvedPhone,
                    presence,
                    lastSeen: lastSeenVal,
                    last_seen: lastSeenVal,
                    timestamp: Math.floor(Date.now() / 1000),
                }, 'presence', 5000, key);
            }
        });


        // WhatsApp History Synchronization (messaging-history.set for initial, full, recent, and ON_DEMAND syncs)
        sock.ev.on('messaging-history.set', async (historyPayload = {}) => {
            try {
                const {
                    chats = [],
                    contacts = [],
                    messages = [],
                    lidPnMappings = [],
                    isLatest,
                    progress,
                    syncType,
                } = historyPayload;

                const batchChatJids = new Set();
                for (const c of chats) {
                    const cid = c?.id || c?.jid;
                    if (cid) batchChatJids.add(String(cid).trim());
                }
                for (const m of messages) {
                    const rjid = m?.key?.remoteJid || m?.remoteJid;
                    if (rjid) batchChatJids.add(String(rjid).trim());
                }

                console.log(
                    `[${session.sessionId}] History batch received: ${messages.length} msgs across ${batchChatJids.size} chats ` +
                    `(syncType=${syncType ?? 'unknown'}, contacts=${contacts.length}, ` +
                    `lidPnMappings=${lidPnMappings.length}, isLatest=${Boolean(isLatest)}, progress=${progress ?? 'N/A'})`
                );

                // Helper: Ignore WhatsApp Statuses (Stories), broadcast lists, and Channels (@newsletter)
                const isBroadcastOrNewsletter = (jid) => {
                    if (!jid || typeof jid !== 'string') return true;
                    const clean = jid.trim();
                    return clean === 'status@broadcast' || clean.endsWith('@broadcast') || clean.endsWith('@newsletter');
                };

                // 1. First collect & persist ALL LID <-> PN mappings before resolving chats or messages
                const lidToPnJid = new Map();
                const lidPairsToPersist = [];
                const seenLidPairKeys = new Set();
                const registerLidPn = (lidCandidate, pnCandidate) => {
                    if (!lidCandidate || !pnCandidate) return;
                    const lidStr = String(lidCandidate).trim();
                    const pnStr = String(pnCandidate).trim();
                    if (!isLidJid(lidStr) || isLidJid(pnStr) || pnStr.endsWith('@g.us')) return;
                    const digits = pnStr.split('@')[0].split(':')[0].replace(/\D/g, '');
                    if (!digits) return;
                    const normalizedPnJid = `${digits}@s.whatsapp.net`;
                    lidToPnJid.set(lidStr, normalizedPnJid);
                    const lidBase = lidStr.split('@')[0].split(':')[0].replace(/\D/g, '');
                    const canonicalLid = lidBase ? `${lidBase}@lid` : lidStr;
                    if (lidBase) {
                        lidToPnJid.set(canonicalLid, normalizedPnJid);
                    }
                    const pairKey = `${canonicalLid}->${normalizedPnJid}`;
                    if (!seenLidPairKeys.has(pairKey)) {
                        seenLidPairKeys.add(pairKey);
                        lidPairsToPersist.push({ lid: canonicalLid, pn: normalizedPnJid });
                    }
                };

                for (const m of (lidPnMappings || [])) {
                    registerLidPn(m?.lid || m?.lidJid, m?.pn || m?.pnJid);
                }
                for (const chat of (chats || [])) {
                    const cId = chat?.id || chat?.jid;
                    if (cId && isLidJid(String(cId)) && chat?.pnJid) {
                        registerLidPn(cId, chat.pnJid);
                    } else if (chat?.lidJid && cId && !isLidJid(String(cId))) {
                        registerLidPn(chat.lidJid, cId);
                    }
                }
                for (const contact of (contacts || [])) {
                    const cId = contact?.id || contact?.jid;
                    const pn = contact?.phoneNumber || contact?.pnJid;
                    const lid = contact?.lid || contact?.lidJid || (cId && isLidJid(String(cId)) ? cId : null);
                    if (lid && pn) {
                        registerLidPn(lid, pn);
                    } else if (lid && cId && !isLidJid(String(cId))) {
                        registerLidPn(lid, cId);
                    }
                }

                if (lidPairsToPersist.length > 0) {
                    try {
                        await sock.signalRepository?.lidMapping?.storeLIDPNMappings?.(lidPairsToPersist);
                    } catch (_) {}
                }

                // Resolve a JID (converting @lid to <digits>@s.whatsapp.net whenever possible)
                const normalizeHistoryJid = async (rawJid, msgObj = null) => {
                    if (!rawJid || typeof rawJid !== 'string') return null;
                    const clean = rawJid.trim();
                    if (isBroadcastOrNewsletter(clean)) return null;
                    if (clean.endsWith('@g.us')) return clean;

                    if (isLidJid(clean)) {
                        const lidBase = clean.split('@')[0].split(':')[0].replace(/\D/g, '');
                        const mapped = lidToPnJid.get(clean) || (lidBase ? lidToPnJid.get(`${lidBase}@lid`) : null);
                        if (mapped) return mapped;

                        const resolvedPhone = await resolvePhoneFromJid(clean, msgObj, sock, authFolder);
                        if (resolvedPhone) {
                            const digits = String(resolvedPhone).replace(/\D/g, '');
                            if (digits) {
                                const pnJid = `${digits}@s.whatsapp.net`;
                                registerLidPn(clean, pnJid);
                                return pnJid;
                            }
                        }
                        return clean; // Preserve unresolved @lid so catch-up messages are not dropped (merged later in Laravel)
                    }

                    return clean;
                };

                // 2. Process & persist ALL contacts BEFORE emitting messages
                const cleanContacts = [];
                for (const contact of (contacts || [])) {
                    const rawId = contact?.id || contact?.jid;
                    const rawContactJid = contact?.phoneNumber || contact?.pnJid || rawId;
                    const jid = await normalizeHistoryJid(rawContactJid);
                    if (!jid || isJidIgnored(jid) || jid.endsWith('@g.us')) continue;
                    cleanContacts.push({
                        id: jid,
                        lid: isLidJid(String(rawId || '')) ? rawId : (contact?.lid || contact?.lidJid || null),
                        phoneNumber: contact?.phoneNumber || contact?.pnJid || (isPhoneJid(jid) ? jid : null),
                        name: contact.name || null,
                        notify: contact.notify || contact.verifiedName || null,
                        verifiedName: contact.verifiedName || null,
                        imgUrl: contact.imgUrl || null,
                        isGroup: false,
                    });
                }

                if (cleanContacts.length > 0) {
                    this.saveCachedContacts(key, cleanContacts);
                    const CONTACT_CHUNK_SIZE = 100;
                    for (let c = 0; c < cleanContacts.length; c += CONTACT_CHUNK_SIZE) {
                        const contactBatch = cleanContacts.slice(c, c + CONTACT_CHUNK_SIZE);
                        try {
                            await forwardToLaravel({
                                event: 'contacts.upsert',
                                contacts: contactBatch,
                                user_id: key,
                                session_id: session.sessionId,
                            }, `contacts sync (${c + 1}-${c + contactBatch.length}/${cleanContacts.length})`, 15000, key);
                        } catch (cErr) {
                            console.error(`[${session.sessionId}] Failed forwarding contacts chunk:`, cErr?.message || cErr);
                        }
                    }
                }

                // 3. Process ALL chats and collect ALL nested chat.messages + top-level messages (lossless, no cap)
                const cleanChats = [];
                const nestedChatMessages = [];
                for (const chat of (chats || [])) {
                    if (Array.isArray(chat?.messages)) {
                        for (const item of chat.messages) {
                            const m = item?.message || item;
                            if (m && typeof m === 'object') {
                                nestedChatMessages.push(m);
                            }
                        }
                    }

                    const rawChatJid = chat?.pnJid || chat?.id || chat?.jid;
                    const jid = await normalizeHistoryJid(rawChatJid);
                    if (!jid) continue;
                    const isGroup = jid.endsWith('@g.us');
                    const rawChatName = chat.name || chat.displayName || null;
                    const safeChatName = isGroup ? sanitizeGroupSubject(rawChatName) : rawChatName;
                    cleanChats.push({
                        id: jid,
                        lid: isLidJid(String(chat?.id || chat?.jid || '')) ? (chat?.id || chat?.jid) : (chat?.lidJid || null),
                        name: safeChatName,
                        unreadCount: typeof chat.unreadCount === 'number' ? chat.unreadCount : 0,
                        isGroup,
                        conversationTimestamp: toEpochSeconds(chat.conversationTimestamp),
                    });
                }

                // Deduplicate within this batch without dropping or capping any messages
                const allRawMessages = [];
                const seenRawMsgKeys = new Set();
                const rawCandidates = [...(messages || []), ...nestedChatMessages];
                for (const candidate of rawCandidates) {
                    const msg = candidate?.message && candidate?.key === undefined ? candidate.message : candidate;
                    if (!msg || typeof msg !== 'object') continue;
                    const msgId = msg.key?.id;
                    const rJid = msg.key?.remoteJid || msg.remoteJid || '';
                    const dedupeKey = msgId ? `${rJid}:${msgId}` : null;
                    if (dedupeKey) {
                        if (seenRawMsgKeys.has(dedupeKey)) continue;
                        seenRawMsgKeys.add(dedupeKey);
                    }
                    allRawMessages.push(msg);
                }

                const extractedMessages = [];

                for (const msg of allRawMessages) {
                    if (!msg?.message) continue;

                    const { content, isSilentSystemOnly } = classifyMessageContent(msg.message);
                    if (isSilentSystemOnly) {
                        continue;
                    }

                    const rawRemoteJid = msg?.key?.remoteJid || msg?.remoteJid;
                    const remoteJid = await normalizeHistoryJid(rawRemoteJid, msg);
                    if (!remoteJid) continue;

                    const isGroup = remoteJid.endsWith('@g.us');
                    const rawParticipant = msg.key?.participant || msg.participant || (isGroup ? null : remoteJid);
                    let participant = rawParticipant;
                    let resolvedParticipantPhone = null;
                    if (isGroup && rawParticipant) {
                        const normalizedParticipant = await normalizeHistoryJid(rawParticipant, msg);
                        if (normalizedParticipant && isPhoneJid(normalizedParticipant)) {
                            const pDigits = normalizedParticipant.split('@')[0].split(':')[0].replace(/\D/g, '');
                            if (pDigits) {
                                resolvedParticipantPhone = `+${pDigits}`;
                                participant = resolvedParticipantPhone;
                            }
                        } else if (normalizedParticipant) {
                            participant = normalizedParticipant;
                        }
                    } else if (!isGroup) {
                        participant = remoteJid;
                    }

                    const ts = toEpochSeconds(msg.messageTimestamp || msg.timestamp);
                    const isFromMe = Boolean(msg.key?.fromMe);
                    const mediaInfo = detectIncomingMedia(content);
                    const contactInfo = !mediaInfo ? extractIncomingContacts(content) : null;

                    const text = contactInfo
                        ? JSON.stringify({ type: 'vcard_contacts', contacts: contactInfo.contacts })
                        : extractTextFromContent(content, mediaInfo);

                    // Safety fallback: if extracted text is empty/dot/null AND there is no media/contact, drop message entirely
                    if (!mediaInfo && !contactInfo && (!text || text === '.' || text === 'null')) continue;

                    // Track oldest authentic message per JID so multi-page ON_DEMAND gap backfill can chain pages backwards
                    const rawMsgId = String(msg.key?.id || '').trim();
                    if (
                        rawMsgId &&
                        !rawMsgId.startsWith('local_') &&
                        !rawMsgId.startsWith('BAILEYS_') &&
                        !rawMsgId.startsWith('ANCHOR_') &&
                        ts > 0
                    ) {
                        const tsMs = ts * 1000;
                        const anchorCandidate = {
                            key: {
                                remoteJid,
                                fromMe: isFromMe,
                                id: rawMsgId,
                                ...(isGroup && rawParticipant ? { participant: rawParticipant } : {}),
                            },
                            timestampMs: tsMs,
                        };
                        for (const trackJid of new Set([remoteJid, String(rawRemoteJid || '').trim()].filter(Boolean))) {
                            const existingOldest = session.onDemandOldestByJid?.get(trackJid);
                            if (!existingOldest || tsMs < existingOldest.timestampMs) {
                                session.onDemandOldestByJid?.set(trackJid, anchorCandidate);
                            }
                        }
                    }

                    let body = text;
                    if (mediaInfo && !body) {
                        if (mediaInfo.mediaType === 'audio') {
                            body = '🎤 [Voice Note]';
                        } else if (mediaInfo.mediaType === 'document') {
                            body = mediaInfo.node?.fileName ? `📄 [Document: ${mediaInfo.node.fileName}]` : '📄 [Document]';
                        } else if (mediaInfo.mediaType === 'video') {
                            body = '🎥 [Video]';
                        } else if (mediaInfo.mediaType === 'sticker') {
                            body = '🏷️ [Sticker]';
                        } else {
                            body = '📷 [Photo]';
                        }
                    }

                    const contextInfo =
                        content?.extendedTextMessage?.contextInfo ||
                        content?.imageMessage?.contextInfo ||
                        content?.videoMessage?.contextInfo ||
                        content?.audioMessage?.contextInfo ||
                        content?.documentMessage?.contextInfo ||
                        content?.stickerMessage?.contextInfo ||
                        content?.contextInfo;

                    const quotedWaId = contextInfo?.stanzaId || null;
                    const inlineThumb = mediaInfo ? extractInlineThumbnailBase64(mediaInfo) : null;
                    const entryKey = {
                        id: msg.key?.id,
                        remoteJid,
                        remoteJidAlt: msg.key?.remoteJidAlt || (isLidJid(String(rawRemoteJid || '')) && isPhoneJid(remoteJid) ? remoteJid : null),
                        fromMe: isFromMe,
                        participant: isGroup ? (rawParticipant || participant) : remoteJid,
                    };
                    const waMediaMeta = mediaInfo ? buildWaMediaMeta(mediaInfo, entryKey) : null;
                    const fileLength = mediaInfo ? (parseMediaFileLength(mediaInfo.node) || null) : null;

                    const entry = {
                        key: entryKey,
                        remoteJid,
                        remoteJidAlt: entryKey.remoteJidAlt,
                        participant: isGroup ? participant : remoteJid,
                        participantJid: isGroup ? (rawParticipant || participant) : remoteJid,
                        resolved_participant_phone: resolvedParticipantPhone,
                        messageTimestamp: ts,
                        timestamp: ts,
                        body,
                        text,
                        is_from_me: isFromMe,
                        fromMe: isFromMe,
                        direction: isFromMe ? 'out' : 'in',
                        status: msg.status || (isFromMe ? 'sent' : 'delivered'),
                        quoted_wa_id: quotedWaId,
                        pushName: (isGroup || isFromMe) ? null : (msg.pushName || null),
                        senderPushName: (isGroup || isFromMe) ? null : (msg.pushName || null),
                        mediaType: mediaInfo?.mediaType || (contactInfo ? 'contact' : null),
                        fileName: mediaInfo?.node?.fileName || contactInfo?.displayName || null,
                        mimetype: mediaInfo?.node?.mimetype || (contactInfo ? 'text/vcard' : null),
                        fileLength,
                        contacts: contactInfo?.contacts || null,
                        thumbnailBase64: inlineThumb,
                        wa_media_meta: waMediaMeta,
                        isGroup,
                    };

                    extractedMessages.push(entry);
                }

                // Smart Media Policy: zero automatic full-media downloads during history sync.
                // Clients download older media on-demand via POST /media/download using wa_media_meta.

                console.log(
                    `[${session.sessionId}] WhatsApp history sync (type=${syncType ?? 'unknown'}, isLatest=${Boolean(isLatest)}, progress=${progress ?? 'N/A'}): ` +
                    `${cleanChats.length} chats, ${cleanContacts.length} contacts, ${extractedMessages.length} messages extracted (out of ${allRawMessages.length} candidates)`
                );

                // Ensure extractedMessages are strictly sorted ascending chronologically
                extractedMessages.sort((a, b) => Number(a.messageTimestamp || a.timestamp || 0) - Number(b.messageTimestamp || b.timestamp || 0));

                // 5. Split messages into safe chunks (50 messages per Redis event, zero duplicate payload arrays)
                const CHUNK_SIZE = 50;
                if (extractedMessages.length === 0) {
                    if (cleanChats.length > 0) {
                        await forwardToLaravel({
                            event: 'history_sync',
                            chats: cleanChats,
                            contacts: [],
                            messages: [],
                            chunk_index: 0,
                            total_chunks: 1,
                            is_latest: Boolean(isLatest),
                            sync_type: syncType,
                            progress: progress ?? null,
                        }, `history_sync (syncType=${syncType ?? 'unknown'}, chats=${cleanChats.length}, msgs=0, isLatest=${Boolean(isLatest)})`, 30000, key);
                    }
                } else {
                    const totalChunks = Math.ceil(extractedMessages.length / CHUNK_SIZE);
                    console.log(
                        `[${session.sessionId}] History sync (syncType=${syncType ?? 'unknown'}): dispatching ${extractedMessages.length} messages in ${totalChunks} chunk(s) of ${CHUNK_SIZE}...`
                    );

                    for (let i = 0; i < totalChunks; i++) {
                        const chunkMessages = extractedMessages.slice(i * CHUNK_SIZE, (i + 1) * CHUNK_SIZE);
                        const chunkIsLatest = Boolean(isLatest && i === totalChunks - 1);
                        try {
                            console.log(
                                `[${session.sessionId}] Dispatching history_sync chunk ${i + 1}/${totalChunks}: ` +
                                `syncType=${syncType ?? 'unknown'}, chats=${i === 0 ? cleanChats.length : 0}, ` +
                                `messages=${chunkMessages.length}, isLatest=${chunkIsLatest}`
                            );
                            await forwardToLaravel({
                                event: 'history_sync',
                                chats: i === 0 ? cleanChats : [],
                                contacts: [],
                                messages: chunkMessages,
                                chunk_index: i,
                                total_chunks: totalChunks,
                                is_latest: chunkIsLatest,
                                sync_type: syncType,
                                progress: progress ?? null,
                            }, `history_sync (chunk ${i + 1}/${totalChunks}, ${chunkMessages.length} msgs)`, 30000, key);
                        } catch (chunkErr) {
                            console.error(`[${session.sessionId}] Failed forwarding history_sync chunk ${i + 1}/${totalChunks}:`, chunkErr?.message || chunkErr);
                        }
                    }
                }
            } catch (historyErr) {
                console.error(`[${session.sessionId}] Error handling messaging-history.set:`, historyErr);
            }
        });

            } finally {
                session.initPromise = null;
            }
        })();

        await session.initPromise;

        if (options.waitForQrMs > 0) {
            await this.waitForQrOrOpen(session, options.waitForQrMs);
        }

        return session;
    }

    formatSessionStatus(userId) {
        const key = this.normalizeKey(userId);
        let session = this.sessions.get(key);
        const authFolder = this.getAuthFolder(key);
        const credsPath = path.join(authFolder, 'creds.json');
        const authSessionId = key === 'default' ? 'default' : `user_${key}`;

        // Creds come from the live MySQL-backed state; a legacy creds.json is only a fallback
        let diskCreds = authStore.getCachedCreds(authSessionId);
        if (!diskCreds && fs.existsSync(credsPath)) {
            try {
                diskCreds = JSON.parse(fs.readFileSync(credsPath, 'utf8'));
            } catch (_) {}
        }
        const hasSavedCreds = hasSavedSession(authSessionId, authFolder);

        if (session && session.sock) {
            const state = session.sock.authState?.state || session.sock.authState;
            const hasAuthIdentity = Boolean(
                session.sock.user?.id ||
                state?.creds?.me?.id ||
                session.sock.authState?.creds?.me?.id ||
                session.credsMe?.id ||
                diskCreds?.me?.id
            );

            // Check if socket is open and ready (1 = OPEN)
            if (
                (session.sock.ws?.readyState === 1 || isSocketOpen(session.sock)) &&
                (session.status === 'connected' || (hasAuthIdentity && !session.qr && session.status !== 'qr_ready'))
            ) {
                session.status = 'connected';
                session.qr = null;
            }
        }

        // If this user's own session is not yet connected (and not showing a QR), check if another active session
        // in memory is already open for the same WhatsApp account
        if ((!session || (session.status !== 'connected' && session.status !== 'qr_ready')) && !session?.qr) {
            const diskPhone = diskCreds?.me?.id
                ? `+${String(diskCreds.me.id).split('@')[0].split(':')[0].replace(/\D/g, '')}`
                : null;

            if (diskPhone) {
                for (const candidate of this.sessions.values()) {
                    if (candidate && candidate.sock && (candidate.sock.ws?.readyState === 1 || isSocketOpen(candidate.sock))) {
                        const candAccount = getAccountInfo(candidate.sock, { me: candidate.credsMe });
                        if (candAccount.phone && candAccount.phone === diskPhone) {
                            session = candidate;
                            session.status = 'connected';
                            break;
                        }
                    }
                }
            }
        }

        if (!session) {
            return {
                success: true,
                user_id: key === 'default' ? null : (Number(key) || key),
                session_id: key === 'default' ? 'default' : `user_${key}`,
                status: 'disconnected',
                connected: false,
                phone: null,
                whatsapp_number: null,
                qr: null,
                has_qr: false,
                uptime_seconds: Math.floor(process.uptime()),
                uptime_human: formatUptime(process.uptime()),
                memory: getMemoryMetrics(),
                account: { phone: null, name: null, jid: null },
                last_disconnect: null,
                has_saved_creds: hasSavedCreds,
            };
        }

        let state = session.status;
        const account = getAccountInfo(session.sock, diskCreds || { me: session.credsMe });

        if (state === 'connected' && (!session.sock || (!account.phone && !account.jid))) {
            state = 'connecting';
        }

        return {
            success: true,
            user_id: key === 'default' ? null : (Number(key) || key),
            session_id: key === 'default' ? 'default' : `user_${key}`,
            status: state, // 'connected' | 'qr_ready' | 'connecting' | 'disconnected'
            connected: state === 'connected',
            phone: state === 'connected' ? account.phone : null,
            whatsapp_number: state === 'connected' ? account.phone : null,
            qr: state === 'connected' ? null : session.qr,
            has_qr: Boolean(session.qr && state !== 'connected'),
            uptime_seconds: Math.floor(process.uptime()),
            uptime_human: formatUptime(process.uptime()),
            memory: getMemoryMetrics(),
            account,
            last_disconnect: state === 'connected' ? null : session.lastDisconnect,
        };
    }

    async logoutSession(userId, autoReconnect = false) {
        const key = this.normalizeKey(userId);
        const sessionId = key === 'default' ? 'default' : `user_${key}`;
        const session = this.sessions.get(key);
        const authFolder = this.getAuthFolder(key);

        this.clearReconnectTimer(key);

        if (session) {
            session.isRestarting = true;
            session.status = 'disconnected';
            session.qr = null;
            session.credsMe = null;
            session.lastDisconnect = null;
            session.reconnectAttempts = 0;

            if (session.sock) {
                try {
                    await withTimeout(session.sock.logout(), 3000);
                } catch (err) {
                    console.warn(`[${session.sessionId}] Socket logout error (continuing cleanup):`, err.message);
                }
                this.closeSocket(session, new Error('Manual GUI logout'));
            }
            session.isRestarting = false;
        }

        // Always remove auth state from MySQL (and any legacy on-disk copy) even when socket was offline
        try {
            await authStore.removeSession(sessionId);
            console.log(`[${sessionId}] Auth state deleted from MySQL`);
        } catch (dbErr) {
            console.warn(`[${sessionId}] Error deleting auth state from MySQL:`, dbErr.message);
        }

        if (fs.existsSync(authFolder)) {
            try {
                fs.rmSync(authFolder, { recursive: true, force: true });
                console.log(`[${sessionId}] Legacy auth directory deleted: ${authFolder}`);
            } catch (fsErr) {
                console.warn(`[${sessionId}] Error deleting auth directory:`, fsErr.message);
            }
        }

        this.sessions.delete(key);

        if (autoReconnect) {
            this.scheduleReconnect(key, 800, () => {
                this.initSession(key, { waitForQrMs: 0, forceNew: false }).catch(err =>
                    console.error(`[${sessionId}] Failed to re-init after logout:`, err.message)
                );
            });
        }
    }

    async restartSession(userId) {
        const key = this.normalizeKey(userId);
        const session = this.sessions.get(key);

        this.clearReconnectTimer(key);

        if (session) {
            session.isRestarting = true;
            session.status = 'connecting';
            session.qr = null;
            session.reconnectAttempts = 0;
            this.closeSocket(session, undefined);
        }

        this.scheduleReconnect(key, 1200, async () => {
            try {
                if (session) session.isRestarting = false;
                await this.initSession(key);
                console.log(`[user_${key}] WhatsApp session re-initialized after soft restart.`);
            } catch (connErr) {
                if (session) session.isRestarting = false;
                console.error(`[user_${key}] Failed to re-initialize session on restart:`, connErr.message);
            }
        });
    }

    /**
     * On boot, restore only registered saved sessions (creds.registered === true or creds.me.id present)
     * so unlinked sessions stay idle until a user explicitly clicks "Generate My QR Code".
     */
    async restoreExistingSessions() {
        try {
            const toRestore = new Set(authStore.listRegisteredSessions());
            const allStored = authStore.listCredSessions();
            for (const sid of allStored) {
                if (!toRestore.has(sid)) {
                    console.log(`[Startup] Skipping unlinked WhatsApp session ${sid} (not registered yet).`);
                }
            }

            const isDiskCredsRegistered = (credsFile) => {
                try {
                    const parsed = JSON.parse(fs.readFileSync(credsFile, 'utf8'));
                    return Boolean(parsed && (parsed.registered === true || parsed.me?.id));
                } catch (_) {
                    return false;
                }
            };

            if (fs.existsSync(sessionsRootDir)) {
                const entries = fs.readdirSync(sessionsRootDir, { withFileTypes: true });
                for (const entry of entries) {
                    if (entry.isDirectory() && entry.name.startsWith('user_')) {
                        const credsFile = path.join(sessionsRootDir, entry.name, 'creds.json');
                        if (fs.existsSync(credsFile) && isDiskCredsRegistered(credsFile)) {
                            toRestore.add(entry.name);
                        }
                    }
                }
            }

            const legacyCredsFile = path.join(legacyAuthFolder, 'creds.json');
            if (fs.existsSync(legacyCredsFile) && isDiskCredsRegistered(legacyCredsFile)) {
                toRestore.add('default');
            }

            for (const sessionId of toRestore) {
                const userId = sessionId === 'default' ? 'default' : sessionId.replace(/^user_/, '');
                if (!userId) continue;
                console.log(`[Startup] Restoring registered WhatsApp session for ${sessionId}...`);
                this.initSession(userId).catch(err =>
                    console.error(`[Startup] Failed to restore ${sessionId}:`, err.message)
                );
            }
        } catch (err) {
            console.error('[Startup] Error restoring saved sessions:', err.message);
        }
    }
}

const sessionManager = new SessionManager();

// ============================================================================
// Multi-Session Endpoints (`/sessions/*`)
// ============================================================================

/**
 * POST /sessions/create | POST /sessions/start
 * Body: { user_id?: number|string, sessionId?: string, forceNew?: boolean }
 * Initializes Baileys for this user in MySQL (`wa_auth_states`) and returns the base64 QR code.
 */
app.post(['/sessions/create', '/sessions/start'], authenticate, async (req, res) => {
    const rawId = req.body?.user_id ?? req.body?.sessionId ?? req.query?.user_id ?? req.query?.sessionId;
    if (!rawId) {
        return res.status(400).json({
            success: false,
            error: 'The "user_id" or "sessionId" field is required.',
        });
    }

    const forceNew = Boolean(req.body?.forceNew ?? (req.query?.forceNew === '1' || req.query?.forceNew === 'true'));
    const waitForQrMs = forceNew ? 4500 : 2500;

    try {
        await sessionManager.initSession(rawId, { waitForQrMs, forceNew });
        const statusPayload = sessionManager.formatSessionStatus(rawId);
        return res.status(200).json(statusPayload);
    } catch (error) {
        console.error(`Error creating session for ${rawId}:`, error);
        return res.status(500).json({
            success: false,
            error: error.message || 'Failed to initialize WhatsApp session.',
        });
    }
});

/**
 * GET /sessions/status/:user_id
 * Checks if the socket for `user_id` is 'connected', 'qr_ready' ('qr'), 'connecting', or 'disconnected'.
 */
app.get('/sessions/status/:user_id', authenticate, async (req, res) => {
    const userId = req.params.user_id;
    const autoInit = req.query.auto_init === '1' || req.query.auto_init === 'true';

    const session = sessionManager.getSession(userId);
    const key = sessionManager.normalizeKey(userId);
    const authFolder = sessionManager.getAuthFolder(key);
    const authSessionId = authFolder === legacyAuthFolder ? 'default' : path.basename(authFolder);
    const hasRegisteredCreds = authStore.isRegistered(authSessionId);

    if (session && session.sock) {
        const state = session.sock.authState?.state || session.sock.authState;
        const hasIdentity = Boolean(
            session.sock.user?.id ||
            state?.creds?.me?.id ||
            session.sock.authState?.creds?.me?.id ||
            session.credsMe?.id ||
            hasRegisteredCreds
        );

        // Check if socket is open and ready (1 = OPEN)
        if ((session.sock.ws?.readyState === 1 || isSocketOpen(session.sock)) && (session.status === 'connected' || (hasIdentity && !session.qr))) {
            session.status = 'connected';
            session.qr = null;
            const statusPayload = sessionManager.formatSessionStatus(userId);
            return res.status(200).json({
                ...statusPayload,
                status: 'connected',
                connected: true,
            });
        }
    }

    if (!session && (hasRegisteredCreds || autoInit)) {
        sessionManager.initSession(userId, { waitForQrMs: 0 }).catch(err => {
            console.warn(`Background init on status check for user ${userId} failed:`, err.message);
        });
    }

    return res.status(200).json(sessionManager.formatSessionStatus(userId));
});

/**
 * POST /sessions/logout | POST /sessions/:sessionId/logout | DELETE /sessions/:sessionId
 * Body: { user_id?: number|string, sessionId?: string, reconnect?: boolean }
 * Cancels pending timers, logs out the socket safely, and always deletes `wa_auth_states` rows.
 */
const handleSessionLogout = async (req, res) => {
    const rawId = req.body?.user_id ?? req.body?.sessionId ?? req.params?.sessionId ?? req.query?.user_id;
    if (!rawId) {
        return res.status(400).json({
            success: false,
            error: 'The "user_id" or "sessionId" field is required.',
        });
    }

    const key = sessionManager.normalizeKey(rawId);
    const sessionId = key === 'default' ? 'default' : `user_${key}`;

    try {
        const reconnect = Boolean(req.body?.reconnect);
        await sessionManager.logoutSession(key, reconnect);
        return res.status(200).json({
            success: true,
            user_id: Number(key) || key,
            session_id: sessionId,
            message: 'WhatsApp session logged out and credentials cleared.',
            status: 'disconnected',
        });
    } catch (error) {
        console.error(`Error logging out session ${sessionId}:`, error);
        return res.status(500).json({
            success: false,
            error: error.message || 'Failed to logout session.',
        });
    }
};

app.post(['/sessions/logout', '/sessions/:sessionId/logout'], authenticate, handleSessionLogout);
app.delete('/sessions/:sessionId', authenticate, handleSessionLogout);

/**
 * POST /sessions/restart
 * Body: { user_id: number|string }
 * Soft-restarts the user's Baileys socket without deleting `./sessions/user_${userId}`.
 */
app.post('/sessions/restart', authenticate, async (req, res) => {
    const userId = req.body?.user_id ?? req.query?.user_id;
    if (!userId) {
        return res.status(400).json({
            success: false,
            error: 'The "user_id" field is required.',
        });
    }

    try {
        await sessionManager.restartSession(userId);
        return res.status(200).json({
            success: true,
            user_id: Number(userId) || userId,
            session_id: `user_${userId}`,
            message: 'WhatsApp user session restarting...',
            status: 'connecting',
        });
    } catch (error) {
        console.error(`Error restarting session for user ${userId}:`, error);
        return res.status(500).json({
            success: false,
            error: error.message || 'Failed to restart session.',
        });
    }
});

/**
 * POST /sessions/:userId/sync-contacts or /sessions/sync-contacts
 * Body: { user_id?: number|string }
 * Re-pushes cached phonebook contacts for this session to Laravel CRM on demand.
 */
app.post(['/sessions/:userId/sync-contacts', '/sessions/sync-contacts', '/api/sync-contacts'], authenticate, async (req, res) => {
    const rawUserId = req.params.userId || req.body?.user_id || req.query?.user_id || 'default';
    const key = sessionManager.normalizeKey(rawUserId);
    const session = sessionManager.getSession(key);

    const cachedMap = sessionManager.loadCachedContacts(key);
    const allContacts = Object.values(cachedMap);

    const validContacts = allContacts.filter(c => {
        const jid = c?.id || c?.jid;
        if (!jid || isJidIgnored(jid) || jid.endsWith('@g.us')) return false;
        return Boolean(c.name || c.notify);
    });

    if (validContacts.length === 0) {
        return res.status(200).json({
            success: false,
            count: 0,
            message: 'No cached contacts found for this session. Please re-link WhatsApp or wait for WhatsApp to sync contacts.',
        });
    }

    const sessionId = session?.sessionId || `user_${key}`;
    const CHUNK_SIZE = 100;
    let forwardedCount = 0;

    for (let c = 0; c < validContacts.length; c += CHUNK_SIZE) {
        const batch = validContacts.slice(c, c + CHUNK_SIZE);
        try {
            await forwardToLaravel({
                event: 'contacts.upsert',
                contacts: batch,
                user_id: key,
                session_id: sessionId,
            }, `manual contacts sync (${c + 1}-${c + batch.length}/${validContacts.length})`, 15000, key);
            forwardedCount += batch.length;
        } catch (err) {
            console.error(`[user_${key}] Failed re-syncing contacts chunk:`, err?.message || err);
        }
    }

    return res.status(200).json({
        success: true,
        count: forwardedCount,
        total: validContacts.length,
        message: `Successfully re-synced ${forwardedCount} contacts to CRM.`,
    });
});

// ============================================================================
// Management & Messaging API Endpoints (User-scoped when `user_id` is passed)
// ============================================================================

app.get('/api/status', authenticate, async (req, res) => {
    const userId = req.query.user_id || 'default';
    return res.status(200).json(sessionManager.formatSessionStatus(userId));
});

app.get('/api/qr', authenticate, async (req, res) => {
    const userId = req.query.user_id || 'default';
    const info = sessionManager.formatSessionStatus(userId);
    return res.status(200).json({
        success: true,
        user_id: info.user_id,
        status: info.status,
        qr: info.qr,
    });
});

app.post('/api/logout', authenticate, async (req, res) => {
    const userId = req.body?.user_id ?? req.query?.user_id ?? 'default';
    try {
        await sessionManager.logoutSession(userId, true);
        return res.status(200).json({
            success: true,
            message: 'WhatsApp session logged out. Generating new QR code.',
            status: 'disconnected',
        });
    } catch (error) {
        return res.status(500).json({
            success: false,
            error: error.message || 'Failed to logout.',
        });
    }
});

app.post('/api/restart', authenticate, async (req, res) => {
    const userId = req.body?.user_id ?? req.query?.user_id ?? 'default';
    try {
        await sessionManager.restartSession(userId);
        return res.status(200).json({
            success: true,
            message: 'WhatsApp gateway engine restarting. Reconnecting socket...',
            status: 'connecting',
        });
    } catch (error) {
        return res.status(500).json({
            success: false,
            error: error.message || 'Failed to restart engine.',
        });
    }
});

app.get('/resolve-lid/:lid', authenticate, async (req, res) => {
    const rawLid = String(req.params.lid || '').trim();
    const jid = rawLid.includes('@') ? rawLid : `${rawLid}@lid`;
    const activeSession = sessionManager.resolveActiveSession(req.query.user_id);
    const phone = await resolvePhoneFromJid(jid, null, activeSession?.sock, activeSession?.authFolder);

    return res.status(200).json({
        lid: jid,
        phone,
    });
});

app.post(['/contacts/profile-picture', '/api/avatar'], authenticate, async (req, res) => {
    const { user_id, jid, phone } = req.body;
    const activeSession = sessionManager.resolveActiveSession(user_id);
    const sock = activeSession?.sock;

    if (!sock) {
        return res.status(503).json({
            success: false,
            error: 'No active WhatsApp session connected.',
        });
    }

    try {
        const rawTarget = jid || (phone ? `${String(phone).replace(/\D/g, '')}@s.whatsapp.net` : null);
        if (!rawTarget) {
            return res.status(400).json({
                success: false,
                error: 'Missing jid or phone in request body.',
            });
        }

        const avatarUrl = await fetchProfilePicture(sock, rawTarget, phone);
        return res.status(200).json({
            success: true,
            jid: rawTarget,
            phone: phone || null,
            avatar_url: avatarUrl,
            avatarUrl: avatarUrl,
        });
    } catch (err) {
        return res.status(500).json({
            success: false,
            error: err.message || 'Failed to fetch profile picture.',
        });
    }
});

// Helper to normalize a target JID and build a valid authentic anchor key for fetchMessageHistory
async function prepareHistoryAnchor(activeSession, sock, rawTarget, rawAnchorKey, rawTimestamp) {
    let targetJid = String(rawTarget || '').trim();
    if (isLidJid(targetJid)) {
        const resolvedPn = await resolvePhoneFromJid(targetJid, null, sock, activeSession.authFolder);
        if (resolvedPn) {
            const digits = resolvedPn.replace(/\D/g, '');
            if (digits) targetJid = `${digits}@s.whatsapp.net`;
        }
    } else if (targetJid && !targetJid.includes('@')) {
        const digits = targetJid.replace(/\D/g, '');
        if (digits) targetJid = `${digits}@s.whatsapp.net`;
    }

    const rawAnchorId = String(rawAnchorKey?.id || '').trim().replace(/^wamid\./i, '');
    const isSyntheticId = !rawAnchorId
        || rawAnchorId.startsWith('local_')
        || rawAnchorId.startsWith('BAILEYS_')
        || rawAnchorId.startsWith('ANCHOR_');

    if (isSyntheticId || !targetJid) {
        return null;
    }

    let anchorRemoteJid = String(rawAnchorKey?.remoteJid || targetJid).trim() || targetJid;
    if (isLidJid(anchorRemoteJid)) {
        const resolvedAnchorPn = await resolvePhoneFromJid(anchorRemoteJid, null, sock, activeSession.authFolder);
        if (resolvedAnchorPn) {
            const digits = resolvedAnchorPn.replace(/\D/g, '');
            if (digits) anchorRemoteJid = `${digits}@s.whatsapp.net`;
        } else if (!isLidJid(targetJid)) {
            anchorRemoteJid = targetJid;
        }
    }

    const anchorKey = {
        remoteJid: anchorRemoteJid,
        fromMe: Boolean(rawAnchorKey?.fromMe),
        id: rawAnchorId,
    };
    if (rawAnchorKey?.participant) {
        anchorKey.participant = rawAnchorKey.participant;
    }

    const anchorTimestampMs = rawTimestamp
        ? (Number(rawTimestamp) > 1e11 ? Math.floor(Number(rawTimestamp)) : Math.floor(Number(rawTimestamp) * 1000))
        : Date.now();

    return { targetJid, anchorKey, anchorTimestampMs };
}

function sleepMs(ms) {
    return new Promise((resolve) => setTimeout(resolve, ms));
}

// POST /fetch-history endpoint to request on-demand chat history from WhatsApp (supports mode: 'older' | 'gap' and multi-page walk)
app.post(['/fetch-history', '/api/fetch-history'], authenticate, async (req, res) => {
    const {
        user_id,
        jid,
        phone,
        count = 50,
        mode = 'older',
        pages = mode === 'gap' ? 3 : 1,
        oldest_message_key,
        oldest_message_timestamp,
        anchor_message_key,
        anchor_message_timestamp,
    } = req.body || {};

    const activeSession = sessionManager.resolveActiveSession(user_id);
    const sock = activeSession?.sock;

    if (!sock) {
        return res.status(503).json({
            success: false,
            error: 'No active WhatsApp session connected.',
        });
    }

    try {
        let rawTarget = jid ? String(jid).trim() : '';
        if (!rawTarget && phone) {
            const cleanPhone = String(phone).replace(/\D/g, '');
            rawTarget = String(phone).includes('@') ? String(phone).trim() : `${cleanPhone}@s.whatsapp.net`;
        }

        if (!rawTarget) {
            return res.status(400).json({
                success: false,
                error: 'Missing jid or phone in request body.',
            });
        }

        if (typeof sock.fetchMessageHistory !== 'function') {
            return res.status(501).json({
                success: false,
                error: 'fetchMessageHistory is not supported or exposed by this Baileys socket instance.',
                limitation: 'WhatsApp Multi-Device history synchronization is client-pushed by the WhatsApp primary mobile device upon pairing and cannot be queried on-demand without socket PDO support.',
            });
        }

        const msgCount = Math.max(1, Math.min(parseInt(count, 10) || 50, 100));
        const totalPages = Math.max(1, Math.min(parseInt(pages, 10) || (mode === 'gap' ? 3 : 1), 5));

        const prepared = await prepareHistoryAnchor(
            activeSession,
            sock,
            rawTarget,
            anchor_message_key || oldest_message_key,
            anchor_message_timestamp ?? oldest_message_timestamp
        );

        if (!prepared) {
            return res.status(422).json({
                success: false,
                error: 'No authentic WhatsApp anchor message ID is available for this conversation.',
            });
        }

        const { targetJid, anchorKey, anchorTimestampMs } = prepared;
        console.log(
            `[${activeSession.sessionId}] Requesting on-demand history (${mode}, pages=${totalPages}) for ${targetJid} ` +
            `(anchorJid: ${anchorKey.remoteJid}, count: ${msgCount}, anchor: ${anchorKey.id}, tsMs: ${anchorTimestampMs})...`
        );

        // Seed onDemandOldestByJid for this JID so subsequent pages only advance if older messages arrive
        if (!activeSession.onDemandOldestByJid) {
            activeSession.onDemandOldestByJid = new Map();
        }
        activeSession.onDemandOldestByJid.set(targetJid, {
            key: anchorKey,
            timestampMs: anchorTimestampMs,
        });

        await sock.fetchMessageHistory(msgCount, anchorKey, anchorTimestampMs);

        // If multiple sequential pages requested (e.g. gap backfill), walk backwards ~2s apart using arriving ON_DEMAND anchors
        if (totalPages > 1) {
            (async () => {
                let currentTsMs = anchorTimestampMs;
                let currentId = anchorKey.id;
                for (let p = 2; p <= totalPages; p++) {
                    await sleepMs(2200);
                    if (!sessionManager.resolveActiveSession(activeSession.userId)) break;
                    const nextCandidate = activeSession.onDemandOldestByJid?.get(targetJid)
                        || activeSession.onDemandOldestByJid?.get(anchorKey.remoteJid);
                    if (!nextCandidate || !nextCandidate.key?.id) break;
                    if (nextCandidate.key.id === currentId && nextCandidate.timestampMs >= currentTsMs) {
                        console.log(`[${activeSession.sessionId}] Gap backfill page ${p}/${totalPages} stopped for ${targetJid}: no older anchor arrived yet.`);
                        break;
                    }
                    currentId = nextCandidate.key.id;
                    currentTsMs = nextCandidate.timestampMs;
                    try {
                        console.log(`[${activeSession.sessionId}] Gap backfill page ${p}/${totalPages} for ${targetJid} (anchor=${currentId}, tsMs=${currentTsMs})...`);
                        await sock.fetchMessageHistory(msgCount, nextCandidate.key, currentTsMs);
                    } catch (pageErr) {
                        console.warn(`[${activeSession.sessionId}] Gap backfill page ${p}/${totalPages} failed for ${targetJid}:`, pageErr?.message || pageErr);
                        break;
                    }
                }
            })().catch(() => {});
        }

        return res.status(200).json({
            success: true,
            session_id: activeSession.sessionId,
            jid: targetJid,
            mode,
            pages: totalPages,
            count: msgCount,
            method: 'fetchMessageHistory (PDO: HISTORY_SYNC_ON_DEMAND)',
            message: 'On-demand history request dispatched to the primary WhatsApp device. If the phone is online and acknowledges the request, WhatsApp will stream historical messages asynchronously via messaging-history.set.',
            note: 'WhatsApp Multi-Device is client-pushed. If the phone was asleep, offline, or has no record of the anchor message, WhatsApp may not send back history.',
        });
    } catch (err) {
        console.error(`[${activeSession?.sessionId || 'unknown'}] Error in /fetch-history:`, err);
        return res.status(500).json({
            success: false,
            error: err.message || 'Failed to dispatch fetchMessageHistory request.',
        });
    }
});

// POST /sessions/:sessionId/backfill-gaps — Bulk backfill for top 12 recently active 1-to-1 chats (6s stagger)
app.post(['/sessions/:sessionId/backfill-gaps', '/sessions/backfill-gaps', '/api/backfill-gaps'], authenticate, async (req, res) => {
    const rawId = req.params?.sessionId || req.body?.user_id || req.body?.sessionId || req.query?.user_id || 'default';
    const key = sessionManager.normalizeKey(rawId);
    const activeSession = sessionManager.resolveActiveSession(key === 'default' ? null : key);
    const sock = activeSession?.sock;

    if (!sock) {
        return res.status(503).json({
            success: false,
            error: 'No active WhatsApp session connected.',
        });
    }

    if (typeof sock.fetchMessageHistory !== 'function') {
        return res.status(501).json({
            success: false,
            error: 'fetchMessageHistory is not supported by this Baileys socket instance.',
        });
    }

    const includeGroups = Boolean(
        req.body?.include_groups === true ||
        req.body?.include_groups === 'true' ||
        req.body?.include_groups === 1 ||
        req.body?.include_groups === '1' ||
        req.query?.include_groups === 'true' ||
        req.query?.include_groups === '1'
    );
    const limitPerChat = Math.max(10, Math.min(parseInt(req.body?.limit_per_chat, 10) || 50, 100));
    const delayMs = Math.max(1500, Math.min(parseInt(req.body?.delay_ms, 10) || 6000, 30000));
    const maxChats = Math.max(1, Math.min(parseInt(req.body?.max_chats, 10) || 12, 50));

    const isGroupChatItem = (item) => {
        const jid = String(item?.jid || item?.phone || item?.anchorKey?.remoteJid || '').trim().toLowerCase();
        return jid.endsWith('@g.us');
    };

    try {
        let candidateChats = Array.isArray(req.body?.chats) ? req.body.chats.slice() : [];
        if (candidateChats.length > 0) {
            if (!includeGroups) {
                candidateChats = candidateChats.filter((item) => !isGroupChatItem(item));
            }
            // Always prioritize 1-to-1 chats (@s.whatsapp.net) ahead of any group chats (@g.us)
            candidateChats.sort((a, b) => Number(isGroupChatItem(a)) - Number(isGroupChatItem(b)));
            candidateChats = candidateChats.slice(0, maxChats);
        }

        // If caller did not pass explicit chats, query MySQL for top recently active conversations with authentic anchors
        if (candidateChats.length === 0) {
            const db = authStore.getPool();
            const numericUserId = /^\d+$/.test(String(activeSession.userId || '')) ? Number(activeSession.userId) : null;
            const userFilterSql = numericUserId !== null ? 'AND c.user_id = ?' : '';
            const groupFilterSql = includeGroups ? '' : "AND ct.phone NOT LIKE '%@g.us' AND (c.is_group = 0 OR c.is_group IS NULL)";
            const params = numericUserId !== null ? [numericUserId, maxChats] : [maxChats];

            const [rows] = await db.query(
                `SELECT c.id AS conversation_id, ct.phone AS contact_phone,
                        m.wa_message_id, m.direction, m.sent_at
                 FROM conversations c
                 INNER JOIN contacts ct ON ct.id = c.contact_id
                 INNER JOIN messages m ON m.id = (
                     SELECT m2.id
                     FROM messages m2
                     WHERE m2.conversation_id = c.id
                       AND m2.wa_message_id IS NOT NULL
                       AND m2.wa_message_id != ''
                       AND m2.wa_message_id NOT LIKE 'local_%'
                       AND m2.wa_message_id NOT LIKE 'BAILEYS_%'
                       AND m2.wa_message_id NOT LIKE 'wamid.BAILEYS%'
                       AND m2.wa_message_id NOT LIKE 'ANCHOR_%'
                     ORDER BY m2.sent_at DESC, m2.id DESC
                     LIMIT 1
                 )
                 WHERE ct.phone IS NOT NULL
                   AND ct.phone != ''
                   AND ct.phone NOT LIKE '%@broadcast'
                   AND ct.phone NOT LIKE '%@newsletter'
                   ${groupFilterSql}
                   ${userFilterSql}
                 ORDER BY (ct.phone LIKE '%@g.us') ASC, c.last_message_at DESC, c.id DESC
                 LIMIT ?`,
                params
            );

            candidateChats = (rows || []).map((r) => {
                const rawPhone = String(r.contact_phone || '').trim();
                const jid = rawPhone.includes('@')
                    ? rawPhone
                    : `${rawPhone.replace(/\D/g, '')}@s.whatsapp.net`;
                const tsMs = r.sent_at ? new Date(r.sent_at).getTime() : Date.now();
                return {
                    jid,
                    anchorKey: {
                        id: String(r.wa_message_id || '').replace(/^wamid\./i, ''),
                        remoteJid: jid,
                        fromMe: r.direction === 'out',
                    },
                    anchorTimestamp: Number.isFinite(tsMs) && tsMs > 0 ? tsMs : Date.now(),
                };
            });
        }

        const preparedList = [];
        for (const item of candidateChats) {
            const prepared = await prepareHistoryAnchor(
                activeSession,
                sock,
                item?.jid || item?.phone,
                item?.anchorKey || item?.oldest_message_key || item?.anchor_message_key,
                item?.anchorTimestamp ?? item?.oldest_message_timestamp ?? item?.anchor_message_timestamp
            );
            if (prepared) {
                if (!includeGroups && String(prepared.targetJid || '').endsWith('@g.us')) {
                    continue;
                }
                preparedList.push(prepared);
            }
        }

        // Enforce 1-to-1 priority after JID normalization as well
        preparedList.sort((a, b) => Number(String(a.targetJid || '').endsWith('@g.us')) - Number(String(b.targetJid || '').endsWith('@g.us')));

        if (preparedList.length === 0) {
            return res.status(200).json({
                success: true,
                session_id: activeSession.sessionId,
                queued_chats: 0,
                message: 'No recently active chats with authentic WhatsApp anchor messages were found to backfill.',
            });
        }

        console.log(
            `[${activeSession.sessionId}] Starting bulk gap backfill for ${preparedList.length} recent chat(s) ` +
            `(include_groups=${includeGroups}, limit=${limitPerChat}/chat, stagger=${delayMs}ms)...`
        );

        (async () => {
            let requested = 0;
            for (let idx = 0; idx < preparedList.length; idx++) {
                const entry = preparedList[idx];
                if (!sessionManager.resolveActiveSession(activeSession.userId)) {
                    console.warn(`[${activeSession.sessionId}] Bulk gap backfill stopped early: session disconnected.`);
                    break;
                }
                try {
                    await sock.fetchMessageHistory(limitPerChat, entry.anchorKey, entry.anchorTimestampMs);
                    requested++;
                    console.log(
                        `[${activeSession.sessionId}] Backfill [${idx + 1}/${preparedList.length}] requested ${limitPerChat} msgs for ${entry.targetJid} (anchor=${entry.anchorKey.id})`
                    );
                } catch (err) {
                    console.warn(`[${activeSession.sessionId}] Backfill failed for ${entry.targetJid}:`, err?.message || err);
                }
                if (idx < preparedList.length - 1) {
                    await sleepMs(delayMs);
                }
            }
            console.log(`[${activeSession.sessionId}] Bulk gap backfill completed (${requested}/${preparedList.length} chat requests dispatched).`);
        })().catch(() => {});

        return res.status(200).json({
            success: true,
            session_id: activeSession.sessionId,
            queued_chats: preparedList.length,
            include_groups: includeGroups,
            limit_per_chat: limitPerChat,
            delay_ms: delayMs,
            message: `Queued gap backfill for ${preparedList.length} recently active chats.`,
        });
    } catch (err) {
        console.error(`[${activeSession?.sessionId || 'unknown'}] Error in /backfill-gaps:`, err);
        return res.status(500).json({
            success: false,
            error: err.message || 'Failed to start gap backfill.',
        });
    }
});

// POST /send, /api/send, and /sessions/send endpoint to send WhatsApp messages (text or media)
app.post(['/send', '/api/send', '/sessions/send'], authenticate, async (req, res) => {
    const {
        user_id,
        phone,
        message,
        media_url,
        media_base64,
        media_type,
        mimetype,
        file_name,
        is_voice_note,
        quoted_message_key,
        contact,
        contacts,
    } = req.body;

    const mediaType = String(media_type || '').toLowerCase();
    const isContactSend = mediaType === 'contact' || Boolean(contact) || (Array.isArray(contacts) && contacts.length > 0);
    const hasMedia = Boolean(media_url || media_base64);

    if (!phone || (!hasMedia && !isContactSend && !message)) {
        return res.status(400).json({
            success: false,
            error: (hasMedia || isContactSend)
                ? 'The "phone" field is required.'
                : 'Both "phone" and "message" fields are required (or provide media_url / media_base64 / contacts).',
        });
    }

    if (hasMedia && !MEDIA_TYPES.includes(mediaType)) {
        return res.status(400).json({
            success: false,
            error: `"media_type" must be one of: ${MEDIA_TYPES.join(', ')}.`,
        });
    }

    if (media_url && !/^https?:\/\//i.test(String(media_url))) {
        return res.status(400).json({
            success: false,
            error: '"media_url" must be an http(s) URL.',
        });
    }

    const activeSession = sessionManager.resolveActiveSession(user_id);
    const sock = activeSession?.sock;

    if (!sock) {
        return res.status(503).json({
            success: false,
            code: 'AGENT_WHATSAPP_DISCONNECTED',
            user_id: user_id ?? null,
            error: user_id
                ? `WhatsApp session for user ${user_id} is not connected.`
                : 'No connected WhatsApp session is available.',
        });
    }

    try {
        const rawPhone = String(phone).trim();
        let jid = rawPhone.includes('@')
            ? rawPhone
            : `${rawPhone.replace(/\D/g, '')}@s.whatsapp.net`;

        // Verify that the recipient number is registered on WhatsApp before attempting to send (with 2.5s timeout so it never hangs)
        const digits = rawPhone.replace(/\D/g, '');
        const formattedNumber = rawPhone.includes('@') ? rawPhone : (digits ? `${digits}@s.whatsapp.net` : rawPhone);

        if (!rawPhone.endsWith('@g.us') && !rawPhone.endsWith('@broadcast') && !rawPhone.endsWith('@newsletter') && !isLidJid(rawPhone)) {
            try {
                const checkRes = await withTimeout(sock.onWhatsApp(formattedNumber), 2500);
                const result = Array.isArray(checkRes) ? checkRes[0] : null;
                if (!result || !result.exists) {
                    console.warn(`[${activeSession.sessionId}][onWhatsApp] Number ${formattedNumber} is NOT registered on WhatsApp. Rejecting send.`);
                    return res.status(422).json({
                        success: false,
                        error: 'NOT_ON_WHATSAPP',
                        message: 'هذا الرقم غير مسجل على واتساب.',
                        phone: rawPhone,
                        jid: formattedNumber,
                    });
                }
                if (result.jid) {
                    jid = result.jid;
                }
            } catch (onWaErr) {
                if (onWaErr.message === 'timeout') {
                    console.warn(`[${activeSession.sessionId}][onWhatsApp] Timed out after 2.5s for ${formattedNumber}; proceeding with sendMessage.`);
                } else {
                    console.error(`[${activeSession.sessionId}][onWhatsApp] Verification check failed for ${formattedNumber}:`, onWaErr.message);
                    return res.status(422).json({
                        success: false,
                        error: 'NOT_ON_WHATSAPP',
                        message: 'Could not verify WhatsApp registration: ' + onWaErr.message,
                        phone: rawPhone,
                        jid: formattedNumber,
                    });
                }
            }
        }

        // Configure quoted message option if replying
        const sendOptions = {};
        if (quoted_message_key && quoted_message_key.id) {
            sendOptions.quoted = {
                key: {
                    id: String(quoted_message_key.id),
                    remoteJid: quoted_message_key.remoteJid
                        ? (String(quoted_message_key.remoteJid).includes('@')
                            ? String(quoted_message_key.remoteJid)
                            : `${rawPhoneToDigits(String(quoted_message_key.remoteJid))}@s.whatsapp.net`)
                        : jid,
                    fromMe: Boolean(quoted_message_key.fromMe),
                    participant: quoted_message_key.participant,
                },
                message: {
                    conversation: String(quoted_message_key.text || quoted_message_key.body || ''),
                },
            };
        }

        let result = null;

        if (isContactSend) {
            const rawContactList = Array.isArray(contacts) && contacts.length > 0
                ? contacts
                : (contact ? [contact] : []);

            if (rawContactList.length === 0 && message) {
                try {
                    const parsedBody = JSON.parse(String(message));
                    if (Array.isArray(parsedBody?.contacts)) {
                        rawContactList.push(...parsedBody.contacts);
                    } else if (parsedBody?.name || parsedBody?.phone) {
                        rawContactList.push(parsedBody);
                    }
                } catch (_) {}
            }

            const vcardItems = rawContactList
                .map(c => ({
                    displayName: String(c?.name || c?.displayName || 'Contact').trim() || 'Contact',
                    vcard: buildVcardString(c),
                }))
                .filter(c => c.vcard);

            if (vcardItems.length === 0) {
                return res.status(400).json({
                    success: false,
                    error: 'At least one valid contact (name and phone) is required for contact send.',
                });
            }

            result = await sock.sendMessage(jid, {
                contacts: {
                    displayName: vcardItems[0].displayName,
                    contacts: vcardItems,
                },
            }, sendOptions);
        } else if (hasMedia) {
            const voiceNote = mediaType === 'audio' && (
                is_voice_note === true ||
                is_voice_note === 'true' ||
                is_voice_note === 1 ||
                is_voice_note === '1'
            );

            let source;
            let finalMimetype = mimetype || defaultMimetype(mediaType, voiceNote);

            if (voiceNote) {
                console.log(`[${activeSession.sessionId}] Converting outgoing voice note to OPUS-encoded OGG for ${jid}...`);
                const rawInput = media_url
                    ? String(media_url)
                    : Buffer.from(String(media_base64), 'base64');

                const opusBuffer = await convertToOpusVoiceNote(rawInput);
                source = opusBuffer;
                finalMimetype = 'audio/ogg; codecs=opus';
            } else {
                source = media_url
                    ? { url: String(media_url) }
                    : Buffer.from(String(media_base64), 'base64');
            }

            const content = { [mediaType]: source };

            if (mediaType === 'sticker') {
                content.mimetype = 'image/webp';
            } else if (mediaType === 'audio') {
                content.ptt = voiceNote;
                content.mimetype = finalMimetype;
            } else {
                if (message) {
                    content.caption = String(message);
                }
                content.mimetype = finalMimetype;
            }

            if (mediaType === 'document') {
                content.fileName = file_name || 'file';
            }

            result = await sock.sendMessage(jid, content, sendOptions);

            if ((mediaType === 'audio' || mediaType === 'sticker') && message) {
                await sock.sendMessage(jid, { text: String(message) });
            }
        } else {
            try {
                result = await withTimeout(sock.sendMessage(jid, { text: String(message) }, sendOptions), 8000);
            } catch (sendErr) {
                if (sendErr.message === 'timeout') {
                    console.warn(`[${activeSession.sessionId}] sock.sendMessage ACK took >8s for ${jid}; returning immediate success.`);
                    result = { key: { id: `BAILEYS_${Date.now()}`, remoteJid: jid, fromMe: true } };
                } else {
                    throw sendErr;
                }
            }
        }

        if (activeSession) {
            activeSession.status = 'connected';
            activeSession.qr = null;
            activeSession.lastDisconnect = null;
        }

        const messageId = result?.key?.id || `BAILEYS_${Date.now()}`;

        return res.status(200).json({
            success: true,
            user_id: activeSession.userId === 'default' ? null : (Number(activeSession.userId) || activeSession.userId),
            session_id: activeSession.sessionId,
            id: messageId,
            jid,
            media_type: hasMedia ? mediaType : null,
            result: {
                key: {
                    id: messageId,
                    remoteJid: result?.key?.remoteJid || jid,
                    fromMe: true,
                },
                messageTimestamp: toEpochSeconds(result?.messageTimestamp),
            },
        });
    } catch (error) {
        console.error('Error sending message:', error);
        return res.status(500).json({
            success: false,
            error: error.message || 'Failed to send WhatsApp message.',
        });
    }
});

// POST /react endpoint
app.post('/react', authenticate, async (req, res) => {
    const { user_id, jid, message_key, emoji } = req.body;
    const activeSession = sessionManager.resolveActiveSession(user_id);
    const sock = activeSession?.sock;

    if (!sock) {
        return res.status(503).json({
            success: false,
            error: 'WhatsApp socket is not initialized yet.',
        });
    }

    const rawJid = jid ? String(jid).trim() : '';
    const targetJid = rawJid
        ? (rawJid.includes('@') ? rawJid : `${rawPhoneToDigits(rawJid)}@s.whatsapp.net`)
        : '';

    const messageId = typeof message_key === 'string' ? message_key : message_key?.id;

    if (!targetJid || !messageId) {
        return res.status(400).json({
            success: false,
            error: 'Both "jid" and "message_key" (with id) are required.',
        });
    }

    try {
        const key = {
            id: messageId,
            remoteJid: (typeof message_key === 'object' && message_key?.remoteJid)
                ? (String(message_key.remoteJid).includes('@')
                    ? String(message_key.remoteJid)
                    : `${rawPhoneToDigits(String(message_key.remoteJid))}@s.whatsapp.net`)
                : targetJid,
            fromMe: typeof message_key === 'object' ? Boolean(message_key.fromMe) : false,
            participant: typeof message_key === 'object' ? message_key.participant : undefined,
        };

        const reactionEmoji = String(emoji ?? '').trim();

        const result = await sock.sendMessage(targetJid, {
            react: {
                text: reactionEmoji,
                key,
            },
        });

        return res.status(200).json({
            success: true,
            id: result?.key?.id || null,
            result,
        });
    } catch (error) {
        console.error('Error reacting to message:', error);
        return res.status(500).json({
            success: false,
            error: error.message || 'Failed to react to message.',
        });
    }
});

// POST /edit endpoint
app.post('/edit', authenticate, async (req, res) => {
    const { user_id, jid, message_key, new_text } = req.body;
    const activeSession = sessionManager.resolveActiveSession(user_id);
    const sock = activeSession?.sock;

    if (!sock) {
        return res.status(503).json({
            success: false,
            error: 'WhatsApp socket is not initialized yet.',
        });
    }

    const rawJid = jid ? String(jid).trim() : '';
    const targetJid = rawJid
        ? (rawJid.includes('@') ? rawJid : `${rawPhoneToDigits(rawJid)}@s.whatsapp.net`)
        : '';

    const messageId = typeof message_key === 'string' ? message_key : message_key?.id;
    const text = typeof new_text === 'string' ? new_text : '';

    if (!targetJid || !messageId) {
        return res.status(400).json({
            success: false,
            error: 'Both "jid" and "message_key" (with id) are required.',
        });
    }

    try {
        const key = {
            id: messageId,
            remoteJid: (typeof message_key === 'object' && message_key?.remoteJid)
                ? (String(message_key.remoteJid).includes('@')
                    ? String(message_key.remoteJid)
                    : `${rawPhoneToDigits(String(message_key.remoteJid))}@s.whatsapp.net`)
                : targetJid,
            fromMe: typeof message_key === 'object' && message_key?.fromMe !== undefined
                ? Boolean(message_key.fromMe)
                : true,
            participant: typeof message_key === 'object' ? message_key.participant : undefined,
        };

        const result = await sock.sendMessage(targetJid, {
            text,
            edit: key,
        });

        return res.status(200).json({
            success: true,
            id: result?.key?.id || messageId,
            result,
        });
    } catch (error) {
        console.error('Error editing message:', error);
        return res.status(500).json({
            success: false,
            error: error.message || 'Failed to edit message.',
        });
    }
});

// POST /delete endpoint
app.post('/delete', authenticate, async (req, res) => {
    const { user_id, jid, message_key } = req.body;
    const activeSession = sessionManager.resolveActiveSession(user_id);
    const sock = activeSession?.sock;

    if (!sock) {
        return res.status(503).json({
            success: false,
            error: 'WhatsApp socket is not initialized yet.',
        });
    }

    const rawJid = jid ? String(jid).trim() : '';
    const targetJid = rawJid
        ? (rawJid.includes('@') ? rawJid : `${rawPhoneToDigits(rawJid)}@s.whatsapp.net`)
        : '';

    const messageId = typeof message_key === 'string' ? message_key : message_key?.id;

    if (!targetJid || !messageId) {
        return res.status(400).json({
            success: false,
            error: 'Both "jid" and "message_key" (with id) are required.',
        });
    }

    try {
        const key = {
            id: messageId,
            remoteJid: (typeof message_key === 'object' && message_key?.remoteJid)
                ? (String(message_key.remoteJid).includes('@')
                    ? String(message_key.remoteJid)
                    : `${rawPhoneToDigits(String(message_key.remoteJid))}@s.whatsapp.net`)
                : targetJid,
            fromMe: typeof message_key === 'object' && message_key?.fromMe !== undefined
                ? Boolean(message_key.fromMe)
                : true,
            participant: typeof message_key === 'object' ? message_key.participant : undefined,
        };

        const result = await sock.sendMessage(targetJid, {
            delete: key,
        });

        return res.status(200).json({
            success: true,
            id: result?.key?.id || messageId,
            result,
        });
    } catch (error) {
        console.error('Error revoking message:', error);
        return res.status(500).json({
            success: false,
            error: error.message || 'Failed to revoke message.',
        });
    }
});

// POST /read endpoint
app.post('/read', authenticate, async (req, res) => {
    const { user_id, jid, keys } = req.body;
    const activeSession = sessionManager.resolveActiveSession(user_id);
    const sock = activeSession?.sock;

    if (!sock) {
        return res.status(503).json({
            success: false,
            error: 'WhatsApp socket is not initialized yet.',
        });
    }

    const rawJid = jid ? String(jid).trim() : '';
    const formattedJid = rawJid
        ? (rawJid.includes('@') ? rawJid : `${rawPhoneToDigits(rawJid)}@s.whatsapp.net`)
        : '';

    const rawKeys = Array.isArray(keys) ? keys : (keys ? [keys] : []);

    if (!formattedJid && rawKeys.length === 0) {
        return res.status(400).json({
            success: false,
            error: 'Either "jid" or message "keys" must be provided.',
        });
    }

    try {
        const formattedKeys = rawKeys.map(k => {
            if (typeof k === 'string') {
                return {
                    remoteJid: formattedJid,
                    id: k,
                    fromMe: false,
                };
            }
            const keyJid = k.remoteJid
                ? (String(k.remoteJid).includes('@') ? String(k.remoteJid) : `${rawPhoneToDigits(String(k.remoteJid))}@s.whatsapp.net`)
                : formattedJid;

            return {
                remoteJid: keyJid,
                id: k.id || k.key?.id,
                participant: k.participant,
                fromMe: false,
            };
        }).filter(k => k.id && k.remoteJid);

        if (formattedKeys.length > 0) {
            await sock.readMessages(formattedKeys);
        }

        return res.status(200).json({
            success: true,
            marked_read: formattedKeys.length,
        });
    } catch (error) {
        console.error('Error marking messages as read:', error);
        return res.status(500).json({
            success: false,
            error: error.message || 'Failed to send read receipts.',
        });
    }
});

// POST /presence/subscribe endpoint
app.post('/presence/subscribe', authenticate, async (req, res) => {
    const { user_id, sessionId, jid } = req.body || {};
    const resolvedUserId = user_id ?? (sessionId ? String(sessionId).replace(/^user_/, '') : null);
    const activeSession = sessionManager.resolveActiveSession(resolvedUserId);
    const sock = activeSession?.sock;

    if (!sock) {
        return res.status(200).json({
            success: false,
            subscribed: false,
            reason: 'WhatsApp socket is not connected.',
        });
    }

    const rawJid = jid ? String(jid).trim() : '';
    const targetJid = rawJid
        ? (rawJid.includes('@') ? rawJid : `${rawPhoneToDigits(rawJid)}@s.whatsapp.net`)
        : '';

    if (!targetJid || isStatusOrBroadcastJid(targetJid) || targetJid.endsWith('@g.us')) {
        return res.status(200).json({
            success: false,
            subscribed: false,
            reason: 'Invalid or group JID.',
        });
    }

    const key = activeSession.userId || 'default';
    subscribeToPresence(sock, targetJid, key).catch(() => {});

    return res.status(200).json({
        success: true,
        subscribed: true,
        jid: targetJid,
    });
});

// POST /presence/send endpoint (typing / paused / recording indicator)
app.post('/presence/send', authenticate, async (req, res) => {
    const { user_id, sessionId, jid, state } = req.body || {};
    const resolvedUserId = user_id ?? (sessionId ? String(sessionId).replace(/^user_/, '') : null);
    const activeSession = sessionManager.resolveActiveSession(resolvedUserId);
    const sock = activeSession?.sock;

    if (!sock) {
        return res.status(200).json({
            success: false,
            reason: 'WhatsApp socket is not connected.',
        });
    }

    const rawJid = jid ? String(jid).trim() : '';
    const targetJid = rawJid
        ? (rawJid.includes('@') ? rawJid : `${rawPhoneToDigits(rawJid)}@s.whatsapp.net`)
        : '';

    if (!targetJid || isStatusOrBroadcastJid(targetJid)) {
        return res.status(400).json({
            success: false,
            error: 'A valid target jid is required.',
        });
    }

    const allowedStates = ['composing', 'paused', 'recording', 'available', 'unavailable'];
    const presenceState = state ? String(state).trim().toLowerCase() : 'composing';
    if (!allowedStates.includes(presenceState)) {
        return res.status(400).json({
            success: false,
            error: `Invalid presence state. Allowed: ${allowedStates.join(', ')}.`,
        });
    }

    try {
        await withTimeout(sock.sendPresenceUpdate(presenceState, targetJid), 2500);
        return res.status(200).json({
            success: true,
            jid: targetJid,
            state: presenceState,
        });
    } catch (error) {
        return res.status(200).json({
            success: false,
            jid: targetJid,
            state: presenceState,
            error: error?.message || 'Failed to send presence update.',
        });
    }
});

// GET /groups/:jid/participants endpoint (list group member JIDs / phone numbers)
app.get('/groups/:jid/participants', authenticate, async (req, res) => {
    const rawJid = decodeURIComponent(String(req.params.jid || '')).trim();
    const { user_id, sessionId } = req.query || {};
    const resolvedUserId = user_id ?? (sessionId ? String(sessionId).replace(/^user_/, '') : null);
    const activeSession = sessionManager.resolveActiveSession(resolvedUserId);
    const sock = activeSession?.sock;

    if (!sock || !rawJid || !rawJid.endsWith('@g.us')) {
        return res.status(200).json({
            success: false,
            participants: [],
        });
    }

    try {
        const key = activeSession.userId || 'default';
        const meta = await getGroupMetadataCached(sock, key, rawJid, true);

        const participants = Array.isArray(meta?.participants)
            ? meta.participants.map((p) => ({
                id: p?.id || null,
                lid: p?.lid || null,
                phone: p?.phoneNumber || (isPhoneJid(p?.id) ? p.id : null),
            }))
            : [];

        return res.status(200).json({
            success: true,
            jid: rawJid,
            participants,
        });
    } catch (error) {
        return res.status(200).json({
            success: false,
            participants: [],
            error: error?.message || 'Failed to fetch group metadata.',
        });
    }
});

/**
 * POST /media/download
 * Body: { sessionId?: string, user_id?: number|string, wa_media_meta: { mediaType, mimetype, fileName, fileLength, url, directPath, mediaKey, fileEncSha256, fileSha256 } }
 * On-demand media decryption & download via Baileys downloadContentFromMessage().
 */
app.post('/media/download', authenticate, async (req, res) => {
    const meta = req.body?.wa_media_meta || req.body?.mediaMeta || null;
    const rawSession = req.body?.sessionId || (req.body?.user_id ? `user_${req.body.user_id}` : 'default');

    if (!meta || typeof meta !== 'object') {
        return res.status(400).json({
            ok: false,
            error: 'invalid_media_meta',
            message: 'Missing wa_media_meta payload.',
        });
    }

    const mediaType = String(meta.mediaType || '').toLowerCase();
    const baileyTypeMap = {
        image: 'image',
        video: 'video',
        ptv: 'video',
        audio: 'audio',
        document: 'document',
        sticker: 'sticker',
    };
    const baileyType = baileyTypeMap[mediaType];
    if (!baileyType) {
        return res.status(400).json({
            ok: false,
            error: 'unsupported_media_type',
            message: `Unsupported mediaType: ${mediaType || 'unknown'}`,
        });
    }

    const mediaKeyStr = typeof meta.mediaKey === 'string' ? meta.mediaKey.trim() : '';
    const directPath = typeof meta.directPath === 'string' ? meta.directPath.trim() : '';
    const url = typeof meta.url === 'string' ? meta.url.trim() : '';
    if (!mediaKeyStr || (!directPath && !url)) {
        return res.status(410).json({
            ok: false,
            error: 'media_expired',
            message: 'Media metadata is incomplete or expired on WhatsApp servers.',
        });
    }

    const declaredSize = Number(meta.fileLength || 0);
    if (declaredSize > MAX_ON_DEMAND_MEDIA_BYTES) {
        return res.status(413).json({
            ok: false,
            error: 'media_too_large',
            message: `Media exceeds maximum downloadable size (${Math.round(MAX_ON_DEMAND_MEDIA_BYTES / 1024 / 1024)} MB).`,
        });
    }

    const mediaNode = {
        mediaKey: Buffer.from(mediaKeyStr, 'base64'),
        ...(directPath ? { directPath } : {}),
        ...(url ? { url } : {}),
        ...(meta.fileEncSha256 ? { fileEncSha256: Buffer.from(String(meta.fileEncSha256), 'base64') } : {}),
        ...(meta.fileSha256 ? { fileSha256: Buffer.from(String(meta.fileSha256), 'base64') } : {}),
        ...(declaredSize > 0 ? { fileLength: declaredSize } : {}),
        ...(meta.mimetype ? { mimetype: String(meta.mimetype) } : {}),
    };

    try {
        const buffer = await withTimeout(
            (async () => {
                const stream = await downloadContentFromMessage(mediaNode, baileyType);
                const chunks = [];
                let totalBytes = 0;
                for await (const chunk of stream) {
                    const bufChunk = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
                    totalBytes += bufChunk.length;
                    if (totalBytes > MAX_ON_DEMAND_MEDIA_BYTES) {
                        throw Object.assign(new Error('Media exceeded maximum downloadable size.'), { code: 'MEDIA_TOO_LARGE' });
                    }
                    chunks.push(bufChunk);
                }
                return Buffer.concat(chunks, totalBytes);
            })(),
            35000
        );

        if (!buffer || buffer.length === 0) {
            return res.status(410).json({
                ok: false,
                error: 'media_expired',
                message: 'WhatsApp returned an empty media stream; media may have expired.',
            });
        }

        console.log(`[${rawSession}] On-demand media downloaded (${baileyType}, ${buffer.length} bytes)`);

        return res.status(200).json({
            ok: true,
            mediaBase64: buffer.toString('base64'),
            mimetype: meta.mimetype || defaultMimetype(mediaType, false),
            fileName: meta.fileName || (mediaType === 'sticker' ? 'sticker.webp' : null),
            fileLength: buffer.length,
        });
    } catch (error) {
        if (error?.code === 'MEDIA_TOO_LARGE') {
            return res.status(413).json({
                ok: false,
                error: 'media_too_large',
                message: error.message,
            });
        }

        const statusCode = Number(error?.response?.status || error?.output?.statusCode || error?.statusCode || 0);
        const errMsg = String(error?.message || error || '');
        const isExpired =
            statusCode === 404 ||
            statusCode === 410 ||
            statusCode === 403 ||
            /\b(404|410|gone|expired|not\s+found|empty|bad\s+decrypt|mac\s+mismatch)\b/i.test(errMsg);

        console.warn(`[${rawSession}] On-demand media download failed (${baileyType}, status=${statusCode || 'n/a'}): ${errMsg}`);

        if (isExpired) {
            return res.status(410).json({
                ok: false,
                error: 'media_expired',
                message: 'Media is no longer available on WhatsApp servers.',
            });
        }

        return res.status(502).json({
            ok: false,
            error: 'download_failed',
            message: errMsg || 'Failed to download media from WhatsApp.',
        });
    }
});

/**
 * GET /sessions/:sessionKey/contact-profile?jid=...
 * Safely fetches live WhatsApp About/status, Business Profile, and profile picture URL.
 */
app.get('/sessions/:sessionKey/contact-profile', authenticate, async (req, res) => {
    const rawSessionKey = String(req.params.sessionKey || '').trim();
    const rawUserId =
        req.query?.user_id ??
        (rawSessionKey && rawSessionKey !== 'default'
            ? rawSessionKey.replace(/^user_/, '')
            : null);

    const activeSession = sessionManager.resolveActiveSession(rawUserId);
    const sock = activeSession?.sock;

    if (!sock || activeSession?.status !== 'connected') {
        return res.status(503).json({
            ok: false,
            offline: true,
            error: 'No active WhatsApp session connected.',
        });
    }

    const rawTarget = String(req.query?.jid || req.query?.phone || '').trim();
    if (!rawTarget) {
        return res.status(400).json({
            ok: false,
            error: 'Missing jid or phone query parameter.',
        });
    }

    let targetJid = rawTarget;
    if (isLidJid(targetJid)) {
        try {
            const resolvedPn = await resolvePhoneFromJid(targetJid, null, sock, activeSession.authFolder);
            if (resolvedPn) {
                const digits = String(resolvedPn).replace(/\D/g, '');
                if (digits) targetJid = `${digits}@s.whatsapp.net`;
            }
        } catch (_) {}
    } else if (!targetJid.includes('@')) {
        const digits = targetJid.replace(/\D/g, '');
        if (digits) targetJid = `${digits}@s.whatsapp.net`;
    }

    let about = null;
    let isBusiness = false;
    let businessProfile = null;
    let avatarUrl = null;

    // 1. About / Status text
    if (typeof sock.fetchStatus === 'function' && !targetJid.endsWith('@g.us')) {
        try {
            const statusRes = await withTimeout(sock.fetchStatus(targetJid), 3000);
            const firstItem = Array.isArray(statusRes) ? statusRes[0] : statusRes;
            const rawStatus =
                typeof firstItem?.status === 'string'
                    ? firstItem.status
                    : typeof firstItem?.status?.status === 'string'
                        ? firstItem.status.status
                        : typeof firstItem === 'string'
                            ? firstItem
                            : null;
            if (rawStatus && rawStatus.trim() !== '') {
                about = rawStatus.trim();
            }
        } catch (_) {
            // Privacy settings or unsupported contact — safely ignore
        }
    }

    // 2. Business Profile
    if (typeof sock.getBusinessProfile === 'function' && !targetJid.endsWith('@g.us')) {
        try {
            const bp = await withTimeout(sock.getBusinessProfile(targetJid), 3000);
            if (bp && typeof bp === 'object') {
                const description = typeof bp.description === 'string' && bp.description.trim() !== '' ? bp.description.trim() : null;
                const category =
                    typeof bp.category === 'string' && bp.category.trim() !== ''
                        ? bp.category.trim()
                        : Array.isArray(bp.categories) && bp.categories[0]
                            ? String(bp.categories[0]?.name || bp.categories[0]).trim() || null
                            : null;
                const email = typeof bp.email === 'string' && bp.email.trim() !== '' ? bp.email.trim() : null;
                const address = typeof bp.address === 'string' && bp.address.trim() !== '' ? bp.address.trim() : null;

                let websites = [];
                const rawWebsites = bp.website || bp.websites || [];
                if (Array.isArray(rawWebsites)) {
                    websites = rawWebsites
                        .map((w) => String(w || '').trim())
                        .filter((w) => w !== '');
                } else if (typeof rawWebsites === 'string' && rawWebsites.trim() !== '') {
                    websites = [rawWebsites.trim()];
                }

                const businessHours = bp.business_hours && typeof bp.business_hours === 'object' ? bp.business_hours : null;

                const hasBusinessData = Boolean(
                    description || category || email || address || websites.length > 0 || businessHours || bp.wid
                );

                if (hasBusinessData) {
                    isBusiness = true;
                    businessProfile = {
                        description,
                        category,
                        email,
                        websites,
                        address,
                        business_hours: businessHours,
                    };
                }
            }
        } catch (_) {
            // Not a business account or privacy restricted — safely ignore
        }
    }

    // 3. Fresh Profile Picture URL
    if (typeof sock.profilePictureUrl === 'function') {
        try {
            const pic = await withTimeout(sock.profilePictureUrl(targetJid, 'image'), 3000);
            if (typeof pic === 'string' && pic.trim() !== '') {
                avatarUrl = pic.trim();
            }
        } catch (_) {
            // Hidden or missing avatar — safely ignore
        }
    }

    return res.status(200).json({
        ok: true,
        jid: targetJid,
        about,
        is_business: isBusiness,
        business_profile: businessProfile,
        avatar_url: avatarUrl,
    });
});

/**
 * POST /sessions/:sessionKey/block
 * Body: { jid?: string, phone?: string, action: 'block' | 'unblock' }
 */
app.post('/sessions/:sessionKey/block', authenticate, async (req, res) => {
    const rawSessionKey = String(req.params.sessionKey || '').trim();
    const rawUserId =
        req.body?.user_id ??
        (rawSessionKey && rawSessionKey !== 'default'
            ? rawSessionKey.replace(/^user_/, '')
            : null);

    const activeSession = sessionManager.resolveActiveSession(rawUserId);
    const sock = activeSession?.sock;

    if (!sock || activeSession?.status !== 'connected') {
        return res.status(503).json({
            ok: false,
            offline: true,
            error: 'No active WhatsApp session connected.',
        });
    }

    const action = String(req.body?.action || '').toLowerCase() === 'unblock' ? 'unblock' : 'block';
    const rawTarget = String(req.body?.jid || req.body?.phone || '').trim();
    if (!rawTarget) {
        return res.status(400).json({
            ok: false,
            error: 'Missing jid or phone in request body.',
        });
    }

    let targetJid = rawTarget;
    if (!targetJid.includes('@')) {
        const digits = targetJid.replace(/\D/g, '');
        if (digits) targetJid = `${digits}@s.whatsapp.net`;
    }

    try {
        if (typeof sock.updateBlockStatus !== 'function') {
            return res.status(501).json({
                ok: false,
                error: 'Block status update is not supported by this Baileys version.',
            });
        }

        await withTimeout(sock.updateBlockStatus(targetJid, action), 5000);

        return res.status(200).json({
            ok: true,
            jid: targetJid,
            action,
        });
    } catch (error) {
        return res.status(502).json({
            ok: false,
            error: error?.message || `Failed to ${action} contact on WhatsApp.`,
        });
    }
});

function rawPhoneToDigits(phone) {
    return String(phone || '').replace(/\D/g, '');
}

// Graceful shutdown: flush all pending serialized MySQL Signal key writes before exiting
let isShuttingDown = false;
async function gracefulShutdown(signal) {
    if (isShuttingDown) return;
    isShuttingDown = true;
    console.log(`[Shutdown] Received ${signal}, flushing MySQL auth state writes...`);
    try {
        await authStore.close();
        console.log('[Shutdown] MySQL auth state flushed and pool closed.');
    } catch (err) {
        console.error('[Shutdown] Error flushing MySQL auth state:', err?.stack || err);
    }
    try {
        redis.disconnect();
    } catch (_) {}
    process.exit(0);
}

process.on('SIGINT', () => { gracefulShutdown('SIGINT'); });
process.on('SIGTERM', () => { gracefulShutdown('SIGTERM'); });

// Connect to MySQL (auth state store) before accepting traffic / restoring sessions
authStore.init()
    .then((savedSessions) => {
        console.log(`[AuthState] MySQL auth store ready (${savedSessions.length} saved session(s)).`);
        app.listen(PORT, HOST, () => {
            console.log(`WhatsApp Multi-Session gateway service running on http://${HOST}:${PORT}`);
            sessionManager.restoreExistingSessions();
        });
    })
    .catch((err) => {
        console.error(`[AuthState] FATAL: cannot use the MySQL auth store: ${err.message}`);
        process.exit(1);
    });
