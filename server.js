const express = require("express");
const multer = require("multer");
const fs = require("fs");
const path = require("path");
const crypto = require("crypto");
const { pipeline } = require("stream");
const { PassThrough } = require("stream");
const { promisify } = require("util");
const { spawn } = require("child_process");
const ffmpegPath = require("ffmpeg-static");
const { google } = require("googleapis");
const { authenticate } = require("@google-cloud/local-auth");
const http = require("http");
const os = require("os");
const WebSocket = require("ws");
const firebaseAdmin = require("firebase-admin");

process.on("unhandledRejection", reason => console.error("UNHANDLED REJECTION:", reason?.stack || reason));
process.on("uncaughtException", error => console.error("UNCAUGHT EXCEPTION:", error?.stack || error));

const app = express();
const PORT = Number.parseInt(process.env.PORT, 10) || 3000;

let firebaseAdminReady = false;
try {
    if (process.env.FIREBASE_SERVICE_ACCOUNT_JSON && process.env.FIREBASE_DATABASE_URL) {
        const serviceAccount = JSON.parse(process.env.FIREBASE_SERVICE_ACCOUNT_JSON);
        firebaseAdmin.initializeApp({
            credential: firebaseAdmin.credential.cert(serviceAccount),
            databaseURL: process.env.FIREBASE_DATABASE_URL
        });
        firebaseAdminReady = true;
    } else {
        console.warn("Live streaming disabled: Firebase Admin environment variables are missing.");
    }
} catch (error) {
    console.error("Firebase Admin initialization failed:", error.message);
}

const ROOT = __dirname;
const UPLOAD_DIR = path.join(ROOT, "upload");
const CREDENTIALS_PATH = path.join(ROOT, "credentials.json");
const TOKEN_PATH = path.join(ROOT, "token.json");

const SCOPES = [
    "https://www.googleapis.com/auth/drive.file"
];

const MAX_UPLOAD_BYTES = 1024 * 1024 * 1024;

// ---------------------------------------------------------------------------
// Upload pipeline v2
//  1. The browser calls GET /upload/capacity first (tiny request). A busy or
//     sleeping server is skipped BEFORE any video bytes are sent.
//  2. POST /upload streams the file to disk. The moment the bytes are safely
//     on disk the server answers 202. No HTTP request is ever held open while
//     a job waits in the queue, converts or uploads to Drive, so Render's
//     proxy can no longer answer 502 while the job is still alive.
//  3. Work runs in the background. The browser polls GET /upload/status/:id.
// Heavy work (uploads AND finished live recordings) shares one slot pool.
// ---------------------------------------------------------------------------
const SERVER_STARTED_AT = Date.now();
const MAX_CONCURRENT_UPLOADS = Math.max(1, Number.parseInt(process.env.THOVID_UPLOAD_CONCURRENCY, 10) || 2);
const MAX_PENDING_UPLOADS = Math.max(1, Number.parseInt(process.env.THOVID_MAX_PENDING_UPLOADS, 10) || 4);
const MAX_CONCURRENT_RECEIVES = 2;
const DRIVE_UPLOAD_TIMEOUT_MS = 90 * 60 * 1000;
const PENDING_UPLOAD_STATES = new Set(["receiving", "queued", "converting", "saving"]);
const uploadQueue = [];              // waiters for a processing slot: { id, resolve, queuedAt }
let receivingUploads = 0;

const pipelineAsync = promisify(pipeline);

let drive = null;
let authPromise = null;
let activeUploads = 0;

// Only one libx264 encode at a time (memory). Remux/copy/Drive work may overlap.
// Uploads (priority 1) always go before live-recording renders (priority 0).
const encodeWaiters = [];
let encodeBusy = false;
let encodeSeq = 0;
function withEncodeLock(task, priority = 1) {
    return new Promise((resolve, reject) => {
        encodeWaiters.push({ task, priority, resolve, reject, seq: encodeSeq++ });
        pumpEncodeLock();
    });
}
function pumpEncodeLock() {
    if (encodeBusy || !encodeWaiters.length) return;
    encodeWaiters.sort((a, b) => (b.priority - a.priority) || (a.seq - b.seq));
    const next = encodeWaiters.shift();
    encodeBusy = true;
    Promise.resolve().then(() => next.task()).then(next.resolve, next.reject).finally(() => {
        encodeBusy = false;
        pumpEncodeLock();
    });
}

// Finished live recordings render in their OWN lane (one at a time) and only
// start when no upload is receiving, queued or running, so a creator's upload
// is never stuck behind old recordings.
const liveRenderWaiters = [];
let activeLiveRenders = 0;
function acquireLiveRenderSlot(id) {
    return new Promise(resolve => {
        liveRenderWaiters.push({ id, resolve, queuedAt: Date.now() });
        pumpLiveRenders();
    });
}
function pumpLiveRenders() {
    while (liveRenderWaiters.length && activeLiveRenders < 1 &&
           activeUploads === 0 && uploadQueue.length === 0 && countPendingUploads() === 0) {
        const waiter = liveRenderWaiters.shift();
        activeLiveRenders++;
        let released = false;
        waiter.resolve(() => {
            if (released) return;
            released = true;
            activeLiveRenders = Math.max(0, activeLiveRenders - 1);
            pumpLiveRenders();
        });
    }
}
setInterval(() => pumpLiveRenders(), 5000).unref();

// Recent upload state is kept in memory so status polling never touches Drive
// while a job is known.
const uploadJobStates = new Map();
const MAX_UPLOAD_JOB_STATES = 500;
function rememberUploadState(uploadId, patch) {
    if (!uploadId) return;
    const previous = uploadJobStates.get(uploadId) || {};
    uploadJobStates.delete(uploadId);
    uploadJobStates.set(uploadId, { ...previous, ...patch, updatedAt: Date.now() });
    while (uploadJobStates.size > MAX_UPLOAD_JOB_STATES) {
        const oldestId = uploadJobStates.keys().next().value;
        uploadJobStates.delete(oldestId);
    }
}
function countPendingUploads() {
    let count = 0;
    for (const state of uploadJobStates.values()) {
        if (PENDING_UPLOAD_STATES.has(state.status)) count++;
    }
    return count;
}

fs.mkdirSync(UPLOAD_DIR, { recursive: true });
// IMPORTANT: Do not delete the upload directory at startup.
// Render can restart a service while a queued upload is converting or saving.
// Removing this directory destroyed the only local copy of accepted uploads.
// Retain interrupted-job files rather than silently throwing them away.
try {
    const retained = fs.readdirSync(UPLOAD_DIR);
    console.log("Retaining upload working files at startup:", retained.length);
} catch (error) {
    console.warn("Could not inspect upload directory:", error.message);
}

app.disable("x-powered-by");

// CORS must run before every route, auth check and body parser so browser
// preflights also receive CORS headers when an API route would reject a request.
const THOVID_ALLOWED_ORIGINS = new Set([
    "https://thovid58.github.io",
    ...(process.env.THOVID_CORS_ORIGINS || "").split(",").map(value => value.trim()).filter(Boolean)
]);
app.use((req, res, next) => {
    const origin = req.headers.origin;
    if (origin && THOVID_ALLOWED_ORIGINS.has(origin)) {
        res.setHeader("Access-Control-Allow-Origin", origin);
        res.setHeader("Access-Control-Allow-Credentials", "true");
    } else if(origin && req.path==="/live/recording/admin/check") {
        // Standalone admin HTML (including local file://). This single route
        // requires an explicit verified Firebase admin bearer token, not cookies.
        res.setHeader("Access-Control-Allow-Origin","*");
    }
    res.setHeader("Vary", "Origin, Access-Control-Request-Headers");
    res.setHeader("Access-Control-Allow-Methods", "GET, HEAD, POST, PUT, PATCH, DELETE, OPTIONS");
    const requestedHeaders = String(req.headers["access-control-request-headers"] || "");
    // The origin is explicitly allow-listed above, so echo the browser's
    // requested header names instead of maintaining a brittle partial list.
    res.setHeader("Access-Control-Allow-Headers",
        requestedHeaders || "Authorization, Content-Type, Range, Accept, X-Requested-With, X-ThoVid-Upload-Id");
    res.setHeader("Access-Control-Expose-Headers",
        "Content-Length, Content-Range, Accept-Ranges, Content-Type, ETag, Location, Link, Accept-Patch, X-Thovid-Cache");
    res.setHeader("Access-Control-Max-Age", "86400");
    if (req.headers["access-control-request-private-network"] === "true") {
        res.setHeader("Access-Control-Allow-Private-Network", "true");
    }
    if (req.method === "OPTIONS") {
        if (origin && !THOVID_ALLOWED_ORIGINS.has(origin)) return res.sendStatus(403);
        return res.status(204).end();
    }
    next();
});

app.use(express.json({ limit: "1mb" }));

const storage = multer.diskStorage({
    destination: (req, file, cb) => {
        cb(null, UPLOAD_DIR);
    },

    filename: (req, file, cb) => {
        const ext = path.extname(file.originalname);

        const name = path.basename(file.originalname, ext)
            .replace(/[^\w\- ]/g, "")
            .replace(/\s+/g, "-")
            .slice(0, 100) || "file";

        cb(
            null,
            `${Date.now()}-${crypto.randomBytes(6).toString("hex")}-${name}${ext}`
        );
    }
});

const upload = multer({
    storage,

    limits: {
        fileSize: MAX_UPLOAD_BYTES,
        files: 2,
        fields: 10,
        parts: 12
    }
});

const gameUpload = multer({ storage: multer.memoryStorage(), limits: { fileSize: 20 * 1024 * 1024, files: 1 } });

function cleanup(file) {
    if (!file) return;

    try {
        if (fs.existsSync(file)) {
            fs.unlinkSync(file);
        }
    } catch (error) {
        console.error("Cleanup error:", error.message);
    }
}

// Keep video processing inside the memory budget of Render's small instances.
// Probe codecs first: browser-compatible MP4 files are uploaded unchanged, compatible
// codecs in other containers are remuxed without decoding, and only incompatible
// files are transcoded (with a 1280px maximum dimension).
function probeVideoStreams(inputPath) {
    return new Promise((resolve, reject) => {
        if (!ffmpegPath) {
            return reject(new Error("FFmpeg is unavailable. Install the ffmpeg-static dependency and redeploy."));
        }
        const child = spawn(ffmpegPath, ["-hide_banner", "-i", inputPath], {
            stdio: ["ignore", "ignore", "pipe"]
        });
        let output = "";
        let settled = false;
        const timeout = setTimeout(() => {
            if (settled) return;
            settled = true;
            child.kill("SIGKILL");
            reject(new Error("FFmpeg video inspection timed out after 2 minutes."));
        }, 2 * 60 * 1000);
        child.stderr.on("data", chunk => {
            output = (output + chunk.toString()).slice(-16000);
        });
        child.once("error", error => {
            if (settled) return;
            settled = true;
            clearTimeout(timeout);
            reject(error);
        });
        child.once("close", () => {
            if (settled) return;
            settled = true;
            clearTimeout(timeout);
            const videoCodec = output.match(/\bVideo:\s*([a-zA-Z0-9_]+)/i)?.[1]?.toLowerCase() || null;
            const audioCodec = output.match(/\bAudio:\s*([a-zA-Z0-9_]+)/i)?.[1]?.toLowerCase() || null;
            const pixelFormat = output.match(/\b(yuv420p10le|yuvj420p|yuv422p|yuv444p|p010le|yuv420p)\b/i)?.[1]?.toLowerCase() || null;
            const dimensions = output.match(/\b(\d{2,5})x(\d{2,5})\b/);
            const width = dimensions ? Number(dimensions[1]) : null;
            const height = dimensions ? Number(dimensions[2]) : null;
            const profile = output.match(/\bVideo:\s*[a-zA-Z0-9_]+\s*\(([^)]+)\)/i)?.[1]?.toLowerCase() || null;
            const d=output.match(/Duration:\s*(\d+):(\d+):([\d.]+)/);
const duration=d?3600*Number(d[1])+60*Number(d[2])+Number(d[3]):0;
resolve({ duration,videoCodec, audioCodec, pixelFormat, width, height, profile });
        });
    });
}

// Check the top-level ISO-BMFF atoms so an already browser-compatible MP4
// with its moov metadata before mdat can skip an unnecessary FFmpeg rewrite.
function hasFastStartMp4(filePath) {
    let fd;
    try {
        const fileSize = fs.statSync(filePath).size;
        fd = fs.openSync(filePath, "r");
        let offset = 0;
        let moovOffset = -1;
        let mdatOffset = -1;
        const header = Buffer.alloc(16);

        while (offset + 8 <= fileSize) {
            const bytesRead = fs.readSync(fd, header, 0, 8, offset);
            if (bytesRead !== 8) break;

            let atomSize = header.readUInt32BE(0);
            const atomType = header.toString("ascii", 4, 8);
            let headerSize = 8;

            if (atomSize === 1) {
                const extendedRead = fs.readSync(fd, header, 8, 8, offset + 8);
                if (extendedRead !== 8) break;
                const extendedSize = header.readBigUInt64BE(8);
                if (extendedSize > BigInt(Number.MAX_SAFE_INTEGER)) break;
                atomSize = Number(extendedSize);
                headerSize = 16;
            } else if (atomSize === 0) {
                atomSize = fileSize - offset;
            }

            if (atomSize < headerSize || offset + atomSize > fileSize) break;
            if (atomType === "moov") moovOffset = offset;
            if (atomType === "mdat") {
                mdatOffset = offset;
                break;
            }
            offset += atomSize;
        }

        return moovOffset >= 0 && mdatOffset >= 0 && moovOffset < mdatOffset;
    } catch (error) {
        console.warn("Could not inspect MP4 fast-start metadata:", error.message);
        return false;
    } finally {
        if (fd !== undefined) {
            try { fs.closeSync(fd); } catch {}
        }
    }
}

function runFfmpeg(args, outputPath, mode, progress, signal, live=false) {
    return new Promise((resolve, reject) => {
        if(signal?.aborted)return reject(signal.reason||new Error("Recording stopped."));
        const child = spawn(ffmpegPath, ["-progress","pipe:2","-nostats",...args], {
            stdio: ["ignore", "ignore", "pipe"]
        });
        let errorOutput = "";
        let settled = false;
        const startedAt = Date.now();
        let lastAdvance=startedAt,lastMediaTime=-1;
        // A live render may take longer than 90 minutes on a small CPU.
        // Stop stalled renders, not healthy renders that are still progressing.
        const watchdog = setInterval(() => {
            if (settled) return;
            const now=Date.now();
            if(live?now-lastAdvance<15*60*1000&&now-startedAt<12*60*60*1000:now-startedAt<90*60*1000)return;
            settled = true;
            console.error("FFMPEG WATCHDOG TIMEOUT:", {
                mode, minutes: Math.round((Date.now() - startedAt) / 60000),
                output: outputPath
            });
            child.kill("SIGKILL");
            finish();
            cleanup(outputPath);
            reject(new Error(mode+(live?" stopped: no media progress for 15 minutes or 12-hour safety limit reached.":" timed out after 90 minutes.")));
        }, 15000);
        const heartbeat = setInterval(() => {
            if (!settled) console.log("FFMPEG STILL RUNNING:", {
                mode, seconds: Math.round((Date.now() - startedAt) / 1000)
            });
        }, 60 * 1000);
        const stop=()=>{try{child.kill("SIGKILL");}catch{}};
        const finish = () => {
            clearTimeout(watchdog);
            clearInterval(heartbeat);
            signal?.removeEventListener("abort",stop);
        };
        signal?.addEventListener("abort",stop,{once:true});if(signal?.aborted)stop();
        child.stderr.on("data", chunk => {
            errorOutput = (errorOutput + chunk.toString()).slice(-12000);
const elapsed=errorOutput.match(/out_time_us=\d+/g)?.at(-1);
if(elapsed){const seconds=Number(elapsed.split("=")[1])/1e6;if(seconds>lastMediaTime){lastMediaTime=seconds;lastAdvance=Date.now();}if(progress)progress(seconds);}
        });
        child.once("error", error => {
            if (settled) return;
            settled = true;
            finish();
            cleanup(outputPath);
            reject(new Error("Could not start FFmpeg: " + error.message));
        });
        child.once("close", (code,exitSignal) => {
            if (settled) return;
            settled = true;
            finish();
            if(signal?.aborted){cleanup(outputPath);return reject(signal.reason||new Error("Recording stopped."));}
            if (code !== 0 || !fs.existsSync(outputPath) || fs.statSync(outputPath).size === 0) {
                cleanup(outputPath);
                const failure = new Error(
                    mode + " failed (exit " + code + (exitSignal?", signal "+exitSignal:"") + "). " + errorOutput.slice(-3500)
                );
                // A positive exit code means FFmpeg rejected this file's content, so
                // sending it to another server would fail the same way. A null code
                // (killed, usually out of memory) is worth retrying elsewhere.
                failure.nonRetryable = Number.isInteger(code) && code > 0 && code < 128;
                return reject(failure);
            }
            console.log("FFMPEG PROCESS EXITED:", {
                mode, seconds: Math.round((Date.now() - startedAt) / 1000)
            });
            resolve(outputPath);
        });
    });
}

async function convertVideoToMp4(inputPath, priority = 1, inspected=null,uploadId=null,liveOptions=null) {
    const processingStartedAt = Date.now();
    const inputBytes = fs.existsSync(inputPath) ? fs.statSync(inputPath).size : 0;
    console.log("VIDEO PROCESSING START:", { file:path.basename(inputPath), bytes:inputBytes });
    if (!ffmpegPath) throw new Error("FFmpeg is unavailable. Install the ffmpeg-static dependency and redeploy.");

    const outputPath = liveOptions?.outputPath || `${inputPath}.converted.mp4`;
    let streams = { videoCodec:null, audioCodec:null, pixelFormat:null, width:null, height:null, profile:null };
    try { streams = inspected?.videoCodec?inspected:await probeVideoStreams(inputPath); }
    catch (error) { console.warn("Video probe failed; using safe conversion:", error.message); }

    // H.264 8-bit 4:2:0 is already browser-compatible. Do not cap it at 1080p:
    // a forced 1280px transcode was needlessly making large uploads take ages
    // and reducing their resolution/quality.
    if (!streams.videoCodec) {
        const noVideo = new Error("The uploaded file does not contain a readable video stream. Please choose a video file.");
        noVideo.nonRetryable = true;
        throw noVideo;
    }
    let last=-1;
const progress=seconds=>{
if(liveOptions?.onProgress)liveOptions.onProgress(seconds,streams.duration||0);
if(!uploadId||!streams.duration)return;
const percent=Math.min(99,Math.floor(seconds*100/streams.duration));
if(percent>last){last=percent;rememberUploadState(uploadId,{conversionPercent:percent})}
};
const h264Video = streams.videoCodec === "h264" &&
        streams.pixelFormat === "yuv420p" &&
        !/10|high 10|high 4:2:2|high 4:4:4/i.test(streams.profile || "");
    const hasAudio = !!streams.audioCodec;
    const aacAudio = !hasAudio || streams.audioCodec === "aac";

    if (h264Video && aacAudio &&
        /\.(mp4|part)$/i.test(inputPath) &&
        hasFastStartMp4(inputPath)) {
        console.log("VIDEO PROCESSING COMPLETE:", {
            mode:"original-file-passthrough",
            seconds:Math.round((Date.now()-processingStartedAt)/1000),
            bytes:inputBytes
        });
        if(inputPath.endsWith(".part")){
await fs.promises.rename(inputPath,outputPath);
return outputPath;
}
return inputPath;
    }

    // Preserve the original H.264 video bit-for-bit. If only the container or
    // audio codec is incompatible, remux/copy the video and convert audio only.
    if (h264Video) {
        await runFfmpeg([
            "-y", "-i", inputPath,
            "-map", "0:v:0", "-map", "0:a:0?",
            "-c:v", "copy",
            ...(aacAudio ? ["-c:a", "copy"] : ["-c:a", "aac", "-b:a", "160k"]),
            "-movflags", "+faststart",
            "-f", "mp4", outputPath
        ], outputPath, "quality-preserving H.264 remux",progress,liveOptions?.signal,!!liveOptions);
        console.log("VIDEO PROCESSING COMPLETE:", {
            mode:"h264-video-copy",
            seconds:Math.round((Date.now()-processingStartedAt)/1000),
            outputBytes:fs.statSync(outputPath).size
        });
        return outputPath;
    }

    // Only genuinely incompatible video codecs need video encoding. Keep the
    // source dimensions (no 1280px downscale) and use a fast, high-quality
    // encode instead of the previous CRF 25 low-resolution conversion.
    const args = [
        "-y", "-hide_banner", "-loglevel", "warning",
        // Bound per-stream decoder/filter fan-out on memory-limited workers.
        ...(liveOptions?["-threads","2","-filter_threads","1"]:[]),
        "-i", inputPath,
        "-map", "0:v:0", "-map", "0:a:0?",
        "-sn", "-dn",
        // H.264/yuv420p requires even dimensions. Some Chromebook/phone
        // recordings have odd dimensions (e.g. 1365x767), which FFmpeg rejects.
        "-vf", liveOptions?"pad=ceil(iw/2)*2:ceil(ih/2)*2":"scale=trunc(iw/2)*2:trunc(ih/2)*2",
        "-c:v", "libx264", "-preset", "ultrafast", "-crf", "20",
        ...(liveOptions?["-threads:v","2","-x264-params","lookahead_threads=1"]:[]),
        "-pix_fmt", "yuv420p",
        ...(hasAudio ? ["-c:a", "aac", "-b:a", "160k"] : ["-an"]),
        "-movflags", "+faststart", "-f", "mp4", outputPath
    ];
    // Only one libx264 encode at a time: it is the memory-hungry step.
    await withEncodeLock(() => runFfmpeg(args, outputPath, "high-quality compatibility transcode",progress,liveOptions?.signal,!!liveOptions), priority);
    console.log("VIDEO PROCESSING COMPLETE:", {
        mode:"compatibility-transcode",
        seconds:Math.round((Date.now()-processingStartedAt)/1000),
        outputBytes:fs.statSync(outputPath).size
    });
    return outputPath;
}

function statusOf(error) {
    return Number(
        error?.response?.status ||
        error?.code ||
        0
    );
}

function validFileId(id) {
    return /^[a-zA-Z0-9_-]+$/.test(String(id || ""));
}

function safeUploadId(value) {
    const id = String(value || "").trim();

    return /^[a-zA-Z0-9_-]{8,100}$/.test(id)
        ? id
        : crypto.randomUUID();
}

function getUploadMemoryRatio() {
    try {
        const current = Number(fs.readFileSync("/sys/fs/cgroup/memory.current", "utf8").trim());
        const maximumText = fs.readFileSync("/sys/fs/cgroup/memory.max", "utf8").trim();
        const maximum = maximumText === "max" ? 0 : Number(maximumText);
        if (Number.isFinite(current) && Number.isFinite(maximum) && maximum > 0) {
            return current / maximum;
        }
    } catch {}
    return 0;
}

function getAdaptiveUploadLimit() {
    // Never start another expensive job while the container is under memory pressure.
    if (getUploadMemoryRatio() >= 0.62) return 1;
    return MAX_CONCURRENT_UPLOADS;
}

function freeDiskBytes() {
    try {
        const stats = fs.statfsSync(UPLOAD_DIR);
        return Number(stats.bavail) * Number(stats.bsize);
    } catch {
        return null; // Not supported on this Node version / platform: skip the check.
    }
}

// FIFO slot pool shared by uploads and live-recording renders. Every
// acquire() is paired with the returned release() in a finally block, so a
// failed job can never leak a slot.
function acquireProcessingSlot(id) {
    return new Promise(resolve => {
        uploadQueue.push({ id, resolve, queuedAt: Date.now() });
        pumpUploadQueue();
    });
}

function pumpUploadQueue() {
    while (uploadQueue.length && activeUploads < getAdaptiveUploadLimit()) {
        const waiter = uploadQueue.shift();
        activeUploads++;
        let released = false;
        waiter.resolve(() => {
            if (released) return;
            released = true;
            activeUploads = Math.max(0, activeUploads - 1);
            pumpUploadQueue();
        });
    }
}

function uploadQueuePosition(id) {
    const index = uploadQueue.findIndex(waiter => waiter.id === id);
    return index < 0 ? 0 : index + 1;
}

function pendingUploadPayload(id, state) {
    return {
        success: false,
        pending: true,
        state: state.status,conversionPercent:state.conversionPercent,
        position: state.status === "queued" ? uploadQueuePosition(id) : 0,
        activeUploads,
        capacity: getAdaptiveUploadLimit(),
        retryAfterSeconds: 3
    };
}

function requestBaseUrl(req) {
    const protocol = String(req.headers["x-forwarded-proto"] || req.protocol || "https")
        .split(",")[0].trim();
    return `${protocol}://${req.get("host")}`;
}

// Runs before multer so the server never reads a body it cannot accept, and
// a re-send of an upload the server already holds is answered immediately.
function beginUploadReceive(req, res, next) {
    const id = safeUploadId(req.headers["x-thovid-upload-id"]);
    req.thovidUploadId = id;

    const existing = uploadJobStates.get(id);
    if (existing && (PENDING_UPLOAD_STATES.has(existing.status) || existing.status === "completed")) {
        res.set("Cache-Control", "no-store");
        if (existing.status === "completed" && existing.result) return res.json(existing.result);
        return res.status(202).json({ ...pendingUploadPayload(id, existing), success: true, accepted: true });
    }

    const declared = Number(req.headers["content-length"]) || 0;
    if (declared > MAX_UPLOAD_BYTES + 64 * 1024 * 1024) {
        res.set("Connection", "close");
        return res.status(413).json({
            success: false, retryable: false,
            error: "Upload is too large. The maximum video size is 1 GB per file."
        });
    }

    const free = freeDiskBytes();
    const diskShort = free !== null && declared > 0 && free < declared * 2.2 + 200 * 1024 * 1024;
    if (diskShort || receivingUploads >= MAX_CONCURRENT_RECEIVES || countPendingUploads() >= MAX_PENDING_UPLOADS) {
        res.set({ "Retry-After": "15", "Connection": "close" });
        return res.status(503).json({
            success: false, busy: true, retryable: true, retryAfterSeconds: 15,
            error: "This upload server is busy right now."
        });
    }

    receivingUploads++;
    let receiving = true;
    req.finishReceive = () => {
        if (!receiving) return;
        receiving = false;
        receivingUploads = Math.max(0, receivingUploads - 1);
    };
    rememberUploadState(id, { status: "receiving", receivingStartedAt: Date.now(), result: null, error: null });

    // Browser left before the whole file arrived: free the receive slot and
    // record a retryable failure so the client does not wait for nothing.
    req.once("close", () => {
        if (req.complete) return;
        req.finishReceive();
        const state = uploadJobStates.get(id);
        if (state?.status === "receiving") {
            rememberUploadState(id, {
                status: "failed",
                error: "The connection closed before the whole video arrived.",
                retryable: true
            });
        }
    });
    next();
}

async function getAuth() {
    if (authPromise) return authPromise;

    authPromise = (async () => {
        // Render supports environment-based OAuth configuration as well as
        // Secret Files. Keep secrets out of source control and browser code.
        let credentials = null;
        let savedToken = null;

        if (process.env.GOOGLE_OAUTH_CLIENT_JSON) {
            credentials = JSON.parse(process.env.GOOGLE_OAUTH_CLIENT_JSON);
        } else if (fs.existsSync(CREDENTIALS_PATH)) {
            credentials = JSON.parse(fs.readFileSync(CREDENTIALS_PATH, "utf8"));
        }

        if (process.env.GOOGLE_OAUTH_TOKEN_JSON) {
            savedToken = JSON.parse(process.env.GOOGLE_OAUTH_TOKEN_JSON);
        } else if (fs.existsSync(TOKEN_PATH)) {
            savedToken = JSON.parse(fs.readFileSync(TOKEN_PATH, "utf8"));
        }

        if (!credentials) {
            throw new Error("Google OAuth client credentials are missing. Configure GOOGLE_OAUTH_CLIENT_JSON or a credentials.json Secret File.");
        }

        const config = credentials.installed || credentials.web;

        if (!config) {
            throw new Error(
                "credentials.json has no installed or web OAuth configuration."
            );
        }

        if (savedToken) {
            try {
                const tokens =
                    savedToken.credentials ||
                    savedToken.tokens ||
                    savedToken;

                if (tokens?.access_token) {
                    const client = new google.auth.OAuth2(
                        config.client_id,
                        config.client_secret,
                        config.redirect_uris?.[0] || "http://localhost"
                    );

                    client.setCredentials(tokens);

                    client.on("tokens", refreshed => {
                        const updated = {
                            ...tokens,
                            ...refreshed
                        };

                        try {
                            fs.writeFileSync(
                                TOKEN_PATH,
                                JSON.stringify(
                                    { credentials: updated },
                                    null,
                                    2
                                )
                            );
                        } catch (error) {
                            console.error(
                                "Could not save refreshed token:",
                                error.message
                            );
                        }
                    });

                    return client;
                }
            } catch (error) {
                console.error(
                    "Saved Google token could not be loaded:",
                    error.message
                );
            }
        }

        if (process.env.RENDER) {
            throw new Error(
                "Google OAuth token is missing or invalid. Configure GOOGLE_OAUTH_TOKEN_JSON or add token.json as a Render Secret File."
            );
        }

        const client = await authenticate({
            keyfilePath: CREDENTIALS_PATH,
            scopes: SCOPES
        });

        if (!client.credentials?.access_token) {
            throw new Error(
                "Google OAuth did not return an access token."
            );
        }

        try {
            fs.writeFileSync(
                TOKEN_PATH,
                JSON.stringify(
                    { credentials: client.credentials },
                    null,
                    2
                )
            );
        } catch (error) {
            console.error(
                "Could not save token.json:",
                error.message
            );
        }

        return client;
    })();

    try {
        return await authPromise;
    } catch (error) {
        authPromise = null;
        throw error;
    }
}

async function getDrive() {
    if (drive) return drive;

    const auth = await getAuth();

    drive = google.drive({
        version: "v3",
        auth
    });

    return drive;
}

async function getUploadFolder() {
    const d = await getDrive();

    const result = await d.files.list({
        q: "name='ThoVid Uploads' and mimeType='application/vnd.google-apps.folder' and trashed=false",
        spaces: "drive",
        fields: "files(id,name)",
        pageSize: 10
    });

    if (result.data.files?.length) {
        return result.data.files[0].id;
    }

    const folder = await d.files.create({
        requestBody: {
            name: "ThoVid Uploads",
            mimeType: "application/vnd.google-apps.folder"
        },
        fields: "id,name"
    });

    return folder.data.id;
}

async function findByAppProperty(key, value, mimeType) {
    const d = await getDrive();

    const safeKey = String(key).replace(/[^a-zA-Z0-9_-]/g, "");
    const safeValue = String(value).replace(/[^a-zA-Z0-9_-]/g, "");

    const mimeClause = mimeType
        ? ` and mimeType='${mimeType}'`
        : "";

    const result = await d.files.list({
        q: `appProperties has { key='${safeKey}' and value='${safeValue}' }${mimeClause} and trashed=false`,
        spaces: "drive",
        fields: "files(id,name,mimeType,size,parents,appProperties)",
        pageSize: 100
    });

    return result.data.files || [];
}

async function createOrFindVideoFolder(videoName, uploadId) {
    const existing = await findByAppProperty(
        "thovidUploadId",
        uploadId,
        "application/vnd.google-apps.folder"
    );

    if (existing.length) return existing[0].id;

    const d = await getDrive();
    const parentFolderId = await getUploadFolder();

    const folder = await d.files.create({
        requestBody: {
            name: videoName,
            mimeType: "application/vnd.google-apps.folder",
            parents: [parentFolderId],
            appProperties: {
                thovidUploadId: uploadId
            }
        },
        fields: "id"
    });

    return folder.data.id;
}
async function findExistingUpload(uploadId) {
    const matches = await findByAppProperty(
        "thovidUploadId",
        uploadId
    );

    return matches.find(
        file => file.mimeType !== "application/vnd.google-apps.folder"
    ) || null;
}

async function findExistingThumbnail(uploadId) {
    const matches = await findByAppProperty(
        "thovidThumbnailFor",
        uploadId
    );

    return matches.find(
        file => file.mimeType !== "application/vnd.google-apps.folder"
    ) || null;
}

async function makePublic(fileId) {
    if (!fileId) throw new Error("Cannot share a Drive file without a file ID.");
    const d = await getDrive();

    // Confirm that the file still exists and is not in Drive trash before
    // publishing its ID to Firebase/ThoVid.
    const metadata = await d.files.get({
        fileId,
        fields: "id,name,mimeType,trashed"
    });
    if (!metadata.data || metadata.data.trashed === true) {
        throw new Error("Google Drive file is missing or in the trash: " + fileId);
    }

    const existing = await d.permissions.list({
        fileId,
        fields: "permissions(id,type,role)",
        pageSize: 100
    });
    const alreadyPublic = (existing.data.permissions || []).some(permission =>
        permission.type === "anyone" && permission.role === "reader"
    );

    if (!alreadyPublic) {
        try {
            await d.permissions.create({
                fileId,
                requestBody: { type: "anyone", role: "reader" },
                fields: "id"
            });
        } catch (error) {
            // Another retry may have created the permission concurrently.
            const refreshed = await d.permissions.list({
                fileId,
                fields: "permissions(id,type,role)",
                pageSize: 100
            });
            const nowPublic = (refreshed.data.permissions || []).some(permission =>
                permission.type === "anyone" && permission.role === "reader"
            );
            if (!nowPublic) {
                console.error("Could not make Drive file public:", error.message);
                throw new Error("Google Drive sharing failed for file " + fileId + ": " + error.message);
            }
        }
    }

    // Do not silently claim success unless Drive confirms the public reader grant.
    const verified = await d.permissions.list({
        fileId,
        fields: "permissions(id,type,role)",
        pageSize: 100
    });
    if (!(verified.data.permissions || []).some(permission =>
        permission.type === "anyone" && permission.role === "reader"
    )) {
        throw new Error("Google Drive did not confirm public read access for file " + fileId);
    }
    return metadata.data;
}

app.get("/", (req, res) => {
    res.type("text/plain").send(
        "ThoVid upload server is running."
    );
});

app.get("/health", (req, res) => {
    res.set("Cache-Control", "no-store");

    res.json({
        ok: true,
        service: "ThoVid Google Drive Server",
        studioTools:true,mediaCleanupVersion: 2,
        uptimeSeconds: Math.round(process.uptime()),
        memoryBytes: process.memoryUsage().rss,
        activeUploads,
        queuedUploads: uploadQueue.length,
        queueIds: uploadQueue.map(item => item.id),
        pendingUploads: countPendingUploads(),
        receivingUploads,
        maxPendingUploads: MAX_PENDING_UPLOADS,
        liveRecordingQueueVersion: LIVE_QUEUE_VERSION,
        liveWorkerDraining,liveWorkerInstance:LIVE_WORKER_INSTANCE,
        liveQueueScan: {...liveQueueScanDiagnostic},
        liveRecordingWorkers: [...liveRecordingWorkers],
        liveRendersWaiting: liveRenderWaiters.length,
        activeLiveRenders,
        processingUploads: [...uploadJobStates]
            .filter(([, s]) => s.status === "converting" || s.status === "saving")
            .map(([id]) => id),
        playbackQuality: "mp4-h264-aac",
        playbackMode: "range-proxy",
        playbackBandwidth: "requested byte ranges only",
        uploadPipeline: "v2-accept-then-process",
        playerAdsV2: true,
        videoViews: true,
        live240p: !!ffmpegPath && !lowStreamBusy && !encodeBusy && !activeLiveRenders,
        liveStreamingEnabled: firebaseAdminReady,
        googleDriveConfigured: !!(process.env.GOOGLE_OAUTH_CLIENT_JSON && process.env.GOOGLE_OAUTH_TOKEN_JSON) || (fs.existsSync(CREDENTIALS_PATH) && fs.existsSync(TOKEN_PATH)),
        cors: "enabled"
    });
});

// Tiny pre-flight used by the browser BEFORE it sends any video bytes. It also
// wakes a sleeping Render instance. Nothing is reserved; POST /upload re-checks.
app.get("/upload/capacity", (req, res) => {
    res.set("Cache-Control", "no-store");
    const uploadId = String(req.query.uploadId || "").trim();
    const size = Math.max(0, Number(req.query.size) || 0);
    const known = /^[a-zA-Z0-9_-]{8,100}$/.test(uploadId) ? uploadJobStates.get(uploadId) : null;

    // This server already holds this upload: tell the browser to just wait for
    // it instead of sending the video again.
    if (known && (PENDING_UPLOAD_STATES.has(known.status) || known.status === "completed")) {
        return res.json({ success: true, accepting: false, resume: true, state: known.status, pending: countPendingUploads() });
    }

    const pending = countPendingUploads();
    const free = freeDiskBytes();
    let accepting = true;
    let reason = null;
    if (size > MAX_UPLOAD_BYTES + 64 * 1024 * 1024) { accepting = false; reason = "too-large"; }
    else if (pending >= MAX_PENDING_UPLOADS || receivingUploads >= MAX_CONCURRENT_RECEIVES) { accepting = false; reason = "busy"; }
    else if (free !== null && size > 0 && free < size * 2.2 + 200 * 1024 * 1024) { accepting = false; reason = "disk"; }

    res.json({
        success: true,
        accepting,chunkSize:partSize,
        reason,
        pending,
        maxPending: MAX_PENDING_UPLOADS,
        activeUploads,
        queued: uploadQueue.length,
        retryAfterSeconds: accepting ? 0 : 15
    });
});

// Status polling. Answers from memory; Drive is consulted only for an upload
// this process has never heard of (for example after a restart), and at most
// once every 8 seconds per upload ID.
const driveRecoveryChecks = new Map();
app.get("/upload/status/:uploadId", async (req, res) => {
    res.set("Cache-Control", "no-store");
    try {
        const uploadId = String(req.params.uploadId || "").trim();
        if (!/^[a-zA-Z0-9_-]{8,100}$/.test(uploadId)) {
            return res.status(400).json({ success: false, pending: false, error: "Invalid upload ID." });
        }

        const state = uploadJobStates.get(uploadId);
        if (state) {
            if (PENDING_UPLOAD_STATES.has(state.status)) {
                return res.status(202).set("Retry-After", "3").json(pendingUploadPayload(uploadId, state));
            }
            if (state.status === "completed" && state.result) return res.json(state.result);
            if (state.status === "failed") {
                return res.status(500).json({
                    success: false,
                    pending: false,
                    retryable: state.retryable !== false,
                    error: state.error || "The upload failed on this server."
                });
            }
        }

        const lastCheck = driveRecoveryChecks.get(uploadId);
        if (lastCheck && Date.now() - lastCheck.at < 8000) {
            return res.status(lastCheck.status).json(lastCheck.body);
        }

        const videoMeta = await findExistingUpload(uploadId);
        if (!videoMeta) {
            const body = {
                success: false, pending: false, state: "unknown", retryable: true,
                error: "This server has no record of that upload (it may have restarted)."
            };
            driveRecoveryChecks.set(uploadId, { at: Date.now(), status: 404, body });
            return res.status(404).json(body);
        }

        const thumbnailMeta = await findExistingThumbnail(uploadId);
        await makePublic(videoMeta.id);
        if (thumbnailMeta?.id) await makePublic(thumbnailMeta.id);
        const result = buildUploadResult({
            uploadId,
            baseUrl: requestBaseUrl(req),
            videoMeta,
            videoName: videoMeta.name || "video.mp4",
            thumbnailFileId: thumbnailMeta?.id || null,
            storedVideoSize: Number(videoMeta.size) || 0,
            dimensions: { width: 0, height: 0 }
        });
        rememberUploadState(uploadId, { status: "completed", result });
        return res.json(result);
    } catch (error) {
        console.error("UPLOAD STATUS ERROR:", error.message);
        return res.status(503).set("Retry-After", "5").json({
            success: false,
            pending: true,
            error: "Upload status is temporarily unavailable.",
            retryAfterSeconds: 5
        });
    }
});

// Kept so older cached pages keep working.
app.get("/upload/queue-status/:uploadId", (req, res) => {
    const id = String(req.params.uploadId || "").slice(0, 120);
    const state = uploadJobStates.get(id);
    res.set("Cache-Control", "no-store");
    if (!state) return res.json({ success: true, status: "not-found", position: 0, activeUploads, capacity: getAdaptiveUploadLimit() });
    res.json({
        success: true,
        status: state.status === "converting" || state.status === "saving" ? "uploading" : state.status,
        position: state.status === "queued" ? uploadQueuePosition(id) : 0,
        activeUploads,
        capacity: getAdaptiveUploadLimit()
    });
});

app.get("/auth/status", async (req, res) => {
    try {
        const auth = await getAuth();

        res.json({
            authenticated: !!auth.credentials?.access_token,
            hasRefreshToken: !!auth.credentials?.refresh_token
        });
    } catch (error) {
        res.status(500).json({
            authenticated: false,
            error: error.message
        });
    }
});

function buildUploadResult({ uploadId, baseUrl, videoMeta, videoName, thumbnailFileId, storedVideoSize, dimensions }) {
    const fileId = videoMeta.id;
    return {
        success: true,
        uploadId,
        fileId,
        name: videoMeta.name || videoName,
        mimeType: "video/mp4",
        format: "mp4",
        videoWidth: Number(dimensions?.width) || 0,
        videoHeight: Number(dimensions?.height) || 0,
        durationSeconds: Number(dimensions?.duration) || 0,
        size: videoMeta.size || storedVideoSize,
        driveUrl: `https://drive.google.com/file/d/${fileId}/view`,
        previewUrl: `https://drive.google.com/file/d/${fileId}/preview`,
        streamUrl: `${baseUrl}/stream/${fileId}`,
        playbackQuality: "original",
        thumbnailFileId,
        thumbnailDriveUrl: thumbnailFileId
            ? `https://drive.google.com/file/d/${thumbnailFileId}/view`
            : null,
        thumbnailPreviewUrl: thumbnailFileId
            ? `https://drive.google.com/thumbnail?id=${encodeURIComponent(thumbnailFileId)}&sz=w640`
            : null
    };
}

function isTransientDriveError(error) {
    const status = statusOf(error);
    if (status === 408 || status === 429 || status >= 500) return true;
    return /ECONNRESET|ETIMEDOUT|EPIPE|ENOTFOUND|EAI_AGAIN|socket hang up|aborted|timed out|network/i
        .test(String(error?.message || "")) || !status;
}

// Drive create with retry. A stream cannot be replayed, so every attempt builds
// a fresh request. After a failed attempt we ask Drive whether the file did
// land (recover()) so a retry never creates a duplicate.
async function driveCreateWithRetry(d, buildParams, recover) {
    let lastError = null;
    for (let attempt = 1; attempt <= 3; attempt++) {
        const params = buildParams();
        const body = params.media?.body;
        const watchdog = setTimeout(() => {
            try { body?.destroy(new Error("Google Drive upload timed out.")); } catch {}
        }, DRIVE_UPLOAD_TIMEOUT_MS);
        try {
            return (await d.files.create(params)).data;
        } catch (error) {
            lastError = error;
            try { body?.destroy(); } catch {}
            console.warn("DRIVE CREATE ATTEMPT " + attempt + " FAILED:", error.message);
            if (recover) {
                try {
                    const landed = await recover();
                    if (landed?.id) return landed;
                } catch {}
            }
            if (attempt === 3 || !isTransientDriveError(error)) throw error;
            await new Promise(resolve => setTimeout(resolve, 2000 * attempt * attempt));
        } finally {
            clearTimeout(watchdog);
        }
    }
    throw lastError || new Error("Google Drive upload failed.");
}

async function processUploadJob(job) {
    const { uploadId, baseUrl, paths } = job;
    rememberUploadState(uploadId, { status: "converting" });
    const d = await getDrive();

    const videoName = `${path.basename(job.name, path.extname(job.name)) || "ThoVid-video"}.mp4`;

    // Check Drive BEFORE transcoding: a retry can reuse a finished upload.
    let videoMeta = await findExistingUpload(uploadId);
    let folderId = videoMeta?.parents?.[0] || null;
    let storedVideoSize = Number(videoMeta?.size) || 0;
    let dimensions = { width: 0, height: 0 };

    if (!videoMeta) {
        try { dimensions = await probeVideoStreams(paths.video); }
        catch (probeError) { console.warn("Could not read source video dimensions:", probeError.message); }

        paths.converted = await convertVideoToMp4(paths.video,1,dimensions,uploadId);
        if (path.extname(paths.converted).toLowerCase() !== ".mp4") {
            throw new Error("Video conversion did not produce an MP4 file.");
        }
        storedVideoSize = fs.statSync(paths.converted).size;

        rememberUploadState(uploadId, { status: "saving" });
        folderId = await createOrFindVideoFolder(videoName, uploadId);

        const startedAt = Date.now();
        console.log("DRIVE VIDEO UPLOAD START:", { uploadId, bytes: storedVideoSize });
        videoMeta = await driveCreateWithRetry(d, () => ({
            requestBody: {
                name: videoName,
                parents: [folderId],
                description: "ThoVid video",
                appProperties: { thovidUploadId: uploadId }
            },
            media: { mimeType: "video/mp4", body: fs.createReadStream(paths.converted) },
            fields: "id,name,mimeType,size,parents,appProperties"
        }), () => findExistingUpload(uploadId));
        console.log("DRIVE VIDEO UPLOAD COMPLETE:", {
            uploadId, seconds: Math.round((Date.now() - startedAt) / 1000),
            bytes: Number(videoMeta.size) || storedVideoSize
        });
        if (!videoMeta?.id) throw new Error("Google Drive did not return a video file ID.");
    }

    rememberUploadState(uploadId, { status: "saving" });
    // Never publish a Firebase video record until Drive confirms the file is readable.
    await makePublic(videoMeta.id);

    let thumbnailMeta = await findExistingThumbnail(uploadId);
    let thumbnailFileId = thumbnailMeta?.id || null;
    if (!thumbnailFileId && paths.thumbnail && folderId) {
        thumbnailMeta = await driveCreateWithRetry(d, () => ({
            requestBody: {
                name: String(job.thumbnailName || "thumbnail.jpg").slice(0, 240),
                parents: [folderId],
                description: "ThoVid video thumbnail",
                appProperties: { thovidThumbnailFor: uploadId }
            },
            media: { mimeType: job.thumbnailMime || "image/jpeg", body: fs.createReadStream(paths.thumbnail) },
            fields: "id,name,mimeType,size,appProperties"
        }), () => findExistingThumbnail(uploadId));
        thumbnailFileId = thumbnailMeta?.id || null;
        if (!thumbnailFileId) throw new Error("Google Drive did not return a thumbnail file ID.");
    }
    if (thumbnailFileId) await makePublic(thumbnailFileId);

    const result=buildUploadResult({uploadId,baseUrl,videoMeta,videoName,thumbnailFileId,storedVideoSize,dimensions});
    return result;
}

async function runUploadJob(job) {
    const { uploadId, paths } = job;
    let release = null;
    try {
        release = await acquireProcessingSlot(uploadId);
        const result = await processUploadJob(job);
        rememberUploadState(uploadId, { status: "completed", result, error: null });
        console.log("Upload complete:", result.fileId);
    } catch (error) {
        console.error("UPLOAD ERROR:", error.message || error);
        rememberUploadState(uploadId, {
            status: "failed",
            error: error.message || "Upload failed.",
            retryable: error.nonRetryable !== true
        });
    } finally {
        cleanup(paths.video);
        cleanup(paths.converted);
        cleanup(paths.thumbnail);
        if (release) release();
        pumpLiveRenders();
    }
}

const thumbMemory=new Map();
let resizing=0;
function smallImage(input,gif,width,fps=10){
return new Promise((resolve,reject)=>{
if(resizing>=2)return reject(Error("Image worker busy"));
resizing++;
const args=["-v","error","-threads","1","-max_alloc","33554432","-protocol_whitelist","pipe","-f",gif?"gif":"image2pipe","-i","pipe:0","-filter_threads","1","-threads","1","-vf",(gif?"fps="+fps+",":"")+"scale=min(iw\\,"+width+"):min(ih\\,"+width+"):force_original_aspect_ratio=decrease",...(gif?["-t","8","-loop","0","-f","gif"]:["-frames:v","1","-q:v","5","-f","mjpeg"]),"pipe:1"];
const p=spawn(ffmpegPath,args,{stdio:["pipe","pipe","ignore"],timeout:15000});
const data=[];let bytes=0;
p.stdout.on("data",buf=>{bytes+=buf.length;if(bytes>524288)p.kill("SIGKILL");else data.push(buf)});
p.on("error",reject);p.on("close",code=>{resizing--;if(bytes>524288)reject(Error("Image too large"));else if(code||!bytes)reject(Error("Image conversion failed"));else resolve(Buffer.concat(data))});
p.stdin.on("error",()=>{});
if(Buffer.isBuffer(input))p.stdin.end(input);
else{input.on("error",()=>p.kill());p.on("close",()=>input.destroy());input.pipe(p.stdin)}
});
}
app.post("/comment-gif",async(req,res,next)=>{
try{await getBearerUser(req);next()}catch{res.sendStatus(401)}
},express.raw({type:"image/gif",limit:"3mb"}),async(req,res)=>{
try{
if(!Buffer.isBuffer(req.body)||req.body.length<10||req.body.readUInt16LE(6)>1920||req.body.readUInt16LE(8)>1920)return res.sendStatus(400);
let out;
for(const [width,fps] of [[180,10],[112,7],[76,5],[48,4]]){
try{out=await smallImage(req.body,true,width,fps)}
catch(error){if(error.message==="Image too large")continue;throw error}
if(out.length<=150000)break;
}
if(!out||out.length>150000)return res.status(422).json({error:"Could not shrink this GIF. Try a shorter animation."});
res.json({image:"data:image/gif;base64,"+out.toString("base64")});
}catch(error){if(error.message==="Image worker busy")return res.sendStatus(503);res.status(422).json({error:"Could not read this GIF."})}
});

// Only used if a client cannot update the public counter directly.
const viewRequests=new Map();
app.post("/video-view",async(req,res)=>{
res.set("Cache-Control","no-store");
const {id,visitId}=req.body||{};
if(typeof id!=="string"||!/^[-\w]{1,128}$/.test(id)||typeof visitId!=="string"||!/^[-a-f0-9]{36}$/i.test(visitId))return res.sendStatus(400);
try{
const user=req.headers.authorization?await getBearerUser(req).catch(()=>null):null;
if(req.headers.authorization&&!user)return res.sendStatus(401);
const now=Date.now(),actor=user?"u:"+user.uid:"g:"+req.ip+":"+String(req.headers["user-agent"]||"").slice(0,128);
const recent=(viewRequests.get(actor)||[]).filter(at=>at>now-60000);
if(recent.length>=45)return res.status(429).json({error:"Too many views."});
recent.push(now);viewRequests.set(actor,recent);
const db=firebaseAdmin.database(),video=db.ref("videos/"+id),v=(await video.get()).val();
if(!v||v.private||v.visibility==="private"||v.terminated||v.banned||v.scheduledAt>now||!(v.driveFileId||v.videoUrl))return res.sendStatus(404);
if(v.premiumOnly&&(!user||user.uid!==v.ownerId&&!await requireActivePremium(user.uid)))return res.sendStatus(403);
const viewer=crypto.createHash("sha256").update(id+":"+actor).digest("hex").slice(0,32);
const receipt=db.ref("videoViewReceipts/"+id+"/"+viewer);
const claim=await receipt.transaction(old=>{
if(old?.visitId===visitId||old?.at>now-1500)return;
return {visitId,at:now};
});
if(!claim.committed)return res.json({success:true,counted:claim.snapshot.val()?.visitId===visitId,views:Number((await video.child("views").get()).val())||0});
const result=await video.child("views").transaction(n=>(Number(n)||0)+1);
if(!result.committed)return res.sendStatus(503);
res.json({success:true,counted:true,views:result.snapshot.val()});
}catch{return res.sendStatus(503)}
});
setInterval(()=>{for(const [actor,events] of viewRequests)if(events.at(-1)<Date.now()-60000)viewRequests.delete(actor)},60000).unref();

// Mirror small card fields only when the corresponding RTDB feed is enabled.
function videoCardSummary(v){
if(!v||v.terminated||v.private||v.visibility==="private"||v.visibility==="unlisted"||v.banned||(!v.premiere&&v.scheduledAt>Date.now()))return null;
const fields="title channelId channelName ownerId uploaded publishedAt thumbnail thumbnailFileId serverBase videoType likes dislikes views madeForKids premiumOnly liveStream endedAt collaboratorChannelIds tags videoWidth videoHeight durationSeconds duration premiere scheduledAt isShort".split(" ");
const card={};
for(const k of fields)if(v[k]!=null)card[k]=v[k];
// Keep an explicit Video choice. Never promote a known long or non-portrait upload.
const seconds=Number(v.durationSeconds??v.duration);
const width=Number(v.videoWidth),height=Number(v.videoHeight);
if(v.isShort===false||seconds>60||seconds<=0||(width>0&&height>0&&height<=width)){
    card.isShort=false;
}else if(width>0&&height>width&&seconds>0&&seconds<=60){
    card.isShort=true;
}
card.description=String(v.description||"").slice(0,320);
card.contentWarning=!!(v.contentWarning||v.moderationMessage||v.moderation?.message)?"warning":"";
card.hasMedia=!!(v.driveFileId||v.videoUrl);
return card.hasMedia?card:null;
}
async function startCardMirror(){
if(!firebaseAdminReady)return;
const db=firebaseAdmin.database();
if((await db.ref("videoSummaryConfig/enabled").get()).val()!==true)return;
const target=db.ref("videoSummaries");
let last={},pending,busy=false;
async function flush(){
if(busy)return;
busy=true;
try{
while(pending){
const videos=pending;pending=null;
const next={},diff={};
for(const [id,v] of Object.entries(videos)){
const card=videoCardSummary(v);if(!card)continue;
next[id]=JSON.stringify(card);
if(last[id]!==next[id])diff[id]=card;
}
for(const id of Object.keys(last))if(!next[id])diff[id]=null;
if(Object.keys(diff).length)await target.update(diff);
last=next;
await db.ref("videoSummaryConfig/refreshed").set(Date.now());
}
}catch(e){console.error("Card update",e.message)}finally{busy=false}
}
last=(await target.get()).val()||{};
db.ref("videos").on("value",snap=>{pending=snap.val()||{};void flush()},e=>console.warn("Card listener",e.message));
}
startCardMirror().catch(e=>console.warn("Card feed unavailable",e.message));
const partSessions=new Map();
const partSize=4*1024*1024;
setInterval(()=>{
for(const [id,s] of partSessions)if(!s.busy&&Date.now()-s.time>1800000){cleanup(s.path);partSessions.delete(id)}
},60000).unref();
app.get("/upload/offset",async(req,res)=>{
 try{
 const user=await getBearerUser(req),s=partSessions.get(req.query.id)
 res.set("Cache-Control","no-store").json({offset:s?.uid===user.uid&&s.size===Number(req.query.size)?s.offset:0})
 }catch{res.sendStatus(401)}
})
app.post("/studio-tools",async(req,res)=>{
 const fail=(error,status=400)=>res.status(status).json({error})
 try{
 const u=await getBearerUser(req).catch(()=>null)
 if(!u)return fail("Sign in again.",401)
 const {op,id,message,source,time,seconds,title}=req.body||{},now=Date.now()
 const db=firebaseAdmin.database(),read=async path=>(await db.ref(path).get()).val()
 const ok=(data={})=>res.json({success:true,...data})
 const valid=typeof id==="string"&&/^[\w-]{1,128}$/.test(id)
 if(op==="appeal"){
 const note=String(message||"").trim().slice(0,1200)
 if(!note)return fail("Describe the decision you want reviewed.")
 const r=await db.ref("reviewRequests/"+u.uid).transaction(old=>old?.pending?undefined:{pending:true,note,created:now})
 if(!r.committed)return fail("Your appeal is already waiting for review.")
 return ok()
 }
 if(op==="review"||op==="resolve"||op==="recordUnban"){
 if(!await isAuthorizedMediaDeleter(u))return fail("Moderator access required.",403)
 if(op==="review"){
 const [pending,events]=await Promise.all([db.ref("reviewRequests").orderByChild("pending").equalTo(true).limitToFirst(50).get(),db.ref("moderationEvents").limitToLast(50).get()])
 return ok({pending:pending.val(),events:events.val()})
 }
 if(!valid)return fail("Invalid target.")
 const updates={},action=op==="resolve"?"Appeal answered":"Unban reported"
 if(op==="resolve"){
 const reply=String(message||"").trim().slice(0,800)
 if(!reply||!(await read("reviewRequests/"+id))?.pending)return fail("Enter a response to an open appeal.")
 updates["reviewRequests/"+id+"/pending"]=false
 updates["users/"+id+"/notifications/"+db.ref().push().key]={type:"moderation",title:"Appeal response",message:reply,createdAt:now,read:false}
 }
 updates["moderationEvents/"+db.ref().push().key]={action,target:id,actor:u.uid,now}
 await db.ref().update(updates)
 return ok()
 }
 if(!valid)return fail("Invalid ID.")
 if(op==="watch"){
 if(!["Home","Channel","Search","Shared link","Suggested","Other"].includes(source)||!Number.isInteger(seconds)||seconds<1||seconds>60)return fail("Invalid sample.")
 const video=await read("videos/"+id)
 if(!video||video.banned||video.private||!video.channelId||!/^[-\w]+$/.test(video.channelId))return fail("Video unavailable.")
 const cid=video.channelId,day=Math.floor(now/86400000)
 const viewer=db.ref("studioVisits/"+cid+"/"+u.uid)
 const result=await viewer.transaction(old=>old?.last===day?undefined:{first:old?.first??day,last:day,returning:!!old})
 const inc=firebaseAdmin.database.ServerValue.increment
 const root="studioTotals/"+cid+"/",patch={[root+"watched/"+id]:inc(seconds)}
 if(result.committed&&result.snapshot.val().first<day){
 const unique=await db.ref("studioReturns/"+cid+"/"+u.uid).transaction(old=>old?undefined:true)
 if(unique.committed)patch[root+"returning"]=inc(1)
 }
 if(req.body.start===true){
 patch[root+"sources/"+source]=inc(1)
 patch[root+"plays/"+id]=inc(1)
 }
 await db.ref().update(patch)
 return ok()
 }
 const c=await read("channels/"+id)
 if(!c||c.ownerId!==u.uid)return fail("Choose your own channel.",403)
 if(op==="duplicate"){
 const sig=req.body.signature
 if(!/^[a-f0-9]{64}$/.test(sig))return fail("Invalid file signature.")
 const matches=await db.ref("videos").orderByChild("fileSignature").equalTo(sig).limitToFirst(32).get()
 return ok({duplicate:Object.values(matches.val()||{}).some(v=>v.ownerId===u.uid&&!v.terminated&&v.driveFileId)})
 }
 if(op==="stats")return ok({stats:await read("studioTotals/"+id)})
 if(op==="schedule"){
 if(c.terminated||c.banned)return fail("Channel unavailable.")
 const name=String(title||"").trim().slice(0,100)
 if(time!==null&&(!name||!Number.isSafeInteger(time)||time<=now||time>now+31536000000))return fail("Enter a stream title and future date.")
 await db.ref("siteContent/upcomingStreams/"+id).set(time===null?null:{name,time,channel:String(c.name||"Channel")})
 return ok()
 }
 return fail("Unknown action.")
 }catch(e){console.warn("Studio tools",e.message);res.status(503).json({error:"Service unavailable. Try again."})}
})

app.post("/upload/part",async(req,res,next)=>{
try{req.partUser=(await getBearerUser(req)).uid;next()}catch{res.sendStatus(401)}
},express.raw({type:"application/octet-stream",limit:partSize}),async(req,res)=>{
const id=req.query.id,offset=Number(req.query.offset),size=Number(req.query.size);
if(typeof id!=="string"||!/^[-\w]{8,100}$/.test(id)||!Number.isSafeInteger(size)||size>MAX_UPLOAD_BYTES||size<1||!Number.isSafeInteger(offset)||offset<0||!Buffer.isBuffer(req.body)||req.body.length!==Math.min(partSize,size-offset)||!req.body.length)return res.sendStatus(400);
let s=partSessions.get(id);
if(!s){
if(offset!==0||partSessions.size>=4||[...partSessions.values()].some(x=>x.uid===req.partUser&&x.busy))return res.sendStatus(409);
s={uid:req.partUser,path:path.join(UPLOAD_DIR,crypto.randomUUID()+".part"),offset:0,size,time:Date.now()};
partSessions.set(id,s);
}
if(s.busy||s.uid!==req.partUser||s.size!==size||offset>s.offset)return res.sendStatus(409);
s.busy=true;
try{
if(offset===s.offset){
await fs.promises.appendFile(s.path,req.body);
s.offset+=req.body.length;
}
s.time=Date.now();
res.json({offset:s.offset});
}catch{partSessions.delete(id);cleanup(s.path);res.sendStatus(507)}finally{s.busy=false}
});
async function attachParts(req,res,next){
if(!req.query.parts)return next();
const s=partSessions.get(req.thovidUploadId);
try{
if(s&&!s.busy&&s.offset===s.size&&!req.files?.video){
const user=await getBearerUser(req);
if(user.uid===s.uid&&partSessions.get(req.thovidUploadId)===s){
partSessions.delete(req.thovidUploadId);
req.files.video=[{path:s.path,size:s.size,originalname:"video"}];
return next();
}
}
}catch{}
req.finishReceive?.();
cleanup(req.files?.thumbnail?.[0]?.path);
cleanup(req.files?.video?.[0]?.path);
rememberUploadState(req.thovidUploadId,{status:"failed",retryable:true,error:"Upload session expired"});
res.sendStatus(409);
}
async function verifyAdClip(video){
if(video.premiumOnly||video.private||video.visibility==="private"||!validFileId(video.driveFileId))throw new Error("Choose a public video.");
const drive=await getDrive();
const info=await drive.files.get({fileId:video.driveFileId,fields:"videoMediaMetadata(durationMillis)"});
const duration=Number(info.data.videoMediaMetadata?.durationMillis);
if(!(duration>0&&duration<=60000))throw Object.assign(new Error("Choose a video up to 60 seconds long. New videos must finish Drive processing first."),{httpStatus:400});
}
// Record the token's original authentication time, never a page refresh.
// Transactions keep retries on different replicas idempotent.
app.post("/account/logins",async(req,res)=>{
res.set("Cache-Control","private, no-store");
let user;
try{user=await getBearerUser(req)}catch{return res.sendStatus(401)}
try{
const path=firebaseAdmin.database().ref("accountLogins/"+user.uid);
const time=Number(user.auth_time)*1000;
const device=String(req.body?.device||"");
if(device&&Number.isFinite(time)&&Math.abs(Date.now()-time)<300000){
const agent=String(req.headers["user-agent"]||"");
const browser=/Edg/.test(agent)?"Edge":/Firefox/.test(agent)?"Firefox":/Chrome/.test(agent)?"Chrome":/Safari/.test(agent)?"Safari":"Browser";
const os=/Android/.test(agent)?"Android":/iPhone|iPad/.test(agent)?"iOS":/Windows/.test(agent)?"Windows":/CrOS/.test(agent)?"ChromeOS":/Mac/.test(agent)?"macOS":/Linux/.test(agent)?"Linux":"Other";
await path.transaction(items=>{
const entries=Object.values(items||{}).filter(e=>e&&e.time!==time);
return [{time,device:browser+" · "+os},...entries].sort((a,b)=>b.time-a.time).slice(0,20);
});
}
const entries=Object.values((await path.get()).val()||{}).filter(Boolean);
res.json({success:true,entries});
}catch{res.status(503).json({error:"Sign-in history unavailable."})}
});
async function acceptSocialPost(uid,chat=false){
const now=Date.now();
const result=await firebaseAdmin.database().ref("postLimits/"+uid+"/"+(chat?"chat":"comments")).transaction(value=>{
const times=Object.values(value||{}).filter(t=>t>now-60000);
if(times.length>=(chat?20:6)||now-times.at(-1)<(chat?1000:3000))return;
return [...times,now];
});
return result.committed;
}

app.post("/social/action",async(req,res)=>{
try{
const user=await getBearerUser(req),db=firebaseAdmin.database();
const {action,id,key,value}=req.body;
const valid=x=>typeof x==="string"&&/^[a-zA-Z0-9_-]{1,128}$/.test(x);
if(!valid(id)||!valid(key))return res.sendStatus(400);
const read=async p=>(await db.ref(p).get()).val();
if(action==="chatAccess"){
const live=await read("liveStreams/"+id);
if(!live||live.status==="ended")return res.sendStatus(404);
return res.json({success:true,owner:live.ownerId===user.uid,moderator:await read("streamModerators/"+id+"/"+user.uid)===true});
}
if(action==="heart"){
const v=await read("videos/"+id);
if(!v||v.ownerId!==user.uid)return res.sendStatus(403);
const r=db.ref("videoComments/"+id+"/"+key);
await r.transaction(c=>c?{...c,creatorHeart:value===true}:c);
}else if(action==="vote"){
const p="communityPosts/"+id+"/"+key;
const opts=await read(p+"/choices");
if(!Array.isArray(opts)||!Number.isInteger(value)||!opts[value])return res.sendStatus(400);
await db.ref(p+"/votes/"+user.uid).set(value);
}else if(action==="chatRole"||action==="removeChat"){
const room=liveRooms.get(id)||await read("liveStreams/"+id);
if(!room||room.status==="ended")return res.sendStatus(404);
const owner=room.ownerId===user.uid;
if(action==="chatRole"){
if(!owner||key===room.ownerId)return res.sendStatus(403);
await db.ref("streamModerators/"+id+"/"+key).set(value===true?true:null);
}else{
if(!owner&&await read("streamModerators/"+id+"/"+user.uid)!==true)return res.sendStatus(403);
if(!owner&&await read("liveChats/"+id+"/"+key+"/uid")===room.ownerId)return res.sendStatus(403);
await db.ref("liveChats/"+id+"/"+key).remove();
}
}else return res.sendStatus(400);
res.json({success:true});
}catch{res.status(403).json({error:"Sign in or check your permissions."})}
});

app.post(
    "/upload",
    beginUploadReceive,
    upload.fields([
        { name: "video", maxCount: 1 },
        { name: "thumbnail", maxCount: 1 }
    ]),
    attachParts,
    (req, res) => {
        const uploadId = req.thovidUploadId;
        const videoFile = req.files?.video?.[0];
        const thumbnailFile = req.files?.thumbnail?.[0];
        res.set("Cache-Control", "no-store");

        if (!videoFile) {
            req.finishReceive?.();
            cleanup(thumbnailFile?.path);
            rememberUploadState(uploadId, { status: "failed", error: "No video file was uploaded.", retryable: false });
            return res.status(400).json({ success: false, retryable: false, error: "No video file was uploaded." });
        }

        const job = {
            uploadId,
            baseUrl: requestBaseUrl(req),
            name: String(req.body?.name || videoFile.originalname || "ThoVid-video").slice(0, 240),
            thumbnailName: String(req.body?.thumbnailName || thumbnailFile?.originalname || "thumbnail.jpg"),
            thumbnailMime: thumbnailFile?.mimetype || "image/jpeg",
            paths: {
                video: videoFile.path,
                converted: null,
                thumbnail: thumbnailFile?.path || null
            }
        };

        console.log("UPLOAD RECEIVED:", {
            uploadId,
            receiveSeconds: Math.round((Date.now() - (uploadJobStates.get(uploadId)?.receivingStartedAt || Date.now())) / 1000),
            videoBytes: Number(videoFile.size) || 0,
            thumbnailBytes: Number(thumbnailFile?.size) || 0
        });

        req.finishReceive?.();
        rememberUploadState(uploadId, { status: "queued", queuedAt: Date.now(), videoBytes: Number(videoFile.size) || 0 });
        // Starts synchronously up to its first await, so the queue position below is accurate.
        void runUploadJob(job);
        res.status(202).json({
            success: true,
            accepted: true,
            pending: true,
            uploadId,
            state: "queued",
            position: uploadQueuePosition(uploadId),
            retryAfterSeconds: 3
        });
    }
);

// Drop upload bookkeeping that can no longer matter.
setInterval(() => {
    const now = Date.now();
    for (const [id, state] of uploadJobStates) {
        if (PENDING_UPLOAD_STATES.has(state.status) && now - (state.updatedAt || 0) > 6 * 60 * 60 * 1000) {
            rememberUploadState(id, { status: "failed", error: "Upload timed out on the server.", retryable: true });
        }
    }
    for (const [id, check] of driveRecoveryChecks) {
        if (now - check.at > 60 * 1000) driveRecoveryChecks.delete(id);
    }
}, 5 * 60 * 1000).unref();

// Security: never allow anyone to delete an arbitrary Google Drive file ID.
async function isAuthorizedMediaDeleter(user) {
    if (!user || !firebaseAdminReady) return false;
    if (String(user.email || "").toLowerCase() === "thomaxthan4@gmail.com") return true;
    const snap = await firebaseAdmin.database().ref("moderators/" + user.uid).get();
    return snap.exists() && snap.val() === true;
}

async function verifyOwnedVideoFile(req, fileId, requestedVideoId = "") {
    const user = await getBearerUser(req);
    const key = String(requestedVideoId || "").trim();
    if (key && /[.#$\[\]\/]/.test(key)) throw Object.assign(Error("Invalid video key."),{httpStatus:400});
    const snap = await firebaseAdmin.database().ref(key?"videos/"+key:"videos").get();
    let entry = null;
    if (key) {
        const keyedVideo = snap.val();
        if (keyedVideo && String(keyedVideo.driveFileId || "") === fileId) entry = [key, keyedVideo];
    }
    if (!key) {
        entry = Object.entries(snap.val() || {}).find(([, v]) => v && String(v.driveFileId || "") === fileId) || null;
    }
    if (!entry) {
        const error = new Error("Video record not found for the supplied Firebase key and Drive file ID.");
        error.httpStatus = 404;
        throw error;
    }
    const isOwner = entry[1].ownerId === user.uid;
    const isModerator = !isOwner && await isAuthorizedMediaDeleter(user);
    if (!isOwner && !isModerator) {
        const error = new Error("You do not have permission to delete this video.");
        error.httpStatus = 403;
        throw error;
    }
    return { user, video: entry[1], videoId: entry[0], isModerator };
}

function hostedByThisServer(video, req) {
    try {
        const address = new URL(String(video?.serverBase || ""));
        return address.protocol === "https:" &&
            address.hostname.toLowerCase() === String(req.get("host") || "").split(":")[0].toLowerCase();
    } catch { return false; }
}

// Drive also returns 404 for inaccessible files. Only a successful DELETE
// recorded by the Admin SDK permits a later server to skip that file.
function deletionReceipt(fileId) {
    if (!validFileId(fileId)) throw Error("Invalid Drive asset ID.");
    return firebaseAdmin.database().ref("driveDeletionReceipts/"+fileId);
}
async function deleteVerified(d, fileId, accepts) {
    const receipt = deletionReceipt(fileId);
    if ((await receipt.get()).val() === true) return;
    try {
        const meta = (await d.files.get({fileId,fields:"id,parents,mimeType,appProperties,ownedByMe"})).data;
        if (!meta.ownedByMe || !accepts(meta)) throw Error("Drive asset ownership could not be verified.");
        await d.files.delete({fileId});
        await receipt.set(true);
    } catch (error) {
        if ((await receipt.get()).val() === true) return;
        if ([403,404].includes(statusOf(error))) throw Error("This server cannot access the Drive file. Try another server.");
        throw error;
    }
}
async function deleteDriveAssetsForVideo(video) {
    const fileId = String(video?.driveFileId || "").trim();
    const receipt = deletionReceipt(fileId);
    const result = {success:true,videoDeleted:true,thumbnailDeleted:true,fileId};
    if ((await receipt.get()).val() === true) return result;
    const d = await getDrive();
    const meta = (await d.files.get({fileId,fields:"id,parents,appProperties,mimeType,ownedByMe"})).data;
    const uploadId = meta.appProperties?.thovidUploadId;
    if (!meta.ownedByMe || !meta.mimeType?.startsWith("video/") || !uploadId) {
        throw Error("This server cannot verify the ThoVid upload.");
    }
    const thumbnails = new Set();
    if (video.thumbnailFileId) thumbnails.add(video.thumbnailFileId);
    for (const match of await findByAppProperty("thovidThumbnailFor",uploadId)) thumbnails.add(match.id);
    for (const id of thumbnails) {
        await deleteVerified(d,id,m=>m.appProperties?.thovidThumbnailFor===uploadId);
    }
    const low = meta.appProperties.thovid240pId;
    if (low && low !== fileId) await deleteVerified(d,low,m=>m.mimeType?.startsWith("video/"));
    const folderId = meta.parents?.[0];
    let dedicated=false;
    if (folderId) {
        const folder=(await d.files.get({fileId:folderId,fields:"mimeType,appProperties,ownedByMe"})).data;
        dedicated=folder.ownedByMe && folder.mimeType==="application/vnd.google-apps.folder" &&
            folder.appProperties?.thovidUploadId===uploadId;
    }
    await deleteVerified(d,fileId,m=>m.appProperties?.thovidUploadId===uploadId);
    if (dedicated) {
        const rest=await d.files.list({q:"'"+folderId+"' in parents",fields:"files(id)",pageSize:1});
        if (!rest.data.files?.length) {
            await deleteVerified(d,folderId,m=>m.appProperties?.thovidUploadId===uploadId);
            result.folderDeleted=true;
        }
    }
    return result;
}

app.delete(["/delete/:fileId","/v2/delete/:fileId"], async (req, res) => {
    try {
        const fileId = String(req.params.fileId || "").trim();
        if (!validFileId(fileId)) {
            return res.status(400).json({ success: false, error: "Invalid Google Drive video file ID." });
        }

        const { video, videoId, isModerator } = await verifyOwnedVideoFile(req, fileId, req.query.videoId);
        const result = await deleteDriveAssetsForVideo(video);
        if (req.path.startsWith("/v2/")) {
            const db=firebaseAdmin.database();
            const current=(await db.ref("videos/"+videoId).get()).val();
            if (current && current.driveFileId!==fileId) return res.status(409).json({success:false,error:"Video changed. Refresh and retry."});
            await db.ref().update({["videos/"+videoId]:null,["videoComments/"+videoId]:null});
            result.recordDeleted=true;
        }

        res.set("Cache-Control", "no-store").json({
            ...result,
            videoId,
            deletedByModerator: !!isModerator
        });
    } catch (error) {
        console.error("DRIVE DELETE ERROR:", error.message);
        res.status(error.httpStatus || (error.message === "Sign in is required." ? 401 : 500)).json({
            success: false,
            error: error.message || "Could not delete Google Drive files."
        });
    }
});

app.get(
    ["/thumbnail/:fileId", "/thumbnail/:fileId/"],
    async (req, res) => {
        let upstream = null;

        try {
            const fileId = String(req.params.fileId || "").trim();

            if (!validFileId(fileId)) {
                return res.status(400).send("Invalid thumbnail file ID.");
            }

            const width=[240,480,800].includes(Number(req.query.w))?Number(req.query.w):0;
const cacheKey=fileId+"-"+width;
const tag='"thumb-'+cacheKey+'"';
res.set("ETag",tag);
if(req.headers["if-none-match"]===tag)return res.set("Cache-Control","public, max-age=2592000, immutable").status(304).end();
if(width&&thumbMemory.has(cacheKey))return res.set("Cache-Control","public, max-age=2592000, immutable").type("image/jpeg").send(thumbMemory.get(cacheKey));
const d = await getDrive();

            const meta = await d.files.get({
                fileId,
                fields: "id,mimeType"
            });

            const mimeType = String(meta.data.mimeType || "");
            if (!mimeType.startsWith("image/")) {
                return res.status(415).type("text/plain").send("The selected Drive file is not an image.");
            }

            const result = await d.files.get(
                { fileId, alt: "media" },
                { responseType: "stream" }
            );
            upstream = result.data;
            if (req.aborted || res.destroyed) {
                upstream.destroy();
                return;
            }
            res.set("Cache-Control", "public, max-age=2592000, stale-while-revalidate=604800, immutable");
            if(width&&resizing<2&&/^image\/(jpeg|png|webp)$/i.test(mimeType)){
const compressed=await smallImage(upstream,false,width);
if(thumbMemory.size>=60)thumbMemory.delete(thumbMemory.keys().next().value);
thumbMemory.set(cacheKey,compressed);
return res.type("image/jpeg").send(compressed);
}
res.type(mimeType);
            return await pipelineAsync(upstream, res);
        } catch (error) {
            if (upstream && !upstream.destroyed) {
                upstream.destroy();
            }

            if (req.aborted || res.destroyed) return;

            console.warn("THUMBNAIL UNAVAILABLE; returning fallback image:", error.message);

            if (!res.headersSent) {
                if (statusOf(error) === 404) {
                    res.status(404).type("image/svg+xml").set("Cache-Control", "no-store").send(
                        '<svg xmlns="http://www.w3.org/2000/svg" width="640" height="360" viewBox="0 0 640 360"><rect width="640" height="360" fill="#dedede"/><text x="320" y="185" text-anchor="middle" font-family="Arial,sans-serif" font-size="28" fill="#555">Thumbnail unavailable</text></svg>'
                    );
                } else {
                    res.status(502).send("Could not load thumbnail.");
                }
            } else {
                res.destroy();
            }
        }
    }
);

// Stream only the byte ranges requested by the browser.
// Google Drive supports Range on files.get(alt=media), so large videos are not
// downloaded in full by Render before playback. Render forwards each requested
// chunk and the browser can seek without fetching the entire file.
const driveMetadataCache = new Map();
const DRIVE_METADATA_TTL_MS = 5 * 60 * 1000;
const MAX_METADATA_CACHE_ENTRIES = 200;

// Drive occasionally answers 429/5xx or resets a connection, especially while the
// server is also downloading live-recording chunks. Retry those briefly instead of
// failing the viewer's playback.
function isDriveRateLimit(error) {
    return /rate limit|quota|too many requests|userRateLimitExceeded/i.test(String(error?.message || ""));
}
async function withDriveRetry(task, attempts = 3) {
    let lastError;
    for (let attempt = 1; attempt <= attempts; attempt++) {
        try {
            return await task();
        } catch (error) {
            lastError = error;
            const status = statusOf(error);
            const transient = status === 429 || status >= 500 || !status ||
                (status === 403 && isDriveRateLimit(error));
            if (!transient || attempt === attempts) throw error;
            await new Promise(resolve => setTimeout(resolve, 400 * attempt * attempt));
        }
    }
    throw lastError;
}

async function getCachedDriveMetadata(d, fileId) {
    const now = Date.now();
    const cached = driveMetadataCache.get(fileId);
    if (cached && cached.expiresAt > now) return cached.data;

    const result = await withDriveRetry(() => d.files.get({
        fileId,
        fields: "id,name,mimeType,size,modifiedTime,capabilities(canDownload)"
    }));

    const data = result.data;
    const size = Number(data.size || 0);
    if (!Number.isSafeInteger(size) || size <= 0) {
        const error = new Error("Video size is unavailable.");
        error.httpStatus = 404;
        throw error;
    }
    if (data.capabilities?.canDownload === false) {
        const error = new Error("Google Drive does not allow this video to be downloaded.");
        error.httpStatus = 403;
        throw error;
    }

    if (driveMetadataCache.size >= MAX_METADATA_CACHE_ENTRIES) {
        const oldestKey = driveMetadataCache.keys().next().value;
        if (oldestKey) driveMetadataCache.delete(oldestKey);
    }
    driveMetadataCache.set(fileId, {
        data: { size, modified: data.modifiedTime||"", mimeType: data.mimeType || "application/octet-stream", name: data.name || "" },
        expiresAt: now + DRIVE_METADATA_TTL_MS
    });
    return driveMetadataCache.get(fileId).data;
}

function parseSingleByteRange(header, size) {
    if (!header) return null;
    const value = String(header).trim();
    const match = /^bytes=(\d*)-(\d*)$/i.exec(value);
    if (!match || value.includes(",")) return { invalid: true };

    let start;
    let end;
    if (!match[1]) {
        const suffixLength = Number(match[2]);
        if (!Number.isSafeInteger(suffixLength) || suffixLength <= 0) return { invalid: true };
        start = Math.max(0, size - suffixLength);
        end = size - 1;
    } else {
        start = Number(match[1]);
        end = match[2] ? Number(match[2]) : size - 1;
    }

    if (!Number.isSafeInteger(start) || !Number.isSafeInteger(end) ||
        start < 0 || start >= size || end < start) {
        return { invalid: true };
    }
    return { start, end: Math.min(end, size - 1) };
}


function premiumTicketSecret() {
    return String(process.env.STREAM_TICKET_SECRET || "");
}

function signPremiumStreamTicket(payload) {
    const secret = premiumTicketSecret();
    if (!secret || secret.length < 32) {
        const error = new Error("STREAM_TICKET_SECRET must be configured in Render with at least 32 characters.");
        error.httpStatus = 503;
        throw error;
    }
    const encoded = Buffer.from(JSON.stringify(payload)).toString("base64url");
    const signature = crypto.createHmac("sha256", secret).update(encoded).digest("base64url");
    return encoded + "." + signature;
}

function verifyPremiumStreamTicket(ticket, expectedFileId) {
    try {
        const secret = premiumTicketSecret();
        if (!secret || secret.length < 32) return null;
        const parts = String(ticket || "").split(".");
        if (parts.length !== 2) return null;
        const expected = crypto.createHmac("sha256", secret).update(parts[0]).digest("base64url");
        const a = Buffer.from(parts[1]);
        const b = Buffer.from(expected);
        if (a.length !== b.length || !crypto.timingSafeEqual(a, b)) return null;
        const payload = JSON.parse(Buffer.from(parts[0], "base64url").toString("utf8"));
        if (payload.fileId !== expectedFileId || !payload.uid || Number(payload.exp || 0) <= Date.now()) return null;
        return payload;
    } catch {
        return null;
    }
}

const premiumVideoLookupCache = new Map();
const premiumVideoLookupInflight = new Map();
// Looks one video up by its Drive ID. The old code downloaded the ENTIRE
// /videos tree from Firebase every 30 seconds per file. This uses an indexed
// query (add ".indexOn": ["driveFileId"] under "videos" in your Firebase rules),
// caches the answer, and shares one lookup between parallel range requests.
async function findVideoRecordByDriveId(fileId) {
    if (!firebaseAdminReady) {
        const error = new Error("Firebase Admin is required to verify video access.");
        error.httpStatus = 503;
        throw error;
    }
    const key = String(fileId);
    const cached = premiumVideoLookupCache.get(key);
    if (cached && cached.expiresAt > Date.now()) return cached.video;
    if (premiumVideoLookupInflight.has(key)) return premiumVideoLookupInflight.get(key);

    const lookup = (async () => {
        let found = null;
        try {
            const snap = await firebaseAdmin.database().ref("videos")
                .orderByChild("driveFileId").equalTo(key).limitToFirst(1).get();
            snap.forEach(child => {
                const video = child.val();
                if (video && String(video.driveFileId || "") === key) {
                    found = { key: child.key, ...video };
                    return true;
                }
                return false;
            });
        } catch (queryError) {
            // The indexed query was refused (for example by database rules). Fall back to
            // the original full read so playback never breaks because of an optimisation.
            console.warn("INDEXED VIDEO LOOKUP FAILED; using full read:", queryError.message);
            const all = (await firebaseAdmin.database().ref("videos").get()).val() || {};
            for (const [videoKey, video] of Object.entries(all)) {
                if (video && String(video.driveFileId || "") === key) {
                    found = { key: videoKey, ...video };
                    break;
                }
            }
        }
        if (premiumVideoLookupCache.size >= 2000) {
            premiumVideoLookupCache.delete(premiumVideoLookupCache.keys().next().value);
        }
        premiumVideoLookupCache.set(key, { video: found, expiresAt: Date.now() + (found ? 180000 : 60000) });
        return found;
    })().finally(() => premiumVideoLookupInflight.delete(key));

    premiumVideoLookupInflight.set(key, lookup);
    return lookup;
}

app.post("/premium/stream-ticket", async (req, res) => {
    try {
        const user = await getBearerUser(req);
        const fileId = String(req.body?.fileId || "").trim();
        if (!validFileId(fileId)) {
            return res.status(400).json({ success: false, error: "Invalid video file ID." });
        }
        const video = await findVideoRecordByDriveId(fileId);
        if (!video || video.premiumOnly !== true) {
            return res.status(404).json({ success: false, error: "Premium video record not found." });
        }

        const isOwner = String(video.ownerId || "") === user.uid;
        const entitlement = isOwner ? null :
            (await firebaseAdmin.database().ref("premiumEntitlements/" + user.uid).get()).val();
        const active = !!entitlement &&
            entitlement.active === true &&
            Number(entitlement.expiresAt || 0) > Date.now();

        if (!isOwner && !active) {
            return res.status(403).json({ success: false, error: "An active Premium membership is required to watch this video." });
        }

        const ticket = signPremiumStreamTicket({
            uid: user.uid,
            fileId,
            exp: Date.now() + 5 * 60 * 1000
        });
        return res.set("Cache-Control", "no-store").json({ success: true, ticket, expiresInSeconds: 300 });
    } catch (error) {
        console.error("PREMIUM STREAM TICKET ERROR:", error.message);
        return res.status(error.httpStatus || (error.message === "Sign in is required." ? 401 : 500))
            .json({ success: false, error: error.message || "Could not authorize Premium playback." });
    }
});

// One on-demand encoder per process. No temporary files or Drive writes.
let lowStreamBusy = false;
async function streamLow(req, res, drive, fileId) {
    res.set({"Cache-Control":"private, no-store","Accept-Ranges":"none","Content-Type":"video/mp4"});
    if (req.method === "HEAD") return res.end();
    if (lowStreamBusy || encodeBusy || activeLiveRenders || !ffmpegPath) return res.status(503).end();
    if (req.aborted || res.destroyed) return;
    lowStreamBusy = true;
    const controller = new AbortController();
    let source, child, timeout;
    const stop = () => {
        controller.abort();
        source?.destroy();
        if (child && child.exitCode === null && !child.killed) child.kill("SIGKILL");
    };
    const fail = () => {
        stop();
        if (!res.destroyed && !res.writableEnded) {
            if (res.headersSent) res.destroy();
            else res.status(502).end();
        }
    };
    res.once("close", stop);
    try {
        timeout = setTimeout(fail, 15000);
        source = (await drive.files.get({fileId,alt:"media"},{responseType:"stream",signal:controller.signal})).data;
        if (controller.signal.aborted) return;
        source.once("error", fail);
        child = spawn(ffmpegPath, [
            "-hide_banner","-loglevel","error","-nostdin","-threads","1","-filter_threads","1",
            "-protocol_whitelist","pipe","-f","mov","-i","pipe:0","-map","0:v:0","-map","0:a:0?","-sn","-dn",
            "-vf","fps=24,scale=426:240:force_original_aspect_ratio=decrease:force_divisible_by=2",
            "-c:v","libx264","-threads","1","-preset","ultrafast","-tune","zerolatency","-pix_fmt","yuv420p",
            "-b:v","300k","-maxrate","400k","-bufsize","600k","-g","48","-c:a","aac","-b:a","64k","-ac","2",
            "-movflags","+frag_keyframe+empty_moov+default_base_moof","-f","mp4","pipe:1"
        ], {stdio:["pipe","pipe","ignore"]});
        await new Promise(resolve => {
            child.once("error",fail);
            child.once("close",code=>{
                if (code !== 0 || !res.headersSent) fail();
                else if (!res.destroyed) res.end();
                resolve();
            });
            child.stdin.on("error",fail);
            child.stdout.on("error",fail);
            child.stdout.once("data",()=>clearTimeout(timeout));
            child.stdout.pipe(res,{end:false});
            source.pipe(child.stdin);
        });
    } catch (error) {
        fail();
    } finally {
        clearTimeout(timeout);
        res.off("close",stop);
        stop();
        lowStreamBusy = false;
    }
}

async function handleDriveStream(req, res, headOnly = false, low = false) {
    let upstream = null;
    try {
        const fileId = String(req.params.fileId || "").trim();
        if (!validFileId(fileId)) {
            return res.status(400).send("Invalid Google Drive file ID.");
        }

        const videoRecord = await findVideoRecordByDriveId(fileId);
        if(videoRecord?.premiere&&Number(videoRecord.scheduledAt)>Date.now())return res.set("Cache-Control","no-store").status(403).send("This premiere has not started.");
        if (videoRecord?.premiumOnly === true) {
            const ticket = verifyPremiumStreamTicket(req.query.ticket, fileId);
            if (!ticket) {
                return res.status(403).send("Premium access is required for this video.");
            }
            const isOwner = String(videoRecord.ownerId || "") === String(ticket.uid);
            if (!isOwner) {
                const entitlement = (await firebaseAdmin.database()
                    .ref("premiumEntitlements/" + ticket.uid).get()).val();
                const active = !!entitlement &&
                    entitlement.active === true &&
                    Number(entitlement.expiresAt || 0) > Date.now();
                if (!active) {
                    return res.status(403).send("Your Premium membership is not active.");
                }
            }
        }

        const d = await getDrive();
        const meta = await getCachedDriveMetadata(d, fileId);
        if (low) {
            if (!videoRecord || videoRecord.banned || meta.mimeType !== "video/mp4") return res.status(404).end();
            return await streamLow(req,res,d,fileId);
        }
        const cacheable=videoRecord&&!videoRecord.premiumOnly&&!videoRecord.private&&!videoRecord.banned&&!videoRecord.terminated&&!(videoRecord.scheduledAt>Date.now())&&!["private","unlisted"].includes(videoRecord.visibility);
        const etag='"'+fileId+'-'+meta.size+'-'+Date.parse(meta.modified)+'"';
        res.set("Cache-Control",cacheable?"public, max-age=604800, immutable":"private, no-store");
        if(cacheable){
            res.set("ETag",etag);
            res.set("X-Thovid-Cache","public-video");
            if(req.headers["if-none-match"]===etag)return res.status(304).end();
        }
        const range = parseSingleByteRange(req.headers["if-range"]&&req.headers["if-range"]!==etag?null:req.headers.range, meta.size);

        if (range?.invalid) {
            return res.status(416)
                .set("Accept-Ranges", "bytes")
                .set("Content-Range", `bytes */${meta.size}`)
                .end();
        }

        const start = range ? range.start : 0;
        const end = range ? range.end : meta.size - 1;
        const partial = !!range;
        const headers = {
            "Content-Type": meta.mimeType,
            "Content-Length": String(end - start + 1),
            "Accept-Ranges": "bytes",
            // Browser-side caching avoids repeating requests when users replay.
            "Cache-Control": res.get("Cache-Control"),
            "X-Content-Type-Options": "nosniff"
        };
        if (partial) headers["Content-Range"] = `bytes ${start}-${end}/${meta.size}`;

        if (headOnly) return res.status(partial ? 206 : 200).set(headers).end();

        // One Google Drive media request per browser range. The stream is piped
        // directly; no temporary video file or whole-file buffering is used.
        const result = await withDriveRetry(() => d.files.get(
            { fileId, alt: "media" },
            {
                responseType: "stream",
                headers: { Range: `bytes=${start}-${end}` }
            }
        ));
        upstream = result.data;

        if (req.aborted || res.destroyed) {
            upstream.destroy();
            return;
        }

        // Drive's documented partial-download API returns the requested range.
        res.status(partial ? 206 : 200).set(headers);
        await pipelineAsync(upstream, res);
    } catch (error) {
        if (upstream && !upstream.destroyed) upstream.destroy();
        if (req.aborted || res.destroyed) return;

        const status = error.httpStatus || statusOf(error);
        console.error("STREAM ERROR:", {
            fileId: req.params.fileId,
            status,
            message: error.message
        });

        if (!res.headersSent) {
            const rateLimited = isDriveRateLimit(error) || status === 429;
            res.status(
                rateLimited ? 503 :
                status === 404 ? 404 :
                status === 403 ? 403 :
                status === 416 ? 416 : 502
            ).set(rateLimited ? { "Retry-After": "5" } : {}).send(
                rateLimited ? "Google Drive is temporarily rate-limiting this server. Try again in a few seconds." :
                status === 404 ? "Video not found in Google Drive." :
                status === 403 ? "Google Drive denied access to this video." :
                "Could not stream the requested video range from Google Drive. (" +
                    String(error.message || "unknown error").slice(0, 200) + ")"
            );
        } else {
            res.destroy();
        }
    }
}

// Diagnostic: open /debug/stream/<fileId> in a browser to see which step fails.
// Returns only pass/fail and error text, never video data.
app.get("/debug/stream/:fileId", async (req, res) => {
    res.set("Cache-Control", "no-store");
    const fileId = String(req.params.fileId || "").trim();
    const report = { fileId, server: req.get("host"), uptimeSeconds: Math.round(process.uptime()), steps: {} };
    const step = async (name, task) => {
        const started = Date.now();
        try {
            const detail = await task();
            report.steps[name] = { ok: true, ms: Date.now() - started, ...(detail || {}) };
        } catch (error) {
            report.steps[name] = { ok: false, ms: Date.now() - started, status: statusOf(error) || null, error: String(error.message || error).slice(0, 300) };
        }
    };
    if (!validFileId(fileId)) return res.status(400).json({ ...report, error: "Invalid file ID." });
    await step("firebaseRecord", async () => {
        const video = await findVideoRecordByDriveId(fileId);
        return { found: !!video, premiumOnly: video?.premiumOnly === true, title: video ? String(video.title || "").slice(0, 80) : null };
    });
    let d = null;
    await step("driveLogin", async () => { d = await getDrive(); });
    if (d) {
        await step("driveMetadata", async () => {
            const meta = await withDriveRetry(() => d.files.get({ fileId, fields: "id,name,mimeType,size,trashed,capabilities(canDownload)" }));
            return { name: meta.data.name, mimeType: meta.data.mimeType, size: meta.data.size, trashed: meta.data.trashed === true, canDownload: meta.data.capabilities?.canDownload };
        });
        await step("driveFirstBytes", async () => {
            const result = await withDriveRetry(() => d.files.get({ fileId, alt: "media" }, { responseType: "stream", headers: { Range: "bytes=0-1023" } }));
            let bytes = 0;
            await new Promise((resolve, reject) => {
                result.data.on("data", chunk => { bytes += chunk.length; });
                result.data.on("end", resolve);
                result.data.on("error", reject);
            });
            return { bytesRead: bytes };
        });
    }
    report.memoryMB = Math.round(process.memoryUsage().rss / 1048576);
    report.activeLiveRenders = activeLiveRenders;
    res.json(report);
});

app.get("/stream-low/:fileId", (req,res) => handleDriveStream(req,res,false,true));
app.get("/stream/:fileId", (req, res) => handleDriveStream(req, res, false));
app.head("/stream/:fileId", (req, res) => handleDriveStream(req, res, true));



// -------------------- THOVID PREMIUM / MANUAL 30-DAY GRANTS --------------------
// Premium is granted only by this authenticated server route. Every grant expires
// exactly 30 days after activation; Firebase Admin SDK writes the entitlement.
const PREMIUM_ADMIN_EMAIL = "thomaxthan4@gmail.com";
const PREMIUM_DURATION_MS = 30 * 24 * 60 * 60 * 1000;

// ThoVid Ads: creator requests and administrator-controlled homepage promotion.
app.post("/thovid-ads/request", async (req,res) => {
    try {
        const user=await getBearerUser(req);
        if(!firebaseAdminReady)return res.status(503).json({success:false,error:"Ads service is unavailable."});
        const videoId=String(req.body?.videoId||"").trim(),hours=Number(req.body?.hours);
        const priceByHours={5:0.25,10:0.50,15:0.75,20:1.00};
        if(!/^[A-Za-z0-9_-]{1,128}$/.test(videoId)||!priceByHours[hours])return res.status(400).json({success:false,error:"Choose a valid video and promotion duration."});
        const db=firebaseAdmin.database(),video=(await db.ref("videos/"+videoId).get()).val();
        if(!video||String(video.ownerId||"")!==String(user.uid)||video.terminated)return res.status(403).json({success:false,error:"You can only promote your own published videos."});
        const operation=String(req.body.operationId||"");
const id=/^[a-f0-9-]{36}$/i.test(operation)?crypto.createHash("sha256").update(user.uid+":"+operation).digest("hex").slice(0,32):crypto.randomUUID().replace(/-/g,""),now=Date.now();
        const inPlayer=req.body.inPlayer===true;
if(inPlayer)await verifyAdClip(video);
const delay=inPlayer&&req.body.delay===15?15:0;
const entry={videoId,videoTitle:String(video.title||"Untitled").slice(0,150),ownerId:user.uid,email:String(user.email||""),channelName:String(video.channelName||""),hours,priceCad:(priceByHours[hours]*100+(delay?20:0))/100,inPlayer,delay,status:"PENDING_PAYMENT",createdAt:now};
await db.ref("thovidAdRequests/"+id).transaction(old=>old||entry);
        return res.status(201).json({success:true,requestId:id,message:"Ad request submitted. It will begin after your mailed payment is received and verified."});
    }catch(error){return res.status(error.httpStatus||(error.message==="Sign in is required."?401:500)).json({success:false,error:error.message||"Could not submit ad request."});}
});
app.get("/thovid-ads/my-requests",async(req,res)=>{
    try{const user=await getBearerUser(req);const all=(await firebaseAdmin.database().ref("thovidAdRequests").get()).val()||{};const requests=Object.entries(all).filter(([,v])=>v&&v.ownerId===user.uid).map(([id,v])=>({id,...v})).sort((a,b)=>b.createdAt-a.createdAt);res.set("Cache-Control","no-store").json({success:true,requests});}
    catch(error){res.status(error.httpStatus||(error.message==="Sign in is required."?401:500)).json({success:false,error:error.message});}
});
async function removeUnavailableThoVidAds(){
    const db=firebaseAdmin.database();
    const [adsSnap,videosSnap,channelsSnap]=await Promise.all([
        db.ref("siteContent/thovidAds").get(),db.ref("videos").get(),db.ref("channels").get()
    ]);
    const ads=adsSnap.val()||{},videos=videosSnap.val()||{},channels=channelsSnap.val()||{};
    const updates={};
    for(const [id,ad] of Object.entries(ads)){
        if(!ad||ad.active!==true)continue;
        const video=videos[ad.videoId];
        let unavailable=!video||video.terminated===true||video.banned===true;
        const channelId=String(ad.channelId||video?.channelId||"");
        if(!unavailable&&channelId){
            const channel=channels[channelId];
            unavailable=!channel||channel.terminated===true||channel.banned===true;
        }
        if(unavailable||Number(ad.expiresAt||0)<=Date.now()){
            updates["siteContent/thovidAds/"+id+"/active"]=false;
            updates["siteContent/thovidAds/"+id+"/removedAt"]=Date.now();
            updates["siteContent/thovidAds/"+id+"/removeReason"]=unavailable?"VIDEO_OR_CHANNEL_UNAVAILABLE":"EXPIRED";
            if(ad.requestId)updates["thovidAdRequests/"+ad.requestId+"/status"]=unavailable?"REMOVED":"EXPIRED";
        }
    }
    if(Object.keys(updates).length)await db.ref().update(updates);
    const remaining=Object.entries(ads).filter(([id,ad])=>ad&&ad.active===true&&!Object.keys(updates).some(path=>path==="siteContent/thovidAds/"+id+"/active")).map(([id,ad])=>({id,...ad}));
    return remaining;
}
app.get("/thovid-ads/admin-list",async(req,res)=>{
    try{
        const admin=await getBearerUser(req);
        if(String(admin.email||"").toLowerCase()!==PREMIUM_ADMIN_EMAIL)return res.status(403).json({success:false,error:"ThoVid administrator access required."});
        const db=firebaseAdmin.database();
        const [requestsSnap,activeAds]=await Promise.all([db.ref("thovidAdRequests").get(),removeUnavailableThoVidAds()]);
        const requests=Object.entries(requestsSnap.val()||{}).map(([id,v])=>({id,...v})).filter(v=>v&&v.status!=="CANCELLED").sort((a,b)=>b.createdAt-a.createdAt);
        res.set("Cache-Control","no-store").json({success:true,requests,activeAds});
    }catch(error){res.status(error.httpStatus||(error.message==="Sign in is required."?401:500)).json({success:false,error:error.message});}
});
app.post("/thovid-ads/admin-remove",async(req,res)=>{
    try{
        const admin=await getBearerUser(req);
        if(String(admin.email||"").toLowerCase()!==PREMIUM_ADMIN_EMAIL)return res.status(403).json({success:false,error:"ThoVid administrator access required."});
        const adId=String(req.body?.adId||"").trim();
        if(!/^[A-Za-z0-9_-]{1,128}$/.test(adId))return res.status(400).json({success:false,error:"Invalid ad ID."});
        const db=firebaseAdmin.database(),adRef=db.ref("siteContent/thovidAds/"+adId),ad=(await adRef.get()).val();
        if(!ad)return res.status(404).json({success:false,error:"Ad not found."});
        await adRef.update({active:false,removedAt:Date.now(),removedBy:admin.uid,removeReason:"ADMIN_REMOVED"});
        if(ad.requestId)await db.ref("thovidAdRequests/"+ad.requestId).update({status:"REMOVED",removedAt:Date.now(),removedBy:admin.uid});
        res.set("Cache-Control","no-store").json({success:true,message:"Ad removed from ThoVid."});
    }catch(error){res.status(error.httpStatus||(error.message==="Sign in is required."?401:500)).json({success:false,error:error.message||"Could not remove ad."});}
});
async function activateThoVidAd(videoId,hours,requestId,adminUid){
    const priceByHours={5:0.25,10:0.50,15:0.75,20:1.00};if(!priceByHours[hours])throw new Error("Invalid promotion duration.");
    const db=firebaseAdmin.database(),video=(await db.ref("videos/"+videoId).get()).val();if(!video||video.terminated||video.banned)throw new Error("Video not found or unavailable.");
    const channelId=String(video.channelId||"");
    if(channelId){const channel=(await db.ref("channels/"+channelId).get()).val();if(!channel||channel.terminated||channel.banned)throw new Error("The video's channel is unavailable.");}
    const now=Date.now(),id=requestId||crypto.randomUUID().replace(/-/g,"");
    const request=requestId?(await db.ref("thovidAdRequests/"+requestId).get()).val():null;
const inPlayer=request?.inPlayer===true;
if(inPlayer)await verifyAdClip(video);
const delay=inPlayer&&request.delay===15?15:0;
const ad={videoId,inPlayer,delay,channelId,title:String(video.title||"Untitled").slice(0,150),ownerId:String(video.ownerId||""),hours,priceCad:(priceByHours[hours]*100+(delay?20:0))/100,active:true,startedAt:now,expiresAt:now+hours*60*60*1000,activatedBy:adminUid,requestId:requestId||""};
    const saved=await db.ref("siteContent/thovidAds/"+id).transaction(old=>old||ad);
Object.assign(ad,saved.snapshot.val());
    if(requestId)await db.ref("thovidAdRequests/"+requestId).update({status:"ACTIVE",adId:id,expiresAt:ad.expiresAt,activatedAt:ad.startedAt,activatedBy:adminUid});
    return ad;
}
app.post("/thovid-ads/admin-activate",async(req,res)=>{
    try{const admin=await getBearerUser(req);if(String(admin.email||"").toLowerCase()!==PREMIUM_ADMIN_EMAIL)return res.status(403).json({success:false,error:"ThoVid administrator access required."});const requestId=String(req.body?.requestId||"");const ref=firebaseAdmin.database().ref("thovidAdRequests/"+requestId),request=(await ref.get()).val();if(!request||request.status!=="PENDING_PAYMENT")return res.status(404).json({success:false,error:"Pending ad request not found."});const ad=await activateThoVidAd(request.videoId,Number(request.hours),requestId,admin.uid);return res.json({success:true,ad});}
    catch(error){res.status(error.httpStatus||(error.message==="Sign in is required."?401:500)).json({success:false,error:error.message||"Could not activate ad."});}
});
app.post("/thovid-ads/admin-add",async(req,res)=>{
    try{const admin=await getBearerUser(req);if(String(admin.email||"").toLowerCase()!==PREMIUM_ADMIN_EMAIL)return res.status(403).json({success:false,error:"ThoVid administrator access required."});const videoId=String(req.body?.videoId||"");const hours=Number(req.body?.hours);const ad=await activateThoVidAd(videoId,hours,"",admin.uid);return res.json({success:true,ad});}
    catch(error){res.status(error.httpStatus||(error.message==="Sign in is required."?401:500)).json({success:false,error:error.message||"Could not activate ad."});}
});
app.get("/premium/config", (req, res) => {
    res.set("Cache-Control", "no-store").json({
        configured: true,
        paymentMethod: "manual",
        prices: { weekly: "$1.25/week", monthly: "$5.00/month" },
        grantDurationDays: 30
    });
});

const PREMIUM_ENTITLEMENT_RETENTION_MS = 3 * 24 * 60 * 60 * 1000;
async function normalizePremiumEntitlement(uid, original, now = Date.now()) {
    if (!original || typeof original !== "object") return null;
    const entitlementRef = firebaseAdmin.database().ref("premiumEntitlements/" + uid);
    let record = { ...original };
    let changed = false;
    if (record.active === true) {
        const expiry = Number(record.expiresAt || 0);
        if (!Number.isFinite(expiry) || expiry <= 0 || expiry <= now) {
            const expiredAt = expiry > 0 ? expiry : now;
            record = { ...record, active: false, status: "EXPIRED", expiredAt, cleanupAt: expiredAt + PREMIUM_ENTITLEMENT_RETENTION_MS, updatedAt: now };
            changed = true;
        }
    }
    if (record.status === "REVOKED") {
        const revokedAt = Number(record.revokedAt || record.updatedAt || now);
        record.active = false;
        if (!Number(record.cleanupAt)) record.cleanupAt = revokedAt + PREMIUM_ENTITLEMENT_RETENTION_MS;
        changed = true;
    } else if (record.status === "EXPIRED") {
        const expiredAt = Number(record.expiredAt || record.expiresAt || now);
        record.active = false;
        if (!Number(record.cleanupAt)) record.cleanupAt = expiredAt + PREMIUM_ENTITLEMENT_RETENTION_MS;
        changed = true;
    }
    if ((record.status === "EXPIRED" || record.status === "REVOKED") && Number(record.cleanupAt || 0) <= now) {
        await entitlementRef.remove();
        return null;
    }
    if (changed) await entitlementRef.set(record);
    return record;
}
async function cleanupPremiumEntitlements() {
    if (!firebaseAdminReady) return;
    const snap = await firebaseAdmin.database().ref("premiumEntitlements").get();
    for (const [uid, record] of Object.entries(snap.val() || {})) await normalizePremiumEntitlement(uid, record);
}

app.get("/premium/status", async (req, res) => {
    try {
        const user = await getBearerUser(req);
        const ref = firebaseAdmin.database().ref(`premiumEntitlements/${user.uid}`);
        const original = (await ref.get()).val();
        let record = await normalizePremiumEntitlement(user.uid, original) || { active: false, status: "INACTIVE" };
        const active = record.active === true && Number(record.expiresAt || 0) > Date.now();
        res.set("Cache-Control", "no-store").json({
            success: true,
            premium: { ...record, active, status: active ? "ACTIVE" : (record.status || "INACTIVE") }
        });
    } catch (error) {
        console.error("PREMIUM STATUS ERROR:", error.message);
        res.status(error.httpStatus || (error.message === "Sign in is required." ? 401 : 500))
            .json({ success: false, error: error.message || "Could not load Premium status." });
    }
});

app.post("/premium/remove", async (req,res) => {
    try {
        if (!firebaseAdminReady) {
            return res.status(503).json({success:false,error:"Firebase Admin is not configured."});
        }
        const user = await getBearerUser(req);
        const ref = firebaseAdmin.database().ref("premiumEntitlements").child(user.uid);
        const snapshot = await ref.get();
        const existing = snapshot.val() || {};
        const now = Date.now();
        const record = {
            ...existing,
            active:false,
            status:"CANCELLED",
            cancelledAt:now,
            cancelledBy:user.uid,
            updatedAt:now
        };
        await ref.set(record);
        res.set("Cache-Control","no-store").json({
            success:true,
            premium:{...record,active:false},
            message:"ThoVid Premium has been removed."
        });
    } catch(error) {
        console.error("PREMIUM REMOVE ERROR:",error.message);
        res.status(error.httpStatus || (error.message==="Sign in is required."?401:500))
            .json({success:false,error:error.message||"Could not remove Premium."});
    }
});

// Administrator removal of another account's Premium entitlement.
app.post("/premium/admin-remove", async (req, res) => {
    try {
        if (!firebaseAdminReady) {
            return res.status(503).json({ success:false, error:"Firebase Admin is not configured." });
        }
        const admin = await getBearerUser(req);
        if (String(admin.email || "").toLowerCase() !== PREMIUM_ADMIN_EMAIL) {
            return res.status(403).json({ success:false, error:"ThoVid administrator access required." });
        }
        const uid = String(req.body?.uid || "").trim();
        if (!/^[A-Za-z0-9_-]{1,128}$/.test(uid)) {
            return res.status(400).json({ success:false, error:"A valid account UID is required." });
        }
        const db = firebaseAdmin.database();
        const entitlementRef = db.ref("premiumEntitlements").child(uid);
        const snapshot = await entitlementRef.get();
        const existing = snapshot.val() || {};
        const now = Date.now();
        const record = {
            ...existing,
            active:false,
            status:"REVOKED",
            revokedAt:now,
            revokedBy:admin.uid,
            cleanupAt:now + PREMIUM_ENTITLEMENT_RETENTION_MS,
            revokedReason:"admin-revoked",
            updatedAt:now
        };
        await entitlementRef.set(record);
        res.set("Cache-Control","no-store").json({
            success:true,
            uid,
            premium:{...record,active:false},
            message:"Premium access removed."
        });
    } catch (error) {
        console.error("PREMIUM ADMIN REMOVE ERROR:", error.message);
        res.status(error.httpStatus || (error.message === "Sign in is required." ? 401 : 500))
            .json({ success:false, error:error.message || "Could not remove Premium access." });
    }
});

app.post("/premium/admin-grant", async (req, res) => {
    try {
        const admin = await getBearerUser(req);
        if (String(admin.email || "").toLowerCase() !== PREMIUM_ADMIN_EMAIL) {
            return res.status(403).json({ success: false, error: "ThoVid administrator access required." });
        }
        if (!firebaseAdminReady) return res.status(503).json({ success: false, error: "Firebase Admin is not configured." });
        const target = String(req.body?.target || "").trim();
        if (!target || target.length > 200) return res.status(400).json({ success: false, error: "Enter an account email or channel ID/username." });
        const db = firebaseAdmin.database();
        let uid = "";
        if (target.includes("@")) {
            const authUser = await firebaseAdmin.auth().getUserByEmail(target).catch(() => null);
            uid = authUser?.uid || "";
            if (!uid) {
                const usersSnap = await db.ref("users").get();
                for (const [key, value] of Object.entries(usersSnap.val() || {})) {
                    if (String(value?.email || "").toLowerCase() === target.toLowerCase()) { uid = key; break; }
                }
            }
        } else {
            const channelsSnap = await db.ref("channels").get();
            const wanted = target.replace(/^@/, "").toLowerCase();
            for (const [channelId, channel] of Object.entries(channelsSnap.val() || {})) {
                if (channel && (channelId.toLowerCase() === target.toLowerCase() ||
                    String(channel.username || "").replace(/^@/, "").toLowerCase() === wanted ||
                    String(channel.name || "").toLowerCase() === wanted)) {
                    uid = String(channel.ownerId || "");
                    if (uid) break;
                }
            }
        }
        if (!uid) return res.status(404).json({ success: false, error: "Could not find a ThoVid user for that email or channel." });

        const durationDays = Number(req.body?.durationDays ?? 30);
        if (!Number.isInteger(durationDays) || durationDays < 1 || durationDays > 3650) {
            return res.status(400).json({ success: false, error: "Premium duration must be between 1 and 3650 days." });
        }
        const now = Date.now();
        const expiresAt = now + durationDays * 24 * 60 * 60 * 1000;
        const record = {
            active: true,
            status: "ACTIVE",
            source: "manual-payment",
            plan: durationDays + "-day",
            durationDays,
            startedAt: now,
            expiresAt,
            expiresAtISO: new Date(expiresAt).toISOString(),
            grantedBy: admin.uid,
            updatedAt: now
        };
        await db.ref(`premiumEntitlements/${uid}`).set(record);
        res.set("Cache-Control", "no-store").json({ success: true, uid, premium: record, message: "Premium granted for " + durationDays + " days." });
    } catch (error) {
        console.error("PREMIUM ADMIN GRANT ERROR:", error.message);
        res.status(error.httpStatus || (error.message === "Sign in is required." ? 401 : 500))
            .json({ success: false, error: error.message || "Could not grant Premium." });
    }
});

// Administrator can set an exact Premium expiry date for an existing account.
app.post("/premium/admin-update-expiry", async (req, res) => {
    try {
        if (!firebaseAdminReady) return res.status(503).json({ success:false, error:"Firebase Admin is not configured." });
        const admin = await getBearerUser(req);
        if (String(admin.email || "").toLowerCase() !== PREMIUM_ADMIN_EMAIL) {
            return res.status(403).json({ success:false, error:"ThoVid administrator access required." });
        }
        const uid = String(req.body?.uid || "").trim();
        const expiresAt = Number(req.body?.expiresAt);
        if (!/^[A-Za-z0-9_-]{1,128}$/.test(uid)) return res.status(400).json({ success:false, error:"A valid account UID is required." });
        if (!Number.isFinite(expiresAt) || expiresAt <= Date.now() || expiresAt > Date.now() + 10 * 365 * 24 * 60 * 60 * 1000) {
            return res.status(400).json({ success:false, error:"Choose a future expiry date within the next 10 years." });
        }
        const entitlementRef = firebaseAdmin.database().ref("premiumEntitlements/" + uid);
        const snapshot = await entitlementRef.get();
        if (!snapshot.exists()) return res.status(404).json({ success:false, error:"This account does not have a Premium entitlement yet. Grant Premium first." });
        const existing = snapshot.val() || {}, now = Date.now();
        const durationDays = existing.startedAt ? Math.max(1, Math.ceil((expiresAt - Number(existing.startedAt)) / 86400000)) : Math.max(1, Math.ceil((expiresAt - now) / 86400000));
        const record = { ...existing, active:true, status:"ACTIVE", expiresAt, expiresAtISO:new Date(expiresAt).toISOString(), durationDays, updatedAt:now, expiryUpdatedBy:admin.uid };
        await entitlementRef.set(record);
        res.set("Cache-Control","no-store").json({ success:true, uid, premium:record, message:"Premium expiry date updated." });
    } catch (error) {
        console.error("PREMIUM ADMIN UPDATE EXPIRY ERROR:", error.message);
        res.status(error.httpStatus || (error.message === "Sign in is required." ? 401 : 500))
            .json({ success:false, error:error.message || "Could not update Premium expiry." });
    }
});

app.get("/premium/profile/:uid", async (req, res) => {
    try {
        if (!firebaseAdminReady) {
            return res.status(503).set("Cache-Control", "no-store").json({
                active: false,
                error: "Premium profile service is temporarily unavailable."
            });
        }
        const uid = String(req.params.uid || "");
        if (!/^[A-Za-z0-9_-]{1,128}$/.test(uid)) return res.status(400).json({ active: false });
        const [premiumSnap, userSnap] = await Promise.all([
            firebaseAdmin.database().ref(`premiumEntitlements/${uid}`).get(),
            firebaseAdmin.database().ref(`users/${uid}/premiumRingColor`).get()
        ]);
        const record = premiumSnap.val() || {};
        const active = record.active === true && Number(record.expiresAt || 0) > Date.now();
        res.set("Cache-Control", "no-store").json({
            active,
            expiresAt: Number(record.expiresAt || 0),
            color: /^#[0-9a-f]{6}$/i.test(userSnap.val() || "") ? userSnap.val() : "#f5b301"
        });
    } catch (error) {
        console.error("PREMIUM PROFILE ERROR:", error.message);
        res.status(500).json({ active: false });
    }
});

app.get("/premium/admin-list", async (req, res) => {
    try {
        const admin = await getBearerUser(req);
        if (String(admin.email || "").toLowerCase() !== PREMIUM_ADMIN_EMAIL) {
            return res.status(403).json({ success: false, error: "ThoVid administrator access required." });
        }
        const db = firebaseAdmin.database();
        const [entitlementsSnap, usersSnap, channelsSnap] = await Promise.all([
            db.ref("premiumEntitlements").get(), db.ref("users").get(), db.ref("channels").get()
        ]);
        const users = usersSnap.val() || {}, channels = channelsSnap.val() || {}, entries = [];
        for (const [uid, original] of Object.entries(entitlementsSnap.val() || {})) {
            if (!original) continue;
            const record = await normalizePremiumEntitlement(uid, original);
            if (!record) continue;
            const channel = Object.entries(channels).find(([, value]) => value?.ownerId === uid);
            entries.push({
                uid, email: String(users[uid]?.email || ""),
                channel: channel ? String(channel[1]?.name || channel[1]?.username || channel[0]) : "",
                active: record.active === true && Number(record.expiresAt || 0) > Date.now(),
                status: String(record.status || "UNKNOWN"), source: String(record.source || ""),
                plan: String(record.plan || ""), startedAt: Number(record.startedAt || 0),
                expiresAt: Number(record.expiresAt || 0),
                cleanupAt: Number(record.cleanupAt || 0)
            });
        }
        entries.sort((a, b) => Number(b.active) - Number(a.active) || b.expiresAt - a.expiresAt);
        res.set("Cache-Control", "no-store").json({ success: true, entries });
    } catch (error) {
        console.error("PREMIUM ADMIN LIST ERROR:", error.message);
        res.status(error.httpStatus || (error.message === "Sign in is required." ? 401 : 500))
            .json({ success: false, error: error.message || "Could not load Premium list." });
    }
});

const premiumEntitlementCleanupTimer = setInterval(() => {
    cleanupPremiumEntitlements().catch(error => console.warn("Premium entitlement cleanup:", error.message));
}, 60 * 60 * 1000);
premiumEntitlementCleanupTimer.unref?.();
setTimeout(() => {
    cleanupPremiumEntitlements().catch(error => console.warn("Initial Premium entitlement cleanup:", error.message));
}, 15000).unref?.();

// ------------------ END THOVID PREMIUM / MANUAL 30-DAY GRANTS ------------------


// -------------------- THOVID WEBRTC LIVE STREAMING --------------------
// This server handles WebRTC signaling only. Media travels directly between
// the creator and viewers. Free Render is not a guaranteed always-on media host.
const liveRooms = new Map();
const MAX_LIVE_VIEWERS = 15;
const LIVE_WS_PATH = "/live-signal";

function validLiveId(id) {
    return /^[a-f0-9]{32}$/.test(String(id || ""));
}

async function getBearerUser(req) {
    if (!firebaseAdminReady) throw new Error("Firebase Admin is not configured.");
    const header = String(req.headers.authorization || "");
    const match = /^Bearer\s+(.+)$/i.exec(header);
    if (!match) throw new Error("Sign in is required.");
    return firebaseAdmin.auth().verifyIdToken(match[1]);
}

// Channel artwork is stored in a dedicated Google Drive folder per username.
// Only this server can write/delete these files; the browser never receives Drive credentials.
const channelArtworkUpload = multer({
    storage: multer.memoryStorage(),
    limits: { fileSize: 10 * 1024 * 1024, files: 1 }
});
const CHANNEL_ARTWORK_FOLDER_MIME = "application/vnd.google-apps.folder";
function safeChannelUsername(value) {
    const clean = String(value || "channel").trim().replace(/^@+/, "")
        .replace(/[^A-Za-z0-9_-]/g, "_").slice(0, 40);
    return clean || "channel";
}
function artworkExtension(mime) {
    return ({ "image/jpeg":".jpg", "image/png":".png", "image/gif":".gif",
        "image/webp":".webp", "image/avif":".avif" })[mime] || null;
}
async function getChannelArtworkFolder(channelId, username) {
    const d = await getDrive();
    const existing = await d.files.list({
        q: `appProperties has { key='thovidChannelId' and value='${channelId}' } and mimeType='${CHANNEL_ARTWORK_FOLDER_MIME}' and trashed=false`,
        spaces:"drive", fields:"files(id,name)", pageSize:10
    });
    if (existing.data.files?.length) {
        const folder = existing.data.files[0];
        if (folder.name !== username) await d.files.update({fileId:folder.id, requestBody:{name:username}});
        return folder.id;
    }
    const parentId = await getUploadFolder();
    const created = await d.files.create({
        requestBody:{name:username,mimeType:CHANNEL_ARTWORK_FOLDER_MIME,parents:[parentId],
            appProperties:{thovidChannelId:channelId,thovidChannelArtworkFolder:"1"}},
        fields:"id,name"
    });
    return created.data.id;
}
function artworkId(channel,kind) {
    const field=kind==="profile"?"profilePic":"banner";
    if (channel[field+"DriveFileId"]) return channel[field+"DriveFileId"];
    const url=channel[field] || (kind==="profile"?channel.profilePicture||channel.avatar:channel.bannerUrl);
    if (!url || !/^https?:\/\/drive\.google\.com\//i.test(url)) return null;
    const parsed=new URL(url);
    const id=parsed.searchParams.get("id") || parsed.pathname.match(/\/d\/([\w-]+)/)?.[1];
    if (!validFileId(id)) throw Error("Cannot verify the saved Drive artwork URL.");
    return id;
}
async function removeArtworkFile(channelId,fileId,kind) {
    if (!fileId) return;
    await deleteVerified(await getDrive(),fileId,m=>m.appProperties?.thovidChannelId===channelId &&
        (kind ? m.appProperties.thovidArtworkType===kind : ["profile","banner"].includes(m.appProperties.thovidArtworkType)));
}
async function deleteChannelArtwork(channelId,channel={}) {
    if (!/^[\w-]{1,128}$/.test(channelId)) throw Error("Invalid channel ID.");
    const errors=[];
    for (const kind of ["profile","banner"]) {
        try { await removeArtworkFile(channelId,artworkId(channel,kind),kind); }
        catch(error) { errors.push(error); }
    }
    const d=await getDrive();
    const matches=[];
    let pageToken;
    do {
        const page=await d.files.list({q:"appProperties has { key='thovidChannelId' and value='"+channelId+"' } and trashed=false",
            fields:"nextPageToken,files(id,appProperties)",pageSize:100,pageToken});
        matches.push(...(page.data.files||[]));
        pageToken=page.data.nextPageToken;
    } while(pageToken);
    for (const item of matches) {
        if (item.appProperties?.thovidArtworkType) await removeArtworkFile(channelId,item.id);
    }
    if (errors.length) throw errors[0];
    for (const folder of matches.filter(m=>m.appProperties?.thovidChannelArtworkFolder==="1")) {
        const rest=await d.files.list({q:"'"+folder.id+"' in parents",fields:"files(id)",pageSize:1});
        if (!rest.data.files?.length) await deleteVerified(d,folder.id,m=>m.appProperties?.thovidChannelId===channelId && m.appProperties.thovidChannelArtworkFolder==="1");
    }
}
app.post("/v2/profile/remove-artwork",async(req,res)=>{
    try {
        const user=await getBearerUser(req);
        const {channelId,kind}=req.body||{};
        if (typeof channelId!=="string" || !/^[\w-]{1,128}$/.test(channelId) || !["profile","banner","both"].includes(kind))
            return res.status(400).json({success:false,error:"Invalid channel or artwork type."});
        const channelRef=firebaseAdmin.database().ref("channels/"+channelId);
        const channel=(await channelRef.get()).val();
        if (!channel || channel.ownerId!==user.uid) return res.status(403).json({success:false,error:"Only the channel owner can remove artwork."});
        if (kind==="both") {
            requireRecentSignIn(user);
            if (!channel.parentChannelId) return res.status(400).json({success:false,error:"Choose an extra channel."});
            await deleteChannelArtwork(channelId,channel);
        } else await removeArtworkFile(channelId,artworkId(channel,kind),kind);
        const change=await channelRef.transaction(current=>{
            if (!current || current.ownerId!==user.uid) return;
            for (const type of kind==="both"?["profile","banner"]:[kind]) {
                const field=type==="profile"?"profilePic":"banner";
                if (artworkId(current,type)!==artworkId(channel,type) || current[field]!==channel[field]) return;
                delete current[field];delete current[field+"DriveFileId"];delete current[field+"DriveFolderId"];
                if(type==="profile"){delete current.profilePicture;delete current.avatar;}else delete current.bannerUrl;
            }
            return current;
        });
        if (!change.committed) return res.status(409).json({success:false,error:"Channel changed. Refresh and retry."});
        return res.json({success:true,deleted:true});
    } catch(error) { return res.status(error.httpStatus||500).json({success:false,error:error.message}); }
});
app.post(["/profile/upload-artwork","/v2/profile/upload-artwork"], channelArtworkUpload.single("image"), async (req,res) => {
    let newFileId = null;
    try {
        const user = await getBearerUser(req);
        const channelId = String(req.body?.channelId || "").trim();
        const kind = String(req.body?.kind || "").trim();
        if (!/^[A-Za-z0-9_-]{1,128}$/.test(channelId) || !["profile","banner"].includes(kind))
            return res.status(400).json({success:false,error:"Choose a valid channel and artwork type."});
        if (!req.file) return res.status(400).json({success:false,error:"Choose an image file to upload."});
        const mime = String(req.file.mimetype || "").toLowerCase();
        const ext = artworkExtension(mime);
        if (!ext) return res.status(415).json({success:false,error:"Use a JPG, PNG, GIF, WebP, or AVIF image."});
        if (kind === "profile" && mime === "image/gif" && !(await requireActivePremium(user.uid)))
            return res.status(403).json({success:false,error:"Animated GIF profile pictures require active ThoVid Premium."});
        const db = firebaseAdmin.database();
        const channelRef = db.ref("channels").child(channelId);
        const channel = (await channelRef.get()).val();
        if (!channel || String(channel.ownerId || "") !== String(user.uid))
            return res.status(403).json({success:false,error:"Only the channel owner can change this artwork."});
        if (channel.terminated === true || (channel.banned === true && Number(channel.ban?.expiresAt || 0) > Date.now()))
            return res.status(403).json({success:false,error:"This channel cannot change its artwork while it is unavailable."});
        const username = safeChannelUsername(channel.username || channel.name || user.uid);
        const folderId = await getChannelArtworkFolder(channelId, username);
        const d = await getDrive();
        const fileName = username + (kind === "profile" ? "Profile" : "Banner") + ext;
        const created = await d.files.create({
            requestBody:{name:fileName,parents:[folderId],
                appProperties:{thovidChannelId:channelId,thovidArtworkType:kind}},
            media:{mimeType:mime,body:require("stream").Readable.from(req.file.buffer)},
            fields:"id,name,mimeType,webViewLink,webContentLink"
        });
        newFileId = created.data.id;
        try {
            await d.permissions.create({fileId:newFileId,requestBody:{type:"anyone",role:"reader"},fields:"id"});
        } catch (permissionError) {
            if (statusOf(permissionError) !== 409) throw permissionError;
        }
        const imageUrl = "https://drive.google.com/thumbnail?id=" + encodeURIComponent(newFileId) + "&sz=" + (kind === "profile" ? "w512-h512" : "w1600-h600");
        const fileField = kind === "profile" ? "profilePicDriveFileId" : "bannerDriveFileId";
        const urlField = kind === "profile" ? "profilePic" : "banner";
        const previousFileId = artworkId(channel,kind);
        let cleanupPending=false;
        const saved=await channelRef.transaction(current=>{
            if (!current || current.ownerId!==user.uid || current.terminated ||
                (current.banned && Number(current.ban?.expiresAt)>Date.now()) ||
                artworkId(current,kind)!==previousFileId) return;
            return {...current,[urlField]:imageUrl,[fileField]:newFileId,[urlField+"DriveFolderId"]:folderId};
        });
        if (!saved.committed) throw Object.assign(Error("Channel changed. Refresh and retry."),{httpStatus:409});
        if (previousFileId && previousFileId !== newFileId) {
            try { await removeArtworkFile(channelId,previousFileId,kind); }
            catch (deleteError) {
                cleanupPending=true;
                console.warn("Previous artwork cleanup pending:",deleteError.message);
                await db.ref("artworkCleanupQueueV2").push({fileId:previousFileId,channelId,kind,createdAt:Date.now()})
                    .catch(error=>console.error("Could not persist artwork cleanup:",error.message));
            }
        }
        return res.json({success:true,cleanupPending,kind,url:imageUrl,fileName,folderName:username,message:kind==="profile"?"Profile picture updated.":"Channel banner updated."});
    } catch(error) {
        if (newFileId) try { await (await getDrive()).files.delete({fileId:newFileId}); } catch {}
        console.error("CHANNEL ARTWORK UPLOAD ERROR:",error.message);
        const status = error.code === "LIMIT_FILE_SIZE" ? 413 :
            (error.message === "Sign in is required." ? 401 : (error.httpStatus || 500));
        return res.status(status).json({success:false,error:error.code === "LIMIT_FILE_SIZE" ? "Image must be 10 MB or smaller." : (error.message || "Could not upload channel artwork.")});
    }
});
// Moderator-only cleanup used immediately after a channel is terminated. It
// removes the channel's profile/banner folder but deliberately leaves video media intact.
app.post(["/moderation/cleanup-terminated-channel-artwork","/v2/moderation/cleanup-terminated-channel-artwork"], async (req,res) => {
    try {
        const moderator = await getBearerUser(req);
        if (!(await isAuthorizedMediaDeleter(moderator)))
            return res.status(403).json({success:false,error:"Moderator access required."});
        const channelId = String(req.body?.channelId || "").trim();
        if (!/^[A-Za-z0-9_-]{1,128}$/.test(channelId))
            return res.status(400).json({success:false,error:"Invalid channel ID."});
        const channelRef = firebaseAdmin.database().ref("channels").child(channelId);
        const channel = (await channelRef.get()).val();
        if (!channel || channel.terminated !== true)
            return res.status(409).json({success:false,error:"The channel must be terminated before artwork cleanup."});
        await deleteChannelArtwork(channelId,channel);
        await channelRef.update({profilePic:null,profilePicDriveFileId:null,profilePicDriveFolderId:null,
            banner:null,bannerDriveFileId:null,bannerDriveFolderId:null});
        return res.json({success:true,deleted:true,message:"Channel profile, banner, and artwork folder deleted."});
    } catch(error) {
        console.error("TERMINATED CHANNEL ARTWORK CLEANUP ERROR:",error.message);
        return res.status(error.httpStatus || (error.message==="Sign in is required."?401:500))
            .json({success:false,error:error.message || "Could not delete channel artwork."});
    }
});

// -------------------- THOVID GAMES --------------------
// Single-file HTML games are stored privately in Google Drive and served in a CSP sandbox.
async function getThoVidGamesFolder() {
    const d = await getDrive();
    const found = await d.files.list({ q: "name='ThoVid Games' and mimeType='application/vnd.google-apps.folder' and trashed=false", spaces:"drive", fields:"files(id,name)", pageSize:10 });
    if (found.data.files?.length) return found.data.files[0].id;
    const created = await d.files.create({ requestBody:{name:"ThoVid Games",mimeType:"application/vnd.google-apps.folder"}, fields:"id,name" });
    return created.data.id;
}
function validThoVidGameId(id) {
    // Support both UUID-style IDs and legacy Firebase push IDs.
    return /^[A-Za-z0-9_-]{1,128}$/.test(String(id || ""));
}
async function requireActivePremium(uid) {
    const entitlement=(await firebaseAdmin.database().ref("premiumEntitlements/"+uid).get()).val();
    return !!entitlement && entitlement.active===true && Number(entitlement.expiresAt||0)>Date.now();
}
app.post("/games/upload", gameUpload.single("gameFile"), async (req,res) => {
    let driveFileId=null;
    try {
        if (!firebaseAdminReady) return res.status(503).json({success:false,error:"Firebase Admin is not configured on this server."});
        const user=await getBearerUser(req);
        if (!firebaseAdminReady) return res.status(503).json({success:false,error:"Game publishing is temporarily unavailable."});
        if (!(await requireActivePremium(user.uid))) return res.status(403).json({success:false,error:"An active ThoVid Premium membership is required to upload games."});
        const title=String(req.body?.title||"").trim(), description=String(req.body?.description||"").trim(), thumbnail=String(req.body?.thumbnail||"").trim();
        if (!title || title.length>100) return res.status(400).json({success:false,error:"Game title is required and must be 100 characters or fewer."});
        if (description.length>3000) return res.status(400).json({success:false,error:"Description must be 3,000 characters or fewer."});
        if (!req.file || !/\.html?$/i.test(req.file.originalname||"")) return res.status(400).json({success:false,error:"Upload one .html or .htm game file (20 MB maximum)."});
        if (thumbnail && (!/^https:\/\//i.test(thumbnail) || thumbnail.length>1500)) return res.status(400).json({success:false,error:"Thumbnail must be an HTTPS image URL."});
        const channelsSnap=await firebaseAdmin.database().ref("channels").get();
        const channelEntry=Object.entries(channelsSnap.val()||{}).find(([,channel])=>channel&&String(channel.ownerId||"")===String(user.uid));
        const channelId=channelEntry?String(channelEntry[0]):"";
        const channelName=channelEntry?String(channelEntry[1].name||"ThoVid creator").trim().slice(0,80):"ThoVid creator";
        const gameId=crypto.randomUUID().replace(/-/g,""), d=await getDrive(), folderId=await getThoVidGamesFolder(), body=new PassThrough();
        body.end(req.file.buffer);
        const created=await d.files.create({
            requestBody:{name:"index.html",mimeType:"text/html",parents:[folderId],appProperties:{thovidGameId:gameId,thovidGameOwner:user.uid}},
            media:{mimeType:"text/html",body},fields:"id"
        });
        driveFileId=created.data.id;
        const game={title,name:title,description,thumbnail,ownerId:user.uid,channelId,channelName,creatorName:channelName,driveFileId,createdAt:Date.now(),status:"published",views:0,likes:0,dislikes:0};
        await firebaseAdmin.database().ref("games/"+gameId).set(game);
        return res.status(201).json({success:true,gameId,game});
    } catch(error) {
        if(driveFileId){try{await (await getDrive()).files.delete({fileId:driveFileId});}catch(cleanupError){console.error("Game upload cleanup:",cleanupError.message);}}
        console.error("THOVID GAME UPLOAD ERROR:",error.message);
        return res.status(error.httpStatus||(error.message==="Sign in is required."?401:500)).json({success:false,error:error.message||"Could not upload game."});
    }
});
// Lightweight playback probe used by the website to select a working
// server before loading a game in the iframe. This prevents a suspended or
// sleeping first-choice host from breaking game playback.
app.head("/games/:gameId/play", async (req,res) => {
    try {
        if (!firebaseAdminReady) return res.status(503).end();
        const id=String(req.params.gameId||"");
        if (!validThoVidGameId(id)) return res.status(400).end();
        const game=(await firebaseAdmin.database().ref("games/"+id).get()).val();
        if (!game || game.status!=="published" || !game.driveFileId) return res.status(404).end();
        const meta=await (await getDrive()).files.get({fileId:game.driveFileId,fields:"id,trashed"});
        if (meta.data?.trashed) return res.status(404).end();
        res.set({
            "Content-Type":"text/html; charset=utf-8",
            "Cache-Control":"no-store",
            "X-Content-Type-Options":"nosniff"
        });
        return res.status(200).end();
    } catch(error) {
        console.error("THOVID GAME PLAY PROBE ERROR:",error.message);
        return res.status(error.httpStatus||502).end();
    }
});

app.get("/games/:gameId/play", async (req,res) => {
    try {
        if (!firebaseAdminReady) return res.status(503).type("text/plain").send("Game service is temporarily unavailable.");
        const id=String(req.params.gameId||"");
        if(!validThoVidGameId(id)) return res.status(400).send("Invalid game ID.");
        const game=(await firebaseAdmin.database().ref("games/"+id).get()).val();
        if(!game||game.status!=="published"||!game.driveFileId) return res.status(404).send("Game not found.");
        const upstream=await (await getDrive()).files.get({fileId:game.driveFileId,alt:"media"},{responseType:"stream"});
        res.set({"Content-Type":"text/html; charset=utf-8","Content-Security-Policy":"sandbox allow-scripts allow-forms allow-pointer-lock allow-popups; default-src https: data: blob: 'unsafe-inline' 'unsafe-eval'; frame-ancestors https://thovid58.github.io","X-Content-Type-Options":"nosniff","Referrer-Policy":"no-referrer","Cache-Control":"no-store"});
        upstream.data.on("error",error=>{console.error("Game stream:",error.message);if(!res.headersSent)res.status(502);res.end();});
        upstream.data.pipe(res);
    } catch(error) { console.error("THOVID GAME PLAY ERROR:",error.message);if(!res.headersSent)res.status(500).send("Could not load this game."); }
});
app.get("/games/:gameId/stats", async (req,res) => {
    try {
        const user=await getBearerUser(req), id=String(req.params.gameId||"");
        const game=(await firebaseAdmin.database().ref("games/"+id).get()).val();
        if(!game||game.status!=="published") return res.status(404).json({success:false,error:"Game not found."});
        const vote=(await firebaseAdmin.database().ref("gameVotes/"+id+"/"+user.uid).get()).val()||null;
        return res.set("Cache-Control","no-store").json({success:true,stats:{views:Number(game.views)||0,likes:Number(game.likes)||0,dislikes:Number(game.dislikes)||0},vote});
    } catch(error) { return res.status(error.httpStatus||500).json({success:false,error:error.message||"Could not load game stats."}); }
});
app.post("/games/:gameId/view", async (req,res) => {
    try {
        const user=await getBearerUser(req), id=String(req.params.gameId||""), gameRef=firebaseAdmin.database().ref("games/"+id);
        const game=(await gameRef.get()).val();
        if(!game||game.status!=="published") return res.status(404).json({success:false,error:"Game not found."});
        // Each actual open gets a unique visit ID. Retries across backup servers
        // reuse that ID, so one visit cannot be counted more than once.
        const visitId=String(req.body?.visitId||crypto.randomUUID()).slice(0,80);
        if(!/^[A-Za-z0-9_-]{8,80}$/.test(visitId)) return res.status(400).json({success:false,error:"Invalid game visit ID."});
        const visitRef=firebaseAdmin.database().ref("gameViewVisits/"+id+"/"+user.uid+"/"+visitId);
        const result=await visitRef.transaction(value=>value===null?Date.now():undefined);
        if(result.committed) await gameRef.child("views").transaction(v=>(Number(v)||0)+1);
        return res.set("Cache-Control","no-store").json({success:true,counted:result.committed});
    } catch(error) { return res.status(error.httpStatus||500).json({success:false,error:error.message||"Could not record view."}); }
});
app.post("/games/:gameId/vote", async (req,res) => {
    try {
        const user=await getBearerUser(req), id=String(req.params.gameId||""), vote=String(req.body?.vote||"");
        if(!["like","dislike","none"].includes(vote)) return res.status(400).json({success:false,error:"Vote must be like, dislike, or none."});
        const gameRef=firebaseAdmin.database().ref("games/"+id), game=(await gameRef.get()).val();
        if(!game||game.status!=="published") return res.status(404).json({success:false,error:"Game not found."});
        const voteRef=firebaseAdmin.database().ref("gameVotes/"+id+"/"+user.uid);
        const oldSnap=await voteRef.get(), old=oldSnap.val()||null, next=vote==="none"?null:vote;
        if(old!==next){
            if(next===null) await voteRef.remove(); else await voteRef.set(next);
            const dl=(next==="like"?1:0)-(old==="like"?1:0), dd=(next==="dislike"?1:0)-(old==="dislike"?1:0);
            await gameRef.transaction(g=>{if(!g)return g;g.likes=Math.max(0,(Number(g.likes)||0)+dl);g.dislikes=Math.max(0,(Number(g.dislikes)||0)+dd);return g;});
        }
        return res.json({success:true,vote:next});
    } catch(error) { return res.status(error.httpStatus||500).json({success:false,error:error.message||"Could not save vote."}); }
});
app.get("/games/:gameId/comments", async (req,res) => {
    try {
        await getBearerUser(req);
        const id=String(req.params.gameId||"");
        const game=(await firebaseAdmin.database().ref("games/"+id).get()).val();
        if(!game||game.status!=="published")return res.status(404).json({success:false,error:"Game not found."});
        const comments=(await firebaseAdmin.database().ref("gameComments/"+id).get()).val()||{};
        return res.set("Cache-Control","no-store").json({success:true,comments});
    }catch(error){return res.status(error.httpStatus||(error.message==="Sign in is required."?401:500)).json({success:false,error:error.message||"Could not load comments."});}
});
app.post("/games/:gameId/comments", async (req,res) => {
    try {
        const user=await getBearerUser(req), id=String(req.params.gameId||""), text=String(req.body?.text||"").trim();
        if(!text||text.length>1000) return res.status(400).json({success:false,error:"Comment must be 1–1,000 characters."});
        if(!await acceptSocialPost(user.uid))return res.status(429).json({success:false,error:"Please wait before posting another comment."});
        const game=(await firebaseAdmin.database().ref("games/"+id).get()).val();
        if(!game||game.status!=="published") return res.status(404).json({success:false,error:"Game not found."});
        const channels=(await firebaseAdmin.database().ref("channels").get()).val()||{};
        const channelEntry=Object.entries(channels).find(([,channel])=>channel&&String(channel.ownerId||"")===String(user.uid)&&channel.terminated!==true);
        const channel=channelEntry?channelEntry[1]:null;
        const comment={
            uid:user.uid,
            author:String(channel?.name||channel?.username||user.name||"ThoVid user").slice(0,80),
            channelId:channelEntry?String(channelEntry[0]):"",
            channelName:String(channel?.name||channel?.username||user.name||"ThoVid user").slice(0,80),
            profilePic:String(channel?.profilePic||channel?.profilePicture||channel?.avatar||"").slice(0,2048),
            profilePicDriveFileId:String(channel?.profilePicDriveFileId||"").slice(0,256),
            text,createdAt:Date.now()
        };
        const ref=firebaseAdmin.database().ref("gameComments/"+id).push();await ref.set(comment);
        return res.status(201).json({success:true,id:ref.key,comment});
    } catch(error) { return res.status(error.httpStatus||500).json({success:false,error:error.message||"Could not post comment."}); }
});

app.post("/games/:gameId/ban-delete", async (req,res) => {
    try {
        if (!firebaseAdminReady) return res.status(503).json({success:false,error:"Firebase Admin is not configured."});
        const moderator=await getBearerUser(req);
        if (!(await isAuthorizedMediaDeleter(moderator))) {
            return res.status(403).json({success:false,error:"Moderator access required."});
        }

        const id=String(req.params.gameId||"").trim();
        if (!validThoVidGameId(id)) {
            return res.status(400).json({success:false,error:"Invalid game ID."});
        }

        const db=firebaseAdmin.database();
        const gameRef=db.ref("games/"+id);
        const gameSnap=await gameRef.get();
        if (!gameSnap.exists()) return res.status(404).json({success:false,error:"Game record was not found."});
        const game=gameSnap.val()||{};
        const driveFileId=String(game.driveFileId||"").trim();

        // Verify the Drive file belongs to this exact ThoVid game before deleting it.
        if (driveFileId) {
            if (!validFileId(driveFileId)) return res.status(409).json({success:false,error:"The game's Google Drive file ID is invalid; Firebase data was kept safe."});
            const d=await getDrive();
            try {
                const meta=(await d.files.get({fileId:driveFileId,fields:"id,appProperties"})).data;
                if (String(meta.appProperties?.thovidGameId||"")!==id) {
                    return res.status(409).json({success:false,error:"The Google Drive file could not be verified as belonging to this game; nothing was deleted."});
                }
                await d.files.delete({fileId:driveFileId});
            } catch(error) {
                if (statusOf(error)!==404) throw error;
                // A missing Drive file is already deleted; continue cleaning its database records.
            }
        }

        // The ThoVid Games folder is shared by all games, so delete only this game's file.
        const updates={};
        for (const path of ["games/"+id,"gameViews/"+id,"gameVotes/"+id,"gameComments/"+id]) updates[path]=null;
        await db.ref().update(updates);

        return res.set("Cache-Control","no-store").json({success:true,deleted:true,driveFileDeleted:!!driveFileId,gameId:id});
    } catch(error) {
        console.error("THOVID GAME BAN/DELETE ERROR:",error.message);
        return res.status(error.httpStatus||(error.message==="Sign in is required."?401:500)).json({success:false,error:error.message||"Could not ban and delete this game."});
    }
});

app.delete("/games/:gameId", async (req,res) => {
    try {
        if (!firebaseAdminReady) return res.status(503).json({success:false,error:"Firebase Admin is not configured."});
        const user=await getBearerUser(req);
        if (!(await requireActivePremium(user.uid))) return res.status(403).json({success:false,error:"An active ThoVid Premium membership is required to delete your published games."});
        const id=String(req.params.gameId||"").trim();
        if (!validThoVidGameId(id)) return res.status(400).json({success:false,error:"Invalid game ID."});
        const db=firebaseAdmin.database(), gameRef=db.ref("games/"+id), snap=await gameRef.get();
        if (!snap.exists()) return res.status(404).json({success:false,error:"Game not found."});
        const game=snap.val()||{};
        if (String(game.ownerId||"")!==String(user.uid)) return res.status(403).json({success:false,error:"You can only delete games you uploaded."});
        const driveFileId=String(game.driveFileId||"").trim();
        if (driveFileId) {
            if (!validFileId(driveFileId)) return res.status(409).json({success:false,error:"Invalid Google Drive file ID; game data was kept safe."});
            const d=await getDrive();
            try {
                const meta=(await d.files.get({fileId:driveFileId,fields:"id,appProperties"})).data;
                if (String(meta.appProperties?.thovidGameId||"")!==id) return res.status(409).json({success:false,error:"Could not verify this Google Drive file belongs to your game; nothing was deleted."});
                await d.files.delete({fileId:driveFileId});
            } catch(error) { if(statusOf(error)!==404) throw error; }
        }
        const updates={};
        for(const path of ["games/"+id,"gameViews/"+id,"gameVotes/"+id,"gameComments/"+id])updates[path]=null;
        await db.ref().update(updates);
        return res.set("Cache-Control","no-store").json({success:true,deleted:true,gameId:id});
    } catch(error) {
        console.error("THOVID OWNER GAME DELETE ERROR:",error.message);
        return res.status(error.httpStatus||(error.message==="Sign in is required."?401:500)).json({success:false,error:error.message||"Could not delete your game."});
    }
});


app.post("/forums/groups/:group/posts/:postId/vote", async (req,res) => {
    try {
        if (!firebaseAdminReady) return res.status(503).json({success:false,error:"Firebase Admin is not configured."});
        const user=await getBearerUser(req);
        const group=String(req.params.group||""), postId=String(req.params.postId||"");
        const allowedGroups=new Set(["bugs-and-glitches","feature-requests","questions-and-help","general-discussion","video-ideas","creator-support","channel-feedback","livestreams","games","premium","site-updates","account-help","safety-moderation","playlists","off-topic"]);
        const vote=String(req.body?.vote||"");
        if(!allowedGroups.has(group)||!postId||postId.includes("/")||postId==="."||postId===".."||!["like","dislike"].includes(vote)) {
            return res.status(400).json({success:false,error:"Invalid forum post vote."});
        }
        const postRef=firebaseAdmin.database().ref("forums/groups/"+group+"/posts/"+postId);
        const postSnap=await postRef.get();
        if(!postSnap.exists())return res.status(404).json({success:false,error:"Forum post not found."});
        const voteRef=postRef.child("votes/"+user.uid);
        const result=await voteRef.transaction(current=>current===vote?null:vote);
        const votesSnap=await postRef.child("votes").get();
        const votes=Object.values(votesSnap.val()||{});
        return res.set("Cache-Control","no-store").json({success:true,vote:result.snapshot.val()||null,likes:votes.filter(value=>value==="like").length,dislikes:votes.filter(value=>value==="dislike").length});
    } catch(error) {
        console.error("THOVID FORUM POST VOTE ERROR:",error.message);
        return res.status(error.httpStatus||(error.message==="Sign in is required."?401:500)).json({success:false,error:error.message||"Could not save forum post vote."});
    }
});

app.delete("/forums/groups/:group/posts/:postId", async (req,res) => {
    try {
        if (!firebaseAdminReady) return res.status(503).json({success:false,error:"Firebase Admin is not configured."});
        const user=await getBearerUser(req);
        const group=String(req.params.group||""), postId=String(req.params.postId||"");
        const allowedGroups=new Set(["bugs-and-glitches","feature-requests","questions-and-help","general-discussion","video-ideas","creator-support","channel-feedback","livestreams","games","premium","site-updates","account-help","safety-moderation","playlists","off-topic"]);
        if(!allowedGroups.has(group)||!postId||postId.includes("/")||postId==="."||postId==="..")return res.status(400).json({success:false,error:"Invalid forum post."});
        const postRef=firebaseAdmin.database().ref("forums/groups/"+group+"/posts/"+postId);
        const snap=await postRef.get();
        if(!snap.exists())return res.status(404).json({success:false,error:"Forum post not found."});
        const post=snap.val()||{};
        const isOwner=String(post.authorUid||"")===String(user.uid);
        const isModerator=await isAuthorizedMediaDeleter(user);
        if(!isOwner&&!isModerator)return res.status(403).json({success:false,error:"You can only delete your own forum posts."});
        await postRef.remove();
        return res.set("Cache-Control","no-store").json({success:true,deleted:true,group,postId});
    } catch(error) {
        console.error("THOVID FORUM POST DELETE ERROR:",error.message);
        return res.status(error.httpStatus||(error.message==="Sign in is required."?401:500)).json({success:false,error:error.message||"Could not delete forum post."});
    }
});
// -------------------- END THOVID GAMES --------------------

// Account deletion is a two-stage, owner-authenticated operation.
// Each upload server deletes ONLY its own Drive files. A database marker ensures
// the finalizing server never removes Firebase Auth before the media cleanup.
function requireRecentSignIn(user) {
    const signedAt = Number(user.auth_time || 0) * 1000;
    if (!signedAt || Date.now() - signedAt > 5 * 60 * 1000) {
        const e = new Error("Please sign in again, then retry account deletion.");
        e.httpStatus = 401;
        throw e;
    }
}

app.post(["/moderation/apply-content-action","/v2/moderation/apply-content-action"], async (req, res) => {
    try {
        if (!firebaseAdminReady) {
            return res.status(503).json({success:false,error:"Firebase Admin is not configured on this server."});
        }
        const moderator = await getBearerUser(req);
        if (!(await isAuthorizedMediaDeleter(moderator))) {
            return res.status(403).json({success:false,error:"Moderator access required."});
        }
        const type = String(req.body?.type || "");
        const target = String(req.body?.target || "").trim();
        const action = String(req.body?.action || "");
        const reason = String(req.body?.reason || "").trim().slice(0,2000);
        if (!["video","channel"].includes(type) || !/^[A-Za-z0-9_-]{1,128}$/.test(target)) {
            return res.status(400).json({success:false,error:"Invalid moderation target."});
        }
        if (!reason) return res.status(400).json({success:false,error:"A moderation reason is required."});
        if ((type === "video" && action !== "remove") ||
            (type === "channel" && !["ban","terminate"].includes(action))) {
            return res.status(400).json({success:false,error:"Invalid moderation action."});
        }

        const db = firebaseAdmin.database();
        const targetRef = db.ref(type === "video" ? "videos/" + target : "channels/" + target);
        const targetSnap = await targetRef.get();
        if (!targetSnap.exists()) return res.status(404).json({success:false,error:"That content no longer exists."});
        const item = targetSnap.val() || {};
        if (item.terminated === true) return res.status(409).json({success:false,error:"That content is already terminated."});
        if (item.banned === true && Number(item.ban?.expiresAt || 0) > Date.now()) {
            return res.status(409).json({success:false,error:"That content is already banned."});
        }

        const now = Date.now();
        const updates = {};
        let matchedVideos = 0;
        if (type === "video") {
            if (!item.driveFileId) throw Error("Missing Drive file ID. Video kept for review.");
            await deleteDriveAssetsForVideo(item);
            updates["videos/" + target] = null;
            updates["videoComments/" + target] = null;
            const reportsSnap = await db.ref("videoReports").get();
            for (const [reportId, report] of Object.entries(reportsSnap.val() || {})) {
                if (report?.videoId === target) updates["videoReports/" + reportId] = null;
            }
            if (item.ownerId) {
                updates["moderationBans/" + item.ownerId + "/" + target] = {
                    type:"video", reason, days:0, createdAt:now, expiresAt:0,
                    moderatorUid:moderator.uid, moderatorEmail:moderator.email || "",
                    videoTitle:item.title || "Untitled"
                };
            }
        } else if (action === "ban") {
            const days = Number(req.body?.days);
            if (!Number.isInteger(days) || days < 1 || days > 3650) {
                return res.status(400).json({success:false,error:"Ban days must be a whole number between 1 and 3650."});
            }
            updates["channels/" + target + "/banned"] = true;
            updates["channels/" + target + "/ban"] = {
                type:"channel", reason, days, createdAt:now, expiresAt:now + days * 86400000,
                moderatorUid:moderator.uid, moderatorEmail:moderator.email || ""
            };
            if (item.ownerId) {
                updates["premiumEntitlements/" + item.ownerId + "/active"] = false;
                updates["premiumEntitlements/" + item.ownerId + "/status"] = "REVOKED";
                updates["premiumEntitlements/" + item.ownerId + "/revokedAt"] = now;
                updates["premiumEntitlements/" + item.ownerId + "/revokedBy"] = moderator.uid;
                updates["premiumEntitlements/" + item.ownerId + "/revokedReason"] = "account-banned";
                updates["premiumEntitlements/" + item.ownerId + "/updatedAt"] = now;
            }
        } else {
            if (!item.ownerId) return res.status(409).json({success:false,error:"This channel has no owner UID. Cannot safely terminate this account."});
            updates["channels/" + target + "/banned"] = null;
            updates["channels/" + target + "/ban"] = null;
            updates["channels/" + target + "/terminated"] = true;
            updates["channels/" + target + "/terminationReason"] = reason;
            updates["channels/" + target + "/terminatedAt"] = now;
            updates["channels/" + target + "/terminatedBy"] = moderator.uid;
            updates["channels/" + target + "/terminationByEmail"] = moderator.email || "";
            updates["premiumEntitlements/" + item.ownerId + "/active"] = false;
            updates["premiumEntitlements/" + item.ownerId + "/status"] = "REVOKED";
            updates["premiumEntitlements/" + item.ownerId + "/revokedAt"] = now;
            updates["premiumEntitlements/" + item.ownerId + "/revokedBy"] = moderator.uid;
            updates["premiumEntitlements/" + item.ownerId + "/revokedReason"] = "account-terminated";
            updates["premiumEntitlements/" + item.ownerId + "/updatedAt"] = now;
            const videosSnap = await db.ref("videos").get();
            for (const [videoId, video] of Object.entries(videosSnap.val() || {})) {
                if (!video) continue;
                if (String(video.channelId || "") !== target && String(video.ownerId || "") !== String(item.ownerId)) continue;
                updates["videos/" + videoId + "/terminated"] = true;
                updates["videos/" + videoId + "/terminatedAt"] = now;
                updates["videos/" + videoId + "/terminationReason"] = reason;
                matchedVideos++;
            }
        }

        if (item.ownerId) {
            const noticeKey = db.ref("users/" + item.ownerId + "/notifications").push().key;
            const terminated = type === "channel" && action === "terminate";
            updates["users/" + item.ownerId + "/notifications/" + noticeKey] = {
                title:type === "video" ? "Your video was removed" : (terminated ? "Your channel and account were terminated" : "Channel banned"),
                message:type === "video"
                    ? "Your video '" + (item.title || "Untitled") + "' was permanently removed. Reason: " + reason
                    : (terminated
                        ? "Your channel and account have been terminated. A moderator may manually delete the account data. Reason: " + reason
                        : "Your channel was banned for " + Number(req.body.days) + " days. After the ban ends, you must accept the Terms of Service before using ThoVid again. Reason: " + reason),
                type:"takedown", videoId:"", channelId:target,
                videoTitle:type === "video" ? (item.title || "Untitled") : "",
                reason, senderUid:moderator.uid, senderChannelId:"", createdAt:now, read:false
            };
        }

        updates["moderationEvents/"+db.ref().push().key]={actor:moderator.uid,action:type+" "+action,target,now};
        await db.ref().update(updates);
        let artworkWarning = "";
        if (type === "channel" && action === "terminate") {
            try {
                await deleteChannelArtwork(target, item);
                await targetRef.update({profilePic:null,profilePicDriveFileId:null,profilePicDriveFolderId:null,
                    banner:null,bannerDriveFileId:null,bannerDriveFolderId:null});
            } catch (cleanupError) {
                console.error("TERMINATED CHANNEL ARTWORK CLEANUP:", cleanupError.message);
                artworkWarning = " Channel termination succeeded, but artwork cleanup needs retry: " + cleanupError.message;
            }
        }
        return res.json({success:true,action,type,target,matchedVideos,artworkWarning});
    } catch (error) {
        console.error("MODERATION ACTION ERROR:", error.message);
        return res.status(error.httpStatus || (error.message === "Sign in is required." ? 401 : 500))
            .json({success:false,error:error.message || "Could not complete moderation action."});
    }
});

// Moderator-only permanent removal for a terminated ThoVid account.
// This runs on the currently active server and cleans media from any historical
// upload host, provided this server is configured with the same Google Drive account.
app.post(["/moderation/delete-terminated-account","/v2/moderation/delete-terminated-account"], async (req,res) => {
    try {
        if (!firebaseAdminReady) {
            return res.status(503).json({success:false,error:"Firebase Admin is not configured on this server."});
        }

        const moderator = await getBearerUser(req);
        if (!(await isAuthorizedMediaDeleter(moderator))) {
            return res.status(403).json({success:false,error:"Moderator access required."});
        }

        const channelId = String(req.body?.channelId || "").trim();
        if (!channelId || channelId.includes("/") || channelId.includes(".")) {
            return res.status(400).json({success:false,error:"Invalid terminated channel ID."});
        }

        const db = firebaseAdmin.database();
        const [targetSnap,channelsSnap,videosSnap,reportsSnap,liveSnap,activeLiveSnap,liveChatsSnap,commentsSnap,channelLikesSnap] =
            await Promise.all([
                db.ref("channels").child(channelId).get(),
                db.ref("channels").get(),
                db.ref("videos").get(),
                db.ref("videoReports").get(),
                db.ref("liveStreams").get(),
                db.ref("activeLiveStreams").get(),
                db.ref("liveChats").get(),
                db.ref("videoComments").get(),
                db.ref("channelLikes").get()
            ]);

        if (!targetSnap.exists()) {
            return res.status(404).json({success:false,error:"Terminated channel was not found. It may already have been deleted."});
        }
        const targetChannel = targetSnap.val() || {};
        if (targetChannel.terminated !== true) {
            return res.status(409).json({success:false,error:"Only terminated channels can be permanently deleted."});
        }

        const ownerUid = String(targetChannel.ownerId || "");
        if (!ownerUid) {
            return res.status(409).json({success:false,error:"The terminated channel has no owner UID; deletion was stopped."});
        }

        let targetAuthUser = null;
        try {
            targetAuthUser = await firebaseAdmin.auth().getUser(ownerUid);
        } catch (authLookupError) {
            if (authLookupError.code !== "auth/user-not-found") throw authLookupError;
        }
        if (String(targetAuthUser?.email || "").toLowerCase() === "thomaxthan4@gmail.com") {
            return res.status(403).json({success:false,error:"The primary ThoVid administrator account is protected from moderator deletion."});
        }

        const channels = channelsSnap.val() || {};
        const videos = videosSnap.val() || {};
        const reports = reportsSnap.val() || {};
        const liveStreams = liveSnap.val() || {};
        const activeLiveStreams = activeLiveSnap.val() || {};
        const allComments = commentsSnap.val() || {};
        const channelLikes = channelLikesSnap.val() || {};

        const ownedChannelIds = new Set(
            Object.entries(channels)
                .filter(([id,c]) => c && c.ownerId === ownerUid)
                .map(([id]) => id)
        );
        ownedChannelIds.add(channelId);

        const ownedVideos = Object.entries(videos).filter(([id,v]) =>
            v && (v.ownerId === ownerUid || ownedChannelIds.has(String(v.channelId || "")))
        );
        const ownedVideoIds = new Set(ownedVideos.map(([id]) => id));

        const updates = {};

        // Remove this user's likes/dislikes from videos owned by other creators.
        // Keep the public counters consistent with the removed reaction records.
        for (const [videoId,video] of Object.entries(videos)) {
            if (!video || ownedVideoIds.has(videoId)) continue;
            for (const [mapName,countName] of [["likedBy","likes"],["dislikedBy","dislikes"]]) {
                const reactionMap = video[mapName];
                if (reactionMap && Object.prototype.hasOwnProperty.call(reactionMap,ownerUid)) {
                    updates["videos/"+videoId+"/"+mapName+"/"+ownerUid] = null;
                    updates["videos/"+videoId+"/"+countName] = Math.max(0,Number(video[countName] || 0)-1);
                }
            }
        }

        // Delete all owned video media and the dedicated channel artwork folders
        // before removing Firebase records. If Drive cleanup fails, preserve the
        // account records so a moderator can retry the permanent deletion.
        // Process every accessible item on this host. The next host can
        // finish a mixed account without repeating successful deletes.
        let pending=null;
        for (const [,video] of ownedVideos) {
            try { await deleteDriveAssetsForVideo(video); }
            catch(error) { pending=error; }
        }
        for (const ownedChannelId of ownedChannelIds) {
            try { await deleteChannelArtwork(ownedChannelId,channels[ownedChannelId] || {}); }
            catch(error) { pending=error; }
        }
        if (pending) throw pending;

        const ownedLiveIds = new Set();
        for (const [id,session] of Object.entries(liveStreams)) {
            if (session?.ownerId === ownerUid) ownedLiveIds.add(id);
        }
        for (const [id,session] of Object.entries(activeLiveStreams)) {
            if (session?.ownerId === ownerUid) ownedLiveIds.add(id);
        }

        for (const id of ownedChannelIds) {
            updates["channels/"+id] = null;
            updates["communityPosts/"+id] = null;
            updates["channelLikes/"+id] = null;
        }
        // Remove this user's channel likes elsewhere and keep channel like totals in sync.
        for (const [likedChannelId,likers] of Object.entries(channelLikes)) {
            if (ownedChannelIds.has(likedChannelId) || !likers || !Object.prototype.hasOwnProperty.call(likers,ownerUid)) continue;
            updates["channelLikes/"+likedChannelId+"/"+ownerUid] = null;
            const channel = channels[likedChannelId];
            if (channel) {
                updates["channels/"+likedChannelId+"/likes"] = Math.max(0,Number(channel.likes || 0)-1);
            }
        }
        for (const [videoId] of ownedVideos) {
            updates["videos/"+videoId] = null;
            updates["videoComments/"+videoId] = null;
            updates["aiScanStatus/"+videoId] = null;
        }

        // Remove this user's comments/replies from videos belonging to other creators.
        for (const [videoId,videoComments] of Object.entries(allComments)) {
            if (ownedVideoIds.has(videoId) || !videoComments || typeof videoComments !== "object") continue;
            for (const [commentId,comment] of Object.entries(videoComments)) {
                if (!comment || typeof comment !== "object") continue;
                if (comment.uid === ownerUid) {
                    updates["videoComments/"+videoId+"/"+commentId] = null;
                    continue;
                }
                for (const [replyId,reply] of Object.entries(comment.replies || {})) {
                    if (reply?.uid === ownerUid) {
                        updates["videoComments/"+videoId+"/"+commentId+"/replies/"+replyId] = null;
                    }
                }
            }
        }

        for (const [reportId,report] of Object.entries(reports)) {
            if (report?.channelId === channelId || ownedVideoIds.has(String(report?.videoId || "")) ||
                report?.uid === ownerUid || report?.userId === ownerUid ||
                report?.reporterUid === ownerUid) {
                updates["videoReports/"+reportId] = null;
            }
        }

        for (const id of ownedLiveIds) {
            updates["liveStreams/"+id] = null;
            updates["activeLiveStreams/"+id] = null;
            updates["liveChats/"+id] = null;
            const room = liveRooms.get(id);
            if (room) {
                if (room.publisher?.ws) try { room.publisher.ws.close(); } catch {}
                for (const viewer of room.viewers.values()) try { viewer.ws.close(); } catch {}
                liveRooms.delete(id);
            }
        }

        // Remove this user's messages from any remaining live-chat rooms.
        for (const [streamId,messages] of Object.entries(liveChatsSnap.val() || {})) {
            if (ownedLiveIds.has(streamId) || !messages || typeof messages !== "object") continue;
            for (const [messageId,message] of Object.entries(messages)) {
                if (message?.uid === ownerUid) {
                    updates["liveChats/"+streamId+"/"+messageId] = null;
                }
            }
        }

        updates["users/"+ownerUid] = null;
        updates["accountLogins/"+ownerUid]=null;updates["postLimits/"+ownerUid]=null;
        updates["moderationBans/"+ownerUid] = null;
        updates["moderators/"+ownerUid] = null;
        updates["drafts/"+ownerUid] = null;
        updates["accountDeletionProgress/"+ownerUid] = null;

        // Delete Auth before the final DB update. If the DB update fails, the
        // still-present terminated channel lets a moderator safely retry.
        try {
            await firebaseAdmin.auth().deleteUser(ownerUid);
        } catch (authDeleteError) {
            if (authDeleteError.code !== "auth/user-not-found") throw authDeleteError;
        }

        await db.ref().update(updates);

        res.set("Cache-Control","no-store").json({
            success:true,
            deleted:true,
            deletedUid:ownerUid,
            deletedChannels:ownedChannelIds.size,
            deletedVideos:ownedVideos.length,
            deletedLiveStreams:ownedLiveIds.size,
            firebaseAuthDeleted:true
        });
    } catch (error) {
        console.error("MODERATOR ACCOUNT DELETE ERROR:",error);
        res.status(error.httpStatus || 500).json({
            success:false,
            error:error.message || "Could not delete the terminated account."
        });
    }
});

app.post("/account/delete-media", async (req,res) => {
    try {
        if (!firebaseAdminReady) return res.status(503).json({success:false,error:"Firebase Admin is not configured."});
        const user = await getBearerUser(req);
        requireRecentSignIn(user);
        const db = firebaseAdmin.database();
        const snap = await db.ref("videos").get();
        const ownVideos = Object.entries(snap.val() || {}).filter(([,v]) =>
            v?.ownerId === user.uid && v?.driveFileId);
        let removed = 0;
        for (const [id,v] of ownVideos) {
            const marker = db.ref("accountDeletionProgress").child(user.uid).child("files").child(id);
            if ((await marker.get()).val() === true) continue;
            await deleteDriveAssetsForVideo(v);
            await marker.set(true);
            removed++;
        }
        res.set("Cache-Control","no-store").json({success:true,removed,processed:ownVideos.length});
    } catch(e) {
        console.error("ACCOUNT MEDIA DELETE ERROR:",e);
        res.status(e.httpStatus || 500).json({success:false,error:e.message || "Media cleanup failed."});
    }
});

app.post("/account/finalize-delete", async(req,res) => {
    try {
        if (!firebaseAdminReady) return res.status(503).json({success:false,error:"Firebase Admin is not configured."});
        const user = await getBearerUser(req);
        requireRecentSignIn(user);
        const db = firebaseAdmin.database();
        const [videosSnap,channelsSnap,progressSnap] = await Promise.all([
            db.ref("videos").get(),db.ref("channels").get(),
            db.ref("accountDeletionProgress").child(user.uid).child("files").get()
        ]);
        const videos = videosSnap.val() || {};
        const channels = channelsSnap.val() || {};
        const progress = progressSnap.val() || {};
        const ownedVideos = Object.entries(videos).filter(([,v]) => v?.ownerId === user.uid);
        for (const [id,v] of ownedVideos) {
            if (v.driveFileId && progress[id] !== true) {
                return res.status(409).json({success:false,error:"Uploaded files must be deleted on their hosting servers before account removal."});
            }
        }
        const updates = {};
        const channelsOwned = new Set();
        for (const [id,c] of Object.entries(channels)) {
            if (c?.ownerId === user.uid) {
                await deleteChannelArtwork(id,c);
                channelsOwned.add(id);updates["channels/"+id] = null;
                updates["communityPosts/"+id] = null;
                updates["channelLikes/"+id] = null;
            }
        }
        for (const [id] of ownedVideos) {
            updates["videos/"+id] = null;
            updates["videoComments/"+id] = null;
        }
        // Remove live sessions and stop any rooms belonging to the user.
        const liveSnap = await db.ref("liveStreams").get();
        for (const [id,session] of Object.entries(liveSnap.val() || {})) {
            if (session?.ownerId !== user.uid) continue;
            updates["liveStreams/"+id] = null;
            const room = liveRooms.get(id);
            if (room) {
                if (room.publisher?.ws) try { room.publisher.ws.close(); } catch {}
                for (const viewer of room.viewers.values()) try { viewer.ws.close(); } catch {}
                liveRooms.delete(id);
            }
        }
        updates["users/"+user.uid] = null;
        updates["accountLogins/"+user.uid]=null;updates["postLimits/"+user.uid]=null;
        // Delete DB first; a retry can still finish Auth cleanup if interrupted.
        await db.ref().update(updates);
        await firebaseAdmin.auth().deleteUser(user.uid);
        try { await db.ref("accountDeletionProgress").child(user.uid).remove(); }
        catch (cleanupError) { console.warn("Deletion progress cleanup:", cleanupError.message); }
        res.set("Cache-Control","no-store").json({success:true,deleted:true});
    } catch(e) {
        console.error("ACCOUNT FINALIZE ERROR:",e);
        res.status(e.httpStatus || 500).json({success:false,error:e.message || "Account cleanup failed."});
    }
});

function getLiveIceServers() {
    const fallback = [
        { urls: "stun:stun.l.google.com:19302" },
        { urls: "stun:stun.cloudflare.com:3478" },
        { urls: "stun:global.stun.twilio.com:3478" }
    ];
    if (!process.env.LIVE_ICE_SERVERS_JSON) return fallback;
    try {
        const parsed = JSON.parse(process.env.LIVE_ICE_SERVERS_JSON);
        if (!Array.isArray(parsed) || !parsed.length) return fallback;
        return parsed.filter(item => item && item.urls);
    } catch (error) {
        console.warn("LIVE_ICE_SERVERS_JSON is invalid; using public STUN only:", error.message);
        return fallback;
    }
}

app.get("/live/config", (req, res) => {
    res.set("Cache-Control", "no-store");
    res.json({
        enabled: firebaseAdminReady,
        signalingPath: LIVE_WS_PATH,
        whip: firebaseAdminReady,
        obsHttp: firebaseAdminReady,
        obsVersion: 3,
        obsKeyLifetimeSeconds: 86400,
        maxViewers: MAX_LIVE_VIEWERS,
        transport: "WebRTC peer-to-peer",
        iceServers: getLiveIceServers(),
        message: firebaseAdminReady
            ? "WebRTC signaling is configured. TURN credentials are required for networks that block direct peer connections."
            : "Configure Firebase Admin environment variables in Render."
    });
});


// ---------------- THOVID_DURABLE_LIVE_RECORDING_V1 ----------------
// Store MediaRecorder fragments privately in Drive during the broadcast.
// The Render process assembles and converts them after the browser finishes.
const liveRecordingChunkUpload = multer({
    storage: multer.memoryStorage(),
    limits: { fileSize: 12 * 1024 * 1024, files: 1, fields: 4, parts: 5 }
});
const liveRecordingWorkers = new Set();
// Queue v2 uses a Firebase lease, not an instance-local Set, as the authority.
// New state names are deliberately not picked up by old workers' startup scan.
const LIVE_QUEUE_VERSION = 9;
const LIVE_AUTO_RECOVERY_VERSION = 3;
function normalizedLiveMime(value){
    const mime=String(value||"").trim().toLowerCase().split(";")[0];
    return mime==="video/mp4"||mime==="video/webm"?mime:"";
}
function declaredLiveMime(req){return normalizedLiveMime(req.body?.mimeType)||normalizedLiveMime(req.file?.mimetype);}
function detectLiveContainer(file){
    const fd=fs.openSync(file,"r");
    try{
        const header=Buffer.alloc(32),length=fs.readSync(fd,header,0,header.length,0);
        if(length>=8&&header.toString("ascii",4,8)==="ftyp")return "video/mp4";
        if(length>=4&&header.readUInt32BE(0)===0x1a45dfa3)return "video/webm";
        return "";
    }finally{fs.closeSync(fd);}
}
const LIVE_RENDER_LEASE_MS = 180000;
const LIVE_RENDER_HEARTBEAT_MS = 15000;
const LIVE_WORKER_INSTANCE=crypto.randomBytes(12).toString('hex');
const activeRenderLeases=new Map();
let liveWorkerDraining=false;
const LIVE_LEGACY_RENDER_GRACE_MS = 6 * 60 * 60 * 1000;
const LIVE_RENDER_MAX_RETRIES = 8;
const LIVE_RENDER_HOST = String(process.env.RENDER_EXTERNAL_HOSTNAME || process.env.RENDER_SERVICE_ID || "local");
// Recover a demonstrably expired lease, never infer a crash from slow encoding.
function expiredLiveWorker(job,now=Date.now()){
    if(!job||!["rendering","pausing"].includes(job.status))return false;
    const expiration=Number(job.renderLease?.expiresAt||0);
    if(expiration>0)return expiration<=now;
    return Number(job.queueVersion||0)>=2&&Number(job.updatedAt||job.processingStartedAt||0)>0&&now-Number(job.updatedAt||job.processingStartedAt)>=LIVE_RENDER_LEASE_MS;
}
function recoverExpiredLiveWorker(job,now=Date.now()){
    if(job===null)return null;
    if(!expiredLiveWorker(job,now))return;
    const paused=job.status==="pausing"||job.pauseRequested===true;
    const count=Number(job.retryCount||0)+(paused?0:1);
    const missingCount=!validExpectedLiveCount(Number(job.chunkCount));
    const needsAttention=count>=LIVE_RENDER_MAX_RETRIES||missingCount;
    const reason=job.shutdownNotice?.instance&&job.shutdownNotice.instance===job.renderLease?.instance?job.shutdownNotice.reason:job.renderLease?.expiresAt?"Worker lease expired: no successful heartbeat before its deadline.":"Recording worker released or lost its lease before finishing.";
    const event={at:now,worker:String(job.renderWorker||job.renderLease?.worker||"unknown"),stage:String(job.stage||"unknown"),expiredAt:Number(job.renderLease?.expiresAt||0)||null,heartbeatAt:Number(job.renderLease?.heartbeatAt||0)||null,instance:job.renderLease?.instance||null,reason};
    return {...job,queueVersion:LIVE_QUEUE_VERSION,autoRecoveryVersion:LIVE_AUTO_RECOVERY_VERSION,
        status:paused?"paused":needsAttention?"needs-attention":"retry-wait",
        stage:paused?"paused":needsAttention?"needs-attention":"retry-wait",
        renderLease:null,pauseRequested:false,etaSeconds:null,progressMeasuredAt:null,updatedAt:now,
        ...(paused?{pausedAt:now}:{retryCount:count,retryAt:needsAttention?0:now+15000,workerRecoveryCount:Number(job.workerRecoveryCount||0)+1}),
        lastWorkerRecovery:event,error:paused?null:reason+(missingCount?" Expected segment count is missing; recovery requires the final count.":"")};
}
let expiredLiveScanRunning=false;
async function scanExpiredLiveWorkers(){
    if(!firebaseAdminReady||expiredLiveScanRunning||liveWorkerDraining)return;
    expiredLiveScanRunning=true;
    let recovered=false;
    try{
        const ref=firebaseAdmin.database().ref("liveRecordings");
        const [rendering,pausing]=await Promise.all([ref.orderByChild("status").equalTo("rendering").get(),ref.orderByChild("status").equalTo("pausing").get()]);
        const jobs={...(rendering.val()||{}),...(pausing.val()||{})};
        for(const [id,job] of Object.entries(jobs)){
            if(!validLiveId(id)||!expiredLiveWorker(job))continue;
            const result=await liveRecordingRef(id).transaction(current=>recoverExpiredLiveWorker(current),undefined,false);
            if(result.committed&&result.snapshot.val()?.lastWorkerRecovery?.at){recovered=true;console.warn("LIVE WORKER RECOVERED:",id,result.snapshot.val().status);}
        }
    }catch(error){console.warn("Expired recording worker scan:",error.message);}
    finally{expiredLiveScanRunning=false;}
    if(recovered)scheduleLiveQueueScan(15000);
}
// Keep diagnostics and eligibility identical so a skipped claim never looks
// like a conversion failure. A cache preference is finite, not an exclusive server.
function liveQueueBlock(job,now=Date.now()){
    if(liveWorkerDraining)return {reason:"Server draining"};
    if(!job)return {reason:"Recording not found"};
    if(job.pauseRequested||["paused","pausing","deleting","delete-failed"].includes(job.status))return {reason:"Paused or deleting"};
    if(!validExpectedLiveCount(Number(job.chunkCount)))return {reason:"Missing final segment count"};
    const expiration=Number(job.renderLease?.expiresAt||0);
    if(expiration>now)return {reason:"Already claimed by a worker",worker:job.renderLease?.worker||job.renderWorker||null,until:expiration};
    if(expiredLiveWorker(job,now))return {reason:"Awaiting expired-worker recovery"};
    if(job.status==="rendering"&&Number(job.queueVersion||0)>=2&&!job.renderLease)return {reason:"Awaiting missing-lease recovery"};
    if(job.status==="complete")return job.cleanupPending===true||Object.keys(job.chunks||{}).length?null:{reason:"Already finished"};
    if(job.status==="needs-attention"||Number(job.retryCount||0)>=LIVE_RENDER_MAX_RETRIES)return {reason:"Retry limit reached; admin attention required"};
    if(["queued","rendering","retry-wait","waiting-for-chunks"].includes(job.status)){
        const retry=Number(job.retryAt||0),prefer=job.status==="retry-wait"&&job.cacheWorker&&job.cacheWorker!==LIVE_RENDER_HOST;
        if(retry>now)return {reason:"Retry cooldown",until:retry};
        if(prefer&&retry+45000>now)return {reason:"Giving previous worker a chance to reuse its local checkpoint",worker:job.cacheWorker,until:retry+45000};
        return null;
    }
    if(["finalizing","processing","failed"].includes(job.status)){
        const until=Number(job.updatedAt||job.processingStartedAt||job.endedAt||0)+LIVE_LEGACY_RENDER_GRACE_MS;
        return now>=until?null:{reason:"Legacy worker grace period",until};
    }
    return {reason:"Recording is not queued: "+String(job.status||"unknown")};
}
function liveQueueEligible(job,now=Date.now()){return !liveQueueBlock(job,now);}
let liveQueueWakeTimer=null,liveQueueWakeAt=0;
function scheduleLiveQueueScan(delay){
    if(liveWorkerDraining)return;
    const wait=Math.max(1000,Math.min(45000,Number(delay)||1000)),at=Date.now()+wait;
    if(liveQueueWakeTimer&&liveQueueWakeAt<=at)return;
    if(liveQueueWakeTimer)clearTimeout(liveQueueWakeTimer);
    liveQueueWakeAt=at;
    liveQueueWakeTimer=setTimeout(()=>{liveQueueWakeTimer=null;liveQueueWakeAt=0;void scanLiveRecordingQueue();},wait);
    liveQueueWakeTimer.unref?.();
}
async function claimLiveRecording(ref) {
    if(liveWorkerDraining)return null;
    const token = crypto.randomBytes(24).toString("hex");
    const result = await ref.transaction(job => {
        // An initial uncached null can precede the real remote record. A null
        // compare-and-set forces Firebase to retry on a non-null remote value.
        if (job === null) return null;
        const now = Date.now();
        if (!liveQueueEligible(job, now)) return job;
        return { ...job,
            status:job.status === "complete" ? "complete" : "rendering",
            stage:job.status === "complete" ? "complete" : "preparing",
            ...(job.status==="complete"?{}:{segmentsAssembled:0}),
            queueVersion:LIVE_QUEUE_VERSION,shutdownNotice:null,etaSeconds:null,conversionPercent:0,processedSeconds:0,progressMeasuredAt:null,
            renderLease:{token,worker:LIVE_RENDER_HOST,instance:LIVE_WORKER_INSTANCE,heartbeatAt:now,expiresAt:now+LIVE_RENDER_LEASE_MS},
            renderWorker:LIVE_RENDER_HOST, updatedAt:now
        };
    }, undefined, false);
    if (!result.committed || result.snapshot.val()?.renderLease?.token !== token) {
        const actual=result.snapshot.val(),block=liveQueueBlock(actual)||{reason:"Claim changed during transaction; will recheck"};
        console.log("LIVE RECORDING CLAIM SKIPPED:",ref.key,{...block,status:actual?.status||null});
        Object.assign(liveQueueScanDiagnostic,{result:"claim-skipped",lastClaimSkip:{streamId:ref.key,...block,at:Date.now()}});
        if(block.until&&["Retry cooldown","Giving previous worker a chance to reuse its local checkpoint"].includes(block.reason))scheduleLiveQueueScan(block.until-Date.now()+250);
        else if(!liveQueueBlock(actual))scheduleLiveQueueScan(3000);
        return null;
    }
    let expiresAt=Number(result.snapshot.val()?.renderLease?.expiresAt||0),lost=false,ticking=false,released=false,shutdownReason=null;
    let mutationTail=Promise.resolve(),lastAck=Date.now(),lastLeaseError=null;
    const leaseRef=ref.child("renderLease"),pauseRef=ref.child("pauseRequested"),controller=new AbortController();
    // A progress transaction and a heartbeat transaction must not compete with
    // one another. Each successful progress write also extends the same lease.
    function serialize(operation){
        const run=mutationTail.then(operation);
        mutationTail=run.catch(()=>{});
        return run;
    }
    function acceptLease(value){
        if(value?.token!==token)return false;
        const next=Number(value.expiresAt||0);
        if(next>expiresAt)expiresAt=next;
        return next>Date.now();
    }
    function stop(reason){if(!controller.signal.aborted)controller.abort(new Error(reason));}
    function loseLease(reason="Recording worker lease lost or expired."){lost=true;lastLeaseError=reason;stop(reason);}
    const pauseListener=snap=>{if(snap.val()===true&&result.snapshot.val()?.status!=="complete")stop("Recording paused by admin.");};
    const leaseListener=snap=>{
        if(released||lost)return;
        const value=snap.val();
        // A matching observed renewal is safe to adopt. A cached null or an
        // out-of-order snapshot is not, on its own, proof of lost ownership.
        if(value?.token===token)acceptLease(value);
        else if(value?.token&&value.token!==token)loseLease("Another worker owns this recording.");
    };
    leaseRef.on("value",leaseListener,()=>{});
    pauseRef.on("value",pauseListener,()=>{});
    const localWatch=setInterval(()=>{if(!released&&!lost&&Date.now()>=expiresAt)loseLease("No confirmed recording heartbeat before lease expiry.");},2000);localWatch.unref?.();
    const heartbeat=setInterval(()=>{
        if(lost||released||ticking)return;
        ticking=true;
        void serialize(async()=>{
            if(lost||released||Date.now()-lastAck<LIVE_RENDER_HEARTBEAT_MS-1000)return;
            try{
                const res=await leaseRef.transaction(value=>{
                    if(value===null)return null;
                    const now=Date.now();
                    if(value.token!==token||Number(value.expiresAt||0)<=now)return;
                    return {...value,heartbeatAt:now,expiresAt:now+LIVE_RENDER_LEASE_MS};
                },undefined,false);
                if(!res.committed||!acceptLease(res.snapshot.val()))loseLease("Firebase rejected the recording heartbeat.");
                else {lastAck=Date.now();lastLeaseError=null;}
            }catch(error){lastLeaseError=String(error.message||error);console.warn("LIVE HEARTBEAT ERROR:",ref.key,lastLeaseError);}
        }).finally(()=>{ticking=false;});
    },LIVE_RENDER_HEARTBEAT_MS);
    heartbeat.unref?.();
    function checkLocal(){
        if(Date.now()>=expiresAt)loseLease("Recording worker lease expired before renewal.");
        if(controller.signal.aborted)throw controller.signal.reason||new Error("Recording stopped.");
    }
    const lease={
        job:result.snapshot.val(),signal:controller.signal,checkLocal,
        diagnostics(){return {lastAck,expiresAt,lastLeaseError,stopping:controller.signal.aborted,instance:LIVE_WORKER_INSTANCE};},
        requestShutdown(reason){shutdownReason=reason;stop(reason);void serialize(()=>ref.transaction(job=>{if(job===null)return null;if(job.renderLease?.token!==token||job.status==="complete")return;return {...job,shutdownNotice:{at:Date.now(),instance:LIVE_WORKER_INSTANCE,reason}};},undefined,false)).catch(()=>{});},
        async finishPause(){
            const tx=await serialize(()=>ref.transaction(job=>{
                if(job===null)return null;
                if(job.renderLease?.token!==token||job.pauseRequested!==true||job.status==="complete")return;
                return {...job,status:"paused",stage:"paused",pauseRequested:false,pausedAt:Date.now(),etaSeconds:null,updatedAt:Date.now()};
            },undefined,false));
            return tx.committed&&tx.snapshot.val()?.status==="paused";
        },
        async finishShutdown(){
            if(!shutdownReason)return false;
            const tx=await serialize(()=>ref.transaction(job=>{
                if(job===null)return null;
                if(job.renderLease?.token!==token||job.status==="complete"||job.pauseRequested)return;
                const now=Date.now();
                return {...job,status:"retry-wait",stage:"retry-wait",renderLease:null,etaSeconds:null,retryAt:now+15000,updatedAt:now,cacheWorker:null,
                    lastWorkerRecovery:{at:now,worker:LIVE_RENDER_HOST,instance:LIVE_WORKER_INSTANCE,stage:job.stage||"unknown",reason:shutdownReason,heartbeatAt:job.renderLease.heartbeatAt||null},
                    error:shutdownReason};
            },undefined,false));
            return tx.committed&&tx.snapshot.val()?.status==="retry-wait";
        },
        async assert(){
            checkLocal();
            const value=(await leaseRef.get()).val();
            if(!acceptLease(value)){loseLease("Recording worker lease lost.");throw new Error("Recording worker lease lost.");}
            checkLocal();
        },
        async update(patch){
            return serialize(async()=>{
                checkLocal();
                const res=await ref.transaction(job=>{
                    if(job===null)return null;
                    const now=Date.now();
                    if(job.renderLease?.token!==token||Number(job.renderLease.expiresAt||0)<=now)return;
                    if(job.status==="complete"&&patch.status!=="complete")return;
                    if(job.pauseRequested)return;
                    return {...job,...patch,renderLease:{...job.renderLease,heartbeatAt:now,expiresAt:now+LIVE_RENDER_LEASE_MS}};
                },undefined,false);
                if(!res.committed||!acceptLease(res.snapshot.val()?.renderLease)){
                    if(res.snapshot.val()?.pauseRequested===true)stop("Recording paused by admin.");
                    else loseLease("Firebase rejected the recording progress update or ownership changed.");
                    checkLocal();throw new Error("Recording progress update rejected.");
                }
                lastAck=Date.now();lastLeaseError=null;
            });
        },
        async release(){
            released=true;
            clearInterval(heartbeat);clearInterval(localWatch);
            pauseRef.off("value",pauseListener);leaseRef.off("value",leaseListener);
            activeRenderLeases.delete(ref.key);
            // Preserve an expired token for the independent recovery scanner; do not turn it into an unexplained missing lease.
            if(!lost)await serialize(()=>leaseRef.transaction(value=>value===null||value?.token===token?null:undefined,undefined,false)).catch(()=>{});
        }
    };
    activeRenderLeases.set(ref.key,lease);
    if(liveWorkerDraining)lease.requestShutdown("Server shutdown interrupted conversion.");
    return lease;
}
// Recover ended recordings whose browser did not finish the finalize request.
// A declared expected segment count is mandatory: a contiguous prefix alone
// cannot prove that the last recording segment has arrived.
const LIVE_FOLDER_RECOVERY_MS=120000;
const LIVE_RECOVERY_SCAN_LEASE_MS=180000;
const LIVE_RECOVERY_MIN_AGE_MS=30000;
const LIVE_MEDIA_HOSTS=[
    "https://thovid-server.onrender.com","https://thoserver-2.onrender.com","https://thovidserver-3.onrender.com",
    "https://thovidserver4.onrender.com","https://thovidserver5.onrender.com","https://thovidserver6.onrender.com",
    "https://thovidsevrer7.onrender.com","https://thovidsever8.onrender.com","https://thovidserver9.onrender.com"
];
function validExpectedLiveCount(n){return Number.isSafeInteger(n)&&n>0&&n<=200000;}
function completeLiveFolderChunks(files,streamId,expected){
    if(!validExpectedLiveCount(expected))return null;
    const chunks={};
    for(const f of files||[]){
        if(f.appProperties?.thovidLiveStreamId!==streamId)continue;
        const match=String(f.name||"").match(/^segment-(\d+)\.bin$/i);
        if(!match||!validFileId(f.id)||Number(f.size||0)<=0)continue;
        const i=Number(match[1]);
        if(!Number.isSafeInteger(i)||i<0||f.appProperties?.thovidLiveChunkId!==streamId+"-"+i)continue;
        if(i>=expected)return null; // Never silently discard a later valid segment.
        if(!chunks[i])chunks[i]={fileId:f.id,size:Number(f.size),savedAt:Date.now(),recoveredFromDriveFolder:true};
    }
    if(Object.keys(chunks).length!==expected)return null;
    for(let i=0;i<expected;i++)if(!chunks[i])return null;
    return chunks;
}
async function readLiveFolderFiles(d,folderId,streamId){
    if(!validFileId(folderId)||!validLiveId(streamId))return [];
    const result=[];let pageToken;
    do{
        const page=await d.files.list({
            q:"'"+folderId+"' in parents and trashed=false and appProperties has { key='thovidLiveStreamId' and value='"+streamId+"' }",
            spaces:"drive",pageSize:1000,pageToken,
            fields:"nextPageToken,files(id,name,size,mimeType,appProperties)"
        });
        result.push(...(page.data.files||[]));pageToken=page.data.nextPageToken||undefined;
    }while(pageToken);
    return result;
}
async function legacyRecordingFleetIsSafe(){
    const results=await Promise.all(LIVE_MEDIA_HOSTS.map(async host=>{
        try{
            const response=await fetch(host+"/live/recording/capabilities",{signal:AbortSignal.timeout(7000),cache:"no-store"});
            if(response.ok){const data=await response.json();return Number(data.queueVersion)>=2;}
            if(response.status!==404)return false;
            // A truly pre-recording server has no recording worker counters.
            // An old v1 recording worker DOES have them and must not be stolen.
            const health=await fetch(host+"/health",{signal:AbortSignal.timeout(7000),cache:"no-store"});
            if(!health.ok)return false;
            const data=await health.json();
            return data.ok===true&&!Object.prototype.hasOwnProperty.call(data,"liveRecordingWorkers");
        }catch{return false;}
    }));
    return results.every(Boolean);
}
let liveFolderRecoveryRunning=false;
async function recoverLiveRecordingFolders(){
    if(!firebaseAdminReady||liveFolderRecoveryRunning||liveWorkerDraining)return;
    liveFolderRecoveryRunning=true;
    const db=firebaseAdmin.database(),scanRef=db.ref("liveRecordingRecoveryControl"),token=crypto.randomBytes(12).toString("hex");
    let owned=false;
    try{
        const acquired=await scanRef.transaction(state=>{
            const now=Date.now();
            if(Number(state?.expiresAt||0)>now||Number(state?.nextScanAt||0)>now)return;
            return {...(state||{}),token,expiresAt:now+LIVE_RECOVERY_SCAN_LEASE_MS,nextScanAt:now+LIVE_FOLDER_RECOVERY_MS};
        },undefined,false);
        if(!acquired.committed)return;
        owned=true;
        const [jobSnap,declarationSnap]=await Promise.all([db.ref("liveRecordings").get(),db.ref("liveRecordingDeclarations").get()]);
        const jobs=jobSnap.val()||{},declarations=declarationSnap.val()||{};
        // Old processing states have no heartbeat. Only migrate them promptly
        // once every reachable configured recording server is lease-aware.
        const legacy=Object.entries(jobs).filter(([id,job])=>validLiveId(id)&&validExpectedLiveCount(Number(job?.chunkCount))&&
            ["finalizing","processing","failed"].includes(job.status)&&Number(job.retryCount||0)<LIVE_RENDER_MAX_RETRIES&&
            Date.now()-Number(job.updatedAt||job.endedAt||0)>=300000);
        if(legacy.length&&await legacyRecordingFleetIsSafe()){
            for(const [id,previous] of legacy){
                await liveRecordingRef(id).transaction(job=>{
                    if(job===null)return null;
                    if(!job||job.status!==previous.status||job.updatedAt!==previous.updatedAt||Number(job.renderLease?.expiresAt||0)>Date.now())return;
                    return {...job,status:"queued",queueVersion:LIVE_QUEUE_VERSION,queuedAt:job.queuedAt||job.endedAt||Date.now(),retryAt:0,updatedAt:Date.now(),error:null};
                },undefined,false);
            }
        }
        const candidates=Object.entries(declarations).filter(([id,d])=>validLiveId(id)&&validExpectedLiveCount(Number(d?.chunkCount))&&
            Date.now()-Number(d.declaredAt||0)>=LIVE_RECOVERY_MIN_AGE_MS&&(!jobs[id]||jobs[id].status==="recording"||jobs[id].status==="awaiting-final-count"));
        candidates.sort((a,b)=>Number(a[1].lastCheckedAt||0)-Number(b[1].lastCheckedAt||0));
        const drive=candidates.length?await getDrive():null;
        for(const [id,decl] of candidates.slice(0,8)){
            if(Date.now()>=Number(acquired.snapshot.val()?.expiresAt||0)-10000)break;
            const declRef=db.ref("liveRecordingDeclarations").child(id);
            await declRef.update({lastCheckedAt:Date.now()});
            try{
                const live=(await db.ref("liveStreams").child(id).get()).val();
                if(!live||live.recordingDeletedAt||live.status!=="ended"||live.ownerId!==decl.ownerId||live.channelId!==decl.channelId)continue;
                const old=jobs[id]||{};
                if(old.ownerId&&old.ownerId!==decl.ownerId)continue;
                const folders=old.folderId?[{id:old.folderId}]:await findByAppProperty("thovidUploadId","live-"+id,"application/vnd.google-apps.folder");
                let chosen=null,chunks=null;
                for(const folder of folders){
                    const files=await readLiveFolderFiles(drive,folder.id,id);
                    const found=completeLiveFolderChunks(files,id,Number(decl.chunkCount));
                    if(found){chosen=folder.id;chunks=found;break;}
                }
                if(!chosen)continue;
                const videoId=old.videoId||db.ref("videos").push().key;
                const result=await liveRecordingRef(id).transaction(job=>{
                    if(job&&(job.ownerId!==decl.ownerId||!["recording","awaiting-final-count"].includes(job.status)))return;
                    const now=Date.now();
                    return {...(job||{}),streamId:id,ownerId:live.ownerId,ownerEmail:live.ownerEmail||"",
                        channelId:live.channelId,title:live.title||"Live stream",description:live.description||"",
                        folderId:chosen,videoId:job?.videoId||videoId,serverBase:job?.serverBase||live.serverBase||"",
                        mimeType:normalizedLiveMime(job?.mimeType)||normalizedLiveMime(decl.mimeType)||"",startedAt:Number(live.createdAt||now),
                        endedAt:Number(live.endedAt||now),thumbnail:decl.thumbnail||"",sourceMode:decl.sourceMode||"",
                        chunks,chunkCount:Number(decl.chunkCount),queueVersion:LIVE_QUEUE_VERSION,status:"queued",
                        queuedAt:now,retryAt:0,error:null,updatedAt:now,recoveredFromDrive:true};
                },undefined,false);
                if(result.committed)console.log("LIVE RECORDING FOLDER RECOVERED:",id,"segments:",decl.chunkCount);
            }catch(error){console.warn("Live recording folder recovery:",id,error.message);}
        }
        // Older ended manifests without a declared final count are exposed in
        // the status UI, but never silently publish a possibly truncated video.
        const unknown=Object.entries(jobs).filter(([id,j])=>validLiveId(id)&&j?.status==="recording"&&!declarations[id]&&
            !validExpectedLiveCount(Number(j.chunkCount))&&Object.keys(j.chunks||{}).length>0&&Date.now()-Number(j.lastChunkAt||j.updatedAt||0)>600000);
        for(const [id,old] of unknown.slice(0,8)){
            const live=(await db.ref("liveStreams").child(id).get()).val();
            if(live?.status!=="ended"||live.ownerId!==old.ownerId)continue;
            await liveRecordingRef(id).transaction(job=>{
                if(!job||job.status!=="recording"||job.updatedAt!==old.updatedAt||Number(job.chunkCount||0)>0)return;
                return {...job,status:"awaiting-final-count",error:"End the recording with its exact segment count to safely recover this folder.",updatedAt:Date.now()};
            },undefined,false);
        }
    }catch(error){console.warn("Live recording folder scan failed:",error.message);}
    finally{
        if(owned)await scanRef.transaction(state=>state?.token===token?{nextScanAt:Date.now()+LIVE_FOLDER_RECOVERY_MS,expiresAt:0}:undefined,undefined,false).catch(()=>{});
        liveFolderRecoveryRunning=false;
        if(owned)void scanLiveRecordingQueue();
    }
}
// Requeue ended, incomplete legacy manifests with a confirmed segment count.
function liveAutoRecoveryEligible(job,now=Date.now()){
    if(!job||job.pauseRequested||!validExpectedLiveCount(Number(job.chunkCount))||!validFileId(job.folderId)||Number(job.renderLease?.expiresAt||0)>now)return false;
    if(["recording","awaiting-final-count"].includes(job.status))return true;
    if(["processing","finalizing"].includes(job.status))return now-Number(job.updatedAt||job.endedAt||0)>=LIVE_LEGACY_RENDER_GRACE_MS;
    if(["needs-attention","failed"].includes(job.status)&&Number(job.autoRecoveryVersion||0)<LIVE_AUTO_RECOVERY_VERSION)return true;
    return false;
}
async function recoverKnownEndedLiveRecordings(db,jobs){
    const candidates=Object.entries(jobs).filter(([id,job])=>validLiveId(id)&&liveAutoRecoveryEligible(job)).slice(0,20);
    for(const [id,old] of candidates){
        try{
            const live=(await db.ref("liveStreams").child(id).get()).val();
            if(!live||live.status!=="ended"||live.ownerId!==old.ownerId||live.channelId!==old.channelId)continue;
            const tx=await liveRecordingRef(id).transaction(job=>{
                if(job===null)return null;
                if(!liveAutoRecoveryEligible(job)||job.ownerId!==live.ownerId||job.channelId!==live.channelId||job.status!==old.status||Number(job.chunkCount)!==Number(old.chunkCount))return;
                const now=Date.now();
                return {...job,status:"queued",stage:"queued",queueVersion:LIVE_QUEUE_VERSION,autoRecoveryVersion:LIVE_AUTO_RECOVERY_VERSION,
                    queuedAt:now,updatedAt:now,retryAt:0,retryCount:0,error:null,renderLease:null,recoveredFromExistingManifest:true};
            },undefined,false);
            const result=tx.snapshot.val();
            if(tx.committed&&result?.status==="queued"){
                jobs[id]=result;
                console.log("LIVE RECORDING AUTO-REQUEUED:",id,"segments:",result.chunkCount);
            }
        }catch(error){console.warn("Live recording automatic recovery:",id,error.message);}
    }
}
let liveQueueScanRunning=false;
const liveQueueScanDiagnostic={lastScanAt:0,eligibleCount:0,recordingCount:0,result:"not-started"};
async function scanLiveRecordingQueue(){
    if(!firebaseAdminReady||liveQueueScanRunning||liveRecordingWorkers.size||liveWorkerDraining)return;
    liveQueueScanRunning=true;
    try{
        const db=firebaseAdmin.database();
        const jobs=(await db.ref("liveRecordings").get()).val()||{};
        await recoverKnownEndedLiveRecordings(db,jobs);
        const eligible=Object.entries(jobs).filter(([id,job])=>validLiveId(id)&&liveQueueEligible(job));
        const now=Date.now();
        const retryDeadlines=Object.values(jobs).filter(job=>["queued","retry-wait","waiting-for-chunks"].includes(job?.status)).map(job=>liveQueueBlock(job,now)).filter(b=>b?.until&&["Retry cooldown","Giving previous worker a chance to reuse its local checkpoint"].includes(b.reason)).map(b=>b.until);
        if(retryDeadlines.length)scheduleLiveQueueScan(Math.min(...retryDeadlines)-now+250);
        Object.assign(liveQueueScanDiagnostic,{lastScanAt:Date.now(),eligibleCount:eligible.length,recordingCount:Object.keys(jobs).length,result:eligible.length?"claiming":"idle"});
        // Favor ready, never-attempted jobs; old failed conversions may retry later.
        const rank=job=>job.status==="complete"?4:job.status==="queued"&&Number(job.retryRequestedAt||0)>Date.now()-300000?0:job.status==="queued"&&!Number(job.retryCount||0)?1:job.status==="queued"?2:3;
        eligible.sort((a,b)=>rank(a[1])-rank(b[1]) || Number(a[1].queuedAt||a[1].endedAt||0)-Number(b[1].queuedAt||b[1].endedAt||0));
        for(const [id] of eligible){
            if(await processLiveRecording(id)!==false){liveQueueScanDiagnostic.result="attempt-finished";if(eligible.length>1)setTimeout(()=>void scanLiveRecordingQueue(),5000).unref();break;}
            liveQueueScanDiagnostic.result="claim-skipped";
        }
    }catch(error){Object.assign(liveQueueScanDiagnostic,{lastScanAt:Date.now(),result:"scan-error"});console.warn("Live recording recovery scan failed:",error.message);}
    finally{liveQueueScanRunning=false;}
}
function liveRecordingRef(streamId) {
    return firebaseAdmin.database().ref("liveRecordings").child(streamId);
}

// Standalone admin dashboard writes immutable, rules-protected commands.
// Admin SDK workers process them without exposing Drive credentials or CORS exceptions.
let liveAdminCommandsRunning=false;
function applyLiveAdminAction(job,action,commandId,now=Date.now()){
    if(job===null)return null;
    if(job.lastAdminCommandId===commandId)return job;
    const active=Number(job.renderLease?.expiresAt||0)>now;
    const legacy=["processing","finalizing"].includes(job.status)&&now-Number(job.updatedAt||job.endedAt||0)<LIVE_LEGACY_RENDER_GRACE_MS;
    const common={lastAdminCommandId:commandId,updatedAt:now,queueVersion:LIVE_QUEUE_VERSION};
    if(action==="pause"){
        if(!["queued","rendering","retry-wait","waiting-for-chunks","failed","needs-attention","processing","finalizing"].includes(job.status)||legacy||job.stage==="saving-mp4"||(active&&Number(job.queueVersion||0)<5))return;
        return {...job,...common,status:active?"pausing":"paused",stage:active?job.stage:"paused",pauseRequested:active,pausedAt:active?null:now,etaSeconds:null};
    }
    if(active||legacy||["complete","recording","deleting","delete-failed"].includes(job.status))return;
    if(action==="resume"&&!["paused","pausing"].includes(job.status))return;
    if(action==="retry"&&["paused","pausing"].includes(job.status))return;
    if(!["resume","retry"].includes(action)||!validExpectedLiveCount(Number(job.chunkCount)))return;
    return {...job,...common,status:"queued",stage:"queued",pauseRequested:false,renderLease:null,queuedAt:now,retryRequestedAt:now,retryCount:0,retryAt:0,etaSeconds:null,error:null};
}
async function trashRecordingAsset(d,id,streamId,extraAccept){
    if(!validFileId(id))throw Error("Invalid recording asset ID.");
    if((await deletionReceipt(id).get()).val()===true)return;
    const m=(await d.files.get({fileId:id,fields:"id,appProperties,mimeType,ownedByMe,trashed,parents"})).data;
    const p=m.appProperties||{},belongs=p.thovidLiveStreamId===streamId||p.thovidUploadId==="live-"+streamId||p.thovidThumbnailFor==="live-"+streamId||String(p.thovidLiveChunkId||"").startsWith(streamId+"-");
    if(!m.ownedByMe||(!belongs&&!extraAccept?.(m)))throw Error("Drive ownership could not be verified for recording asset.");
    if(!m.trashed)await d.files.update({fileId:id,requestBody:{trashed:true}});
    return m;
}
async function deleteLiveRecordingFromAdmin(streamId,cmdId,assertCommand){
    const db=firebaseAdmin.database(),ref=liveRecordingRef(streamId);
    const tx=await ref.transaction(job=>{
        if(job===null)return null;
        const now=Date.now();
        if(Number(job.renderLease?.expiresAt||0)>now||Number(job.lastChunkAt||0)>now-60000||job.status==="recording"||job.status==="pausing"||(["processing","finalizing"].includes(job.status)&&now-Number(job.updatedAt||job.endedAt||0)<LIVE_LEGACY_RENDER_GRACE_MS))return;
        if(job.status==="deleting"&&job.adminDeleteCommandId!==cmdId)return;
        return {...job,status:"deleting",stage:"deleting",adminDeleteCommandId:cmdId,updatedAt:now,pauseRequested:false,renderLease:null};
    },undefined,false);
    const job=tx.snapshot.val();
    if(!job){if((await db.ref("deletedLiveRecordings").child(streamId).get()).exists())return;throw Error("Recording not found.");}
    if(!tx.committed||job.adminDeleteCommandId!==cmdId)throw Error("Pause the active recording and wait for its worker to stop before deleting.");
    try{
        const d=await getDrive(),videoId=String(job.videoId||""),video=videoId?(await db.ref("videos").child(videoId).get()).val():null;
        if(video&&(video.ownerId!==job.ownerId||video.channelId!==job.channelId||video.liveStream!==true))throw Error("Published video no longer matches this recording.");
        const ids=new Set(Object.values(job.chunks||{}).map(c=>c?.fileId).filter(Boolean));
        if(job.fileId)ids.add(job.fileId);if(video?.driveFileId)ids.add(video.driveFileId);if(video?.thumbnailFileId)ids.add(video.thumbnailFileId);
        for(const [key,value] of [["thovidLiveStreamId",streamId],["thovidUploadId","live-"+streamId],["thovidThumbnailFor","live-"+streamId]]){
            let pageToken;
            do{
                await assertCommand();
                const page=await d.files.list({q:`appProperties has { key='${key}' and value='${value}' } and trashed=false`,fields:"nextPageToken,files(id,mimeType)",pageSize:100,pageToken});
                for(const f of page.data.files||[])if(f.mimeType!=="application/vnd.google-apps.folder")ids.add(f.id);
                pageToken=page.data.nextPageToken;
            }while(pageToken);
        }
        for(const id of ids){
            await assertCommand();
            const meta=await trashRecordingAsset(d,id,streamId);
            const low=meta?.appProperties?.thovid240pId;
            if(low&&low!==id)await trashRecordingAsset(d,low,streamId,m=>m.mimeType?.startsWith("video/")&&m.parents?.some(p=>meta.parents?.includes(p)));
        }
        if(job.folderId&&validFileId(job.folderId)){
            const rest=await d.files.list({q:"'"+job.folderId+"' in parents and trashed=false",fields:"files(id)",pageSize:1});
            if(!rest.data.files?.length)await trashRecordingAsset(d,job.folderId,streamId);
        }
        await assertCommand();
        if(video){const current=(await db.ref("videos").child(videoId).get()).val();if(current&&(current.ownerId!==video.ownerId||current.driveFileId!==video.driveFileId))throw Error("Published video changed during deletion; refresh and review.");}
        const updates={["liveRecordings/"+streamId]:null,["liveRecordingDeclarations/"+streamId]:null,["deletedLiveRecordings/"+streamId]:{deletedAt:Date.now()},["liveStreams/"+streamId+"/recordingDeletedAt"]:Date.now()};
        if(video){updates["videos/"+videoId]=null;updates["videoComments/"+videoId]=null;updates["videoReactions/"+videoId]=null;}
        await db.ref().update(updates);
        liveChunkContext.delete(streamId);
    }catch(error){
        await ref.transaction(current=>current?.adminDeleteCommandId===cmdId?{...current,status:"delete-failed",stage:"delete-failed",error:String(error.message||error).slice(0,500),updatedAt:Date.now()}:undefined,undefined,false).catch(()=>{});
        throw error;
    }
}
async function scanLiveAdminCommands(){
    if(!firebaseAdminReady||liveAdminCommandsRunning||liveWorkerDraining)return;
    liveAdminCommandsRunning=true;
    try{
        const db=firebaseAdmin.database(),queue=db.ref("liveRecordingAdminCommands");
        const [pending,processing]=await Promise.all([queue.orderByChild("status").equalTo("pending").limitToFirst(25).get(),queue.orderByChild("status").equalTo("processing").limitToFirst(25).get()]);
        const jobs={...(pending.val()||{}),...(processing.val()||{})};
        for(const [id,initial] of Object.entries(jobs)){
            if(initial.status==="processing"&&Number(initial.leaseUntil||0)>Date.now())continue;
            const commandRef=queue.child(id),token=crypto.randomBytes(16).toString("hex");
            const claimed=await commandRef.transaction(c=>{
                if(c===null)return null;
                if(c.status!=="pending"&&(c.status!=="processing"||Number(c.leaseUntil||0)>Date.now()))return;
                return {...c,status:"processing",worker:LIVE_RENDER_HOST,leaseToken:token,leaseUntil:Date.now()+180000};
            },undefined,false);
            const cmd=claimed.snapshot.val();
            if(!claimed.committed||cmd?.leaseToken!==token)continue;
            const assertCommand=async()=>{const x=(await commandRef.get()).val();if(x?.leaseToken!==token||Number(x.leaseUntil)<Date.now())throw Error("Admin command lease lost.");};
            const pulse=setInterval(()=>void commandRef.transaction(c=>c===null?null:c?.leaseToken===token?{...c,leaseUntil:Date.now()+180000}:undefined,undefined,false).catch(()=>{}),30000);pulse.unref?.();
            let result={status:"applied",message:"Request applied."};
            try{
                if(!validLiveId(cmd.streamId)||!["pause","resume","retry","delete"].includes(cmd.action))throw Error("Invalid admin command.");
                const u=await firebaseAdmin.auth().getUser(cmd.requestedBy);
                if(u.disabled||(u.email!==LIVE_ADMIN_EMAIL&&(await db.ref("admins").child(u.uid).get()).val()!==true))throw Error("Administrator access is required.");
                const live=(await db.ref("liveStreams").child(cmd.streamId).get()).val();
                if(!live||live.status!=="ended")throw Error("Only ended livestream recordings can be managed.");
                if(cmd.action==="delete"){
                    if(cmd.confirmDelete!==true)throw Error("Deletion confirmation required.");
                    await deleteLiveRecordingFromAdmin(cmd.streamId,id,assertCommand);
                    result.message="Recording and published video removed; verified files moved to Drive Trash.";
                }else{
                    const tx=await liveRecordingRef(cmd.streamId).transaction(job=>applyLiveAdminAction(job,cmd.action,id),undefined,false);
                    if(!tx.committed||tx.snapshot.val()?.lastAdminCommandId!==id)throw Error("Action unavailable: wait for the worker to stop or finish saving, and ensure the final segment count is known.");
                    result.message=cmd.action==="pause"?"Pause requested. Active compatible workers stop safely.":"Recording queued.";
                }
            }catch(error){result={status:"failed",message:String(error.message||error).slice(0,500)};}
            finally{
                clearInterval(pulse);
                await commandRef.transaction(c=>c===null?null:c?.leaseToken===token?{...c,...result,finishedAt:Date.now(),leaseToken:null,leaseUntil:null}:undefined,undefined,false).catch(()=>{});
            }
            if(result.status==="applied")void scanLiveRecordingQueue();
        }
    }catch(error){console.warn("Live admin command scan failed:",error.message);}
    finally{liveAdminCommandsRunning=false;}
}

async function cleanupLiveRecordingChunks(streamId, job) {
    const chunks = Object.values(job?.chunks || {});
    const ids = [...new Set(chunks.map(item => item?.fileId).filter(Boolean))];
    if (!ids.length) {
        await liveRecordingRef(streamId).update({ chunks:null, chunksDeletedAt:Date.now(), cleanupPending:false });
        return;
    }

    const d = await getDrive();
    for (const fileId of ids) {
        try {
            await d.files.delete({ fileId });
        } catch (error) {
            const status = Number(error?.code || error?.response?.status || 0);
            // A chunk already deleted by an earlier cleanup attempt is success.
            if (status !== 404) throw error;
        }
    }
    // Clear the manifest's chunk references only after every Drive deletion succeeds.
    await liveRecordingRef(streamId).update({
        chunks:null,
        chunksDeletedAt:Date.now(),
        cleanupPending:false
    });
}

async function verifyExistingLiveMp4(d, fileId, streamId, signal) {
    const metadata = await d.files.get({
        fileId,
        fields:"id,name,mimeType,size,trashed"
    });
    const file = metadata.data;
    if (!file || file.trashed || file.mimeType !== "video/mp4" || Number(file.size || 0) < 1024) {
        throw Object.assign(new Error("The previously uploaded MP4 is missing, incomplete, or not an MP4."),{invalidLiveMp4:true});
    }

    const checkPath = path.join(UPLOAD_DIR, "live-" + streamId + "-verify-" + crypto.randomBytes(5).toString("hex") + ".mp4");
    try {
        const media = await d.files.get({ fileId, alt:"media" }, { responseType:"stream",signal,timeout:120000 });
        await pipelineAsync(media.data, fs.createWriteStream(checkPath),{signal});
        if (!fs.existsSync(checkPath) || fs.statSync(checkPath).size < 1024) {
            throw Object.assign(new Error("The existing Google Drive MP4 is empty or incomplete."),{invalidLiveMp4:true});
        }
        const streams = await probeVideoStreams(checkPath);
        if (!streams.videoCodec) throw Object.assign(new Error("The existing Google Drive MP4 has no readable video stream."),{invalidLiveMp4:true});
        return file;
    } finally {
        cleanup(checkPath);
    }
}

function recordingErrorMessage(error){
    return String(error?.message||error||"Unknown recording error").replace(/(access_token|refresh_token|client_secret|api_key|authorization)([=: ]+)[^\s&,;]+/gi,"$1$2[redacted]").replace(/Bearer\s+[^\s,;]+/gi,"Bearer [redacted]").slice(0,4000);
}
// Cache only fully assembled inputs and verified completed outputs. The source
// fingerprint includes every ordered chunk ID and byte count; partial work is
// never accepted as a completed checkpoint. Drive segments remain authoritative.
const LIVE_CACHE_DIR=path.join(UPLOAD_DIR,"live-cache-v7");
const LIVE_CACHE_TTL_MS=24*60*60*1000;
const LIVE_CACHE_LIMIT_BYTES=2*1024*1024*1024;
function liveCacheKey(streamId,chunks){
    if(!chunks.length||chunks.some(c=>!validFileId(c.fileId)||!Number.isSafeInteger(Number(c.size))||Number(c.size)<=0))return null;
    return streamId+"-"+crypto.createHash("sha256").update(JSON.stringify(chunks.map(c=>[c.index,c.fileId,Number(c.size)]))).digest("hex").slice(0,24);
}
function pruneLiveCache(protectKey=null,required=0){
    fs.mkdirSync(LIVE_CACHE_DIR,{recursive:true});
    const now=Date.now(),items=[];
    for(const name of fs.readdirSync(LIVE_CACHE_DIR)){
        if(!/^[a-f0-9]{32}-[a-f0-9]{24}\.(source\.bin|ready\.mp4)$/.test(name))continue;
        const file=path.join(LIVE_CACHE_DIR,name);let stat;try{stat=fs.statSync(file);}catch{continue;}
        if(!stat.isFile())continue;
        if(protectKey&&name.startsWith(protectKey+"."))continue;
        if(liveRecordingWorkers.has(name.slice(0,32)))continue;
        if(now-stat.mtimeMs>LIVE_CACHE_TTL_MS){cleanup(file);continue;}
        items.push({file,size:stat.size,mtime:stat.mtimeMs});
    }
    let total=items.reduce((n,x)=>n+x.size,0);
    for(const item of items.sort((a,b)=>a.mtime-b.mtime)){
        if(total+required<=LIVE_CACHE_LIMIT_BYTES&&(freeDiskBytes()??Infinity)>required+100*1024*1024)break;
        cleanup(item.file);total-=item.size;
    }
}
function matchingLiveCache(file,bytes){
    try{return !!file&&fs.statSync(file).isFile()&&fs.statSync(file).size===bytes&&bytes>1024;}catch{return false;}
}
function liveFailureNeedsAttention(error,job,stage,retryCount){
    if(retryCount>=LIVE_RENDER_MAX_RETRIES)return true;
    const invalidPattern=/invalid data found|moov atom not found|EBML header parsing failed|does not contain a readable video stream/i;
    const current=recordingErrorMessage(error).match(invalidPattern)?.[0]?.toLowerCase();
    const prior=String(job.lastProcessingError?.message||"").match(invalidPattern)?.[0]?.toLowerCase();
    return stage==="converting"&&!!current&&current===prior&&job.lastProcessingError?.stage===stage;
}
async function processLiveRecording(streamId) {
    if (!validLiveId(streamId) || liveRecordingWorkers.has(streamId) || !firebaseAdminReady||liveWorkerDraining) return false;

    liveRecordingWorkers.add(streamId);
    let releaseSlot = null;
    let currentStage = "preparing";
    let assembledPath = null;
    let convertedPath = null;
    let cacheSource=null,cacheReady=null,finished=false;
    let lease = null;
    try {
        releaseSlot = await acquireLiveRenderSlot("live-" + streamId);
        const ref = liveRecordingRef(streamId);
        lease = await claimLiveRecording(ref);
        if (!lease) return false;
        liveQueueScanDiagnostic.result="claimed";
        console.log("LIVE RECORDING CLAIMED:",streamId,LIVE_RENDER_HOST);
        const job = lease.job;

        // A completed MP4 is never rendered again. Only retry leftover chunk cleanup.
        if (job.status === "complete") {
            if (job.cleanupPending === true || Object.keys(job.chunks || {}).length) {
                try { await lease.assert(); await cleanupLiveRecordingChunks(streamId, job); }
                catch (cleanupError) {
                    console.warn("LIVE RECORDING BIN CLEANUP WILL RETRY:", streamId, cleanupError.message);
                }
            }
            return;
        }

        const d = await getDrive();

        // Re-scan the livestream's Google Drive folder before rendering. This
        // repairs missing Firebase chunk references when a segment upload reached
        // Drive but the server restarted before its manifest write completed.
        const safeFolderId = String(job.folderId || "").replace(/[^a-zA-Z0-9_-]/g, "");
        const knownChunks=Object.entries(job.chunks||{}).map(([index,c])=>({index:Number(index),...c})).sort((a,b)=>a.index-b.index);
        const haveAll=validExpectedLiveCount(Number(job.chunkCount))&&knownChunks.length===Number(job.chunkCount)&&knownChunks.every((c,i)=>c.index===i&&validFileId(c.fileId));
        if (safeFolderId&&!haveAll) {
            const q = "'" + safeFolderId + "' in parents and trashed=false and appProperties has { key='thovidLiveStreamId' and value='" + streamId + "' }";
            let pageToken = undefined;
            do {
                lease.checkLocal();
                const page = await d.files.list({
                    q,
                    spaces:"drive",
                    pageSize:1000,
                    pageToken,
                    fields:"nextPageToken,files(id,name,mimeType,size)"
                });
                for (const file of page.data.files || []) {
                    const match = String(file.name || "").match(/^segment-(\d+)\.bin$/i);
                    if (!match || file.mimeType === "application/vnd.google-apps.folder") continue;
                    const index = Number(match[1]);
                    if (!Number.isSafeInteger(index)) continue;
                    if (!job.chunks?.[String(index)]?.fileId) {
                        lease.checkLocal();
                        await ref.child("chunks").child(String(index)).set({
                            fileId:file.id,
                            size:Number(file.size) || 0,
                            savedAt:Date.now(),
                            recoveredFromDriveFolder:true
                        });
                    }
                }
                pageToken = page.data.nextPageToken || undefined;
            } while (pageToken);
        }

        const refreshedSnap = await ref.get();
        const refreshedJob = refreshedSnap.val() || job;
        job.chunks = refreshedJob.chunks || {};
        const chunks = Object.entries(refreshedJob.chunks || {})
            .map(([index, item]) => ({ index:Number(index), ...item }))
            .filter(item => Number.isSafeInteger(item.index) && item.fileId)
            .sort((a,b) => a.index-b.index);
        const expected = Number(refreshedJob.chunkCount || 0);
        if (!expected || chunks.length !== expected || chunks.some((item,index) => item.index !== index)) {
            await lease.update({
                status:"waiting-for-chunks",
                error:"Waiting for all recording segments to reach Google Drive.",
                retryAt:Date.now()+60000, updatedAt:Date.now()
            });
            return;
        }

        currentStage="preparing";
        await lease.update({
            status:"rendering",
            stage:"preparing", error:null, retryAt:0,
            processingStartedAt:Date.now(), updatedAt:Date.now(),
            inputBytes:chunks.reduce((sum,c)=>sum+(Number(c.size)||0),0),
            retryCount:Number(job.retryCount || 0)
        });

        const uploadId = "live-" + streamId;
        const expectedBytes=chunks.reduce((n,c)=>n+(Number(c.size)||0),0),key=liveCacheKey(streamId,chunks);
        if(key&&expectedBytes<=LIVE_CACHE_LIMIT_BYTES/2){
            pruneLiveCache(key,expectedBytes*2);
            cacheSource=path.join(LIVE_CACHE_DIR,key+".source.bin");
            cacheReady=path.join(LIVE_CACHE_DIR,key+".ready.mp4");
        }
        let saved = await findExistingUpload(uploadId);

        // If a prior attempt uploaded the MP4 but crashed before updating Firebase,
        // validate that Drive file and finish publishing it without encoding again.
        if (saved) {
            try {
                saved = await verifyExistingLiveMp4(d, saved.id, streamId,lease.signal);
            } catch (verifyError) {
                if(!verifyError.invalidLiveMp4)throw verifyError;
                await lease.assert();
                console.warn("Discarding an incomplete prior livestream MP4:", verifyError.message);
                await d.files.delete({ fileId:saved.id });
                saved = null;
            }
        }

        if (!saved) {
            if(cacheReady&&fs.existsSync(cacheReady)){
                currentStage="verifying-mp4";
                await lease.update({stage:currentStage,updatedAt:Date.now()});
                const checked=await probeVideoStreams(cacheReady);
                if(checked.videoCodec==="h264"&&(!checked.audioCodec||checked.audioCodec==="aac")&&fs.statSync(cacheReady).size>1024){
                    convertedPath=cacheReady;
                    console.log("LIVE MP4 CHECKPOINT REUSED:",streamId);
                }else cleanup(cacheReady);
            }
            if(!convertedPath){
            // Fragments are not independent videos. Assemble in order and probe the real bytes,
            // not the client-declared MIME (legacy recordings sometimes say text/plain).
            if(matchingLiveCache(cacheSource,expectedBytes)){
                assembledPath=cacheSource;
                fs.utimesSync(cacheSource,new Date(),new Date());
                console.log("LIVE ASSEMBLY CHECKPOINT REUSED:",streamId);
            }else{
            currentStage="assembling";
            await lease.update({stage:currentStage,updatedAt:Date.now()});
            assembledPath = path.join(UPLOAD_DIR, "live-" + streamId + "-" + crypto.randomBytes(8).toString("hex") + "-assembled.bin");
            const assemblyStarted=Date.now();
            for (let i=0;i<chunks.length;i++) {
                lease.checkLocal();
                const media = await d.files.get({ fileId:chunks[i].fileId, alt:"media" }, { responseType:"stream",signal:lease.signal,timeout:120000 });
                await pipelineAsync(media.data, fs.createWriteStream(assembledPath, { flags:i===0 ? "w" : "a" }),{signal:lease.signal});
                if((i+1)%10===0||i+1===chunks.length){const elapsed=(Date.now()-assemblyStarted)/1000;await lease.update({segmentsAssembled:i+1,etaSeconds:elapsed>=5?Math.ceil(elapsed*(chunks.length-i-1)/(i+1)):null,progressMeasuredAt:Date.now(),updatedAt:Date.now()});}
            }
            if (!fs.existsSync(assembledPath) || fs.statSync(assembledPath).size < 1024) {
                throw new Error("The assembled recording is empty or incomplete.");
            }

            if(key&&fs.statSync(assembledPath).size!==expectedBytes)throw new Error("Assembled recording byte count differs from saved segment manifest; source retained.");
            if(cacheSource){fs.renameSync(assembledPath,cacheSource);assembledPath=cacheSource;}
            }
            currentStage="converting";
            const detectedMime=detectLiveContainer(assembledPath);
            await lease.update({stage:"converting",segmentsAssembled:chunks.length,cacheWorker:cacheSource?LIVE_RENDER_HOST:null,etaSeconds:null,conversionPercent:0,progressMeasuredAt:null,...(detectedMime?{mimeType:detectedMime}:{}),updatedAt:Date.now()});
            console.log("LIVE RECORDING CONVERTING:",streamId,detectedMime||"auto-probe");
            // FFmpeg remuxes compatible H.264/AAC without re-encoding the video;
            // incompatible codecs are converted to a seekable H.264/AAC MP4.
            let progressWork=Promise.resolve(),lastSample=0,firstSample=null;
            const onProgress=(seconds,duration)=>{
                const now=Date.now();if(!Number.isFinite(seconds)||seconds<0||now-lastSample<8000)return;
                if(firstSample===null)firstSample={seconds,now};
                lastSample=now;
                const elapsed=(now-firstSample.now)/1000,speed=elapsed>0?(seconds-firstSample.seconds)/elapsed:0;
                const eta=duration>0&&elapsed>=12&&speed>0.001?Math.ceil(Math.max(0,duration-seconds)/speed):null;
                const patch={processedSeconds:seconds,mediaDurationSeconds:duration||null,conversionPercent:duration>0?Math.min(99,Math.floor(seconds*100/duration)):null,etaSeconds:eta,progressMeasuredAt:now,updatedAt:now};
                progressWork=progressWork.then(()=>lease.update(patch)).catch(()=>{});
            };
            const outputTemp=path.join(UPLOAD_DIR,"live-"+streamId+"-"+crypto.randomBytes(8).toString("hex")+".mp4");
            convertedPath=outputTemp;
            try{convertedPath=await convertVideoToMp4(assembledPath,0,null,null,{signal:lease.signal,onProgress,outputPath:outputTemp});}finally{await progressWork;}
            await lease.assert();
            if (path.extname(convertedPath).toLowerCase() !== ".mp4" ||
                !fs.existsSync(convertedPath) || fs.statSync(convertedPath).size < 1024) {
                throw new Error("The completed MP4 did not pass file verification.");
            }
            const outputStreams = await probeVideoStreams(convertedPath);
            if (outputStreams.videoCodec!=="h264"||(outputStreams.audioCodec&&outputStreams.audioCodec!=="aac")) throw new Error("The completed MP4 does not contain compatible H.264/AAC streams.");
            if(cacheReady){fs.renameSync(convertedPath,cacheReady);convertedPath=cacheReady;}
            }
            currentStage="saving-mp4";
            await lease.update({stage:"saving-mp4",cacheWorker:cacheReady?LIVE_RENDER_HOST:null,etaSeconds:null,conversionPercent:100,updatedAt:Date.now()});
            const created = await d.files.create({
                requestBody: {
                    name:(String(job.title || "ThoVid Live").replace(/[\\/]/g,"-").slice(0,100) || "ThoVid Live") + ".mp4",
                    parents:[job.folderId],
                    description:"Completed ThoVid livestream recording",
                    appProperties:{ thovidUploadId:uploadId, thovidLiveStreamId:streamId }
                },
                media:{ mimeType:"video/mp4", body:fs.createReadStream(convertedPath) },
                fields:"id,name,mimeType,size"
            },{signal:lease.signal,timeout:1800000});
            saved = created.data;
        }

        if (!saved?.id) throw new Error("Google Drive did not confirm the final MP4.");
        await lease.assert();
        await makePublic(saved.id);

        const streamBase=String(job.serverBase || process.env.RENDER_EXTERNAL_URL || (process.env.RENDER_EXTERNAL_HOSTNAME ? "https://"+process.env.RENDER_EXTERNAL_HOSTNAME : "https://thovid-server.onrender.com")).replace(/\/+$/,"");
        const now = Date.now();
        const video = {
            title:job.title || "Live stream",
            description:job.description || "Recorded live stream",
            thumbnail:job.thumbnail || "",
            thumbnailFileId:"",
            videoUrl:streamBase + "/stream/" + encodeURIComponent(saved.id),
            serverBase:streamBase,
            driveFileId:saved.id,
            driveUrl:"https://drive.google.com/file/d/" + saved.id + "/view",
            previewUrl:"https://drive.google.com/uc?export=view&id=" + saved.id,
            premiumOnly:false, views:0, likes:0, dislikes:0, likedBy:{}, dislikedBy:{},
            channelId:job.channelId, ownerId:job.ownerId, ownerEmail:job.ownerEmail || "",
            uploaded:new Date(now).toISOString(), publishedAt:now, scheduledAt:null,
            liveStream:true, liveStartedAt:Number(job.startedAt || job.createdAt || now),
            endedAt:Number(job.endedAt || now),
            liveDurationMs:Math.max(0, Number(job.endedAt || now)-Number(job.startedAt || job.createdAt || now)),
            sourceMode:job.sourceMode || ""
        };
        if (!job.videoId) throw new Error("The recording manifest is missing its video record ID.");

        // Publish the video record before marking the job complete or deleting any chunks.
        await lease.assert();
        await firebaseAdmin.database().ref("videos").child(job.videoId).transaction(existing=>existing||video,undefined,false);
        await lease.update({
            status:"complete", stage:"complete",etaSeconds:0,conversionPercent:100,
            fileId:saved.id,
            fileName:saved.name || "ThoVid Live.mp4",
            fileSize:Number(saved.size) || 0,
            videoId:job.videoId,
            completedAt:now,
            updatedAt:now,
            error:null,
            cleanupPending:true,cacheWorker:null
        });
        finished=true;

        // BIN files are deleted only after the MP4 exists in Drive and the
        // corresponding ThoVid video record has been saved successfully.
        try {
            await lease.assert();
            await cleanupLiveRecordingChunks(streamId, { ...job, chunks:job.chunks || {} });
        } catch (cleanupError) {
            console.warn("LIVE RECORDING BIN CLEANUP WILL RETRY:", streamId, cleanupError.message);
        }

        console.log("LIVE RECORDING COMPLETE:", {streamId, fileId:saved.id, chunks:chunks.length});
    } catch (error) {
        console.error("LIVE RECORDING PROCESSING ERROR:", streamId, error.stack || error);
        // Never overwrite a job owned by a replacement worker or discard source chunks.
        if(lease){
            if(await lease.finishPause().catch(()=>false)){console.log("LIVE RECORDING PAUSED:",streamId);return;}
            if(await lease.finishShutdown().catch(()=>false)){console.log("LIVE RECORDING REQUEUED AFTER SHUTDOWN:",streamId);return;}
            const retryCount=Number(lease.job.retryCount||0)+1;
            const needsAttention=liveFailureNeedsAttention(error,lease.job,currentStage,retryCount);
            await lease.update({
                status:needsAttention?"needs-attention":"retry-wait",stage:needsAttention?"needs-attention":"retry-wait",
                retryCount, retryAt:Date.now()+Math.min(900000,30000*Math.pow(2,retryCount-1)),
                error:recordingErrorMessage(error),lastProcessingError:{message:recordingErrorMessage(error),at:Date.now(),stage:currentStage,worker:LIVE_RENDER_HOST},autoRecoveryVersion:LIVE_AUTO_RECOVERY_VERSION,etaSeconds:null,updatedAt:Date.now()
            }).catch(()=>{});
        }
    } finally {
        if(lease)await lease.release();
        if (assembledPath&&assembledPath!==cacheSource) cleanup(assembledPath);
        if (convertedPath && convertedPath!==assembledPath&&convertedPath!==cacheReady) cleanup(convertedPath);
        if(finished){cleanup(cacheSource);cleanup(cacheReady);}
        try{pruneLiveCache();}catch(cacheError){console.warn("Live cache cleanup:",cacheError.message);}
        if (releaseSlot) releaseSlot();
        liveRecordingWorkers.delete(streamId);
    }
}

// Per-stream context cache: the owner check, manifest and chunk index are read
// from Firebase once, not on every 5-second segment.
const liveChunkContext = new Map();
const LIVE_CONTEXT_TTL_MS = 15 * 60 * 1000;
const LIVE_ADMIN_EMAIL = "thomaxthan4@gmail.com";

async function getLiveChunkContext(streamId, user, req) {
    const cached = liveChunkContext.get(streamId);
    if (cached && cached.expiresAt > Date.now()) {
        cached.expiresAt = Date.now() + LIVE_CONTEXT_TTL_MS;
        return cached;
    }
    const liveSnap = await firebaseAdmin.database().ref("liveStreams").child(streamId).get();
    if(liveSnap.val()?.recordingDeletedAt)throw Error("This recording was deleted by an administrator.");
    if (!liveSnap.exists()) {
        const error = new Error("Livestream not found.");
        error.httpStatus = 404;
        throw error;
    }
    const live = liveSnap.val();
    if (live.ownerId !== user.uid && user.email !== LIVE_ADMIN_EMAIL) {
        const error = new Error("You cannot save this livestream.");
        error.httpStatus = 403;
        throw error;
    }
    const ref = liveRecordingRef(streamId);
    let manifest = (await ref.get()).val();
    if (!manifest) {
        const folderId = await createOrFindVideoFolder("Live " + streamId, "live-" + streamId);
        manifest = {
            streamId, ownerId:live.ownerId, ownerEmail:live.ownerEmail || user.email || "",
            channelId:live.channelId, title:live.title || "Live stream",
            description:live.description || "", mimeType:declaredLiveMime(req),
            folderId, videoId:firebaseAdmin.database().ref("videos").push().key,
            serverBase:(requestBaseUrl(req)).replace(/\/+$/,""),
            startedAt:Number(live.createdAt || Date.now()), status:"recording", chunks:{}
        };
        await ref.set(manifest);
    }
    const context = {
        manifest,
        chunks: { ...(manifest.chunks || {}) },
        expiresAt: Date.now() + LIVE_CONTEXT_TTL_MS,
        lastStatusWriteAt: 0
    };
    if (liveChunkContext.size >= 200) {
        liveChunkContext.delete(liveChunkContext.keys().next().value);
    }
    liveChunkContext.set(streamId, context);
    return context;
}

app.post("/live/recording/chunk", liveRecordingChunkUpload.single("chunk"), async (req,res) => {
    try {
        const user = await getBearerUser(req);
        const streamId = String(req.body?.streamId || "");
        const index = Number(req.body?.index);
        if (!validLiveId(streamId) || !Number.isSafeInteger(index) || index < 0 || index > 200000 || !req.file?.buffer?.length) {
            return res.status(400).json({success:false,error:"Invalid recording segment."});
        }
        const [deleted,recordingStatus]=await Promise.all([firebaseAdmin.database().ref("deletedLiveRecordings").child(streamId).get(),liveRecordingRef(streamId).child("status").get()]);
        if(deleted.exists()||["deleting","delete-failed"].includes(recordingStatus.val()))return res.status(410).json({success:false,error:"Recording deleted or deleting."});
        const context = await getLiveChunkContext(streamId, user, req);
        if (context.manifest.ownerId !== user.uid && user.email !== LIVE_ADMIN_EMAIL) {
            return res.status(403).json({success:false,error:"Recording owner mismatch."});
        }
        const prior = context.chunks[String(index)];
        if (prior?.fileId) return res.json({success:true,index,fileId:prior.fileId,duplicate:true});

        const d = await getDrive();
        let saved = null;
        // Only a retry can have a copy already in Drive; skip the lookup on the normal path.
        if (String(req.body?.retry || "") === "1") {
            const existing = await findByAppProperty("thovidLiveChunkId", streamId + "-" + index);
            saved = existing.find(file => file.mimeType !== "application/vnd.google-apps.folder") || null;
        }
        if (!saved) {
            const created = await d.files.create({
                requestBody:{
                    name:"segment-" + String(index).padStart(8,"0") + ".bin",
                    parents:[context.manifest.folderId],
                    appProperties:{ thovidLiveChunkId:streamId + "-" + index, thovidLiveStreamId:streamId }
                },
                media:{ mimeType:"application/octet-stream", body:require("stream").Readable.from(req.file.buffer) },
                fields:"id,name,size"
            });
            saved = created.data;
        }
        if (!saved?.id) throw new Error("Google Drive did not confirm this recording segment.");
        const [deletedAfter,afterStatus]=await Promise.all([firebaseAdmin.database().ref("deletedLiveRecordings").child(streamId).get(),liveRecordingRef(streamId).child("status").get()]);
        if(deletedAfter.exists()||["deleting","delete-failed"].includes(afterStatus.val())){await trashRecordingAsset(d,saved.id,streamId);return res.status(410).json({success:false,error:"Recording deleted or deleting."});}
        const entry = { fileId:saved.id, size:Number(saved.size) || req.file.size, savedAt:Date.now() };
        const ref = liveRecordingRef(streamId);
        await ref.child("chunks").child(String(index)).set(entry);
        context.chunks[String(index)] = entry;

        const now = Date.now();
        if (now - context.lastStatusWriteAt > 30000) {
            context.lastStatusWriteAt = now;
            await ref.update({
                mimeType:declaredLiveMime(req)||normalizedLiveMime(context.manifest.mimeType)||"",
                lastChunkAt:now, updatedAt:now
            });
        }
        res.json({success:true,index,fileId:saved.id});
    } catch (error) {
        console.error("LIVE CHUNK SAVE ERROR:", error.message);
        res.status(error.message === "Sign in is required." ? 401 : (error.httpStatus || 500))
            .json({success:false,error:error.message || "Could not save recording segment."});
    }
});

// The browser declares the exact last index as soon as recording stops,
 // before the remaining queued segments finish transferring.
app.post("/live/recording/prepare/:streamId",async(req,res)=>{
    try{
        const user=await getBearerUser(req),streamId=String(req.params.streamId||""),chunkCount=Number(req.body?.chunkCount);
        if(!validLiveId(streamId)||!validExpectedLiveCount(chunkCount))return res.status(400).json({success:false,error:"Invalid recording declaration."});
        const db=firebaseAdmin.database(),live=(await db.ref("liveStreams").child(streamId).get()).val();
        if(!live)return res.status(404).json({success:false,error:"Livestream not found."});
        if(live.recordingDeletedAt)return res.status(410).json({success:false,error:"Recording deleted."});
        if(live.ownerId!==user.uid&&user.email!==LIVE_ADMIN_EMAIL)return res.status(403).json({success:false,error:"You cannot prepare this recording."});
        const result=await db.ref("liveRecordingDeclarations").child(streamId).transaction(previous=>{
            if(previous)return;
            return {ownerId:live.ownerId,channelId:live.channelId,chunkCount,declaredAt:Date.now(),
                thumbnail:String(req.body?.thumbnail||"").slice(0,250000),sourceMode:String(req.body?.sourceMode||"").slice(0,40),
                mimeType:normalizedLiveMime(req.body?.mimeType)};
        },undefined,false);
        const decl=result.snapshot.val();
        if(!decl||decl.ownerId!==live.ownerId||Number(decl.chunkCount)!==chunkCount)return res.status(409).json({success:false,error:"Recording declaration already exists with a different count."});
        res.status(202).json({success:true,chunkExpected:chunkCount});
        void recoverLiveRecordingFolders();
    }catch(error){res.status(error.message==="Sign in is required."?401:500).json({success:false,error:error.message||"Could not prepare recording recovery."});}
});
app.post("/live/recording/finalize/:streamId", async (req,res) => {
    try {
        const user = await getBearerUser(req);
        const streamId = String(req.params.streamId || "");
        if (!validLiveId(streamId)) return res.status(400).json({success:false,error:"Invalid stream ID."});
        const liveSnap = await firebaseAdmin.database().ref("liveStreams").child(streamId).get();
        if (!liveSnap.exists()) return res.status(404).json({success:false,error:"Livestream not found."});
        const live = liveSnap.val();
        if (live.ownerId !== user.uid && user.email !== "thomaxthan4@gmail.com") {
            return res.status(403).json({success:false,error:"You cannot finalize this recording."});
        }
        const ref = liveRecordingRef(streamId);
        const snap = await ref.get();
        if (!snap.exists()) return res.status(409).json({success:false,error:"No recording segments have reached Google Drive."});
        const chunkCount = Number(req.body?.chunkCount);
        if (!Number.isSafeInteger(chunkCount) || chunkCount < 1 || chunkCount > 200000) {
            return res.status(400).json({success:false,error:"Invalid recording segment count."});
        }
        const declared=(await firebaseAdmin.database().ref("liveRecordingDeclarations").child(streamId).get()).val();
        if(declared&&Number(declared.chunkCount)!==chunkCount)return res.status(409).json({success:false,error:"Final segment count does not match the recording declaration."});
        // Idempotent acceptance: a repeated finalize never resets an active or completed job.
        const accepted=await ref.transaction(job=>{
            if(job===null)return null;
            if(!job||job.ownerId!==live.ownerId)return;
            if(Number(job.chunkCount||0)>0&&job.status!=="recording")return;
            const now=Date.now();
            return {...job,status:"queued",queueVersion:LIVE_QUEUE_VERSION,chunkCount,
                mimeType:normalizedLiveMime(req.body?.mimeType)||normalizedLiveMime(declared?.mimeType)||normalizedLiveMime(job.mimeType)||"",
                queuedAt:now,endedAt:now,retryAt:0,
                thumbnail:String(req.body?.thumbnail||"").slice(0,250000),
                sourceMode:String(req.body?.sourceMode||"").slice(0,40),
                updatedAt:now,error:null};
        },undefined,false);
        const current=accepted.snapshot.val();
        if(!current||current.ownerId!==live.ownerId||Number(current.chunkCount||0)!==chunkCount)return res.status(409).json({success:false,error:"Recording segment count does not match the saved queue."});
        liveChunkContext.delete(streamId);
        void scanLiveRecordingQueue();
        res.status(202).json({success:true,status:current.status,queueVersion:current.queueVersion||1,chunkExpected:chunkCount});
    } catch (error) {
        res.status(error.message === "Sign in is required." ? 401 : 500)
            .json({success:false,error:error.message || "Could not finalize the recording."});
    }
});

// A creator can explicitly request retry of an ended job without deleting files
// or overriding an active worker. All backends share the authoritative queue.
app.post("/live/recording/retry/:streamId",async(req,res)=>{
    try{
        const user=await getBearerUser(req),streamId=String(req.params.streamId||"");
        if(!validLiveId(streamId))return res.status(400).json({success:false,error:"Invalid recording ID."});
        const db=firebaseAdmin.database(),live=(await db.ref("liveStreams").child(streamId).get()).val();
        if(!live||live.status!=="ended")return res.status(409).json({success:false,error:"Only ended livestreams can be recovered."});
        if(live.ownerId!==user.uid&&user.email!==LIVE_ADMIN_EMAIL)return res.status(403).json({success:false,error:"Not allowed."});
        const ref=liveRecordingRef(streamId),before=(await ref.get()).val();
        if(!before||!validExpectedLiveCount(Number(before.chunkCount)))return res.status(409).json({success:false,error:"The original final segment count is required before conversion."});
        const tx=await ref.transaction(job=>{
            if(job===null)return null;
            const now=Date.now();
            if(job.ownerId!==live.ownerId||job.channelId!==live.channelId||["complete","paused","pausing","deleting","delete-failed"].includes(job.status)||job.pauseRequested||!validExpectedLiveCount(Number(job.chunkCount)))return;
            if(Number(job.renderLease?.expiresAt||0)>now)return;
            // A legacy worker has no lease, so do not take a recently active legacy job.
            if(["finalizing","processing"].includes(job.status)&&now-Number(job.updatedAt||job.endedAt||0)<LIVE_LEGACY_RENDER_GRACE_MS)return;
            if(Number(job.retryRequestedAt||0)>now-60000)return;
            return {...job,status:"queued",stage:"queued",queueVersion:LIVE_QUEUE_VERSION,queuedAt:now,retryRequestedAt:now,
                retryCount:0,retryAt:0,error:null,renderLease:null,updatedAt:now,autoRecoveryVersion:LIVE_AUTO_RECOVERY_VERSION};
        },undefined,false);
        const job=tx.snapshot.val();
        if(!job||job.ownerId!==live.ownerId||job.channelId!==live.channelId)return res.status(409).json({success:false,error:"Recording not available."});
        if(!tx.committed&&!["queued","rendering","complete"].includes(job.status))return res.status(409).json({success:false,error:"Recording is already processing or retry is temporarily unavailable."});
        void scanLiveRecordingQueue();
        res.status(202).json({success:true,status:job.status,queueVersion:LIVE_QUEUE_VERSION,chunkExpected:Number(job.chunkCount)});
    }catch(error){res.status(error.message==="Sign in is required."?401:500).json({success:false,error:error.message||"Retry request failed."});}
});
// An authenticated admin monitor can request normal recovery scans and report
// which process actually owns a conversion. Never extend a lease from HTTP.
let lastAdminRecordingCheck=0;
app.post("/live/recording/admin/check",async(req,res)=>{
    res.set("Cache-Control","no-store");
    try{
        const user=await getBearerUser(req);
        if(user.email!==LIVE_ADMIN_EMAIL&&(await firebaseAdmin.database().ref("admins").child(user.uid).get()).val()!==true)return res.status(403).json({success:false,error:"Administrator access required."});
        const id=String(req.body?.streamId||"");
        if(!validLiveId(id))return res.status(400).json({success:false,error:"Invalid recording ID."});
        if(!liveWorkerDraining&&Date.now()-lastAdminRecordingCheck>=10000){
            lastAdminRecordingCheck=Date.now();
            void scanLiveAdminCommands();void scanExpiredLiveWorkers();void scanLiveRecordingQueue();
        }
        const active=activeRenderLeases.get(id),job=(await liveRecordingRef(id).get()).val();
        res.json({success:true,version:LIVE_QUEUE_VERSION,worker:LIVE_RENDER_HOST,instance:LIVE_WORKER_INSTANCE,draining:liveWorkerDraining,active:!!active,diagnostics:active?.diagnostics()||null,checkedAt:Date.now(),memoryBytes:process.memoryUsage().rss,jobStatus:job?.status||null,jobStage:job?.stage||null,leaseWorker:job?.renderLease?.worker||null,leaseExpiresAt:job?.renderLease?.expiresAt||null,block:liveQueueBlock(job)});
    }catch(error){res.status(401).json({success:false,error:"Could not verify admin access."});}
});
app.get("/live/recording/capabilities", (req,res)=>res.set("Cache-Control","no-store").json({success:true,queueVersion:LIVE_QUEUE_VERSION,folderRecovery:true,retryRecording:true}));
app.get("/live/recording/jobs", async(req,res)=>{
    try{
        const user=await getBearerUser(req);
        const snap=await firebaseAdmin.database().ref("liveRecordings").orderByChild("ownerId").equalTo(user.uid).get();
        const jobs=Object.entries(snap.val()||{}).filter(([id,job])=>validLiveId(id)&&(Number(job?.chunkCount||0)>0||job?.status==="awaiting-final-count"))
            .sort((a,b)=>Number(b[1].endedAt||b[1].updatedAt||0)-Number(a[1].endedAt||a[1].updatedAt||0)).slice(0,20)
            .map(([streamId,job])=>({streamId,status:job.status,queueVersion:job.queueVersion||1,chunkExpected:job.chunkCount,
                chunkCount:Object.keys(job.chunks||{}).length,stage:job.stage||null,worker:job.renderWorker||null,
                title:job.title||"Live stream",videoId:job.videoId||null,error:job.error||null,endedAt:job.endedAt||0,segmentsAssembled:Number(job.segmentsAssembled||0)}));
        if(jobs.some(job=>["queued","retry-wait","waiting-for-chunks","rendering"].includes(job.status)))void scanLiveRecordingQueue();
        res.set("Cache-Control","no-store").json({success:true,jobs});
    }catch(error){res.status(error.message==="Sign in is required."?401:500).json({success:false,error:error.message||"Could not read your recording queue."});}
});
app.get("/live/recording/status/:streamId", async (req,res) => {
    try {
        const user = await getBearerUser(req);
        const streamId = String(req.params.streamId || "");
        if (!validLiveId(streamId)) return res.status(400).json({success:false,error:"Invalid stream ID."});
        const snap = await liveRecordingRef(streamId).get();
        if (!snap.exists()) return res.status(404).json({success:false,error:"Recording not found."});
        const job = snap.val();
        if (job.ownerId !== user.uid && user.email !== "thomaxthan4@gmail.com") {
            return res.status(403).json({success:false,error:"Not allowed."});
        }
        // Status reads never start duplicate workers. The persistent scan handles retries.
        if(liveQueueEligible(job))void scanLiveRecordingQueue();
        res.set("Cache-Control","no-store").json({
            success:true,status:job.status,queueVersion:job.queueVersion||1,stage:job.stage||null,
            worker:job.renderWorker||null,queuedAt:job.queuedAt||null,retryAt:job.retryAt||null,
            chunkCount:Object.keys(job.chunks || {}).length,
            chunkExpected:Number(job.chunkCount || 0),segmentsAssembled:Number(job.segmentsAssembled||0),
            fileId:job.fileId || null,fileName:job.fileName || null,
            videoId:job.videoId || null,error:job.error || null
        });
    } catch (error) {
        res.status(401).json({success:false,error:error.message || "Could not read recording status."});
    }
});
// ---------------- END THOVID_DURABLE_LIVE_RECORDING_V1 ----------------
// Final MP4 conversion runs in the background after Drive has acknowledged every segment.


// OBS WHIP signaling. The browser receives the media; Render relays signaling only.
// HTTPS polling and WebSocket clients share one authenticated session registry.
const obsControl = new WebSocket.Server({ noServer:true, maxPayload:256*1024 });
const obsSessions = new Map();
const obsHttpSessions = new Map();
const OBS_IDLE_MS = 300000;
const OBS_KEY_MS = 24*60*60*1000;
function obsAlive(s) {
    return !!s && !s.closed && Date.now() <= s.expires &&
        Date.now()-s.lastSeen <= OBS_IDLE_MS &&
        (!s.ws || s.ws.readyState === WebSocket.OPEN);
}
function obsNotify(s,message) {
    if (s.ws) { wsSend(s.ws,message); return; }
    const event = {...message,seq:++s.seq};
    s.events.push(event);
    if (s.events.length>128) s.events.shift();
    s.wake?.();
}
function obsCloseSession(s,reason="OBS session ended.") {
    if (!s || s.closed) return;
    s.closed=true;
    obsNotify(s,{type:"ended",message:reason});
    obsSessions.delete(s.key);
    if (s.controlId) obsHttpSessions.delete(s.controlId);
    s.fail?.(410);
    if (s.ws?.readyState === WebSocket.OPEN) s.ws.close(1000,"OBS session ended.");
}
function obsResetAttempt(s,reason) {
    if(!s || s.closed)return;
    s.id=null;
    s.etag=null;
    s.remoteUfrag=null;
    s.expires=Date.now()+OBS_KEY_MS;
    obsNotify(s,{type:"attempt-ended",message:reason,expiresAt:s.expires});
}
function obsError(status,message) { const e=new Error(message); e.httpStatus=status; return e; }
async function obsAuthorize(token,channelId) {
    if (!firebaseAdminReady) throw obsError(503,"Account verification is unavailable on this server.");
    let user;
    try { user=await firebaseAdmin.auth().verifyIdToken(token); }
    catch { throw obsError(401,"Sign in again. Your ThoVid session could not be verified."); }
    if (typeof channelId!=="string" || !channelId || channelId.length>150 || /[.#$\[\]\/]/.test(channelId))
        throw obsError(400,"Select a valid ThoVid channel.");
    let channel;
    try { channel=await firebaseAdmin.database().ref("channels").child(channelId).child("ownerId").get(); }
    catch { throw obsError(503,"Channel verification is temporarily unavailable."); }
    if (channel.val()!==user.uid) throw obsError(403,"You must select a channel owned by your account.");
    return user;
}
function obsCreateSession(user,channelId,ws,replaceActive=false) {
    for(const s of obsSessions.values()) {
        if (!obsAlive(s)) obsCloseSession(s,"OBS session expired.");
        else if(s.uid===user.uid) {
            if(s.id && !replaceActive) throw obsError(409,"An OBS stream is already connected. End it or use Reset OBS key.");
            obsCloseSession(s,"A new OBS key was requested.");
        }
    }
    const key=crypto.randomBytes(32).toString("hex");
    const s={key,uid:user.uid,channelId,ws,expires:Date.now()+OBS_KEY_MS,lastSeen:Date.now(),events:[],seq:0};
    if(!ws) {
        s.controlId=crypto.randomBytes(16).toString("hex");
        s.controlKey=crypto.randomBytes(32).toString("hex");
        obsHttpSessions.set(s.controlId,s);
    }
    obsSessions.set(key,s);
    return s;
}
obsControl.on("connection",ws=>{
    let session;
    ws.on("error",()=>ws.terminate());
    const expiry=setTimeout(()=>ws.terminate(),25000);
    ws.once("close",()=>{clearTimeout(expiry);obsCloseSession(session);});
    ws.once("message",async raw=>{
        try {
            const {token,channelId,replaceActive}=JSON.parse(raw);
            const user=await obsAuthorize(token,channelId);
            if(ws.readyState!==WebSocket.OPEN)return;
            session=obsCreateSession(user,channelId,ws,replaceActive===true);
            clearTimeout(expiry);
            ws.on("pong",()=>{session.lastSeen=Date.now();});
            ws.on("message",raw=>{
                let msg;
                try{msg=JSON.parse(raw);}catch{return ws.close(1008);}
                session.lastSeen=Date.now();
                if(msg.type==="ping")return wsSend(ws,{type:"pong"});
                if(msg.type==="answer"&&session.answer)session.answer(msg.sdp);
                if(msg.type==="reject"&&session.fail)session.fail(406);
                if(msg.type==="retry"){if(session.fail)session.fail(410);else obsResetAttempt(session,"OBS connection reset.");}
            });
            wsSend(ws,{type:"ready",key:session.key,iceServers:getLiveIceServers(),obsVersion:3,expiresAt:session.expires});
        } catch(error) {
            const message=error.httpStatus?error.message:"OBS authorization failed. Try signing in again.";
            wsSend(ws,{type:"error",message,status:error.httpStatus||500});
            ws.close(1008,message.slice(0,100));
        }
    });
});
setInterval(()=>{
    for(const s of obsSessions.values()) {
        if(!obsAlive(s)) obsCloseSession(s,"OBS session expired or the creator disconnected.");
        else if(s.ws?.readyState===WebSocket.OPEN)s.ws.ping();
    }
},15000).unref();

// The OBS key is for ingest only. The separate control key is for the creator's
// browser. Neither is placed in a URL query, stored in Firebase, or logged.
app.post("/live/obs/session",async(req,res)=>{
    res.set("Cache-Control","no-store");
    try {
        const token=/^Bearer\s+(.+)$/i.exec(req.get("authorization")||"")?.[1];
        const channelId=req.body?.channelId;
        const user=await obsAuthorize(token,channelId);
        const s=obsCreateSession(user,channelId,null,req.body?.replaceActive===true);
        res.status(201).json({key:s.key,controlId:s.controlId,controlKey:s.controlKey,iceServers:getLiveIceServers(),obsVersion:3,expiresAt:s.expires});
    }catch(error){
        res.status(error.httpStatus||500).json({error:error.httpStatus?error.message:"Could not create an OBS key."});
    }
});
function obsHttpAuth(req,res,next){
    res.set("Cache-Control","no-store");
    const s=obsHttpSessions.get(req.params.controlId);
    const token=/^Bearer ([a-f0-9]{64})$/i.exec(req.get("authorization")||"")?.[1];
    if(!s || token!==s.controlKey)return res.status(401).json({error:"OBS session expired or its control key is invalid."});
    if(!obsAlive(s)){obsCloseSession(s,"OBS session expired.");return res.status(410).json({error:"OBS session expired. Generate a new key."});}
    s.lastSeen=Date.now();
    req.obs=s;next();
}
app.get("/live/obs/session/:controlId/events",obsHttpAuth,(req,res)=>{
    const s=req.obs;
    const after=Math.max(0,Math.min(s.seq,Number(req.query.after)||0));
    s.events=s.events.filter(event=>event.seq>after);
    if(s.wake) return res.status(409).json({error:"Another OBS event request is still open."});
    let timer;
    const finish=()=>{
        clearTimeout(timer);
        if(s.wake===finish)s.wake=null;
        if(!res.destroyed&&!res.writableEnded)res.json({events:s.events.filter(event=>event.seq>after)});
    };
    if(s.events.length)return finish();
    s.wake=finish;
    timer=setTimeout(finish,18000);
    res.once("close",()=>{clearTimeout(timer);if(s.wake===finish)s.wake=null;});
});
app.post("/live/obs/session/:controlId/answer",obsHttpAuth,(req,res)=>{
    const s=req.obs;
    if(!s.answer)return res.status(409).json({error:"OBS no longer has a pending connection."});
    if(req.body?.type==="reject")s.fail?.(406);
    else if(typeof req.body?.sdp==="string")s.answer(req.body.sdp);
    else return res.status(400).json({error:"Invalid OBS answer."});
    res.status(204).end();
});
app.post("/live/obs/session/:controlId/retry",obsHttpAuth,(req,res)=>{
    const s=req.obs;
    if(s.fail)s.fail(410);
    else obsResetAttempt(s,"OBS connection reset.");
    res.status(204).end();
});
app.delete("/live/obs/session/:controlId",obsHttpAuth,(req,res)=>{
    res.status(204).end();
    obsCloseSession(req.obs,"Creator disconnected OBS.");
});

function obsSession(req,res,next){
    res.set("Cache-Control","no-store");
    const key=/^Bearer ([a-f0-9]{64})$/i.exec(req.get("authorization")||"")?.[1];
    const s=obsSessions.get(key);
    if(!obsAlive(s)){
        if(s)obsCloseSession(s,"OBS session expired.");
        return res.status(401).set("WWW-Authenticate","Bearer").send("OBS key is invalid or expired. Generate a new key in ThoVid.");
    }
    req.obs=s;next();
}
function obsIceLinks(){
    return getLiveIceServers().flatMap(server=>(Array.isArray(server.urls)?server.urls:[server.urls]).flatMap(url=>{
        if(typeof url!=="string"||!/^(stun|turn|turns):[^\s<>"\x00-\x1f]+$/i.test(url))return [];
        const link='<'+url+'>; rel="ice-server"';
        if(/^stun:/i.test(url))return [link];
        if(typeof server.username!=="string"||typeof server.credential!=="string")return [];
        return [link+'; username='+JSON.stringify(server.username)+'; credential='+JSON.stringify(server.credential)+'; credential-type="password"'];
    }));
}
app.post("/live/whip",obsSession,express.text({type:"application/sdp",limit:"96kb"}),(req,res)=>{
    const s=req.obs;
    if(s.id)return res.status(409).send("This OBS key is already connected. Generate a new key.");
    if(!req.is("application/sdp"))return res.sendStatus(415);
    if(typeof req.body!=="string"||!/^v=0/.test(req.body)||!/^m=video /m.test(req.body))return res.status(400).send("OBS must offer a video track.");
    s.id=crypto.randomBytes(16).toString("hex");
    s.remoteUfrag=req.body.match(/^a=ice-ufrag:([^\r\n]+)/m)?.[1];
    s.etag='"'+s.id+'"';
    const timer=setTimeout(()=>s.fail?.(504),28000);
    function finish(){clearTimeout(timer);s.fail=s.answer=null;}
    s.fail=status=>{
        finish();
        const reason=status===504?"Browser did not answer the OBS video offer in time.":status===406?"Browser rejected the OBS video offer.":"OBS connection was cancelled.";
        if(!res.destroyed&&!res.writableEnded)res.status(status).send(reason);
        console.warn("OBS WHIP negotiation failed:",status);
        obsResetAttempt(s,reason);
    };
    res.once("close",()=>{if(!res.writableEnded)s.fail?.(410);});
    s.answer=sdp=>{
        if(typeof sdp!=="string"||!sdp.startsWith("v=0")||sdp.length>128*1024)return s.fail(406);
        finish();
        s.expires=Infinity;
        const links=obsIceLinks();
        if(links.length)res.set("Link",links.join(", "));
        res.status(201).set({"Location":requestBaseUrl(req)+"/live/whip/"+s.id,"ETag":s.etag,"Accept-Patch":"application/trickle-ice-sdpfrag"})
            .type("application/sdp").send(Buffer.from(sdp,"utf8"));
        console.info("OBS WHIP answer delivered");
    };
    obsNotify(s,{type:"offer",sdp:req.body});
});
app.patch("/live/whip/:id",obsSession,express.text({type:"application/trickle-ice-sdpfrag",limit:"48kb"}),(req,res)=>{
    const s=req.obs;
    if(s.id!==req.params.id||s.answer)return res.sendStatus(404);
    if(!req.is("application/trickle-ice-sdpfrag"))return res.sendStatus(415);
    if(req.get("if-match")==="*")return res.status(422).send("ICE restarts require a new OBS key.");
    if(req.get("if-match")&&req.get("if-match")!==s.etag)return res.sendStatus(412);
    if(typeof req.body!=="string")return res.sendStatus(400);
    const ufrags=[...req.body.matchAll(/^a=ice-ufrag:([^\r\n]+)/gm)].map(m=>m[1]);
    if(s.remoteUfrag&&ufrags.some(ufrag=>ufrag!==s.remoteUfrag))return res.sendStatus(422);
    obsNotify(s,{type:"ice",fragment:req.body});
    res.status(204).end();
});
app.delete("/live/whip/:id",obsSession,(req,res)=>{
    if(req.obs.id!==req.params.id)return res.sendStatus(404);
    res.status(200).end();
    obsResetAttempt(req.obs,"OBS stopped streaming.");
});


app.post("/live/create", async (req, res) => {
    try {
        const user = await getBearerUser(req);
        const channelId = String(req.body?.channelId || "").slice(0, 150);
        if (!channelId) return res.status(400).json({ success:false, error:"A channel is required." });
        const channelSnap = await firebaseAdmin.database().ref("channels").child(channelId).get();
        if (!channelSnap.exists() || (channelSnap.val()?.ownerId !== user.uid && user.email !== "thomaxthan4@gmail.com")) {
            return res.status(403).json({ success:false, error:"You can only start a livestream from your own channel." });
        }

        const streamId = crypto.randomBytes(16).toString("hex");
        const session = {
            streamId,
            ownerId: user.uid,
            ownerEmail: user.email || "",
            channelId,
            title: String(req.body?.title || "Live stream").slice(0, 100),
            description: String(req.body?.description || "").slice(0, 2000),
            category: String(req.body?.category || "Entertainment").slice(0, 60),
            madeForKids: req.body?.madeForKids === true,
            status: "waiting",
            createdAt: Date.now(),
            viewerCount: 0,
            serverBase: requestBaseUrl(req).replace(/\/+$/, ""),
            heartbeatAt: Date.now()
        };
        await firebaseAdmin.database().ref("liveStreams").child(streamId).set(session);
        liveRooms.set(streamId, { publisher:null, viewers:new Map(), ownerId:user.uid, publisherLostAt:0, endTimer:null, countTimer:null });
        res.set("Cache-Control", "no-store");
        res.json({ success:true, streamId, viewerUrl: String(req.headers.origin || "") + "?live=" + streamId, maxViewers:MAX_LIVE_VIEWERS });
    } catch (error) {
        console.error("LIVE CREATE ERROR:", error.message);
        const status = error.message === "Sign in is required." ? 401 :
            error.message === "Firebase Admin is not configured." ? 503 :
            (error.httpStatus || 500);
        res.status(status).json({ success:false, error:error.message || "Could not create live stream." });
    }
});

const LIVE_PUBLISHER_GRACE_MS = Math.max(15000, Number(process.env.LIVE_PUBLISHER_GRACE_MS) || 60000);
const LIVE_HEARTBEAT_MS = 30 * 1000;
const LIVE_STALE_MS = 100 * 1000;

function hostnameOf(value) {
    try { return new URL(String(value)).hostname.toLowerCase(); } catch { return ""; }
}
function requestHostname(req) {
    return String(req?.headers?.host || "").split(":")[0].toLowerCase();
}
// A stream belongs to the one server that created it (its WebRTC signaling
// room only exists there). Any OTHER server must never end that stream just
// because it has no local room for it.
function liveHostedHere(streamId, session, host) {
    const owner = hostnameOf(session?.serverBase);
    if (owner) return owner === host;
    return liveRooms.has(streamId);
}
function liveError(message, code) {
    const error = new Error(message);
    error.liveCode = code;
    return error;
}

async function thovidMarkLiveEnded(streamId, reason = "publisher-disconnected") {
    const room = liveRooms.get(streamId);
    if (room?.endTimer) { clearTimeout(room.endTimer); room.endTimer = null; }
    if (room?.countTimer) { clearTimeout(room.countTimer); room.countTimer = null; }
    const db = firebaseAdmin.database();
    const updates = {};
    updates["liveStreams/" + streamId + "/status"] = "ended";
    updates["liveStreams/" + streamId + "/endedAt"] = Date.now();
    updates["liveStreams/" + streamId + "/viewerCount"] = 0;
    updates["activeLiveStreams/" + streamId] = null;
    try { await db.ref().update(updates); }
    catch (error) { console.warn("Could not clear stale live stream " + streamId + " (" + reason + "):", error.message); }
    if (room) {
        for (const viewer of room.viewers.values()) {
            wsSend(viewer.ws, {type:"stream-ended"});
            try { viewer.ws.close(); } catch {}
        }
        if (room.publisher) {
            wsSend(room.publisher.ws, {type:"stream-ended"});
            try { room.publisher.ws.close(); } catch {}
        }
        liveRooms.delete(streamId);
    }
}

app.get("/live/status/:streamId", async (req, res) => {
    res.set("Cache-Control", "no-store");
    try {
        const streamId = String(req.params.streamId || "");
        if (!validLiveId(streamId)) return res.status(400).json({success:false,error:"Invalid stream ID."});
        const db = firebaseAdmin.database();
        const snap = await db.ref("liveStreams").child(streamId).get();
        if (!snap.exists()) {
            await db.ref("activeLiveStreams").child(streamId).remove().catch(() => {});
            return res.status(404).json({success:false,status:"ended",error:"Live stream not found."});
        }
        const value = snap.val();
        if (value.status === "ended") {
            return res.status(410).json({success:false,streamId,status:"ended",error:"This stream has ended."});
        }
        const now = Date.now();
        const hostedHere = liveHostedHere(streamId, value, requestHostname(req));
        let live = value.status === "live";

        if (hostedHere) {
            const room = liveRooms.get(streamId);
            const publisherConnected = !!room?.publisher && room.publisher.ws.readyState === WebSocket.OPEN;
            // A dropped signaling socket is given time to reconnect before the
            // stream is declared dead (also covers a fresh restart of this server).
            const withinGrace = room
                ? (room.publisherLostAt && now - room.publisherLostAt < LIVE_PUBLISHER_GRACE_MS)
                : (now - SERVER_STARTED_AT < LIVE_PUBLISHER_GRACE_MS);
            if (live && !publisherConnected && !withinGrace) {
                await thovidMarkLiveEnded(streamId, "publisher-missing");
                return res.status(410).json({success:false,streamId,status:"ended",error:"This stream has ended or the broadcaster disconnected."});
            }
        } else if (live) {
            // Hosted on another server: trust its Firebase heartbeat, never mutate.
            if (now - Number(value.heartbeatAt || 0) > LIVE_STALE_MS) {
                return res.status(409).json({success:false,streamId,status:"stale",liveServer:value.serverBase || "",error:"Waiting for the hosting server's heartbeat."});
            }
        }
        if (!live) return res.status(409).json({success:false,streamId,status:value.status || "waiting",error:"This stream is not live yet."});

        res.json({success:true,streamId,title:value.title || "Live stream",description:value.description || "",category:value.category || "Entertainment",madeForKids:value.madeForKids === true,status:"live",channelId:value.channelId,viewerCount:Number(value.viewerCount || 0),liveServer:value.serverBase || ""});
    } catch (error) {
        res.status(500).json({success:false,error:"Could not read live stream status."});
    }
});

app.post("/live/end/:streamId", async (req, res) => {
    try {
        const user = await getBearerUser(req);
        const streamId = String(req.params.streamId || "");
        if (!validLiveId(streamId)) return res.status(400).json({success:false,error:"Invalid stream ID."});
        const ref = firebaseAdmin.database().ref("liveStreams").child(streamId);
        const snap = await ref.get();
        if (!snap.exists()) return res.status(404).json({success:false,error:"Live stream not found."});
        if (snap.val().ownerId !== user.uid && user.email !== "thomaxthan4@gmail.com") {
            return res.status(403).json({success:false,error:"You cannot end this stream."});
        }
        await thovidMarkLiveEnded(streamId, "api-end-request");
        const room = liveRooms.get(streamId);
        if (room?.publisher) {
            try { room.publisher.ws.send(JSON.stringify({type:"stream-ended"})); } catch {}
            try { room.publisher.ws.close(); } catch {}
        }
        res.set("Cache-Control", "no-store").json({success:true});
    } catch (error) {
        res.status(401).json({success:false,error:error.message || "Could not end stream."});
    }
});

// ---------------- ThoVid Party Watch API ----------------
// Party Watch rooms live in the shared Firebase Realtime Database so any
// correctly configured server can serve the same room after failover.
function validPartyWatchId(id) {
    return /^[a-f0-9]{32}$/.test(String(id || ""));
}
async function requirePartyWatchPremium(user) {
    const snap = await firebaseAdmin.database().ref("premiumEntitlements").child(user.uid).get();
    const entitlement = snap.val() || {};
    if (entitlement.active !== true || Number(entitlement.expiresAt || 0) <= Date.now()) {
        const error = new Error("An active ThoVid Premium membership is required for Party Watch.");
        error.httpStatus = 403;
        throw error;
    }
}
async function getPartyWatchRoom(roomId) {
    if (!validPartyWatchId(roomId)) {
        const error = new Error("Invalid Party Watch room ID.");
        error.httpStatus = 400;
        throw error;
    }
    const ref = firebaseAdmin.database().ref("partyWatchRooms").child(roomId);
    const snap = await ref.get();
    if (!snap.exists() || snap.val()?.status !== "active") {
        const error = new Error("This Party Watch room has ended or does not exist.");
        error.httpStatus = 404;
        throw error;
    }
    return { ref, room: snap.val() };
}
function partyWatchError(res, error) {
    const status = Number(error.httpStatus) || (error.message === "Sign in is required." ? 401 : 500);
    return res.status(status).set("Cache-Control", "no-store").json({ success:false, error:error.message || "Party Watch request failed." });
}
app.post("/party-watch/create", async (req, res) => {
    try {
        const user = await getBearerUser(req);
        await requirePartyWatchPremium(user);
        const roomId = crypto.randomBytes(16).toString("hex");
        const room = {
            roomId, hostUid:user.uid, hostName:String(user.name || user.email || "Host").slice(0,80),
            status:"active", createdAt:Date.now(),
            participants:{ [user.uid]:{ uid:user.uid, name:String(user.name || user.email || "Host").slice(0,80), joinedAt:Date.now(), role:"host" } },
            messages:{}, selectedVideo:null, playback:{ paused:true, currentTime:0, updatedAt:Date.now(), updatedBy:user.uid }
        };
        await firebaseAdmin.database().ref("partyWatchRooms").child(roomId).set(room);
        res.set("Cache-Control","no-store").json({success:true,roomId,room});
    } catch (error) { partyWatchError(res,error); }
});
app.post("/party-watch/:roomId/join", async (req, res) => {
    try {
        const user = await getBearerUser(req);
        await requirePartyWatchPremium(user);
        const {ref,room} = await getPartyWatchRoom(req.params.roomId);
        const participants = room.participants || {};
        if (!participants[user.uid] && Object.keys(participants).length >= 6) {
            const error = new Error("This Party Watch room is full (6 people maximum, including the host)."); error.httpStatus=409; throw error;
        }
        await ref.child("participants").child(user.uid).set({
            uid:user.uid, name:String(user.name || user.email || "ThoVid user").slice(0,80),
            joinedAt:participants[user.uid]?.joinedAt || Date.now(),
            role:room.hostUid===user.uid ? "host" : "member"
        });
        res.set("Cache-Control","no-store").json({success:true,roomId:req.params.roomId});
    } catch (error) { partyWatchError(res,error); }
});
app.post("/party-watch/:roomId/invite", async (req, res) => {
    try {
        const user = await getBearerUser(req);
        await requirePartyWatchPremium(user);
        const {ref,room} = await getPartyWatchRoom(req.params.roomId);
        if (room.hostUid !== user.uid) { const e=new Error("Only the host can invite people.");e.httpStatus=403;throw e; }
        const recipientUid=String(req.body?.recipientUid || "").trim();
        if (!/^[A-Za-z0-9_-]{10,150}$/.test(recipientUid)) { const e=new Error("Enter a valid ThoVid user ID.");e.httpStatus=400;throw e; }
        if (recipientUid===user.uid) { const e=new Error("You are already the host.");e.httpStatus=400;throw e; }
        const senderName=String(user.name || user.email || "A ThoVid Premium member").slice(0,80);
        const notificationRef=firebaseAdmin.database().ref("users").child(recipientUid).child("notifications").push();
        await notificationRef.set({
            title:"Party Watch invitation",
            message:senderName+" invited you to watch videos together. Room code: "+req.params.roomId,
            type:"party_watch_invite", partyWatchId:req.params.roomId,
            senderUid:user.uid, senderName, createdAt:Date.now(), read:false
        });
        res.set("Cache-Control","no-store").json({success:true});
    } catch (error) { partyWatchError(res,error); }
});
app.post("/party-watch/:roomId/message", async (req, res) => {
    try {
        const user = await getBearerUser(req);
        await requirePartyWatchPremium(user);
        const {ref,room} = await getPartyWatchRoom(req.params.roomId);
        if (!room.participants?.[user.uid]) { const e=new Error("Join this room before chatting.");e.httpStatus=403;throw e; }
        const message=String(req.body?.message || "").trim().slice(0,500);
        if (!message) { const e=new Error("Message cannot be empty.");e.httpStatus=400;throw e; }
        if(!await acceptSocialPost(user.uid,true))return res.status(429).json({error:"Please wait before sending another message."});
        const item=ref.child("messages").push();
        await item.set({uid:user.uid,name:String(user.name || user.email || "ThoVid user").slice(0,80),text:message,createdAt:Date.now()});
        res.set("Cache-Control","no-store").json({success:true,messageId:item.key});
    } catch (error) { partyWatchError(res,error); }
});
app.post("/party-watch/:roomId/video", async (req, res) => {
    try {
        const user = await getBearerUser(req);
        await requirePartyWatchPremium(user);
        const {ref,room} = await getPartyWatchRoom(req.params.roomId);
        if (room.hostUid !== user.uid) { const e=new Error("Only the host can choose the room video.");e.httpStatus=403;throw e; }
        const videoId=String(req.body?.videoId || "").trim();
        if (!/^[A-Za-z0-9_-]{1,180}$/.test(videoId)) { const e=new Error("Invalid video ID.");e.httpStatus=400;throw e; }
        const snap=await firebaseAdmin.database().ref("videos").child(videoId).get();
        if (!snap.exists()) { const e=new Error("That video could not be found.");e.httpStatus=404;throw e; }
        const video=snap.val() || {};
        if (video.terminated || video.banned) { const e=new Error("That video is unavailable.");e.httpStatus=403;throw e; }
        await ref.child("selectedVideo").set({
            videoId, title:String(video.title || "Untitled").slice(0,160),
            thumbnail:String(video.thumbnailUrl || video.thumbnail || video.thumbnailURL || "").slice(0,1500),
            views:Number(video.views || video.viewCount || 0),
            likes:Number(video.likes || 0), dislikes:Number(video.dislikes || 0),
            selectedAt:Date.now(), selectedBy:user.uid
        });
        await ref.child("playback").set({paused:true,currentTime:0,updatedAt:Date.now(),updatedBy:user.uid});
        res.set("Cache-Control","no-store").json({success:true});
    } catch (error) { partyWatchError(res,error); }
});
app.post("/party-watch/:roomId/playback", async (req, res) => {
    try {
        const user = await getBearerUser(req);
        await requirePartyWatchPremium(user);
        const {ref,room} = await getPartyWatchRoom(req.params.roomId);
        if (room.hostUid !== user.uid) { const e=new Error("Only the host controls playback.");e.httpStatus=403;throw e; }
        const currentTime=Math.max(0,Math.min(86400,Number(req.body?.currentTime) || 0));
        await ref.child("playback").set({paused:req.body?.paused===true,currentTime,updatedAt:Date.now(),updatedBy:user.uid});
        res.set("Cache-Control","no-store").json({success:true});
    } catch (error) { partyWatchError(res,error); }
});
app.post("/party-watch/:roomId/leave", async (req, res) => {
    try {
        const user = await getBearerUser(req);
        const {ref,room} = await getPartyWatchRoom(req.params.roomId);
        if (room.hostUid === user.uid) { const e=new Error("The host must end the meeting for everyone.");e.httpStatus=409;throw e; }
        await ref.child("participants").child(user.uid).remove();
        res.set("Cache-Control","no-store").json({success:true,left:true});
    } catch (error) { partyWatchError(res,error); }
});
app.post("/party-watch/:roomId/end", async (req, res) => {
    try {
        const user = await getBearerUser(req);
        const {ref,room} = await getPartyWatchRoom(req.params.roomId);
        if (room.hostUid !== user.uid) { const e=new Error("Only the host can end this meeting.");e.httpStatus=403;throw e; }
        // Removing the entire room atomically deletes chat, participants and playback.
        await ref.remove();
        res.set("Cache-Control","no-store").json({success:true,ended:true});
    } catch (error) { partyWatchError(res,error); }
});

// Consistent JSON errors for unknown routes and upload middleware failures.
// CORS headers are repeated here so application-level 404/413/500 responses
// remain readable by the GitHub Pages frontend.
app.use((req, res) => {
    // Keep the exact origin set by the CORS middleware above.
    res.setHeader("Cache-Control", "no-store");
    res.status(404).json({
        success: false,
        error: "Endpoint not found: " + req.method + " " + req.path
    });
});

app.use((error, req, res, next) => {
    console.error("HTTP REQUEST ERROR:", error?.stack || error);

    const isMulterError = error instanceof multer.MulterError;
    const status = Number(error?.status || error?.statusCode) ||
        (isMulterError ? (error.code === "LIMIT_FILE_SIZE" ? 413 : 400) : 500);
    const message = status === 413
        ? "Upload is too large. The maximum video size is 1 GB per file."
        : (isMulterError
            ? (error.message || "The uploaded file could not be read.")
            : (error?.message || "The server could not complete this request."));

    // A failed multipart read must free its receive slot and record the failure,
    // otherwise /upload/status would report "receiving" forever.
    req.finishReceive?.();
    if (req.thovidUploadId) {
        const state = uploadJobStates.get(req.thovidUploadId);
        if (!state || state.status === "receiving") {
            rememberUploadState(req.thovidUploadId, {
                status: "failed",
                error: message,
                retryable: status !== 413 && !(isMulterError && error.code !== "LIMIT_UNEXPECTED_FILE")
            });
        }
    }

    if (res.headersSent || res.destroyed) return next(error);
    // Preserve Access-Control-Allow-Origin from the CORS middleware.
    res.setHeader("Cache-Control", "no-store");
    res.status(status >= 400 && status < 600 ? status : 500).json({
        success: false,
        retryable: status !== 413,
        error: message
    });
});

const server = http.createServer(app);
// Avoid Node's own request/socket timeout interrupting large video uploads.
// The hosting provider's edge/proxy timeout still applies independently.
server.requestTimeout = 0;
server.timeout = 0;
server.keepAliveTimeout = 120000;
// Must be GREATER than keepAliveTimeout, otherwise sockets are closed under
// the proxy's feet and Render returns 502 (which the browser reports as CORS).
server.headersTimeout = 125000;
const wss = new WebSocket.Server({ noServer:true, maxPayload: 1024 * 1024 });

server.on("upgrade", (request, socket, head) => {
    let pathname = "";
    try { pathname = new URL(request.url, "http://localhost").pathname; } catch {}
    if (pathname === "/live/obs") {
        if (!THOVID_ALLOWED_ORIGINS.has(request.headers.origin)) return socket.destroy();
        return obsControl.handleUpgrade(request,socket,head,ws=>obsControl.emit("connection",ws));
    }
    if (pathname !== LIVE_WS_PATH) {
        socket.destroy();
        return;
    }
    wss.handleUpgrade(request, socket, head, ws => wss.emit("connection", ws, request));
});

function wsSend(ws, value) {
    if (ws && ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(value));
}

async function updateLiveViewerCount(streamId, room) {
    const count = room.viewers.size;
    try {
        await firebaseAdmin.database().ref("liveStreams").child(streamId).update({viewerCount:count});
    } catch (error) {
        console.warn("Could not update live viewer count:", error.message);
    }
}
// Joins/leaves arrive in bursts; one Firebase write per 1.5 s is enough.
function scheduleViewerCount(streamId, room) {
    if (room.countTimer) return;
    room.countTimer = setTimeout(() => {
        room.countTimer = null;
        void updateLiveViewerCount(streamId, room);
    }, 1500);
}

wss.on("connection", (ws, request) => {
    let client = null;
    const reqHost = String(request?.headers?.host || "").split(":")[0].toLowerCase();
    ws.isAlive = true;
    ws.on("pong", () => { ws.isAlive = true; });
    let authTimer = setTimeout(() => {
        wsSend(ws,{type:"error",message:"Authentication timed out."});
        ws.close();
    }, 10000);

    ws.on("message", async raw => {
        ws.isAlive = true;
        let message;
        try { message = JSON.parse(raw.toString()); } catch { return wsSend(ws,{type:"error",message:"Invalid message."}); }
        if (message.type === "ping") return wsSend(ws,{type:"pong"});

        if (!client) {
            if (message.type !== "auth" || !message.token || !validLiveId(message.streamId) ||
                !["publisher","viewer"].includes(message.role)) {
                wsSend(ws,{type:"error",message:"Invalid live connection request."});
                ws.close();
                return;
            }
            try {
                const decoded = await firebaseAdmin.auth().verifyIdToken(String(message.token));
                const snap = await firebaseAdmin.database().ref("liveStreams").child(message.streamId).get();
                if (!snap.exists()) throw liveError("Live stream does not exist.", "missing");
                const session = snap.val();
                if (session.status === "ended") throw liveError("This stream has ended.", "ended");

                // Wrong server: report where the stream lives. Never end it from here.
                if (!liveHostedHere(message.streamId, session, reqHost)) {
                    wsSend(ws,{type:"error",code:"wrong-server",liveServer:session.serverBase || "",message:"This stream is hosted on another ThoVid server."});
                    ws.close();
                    return;
                }

                const room = liveRooms.get(message.streamId) || {publisher:null,viewers:new Map(),ownerId:session.ownerId,publisherLostAt:0,endTimer:null,countTimer:null};
                liveRooms.set(message.streamId,room);

                if (message.role === "publisher") {
                    if (session.ownerId !== decoded.uid && decoded.email !== LIVE_ADMIN_EMAIL) throw liveError("Only the stream owner can publish.", "forbidden");
                    // Reconnect: a half-dead old socket is replaced instead of blocking the creator.
                    if (room.publisher && room.publisher.ws !== ws) { try { room.publisher.ws.terminate(); } catch {} }
                    client = {id:crypto.randomBytes(8).toString("hex"),uid:decoded.uid,role:"publisher",streamId:message.streamId,ws};
                    room.publisher = client;
                    room.publisherLostAt = 0;
                    if (room.endTimer) { clearTimeout(room.endTimer); room.endTimer = null; }
                    const patch = {heartbeatAt:Date.now()};
                    if (session.status !== "live") { patch.status = "live"; patch.startedAt = Date.now(); }
                    await firebaseAdmin.database().ref("liveStreams").child(message.streamId).update(patch);
                    wsSend(ws,{type:"ready",clientId:client.id,role:"publisher"});
                } else {
                    if (session.status !== "live") throw liveError("This stream is not live right now.", "not-live");
                    if (!room.publisher || room.publisher.ws.readyState !== WebSocket.OPEN) {
                        const reconnecting = room.publisherLostAt && Date.now() - room.publisherLostAt < LIVE_PUBLISHER_GRACE_MS;
                        if (reconnecting) throw liveError("The broadcaster is reconnecting. Retrying in a moment...", "reconnecting");
                        await thovidMarkLiveEnded(message.streamId, "viewer-found-no-publisher");
                        throw liveError("This stream is not live right now.", "not-live");
                    }
                    if (room.viewers.size >= MAX_LIVE_VIEWERS) throw liveError("This stream has reached its viewer limit.", "full");
                    client = {id:crypto.randomBytes(8).toString("hex"),uid:decoded.uid,role:"viewer",streamId:message.streamId,ws};
                    room.viewers.set(client.id,client);
                    wsSend(ws,{type:"ready",clientId:client.id,role:"viewer"});
                    wsSend(room.publisher.ws,{type:"viewer-joined",clientId:client.id});
                    scheduleViewerCount(message.streamId,room);
                }
                clearTimeout(authTimer);
            } catch (error) {
                wsSend(ws,{type:"error",code:error.liveCode || "error",message:error.message || "Could not join stream."});
                ws.close();
            }
            return;
        }

        const room = liveRooms.get(client.streamId);
        if (!room) return wsSend(ws,{type:"error",code:"ended",message:"The stream has ended."});

        if (message.type === "request-offer" && client.role === "viewer") {
            if (room.publisher) wsSend(room.publisher.ws,{type:"viewer-joined",clientId:client.id});
            return;
        }

        if (message.type === "signal" && typeof message.to === "string") {
            // Viewers always talk to whichever publisher socket is current, so a
            // publisher reconnect does not drop their ICE/answer messages.
            const target = client.role === "publisher"
                ? room.viewers.get(message.to)
                : room.publisher;
            if (!target) return;
            if (!message.data || !["offer","answer","ice"].includes(message.data.type)) return;
            wsSend(target.ws,{type:"signal",from:client.id,data:message.data});
            return;
        }

        if (message.type === "publisher-ended" && client.role === "publisher") {
            await thovidMarkLiveEnded(client.streamId, "publisher-ended");
            try { ws.close(); } catch {}
        }
    });

    ws.on("close", async () => {
        clearTimeout(authTimer);
        if (!client) return;
        const room = liveRooms.get(client.streamId);
        if (!room) return;
        if (client.role === "publisher") {
            if (room.publisher?.id !== client.id) return; // already replaced by a reconnect
            room.publisher = null;
            room.publisherLostAt = Date.now();
            // Do not end the stream on the first dropped socket. The creator's page
            // reconnects automatically; only end it if they do not come back.
            if (room.endTimer) clearTimeout(room.endTimer);
            const streamId = client.streamId;
            room.endTimer = setTimeout(() => {
                const current = liveRooms.get(streamId);
                if (current === room && !room.publisher) void thovidMarkLiveEnded(streamId, "publisher-grace-expired");
            }, LIVE_PUBLISHER_GRACE_MS + 1000);
            for (const viewer of room.viewers.values()) wsSend(viewer.ws,{type:"publisher-reconnecting"});
        } else {
            room.viewers.delete(client.id);
            if (room.publisher) wsSend(room.publisher.ws,{type:"viewer-left",clientId:client.id});
            scheduleViewerCount(client.streamId,room);
            if (!room.publisher && !room.endTimer && room.viewers.size === 0) liveRooms.delete(client.streamId);
        }
    });
});

// Keep every signaling socket alive through Render's idle timeout and drop
// the ones whose browser vanished.
setInterval(() => {
    for (const ws of wss.clients) {
        if (ws.isAlive === false) { try { ws.terminate(); } catch {} continue; }
        ws.isAlive = false;
        try { ws.ping(); } catch {}
    }
}, 25000).unref();

// One batched Firebase write per interval tells every other server (and the
// directory) that the streams hosted here are really alive.
setInterval(() => {
    if (!firebaseAdminReady || !liveRooms.size) return;
    const now = Date.now();
    const updates = {};
    for (const [id, room] of liveRooms) {
        if (room.publisher?.ws?.readyState === WebSocket.OPEN) updates["liveStreams/" + id + "/heartbeatAt"] = now;
    }
    if (Object.keys(updates).length) {
        firebaseAdmin.database().ref().update(updates)
            .catch(error => console.warn("Live heartbeat write failed:", error.message));
    }
}, LIVE_HEARTBEAT_MS).unref();

// After a restart this server's rooms are gone. Streams it hosted get a grace
// period to reconnect, then any that never did are ended exactly once.
if (firebaseAdminReady && process.env.RENDER_EXTERNAL_HOSTNAME) {
    setTimeout(async () => {
        try {
            const myHost = String(process.env.RENDER_EXTERNAL_HOSTNAME).toLowerCase();
            const snap = await firebaseAdmin.database().ref("liveStreams").orderByChild("status").equalTo("live").get();
            const rows = snap.val() || {};
            for (const [id, session] of Object.entries(rows)) {
                if (hostnameOf(session?.serverBase) !== myHost) continue;
                const room = liveRooms.get(id);
                if (room?.publisher?.ws?.readyState === WebSocket.OPEN) continue;
                await thovidMarkLiveEnded(id, "orphaned-after-restart");
            }
        } catch (error) {
            console.warn("Orphaned live stream scan failed:", error.message);
        }
    }, LIVE_PUBLISHER_GRACE_MS + 15000).unref();
}

server.on("error", (error) => {
    console.error("HTTP SERVER LISTEN ERROR:", error);
    // A failed bind must be visible to Render and must not be mistaken for
    // a healthy server that merely logged its startup message.
    process.exitCode = 1;
});

server.on("close", () => {
    console.error("HTTP SERVER CLOSED unexpectedly.");
});

// Render sends SIGTERM during a regular deploy/shutdown. Finish interrupting
// the current worker before releasing its lease. Hard kills still recover via
// the ordinary lease deadline, never by pretending the worker is alive.
function beginLiveWorkerShutdown(signal){
    if(liveWorkerDraining)return;
    liveWorkerDraining=true;
    console.warn("LIVE WORKER DRAINING:",signal,LIVE_RENDER_HOST);
    const reason="Server received "+signal+" during recording processing (deploy or shutdown).";
    for(const worker of activeRenderLeases.values())worker.requestShutdown(reason);
    const deadline=Date.now()+15000;
    const timer=setInterval(()=>{
        if(!liveRecordingWorkers.size||Date.now()>=deadline){clearInterval(timer);process.exit(0);}
    },250);
}
process.once("SIGTERM",()=>beginLiveWorkerShutdown("SIGTERM"));
process.once("SIGINT",()=>beginLiveWorkerShutdown("SIGINT"));
server.listen(PORT, "0.0.0.0", () => {
    if (firebaseAdminReady) {
        setTimeout(()=>void scanLiveAdminCommands(),4000).unref();
        setInterval(()=>void scanLiveAdminCommands(),10000).unref();
        setTimeout(()=>void scanLiveRecordingQueue(),5000).unref();
        setInterval(()=>void scanLiveRecordingQueue(),45000).unref();
        setTimeout(()=>void scanExpiredLiveWorkers(),3000).unref();
        setInterval(()=>void scanExpiredLiveWorkers(),20000).unref();
        setInterval(()=>{try{pruneLiveCache();}catch(e){console.warn("Live cache cleanup:",e.message);}},600000).unref();
        setTimeout(()=>void recoverLiveRecordingFolders(),12000).unref();
        setInterval(()=>void recoverLiveRecordingFolders(),LIVE_FOLDER_RECOVERY_MS+10000).unref();
    }
    const address = server.address();
    console.log("ThoVid server started and accepting connections.");
    console.log("Bound address:", typeof address === "object" && address ? address.address : "unknown");
    console.log("Port:", typeof address === "object" && address ? address.port : PORT);
    console.log("Health endpoint: /health");
    console.log("WebRTC signaling: /live-signal");
    console.log("Maximum live viewers per stream:", MAX_LIVE_VIEWERS);
});

let artworkCleanupRunning=false;
async function retryArtworkCleanup(){
    if(!firebaseAdminReady||artworkCleanupRunning)return;
    artworkCleanupRunning=true;
    try{
        const db=firebaseAdmin.database();
        for(const name of ["artworkCleanupQueueV2","artworkCleanupQueue"]){
        const queue=db.ref(name);
        const jobs=(await queue.orderByChild("createdAt").limitToFirst(30).get()).val()||{};
        for(const [key,job] of Object.entries(jobs)){
            try{
                if(!validFileId(job.fileId)||!/^[-\w]{1,128}$/.test(job.channelId||""))continue;
                const channel=(await db.ref("channels").child(job.channelId).get()).val()||{};
                if([artworkId(channel,"profile"),artworkId(channel,"banner")].includes(job.fileId)){await queue.child(key).remove();continue;}
                await removeArtworkFile(job.channelId,job.fileId,job.kind);
                await queue.child(key).remove();
            }catch(error){
                console.warn("Artwork cleanup retry:",error.message);
                await queue.child(key).transaction(current=>current?{...current,createdAt:Date.now()}:undefined);
            }
        }
        }
    }catch(error){console.warn("Artwork cleanup queue:",error.message);}
    finally{artworkCleanupRunning=false;}
}
setTimeout(retryArtworkCleanup,10000).unref();
setInterval(retryArtworkCleanup,300000).unref();
