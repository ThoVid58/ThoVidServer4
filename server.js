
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
// Requests are queued FIFO; active concurrency adapts to available container memory.
// This Render instance has a 512 MiB memory limit. One conversion at a time
// prevents concurrent FFmpeg jobs from exhausting memory and restarting the service.
const MAX_CONCURRENT_UPLOADS = 1;
const uploadQueue = [];
const uploadQueueStates = new Map();

const pipelineAsync = promisify(pipeline);

let drive = null;
let authPromise = null;
let activeUploads = 0;

// Keep recent upload state in memory. The browser polls this endpoint after a
// proxy/network interruption; while an upload is running, do not issue repeated
// Google Drive list queries every few seconds.
const uploadJobStates = new Map();
const MAX_UPLOAD_JOB_STATES = 500;
function rememberUploadState(uploadId, state) {
    if (!uploadId) return;
    uploadJobStates.delete(uploadId);
    uploadJobStates.set(uploadId, { ...state, updatedAt: Date.now() });
    while (uploadJobStates.size > MAX_UPLOAD_JOB_STATES) {
        const oldestId = uploadJobStates.keys().next().value;
        uploadJobStates.delete(oldestId);
    }
}

fs.mkdirSync(UPLOAD_DIR, { recursive: true });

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
    }
    res.setHeader("Vary", "Origin, Access-Control-Request-Headers");
    res.setHeader("Access-Control-Allow-Methods", "GET, HEAD, POST, PUT, PATCH, DELETE, OPTIONS");
    const requestedHeaders = String(req.headers["access-control-request-headers"] || "");
    const allowedHeaders = new Set([
        "authorization", "content-type", "range", "accept",
        "x-requested-with", "x-thovid-upload-id"
    ]);
    const requestedAllowed = requestedHeaders.split(",").map(value => value.trim().toLowerCase())
        .filter(Boolean).every(value => allowedHeaders.has(value));
    res.setHeader("Access-Control-Allow-Headers",
        requestedHeaders && requestedAllowed
            ? requestedHeaders
            : "Authorization, Content-Type, Range, Accept, X-Requested-With, X-ThoVid-Upload-Id");
    res.setHeader("Access-Control-Expose-Headers",
        "Content-Length, Content-Range, Accept-Ranges, Content-Type");
    res.setHeader("Access-Control-Max-Age", "86400");
    if (req.headers["access-control-request-private-network"] === "true") {
        res.setHeader("Access-Control-Allow-Private-Network", "true");
    }
    if (req.method === "OPTIONS") {
        if (origin && !THOVID_ALLOWED_ORIGINS.has(origin)) return res.sendStatus(403);
        if (!requestedAllowed) return res.sendStatus(403);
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
            resolve({ videoCodec, audioCodec, pixelFormat, width, height, profile });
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

function runFfmpeg(args, outputPath, mode) {
    return new Promise((resolve, reject) => {
        const child = spawn(ffmpegPath, args, {
            stdio: ["ignore", "ignore", "pipe"]
        });
        let errorOutput = "";
        let settled = false;
        const startedAt = Date.now();
        // Long enough for large Chromebook recordings on a small Render CPU,
        // but finite so a wedged child cannot hold the upload slot forever.
        const watchdog = setTimeout(() => {
            if (settled) return;
            settled = true;
            console.error("FFMPEG WATCHDOG TIMEOUT:", {
                mode, minutes: Math.round((Date.now() - startedAt) / 60000),
                output: outputPath
            });
            child.kill("SIGKILL");
            cleanup(outputPath);
            reject(new Error(mode + " timed out after 90 minutes. The upload slot has been released; please retry."));
        }, 90 * 60 * 1000);
        const heartbeat = setInterval(() => {
            if (!settled) console.log("FFMPEG STILL RUNNING:", {
                mode, seconds: Math.round((Date.now() - startedAt) / 1000)
            });
        }, 60 * 1000);
        const finish = () => {
            clearTimeout(watchdog);
            clearInterval(heartbeat);
        };
        child.stderr.on("data", chunk => {
            errorOutput = (errorOutput + chunk.toString()).slice(-12000);
        });
        child.once("error", error => {
            if (settled) return;
            settled = true;
            finish();
            cleanup(outputPath);
            reject(new Error("Could not start FFmpeg: " + error.message));
        });
        child.once("close", code => {
            if (settled) return;
            settled = true;
            finish();
            if (code !== 0 || !fs.existsSync(outputPath) || fs.statSync(outputPath).size === 0) {
                cleanup(outputPath);
                return reject(new Error(
                    mode + " failed (exit " + code + "). " + errorOutput.slice(-1500)
                ));
            }
            console.log("FFMPEG PROCESS EXITED:", {
                mode, seconds: Math.round((Date.now() - startedAt) / 1000)
            });
            resolve(outputPath);
        });
    });
}

async function convertVideoToMp4(inputPath) {
    const processingStartedAt = Date.now();
    const inputBytes = fs.existsSync(inputPath) ? fs.statSync(inputPath).size : 0;
    console.log("VIDEO PROCESSING START:", { file:path.basename(inputPath), bytes:inputBytes });
    if (!ffmpegPath) throw new Error("FFmpeg is unavailable. Install the ffmpeg-static dependency and redeploy.");

    const outputPath = `${inputPath}.converted.mp4`;
    let streams = { videoCodec:null, audioCodec:null, pixelFormat:null, width:null, height:null, profile:null };
    try { streams = await probeVideoStreams(inputPath); }
    catch (error) { console.warn("Video probe failed; using safe conversion:", error.message); }

    // H.264 8-bit 4:2:0 is already browser-compatible. Do not cap it at 1080p:
    // a forced 1280px transcode was needlessly making large uploads take ages
    // and reducing their resolution/quality.
    if (!streams.videoCodec) {
        throw new Error("The uploaded file does not contain a readable video stream. Please choose a video file.");
    }
    const h264Video = streams.videoCodec === "h264" &&
        streams.pixelFormat === "yuv420p" &&
        !/10|high 10|high 4:2:2|high 4:4:4/i.test(streams.profile || "");
    const hasAudio = !!streams.audioCodec;
    const aacAudio = !hasAudio || streams.audioCodec === "aac";

    if (h264Video && aacAudio &&
        path.extname(inputPath).toLowerCase() === ".mp4" &&
        hasFastStartMp4(inputPath)) {
        console.log("VIDEO PROCESSING COMPLETE:", {
            mode:"original-file-passthrough",
            seconds:Math.round((Date.now()-processingStartedAt)/1000),
            bytes:inputBytes
        });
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
        ], outputPath, "quality-preserving H.264 remux");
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
        // Let FFmpeg use the CPU quota Render actually grants this instance.
        // Forcing one encoder/filter thread made long videos needlessly slow.
        "-i", inputPath,
        "-map", "0:v:0", "-map", "0:a:0?",
        "-sn", "-dn",
        // H.264/yuv420p requires even dimensions. Some Chromebook/phone
        // recordings have odd dimensions (e.g. 1365x767), which FFmpeg rejects.
        "-vf", "scale=trunc(iw/2)*2:trunc(ih/2)*2",
        "-c:v", "libx264", "-preset", "ultrafast", "-crf", "20",
        "-pix_fmt", "yuv420p",
        ...(hasAudio ? ["-c:a", "aac", "-b:a", "160k"] : ["-an"]),
        "-movflags", "+faststart", "-f", "mp4", outputPath
    ];
    await runFfmpeg(args, outputPath, "high-quality compatibility transcode");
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
    const memoryRatio = getUploadMemoryRatio();
    // Never start another expensive upload while the container is under pressure.
    if (memoryRatio >= 0.62) return 1;
    return MAX_CONCURRENT_UPLOADS;
}

function refreshUploadQueuePositions() {
    // Purge dead queued requests before publishing positions. A cancelled
    // browser request must not remain as a ghost entry in the FIFO queue.
    for (let index = uploadQueue.length - 1; index >= 0; index--) {
        const item = uploadQueue[index];
        if (!item.cancelled && !item.req.aborted && !item.res.destroyed) continue;
        uploadQueue.splice(index, 1);
        item.cancelled = true;
        uploadQueueStates.set(item.id, {
            status: "cancelled",
            position: 0,
            activeUploads,
            capacity: getAdaptiveUploadLimit(),
            error: "Upload was cancelled before it started.",
            updatedAt: Date.now()
        });
    }

    uploadQueue.forEach((item, index) => {
        uploadQueueStates.set(item.id, {
            status: "queued",
            position: index + 1,
            activeUploads,
            capacity: getAdaptiveUploadLimit(),
            updatedAt: Date.now()
        });
    });
}

function pumpUploadQueue() {
    while (uploadQueue.length && activeUploads < getAdaptiveUploadLimit()) {
        const item = uploadQueue.shift();
        if (item.cancelled || item.res.destroyed || item.req.aborted) {
            item.cancelled = true;
            uploadQueueStates.set(item.id, {
                status: "cancelled",
                position: 0,
                activeUploads,
                capacity: getAdaptiveUploadLimit(),
                error: "Upload was cancelled before it started.",
                updatedAt: Date.now()
            });
            continue;
        }
        item.started = true;
        activeUploads++;
        item.req.thovidUploadStartedAt = Date.now();
        item.req.thovidQueueWaitMs = Date.now() - item.queuedAt;
        uploadQueueStates.set(item.id, {
            status: "receiving",
            position: 0,
            activeUploads,
            capacity: getAdaptiveUploadLimit(),
            updatedAt: Date.now()
        });
        item.req.releaseUploadGate = () => {
            if (item.released) return;
            item.released = true;
            activeUploads = Math.max(0, activeUploads - 1);
            pumpUploadQueue();
        };
        item.res.once("finish", item.req.releaseUploadGate);
        // Do not release on response close: the client can cancel its wait
        // after the body arrived while FFmpeg or Google Drive is still active.
        // The upload route's finally block releases that slot when work ends.
        item.req.once("aborted", () => {
            if (!item.req.complete) item.req.releaseUploadGate();
        });
        item.next();
    }
    refreshUploadQueuePositions();
}

function uploadGate(req, res, next) {
    const id = String(req.headers["x-thovid-upload-id"] || crypto.randomUUID()).slice(0, 120);
    req.thovidUploadQueueId = id;
    const item = {
        id, req, res, next,
        queuedAt: Date.now(),
        cancelled: false,
        released: false,
        started: false
    };

    // Keep queue-status memory bounded on long-running instances.
    if (uploadQueueStates.size > 1000) {
        const cutoff = Date.now() - 60 * 60 * 1000;
        for (const [oldId, oldState] of uploadQueueStates) {
            if (oldState.updatedAt < cutoff || uploadQueueStates.size > 900) uploadQueueStates.delete(oldId);
            if (uploadQueueStates.size <= 900) break;
        }
    }

    const cancelQueuedRequest = reason => {
        if (item.cancelled) return;
        item.cancelled = true;
        const index = uploadQueue.indexOf(item);
        if (index >= 0) uploadQueue.splice(index, 1);

        uploadQueueStates.set(id, {
            status: "cancelled",
            position: 0,
            activeUploads,
            capacity: getAdaptiveUploadLimit(),
            error: reason || "Upload was cancelled.",
            updatedAt: Date.now()
        });

        // A queued request can be removed immediately. An active request
        // keeps its slot until the upload handler's finally block: the browser
        // may disconnect while FFmpeg/Drive is still working, and releasing
        // early would let another expensive conversion start concurrently.
        refreshUploadQueuePositions();
        pumpUploadQueue();
    };

    uploadQueueStates.set(id, {
        status: "queued",
        position: uploadQueue.length + 1,
        activeUploads,
        capacity: getAdaptiveUploadLimit(),
        updatedAt: Date.now()
    });

    req.once("aborted", () => cancelQueuedRequest(
        "Browser cancelled or disconnected during upload."
    ));
    req.once("close", () => {
        // IncomingMessage also emits close after a normal body. Only treat it
        // as cancellation when the request body did not finish arriving.
        if (!req.complete) cancelQueuedRequest(
            "Browser connection closed before the upload body completed."
        );
    });
    res.once("close", () => {
        if (!res.writableEnded) cancelQueuedRequest(
            "Upload response connection closed before completion."
        );
    });

    uploadQueue.push(item);
    pumpUploadQueue();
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
        uptimeSeconds: Math.round(process.uptime()),
        memoryBytes: process.memoryUsage().rss,
        activeUploads,
        queuedUploads: uploadQueue.length,
        queueIds: uploadQueue.map(item => item.id),
        queueStatesTracked: uploadQueueStates.size,
        playbackQuality: "mp4-h264-aac",
        playbackMode: "range-proxy",
        playbackBandwidth: "requested byte ranges only",
        liveStreamingEnabled: firebaseAdminReady,
        googleDriveConfigured: !!(process.env.GOOGLE_OAUTH_CLIENT_JSON && process.env.GOOGLE_OAUTH_TOKEN_JSON) || (fs.existsSync(CREDENTIALS_PATH) && fs.existsSync(TOKEN_PATH)),
        cors: "enabled"
    });
});


// Recovery endpoint: confirms an upload when Render's proxy returns a 502
// after the video has already reached Google Drive.
app.get("/upload/status/:uploadId", async (req, res) => {
    try {
        const uploadId = String(req.params.uploadId || "").trim();
        if (!/^[a-zA-Z0-9_-]{8,100}$/.test(uploadId)) {
            return res.status(400).json({ success: false, error: "Invalid upload ID." });
        }

        let queueState = uploadQueueStates.get(uploadId);
        if (queueState?.status === "queued") {
            const queueIndex = uploadQueue.findIndex(item =>
                item.id === uploadId &&
                !item.cancelled &&
                !item.req.aborted &&
                !item.res.destroyed
            );
            if (queueIndex < 0) {
                uploadQueueStates.delete(uploadId);
                queueState = null;
            } else {
                queueState = { ...queueState, position: queueIndex + 1, updatedAt: Date.now() };
                uploadQueueStates.set(uploadId, queueState);
            }
        }
        if (queueState?.status === "queued" || queueState?.status === "receiving" || queueState?.status === "uploading") {
            return res.status(202)
                .set("Cache-Control", "no-store")
                .set("Retry-After", "4")
                .json({
                    success: false,
                    pending: true,
                    state: queueState.status === "queued" ? "queued" : "receiving",
                    position: Number(queueState.position) || 0,
                    activeUploads,
                    capacity: getAdaptiveUploadLimit(),
                    retryAfterSeconds: 4
                });
        }
        if (queueState?.status === "cancelled") {
            return res.status(409)
                .set("Cache-Control", "no-store")
                .json({
                    success: false,
                    pending: false,
                    cancelled: true,
                    error: queueState.error || "Upload was cancelled."
                });
        }

        const knownState = uploadJobStates.get(uploadId);
        if (knownState?.status === "processing") {
            return res.status(202)
                .set("Cache-Control", "no-store")
                .set("Retry-After", "4")
                .json({
                    success: false,
                    pending: true,
                    state: "processing",
                    retryAfterSeconds: 4
                });
        }
        if (knownState?.status === "completed" && knownState.result) {
            return res.set("Cache-Control", "no-store").json(knownState.result);
        }
        if (knownState?.status === "failed") {
            return res.status(500).set("Cache-Control", "no-store").json({
                success: false,
                pending: false,
                error: knownState.error || "The upload failed on this server."
            });
        }

        // No local state usually means this process restarted after the upload
        // began. Fall back to Drive once to recover a file completed before restart.
        const videoMeta = await findExistingUpload(uploadId);
        if (!videoMeta) {
            return res.status(202)
                .set("Cache-Control", "no-store")
                .set("Retry-After", "4")
                .json({
                    success: false,
                    pending: true,
                    state: "not-found-yet",
                    retryAfterSeconds: 4
                });
        }

        const thumbnailMeta = await findExistingThumbnail(uploadId);
        await makePublic(videoMeta.id);
        if (thumbnailMeta?.id) await makePublic(thumbnailMeta.id);
        const protocol = String(req.headers["x-forwarded-proto"] || req.protocol)
            .split(",")[0].trim();
        const baseUrl = `${protocol}://${req.get("host")}`;
        const fileId = videoMeta.id;
        const thumbnailFileId = thumbnailMeta?.id || null;

        return res.set("Cache-Control", "no-store").json({
            success: true,
            uploadId,
            fileId,
            name: videoMeta.name || "video.mp4",
            mimeType: "video/mp4",
            format: "mp4",
            videoWidth: 0,
            videoHeight: 0,
            size: videoMeta.size || null,
            driveUrl: `https://drive.google.com/file/d/${fileId}/view`,
            previewUrl: `https://drive.google.com/file/d/${fileId}/preview`,
            streamUrl: `${baseUrl}/stream/${fileId}`,
            playbackQuality: "original",
            lowQualityFileId: null,
            thumbnailFileId,
            thumbnailDriveUrl: thumbnailFileId
                ? `https://drive.google.com/file/d/${thumbnailFileId}/view`
                : null,
            thumbnailPreviewUrl: thumbnailFileId
                ? `https://drive.google.com/thumbnail?id=${encodeURIComponent(thumbnailFileId)}&sz=w640`
                : null
        });
    } catch (error) {
        console.error("UPLOAD STATUS ERROR:", error.message);
        return res.status(503)
            .set("Cache-Control", "no-store")
            .set("Retry-After", "5")
            .json({
                success: false,
                pending: true,
                error: "Upload status is temporarily unavailable.",
                retryAfterSeconds: 5
            });
    }
});

app.get("/upload/queue-status/:uploadId", (req, res) => {
    const id = String(req.params.uploadId || "").slice(0, 120);
    let state = uploadQueueStates.get(id);
    res.set("Cache-Control", "no-store");

    // Never trust a cached "queued" label by itself. The ID must still map
    // to a live request physically present in the FIFO queue.
    if (state?.status === "queued") {
        const index = uploadQueue.findIndex(item =>
            item.id === id &&
            !item.cancelled &&
            !item.req.aborted &&
            !item.res.destroyed
        );
        if (index < 0) {
            uploadQueueStates.delete(id);
            state = null;
        } else {
            state = {
                ...state,
                status: "queued",
                position: index + 1,
                updatedAt: Date.now()
            };
            uploadQueueStates.set(id, state);
        }
    }

    if (!state) return res.json({
        success: true,
        status: "not-found",
        position: 0,
        activeUploads,
        capacity: getAdaptiveUploadLimit()
    });
    res.json({ success: true, ...state, activeUploads, capacity: getAdaptiveUploadLimit() });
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

app.post(
    "/upload",
    uploadGate,
    upload.fields([
        { name: "video", maxCount: 1 },
        { name: "thumbnail", maxCount: 1 }
    ]),
    async (req, res) => {
        let localVideo = null;
        let localConvertedVideo = null;
        let localThumbnail = null;
        let uploadId = null;

        try {
            const videoFile = req.files?.video?.[0];
            const thumbnailFile = req.files?.thumbnail?.[0];

            if (!videoFile) {
                return res.status(400).json({
                    success: false,
                    error: "No video file was uploaded."
                });
            }

            localVideo = videoFile.path;
            localThumbnail = thumbnailFile?.path || null;

            console.log("UPLOAD RECEIVED:", {
                uploadId: String(req.body.uploadId || "pending"),
                receiveSeconds: req.thovidUploadStartedAt
                    ? Math.round((Date.now() - req.thovidUploadStartedAt) / 1000)
                    : null,
                videoBytes: Number(videoFile.size) || 0,
                thumbnailBytes: Number(thumbnailFile?.size) || 0
            });

            // Use the same ID the browser sends in X-ThoVid-Upload-Id.
            // The upload-status endpoint is polled with that ID after a proxy/network interruption.
            uploadId = safeUploadId(req.headers["x-thovid-upload-id"] || req.body.uploadId || req.thovidUploadQueueId);
            rememberUploadState(uploadId, { status: "processing" });
            const d = await getDrive();

            const requestedVideoName = String(
                req.body.name || videoFile.originalname
            ).slice(0, 240);

            const mp4BaseName = path.basename(requestedVideoName, path.extname(requestedVideoName)) || "ThoVid-video";
            const videoName = `${mp4BaseName}.mp4`;

            // Check Drive BEFORE transcoding. A retry can reuse a completed
            // uploadId immediately instead of converting and uploading again.
            let videoMeta = await findExistingUpload(uploadId);
            let fileId;
            let folderId;
            let storedVideoSize = Number(videoMeta?.size) || 0;
            let streamsForResponse = { width: 0, height: 0 };

            if (videoMeta) {
                fileId = videoMeta.id;
                folderId = videoMeta.parents?.[0] || null;
            } else {
                try { streamsForResponse = await probeVideoStreams(localVideo); }
                catch (probeError) { console.warn("Could not read source video dimensions:", probeError.message); }
                localConvertedVideo = await convertVideoToMp4(localVideo);
                if (path.extname(localConvertedVideo).toLowerCase() !== ".mp4") {
                    throw new Error("Video conversion did not produce an MP4 file.");
                }
                storedVideoSize = fs.statSync(localConvertedVideo).size;

                folderId = await createOrFindVideoFolder(
                    videoName,
                    uploadId
                );

                const driveUploadStartedAt = Date.now();
                console.log("DRIVE VIDEO UPLOAD START:", { uploadId, bytes: storedVideoSize });
                const result = await d.files.create({
                    requestBody: {
                        name: videoName,
                        parents: [folderId],
                        description: "ThoVid video",
                        appProperties: {
                            thovidUploadId: uploadId
                        }
                    },
                    media: {
                        mimeType: "video/mp4",
                        body: fs.createReadStream(localConvertedVideo)
                    },
                    fields: "id,name,mimeType,size,parents,appProperties"
                });

                videoMeta = result.data;
                console.log("DRIVE VIDEO UPLOAD COMPLETE:", { uploadId, seconds: Math.round((Date.now() - driveUploadStartedAt) / 1000), bytes: Number(videoMeta.size) || storedVideoSize });
                fileId = videoMeta.id;

                if (!fileId) {
                    throw new Error(
                        "Google Drive did not return a video file ID."
                    );
                }

            }

            // This also repairs files found by an upload retry. Never publish a
            // Firebase video record until Drive confirms the file is readable.
            await makePublic(fileId);

            let thumbnailMeta = await findExistingThumbnail(uploadId);
            let thumbnailFileId = thumbnailMeta?.id || null;

            if (
                !thumbnailFileId &&
                thumbnailFile &&
                localThumbnail &&
                folderId
            ) {
                const result = await d.files.create({
                    requestBody: {
                        name: String(
                            req.body.thumbnailName ||
                            thumbnailFile.originalname
                        ).slice(0, 240),
                        parents: [folderId],
                        description: "ThoVid video thumbnail",
                        appProperties: {
                            thovidThumbnailFor: uploadId
                        }
                    },
                    media: {
                        mimeType:
                            thumbnailFile.mimetype || "image/jpeg",
                        body: fs.createReadStream(localThumbnail)
                    },
                    fields: "id,name,mimeType,size,appProperties"
                });

                thumbnailMeta = result.data;
                thumbnailFileId = thumbnailMeta.id;

                if (!thumbnailFileId) {
                    throw new Error(
                        "Google Drive did not return a thumbnail file ID."
                    );
                }

            }

            // Apply/repair sharing for both new and previously-created thumbnails.
            if (thumbnailFileId) await makePublic(thumbnailFileId);

            cleanup(localVideo);
            localVideo = null;
            cleanup(localConvertedVideo);
            localConvertedVideo = null;

            cleanup(localThumbnail);
            localThumbnail = null;

            const protocol = String(
                req.headers["x-forwarded-proto"] || req.protocol
            ).split(",")[0].trim();

            const baseUrl = `${protocol}://${req.get("host")}`;

            const thumbnailDriveUrl = thumbnailFileId
                ? `https://drive.google.com/file/d/${thumbnailFileId}/view`
                : null;

            res.set("Cache-Control", "no-store");

            const uploadResponse = {
                success: true,
                uploadId,
                fileId,
                name: videoMeta.name || videoName,
                mimeType: "video/mp4",
                format: "mp4",
                videoWidth: Number(streamsForResponse?.width) || 0,
                videoHeight: Number(streamsForResponse?.height) || 0,
                size: videoMeta.size || storedVideoSize,
                driveUrl:
                    `https://drive.google.com/file/d/${fileId}/view`,
                previewUrl:
                    `https://drive.google.com/file/d/${fileId}/preview`,
                streamUrl: `${baseUrl}/stream/${fileId}`,
                playbackQuality: "original",
                lowQualityFileId: null,
                thumbnailFileId,
                thumbnailDriveUrl,
                thumbnailPreviewUrl: thumbnailFileId
                    ? `https://drive.google.com/thumbnail?id=${encodeURIComponent(thumbnailFileId)}&sz=w640`
                    : null
            };
            rememberUploadState(uploadId, { status: "completed", result: uploadResponse });
            res.json(uploadResponse);

            console.log("Upload complete:", fileId);
        } catch (error) {
            console.error(
                "UPLOAD ERROR:",
                error.message || error
            );
            if (uploadId) {
                rememberUploadState(uploadId, {
                    status: "failed",
                    error: error.message || "Upload failed."
                });
            }

            cleanup(localVideo);
            cleanup(localConvertedVideo);
            cleanup(localThumbnail);

            if (!res.headersSent && !res.destroyed) {
                res.status(500).json({
                    success: false,
                    error: error.message || "Upload failed."
                });
            }
        } finally {
            req.releaseUploadGate?.();
        }
    }
);

// Security: never allow anyone to delete an arbitrary Google Drive file ID.
async function isAuthorizedMediaDeleter(user) {
    if (!user || !firebaseAdminReady) return false;
    if (String(user.email || "").toLowerCase() === "thomaxthan4@gmail.com") return true;
    const snap = await firebaseAdmin.database().ref("moderators/" + user.uid).get();
    return snap.exists() && snap.val() === true;
}

async function verifyOwnedVideoFile(req, fileId, requestedVideoId = "") {
    const user = await getBearerUser(req);
    const snap = await firebaseAdmin.database().ref("videos").get();
    const key = String(requestedVideoId || "").trim();
    let entry = null;
    if (key && !/[.#$\[\]\/]/.test(key)) {
        const keyedVideo = snap.child(key).val();
        if (keyedVideo && String(keyedVideo.driveFileId || "") === fileId) entry = [key, keyedVideo];
    }
    if (!entry) {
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

async function removeDriveFile(d, fileId) {
    if (!validFileId(fileId)) return false;
    try {
        await d.files.delete({ fileId });
        return true;
    } catch (error) {
        if (statusOf(error) === 404) return true;
        throw error;
    }
}

// Every upload gets its own Drive folder. Remove its video, thumbnail,
// optional low-quality copy, any other files inside that upload folder,
// and finally the now-empty folder.
async function deleteDriveAssetsForVideo(video) {
    const fileId = String(video?.driveFileId || "").trim();
    if (!validFileId(fileId)) {
        throw new Error("This video has no valid Google Drive file ID.");
    }

    const d = await getDrive();
    let meta = null;
    try {
        meta = (await d.files.get({
            fileId,
            fields: "id,parents,appProperties"
        })).data;
    } catch (error) {
        if (statusOf(error) !== 404) throw error;
    }

    const folderId = meta?.parents?.[0] || null;
    const uploadId = meta?.appProperties?.thovidUploadId || null;
    const lowQualityId = meta?.appProperties?.thovid240pId || null;
    const thumbnailIds = new Set();

    const storedThumbnailId = String(video.thumbnailFileId || "").trim();
    if (validFileId(storedThumbnailId)) thumbnailIds.add(storedThumbnailId);

    if (uploadId) {
        const matches = await findByAppProperty("thovidThumbnailFor", uploadId);
        for (const file of matches) {
            if (file.id && file.mimeType !== "application/vnd.google-apps.folder") {
                thumbnailIds.add(file.id);
            }
        }
    }

    if (lowQualityId && validFileId(lowQualityId) && lowQualityId !== fileId) {
        await removeDriveFile(d, lowQualityId);
    }

    await removeDriveFile(d, fileId);

    for (const thumbnailId of thumbnailIds) {
        if (thumbnailId !== fileId) await removeDriveFile(d, thumbnailId);
    }

    let folderDeleted = false;
    let extraFilesDeleted = 0;

    if (folderId && validFileId(folderId)) {
        let folderMeta = null;
        try {
            folderMeta = (await d.files.get({
                fileId: folderId,
                fields: "id,mimeType,appProperties"
            })).data;
        } catch (error) {
            if (statusOf(error) !== 404) throw error;
        }

        // The upload folder is uniquely tagged by the same upload ID.
        // For legacy folders without tags, only remove it if it is empty.
        const isOurUploadFolder =
            folderMeta?.mimeType === "application/vnd.google-apps.folder" &&
            uploadId &&
            folderMeta?.appProperties?.thovidUploadId === uploadId;

        if (isOurUploadFolder) {
            let pageToken;
            do {
                const children = await d.files.list({
                    q: `'${folderId}' in parents and trashed=false`,
                    spaces: "drive",
                    fields: "nextPageToken,files(id)",
                    pageSize: 100,
                    pageToken
                });
                for (const child of children.data.files || []) {
                    await removeDriveFile(d, child.id);
                    extraFilesDeleted++;
                }
                pageToken = children.data.nextPageToken;
            } while (pageToken);
        }

        const remaining = await d.files.list({
            q: `'${folderId}' in parents and trashed=false`,
            spaces: "drive",
            fields: "files(id)",
            pageSize: 1
        });

        if (!(remaining.data.files || []).length) {
            await removeDriveFile(d, folderId);
            folderDeleted = true;
        }
    }

    return {
        success: true,
        videoDeleted: true,
        thumbnailDeleted: true,
        folderDeleted,
        extraFilesDeleted,
        fileId
    };
}

app.delete("/delete/:fileId", async (req, res) => {
    try {
        const fileId = String(req.params.fileId || "").trim();
        if (!validFileId(fileId)) {
            return res.status(400).json({ success: false, error: "Invalid Google Drive video file ID." });
        }

        const { video, videoId, isModerator } = await verifyOwnedVideoFile(req, fileId, req.query.videoId);
        const result = await deleteDriveAssetsForVideo(video);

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

async function getCachedDriveMetadata(d, fileId) {
    const now = Date.now();
    const cached = driveMetadataCache.get(fileId);
    if (cached && cached.expiresAt > now) return cached.data;

    const result = await d.files.get({
        fileId,
        fields: "id,name,mimeType,size,modifiedTime,capabilities(canDownload)"
    });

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
        data: { size, mimeType: data.mimeType || "application/octet-stream", name: data.name || "" },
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
async function findVideoRecordByDriveId(fileId) {
    if (!firebaseAdminReady) {
        const error = new Error("Firebase Admin is required to verify video access.");
        error.httpStatus = 503;
        throw error;
    }
    const cached = premiumVideoLookupCache.get(String(fileId));
    if (cached && cached.expiresAt > Date.now()) return cached.video;
    const snap = await firebaseAdmin.database().ref("videos").get();
    const videos = snap.val() || {};
    for (const [videoKey, video] of Object.entries(videos)) {
        if (video && String(video.driveFileId || "") === String(fileId)) {
            const found = { key: videoKey, ...video };
            premiumVideoLookupCache.set(String(fileId), { video: found, expiresAt: Date.now() + 30000 });
            return found;
        }
    }
    premiumVideoLookupCache.set(String(fileId), { video: null, expiresAt: Date.now() + 30000 });
    return null;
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

async function handleDriveStream(req, res, headOnly = false) {
    let upstream = null;
    try {
        const fileId = String(req.params.fileId || "").trim();
        if (!validFileId(fileId)) {
            return res.status(400).send("Invalid Google Drive file ID.");
        }

        const videoRecord = await findVideoRecordByDriveId(fileId);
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
        const range = parseSingleByteRange(req.headers.range, meta.size);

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
            "Cache-Control": videoRecord?.premiumOnly === true ? "private, no-store" : "public, max-age=604800, immutable",
            "X-Content-Type-Options": "nosniff"
        };
        if (partial) headers["Content-Range"] = `bytes ${start}-${end}/${meta.size}`;

        if (headOnly) return res.status(partial ? 206 : 200).set(headers).end();

        // One Google Drive media request per browser range. The stream is piped
        // directly; no temporary video file or whole-file buffering is used.
        const result = await d.files.get(
            { fileId, alt: "media" },
            {
                responseType: "stream",
                headers: { Range: `bytes=${start}-${end}` }
            }
        );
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
            res.status(
                status === 404 ? 404 :
                status === 403 ? 403 :
                status === 416 ? 416 : 502
            ).send(
                status === 404 ? "Video not found in Google Drive." :
                status === 403 ? "Google Drive denied access to this video." :
                "Could not stream the requested video range from Google Drive."
            );
        } else {
            res.destroy();
        }
    }
}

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
        const id=crypto.randomUUID().replace(/-/g,""),now=Date.now();
        await db.ref("thovidAdRequests/"+id).set({videoId,videoTitle:String(video.title||"Untitled").slice(0,150),ownerId:user.uid,email:String(user.email||""),channelName:String(video.channelName||""),hours,priceCad:priceByHours[hours],status:"PENDING_PAYMENT",createdAt:now});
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
    const now=Date.now(),id=crypto.randomUUID().replace(/-/g,"");
    const ad={videoId,channelId,title:String(video.title||"Untitled").slice(0,150),ownerId:String(video.ownerId||""),hours,priceCad:priceByHours[hours],active:true,startedAt:now,expiresAt:now+hours*60*60*1000,activatedBy:adminUid,requestId:requestId||""};
    await db.ref("siteContent/thovidAds/"+id).set(ad);
    if(requestId)await db.ref("thovidAdRequests/"+requestId).update({status:"ACTIVE",adId:id,activatedAt:now,activatedBy:adminUid});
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

app.get("/premium/status", async (req, res) => {
    try {
        const user = await getBearerUser(req);
        const ref = firebaseAdmin.database().ref(`premiumEntitlements/${user.uid}`);
        let record = (await ref.get()).val() || { active: false, status: "INACTIVE" };
        const expiresAt = Number(record.expiresAt || 0);
        if (record.active === true && (!expiresAt || expiresAt <= Date.now())) {
            record = { ...record, active: false, status: "EXPIRED", expiredAt: expiresAt || Date.now(), updatedAt: Date.now() };
            await ref.set(record);
        }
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
            status:"CANCELLED",
            cancelledAt:now,
            cancelledBy:admin.uid,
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
            let record = original;
            if (record.active === true && Number(record.expiresAt || 0) <= Date.now()) {
                record = { ...record, active: false, status: "EXPIRED", expiredAt: Number(record.expiresAt || Date.now()), updatedAt: Date.now() };
                await db.ref(`premiumEntitlements/${uid}`).set(record);
            }
            const channel = Object.entries(channels).find(([, value]) => value?.ownerId === uid);
            entries.push({
                uid, email: String(users[uid]?.email || ""),
                channel: channel ? String(channel[1]?.name || channel[1]?.username || channel[0]) : "",
                active: record.active === true && Number(record.expiresAt || 0) > Date.now(),
                status: String(record.status || "UNKNOWN"), source: String(record.source || ""),
                plan: String(record.plan || ""), startedAt: Number(record.startedAt || 0),
                expiresAt: Number(record.expiresAt || 0)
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
async function deleteChannelArtwork(channelId, channel = {}) {
    const d = await getDrive();
    const ids = new Set([channel.profilePicDriveFileId,channel.bannerDriveFileId].filter(validFileId));
    const folders = await d.files.list({
        q:`appProperties has { key='thovidChannelId' and value='${channelId}' } and mimeType='${CHANNEL_ARTWORK_FOLDER_MIME}' and trashed=false`,
        spaces:"drive",fields:"files(id)",pageSize:20
    });
    for (const folder of folders.data.files || []) {
        const children = await d.files.list({q:`'${folder.id}' in parents and trashed=false`,
            spaces:"drive",fields:"files(id)",pageSize:100});
        for (const child of children.data.files || []) ids.add(child.id);
        ids.add(folder.id);
    }
    for (const id of ids) {
        try { await d.files.delete({fileId:id}); }
        catch (error) { if (statusOf(error) !== 404) throw error; }
    }
}
app.post("/profile/upload-artwork", channelArtworkUpload.single("image"), async (req,res) => {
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
        const previousFileId = channel[fileField];
        await channelRef.update({[urlField]:imageUrl,[fileField]:newFileId,
            [kind === "profile" ? "profilePicDriveFolderId" : "bannerDriveFolderId"]:folderId});
        if (previousFileId && previousFileId !== newFileId) {
            try { await d.files.delete({fileId:previousFileId}); }
            catch (deleteError) { if (statusOf(deleteError) !== 404) console.warn("Previous channel artwork cleanup pending:",deleteError.message); }
        }
        return res.json({success:true,kind,url:imageUrl,fileName,folderName:username,message:kind==="profile"?"Profile picture updated.":"Channel banner updated."});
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
app.post("/moderation/cleanup-terminated-channel-artwork", async (req,res) => {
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

async function removeOwnedDriveVideo(d, video) {
    const fileId = String(video.driveFileId || "");
    if (!validFileId(fileId)) throw Error("Invalid Drive video ID in account.");
    let folderId = null, uploadId = null, lowId = null;
    try {
        const meta = (await d.files.get({fileId,fields:"id,parents,appProperties"})).data;
        folderId = meta.parents?.[0] || null;
        uploadId = meta.appProperties?.thovidUploadId || null;
        lowId = meta.appProperties?.thovid240pId || null;
    } catch (e) { if (statusOf(e) !== 404) throw e; }
    let thumb = String(video.thumbnailFileId || "");
    const thumbnailIds = new Set();
    if (thumb && validFileId(thumb)) thumbnailIds.add(thumb);
    if (uploadId) {
        for (const match of await findByAppProperty("thovidThumbnailFor", uploadId)) {
            if (validFileId(match.id)) thumbnailIds.add(match.id);
        }
    }
    const removeDriveFile = async id => {
        if (!id || !validFileId(id)) return;
        try { await d.files.delete({fileId:id}); }
        catch (e) { if (statusOf(e) !== 404) throw e; }
    };
    for (const id of thumbnailIds) await removeDriveFile(id);
    await removeDriveFile(lowId);
    await removeDriveFile(fileId);
    if (folderId) {
        const rest = await d.files.list({
            q:`'${folderId}' in parents and trashed=false`,
            fields:"nextPageToken,files(id)",pageSize:1
        });
        if (!rest.data.files?.length) await removeDriveFile(folderId);
    }
}

// Authenticated server-side moderation action. This avoids partial browser writes
// being rejected by Realtime Database rules on related records.
app.post("/moderation/apply-content-action", async (req, res) => {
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
            if (item.driveFileId) await deleteDriveAssetsForVideo(item);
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
app.post("/moderation/delete-terminated-account", async (req,res) => {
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
        for (const [videoId,video] of ownedVideos) {
            if (video.driveFileId) await deleteDriveAssetsForVideo(video);
        }
        for (const ownedChannelId of ownedChannelIds) {
            await deleteChannelArtwork(ownedChannelId,channels[ownedChannelId] || {});
        }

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
            if (ownedVideoIds.has(String(report?.videoId || "")) ||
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
function liveRecordingRef(streamId) {
    return firebaseAdmin.database().ref("liveRecordings").child(streamId);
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

async function verifyExistingLiveMp4(d, fileId, streamId) {
    const metadata = await d.files.get({
        fileId,
        fields:"id,name,mimeType,size,trashed"
    });
    const file = metadata.data;
    if (!file || file.trashed || file.mimeType !== "video/mp4" || Number(file.size || 0) < 1024) {
        throw new Error("The previously uploaded MP4 is missing, incomplete, or not an MP4.");
    }

    const checkPath = path.join(UPLOAD_DIR, "live-" + streamId + "-verify-" + crypto.randomBytes(5).toString("hex") + ".mp4");
    try {
        const media = await d.files.get({ fileId, alt:"media" }, { responseType:"stream" });
        await pipelineAsync(media.data, fs.createWriteStream(checkPath));
        if (!fs.existsSync(checkPath) || fs.statSync(checkPath).size < 1024) {
            throw new Error("The existing Google Drive MP4 is empty or incomplete.");
        }
        const streams = await probeVideoStreams(checkPath);
        if (!streams.videoCodec) throw new Error("The existing Google Drive MP4 has no readable video stream.");
        return file;
    } finally {
        cleanup(checkPath);
    }
}

async function processLiveRecording(streamId) {
    if (!validLiveId(streamId) || liveRecordingWorkers.has(streamId) || !firebaseAdminReady) return;
    if (activeUploads > 0) {
        setTimeout(() => { void processLiveRecording(streamId); }, 15000);
        return;
    }

    liveRecordingWorkers.add(streamId);
    activeUploads++;
    let assembledPath = null;
    let convertedPath = null;
    try {
        const ref = liveRecordingRef(streamId);
        const snap = await ref.get();
        const job = snap.val();
        if (!job) return;

        // A completed MP4 is never rendered again. Only retry leftover chunk cleanup.
        if (job.status === "complete") {
            if (job.cleanupPending === true || Object.keys(job.chunks || {}).length) {
                try { await cleanupLiveRecordingChunks(streamId, job); }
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
        if (safeFolderId) {
            const q = "'" + safeFolderId + "' in parents and trashed=false and appProperties has { key='thovidLiveStreamId' and value='" + streamId + "' }";
            let pageToken = undefined;
            do {
                const page = await d.files.list({
                    q,
                    spaces:"drive",
                    pageSize:1000,
                    pageToken,
                    fields:"nextPageToken,files(id,name,mimeType,size)"
                });
                for (const file of page.data.files || []) {
                    const match = String(file.name || "").match(/^segment-(\\d+)\\.bin$/i);
                    if (!match || file.mimeType === "application/vnd.google-apps.folder") continue;
                    const index = Number(match[1]);
                    if (!Number.isSafeInteger(index)) continue;
                    if (!job.chunks?.[String(index)]?.fileId) {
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
            await ref.update({
                status:"waiting-for-chunks",
                error:"Waiting for all recording segments to reach Google Drive.",
                updatedAt:Date.now()
            });
            return;
        }

        await ref.update({
            status:"processing",
            error:null,
            processingStartedAt:Date.now(),
            updatedAt:Date.now(),
            retryCount:Number(job.retryCount || 0)
        });

        const uploadId = "live-" + streamId;
        let saved = await findExistingUpload(uploadId);

        // If a prior attempt uploaded the MP4 but crashed before updating Firebase,
        // validate that Drive file and finish publishing it without encoding again.
        if (saved) {
            try {
                saved = await verifyExistingLiveMp4(d, saved.id, streamId);
            } catch (verifyError) {
                console.warn("Discarding an incomplete prior livestream MP4:", verifyError.message);
                await d.files.delete({ fileId:saved.id }).catch(() => {});
                saved = null;
            }
        }

        if (!saved) {
            const ext = /mp4/i.test(job.mimeType || "") ? "mp4" : "webm";
            assembledPath = path.join(UPLOAD_DIR, "live-" + streamId + "-assembled." + ext);
            for (let i=0;i<chunks.length;i++) {
                const media = await d.files.get({ fileId:chunks[i].fileId, alt:"media" }, { responseType:"stream" });
                await pipelineAsync(media.data, fs.createWriteStream(assembledPath, { flags:i===0 ? "w" : "a" }));
            }
            if (!fs.existsSync(assembledPath) || fs.statSync(assembledPath).size < 1024) {
                throw new Error("The assembled recording is empty or incomplete.");
            }

            convertedPath = await convertVideoToMp4(assembledPath);
            if (path.extname(convertedPath).toLowerCase() !== ".mp4" ||
                !fs.existsSync(convertedPath) || fs.statSync(convertedPath).size < 1024) {
                throw new Error("The completed MP4 did not pass file verification.");
            }
            const outputStreams = await probeVideoStreams(convertedPath);
            if (!outputStreams.videoCodec) throw new Error("The completed MP4 does not contain a readable video stream.");

            const created = await d.files.create({
                requestBody: {
                    name:(String(job.title || "ThoVid Live").replace(/[\\/]/g,"-").slice(0,100) || "ThoVid Live") + ".mp4",
                    parents:[job.folderId],
                    description:"Completed ThoVid livestream recording",
                    appProperties:{ thovidUploadId:uploadId, thovidLiveStreamId:streamId }
                },
                media:{ mimeType:"video/mp4", body:fs.createReadStream(convertedPath) },
                fields:"id,name,mimeType,size"
            });
            saved = created.data;
        }

        if (!saved?.id) throw new Error("Google Drive did not confirm the final MP4.");
        await makePublic(saved.id);

        const now = Date.now();
        const video = {
            title:job.title || "Live stream",
            description:job.description || "Recorded live stream",
            thumbnail:job.thumbnail || "",
            thumbnailFileId:"",
            videoUrl:String(job.serverBase || "https://thovidserver4.onrender.com").replace(/\/+$/,"") + "/stream/" + encodeURIComponent(saved.id),
            serverBase:String(job.serverBase || "https://thovidserver4.onrender.com").replace(/\/+$/,""),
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
        await firebaseAdmin.database().ref("videos").child(job.videoId).set(video);
        await ref.update({
            status:"complete",
            fileId:saved.id,
            fileName:saved.name || "ThoVid Live.mp4",
            fileSize:Number(saved.size) || 0,
            videoId:job.videoId,
            completedAt:now,
            updatedAt:now,
            error:null,
            cleanupPending:true
        });

        // BIN files are deleted only after the MP4 exists in Drive and the
        // corresponding ThoVid video record has been saved successfully.
        try {
            await cleanupLiveRecordingChunks(streamId, { ...job, chunks:job.chunks || {} });
        } catch (cleanupError) {
            console.warn("LIVE RECORDING BIN CLEANUP WILL RETRY:", streamId, cleanupError.message);
        }

        console.log("LIVE RECORDING COMPLETE:", {streamId, fileId:saved.id, chunks:chunks.length});
    } catch (error) {
        console.error("LIVE RECORDING PROCESSING ERROR:", streamId, error.stack || error);
        // Keep every source chunk. A later status check or server restart retries it.
        await liveRecordingRef(streamId).update({
            status:"failed",
            retryCount:firebaseAdmin.database.ServerValue.increment(1),
            error:String(error.message || error).slice(0,500),
            updatedAt:Date.now()
        }).catch(()=>{});
    } finally {
        if (assembledPath) cleanup(assembledPath);
        if (convertedPath && convertedPath !== assembledPath) cleanup(convertedPath);
        activeUploads = Math.max(0, activeUploads - 1);
        liveRecordingWorkers.delete(streamId);
        pumpUploadQueue();
    }
}

app.post("/live/recording/chunk", liveRecordingChunkUpload.single("chunk"), async (req,res) => {
    try {
        const user = await getBearerUser(req);
        const streamId = String(req.body?.streamId || "");
        const index = Number(req.body?.index);
        if (!validLiveId(streamId) || !Number.isSafeInteger(index) || index < 0 || index > 200000 || !req.file?.buffer?.length) {
            return res.status(400).json({success:false,error:"Invalid recording segment."});
        }
        const liveSnap = await firebaseAdmin.database().ref("liveStreams").child(streamId).get();
        if (!liveSnap.exists()) return res.status(404).json({success:false,error:"Livestream not found."});
        const live = liveSnap.val();
        if (live.ownerId !== user.uid && user.email !== "thomaxthan4@gmail.com") {
            return res.status(403).json({success:false,error:"You cannot save this livestream."});
        }
        const ref = liveRecordingRef(streamId);
        let manifestSnap = await ref.get();
        let manifest = manifestSnap.val();
        if (!manifest) {
            const folderId = await createOrFindVideoFolder("Live " + streamId, "live-" + streamId);
            manifest = {
                streamId, ownerId:live.ownerId, ownerEmail:live.ownerEmail || user.email || "",
                channelId:live.channelId, title:live.title || "Live stream",
                description:live.description || "", mimeType:req.file.mimetype || "video/webm",
                folderId, videoId:firebaseAdmin.database().ref("videos").push().key,
                serverBase:("https://" + req.get("host")).replace(/\/+$/,""),
                startedAt:Number(live.createdAt || Date.now()), status:"recording", chunks:{}
            };
            await ref.set(manifest);
        }
        if (manifest.ownerId !== user.uid && user.email !== "thomaxthan4@gmail.com") {
            return res.status(403).json({success:false,error:"Recording owner mismatch."});
        }
        const prior = manifest.chunks?.[String(index)];
        if (prior?.fileId) return res.json({success:true,index,fileId:prior.fileId,duplicate:true});
        const d = await getDrive();
        const chunkKey = streamId + "-" + index;
        const existing = await findByAppProperty("thovidLiveChunkId", chunkKey);
        let saved = existing.find(file => file.mimeType !== "application/vnd.google-apps.folder");
        if (!saved) {
            const created = await d.files.create({
                requestBody:{
                    name:"segment-" + String(index).padStart(8,"0") + ".bin",
                    parents:[manifest.folderId],
                    appProperties:{ thovidLiveChunkId:chunkKey, thovidLiveStreamId:streamId }
                },
                media:{ mimeType:"application/octet-stream", body:require("stream").Readable.from(req.file.buffer) },
                fields:"id,name,size"
            });
            saved = created.data;
        }
        if (!saved?.id) throw new Error("Google Drive did not confirm this recording segment.");
        await ref.child("chunks").child(String(index)).set({
            fileId:saved.id, size:Number(saved.size) || req.file.size, savedAt:Date.now()
        });
        await ref.update({ status:"recording", mimeType:manifest.mimeType || req.file.mimetype || "video/webm", lastChunkAt:Date.now(), updatedAt:Date.now() });
        res.json({success:true,index,fileId:saved.id});
    } catch (error) {
        console.error("LIVE CHUNK SAVE ERROR:", error.message);
        res.status(error.message === "Sign in is required." ? 401 : (error.httpStatus || 500))
            .json({success:false,error:error.message || "Could not save recording segment."});
    }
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
        await ref.update({
            status:"finalizing", chunkCount, endedAt:Date.now(),
            thumbnail:String(req.body?.thumbnail || "").slice(0,250000),
            sourceMode:String(req.body?.sourceMode || "").slice(0,40),
            updatedAt:Date.now(), error:null
        });
        void processLiveRecording(streamId);
        res.status(202).json({success:true,status:"finalizing"});
    } catch (error) {
        res.status(error.message === "Sign in is required." ? 401 : 500)
            .json({success:false,error:error.message || "Could not finalize the recording."});
    }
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
        // Returning to the recording status page retries a previously interrupted
        // render. A completed MP4 only triggers any pending BIN cleanup.
        if (["failed","complete"].includes(job.status)) void processLiveRecording(streamId);
        res.set("Cache-Control","no-store").json({
            success:true,status:job.status,
            chunkCount:Object.keys(job.chunks || {}).length,
            chunkExpected:Number(job.chunkCount || 0),
            fileId:job.fileId || null,fileName:job.fileName || null,
            videoId:job.videoId || null,error:job.error || null
        });
    } catch (error) {
        res.status(401).json({success:false,error:error.message || "Could not read recording status."});
    }
});
// ---------------- END THOVID_DURABLE_LIVE_RECORDING_V1 ----------------
// Final MP4 conversion runs in the background after Drive has acknowledged every segment.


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
            viewerCount: 0
        };
        await firebaseAdmin.database().ref("liveStreams").child(streamId).set(session);
        liveRooms.set(streamId, { publisher:null, viewers:new Map(), ownerId:user.uid });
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

async function thovidMarkLiveEnded(streamId, reason = "publisher-disconnected") {
    const db = firebaseAdmin.database();
    const updates = {};
    updates["liveStreams/" + streamId + "/status"] = "ended";
    updates["liveStreams/" + streamId + "/endedAt"] = Date.now();
    updates["liveStreams/" + streamId + "/viewerCount"] = 0;
    updates["activeLiveStreams/" + streamId] = null;
    try { await db.ref().update(updates); }
    catch (error) { console.warn("Could not clear stale live stream " + streamId + " (" + reason + "):", error.message); }
    const room = liveRooms.get(streamId);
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
        const room = liveRooms.get(streamId);
        const publisherConnected = !!room?.publisher && room.publisher.ws.readyState === WebSocket.OPEN;
        if (value.status !== "live" || !publisherConnected) {
            await thovidMarkLiveEnded(streamId, publisherConnected ? "session-not-live" : "publisher-missing");
            res.set("Cache-Control", "no-store");
            return res.status(410).json({success:false,streamId,status:"ended",error:"This stream has ended or the broadcaster disconnected."});
        }
        res.set("Cache-Control", "no-store");
        res.json({success:true,streamId,title:value.title || "Live stream",description:value.description || "",category:value.category || "Entertainment",madeForKids:value.madeForKids === true,status:"live",channelId:value.channelId,viewerCount:Number(value.viewerCount || 0)});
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

    // Always release the FIFO upload slot if multipart parsing fails.
    // Otherwise one malformed/oversized Chromebook upload can occupy a slot
    // indefinitely and make later uploads appear stuck.
    req.releaseUploadGate?.();

    if (res.headersSent || res.destroyed) return next(error);
    // Preserve Access-Control-Allow-Origin from the CORS middleware. Replacing
    // it with "*" here can cause browser CORS failures on error responses.
    res.setHeader("Cache-Control", "no-store");

    const isMulterError = error instanceof multer.MulterError;
    const status = Number(error?.status || error?.statusCode) ||
        (isMulterError ? (error.code === "LIMIT_FILE_SIZE" ? 413 : 400) : 500);
    const message = status === 413
        ? "Upload is too large. The maximum video size is 1 GB per file."
        : (isMulterError
            ? (error.message || "The uploaded file could not be read.")
            : (error?.message || "The server could not complete this request."));

    res.status(status >= 400 && status < 600 ? status : 500).json({
        success: false,
        error: message
    });
});

const server = http.createServer(app);
// Avoid Node's own request/socket timeout interrupting large video uploads.
// The hosting provider's edge/proxy timeout still applies independently.
server.requestTimeout = 0;
server.timeout = 0;
server.keepAliveTimeout = 120000;
server.headersTimeout = 66000;
const wss = new WebSocket.Server({ noServer:true, maxPayload: 1024 * 1024 });

server.on("upgrade", (request, socket, head) => {
    let pathname = "";
    try { pathname = new URL(request.url, "http://localhost").pathname; } catch {}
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

wss.on("connection", ws => {
    let client = null;
    let authTimer = setTimeout(() => {
        wsSend(ws,{type:"error",message:"Authentication timed out."});
        ws.close();
    }, 10000);

    ws.on("message", async raw => {
        let message;
        try { message = JSON.parse(raw.toString()); } catch { return wsSend(ws,{type:"error",message:"Invalid message."}); }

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
                if (!snap.exists()) throw new Error("Live stream does not exist.");
                const session = snap.val();
                const room = liveRooms.get(message.streamId) || {publisher:null,viewers:new Map(),ownerId:session.ownerId};
                liveRooms.set(message.streamId,room);

                if (message.role === "publisher") {
                    if (session.ownerId !== decoded.uid && decoded.email !== "thomaxthan4@gmail.com") throw new Error("Only the stream owner can publish.");
                    if (room.publisher && room.publisher.ws.readyState === WebSocket.OPEN) throw new Error("A creator is already connected.");
                    client = {id:crypto.randomBytes(8).toString("hex"),uid:decoded.uid,role:"publisher",streamId:message.streamId,ws};
                    room.publisher = client;
                    await firebaseAdmin.database().ref("liveStreams").child(message.streamId).update({status:"live",startedAt:Date.now()});
                    wsSend(ws,{type:"ready",clientId:client.id,role:"publisher"});
                } else {
                    if (session.status !== "live" || !room.publisher || room.publisher.ws.readyState !== WebSocket.OPEN) {
                        await thovidMarkLiveEnded(message.streamId, "viewer-found-no-publisher");
                        throw new Error("This stream is not live right now.");
                    }
                    if (room.viewers.size >= MAX_LIVE_VIEWERS) throw new Error("This stream has reached its viewer limit.");
                    client = {id:crypto.randomBytes(8).toString("hex"),uid:decoded.uid,role:"viewer",streamId:message.streamId,ws};
                    room.viewers.set(client.id,client);
                    wsSend(ws,{type:"ready",clientId:client.id,role:"viewer"});
                    wsSend(room.publisher.ws,{type:"viewer-joined",clientId:client.id});
                    await updateLiveViewerCount(message.streamId,room);
                }
                clearTimeout(authTimer);
            } catch (error) {
                wsSend(ws,{type:"error",message:error.message || "Could not join stream."});
                ws.close();
            }
            return;
        }

        const room = liveRooms.get(client.streamId);
        if (!room) return wsSend(ws,{type:"error",message:"The stream has ended."});

        if (message.type === "request-offer" && client.role === "viewer") {
            if (room.publisher) wsSend(room.publisher.ws,{type:"viewer-joined",clientId:client.id});
            return;
        }

        if (message.type === "signal" && typeof message.to === "string") {
            const target = client.role === "publisher"
                ? room.viewers.get(message.to)
                : room.publisher;
            if (!target || (client.role === "viewer" && message.to !== target.id)) return;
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
        if (client.role === "publisher" && room.publisher?.id === client.id) {
            room.publisher = null;
            await thovidMarkLiveEnded(client.streamId, "publisher-socket-closed");
        } else {
            room.viewers.delete(client.id);
            if (room.publisher) wsSend(room.publisher.ws,{type:"viewer-left",clientId:client.id});
            await updateLiveViewerCount(client.streamId,room);
            if (!room.publisher && room.viewers.size === 0) liveRooms.delete(client.streamId);
        }
    });
});




server.on("error", (error) => {
    console.error("HTTP SERVER LISTEN ERROR:", error);
    // A failed bind must be visible to Render and must not be mistaken for
    // a healthy server that merely logged its startup message.
    process.exitCode = 1;
});

server.on("close", () => {
    console.error("HTTP SERVER CLOSED unexpectedly.");
});

server.listen(PORT, "0.0.0.0", () => {
    if (firebaseAdminReady) {
        setTimeout(async () => {
            try {
                const snap = await firebaseAdmin.database().ref("liveRecordings").get();
                const jobs = snap.val() || {};
                for (const [id, job] of Object.entries(jobs)) {
                    if (!job) continue;
                    const hasChunks = Object.keys(job.chunks || {}).length > 0;
                    const readyToRetry = Number(job.chunkCount || 0) > 0 && hasChunks &&
                        ["finalizing","processing","failed"].includes(job.status);
                    const needsBinCleanup = job.status === "complete" &&
                        (job.cleanupPending === true || hasChunks);
                    if (readyToRetry || needsBinCleanup) void processLiveRecording(id);
                }
            } catch (error) {
                console.warn("Live recording recovery scan failed:", error.message);
            }
        }, 5000);
    }
    const address = server.address();
    console.log("ThoVid server started and accepting connections.");
    console.log("Bound address:", typeof address === "object" && address ? address.address : "unknown");
    console.log("Port:", typeof address === "object" && address ? address.port : PORT);
    console.log("Health endpoint: /health");
    console.log("WebRTC signaling: /live-signal");
    console.log("Maximum live viewers per stream:", MAX_LIVE_VIEWERS);
});
