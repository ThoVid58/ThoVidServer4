const express = require("express");
const cors = require("cors");
const multer = require("multer");
const fs = require("fs");
const path = require("path");
const crypto = require("crypto");
const { pipeline } = require("stream");
const { promisify } = require("util");
const { google } = require("googleapis");
const { authenticate } = require("@google-cloud/local-auth");
const http = require("http");
const WebSocket = require("ws");
const firebaseAdmin = require("firebase-admin");

const app = express();
const PORT = process.env.PORT || 3000;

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
const MAX_CONCURRENT_UPLOADS = 1;

const pipelineAsync = promisify(pipeline);

let drive = null;
let authPromise = null;
let activeUploads = 0;

fs.mkdirSync(UPLOAD_DIR, { recursive: true });

app.disable("x-powered-by");

// CORS must run before every route and before body parsing so even OPTIONS
// preflight responses and error responses include the required headers.
// Wildcard origin is intentional: this API authenticates with Bearer tokens,
// not browser cookies, and the ThoVid page may be opened from file:// (Origin: null).
app.use((req, res, next) => {
    res.setHeader("Access-Control-Allow-Origin", "*");
    res.setHeader("Access-Control-Allow-Methods", "GET, HEAD, POST, PUT, PATCH, DELETE, OPTIONS");

    const requestedHeaders = req.headers["access-control-request-headers"];
    res.setHeader(
        "Access-Control-Allow-Headers",
        requestedHeaders || "Content-Type, Authorization, Range, Accept"
    );

    res.setHeader(
        "Access-Control-Expose-Headers",
        "Content-Length, Content-Range, Accept-Ranges, Content-Type"
    );
    res.setHeader("Access-Control-Max-Age", "86400");

    // Some browsers may send this during a private-network preflight.
    if (req.headers["access-control-request-private-network"] === "true") {
        res.setHeader("Access-Control-Allow-Private-Network", "true");
    }

    if (req.method === "OPTIONS") {
        return res.status(204).end();
    }

    next();
});

app.use(express.text({ type: "text/plain", limit: "1mb" }));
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

function uploadGate(req, res, next) {
    if (activeUploads >= MAX_CONCURRENT_UPLOADS) {
        return res.status(429).json({
            success: false,
            error: "The upload server is busy. Please try again shortly."
        });
    }

    activeUploads++;

    let released = false;

    const release = () => {
        if (released) return;

        released = true;
        activeUploads = Math.max(0, activeUploads - 1);
    };

    req.releaseUploadGate = release;

    res.once("finish", release);
    res.once("close", release);
    req.once("aborted", release);

    next();
}

async function getAuth() {
    if (authPromise) return authPromise;

    authPromise = (async () => {
        if (!fs.existsSync(CREDENTIALS_PATH)) {
            throw new Error("credentials.json not found.");
        }

        const credentials = JSON.parse(
            fs.readFileSync(CREDENTIALS_PATH, "utf8")
        );

        const config = credentials.installed || credentials.web;

        if (!config) {
            throw new Error(
                "credentials.json has no installed or web OAuth configuration."
            );
        }

        if (fs.existsSync(TOKEN_PATH)) {
            try {
                const saved = JSON.parse(
                    fs.readFileSync(TOKEN_PATH, "utf8")
                );

                const tokens =
                    saved.credentials ||
                    saved.tokens ||
                    saved;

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
                "token.json is missing or invalid. Add a valid token.json as a Render Secret File."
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
    const d = await getDrive();

    try {
        await d.permissions.create({
            fileId,
            requestBody: {
                type: "anyone",
                role: "reader"
            },
            fields: "id"
        });
    } catch (error) {
        console.error(
            "Could not make Drive file public:",
            error.message
        );
    }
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
        playbackQuality: "original",
        playbackMode: "range-proxy",
        playbackBandwidth: "requested byte ranges only",
        liveStreamingEnabled: firebaseAdminReady,
        cors: "enabled",
        corsOrigin: "*",
        viewCounting: "first playback counts at start; replays count on ended; no cooldown"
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

app.post(
    "/upload",
    uploadGate,
    upload.fields([
        { name: "video", maxCount: 1 },
        { name: "thumbnail", maxCount: 1 }
    ]),
    async (req, res) => {
        let localVideo = null;
        let localThumbnail = null;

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

            const d = await getDrive();
            const uploadId = safeUploadId(req.body.uploadId);

            const videoName = String(
                req.body.name || videoFile.originalname
            ).slice(0, 240);

            let videoMeta = await findExistingUpload(uploadId);
            let fileId;
            let folderId;

            if (videoMeta) {
                fileId = videoMeta.id;
                folderId = videoMeta.parents?.[0] || null;
            } else {
                folderId = await createOrFindVideoFolder(
                    videoName,
                    uploadId
                );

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
                        mimeType:
                            videoFile.mimetype ||
                            "application/octet-stream",
                        body: fs.createReadStream(localVideo)
                    },
                    fields: "id,name,mimeType,size,parents,appProperties"
                });

                videoMeta = result.data;
                fileId = videoMeta.id;

                if (!fileId) {
                    throw new Error(
                        "Google Drive did not return a video file ID."
                    );
                }

                // Do not hold the upload response while Google applies sharing.
                // ThoVid playback uses the authenticated /stream route, so this
                // permission update can safely finish in the background.
                makePublic(fileId).catch(error => {
                    console.error("Background video sharing error:", error.message);
                });
            }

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

                // Thumbnail requests go through /thumbnail, which is also
                // authenticated by this server. Public sharing is non-blocking.
                makePublic(thumbnailFileId).catch(error => {
                    console.error("Background thumbnail sharing error:", error.message);
                });
            }

            cleanup(localVideo);
            localVideo = null;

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

            res.json({
                success: true,
                uploadId,
                fileId,
                name: videoMeta.name || videoName,
                mimeType:
                    videoMeta.mimeType ||
                    videoFile.mimetype ||
                    "application/octet-stream",
                size: videoMeta.size || videoFile.size,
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
            });

            console.log("Upload complete:", fileId);
        } catch (error) {
            console.error(
                "UPLOAD ERROR:",
                error.message || error
            );

            cleanup(localVideo);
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

async function verifyOwnedVideoFile(req, fileId) {
    const user = await getBearerUser(req);
    const snap = await firebaseAdmin.database().ref("videos").get();
    const entry = Object.entries(snap.val() || {}).find(([, v]) =>
        v && String(v.driveFileId || "") === fileId && hostedByThisServer(v, req)
    );

    if (!entry) {
        const error = new Error("Video not found on this server.");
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

        const { video, videoId, isModerator } = await verifyOwnedVideoFile(req, fileId);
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
        try {
            const fileId = String(req.params.fileId || "").trim();
            if (!validFileId(fileId)) {
                return res.status(400).send("Invalid thumbnail file ID.");
            }

            const d = await getDrive();
            await d.files.get({ fileId, fields: "id" });

            // Redirect directly to Google's thumbnail endpoint; do not proxy
            // image bytes through the application server.
            res.set("Cache-Control", "public, max-age=604800, stale-while-revalidate=86400");
            return res.redirect(302,
                `https://drive.google.com/thumbnail?id=${encodeURIComponent(fileId)}&sz=w640`
            );
        } catch (error) {
            if (req.aborted || res.destroyed) return;
            console.error("THUMBNAIL ERROR:", error.message);
            if (!res.headersSent) {
                res.status(statusOf(error) === 404 ? 404 : 502)
                    .send("Could not load thumbnail.");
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
        data: { size, mimeType: data.mimeType || "video/mp4", name: data.name || "" },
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

async function handleDriveStream(req, res, headOnly = false) {
    let upstream = null;
    try {
        const fileId = String(req.params.fileId || "").trim();
        if (!validFileId(fileId)) {
            return res.status(400).send("Invalid Google Drive file ID.");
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
            "Cache-Control": "private, max-age=3600",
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


// Public video thumbnails are stored in Google Drive by the upload endpoint.
// The HTML sends thumbnailFileId here (not the Firebase video record ID).
async function handleDriveThumbnail(req, res, headOnly = false) {
    let upstream = null;
    try {
        const fileId = String(req.params.fileId || "").trim();
        if (!validFileId(fileId)) {
            return res.status(400).send("Invalid Google Drive thumbnail file ID.");
        }

        const d = await getDrive();
        const metadata = await d.files.get({
            fileId,
            fields: "id,name,mimeType,size,capabilities(canDownload)"
        });
        const meta = metadata.data || {};
        const mimeType = String(meta.mimeType || "");
        if (!mimeType.startsWith("image/")) {
            return res.status(415).send("The requested Drive file is not an image.");
        }
        if (meta.capabilities?.canDownload === false) {
            return res.status(403).send("Google Drive denied access to this thumbnail.");
        }

        const headers = {
            "Content-Type": mimeType,
            "Cache-Control": "public, max-age=3600",
            "X-Content-Type-Options": "nosniff",
            "Access-Control-Allow-Origin": "*"
        };
        const size = Number(meta.size || 0);
        if (Number.isSafeInteger(size) && size > 0) {
            headers["Content-Length"] = String(size);
        }
        if (headOnly) return res.status(200).set(headers).end();

        const result = await d.files.get(
            { fileId, alt: "media" },
            { responseType: "stream" }
        );
        upstream = result.data;
        if (req.aborted || res.destroyed) {
            upstream.destroy();
            return;
        }
        res.status(200).set(headers);
        await pipelineAsync(upstream, res);
    } catch (error) {
        if (upstream && !upstream.destroyed) upstream.destroy();
        if (req.aborted || res.destroyed) return;
        const status = error.httpStatus || statusOf(error);
        console.error("THUMBNAIL ERROR:", {
            fileId: req.params.fileId,
            status,
            message: error.message
        });
        if (!res.headersSent) {
            res.status(status === 404 ? 404 : status === 403 ? 403 : 502)
                .send(status === 404 ? "Thumbnail not found in Google Drive." :
                      status === 403 ? "Google Drive denied access to this thumbnail." :
                      "Could not load the requested thumbnail.");
        } else {
            res.destroy();
        }
    }
}

app.get("/thumbnail/:fileId", (req, res) => handleDriveThumbnail(req, res, false));
app.head("/thumbnail/:fileId", (req, res) => handleDriveThumbnail(req, res, true));

app.get("/stream/:fileId", (req, res) => handleDriveStream(req, res, false));
app.head("/stream/:fileId", (req, res) => handleDriveStream(req, res, true));


// -------------------- THOVID WEBRTC LIVE STREAMING --------------------
// This server handles WebRTC signaling only. Media travels directly between
// the creator and viewers. Free Render is not a guaranteed always-on media host.
const liveRooms = new Map();
const MAX_LIVE_VIEWERS = 4;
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


// -------------------- SERVER-SIDE VIDEO VIEW COUNTING --------------------
// View rules:
// 1. The first playback session for a viewer/video counts when playback starts.
// 2. Later playback sessions count only when the browser reports the video ended.
// 3. There is no time-based cooldown.
// The frontend must POST { event: "start", playbackId, idToken } when a play
// session starts, then POST { event: "ended", playbackId, idToken } on the
// video's native "ended" event. Keep the returned playbackId for that session.
app.post("/views/:videoId", async (req, res) => {
    let receiptRef = null;
    let claimedSessionId = null;
    let eventType = "start";

    const incrementVideoViews = async videoRef => {
        const countResult = await videoRef.transaction(current => {
            if (!current || current.terminated || current.banned) return;
            const oldViews = Number(current.views || 0);
            current.views =
                (Number.isFinite(oldViews) && oldViews >= 0 ? oldViews : 0) + 1;
            return current;
        });

        if (!countResult.committed) {
            const latestSnap = await videoRef.get();
            if (!latestSnap.exists()) {
                const error = new Error("Video not found.");
                error.httpStatus = 404;
                throw error;
            }
            const latestVideo = latestSnap.val() || {};
            if (latestVideo.terminated || latestVideo.banned) {
                const error = new Error("This video is unavailable.");
                error.httpStatus = 403;
                throw error;
            }
            const error = new Error("The view counter is temporarily busy. Please try again.");
            error.httpStatus = 503;
            throw error;
        }

        return Math.max(0, Number(countResult.snapshot.val()?.views || 0) || 0);
    };

    try {
        if (!firebaseAdminReady) {
            return res.status(503).json({
                success: false,
                error: "View counting is not configured on this server."
            });
        }

        const videoId = String(req.params.videoId || "");
        if (!/^[A-Za-z0-9_-]{1,128}$/.test(videoId)) {
            return res.status(400).json({ success: false, error: "Invalid video ID." });
        }

        // The frontend sends text/plain to avoid a CORS preflight from file://.
        let body = req.body;
        if (typeof body === "string") {
            try {
                body = JSON.parse(body || "{}");
            } catch {
                body = {};
            }
        }
        if (!body || typeof body !== "object" || Array.isArray(body)) body = {};

        let user = null;
        const idToken = String(body.idToken || "").trim();
        if (idToken) {
            try {
                user = await firebaseAdmin.auth().verifyIdToken(idToken);
            } catch {
                return res.status(401).json({
                    success: false,
                    error: "Your sign-in session is invalid. Please sign in again."
                });
            }
        } else if (req.headers.authorization) {
            try {
                user = await getBearerUser(req);
            } catch (error) {
                return res.status(401).json({
                    success: false,
                    error: error.message || "Sign in is required."
                });
            }
        }

        eventType = String(body.event || "start").toLowerCase();
        if (!["start", "ended", "complete"].includes(eventType)) {
            return res.status(400).json({
                success: false,
                error: "Invalid view event. Use 'start' or 'ended'."
            });
        }
        if (eventType === "complete") eventType = "ended";

        const playbackId = String(body.playbackId || "").trim();
        if (!/^[A-Za-z0-9_-]{8,100}$/.test(playbackId)) {
            return res.status(400).json({
                success: false,
                error: "A valid playbackId is required for view counting."
            });
        }

        const db = firebaseAdmin.database();
        const videoRef = db.ref("videos").child(videoId);
        const videoSnap = await videoRef.get();
        if (!videoSnap.exists()) {
            return res.status(404).json({ success: false, error: "Video not found." });
        }
        const video = videoSnap.val() || {};
        if (video.terminated || video.banned) {
            return res.status(403).json({
                success: false,
                error: "This video is unavailable."
            });
        }

        // Signed-in viewers use their UID. Anonymous viewers use a one-way hash;
        // raw IP addresses and user-agent strings are never stored.
        const forwardedFor = String(req.headers["x-forwarded-for"] || "");
        const ip = (forwardedFor || req.socket.remoteAddress || "unknown")
            .split(",")[0].trim();
        const userAgent = String(req.headers["user-agent"] || "").slice(0, 300);
        const identity = user
            ? "u_" + String(user.uid)
            : "a_" + crypto.createHash("sha256")
                .update(ip + "|" + userAgent)
                .digest("hex");

        const receiptKey = crypto.createHash("sha256")
            .update(identity + "|" + videoId)
            .digest("hex");

        receiptRef = db.ref("videoViewReceipts").child(receiptKey);

        // Older server versions stored a timestamp here. Any such receipt means
        // the viewer already received their initial start view; it is not a cooldown.
        const readState = value => {
            if (value && typeof value === "object") return value;
            return {
                initialCounted: Number(value || 0) > 0,
                activeSession: null,
                activeSessionCountsAtStart: false
            };
        };

        if (eventType === "start") {
            const startResult = await receiptRef.transaction(previous => {
                const state = readState(previous);

                // A repeated request for the same playback session is idempotent.
                if (state.activeSession === playbackId) return;

                const firstPlayback = state.initialCounted !== true;
                return {
                    ...state,
                    initialCounted: true,
                    activeSession: playbackId,
                    activeSessionCountsAtStart: firstPlayback,
                    activeSessionStartedAt: Date.now()
                };
            });

            if (!startResult.committed) {
                const current = readState(startResult.snapshot.val());
                const latest = await videoRef.child("views").get();
                return res.set("Cache-Control", "no-store").json({
                    success: true,
                    counted: false,
                    reason: "session_already_started",
                    playbackId,
                    views: Math.max(0, Number(latest.val() || 0) || 0)
                });
            }

            const state = readState(startResult.snapshot.val());
            const firstPlayback = state.activeSessionCountsAtStart === true;

            if (firstPlayback) {
                try {
                    const views = await incrementVideoViews(videoRef);
                    return res.set("Cache-Control", "no-store").json({
                        success: true,
                        counted: true,
                        reason: "first_playback_started",
                        playbackId,
                        views
                    });
                } catch (error) {
                    // Let the client retry the first-start event if incrementing failed.
                    await receiptRef.transaction(current => {
                        const latest = readState(current);
                        if (latest.activeSession !== playbackId) return;
                        return {
                            ...latest,
                            initialCounted: false,
                            activeSession: null,
                            activeSessionCountsAtStart: false,
                            activeSessionStartedAt: null
                        };
                    });
                    throw error;
                }
            }

            const latest = await videoRef.child("views").get();
            return res.set("Cache-Control", "no-store").json({
                success: true,
                counted: false,
                reason: "replay_waiting_for_completion",
                playbackId,
                views: Math.max(0, Number(latest.val() || 0) || 0)
            });
        }

        // Only a replay session that was started by this viewer can count on ended.
        const endResult = await receiptRef.transaction(previous => {
            const state = readState(previous);
            if (state.activeSession !== playbackId) return;

            const isReplay = state.activeSessionCountsAtStart !== true;
            return {
                ...state,
                activeSession: null,
                activeSessionCountsAtStart: false,
                activeSessionStartedAt: null,
                lastCompletedSession: playbackId,
                completedReplayPending: isReplay ? playbackId : null
            };
        });

        if (!endResult.committed) {
            const latest = await videoRef.child("views").get();
            return res.set("Cache-Control", "no-store").json({
                success: true,
                counted: false,
                reason: "session_not_active_or_already_completed",
                playbackId,
                views: Math.max(0, Number(latest.val() || 0) || 0)
            });
        }

        const endedState = readState(endResult.snapshot.val());
        const replayCompleted = endedState.completedReplayPending === playbackId;

        if (!replayCompleted) {
            const latest = await videoRef.child("views").get();
            return res.set("Cache-Control", "no-store").json({
                success: true,
                counted: false,
                reason: "first_playback_already_counted",
                playbackId,
                views: Math.max(0, Number(latest.val() || 0) || 0)
            });
        }

        try {
            const views = await incrementVideoViews(videoRef);
            await receiptRef.transaction(current => {
                const state = readState(current);
                if (state.completedReplayPending !== playbackId) return;
                return { ...state, completedReplayPending: null };
            });

            return res.set("Cache-Control", "no-store").json({
                success: true,
                counted: true,
                reason: "replay_completed",
                playbackId,
                views
            });
        } catch (error) {
            // Restore this replay session so a retry can finish the count.
            await receiptRef.transaction(current => {
                const state = readState(current);
                if (state.completedReplayPending !== playbackId) return;
                return {
                    ...state,
                    activeSession: playbackId,
                    activeSessionCountsAtStart: false,
                    activeSessionStartedAt: Date.now(),
                    completedReplayPending: null
                };
            });
            throw error;
        }
    } catch (error) {
        console.error("VIDEO VIEW COUNT ERROR:", error.message || error);
        return res.status(error.httpStatus || 500).json({
            success: false,
            error: error.message || "Could not count this video view."
        });
    }
});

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

app.post("/account/delete-media", async (req,res) => {
    try {
        if (!firebaseAdminReady) return res.status(503).json({success:false,error:"Firebase Admin is not configured."});
        const user = await getBearerUser(req);
        requireRecentSignIn(user);
        const db = firebaseAdmin.database();
        const snap = await db.ref("videos").get();
        const ownVideos = Object.entries(snap.val() || {}).filter(([,v]) =>
            v?.ownerId === user.uid && v?.driveFileId && hostedByThisServer(v,req));
        const d = ownVideos.length ? await getDrive() : null;
        let removed = 0;
        for (const [id,v] of ownVideos) {
            const marker = db.ref("accountDeletionProgress").child(user.uid).child("files").child(id);
            if ((await marker.get()).val() === true) continue;
            await removeOwnedDriveVideo(d,v);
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

app.get("/live/config", (req, res) => {
    res.set("Cache-Control", "no-store");
    res.json({
        enabled: firebaseAdminReady,
        signalingPath: LIVE_WS_PATH,
        maxViewers: MAX_LIVE_VIEWERS,
        transport: "WebRTC peer-to-peer",
        message: firebaseAdminReady
            ? "WebRTC signaling is configured. A public STUN/TURN configuration may still be needed for some networks."
            : "Configure Firebase Admin environment variables in Render."
    });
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
            status: "waiting",
            createdAt: Date.now(),
            viewerCount: 0
        };
        await firebaseAdmin.database().ref("liveStreams").child(streamId).set(session);
        liveRooms.set(streamId, { publisher:null, viewers:new Map(), ownerId:user.uid });
        res.set("Cache-Control", "no-store");
        res.json({ success:true, streamId, viewerUrl: String(req.headers.origin || "") + "?live=" + streamId, maxViewers:MAX_LIVE_VIEWERS });
    } catch (error) {
        res.status(401).json({ success:false, error:error.message || "Could not create live stream." });
    }
});

app.get("/live/status/:streamId", async (req, res) => {
    try {
        const streamId = String(req.params.streamId || "");
        if (!validLiveId(streamId)) return res.status(400).json({success:false,error:"Invalid stream ID."});
        const snap = await firebaseAdmin.database().ref("liveStreams").child(streamId).get();
        if (!snap.exists()) return res.status(404).json({success:false,error:"Live stream not found."});
        const value = snap.val();
        res.set("Cache-Control", "no-store");
        res.json({success:true, streamId, title:value.title || "Live stream", status:value.status, channelId:value.channelId, viewerCount:Number(value.viewerCount || 0)});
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
        await ref.update({status:"ended",endedAt:Date.now(),viewerCount:0});
        const room = liveRooms.get(streamId);
        if (room) {
            for (const peer of room.viewers.values()) {
                try { peer.ws.send(JSON.stringify({type:"stream-ended"})); } catch {}
                try { peer.ws.close(); } catch {}
            }
            if (room.publisher) {
                try { room.publisher.ws.send(JSON.stringify({type:"stream-ended"})); } catch {}
                try { room.publisher.ws.close(); } catch {}
            }
            liveRooms.delete(streamId);
        }
        res.json({success:true});
    } catch (error) {
        res.status(401).json({success:false,error:error.message || "Could not end stream."});
    }
});
const server = http.createServer(app);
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
                    if (session.status !== "live" || !room.publisher || room.publisher.ws.readyState !== WebSocket.OPEN) throw new Error("This stream is not live right now.");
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
            try { await firebaseAdmin.database().ref("liveStreams").child(client.streamId).update({status:"ended",endedAt:Date.now(),viewerCount:0}); } catch {}
            for (const viewer of room.viewers.values()) {
                wsSend(viewer.ws,{type:"stream-ended"});
                try { viewer.ws.close(); } catch {}
            }
            liveRooms.delete(client.streamId);
        }
    });

    ws.on("close", async () => {
        clearTimeout(authTimer);
        if (!client) return;
        const room = liveRooms.get(client.streamId);
        if (!room) return;
        if (client.role === "publisher" && room.publisher?.id === client.id) {
            room.publisher = null;
            try { await firebaseAdmin.database().ref("liveStreams").child(client.streamId).update({status:"ended",endedAt:Date.now(),viewerCount:0}); } catch {}
            for (const viewer of room.viewers.values()) {
                wsSend(viewer.ws,{type:"stream-ended"});
                try { viewer.ws.close(); } catch {}
            }
            liveRooms.delete(client.streamId);
        } else {
            room.viewers.delete(client.id);
            await updateLiveViewerCount(client.streamId,room);
            if (!room.publisher && room.viewers.size === 0) liveRooms.delete(client.streamId);
        }
    });
});


app.use((err, req, res, next) => {
    console.error("SERVER ERROR:", err.message);

    req.releaseUploadGate?.();

    if (err instanceof multer.MulterError) {
        if (err.code === "LIMIT_FILE_SIZE") {
            return res.status(413).json({
                success: false,
                error: "The video or thumbnail is too large. Maximum size is 1 GB per file."
            });
        }

        return res.status(400).json({
            success: false,
            error: err.message
        });
    }

    if (!res.headersSent && !res.destroyed) {
        res.status(500).json({
            success: false,
            error: "Server error."
        });
    }
});

server.listen(PORT, "0.0.0.0", () => {
    console.log("ThoVid server started.");
    console.log("Port:", PORT);
    console.log("Health endpoint: /health");
    console.log("WebRTC signaling: /live-signal");
    console.log("Maximum live viewers per stream:", MAX_LIVE_VIEWERS);
});
