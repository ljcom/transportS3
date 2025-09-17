// s3-transfer.js
import {
  S3Client,
  GetObjectCommand,
  HeadObjectCommand,
} from "@aws-sdk/client-s3";
import { Upload } from "@aws-sdk/lib-storage";
import fs from "node:fs";
import path from "node:path";
import crypto from "node:crypto";
import { fileURLToPath } from "node:url";
import dotenv from "dotenv";
import { lookup as mimeLookup } from "mime-types";
dotenv.config();

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

/* ====================== CONFIG & CLIENT ====================== */

const ENV_REGION = process.env.AWS_REGION || "ap-southeast-3";
const ENV_BUCKET = process.env.S3_BUCKET;
const S3_SSE = (process.env.S3_SSE || "").trim();      // "AES256" | ""
const S3_KMS_KEY_ID = (process.env.S3_KMS_KEY_ID || "").trim();

export const s3 = new S3Client({ region: ENV_REGION });

/* ======================== HELPERS ============================ */

function fmtBytes(n) {
  const u = ["B", "KB", "MB", "GB", "TB"]; let i = 0;
  while (n >= 1024 && i < u.length - 1) { n /= 1024; i++; }
  return `${n.toFixed(1)} ${u[i]}`;
}

async function sha256File(filePath) {
  return new Promise((resolve, reject) => {
    const h = crypto.createHash("sha256");
    const s = fs.createReadStream(filePath);
    s.on("data", (c) => h.update(c));
    s.on("error", reject);
    s.on("end", () => resolve(h.digest("hex")));
  });
}

function streamToFile(readable, destPath, totalBytes) {
  return new Promise((resolve, reject) => {
    fs.mkdirSync(path.dirname(destPath), { recursive: true });
    const write = fs.createWriteStream(destPath);
    let loaded = 0;

    readable.on("data", (chunk) => {
      loaded += chunk.length;
      if (totalBytes) {
        const pct = ((loaded / totalBytes) * 100).toFixed(1);
        process.stdout.write(
          `\rDownloading ${path.basename(destPath)} ${pct}% (${fmtBytes(loaded)}/${fmtBytes(totalBytes)})`
        );
      } else {
        process.stdout.write(`\rDownloading ${path.basename(destPath)} ${fmtBytes(loaded)}`);
      }
    });

    readable.pipe(write);
    write.on("finish", () => { process.stdout.write("\n"); resolve(); });
    write.on("error", reject);
  });
}

/**
 * Normalisasi key supaya selalu pakai "/" (Windows path → S3 key).
 */
function normalizeKey(key) {
  return String(key).replace(/\\/g, "/").replace(/^\/+/, "");
}

/**
 * Buat S3 key rapi.
 * @param {string} filePath - path file lokal (dipakai untuk basename)
 * @param {{ prefix?: string, useDate?: boolean, useTimestamp?: boolean, serverId?: string, customName?: string }} o
 * @returns {string} ex: "app05/backups/2025-09-17/1694922000000-db.sql.gz"
 */
export function makeS3Key(
  filePath,
  { prefix = "backups", useDate = true, useTimestamp = false, serverId, customName } = {}
) {
  const base = customName || path.basename(filePath);
  const parts = [];
  if (serverId) parts.push(serverId);
  if (prefix) parts.push(prefix);
  if (useDate) parts.push(new Date().toISOString().slice(0, 10)); // YYYY-MM-DD
  let name = base;
  if (useTimestamp) name = `${Date.now()}-${base}`;
  const key = [...parts, name].join("/");
  return normalizeKey(key);
}

/* ======================== CORE APIS ========================== */

/**
 * Upload file ke S3 (multipart). Simpan sha256 di metadata untuk verifikasi saat download.
 * @param {string} filePath
 * @param {string} key
 * @param {{ bucket?: string, region?: string, acl?: string, metadata?: Record<string,string> }} opts
 */
export async function uploadFile(filePath, key, opts = {}) {
  if (!fs.existsSync(filePath)) throw new Error(`File tidak ditemukan: ${filePath}`);

  // Resolusi bucket/region: opts → env → fallback
  const BUCKET = opts.bucket || ENV_BUCKET;
  const REGION = opts.region || ENV_REGION;
  if (!BUCKET) throw new Error("Bucket tidak diketahui. Set .env S3_BUCKET atau kirim opts.bucket.");
  if (!REGION) throw new Error("Region tidak diketahui. Set .env AWS_REGION atau kirim opts.region.");

  const size = fs.statSync(filePath).size;
  const ct = mimeLookup(path.extname(filePath)) || "application/octet-stream";
  const Key = normalizeKey(key);

  process.stdout.write(`Hashing (sha256) ${path.basename(filePath)}...\n`);
  const sha256 = await sha256File(filePath);

  const params = {
    Bucket: BUCKET,
    Key,
    Body: fs.createReadStream(filePath),
    ContentType: ct,
    Metadata: { sha256, ...(opts.metadata || {}) },
    ...(S3_KMS_KEY_ID
      ? { ServerSideEncryption: "aws:kms", SSEKMSKeyId: S3_KMS_KEY_ID }
      : (S3_SSE ? { ServerSideEncryption: S3_SSE } : {})),
    // ...(opts.acl ? { ACL: opts.acl } : {}),
  };

  const uploader = new Upload({
    client: S3Client.name ? s3 : new S3Client({ region: REGION }),
    params,
    queueSize: 4,
    partSize: 8 * 1024 * 1024,
    leavePartsOnError: false,
  });

  uploader.on("httpUploadProgress", (p) => {
    if (p.loaded && size) {
      const pct = ((p.loaded / size) * 100).toFixed(1);
      process.stdout.write(`\rUploading ${Key} ${pct}% (${fmtBytes(p.loaded)}/${fmtBytes(size)})`);
    }
  });

  try {
    const result = await uploader.done();
    process.stdout.write("\n");
    return { ...result, sha256, Bucket: BUCKET, Key };
  } catch (err) {
    // Kredensial belum ada → beri pesan yang jelas
    if (String(err?.name || "").includes("Credential") || /Could not load credentials/i.test(err?.message || "")) {
      throw new Error(
        "AWS credentials tidak ditemukan. Isi .env (AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY) "
        + "atau set AWS_PROFILE/role EC2. Lihat juga permission bucket."
      );
    }
    throw err;
  }
}

/**
 * Head object (size, contentType, metadata, SSE).
 * @param {string} key
 * @param {{ bucket?: string, region?: string }} opts
 */
export async function headObject(key, opts = {}) {
  const BUCKET = opts.bucket || ENV_BUCKET;
  const REGION = opts.region || ENV_REGION;
  if (!BUCKET) throw new Error("Bucket tidak diketahui. Set .env S3_BUCKET atau kirim opts.bucket.");
  if (!REGION) throw new Error("Region tidak diketahui. Set .env AWS_REGION atau kirim opts.region.");

  const Key = normalizeKey(key);
  const res = await s3.send(new HeadObjectCommand({ Bucket: BUCKET, Key }));
  return {
    bucket: BUCKET,
    key: Key,
    contentLength: res.ContentLength,
    contentType: res.ContentType,
    metadata: res.Metadata || {},
    sse: res.ServerSideEncryption || null,
  };
}

/**
 * Download dari S3 ke path lokal + verifikasi sha256 (jika metadata ada).
 * @param {string} key
 * @param {string} destPath
 * @param {{ verify?: boolean, bucket?: string, region?: string }} options
 */
export async function downloadFile(key, destPath, options = {}) {
  const { verify = true } = options;
  const BUCKET = options.bucket || ENV_BUCKET;
  const REGION = options.region || ENV_REGION;
  if (!BUCKET) throw new Error("Bucket tidak diketahui. Set .env S3_BUCKET atau kirim options.bucket.");
  if (!REGION) throw new Error("Region tidak diketahui. Set .env AWS_REGION atau kirim options.region.");

  const Key = normalizeKey(key);
  const head = await headObject(Key, { bucket: BUCKET, region: REGION });

  const get = new GetObjectCommand({ Bucket: BUCKET, Key });
  const res = await s3.send(get);

  await streamToFile(res.Body, destPath, head.contentLength);

  if (verify) {
    const want = (head.metadata.sha256 || "").toLowerCase();
    if (want) {
      process.stdout.write(`Verifying sha256...\n`);
      const got = await sha256File(destPath);
      if (got !== want) {
        throw new Error(`Checksum mismatch! want=${want} got=${got}`);
      } else {
        process.stdout.write(`Checksum OK (${got})\n`);
      }
    } else {
      process.stdout.write(`(Skip verify) metadata.sha256 tidak ada di objek.\n`);
    }
  }

  return { ok: true, bucket: BUCKET, key: Key, destPath, verified: !!head.metadata.sha256 };
}