// sync-folder-to-s3.js
import dotenv from "dotenv";
dotenv.config();

import fs from "node:fs";
import fsp from "node:fs/promises";
import path from "node:path";
import crypto from "node:crypto";
import { lookup as mimeLookup } from "mime-types";
import { S3Client } from "@aws-sdk/client-s3";
import { Upload } from "@aws-sdk/lib-storage";

/* ============ ENV ============ */
const AWS_REGION = (process.env.AWS_REGION || "").trim();
const S3_BUCKET  = (process.env.S3_BUCKET || "").trim();
const SOURCE_DIR = (process.env.SOURCE_DIR || "").trim(); // folder sumber (wajib)
const KEY_PREFIX = (process.env.KEY_PREFIX || "").trim(); // opsional
const S3_SSE     = (process.env.S3_SSE || "").trim();     // "AES256" | ""
const S3_KMS_KEY_ID = (process.env.S3_KMS_KEY_ID || "").trim();
const CONCURRENCY = Math.max(1, parseInt(process.env.CONCURRENCY || "2", 10));

if (!AWS_REGION) throw new Error("ENV AWS_REGION belum di-set.");
if (!S3_BUCKET)  throw new Error("ENV S3_BUCKET belum di-set.");
if (!SOURCE_DIR) throw new Error("ENV SOURCE_DIR belum di-set.");

const clientCache = new Map();
function getS3(region) {
  if (!clientCache.has(region)) clientCache.set(region, new S3Client({ region }));
  return clientCache.get(region);
}

/* ============ CMDLINE MODE ============ */
const mode = (process.argv[2] || "copy").toLowerCase(); // default copy
if (!["copy","move"].includes(mode)) {
  console.error("Usage: node sync-folder-to-s3.js <copy|move>");
  process.exit(1);
}
console.log(`Mode: ${mode.toUpperCase()}`);

/* ============ HELPERS ============ */

function fmtBytes(n) {
  const u = ["B","KB","MB","GB","TB"]; let i = 0;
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

async function walk(dir) {
  const out = [];
  const stack = [path.resolve(dir)];
  while (stack.length) {
    const cur = stack.pop();
    const entries = await fsp.readdir(cur, { withFileTypes: true });
    for (const e of entries) {
      const p = path.join(cur, e.name);
      if (e.isDirectory()) stack.push(p);
      else if (e.isFile()) out.push(p);
    }
  }
  return out;
}

function makeKeyFromAbsolute(absFilePath) {
  const full = path.resolve(absFilePath);
  let drive = "";
  const root = path.parse(full).root;
  if (root && /^[A-Za-z]:\\?$/.test(root)) drive = root[0].toLowerCase();
  let rel = full.slice(root.length);
  rel = rel.replace(/\\/g, "/");
  const prefix = KEY_PREFIX ? KEY_PREFIX.replace(/\\/g, "/").replace(/^\/+|\/+$/g, "") : "";
  const parts = [];
  if (prefix) parts.push(prefix);
  if (drive)  parts.push(drive);
  if (rel)    parts.push(rel);
  return parts.join("/").replace(/\/{2,}/g, "/").replace(/^\/+/, "");
}

async function uploadOne(absFilePath) {
  const s3 = getS3(AWS_REGION);
  const size = (await fsp.stat(absFilePath)).size;
  const contentType = mimeLookup(path.extname(absFilePath)) || "application/octet-stream";
  const Key = makeKeyFromAbsolute(absFilePath);
  const Bucket = S3_BUCKET;

  process.stdout.write(`Hashing (sha256) ${path.basename(absFilePath)}...\n`);
  const sha256 = await sha256File(absFilePath);

  const params = {
    Bucket,
    Key,
    Body: fs.createReadStream(absFilePath),
    ContentType: contentType,
    Metadata: { sha256 },
    ...(S3_KMS_KEY_ID
      ? { ServerSideEncryption: "aws:kms", SSEKMSKeyId: S3_KMS_KEY_ID }
      : (S3_SSE ? { ServerSideEncryption: S3_SSE } : {})),
  };

  const uploader = new Upload({
    client: s3,
    params,
    queueSize: 4,
    partSize: 8 * 1024 * 1024,
    leavePartsOnError: false,
  });

  let lastPct = -1;
  uploader.on("httpUploadProgress", (p) => {
    if (p.loaded && size) {
      const pct = Math.floor((p.loaded / size) * 100);
      if (pct !== lastPct) {
        lastPct = pct;
        process.stdout.write(`\rUploading ${Key} ${pct}% (${fmtBytes(p.loaded)}/${fmtBytes(size)})`);
      }
    }
  });

  await uploader.done();
  process.stdout.write("\n");

  if (mode === "move") {
    await fsp.unlink(absFilePath);
    console.log(`Deleted local: ${absFilePath}`);
  }

  return { Bucket, Key, size, sha256 };
}

/* ============ SIMPLE POOL ============ */
async function runConcurrent(items, limit, worker) {
  let i = 0, active = 0, ok = 0, fail = 0;
  return new Promise((resolve) => {
    const next = () => {
      if (i >= items.length && active === 0) return resolve({ ok, fail });
      while (active < limit && i < items.length) {
        const item = items[i++];
        active++;
        worker(item).then(() => { ok++; })
        .catch((e) => { fail++; console.error(`\nFailed: ${item}\n  -> ${e?.message || e}`); })
        .finally(() => { active--; next(); });
      }
    };
    next();
  });
}

/* ============ MAIN ============ */
(async function main() {
  console.log(`Scanning: ${SOURCE_DIR}`);
  const files = await walk(SOURCE_DIR);
  if (files.length === 0) {
    console.log("Tidak ada file untuk di-upload.");
    return;
  }
  console.log(`Ditemukan ${files.length} file. Upload ke s3://${S3_BUCKET} (region: ${AWS_REGION})`);
  if (KEY_PREFIX) console.log(`Key prefix: ${KEY_PREFIX}`);

  let totalBytes = 0;
  for (const f of files) totalBytes += (await fsp.stat(f)).size;

  const t0 = Date.now();
  const { ok, fail } = await runConcurrent(files, CONCURRENCY, uploadOne);
  const dt = (Date.now() - t0) / 1000;

  console.log("------------------------------------------------------");
  console.log(`Mode: ${mode.toUpperCase()}`);
  console.log(`Selesai. OK: ${ok}, Gagal: ${fail}, Total: ${files.length}`);
  console.log(`Total size: ${fmtBytes(totalBytes)}; Waktu: ${dt.toFixed(1)} dtk; Concurrency: ${CONCURRENCY}`);
})().catch((err) => {
  console.error("Fatal:", err?.message || err);
  process.exit(1);
});