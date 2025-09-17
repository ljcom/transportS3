// s3-downstream.js
import dotenv from "dotenv";
dotenv.config();

import fs from "node:fs";
import fsp from "node:fs/promises";
import path from "node:path";
import crypto from "node:crypto";
import {
  S3Client,
  ListObjectsV2Command,
  GetObjectCommand,
  HeadObjectCommand,
  DeleteObjectCommand,
} from "@aws-sdk/client-s3";

/* ============ ENV ============ */
const AWS_REGION  = (process.env.AWS_REGION || "").trim();
const S3_BUCKET   = (process.env.S3_BUCKET || "").trim();
const TARGET_DIR  = (process.env.TARGET_DIR || "").trim();
const KEY_PREFIX  = (process.env.KEY_PREFIX || "").trim();  // optional
const CONCURRENCY = Math.max(1, parseInt(process.env.CONCURRENCY || "2", 10));

if (!AWS_REGION) throw new Error("ENV AWS_REGION belum di-set.");
if (!S3_BUCKET)  throw new Error("ENV S3_BUCKET belum di-set.");
if (!TARGET_DIR) throw new Error("ENV TARGET_DIR belum di-set.");

const s3 = new S3Client({ region: AWS_REGION });

/* ============ CMDLINE MODE ============ */
const mode = (process.argv[2] || "copy").toLowerCase();
if (!["copy","move"].includes(mode)) {
  console.error("Usage: node s3-downstream.js <copy|move> [prefixOverride]");
  process.exit(1);
}
const prefixOverride = (process.argv[3] || "").trim();
const effectivePrefix = prefixOverride !== "" ? prefixOverride : KEY_PREFIX;
if (effectivePrefix) console.log("Prefix filter:", effectivePrefix);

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
function localPathFromKey(key) {
  // simpan struktur key utuh di bawah TARGET_DIR,
  // tetapi kalau KEY_PREFIX/prefixOverride di-set, strip dari depan agar bersih
  let rel = key;
  if (effectivePrefix && rel.startsWith(effectivePrefix)) {
    rel = rel.slice(effectivePrefix.length);
    if (rel.startsWith("/")) rel = rel.slice(1);
  }
  // amankan path traversal
  rel = rel.replace(/^[\\/]+/, "").replace(/\.\.(\/|\\)/g, "");
  return path.join(TARGET_DIR, rel.split("/").join(path.sep));
}
async function ensureDirFor(filePath) {
  await fsp.mkdir(path.dirname(filePath), { recursive: true });
}
async function streamToFile(readable, destPath, totalBytes) {
  await ensureDirFor(destPath);
  return new Promise((resolve, reject) => {
    const w = fs.createWriteStream(destPath);
    let loaded = 0, lastPct = -1;
    readable.on("data", (chunk) => {
      loaded += chunk.length;
      if (totalBytes) {
        const pct = Math.floor((loaded / totalBytes) * 100);
        if (pct !== lastPct) {
          lastPct = pct;
          process.stdout.write(`\rDownloading ${path.basename(destPath)} ${pct}% (${fmtBytes(loaded)}/${fmtBytes(totalBytes)})`);
        }
      } else {
        process.stdout.write(`\rDownloading ${path.basename(destPath)} ${fmtBytes(loaded)}`);
      }
    });
    readable.pipe(w);
    w.on("finish", () => { process.stdout.write("\n"); resolve(); });
    w.on("error", reject);
  });
}

/* ============ CORE ============ */
async function listAllKeys(bucket, prefix) {
  const keys = [];
  let ContinuationToken = undefined;
  do {
    const res = await s3.send(new ListObjectsV2Command({
      Bucket: bucket,
      Prefix: prefix || undefined,
      ContinuationToken,
      MaxKeys: 1000,
    }));
    const arr = res.Contents || [];
    for (const o of arr) if (o.Key && !o.Key.endsWith("/")) keys.push({ Key: o.Key, Size: o.Size || 0 });
    ContinuationToken = res.IsTruncated ? res.NextContinuationToken : undefined;
  } while (ContinuationToken);
  return keys;
}

async function downloadOne(obj) {
  const key = obj.Key;
  const dest = localPathFromKey(key);

  // head untuk metadata + size
  const head = await s3.send(new HeadObjectCommand({ Bucket: S3_BUCKET, Key: key }));
  const want = (head.Metadata?.sha256 || "").toLowerCase();
  const size = head.ContentLength;

  const get = await s3.send(new GetObjectCommand({ Bucket: S3_BUCKET, Key: key }));
  await streamToFile(get.Body, dest, size);

  if (want) {
    process.stdout.write("Verifying sha256...\n");
    const got = await sha256File(dest);
    if (got !== want) throw new Error(`Checksum mismatch for ${key}! want=${want} got=${got}`);
    process.stdout.write(`Checksum OK (${got})\n`);
  } else {
    process.stdout.write("(No sha256 metadata on object; skip verify)\n");
  }

  if (mode === "move") {
    await s3.send(new DeleteObjectCommand({ Bucket: S3_BUCKET, Key: key }));
    console.log(`Deleted from S3: s3://${S3_BUCKET}/${key}`);
  }

  return { key, dest, size };
}

/* ============ SIMPLE POOL ============ */
async function runConcurrent(items, limit, worker) {
  let i = 0, active = 0, ok = 0, fail = 0, totalBytes = 0;
  return new Promise((resolve) => {
    const next = () => {
      if (i >= items.length && active === 0) return resolve({ ok, fail, totalBytes });
      while (active < limit && i < items.length) {
        const item = items[i++];
        active++;
        worker(item)
          .then((r) => { ok++; totalBytes += r.size || 0; })
          .catch((e) => { fail++; console.error(`\nFailed: ${item.Key}\n  -> ${e?.message || e}`); })
          .finally(() => { active--; next(); });
      }
    };
    next();
  });
}

/* ============ MAIN ============ */
(async function main() {
  console.log(`Listing from s3://${S3_BUCKET}${effectivePrefix ? "/" + effectivePrefix : ""} (region: ${AWS_REGION})`);
  console.log(`Target dir: ${TARGET_DIR}`);
  const objects = await listAllKeys(S3_BUCKET, effectivePrefix);
  if (objects.length === 0) {
    console.log("Tidak ada objek yang cocok.");
    return;
  }
  console.log(`Ditemukan ${objects.length} objek. Mulai download (${mode.toUpperCase()})...`);

  const t0 = Date.now();
  const { ok, fail, totalBytes } = await runConcurrent(objects, CONCURRENCY, downloadOne);
  const dt = (Date.now() - t0) / 1000;

  console.log("------------------------------------------------------");
  console.log(`Mode: ${mode.toUpperCase()}`);
  console.log(`Selesai. OK: ${ok}, Gagal: ${fail}, Total: ${objects.length}`);
  console.log(`Total size: ${fmtBytes(totalBytes)}; Waktu: ${dt.toFixed(1)} dtk; Concurrency: ${CONCURRENCY}`);
})().catch((err) => {
  if (/Could not load credentials|Credential/i.test(err?.message || "")) {
    console.error(
      "ERROR kredensial AWS. Pastikan salah satu:\n" +
      "- .env berisi AWS_ACCESS_KEY_ID & AWS_SECRET_ACCESS_KEY\n" +
      "- atau gunakan AWS_PROFILE & shared credentials\n" +
      "- atau jalankan di EC2/ECS dengan IAM Role yang benar"
    );
  }
  console.error("Fatal:", err?.message || err);
  process.exit(1);
});