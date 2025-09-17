// download.js
import { downloadFile } from "./s3-transfer.js";
import path from "node:path";
import fs from "node:fs";

const [,, key, destArg] = process.argv;
if (!key) {
  console.error("Usage: node download.js <s3Key> [destPath]");
  process.exit(1);
}

const destPath = destArg || path.join("downloads", key.replaceAll("/", path.sep));
fs.mkdirSync(path.dirname(destPath), { recursive: true });

downloadFile(key, destPath, { verify: true })
  .then(({ destPath }) => console.log("Download done:", destPath))
  .catch((err) => {
    console.error("Download error:", err?.message || err);
    process.exit(1);
  });