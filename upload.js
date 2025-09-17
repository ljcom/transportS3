// upload.js
import { uploadFile } from "./s3-transfer.js";

const [,, filePath, keyArg] = process.argv;
if (!filePath) {
  console.error("Usage: node upload.js <localFilePath> [s3Key]");
  process.exit(1);
}

const key = keyArg || `uploads/${Date.now()}-${filePath.split("/").pop()}`;

uploadFile(filePath, key)
  .then(({ ETag, sha256 }) => {
    console.log("Upload done");
    console.log("  Key   :", key);
    console.log("  ETag  :", ETag);
    console.log("  SHA256:", sha256);
  })
  .catch((err) => {
    console.error("Upload error:", err?.message || err);
    process.exit(1);
  });