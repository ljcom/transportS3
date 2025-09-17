# S3 Folder Sync (Upstream & Downstream)

Script Node.js untuk **transfer folder** antara server lokal dan **Amazon S3**.  
Mendukung dua arah:

- **Upstream**: Upload isi folder lokal → S3 (copy atau move).  
- **Downstream**: Download isi S3 → folder lokal (copy atau move).  

Struktur path lokal akan dipertahankan di S3 (contoh drive `E:\` jadi prefix `e/` di S3).

---

## 1. Prasyarat

- Node.js 18+
- AWS account dengan akses ke S3
- Bucket S3 sudah dibuat, contoh: `transfer-backup-app05-001`

---

## 2. Setup AWS

### 2.1 Buat IAM Policy (akses khusus bucket)
Buat policy custom misalnya `S3BackupBucketRW-transfer-backup-app05-001`:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "BucketLevelList",
      "Effect": "Allow",
      "Action": [
        "s3:ListBucket",
        "s3:ListBucketMultipartUploads"
      ],
      "Resource": "arn:aws:s3:::transfer-backup-app05-001"
    },
    {
      "Sid": "ObjectLevelRW",
      "Effect": "Allow",
      "Action": [
        "s3:PutObject",
        "s3:GetObject",
        "s3:DeleteObject",
        "s3:AbortMultipartUpload",
        "s3:ListMultipartUploadParts"
      ],
      "Resource": "arn:aws:s3:::transfer-backup-app05-001/*"
    }
  ]
}
```

### 2.2 Buat IAM Group
	•	Nama: S3BackupGroup
	•	Attach policy di atas.

### 2.3 Buat IAM User
	•	Pilih Programmatic access.
	•	Masukkan user ke S3BackupGroup.
	•	Catat Access key ID dan Secret access key.

⸻

## 3. Setup Project

### 3.1 Clone / simpan script

File utama:
	•	sync-folder-to-s3.js → untuk upstream (local → S3)
	•	s3-downstream.js → untuk downstream (S3 → local)

### 3.2 Install dependensi

npm init -y
npm i @aws-sdk/client-s3 @aws-sdk/lib-storage dotenv mime-types

### 3.3 Buat .env

Contoh .env untuk upstream:
```
AWS_ACCESS_KEY_ID=AKIA...
AWS_SECRET_ACCESS_KEY=xxxxxxxx
AWS_REGION=ap-southeast-1
S3_BUCKET=transfer-backup

# UPSTREAM
SOURCE_DIR=E:\sqldata\m
KEY_PREFIX=backups   # kosongkan jika ke root bucket

# DOWNSTREAM
TARGET_DIR=E:\restore_target
# KEY_PREFIX=backups  # isi kalau hanya mau subset
```

⸻

## 4. Cara Pakai

### 4.1 Upstream (local → S3)

Upload seluruh isi folder SOURCE_DIR ke bucket.
	•	copy: hanya copy ke S3.
	•	move: upload ke S3 lalu hapus file lokal.

```
# copy (default)
node sync-folder-to-s3.js copy

# move
node sync-folder-to-s3.js move
```

Contoh hasil:
	•	File lokal: E:\sqldata\m\foo.bak
	•	Key S3: backups/e/sqldata/m/foo.bak (prefix backups + path absolut lokal)


### 4.2 Downstream (S3 → local)

Download semua objek dari bucket ke folder TARGET_DIR.
	•	copy: hanya copy dari S3.
	•	move: download lalu hapus objek dari S3.

```
# copy
node s3-downstream.js copy

# move
node s3-downstream.js move

# hanya prefix tertentu
node s3-downstream.js copy backups/e/sqldata/m
```

Contoh hasil:
	•	Key S3: backups/e/sqldata/m/foo.bak
	•	File lokal: E:\restore_target\e\sqldata\m\foo.bak

⸻

## 5. Catatan
	•	Jika KEY_PREFIX kosong → artinya di root bucket (upstream: upload langsung ke root, downstream: ambil semua objek).
	•	Semua file di-upload dengan metadata sha256 untuk verifikasi integritas saat download.
	•	Gunakan mode move dengan hati-hati, karena akan menghapus file sumber setelah sukses transfer.
	•	Untuk keamanan lebih baik, gunakan IAM User khusus atau IAM Role dengan policy terbatas ke bucket ini saja, bukan AmazonS3FullAccess.

⸻

## 6. Troubleshooting
	•	Error: Could not load credentials
→ Pastikan .env punya AWS_ACCESS_KEY_ID & AWS_SECRET_ACCESS_KEY, atau gunakan AWS_PROFILE.
	•	Error region mismatch
→ Pastikan AWS_REGION sama dengan region bucket (aws s3api get-bucket-location --bucket <bucket>).
	•	Upload lambat
→ Atur CONCURRENCY di .env (misalnya CONCURRENCY=5).

