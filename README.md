# dclone

Copies objects from one S3-compatible storage to another. Useful for migrating data between providers (e.g. self-hosted MinIO → Yandex Cloud S3, AWS S3 → Backblaze, etc.).

Input is a list of chunk files — one S3 key per line — typically produced from S3 Inventory.

## Quick start

**1. Configure AWS profiles** in `~/.aws/config`:

```ini
[profile source]
aws_access_key_id     = <key>
aws_secret_access_key = <secret>
region                = us-east-1
endpoint_url          = https://s3.your-source-provider.com

[profile destination]
aws_access_key_id     = <key>
aws_secret_access_key = <secret>
region                = ru-central1
endpoint_url          = https://storage.yandexcloud.net
```

**2. Prepare chunk files** — each file contains S3 keys to copy, one per line:

```
chunks/
└── mybucket/
    ├── chunk_0000.txt
    ├── chunk_0001.txt
    └── chunk_0002.txt
```

**3. Run:**

```bash
./dclone backup \
  --src-profile source \
  --dst-profile destination \
  --src-bucket  mybucket \
  --dst-bucket  mybucket-backup \
  --chunks-dir  ./chunks \
  --workers     32
```

Objects are copied to `<dst-bucket>/<src-bucket>/<original-key>`. All metadata (`ContentType`, `ContentEncoding`, custom `x-amz-meta-*` headers) is preserved.

## Resume & checkpoints

After each chunk is processed, marker files are created:

| File                    | Meaning                                      |
|-------------------------|----------------------------------------------|
| `chunk_XXXX.txt.done`   | Chunk fully processed — skipped on next run  |
| `chunk_XXXX.txt.errors` | Some keys failed after all retries           |

Retry failed keys:

```bash
cp chunks/mybucket/chunk_0003.txt.errors chunks/mybucket/chunk_retry.txt
./dclone backup --src-bucket mybucket ...
```

Force reprocess a chunk:

```bash
rm chunks/mybucket/chunk_0003.txt.done
```

## Scale across multiple VMs

Split work by chunk range:

| VM  | Flags                             |
|-----|-----------------------------------|
| VM1 | `--chunk-from 0   --chunk-to 99`  |
| VM2 | `--chunk-from 100 --chunk-to 199` |
| VM3 | `--chunk-from 200`                |

## All flags

| Flag                 | Default      | Description                                      |
|----------------------|--------------|--------------------------------------------------|
| `--src-profile`      | **required** | AWS config profile for source S3                 |
| `--dst-profile`      | **required** | AWS config profile for destination S3            |
| `--src-bucket`       | **required** | Source bucket name                               |
| `--dst-bucket`       | **required** | Destination bucket name                          |
| `--chunks-dir`       | `./chunks`   | Root directory containing chunk files            |
| `--chunk-from`       | `0`          | First chunk index (inclusive)                    |
| `--chunk-to`         | `-1` (all)   | Last chunk index (inclusive)                     |
| `--workers`          | `32`         | Concurrent copy goroutines                       |
| `--part-size`        | `64`         | Multipart part size in MiB                       |
| `--part-concurrency` | `4`          | Concurrent parts per multipart upload            |
| `--max-retries`      | `7`          | Max retries per object (backoff: 1s→30s)         |

## Build

```bash
make build        # ./dclone (current platform)
make build-linux  # ./dist/dclone-linux-amd64
make test
```
