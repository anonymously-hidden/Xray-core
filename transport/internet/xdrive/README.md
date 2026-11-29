# XDrive

XDrive carries an ordered byte stream in each direction. Google Drive peers must
use matching `XDRVRAW1` builds and share a private folder. Local, URL-template,
and S3 backends use a write-ahead log.

## Google Drive sessions

The client creates **one announcement**. Its description is `XDRVRAW1/<depth>`;
its media body is the first application write (up to 64 KiB). If no write arrives
within 250 ms, the client announces with an empty body. The listener reads the
announced revision, clears the body, and marks the announcement accepted.

**Only the server creates data files or deletes files.** Each direction has at
most four reusable files, named by session, direction, and slot. After admission
the server prepares empty slots in both directions so the first reply on a slot
can update an existing file. Folder-scoped listings supply slot IDs, publication
metadata, and receipts; the server checks slot IDs against the ones it created.

| Drive setting | Default | Meaning |
|---|---:|---|
| `concurrency` | 4 | Slots per direction. The client announces a depth between 2 and 4. |
| `flushIntervalMs` | 100 ms | Local flush interval, bounded to 25–1,000 ms. Short writes do not wait for a full file. |
| `segmentBytes` | 2 MiB | Maximum payload per publication, up to 2 MiB. |

## Data, recovery, and close

* **Media is exactly the application payload.** Sequence numbers and read receipts
  live in Drive descriptions. There is no XDrive frame header, checksum, heartbeat
  payload, or FIN record.
* On an active connection the reader can fetch the first 64 KiB of the next
  publication directly from a known slot, regardless of the previous file's size.
  It checks the sequence in the HTTP `Content-Type`, the total size, and the bytes
  returned. It delivers a validated prefix in order, before waiting for a listing.
  If more bytes remain, it matches the slot ID, sequence, media type, and size in
  Drive metadata and reads the remaining bytes from that revision, starting at the
  end of the prefix. A stale sequence or an incomplete prefix delivers no bytes.
* A scoped listing supplies the file ID, size, and `headRevisionId` for the general read path. The reader
  downloads that exact revision with `revisions.get?alt=media`. Successors can be
  fetched concurrently, but bytes are delivered in sequence. If a read stalls
  for five seconds at the head, it can resume on another connection. Large
  remaining spans use two byte ranges. A full `200` response to a range request
  is accepted by skipping the already delivered prefix of the **same revision**.
* After ordered receipt, one multipart `PATCH` sets `read:<sequence>` and replaces
  the media with zero bytes. The sender must see that exact receipt and finish its
  own publication before reusing the slot. A lost create reply is resolved by
  scoped name lookup; an ambiguous mutation is confirmed rather than replayed.
* A closing client flushes its writes, waits for their receipts, then marks the
  announcement closed. If the server initiates close, an announcement property
  asks the client to drain. **The server deletes the data files, then the
  announcement last.** The client checks a missing announcement by ID before
  reporting EOF. The listener also sweeps abandoned sessions by scope.

## Request budget

Each process spaces Drive request starts at least **125 ms apart from startup**,
including setup, discovery, media, OAuth refresh, retries, and cleanup. Deletes
reserve at least 200 ms before the next start. In-flight calls can overlap. A
throttled profile honors `Retry-After` and slows further. Drive's
[per-method quotas](https://developers.google.com/workspace/drive/api/guides/quotas)
and traffic from other programs also affect the account. Idle peers back off
directory polling instead of publishing empty data.

## Drive source budget (physical lines, including comments and blanks)

The current count is **2,090** after repository formatting. The inventory counts
the three implementation files in full plus their integration code. Ranges are
inclusive and relative to `transport/internet/xdrive` unless marked `infra/`.

| Source | Inclusive lines counted | Count |
|---|---|---:|
| `drive.go` | whole file | 661 |
| `client.go` | whole file | 409 |
| `conn.go` | 8, 30, 58–64, 125–153, 155–164 | 48 |
| `xdrive.go` | 4, 9–10, 12, 112–145, 154–158, 164–167, 187–188, 220–280, 282–312, 314–332, 334–375 | 202 |
| `params.go` | 71–81 | 11 |
| `storage.go` | 10, 20–25, 29–34, 45–78 | 47 |
| `storage_lease.go` | whole file | 58 |
| `infra/conf/transport_method.go` | 1020–1027, 1037, 1045–1050 | 15 |
| `infra/conf/transport_internet.go` | 266–275 | 10 |
| `raw.go` | whole file | 629 |
| **Total** | | **2090** |
