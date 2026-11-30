# XDrive

XDrive carries an ordered byte stream in each direction. Google Drive peers
must share a private folder and use matching `XDRVRAW3W` builds. Upgrade both
peers together when moving from `.120`. Local, URL-template and S3 backends
use a write-ahead log.

## Google Drive sessions

The client's first application write starts creation of **100 reusable files
per direction**. Uplink slot zero carries the first 100 ms of application
data, up to 512 KiB. While those bytes accumulate, the client starts creating
the other 199 files with 100–1,000 bytes of random padding and a `read:` tag
for the preceding lap. Closing an unused client connection creates no files.

The server lists on a 100 ms clock for a tagged uplink slot zero. The same
discovery response supplies the visible file IDs in both initial ten-slot
windows. The server can read slot zero and write to known downlink slots
without waiting for a session listing or the rest of the bank. Each client
create supplies its own file ID; later scoped listings fill in missing server
IDs. There is no announcement, readiness timer or heartbeat.

## Publications, delivery and receipts

| Description | Media | Meaning |
|---|---|---|
| `data:N` | Exact application bytes | Publication `N`, in slot `N mod 100`. |
| `read:N` | Fresh random padding | This generation has been consumed; never deliver the padding. |

The sender collects writes on a fixed 100 ms clock. A tick with data and a
free slot starts a multipart write that sets description, MIME type and media
together. An idle tick publishes nothing. For example, 580 bytes at sequence
101 use `application/x-xdrive-data-101-580`. The body has no XDrive header,
CRC or FIN; the description contains no payload.

Both peers continuously GET the ten current inbound slots by ID. Each slot
has one GET in flight at most. A stale MIME tag goes straight back through
request admission; it does not wait for the body, a timer or another LIST.
A completed slot stops issuing GETs even if an earlier slot is missing. As
each contiguous publication reaches the ordered output, its place in the
window goes immediately to the next sequence. For example, consuming slots
0–4 moves the window from 0–9 to 5–14 without waiting for slots 5–9 or ACKs.

The reader checks the expected generation and size, HTTP status, framing and
encoding. The ordered head can deliver a prefix of a response with a matching
`Content-Length` as it arrives. An interrupted GET retries by ID and verifies
the already delivered bytes before emitting its suffix. A changed prefix or
conflicting size fails the connection. A response without `Content-Length`
must end at the tagged size before delivery. Later slots remain buffered until
their turn. The window and the 2 MiB publication limit bound read-ahead.

Only after complete, ordered consumption does the receiver replace the media
with padding and the exact `read:N` tag. Receipt writes can finish out of order.
The sender observes receipts by LIST; a later receipt proves ordered progress
but cannot free an earlier slot. Reuse requires that slot's exact receipt and
completion of its upload. The segment limit starts at 512 KiB, grows in 128 KiB
steps up to 2 MiB with receipts within a second, and halves down to 512 KiB
with receipts over two seconds. Four or more publications beyond the highest
observed receipt also limit the next flush to 512 KiB.

On graceful close the peers drain writes, wait for receipts and setup, and set
their own close properties on uplink slot zero. Only the server deletes files.
For an idle active session it requires a complete scoped listing of all 200
slots, with every modification at least 60 seconds old by Drive's clock. It
confirms its close marker, deletes the exact observed IDs and removes the
anchor last. The listener also sweeps abandoned sessions on a TTL-based clock.

## Request budget

Discovery and session listings run on a 100 ms clock; missed ticks do not queue
extra listings. `concurrency`, `flushIntervalMs`, `pollIntervalMs`,
`maxPollIntervalMs` and `segmentBytes` do not override the Drive clocks or
window. `sessionTtlSeconds` applies to admission and abandoned-session sweeps.

Request starts share process-wide spacing of at least one-sixth of a tick
(about 16.7 ms). The ten slot workers, uploads, receipts, setup and listings
can overlap. The ordered head has reserved media capacity. Drive throttling
honors `Retry-After` and slows admission. The window continues reading while
idle, so account traffic also depends on GET duration, active sessions and
Drive's [per-method quotas](https://developers.google.com/workspace/drive/api/guides/quotas).

## Reading the timing logs

Set `log.loglevel` to `debug` on both peers and filter for `xdrive timing`.
Match `slot=` and the sequence in `pub=`; physical slot names repeat every
100 publications. `at=` is UTC. Durations use a local monotonic clock; cross-peer
timestamp comparisons require aligned clocks.

| Stage | Interpretation |
|---|---|
| `send_wait`, `scheduled` | `ready_wait`, bytes, segment limit and pending/unread counts. A long wait also identifies a full ring, missing slot or quota cooldown. |
| `http`, `upload_done` | `admit` covers permits, pacing and OAuth; `headers` covers dispatch through response headers; `consume` includes response processing and body transfer. Look for `op=window_get pub=seq:N` (fields may appear in either order). `upload_done` includes any confirmation after an ambiguous write. |
| `discovered`, `listed`, `window_wait_id` | Initial server discovery, a revision visible in a session LIST, or a worker waiting to learn its slot's identity. A known-ID GET does not require a `listed` event. |
| `window_stale`, `window_verified`, `window_head_gap` | First stale response for a sequence, completed and length-checked media, or a verified successor waiting on the ordered head. |
| `first_output` | First bytes passed to the ordered connection output. For a streamed head this can precede `window_verified`; a buffered successor can finish its GET before output. |
| `receipt_start`, `receipt_done`, `receipt_seen` | Ordered consumption allowed the ACK, its write returned, or the sender observed the exact tag in a listing. |

Failed admissions use `admit_failed`. Successful setup and session-list HTTP
attempts are logged individually only when they take at least a second. Timing
events contain sizes and metadata, not application bytes, credentials or file IDs.

## Drive source budget (physical lines, including comments and blanks)

The formatted inventory counts **2,422** physical lines. Ranges are inclusive
and relative to `transport/internet/xdrive` unless marked `infra/`.

| Source | Inclusive lines counted | Count |
|---|---|---:|
| `drive.go` | whole file | 720 |
| `client.go` | whole file | 411 |
| `conn.go` | 8, 30, 58–64, 125–153, 155–164 | 48 |
| `xdrive.go` | 4, 9, 12, 112–145, 154–158, 164–167, 186–188, 197–222, 224–276, 278–292, 294–327, 329–347, 349–390 | 238 |
| `params.go` |  | 0 |
| `storage.go` | 10, 20–25, 29–34, 45–78 | 47 |
| `storage_lease.go` | whole file | 58 |
| `infra/conf/transport_method.go` | 1020–1027, 1037, 1045–1050 | 15 |
| `infra/conf/transport_internet.go` | 266–275 | 10 |
| `raw.go` | whole file | 594 |
| `raw_window_read.go` | whole file | 281 |
| **Total** | | **2422** |
