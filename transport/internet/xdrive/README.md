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
discovery response supplies the visible file IDs in both initial three-slot
windows. The server can read slot zero and write to known downlink slots
without waiting for a session listing or the rest of the bank. Each client
create supplies its own file ID. If the first discovery missed a slot, later
discovery replies can fill either initial window even after uplink zero has
been acknowledged. Session listings also supply IDs, including those beyond
the first three. There is no announcement, readiness timer or heartbeat.

## Publications, delivery and receipts

| Description | Media | Meaning |
|---|---|---|
| `data:N` | Exact application bytes | Publication `N`, in slot `N mod 100`. |
| `read:N` | Fresh random padding | This generation has been consumed; never deliver the padding. |

The client starts its 100 ms clock on first write; the server starts its clock
at session acceptance, so its first reply uses the next tick. A tick with data
and a free slot starts a multipart write that sets description, MIME type and
media together. If the slot ID is missing, bytes collected by that tick are
eligible as soon as the ID arrives; later bytes belong to a later tick. An
idle tick publishes nothing. For example, 580 bytes at sequence
101 use `application/x-xdrive-data-101-580`. The body has no XDrive header,
CRC or FIN; the description contains no payload.

Both peers continuously GET the three current inbound slots by ID. With all
three IDs known, the head can start immediately and the following files become
eligible at 150 ms intervals. A new tail also waits 150 ms after it joins the
window and its known predecessor becomes eligible. Promotion ends this wait;
a missing predecessor ID does not block an identified successor. Each slot
has one GET in flight at most. A stale MIME tag goes straight back through
request admission; it does not wait for the body, a timer or another LIST.
A completed slot stops issuing GETs even if an earlier slot is missing. As
each contiguous publication reaches the ordered output, its place in the
window goes immediately to the next sequence. For example, consuming slots
0 and 1 moves the window from 0–2 to 2–4 without waiting for slot 2 or ACKs.

The reader checks the expected generation and size, HTTP status, framing and
encoding. A framed prefix stays buffered until its slot reaches the ordered
head. Promotion delivers any available prefix immediately, even if the GET is
still waiting for more bytes. An interrupted GET retries by ID and verifies
the buffered prefix before extending it. A changed prefix or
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
anchor last. An interrupted close does not authorize deletion. The listener
sweeps abandoned sessions on a TTL-based clock, checks each observed slot's
identity and age, and marks the anchor before deleting. An incomplete listing
of a setup-complete bank cannot start deletion without a prior server-close
marker. This lets a later sweep finish a partial deletion, anchor last.

## Request budget

Discovery and session listings run on a 100 ms clock; missed ticks do not queue
extra listings. `concurrency`, `flushIntervalMs`, `pollIntervalMs`,
`maxPollIntervalMs` and `segmentBytes` do not override the Drive clocks or
window. `sessionTtlSeconds` applies to admission and abandoned-session sweeps.

Healthy requests start as soon as capacity and an OAuth token are available.
Window GETs and publications use separate permits on the same media connections;
the ordered head retains reserved capacity. Drive quota responses pause requests
for that profile, honor `Retry-After` and space starts during recovery. While
starts are paced, the ordered head, lookahead reads, metadata reads (including
LIST), publications, and metadata writes (including ACKs) each queue one turn
at the shared gate. A slow response holds its HTTP permit but releases its turn
at dispatch, so a backlog of writes cannot take all the upcoming starts. A failed
dial can retry a write; a lost write response still requires confirmation.
The window continues reading while idle, so account traffic also depends on
GET duration, active sessions and
Drive's [per-method quotas](https://developers.google.com/workspace/drive/api/guides/quotas).

## Reading the timing logs

Set `log.loglevel` to `debug` on both peers and filter for `xdrive timing`.
Match `slot=` and the sequence in `pub=`; physical slot names repeat every
100 publications. `at=` is UTC. Durations use a local monotonic clock; cross-peer
timestamp comparisons require aligned clocks.

| Stage | Interpretation |
|---|---|
| `send_wait`, `scheduled` | `send_wait` identifies a held prior lap. `scheduled` reports the sealed bytes, segment limit and pending/unread counts; a missing ID or quota cooldown can hold the subsequent HTTP write. |
| `http`, `upload_done` | `admit` covers permits, pacing and OAuth; `headers` covers dispatch through response headers; `consume` includes response processing and body transfer. Look for `op=window_get pub=seq:N` (fields may appear in either order). `upload_done` includes any confirmation after an ambiguous write. |
| `discovered`, `listed`, `window_wait_id` | Initial server discovery, a revision visible in a session LIST, or a worker waiting to learn its slot's identity. A known-ID GET does not require a `listed` event. |
| `window_stale`, `window_verified`, `window_head_gap` | First stale response for a sequence, completed and length-checked media, or a verified successor waiting on the ordered head. |
| `first_output` | First bytes passed to the ordered connection output. For a streamed head this can precede `window_verified`; a buffered successor can finish its GET before output. |
| `receipt_start`, `receipt_done`, `receipt_seen` | Ordered consumption allowed the ACK, its write returned, or the sender observed the exact tag in a listing. |

Failed admissions use `admit_failed`. Successful setup and session-list HTTP
attempts are logged individually only when they take at least a second. Timing
events contain sizes and metadata, not application bytes, credentials or file IDs.

## Drive source budget (physical lines, including comments and blanks)

The formatted inventory counts **2,497** physical lines. Ranges are inclusive
and relative to `transport/internet/xdrive` unless marked `infra/`.

| Source | Inclusive lines counted | Count |
|---|---|---:|
| `drive.go` | whole file | 806 |
| `client.go` | whole file | 414 |
| `conn.go` | 7–8, 30, 58–64, 125–153, 155–161, 192–196, 198–233 | 87 |
| `xdrive.go` | 4, 9, 12, 112–145, 154–158, 164–166, 168–171, 190–192, 201–228, 230–306, 308–326, 328–369, 375–382 | 226 |
| `params.go` |  | 0 |
| `storage.go` | 19–24, 28–33, 44–77 | 46 |
| `storage_lease.go` | whole file | 55 |
| `infra/conf/transport_method.go` | 1020–1027, 1037, 1045–1050 | 15 |
| `infra/conf/transport_internet.go` | 266–275 | 10 |
| `raw.go` | whole file | 838 |
| **Total** | | **2497** |
