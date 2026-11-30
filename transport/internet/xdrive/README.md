# XDrive

XDrive carries an ordered byte stream in each direction. Google Drive peers must
use matching `XDRVRAW2` builds and share a private folder. Local, URL-template,
and S3 backends use a write-ahead log.

## Google Drive sessions

Each sender creates **100 reusable files** on its first application write. Slot
zero contains the bytes collected during the first 100 ms, up to 512 KiB. The
other 99 start with random padding and a `read:` description for the preceding
lap. The client watches for the reverse bank as soon as its first write arrives.
The server discovers sessions by listing the tagged uplink slot zero every
100 ms; there is no separate announcement. Each receiver allows 200 ms after
discovering the peer's bank before reading it. The server can read the exact
slot-zero revision from the discovery result while the session listing is in
flight. Each direction can start before all 100 files are visible.

Drive uses a fixed 100 ms flush and poll clock. `concurrency`, `flushIntervalMs`,
`pollIntervalMs`, `maxPollIntervalMs`, and `segmentBytes` do not override this
protocol. Its segment limit is adaptive; `sessionTtlSeconds` still governs
admission and abandoned-session collection.

## Data, recovery, and close

| Drive description | Media body | Receiver action |
|---|---|---|
| `data:N` | Exact application bytes | Deliver in order, then acknowledge. |
| `heartbeat:N` | 100–1,000 random bytes | Read and discard, then acknowledge. |
| `read:N` | Fresh 100–1,000 random bytes | Receipt for publication `N`; never deliver. |

On each unpaused tick a sender publishes to slot `N mod 100`, even if it has
no application bytes. The multipart write sets the description, media and MIME
type together. For example, `data:101` with 580 bytes uses
`application/x-xdrive-data-101-580`; heartbeats and receipts have their own
types. The media body has no header or trailer.

A folder-scoped listing establishes each slot's file ID. Once the receiver
knows an ID, it can request the first 64 KiB without waiting for a new listing.
It checks the response's type, sequence, total size, range and body length
before accepting any bytes. An entire small publication can be consumed and
acknowledged this way. A stale sequence, receipt or generic MIME type is a
miss. Peers that use generic media types use the listed revision path.

In parallel, up to eight consecutive slots can start their exact-revision GETs
as soon as each appears in a listing, even if an earlier upload is missing.
Only the next sequence can reach the application or start its receipt; receipt
writes may finish out of order. A slow direct GET does not
hold the revision reader. For a large direct hit, the reader gets the suffix
from the matching immutable revision. If that GET was already in flight, it
checks and skips the overlapping bytes. Interrupted revision reads resume at
the first undelivered offset. RAM for read-ahead is bounded by the window and
the 2 MiB publication limit.

After ordered consumption, one multipart update writes the receipt and replaces
the media. Receipt writes run independently of read-ahead. Reusing a file
requires both its exact receipt and a completed upload.

Both data and heartbeat receipts adjust the segment size. The limit
starts at 512 KiB, grows in 128 KiB steps up to 2 MiB for receipts within one
second, and halves (down to 512 KiB) for receipts over two seconds. A later
receipt proves the peer has read through that sequence in order; it does not
free earlier files for reuse.

Queued data can use the next safe slot on every 100 ms tick, regardless of
receipt age or the completion order of earlier uploads. When four or more
publications are still beyond the highest observed receipt, idle heartbeats
yield and data flushes use at most 512 KiB. Idle ticks also leave the last
four free slots for data. These rules add no timer to the data path. The
100-slot bank bounds outstanding work; after a full lap the next file must be
safe to reuse. The reader still delivers bytes in order.

On close, each peer drains application data, waits for receipts and bank setup,
then sets its own close property on uplink slot zero. There is no media FIN.
The server deletes both banks, uplink slot zero last, and sweeps abandoned
sessions. Closing a client before its first write creates no files.

## Request budget

Each process spaces Drive request starts from its first call: one start per
one-sixth of a 100 ms tick (about 16.7 ms), shared by setup, discovery, media,
receipts, OAuth refresh, retries, and cleanup. In-flight calls can overlap.
Polling does not queue missed listings. The next one to four known slots may
probe directly, depending on media concurrency. The head may probe each tick;
the slots ahead share one additional probe start per tick. A slot has at most
one probe in flight, and probes use ordinary media permits, leaving the reserved
permits available for ordered revision reads. Request admission, network latency, and
Drive quota backoff can delay a scheduled operation. A throttled profile honors
`Retry-After` and slows further. Drive's
[per-method quotas](https://developers.google.com/workspace/drive/api/guides/quotas)
and traffic from other programs also affect the account.

## Reading the timing logs

Set `log.loglevel` to `debug` on both peers and filter for `xdrive timing`.
Match `slot=` (session, `c2s` or `s2c`, and slot) **and** `pub=` (kind and
sequence); slot names repeat after 100 publications. `at=` is UTC. Durations
use the local monotonic clock; comparing timestamps across peers also depends
on their clock alignment.

| Stage | What it measures |
|---|---|
| `send_wait`, `scheduled` | Time waiting for this flush (`ready_wait`), segment size limit, and pending/unread counts. A long wait reports whether the ring is full, the next slot exists, or Drive quota cooldown is active. |
| `http`, `upload_done` | For each upload, direct or revision GET, or receipt attempt: `admit` is local permit/pacing/token wait, `headers` is HTTP dispatch to response headers (or failure), and `consume` is response processing including body transfer. A direct GET uses `op=direct pub=seq:N` while the kind is unknown. `upload_done` includes retries and ambiguous-write confirmation. |
| `discovered`, `listed`, `sequence_wait` | When the server discovered slot zero or the receiver's session listing first showed a changed revision, how long the lookup took, and which missing sequence held up the ordered reader. |
| `direct_hit` | The ordered reader accepted this publication directly: `bytes` is the verified prefix, `total` the publication size. A complete hit can have no `listed` or `revision_chunk` event. |
| `read_start`, `revision_chunk`, `first_output` | Time waiting for the expected revision and read-ahead capacity; first validated chunk of each attempted span, including its offset; and first data handed to the ordered connection output. Heartbeats have no application output. |
| `receipt_start`, `receipt_done`, `receipt_seen` | When ordered consumption allowed the receipt write, when it finished locally, and when the sender observed the exact receipt in a listing. `since_schedule` is the full sender-side feedback time. |

Failed HTTP admissions are tagged `admit_failed`. Successful session-list and
initial-padding HTTP attempts are logged individually only when they take at
least a second. Timing records contain sizes and metadata, not application
payloads, OAuth credentials, or Drive file IDs.

## Drive source budget (physical lines, including comments and blanks)

The current count is **2,423** after repository formatting. The inventory counts
the three implementation files in full plus their integration code. Ranges are
inclusive and relative to `transport/internet/xdrive` unless marked `infra/`.

| Source | Inclusive lines counted | Count |
|---|---|---:|
| `drive.go` | whole file | 697 |
| `client.go` | whole file | 409 |
| `conn.go` | 8, 30, 58–64, 125–153, 155–164 | 48 |
| `xdrive.go` | 4, 9, 12, 112–145, 154–158, 164–167, 186–188, 197–222, 224–276, 278–292, 294–327, 329–347, 349–390 | 238 |
| `params.go` |  | 0 |
| `storage.go` | 10, 20–25, 29–34, 45–78 | 47 |
| `storage_lease.go` | whole file | 58 |
| `infra/conf/transport_method.go` | 1020–1027, 1037, 1045–1050 | 15 |
| `infra/conf/transport_internet.go` | 266–275 | 10 |
| `raw.go` | whole file | 901 |
| **Total** | | **2423** |
