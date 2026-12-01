# XDrive

XDrive carries an ordered byte stream in each direction. Google Drive peers
must share a private folder and use `XDRVRAW4` builds. Update both peers to
eliminate idle publications in both directions.
Local, URL-template and S3 backends use a write-ahead log.

Drive HTTPS requests follow `tlsSettings.alpn`. With an explicit list, the
TLS client offers those protocols in order, including with a browser fingerprint.
`["h3"]` uses QUIC; mixed lists use TCP. On TCP, a server without ALPN can
receive HTTP/1.1 only if the list permits it or ALPN was omitted. Omitting
the setting keeps the TLS or fingerprint defaults. With ECH, the configured
offer is in the encrypted inner ClientHello. The config loader can still warn
that a browser fingerprint may add H2 to an H1-only offer; the XDrive `proto`
timing field below reports the actual response protocol.

## Google Drive sessions

The client's first application write starts a session with **two banks of 100
reusable files**, one bank per direction. A slot keeps its Drive file ID as its
sequence changes. Uplink slot zero doubles as the discovery anchor and carries
the first 100 ms of application data, up to 512 KiB. The client reserves the
other 199 IDs in one batch and creates those files with 100–1,000 bytes of
random padding and a `read:` tag for the preceding lap. Four padding creates
start first. After one succeeds, the client submits at most one more every
100 ms, with up to ten in flight.
A setup create with an uncertain outcome can retry with the same ID and bytes.
If Drive reports a conflict, XDrive verifies the exact file and metadata before
using the ID. Closing an unused client connection creates no files.

The server discovers tagged uplink anchors on a 100 ms LIST clock. The same
reply supplies available file IDs among the first ten slots per direction, so the
server can read slot zero and write to known downlink slots before the bank is
complete. Later discovery replies can fill those slots even after uplink zero
has been acknowledged. Session listings supply IDs, receipts and close state;
first media GETs and ordered-head retries can use known IDs without a listing
of the publication. There is no separate announcement or readiness handshake.

## Publications, delivery and receipts

| Description | Media | Meaning |
|---|---|---|
| `data:N` | Exact application bytes | Publication `N`, in slot `N mod 100`. |
| `pad:N` | 100–1,000 random bytes | Legacy idle publication from `.126`; acknowledge it without passing bytes to the application. |
| `read:N` | Fresh random padding | This generation has been consumed; never deliver the padding. |

The client starts its 100 ms clock on first write; the server starts at session
acceptance. A tick publishes buffered data. An empty tick leaves the sequence
unchanged. Before sequence N starts, the upload and exact receipt for N−32 must
be complete when N ≥ 32. For example, 580 bytes at sequence 101 use
`application/x-xdrive-data-101-580`. The body has no XDrive header, CRC or FIN;
the description contains no payload.

Existing data files use resumable uploads for writes of at least 512 KiB. A
metadata PATCH opens the session and a PUT sends the bytes. After an uncertain
PUT, XDrive probes that same session before resending a suffix. If completion
cannot be confirmed through the session, eligible ambiguous outcomes use file
readback to check the generation and media metadata. Smaller writes, the initial
POST, and padded receipts use multipart writes.

The receiver starts the initial batch together, then schedules the next
sequence on each 100 ms tick, independently of ordered delivery. Set
`eagerWindowMs` to the estimated initial read offset: 800 ms makes the first
eight sequences eligible together. The batch is bounded to 1–10 sequences.
With the setting omitted, the server uses measured discovery elapsed time and
the client starts with one sequence. Reads run at most ten positions beyond
the last publication seen by LIST or verified by a media GET. Each sequence
has at most one GET in flight and retries its own ID. If a speculative GET
returns old media before receiving its generation, it waits until LIST shows
the exact generation or it reaches the ordered head. The head retries stale
responses at 100 ms intervals or as soon as a slower GET returns. If three
session LISTs show no advance and media reads make no progress, the clock
stops scheduling ahead of the next unseen sequence. Progress rephases the
clock and can catch up by up to ten positions when LIST already sees a backlog,
even with a smaller initial offset. A fresh LIST with ten consecutive unscheduled
generations also triggers a catch-up batch, even if the reader is still active.
The 100 ms clock restarts from that batch. A permission refusal without a quota
reason ends the read.

The reader checks the expected generation and size in the media type, along
with HTTP status and encoding. A prefix stays buffered until its slot reaches
the ordered head. Promotion delivers any available prefix immediately, even
if the GET is still waiting for more bytes. An interrupted GET restarts the
full media read by ID and verifies the buffered prefix before extending it.
A changed prefix or conflicting size fails the connection. A response without
`Content-Length` must end at the tagged size before delivery. Later slots remain
buffered until their turn. At most 32 positions can be scheduled, including the
ordered head, and each publication is limited to 2 MiB.

Only after complete, ordered consumption does the receiver replace the media
with padding and the exact `read:N` tag. Receipt writes can finish out of order.
The sender observes them by LIST. Reuse requires that slot's exact receipt and
the completion of its own upload. The segment limit
starts at 512 KiB, grows in 256 KiB steps up to 2 MiB with receipts within three
seconds, and halves down to 512 KiB with receipts over six seconds.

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

Discovery runs on a 100 ms clock and session listings use 500 ms; missed ticks
do not queue extra listings. `concurrency`, `flushIntervalMs`, `pollIntervalMs`,
`maxPollIntervalMs` and `segmentBytes` do not override the Drive clocks.
`sessionTtlSeconds` controls discovery expiry and abandoned-session
sweeps. It also sets the no-progress allowance for ordered slots and drains,
with a minimum of one minute.

While Drive is healthy, lookahead media GETs queue for a shared 125 ms start
budget per profile. When a turn opens, reads whose exact generation is visible
in LIST go before blind reads. The first waiting session with a listed read
uses its turn for its earliest listed sequence. Blind reads retain their queue
order, and an already granted turn can dispatch. Initial and recovery batches
can borrow when their turn comes. The turn ends at dispatch, so responses can
overlap. The ordered head bypasses the queue and its budget. Other requests
start as soon as capacity and an OAuth token are available.
Window GETs and publications use separate permits on the same media connections;
the ordered head retains reserved capacity. Drive quota responses pause requests
for that profile, honor `Retry-After` and space starts during recovery. While
starts are paced, the ordered head, lookahead reads, metadata reads (including
LIST), publications, and metadata writes (including ACKs) each queue one turn
at the shared gate. A slow response holds its HTTP permit but releases its turn
at dispatch, so a backlog of writes cannot take all the upcoming starts. A failed
dial can retry a write; a lost write response still requires confirmation.
An idle session still checks for the next publication with GET and LIST.
Traffic depends on active sessions, GET duration and Drive's
[per-method quotas](https://developers.google.com/workspace/drive/api/guides/quotas).
Ten data publications per second in both directions would use 360,000 quota
units per minute for uploads, media GETs and receipts, before LISTs or retries.
A shared user/project quota can limit sustained throughput.

## Reading the timing logs

Set `log.loglevel` to `debug` on both peers and filter for `xdrive timing`.
Match `slot=` and the sequence in `pub=`; physical slot names repeat every
100 publications. `at=` is UTC. Durations use a local monotonic clock. Before
comparing peers, compare each peer's dispatch-to-result timestamps with its
`headers + consume` durations. A server pause or clock discontinuity can
produce a large wall gap across several independent requests.

| Stage | Interpretation |
|---|---|
| `scheduled` | Reports sealed application bytes, the segment limit and pending publications. A missing ID or quota cooldown can hold the subsequent HTTP write. |
| `frontier_wait`, `frontier_wait_done` | A new sequence is waiting for sequence N−32 to complete both its upload and exact receipt. |
| `http_dispatch`, `http` | Match `request` within one peer's process. `dispatch_at` on the result also records the start if its dispatch event is absent. `admit` includes `lookahead_wait` (healthy read pacing), `permit_wait` (capacity and recovery turns), and `oauth_gate_wait` (shared admission, quota cooldown and token refresh). `rechecks` counts lost lookahead starts before dispatch. |
| HTTP transport fields | `conn_after`, `sent_after` and `first_byte_after` are elapsed times from dispatch to connection acquisition, request written and first response byte. `reused` reports whether the connection was reused. `-` means a callback did not report that phase. `headers` covers dispatch through response headers; `consume` covers the rest of the response. `wall_gap` is logged when wall elapsed time differs from monotonic elapsed time by at least 500 ms. |
| HTTP connection fields | `conn_id` identifies the last TCP transport connection within one Xray process, or `-` if unavailable. With a dialer proxy it identifies the local stream. `conn_acquisitions` counts reported connection acquisitions for that request, including internal transport retries. A completed local request write does not establish when Drive received it or committed the publication. |
| Media GET fields | `pub=seq:N` is the expected generation. `head` and `listed` report the role and exact LIST visibility at dispatch. `media` is the generation in the response's XDrive media type, or `-` if absent or unrecognized. A successful HTTP status can still return an older generation. |
| `clock_gap` | Successive session poll starts disagree by at least 500 ms in wall and monotonic elapsed time. On Linux, `boot_elapsed` includes suspend time; compare it with `wall_elapsed` and `mono_elapsed`. A `-` means the boot clock was unavailable. |
| `upload_done` | The publication write returned, including any confirmation after an ambiguous response. `ok` reports success. |
| `discovered`, `listed`, `window_wait_id` | Initial server discovery, a revision visible in a session LIST, or a worker waiting to learn its slot's identity. A known-ID GET does not require a `listed` event. |
| `window_stale`, `window_verified`, `window_head_gap` | First stale response for a sequence, completed and length-checked media, or a verified successor waiting on the ordered head. |
| `read_pause`, `read_rephase` | Scheduling paused after unchanged listings, resumed after progress, or caught up to a newly listed backlog (`source=list_backlog`). Reports the latest observed sequence and queued jobs; `read_rephase` also reports the catch-up batch size. |
| `output_wait` | Ordered bytes were ready when the local output queue was full. |
| `first_output` | First bytes handed to the local ordered stream. For a streamed head this can precede `window_verified`; a buffered successor can finish its GET before output. Idle padding does not emit this event. |
| `receipt_start`, `receipt_done`, `receipt_seen` | Ordered consumption allowed the ACK, its write returned, or the sender observed the exact tag in a listing. |

Failed admissions use `admit_failed`. Successful setup and session-list results
are logged when they take at least a second or cross a wall-clock gap. Timing
events contain sizes and protocol tags, with no payloads, credentials or file IDs.

## Drive source budget (physical lines, including comments and blanks)

The formatted inventory counts **3,312** physical lines. Ranges are inclusive
and relative to `transport/internet/xdrive` unless marked `infra/`.

| Source | Inclusive lines counted | Count |
|---|---|---:|
| `drive.go` | whole file | 1430 |
| `client.go` | whole file | 442 |
| `conn.go` | 7–8, 30, 58–64, 125–153, 155–161, 192–196, 198–233 | 87 |
| `xdrive.go` | 4, 9, 12, 112–145, 153–159, 165–167, 169–172, 191–194, 203–230, 232–308, 310–328, 330–371, 377–384 | 229 |
| `params.go` |  | 0 |
| `storage.go` | 19–24, 28–33, 44–77 | 46 |
| `storage_lease.go` | whole file | 55 |
| `infra/conf/transport_method.go` | 1020–1027, 1037, 1045–1050 | 15 |
| `infra/conf/transport_internet.go` | 266–275 | 10 |
| `raw.go` | whole file | 998 |
| **Total** | | **3312** |
