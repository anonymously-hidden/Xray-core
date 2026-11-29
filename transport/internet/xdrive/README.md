# XDrive

XDrive carries an ordered byte stream in each direction. Google Drive uses the
`XDRVGET2` media protocol. Both peers must use matching builds and have access
to the same private Drive folder. Local, URL-template and S3 storage use a
write-ahead log.

## Google Drive sessions

The client reserves IDs in one request, creates two small banks of reusable
files, then publishes a session announcement. At the maximum bank size this is
**nine creates total**: four slots per direction and one announcement. The
announcement's description is `XDRVGET2`; its media body contains the two ID
tables and the base tick in milliseconds. The listener checks that all IDs belong
to the expected file names in the session folder before accepting. It marks the
announcement `ACCEPTED:XDRVGET2` and retains it until the announcement expires,
so a client can confirm a lost create reply without sending application data.

During the session, the receiver requests **`files.get?alt=media` directly by
ID** for sequence `n` at `slots[n % depth]`. It needs no listing or descriptor
GET to discover application data. Reads for later sequences can overlap a slow
head; only the head delivers bytes to the stream.

| Drive setting | Default | Meaning |
|---|---:|---|
| `concurrency` | 4 | Slots per direction, bounded to 2–4. Larger configured values use four slots. |
| `flushIntervalMs` | 100 ms | Client-announced base tick, bounded to 25–1,000 ms. After the first tick, the writer allows at least 250 ms between ticks to collect short writes within its request budget. |
| `segmentBytes` | 2 MiB | Maximum payload per tick, up to 2 MiB. A short write need not fill the frame. |

The sender publishes data on a writable tick and FIN after its input closes. An
idle direction sends at most one empty heartbeat every 15 seconds. A full bank
stops the writer; at most 8 MiB can await acknowledgement per direction. The
reader starts the successor GET when it sees the expected frame header. A stale
generation backs off up to two seconds; a local write wakes a waiting reader.

## Media, acknowledgement and recovery

- A data frame consists of payload blocks of up to 16 KiB. Each has a 64-byte
  header identifying the protocol, kind, sequence, total payload size, block
  offset and CRC-32C. Verified blocks can be delivered before the GET finishes.
  INIT, EMPTY, READ and FIN have a header only. EMPTY for the expected sequence
  advances the stream; INIT or READ for an older sequence does not.
- After ordered receipt, one multipart `PATCH` sets the slot description to
  `READ:n` **and replaces the media body with the 64-byte READ marker**. The sender
  checks the oldest outstanding slot's description. Only its exact `READ:n` grants
  credit, and reuse also requires completion of the previous local mutation.
  There is no separate watermark file or credit polling when nothing is outstanding.
- An interrupted media GET resumes at the first undelivered block. A head GET
  with no progress for five seconds can retry on another media connection;
  large remaining spans use two disjoint ranges. Each returned block must match
  its generation and offset, even if Drive answers a range with a full `200`.
- Ambiguous writes are confirmed by readback, never blindly replayed. A covering
  receipt proves publication. A newer generation of that same slot also proves
  that its previous clear committed.
- From the first API call, **each Xray process spaces Drive request starts at least
  125 ms apart** across profiles, concurrent sessions, and reconnects. Setup, media,
  control, token refreshes, retries, and cleanup use the same queue. A delete costs
  at least 200 ms before the next start. Transfers already started can overlap.
  Discovery polls at most once per second and defaults to two seconds when idle.
- Drive charges [different quota units by method](https://developers.google.com/workspace/drive/api/guides/quotas):
  a media GET costs 200 units even when its body is only a marker. Two otherwise
  idle processes using one account share at most 16 scheduled starts per second.
  Other users of the quota and backend-specific limits can still cause refusals.
  A throttled profile honors `Retry-After` and reduces its rate further.
- A missing head or blocked writer gets at least one minute, or `sessionTtlSeconds`
  if longer (default five minutes), to see progress from the peer. A local Drive
  cooldown restarts this allowance when it ends. This is separate from the
  five-second recovery of a stalled media GET.
- Graceful close drains through FIN in both directions, including final clears
  and acknowledgements. The listener sweeps abandoned session files by scope.

## Drive source budget (physical lines, including comments and blanks)

The target is below 2,000 lines after repository formatting. The inventory counts
the three implementation files in full and the integration code listed below.
Ranges are inclusive and relative to `transport/internet/xdrive` unless marked `infra/`.

| Source | Inclusive lines counted | Count |
|---|---|---:|
| `drive.go` | whole file | 659 |
| `slots.go` | whole file | 491 |
| `client.go` | whole file | 417 |
| `conn.go` | 8, 31, 59–65, 67–73, 134–159, 161–172 | 54 |
| `xdrive.go` | 4, 10, 13, 113–158, 167–171, 177–180, 200–201, 233–288, 290–313, 315–333, 335–376 | 201 |
| `params.go` | 74–83 | 10 |
| `storage.go` | 10, 20–25, 29–34, 45–78 | 47 |
| `storage_lease.go` | whole file | 61 |
| `infra/conf/transport_method.go` | 1020–1027, 1037, 1045–1050 | 15 |
| `infra/conf/transport_internet.go` | 266–275 | 10 |
| **Total** | | **1965** |
