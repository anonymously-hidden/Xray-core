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
no application bytes. A folder-scoped listing supplies the description, file
ID, size, and revision. The reader retries a missing sequence even when later
uploads are visible. It streams media directly from the listed revision and
resumes an interrupted read at the first undelivered byte of that revision.
After ordered consumption, one multipart update writes the receipt and replaces
the media. Receipt writes run independently of the four read-ahead slots, so
slow acknowledgements do not block ordered delivery. Reusing a file still
requires its exact receipt and a completed upload.

Both data and heartbeat receipts feed the sender's clock. The segment limit
starts at 512 KiB, grows in 128 KiB steps up to 2 MiB for receipts within one
second, and halves (down to 512 KiB) for receipts over two seconds. If a
publication has been outstanding for four seconds with no receipt for it or
any later sequence, new uploads pause. A later receipt proves the peer has
read through that sequence in order; it does not free earlier files for reuse.
Debug logs identify when this pause starts and ends. A newly confirmed upload
that overtakes an unconfirmed predecessor holds the sender for 300 ms. Repeated
listings of the same gap and late receipt writes do not extend the hold. Missed
ticks are not replayed as a burst.

On close, each peer drains application data, waits for receipts and bank setup,
then sets its own close property on uplink slot zero. There is no media FIN.
The server deletes both banks, uplink slot zero last, and sweeps abandoned
sessions. Closing a client before its first write creates no files.

## Request budget

Each process spaces Drive request starts from its first call: one start per
one-sixth of a 100 ms tick (about 16.7 ms), shared by setup, discovery, media,
receipts, OAuth refresh, retries, and cleanup. In-flight calls can overlap.
Polling does not queue missed listings. Request admission, network latency, and
Drive quota backoff can delay a scheduled operation. A throttled profile honors
`Retry-After` and slows further. Drive's
[per-method quotas](https://developers.google.com/workspace/drive/api/guides/quotas)
and traffic from other programs also affect the account.

## Drive source budget (physical lines, including comments and blanks)

The current count is **2,097** after repository formatting. The inventory counts
the three implementation files in full plus their integration code. Ranges are
inclusive and relative to `transport/internet/xdrive` unless marked `infra/`.

| Source | Inclusive lines counted | Count |
|---|---|---:|
| `drive.go` | whole file | 651 |
| `client.go` | whole file | 409 |
| `conn.go` | 8, 30, 58–64, 125–153, 155–164 | 48 |
| `xdrive.go` | 4, 9, 12, 112–145, 154–158, 164–167, 186–188, 197–222, 224–276, 278–292, 294–325, 327–345, 347–388 | 236 |
| `params.go` |  | 0 |
| `storage.go` | 10, 20–25, 29–34, 45–78 | 47 |
| `storage_lease.go` | whole file | 58 |
| `infra/conf/transport_method.go` | 1020–1027, 1037, 1045–1050 | 15 |
| `infra/conf/transport_internet.go` | 266–275 | 10 |
| `raw.go` | whole file | 623 |
| **Total** | | **2097** |
