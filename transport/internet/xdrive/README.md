# XDrive

## Google Drive upgrade

**Upgrade the client and listener together.** This fork includes the experimental
[XDrive architecture from PR #7838](https://github.com/XTLS/Xray-core/pull/7838).
Google Drive peers using protocol version 25 cannot exchange sessions with
`v26.12.31-resume.1` or earlier releases. To run both versions during a rollout,
use separate Drive folders and match each client to its listener. Roll back both
ends together.

Use `"service": "google-drive"` and the same Drive folder ID in
`xdriveSettings.endpoint` on both peers. `remoteFolder` remains an alias.
Existing `v26.12.31-resume.1` Google Drive JSON settings still work.

## How the Drive transport works

The client reserves 261 file IDs: 128 data slots and two receipt files in each
direction, plus one session announcement. Files are created as needed. The
`concurrency` setting no longer controls the number of Drive slots.

The sender adjusts frame size and pacing using upload progress and the peer's
receipts. Payloads up to 16 KiB can travel in the file description. Larger
frames use multipart uploads with a generation number on each 256 KiB block.
The receiver can resume an interrupted media download at a block boundary.
`segmentBytes` caps the payload per frame; the tagged media limit is 1.2 MiB.

A receiver can acknowledge bytes out of order. The sender reuses a slot only
after its upload succeeds and the peer confirms all frames through that slot's
previous generation. The listener reclaims data after a graceful close and a
matching terminal receipt. It retains the file used to claim the session.
Interrupted sessions can leave files behind.

## Other storage services

Local, template, [S3](s3.md) and [database](db.md) storage use write-ahead log
segments. The Google Drive protocol version applies only to `google-drive`.
