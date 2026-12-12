# VLESS Multiplex (`proxy/vless/multiplex`)

This package implements upstream Xray-core's native VLESS/VMess multiplexing (`settings.multiplex`), extended with two opt-in, backwards-compatible capabilities:

1. **VLESS Mux Resume (`muxResume`)** — carrier-independent TCP session continuity across transport drops.
2. **XTCP Dual-Lane Multipath (`xtcp`)** — multi-connection TCP striping with per-packet sequence reassembly to eliminate head-of-line (HOL) blocking between interactive traffic and bulk transfers.

Both features are **off by default** and fully backwards-compatible with standard upstream peers when disabled (and `muxResume` automatically falls back to v1 if the remote peer does not support it).

---

## 1. VLESS Mux Resume (`muxResume`)

### What Problem It Solves
Normally, when the underlying transport carrier breaks (network switch, mobile/Wi-Fi handoff, DPI reset, CDN/WebSocket/XDrive drop), every multiplexed TCP connection inside that carrier dies immediately and applications lose their sockets.

`muxResume` decouples **application TCP stream lifetime** from **physical carrier lifetime**:
- **Retain & replay:** Outbound counted TCP frames (`New`, `Keep`, `End`) are retained in a bounded ring buffer (`carrierGate`, default `512 KiB` per stream / `4 MiB` per worker) until cumulatively acknowledged by the peer.
- **Bulk-stream graduation:** Once a TCP session transfers more than `256 KiB`, its subsequent `SessionStatusKeep` data frames are marked with `OptionBulk` and bypass `carrierGate`'s retain ring and BDP budget completely — giving bulk downloads (Steam, large files, video) full unthrottled line speed with zero retain RAM while interactive/stateful sessions remain lossless. On carrier drop, bulk sessions fast-close cleanly alongside young sessions (`< 2 s`).
- **Suspend & rebind:** When the physical carrier dies while streams are active, the client suspends the worker (keeping application sockets alive), redials a replacement carrier using the outbound's normal dial path, and authenticates the handover using a 128-bit random `Token`, monotonic `Epoch`, cumulative `RxCount`, and rolling FNV-1a/CRC32 content hash.
- **Server-side parking & adoption:** On carrier loss, the server parks active sessions (with detached upstream dispatch contexts) in an in-memory handover table (`10 s` TTL, `60 s` max lifetime, `1024` global / `256` per-user caps). When the client's redial arrives with a valid `(Token, Epoch > oldEpoch, RxCount <= tx, user match)`, the server reparents all parked sessions onto the new carrier and both sides replay only the unacknowledged suffix.
- **Fail-safe v1 fallback:** If a remote server does not understand v2 resume frames, the client detects early post-connect rejection, falls back to standard v1 multiplexing, and caches the v1 fallback per outbound tag for `noV2CacheTTLSec` (default `600 s`) after 3 consecutive rejections.
- **Warm-standby carrier:** When `muxResume` is enabled on a TCP pool, the client lazily pre-dials 1 warm standby carrier (`standbyTTL = 30 s`) while workers are active. On carrier drop, `startSupervisor` skips the initial backoff delay and `redialAttempt` immediately consumes the standby link (falling through to a fresh dial with zero backoff if the standby link is stale) while replenishing the next standby in the background.
- **Young-session fast-fail:** On first entry into suspend, short-lived sessions younger than `2 s` (`youngSessionThreshold`) are closed immediately so browsers/APIs retry on a live carrier instead of freezing, while established sessions (`>= 2 s`) resume across the handover. If no established sessions remain, the dead carrier is canceled immediately without redialing.
- **Scope:** Applies to TCP multiplex pools only. UDP/XUDP payloads are never retained or replayed and remain on standard v1. Incompatible with VLESS `xtls-rprx-vision` flow (rejected at config load).

### Wire Format (In-Band Control Frames)
Resume adds two `SessionStatus` control frames on the existing multiplex wire format without changing v1 `FrameMetadata` headers:
- `SessionStatusResume` (`0x05`, `OptionData` set): 40 bytes — `[Token:16][Epoch:8 BE][RxCount:8 BE][Hash:8 BE]`.
- `SessionStatusAck` (`0x06`, `OptionData` set): 16 bytes — `[RxCount:8 BE][Hash:8 BE]`.

---

## 2. XTCP Dual-Lane Multipath (`xtcp`)

### What Problem It Solves
Even on a healthy connection, multiplexing interactive traffic (TLS handshakes, DNS-over-TCP, HTTP/2 headers, short RPCs) onto the same single carrier as a large download/upload causes **head-of-line (HOL) blocking**.

Following the non-breaking XTCP concept discussed in `XTLS/Xray-core#7208`, `xtcp` lets a single logical TCP stream stripe frames across **two concurrent carriers**:
- **Lane 0 (`fast`):** Carries `New`/`End` control frames and small/interactive writes (`<= fastThreshold`, default `15 KiB`, and within `burstThreshold = 64 KiB` per `200 ms` window).
- **Lane 1 (`bulk`):** Lazily opened when sustained or large writes exceed the fast-lane threshold.
- **Symmetric server downlink:** The server tracks both attached carriers per `GlobalID` and applies the same classifier in reverse—small responses return on the `fast` lane while bulk downloads stream on the `bulk` lane.
- **Bounded out-of-order reassembly (`xtcpReorder`):** Both client and server reassemble frames arriving across the two lanes back into exact byte order (`nextSeq = 0, 1, 2, ...`), handling out-of-order `Keep` before `New`, early `End` before earlier `Keep` frames, duplicate drops, and enforcing a bounded memory cap (`maxReorderBytes`, default `4 MiB`) to prevent OOM if one lane stalls.

### XDrive Synergy
On Google Drive (`xdrive`), payloads `<= 16 KiB` (`slotInlineLimit`) take the fast 2 ms `description`-only PATCH path, while payloads `> 16 KiB` switch to bulk multipart media uploads (`167–250 ms` pacing). With `xtcp`'s default `fastThreshold = 15 KiB` (leaving headroom for VLESS + multiplex framing):
- **Lane 0 (`fast`)** stays on XDrive's fast `description`-only path, never tripped into bulk mode by concurrent downloads.
- **Lane 1 (`bulk`)** absorbs large multipart uploads/downloads independently.
- **Zero changes to XDrive code are required.**

### Wire Format (Backwards-Compatible Extension)
XTCP reuses `FrameMetadata.GlobalID` (`[8]byte`, same position as XUDP) plus a per-stream sequence number, gated by two unused `Option` bits:
- `OptionSeq` (`0x04`): appends `[GlobalID:8][Seq:8 BE]` to `New` (TCP), `Keep`, and `End` frames.
- `OptionBulk` (`0x08`): lane hint (`0 = fast`, `1 = bulk`).

Non-XTCP v1 TCP, XUDP, Reverse, and Resume frames are completely unchanged on the wire.

### Combining `xtcp` + `muxResume`
Both features compose cleanly: when enabled together on the same outbound tag, each XTCP lane (`fast` and `bulk`) runs its own independent resumable carrier. If one lane drops, it suspends and rebinds its flows (`xtcpManager.rebindCarrier`) while the other lane continues operating.

---

## 3. Configuration Example (Client Outbound)

Both `muxResume` and `xtcp` are configured on the VLESS outbound (requiring a non-empty `"tag"` and native `settings.multiplex`—or `network: "xdrive"`, which auto-enables `settings.multiplex`):

```json
{
  "tag": "vless-out",
  "protocol": "vless",
  "settings": {
    "address": "example.com",
    "port": 443,
    "id": "your-uuid",
    "encryption": "none",
    "multiplex": {
      "maxInnerConns": 8,
      "xudpMaxInnerConns": 16
    }
  },
  "muxResume": {
    "enabled": true,
    "suspendTimeoutSec": 10,
    "maxStreamBufferKB": 256,
    "maxWorkerBufferMB": 4,
    "ackEveryMs": 500
  },
  "xtcp": {
    "enabled": true,
    "fastThreshold": 15360,
    "burstThreshold": 65536,
    "burstWindowMs": 200,
    "maxReorderBytes": 4194304
  }
}
```

> **Note:** All tuning fields inside `muxResume` and `xtcp` are optional; setting `{"enabled": true}` uses the defaults shown above. No server-side config flag is required—the server automatically detects v2 `Resume` handshakes and `OptionSeq` XTCP frames per connection.

---

## 4. File Map

| File | Responsibility |
|---|---|
| `frame.go`, `reader.go`, `writer.go` | Wire metadata codec (`OptionSeq`/`OptionBulk`), full-payload reader, per-frame & batched writers |
| `client.go`, `server.go`, `carrier.go`, `session.go`, `connection.go`, `xudp.go` | Core VLESS multiplex pools, carriers, sessions, and XUDP |
| `resume.go` | Policy, wire codecs, `carrierGate`, handover registry, client/server resume lifecycle |
| `xtcp.go` | `XTCPPolicy` registry, symmetric lane classifier, `xtcpReorder`, dual-lane client, and server `xtcpManager` |
| `trace_muxtrace.go`, `trace_notrace.go` | Optional `-tags muxtrace` diagnostic tracing (zero overhead in default builds) |

---

## 5. Verification Commands

```bash
# Standard + race-detector verification (includes unit, resume E2E, and XTCP HOL-blocking tests)
go test -race -count=1 ./proxy/vless/multiplex/...

# Diagnostic muxtrace build tag verification
go test -tags muxtrace -count=1 ./proxy/vless/multiplex/...
```

---

## 6. Design Sources & Upstream References

This implementation builds directly on upstream Xray-core's native VLESS Multiplex architecture and RPRX's design notes:

- **Native VLESS Multiplex & pool policy:**
  - [`XTLS/Xray-core#7364`](https://github.com/XTLS/Xray-core/pull/7364) — moved multiplexing into `proxy/vless/multiplex` (`settings.multiplex`).
  - [`XTLS/Xray-core#4231`](https://github.com/XTLS/Xray-core/pull/4231) — renamed `(xudp)Concurrency` to `(xudp)MaxInnerConns` and added `(xudp)MaxReuseTimes` (unlimited for XDrive).
  - [`XTLS/Xray-core#7364#issuecomment-7141663413`](https://github.com/XTLS/Xray-core/pull/7364#issuecomment-7141663413) — RPRX's roadmap notes on Mux tuning, XDrive defaults, and future framing extensions.
- **XTCP Dual-Lane Multipath & TCP Resume Direction (RPRX):**
  - [`XTLS/Xray-core#7208#issuecomment-7418510976`](https://github.com/XTLS/Xray-core/issues/7208#issuecomment-7418510976) — RPRX's concept of opening two connections from VLESS Multiplex (fast/small lane + bulk lane) with per-packet sequence numbers, noting that sequencing at the VLESS Multiplex layer also unlocks TCP resume (and later VLESS Reverse).
  - [`XTLS/Xray-core#7208#issuecomment-7419457183`](https://github.com/XTLS/Xray-core/issues/7208#issuecomment-7419457183) — RPRX's non-breaking wire-format suggestion for **XTCP**: keeping VLESS Multiplex v1 compatible by placing `GlobalID` in the same position as XUDP and writing the packet sequence number in the optional header slot.
  - [`XTLS/Xray-core#7208#issuecomment-7519363047`](https://github.com/XTLS/Xray-core/issues/7208#issuecomment-7519363047) & [`#7208#issuecomment-7550252702`](https://github.com/XTLS/Xray-core/issues/7208#issuecomment-7550252702) — RPRX confirming the next architectural step is splitting small `description` traffic from bulk `body` traffic via XTCP in VLESS Multiplex.
- **Carrier-Independent Mux Resume (`muxResume`):**
  - Originally developed in this fork ([`anonymously-hidden/Xray-core#1`](https://github.com/anonymously-hidden/Xray-core/pull/1), [`#2`](https://github.com/anonymously-hidden/Xray-core/pull/2)) and ported onto upstream's native `proxy/vless/multiplex` package so both `muxResume` and `xtcp` share the same multiplex layer without maintaining legacy `common/mux`.

