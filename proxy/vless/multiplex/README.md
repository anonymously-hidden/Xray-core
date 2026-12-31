# VLESS Multiplex (`proxy/vless/multiplex`)

This fork extends [upstream's native VLESS/VMess multiplexing](https://github.com/XTLS/Xray-core/pull/7364) with `muxResume` for VLESS. It lets established TCP streams survive a short interruption of the underlying connection. Resume is off by default.

## Configuration

Set `muxResume` on a tagged VLESS outbound. Use a server build that supports resume; it detects the handshake automatically. For example, adapt this loopback client to your server and transport:

```json
{
  "tag": "vless-out",
  "protocol": "vless",
  "settings": {
    "address": "127.0.0.1",
    "port": 20011,
    "id": "11111111-1111-4111-8111-111111111111",
    "encryption": "none",
    "multiplex": {
      "maxInnerConns": 8,
      "xudpMaxInnerConns": 16
    }
  },
  "muxResume": {
    "enabled": true
  }
}
```

Use a positive `settings.multiplex.maxInnerConns` for TCP. Ordinary XDrive outbounds enable the TCP pool automatically and require VLESS encryption. The separate XUDP pool runs without resume. The config loader rejects `muxResume` with Vision flow.

### Optional `muxResume` settings

| Field | Default | Purpose |
|---|---:|---|
| `suspendTimeoutSec` | 10 | Time allowed to reconnect, capped at the server's 10-second retention interval. |
| `maxStreamBufferKB` | 512 | Per-stream replay buffer in KiB. |
| `maxWorkerBufferMB` | 4 | Total replay buffer per worker in MiB. |
| `ackEveryMs` | 500 | Acknowledgment interval. The receiver can acknowledge a batch sooner. |
| `ackTimeoutSec` | 8 | Detect a silent peer when unacknowledged data is outstanding. |
| `noV2CacheTTLSec` | 600 | Time to use ordinary multiplexing on this tag after three early failures without a resume reply. |

## What happens on disconnect

The client closes streams younger than two seconds and streams marked as bulk. Once either side sends more than 256 KiB of TCP `Keep` data on a stream, it sets `OptionBulk` (`0x08`). Both peers exclude bulk `Keep` data and UDP payloads from replay.

If eligible streams remain, the client tries a standby connection or redials. Each active TCP pool can pre-open one standby for up to 30 seconds. The server keeps the original streams in memory for a short handover. It checks the user, token, epoch and receive count before attaching the streams to the replacement connection. Both peers replay unacknowledged frames in order. A server restart loses this state.

The [fork's resume protocol](https://github.com/anonymously-hidden/Xray-core/pull/2) uses the native session ID and two control frames with `OptionData` set. Current senders encode integers in big-endian order:

- `SessionStatusResume` (`0x05`): `[Token:16][Epoch:8][RxCount:8][Hash:8]`.
- `SessionStatusAck` (`0x06`): `[RxCount:8][Hash:8]`.

## Verification

```bash
go test -race -count=1 ./proxy/vless/multiplex/...
go test -tags muxtrace -count=1 ./proxy/vless/multiplex/...
```
