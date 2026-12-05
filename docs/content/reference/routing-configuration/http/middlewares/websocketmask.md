---
title: "Traefik WebSocketMask Documentation"
description: "Traefik Proxy's HTTP middleware enforces the RFC 6455 client frame masking rule on WebSocket connections and rejects unmasked frames with a protocol-error close frame and a logged reason. Read the technical documentation."
---

The `webSocketMask` middleware enforces the WebSocket masking rule on the client-to-server
direction of upgraded connections.

RFC 6455 (section 5.1) mandates that **every frame sent by a WebSocket client is masked**: the
MASK bit of the second header byte must be set and the frame must carry a four-byte masking key.
A proxy that only forwards bytes never checks this rule, so a client — or a component that injects
frames into the tunnel — can send unmasked frames and have them accepted by the connection.

For every guarded connection the middleware keeps a connection/frame/mask state record: the frame
counter, the mask verdict of the current frame and the fragmentation state. Each frame header is
judged as soon as its fixed two bytes are read, before the extended length, masking key or payload
are decoded. A frame without the mask is rejected immediately: the connection receives a WebSocket
close frame with code `1002` (protocol error) whose payload states the reason, the rejection is
logged with the stable `reason` field and frame metadata, and the tunnel is torn down.

The check applies to every client frame, including data frames, continuation fragments of a
fragmented message and control frames (`ping`, `pong`, `close`). A masking key of `0x00000000` is
a valid key: only the MASK bit and the presence of the key are enforced, never the key value.
Server-to-client frames are not inspected or modified, because server frames are never masked.
Requests that are not WebSocket upgrades pass through untouched, so the middleware stays
composable with the rest of the chain.

## Configuration Examples

```yaml tab="Structured (YAML)"
http:
  middlewares:
    test-websocketmask:
      webSocketMask: {}
```

```toml tab="Structured (TOML)"
[http.middlewares]
  [http.middlewares.test-websocketmask.webSocketMask]
```

```yaml tab="Labels"
labels:
  - "traefik.http.middlewares.test-websocketmask.websocketmask=true"
```

```yaml tab="Kubernetes"
apiVersion: traefik.io/v1alpha1
kind: Middleware
metadata:
  name: test-websocketmask
spec:
  webSocketMask: {}
```

Then attach the middleware to the router that handles the WebSocket route:

```yaml tab="Structured (YAML)"
http:
  routers:
    ws-router:
      rule: "Host(`example.com`) && Path(`/ws`)"
      service: ws-service
      middlewares:
        - test-websocketmask
```

## Configuration Options

The masking requirement is fixed by RFC 6455 and is mandatory, so the middleware has no tunable
option. Enabling `webSocketMask` on a router turns the enforcement on for every WebSocket
connection matched by that router.

## Rejection Reasons

When a frame is rejected, the reason is emitted in three places: the returned read error, the
structured logs (fields `reason`, `remote_addr`, `frame_index`, `opcode`, `fragmented` and
`close_code`), and the WebSocket close frame payload.

| Reason           | Close code | Meaning                                                                 |
|:-----------------|:-----------|:------------------------------------------------------------------------|
| `missing_mask`   | `1002`     | A client-to-server frame had the MASK bit clear (RFC 6455 section 5.1). |

## Boundary Behavior

- **First frame masked, later frame unmasked**: frames are judged independently, so the later
  unmasked frame is rejected even after valid masked frames.
- **All-zero mask key**: a frame with the MASK bit set and key `0x00000000` is accepted.
- **Control frame without mask**: unmasked `ping`, `pong` or `close` frames are rejected.
- **Fragmented messages**: every start frame and continuation frame must carry its own mask; an
  unmasked continuation is rejected and the violation is attributed to that frame index.

## Middleware Chain Compatibility

Only WebSocket upgrade requests are intercepted; every other request is forwarded to the next
handler unchanged. The middleware wraps the hijacked connection and forwards the proxied bytes
unchanged for accepted frames, and its response writer implements `Unwrap` so
`http.ResponseController` keeps reaching the real writer for deadlines and flushing.
