---
title: "Traefik WebSocketAuth Documentation"
description: "Traefik Proxy's HTTP middleware keeps WebSocket connections authenticated after the handshake and closes them when their session expires or is revoked. Read the technical documentation."
---

The `webSocketAuth` middleware keeps the authentication of a WebSocket connection consistent
between the handshake and the message phase.

A WebSocket upgrade is authenticated once, at the handshake, and then stays open indefinitely.
If the underlying session expires or is revoked while the connection is established, the client
can keep exchanging messages. This middleware tracks every guarded connection and actively
closes it as soon as its session is no longer valid, sending a WebSocket close frame that states
the reason.

For each connection, the middleware maintains the session identifier, the remaining validity of
the session, and the timestamp of the last validation. Expiry is decided with a monotonic logical
clock (a tick counter), never with the wall clock, so it is unaffected by changes of the host
clock. Requests that are not WebSocket upgrades pass through untouched, which keeps the
middleware composable with the rest of the middleware chain.

## Configuration Examples

```yaml tab="Structured (YAML)"
http:
  middlewares:
    test-websocketauth:
      webSocketAuth:
        sessionHeader: Authorization
        sessionTTL: 5m
        revalidationInterval: 30s
        idleTimeout: 10m
```

```toml tab="Structured (TOML)"
[http.middlewares]
  [http.middlewares.test-websocketauth.webSocketAuth]
    sessionHeader = "Authorization"
    sessionTTL = "5m"
    revalidationInterval = "30s"
    idleTimeout = "10m"
```

```yaml tab="Labels"
labels:
  - "traefik.http.middlewares.test-websocketauth.websocketauth.sessionheader=Authorization"
  - "traefik.http.middlewares.test-websocketauth.websocketauth.sessionttl=5m"
  - "traefik.http.middlewares.test-websocketauth.websocketauth.revalidationinterval=30s"
  - "traefik.http.middlewares.test-websocketauth.websocketauth.idletimeout=10m"
```

```yaml tab="Kubernetes"
apiVersion: traefik.io/v1alpha1
kind: Middleware
metadata:
  name: test-websocketauth
spec:
  webSocketAuth:
    sessionHeader: Authorization
    sessionTTL: 5m
    revalidationInterval: 30s
    idleTimeout: 10m
```

## Configuration Options

<!-- markdownlint-disable MD013 -->

| Field      | Description                                                                                                                                                                                 | Default | Required |
|:-----------|:--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|:--------|:---------|
| <a id="opt-sessionHeader" href="#opt-sessionHeader" title="#opt-sessionHeader">`sessionHeader`</a> | Name of the request header carrying the session identifier, for example `Authorization`. A handshake without the header is rejected with `HTTP 401 Unauthorized`. | "" | Yes |
| <a id="opt-sessionTTL" href="#opt-sessionTTL" title="#opt-sessionTTL">`sessionTTL`</a> | Duration for which a session stays valid after its last successful validation. When it elapses with no successful revalidation, the connection is closed with close code `1008` (policy violation). | `1m` | No |
| <a id="opt-revalidationInterval" href="#opt-revalidationInterval" title="#opt-revalidationInterval">`revalidationInterval`</a> | Minimum duration between two checks of the session validator while data frames are received. A successful revalidation renews the session for a full `sessionTTL`. | `10s` | No |
| <a id="opt-idleTimeout" href="#opt-idleTimeout" title="#opt-idleTimeout">`idleTimeout`</a> | Duration after which a connection that received no frame is closed with close code `1001` (going away). A zero value disables the idle timeout. | `0` | No |

## Close Reasons

When the middleware terminates a connection, it writes the reason both in the close frame payload
and in the logs (as `close_reason`), together with the WebSocket close code (`close_code`).

| Reason                | Close code | Meaning                                                        |
|:----------------------|:-----------|:---------------------------------------------------------------|
| `handshake_rejected`  | `1008`     | The handshake was missing a valid session.                     |
| `session_expired`     | `1008`     | The session reached the end of its validity window.            |
| `session_revoked`     | `1008`     | The session validator reported the session as no longer valid. |
| `idle_timeout`        | `1001`     | No frame was received before the idle timeout elapsed.         |

## Middleware Chain Compatibility

Only WebSocket upgrade requests are intercepted; every other request is forwarded to the next
handler unchanged. Place the authentication middleware that actually establishes the session in
front of `webSocketAuth`, so the session is admitted before the upgrade reaches it. The middleware
wraps the hijacked connection without buffering or altering the proxied bytes, and it implements
`Unwrap` on its response writer so response-controller features (deadlines, flushing) keep working
with the rest of the chain.
