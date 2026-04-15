# Astra Relay v0.1

`astra-relay` is a minimal internet relay for the Astra protocol.
It is intentionally **dumb**:

- it stores public bundles,
- keeps WebSocket connections for online users,
- forwards already-encrypted protocol packets,
- queues packets for offline users.

It does **not** decrypt messages.
It does **not** derive keys.
It does **not** own client identity.

## Features

- `POST /v1/bundles/:user_id` — publish a bundle
- `GET /v1/bundles/:user_id` — fetch a bundle
- `GET /v1/ws?user_id=<user_id>` — connect a client WebSocket
- offline queue in memory
- automatic delivery of queued packets on reconnect
- JSON wire frames for quick debugging

## Quick start

```bash
cargo run
```

Server listens on `0.0.0.0:8080` by default.
You can override it:

```bash
ASTRA_BIND_ADDR=127.0.0.1:3000 cargo run
```

## HTTP API

### Publish bundle

```bash
curl -X POST http://127.0.0.1:8080/v1/bundles/alice \
  -H 'content-type: application/json' \
  -d '{"bundle_b64":"QUJDREVGRw=="}'
```

### Fetch bundle

```bash
curl http://127.0.0.1:8080/v1/bundles/alice
```

### Health check

```bash
curl http://127.0.0.1:8080/healthz
```

## WebSocket frames

### Client -> server

```json
{
  "type": "send_packet",
  "to": "bob",
  "kind": "session_init",
  "packet_b64": "BASE64_ENCODED_ASTRA_PACKET"
}
```

```json
{
  "type": "ping",
  "nonce": "123"
}
```

### Server -> client

```json
{
  "type": "connected",
  "user_id": "alice",
  "queued_delivered": 0
}
```

```json
{
  "type": "packet",
  "from": "alice",
  "to": "bob",
  "kind": "encrypted_message",
  "packet_b64": "BASE64_ENCODED_ASTRA_PACKET",
  "queued": false,
  "queued_at_ms": 1730000000000
}
```

```json
{
  "type": "ack",
  "message": "packet accepted for bob"
}
```

## How to use it with your Astra client

Your client should do this:

1. Generate local Astra keys and bundle.
2. `POST` the bundle to the relay.
3. Open a WebSocket with `user_id`.
4. Fetch the peer bundle over HTTP.
5. Build `SessionInit` locally.
6. Send `SessionInit` as `packet_b64` over WebSocket.
7. When a `packet` frame arrives, decode base64 and hand it to your Astra session code.

The relay never sees plaintext, only base64-encoded binary protocol packets.

## Docker

```bash
docker build -t astra-relay:0.1 .
docker run --rm -p 8080:8080 astra-relay:0.1
```

## Docker Compose + Caddy

Edit `deploy/caddy/Caddyfile` and replace `astra.example.com` with your real domain.
Then:

```bash
docker compose up -d --build
```

## Files

- `src/main.rs` — relay implementation
- `Dockerfile` — production-ish image
- `docker-compose.yml` — relay + Caddy
- `deploy/caddy/Caddyfile` — TLS and reverse proxy

## Known limitations

- in-memory storage only
- packets disappear if relay restarts
- no authentication
- no rate limiting
- no persistence
- no message TTL

That is intentional for v0.1.
