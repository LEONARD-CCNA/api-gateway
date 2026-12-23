# api-gateway

A reverse proxy in Go that sits in front of your services and does the jobs none of them should have to repeat: checking API keys, limiting how fast each client can call, spreading requests over several servers, leaving out the ones that are down, and keeping logs and metrics. It uses only Go's standard library.

```text
                    ┌──────────── api-gateway ────────────┐
mobile app ──key──▶ │ route ▸ key ▸ rate ▸ pick a server  │ ──▶ orders :9001
reports    ──key──▶ │        logs and metrics             │ ──▶ orders :9002
                    └─────────────────────────────────────┘
```

## Try it

You need [Go 1.25](https://go.dev/dl/) or newer. The example settings expect two copies of a service, and there's a stand-in for one in `examples/echo`:

```bash
go build -o gateway ./cmd/gateway && go build -o echo ./examples/echo
./echo 127.0.0.1:9001 &
./echo 127.0.0.1:9002 &
./gateway run examples/gateway.json
```

Call it a few times with the `reports` client's key, which allows three requests at once and then one every two seconds:

```text
$ curl localhost:8080/orders/42 -H 'X-Api-Key: demo-key-reports'
{"client":"reports","path":"/42","served_by":"127.0.0.1:9002"}
$ curl localhost:8080/orders/43 -H 'X-Api-Key: demo-key-reports'
{"client":"reports","path":"/43","served_by":"127.0.0.1:9001"}

$ curl -i localhost:8080/orders/43 -H 'X-Api-Key: demo-key-reports'     # the fourth
HTTP/1.1 429 Too Many Requests
Ratelimit-Limit: 3
Ratelimit-Remaining: 0
Retry-After: 2
X-Request-Id: YORQDAIN4L77SSBG

{"error":"too many requests","request_id":"YORQDAIN4L77SSBG"}
```

Now stop one of the echo services and keep calling with `demo-key-mobile`. Every request still succeeds: a failed one is sent to the other server, and after three failures the dead server is left out until its health check passes again.

## What it does

- **Routes** by path prefix, longest first, with an optional method list. `strip_prefix` turns `/orders/42` into `/42` for the service.
- **API keys** come in `X-Api-Key` or `Authorization: Bearer`. The settings hold only a SHA-256 of each key. The key is removed before the request is passed on, and the service gets `X-Client-Name` instead.
- **Rate limits** are token buckets, one per client. Public routes can be limited by the caller's address.
- **Load balancing** goes to the healthy server with the fewest requests in hand.
- **Retries** only for methods that are safe to repeat (GET, HEAD, OPTIONS, PUT, DELETE). A POST is never sent twice.
- **Streams and WebSockets** pass straight through.
- **Limits** on body size and on how long a service may take, answered with 413 and 504.
- **Metrics** for Prometheus at `/metrics` on a separate admin address, and one JSON log line per request.
- **New settings without a restart**: send `SIGHUP`. If the file has a mistake, the old settings stay in use and the mistake is logged.

```text
gateway_requests_total{route="orders",client="reports",status="200"} 3
gateway_requests_total{route="orders",client="reports",status="429"} 1
gateway_retries_total{route="orders"} 3
gateway_upstream_up{route="orders",upstream="127.0.0.1:9001"} 0
gateway_upstream_up{route="orders",upstream="127.0.0.1:9002"} 1
```

## Settings

[examples/gateway.json](examples/gateway.json) shows everything in use. For each route:

| Field | Meaning | Default |
|---|---|---|
| `name`, `prefix` | what to call it, and the path it covers | required |
| `upstreams` | addresses of the servers behind it | required |
| `strip_prefix` | drop the prefix before passing the request on | `false` |
| `methods` | methods allowed | all |
| `public`, `public_rate` | needs no key; limit per caller address | `false`, none |
| `health_path`, `health_every` | page to check, and how often | none, `10s` |
| `timeout`, `retries` | longest wait, and extra tries | `30s`, `0` |

Make a key for a new client, and check a file before using it:

```bash
./gateway key
./gateway check gateway.json
```

Misspelt fields are errors, so a typo in `"public"` can't quietly open a route.

## How it's built

```text
internal/config    reads and checks the settings
internal/limit     token buckets
internal/pool      picks a server, tracks which are up
internal/metrics   counters and the Prometheus text format
internal/gateway   the proxy that joins them together
cmd/gateway        the command line, reloading and shutting down
```

## Limits worth knowing

- Counts live in memory, so two gateways side by side would each allow the full rate.
- It speaks plain HTTP. Put TLS in front of it, or run it behind a load balancer that has it. In that case public routes see the load balancer's address, not the caller's.

## Tests

```bash
go test -race ./...
```

They run the gateway against real HTTP servers and cover key checks, route permissions, header clean-up, `..` tricks in paths, limits per client, retries (and no retry for POST), dead and slow servers, body limits with and without a declared length, a stream arriving while it's still open, an upgraded connection, and reloading good and broken settings.

## Licence

MIT
