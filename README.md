# Parcel tracker

Four small Spring Boot services that track parcels. They talk to each other only through Kafka, and each one owns its own PostgreSQL database.

| Service | Port | What it does |
|---|---|---|
| order-service | 8081 | `POST /orders` creates a parcel and publishes `ShipmentCreated` |
| tracking-service | 8082 | `POST /scans` takes courier scans, `GET /parcels/{id}` returns status and scan history |
| notification-service | 8083 | stores and logs one customer notification per status change |
| analytics-service | 8084 | `GET /stats` returns totals, deliveries, delays and average hours early |

## Architecture

```
                 shipments                      parcel-status
 order-service ─────────────┬──> tracking-service ─────────────┬──> notification-service
   (orders DB)              │      (tracking DB)               │      (notifications DB)
                            │          ^                       │
                            │          │ parcel-scans          │
                            │     POST /scans (couriers)       │
                            │                                  │
                            └──────────> analytics-service <───┘
                                           (analytics DB)
```

- **Order** writes the order row and a `ShipmentCreated` event to its `outbox` table in one transaction. A relay publishes outbox rows to Kafka every 500 ms and deletes them once Kafka acknowledges.
- **Tracking** creates the parcel when the shipment event arrives. `POST /scans` puts a `ParcelScanned` event on `parcel-scans`. The tracking consumer stores every scan in the history and updates the status only when the rules allow it. A real change goes out as `StatusChanged` on `parcel-status`, again through an outbox.
- **Notification** writes one notification per `StatusChanged` event and logs it. Real email sending is not implemented.
- **Analytics** keeps one summary row per parcel (expected and actual delivery time) and computes `/stats` from it.

All topics have 3 partitions and use the parcel ID as the key, so the events for one parcel stay in order.

### Reliability rules

- **No lost events:** order and tracking use a transactional outbox. Delivery to Kafka is at least once.
- **Duplicates are harmless:** tracking and notification record each event ID in `processed_event` and skip repeats. Analytics only does upserts. A courier can send a `scanId` so that a resent scan is recorded once.
- **Out-of-order scans:** a scan older than the last applied scan is kept in the history but does not change the status. `DELIVERED` is final.
- **Retries and dead letters:** a failing message is retried 5 times, 1 second apart, then published to `<topic>.DLT`. A scan for an unknown parcel ends up in `parcel-scans.DLT`.

## Run it

You need Docker. Java 21 is only needed for building and testing outside Docker.

```bash
docker compose up --build -d     # Postgres, Kafka and the four services
./demo.sh                        # creates a parcel and sends scans
docker compose logs notification-service
docker compose down -v
```

The services take a minute or so to start on a small machine. Wait until `curl localhost:8081/actuator/health` returns `UP` before running the demo.

The demo creates an order and sends a PICKED_UP scan twice (same `scanId`), then a DELIVERED scan, then a late IN_TRANSIT scan dated 2020. Expected result:

- the status is `DELIVERED`
- the history has three scans: the late one, PICKED_UP once, and DELIVERED
- `/stats` shows `total 1, delivered 1, delayed 0`, about 72 hours early (the default promise is 3 days)
- the notification log has two lines: PICKED_UP and DELIVERED

If `docker compose up --build` hangs on "Building", your Docker CLI is probably missing the buildx plugin and has fallen back to the classic builder. Install buildx, or build the images with `docker build --build-arg MODULE=<service> -t parcel-tracker-<service> .` and then run `docker compose up -d --no-build`.

## Tests

```bash
./mvnw verify
```

- Unit tests (`*Test`) cover the status rules.
- Integration tests (`integration-tests` module, `*IT`) start order-service and tracking-service in one JVM against real Kafka and PostgreSQL in Testcontainers. They cover the order to tracking flow, duplicate scans, out-of-order scans, `DELIVERED` being final, and a scan for an unknown parcel landing in `parcel-scans.DLT`. They need a running Docker daemon.

GitHub Actions runs `./mvnw verify` on every push and pull request.

## Project layout

```
common/                shared events, outbox, outbox relay, idempotency helper, Kafka error handling
order-service/         orders and the shipments outbox
tracking-service/      parcels, scans, status rules
notification-service/  notifications
analytics-service/     delivery stats
integration-tests/     Testcontainers tests across order and tracking
docker/init.sql        creates one database per service
```

Each service has its own config file (`<service>.yml`) and its own Flyway folder (`db/migration/<service>`), so several services can share one classpath in the integration tests.

## Not included

- Authentication on the HTTP APIs
- Real email or webhook sending
- Replaying messages from the dead-letter topics
- Integration tests for notification-service and analytics-service (they were checked with the demo only)
