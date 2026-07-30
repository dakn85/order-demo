# Securities Order Demo

A small but real multi-channel system for acceptance testing. It deliberately separates command, event processing and read model:

```text
Order Desk UI → Order REST API → orders.created (Kafka / Avro)
                                  ↓
                    Execution simulator → orders.executed (Kafka / Avro)
                                  ↓
                            Order projection → REST read model → UI
```

The UI is an institutional execution-control workspace rather than a sample form: live market strip, operational KPIs, searchable order blotter, order ticket drawer, risk decisions and an Avro event-lineage inspector. The simulator covers three materially different paths: partial execution, complete fill and rejection above the EUR 250,000 desk limit.

## Run locally

```bash
docker compose up --build
```

Open `http://localhost:18080`. The REST command API is on `http://localhost:18081`, the read model on `http://localhost:18082`, Kafka on `localhost:19092` and the Redpanda Schema Registry on `http://localhost:18001`.

From the parent platform repository the same stack can be started without changing directories:

```bash
docker compose -f docker-compose.order-demo.yml up -d --build
```

The Kafka payload uses Confluent wire format (magic byte + schema id + Avro bytes). Each service registers the shared `OrderEvent` schema with Schema Registry; the simulator and projection decode the schema id before processing the record.

## GitHub split

This directory is intended to become the application repository, for example `knippqai/securities-order-demo`. Its acceptance contract lives in the sibling repository `../securities-order-acceptance` and must not be copied into this project. That separation is intentional: it exercises platform import of an external Gauge repository against an independently versioned application.
# order-demo
# order-demo
