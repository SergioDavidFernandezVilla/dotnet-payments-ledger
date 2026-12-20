# .NET Payments Ledger

A local double-entry payment ledger in C# and ASP.NET Core. SQL Server
records a transfer, two balanced entries, and an outbox row in one
transaction. A RabbitMQ worker publishes events with broker confirmations.
The consumer commits one receipt per payment before acknowledging delivery.

This demo uses synthetic account identifiers and integer minor units. It
does not move real money, check balances, or provide production identity
or deployment controls. ASP.NET Core, SQL Server, and RabbitMQ are exposed
only to loopback on the test workstation.

## API

| Method and path | Behavior |
| --- | --- |
| `PUT /payments/{id}` | Accepts `{"from":"payer","to":"merchant","amountMinor":123}`. Returns 201 on first commit, 200 for an identical retry, and 409 if the ID is reused with different data. |
| `GET /verification?prefix=lab-example` | Counts payments, entries, unbalanced transfers, pending outbox events, and receipts for a synthetic prefix. |
| `GET /health` | Verifies that the API can connect to SQL Server. RabbitMQ availability is separate. |

## Local verification

| Measurement | Result |
| --- | --- |
| Distinct payments, three bursts at 20 k6 VUs | **3,000 payments, 6,000 entries, zero unbalanced payments** |
| HTTP throughput | **315.79 requests/s** median across runs |
| HTTP p95 | **120.327 ms** median across runs, 118.153–120.361 ms range |
| Repeated HTTP request | **1,000 submissions, one payment, two entries and one receipt** |
| Replayed RabbitMQ events | **100 additional deliveries, one recorded receipt** |
| Recovery after stopping RabbitMQ and terminating the API process | **200 of 200 receipts**, verified in **7.549 s** after restart began |

[Method and limitations](docs/benchmark.md) · [Raw measurements](docs/results.json)

## Reproduce

Use a local Docker Compose v2 engine, the .NET 11 SDK, Python 3.11 or newer, and
Grafana k6 1.0.0. Use an amd64 environment for the listed developer SQL image.
Review the SQL Server Developer terms before running the local lab. It is
configured for development and testing.

```sh
dotnet restore --locked-mode
dotnet build -c Release --no-restore --warnaserror
python bench/run.py --k6 /absolute/path/to/k6
```

The harness starts a uniquely named Compose project and the API on the host.
It generates throwaway credentials and stops its containers and process
after testing. Synthetic data volumes remain available for inspection.
Ports 15498, 15698 and 18771 must be free. No cloud account is needed.
