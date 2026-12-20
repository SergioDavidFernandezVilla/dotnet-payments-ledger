# Local benchmark methodology

The measured environment was a Windows workstation with the ASP.NET Core 11
runtime and Grafana k6 1.0.0 running on the host. SQL Server 2022 Developer
and RabbitMQ 4.1 ran in local Docker containers. HTTP used loopback and all
transfer identifiers and amounts were synthetic.

## What the harness verifies

1. A warm-up sends 100 requests. Three measured bursts each send 1,000 new
   payment IDs using 20 k6 virtual users. Every burst drains before the next.
2. SQL verifies two entries with zero net per payment and one receipt per
   payment ID. HTTP request duration and rate come from k6. The separate drain
   clock starts before launching k6 and includes SQL verification.
3. A duplicate burst uses one payment ID for 1,000 identical submissions.
   The database retains one payment, two entries, and one receipt. Reusing
   the ID with a different amount returns HTTP 409.
4. With RabbitMQ stopped, another 200 requests commit and stay in the outbox.
   The harness verifies 200 payments, 400 balanced entries, 200 pending events
   and zero receipts before terminating the application process.
5. Restart RabbitMQ and the API while SQL Server remains running. The recovery
   clock includes both starts and polling until SQL shows 200 receipts and
   no outstanding events. It does not cover loss of the SQL Server volume.
6. Publish 100 more copies of the already recorded duplicate's message. Check
   that both ready and unacknowledged queue counts reach zero and that SQL
   still has one receipt for that payment.

## Delivery boundary

The publisher marks an event sent only after RabbitMQ confirms publication.
A crash between that confirmation and the SQL update can publish the event
again. The durable queue and persistent messages support restart recovery.
The receipt's primary key keeps the consumer effect idempotent. The benchmark
uses one API host and one broker node. It does not measure cross-host latency,
broker quorum recovery, or sustained production capacity.

[Raw measurements](results.json)
