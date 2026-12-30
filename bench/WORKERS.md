# Default worker comparison

Run `ROUNDS=5 bench/run.sh workers` after building `bench/dist/base` from upstream
`df63ca43a578967bf6e4227321d16d0eda8e6b8b`, `bench/dist/bench` from this fork, and
`bench/dist/bench-elysia` with Bun 1.5.0. [Build commands](../.github/workflows/workers.yml).

Both Moskito binaries run `serve` with 16 workers. The fork passes a boxed request
through the queues and coalesces worker notifications. A waking worker signals
another before running a potentially blocking handler if more work is queued.
On Linux the reactor also submits queued sends without waiting for a completion.

Linux 7.4.0, Ryzen 9 5900XT, Blood 0.0.25, Elysia 2.0.0-rc.13 AoT, Bun 1.5.0.
`SERVER_CPU=4 CLIENT_CPUS=5,6`. Five interleaved two-second rounds per case
after one second of warmup per server. The original `requests.lua` rotates IDs
on the typed JSON route. No database or logging. No reported socket or HTTP errors.

| Server | 64 connections, req/s | 1,000 connections, req/s | p99 at 1,000 |
| --- | ---: | ---: | ---: |
| Upstream | 167,179 | 81,697 | 20.6 ms |
| Fork | 218,166 | 113,277 | 15.1 ms |
| Elysia | 162,472 | 87,128 | 17.1 ms |

These are medians on a shared machine. The fork beat Elysia in five of five
rounds at 64 and three of five at 1,000. At 1,000 the fork ranged from 56,916
to 128,549 req/s. The median lead there needs confirmation under steadier load.

Raw rows: server, connections, requests/s, p99 ms, CPU µs/request, errors.

```text
Upstream|64|144793.65|2.56|5.1089|
Upstream|1000|57874.23|37.96|12.3549|
Fork|64|181639.16|2.09|4.30379|
Fork|1000|56916.17|25.12|12.3688|
Elysia 2 (Bun AoT)|64|121509.02|1.41|6.5483|
Elysia 2 (Bun AoT)|1000|87128.04|17.08|8.32281|
Upstream|64|179143.15|1.66|4.58202|
Upstream|1000|81697.12|18.78|9.28505|
Fork|64|230590.13|1.56|3.38008|
Fork|1000|81959.88|18.08|9.00559|
Elysia 2 (Bun AoT)|64|167228.21|1.32|4.72789|
Elysia 2 (Bun AoT)|1000|84550.90|19.53|8.49306|
Upstream|64|162495.36|1.84|4.98196|
Upstream|1000|80902.56|24.97|9.20376|
Fork|64|213279.37|2.33|3.37684|
Fork|1000|113534.36|15.07|6.36714|
Elysia 2 (Bun AoT)|64|162471.90|1.54|4.83674|
Elysia 2 (Bun AoT)|1000|91172.76|15.27|7.95171|
Upstream|64|180297.16|1.69|4.4645|
Upstream|1000|97494.13|19.04|7.82832|
Fork|64|218166.35|0.99|3.51336|
Fork|1000|128549.49|12.12|5.6383|
Elysia 2 (Bun AoT)|64|214075.53|0.92|3.6981|
Elysia 2 (Bun AoT)|1000|111727.93|15.87|6.51313|
Upstream|64|167178.52|2.43|4.734|
Upstream|1000|96806.68|20.56|7.82492|
Fork|64|256255.56|1.44|2.97355|
Fork|1000|113277.44|14.11|6.53277|
Elysia 2 (Bun AoT)|64|142705.34|2.22|5.07306|
Elysia 2 (Bun AoT)|1000|82388.85|30.12|8.86337|
```
