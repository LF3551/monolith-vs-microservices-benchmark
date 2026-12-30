# Monolith vs microservices: one checkout, built both ways

Code for the article [Monolith vs Microservices: One Checkout, Built Both Ways and Measured](https://www.alekseialeinikov.com/en/blog/topics/architecture/monolith-vs-microservices-2026-honest-trade-offs).

One Go program contains six modules of a small shop: catalog, pricing, recommendations, inventory, payments and the shop itself (orders and checkout). `ROLE=monolith` wires them together with function calls and one database transaction. Any other role starts one module as an HTTP service with its own database. The module code in [`shop/modules.go`](shop/modules.go) is the same in both cases.

## Run it

Needs Docker and Python 3.9 or newer.

```bash
docker build -t mvm-shop .
python3 run.py all        # or: latency | direct | leak | hang | kill
```

`all` takes about 25 minutes. Settings are in [`config.json`](config.json). Containers are named `mvm-*` and removed at the end. Results land in `results/`, which git ignores.

## Experiments

| Name | Question |
| --- | --- |
| `latency` | What does a product page (three reads) and a checkout (three reads, three writes) cost in one process and across six? Reads one after another or in parallel, with and without 1 ms of added delay per call |
| `direct` | One process with one connection pool against three processes with three pools that never call each other, which is the setup of arXiv 2608.15668 |
| `leak` | Recommendations leaks memory on every call until the container hits its limit. How many checkouts fail? |
| `hang` | Recommendations takes 3 seconds, with and without a 100 ms timeout. Then payments is down |
| `kill` | SIGKILL the process that runs the checkout 20 times under load, then compare orders, payments and reservations |

## Limits

- Everything runs on one Docker host. Calls between containers do not cross a real network.
- All databases live in one PostgreSQL server, so the database is not a separate failure domain.
- `payments` is a local table. A real payment provider sits outside every database transaction, in a monolith too.
- Go starts fast and uses little memory. Other runtimes will show larger memory and restart costs.
- The services have no saga, outbox or retries on purpose: the `kill` test counts what they would have to repair.

MIT license. To cite the work, see [`CITATION.cff`](CITATION.cff).
