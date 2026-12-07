# Fault tolerance, local (pulsesync-backend#141)

These runs answer two questions for the fault-tolerant backend:
1. Does the stack keep working while one instance of a component is stopped, with no telemetry or alert lost?
2. What does fault tolerance cost compared with Phase 3 (`../phase3-local`)?

- **Backend:** the local compose stack at commit `cc3cadc`, which has every fault-tolerance change (#136–#140, #176–#178):
  - three Kafka nodes, with replication factor 3 and min ISR 2;
  - Redis with a replica and three Sentinels;
  - TimescaleDB as two Patroni nodes (synchronous standby) on a three-node etcd;
  - two copies each of Kong, ingest, persist, the workers, the alert service and the API, behind `lb` (HAProxy);
  - TLS on every connection.
- **When:** 2026-12-07.
- **Not covered here:** the same experiment on the GCP deployment, with each tier on its own VMs, is pulsesync-backend#164.

## Setup

- **Host:** the same one as Phase 3 (AMD Ryzen 5 8400F, 6 cores and 12 threads, 16 GB RAM, Docker Desktop on WSL2). The whole stack, the simulators and the recorders share it.
- **Load and recording:** N simulated devices each send one frame per second through Kong. A burst of 100 critical frames goes out 0.5 s apart, one per patient, from 30 s in, so it lasts 50 s. `alertwatch` records every alert on the `alerts` topic with its hop timestamps.
- **One recipient per alert:** `tools/seed-follower.sql` adds a test user following every simulated ward, with one push token. The alert service runs in dry run (no FCM key), so nothing is sent, but it logs each push with its alert's ID. That's what lets duplicate pushes be counted.
- **Clean start:** before each run, `fault.sh` waits for ingest to be idle and the workers' Kafka backlog to drain. It then forgets the simulated devices' heartbeat state, so devices left silent by an earlier run don't keep raising disconnect alerts.
  - These runs waited for a backlog of at most 100 records; the script now waits for 0. A frame consumed after the reset would recreate its device's state, but no run shows it: every run had 0 disconnect alerts for devices from earlier runs.
- **Baselines (`none-*`):** nothing stopped, on Phase 3's timeline: 130 s, with the burst at 30 s. Run at 100 and 1,000 devices, and at 5,000 over two simulator processes (`none-n5000x2`, Phase 3's `n5000x2`), last of all. The 5,000 run is last because it leaves 4,000 extra silent devices and a large backlog behind.
- **Failure runs (`<component>-n1000`):** 1,000 devices for 200 s. One instance is stopped 40 s in with `docker stop`, and stays stopped until the load ends (fail-stop). The burst spans the stop: about 20 critical frames go out before it, and the rest during and after it. The instances stopped:

  | Run | Stopped |
  |---|---|
  | `kafka` | `kafka-1`, the first bootstrap broker every client lists |
  | `redis` | the Redis primary, as Sentinel names it |
  | `postgres` | the Patroni leader |
  | `kong` | one of the two Kong copies |
  | `ingest`, `persist`, `workers`, `alerts`, `api` | one copy of that service |

  `docker stop` lets the instance shut down cleanly: ingest drains for its full 15 s; the rest take 0.3–3.5 s. Afterwards `fault.sh` restarts the instance and waits until the stack is whole and redundant again before the next run: every container healthy, plus each component's own check (for Kafka, every partition in sync; for Redis, a replica linked to the primary; for Patroni, a streaming standby).

  The failure runs were only done at 1,000 frames/s: 5,000 saturates this host even with nothing stopped (below), so a slowdown there couldn't be told apart from the failure's.

## Results

### One instance stopped, at 1,000 frames/s

What the columns count:
- **Frames failed:** the simulator's, over the whole run.
- **Stored:** frames TimescaleDB holds, against the frames ingest accepted.
- **Alerts lost:** the burst's critical frames that ingest accepted but that raised no alert.
- **Pushes:** duplicate pushes, and burst alerts never pushed.
- **False disconnects:** disconnect alerts for a device that was still sending.
- **Alerts in the 15 s after the stop:** the worst latency, sent → `alerts` topic, of the burst alerts whose frames were sent then (about 30 per run).

| Stopped | Frames failed | Stored | Alerts lost | Pushes: duplicate / missed | False disconnects | Alerts in the 15 s after the stop, worst | Redundant again |
|---|---|---|---|---|---|---|---|
| Kafka node | 0 | all | 0 | 0 / 0 | 0 | 674 ms | within 19 s |
| Redis primary | 0 | all | 0 | 0 / 0 | 0 | **11.5 s** (21 of 30 over 1 s) | within 17 s |
| Postgres primary | 0 | all | 0 | 0 / 0 | 0 | 77 ms | within 7 s |
| Kong | 0 | all | 0 | 0 / 0 | 0 | 2.1 s (1 of 30 over 1 s) | within 6 s |
| ingest | 0 | all | 0 | 0 / 0 | 0 | 236 ms | within 6 s |
| persist | 0 | all | 0 | 0 / 0 | 0 | 615 ms | within 6 s |
| workers | 0 | all | 0 | 0 / 0 | 0 | 200 ms | within 6 s |
| alerts | 249 (79 s after the stop, see Findings) | all | 0 | 0 / 0 | 0 | 322 ms | within 6 s |
| API | 0 | all | 0 | 0 / 0 | 0 | 279 ms | within 6 s |

**Redundant again** is the time from the restart until the stack had its spare again. It's checked every 5 s, so it's an upper bound. For Kong and the services, "redundant" means the restarted container is healthy; whether it rejoined `lb` or its consumer group isn't checked.

**Slow seconds.** A second is slow when its client round-trip p99 is over 281.70 ms, twice the `none-n1000` baseline's p99 of 140.85 ms, or when a frame failed. A failure run's seconds are counted from the stop, so none straddles it. That one limit applies to every run, so runs compare. Slow seconds after each stop (`summary.txt` lists every one):

| Stopped | Slowdown starting within 60 s of the stop | Other slow seconds after the stop |
|---|---|---|
| Kafka node | 0–1 s after (p99 305 ms) | 1 |
| Redis primary | 36–40 s after (p99 up to 2.6 s) | 27 |
| Postgres primary | none | 0 |
| Kong | 1–3 s after (p99 2.1 s) | 3 |
| ingest | none | 0 |
| persist | 1–3 s after (p99 up to 620 ms) | 23 |
| workers | 22–23 s after (p99 313 ms) | 4 |
| alerts | 7–8 s after (p99 340 ms) | 24 |
| API | none | 4 |

The baselines had 2 (`none-n100`) and 1 (`none-n1000`) slow seconds in 110 s. Read the column on the left with the right one in view: a run with many slow seconds far from the stop (Redis, persist, alerts) shows the host's own stalls, not the failure. One run per scenario can't show that a given cluster was caused by the stop.

### Baselines against Phase 3

| Run | Accepted frames/s | Client round trip p50 / p99 | Alert, sent → `alerts` topic, p50 / p99 | Alerts raised of 100 |
|---|---|---|---|---|
| `none-n100` | 100 | 6.5 / 52.7 ms | 11.5 / 50.9 ms | 100 |
| Phase 3 `n100` | 100 | 4.3 / 5.7 ms | 5.9 / 8.8 ms | 100 |
| `none-n1000` | 1,000 | 16.5 / 140.9 ms | 58.1 / 247.1 ms | 100 |
| Phase 3 `n1000` | 1,000 | 4.1 / 8.7 ms | 5.8 / 11.2 ms | 100 |
| `none-n5000x2` | 4,140 | 1,027 / 2,560 ms | 19.9 / 30.8 s (min 7.8 s) | **77** |
| Phase 3 `n5000x2` | 5,000 | 33 / 156 ms | 120 / 393 ms | 100 |

`none-n100` and `none-n1000` had no failed frames. `none-n5000x2` had 9; those timed out at the simulator after 5 s, but ingest had accepted them, and they're stored.

## Findings

- **Losing any one instance lost nothing.** In all nine failure runs:
  - **Alerts:** every critical frame of the burst raised its alert, including those sent just before the stop, while `docker stop` ran, and right after.
  - **Pushes:** every alert was pushed exactly once, with no duplicate and none missed. That held when an alert-service copy was the one stopped.
  - **Telemetry:** every frame ingest accepted is in TimescaleDB.
  - **Disconnects:** no device was reported disconnected while it was still sending.
  - **Restoring redundancy:** after the restart, the stack was redundant again within 6–19 s.
- **Losing the Redis primary delays alerts by up to 11.5 s.** In the 15 s after the stop, 21 of 30 burst alerts took over 1 s, against at most 206 ms before it.
  - **The shape:** a backlog draining. The first frame after the stop (sent 0.02 s in) was published before Redis was gone, in 119 ms. Alerts for frames sent from 0.2 s after the stop took 10–11.5 s, and the delay fell steadily for later frames, to under 0.1 s for frames sent about 12 s after the stop. Only 4 took 10 s or more.
  - **Where the time went:** in Kafka (ingested → consumed, up to 11.3 s), while the workers stopped consuming. Detection itself (consumed → detected) stayed under 130 ms for every burst alert.
  - **Why** (`redis-n1000/evidence.txt`, from the Redis, Sentinel and workers logs; times from the stop):
    - **0.7 s:** Redis exited.
    - **1.3 s:** the workers' first Redis call failed. They hold each batch until its Redis steps succeed, retrying meanwhile.
    - **5.7 s:** the first Sentinel marked the primary down, 5 s (`down-after-milliseconds`) after Redis exited.
    - **6.7–6.8 s:** the other two agreed (the first made the quorum of 2), and the failover began.
    - **7.9 s:** Sentinel switched to the replica, and both workers picked up the new primary at the same moment.
    - **7.9–9.9 s:** both workers were still waiting between retries. They back off between retries of a failed step, doubling the wait from 100 ms up to 5 s. workers-1's fifth failed write (7.6 s) was followed by a 1.6 s wait, and workers-2's sixth failed attempt (6.7 s) by a 3.2 s wait. So they resumed at about 9.2 s and 9.9 s, 1.3 and 2.0 s after the switch.
    - **9.2–10.9 s:** each worker's check that the replica held its batch waited 0.5 s, then reported that the primary had changed. So the worker processed the batch a second time on the new primary ("the Redis primary changed during the batch; writing it again"), in case writes were lost in the failover. The second pass's check waited another 0.5 s for a replica, but there was none left, so it committed without one.
    - Consuming then resumed, and the backlog drained over the next 1–2 s.
  - **So, after the 7.9 s it took Sentinel to fail over,** 2.5–3 s more came from the workers: 1.3–2.0 s of retry backoff, then about 1.1 s of replica checks and the second pass. The backoff cap is the bigger lever if this delay matters.
  - **Two alerts were published twice**, for two different reasons. Workers publish at least once, so the alert service has to absorb repeats:
    - **`eval-pat-00022`** (frame sent 0.02 s after the stop): published at 0.14 s, then again at 10.43 s by workers-2's second pass of its held batch (logged at 10.40 s).
    - **`eval-pat-00094`** (frame sent 36.1 s after the stop, long after the failover): published at 38.19 s and again at 38.92 s. At 38.2 s, during the host stall, both workers lost their Kafka consumer-group membership ("commit offsets failed", `UNKNOWN_MEMBER_ID`), so the batch's offsets weren't committed and it was delivered again. That has nothing to do with Redis: a long enough stall anywhere could cause it.
    - The alert service dispatched and pushed each alert once, so no duplicate reached anyone. No other run republished anything.
  - **Effect:** none of these alerts was lost, and none was late enough to be dropped (`WORKERS_ALERT_MAX_AGE` is 30 s). It's the one failure the alert path visibly feels.
  - **The round trip:** it didn't notice the failover itself (no slow seconds from 0 to 35 s after the stop), since ingest doesn't use Redis. Over the whole run, though, it had the highest p50 while stopped (64 ms, against 24 ms before; p99 394 ms, behind persist's 446 ms) and the most slow seconds. One run can't tell whether that was the host or the failure.
- **The other failures barely show in alert latency.**
  - In the 15 s after the stop, alerts stayed under 0.4 s for a stopped Postgres primary, ingest, workers, alerts or API copy, and under 0.7 s for a Kafka node or a persist copy.
  - **Kong:** one alert, whose frame went out just as Kong stopped, took 2.1 s. That was the same 2 s of slow requests the round trip shows below. The other 29 were unaffected.
  - In the client's round trip:
    - **Kong:** about 2 s of slow requests (p99 2.1 s) just after the stop, consistent with `lb` taking it out of rotation after two failed 1 s health checks (`inter 1s fall 2` in `infra/lb/haproxy.cfg`) and retrying meanwhile.
    - **Kafka node:** a single slow second at the stop.
    - **Postgres primary, ingest, API:** no slowdown near the stop at all.
- **The 249 refused frames in the alerts run came from `lb`, not from the stopped copy.**
  - **When:** 79.3–79.4 s after the stop, every frame for 72 ms got 503.
  - **The cause** (`alerts-n1000/evidence.txt`, `lb`'s log): `lb` marked the first Kong down at 10:36:03.232 and the second at 10:36:04.129, each after failing two 1 s health checks ("Layer7 timeout"). Then it logged "backend 'kong' has no server available!". The first Kong passed a check again at 10:36:04.237. The 503s fall between 10:36:04.131 and 10:36:04.203.
  - **What came before:** the simulator itself sent nothing for 1.97 s from 77.4 s after the stop, and requests in the seconds around then were slow everywhere (p99 up to 3.8 s). So the load generator stalled along with both Kongs, which points to the host. Nothing new had been stopped then; the alert service's copy had been down since the stop.
  - **Effect:** the local `lb` turns a short host-wide stall into a brief outage. In the cloud, Google's load balancer replaces it.
- **This host stalls by itself.** Some runs had many slow seconds far from their stop: Redis 27, persist 23, alerts 24, against 1–2 in the baselines. The persist run even had two slow seconds (2.8 and 2.2 s) 8 s *before* its stop, and the alerts run's simulator stalled for 2 s. These look like stalls across the whole host (Docker Desktop on WSL2, with about 30 containers and the simulators on 12 threads) rather than effects of the failures. Their cause wasn't investigated.
- **Fault tolerance costs a lot on one host.**
  - **At 1,000 frames/s:** the round trip's p99 went from 8.7 ms (Phase 3) to 141 ms, and alert latency from 5.8 / 11.2 ms to 58 / 247 ms (p50 / p99).
  - **Where the cost comes from:** every frame now goes through `lb` as well as Kong, and Kafka writes wait for 2 of 3 replicas. TimescaleDB commits wait for its synchronous standby, and twice as many service copies compete for the same 12 threads.
  - **At 5,000 frames/s,** the stack no longer keeps up on this host: the round trip reached 1 s at p50, and the simulators only got 4,140 frames/s accepted.
    - **The workers fell behind:** up to 283,000 records, so 99,853 frames reached them more than 30 s old. By design those raise no alert (`WORKERS_ALERT_MAX_AGE`).
    - **Burst alerts:** 23 of the burst's critical frames raised none, consistent with them being among those late frames (the metric doesn't name which frames were late). The other 77 alerts took 7.8–31.1 s.

    Phase 3's single-copy stack handled 5,000 frames/s with alerts in 0.4 s at p99. Higher loads belong on the cloud deployment (#164), where the tiers and the simulator have their own VMs.
- **An earlier version of these runs is superseded.** It started the burst 10 s after the stop, by when every failover was over, and its alerts had no recipient, so pushes weren't measured. That version showed a 7 s Postgres slowdown and an API stall that these runs don't reproduce, so both were most likely host stalls too.

## Limitations

- **One host:** as in Phase 3, every component, the simulators and the recorders share it. Part of the fault-tolerant stack's cost is more containers competing for the same CPUs, and the host's own stalls blur the latency results.
- **One run per scenario:** each is a single 200 s run, at a single load, with a single fail-stop: no crash mid-write, no network partition, no second failure. Each instance is stopped with `docker stop`, a clean shutdown; a crash (`docker kill`) could look different, especially for Patroni and Kafka.
- **Pushes are dry-run pushes:** the alert service doesn't contact FCM, so what's shown is that it pushes each alert once, not that a device receives it.
- **Slow seconds use one limit:** twice `none-n1000`'s p99. Whether a cluster was caused by the stop can't be told from one run; `summary.txt` lists every slow second, to judge by.
- **The Prometheus quantiles** in `summary.txt` are approximate, as in Phase 3 (interpolated within buckets), and its rates can be off when a stopped copy's series disappears mid-run.

## Files

- `summary.txt`: every run's summary. Each has `tools/analyze_fault.py`'s report, then `../phase3-local/tools/analyze.py`'s for the same run (Prometheus quantiles and rates, and each container's CPU and memory).
- For each run, `<run>/`:
  - **As in Phase 3:** `alerts.jsonl`, `prom.jsonl`, `window`, `burst.json`, `sim-stopped.txt` and `sim-cpu.txt` (see `../phase3-local/README.md`), and `stats.jsonl`, here only this stack's containers;
  - `fault.json`: what was stopped; when the stop was asked for and when `docker stop` returned (ns); when it was restarted and when the stack was redundant again;
  - `dispatched.txt`: every alert ID the alert service's copies logged as dispatched;
  - `pushes.txt`: every alert ID they logged a dry-run push for, one line per push;
  - `stored.json`: how many of the run's frames TimescaleDB holds;
  - `late.json`: the workers' frames too late to alert on, and their peak backlog, from Prometheus (`tools/late.sh`).
- The frame logs and process logs are kept out of git, under `logs/ft-local/<run>/`.
- `tools/`:
  - `fault.sh`: one run;
  - `analyze_fault.py`: its fault report;
  - `late.sh`: the workers' late frames and backlog;
  - `seed-follower.sql`: the test follower.

  The recorder is `../phase3-local/tools/alertwatch`.

## Reproducing

1. **In pulsesync-backend:**
   - Start the stack with `make up`, with `KAFKA_BENCH_PASSWORD` set in `infra/.env` (see `../phase3-local/README.md`). It must be on the default host ports: Prometheus 9090, Kong 8000, Kafka 9094/9096/9097. `fault.sh` acts on the compose project `make up` used (`COMPOSE_PROJECT_NAME` from the environment, else `infra/.env`), and refuses to run if that project doesn't own Prometheus's port.
   - Register the devices with `make seed-sim SIM_PREFIX=eval SIM_DEVICES=5000 SIM_WARDS=4` and `make seed-sim SIM_PREFIX=evalb SIM_DEVICES=2500 SIM_WARDS=4`.
   - Add the test follower: `docker compose -f infra/docker-compose.yml exec -T timescaledb-1 sh /etc/patroni/psql.sh -v ON_ERROR_STOP=1 -q < <this repo>/results/ft-local/tools/seed-follower.sql`.
   - Wait 30 s.
2. **Build the recorder** as Phase 3 does: `(cd results/phase3-local/tools && go build -o alertwatch/alertwatch ./alertwatch)`.
3. **From `results/ft-local`,** with `BACKEND` set to the backend checkout if it isn't next to this repo:
   ```sh
   tools/fault.sh none 100
   tools/fault.sh none 1000
   for c in kafka redis postgres kong ingest persist workers alerts api; do tools/fault.sh $c 1000; done
   PROCS=2 TAG=none-n5000x2 tools/fault.sh none 5000
   tools/late.sh none-* *-n1000
   ```
   - **Before each run:** `fault.sh` refuses to start unless every container (stopped ones included) is running and healthy, ingest is idle and the workers' backlog has drained.
   - **After each failure run:** it restarts the instance and waits until the stack is redundant again.
4. **Summarize a run** with `python3 tools/analyze_fault.py <run>`, plus `python3 ../phase3-local/tools/analyze.py <run> ../../logs/ft-local/<run>` for the Prometheus quantiles and CPU.
5. **Remove the test data afterwards:** the test patients as in `../phase3-local/README.md`, step 7, and the follower with `DELETE FROM staff WHERE uid = 'bench-follower'; DELETE FROM fcm_tokens WHERE user_id = 'bench-follower';` (its follows go with the staff row).
