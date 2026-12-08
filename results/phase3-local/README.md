# Phase 3 local evaluation

Load and alert-latency runs against the backend's local compose stack (`make up` in pulsesync-backend at commit `8033bed`), run on 2026-11-10 for the Phase 3 intermediate report. They're a baseline for the distributed experiments (#2–#4), not a substitute for them.

## Setup

- **Host:** AMD Ryzen 5 8400F (6 cores, 12 threads) and 16 GB RAM, under Docker Desktop on WSL2. The whole stack runs on this one host, with the simulator and the measuring tools:
  - Kong 3.9.4;
  - ingest, persist, workers and the API, one instance of each;
  - Kafka (12 telemetry partitions), Redis and TimescaleDB.
- **Load:** N simulated devices, each sending one frame per second through Kong. 30 s into each run, 100 critical frames go out 0.5 s apart, one per patient (SpO2 82–86 %, below the default instant SpO2 < 90 critical rule), so none is suppressed as a repeat. Each run lasts 130 s. Rates and client round trips leave out the first 20 s. With more than 1,000 devices per simulator, `run.sh` first ramps up for 30 s (`SIM_RAMP`, #16): each device's first frame comes at a random point in the ramp, so the simulator doesn't open thousands of connections at once. The run, the burst, the steady part and the Prometheus window then start after it. The runs committed here had no ramp.
- **Alert timing:** each alert carries the hop timestamps of its triggering frame:
  - `sent_at`, from the simulator;
  - `ingested_at`, from ingest;
  - `consumed_at` and `detected_at`, from the workers.

  `tools/alertwatch` adds the time it read the alert from the `alerts` topic and, given a Firebase ID token, the time the alert arrived on the API's live feed through Kong (`ws://localhost:8000/v1/live` by default, subscribed to the run's wards, as the dashboard is). All the clocks are the same host's, so the hop times need no clock-offset correction.

## Results

Client round trips are over every frame sent in the steady part of the run (11,000 to 550,000 frames). Alert latencies are over the burst's alerts, one per critical frame: 100 per run except `n5000` (35), so a p99 is close to the largest value. These runs had no other alerts.

| Run | Devices | Accepted frames/s | Failed / 429 | Client round trip p50 / p99 | Alert, sent → `alerts` topic, p50 / p95 / p99 |
|---|---|---|---|---|---|
| `n100` | 100 | 100 | 0 / 0 | 4.3 / 5.7 ms | 5.9 / 6.9 / 8.8 ms |
| `n1000` | 1,000 | 1,000 | 0 / 0 | 4.1 / 8.7 ms | 5.8 / 8.4 / 11.2 ms |
| `n5000` | 5,000 (1 simulator process) | 2,718 | 0 / 0 | 1,878 / 2,039 ms | 21.6 / 69.9 / 75.0 ms (35 alerts) |
| `n5000x2` | 5,000 (2 simulator processes) | 5,000 | 0 / 0 | 33 / 156 ms | 120 / 353 / 393 ms |

**Alert to the dashboard** (`n1000ws`): 1,000 devices, with the live feed subscribed to 4 wards (5,000 patients), so it also carried about 1,000 telemetry frames per second. All 100 alerts arrived. During this run another simulator was also sending 100 frames/s, from 100 devices in the `sim-ward-*` wards, so ingest accepted 1,100 frames/s (Prometheus, in `summary.txt`). The live feed wasn't subscribed to those wards, so they didn't add to its traffic, but they did add 10 % to the load on Kong, Kafka, the workers and persist. That's part of why this run's hops are slower than in `n1000` (ingested → consumed p95: 8.1 ms against 4.2 ms). `run.sh` now waits for ingest to go quiet before a run, and refuses to start if other frames keep arriving.

| Hop | p50 | p95 | p99 |
|---|---|---|---|
| Sent → ingested (Kong, ingest) | 0.9 ms | 3.1 ms | 3.7 ms |
| Ingested → consumed (Kafka → workers) | 3.1 ms | 8.1 ms | 11.7 ms |
| Consumed → detected (rules engine) | 0.6 ms | 1.0 ms | 1.5 ms |
| Detected → on the dashboard WebSocket (alerts topic, API, Kong) | 2.8 ms | 4.8 ms | 8.7 ms |
| **Sent → dashboard WebSocket** | **7.4 ms** | **16.0 ms** | **23.3 ms** |

**Kong's added latency**, measured separately in pulsesync-backend (`infra/README.md`, #25), is about 0.75 ms at p50 and under 1 ms at p99 for an API request.

## Findings

- **No frame was lost or refused.** Ingest accepted every frame at 100, 1,000 and 5,000 frames/s. Persist stored them, and the workers windowed them, at the same rate. No frame was rejected or rate-limited.
- **Up to 1,000 devices, an alert reaches the alerts topic in about 6 ms (p50), and the dashboard in about 7 ms.** Kafka's hop to the workers is the largest part.
- **At 5,000 frames/s the single workers instance is the limit.** Its consume delay reaches about 400 ms at p99 (Prometheus `workers_consume_delay_seconds`), its batch time 186 ms, and Redis peaks at 66 % CPU. Alerts still arrive within 0.4 s at p99. Scaling out the workers is what Experiment 2 (#3) measures.
- **One simulator process tops out at about 2,700 frames/s.** In `n5000`, the critical frames reached ingest in 11 ms (p50), but the client's round trips were about 1.9 s: the process was CPU-bound handling responses. Only 35 of the 100 critical frames went out before it stopped (`critical_sent` in `n5000/sim-stopped.txt`). Split over two processes, each at about 90 % CPU, it reached 5,000 frames/s. Loads above about 2,500 devices need several processes or machines, which the distributed Locust setup in #3 provides.
- **Kong's CPU use grows with request rate:** about 1 core at 1,000 frames/s and about 3 cores at 5,000.
- **Outliers:** in `n1000`, 4 of about 130,000 frames had round trips of about 4 s, all at the same moment, 110 s into the run. They weren't investigated.

## Limitations

- Every component shares one host's CPUs, including the load generator, so there's no network latency between them and they compete for the same cores.
- Each run is a single 130 s run, with no repeats.
- The Prometheus quantiles in `summary.txt` are interpolated within histogram buckets, so they're approximate. The bounds come from pulsesync-backend's `internal/*/metrics.go`:
  - `workers_batch_duration_seconds`: from 0.5 ms;
  - ingest, persist, and the workers' consume and detect delays: 1, 2, 5, 10 ms and up;
  - `api_live_delay_seconds`: from 5 ms.

  A quantile that is exactly q × 5 ms (such as `api_live_delay_seconds` in `n100`: 2.50, 4.75 and 4.96 ms) only means every observation was under 5 ms. The alert hop times come from timestamps instead, and are exact.
- `n1000ws` carried 100 frames/s of other load (see Results).

## Running against the GCP deployment

pulsesync-backend's `make cloud-up` (#15) creates a sim VM next to the deployment, in the same region, so the load doesn't cross a home connection and its clock is synced by Google's metadata server. `cloud-up` also registers the `eval` (5,000) and `evalb` (2,500) devices and the `bench` Kafka user (pulsesync-backend#179).

1. **Set up the sim VM** from your machine, in this repo's root, with this repo's changes committed (the VM gets `HEAD`) and pulsesync-backend checked out next to it: `results/phase3-local/tools/setup-sim-vm.sh`. It's safe to re-run. It:
   - installs git, uv (checked against its release's SHA-256) and, through uv, Python, then the simulator with `uv sync --locked`;
   - gets pulsesync-schemas from a copy of the backend repo made on your machine, so the VM holds no GitHub credential;
   - copies alertwatch, built on your machine;
   - maps the Kafka nodes' names, `kafka-1` to `kafka-3`, to the data VM in `/etc/hosts`;
   - pipes the fleet's API key, `bench`'s password and the Kafka CA from the data VM into `~/.pulsesync/` on the sim VM, readable only by you, never displayed;
   - writes `~/.pulsesync/cloud.env` with `run.sh`'s settings for the deployment: the load balancer's `https://` and `wss://` URLs, Prometheus on the data VM's private address, the Kafka brokers, the files above, and `STATS=prometheus`.
2. **On the sim VM** (`gcloud compute ssh pulsesync-sim --zone us-east1-b --project pulsesync-48c25 --tunnel-through-iap`):
   ```sh
   cd ~/pulsesync-sim-bench/results/phase3-local
   set -a; . ~/.pulsesync/cloud.env; set +a
   TAG=gcp-n1000 tools/run.sh 1000
   ```
   Give each cloud run a `TAG` of its own: the local results committed here (`n100`, `n1000`, …) come with the repo, and `run.sh` never writes over a run. Runs of over 1,000 devices per simulator ramp up for 30 s first (`SIM_RAMP`; set it to 0 for none): without it, 5,000 devices opening connections to the load balancer at once timed out for the first ~40 s (#16). The results land in `~/pulsesync-sim-bench/results/phase3-local/<TAG>` on the VM; copy them back with `gcloud compute scp --recurse`.
3. **For the live feed,** get a staff user's token on your machine (pulsesync-backend's `scripts/firebase-token.sh`), copy the token file into `~/.pulsesync/` on the sim VM (only you can read that directory; elsewhere, `chmod 600` it), pass it as `run.sh`'s second argument, and delete it after the run. It's valid for an hour. `LIVE_ORIGIN` is the hosted dashboard's, which the deployment's API allows.
4. **After each run,** once the backlog has drained (the workers' consumer lag back to 0 in Grafana, a few seconds after the run), clear the devices' heartbeat state on the data VM (see `tools/clear-heartbeats.sh`'s header for the commands). Cleared earlier, frames still in the backlog would record the devices again.

**The fleet's rate limit counts per app VM:** each app VM's Kong enforces `SIM_FLEET_RATE_LIMIT` (20,000 frames/s) with its own counters, so with the load balancer spreading the fleet over both, it gets up to 40,000/s in all, and 20,000/s while one app VM is down. Note this in results from the deployment.

**First runs at 5,000 frames/s (2026-12-07, `PROCS=2`, 2 × e2-standard-4 app VMs), not yet at the target:**

| Run | Backend | Accepted (frames/s) | Failures | Bottleneck |
| --- | --- | ---: | --- | --- |
| 1 | as created | ~560 | logging errors | each simulator's open-file limit of 1,024 for 2,500 connections; `run.sh` now raises it |
| 2 | as created | ~230 | client timeouts (5 s) | Cloud NAT's 64 ports per VM, which hold only about 64 connections from the sim VM to the load balancer |
| 3 | NAT ports raised to up to 16,384 per VM | 1,538 | 503 from the load balancer | Kong's 1,024 connections per worker (its open-file limit on the VMs) |
| 4 | Kong at 16,384 connections per worker (pulsesync-backend `fix/cloud-nat-ports`) | 1,014 | client timeouts, some 503 and 504 | Kong's rate limiting timing out on its Redis (`failed to connect to Redis: timeout`, `failed to get usage`), and Kong's connections to ingest timing out |

The backend behind Kong kept up throughout: in run 4, ingest's produce p99 was 88 ms, Kafka to workers p99 197 ms, and no app service passed 45% CPU. Each simulator used about 55% of a core.

**After Kong's fixes (pulsesync-backend#190) and the ramp-up (#16): about 4,000 frames/s, limited by the data VM.** These runs used 2 × e2-standard-8 app VMs and one e2-standard-8 data VM. They aren't committed here; they're on the sim VM.

| Run | Backend | Accepted (frames/s) | Windowed by the workers (frames/s) | Kafka → workers p99 |
| --- | --- | ---: | ---: | ---: |
| `gcp-n5000x2-190f` | #190, no ramp | 4,266 | 3,860 | 11.9 s |
| `gcp-n5000x2-195a` | main after #190, 30 s ramp | 4,522 | 3,987 | 14.2 s |

Ingest now keeps up, but the stream workers fall behind at about 3,900–4,000 frames/s (pulsesync-backend#195), and their Kafka backlog grows for the whole run. The limit is the data VM's 8 vCPUs, not the workers, whose CPU stays near 31%:

- Kafka's three brokers use 3.4–4.4 vCPUs between them.
- Redis's single main thread is full. It spends about 70% of its time on client I/O, mostly sending window readings back for the rule checks.
- TimescaleDB uses about 0.5 vCPU.

Two changes were tried and dropped; the measurements are on #195:

- **Redis I/O threads** moved that I/O onto other cores, which Kafka needed.
- **Computing the window averages in Redis** with a Lua script cost Redis more CPU than sending the readings had.

Reaching 5,000 frames/s needs either a bigger data VM (the project's CPU quota is full) or rule checks that don't read windows back from Redis.

**Load sweep (#20, 2026-12-07):** one run at each target rate on the GCP deployment (main after pulsesync-backend#196, `PROCS=2`, tags `gcp-sweep-<N>`), with the sim devices' heartbeats cleared after each. The runs of over 1,000 devices per simulator ramped up for 30 s. Rates are over the steady part; latencies are for the 100 critical burst frames (fewer when the simulators fell behind); client errors are requests that timed out (5 s).

| Target (frames/s) | Accepted (frames/s) | Windowed by the workers (frames/s) | Kafka → workers p50 / p99 | Sent → alert published p50 / p99 | Client errors |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1,000 | 990 | 991 | 13 / 95 ms | 25 / 127 ms | 1.3% |
| 2,000 | 1,997 | 1,998 | 35 / 90 ms | 59 / 125 ms | 0.3% |
| 3,000 | 2,962 | 2,960 | 112 / 271 ms | 177 / 438 ms | 0.2% |
| 4,000 | 3,251 | 3,264 | 108 / 340 ms | 211 / 656 ms | 1.8% |
| 5,000 | 3,548 | 2,929 | 3.8 / 20.4 s | 4.5 / 20.9 s | 2.7% |

**The knee is between about 3,250 and 3,550 frames/s.**
- **Up to about 3,250 frames/s,** the workers keep pace with ingest. Kafka → workers stays under 350 ms at p99, and a critical frame's alert is published within 0.7 s at p99.
- **At about 3,550 frames/s,** the workers fall behind: they window 2,929 frames/s, their backlog grows for the whole run, and alerts wait up to 21 s in Kafka. 5 of the 50 critical frames' alerts hadn't been published when the recording ended. That's the data-VM limit above.
- **The limit varies between runs.** The single runs above windowed 3,860–3,990 frames/s before falling behind; this sweep's last run, after four others, windowed less.
- **The simulators sent less than the target at 4,000 and 5,000.** Each simulated device waits for a reply before its next frame, so slower replies and timeouts lower its rate (#18). Latency stays flat in the tens to low hundreds of milliseconds until the knee, then jumps by two orders of magnitude.

**One app VM against two (#22, 2026-12-07):** the same load with both app VMs (e2-standard-8), and with app-2's app services stopped (`docker compose --profile app stop`) so the load balancer and the Kafka consumer groups used only app-1. Main after pulsesync-backend#196, `PROCS=2`, one run each, heartbeats cleared after each, app-2 restarted afterwards. Each app VM's CPU is the mean of `docker stats` samples taken through the run (100% is one vCPU, of 800%). Latencies are for the 100 critical burst frames.

| Run | App VMs | Target (frames/s) | Accepted (frames/s) | Windowed by the workers (frames/s) | Kafka → workers p50 / p99 | Sent → alert published p50 / p99 | Client errors |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `gcp-scale-2vm-3000` | 2 | 3,000 | 2,977 | 2,986 | 113 / 505 ms | 186 / 697 ms | 282 (0.06%) |
| `gcp-scale-1vm-3000b` | 1 | 3,000 | 3,000 | 2,975 | 685 / 1,924 ms | 1,003 / 2,319 ms | 66 (0.02%) |
| `gcp-scale-1vm-2000` | 1 | 2,000 | 1,962 | 1,965 | 29 / 179 ms | 49 / 283 ms | 3,946 (1.6%) |

| Run | App VM | Total | Kong | ingest | api | workers | persist |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `gcp-scale-2vm-3000` | app-1 | 365% | 178% | 59% | 56% | 45% | 24% |
| `gcp-scale-2vm-3000` | app-2 | 431% | 220% | 68% | 63% | 47% | 25% |
| `gcp-scale-1vm-3000b` | app-1 | 543% | 307% | 83% | 53% | 70% | 27% |
| `gcp-scale-1vm-2000` | app-1 | 435% | 229% | 64% | 42% | 65% | 31% |

The totals include the smaller containers (alerts, Kong's Redis, the exporters).

- **Two app VMs split the load about evenly:** 46% and 54% of the app tier's CPU, with each VM's Kong, ingest and workers doing about half the work.
- **One app VM passes 3,000 frames/s through, but too slowly.** Ingest accepts every frame and the workers window them all, but Kafka → workers rises to 1.9 s at p99, and a critical frame's alert takes 2.3 s at p99, against 0.7 s with two VMs. Its one workers copy reads all 12 partitions, and its Kong uses about 3 vCPUs.
- **One app VM keeps up at 2,000 frames/s,** with alerts within 0.3 s at p99. Its client errors were timeouts while 1,000 devices per simulator connected at once, with no ramp-up, as in the sweep's 1,000 frames/s run.
- **So the second app VM raises the capacity** at which alerts stay under 1 s at p99, from between 2,000 and 3,000 frames/s to about 3,250 frames/s, the sweep's knee, where the shared data VM limits it. A third app VM wouldn't help until the data VM does, and the CPU quota doesn't allow one.

A first one-VM run at 3,000 was invalid and isn't reported: `docker compose stop` without `--profile app` left app-2's app services running.

**Dropped frames (#24):** every frame each GCP run's simulators sent, matched by device, `seq` and `sent_at` with the rows persist stored in TimescaleDB (`tools/export-stored.sh`, then `analyze.py`). Over the whole run, ramp-up included.

| Run | Accepted (202) | Stored | **Dropped** (accepted, not stored) | Timed out at the client, but stored |
| --- | ---: | ---: | ---: | ---: |
| `gcp-sweep-1000` | 119,737 | 119,737 | **0** | 0 |
| `gcp-sweep-2000` | 254,607 | 254,607 | **0** | 0 |
| `gcp-sweep-3000` | 430,115 | 430,115 | **0** | 14 |
| `gcp-sweep-4000` | 450,583 | 450,583 | **0** | 246 |
| `gcp-sweep-5000` | 492,312 | 492,312 | **0** | 336 |
| `gcp-scale-2vm-3000` | 433,713 | 433,713 | **0** | 3 |
| `gcp-scale-1vm-3000b` | 435,988 | 435,988 | **0** | 0 |
| `gcp-scale-1vm-2000` | 235,215 | 235,215 | **0** | 0 |

- **No accepted frame was lost,** about 2.85 million in all, including at 5,000 frames/s, where the workers fell behind: their backlog waits in Kafka, and persist stored every frame.
- **Some frames that timed out at the client were stored anyway:** up to 336 in a run, at 4,000 and 5,000 frames/s. Ingest wrote them to Kafka, but its reply came after the simulator's 5 s timeout. If a device resent such a frame, with the same `seq` and `sent_at`, persist would ignore the copy (`ON CONFLICT DO NOTHING`), so it would still be stored once.
- **Every stored row matched a frame,** so no row was stored twice or from outside the run.

**Against Experiment 2's targets (#3):**

| Target | Result |
| --- | --- |
| Zero dropped messages | **Met.** No accepted frame was lost in any GCP run, up to 5,000 frames/s (above). |
| Under 0.01% errors | **Met locally, not on GCP.** The local runs had no errors up to 5,000 frames/s (`n5000x2`). The GCP runs had 0.02–2.7% (#20 and #22's tables), 0.06% with both app VMs at 3,000 frames/s. |

- **Every GCP error was a client timeout** (no reply within 5 s), not a refusal: the runs had no 4xx or 5xx replies. Some of those frames arrived anyway: up to 336 per run were stored.
- **Below the knee, most timeouts came in the first 20 s of runs without a ramp-up,** while 1,000 devices per simulator connected at once (runs of up to 1,000 devices per simulator don't ramp up). That covers 99% of the timeouts at 1,000 frames/s (1.3%) and at 2,000 (0.3%), and 95% in the one-VM run at 2,000 (1.6%). With a ramp-up, at 3,000 frames/s, the rate was 0.02–0.2%. As the load rises, so does the simulators' round trip (#18).
- **Past the knee** (4,000 and 5,000 frames/s: 1.8% and 2.7%), the data VM's CPU is the limit as well (pulsesync-backend#195).
- **At 10,000 devices,** the target's load, there's no result: the deployment's limit is 3,250–3,550 frames/s, and the CPU quota leaves no room for a bigger data VM.

## Experiment 1: alert latency to the phone (#2, #26)

Experiment 1 measures the time from a critical frame being sent to its push arriving on a phone: p99 at most 800 ms, over 1,000 critical frames, with the FCM share broken out. The runs above stop at the backend's last hop. This part adds the phone, using the mobile app on an Android emulator against the GCP deployment.

**Why an emulator.** FCM's delivery is real: the push goes through Google's servers to the emulator's Play services, as to a phone. The emulator's clock follows the host's, so `tools/clock-offsets.py` can measure its offset from the backend's clocks directly; a phone's would have to be estimated. Its limits, for the results:
- it isn't a phone, so there's no power saving to delay a push;
- it has no mobile network: the push arrives over the host's connection.

**Results (`gcp-exp1`, 2026-12-08): the target is met.**

| Hop | p50 | p95 | p99 | max |
|---|---:|---:|---:|---:|
| Sent → ingested (Kong, ingest) | 3.5 ms | 5.8 ms | 12.1 ms | 43.2 ms |
| Ingested → consumed (Kafka → workers) | 21.2 ms | 58.7 ms | 94.8 ms | 182.2 ms |
| Consumed → detected (rules) | 3.9 ms | 14.8 ms | 20.2 ms | 24.4 ms |
| Detected → dispatched (alerts topic → alert service) | 10.4 ms | 43.0 ms | 94.8 ms | 131.4 ms |
| **Dispatched → received (FCM → the app)** | **115.9 ms** | **145.3 ms** | **368.4 ms** | **1,179.3 ms** |
| **Sent → received on the phone** | **160.8 ms** | **250.7 ms** | **424.9 ms** | **1,245.1 ms** |

- **Against the target:** p99 425 ms, against 800 ms. Every one of the 1,000 critical frames raised its alert, and the app received and reported every push: 1,000 of 1,000 receipts, all foreground deliveries.
- **FCM is most of it:** 71% of the mean end to end. The backend's own hops, from sent to dispatched, took 42 ms at p50, 160 ms at p99 and 235 ms at most. The tail is FCM's: 2 pushes took over 1 s, the slowest 1.2 s (`exp1-latency.svg`).
- **The clocks:**
  - Before the run, the emulator was 213 ms ahead of its host, and the host 104 ms ahead of time.google.com. After it, 237 ms and 113 ms.
  - `received_at` is corrected by their mean, −334 ms. What's left is within ±36 ms: half the before–after spread plus the larger measurement's error (`clock.jsonl`).
  - Uncorrected, the end-to-end p50 would read about 0.5 s.
- **The run:** 1,000 devices in one simulator, 1,000 frames/s (all accepted in the steady part), and the burst of 1,000 critical frames, one every 0.5 s, from 30 s in. The app ran on the Android emulator, on the same Windows machine (WSL2), signed in as a test staff account (a viewer) that followed the four `eval` wards.
  - The API refused no receipts: `api_receipts_capped` has no series, so it was never counted.
  - 105 receipts from a short smoke test earlier in the hour counted towards the account's cap too.
- **Limits:** an emulator, not a phone, on the host's home connection. There was no power saving, and no mobile network. A phone that has been idle in a pocket could take longer to wake for a push.
- **Files:** `gcp-exp1/`:
  - `exp1.txt`: `exp1.py`'s summary;
  - `exp1.csv`: each burst alert's times and hops;
  - `exp1-latency.svg` and `exp1-hops.svg`;
  - `clock.jsonl`;
  - `summary.txt`: `analyze.py`'s report;
  - as for the other runs, `prom.jsonl`, `window`, `burst.json` and `sim-stopped.txt`.

  `receipts.csv` is kept out of git. The frame logs stay on the sim VM.

**Setup.**
1. **The emulator,** on the machine with Android Studio (on Windows, not under WSL2): a device with a Google Play system image, signed in to a Google account so FCM works.
2. **The app,** from pulsesync-mobile, as a debug build pointing at the deployment: `flutter run --debug --dart-define=API_BASE_URL=https://<load balancer>.sslip.io` (the load balancer's address is in `~/.pulsesync/cloud.env` on the sim VM). Sign in as a staff user (`make cloud-staff` in pulsesync-backend), follow the four `eval` wards on the app's follows screen, and leave the app open, so its pushes are foreground deliveries (`exp1.py` reports foreground and background ones apart).
3. **The receipt cap:** the API takes at most 2,000 receipts per user per hour. Use one simulator process of 1,000 devices (`PROCS=1`), so the burst's 1,000 frames go one to each device. The user then gets, in order:
   - the burst's 1,000 alerts and the run's few others (about 10 at 1,000 frames/s);
   - after the run, a disconnect alert per device, 5 s after it goes silent (`WORKERS_HEARTBEAT_TIMEOUT`), which clearing the heartbeats can't prevent.

   So the burst's receipts arrive well inside the cap, and only the last disconnect alerts' receipts may be refused. The run's `api_receipts_capped` in `prom.jsonl` covers the run, up to just after the simulators stop, and should be 0. Don't use the account for anything else in the hour before.

**The run,** from the sim VM, with `adb` on the emulator's host for the clock offsets:
1. On the emulator's host, in this repo: `uv run python tools/clock-offsets.py <run> before` (it writes `<run>/clock.jsonl`; create `<run>` first, or copy the file there after the run). Use the repo's Python, through `uv`: on Windows, Python before 3.13 reads the clock in 15.6 ms steps, which the script refuses.
2. On the sim VM: `BURST_COUNT=1000 BURST_INTERVAL=0.5 TAG=<run> tools/run.sh 1000`. The burst takes 500 s, so the run lasts 550 s. `run.sh` refuses a burst with more frames than the first simulator has devices, since a second critical frame for a patient would be a repeat of its open condition, and its alert suppressed.
3. Right after: on the emulator's host, `uv run python tools/clock-offsets.py <run> after`, and clear the heartbeats (`tools/clear-heartbeats.sh`) once the backlog has drained, as after any run.
4. A minute later, once the app has reported its receipts: export them with `tools/export-receipts.sh <start> <end>` on the data VM (its header has the commands), into `<run>/receipts.csv`. The run's `window` file is on the sim VM: copy it back first, or copy `receipts.csv` to the sim VM and run `exp1.py` there. Only the simulated patients' alerts are exported, with their hops and receipts: timestamps only, with no user IDs.
5. `python3 tools/exp1.py <run>` prints each hop's p50/p95/p99/max, the end-to-end time against the 800 ms target, the FCM share (dispatched to received), and foreground and background deliveries apart. It writes `<run>/exp1.csv` (one row per burst alert, with its status: received, no receipt, or not exported; the table view of the plots), `<run>/exp1-latency.svg` (the end-to-end distribution, with the target) and `<run>/exp1-hops.svg` (each hop's p50, p95 and p99). With `clock.jsonl`, it corrects the phone's `received_at` by the mean offset, and bounds what's left of the error by half the measurements' spread plus the largest error of one measurement (half its round trip). It warns when the before or the after measurement is missing.

## Files

- `summary.txt`: every run's full summary, from `tools/analyze.py`. It includes the Prometheus quantiles and each container's CPU and memory use.
- For each run, `<run>/`:
  - `alerts.jsonl`: every alert seen, with its hop timestamps in ns. Records made since #12 also name the alert's rule: `metric`, `severity` and, for a windowed rule, `window_s`;
  - `prom.jsonl`: the Prometheus query results;
  - `stats.jsonl`: `docker stats`, about every 7 s (each call takes about 2 s, then the script waits 5 s);
  - `window`: the run's start and end, in Unix seconds;
  - `burst.json`: the simulator's reply to the burst request, which only echoes it;
  - `sim-stopped.txt`: each simulator's final counts (frames sent and accepted, critical frames sent), one line per process, labelled with its log's name (`sim` in the first three runs; in the others, `sim-1` is the process that received the burst);
  - `sim-cpu.txt`: the simulators' CPU use, 60 s in (after the ramp-up, if any), as `ps` reports it: an average since the process started. Only `n5000x2` and `n1000ws` have it, since it was added after the first three runs.
- The frame logs (35–180 MB per run) and the process logs are kept out of git, under `logs/phase3-local/<run>/`.
- `<run>/stored.csv`, where a run has one: its stored rows, from `tools/export-stored.sh`, for the dropped-frame count. Kept out of git, like the frame logs.
- For Experiment 1's runs: `<run>/receipts.csv` (its alerts' hops and receipts, from `tools/export-receipts.sh`; kept out of git), `<run>/clock.jsonl` (the clock offsets, from `tools/clock-offsets.py`), and `exp1.csv`, `exp1-latency.svg` and `exp1-hops.svg` (from `tools/exp1.py`).
- `tools/`: `run.sh` (one run), `analyze.py` (its summary), `export-stored.sh` (a run's stored rows), `export-receipts.sh` (a run's alerts' hops and receipts), `exp1.py` (Experiment 1's summary, CSV and plots), `clock-offsets.py` (the emulator's and the host's clock offsets), `clear-heartbeats.sh` (the devices' heartbeat state, after a run) and `alertwatch` (the alert recorder, in Go, built against a checkout of pulsesync-backend next to this repo).

## Reproducing

To run again, move the existing run directories away first: `run.sh` won't overwrite a run.

1. **In pulsesync-backend:**
   - Start the stack with `make up`.
   - Register the devices with `make seed-sim SIM_PREFIX=eval SIM_DEVICES=5000 SIM_WARDS=4`. For the two-process run, also run `make seed-sim SIM_PREFIX=evalb SIM_DEVICES=2500 SIM_WARDS=4`.
   - Wait 30 s for ingest to see the new devices.
2. **Stop any other simulator.** Before each run, `run.sh` waits up to 90 s for ingest's frame rate over the last 15 s to reach 0, which also lets the previous run's frames drain, and refuses to start if it doesn't.
   - Kafka requires SASL (SCRAM-SHA-512) over TLS (pulsesync-backend#79). The recorder logs in as `bench`, a user that may only read the `alerts` topic. The user is opt-in: set `KAFKA_BENCH_PASSWORD` in `infra/.env` to a random value of letters and digits (for example `openssl rand -hex 16`), then run `make up`, which creates the user. Emptying the setting and running `make up` again removes it. `run.sh` reads the password from `infra/.env` and the CA from `infra/kafka-tls/ca.pem`.
3. **From this repo's root,** build the recorder: `(cd results/phase3-local/tools && go build -o alertwatch/alertwatch ./alertwatch)`.
   - **Kafka options:** `-kafka-brokers` (default `localhost:9094`, or `KAFKA_BROKERS`), `-kafka-user` (default `bench`, or `KAFKA_SASL_USERNAME`) and `-kafka-ca` (or `KAFKA_TLS_CA_FILE`). The password comes only from `KAFKA_SASL_PASSWORD` or a file named by `KAFKA_SASL_PASSWORD_FILE`, never a flag. `run.sh` passes these environment variables through, so set them to use another stack; for a user other than `bench`, it needs the password in one of them.
   - **Live feed options:** `-live-url` (default `ws://localhost:8000/v1/live`) and `-origin` (default `http://localhost:5173`). `ws://` is allowed only to localhost, since the first message carries the Firebase ID token; use `wss://` for any other host. With `run.sh`, set `LIVE_URL` and `LIVE_ORIGIN`.
   - **Patients:** only alerts for patients whose IDs start with `eval-` or `evalb-` (the seeded ones) are recorded, so no other patient's ID lands in the committed results. `-patients` changes the prefixes; empty records every patient.
   - **Failures:** alertwatch exits non-zero when:
     - it can't connect, log in and describe the `alerts` topic within 15 s at the start (checked before the load starts; a user that may describe the topic but not read it fails at the first fetch instead, just after);
     - reading the topic fails later with an error the client won't retry, such as lost access;
     - the topic's partition leaders fail three checks in a row, made every 5 s with up to 10 s each (a broker down or unreachable for roughly 15–30 s);
     - a last check, once the recording ends, fails, so an outage in the run's final seconds isn't missed;
     - alerts arrived but none for the run's patients (`-patients` doesn't match the seeded prefix).

     `run.sh` stops the load as soon as alertwatch exits, rather than running it to the end, and fails rather than writing a run without Kafka alerts. A shorter interruption mid-run isn't reported: the client reconnects and carries on from where it was, so its alerts arrive late and their recorded times include the gap. A live feed (`-token`) that drops mid-run is only logged, since the results rest on the Kafka side; check `alertwatch.log` for `live:` errors.
   - **Ports:** `run.sh` finds the local stack's host ports in the backend's `infra/.env` (`PROMETHEUS_HOST_PORT`, `KONG_PROXY_HOST_PORT`, `KAFKA_1_HOST_PORT` to `KAFKA_3_HOST_PORT`), or uses compose's defaults (9090, 8000, 9094/9096/9097). To point it elsewhere, set `PROM_URL`, `INGEST_URL`, `LIVE_URL` and `KAFKA_BROKERS` (#9).
   - **Container stats:** `STATS=docker` (the default) records `docker stats` on this machine; `STATS=prometheus` records each backend service instance's CPU and memory from Prometheus instead, in the same format, for a stack on other hosts. It covers only the five services (ingest, persist, workers, alerts, api), as only they export process metrics: not Kong, Kafka, Redis or TimescaleDB, which `docker stats` did record locally. `STATS=none` records nothing. The means `analyze.py` gives cover the whole run, including a ramp-up (`SIM_RAMP`), so with one they're somewhat lower than the steady part's; the maxima aren't affected.
4. **From `results/phase3-local`,** run each load:
   ```sh
   tools/run.sh 100
   tools/run.sh 1000
   tools/run.sh 5000
   PROCS=2 TAG=n5000x2 tools/run.sh 5000
   ```
5. **For delivery to the dashboard:**
   - In pulsesync-backend, get a token for a user on the staff list with `scripts/firebase-token.sh <email> <token file>`. Keep the token file outside this repo, or under `logs/`, which is gitignored. It's valid for an hour.
   - Then, from `results/phase3-local`, run `TAG=n1000ws tools/run.sh 1000 <token file>`.
6. **From `results/phase3-local`,** summarize a run with `python3 tools/analyze.py <run>`, for example `python3 tools/analyze.py n100`. It finds the frame logs under `logs/phase3-local/<run>` itself. `run.sh` prints the command when it finishes.
   - **Which alerts it times:** only the burst's. An alert belongs to the burst when its triggering frame (its `sent_ns`) is one of the burst's critical frames for that patient, as marked in the frame log. Only instant rules' alerts are timed, one per critical frame: the earliest detected. Windowed rules' alerts aren't, even when they cite a critical frame. The summary says how many of the critical frames raised one, and how many ingest accepted. It warns on stderr when a critical frame raised several alerts or a windowed one, when no alert matches any critical frame (frame logs from another run, say), and when no alert was recorded at all.
   - **Dropped frames:** with the run's stored rows in `<run>/stored.csv`, `analyze.py` also matches every frame sent with its row, and reports accepted and stored, accepted but not stored (dropped), timed out or refused but stored, and neither. Export them with `tools/export-stored.sh <start> <end>`, the run's `window` values, where the backend's TimescaleDB runs; its header has the commands for the GCP data VM. The rows are matched by device, `seq` and `sent_at`, and `seq` restarts each run, so export each run's own window. `analyze.py` warns when the file is empty, and stops when a line is cut off.
   - **Other alerts** are counted by kind, not timed: for example `other device_connection warning: 100`. The current backend raises that alert for each device a few seconds after the simulator stops and the device goes silent, and its triggering frame is the device's last one. Windowed rules also fire seconds after their frame. Timed, these alerts would swamp the burst's in the quantiles. Records from before #12 have no kind, and are counted as `unknown (not recorded)`.
7. **Clear the devices' heartbeat state after each run.** A device that stops sending is reported disconnected, and its disconnect alert repeats for up to 24 h, so the next run would record them. From this repo's root, with the stack running: `results/phase3-local/tools/clear-heartbeats.sh` (`BACKEND` names the backend checkout if it isn't `../pulsesync-backend`). It deletes the `eval` and `evalb` devices' state in Redis, on whichever server is the primary.
8. **Remove the test patients afterwards.** Their devices must be deleted explicitly, since deleting a patient only unassigns its devices. Some of the telemetry may already be compressed, so lift TimescaleDB's decompression limit for that transaction:
   ```sql
   BEGIN;
   SET LOCAL timescaledb.max_tuples_decompressed_per_dml_transaction = 0;
   DELETE FROM telemetry WHERE patient_id LIKE 'eval-%' OR patient_id LIKE 'evalb-%';
   DELETE FROM devices WHERE id LIKE 'eval-dev-%' OR id LIKE 'evalb-dev-%';
   DELETE FROM patients WHERE id LIKE 'eval-pat-%' OR id LIKE 'evalb-pat-%';
   COMMIT;
   ```
