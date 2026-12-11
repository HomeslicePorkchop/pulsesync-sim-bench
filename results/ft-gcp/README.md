# Experiment 3 on GCP: killing half the workers at peak load (#4)

Experiment 3 checks that the stream workers' consumer group rebalances when half the workers die, and that devices that go silent are still detected. Its targets:
- all partitions consumed again within **3 s**;
- **no message loss**;
- a silent device detected within **10 s**.

- **Deployment:** the GCP deployment (pulsesync-backend#15) on main after pulsesync-backend#196:
  - two app VMs (e2-standard-8), each running one copy of the workers;
  - one data VM with Kafka (3 brokers, 12 telemetry partitions), Redis and TimescaleDB.

  So "half the workers" is one copy, app-2's. This is also pulsesync-backend#164's "stop one copy of the workers" scenario, done as a crash.
- **When:** 2026-12-08.
- **Load:** 3,000 devices at 1 frame/s from the sim VM, over two simulator processes (`PROCS=2`, peak load below the deployment's knee of about 3,250 frames/s, see `../phase3-local/README.md`).

## Method

`tools/exp3.sh <run> kill|none` runs one experiment from an operator's machine. The steps are aimed at times from the start of the burst, 60 s into the run (after `run.sh`'s 30 s ramp-up and 30 s steady state). Each step is an IAP SSH call of about 3 s, so they land a few seconds late; the run's files record when they actually happened.
- **0 s: the probes.** A burst of 1,200 critical frames starts, one every 0.05 s for 60 s, one per patient. Ingest keys each frame by its device ID, so the probes spread over all 12 partitions: on average one every 0.6 s on each, though the spacing is random, with gaps of up to 4.5 s.
- **Aimed at +5 s, actually about +9 s:** 20 devices are silenced ("before the kill"; 14–15 s before it).
- **Aimed at +20 s, actually about +23–24 s: the kill** (`kill` runs only).
  - app-2's workers get SIGKILL, sent by the host to the container's process: a crash, with no clean shutdown.
  - The container's restart policy is switched off first, so it stays down for the rest of the run (fail-stop).
  - The time of the kill is app-2's clock.
- **3.9–4.0 s after the kill:** 20 more devices are silenced ("after the kill"). In the baseline, this group went at about +13 s. The script now waits for the baseline too, so later baselines line up to within a few seconds. (These "actually" times are from the run's start, which `run.sh` records in whole seconds, so they're good to about a second.)
- **After the run:**
  - app-2's workers are restored: the old restart policy back, started, and required to be healthy;
  - the sim devices' heartbeats are cleared;
  - the run's stored rows are exported (`../phase3-local/tools/export-stored.sh`, #24);
  - the Kafka group coordinator's log lines for the `workers` group are kept (`rebalance.txt`).

  If the script stops early, it stops the load on the sim VM, restores app-2's workers and clears the heartbeats.

`tools/analyze_exp3.py` measures:
- **The rebalance:** when the coordinator dropped the killed member and when it logged the group "Stabilized" again, from `rebalance.txt`. That line ends the join phase: the survivor gets its assignment and starts fetching after it, so it's a lower bound for recovery. Every VM's clock, like the sim VM's, follows Google's time servers; their offsets weren't measured.
- **Probes:** for each partition, the first consumption of a probe after the kill (`consumed_ns` in its alert). A frame's partition is computed as ingest's Kafka client computes it: franz-go's default, Kafka's murmur2 of the key, which `tests/test_exp3.py` checks against franz-go's own results and Kafka's test vectors. The killed copy's partitions stop until the rebalance, and their probes wait in Kafka. So this includes draining the backlog, and is only as fine as the probes' spacing.
- **Loss:**
  - every accepted frame must be stored, by device, seq and send time, from `stored.csv` (`../phase3-local/tools/analyze.py`, #24);
  - every accepted critical frame must raise its alert;
  - alerts published more than once are counted.
- **Detection:** for each silenced device, the time from its last accepted frame to the detection of its disconnect alert (within 60 s of the silence).
- **False disconnects:** a disconnect alert for a device the backend had accepted a newer frame from, a second or more before the alert.

## Results

Three runs with the kill, and one without (`exp3-none-1`) as the baseline:

| Run | Kill → member dropped | Kill → group stable (lower bound) | First stopped partition consumed again | Every partition's probe consumed (upper bound) | Frames accepted / stored | Critical frames: alert raised | Detection, silenced 14–15 s before / 3.9–4.0 s after the kill | False disconnects |
|---|---:|---:|---:|---:|---|---|---|---:|
| `exp3-none-1` | — | — | — | — | 431,712 / 431,712 | 1,200 / 1,200 | 7.1–7.9 / 7.2–8.0 s | 0 |
| `exp3-kill-1` | 2.01 s | 2.37 s | 2.45 s | 3.44 s | 431,480 / 431,480 | 1,200 / 1,200 | 7.1–7.9 / **10.3–11.5 s** | 0 |
| `exp3-kill-2` | 2.02 s | 2.52 s | 2.60 s | 3.55 s | 428,246 / 428,246 | 1,200 / 1,200 | 7.2–8.1 / **9.7–11.6 s** | 0 |
| `exp3-kill-3` | 2.01 s | 2.32 s | 2.36 s | 3.31 s | 424,814 / 424,814 | 1,200 / 1,200 | 7.1–8.1 / **10.0–11.5 s** | 0 |

Against the targets, over the three kill runs:

| Target | Result |
|---|---|
| All partitions consumed again within 3 s | **Bracketed around the target, not settled.** Recovery lies between 2.32–2.52 s, when the coordinator logged the group stable, and 3.31–3.55 s, when every partition had a probe consumed. A stopped partition was consumed again at 2.36–2.60 s. The survivor gets all the stopped partitions in that one assignment and fetches them together, so the others most likely resumed then too. Their later probes waited behind the backlog. But the probes can't show that for every partition, and their upper bound is over 3 s. |
| No message loss | **Met:** every accepted frame was stored (0 dropped of 1.28 million), and every accepted critical frame raised its alert (3,600 of 3,600). No alert was published twice. |
| A silent device detected within 10 s | **Met with both copies running** (7.1–8.1 s). **Missed by up to 1.6 s** for devices silenced 4 s after the kill, while one copy ran alone (9.7–11.6 s). See below. |

### Findings

- **The rebalance takes about the session timeout plus 0.3–0.5 s.**
  - The workers' consumer group uses a 2 s session timeout with 0.5 s heartbeats (pulsesync-backend `internal/kafkagroup/kafkagroup.go:18-21`).
  - The coordinator dropped the killed member 2.01–2.02 s after the kill, on heartbeat expiration, and logged the group, now one member, stable 0.31–0.50 s later.
  - The three runs agree to within 0.01 s on the drop. That's more uniform than the 0.5 s heartbeat interval would suggest, so a fixed offset between app-2's and the data VM's clocks can't be ruled out.
- **The killed copy's partitions were 6–11.**
  - Probes on those were seen waiting in Kafka: all six in `exp3-kill-1`, and five of them in the other two runs, where partition 8 had no probe sent during its wait.
  - Partitions 0–5 had probes consumed within 0.07–1.71 s of the kill, at the spacing of their probes.
  - On 6–11, each partition's first probe consumed after the kill came 2.36–3.55 s after it. The earliest came just after the rebalance.
- **One copy alone lags at 3,000 frames/s, so every alert comes later.**
  - Over each kill run, the workers' consume delay was 1.4–1.5 s at p50 and 4.5–4.6 s at p95, against 0.1 s and 0.35 s in the baseline (Prometheus, `summary.txt`).
  - They windowed 2,913–2,921 frames/s, against 2,958–2,970 accepted.
  - For frames sent from 5 s before to 15 s after the kill, sent → consumed was 1.2–1.4 s at p50 and 2.7–2.9 s at p99, with a maximum of 3.4 s.
  - All of those alerts still arrived. A single workers copy only just handles this load, as the comparison of one app VM against two showed (`../phase3-local/README.md`).
- **Detection waits for the workers to catch up, by design, and the survivor's lag delays it.**
  - The heartbeat sweep only flags devices up to the time the consumer group has recorded every frame from (pulsesync-backend `internal/workers/caughtup.go:13-25`, #100). So a lag in consuming can't raise false disconnects for devices whose frames are still in Kafka, and none was raised in any run.
  - That time trails the workers' lag. The "after the kill" devices were silenced 3.9–4.0 s after it, after the rebalance, while the survivor was lagging alone, and were detected after 9.7–11.6 s, about 3 s later than with both copies (7.1–8.1 s: the 5 s timeout, plus the sweep's 1 s slack and interval).
  - The penalty most likely lasts as long as the copy is down at this load, since the lag does. These runs only silenced devices at one point after the kill, though, so that isn't shown.
- **Disconnect alerts for devices whose requests timed out are right, not false.**
  - Each run had some client timeouts (168–1,345).
  - A device waiting on a request that times out sends nothing the backend accepts for 5 s or more, so it's rightly found silent. Its later frames resume it.
  - The kill runs had 12, 114 and 228 such alerts. `analyze_exp3.py` counts them apart, and counts a disconnect as false only when the backend had already accepted a newer frame from the device.
  - With the 3,000 disconnect alerts as the simulators stop, and the silenced devices', that accounts for every disconnect alert in the baseline and in `exp3-kill-1` and `-2`. `exp3-kill-3` had 6 more, which none of these counts explains; they weren't false disconnects by the analysis's test, and weren't looked into further.

## A whole app VM failing (pulsesync-backend#164)

`exp3.sh exp3-vmstop-1 vmstop` ran the same load and timeline, but instead of killing app-2's workers it powered app-2 off from inside, at about +24 s into the burst (the kernel's sysrq "o", with no shutdown). That takes out a whole back-end server at once: its Kong, ingest, persist, workers, alerts and API copies. On GCP the power-off hung part way, leaving the VM marked `RUNNING` but dead to the network, so to the rest of the system it was a fail-stop. The restore then had to reset it, and now does that automatically.

One run, `exp3-vmstop-1`:

| Measure | Result |
|---|---|
| Accepted frames stored | **371,334 of 371,334** (0 dropped) |
| Accepted critical frames that raised their alert | **1,019 of 1,019** (181 of the 1,200 were refused or timed out during the failover) |
| Consumer groups (coordinator's log): dead member dropped / group stable again | workers 1.95 / 2.19 s, persist 2.03 / 2.53 s, alerts 1.95 / 2.13 s |
| Requests that failed (from 1 s before to 60 s after) | **10,802**: 4,766 got 503, 6,036 timed out; about half of all requests in the first ~18 s, then about 1.5% until +46 s |
| Detection of devices silenced 16 s before | 7.1–7.7 s |
| False disconnects | 0 |

- **No accepted data was lost, and the consumers recovered as fast as when only the workers were killed** (about 2.1–2.5 s for each group).
- **The client-facing cost is the load balancer's failover.**
  - Google's load balancer checks each app VM's Kong every 5 s and marks it unhealthy after 2 failures (`infra/cloud/up.sh` in pulsesync-backend). Until it did, and the change spread, it kept sending part of the traffic to the dead VM.
  - Accepted frames/s fell sharply for about 18 s, and were back to the full rate by about +23 s. Some requests kept failing until about +46 s.
  - The simulated devices don't retry, so those frames are lost to the client. A real device would need to retry them, and nothing it sent while the backend had accepted it was lost.
- **The failover window raised disconnect alerts.** 3,258 devices sent nothing the backend accepted for over 5 s, so it correctly found them silent, and they resumed afterwards. Clinically these are false alarms caused by the failover. A shorter health-check interval, or a client retry, would shrink them.
- **39 alerts were published again** for critical frames that had already raised one. These are most likely the dead copy's uncommitted batch, processed again by the survivor. The alert service is meant to absorb repeats (as in `../ft-local`), but this wasn't checked here.
- **Only one run.** The failover window depends on when the health checks happened to fall relative to the failure.

## Limitations

- **Recovery is bracketed, not measured directly.** The coordinator's log gives a lower bound, and the probes an upper bound that includes the backlog. Measuring it directly would need the workers to log their partition assignments, or per-partition offsets sampled much more often than the workers' own 5 s lag check.
- **Three kill runs:** the spread is small (lower bound 2.32–2.52 s), but it's three samples.
- **Two kinds of failure:** a crash of the workers copy (three runs) and a whole app VM (one run), at one load. A network partition, or a copy that hangs without dying, wasn't tested.
- **The probes:** one every 0.6 s per partition on average, with gaps of up to 4.5 s, so a stopped partition can go unseen (partition 8, twice).
- **Clocks:** the kill (app-2), the coordinator's log (the data VM), consumption (app-1) and sending (the sim VM) are on four clocks, all synced to Google's time servers but with no offsets measured.
- **Detection after the kill was measured once per run, 4 s after it.** Whether the penalty lasts while the copy stays down isn't shown.
- **Peak load here is 3,000 frames/s,** under the deployment's knee, which one workers copy alone only just handles.

## Files

- For each run, `<run>/`:
  - `kill.json`: what was killed, and when (ns, app-2's clock);
  - `silence.json`: the silenced devices, and when (ns, the sim VM's clock);
  - `rebalance.txt`: the coordinator's log lines for the `workers` group during the run;
  - `summary.txt`: `tools/analyze_exp3.py`'s report, then `../phase3-local/tools/analyze.py`'s, with the stored-frame count;
  - `window`, `burst.json`, `sim-stopped.txt` and `prom.jsonl`, as in `../phase3-local`.

  The alerts and frame logs stay on the sim VM, as for the other GCP runs. `run.log` and `ssh.log`, `exp3.sh`'s logs, are kept out of git.
- `tools/exp3.sh`: one run.
- `tools/analyze_exp3.py`: its analysis. `../../tests/data/franz-go-partitions.txt` holds 100 device IDs with the partitions franz-go v1.22.3 gives them over 12 partitions, which the tests check the analysis's partitioning against. They came from a small Go program: `kgo.UniformBytesPartitioner(64<<10, true, true, nil).ForTopic("telemetry").(kgo.TopicBackupPartitioner).PartitionByBackup(&kgo.Record{Key: []byte(id)}, 12, nil)` for `eval-dev-00001`–`00060` and `evalb-dev-00001`–`00040`, the default partitioner ingest's client uses for keyed records.

## Reproducing

From this repo's root, on a machine logged in to gcloud with IAP access to the VMs:
- the deployment up (`make cloud-up` in pulsesync-backend);
- the sim VM set up with this repo (`results/phase3-local/tools/setup-sim-vm.sh`);
- no other load running.

```sh
results/ft-gcp/tools/exp3.sh exp3-none-1 none
for i in 1 2 3; do results/ft-gcp/tools/exp3.sh exp3-kill-$i kill; done
```

Each run takes about 6 minutes. `exp3.sh` refuses to start unless both app VMs' workers are healthy and the sim VM has no run under the same name. If it stops early, it stops the load, restores app-2's workers and clears the heartbeats. Its log is `run.log`, and gcloud's errors go to `ssh.log`; both are kept out of git.
