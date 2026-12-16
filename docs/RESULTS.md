# Overload and recovery results

Admission control let one Kafka consumer absorb a temporary input spike without exhausting its PostgreSQL connection pool. The bounded listener let backlog grow during the spike and drained it afterward. The unsafe listener stopped on connection acquisition timeouts.

## Reproduce the experiment

Follow the [local prerequisites](../README.md#run-locally) and stop the demo stack to free its ports. From the project directory, run the comparison in Bash on Linux or macOS.

```sh
./scripts/demo.sh down
mkdir -p artifacts
./scripts/compare.sh artifacts/load-comparison
```

Choose a fresh output directory for each rerun. The runner starts six disposable stacks sequentially. Allow at least 15 minutes for sampling, plus time to build the app and start the stacks. The [frozen workload profile](../scripts/pilot-profile.json) defines the thresholds. See [how to read a rerun](#read-a-rerun) for the files this command produces.

Every trial offers the same 1,640 synthetic events to one partition, at 10 events/s for four seconds and 160 events/s for ten seconds. Both modes have eight writer connections and hold each write transaction open for 100 ms. The bounded listener admits up to eight writes. The unsafe listener submits without that admission limit. Transaction holds model a slow database.

## Reference measurement

Three matched pairs passed on Linux on December 14, 2026. The runner used a locally built application JAR and a cached compatible runtime image.

| Pair | Bounded peak Kafka lag | Bounded drain | Bounded rows / committed offset | Unsafe rows / committed offset | Unsafe pool timeouts |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 1,407 | 44.3 s | 1,640 / 1,640 | 78 / 38 | 26 |
| 2 | 1,481 | 97.4 s | 1,640 / 1,640 | 15 / 7 | 23 |
| 3 | 1,491 | 91.5 s | 1,640 / 1,640 | 28 / 3 | 9 |

All bounded runs had zero pool timeouts. All six producers acknowledged all 1,640 events, and all stored rows matched the expected contents. An unsafe trial can leave durable rows past its committed offset because sibling writes can finish before the poll fails.

## Evidence from one matched pair

The December 15, 2026 repeat on Linux used the same [frozen profile](../scripts/pilot-profile.json), a freshly built application JAR and a cached compatible runtime image. This is pair 1 of that repeat, separate from the reference measurements above.

| Check | Bounded | Unsafe |
| --- | ---: | ---: |
| Producer acknowledgements | 1,640 | 1,640 |
| Peak concurrent write tasks | 8 | 59 |
| Peak writer connections | 8 | 8 |
| Connection acquisition timeouts | 0 | 26 |
| Peak Kafka lag | 1,490 | 1,602 |
| Peak durable outstanding events | 1,351 | 1,569 |
| Exact durable rows / committed offset at end | 1,640 / 1,640 | 71 / 38 |
| Missing manifest IDs at end | 0 | 1,569 |
| Unexpected IDs, altered payloads, or duplicates | 0 | 0 |
| Time to settled completion after the offer window | 42.0 s | Did not settle |

One unsafe acquisition timeout recorded all eight connections active and 25 threads still waiting. The consumer stopped and left a partially persisted batch. In the bounded trial, the backlog grew above the 200-event thresholds for both Kafka lag and durable outstanding work, then drained to zero. The final state included three consecutive settled observations, exact manifest equality, and the planned end offset.

Manifest SHA-256 for both trials is `4348972dc835ba77e839236ca251ec30bc7d39c11cbadfc0229a6d4cf2db275d`.

## Read the evidence

The bounded run passes when peak lag and durable outstanding work cross the frozen thresholds, then all expected events reach PostgreSQL with their canonical contents and Kafka commits the planned end offset. The check also requires three settled observations, no connection acquisition timeouts, and writer activity within budget. The unsafe run supplies pool-contention evidence when acquisition timeouts stop the listener. Its partial export must still match the manifest for every stored row.

Kafka can replay a poll after PostgreSQL has committed some writes. The separate integration suite checks the crash window between database commit and Kafka offset commit, and verifies process termination before replay when a worker is stuck. See [the recovery contract](ARCHITECTURE.md#delivery-and-recovery) and [the integration commands](../README.md#verify-and-stop).

## Scope

These are measurements of a synthetic, single-partition local workload. Drain times and timeout counts depend on the host, and the experiment establishes behavior under this workload and configuration.

## Read a rerun

The tables above summarize the recorded experiments. When you run `scripts/compare.sh` with the example command above, it generates the files below in `artifacts/load-comparison/`. If you choose another output directory, look for the same paths there.

| Generated file | What to check |
| --- | --- |
| `RESULT.md` | Human-readable verdict and results for all three matched pairs. Start here. |
| `decision.json` | Machine-readable verdict and the checks that each pair used matching images, settings, and resource budgets. An inconclusive verdict means the experiment did not establish the comparison. |
| `run.json` | Setup details, including the application version, build checksum, and workload profile. |
| `1-bounded/result.json` | Summary for the first bounded trial, including peak lag, drain time, connection timeouts, and the final committed offset. |
| `1-bounded/integrity.json` | Manifest differences, including missing or unexpected IDs, altered payloads, and duplicates. |
| `1-bounded/samples.csv` | Time series of Kafka offsets, durable rows, and connection-pool activity. |
| `1-unbounded/app.log` | Application log for the first unsafe trial, including pool timeouts and listener lifecycle events. |

Each trial directory contains its own summary, integrity check, samples, and log. Directories ending in `-unbounded` contain the unsafe trials.
