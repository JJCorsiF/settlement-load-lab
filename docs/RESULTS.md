# Overload and recovery results

Admission control let one Kafka consumer absorb a temporary input spike without exhausting its PostgreSQL connection pool. The bounded listener let backlog grow during the spike and drained it afterward. The unsafe listener stopped on connection acquisition timeouts.

## Reproduce the experiment

Follow the [local prerequisites](../README.md#run-locally) and stop the demo stack to free its ports. From a clean checkout, run the comparison in Bash on Linux or macOS.

```sh
./scripts/demo.sh down
mkdir -p artifacts
./scripts/compare.sh artifacts/load-comparison
```

Choose a fresh output directory for each rerun. The runner starts six disposable stacks sequentially and writes a decision, raw samples, durable rows and manifest checks. Start with the generated `RESULT.md` and `decision.json`. An inconclusive decision is evidence to investigate before interpreting the trial. See [the frozen workload profile](../scripts/pilot-profile.json) for the exact thresholds.

Every trial offers the same 1,640 synthetic events to one partition, at 10 events/s for four seconds and 160 events/s for ten seconds. Both modes have eight writer connections and hold each write transaction open for 100 ms. The bounded listener admits up to eight writes. The unsafe listener submits without that admission limit. Transaction holds model a slow database.

## Reference measurement

Three matched pairs passed on December 14, 2026, using revision `6ee4d91` on Linux. The runner used an offline build of the application JAR with the cached app image (`--runtime-image settlement-load-lab:0.1.0-SNAPSHOT`).

| Pair | Bounded peak Kafka lag | Bounded drain | Bounded rows / committed offset | Unsafe rows / committed offset | Unsafe pool timeouts |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 1,407 | 44.3 s | 1,640 / 1,640 | 78 / 38 | 26 |
| 2 | 1,481 | 97.4 s | 1,640 / 1,640 | 15 / 7 | 23 |
| 3 | 1,491 | 91.5 s | 1,640 / 1,640 | 28 / 3 | 9 |

All bounded runs had zero pool timeouts. All six producers acknowledged all 1,640 events, and all stored rows matched the expected contents. An unsafe trial can leave durable rows past its committed offset because sibling writes can finish before the poll fails.

## Read the evidence

The bounded run passes when peak lag and durable outstanding work cross the frozen thresholds, then all expected events reach PostgreSQL with their canonical contents and Kafka commits the planned end offset. The check also requires three settled observations, no connection acquisition timeouts, and writer activity within budget. The unsafe run supplies pool-contention evidence when acquisition timeouts stop the listener. Its partial export must still match the manifest for every stored row.

Kafka can replay a poll after PostgreSQL has committed some writes. The separate integration suite checks the crash window between database commit and Kafka offset commit, and verifies process termination before replay when a worker is stuck. See [the recovery contract](ARCHITECTURE.md#delivery-and-recovery) and [the integration commands](../README.md#verify-and-stop).

## Scope

These are measurements of a synthetic, single-partition local workload. Drain times and timeout counts depend on the host, and the experiment establishes behavior under this workload and configuration.
