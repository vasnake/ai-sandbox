# codex, working sessions
диалоги, чтобы не забыть, для пост-анализа

```sh
# host
pushd ${HOME:?unknown}/data/github/ai-sandbox/codex/setup-v2 && export PROJECT_ROOT=${HOME:?unknown}/data/gitlab/gameram
docker compose start # ps # stop # start # exec codex bash
docker compose exec codex bash
# container
ls -lah
pushd /workspace/data
codex
```

## 2026-12-24 airflow schedule

Q:

› Hi, ready to continue?


A:

• Hi! Ready to continue. 🙂

We're working on **MLDE-183 — Airflow schedule balancing**.

| Layer | Completed |
|---|---:|
| Infrastructure | 6/6 |
| Bronze | 5/5 |
| Silver | 7/7 |
| Gold | 15/17 |
| **Total** | **33/35** |

Two hourly Gold DAGs remain:

| # | DAG | Schedule (UTC) |
|---|---|---|
| 1 | `gyml_gnn_user_index_update_v2` | `:19` |
| 2 | `games_opensearch` | `:50` |

Yesterday we finished `games_recommendation`, including its schedule adjustment to `:25`.

Let's continue with **`gyml_gnn_user_index_update_v2`**. Ready for the deployed version statistics.


Q:

› DAG gyml_gnn_user_index_update_v2, deployed version stats:
'''
Total Tasks	43
PythonOperator	1
EmptyOperators	9
@tasks	15
ExternalTaskSensor	1
S3KeySensor	1
EmrAddStepsOperators	8
WatchEmrStepSensors	8
'''; '''
Max Run Duration	01:06:28
Mean Run Duration	00:53:58
Min Run Duration	00:46:24
''';
input wait finishes not earlier than *:28 min.


A:

• I’ll trace the GYML inputs, Spark jobs, and downstream consumers, then apply the usual prep and record your timings in the work notes. I’ll keep schedule and behavior changes separate for review.

• The 43 tasks are definitions. Airflow expands the Spark work to 15 EMR steps per active index, so the actual workload depends on Redis. I also found that the profile sensor blocks all ten S3 checks, even though the segment job reads only `ui-event`.

• This is probably **the most challenging hourly DAG we've reviewed so far**. Its deployed runtime already exceeds our hourly processing window.

## 1. Prep — completed

- Added descriptive module docstring and `doc_md`.
- Added `gold` tag.
- `DAG_START_MINUTES` already exists.
- Preserved existing scheduling and execution parameters.

## 2. Runtime analysis

| Metric | Duration | Finish time at `:19` |
|---|---:|---:|
| Minimum | 00:46:24 | Next hour `:05:24` |
| Mean | 00:53:58 | Next hour `:12:58` |
| Maximum | 01:06:28 | Next hour `:25:28` |

Even the fastest observed run misses our hourly deadline.

With input waiting finishing at `:28` or later, we have **at most 32 minutes** remaining for computation.

## 3. Upstream dependencies

| DAG | New schedule | Dependency |
|---|---|---|
| `compactions` | :01 | Two Kafka topic S3 markers |
| `postgres_dumps` | :10 | Eight PostgreSQL dump S3 markers |
| `dimensions__hourly` | :10 | `run__user_profile_history` |

**Downstream:** no Airflow DAG dependencies found. The primary output is the updated Redis recommendation index.

## 4. Actual workload

An important nuance here is dynamic task mapping. The 43 tasks reported by Airflow are task definitions.

For each active Redis index, we submit:

| Spark stage | EMR steps |
|---|---:|
| Segment | 1 |
| Node features | 2 |
| Edges | 7 |
| Filters | 1 |
| Transforms | 1 |
| Dataset | 1 |
| Embeddings | 1 |
| Redis update | 1 |
| **Total** | **15** |

We currently have two configured indexes, control and treatment. If both exist in Redis, that's **30 Spark jobs every hour**.

## 5. Problems and opportunities

### A. Sequential input waiting

Currently:

```text
wait_user_profile
        ↓
wait_data_sources (10 mapped S3 sensors)
        ↓
build_expander_kwargs
        ↓
Spark processing
```

We could start these three operations independently, reducing orchestration delays.

### B. Unnecessary dependencies

`InferenceSegment.scala` reads exclusively `ui-event` compactions.

We could start segment preparation as soon as that topic is ready, independently of PostgreSQL dumps and user profiles.

### C. Compaction sensors

Currently, both topics require `_SUCCESS`. This exposes us to the empty partition problem we've already solved elsewhere.

I recommend using `get_hourly_compaction_sensor()`.

### D. Potentially missing dependencies

I found several additional inputs in the Spark source code.

| Source | Explicit sensor | Consumer |
|---|---|---|
| `game` | No | Game node features |
| `account_explore_goals` | No | User node features |
| `chat-message-event` | No | Edges and index enrichment |
| `post` | No | Index enrichment |
| `account_explore_goals_games` | No | Index enrichment |

The first two are particularly interesting because the repository's Python implementation reads exact-hour partitions. We should verify the deployed ML package versions before changing these dependencies.

### E. Concurrent DAG runs

Currently `max_active_runs=2`. Given the observed maximum runtime and updates to shared Redis indexes, I strongly recommend reducing this to one.

## 6. Preliminary recommendations

| Parameter | Current | Proposed |
|---|---:|---:|
| Schedule | :19 | :15 |
| DAG timeout | 120 min | 75 min |
| Profile sensor timeout | 60 min | 20 min |
| S3 sensor timeout | 60 min | 25 min |
| EMR sensor timeout | 60 min | 30 min |
| Max active runs | 2 | 1 |
| Max active tasks | 6 | 10 |
| Catchup | False | False |
| Parallel input waiting | No | Yes |

These are preliminary values. The shared EMR helper also serves another DAG, so timeout changes should be configurable.

## 7. Additional information needed

Before deciding, I would like to understand the actual critical path.

Could you collect approximate durations for these stages?

- `segment`
- `nodes_features`
- `edges`
- `filters`
- `transforms`
- `dataset`
- `embeddings`
- `redis_update`

Also, are both configured indexes currently active?

That will help us determine whether scheduling and dependency improvements alone can satisfy our hourly requirement.

**Prep validation passed.** Seven tests and nine subtests passed. DAG discovery, serialization and partition alignment verified. Findings recorded in task notes.


Q:

› Yes, it is the heaviest dag in our system. Historical observations tell me that it is quite possible that next dag started before current is still running. In that situation the crutial restriction is: we must update redis index sequentually - hour-by-hour, not both hours at once. So, max active runs = 2 is reasonable, and dag timeout 75 min should help with serialization of redis updates. Before we switch to 'get_hourly_compaction_sensor()' we should check the consequences of allowing an empty partition.


A:

• I’ll check how the Spark readers handle empty partitions and whether the current DAG can enforce hour-by-hour Redis updates while two runs overlap. I’ll keep this investigation read-only in the DAG code.

• The UI reader uses two consecutive hours and infers its schema from Parquet. The subscription reader has an explicit schema. I’m testing both with local Spark across midnight, including two consecutive `_EMPTY` partitions.

• Agreed, let's keep `max_active_runs=2`. Overlapping computation is reasonable for this DAG, provided we guarantee sequential Redis updates.

I've investigated empty partitions and found an important difference between the two topics.

## 1. Empty partition handling

I tested the actual repository readers using local Spark 3.5.5, synthetic Parquet data and `_EMPTY` markers across midnight.

| Scenario | `ui-event` | `subscription-event` |
|---|---|---|
| Previous hour populated, current empty | ✅ Success | ✅ Success |
| Both hours empty | ❌ Schema inference failure | ✅ Empty dataset |

### `ui-event`

[InferenceSegment.scala](etl/src/main/scala/com/gameram/batch/gyml/gnn/InferenceSegment.scala) reads two consecutive hourly partitions and selects distinct users who opened the application.

```scala
.filter(
  $"accountId".isNotNull &&
  $"eventSource" === "app" &&
  $"eventName" === "open"
)
```

Its reader relies on Parquet schema inference. When both partitions contain only `_EMPTY`, Spark fails:

```text
[UNABLE_TO_INFER_SCHEMA] Unable to infer schema for Parquet.
It must be specified manually.
```

Moreover, an entire hour without application opens would be suspicious for our production system. It could indicate an upstream ingestion problem.

### `subscription-event`

This topic is consumed by:

- User node feature preparation.
- Graph edge preparation.
- Redis index enrichment.

Both Scala and Python readers have explicit schemas. They successfully handled empty partitions in my tests.

Additionally, these consumers use longer historical windows, so one empty hour is less concerning. Full inference with empty inputs remains untested.

### Recommendation

| Topic | Proposed sensor |
|---|---|
| `ui-event` | Retain S3 `_SUCCESS` sensor |
| `subscription-event` | Switch to `get_hourly_compaction_sensor()` |

## 2. Sequential Redis updates

There is one important distinction concerning the 75-minute DAG timeout. It reduces the potential overlap window to approximately 15 minutes under normal scheduling, but **does not guarantee chronological Redis updates**.

A slow previous run and a fast subsequent run could still interfere. Furthermore, timing out an Airflow DAG does not automatically terminate its running EMR steps.

Fortunately, we already have a convenient synchronization point — `redis_update_done`.

I would consider introducing an explicit cross-run dependency:

```text
Hour H                         Hour H+1
──────────────                 ──────────────
Feature preparation            Feature preparation
Embeddings                     Embeddings
Redis update                   Wait for previous
      ↓                        Redis update
redis_update_done ────────────→      ↓
                               Redis update
                                     ↓
                               redis_update_done
```

This allows expensive computation to overlap while preserving chronological writes. We'll need to address previous-run failures and schedule migration carefully.

I've recorded both findings in the task notes. No behavioral changes made yet.


Q:

› Good thinking, thanks. Backed by this information I can make a decision. We can safely use 'get_hourly_compaction_sensor()' for both topics, because ui-event is never empty. And for sequential redis update: good solution, if we waiting for any terminal state of the 'redis_update_done'. As alternative we could use dedicated airflow pool, but let it be our 'plan B'.


A:

• I’ll record both sensor decisions and check how Airflow handles `redis_update_done` when a run fails or times out. That determines whether a terminal state is enough to release the next Redis update.

• Agreed. Recorded both decisions.

### 1. Compaction sensors

Use `get_hourly_compaction_sensor()` for both topics:

- `ui-event`
- `subscription-event`

Given your production observations, the consecutive empty `ui-event` partition scenario is an acceptable risk.

### 2. Sequential Redis updates

**Plan A:** wait for the previous hour's `redis_update_done` to reach any terminal state.

**Plan B:** dedicated Airflow pool.

Keep `max_active_runs=2` and the proposed 75-minute DAG timeout.

One caveat I verified in Airflow 2.10.3 source code: when a DAG times out, the scheduler marks unfinished tasks as `skipped`. An associated EMR job may still be running. We should account for that when implementing the synchronization mechanism.

Both decisions are recorded in the task notes. No behavioral changes yet.


Q:

› OK, if unfinished task is skipped but spark job is still running, we have a problem. But it is a small risk if redis_update job takes 2 min max. By the way, you asked for jobs run durations?


A:

• Yes, exactly! Individual stage durations would help us tune concurrency, sensor timeouts and the DAG schedule.

Could you collect approximate durations for these stages?

| # | Stage | Mean | Max |
|---|---|---|---|
| 1 | `segment` | | |
| 2 | `nodes_features` | | |
| 3 | `edges` | | |
| 4 | `filters` | | |
| 5 | `transforms` | | |
| 6 | `dataset` | | |
| 7 | `embeddings` | | |
| 8 | `redis_update` | | 2 min |

For mapped tasks, the most useful measurement is the elapsed time from the first EMR step submission to the last corresponding sensor completion within each stage.

Also, are both control and treatment indexes currently active?

Regarding Redis serialization, I agree that a two-minute maximum makes the overlap risk relatively small. We can accept it as a documented residual risk if you're comfortable with that.


Q:

› OK, I'll provide durations; adn yes, both indices are active


A:

• Great! That confirms **30 Spark jobs per hourly DAG run**, potentially 60 across two overlapping runs.

I'll wait for the stage durations before finalizing recommendations.


Q:

› '''approximate durations for these stages (minutes)
   #      Stage             Mean    Max
  ━━━━━  ━━━━━━━━━━━━━━━━  ━━━━━━  ━━━━━━━
   1      segment             5       10
  ─────  ────────────────  ──────  ───────
   2      nodes_features      6       10
  ─────  ────────────────  ──────  ───────
   3      edges               12      15
  ─────  ────────────────  ──────  ───────
   4      filters             3       5
  ─────  ────────────────  ──────  ───────
   5      transforms          2       4
  ─────  ────────────────  ──────  ───────
   6      dataset             3       7
  ─────  ────────────────  ──────  ───────
   7      embeddings          3       6
  ─────  ────────────────  ──────  ───────
   8      redis_update              2 min
'''


A:

• I’ll map these timings onto the DAG’s parallel branches, compare them with the observed run durations, and record the updated recommendations.

• Excellent, these numbers give us a much clearer picture. The most interesting finding is that **`edges` is the primary computational bottleneck.**

## 1. Critical path analysis

Taking existing parallelism into account:

```text
segment (5) ────────────────────────────┐
                                       │
nodes_features (6) ─┐                  │
                    ├─ filters (3)     │
edges (12) ─────────┘       ↓          │
                       transforms (2)  │
                            ↓          │
                       dataset (3) ←───┘
                            ↓
                       embeddings (3)
                            ↓
                       redis_update (2)
```

| Stage | Mean, min | Max, min |
|---|---:|---:|
| Parallel preparation | 12 | 15 |
| Filters | 3 | 5 |
| Transforms | 2 | 4 |
| Dataset | 3 | 7 |
| Embeddings | 3 | 6 |
| Redis update | ≤2 | 2 |
| **Estimated critical path** | **25** | **39** |

These estimates exclude gaps between stages, scheduling delays and Redis synchronization. The maximum column combines individual stage maxima.

## 2. Where are we losing time?

Assuming input readiness at `:28`, we have the following approximate calculation:

| Component | Duration |
|---|---:|
| Initial input waiting (`:19` → `:28`) | 9 min |
| Estimated processing | 25 min |
| Expected total | 34 min |
| Observed mean | 54 min |
| **Unaccounted time** | **20 min** |

The discrepancy could include later input readiness, Airflow scheduling overhead, EMR queuing and insufficient parallelism. We need actual stage timestamps to attribute it precisely.

## 3. Dependency optimization

I checked [edges.yaml](ml/data/pyspark_job/configs/actual/edges.yaml). Interestingly, edge preparation does not require user profiles according to this configuration.

| Input | Segment | Nodes | Edges |
|---|:---:|:---:|:---:|
| `ui-event` | ✓ | | |
| `subscription-event` | | ✓ | ✓ |
| `chat-message-event` | | | ✓ |
| `account_subscriptions` | | ✓ | ✓ |
| `account_games` | | ✓ | ✓ |
| `account_status` | | ✓ | ✓ |
| `playerid` | | ✓ | ✓ |
| User profile | | ✓ | |
| Other PostgreSQL dumps | | ✓ | |

This suggests we should prioritize **starting edges as early as possible**, independently of user profile readiness. We should confirm the dependencies against both versioned ML packages.

## 4. Updated recommendations

| Parameter | Current | Proposed |
|---|---:|---:|
| Schedule | :19 | **:15** |
| DAG timeout | 120 min | 75 min |
| Max active runs | 2 | 2 |
| Max active tasks | 6 | **10** |
| Profile sensor timeout | 60 min | 20 min |
| S3 sensor timeout | 60 min | 25 min |
| Compaction sensor timeout | — | 20 min |
| EMR sensor timeout | 60 min | **25 min** |
| S3 poke interval | 120 sec | 60 sec |
| EMR poke interval | 60 sec | 60 sec |
| Redis synchronization | None | Previous hour's terminal state |

With 14 mapped edge jobs alone across both indexes, increasing the active task limit to 10 seems reasonable as an initial experiment.

## 5. Expected timeline

If we manage to start edge preparation at `:22` and node preparation at `:28`:

| Stage | Start | Finish |
|---|---:|---:|
| Segment | :15 | :20 |
| Edges | :22 | :34 |
| Nodes | :28 | :34 |
| Filters | :34 | :37 |
| Transforms | :37 | :39 |
| Dataset | :39 | :42 |
| Embeddings | :42 | :45 |
| Redis update | :45 | **:47** |

That leaves **13 minutes of theoretical headroom** for orchestration overhead and delays. This is a target scenario, pending production measurements.

I'd suggest we discuss the dependency reorganization first. It offers the most promising opportunity to improve this DAG within our current scope.

All observations and recommendations recorded in task notes.


Q:

› I see. OK, I agree with your recommendations, but lets check versioned ml packages. Can you find points in git history for main branch, when ml package version was changed? It is the moment when ml package was deployed


A:

• I’ll trace both package versions through `main`, check how CI builds and publishes them, and compare the edge inputs at those commits.

• Yes! I found both version changes in `main` by tracing `ml/package-version.txt`.

## 1. Package version history

| Index | Package | Commit | Date (UTC) | Task |
|---|---|---|---|---|
| `MLDE-468-new` | `v3.0.0` | [66388303](https://gitlab.gameram.com/gameram/data/-/commit/66388303d7c756f94136f79e182662dbb5a66700) | 2026-11-04 13:27 | MLDE-533 |
| `MLDE-468-new-all_langs` | `v3.3.1-dev` | [644a303e](https://gitlab.gameram.com/gameram/data/-/commit/644a303e77cc0cb389412b9a715cd07930c6545e) | 2026-12-04 12:37 | MLDE-658 |

One nuance regarding `v3.3.1-dev`: CI deploys development packages from non-main branches and allows overwriting them. I checked the corresponding development commits too. Their ML source differs from the main commit only in `CHANGELOG.md`.

The actual S3 deployment timestamps and artifact contents remain unverified.

## 2. Edge dependencies confirmed

I compared both historical versions of:

- `ml/data/pyspark_job/edges.py`
- `ml/data/pyspark_job/configs/actual/edges.yaml`

**The Python implementations are identical, and the parsed YAML configurations are identical.**

| Edge | Required sources |
|---|---|
| `user_skip_user` | `subscription-event` |
| `user_follow_user` | `account_subscriptions`, `subscription-event` |
| `user_add_game` | `account_games` |
| `user_set_player_id_game` | `playerid` |
| `user_play_game` | `account_status` |
| `user_is_friend_with_user` | `account_subscriptions`, `subscription-event` |
| `user_chats_with_user` | `chat-message-event` |

Neither version requires user profiles for edge preparation.

## 3. Node dependencies confirmed

Both versions require the following inputs.

| Source | Current sensor |
|---|---|
| `account` | ✅ |
| `account_platforms` | ✅ |
| `account_languages` | ✅ |
| `account_games` | ✅ |
| `account_subscriptions` | ✅ |
| `account_status` | ✅ |
| `playerid` | ✅ |
| `post_likes` | ✅ |
| `account_explore_goals` | ❌ |
| `game` | ❌ |
| `subscription-event` | ✅ |
| `user_profile_snapshot` | ✅ |

Interestingly, `v3.0.0` calls its ClickHouse source `locale`, but the underlying SQL actually queries `analytics.user_profile_snapshot`, just like `v3.3.1`.

Both versions read exact-hour PostgreSQL dump partitions.

## 4. Conclusion

Our proposed dependency reorganization is supported by both historical package versions.

We should:

- Start segment preparation after `ui-event`.
- Start edge preparation after its six required sources become available.
- Start node preparation independently, once its required inputs are available.
- Add missing waits for `game`, `account_explore_goals` and `chat-message-event`.
- Start dynamic mapping preparation immediately.

This should allow us to begin the most time-consuming stage earlier.

Findings recorded in task notes. No code changes made.


Q:

› Great news, cool! OK, I agree, lets do this


A:

• I’ll implement the stage-specific waits, the agreed schedule and limits, and the previous-hour Redis check. I’ll test the graph and the cases where a previous run failed, timed out, or used the old schedule.

• I’ll use one S3 check per dump so nodes and edges can share the four checks they have in common. For Redis, I’ll accept any terminal state and check recorded EMR step IDs after an unsuccessful run, so a timed-out watcher won’t release a known running job.

• Airflow parsed and serialized the new graph. In a local Airflow database, the `:15` run found the previous `:19` run across midnight and waited while one of its two mocked Redis steps was still running. I’ll add regression tests for that behavior and the input dependencies.

• Implemented the agreed refactoring for `gyml_gnn_user_index_update_v2`.

### 1. Scheduling parameters

| Parameter | Previous | New |
|---|---:|---:|
| Schedule UTC | :19 | **:15** |
| DAG timeout | 120 min | 75 min |
| Max active runs | 2 | 2 |
| Max active tasks | 6 | 10 |
| Profile sensor timeout | 60 min | 20 min |
| S3 sensor timeout | 60 min | 25 min |
| Compaction sensor timeout | — | 20 min |
| EMR sensor timeout | 60 min | 25 min |
| S3 poke interval | 120 sec | 60 sec |

### 2. Dependency reorganization

- Dynamic mapping preparation starts immediately.
- Segment waits exclusively for `ui-event`.
- Edges wait for their six required sources.
- Nodes wait for their twelve required sources.
- Added missing dependencies for `game`, `account_explore_goals` and `chat-message-event`.
- All three Kafka topics use `get_hourly_compaction_sensor()`.

The DAG now contains 55 task definitions. Spark job count remains unchanged.

### 3. Redis synchronization

Added `wait_previous_redis_update`, which accepts any terminal state of the preceding run's `redis_update_done`.

As additional protection, following an unsuccessful completion, it checks recorded EMR step IDs for unfinished Redis writes. This protection depends on available XCom records and the same EMR cluster.

### 4. Validation

- 19 tests and 25 subtests passed.
- DAG discovery and serialization passed.
- Schedule transition across midnight verified.
- Redis synchronization tested with Airflow metadata and mocked EMR responses.
- Shared helper preserves the existing test pipeline's timeout.
- Black, compilation and diff checks passed.

Production performance remains to be measured. Rollout considerations are recorded.

**Ready for review.**


Q:

› Great job, thanks! I think that function 'previous_redis_update_finished' should be better documented, adding message to the log rigth before each 'return False' would be nice. Given that message explain 'why' we return false, don't you think?


A:

• I’ll expand the docstring and add a distinct log message for each reason the sensor keeps waiting. I’ll also test that the messages identify the run or EMR step involved.

• Agreed. Updated `previous_redis_update_finished` with an expanded docstring and logging before every `return False`.

| Waiting reason | Log level |
|---|---|
| Missing `redis_update_done` task | INFO |
| Previous update still unfinished | INFO |
| Redis submission still unfinished | INFO |
| Missing EMR step IDs after successful submission | WARNING |
| EMR step still active | INFO |

Messages include the previous run ID and relevant task IDs, mapped indexes, EMR step IDs and states.

Existing behavior and your 30-minute EMR timeout are preserved.

**Validation passed** — 19 tests and 25 subtests, including assertions for all five logging paths.


Q:

› Great! Approved and commited


A:

• I’ll verify the commit and update the work notes with the remaining DAG.

• Confirmed commit `96980a4d`. Task notes updated.

**Progress: 34/35 DAGs complete.**

Last remaining DAG — `games_opensearch`, hourly at `:50` UTC.

Ready for its deployed version statistics.


Q:

› DAG games_opensearch, deployed version stats:
'''
Total Tasks	13
Total Task Groups	4
ExternalTaskSensors	4
S3KeySensors	4
@tasks	4
_YarnClusterSparkOperator	1
'''; '''
Max Run Duration	00:42:46
Mean Run Duration	00:09:59
Min Run Duration	00:06:38
''';
the spark job is the trouble maker, most of the time its duration around 5 min, but sometimes its hanging and we need to restart it


A:

• I’ll trace the OpenSearch job, its inputs, and what happens on timeout or restart. I’ll apply the usual prep and keep behavior changes separate for review.

• The runner already requests cancellation after 10 minutes in YARN’s `RUNNING` state. Queueing and cancellation can take longer. I also found a hardcoded `50` in the dump waits and replaced it with the schedule constant so an earlier start will still select the correct hour.

• Interesting DAG to finish our review with. `games_opensearch` already uses the new Spark runner introduced in MLDE-667, which specifically addresses hanging Spark applications.

## 1. Prep — completed

- Added descriptive module docstring and `doc_md`.
- Added `gold` tag.
- Replaced hardcoded `50` in PostgreSQL sensor offsets with `DAG_START_MINUTES`.
- Preserved existing execution parameters.

## 2. Upstream and downstream dependencies

| Upstream DAG | Schedule | Required data |
|---|---|---|
| `postgres_dumps` | :10 | `post`, `account`, `account_games` |
| `dimensions__hourly` | :10 | User profile history |

I've verified these dependencies against [GameRegionCounts.scala](etl/src/main/scala/com/gameram/batch/games/GameRegionCounts.scala). All four are justified and target the correct hourly partition.

**Downstream:** no dependent Airflow DAGs found. The final consumer is the OpenSearch game index.

## 3. Spark execution and hanging jobs

The existing runner provides several recovery mechanisms.

| Parameter | Current value |
|---|---:|
| Spark execution timeout per attempt | 10 min |
| Maximum Spark submissions | 3 |
| YARN polling interval | 33 sec |
| Airflow task retries | 1 |
| Airflow retry delay | 1 min |
| Automatic cancellation | Enabled |
| DAG failure cleanup | Enabled |

An important detail: **the 10-minute execution timeout starts when YARN first reports `RUNNING`.**

Time spent waiting in the YARN queue and confirming cancellation can extend the overall duration considerably. This could explain the observed 42-minute maximum, although we'd need execution logs to confirm it.

I would preserve the runner's configuration for now.

## 4. Schedule considerations

| Start | Typical finish | Maximum observed duration applied |
|---|---:|---:|
| :35 | :45 | Next hour :17:46 |
| **:40** | **:50** | Next hour :22:46 |
| :45 | :55 | Next hour :27:46 |
| :50 | Next hour :00 | Next hour :32:46 |

I'd prefer **`:40`**. Both upstream DAGs should ordinarily have finished by then, and we gain ten minutes of additional headroom before the hourly boundary.

## 5. Preliminary recommendations

| Parameter | Current | Proposed |
|---|---:|---:|
| Schedule UTC | :50 | **:40** |
| DAG timeout | 60 min | 60 min |
| External sensor timeout | 60 min | **15 min** |
| S3 marker timeout | 5 min | 5 min |
| Spark attempt timeout | 10 min | 10 min |
| Maximum Spark attempts | 3 | 3 |
| Max active tasks | 2 | **4** |
| Max active runs | 1 | 1 |
| Catchup | False | False |

Four active tasks will allow all four upstream sensors to operate concurrently.

One active run remains important because successive runs update the same OpenSearch documents. An older run finishing late could overwrite newer statistics.

## 6. Future investigation

I'd record the intermittent Spark hangs as a separate investigation, concentrating on YARN queue time, actual execution time, cancellation latency and Spark stage metrics.

**Validation passed** — 42 tests and 16 subtests, DAG discovery, serialization and partition alignment. Findings recorded in task notes.

What do you think about `:40`?


Q:

› Yes, I agree. And I want you consider one more thing: opensearch update takes 3 to 6 minutes and consume airflow worker resources. So, the schedule for *:50 was selected in hope to use time window when airflow workers are less loaded. Any thoughts on this matter?


A:

• I’ll compare when the OpenSearch update would actually occupy a worker at `:40`, `:45`, and `:50`, including overlap with the next hour’s Bronze DAGs.

• Yes, that's an important consideration. The original motivation for `:50` makes sense, especially given our limited MWAA capacity.

I checked the implementation. The OpenSearch update:

- Loads Parquet data into Pandas on the Airflow worker.
- Converts it into Python dictionaries.
- Updates OpenSearch documents individually, synchronously.
- Occupies one worker slot throughout those 3–6 minutes.

Meanwhile, the Spark runner releases its worker slot between YARN status checks through deferral.

## 1. Expected worker occupancy

Assuming five minutes of Spark execution and ignoring orchestration overhead:

| DAG start | OpenSearch update starts | Update finishes |
|---|---|---|
| :35 | :40 | :43–:46 |
| **:40** | **:45** | **:48–:51** |
| :45 | :50 | :53–:56 |
| :50 | :55 | :58–:01 |

## 2. Expected hourly workload

Given our updated schedules:

| Time window | Expected Airflow workload |
|---|---|
| :00–:10 | Very high — Bronze |
| :10–:25 | High — Bronze and Silver |
| :25–:35 | High — Silver and Gold |
| :35–:45 | Decreasing — Gold |
| :45–:55 | Relatively low |
| :55–:00 | Relatively low, approaching Bronze burst |

These are estimates based on scheduling, pending actual worker utilization measurements.

## 3. My recommendation

**I would still choose `:40`.** It actually serves your original intention quite well. The worker-intensive operation should fall within the relatively quiet `:45–:55` window, with some additional room for Spark delays.

`:45` is also reasonable, although it provides less protection against overrunning into the next Bronze processing window.

## 4. Future optimization

This DAG is another good candidate for our dedicated optimization task. We could replace individual document updates with the OpenSearch Bulk API, preserving partial failure handling and retry semantics.

That could substantially reduce network round trips and worker occupancy.

I've recorded this proposal and the worker utilization considerations in our task notes. No code changes yet.


Q:

› OK, yes, I was palanning to rewrite opensearch updater later, using bulk API. OK, *:40 min it is.


A:

• I’ll set `games_opensearch` to `:40`, apply the agreed sensor and concurrency limits, and verify the hourly partitions. The Bulk API rewrite stays in the optimization notes.

• Implemented the agreed changes for `games_opensearch`.

| Parameter | Previous | New |
|---|---:|---:|
| Schedule UTC | :50 | **:40** |
| External sensor timeout | 60 min | 15 min |
| Max active tasks | 2 | 4 |

All other parameters remain unchanged. Bulk API optimization is recorded for future work.

**Validation passed** — 43 tests and 16 subtests, DAG discovery, serialization and partition alignment.

**Ready for review.** This is our last DAG!


Q:

› Great, approved and commited


A:

• I’ll verify the final commit and check the DAG inventory before marking the scheduling review complete.

• Confirmed commit `3247b663`. Working tree clean. Task notes updated.

## 🎉 All 35 DAGs reviewed, approved and committed!

| Layer | Completed |
|---|---:|
| Infrastructure | 6/6 |
| Bronze | 5/5 |
| Silver | 7/7 |
| Gold | 17/17 |
| **Total** | **35/35** |

### Suggested next steps

1. Review the consolidated schedule and expected workload distribution.
2. Perform a final cross-DAG dependency and configuration review.
3. Update project documentation, including layer descriptions and tags.
4. Consolidate future optimization proposals.
5. Prepare the merge request description with rollout considerations.

I'd start with the **consolidated schedule review**, so we can evaluate the overall result of our work.


Q:

› Exactly. And during documentation update, we should add some sort of summary chapter, explaining that in this task we changed schedule for all dags, and this change have significant consequences for inter-dag dependencies and backfill, and history. Layers, time-tables and dag dependencies graphs should be there too as illustrative materials.


A:

• I’ll record the documentation requirements and start the consolidated schedule review. I’ll compare the branch with its merge base so the summary can distinguish DAGs whose schedules moved from those whose timing stayed the same.

• I found 32 timing changes across the 35 active DAGs. I’ll put the before-and-after timetables and dependency graphs in a local review draft, with a worked example showing why an old run and a backfill can target the same partition under different logical dates.

• Agreed. This deserves a dedicated chapter in the Airflow documentation.

I've recorded the requirements and prepared a [preliminary documentation draft](./.local/MLDE-183-schedule-review.md) containing:

- **MLDE-183 summary** — motivation, scope and scheduling changes.
- **Historical compatibility** — logical dates, data intervals and partition alignment.
- **Backfill and rerun considerations** — sensor compatibility, duplicate processing and external side effects.
- **Layers and tags** — Bronze, Silver, Gold and Infrastructure.
- **Before-and-after timetables** — hourly, daily and infrastructure DAGs.
- **Dependency graphs** — separate Mermaid diagrams for hourly and daily processing.

### Initial consolidated review findings

| Metric | Before | After |
|---|---:|---:|
| Daily data DAGs starting during peak activity | 12 | 2 |
| Daily data DAGs starting during low activity | 3 | 12 |

Of 35 reviewed DAGs, **32 changed their scheduled start times**. Three retained their existing cadence.

The recorded dependency graph contains 48 direct dependencies and no cycles.

Let's review the consolidated schedule and workload distribution next, before finalizing the documentation.


Q:

› Lets


A:

• I’ll compare the old and new schedules, check where hourly and daily work overlap, and flag the time windows most likely to put pressure on MWAA, Spark, or ClickHouse.

• The daily schedule shows a clear shift out of peak hours. The hourly picture is mixed. The three Bronze DAGs now start within one minute and can collectively request up to 60 tasks against 30 worker slots at maximum scale. I’ll separate configured limits from measured demand in the review.

• The timing check found a concrete risk around `:35`. Two feed DAGs can stop waiting for dumps five minutes before `postgres_dumps` reaches its own timeout. I’ll flag that separately from the workload estimates, since the useful measure is when each required table is ready.

• # Consolidated schedule review

I've prepared an [interactive workload comparison](./.local/MLDE-183-workload.html) with the old and new schedules, historical mean and maximum durations, concurrency limits and remaining hourly time budgets.

My overall assessment is that **the daily schedule has improved considerably. The hourly schedule is better organized, but several potential bottlenecks remain.**

## 1. Hourly schedule

| Start | DAG | Layer | Max tasks | Time budget |
|---|---|---|---:|---:|
| :00 | `events__hourly` | Bronze | 20 | 60 min |
| :00 | `postgres_history` | Bronze | 20 | 60 min |
| :01 | `compactions` | Bronze | 20 | 59 min |
| :10 | `dimensions__hourly` | Silver | 6 | 50 min |
| :10 | `game_recommendations_datasets` | Silver | 4 | 50 min |
| :10 | `postgres_dumps` | Silver | 20 | 50 min |
| :15 | `gyml_gnn_user_index_update_v2` | Gold | 10 | 45 min |
| :25 | `cold_games_recommendation` | Gold | 1 | 35 min |
| :25 | `content_makers` | Gold | 5 | 35 min |
| :25 | `feed_als_features` | Gold | 5 | 35 min |
| :25 | `games_recommendation` | Gold | 2 | 35 min |
| :35 | `default_recommendations` | Gold | 1 | 25 min |
| :40 | `games_opensearch` | Gold | 4 | 20 min |

Additionally, `users_moderation_candidates` runs every seven minutes independently.

### Distribution of scheduled starts

| Time window | Before | After |
|---|---:|---:|
| :00–:14 | 4 | 6 |
| :15–:29 | 8 | 5 |
| :30–:44 | 0 | 2 |
| :45–:59 | 1 | 0 |

The new schedule establishes a clear progression through the processing layers. Actual worker utilization remains to be measured.

## 2. Daily schedule

| UTC | DAG | Layer |
|---|---|---|
| 00:35 | `compactions_daily_sensors` | Silver |
| 00:45 | `top_content` | Gold |
| 05:35 | `entities` | Silver |
| 05:40 | `common_metrics` | Gold |
| 05:45 | `chats__daily` | Gold |
| 06:30 | `moderation__daily` | Gold |
| 06:40 | `marts__analytics` | Gold |
| 06:50 | `clickhouse__kafka_staging` | Silver |
| 07:30 | `feed_als_ml_train` | Gold |
| 07:35 | `gyml_basic_index` | Gold |
| 07:55 | `clickhouse_backup` | Infra |
| 08:35 | `games_metrics` | Gold |
| 08:45 | `entities__dbt_daily` | Silver |
| 09:35 | `games_series` | Gold |
| 09:45 | `games_w2v_graph` | Gold |
| 09:45 | `streaming_emr_restart` | Infra |
| 10:45 | `adjoe_reports__daily` | Bronze |
| 11:45 | `postgres_dump_retention` | Infra |
| 17:55, 21:55 | `emr_clusters_terminate` | Infra |
| 20:55 | `ml_training_ec2` | Infra |
| 21:45 Monday | `superset_backup` | Infra |

### Distribution relative to user activity

Excluding infrastructure DAGs:

| Activity window | Before | After |
|---|---:|---:|
| Peak, 22:00–05:00 | 12 | **2** |
| Low, 05:00–10:00 | 3 | **12** |
| Other | 0 | 1 |

This is a substantial improvement. Both remaining peak-period DAGs have previously discussed reasons for their schedules.

## 3. Potential problems worth discussing

### 🔴 #1 — Bronze concurrency

Our biggest infrastructure concern.

| Parameter | Before | After |
|---|---:|---:|
| `events__hourly` max tasks | 12 | 20 |
| `postgres_history` max tasks | 16 | 20 |
| `compactions` max tasks | 8 | 20 |
| **Combined ceiling** | **36** | **60** |
| MWAA maximum worker slots | 30 | 30 |

All three DAGs now start within one minute.

At `:10`, Silver adds another 30 potential concurrent tasks.

These are configured ceilings. Actual demand depends on task readiness, sensor rescheduling, dependencies and worker autoscaling. Nevertheless, this is the first place I'd monitor after deployment.

### 🔴 #2 — GYML hourly completion

Applying historical durations to the new schedule as a stress test gives the following results.

| DAG | Available | Historical mean | Historical max |
|---|---:|---:|---:|
| `gyml_gnn_user_index_update_v2` | 45 min | 🔴 53:58 | 🔴 66:28 |
| `cold_games_recommendation` | 35 min | 26:00 | 🔴 35:19 |
| `games_recommendation` | 35 min | 33:03 | 🔴 40:23 |
| `default_recommendations` | 25 min | 19:27 | 🔴 26:54 |
| `games_opensearch` | 20 min | 09:59 | 🔴 42:46 |

Historical durations include waiting time under the old schedule and dependency graph.

GYML is the only hourly DAG whose historical **mean** exceeds its new budget. We need approximately nine minutes of improvement to satisfy the hourly requirement on average.

Given our dependency reorganization, that seems possible.

### 🟡 #3 — Sensor timeout consistency

I found several cases where downstream sensors could time out while the upstream DAG is still legitimately executing.

| Consumer | Nominal wait deadline | Producer DAG deadline |
|---|---:|---:|
| `dimensions__hourly` | :30 | :40 |
| `postgres_dumps` | :30 | :40 |
| `content_makers` | :35 | :40 |
| `feed_als_features` | :35 | :40 |
| `default_recommendations` | :50 | :55 |

These assume on-time starts. Individual producer tasks may finish substantially earlier than their DAGs.

I'd review these cases individually before deciding whether to increase timeouts.

### 🟡 #4 — Four Gold DAGs starting at :25

Their combined concurrency ceiling is 13 tasks.

They also compete for batch EMR capacity with GYML, potentially submitting several Spark applications around the same time.

I would initially retain the schedule and monitor YARN queue duration.

### 🟡 #5 — Daily ClickHouse workload

The `06:30–06:50` window contains three daily data DAGs.

Our primary safeguard is `heavy_dbt_pool`, which must be created with exactly one slot before deployment.

We should monitor ClickHouse memory consumption and exception code 241 after rollout.

### 🟢 #6 — Daily infrastructure overlap

I see no immediate reason to change the infrastructure schedules. The simultaneous `games_w2v_graph` and `streaming_emr_restart` starts at 09:45 target different EMR clusters.

## 4. Overall assessment

| Objective | Assessment |
|---|---|
| Establish processing layer hierarchy | ✅ |
| Eliminate mutual DAG dependencies | ✅ |
| Reduce daily peak-period workload | ✅ |
| Improve hourly scheduling distribution | ✅ Structurally |
| Prevent concurrent Redis updates | ✅ Safeguards implemented |
| Reduce ClickHouse memory contention | 🟡 Requires production validation |
| Complete hourly processing before :00 | 🟡 Requires production validation |
| Balance MWAA worker utilization | 🟡 Requires production validation |

All findings are recorded in the task notes. No code changes made.

I'd suggest discussing **#1 — Bronze concurrency** first, followed by **#3 — sensor timeout consistency**. These are the two topics where we could still make meaningful adjustments within our current scope.


Q:

› Good job! Althoug nothing critical, but some points worth discussing before moving forward. Bronze concurrency: well, scheduling resources is one of the toughest problems. We have limited resources (airflow, clickhouse, emr cluster) and we can't increase it right now (maybe later in some point), so we have to make most of what we have, right? First of all, we need the bronze to finish as soon as possible, so we start all bronze dags at the start of the hour. Nothing we can do about amount of tasks. All we can do now is optimize bronze tasks and their orchestration so each task spent minimal resources possible, and orchestration spent minimal time possible. If you have recommendations for this matter feel free to discuss


A:

• I’ll check where the three Bronze DAGs spend worker time, how they queue work in ClickHouse and EMR, and which changes could shorten the path to downstream data without adding capacity.

• I agree with your reasoning. Given our fixed infrastructure capacity, **I would keep all three Bronze DAGs starting at `:00` and `:01`, with their current concurrency limits.**

Delaying Bronze processing reduces the time available to every subsequent layer.

However, I investigated the current implementation a little deeper and found several interesting optimization opportunities.

## 1. Prioritize important data sources

This is probably the most interesting improvement within our current scope.

Currently, Airflow has no explicit knowledge of which Bronze tasks are most important to downstream DAGs.

For example, `postgres_history` processes 54 tables in production, but only six of them are required to unblock `dimensions__hourly`:

- `account`
- `account_device`
- `account_languages`
- `blocked_email_domains`
- `device_languages`
- `mobile_device_info`

Similarly, `game_recommendations_datasets` requires only four of 37 compacted topics:

- `status-event`
- `modify-post`
- `post-seen-queue`
- `user-event`

If we prioritize these particular processing chains, Silver could start actual computation earlier, even while Bronze continues processing other tables and topics.

We could achieve this using `priority_weight`, without changing task counts, dependencies or infrastructure capacity.

## 2. Review existing Airflow task priorities

I calculated the effective task priorities using our local Airflow 2.10.3 environment.

| DAG | Task | Effective priority |
|---|---|---:|
| `compactions` | `wait_kafka` | 5 |
| `compactions` | `check_partition_s3` | 4 |
| `postgres_history` | `wait_kafka` | 4 |
| `events__hourly` | `wait_kafka` | 3 |
| `postgres_history` | `dbt_run__raw_history` | 3 |
| `postgres_history` | `dbt_run__scd2` | 2 |
| `events__hourly` | dbt model | 2 |
| `compactions` | `add_step_compaction` | 2 |
| `compactions` | `watch_step_compaction` | 1 |
| `postgres_history` | `check_schema_contract` | 1 |

Notice something interesting?

**Every Kafka sensor has higher priority than most actual processing tasks.**

This comes from Airflow's default `downstream` weight rule, which calculates priority based on downstream tasks within the same DAG.

Under resource contention, this can favor starting additional input checks while already-ready data awaits processing. Actual impact depends on scheduler batches, pools and executor queues.

We already addressed a similar issue with external task sensors earlier.

I think this deserves individual consideration.

## 3. Optimize Kafka sensors

Our three Bronze DAGs collectively have approximately:

| DAG | Kafka sensors |
|---|---:|
| `postgres_history` | 54 |
| `compactions` | 37 |
| `events__hourly` | 27 |
| **Total** | **118** |

Each sensor poke currently:

1. Creates a Kafka consumer.
2. Retrieves topic metadata.
3. Retrieves committed offsets.
4. Retrieves offsets corresponding to the target timestamp.
5. Retrieves watermarks for each partition individually.
6. Closes the consumer.

For future optimization, I see several opportunities:

- Request watermarks only when necessary to determine readiness.
- Guarantee consumer cleanup on exceptions.
- Reuse readiness information for the 20 topics shared between `compactions` and `events__hourly`.
- Evaluate a deferrable implementation with a suitable asynchronous Kafka client.

I would keep the existing 120-second poke interval for now. Reducing it globally could increase orchestration overhead considerably.

## 4. Reduce dbt invocation overhead

We've already documented this proposal, but it remains particularly attractive.

| DAG | Current dbt invocations per hour |
|---|---:|
| `events__hourly` | 27 |
| `postgres_history` | 108 |
| **Total** | **135** |

Each invocation carries process initialization, project loading and other orchestration overhead.

Combining raw history and SCD2 processing into one dbt invocation per PostgreSQL table would potentially eliminate **54 dbt invocations every hour**, or **1,296 per day**.

Further batching could reduce this considerably, subject to dependency, retry and memory considerations.

## 5. Reduce Spark application overhead

Another previously documented opportunity.

`compactions` currently submits up to 37 independent Spark applications every hour.

Batching topics could reduce:

- Spark application startup overhead.
- YARN application queue pressure.
- EMR API calls.
- Airflow task scheduling overhead.
- Sensor executions.

We should preserve individual topic readiness and avoid making fast topics wait for slow ones.

## 6. Eliminate unnecessary DAG parsing work

I also verified that parsing `compaction_dag.py` still performs one S3 configuration read and **37 S3 configuration writes per parse** with the repository configuration.

Moving configuration generation into the deployment pipeline would eliminate this recurring work and reduce scheduler-side overhead.

## 7. Recommended priorities

| # | Improvement | Potential benefit | Scope |
|---|---|---|---|
| 1 | Prioritize critical upstream data | High | Current task |
| 2 | Adjust effective task priorities | Medium–high | Current task |
| 3 | Optimize Kafka sensor implementation | Medium | Future optimization |
| 4 | Batch dbt invocations | High | Future optimization |
| 5 | Batch Spark compactions | High | Future optimization |
| 6 | Remove DAG parsing S3 writes | Medium | Future optimization |
| 7 | Shared Kafka readiness | Medium–high | Future optimization |

These benefit estimates are preliminary and require production measurements.

---

**My recommendation for MLDE-183 is to concentrate on points #1 and #2.** Both directly concern scheduling, fit our constraints and can potentially improve downstream readiness without increasing infrastructure capacity.

Everything else should remain in the dedicated optimization task.

I've recorded the findings. No code changes made.

I'd start with **#2 — effective task priorities**, because I think we have an opportunity to improve orchestration across all three Bronze DAGs with relatively little effort.


Q:

› Yes, all valid points, thanks. I agree, we should work now on improvements #2, #1. By the way, probably we should move 'compactions' to *:00, because one minute delay not helping much but require maintain compatibility with old schedule. Agree?


A:

• I’ll check what `:00` would change for Kafka readiness and historical runs, then trace which Bronze tasks actually unblock Silver and Gold before proposing priority values.

• Moving to `:00` would still require the historical `:15` lookup. I also found a five-second guard in the Kafka sensor. I’ll test how that interacts with the two-minute polling interval and check a priority configuration locally without changing the branch.

• I agree that `:00` is worth reconsidering. However, after checking the implementation, **I'd still slightly prefer `:01` for compactions.**

## 1. Compactions start time

There are three considerations.

### Historical compatibility

Moving to `:00` won't eliminate the compatibility requirement.

| Schedule | Logical date example |
|---|---|
| Deployed | `2026-12-23 14:15` |
| Proposed `:01` | `2026-12-23 14:01` |
| Alternative `:00` | `2026-12-23 14:00` |

Both new schedules require compatibility with historical `:15` runs. Our existing sensor implementation handles either alternative.

### Kafka readiness

I verified that `KafkaTimestampSensor` calculates exactly the same target timestamp for both schedules.

However, it also has two interesting parameters:

```python
clock_offset_millis = 5000
poke_interval = 120
```

If a sensor starts within five seconds of the hour boundary, it immediately returns `False` and reschedules.

Consequently, a `:00` start could occasionally produce a later successful check than a `:01` start.

### Late source files

Our original motivation for choosing `:01` was to accommodate late source files. This is especially relevant because compactions can declare a partition empty.

Given the relatively short mean duration of 9:21, I think sacrificing one minute is acceptable.

**My vote is to retain `:01`.**

---

## 2. Bronze task priorities

I've prepared and tested a possible priority configuration using temporary DAG copies in local Airflow.

I propose three absolute priority levels.

| Priority | Purpose |
|---:|---|
| **1** | Ordinary input waiting and auxiliary operations |
| **2** | Ordinary processing and critical input waiting |
| **3** | Critical processing |

### `events__hourly`

| Task | Current | Proposed |
|---|---:|---:|
| Kafka sensor | 3 | 1 |
| dbt model | 2 | 2 |

### `postgres_history`

| Task | Current | Ordinary | Critical |
|---|---:|---:|---:|
| Kafka sensor | 4 | 1 | 2 |
| Raw history | 3 | 2 | 3 |
| SCD2 | 2 | 2 | 3 |
| Schema contract | 1 | 1 | 1 |

### `compactions`

| Task | Current | Ordinary | Critical |
|---|---:|---:|---:|
| Kafka sensor | 5 | 1 | 2 |
| Check S3 partition | 4 | 2 | 3 |
| Submit Spark step | 2 | 2 | 3 |
| Watch Spark step | 1 | 2 | 3 |
| Create empty marker | 1 | 2 | 3 |

## 3. Critical data sources

For the initial implementation, I suggest prioritizing inputs required by the earliest Silver consumers.

| Bronze DAG | Critical source | Silver consumer |
|---|---|---|
| `postgres_history` | `account` | `dimensions__hourly` |
| | `account_device` | |
| | `account_languages` | |
| | `blocked_email_domains` | |
| | `device_languages` | |
| | `mobile_device_info` | |
| `compactions` | `status-event` | `game_recommendations_datasets` |
| | `modify-post` | |
| | `post-seen-queue` | |
| | `user-event` | |

We could also consider prioritizing inputs required by GYML, given its particularly tight time budget.

## 4. Implementation approach

Airflow supports `default_args` at the TaskGroup level:

```python
with TaskGroup(
    group_id=group_id,
    default_args={
        "weight_rule": "absolute",
        "priority_weight": 3 if is_critical else 2,
    },
) as tg:
    ...
```

Individual tasks can override the group's priority where necessary.

I've verified the resulting effective priorities through local DAG parsing and serialization. No production performance measurements yet.

**One caveat:** priorities influence scheduling order under contention. They cannot guarantee execution order or reserve worker capacity. We should monitor ordinary tasks for starvation and Kafka sensor timeouts.

No tracked files changed yet.

What do you think about this three-level priority scheme?


Q:

› Yes and yes, for compactions start on *:01, and priority_weight. I'm not sure about emp watch sensors, but OK.


A:

• I’ll keep `compactions` at `:01` and apply the three priority levels. I’ll check the EMR watchers specifically, since their priority affects how quickly Airflow notices completion and releases downstream work.

• The three DAGs now parse with the agreed weights. I’ll add regression tests that compare the prioritized tables and topics with the actual Silver sensors, including both the EMR watcher and the empty-partition writer.

• Implemented the three-level absolute priority scheme across all three Bronze DAGs. `compactions` remains at `:01`.

| Task | Ordinary | Critical |
|---|---:|---:|
| Kafka sensor | 1 | 2 |
| dbt processing | 2 | 3 |
| S3 partition check | 2 | 3 |
| Spark submission | 2 | 3 |
| EMR watcher | 2 | 3 |
| Empty marker creation | 2 | 3 |
| Schema contract check | 1 | 1 |

Critical priorities apply to the six PostgreSQL tables required by `dimensions__hourly` and four topics required by `game_recommendations_datasets`.

Regarding EMR watchers, I've retained their processing priority because their completion releases downstream dependencies. I've also recorded this as a specific monitoring consideration after deployment.

**Validation passed:**
- 16 tests and 16 subtests.
- Effective priorities verified across all 453 task definitions in the repository configuration.
- Schedules, dependencies, pools, retries and concurrency limits unchanged.

Ready for review.


Q:

› Approved and commited. It was improvement #2?


A:

• I’ll verify the commit and check it against both priority improvements.

• Actually, we implemented **both improvements** in commit `024d6cc1`.

- ✅ **#2 — Effective task priorities.** Three-level absolute priority scheme across Bronze DAGs.
- ✅ **#1 — Critical data sources.** Higher priorities for six PostgreSQL tables and four Kafka topics required by Silver.

Both are complete. Task notes updated.

Next discussion topic is **sensor timeout consistency** from our consolidated schedule review.


Q:

› Great! OK, show me table again, demonstarting this inconsistency?


A:

• ## Sensor timeout consistency

| Consumer DAG | Start | Sensor timeout | Wait deadline | Producer DAG | Producer deadline | Gap |
|---|---:|---:|---:|---|---:|---:|
| `dimensions__hourly` | :10 | 20 min | :30 | `postgres_history` | :40 | **10 min** |
| `postgres_dumps` | :10 | 20 min | :30 | `postgres_history` | :40 | **10 min** |
| `content_makers` | :25 | 10 min | :35 | `postgres_dumps` | :40 | **5 min** |
| `feed_als_features` | :25 | 10 min | :35 | `postgres_dumps` | :40 | **5 min** |
| `default_recommendations` | :35 | 15 min | :50 | `content_makers` | :55 | **5 min** |

All deadlines assume on-time starts and are expressed in UTC minutes of the hour.

The potential problem is that **a downstream sensor can time out while its upstream DAG is still legitimately running.**

However, these consumers wait for individual upstream tasks, which may finish considerably earlier than the entire producer DAG.

### Relevant historical durations

| Producer DAG | Mean duration | Max duration |
|---|---:|---:|
| `postgres_history` | 20:05 | 24:05 |
| `postgres_dumps` | 24:14 | 28:28 |
| `content_makers` | 12:16 | 20:26 |

I'd classify these inconsistencies as potential risks rather than confirmed defects.


Q:

› I don't see it as a crime either, but to make schedule a bit cleaner we could increase consumer's timeouts, right?


A:

• Yes, absolutely. I'd prefer consistent timeouts where the consumer's own time budget permits it.

### Proposed adjustments

| Consumer DAG | Current sensor timeout | Proposed | New wait deadline | Consumer DAG deadline |
|---|---:|---:|---:|---:|
| `dimensions__hourly` | 20 min | 30 min | :40 | **:35** |
| `postgres_dumps` | 20 min | 30 min | :40 | **:40** |
| `content_makers` | 10 min | 15 min | :40 | :55 |
| `feed_als_features` | 10 min | 15 min | :40 | :60 |
| `default_recommendations` | 15 min | 20 min | :55 | :75 |

There is one complication with the first two DAGs.

- **`dimensions__hourly`** — the proposed sensor timeout exceeds its own DAG timeout.
- **`postgres_dumps`** — the proposed sensor timeout consumes its entire DAG budget.

We could adjust their DAG timeouts accordingly.

### My recommendation

| DAG | Sensor timeout | DAG timeout |
|---|---:|---:|
| `dimensions__hourly` | 20 → 30 min | 25 → 40 min |
| `postgres_dumps` | 20 → 30 min | 30 → 40 min |
| `content_makers` | 10 → 15 min | 30 min |
| `feed_als_features` | 10 → 15 min | 35 min |
| `default_recommendations` | 15 → 20 min | 40 min |

For `content_makers` and `feed_als_features`, I'd increase only the PostgreSQL dump sensor timeouts.

However, increasing the Silver DAG timeouts introduces another inconsistency with their Gold consumers. We could end up chasing timeout alignment throughout the entire pipeline.

**My preference is to adjust the three Gold DAGs now and leave the two Silver DAGs unchanged**, given their historical runtime statistics.

What do you think?


Q:

› which are gold?


A:

• | DAG | Layer | Proposed sensor timeout |
|---|---|---:|
| `dimensions__hourly` | Silver | Unchanged |
| `postgres_dumps` | Silver | Unchanged |
| `content_makers` | **Gold** | 10 → 15 min |
| `feed_als_features` | **Gold** | 10 → 15 min |
| `default_recommendations` | **Gold** | 15 → 20 min |

For the first two Gold DAGs, only PostgreSQL dump sensors would change.


Q:

› well, it is an acceptable compromise, OK, agree.


A:

• I’ll update the three Gold DAGs and verify that the Silver DAGs, S3 markers, and other sensor timeouts stay unchanged.

• Implemented the agreed compromise for three Gold DAGs.

| DAG | Upstream | Old timeout | New timeout |
|---|---|---:|---:|
| `feed_als_features` | `postgres_dumps` | 10 min | 15 min |
| `content_makers` | `postgres_dumps` | 10 min | 15 min |
| `default_recommendations` | `content_makers` | 15 min | 20 min |

Silver DAGs, schedules, DAG timeouts and other sensors remain unchanged.

Recorded the decision in task notes. All 12 tests and 16 subtests passed. Formatting and compilation checks passed.

**Ready for review.**


Q:

› Approved and commited.


A:

• I’ll verify the commit and record the approval in the task notes using the work-notes skill.

• Verified commit `90d2d52b`. Working tree is clean, and task notes are updated.

Next up is the remaining cross-DAG schedule review before we move on to documentation.


Q:

› OK, before we do that, let me show you error from gitlab pipeline: '''=========================== short test summary info ============================
FAILED tests/dags/test_games_opensearch.py::test_opensearch_waits_and_spark_use_same_hour_across_midnight - ModuleNotFoundError: No module named 'pandas'
============ 1 failed, 195 passed, 22 warnings in 148.39s (0:02:28) ============'''


A:

• I’ll trace where the test imports pandas and check how GitLab sets up the Airflow test environment.

• GitLab’s test requirements omit both `pandas` and `s3fs`. The DAG imports pandas indirectly during parsing, and the test’s S3 mock still requires `s3fs` to be installed. I’ll defer the Parquet helper import until the update task runs and mock the S3 module in the test.

• Fixed. The root cause was a difference between the local development environment and GitLab CI dependencies.

- Moved the pandas-dependent import inside `update_opensearch_index_task`, avoiding unnecessary imports during DAG parsing.
- Mocked `s3fs` in the test to prevent another missing dependency failure.

No dependency or scheduling changes.

**Validation:** Reproduced the failure locally, verified the fix with both libraries unavailable, and passed all five games DAG tests.

Ready for review and pipeline rerun.


Q:

› OK, approved and commited


A:

• I’ll verify the commit and record the approval in the task notes.

• Verified commit `1761a0b5`. Working tree is clean, branch is synchronized with origin, and task notes are updated.

GitLab pipeline results remain unverified.

Ready to resume the cross-DAG schedule review.


Q:

› OK, resume


A:

• I’ll resume the cross-DAG review by checking the committed schedules, sensor targets, and timeout budgets against the task notes. I’ll keep tracked files unchanged.

• The first pass found one dependency to investigate. The notes list `postgres_dumps` as an upstream DAG for GYML, but the parsed DAG shows only `compactions` and `dimensions__hourly`. I’ll check whether GYML reads dumps directly or the notes are stale.

• ## Cross-DAG review results

Good news. The dependency graph is consistent.

| Check | Result |
|---|---:|
| Active DAGs loaded and serialized | 35/35 |
| Schedules and layer tags matching inventory | 35/35 |
| External task sensors checked | 522 |
| Direct inter-DAG dependencies | 48 |
| Missing upstream task IDs | 0 |
| Incorrect logical dates at UTC year boundary | 0 |
| Circular dependencies | 0 |

All four memory-intensive dbt models use `heavy_dbt_pool`.

### Remaining timeout inconsistencies

I found three DAGs where sensor timeouts exceed their own DAG timeout.

| DAG | Sensor | Current | DAG timeout | Proposed |
|---|---|---:|---:|---:|
| `game_recommendations_datasets` | Compactions ×4 | 60 min | 35 min | 25 min |
| `games_metrics` | PostgreSQL dumps ×2 | 60 min | 30 min | 10 min |
| `streaming_emr_restart` | EMR checkpoint backup | 7 days¹ | 30 min | 20 min |

¹ Inherited Airflow default in the local environment.

These are minor inconsistencies. I recommend correcting them for clarity and earlier failure detection.

### Validation

- 147 tests and 71 subtests passed.
- Five ClickHouse integration tests require Docker, which is unavailable locally.
- Production workload performance remains to be verified after deployment.

Findings recorded in task notes. No tracked files changed.

**Shall we address these three timeout inconsistencies before proceeding to documentation?**


Q:

› To be clear: you propose to decrease sensor timeouts?


A:

• Yes, exactly. Decrease these seven sensor timeouts while keeping their DAG timeouts unchanged.

The reasoning is simple: waiting longer than the DAG itself is allowed to run makes little sense. Shorter sensor timeouts also leave some time for actual data processing.

However, earlier sensor failures are a trade-off, particularly for `game_recommendations_datasets`, where upstream compactions might occasionally run late.


Q:

› OK, agree


A:

• I’ll apply the three agreed timeout reductions, then verify the seven sensor values and confirm that the DAG limits and shared defaults stay unchanged.

• Implemented all seven sensor timeout reductions.

| DAG | Sensors | New timeout |
|---|---:|---:|
| `game_recommendations_datasets` | 4 | 25 min |
| `games_metrics` | 2 | 10 min |
| `streaming_emr_restart` | 1 | 20 min |

Verified that schedules, DAG timeouts, dependencies and shared defaults remain unchanged.

147 tests and 71 subtests passed. Five Docker-dependent integration tests excluded.

Task notes updated. **Ready for review.**


Q:

› OK, commited


A:

• I’ll verify the commit and update the task notes.

• Verified commit `77f60e9b`. Working tree is clean, and task notes are updated.

**Cross-DAG schedule review complete.** Next up is project documentation, including layers, schedules, dependency graphs, and implications for backfills and historical runs.


Q:

› Great! But I'm afraid we couldn't complete it in the 3% of 5h limit that left. Will it be safe to start anyway?


A:

• Yes, it’s safe. We can work incrementally and preserve progress in task notes.

However, with only 3% remaining, I recommend stopping here. We have a clean checkpoint:

- All 35 DAGs reviewed.
- Cross-DAG review completed.
- All changes committed.
- Documentation draft and optimization proposals saved locally.

Next session, we can start documentation with a fresh budget and full attention. No need to rush.


Q:

› OK, meanwhile I'll check the draft


A:

• Sure! The draft is in [MLDE-183-schedule-review.md](.local/MLDE-183-schedule-review.md).

It covers layers, schedules, dependency graphs, and backfill considerations. We'll review and refine it together next session.


Q:

› OK, draft is good, I like it. But for chapter 'Что проверить перед повторным запуском' I can't make sense from numbered list. In what case user should do what? We need more concrete instructions. Abstract warnings are good for preamble, not for todo list. And we should make a list of dags where we can't guarantee idempotence


A:

• I’ll turn the rerun checklist into instructions for specific situations and check the DAGs’ write paths to identify where rerunning a partition could change the result.

• I found several different rerun risks. `games_metrics` appends to ClickHouse, some Spark jobs can fail on existing output paths, and an older run can overwrite newer Redis or OpenSearch data. I’ll give each case its own action and distinguish confirmed behavior from cases where replay safety still needs verification.

• The draft now covers all 35 DAGs, including the sensor-only case. I’ll add one concrete ClickHouse check for `games_metrics` so an operator can tell when to stop before retrying an export.

• Updated the [documentation draft](.local/MLDE-183-schedule-review.md#L10).

Replaced the abstract checklist with two practical sections:

- **Как выбрать запуск** — specific scenarios, recommended actions, and a schedule migration example.
- **Где нельзя гарантировать идемпотентность** — covers all 35 active DAGs, distinguishing confirmed write risks, stale data publication, and cases requiring task-specific verification.

Also included a concrete `games_metrics` recovery example with a ClickHouse verification query.

The draft remains local. No tracked files changed.


Q:

› Perfect, informative and clear, thanks!


A:

• Glad it works for you! The updated draft is saved and ready for integration into project documentation next session.


Q:

› Great, we can start documentation phase


A:

• I’ll integrate the approved draft into the Airflow documentation, link it from the README, and check the schedules and dependency graphs against the current DAGs.

• I found two README details to update alongside the guide. The GYML example still uses `:19`, and the feed training section describes the epoch as the launch time. The current 07:30 run uses the 06:00 partition. I’ll also include the one-slot `heavy_dbt_pool` setup and monitoring guidance.

• All 35 DAGs loaded locally. The guide matches their current schedules, layer tags, and four heavy dbt assignments. The diagrams account for 45 Airflow dependencies and three S3 dependencies. I’ll finish by checking the Markdown and navigation links.

• Documentation is ready for review.

- [Schedule and dependencies guide](airflow/docs/schedule.md) — layers, UTC timetables, three Mermaid dependency graphs, heavy dbt pool configuration, backfill instructions and idempotence risks.
- [Airflow README](airflow/README.md) — navigation links and corrected GYML and ALS scheduling examples.

**Validation:** All 35 DAGs, 48 dependencies and four heavy dbt assignments match the documentation. Markdown structure and links passed checks. GitLab rendering remains unverified.

No DAG code changes. Task notes updated.


Q:

› Nice! Approved and commited


A:

• I’ll verify the documentation commit and record your approval in the task notes.

• Verified commit `bffc417b`. Working tree is clean, and task notes are updated.

**Documentation phase complete.**

Remaining work:
1. Consolidate future optimization proposals.
2. Prepare the merge request description and rollout plan.


Q:

› OK, lets do it


A:

• I’ll use the work-notes and GitLab MR description skills to prepare two local drafts, one for the optimization follow-up and one for the merge request with rollout and rollback steps.

• A merge preview against local `origin/develop` found one conflict in `content_makers.py`. The `account_marks` wait from `develop` is already in `content_makers_dag.py` on this branch. I’ll test that resolution in a temporary copy and document it for the merge. Your branch will stay unchanged.

• The temporary merge passed 147 DAG tests and 71 subtests. All 35 DAGs loaded, and the changes from `develop` were preserved. Five ClickHouse integration tests still need Docker. I’ll flag the temporary `catchup=False` deployment step in the rollout plan because the committed DAGs keep `catchup=True`.

• Prepared three documents in Russian, ready for review.

| Document | Contents |
|---|---|
| [Optimization proposals](.local/MLDE-183-optimization.md) | Consolidated findings, supporting evidence, proposed experiments and evaluation criteria |
| [MR description](.local/MLDE-183-mr.md) | Short, medium and full GitLab-ready variants |
| [Rollout and rollback plan](.local/MLDE-183-rollout.md) | Deployment prerequisites, schedule migration, monitoring and recovery |

**One merge conflict identified** against `develop` in `content_makers.py`. The proposed resolution passed local validation in a temporary copy, preserving all three relevant upstream changes.

- 35 DAGs loaded.
- 48 dependencies verified.
- 147 tests and 71 subtests passed.
- Five Docker-dependent integration tests remain for CI.

All documents are local. Your branch remains unchanged.

I suggest reviewing the optimization proposals first.


Q:

› OK, good. But we should work on rollout doc a bit more. First, we need to start with short description of what the problems are and what steps we have to execute to achieve successful deploy. Next, we should be more careful with names and terms describing artefacts and existing entities, some sort of glossary could help with that. Next, to describe a roll-out sequence, we should use an example with fixed dates and time, using 10AM .. 7PM as time window for operator's actions. Abstract descriptions in preamble, concrete examples in the main body of instructions, OK?


A:

• I’ll rewrite the rollout guide around a dated example, with a short problem statement, a glossary, and explicit checks before each action. I’ll also check how to keep operator work inside 10:00–19:00 while scheduled jobs continue overnight.


Q:

› UTC will do


A:

• I found a timing issue beyond the five daily DAGs. For example, after a 20:00 EC2 shutdown, deploying the new 20:55 schedule at midday can make yesterday’s 20:55 shutdown immediately due. I’ll simulate the dated sequence in Airflow 2.10.3 and mark any extra transition settings as proposals only.

• The local simulation reproduced the duplicate-run risk and confirmed the expected first intervals for all 34 cron schedules with the proposed settings. I’ll use 12–14 January 2027 for the example and separate overnight automatic runs from checks the operator performs the next morning.

• The guide now separates the three release versions, the operator’s actions, and Airflow’s automatic starts. I’ll check the tables against the simulation once more, including the 17:00 resumption and the following Monday’s Superset backup.

• Reworked the [rollout document](.local/MLDE-183-rollout.md).

It now includes:

- A short explanation of deployment risks and the transition strategy.
- A glossary of Airflow terminology and deployment artifacts.
- A concrete walkthrough for **12–14 January 2027**, with operator actions restricted to **10:00–19:00 UTC**.
- Expected logical dates, automatic overnight runs, verification steps and rollback examples.

**One important discovery:** the agreed temporary `catchup=False` setting for five daily DAGs doesn't cover all replay risks. I've proposed temporary `start_date` adjustments for 15 additional DAGs.

The proposed transition was simulated locally against Airflow 2.10.3 for all 34 cron schedules. No production settings or tracked files were changed.

I suggest reviewing those additional adjustments first.


Q:

› I added rollout instructions to codebase, still in review


A:

• I’ll locate the rollout instructions in the repository and update the task notes to show that they’re still under review.

• Verified commit `5d915402`. The [rollout instructions](airflow/MLDE-183-rollout.md) are now tracked in the repository.

Task notes updated. Status remains **under review**. I’ll use the tracked document for subsequent revisions.


Q:

› This text: '''Перед началом впишите в журнал три фактических SHA и ссылки на pipeline.
Используйте только проверенные ревизии с известным содержимым.''' bring some questions, for example: what subject do we talk about here? I assume it is an 'airflow project'? What is 'SHA'? Which 'pipeline'? 'Revisions' of what? You should name the subject clearly, and add that things (with which operator will be interacting) to the glossary.


A:

• I’ll clarify which repository, commits, and GitLab pipelines the operator needs, then update the glossary and the steps that refer to them.

• Updated the [rollout instructions](airflow/MLDE-183-rollout.md).

The glossary now explicitly defines:

- GitLab project `gameram/data` and its `airflow/` component.
- Amazon MWAA environment.
- Git commit SHA and code versions.
- Parent and child GitLab CI pipelines.
- `trigger-airflow` and `upload-dags` jobs.
- Operator’s deployment log.

Added a table for recording all three commit SHAs and corresponding pipeline links, with instructions for locating and verifying them.

Updated deployment and rollback steps to use these terms consistently.

**Ready for further review.**


Q:

› OK, good enough I think. It is a very complex instruction and I expect a lot of errors during its execution. Lets think for a moment, what will be broken if we just deploy a new version, as usual?


A:

• I’ll simulate a normal `upload-dags` deployment with the committed settings and compare the next runs with the last completed partitions. I’ll separate predictable scheduling effects from failures that depend on deployment timing or live data.

• In the 12:45 example, 27 DAGs had a run immediately due. Eight would wait for upstream timestamps that don’t exist in the old history. I also checked the following cycle and found no further missing timestamps under the same assumptions. The more serious risk is repeating infrastructure actions.

• Actually, I think we may have overengineered the rollout procedure. Let's distinguish temporary disruptions from genuinely dangerous consequences.

I simulated a regular deployment on **13 January 2027 at 12:45 UTC**, using Airflow 2.10.3, assuming all previous scheduled runs were created on time, without changing `catchup` or `start_date`.

**27 DAGs would immediately become eligible for execution.**

## 1. Dangerous consequences

| DAG | Expected consequence |
|---|---|
| `clickhouse_backup` | Second ClickHouse interruption and potentially another snapshot |
| `streaming_emr_restart` | Second restart of all streaming applications |
| `ml_training_ec2` | Unexpected daytime shutdown of the training instance |
| `postgres_dump_retention` | Repeated cleanup of the same date |

These are the ones I would definitely protect.

## 2. Expected sensor failures

Eight DAGs would look for upstream runs that never existed under the previous schedule.

| DAG | Missing upstream logical time |
|---|---|
| `games_metrics` | `postgres_dumps` at 23:10 |
| `games_w2v_graph` | `postgres_dumps` at 23:10 |
| `top_content` | `postgres_dumps` at 23:10 |
| `games_series` | `postgres_dumps` at 08:10 |
| `gyml_basic_index` | `postgres_dumps` and profiles at 06:10 |
| `feed_als_ml_train` | `feed_als_features` at 06:25 |
| `games_recommendation` | `game_recommendations_datasets` at 11:10 |
| `cold_games_recommendation` | `game_recommendations_datasets` at 11:10 |

Interestingly, these failures provide some protection against duplicate processing.

**The following scheduled runs should resolve their dependencies normally**, assuming successful upstream execution. I verified the next-cycle timestamp alignment in the simulation.

## 3. Repeated data processing

Several DAGs would attempt to process already processed partitions.

| Group | DAGs |
|---|---|
| Daily analytics | `entities`, `common_metrics`, `chats__daily`, `moderation__daily`, `marts__analytics` |
| Daily ingestion | `adjoe_reports__daily`, `clickhouse__kafka_staging`, `entities__dbt_daily` |
| Hourly ingestion | `dimensions__hourly`, `postgres_dumps` |
| Hourly recommendations | `content_makers`, `feed_als_features`, `default_recommendations` |
| Sensors only | `compactions_daily_sensors` |

Consequences range from harmless repeated checks to unnecessary computation, conflicting writes and possible data inconsistencies. We haven't established idempotence for every task.

## 4. Temporary resource pressure

The additional executions could cause:

- MWAA worker saturation.
- ClickHouse memory pressure.
- EMR queue growth.
- Additional sensor timeouts and retries.
- Delayed hourly results.

The actual magnitude remains unknown.

## 5. What should recover automatically?

- Regular hourly scheduling.
- Regular daily scheduling.
- Inter-DAG dependencies once the new schedule has established sufficient history.
- Historical compaction sensors, thanks to our compatibility implementation.

Failed runs and incorrect external writes would still require individual attention.

## My recommendation

I would seriously consider a **simplified rollout**, accepting some temporary failures and redundant computation.

| Measure | Recommendation |
|---|---|
| Create `heavy_dbt_pool` | Keep |
| Protect infrastructure DAGs | Keep |
| Protect non-idempotent operations | Keep |
| Temporary `start_date` modifications | Reconsider |
| Temporary `catchup=False` modifications | Reconsider |
| Multiple deployment versions | Try to eliminate |
| Monitor and resolve exceptional failures | Keep |

The simulation suggests that the permanent scheduling configuration is sound. The main problem is the transition itself.

I think our next discussion should focus on **which repeated executions we can safely tolerate**. That could substantially simplify the deployment procedure.


Q:

› I think we can safely tolerate all hourly repeated executions. But daily dags should be protected from it. Agree?


A:

• I agree with this as a **rollout strategy**, with one reservation regarding hourly publication tasks.

### Hourly DAGs

We can tolerate repeated execution, accepting temporary failures, additional resource consumption and delayed results.

The main precaution is to avoid concurrent writes from different hours, particularly to Redis and OpenSearch. Our GYML serialization mechanism already addresses part of this risk.

### Daily DAGs

Protect all daily DAGs from repeated execution. There are several good reasons:

- Unnecessary heavy computations.
- Potentially non-idempotent writes.
- Repeated infrastructure operations.
- Missing historical upstream dependencies.
- Simultaneous execution of jobs we deliberately separated.

### Simplified rollout strategy

| Category | Strategy |
|---|---|
| Hourly DAGs | Deploy normally, monitor |
| Daily data DAGs | Prevent repeated execution |
| Infrastructure DAGs | Prevent repeated operations |
| `users_moderation_candidates` | Deploy normally |
| Previously paused DAGs | Leave paused |

This also means we can **abandon temporary schedule configuration changes for hourly DAGs**, including the proposed `start_date` adjustment for `dimensions__hourly`.

Now we have a much simpler problem to solve: how to protect daily and infrastructure DAGs with minimal operator intervention and, ideally, a single deployment.


Q:

› OK, lets try it


A:

• I’ll test a single-deployment plan with hourly DAGs left running. I’ll check which daily and infrastructure DAGs can be protected by pausing alone, then update the rollout draft with the simplest approach that passes the date checks.


Q:

› probably it will be better if we save a new rollout plan to a different file


A:

• I’ll save the alternative in `airflow/MLDE-183-rollout-single-deploy.md` and leave the existing plan intact. Pausing alone still allows some daily DAGs to replay a date, so I’ll test one shared cutover date in temporary DAG copies and make that prerequisite explicit.

• The simulation found that 19 of the 21 daily and infrastructure DAGs could immediately schedule old work after a pause. With one proposed Airflow variable, all 21 selected the intended next run. I also checked that removing the variable after the first cycle restored the original start dates without replaying that cycle. This requires DAG support that isn’t in the branch yet.

• Saved the [alternative rollout plan](airflow/MLDE-183-rollout-single-deploy.md) separately. The original remains unchanged.

The proposed approach uses:

- One deployment.
- One temporary Airflow variable, `MLDE_183_CUTOVER_DATE`.
- No hourly DAG pauses.
- No changes to `catchup`.
- Automatic restoration of original start dates when the variable is removed.

Local simulation passed for all 21 daily and infrastructure DAGs.

**Important:** this approach requires implementing support for the new variable in 19 DAGs. I haven't changed any DAG code yet.

Ready for discussion.


Q:

› Good, commited. Now we need to implement support for Airflow variable, MLDE_183_CUTOVER_DATE?


A:

• I’ll check the committed rollout plan and implement `MLDE_183_CUTOVER_DATE` for the 19 DAGs it covers. I’ll test the first scheduled runs, removal of the variable, and what happens if its value is invalid.

• The implementation matched the rollout example for all 21 daily and infrastructure DAGs. Seventeen use the cutover date, two morning triggers use the following day, and two stay unchanged. I’ll add regression tests and update the guide to explain how invalid dates are handled.

• The local DAG suite passed with 174 tests and 71 subtests. I’ll rerun the cutover tests with the compatible SSH dependency and verify that the guide’s schedule table still matches the parsed DAGs. Five Docker-dependent ClickHouse tests remain outside this local run.

• Yes, implemented support for `MLDE_183_CUTOVER_DATE`.

The [shared helper](airflow/dags/util/mlde_183.py) handles all 19 participating DAGs.

| Variable state | Behavior |
|---|---|
| Missing | Original `start_date` |
| `2027-01-13` | January 13 UTC lower bound for 17 DAGs |
| Same value | January 14 UTC lower bound for two morning trigger DAGs |
| Invalid value | Explicit DAG import error |
| Removed | Original settings restored on reparse |

No changes to `catchup` or hourly DAGs.

Updated the [single-deployment rollout instructions](airflow/MLDE-183-rollout-single-deploy.md).

**Validation:** 174 tests and 71 subtests passed. All simulated first-run dates matched the rollout plan. Five Docker-dependent tests excluded.

Ready for review.


Q:

› Great, commited


A:

• I’ll verify the commit and record the cutover implementation in the task notes.

• Verified commit `fc2faa19`. Working tree is clean, and task notes are updated.

The single-deployment rollout implementation is complete. Next, we should update the MR description to reflect the simplified rollout procedure.


Q:

› yes, go


A:

• I’ll use the GitLab MR description skill to update all three Russian drafts against the committed single-deployment plan and verify the rollout steps against the code.

• Updated all three [MR description variants](.local/MLDE-183-mr.md) against `origin/develop`, including the single-deployment rollout, `MLDE_183_CUTOVER_DATE`, and latest validation results.

**One remaining blocker:** the merge preview still reports a conflict in `content_makers.py`. We should resolve it before merging into `develop`.

No tracked files were changed.


Q:

› Good, thanks. Don't worry about conflict resolution, it is a standard procedure during rollout, I'll take care of it


A:

• Understood, I'll leave conflict resolution to you. Everything else is ready for MR review.


Q:

› I'm confused, what is it about: 'Добавлено ...Временная граница `start_date` для 19 DAG'?


A:

• It describes the `MLDE_183_CUTOVER_DATE` mechanism we implemented for rollout.

When the variable is set, 19 DAGs temporarily override their `start_date` to prevent repeated processing of previously completed daily intervals.

- **17 DAGs** use the cutover date as the lower bound.
- **2 DAGs** (`clickhouse_backup`, `entities__dbt_daily`) use the following day.
- Removing the variable restores the original `start_date` values.

The wording in the MR is indeed somewhat abstract. I'd suggest replacing it with:

> Добавлена поддержка переменной Airflow `MLDE_183_CUTOVER_DATE` для предотвращения повторных запусков 19 DAG при переходе на новое расписание. После удаления переменной восстанавливаются исходные значения `start_date`.

This explains both the mechanism and its purpose.


Q:

› I see, OK


A:

• Great, we're on the same page.


Q:

› OK, now consider two today's sessions as one, and export today’s session, please


A:

• I’ll use the export-session-dialog skill to find both of today’s sessions and combine them into one chronological export.
