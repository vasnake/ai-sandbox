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

## 2026-12-14 airflow spark-submit

Q:

› Hi, about problem '### P3 — Select Python 3.11.15 in the new locked test instructions'. Should I change '.python-version' file?


A:

• Yes, I recommend changing [airflow/.python-version](/workspace/data/airflow/.python-version) from `3.11` to `3.11.15`.

This aligns it with [pyproject.toml](/workspace/data/airflow/pyproject.toml), which already requires `==3.11.15`.

The benefits are straightforward:

- Consistent Python version across development environments.
- Existing README commands work without explicit `--python` arguments.
- No dependency or `uv.lock` changes required.

This is the cleanest fix for the P3 finding.


Q:

› Done.


A:

• I’ll check the updated pin and run the README commands without `--python`.

• Verified. The **P3 finding is resolved**.

- Python 3.11.15 selected automatically.
- `uv sync --dev --locked` succeeded.
- All 32 Spark runner tests passed without `--python`.


Q:

› Great! About problem '### P2 — Retry transient YARN errors during DAG failure cleanup', what would be the simples fix?


A:

• The simplest fix is to reuse the existing `_request_error()` classification inside `cancel_active_application()` and apply the existing retry budget to transient HTTP errors.

In [runner.py](/workspace/data/airflow/dags/extentions/spark/runner.py:500), wrap the lookup and cancellation logic in `try/except`:

```python
for retry in range(lookup_retries + 1):
    try:
        active = [
            app
            for app in yarn.list_applications_by_tag(state.tag)
            if app.state not in TERMINAL_STATES
        ]

        # Keep the existing multiple-application warning.

        for app in active:
            self.log.warning("Killing app %s", repr(app))
            yarn.kill_application_by_id(app.id)

        if active:
            return

    except requests.RequestException as error:
        observation = self._request_error(error)
        if observation.permanent_error or retry == lookup_retries:
            raise

    if retry < lookup_retries:
        sleep(2)
```

This gives us:

- **Transient GET failure** — retry the lookup.
- **Transient PUT failure** — repeat the lookup before attempting cancellation again.
- **Permanent HTTP error** — fail immediately.
- **Exhausted retries** — propagate the last error.

The existing callback configuration already provides three attempts with two-second intervals.

I'd also add three regression tests covering transient GET failure, transient PUT failure, and permanent HTTP failure.

This is a small, localized change that requires no modifications to the state machine, callback interfaces, or timeout configuration.


Q:

› I was thinking about isolation. Probably we should isolate http requests errors close to call site? In our case, inside 'yarn' module? Is it wise?


A:

• Yes, I think that's a better architectural decision. There's already a relevant TODO in [runner.py](/workspace/data/airflow/dags/extentions/spark/runner.py:474).

```python
# TODO: move error processing close to request
```

I'd separate responsibilities as follows.

| Responsibility | Component |
|---|---|
| HTTP requests, response parsing, error classification | `YarnClient` |
| Retry policy, retry budget, delays | Runner |
| Lifecycle decisions | State machine |

Define two domain-specific exceptions in `yarn.py`:

```python
class YarnTransientError(Exception):
    """The request may succeed on retry."""


class YarnPermanentError(Exception):
    """Retrying the same request is unlikely to succeed."""
```

Then handle HTTP errors inside `YarnClient`, including `raise_for_status()`:

```python
except requests.RequestException as error:
    response = error.response
    if (
        response is not None
        and 400 <= response.status_code < 500
        and response.status_code not in {408, 429}
    ):
        raise YarnPermanentError(str(error)) from error

    raise YarnTransientError(str(error)) from error
```

The cleanup logic becomes simpler:

```python
except YarnTransientError:
    if retry == lookup_retries:
        raise
```

Permanent errors propagate naturally.

One detail to preserve is that `get_application_by_id()` treats HTTP 404 as an expected missing application.

**I'd recommend this approach.** It removes the runner's dependency on `requests`, centralizes error classification, and makes the runner tests independent of HTTP implementation details.


Q:

› Nice! I leke it, lets try it


A:

• I’ll move HTTP error classification into `YarnClient`, keep the retry budget in the runner, and add regression tests for cleanup and the existing 404 behavior.

• The runner now rechecks YARN after a timed-out kill request. I’ve added tests for both outcomes, whether the application has stopped or still needs cancellation. I’ll run the focused suite and check the diff.

• Implemented the refactoring and fixed the transient cleanup error finding.

- [yarn.py](/workspace/data/airflow/dags/extentions/spark/yarn.py) owns HTTP error classification through `YarnTransientError` and `YarnPermanentError`.
- [runner.py](/workspace/data/airflow/dags/extentions/spark/runner.py) owns retry policy and rechecks application state after ambiguous cancellation requests.
- [test_spark_runner.py](/workspace/data/airflow/tests/dags/test_spark_runner.py) includes seven new regression tests.

**Validation:** All 39 Spark runner tests passed. Black formatting, syntax compilation, and `git diff --check` passed.

The separate P2 finding about late submissions after DAG timeout remains open.


Q:

› Yes, about that: '### P2 — Reconcile outstanding submissions after DAG timeout'. Re-check please, is it still a problem?


A:

• I’ll recheck the current cleanup and submission paths, then simulate a DAG timeout while a submission is still pending.

• **Yes, it is still a problem, although the risk has decreased.**

The current implementation increased the cleanup retry interval from 2 to 15 seconds.

| Parameter | Previous | Current |
|---|---:|---:|
| Cleanup attempts | 3 | 3 |
| Retry interval | 2 s | 15 s |
| Cleanup window, excluding HTTP latency | 4 s | 30 s |
| Normal submission lookup window | 300 s | 300 s |

I reproduced both scenarios using simulated YARN responses and an interrupted SSH submission.

| Application becomes visible after | Result |
|---|---|
| 25 seconds | Successfully cancelled |
| 45 seconds | Missed by cleanup |

Once the DAG times out, Airflow skips the deferred task. After the cleanup callback finishes, nothing continues monitoring the outstanding submission.

**My assessment:** I'd keep the P2 finding open. The 30-second window is a reasonable mitigation, but the actual likelihood of encountering this race remains unmeasured.

**Another finding:** Four existing tests now fail because they still expect `sleep(2)` while the implementation uses `sleep(15)`. The other 35 tests pass.


Q:

› Yes, I think you're right. We will collect some data from prod monitoring, and then decide what to do with the risk of a not-killed spark-job after dag is finished.


A:

• Agreed. Let's keep the P2 finding open as an accepted risk pending production monitoring.

The most useful metrics will be:

- Time between Spark submission and YARN application visibility.
- Number of DAG timeouts during `LOOKING_UP`.
- Applications still active after their DAG run has finished.

That should help determine whether the current 30-second cleanup window is sufficient.


Q:

› Sure, thanks. About failing tests: we should avoid hardcoded values, even in tests. Lets use runner's global variable instead of hardcoded 15 seconds


A:

• I’ll define the cleanup delay once in `runner.py`, use it in the retry loop and test assertions, then rerun the Spark runner suite.

• Added `CLEANUP_RETRY_DELAY_SECONDS = 15` in [runner.py](/workspace/data/airflow/dags/extentions/spark/runner.py:40). Both the cleanup loop and test assertions now use this shared constant.

All 39 Spark runner tests passed. Black formatting and `git diff --check` passed.


Q:

› Great, thanks! Update file '.local/MLDE-667-code-review.md', please


A:

• I’ll update the review with the verified fixes, the remaining timeout risk, and your decision to collect production data before changing cleanup again.

• Updated [MLDE-667-code-review.md](/workspace/data/.local/MLDE-667-code-review.md).

- **P2 — Transient YARN errors:** resolved.
- **P2 — Late submissions after DAG timeout:** risk accepted pending production monitoring.
- **P3 — Python version:** resolved.

All 39 Spark runner tests passed. Black still flags `emr.py`.


Q:

› Export today’s session, please


A:

• I’ll use the export-session-dialog skill to save today’s conversation and verify the exported file.

## 2026-12-14 airflow schedule

Q:

› Hi, we are starting a new task, check, there should be instructions about task notes


A:

• I’ll check the work-notes skill and repository guidance for how to start and maintain task notes.

• Found the **`work-notes`** skill and initialized the task log for the current branch.

- **Branch** — `feature/MLDE-183-airflow-schedule`
- **Notes** — `.local/MLDE-183-airflow-schedule.md`
- **Visibility** — Local, Git-ignored

I'll maintain the notes throughout the task using stable entry IDs for requirements (`REQ`), design decisions (`OPT`), implementation (`IMP`), validation (`VAL`), and end-to-end testing (`E2E`).

Ready for the task description.


Q:

› OK, lets define the task goal, requirements, scope, etc.


A:

• I’ll check the Airflow README, project guidance, and branch history for context we can use to define the task.

• Let's define **MLDE-183 — Airflow schedule** before moving into implementation.

I suggest structuring our task notes around these sections.

| Section | What we'll establish |
|---|---|
| Background | Current situation and existing problems |
| Goal | Desired outcome and motivation |
| Functional requirements | What the solution must do |
| Non-functional requirements | Performance, reliability, maintainability |
| Scope | Components and workflows affected |
| Out of scope | Explicit exclusions |
| Constraints | Technical and operational limitations |
| Acceptance criteria | How we'll verify completion |
| Open questions | Decisions requiring further investigation |

We'll record requirements incrementally and keep design decisions separate.

**Let's start with the background and goal.**

- What problem are we trying to solve with Airflow scheduling?
- What is the desired outcome?
- Is there an existing Jira task description or other context we should use?

Feel free to describe everything informally. I'll structure it, identify ambiguities, and maintain the task notes as we go.


Q:

› Looks good, thanks. We will be moving step-by-step, iteratively, because not all requirements can be recorded beforehand. First, current situation


A:

• Agreed. We'll work iteratively, recording confirmed requirements and decisions as they emerge.

### 1. Current situation

Go ahead and describe the current situation. I'll capture it in the task notes, investigate the relevant code where needed, and keep observations separate from proposed changes.


Q:

› The problem is: we have unbalanced dag run schedule, with time windows when no task running, and time windows when too many tasks running. It is ineffective


A:

• I’ll record the uneven workload as the reported problem and leave the timing, scale, and causes open for investigation.

• Recorded in **REQ-01 — Current situation**.

- Airflow DAG runs are unevenly distributed over time.
- Some time windows have no running tasks.
- Other time windows have excessive task concurrency.
- This results in inefficient resource utilization.

The magnitude and impact of the imbalance remain to be quantified.

Let's continue with the current situation.


Q:

› There is nothing I can add to 'current situation' at the moment. Lets record motivation and desired outcome


A:

• I’ll add the motivation and desired outcome as separate entries, keeping specific targets open until we have more information.

• Recorded two new entries based on the problem description.

### REQ-02 — Motivation

Improve the efficiency of available resource utilization by addressing the uneven distribution of Airflow workloads.

### REQ-03 — Desired outcome

Achieve a more balanced distribution of task execution over time by reducing peak concurrency and utilizing previously idle periods.

Quantitative success criteria remain open.

Is there any additional motivation or desired outcome you'd like to capture?


Q:

› You get the idea, very good.


A:

• Great. We now have the initial problem statement, motivation, and desired outcome recorded.

Next, let's define **scope and constraints**. We can start with which DAGs and workloads should be considered for schedule optimization.


Q:

› Well, the scope is simple: we work with list of known active DAGs and their parameters. Constrains also simple enough: nothing else should be affected.


A:

• I’ll record the known active DAGs and their parameters as the scope, with everything outside that list protected from changes.

• Recorded in the task notes.

### REQ-04 — Scope

Work exclusively with the known list of active Airflow DAGs and their parameters.

### REQ-05 — Constraint

Nothing outside the defined scope should be affected.

The actual DAG list and parameter details remain to be recorded.

Next, let's discuss **functional requirements**.


Q:

› skip for now


A:

• We'll leave functional requirements open and revisit them later. What would you like to cover next?


Q:

› I think we should define a list of active dags. It is all dags in 'airflow/dags' with regular schedule. There are some exeptions, I will give you the list on the next step


A:

• I’ll record the selection rule and build a preliminary list from `airflow/dags`. I’ll flag any schedules I can’t classify from the code and leave exclusions for your next step.

• Recorded **REQ-06 — Active DAGs**.

A DAG is considered active if it is defined under `airflow/dags` and has a recurring schedule, subject to explicit exceptions.

I've also prepared **INV-01 — Preliminary schedule inventory** in the task notes.

- **39** DAGs with fixed IDs.
- **1** dynamically generated DAG family, `games_recommendation{variant}`, controlled by `GAMES_RECS_VARIANTS`.
- Unscheduled DAGs excluded.

Each entry includes its configured schedule and a link to the source code. The inventory is based on repository definitions, without checking production pause states.

Ready for the exception list.


Q:

› In our current setup we don't have airflow variable 'GAMES_RECS_VARIANTS', so 'games_recommendation' is one dag.


A:

• I’ll update the inventory to count `games_recommendation` once and record how the missing variable determines its ID.

• Updated **INV-01** with the confirmed configuration.

`GAMES_RECS_VARIANTS` is unset, so the factory creates exactly one DAG, `games_recommendation`.

**Preliminary inventory — 40 recurring DAGs before exceptions.**


Q:

› OK, paused dags: analytics_emr_start, games_crossings_metrics, gyml_gnn_valid_dataset, seqrec_inference, streaming_backup


A:

• I’ll check all five IDs against the inventory, then separate the paused DAGs from the active list and verify the counts.

• Updated the task notes. All five paused DAGs matched the inventory and are now excluded.

**INV-02 — Paused DAGs**
- `analytics_emr_start`
- `games_crossings_metrics`
- `gyml_gnn_valid_dataset`
- `seqrec_inference`
- `streaming_backup`

**INV-01 — Active DAGs**

| Category | Count |
|---|---:|
| Recurring DAGs | 40 |
| Paused DAGs | 5 |
| **Active DAGs in scope** | **35** |


Q:

› You have the same count that I see in AF UI, great.


A:

• I’ll record that the Airflow UI count matches the inventory and keep that check separate from verifying individual DAG IDs.

• Recorded **VAL-01 — Active DAG count**.

The repository inventory and Airflow UI both show **35 active DAGs**. We'll use this inventory as our working baseline.


Q:

› Now I want to assign our dags to groups (categories). First category is data-source aka bronze, include dags that not waiting any other dags. The idea is that bronze dags collect data from external systems, like table dumps from database or kafka topic snapshots. Second category is 'silver', like first derivative from the bronze layer. Dags from silver layer are waiting for results from the bronze layer. And the last layer is 'gold', which include dags that wait for results from silver layer. Cold we create and maintain such classification?


A:

• Yes. I’ll trace dependencies across the 35 active DAGs and record the classification in the task notes. I’ll flag cases where the dependency chain or the DAG’s purpose doesn’t fit the three layers cleanly.

• I found two cases that need a convention. Some DAGs have no upstream waits but handle backups or maintenance. Some chains extend beyond Gold. I’ll use your wait-based rule for Bronze and provisionally group deeper consumers under Gold, with their direct dependencies visible in the inventory.

• Yes. I've classified all **35 active DAGs** and updated the task notes to maintain each DAG's layer, schedule, and direct upstream dependencies.

| Layer | Classification rule | DAGs |
|---|---|---:|
| 🥉 Bronze | No upstream DAG dependencies | 13 |
| 🥈 Silver | Depends exclusively on Bronze | 4 |
| 🥇 Gold | Depends on Silver or higher | 18 |
| | **Total** | **35** |

### Bronze — 13 DAGs

- `adjoe_reports__daily`
- `clickhouse__kafka_staging`
- `clickhouse_backup`
- `compactions`
- `emr_clusters_terminate`
- `entities__dbt_daily`
- `events__hourly`
- `ml_training_ec2`
- `postgres_dump_retention`
- `postgres_history`
- `streaming_emr_restart`
- `superset_backup`
- `users_moderation_candidates`

### Silver — 4 DAGs

| DAG | Upstream DAG |
|---|---|
| `compactions_daily_sensors` | `compactions` |
| `dimensions__hourly` | `postgres_history` |
| `game_recommendations_datasets` | `compactions` |
| `postgres_dumps` | `postgres_history` |

### Gold — 18 DAGs

- `chats__daily`
- `cold_games_recommendation`
- `common_metrics`
- `content_makers`
- `default_recommendations`
- `entities`
- `feed_als_features`
- `feed_als_ml_train`
- `games_metrics`
- `games_opensearch`
- `games_recommendation`
- `games_series`
- `games_w2v_graph`
- `gyml_basic_index`
- `gyml_gnn_user_index_update_v2`
- `marts__analytics`
- `moderation__daily`
- `top_content`

### Observations worth discussing

**1. Infrastructure DAGs.** Backups, cluster management, and maintenance DAGs currently qualify as Bronze because they have no upstream DAG dependencies. We could introduce a separate `infrastructure` category.

**2. Dependency chains exceed three layers.** For example:

```text
postgres_history          Bronze
└── postgres_dumps        Silver
    └── feed_als_features Gold
        └── feed_als_ml_train
```

I've provisionally included deeper dependencies in Gold.

**3. Mutual DAG dependencies.** `entities` and `common_metrics` wait for different tasks within each other. We'll need to account for task-level dependencies during schedule optimization.

I've recorded the classification rules under **REQ-07**, working conventions under **OPT-01**, and the complete dependency inventory under **INV-01**.

No production code has been changed.


Q:

› I agree with 'infrastructure' category, which is separate from data flow and inter-dag dependencies. Also, I thing 'gold' should be the last category in upstream-downstream ierarchy even for dags beyond 'gold'. Mutual dag dependencies is the other matter that worth individual approach.


A:

• I’ll check which DAGs handle infrastructure or maintenance, then update the inventory. Gold will be the final layer, and I’ll document the mutual waits separately.

• Updated the classification and task notes.

| Category | Rule | DAGs |
|---|---|---:|
| Bronze | No upstream DAG dependencies | 7 |
| Silver | Depends exclusively on Bronze | 4 |
| Gold | Depends on Silver or Gold, regardless of depth | 18 |
| Infrastructure | Operational DAGs outside the data flow hierarchy | 6 |
| **Total** | | **35** |

### Infrastructure

I've assigned these DAGs to the new category:

- `clickhouse_backup`
- `emr_clusters_terminate`
- `ml_training_ec2`
- `postgres_dump_retention`
- `streaming_emr_restart`
- `superset_backup`

I've included retention as a maintenance operation.

### Decisions recorded

- **REQ-07** — Four scheduling categories, with Gold as the final data flow layer.
- **OPT-01** — Classification conventions.
- **OPT-02** — Mutual dependencies require individual task-level analysis. `entities` and `common_metrics` remain Gold, with their scheduling decisions deferred.

All 35 active DAGs are accounted for, each assigned to exactly one category.


Q:

› Wonderful, thanks! By tha way, I remembered one vital requirement: most of the data processing dags are under '1 hour' rule, which sounds like 'data processed and stored once on every hour, using partitioning like dt=yyyy-mm-dd/hour=hh as general rule'


A:

• I’ll record the one-hour rule as a data processing and storage requirement, keeping it separate from the DAG start schedule. I’ll leave its exact coverage open until we identify the exceptions.

• Recorded **REQ-08 — One-hour rule** as a critical scheduling constraint.

- Most data processing DAGs must process and store data once per hour.
- The general partitioning convention is `dt=yyyy-mm-dd/hour=hh`.
- Schedule changes must preserve the relationship between the processed hour and its output partition.

This means we can consider shifting DAG start times while preserving hourly data semantics.

We'll identify applicable DAGs, exceptions, and any completion deadlines separately.


Q:

› This rule have one interesting implication: all dags in the pipeline, from bronze to last gold, should be finished in 1-hour time window.


A:

• I’ll update REQ-08 to make the hour a shared deadline for the full pipeline, including time spent waiting on upstream results.

• Updated **REQ-08 — One-hour rule**.

The entire processing pipeline must complete within a **shared 60-minute window**, including execution time and dependency waits.

```text
00 min                                          60 min
  │                                                │
  ├── Bronze ──┬── Silver ──┬── Gold ──┬── Gold ──┤
  │                                                │
  └──────────── End-to-end processing window ───────┘
```

This introduces an important constraint for schedule optimization. We need to balance resource utilization while ensuring that every dependency chain fits within the hourly processing window.

The exact window boundaries and applicable pipelines remain to be defined.


Q:

› Exactly! And this leads us to this convention: 1-hour window starts every hour at 0 minutes, based on UTS time.


A:

• I’ll interpret “UTS” as UTC and record the window boundaries in REQ-08.


Q:

› pardon, UTC time


A:

• Confirmed and recorded in **REQ-08**.

- **Timezone** — UTC.
- **Window start** — Every hour at `HH:00`.
- **Window end** — The next full hour.
- **Deadline** — All applicable DAGs, from Bronze through the final Gold DAG, must finish within that window.


Q:

› To be sure we understand implications: if some dag starts at 0 minutes of the hour, and, for example, the last task of this dag started at 30 minutes of the hour, that task have time for itself from 30 min to 1 hour, not more. Moreover, it should be completed before this task from the next dag-run started. In other words, generally, we can't allow to run concurrently task from different hours. I hope this is clear?


A:

• I’ll record both constraints in REQ-08. A late start leaves less time before the deadline, and the same task must finish before its next hourly instance starts.

• Yes, perfectly clear. I've updated **REQ-08** with two additional constraints.

**1. Remaining execution time**

Every task inherits the shared hourly deadline.

| Task start (UTC) | Deadline (UTC) | Maximum remaining time |
|---|---|---:|
| 14:00 | 15:00 | 60 min |
| 14:15 | 15:00 | 45 min |
| 14:30 | 15:00 | 30 min |
| 14:50 | 15:00 | 10 min |

**2. No cross-hour task concurrency**

Instances of the same task processing different hours must not overlap. If a task exceeds its hourly deadline, the next instance must still wait for its predecessor to finish.

Both constraints must be respected independently during schedule optimization.


Q:

› Not quite. Generally, some task have 1-hour time budget. But this budget can be less than 1-hour if the task is late, and the next hour run on time.


A:

• I applied the pipeline’s clock-hour deadline to each task too broadly. I’ll correct the notes to distinguish the task’s usual one-hour budget from the time left before its next instance starts.

• Understood. The task's nominal execution budget is 60 minutes, reduced by its start delay if the next instance starts on time.

| Expected start | Actual start | Next start | Available budget |
|---|---|---|---:|
| 14:20 | 14:20 | 15:20 | 60 min |
| 14:20 | 14:35 | 15:20 | 45 min |
| 14:20 | 14:50 | 15:20 | 30 min |

I've corrected **REQ-08** accordingly.

One clarification remains. In the first example, is finishing at 15:10 acceptable because the next instance starts at 15:20, or does it violate the overall pipeline deadline of 15:00?


Q:

› Yes! You got it!


A:

• Great! The task-level execution budget and non-overlap rule are now clear and recorded in **REQ-08**.

We'll account for both nominal start times and possible start delays during schedule optimization.


Q:

› OK, lets try to solve problem with mutual dependency. Remind me, what dags and in what categories are mutually dependant?


A:

• We have one identified pair of mutually dependent DAGs.

| DAG | Category | Schedule (UTC) |
|---|---|---|
| `entities` | Gold | Daily at 00:15 |
| `common_metrics` | Gold | Daily at 00:15 |

Their dependencies interleave at the task level:

```text
entities
  └── user_sessions
        ↓
common_metrics
  └── metrics_finished
        ↓
entities
  └── user_experiments
        ↓
common_metrics
  └── run__common_metrics
```

Both DAGs also depend on upstream Bronze and Silver DAGs.

The mutual dependency exists at the DAG level, while the task-level execution sequence is acyclic.

This case is recorded under **OPT-02 — Mutual dependencies**.


Q:

› So, basically, we need to create third dag if we need to eliminate this dependency?


A:

• I’ll check the task chains and downstream sensors to see whether a third DAG would actually break the cycle.

• Not necessarily. We have several options.

### Option 1 — Redistribute tasks between existing DAGs

Move `user_experiments` into `common_metrics`.

```text
entities
  └── user_sessions
        ↓
common_metrics
  ├── metrics_finished
  ├── user_experiments
  └── run__common_metrics
```

This eliminates the mutual dependency while keeping two DAGs. However, it mixes entity processing with metrics calculation.

### Option 2 — Introduce a third DAG

```text
entities
  └── user_sessions
        ↓
intermediate_metrics
  ├── metrics_finished
  └── user_experiments
        ↓
common_metrics
  └── run__common_metrics
```

This also eliminates the mutual dependency, but requires redistributing responsibilities.

### Option 3 — Split into four DAGs

```text
user_sessions
       ↓
intermediate_metrics
       ↓
user_experiments
       ↓
common_metrics
```

This provides clear separation of responsibilities at the cost of additional DAGs and external sensors.

### Option 4 — Keep both DAGs as they are

Treat them as a single scheduling group during optimization, accounting for their internal task-level dependencies.

**My initial preference is Option 4**, given that our primary goal is schedule optimization. If eliminating mutual dependencies becomes an explicit requirement, I'd investigate Option 3 further.

One important detail: simply extracting `user_experiments` into a third DAG would leave a mutual dependency between that new DAG and `common_metrics`.


Q:

› To be clear, 'user_sessions' need 'user_experiments', right?


A:

• I’ll check both the Airflow task dependencies and the dbt model to see whether `user_sessions` reads experiment data.

• No, `user_sessions` does **not** depend on `user_experiments`. I've verified both the Airflow DAG and the dbt SQL model.

`user_sessions` requires only:

- `mobile_device_info` — PostgreSQL history
- `account_device` — PostgreSQL history
- `int_ui_events` — Kafka events
- `int_post_seen_queue_events` — Kafka events

The dependency runs in the opposite direction, indirectly:

```text
user_sessions
      ↓
intermediate metrics
      ↓
user_experiments
      ↓
final common_metrics
```

Both `user_sessions` and `user_experiments` currently belong to the `entities` DAG, which creates the mutual DAG-level dependency.


Q:

› Hm, in that case, what is the downside of '### Option 1 — Redistribute tasks between existing DAGs'?


A:

• I’ll check how moving the experiment tasks would affect concurrency, retries, and downstream sensors so we can weigh the practical downsides.

• Actually, after reviewing the implementation more closely, **Option 1 looks like a good solution**.

There are a few downsides, but none appear fundamental.

| Downside | Significance |
|---|---|
| Mixing entity generation and metrics calculation in one DAG | Architectural concern |
| Different `max_active_tasks` limits between DAGs | Manageable |
| Moving existing tasks loses continuity of their Airflow task history | Operational consideration |
| Existing experiment branch selection requires careful handling to avoid skipping downstream metrics | Implementation concern |

Both DAGs already share the same schedule, timeout, catchup configuration, and `max_active_runs=1`.

### Additional benefit

Redistributing tasks would simplify our classification:

| DAG | Current | Proposed |
|---|---|---|
| `entities` | Gold | **Silver** |
| `common_metrics` | Gold | Gold |

The resulting dependency hierarchy would be straightforward:

```text
Bronze
├── postgres_history
└── events__hourly
         ↓
Silver
└── entities (user_sessions)
         ↓
Gold
└── common_metrics
    ├── intermediate metrics
    ├── user_experiments
    └── final metrics
```

We would also eliminate two directions of cross-DAG communication for intermediate metrics and experiments, replacing them with internal task dependencies.

**My recommendation is Option 1** if we decide to eliminate mutual dependencies. It achieves that goal without introducing additional DAGs or changing the underlying data processing sequence.

I've recorded the implementation considerations in **OPT-03**.


Q:

› Yes, it seems as a reasonable solution for me. I really don't want mutual dependencies, life is complicated enough already :) Lets try this 'option 1', OK?


A:

• I’ll implement Option 1, keep the existing downstream sensor targets intact, and test the experiment date switch and dependency graph.

• I found a risk in the existing date switch. Once both experiment branches share a DAG, the inactive branch could skip the final metrics task. I’ll limit skipping to that branch and require the active branch to succeed before final metrics run.

• Both DAGs now load locally, and the graph shows only one dependency between them. The XCom test hit a Jinja restriction on the mock object. I’ll fix the fixture and run both date paths through Airflow locally with external work stubbed out.

• All seven focused tests passed. Local Airflow runs also selected the right branch on both sides of the cutoff, and a simulated experiment failure blocked final metrics. The failure callback tried to use a missing local Slack connection, so I’ll repeat that check with notifications disabled.

• Implemented **Option 1**. The mutual dependency has been eliminated.

### New dependency structure

```text
entities (Silver)
  └── user_sessions
        ↓
common_metrics (Gold)
  ├── intermediate metrics
  ├── user_experiments
  └── final common_metrics
```

Both experiment processing branches now belong to `common_metrics`. Existing schedules, processing logic, and downstream sensor targets are preserved.

### Updated classification

| Category | DAGs |
|---|---:|
| Bronze | 7 |
| Silver | 5 |
| Gold | 17 |
| Infrastructure | 6 |
| **Total** | **35** |

### Validation

- All seven focused unit tests passed.
- Both DAGs passed cycle and serialization checks.
- Local Airflow simulations verified both experiment branches and failure propagation.
- Black, syntax, and Git whitespace checks passed.

External services were stubbed during simulations. Production deployment remains pending.

**Rollout consideration:** Existing runs should finish before deployment to prevent concurrent writes to the same experiment partition.

Task notes and dependency inventory are updated. Changes remain uncommitted.


Q:

› I can't find where in new code we implement condition based on 'config_service_experiments_active_from'?


A:

• I’ll check the exact lines where the cutoff is defined, passed to each branch, and evaluated.

• The condition is implemented in the new [user_experiments.py](airflow/dags/batch/entities/user_experiments.py) module.

### 1. Date condition

[Lines 54–61](airflow/dags/batch/entities/user_experiments.py#L54)

```python
@task.short_circuit(
    task_id="check_active_dates", ignore_downstream_trigger_rules=False
)
def check_active_dates(ds: str = None) -> bool:
    execution_date = date.fromisoformat(ds)
    return (active_from is None or execution_date >= active_from) and (
        active_until is None or execution_date < active_until
    )
```

### 2. Legacy branch

[Line 161](airflow/dags/batch/entities/user_experiments.py#L161)

```python
active_until=config_service_experiments_active_from,
```

### 3. Config service branch

[Line 171](airflow/dags/batch/entities/user_experiments.py#L171)

```python
active_from=config_service_experiments_active_from,
```

The cutoff remains defined in [entities_config.py:25](airflow/dags/batch/entities/entities_config.py#L25).

| Logical date (`ds`) | Legacy | Config service |
|---|---|---|
| Before 2026-10-28 | Run | Skip |
| 2026-10-28 onwards | Skip | Run |

The previous `active_user_experiments_watch_step_task_id` Jinja expression was removed because we no longer need an external sensor to select which branch to wait for. The date-based branch selection itself is preserved.


Q:

› Got it, thanks


A:

• You're welcome! We're ready for the next step.


Q:

› Great, approved and commited. OK, I remembered other important condition that have impact on our once-a-day dags: the users activity periods during the day. The activity peak hours is 22..5 UTC, and low activity period is 5..10 approximately. The implication is: we should not run heavy and/or extra computations during peak hours, but choose low activity period.


A:

• I’ll record the activity windows and check which daily DAGs currently start during peak hours. I’ll keep that list separate from any decision about which workloads are heavy.

• Recorded **REQ-09 — User activity windows for daily workloads**.

| Period (UTC) | User activity | Scheduling preference |
|---|---|---|
| 22:00–05:00 | Peak | Avoid heavy and additional computations |
| 05:00–10:00 | Low | Preferred window for heavy computations |
| 10:00–22:00 | Unspecified | No additional restrictions defined |

The constraint applies to actual computation time, including workloads that start before peak hours and continue into them.

### Current situation

I've also checked our existing daily schedules.

| Category | Peak | Low | Other | Total |
|---|---:|---:|---:|---:|
| Data processing | 12 | 3 | 0 | 15 |
| Infrastructure | 1 | 2 | 1 | 4 |
| **Total** | **13** | **5** | **1** | **19** |

**80% of our daily data processing DAGs are currently scheduled to start during peak hours.**

This is a significant consideration for our optimization. We'll need to identify computationally heavy workloads and distribute them across the five-hour low-activity window while respecting their dependencies and hourly processing constraints.

Recorded these findings under **INV-03**. No schedules changed.


Q:

› Great! Now I have to run, we will continue tomorrow


A:

• Sounds good! All progress is recorded in `.local/MLDE-183-airflow-schedule.md`.

Today we established:

- Task goals, scope, and scheduling constraints.
- Inventory and classification of 35 active DAGs.
- Hourly processing and non-overlap rules.
- Peak and low-activity scheduling windows.
- Elimination of mutual DAG dependencies, implemented and committed.

Tomorrow we can resume from **REQ-09 / INV-03** and continue defining requirements or begin workload analysis.

Have a good evening!


Q:

› Export today’s session, please


A:

• I’ll use the export-session-dialog skill to save today’s conversation locally and verify the exported file.

## 2026-12-15 airflow schedule

Q:

› Hi, where were we?


A:

• I’ll check the branch and task notes for the latest checkpoint.

• Hi! We're working on **MLDE-183 — Airflow schedule optimization**.

Our goal is to balance workload distribution, reduce peak concurrency, and improve resource utilization.

### What we completed yesterday

- Identified 35 active DAGs and documented their schedules and dependencies.
- Established four scheduling categories.
- Eliminated mutual dependencies between `entities` and `common_metrics`. Tested and committed as `b7b3bc1b`.

| Category | DAGs |
|---|---:|
| Bronze | 7 |
| Silver | 5 |
| Gold | 17 |
| Infrastructure | 6 |

### Requirements established

- Preserve hourly processing and partition semantics.
- Avoid overlapping instances of the same task across hours.
- Respect upstream dependencies.
- Avoid heavy daily computations during peak user activity.

### Where we stopped

Our latest requirement, **REQ-09**, concerns user activity windows.

| Period (UTC) | Activity |
|---|---|
| 22:00–05:00 | Peak |
| 05:00–10:00 | Low |
| 10:00–22:00 | Unspecified |

We discovered that **12 of 15 daily data processing DAGs currently start during peak hours**.

### What's next

We haven't changed any schedules yet. We still need to establish actual task durations, computational load, and remaining scheduling constraints before designing the optimized schedule.

All progress is recorded in [task notes](.local/MLDE-183-airflow-schedule.md). The working tree is clean.

Ready to continue!


Q:

› OK, lets start with infrastructure category, 'infra' for short. Give me the list of dags in that category, please


A:

• I’ll check the inventory for the infra DAGs and their UTC schedules.

• We have **6 active infra DAGs**.

| # | DAG | Schedule (UTC) | Frequency |
|---|---|---|---|
| 1 | `postgres_dump_retention` | 04:30 | Daily |
| 2 | `clickhouse_backup` | 05:40 | Daily |
| 3 | `streaming_emr_restart` | 07:00 | Daily |
| 4 | `emr_clusters_terminate` | 18:00, 22:00 | Twice daily |
| 5 | `ml_training_ec2` | 20:00 | Daily |
| 6 | `superset_backup` | 22:00 | Every Monday |

All six have no explicit upstream DAG dependencies.


Q:

› OK, one-by-one. Dag 'postgres_dump_retention' has 1 task, and '''Max Run Duration	00:03:02
Mean Run Duration	00:01:43
Min Run Duration	00:01:12'''. We should add dag description to dag's docstring and do a little refactoring for its schedule.


A:

• I’ll inspect `postgres_dump_retention` and nearby scheduling patterns, then record the run durations and check how a schedule change would affect retention dates.


Q:

› First, check if there are downstream dags?


A:

• I’ll check for DAGs that wait on retention itself and for jobs that read the S3 partitions it deletes. The schedule is still unchanged.

• **No downstream DAGs found** for `postgres_dump_retention`.

I checked DAG references, external task sensors, and S3 dependencies across the repository.

- **Upstream DAGs:** None.
- **Downstream DAGs:** None.
- **Shared resources:** Historical PostgreSQL dumps in S3.

The only consideration is historical backfills that might require partitions targeted for deletion.

From an inter-DAG dependency perspective, we can freely adjust its schedule.

Recorded in **VAL-03**. The schedule remains unchanged.


Q:

› To refactor its schedule we need to apply 'move hour and minutes to module variables' fix. You can see how it is done in dags where we have variables like '''DAG_START_HOUR = 7
DAG_START_MINUTES = 20'''


A:

• I’ll follow the existing `DAG_START_HOUR` and `DAG_START_MINUTES` pattern and verify that the DAG still runs daily at 04:30 UTC.

• Done in [postgres_dump_retention.py](airflow/dags/batch/imports/postgres_dump/postgres_dump_retention.py).

```python
DAG_START_HOUR = 4
DAG_START_MINUTES = 30
```

```python
schedule=f"{DAG_START_MINUTES} {DAG_START_HOUR} * * *",
```

- Added the DAG docstring describing retention behavior.
- Preserved the existing 04:30 UTC schedule.
- Verified scheduling and cleanup behavior locally.
- Recorded the changes under **IMP-02**.

Ready for the next step.


Q:

› OK, good. We will be using this refactoring for every dag, if it is not applied already. So we need to name it. How about 'prep' name?


A:

• I’ll record `prep` in the task notes so we can use it consistently as we go through the DAGs.

• `prep` sounds good. Recorded under **OPT-04**.

From now on, **apply `prep`** means:

- Extract fixed schedule components into `DAG_START_HOUR` and `DAG_START_MINUTES`, where applicable.
- Reference those variables in the schedule.
- Preserve existing scheduling behavior.
- Skip refactoring if already applied.

We'll use `prep` consistently across all in-scope DAGs.


Q:

› And descriptive docstring also


A:

• I’ll add a descriptive DAG docstring to the `prep` checklist and keep existing docstrings that already explain the DAG’s purpose.

• Updated **OPT-04**. The `prep` refactoring now includes:

1. Add or improve the descriptive DAG docstring.
2. Extract schedule components into module-level variables where applicable.
3. Preserve existing scheduling behavior.
4. Skip changes already applied.


Q:

› Great! Lets move it to 5:50


A:

• I’ll move `postgres_dump_retention` to 05:50 UTC, then check the first run after the change and which date it cleans up.

• Moved `postgres_dump_retention` from **04:30 to 05:50 UTC**.

- Schedule and retention behavior verified locally.
- Task notes and inventory updated.
- Changes remain uncommitted.

One rollout consideration: Airflow may run cleanup twice on transition day. Already deleted objects will be absent during the second scan.


Q:

› OK, we should collect rollout considerations with intention to mention them in merge-request description.


A:

• I’ll add a dedicated rollout section to the task notes and collect the two considerations we’ve identified so far for the merge request.

• Created **ROL-01 — Rollout considerations for the merge request** in the task notes.

Already recorded:

- `entities` and `common_metrics` — prevent overlapping experiment processing during deployment and verify the first run.
- `postgres_dump_retention` — potential duplicate cleanup on transition day and historical backfill considerations.

We'll maintain this section as we review each DAG and include applicable considerations in the final MR description.


Q:

› oops, I forgot one little fix for our 'prep' refactoring: we should add dag tag to mark our layer classification. For infrastructure it should be 'infra' tag.


A:

• I’ll add the layer tag to the `prep` checklist, apply `infra` to `postgres_dump_retention`, and check the two DAGs we already changed for their Silver and Gold tags.

• Updated **OPT-04 — `prep`** to include classification tags.

| Category | Tag |
|---|---|
| Infrastructure | `infra` |
| Bronze | `bronze` |
| Silver | `silver` |
| Gold | `gold` |

Applied to `postgres_dump_retention`, preserving existing tags:

```python
tags=["import", "postgres", "retention", "infra"],
```

Validation passed. We'll apply the corresponding tags to remaining DAGs as we review them.


Q:

› Great! And make a note that when we will be updating project documentation, we should add layers and tags description there.


A:

• I’ll add a reminder to the task notes for the next Airflow documentation update.

• Recorded **DOC-01 — Document DAG layers and tags** for the next project documentation update, covering classification rules, dependency hierarchy, and all four tags.


Q:

› Good, changes approved and commited. Now 'clickhouse_backup' dag. It has 7 tasks and '''Max Run Duration	00:51:08
Mean Run Duration	00:40:44
Min Run Duration	00:32:54'''


A:

• I’ll record the seven tasks and run durations, check dependencies, and apply `prep` to `clickhouse_backup` while preserving its 05:40 UTC schedule.

• ### `clickhouse_backup` — Infra

| Parameter | Value |
|---|---|
| Schedule | 05:40 UTC, daily |
| Tasks | 7 |
| Min duration | 00:32:54 |
| Mean duration | 00:40:44 |
| Max duration | 00:51:08 |
| Upstream DAGs | None |
| Downstream DAGs | None |

**Important scheduling consideration:** This DAG temporarily stops the ClickHouse EC2 instance to initiate an EBS snapshot. ClickHouse availability is restored before snapshot completion, so the actual downtime is shorter than the full DAG duration and needs separate measurement.

The idle check waits up to two minutes before proceeding, even if queries are still running.

**`prep` completed:**
- Extracted schedule variables.
- Added descriptive docstring and Airflow UI description.
- Added `infra` tag.
- Preserved the existing schedule and recovery instructions.

All nine offline snapshot tests and DAG validation checks passed. Task notes updated.

I'd suggest treating this DAG as a scheduling constraint for all ClickHouse-dependent workloads.


Q:

› Look at this event-log sample: '''2026-12-15, 06:31:08 UTC	clickhouse_ec2__delete_old_snapshots		1	success	airflow
2026-12-15, 06:30:48 UTC	clickhouse_ec2__await_snapshot		1	success	airflow
2026-12-15, 05:41:29 UTC	clickhouse_ec2__ensure_available		1	success	airflow
2026-12-15, 05:41:16 UTC	clickhouse_ec2__snapshot_and_recover		1	success	airflow
2026-12-15, 05:40:14 UTC	wait_for_clickhouse_queries.wait_until_idle		1	success	airflow
2026-12-15, 05:40:09 UTC	clickhouse_ec2__get_volume_id		1	success	airflow
'''


A:

• I’ll calculate the gaps between task completions and record what this sample tells us about ClickHouse availability.

• Interesting! This sample corresponds to the **maximum observed DAG duration of 51m08s**.

| Event | UTC | Elapsed since schedule |
|---|---|---:|
| Scheduled start | 05:40:00 | 00:00 |
| Volume identified | 05:40:09 | 00:09 |
| ClickHouse idle | 05:40:14 | 00:14 |
| Snapshot initiated and service recovered | 05:41:16 | 01:16 |
| Availability confirmed | 05:41:29 | 01:29 |
| Snapshot completed | 06:30:48 | 50:48 |
| Cleanup completed | 06:31:08 | 51:08 |

**The critical operation fits within 62 seconds** between the idle check and successful recovery in this sample. Actual query downtime may be shorter.

The remaining 49m39s after availability confirmation involves background snapshot completion and cleanup.

### Scheduling implication

We could provisionally reserve a **five-minute ClickHouse maintenance window, 05:40–05:45 UTC**, accounting for the two-minute idle check and recovery overhead.

We don't need to reserve the entire 51-minute DAG duration as ClickHouse downtime. However, we should verify the proposed five-minute window against additional runs.

Recorded under **VAL-04**.


Q:

› I think start at 5:55 should be safe enough for this dag


A:

• I’ll check the proposed 05:55 UTC start against the 06:00 hourly jobs and update the backup schedule and runbook. The key question is how much recovery time we’ve observed before those jobs need ClickHouse.

• The cutover check found a risk. If the 05:40 backup has already run, Airflow can schedule another backup for 05:55 that same day, even after 05:55 has passed. I’ll add a rollout procedure to avoid a second ClickHouse interruption.

• Moved `clickhouse_backup` to **05:55 UTC** and updated the recovery runbook.

Based on your sample:

| Event | Estimated time (UTC) |
|---|---|
| Backup starts | 05:55:00 |
| ClickHouse recovered | 05:56:16 |
| Availability confirmed | 05:56:29 |
| Remaining buffer before hourly jobs | 3m31s |

This looks reasonable, although the buffer needs confirmation across additional runs.

**Rollout consideration:** Local simulation confirmed that changing the schedule can trigger a second backup on deployment day, causing another ClickHouse interruption. Added prevention instructions to **ROL-01**.

All nine offline tests and DAG validation checks passed. Changes remain uncommitted.


Q:

› Actually, lets move it to 7:55


A:

• I’ll move `clickhouse_backup` to 07:55 UTC, update the runbook and rollout notes, and check the transition from the deployed 05:40 schedule.

• Moved `clickhouse_backup` to **07:55 UTC daily**.

- Updated the DAG, runbook, inventory, and rollout considerations.
- Estimated recovery buffer before 08:00 remains 3m31s, based on your sample.
- All nine tests and scheduling checks passed.

Changes remain uncommitted.


Q:

› OK, great! Approved and commited. Next dag 'streaming_emr_restart', 12 tasks and '''Max Run Duration	00:14:09
Mean Run Duration	00:11:53
Min Run Duration	00:07:40'''


A:

• I’ll record the durations, trace what depends on `streaming_emr_restart`, and apply `prep` while keeping the 07:00 UTC start.

• ### `streaming_emr_restart` — Infra

| Parameter | Value |
|---|---|
| Schedule | 07:00 UTC, daily |
| Tasks | 12 |
| Min duration | 00:07:40 |
| Mean duration | 00:11:53 |
| Max duration | 00:14:09 |
| Upstream DAGs | None |
| Downstream DAGs | None explicitly |

### Scheduling considerations

The DAG stops six Spark streaming applications, backs up their HDFS checkpoints to S3, restarts the applications, and verifies their availability.

The manual `restore_streaming_backup` DAG consumes these backups.

Unlike `clickhouse_backup`, streaming applications remain stopped throughout checkpoint copying. Actual interruption duration is unknown.

### `prep` completed

- Schedule variables already present.
- Added descriptive docstring and Airflow UI documentation.
- Added `infra` tag.
- Preserved the 07:00 UTC schedule.

All local validation checks passed. Task notes updated.

The current schedule already falls within our low-activity window.


Q:

› Good, lets move it to 9:45


A:

• I’ll move `streaming_emr_restart` to 09:45 UTC and check whether the transition could trigger an extra restart or reuse a checkpoint path.

• Moved `streaming_emr_restart` to **09:45 UTC daily**.

| Expected completion | UTC |
|---|---|
| Minimum | 09:52:40 |
| Mean | 09:56:53 |
| Maximum observed | 09:59:09 |

All three fit within the low-activity window, assuming an on-time start.

**Rollout consideration:** Confirmed that deployment can trigger a duplicate restart and reuse the same checkpoint backup path. Added prevention instructions to **ROL-01**.

All local checks passed. Changes remain uncommitted.


Q:

› Good. Next dag 'emr_clusters_terminate', 2 tasks, and '''
Max Run Duration	00:06:05
Mean Run Duration	00:01:50
Min Run Duration	00:00:22
'''


A:

• I’ll record the durations, check which clusters the DAG can terminate and what depends on it, then apply `prep` while preserving both daily runs.

• ### `emr_clusters_terminate` — Infra

| Parameter | Value |
|---|---|
| Schedule | 18:00 and 22:00 UTC, daily |
| Tasks | 2 |
| Min duration | 00:00:22 |
| Mean duration | 00:01:50 |
| Max duration | 00:06:05 |
| Upstream DAGs | None |
| Downstream DAGs | None |

### Scheduling considerations

The DAG terminates all `RUNNING` and `WAITING` EMR clusters except the configured batch and streaming clusters.

Changing its schedule could interrupt workloads on other clusters. I recommend preserving both existing start times unless their operational requirements have changed.

### `prep` completed

Used plural `DAG_START_HOURS` to accommodate multiple daily runs:

```python
DAG_START_HOURS = "18,22"
DAG_START_MINUTES = 0
```

Added the descriptive docstring and `infra` tag.

All offline checks passed, including schedule, cluster selection, and exclusion logic. Task notes updated. No live AWS operations performed.


Q:

› The schedule for this dag is defined by the working hours for people in the company, so we can't change it significantly. But I think that 17:55 and 21:55 could be a good option.


A:

• I’ll move both triggers five minutes earlier in the working tree, record the working-hours constraint, and check how Airflow handles the transition. The earlier cutoff matters because the DAG can terminate clusters with jobs still running.

• Updated `emr_clusters_terminate` to **17:55 and 21:55 UTC**.

| Previous | New | Mean completion | Max observed duration applied |
|---|---|---|---|
| 18:00 | 17:55 | 17:56:50 | 18:01:05 |
| 22:00 | 21:55 | 21:56:50 | 22:01:05 |

Recorded the company working-hours constraint under **REQ-10** and the earlier termination cutoffs under **ROL-01**.

All local scheduling checks passed, including transition from the previous schedule.

Changes remain uncommitted.


Q:

› Good, next dag 'ml_training_ec2', 1 task and '''
Max Run Duration	00:03:28
Mean Run Duration	00:01:48
Min Run Duration	00:00:27
'''


A:

• I’ll record the durations, check what the EC2 task stops and which workloads depend on it, then apply `prep` while preserving the 20:00 UTC schedule.

• ### `ml_training_ec2` — Infra

| Parameter | Value |
|---|---|
| Schedule | 20:00 UTC, daily |
| Tasks | 1 |
| Min duration | 00:00:27 |
| Mean duration | 00:01:48 |
| Max duration | 00:03:28 |
| Upstream DAGs | None |
| Downstream DAGs | None explicitly |

### Scheduling considerations

The DAG stops the configured EC2 instance without checking for active training jobs.

The [ML documentation](ml/README.md#L207) identifies a potential conflict with `gyml_gnn_train`. Both `gyml_gnn_train` and `gyml_online_train` share the documented training host.

The shutdown time is therefore an operational constraint for ML training workloads.

### `prep` completed

- Extracted schedule variables.
- Added descriptive docstring and Airflow UI documentation.
- Added `infra` tag.
- Preserved the 20:00 UTC schedule.

All local checks passed. Task notes updated. No live AWS operations performed.


Q:

› Lets move it to 20:55


A:

• I’ll move `ml_training_ec2` to 20:55 UTC and check whether Airflow could issue a second stop request on the day the schedule changes.

• Moved `ml_training_ec2` to **20:55 UTC daily**.

- Mean completion estimate — 20:56:48.
- Maximum observed duration applied — 20:58:28.
- Scheduling and serialization checks passed.

**Rollout consideration:** Airflow may immediately trigger an overdue shutdown after deployment. Added prevention instructions to **ROL-01**.

Changes remain uncommitted.


Q:

› Great! next dag 'superset_backup'
8 tasks, '''
Max Run Duration	00:13:23
Mean Run Duration	00:09:48
Min Run Duration	00:06:41
'''


A:

• I’ll record the durations, check how the backup affects Superset availability, and apply `prep` while preserving the Monday 22:00 UTC schedule.

• The locked local environment has a compatibility issue. Airflow’s SSH provider imports `DSSKey`, which Paramiko 5.0.0 no longer exposes. I’ll rerun the DAG checks with cached Paramiko 3.5.0 for that process only and leave the project dependencies unchanged.

• ### `superset_backup` — Infra

| Parameter | Value |
|---|---|
| Schedule | Monday, 22:00 UTC |
| Tasks | 8 |
| Min duration | 00:06:41 |
| Mean duration | 00:09:48 |
| Max duration | 00:13:23 |
| Upstream DAGs | None |
| Downstream DAGs | None |

### Scheduling considerations

The DAG stops the Superset EC2 instance, initiates an EBS snapshot, restarts EC2, and starts the Superset containers.

Snapshot completion and service recovery proceed in parallel. Actual Superset downtime remains unknown.

The current schedule coincides with the beginning of peak user activity.

### `prep` completed

- Extracted schedule variables.
- Added descriptive docstring.
- Added `infra` tag.
- Preserved the weekly schedule.

Validation passed using Paramiko 3.5.0 because the locally locked 5.0.0 is incompatible with the SSH provider. Project dependencies remain unchanged.

Task notes updated. This is the **last DAG in the infra category**.


Q:

› Well, superset is not production service but a tool for our analytics staff. So peak user activity is not affecting it. Lets move it to 21:45


A:

• I’ll move `superset_backup` to Monday at 21:45 UTC, record that its timing follows analytics staff usage, and check the weekly cutover.

• Moved `superset_backup` to **Monday at 21:45 UTC**.

- Mean completion estimate — 21:54:48.
- Maximum observed duration applied — 21:58:23.
- Recorded the exemption from production peak-hour constraints under **REQ-11**.
- Updated rollout considerations and verified the weekly schedule using the Paramiko workaround.

Changes remain uncommitted.

### Infra category complete

| DAG | Original UTC | New UTC |
|---|---|---|
| `postgres_dump_retention` | 04:30 | 05:50 |
| `clickhouse_backup` | 05:40 | 07:55 |
| `streaming_emr_restart` | 07:00 | 09:45 |
| `emr_clusters_terminate` | 18:00, 22:00 | 17:55, 21:55 |
| `ml_training_ec2` | 20:00 | 20:55 |
| `superset_backup` | Mon 22:00 | Mon 21:45 |

All six DAGs have received `prep`.


Q:

› Nicely done, approved and commited. Next we work on 'bronze' layer, right?


A:

• Yes! **Bronze** is next — 7 active DAGs.

| # | DAG | Schedule (UTC) | Frequency |
|---|---|---|---|
| 1 | `compactions` | :15 | Hourly |
| 2 | `events__hourly` | :00 | Hourly |
| 3 | `postgres_history` | :00 | Hourly |
| 4 | `clickhouse__kafka_staging` | 03:00 | Daily |
| 5 | `entities__dbt_daily` | 03:00 | Daily |
| 6 | `adjoe_reports__daily` | 06:00 | Daily |
| 7 | `users_moderation_candidates` | Every 7 minutes | Continuous interval |

Unlike infra DAGs, several Bronze DAGs have extensive downstream dependencies. We'll need to account for sensor execution dates, partition semantics, and downstream schedules when moving them.

I'd suggest starting with **`compactions`**.


Q:

› Dag 'compactions', 185 tasks, '''
Max Run Duration	00:11:49
Mean Run Duration	00:09:21
Min Run Duration	00:07:28
'''


A:

• I’ll record the durations, trace downstream waits and partition timing, and apply `prep` while keeping `compactions` at 15 minutes past each hour.

• The checked-in configuration has 37 topics, which matches 185 tasks at five per topic. I found seven active DAGs that target the `:15` run through sensors and one that waits for S3 markers. I’ll validate the graph with mocked S3 because importing this DAG normally writes configuration files to the bucket.

• ### `compactions` — Bronze

| Parameter | Value |
|---|---|
| Schedule | Hourly at `:15` UTC |
| Tasks | 185 (37 topics × 5 tasks) |
| Min duration | 00:07:28 |
| Mean duration | 00:09:21 |
| Max duration | 00:11:49 |
| Max active tasks | 8 |
| DAG timeout | 1 hour |
| Upstream DAGs | None |

### Downstream dependencies

| DAG | Layer | Dependency mechanism |
|---|---|---|
| `compactions_daily_sensors` | Silver | 24 hourly task sensors |
| `game_recommendations_datasets` | Silver | Matching logical date |
| `cold_games_recommendation` | Gold | Matching logical date |
| `content_makers` | Gold | 5-minute offset |
| `feed_als_features` | Gold | 5-minute offset |
| `gyml_gnn_user_index_update_v2` | Gold | S3 markers |
| `moderation__daily` | Gold | Explicit minute 15 |
| `top_content` | Gold | Matching logical date |

### Scheduling considerations

Changing the start minute requires reviewing **seven downstream task-sensor dependencies**. The eighth consumer relies on hourly S3 partitions.

The Kafka sensor rounds its target timestamp to the full hour, and partition paths use hour-level precision. Moving the start minute within the hour should preserve these semantics, subject to cutover validation.

### `prep` completed

- Extracted `DAG_START_MINUTES = 15`.
- Added descriptive docstring and `bronze` tag.
- Preserved the current schedule.

All 185 tasks were verified locally with mocked S3, including midnight partition handling. Task notes updated. Changes remain uncommitted.


Q:

› Make a note that this dag is a first candidate for internal optimization, particularly by replacing running one spark job for one topic by one spark job for the set of topics.


A:

• I’ll record `compactions` as the first candidate for internal optimization and note what we’d need to verify before grouping topics into one Spark job.

• Recorded **OPT-05 — First candidate for internal optimization: `compactions`**.

Proposed optimization: replace individual Spark jobs per topic with a single Spark job processing multiple topics.

Future evaluation should cover runtime, resource utilization, failure isolation, retries, and downstream dependencies.


Q:

› OK, now when we extracted DAG_START_MINUTES, we can use it in downstream dags, replacing hardcoded values


A:

• I’ll move `DAG_START_MINUTES` into a shared module so downstream DAGs can use it without triggering the S3 reads and writes in `compaction.py`. Then I’ll check that each sensor still targets the same logical hour.


Q:

› stop


A:

• Stopped. I only inspected the downstream code. No files were changed in this step.


Q:

› We don't need to move DAG_START_MINUTES into a shared module, do we? We can just import it from compactions when needed, expressing dependency explicitly. Am I wrong?


A:

• You're right about expressing the dependency explicitly. We already follow this pattern elsewhere:

```python
from dwh.dimensions_hourly import DAG_START_MINUTES as DIM_HOURLY_DAG_START_MINUTES
```

However, `compaction.py` has two import-time side effects:

- Reads `s3ToParquet.yaml` from S3.
- Writes 37 individual topic configuration files to S3.

Importing `DAG_START_MINUTES` directly would execute those operations whenever the module is first imported during downstream DAG parsing.

```python
from batch.imports.compaction import DAG_START_MINUTES as COMPACTION_DAG_START_MINUTES
```

This is valid Python, but introduces unnecessary S3 operations and a dependency on S3 availability during parsing.

I'd prefer to address those side effects first. Then we could safely use your proposed direct-import convention without introducing a shared module.


Q:

› OK, got it. We should document these side-effects in optimization proposals. After that lets see how hard it will be to manage compactions' side-effects


A:

• I’ll add the S3 side effects to the optimization proposals, then trace how the configuration is deployed and consumed to estimate what it would take to make direct imports safe.

• The Spark job reads each generated YAML file, so removing the writes outright would break it. I’ll test a smaller change in a temporary copy that keeps `from batch.imports.compaction import DAG_START_MINUTES` working and isolates DAG construction from ordinary imports.

• Documented the issue under **OPT-06** and investigated it. There's an additional side effect worth addressing.

### 1. Confirmed side effects

I reproduced the behavior locally using Airflow 2.10.3 with mocked S3.

Currently, `postgres_history` imports `KafkaSensorConfig` from `compaction.py`. Parsing `postgres_history.py` produces the following results:

| Side effect | Result |
|---|---:|
| S3 GET requests | 1 |
| S3 PUT requests | 37 |
| DAGs registered | 2 |
| Tasks constructed | 397 |

**Airflow also registers `compactions` under `postgres_history.py`** because of automatic DAG registration.

### 2. Proposed solution — OPT-07

We can preserve your preferred direct-import convention with a relatively small refactoring.

```text
batch/imports/
├── compaction.py       # Constants and configuration classes
└── compaction_dag.py   # DAG construction and S3 operations
```

Downstream imports remain straightforward:

```python
from batch.imports.compaction import (
    DAG_START_MINUTES as COMPACTION_DAG_START_MINUTES,
)
```

I tested this approach in a temporary copy.

| Parsing `postgres_history` | Before | After |
|---|---:|---:|
| S3 GET | 1 | 0 |
| S3 PUT | 37 | 0 |
| Registered DAGs | 2 | 1 |
| Tasks constructed | 397 | 212 |

The separate `compactions` DAG retained all 185 tasks and its existing schedule.

### 3. Further optimization

| Improvement | Estimated complexity |
|---|---|
| Isolate downstream imports | Low |
| Move per-topic YAML generation into ETL deployment CI | Moderate |
| Eliminate all parse-time S3 access | Moderate |
| Process multiple topics in one Spark job | Higher |

The Spark application currently reads individual topic YAML files directly from S3, so eliminating those writes requires coordinating configuration deployment.

**My recommendation:** implement OPT-07 now and defer complete S3 optimization to a separate task.

All findings are recorded under **OPT-06, VAL-09 and OPT-07**. No additional repository code changes were made during this investigation.


Q:

› OK, I agree, good plan. Docstring for 'compaction.py' and 'compaction_dag.py' should explain why we have this separation, and mention side-effects


A:

• I’ll implement OPT-07 and document the import boundary in both files. Then I’ll verify that `postgres_history` loads independently and that Airflow still discovers all 185 `compactions` tasks.

• The split passed the synthetic import tests and the 37-topic check. I’ll now parse `postgres_history.py` in a fresh process to confirm that it registers only its own DAG and makes no S3 calls.

• Implemented **OPT-07**.

| Module | Responsibility | S3 side effects |
|---|---|---|
| `compaction.py` | Schedule constants and configuration classes | None |
| `compaction_dag.py` | DAG construction and configuration distribution | 1 GET, 37 PUTs |

Both module docstrings explain the separation and import-time side effects.

Downstream DAGs can now safely use:

```python
from batch.imports.compaction import DAG_START_MINUTES as COMPACTION_DAG_START_MINUTES
```

### Validation

- `postgres_history` registers only its own 212 tasks, with zero S3 calls.
- `compactions` retains all 185 tasks and its existing schedule.
- Two new regression tests passed.
- Black, compilation, and whitespace checks passed.

Rollout considerations and task notes updated. Full elimination of S3 side effects remains a separate optimization proposal.

Changes are uncommitted.


Q:

› OK, commited. Lets use DAG_START_MINUTES in downstream


A:

• I’ll update the seven sensor-based consumers to derive their targets from `DAG_START_MINUTES`, keep their own schedules unchanged, and test with a different compaction minute to catch hidden assumptions.

• The sensor changes are in place. The first six DAGs passed the current-schedule check. Airflow needed a metadata table to serialize `moderation__daily`, so I’ll initialize an isolated local database and rerun all seven with the current and alternate minutes.

• Updated all **seven downstream sensor-based DAGs** to use `compaction.DAG_START_MINUTES`.

Added a shared helper in `compaction.py`:

```python
def execution_delta(consumer_start_minutes: int) -> timedelta:
    return timedelta(minutes=consumer_start_minutes - DAG_START_MINUTES)
```

Downstream usage:

```python
kafka_topics_execution_delta=compaction.execution_delta(DAG_START_MINUTES)
```

Consumer schedules remain independent and unchanged. The S3-only GYML consumer requires no modification.

### Validation

- Verified all 398 sensor targets with compaction start minutes of `0`, `15`, and `45`.
- Verified hourly partition alignment and daily sensor calculations.
- Three regression tests passed.
- Black, compilation, and whitespace checks passed.

DAG integration checks used the previously documented Paramiko workaround.

We can now change the compaction start minute in one place. Historical runs will still require cutover consideration.

Changes remain uncommitted.


Q:

› It's OK, though I don't understand why we need extra function to compute simple time delta


A:

• We don't strictly need it. I introduced the helper because six downstream DAGs perform the same calculation, and Airflow's subtraction convention makes the sign important.

However, the calculation is simple enough to express directly:

```python
from batch.imports.compaction import DAG_START_MINUTES as COMPACTION_DAG_START_MINUTES
```

```python
kafka_topics_execution_delta=timedelta(
    minutes=DAG_START_MINUTES - COMPACTION_DAG_START_MINUTES
)
```

This also follows the existing convention used for `dimensions__hourly`.

The trade-off is between centralizing a repeated calculation and keeping the dependency explicit at each call site. Both approaches are valid.


Q:

› IMHO direct computation is more expressive and easier to grasp. But you're right, both are valid. OK.


A:

• Understood. I'll favor direct computation for simple time deltas going forward, consistent with the existing codebase. We'll leave the current implementation as is.


Q:

› Lets move compaction to 0 minutes


A:

• I’ll move `compactions` to the top of each UTC hour and verify the downstream sensors, partition dates, and first run after the change.

• Moved `compactions` to **`:00` every hour UTC**.

All seven downstream sensor-based DAGs automatically inherit the new execution offsets. Their own schedules remain unchanged.

### Validation

- All 185 tasks verified.
- All 398 downstream sensor targets verified.
- Hourly partition alignment and schedule transition verified.
- Three regression tests passed.

### Rollout considerations

Added to **ROL-01**:

- Historical `:15` runs require special handling for downstream sensors spanning the transition.
- Monitor Kafka replication lag and sensor timeouts after removing the 15-minute buffer.

Actual execution durations may change due to earlier Kafka availability checks.

Changes remain uncommitted.


Q:

› I changed from 0 to 1, due to possible late files in source


A:

• I’ll verify your `:01` change, rerun the partition and sensor checks, and update the rollout notes to explain the one-minute buffer.

• Confirmed your change to **`:01` every hour UTC**, committed as `73157561`.

The one-minute buffer allows for late source files while preserving hourly partition semantics.

Revalidated all 185 tasks, 398 downstream sensor targets, and schedule transition. All checks passed.

Updated **INV-01**, **IMP-17**, and **ROL-01** with the revised schedule and rationale.

Next Bronze DAG is `events__hourly`.


Q:

› For compactions dag we need to increase the number of concurrent tasks to 20, and decrease dag timeout to 30 min.


A:

• I’ll set `compactions` to 20 concurrent tasks and a 30-minute DAG timeout, then verify both settings and check how the shorter deadline interacts with task retries and sensor timeouts.

• Updated `compactions`:

| Parameter | Previous | New |
|---|---:|---:|
| `max_active_tasks` | 8 | **20** |
| `dagrun_timeout` | 60 min | **30 min** |

All 185 tasks and both settings verified. Three regression tests passed.

**Rollout consideration:** The shorter DAG timeout may interrupt existing retries or the 60-minute EMR sensor. Recorded under **ROL-01**.

Changes remain uncommitted.


Q:

› EMR sensor should be adjusted also, no sense in letting it wait longer than dag


A:

• I’ll use one 30-minute timeout for the DAG and its EMR sensors, then verify all 37 topic groups and update the rollout notes.

• Updated all 37 EMR sensors to use the same timeout constant as the DAG.

```python
DAG_RUN_TIMEOUT = timedelta(minutes=30)
```

| Parameter | Value |
|---|---:|
| DAG timeout | 30 min |
| EMR sensor timeout | 30 min |
| Kafka sensor timeout | 10 min (unchanged) |
| Max active tasks | 20 |

All checks passed. Task notes updated. Changes remain uncommitted.


Q:

› I fixed it, check please


A:

• I’ll review your latest edit against the previous version and verify the effective timeouts in the generated DAG.

• Checked your change. Looks good.

```python
timeout=(DAG_RUN_TIMEOUT - timedelta(minutes=10)),
```

| Parameter | Effective value |
|---|---:|
| DAG timeout | 30 min |
| Kafka sensor timeout | 10 min |
| EMR sensor timeout | 20 min |
| Max active tasks | 20 |

The calculation accounts for the Kafka waiting budget. Scheduling delays, intermediate tasks and retries can still consume additional time, so the DAG deadline remains the ultimate limit.

Verified all 37 topic groups and 185 tasks. All regression and formatting checks passed.

No issues found. Task notes updated.


Q:

› OK, commited. We will continue tomorrow


A:

• Great session! We've completed:

- **Infrastructure:** all six DAGs prepared and rescheduled.
- **Bronze:** `compactions` prepared, optimized, rescheduled, and committed.
- Downstream compaction dependencies refactored and verified.
- Rollout considerations and optimization proposals documented.

Tomorrow we'll continue with **`events__hourly`**, the next Bronze DAG.

All progress is recorded in the [task notes](.local/MLDE-183-airflow-schedule.md).

Have a good evening!


Q:

› Export today’s session, please


A:

• I’ll use the export-session-dialog skill to save today’s UTC transcript and verify its dates, message counts, and first and last entries.
