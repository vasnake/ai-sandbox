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

## 2026-12-16 airflow schedule

Q:

› Hi, where were we?


A:

• I’ll check the branch and task notes for the latest checkpoint.

• Hi! We're working on **MLDE-183 — Airflow schedule optimization**.

### Progress

| Category | Completed | Total |
|---|---:|---:|
| Infra | 6 | 6 |
| Bronze | 1 | 7 |
| Silver | 0 | 5 |
| Gold | 0 | 17 |
| **Total** | **7** | **35** |

### Where we stopped

Yesterday we finished `compactions`, including its downstream sensor refactoring.

| Parameter | Final value |
|---|---|
| Schedule | Hourly at `:01` UTC |
| Tasks | 185 |
| Max active tasks | 20 |
| DAG timeout | 30 min |
| EMR sensor timeout | 20 min |
| Kafka sensor timeout | 10 min |

All changes are committed. The working tree is clean.

### Next DAG — `events__hourly`

- **Layer:** Bronze
- **Current schedule:** Hourly at `:00` UTC

We'll continue our established procedure — collect runtime statistics, investigate dependencies, apply `prep`, and decide on scheduling and execution parameters.

All requirements, decisions, optimization proposals, and rollout considerations are preserved in our [task notes](.local/MLDE-183-airflow-schedule.md).


Q:

› OK, got it. Wait a sec while I collect events__hourly stats


A:

• Sure, I’ll wait for the `events__hourly` stats.


Q:

› DAG events__hourly: 56 tasks, '''
Max Run Duration	00:14:17
Mean Run Duration	00:12:34
Min Run Duration	00:09:31
'''


A:

• I’ll record the durations, check the downstream sensor timing, and apply `prep` to `events__hourly` while keeping its current `:00` UTC schedule.

• All 56 tasks and 24 downstream sensors passed the local checks. I also found a timing constraint. The dbt models filter on whole-hour partition timestamps, so moving the cron minute alone could select the next hour’s partition. I’ll record that before we consider a schedule change.

• ### `events__hourly` — Bronze

| Parameter | Value |
|---|---|
| Schedule | Hourly at `:00` UTC |
| Tasks | 56 |
| Min duration | 00:09:31 |
| Mean duration | 00:12:34 |
| Max duration | 00:14:17 |
| Max active tasks | 12 |
| Max active runs | 3 |
| DAG timeout | 2 hours |
| Kafka sensor timeout | 20 min |

The DAG processes 27 event models, each with a Kafka sensor and a dbt task, plus two synchronization tasks.

### Downstream dependencies

| DAG | Layer | Sensors |
|---|---|---:|
| `entities` | Silver | 2 |
| `common_metrics` | Gold | 14 |
| `chats__daily` | Gold | 2 |
| `marts__analytics` | Gold | 4 |
| `moderation__daily` | Gold | 2 |

All 24 sensors currently target hourly logical dates at minute zero.

### Important scheduling considerations

- **Partition alignment.** Changing the start minute alone could cause dbt to process the wrong hourly partition. We must explicitly preserve clock-hour boundaries if we reschedule.
- **Concurrency.** Three active runs and a two-hour timeout permit overlapping hourly runs, which conflicts with our general non-overlap requirement.
- **Shared sensor logic.** All downstream dependencies use `get_event_model_sensor`, making schedule alignment relatively straightforward to maintain.

### `prep` completed

- Extracted `DAG_START_MINUTES = 0`.
- Added descriptive docstring and `bronze` tag.
- Preserved existing execution parameters.

All 56 tasks and 24 downstream sensors were verified locally, including midnight partition handling. No live service tests were performed.

Task notes updated. Changes remain uncommitted.


Q:

› OK, tough case. We can't move the start time easily, dbt depends on it, so let it be '0'. Concurrency here tuned for the case of possible backfill when dbt models are changed or list of topics changed; it's OK. But we can tune it up a little. DAG timeout make no sence as 2 hours, 30 minutes should be OK. Kafka timeout should be 10 minutes. And max tasks should be at least 20.


A:

• I’ll keep the `:00` schedule and three active runs for backfills, set the DAG timeout to 30 minutes and Kafka waits to 10 minutes, and use 20 as the new active-task limit.

• Updated `events__hourly`.

| Parameter | Previous | New |
|---|---:|---:|
| Schedule | `:00` | Unchanged |
| Max active tasks | 12 | **20** |
| Max active runs | 3 | Unchanged |
| DAG timeout | 120 min | **30 min** |
| Kafka sensor timeout | 20 min | **10 min** |

Added a code comment explaining the intentional concurrency for backfills.

All 56 tasks, 27 Kafka sensor timeouts, and 24 downstream sensors verified locally. Task notes and rollout considerations updated.

Changes remain uncommitted.


Q:

› Actually, we have to consider this possible concurrency limitation: how many concurrent queries (dbt models) of this type can be handled by our clickhouse (CH) instance. In /workspace you can find repositories related to this matter: '''gameram-data-deployments/
gameram-dwh/
'''


A:

• I’ll trace the dbt queries, Airflow pool limits, and ClickHouse configuration across all three repositories to see what could limit concurrency and what needs runtime measurements.

• The production Terraform file specifies an `r8g.xlarge`, and the event models share Airflow’s `dbt_pool` with other DAGs. I’ll check the model SQL and available runtime evidence. The DAG’s 20-task limit alone doesn’t tell us how many queries ClickHouse can sustain.

• This is an important consideration. I've investigated both repositories, and **I would be cautious about allowing 20 simultaneous dbt model executions** on this instance.

### 1. ClickHouse infrastructure

According to [production Terraform configuration](../gameram-data-deployments/clickhouse/terraform/environments/prod.tfvars):

| Resource | Configuration |
|---|---|
| EC2 instance | `r8g.xlarge` |
| vCPU | 4 |
| RAM | 32 GiB |
| Data volume | 600 GiB gp3 |
| IOPS | 3,000 |
| Throughput | 125 MiB/s |
| ClickHouse | 25.9.3.48 |

CPU and memory specifications confirmed against [AWS documentation](https://aws.amazon.com/ec2/instance-types/r8g/).

These are deployment configuration values. I couldn't verify the live instance.

### 2. Event model workload

All 27 event models use the incremental `delete+insert` strategy. Each execution involves several operations:

- Reading hourly data from S3.
- Creating an intermediate table.
- Deleting matching existing records.
- Inserting new records.
- Removing the intermediate table.

I found no explicit `max_threads` or `max_memory_usage` limits in these models.

### 3. Competing workloads

Both major ClickHouse ingestion DAGs start at minute zero.

| DAG | dbt tasks | Max active tasks |
|---|---:|---:|
| `events__hourly` | 27 | 20 |
| `postgres_history` | 106 | 16 |
| **Total** | **133** | **36** |

The theoretical combined ceiling is 36 concurrent tasks, subject to available workers, pool slots and other running tasks.

### 4. We already have a concurrency control mechanism

Both DAGs use the same Airflow pool, **`dbt_pool`**, with one slot per dbt task.

This gives us a convenient way to control aggregate ClickHouse workload independently of individual DAG concurrency.

I'd recommend retaining `max_active_tasks=20` provisionally and using the shared pool to govern database concurrency. The appropriate pool size needs runtime measurements, particularly CPU utilization, memory consumption, query duration and concurrent query counts.

I've recorded the findings under **VAL-13**.

**What is the current number of slots configured for `dbt_pool` in Airflow?** That is the most useful next piece of information.


Q:

› I have info about actual pool size: '''| Pool | Slots | Intended workload (presumably) |
|---|---:|---|
| `dbt_pool` | 30 | dbt transformations |
| `default_pool` | 30 | General-purpose tasks |
| `sensors_pool` | 30 | Sensors |
| **Total** | **90** | |'''


A:

• I’ll record the confirmed pool sizes and check what the 30-slot `dbt_pool` means for the proposed increase from 12 to 20 active tasks.

• Recorded the actual pool sizes under **VAL-13**.

| Pool | Slots |
|---|---:|
| `dbt_pool` | 30 |
| `default_pool` | 30 |
| `sensors_pool` | 30 |
| **Total** | **90** |

### Implications for ClickHouse

| DAG | Previous limit | Proposed limit |
|---|---:|---:|
| `events__hourly` | 12 | 20 |
| `postgres_history` | 16 | 16 |
| Combined | 28 | 36 |
| Effective dbt ceiling | 28 | 30 |

The shared pool limits these two DAGs to 30 concurrent dbt tasks collectively, assuming no other pool consumers.

However, **30 concurrent dbt tasks on a 4-vCPU, 32-GiB ClickHouse instance is worth investigating**. Individual queries can themselves use multiple threads, and other ClickHouse clients operate outside Airflow's pool.

### My recommendation

Before deciding on concurrency limits, let's collect actual ClickHouse statistics from `system.query_log`:

- Peak concurrent queries.
- Query execution duration and memory consumption.
- CPU consumption.
- Query failures and resource-limit exceptions.
- Workload distribution throughout the hour.

This would give us an empirical basis for tuning both individual DAG concurrency and `dbt_pool` capacity.

No code changes made.


Q:

› And we have MWAA parameters: '''mw1.small
Maximum worker count 10
Minimum worker count 1
celery.worker_autoscale 3,2
'''


A:

• I’ll check how MWAA applies `celery.worker_autoscale` on `mw1.small`, then record how the worker limits interact with the three Airflow pools.

• This gives us a much clearer picture of our actual concurrency constraints.

### MWAA capacity

| Parameter | Value |
|---|---:|
| Environment | `mw1.small` |
| Minimum workers | 1 |
| Maximum workers | 10 |
| `celery.worker_autoscale` | `3,2` |
| Minimum processes per worker | 2 |
| Maximum processes per worker | 3 |
| **Maximum concurrent worker tasks** | **30** |

AWS confirms that `celery.worker_autoscale` specifies maximum and minimum concurrency per worker. [MWAA documentation](https://docs.aws.amazon.com/mwaa/latest/userguide/configuring-env-variables.html)

### Pools versus execution capacity

| Resource | Capacity |
|---|---:|
| `dbt_pool` | 30 |
| `default_pool` | 30 |
| `sensors_pool` | 30 |
| Total pool slots | 90 |
| **Actual worker ceiling** | **30** |

This means any single pool could theoretically occupy every available worker slot.

### Beginning-of-hour workload

Consider just three Bronze DAGs:

| DAG | Start | Max active tasks |
|---|---|---:|
| `events__hourly` | :00 | 20 |
| `postgres_history` | :00 | 16 |
| `compactions` | :01 | 20 |
| **Combined limits** | | **56** |

That's **187% of maximum worker capacity**, before accounting for Silver, Gold, and other workloads. Actual simultaneous demand depends on task dependencies, sensor rescheduling, and execution durations.

Additionally, MWAA scales workers in response to running and queued tasks, so full capacity may take time to become available. [MWAA autoscaling documentation](https://docs.aws.amazon.com/mwaa/latest/userguide/mwaa-autoscaling.html)

### My assessment

We have three separate constraints to balance:

1. **MWAA execution capacity** — 30 concurrent tasks at full scale.
2. **ClickHouse processing capacity** — still to be measured.
3. **EMR processing capacity** — independent Spark execution resources.

I'd reconsider our `max_active_tasks=20` decision for `events__hourly` once we establish ClickHouse capacity. We should also investigate whether reducing `dbt_pool` slots would protect both ClickHouse and other Airflow workloads.

Recorded under **VAL-14**. No code changes made.


Q:

› Well, I can run some queries on CH right now, investigating current load. Should we do that?


A:

• Yes. I’ll check the ClickHouse system-table fields and give you a short set of read-only queries for current load and recent hourly peaks.

• Absolutely. This is a good opportunity to establish an **empirical baseline before deploying our scheduling changes**.

I'd start with four read-only queries. All operate on ClickHouse system tables.

### 1. Effective concurrency and memory settings

```sql
SELECT
    name,
    value,
    changed
FROM system.settings
WHERE name IN (
    'max_threads',
    'max_insert_threads',
    'max_memory_usage',
    'max_memory_usage_for_user',
    'max_concurrent_queries_for_user',
    'max_concurrent_queries_for_all_users',
    'max_execution_time'
)
ORDER BY name;
```

Ideally, execute this under the same ClickHouse user that Airflow dbt uses, since settings may differ between users.

### 2. Current server load

```sql
SELECT
    metric,
    value
FROM system.metrics
WHERE metric IN (
    'Query',
    'Merge',
    'PartMutation',
    'MemoryTracking',
    'BackgroundMergesAndMutationsPoolTask',
    'GlobalThreadActive'
)
ORDER BY metric;
```

### 3. Currently running queries

```sql
SELECT
    user,
    query_kind,
    round(elapsed, 2) AS elapsed_sec,
    formatReadableSize(memory_usage) AS memory,
    formatReadableSize(peak_memory_usage) AS peak_memory,
    formatReadableSize(read_bytes) AS data_read,
    length(thread_ids) AS participating_threads,
    left(query, 150) AS query_fragment
FROM system.processes
WHERE query_id != currentQueryID()
ORDER BY memory_usage DESC;
```

This will help us understand which workloads are competing for resources. Redact any sensitive query fragments before sharing.

### 4. Historical workload distribution over the last 24 hours

This is particularly interesting for our scheduling task.

```sql
SELECT
    toMinute(toTimeZone(query_start_time, 'UTC')) AS minute,
    count() AS queries,
    round(avg(query_duration_ms) / 1000, 2) AS avg_sec,
    round(quantile(0.95)(query_duration_ms) / 1000, 2) AS p95_sec,
    formatReadableSize(avg(memory_usage)) AS avg_memory,
    formatReadableSize(max(memory_usage)) AS max_memory,
    formatReadableSize(sum(read_bytes)) AS total_read
FROM system.query_log
WHERE event_date >= yesterday()
    AND query_start_time >= now() - INTERVAL 24 HOUR
    AND type = 'QueryFinish'
    AND is_initial_query = 1
    AND query_duration_ms >= 100
GROUP BY minute
ORDER BY minute;
```

This gives us a 60-row profile of query starts throughout the hour, aggregated across the last day. It excludes very short queries. We'll calculate actual overlapping query concurrency separately.

The relevant system tables are documented in [system.metrics](https://clickhouse.com/docs/operations/system-tables/metrics), [system.processes](https://clickhouse.com/docs/operations/system-tables/processes), and [system.query_log](https://clickhouse.com/docs/operations/system-tables/query_log).

**Let's start with queries 1–3.** Based on their results, we can refine our historical analysis and isolate the dbt workload specifically.


Q:

› OK, I have the results: '''
--  ### 1. Effective concurrency and memory settings
 --  Ideally, execute this under the same ClickHouse user that Airflow dbt uses, since settings may differ between users.
  SELECT
      name,
      value,
      changed
  FROM system.settings
  WHERE name IN (
      'max_threads',
      'max_insert_threads',
      'max_memory_usage',
      'max_memory_usage_for_user',
      'max_concurrent_queries_for_user',
      'max_concurrent_queries_for_all_users',
      'max_execution_time'
  )
  ORDER BY name;
/*
name                                |value    |changed|
------------------------------------+---------+-------+
max_concurrent_queries_for_all_users|0        |      0|
max_concurrent_queries_for_user     |0        |      0|
max_execution_time                  |0        |      0|
max_insert_threads                  |0        |      0|
max_memory_usage                    |0        |      0|
max_memory_usage_for_user           |0        |      0|
max_threads                         |'auto(4)'|      0|
*/


-- ### 2. Current server load
  SELECT
      metric,
      value
  FROM system.metrics
  WHERE metric IN (
      'Query',
      'Merge',
      'PartMutation',
      'MemoryTracking',
      'BackgroundMergesAndMutationsPoolTask',
      'GlobalThreadActive'
  )
  ORDER BY metric;
/*
metric                              |value     |
------------------------------------+----------+
BackgroundMergesAndMutationsPoolTask|         0|
GlobalThreadActive                  |       750|
MemoryTracking                      |1681392549|
Merge                               |         0|
PartMutation                        |         0|
Query                               |         1|
*/




--  ### 3. Currently running queries
--  This will help us understand which workloads are competing for resources. Redact any sensitive query fragments before sharing.
  SELECT
      user,
      query_kind,
      round(elapsed, 2) AS elapsed_sec,
      formatReadableSize(memory_usage) AS memory,
      formatReadableSize(peak_memory_usage) AS peak_memory,
      formatReadableSize(read_bytes) AS data_read,
      length(thread_ids) AS participating_threads,
      left(query, 150) AS query_fragment
  FROM system.processes
  WHERE query_id != currentQueryID()
  ORDER BY memory_usage DESC;
/*
user|query_kind|elapsed_sec|memory|peak_memory|data_read|participating_threads|query_fragment|
----+----------+-----------+------+-----------+---------+---------------------+--------------+
*/


--  ### 4. Historical workload distribution over the last 24 hours
--  This is particularly interesting for our scheduling task.
--  This gives us a 60-row profile of query starts throughout the hour, aggregated across the last day. It excludes very short queries. We'll calculate actual overlapping query concurrency separately.
  SELECT
      toMinute(toTimeZone(query_start_time, 'UTC')) AS minute,
      count() AS queries,
      round(avg(query_duration_ms) / 1000, 2) AS avg_sec,
      round(quantile(0.95)(query_duration_ms) / 1000, 2) AS p95_sec,
      formatReadableSize(avg(memory_usage)) AS avg_memory,
      formatReadableSize(max(memory_usage)) AS max_memory,
      formatReadableSize(sum(read_bytes)) AS total_read
  FROM system.query_log
  WHERE event_date >= yesterday()
      AND query_start_time >= now() - INTERVAL 24 HOUR
      AND type = 'QueryFinish'
      AND is_initial_query = 1
      AND query_duration_ms >= 100
  GROUP BY minute
  ORDER BY minute;
/*
minute|queries|avg_sec|p95_sec|avg_memory|max_memory|total_read|
------+-------+-------+-------+----------+----------+----------+
     0|      4|  27.79|  81.63|656.16 MiB|1.60 GiB  |1.72 GiB  |
     1|     14|   6.64|  25.71|618.22 MiB|2.73 GiB  |14.51 GiB |
     2|     73|   3.48|   6.22|115.40 MiB|1.96 GiB  |7.08 GiB  |
     3|     80|   4.64|  13.83|52.91 MiB |2.68 GiB  |3.52 GiB  |
     4|     96|   1.15|   4.59|78.93 MiB |1.96 GiB  |20.49 GiB |
     5|    123|    1.8|   7.48|131.48 MiB|5.11 GiB  |24.42 GiB |
     6|    165|   2.28|  13.86|27.16 MiB |1.95 GiB  |17.04 GiB |
     7|    307|   2.78|  14.81|57.71 MiB |1.96 GiB  |31.67 GiB |
     8|    365|    3.3|  15.27|30.12 MiB |1.96 GiB  |14.09 GiB |
     9|    545|   3.73|  15.68|17.04 MiB |1.93 GiB  |15.91 GiB |
    10|    714|   3.82|  15.43|20.21 MiB |1.95 GiB  |29.33 GiB |
    11|    721|   4.84|  15.68|20.06 MiB |5.09 GiB  |62.17 GiB |
    12|    792|   3.83|  15.58|20.79 MiB |794.46 MiB|129.05 GiB|
    13|    944|   4.39|  15.72|28.24 MiB |971.83 MiB|232.70 GiB|
    14|    950|   3.38|  15.58|45.30 MiB |1.75 GiB  |327.24 GiB|
    15|    868|   2.25|  14.85|63.20 MiB |1.02 GiB  |633.86 GiB|
    16|    906|   1.69|   7.38|74.48 MiB |3.82 GiB  |456.86 GiB|
    17|    829|    1.6|   6.05|115.71 MiB|15.32 GiB |577.37 GiB|
    18|    906|   1.81|   6.56|110.48 MiB|3.82 GiB  |549.79 GiB|
    19|    745|   1.95|   6.58|140.02 MiB|5.09 GiB  |491.31 GiB|
    20|    598|   2.49|    9.1|161.04 MiB|3.83 GiB  |409.68 GiB|
    21|    421|   2.72|   6.55|245.66 MiB|13.88 GiB |210.11 GiB|
    22|    460|   3.25|   6.03|205.75 MiB|3.82 GiB  |185.10 GiB|
    23|    376|   2.64|   9.48|259.99 MiB|5.11 GiB  |199.17 GiB|
    24|    156|   2.42|   7.48|325.11 MiB|5.13 GiB  |89.33 GiB |
    25|    137|   3.42|  10.19|476.09 MiB|5.12 GiB  |119.62 GiB|
    26|    110|    3.2|   8.88|425.59 MiB|12.87 GiB |71.08 GiB |
    27|     43|   7.75|  37.66|1.17 GiB  |5.11 GiB  |96.95 GiB |
    28|     30|   6.76|  37.95|1.08 GiB  |5.11 GiB  |56.21 GiB |
    29|     23|   5.31|   7.24|1.84 GiB  |17.16 GiB |70.73 GiB |
    30|     13|   6.04|  26.83|1.11 GiB  |5.29 GiB  |23.94 GiB |
    31|     17|   7.53|  36.32|1.33 GiB  |5.11 GiB  |43.05 GiB |
    32|     15|   8.45|  37.82|1.32 GiB  |5.11 GiB  |42.69 GiB |
    33|      9|    6.9|  25.19|870.49 MiB|5.11 GiB  |23.40 GiB |
    34|      2|   2.89|   3.96|97.57 MiB |194.10 MiB|2.88 GiB  |
    35|     12|   8.92|  37.53|1.10 GiB  |5.12 GiB  |39.01 GiB |
    36|      5|   9.99|  33.87|1.11 GiB  |5.11 GiB  |15.58 GiB |
    37|     13|  16.92|  42.69|2.04 GiB  |5.11 GiB  |60.68 GiB |
    38|     12|  18.75|   48.7|2.19 GiB  |5.13 GiB  |57.58 GiB |
    39|     11|   12.7|  40.84|1.49 GiB  |5.11 GiB  |43.93 GiB |
    40|      3|   4.17|   4.31|194.11 MiB|194.12 MiB|8.98 GiB  |
    41|     11|   8.14|  27.16|801.10 MiB|5.10 GiB  |22.14 GiB |
    42|      4|   4.09|   4.56|194.10 MiB|194.12 MiB|11.76 GiB |
    43|      8|    3.7|   9.32|229.56 MiB|755.23 MiB|10.41 GiB |
    44|      3|   4.16|   4.21|194.10 MiB|194.11 MiB|8.88 GiB  |
    45|      4|   4.13|   4.17|194.10 MiB|194.11 MiB|11.53 GiB |
    46|      5|   3.44|   4.34|163.70 MiB|194.11 MiB|11.76 GiB |
    47|      4|  12.09|  31.02|1.42 GiB  |5.10 GiB  |18.55 GiB |
    48|      3|   4.24|    4.4|194.11 MiB|194.11 MiB|8.77 GiB  |
    49|      4|   4.03|   4.28|194.11 MiB|194.12 MiB|11.78 GiB |
    50|      5|   9.82|  29.86|1.14 GiB  |5.11 GiB  |18.52 GiB |
    51|     31|  15.57|  36.82|2.18 GiB  |5.12 GiB  |135.63 GiB|
    52|     12|  17.08|  38.21|2.20 GiB  |5.10 GiB  |60.27 GiB |
    53|     11|  11.72|   37.7|1.47 GiB  |5.11 GiB  |41.02 GiB |
    54|      8|  10.48|  35.95|1.36 GiB  |5.10 GiB  |28.31 GiB |
    55|     10|   2.48|   5.43|474.63 MiB|1.96 GiB  |12.79 GiB |
    56|     12|   3.96|   7.86|742.80 MiB|1.96 GiB  |19.79 GiB |
    57|     14|   2.68|   6.41|633.81 MiB|1.96 GiB  |16.80 GiB |
    58|      9|   5.66|   7.61|1.37 GiB  |1.96 GiB  |20.86 GiB |
    59|      8|   3.54|    6.2|607.30 MiB|1.95 GiB  |15.57 GiB |
*/
 '''


A:

• I’ll calculate how concentrated the workload is and check which conclusions the data supports about the proposed 20-task limit.

• Very useful results! We now have evidence of a pronounced workload imbalance on ClickHouse itself.

## 1. ClickHouse resource configuration

| Parameter | Value | Interpretation |
|---|---|---|
| `max_threads` | `auto(4)` | Up to four processing threads per query |
| `max_memory_usage` | 0 | No explicit per-query memory limit |
| `max_memory_usage_for_user` | 0 | No explicit per-user memory limit |
| `max_concurrent_queries_for_user` | 0 | No explicit per-user concurrency limit |
| `max_execution_time` | 0 | No explicit query execution timeout |

These are effective session settings. We should confirm whether the dbt user has the same settings. Server-wide resource limits may still apply.

## 2. Current load

At the moment of observation:

- Tracked memory — **1.57 GiB**.
- Active merges — 0.
- Active mutations — 0.
- Other visible running queries — 0.

ClickHouse was practically idle from a foreground query perspective.

`GlobalThreadActive = 750` deserves separate investigation. It represents global thread pool activity, including internal work, and cannot be interpreted as 750 concurrent SQL queries. [ClickHouse metrics reference](https://clickhouse.com/docs/operations/system-tables/metrics)

## 3. Historical workload distribution

I've aggregated your results into time windows.

| Minutes | Queries | Share | Data read | Share |
|---|---:|---:|---:|---:|
| 00–09 | 1,772 | 13.9% | 150 GiB | 2.5% |
| 10–14 | 4,121 | 32.2% | 780 GiB | 13.0% |
| 15–19 | 4,254 | 33.3% | 2,709 GiB | 45.2% |
| 20–24 | 2,011 | 15.7% | 1,093 GiB | 18.2% |
| 25–59 | 621 | 4.9% | 1,261 GiB | 21.0% |
| **Total** | **12,779** | **100%** | **5,995 GiB** | **100%** |

These figures cover successful initial queries lasting at least 100 ms, grouped by their starting minute.

### Query starts

```text
00–09  ███████                  13.9%
10–14  ████████████████         32.2%
15–19  █████████████████        33.3%
20–24  ████████                 15.7%
25–59  ██                        4.9%
```

### Data read

```text
00–09  █                         2.5%
10–14  ███████                  13.0%
15–19  ███████████████████████  45.2%
20–24  █████████                18.2%
25–59  ███████████              21.0%
```

**80.1% of qualifying queries start between minutes 10 and 23**, accounting for approximately 75% of reported data reads.

This supports our original motivation for schedule optimization.

However, the second half of the hour contains fewer but substantially heavier individual queries. It isn't necessarily free capacity.

## 4. Memory consumption

Several observations stand out:

| Minute | Maximum individual query memory |
|---|---:|
| 17 | 15.32 GiB |
| 21 | 13.88 GiB |
| 26 | 12.87 GiB |
| 29 | 17.16 GiB |

The largest observed query consumed approximately **54% of the configured instance's physical RAM**.

We need to identify these queries before moving additional workloads into their execution windows.

## 5. Next investigation — actual concurrency

We now need to measure overlapping queries and distinguish event processing from other workloads.

ClickHouse provides the convenient [`maxIntersections`](https://clickhouse.com/docs/sql-reference/aggregate-functions/reference/maxintersections) aggregate function for calculating peak interval overlap.

### Query 5 — Peak concurrency by user

```sql
SELECT
    user,
    count() AS queries,
    maxIntersections(
        toUnixTimestamp64Micro(query_start_time_microseconds),
        toUnixTimestamp64Micro(event_time_microseconds)
    ) AS peak_concurrency,
    round(avg(query_duration_ms) / 1000, 2) AS avg_sec,
    round(quantile(0.95)(query_duration_ms) / 1000, 2) AS p95_sec,
    formatReadableSize(avg(memory_usage)) AS avg_memory,
    formatReadableSize(max(memory_usage)) AS max_memory,
    formatReadableSize(sum(read_bytes)) AS total_read
FROM system.query_log
WHERE event_date >= yesterday()
    AND query_start_time >= now() - INTERVAL 24 HOUR
    AND type = 'QueryFinish'
    AND is_initial_query = 1
    AND query_duration_ms >= 100
GROUP BY user
ORDER BY peak_concurrency DESC;
```

### Query 6 — Identify memory-intensive queries

```sql
SELECT
    user,
    query_kind,
    normalized_query_hash,
    count() AS executions,
    round(avg(query_duration_ms) / 1000, 2) AS avg_sec,
    formatReadableSize(avg(memory_usage)) AS avg_memory,
    formatReadableSize(max(memory_usage)) AS max_memory,
    formatReadableSize(sum(read_bytes)) AS total_read,
    any(tables) AS affected_tables
FROM system.query_log
WHERE event_date >= yesterday()
    AND query_start_time >= now() - INTERVAL 24 HOUR
    AND type = 'QueryFinish'
    AND is_initial_query = 1
    AND memory_usage >= 1024 * 1024 * 1024
GROUP BY
    user,
    query_kind,
    normalized_query_hash
ORDER BY max(memory_usage) DESC
LIMIT 20;
```

### Query 7 — Resource-related failures

```sql
SELECT
    user,
    exception_code,
    count() AS failures,
    formatReadableSize(max(memory_usage)) AS max_memory,
    left(any(exception), 200) AS example
FROM system.query_log
WHERE event_date >= yesterday()
    AND query_start_time >= now() - INTERVAL 24 HOUR
    AND type IN (
        'ExceptionBeforeStart',
        'ExceptionWhileProcessing'
    )
    AND is_initial_query = 1
GROUP BY user, exception_code
ORDER BY failures DESC;
```

Please redact any sensitive exception details before sharing.

## Preliminary recommendation

I'd keep the current changes to `events__hourly` pending further investigation, particularly the increase from 12 to 20 active tasks.

We have evidence of workload concentration, but we haven't established whether ClickHouse is CPU-bound, memory-bound, I/O-bound, or has sufficient spare capacity.

Recorded the baseline under **VAL-15**. No code changes made.


Q:

› OK, got the results: '''
-- ### Query 5 — Peak concurrency by user
  SELECT
      user,
      count() AS queries,
      maxIntersections(
          toUnixTimestamp64Micro(query_start_time_microseconds),
          toUnixTimestamp64Micro(event_time_microseconds)
      ) AS peak_concurrency,
      round(avg(query_duration_ms) / 1000, 2) AS avg_sec,
      round(quantile(0.95)(query_duration_ms) / 1000, 2) AS p95_sec,
      formatReadableSize(avg(memory_usage)) AS avg_memory,
      formatReadableSize(max(memory_usage)) AS max_memory,
      formatReadableSize(sum(read_bytes)) AS total_read
  FROM system.query_log
  WHERE event_date >= yesterday()
      AND query_start_time >= now() - INTERVAL 24 HOUR
      AND type = 'QueryFinish'
      AND is_initial_query = 1
      AND query_duration_ms >= 100
  GROUP BY user
  ORDER BY peak_concurrency DESC;
/*
user            |queries|peak_concurrency|avg_sec|p95_sec|avg_memory|max_memory|total_read|
----------------+-------+----------------+-------+-------+----------+----------+----------+
gameram_dbt     |  11731|              10|   2.95|  15.13|70.27 MiB |17.16 GiB |4.68 TiB  |
gameram_superset|     10|               5|   1.21|   2.64|382.93 MiB|733.74 MiB|3.47 GiB  |
gameram_airflow |    640|               3|   1.81|    5.1|357.23 MiB|1.13 GiB  |264.32 GiB|
agoncharov      |     36|               3|   7.51|  52.68|486.15 MiB|2.73 GiB  |13.56 GiB |
gameram_spark   |    346|               2|  10.08|  39.24|1.65 GiB  |5.13 GiB  |920.31 GiB|
vfedulov        |      2|               1|   0.63|   0.67|7.34 MiB  |9.44 MiB  |1.08 MiB  |
ngolovin        |      1|               1|   0.24|   0.24|3.07 MiB  |3.07 MiB  |491.25 KiB|
*/




--  ### Query 6 — Identify memory-intensive queries
  SELECT
      user,
      query_kind,
      normalized_query_hash,
      count() AS executions,
      round(avg(query_duration_ms) / 1000, 2) AS avg_sec,
      formatReadableSize(avg(memory_usage)) AS avg_memory,
      formatReadableSize(max(memory_usage)) AS max_memory,
      formatReadableSize(sum(read_bytes)) AS total_read,
      toString(any(tables)) AS affected_tables_str,
      any(tables) AS affected_tables
  FROM system.query_log
  WHERE event_date >= yesterday()
      AND query_start_time >= now() - INTERVAL 24 HOUR
      AND type = 'QueryFinish'
      AND is_initial_query = 1
      AND memory_usage >= 1024 * 1024 * 1024
  GROUP BY
      user,
      query_kind,
      normalized_query_hash
  ORDER BY max(memory_usage) DESC
  LIMIT 20;
/*
user         |query_kind|normalized_query_hash|executions|avg_sec|avg_memory|max_memory|total_read|affected_tables_str                                                                                                                                                                                                                                            |affected_tables                            |
-------------+----------+---------------------+----------+-------+----------+----------+----------+---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------+-------------------------------------------+
gameram_dbt  |Insert    | 18248838329045057781|         1|  15.12|17.16 GiB |17.16 GiB |32.07 GiB |['analytics.direct_chat_victims__dbt_new_data_e78b1627_1f8e_4323_81c3_7254d4ee1617','analytics.permanent_banned_users','analytics.user_profile_history','events.int_chat_message_events']                                                                      |Can't resolve array data type Array(String)|
gameram_dbt  |Insert    | 16589507460441037231|         1|  19.16|15.32 GiB |15.32 GiB |7.40 GiB  |['intermediate.postgres_history__tribe','intermediate.postgres_history__tribe__scd2','intermediate.postgres_history__tribe__scd2__dbt_new_data_f6709b26_1652_42a5_8db5_7b55f77b7041']                                                                          |Can't resolve array data type Array(String)|
gameram_dbt  |Insert    |  6149414688732712118|         1| 165.43|13.88 GiB |13.88 GiB |8.11 GiB  |['_table_function.values','analytics.push_types','analytics.user_profile_history','analytics.user_profile_snapshot','analytics.user_sessions','analytics.users_push_statistics__dbt_new_data_8a27ed40_b97f_4990_9689_47a2e9035b66','cdc.postgres_snapshot__mobi|Can't resolve array data type Array(String)|
gameram_dbt  |Insert    | 12923197138988400475|         1| 104.35|12.87 GiB |12.87 GiB |11.81 GiB |['analytics.audience_daily__dbt_backup','analytics.int_audience_contributions','analytics.permanent_banned_users','analytics.user_profile_history','intermediate.postgres_history__blocked_email_domains']                                                     |Can't resolve array data type Array(String)|
gameram_dbt  |Insert    | 10828209502897474094|         1|  29.75|8.19 GiB  |8.19 GiB  |2.81 GiB  |['_table_function.values','analytics.push_dashboard_events__dbt_new_data_89f0d1cf_49cc_4267_9d79_e01fb475f714','analytics.push_types','analytics.user_profile_history','events.int_push_sent_events','events.int_ui_events']                                   |Can't resolve array data type Array(String)|
gameram_dbt  |Insert    |  6222024735154318916|         1|  18.19|5.29 GiB  |5.29 GiB  |4.80 GiB  |['analytics.audience_acquisition_daily__dbt_backup','analytics.int_audience_acquisition_attributes','analytics.int_audience_installs','analytics.permanent_banned_users','analytics.user_profile_history','intermediate.postgres_history__blocked_email_domains|Can't resolve array data type Array(String)|
gameram_spark|Select    | 13176531650652452700|        76|  37.66|5.10 GiB  |5.13 GiB  |740.38 GiB|['analytics.user_profile_history','analytics.user_profile_snapshot']                                                                                                                                                                                           |Can't resolve array data type Array(String)|
gameram_dbt  |Insert    |  4629810942246498167|         1|  28.38|4.59 GiB  |4.59 GiB  |5.44 GiB  |['analytics.direct_chats_dashboard__dbt_new_data_4c34c777_ced3_4880_aa10_8b6eac1eaf72','analytics.user_profile_history','analytics.user_sessions','events.int_chat_message_events','intermediate.int_direct_chats_current']                                    |Can't resolve array data type Array(String)|
gameram_dbt  |Insert    |  5466213341273633859|        24|  14.71|3.82 GiB  |3.83 GiB  |38.14 GiB |['cdc.postgres_snapshot__account_device','cdc.postgres_snapshot__account_languages','cdc.postgres_snapshot__device_languages','cdc.postgres_snapshot__language','cdc.postgres_snapshot__mobile_device_info','intermediate.postgres_history__account_device__scd|Can't resolve array data type Array(String)|
gameram_dbt  |Insert    |  3969930660705103851|         1|   1.75|3.16 GiB  |3.16 GiB  |1.44 GiB  |['analytics.metrics__user_sessions_count','analytics.user_profile_history','analytics.user_registrations_retention__dbt_new_data_d770337c_a1bb_4f75_ae02_16999d3601f8']                                                                                        |Can't resolve array data type Array(String)|
gameram_dbt  |Insert    |  8812123174141304945|         1|   4.93|3.10 GiB  |3.10 GiB  |1.59 GiB  |['intermediate.postgres_history__game','intermediate.postgres_history__game__scd2','intermediate.postgres_history__game__scd2__dbt_new_data_e2b04000_138b_47be_9951_27ee09807cb9']                                                                             |Can't resolve array data type Array(String)|
gameram_dbt  |Insert    | 11196431941316961200|         1|  13.09|3.04 GiB  |3.04 GiB  |5.97 GiB  |['analytics.audience_retention_weekly__dbt_backup','analytics.int_audience_acquisition_attributes','analytics.int_audience_contributions','analytics.int_audience_registrations','analytics.permanent_banned_users','analytics.user_profile_history','intermedi|Can't resolve array data type Array(String)|
agoncharov   |Insert    | 15098034982278528723|         1|  61.81|2.73 GiB  |2.73 GiB  |1.91 GiB  |['_table_function.s3','sandbox.tmr_20261216_r1_actions_final','sandbox.tmr_20261216_r1_installs']                                                                                                                                                              |Can't resolve array data type Array(String)|
gameram_dbt  |Insert    |  3888043944449348383|         1| 257.21|2.68 GiB  |2.68 GiB  |145.78 MiB|['_table_function.s3','analytics.plus_subscription_intervals__dbt_backup','s3_gameram_data.s3_kafka_compaction__plus_subscription_event']                                                                                                                      |Can't resolve array data type Array(String)|
gameram_spark|Select    |  7087888203932427641|         1|  15.04|2.64 GiB  |2.64 GiB  |3.63 GiB  |['analytics.user_profile_history','analytics.user_profile_snapshot']                                                                                                                                                                                           |Can't resolve array data type Array(String)|
gameram_dbt  |Insert    |  9641072277978138965|        24|  48.41|2.20 GiB  |2.29 GiB  |163.87 GiB|['_table_function.values','analytics.countries_and_regions','analytics.country','analytics.region','analytics.user_profile_history__dbt_new_data_4fc24dfb_b5b9_4be3_ab45_6c771fd9508b','cdc.postgres_snapshot__account','cdc.postgres_snapshot__account_device'|Can't resolve array data type Array(String)|
gameram_dbt  |Insert    |  6971981795536725806|         1|   3.98|2.16 GiB  |2.16 GiB  |561.09 MiB|['analytics.int_account_udid_first_seen','analytics.int_audience_devices','analytics.int_audience_installs__dbt_backup','analytics.int_audience_registrations']                                                                                                |Can't resolve array data type Array(String)|
agoncharov   |Insert    |  7973303029221980254|         1|   0.89|2.08 GiB  |2.08 GiB  |518.67 MiB|['sandbox.tenjin_marketing_installs_prototype','sandbox.tmr_20261216_r1_installs','sandbox.tmr_20261216_r1_profiles','sandbox.tmr_20261216_r1_raw']                                                                                                            |Can't resolve array data type Array(String)|
gameram_dbt  |Insert    | 15589186167317250669|         1|   2.78|1.97 GiB  |1.97 GiB  |418.50 MiB|['analytics.common_metrics','analytics.int_account_udid_first_seen','analytics.int_audience_contributions__dbt_new_data_82eff0e0_9894_485f_aa77_25683baa84a2','system.one']                                                                                    |Can't resolve array data type Array(String)|
gameram_spark|Select    | 12741951656158643836|        49|    6.3|1.94 GiB  |1.96 GiB  |97.69 GiB |['analytics.user_profile_history','analytics.user_profile_snapshot']                                                                                                                                                                                           |Can't resolve array data type Array(String)|
*/



-- ### Query 7 — Resource-related failures
  SELECT
      user,
      exception_code,
      count() AS failures,
      formatReadableSize(max(memory_usage)) AS max_memory,
      left(any(exception), 200) AS example
  FROM system.query_log
  WHERE event_date >= yesterday()
      AND query_start_time >= now() - INTERVAL 24 HOUR
      AND type IN (
          'ExceptionBeforeStart',
          'ExceptionWhileProcessing'
      )
      AND is_initial_query = 1
  GROUP BY user, exception_code
  ORDER BY failures DESC;
/*
user       |exception_code|failures|max_memory|example                                                                                                                                                                                                 |
-----------+--------------+--------+----------+--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------+
vfedulov   |           394|       2|6.16 MiB  |Code: 394. DB::Exception: Query was cancelled. (QUERY_WAS_CANCELLED) (version 25.9.3.48 (official build))                                                                                               |
ngolovin   |           164|       1|4.08 MiB  |Code: 164. DB::Exception: ngolovin: Cannot execute query in readonly mode. (READONLY) (version 25.9.3.48 (official build))                                                                              |
gameram_dbt|           241|       1|12.48 GiB |Code: 241. DB::Exception: (total) memory limit exceeded: would use 25.44 GiB (attempt to allocate chunk of 4.02 MiB), current RSS: 27.69 GiB, maximum: 27.69 GiB. OvercommitTracker decision: Query was |
vfedulov   |           349|       1|7.68 MiB  |Code: 349. DB::Exception: Cannot convert NULL value to non-Nullable type: while executing 'FUNCTION CAST(not(__table2.c3) :: 3, 'Boolean'_String :: 8) -> CAST(not(__table2.c3), 'Boolean'_String) Bool |
*/
'''


A:

• I’ll trace the largest queries back to their DAGs and record the memory failure. The key question is which queries overlapped when ClickHouse hit its limit.

• Interesting results. We have confirmed **an actual ClickHouse memory exhaustion incident** under the current scheduling configuration.

This changes my assessment of the proposed concurrency increase.

## 1. Observed concurrency

| User | Queries | Peak concurrency | Avg duration | Max memory |
|---|---:|---:|---:|---:|
| `gameram_dbt` | 11,731 | 10 | 2.95 s | 17.16 GiB |
| `gameram_superset` | 10 | 5 | 1.21 s | 733 MiB |
| `gameram_airflow` | 640 | 3 | 1.81 s | 1.13 GiB |
| `gameram_spark` | 346 | 2 | 10.08 s | 5.13 GiB |

The observed dbt peak is **10 simultaneous successful queries**, despite having 30 Airflow pool slots available.

This doesn't establish 10 as the server's capacity. It establishes our observed baseline for queries lasting at least 100 ms.

## 2. Memory-intensive workloads identified

I've traced the largest successful queries back to their DAGs.

| DAG | Model | Peak memory |
|---|---|---:|
| `moderation__daily` | `direct_chat_victims` | **17.16 GiB** |
| `postgres_history` | `postgres_history__tribe__scd2` | **15.32 GiB** |
| `marts__analytics` | `users_push_statistics` | **13.88 GiB** |
| `marts__analytics` | `audience_daily` | **12.87 GiB** |
| `marts__analytics` | `push_dashboard_events` | 8.19 GiB |
| `marts__analytics` | `audience_acquisition_daily` | 5.29 GiB |
| `chats__daily` | `direct_chats_dashboard` | 4.59 GiB |

Two particularly important observations:

- None of the four largest queries appears to be an `events__hourly` model execution.
- Both `moderation__daily` and `marts__analytics` are scheduled at **03:20 UTC**.

The latter deserves special attention when we reach the Gold layer.

## 3. Confirmed memory exhaustion

From exception 241:

| Parameter | Value |
|---|---:|
| Physical RAM | 32 GiB |
| Reported server memory limit | 27.69 GiB |
| RSS at failure | 27.69 GiB |
| Failed query memory | 12.48 GiB |
| Failed query user | `gameram_dbt` |

For perspective, consider these hypothetical simultaneous memory peaks:

| Concurrent models | Combined memory |
|---|---:|
| `direct_chat_victims` + `users_push_statistics` | 31.04 GiB |
| `direct_chat_victims` + `audience_daily` | 30.03 GiB |
| `postgres_history__tribe__scd2` + `users_push_statistics` | 29.20 GiB |

Each combination exceeds the reported server limit, even before accounting for other workloads. We haven't established whether these peaks actually coincided.

## 4. Let's investigate the incident

I'd like to identify precisely which query failed and what was executing alongside it.

### Query 8 — Memory failure and concurrent queries

```sql
WITH (
    SELECT maxOrNull(event_time_microseconds)
    FROM system.query_log
    WHERE event_date >= yesterday()
        AND user = 'gameram_dbt'
        AND exception_code = 241
        AND type = 'ExceptionWhileProcessing'
) AS failure_time
SELECT
    toTimeZone(failure_time, 'UTC') AS failure_utc,
    toTimeZone(query_start_time, 'UTC') AS started_utc,
    toTimeZone(event_time, 'UTC') AS finished_utc,
    user,
    query_kind,
    type,
    exception_code,
    round(query_duration_ms / 1000, 2) AS duration_sec,
    formatReadableSize(memory_usage) AS memory,
    formatReadableSize(read_bytes) AS data_read,
    toString(tables) AS affected_tables
FROM system.query_log
WHERE event_date >= yesterday() - 1
    AND type IN ('QueryFinish', 'ExceptionWhileProcessing')
    AND is_initial_query = 1
    AND query_start_time_microseconds <= failure_time
    AND event_time_microseconds >= failure_time
ORDER BY memory_usage DESC;
```

This reconstructs logged query overlap at the failure timestamp. Individual memory figures represent query peaks and cannot be summed as an exact measurement of simultaneous memory consumption.

## 5. Implications for our scheduling strategy

I'm beginning to think we should distinguish two classes of dbt workloads:

| Workload | Examples | Potential control |
|---|---|---|
| Regular hourly transformations | Event models, lightweight CDC | Shared dbt pool |
| Memory-intensive transformations | Audience, moderation, heavy CDC | Restricted concurrency or additional pool slots per task |

Airflow's `pool_slots` parameter could be particularly useful here. We could assign heavier tasks a greater slot cost while retaining concurrency for lightweight tasks.

### My recommendation for `events__hourly`

Keep the proposed `max_active_tasks=20` under review. We have evidence that some dbt workloads exhaust memory, but we haven't established that event models contribute significantly to that problem.

Let's investigate the failed query first, then isolate the resource consumption of `events__hourly` specifically.

Recorded under **VAL-16**. No additional code changes made.


Q:

› OK, I agree. Query results: '''-- ### Query 8 — Memory failure and concurrent queries
--  This reconstructs logged query overlap at the failure timestamp. Individual memory figures represent query peaks and cannot be summed as an exact measurement of simultaneous memory consumption.

  WITH (
      SELECT maxOrNull(event_time_microseconds)
      FROM system.query_log
      WHERE event_date >= yesterday()
          AND user = 'gameram_dbt'
          AND exception_code = 241
          AND type = 'ExceptionWhileProcessing'
  ) AS failure_time
  SELECT
      toTimeZone(failure_time, 'UTC') AS failure_utc,
      toTimeZone(query_start_time, 'UTC') AS started_utc,
      toTimeZone(event_time, 'UTC') AS finished_utc,
      user,
      query_kind,
      type,
      exception_code,
      round(query_duration_ms / 1000, 2) AS duration_sec,
      formatReadableSize(memory_usage) AS memory,
      formatReadableSize(read_bytes) AS data_read,
      toString(tables) AS affected_tables
  FROM system.query_log
  WHERE event_date >= yesterday() - 1
      AND type IN ('QueryFinish', 'ExceptionWhileProcessing')
      AND is_initial_query = 1
      AND query_start_time_microseconds <= failure_time
      AND event_time_microseconds >= failure_time
  ORDER BY memory_usage DESC;
/*
 failure_utc                  |started_utc        |finished_utc       |user       |query_kind|type                    |exception_code|duration_sec|memory   |data_read|affected_tables                                                                                                                                                                                                                                                |
-----------------------------+-------------------+-------------------+-----------+----------+------------------------+--------------+------------+---------+---------+---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------+
2026-12-16 03:22:26.476994000|2026-12-16 03:21:28|2026-12-16 03:24:12|gameram_dbt|Insert    |QueryFinish             |             0|      165.43|13.88 GiB|8.11 GiB |['_table_function.values','analytics.push_types','analytics.user_profile_history','analytics.user_profile_snapshot','analytics.user_sessions','analytics.users_push_statistics__dbt_new_data_8a27ed40_b97f_4990_9689_47a2e9035b66','cdc.postgres_snapshot__mobi|
2026-12-16 03:22:26.476994000|2026-12-16 03:22:02|2026-12-16 03:22:26|gameram_dbt|Insert    |ExceptionWhileProcessing|           241|       24.08|12.48 GiB|14.82 GiB|['analytics.direct_chat_victims__dbt_new_data_fdaa2c6d_fb19_4d44_8712_9830c7cf0119','analytics.permanent_banned_users','analytics.user_profile_history','events.int_chat_message_events']                                                                      |
*/
'''


A:

• I’ll check how those two models are scheduled and record the overlap in the task notes. Then I’ll separate what this tells us about the daily DAGs from the decision on `events__hourly`.

• We found a concrete scheduling problem.

### 1. ClickHouse memory failure

On December 16, two heavy dbt models overlapped.

| DAG | Model | Start UTC | Finish UTC | Peak memory |
|---|---|---|---|---:|
| `marts__analytics` | `users_push_statistics` | 03:21:28 | 03:24:12 | 13.88 GiB |
| `moderation__daily` | `direct_chat_victims` | 03:22:02 | 03:22:26 ❌ | 12.48 GiB |

Both DAGs are scheduled at **03:20 UTC**, during peak user activity.

Their combined individual memory peaks amount to 26.36 GiB against a reported server limit of 27.69 GiB. Those peaks may have occurred at different times, but the overlap and memory failure are confirmed.

I've recorded this in our task notes. When we reach these DAGs, we should separate their heavy computations and move them into the low-activity period.

### 2. Implications for `events__hourly`

The good news is that neither of these queries belongs to `events__hourly`. The `events.int_chat_message_events` table appears as an input to `direct_chat_victims`.

I'd like to measure our event models specifically before deciding whether 20 concurrent tasks is appropriate.

### Query 9 — Hourly event model resource consumption

```sql
SELECT
    splitByString(
        '__dbt_new_data_',
        arrayFirst(
            t -> startsWith(t, 'events.int_')
                 AND position(t, '__dbt_new_data_') > 0,
            tables
        )
    )[1] AS model,
    count() AS executions,
    round(avg(query_duration_ms) / 1000, 2) AS avg_sec,
    round(max(query_duration_ms) / 1000, 2) AS max_sec,
    formatReadableSize(avg(memory_usage)) AS avg_memory,
    formatReadableSize(max(memory_usage)) AS max_memory,
    formatReadableSize(sum(read_bytes)) AS total_read
FROM system.query_log
WHERE event_date >= yesterday()
    AND query_start_time >= now() - INTERVAL 24 HOUR
    AND user = 'gameram_dbt'
    AND type = 'QueryFinish'
    AND is_initial_query = 1
    AND query_kind = 'Insert'
    AND arrayExists(
        t -> startsWith(t, 'events.int_')
             AND position(t, '__dbt_new_data_') > 0,
        tables
    )
GROUP BY model
ORDER BY max(memory_usage) DESC;
```

This targets dbt's incremental staging inserts while excluding ordinary downstream readers. Ideally, we should see our 27 event models, each with approximately 24 executions.

**My preliminary recommendation remains to keep the proposed `max_active_tasks=20` under review.** We have evidence that two heavy queries can exhaust ClickHouse memory, but we still need to establish how expensive the hourly event queries actually are.


Q:

› Query results: '''--  ### Query 9 — Hourly event model resource consumption
--  This targets dbt's incremental staging inserts while excluding ordinary downstream readers. Ideally, we should see our 27 event models, each with approximately 24 executions.
  SELECT
      splitByString(
          '__dbt_new_data_',
          arrayFirst(
              t -> startsWith(t, 'events.int_')
                   AND position(t, '__dbt_new_data_') > 0,
              tables
          )
      )[1] AS model,
      count() AS executions,
      round(avg(query_duration_ms) / 1000, 2) AS avg_sec,
      round(max(query_duration_ms) / 1000, 2) AS max_sec,
      formatReadableSize(avg(memory_usage)) AS avg_memory,
      formatReadableSize(max(memory_usage)) AS max_memory,
      formatReadableSize(sum(read_bytes)) AS total_read
  FROM system.query_log
  WHERE event_date >= yesterday()
      AND query_start_time >= now() - INTERVAL 24 HOUR
      AND user = 'gameram_dbt'
      AND type = 'QueryFinish'
      AND is_initial_query = 1
      AND query_kind = 'Insert'
      AND arrayExists(
          t -> startsWith(t, 'events.int_')
               AND position(t, '__dbt_new_data_') > 0,
          tables
      )
  GROUP BY model
  ORDER BY max(memory_usage) DESC;
/*
model                                        |executions|avg_sec|max_sec|avg_memory|max_memory|total_read|
---------------------------------------------+----------+-------+-------+----------+----------+----------+
events.int_ui_events                         |        48|   0.55|   2.18|143.92 MiB|181.34 MiB|1.65 GiB  |
events.int_post_seen_queue_events            |        48|   0.22|   1.06|20.01 MiB |32.81 MiB |234.46 MiB|
events.int_push_sent_events                  |        48|   0.17|   0.59|10.72 MiB |24.94 MiB |18.22 MiB |
events.int_chat_message_events               |        48|   0.19|    0.8|12.20 MiB |22.65 MiB |65.16 MiB |
events.int_chat_events                       |        48|   0.15|   0.63|11.13 MiB |20.85 MiB |54.19 MiB |
events.int_lfg_search_events                 |        48|   0.17|   0.61|10.66 MiB |19.30 MiB |37.15 MiB |
events.int_lfg_request_events                |        48|   0.18|   0.63|10.50 MiB |19.09 MiB |4.26 MiB  |
events.int_subscription_events               |        48|   0.15|   0.67|9.89 MiB  |18.34 MiB |8.03 MiB  |
events.int_post_event_queue_events           |        48|   0.16|   0.69|10.38 MiB |18.25 MiB |13.48 MiB |
events.int_team_events                       |        48|   0.12|   0.49|9.24 MiB  |17.72 MiB |623.64 KiB|
events.int_group_chat_message_events         |        48|   0.13|   0.47|9.41 MiB  |17.61 MiB |3.57 MiB  |
events.int_chat_call_events                  |        48|   0.13|   0.48|8.74 MiB  |17.52 MiB |2.53 MiB  |
events.int_tribe_messages                    |        48|   0.13|   0.64|9.20 MiB  |17.51 MiB |5.71 MiB  |
events.int_status_reaction_events            |        48|   0.14|   0.56|9.98 MiB  |17.51 MiB |5.98 MiB  |
events.int_modify_post_events                |        48|   0.14|   0.43|9.85 MiB  |17.43 MiB |1.59 MiB  |
events.int_team_applicant_events             |        48|   0.13|   0.52|9.91 MiB  |17.40 MiB |3.99 MiB  |
events.int_status_events                     |        48|   0.11|   0.34|9.76 MiB  |17.34 MiB |365.77 KiB|
events.int_chat_scoring_response_events      |        48|   0.12|   0.49|8.95 MiB  |17.31 MiB |1.78 MiB  |
events.int_chat_scoring_request_events       |        48|   0.13|   0.54|8.90 MiB  |16.79 MiB |4.10 MiB  |
events.int_game_events                       |        48|   0.14|   0.56|9.71 MiB  |16.70 MiB |7.83 MiB  |
events.int_tribe_chat_scoring_request_events |        48|   0.12|   0.43|7.30 MiB  |16.03 MiB |3.06 MiB  |
events.int_tribe_chat_scoring_response_events|        48|   0.09|   0.25|7.16 MiB  |15.95 MiB |134.94 KiB|
events.int_playerid_events                   |        48|    0.1|   0.36|6.92 MiB  |15.45 MiB |126.11 KiB|
events.int_post_moderation_events            |        48|   0.09|   0.27|7.09 MiB  |15.27 MiB |712.45 KiB|
events.int_moderation_events                 |        48|   0.08|   0.25|5.63 MiB  |13.64 MiB |59.14 KiB |
events.int_plus_subscription_events          |        48|    0.1|   0.31|5.86 MiB  |13.47 MiB |490.82 KiB|
events.int_tribe_message_moderation_events   |        48|   0.05|   0.23|2.52 MiB  |5.96 MiB  |10.82 KiB |
*/
'''


A:

• I’ll check why each model shows 48 inserts and calculate what the measured peaks imply for a 20-task run.

• These results are encouraging. **I recommend keeping `max_active_tasks=20` for `events__hourly`.**

### 1. ClickHouse resource consumption

| Metric | Observed value |
|---|---:|
| Models | 27 |
| Successful INSERT queries | 1,296 |
| Largest query memory | 181.34 MiB |
| Second-largest query memory | 32.81 MiB |
| Longest query | 2.18 s |
| Sum of 20 largest distinct model memory peaks | 548.41 MiB |
| ClickHouse server memory limit | 27.69 GiB |

Even if the 20 most memory-intensive distinct event models reached their observed memory peaks simultaneously, they would consume approximately **1.93% of the server memory limit**.

This estimate covers the measured inserts only, excluding other operations, competing workloads and backfills.

### 2. Why 48 executions instead of 24?

I checked the dbt-clickhouse adapter implementation. Its incremental `delete+insert` strategy involves two INSERT operations referencing the temporary table.

1. Insert new data into the staging table.
2. Delete matching records from the destination.
3. Insert staged data into the destination.

Our query captures both inserts, so 48 executions per model is consistent with 24 hourly runs.

### 3. Recommended configuration

| Parameter | Previous | Proposed |
|---|---:|---:|
| Start minute | 0 | 0 |
| `max_active_tasks` | 12 | **20** |
| `max_active_runs` | 3 | 3 |
| DAG timeout | 120 min | **30 min** |
| Kafka sensor timeout | 20 min | **10 min** |

ClickHouse memory looks sufficiently comfortable for this workload. CPU capacity and shared MWAA worker availability remain potential bottlenecks, particularly during backfills.

I'd proceed with our existing changes, leave the shared pools untouched, and monitor execution times, worker queue delays and ClickHouse resource utilization after rollout.

I've recorded the findings and rollout considerations in our task notes. No further code changes are needed at this point.


Q:

› Make sense, I agree. And we need to get back to CH memory consumption later, for 'silver' and 'gold' layers, yes?


A:

• I’ll add a reminder to the task notes for the Silver and Gold reviews, along with the known memory-heavy models to revisit.

• Absolutely. I've recorded this in our task notes as **OPT-08**.

For Silver and Gold DAGs using ClickHouse, we'll consider:

- Per-model memory consumption.
- Concurrent execution of memory-intensive queries.
- Historical memory-related failures.
- Schedule separation and concurrency limits.

We should also revisit memory consumption earlier, when reviewing the Bronze DAG `postgres_history`, since its `postgres_history__tribe__scd2` model consumed **15.32 GiB** in a single query.

`events__hourly` is ready for your approval and commit.


Q:

› Yes, and postgres_history in bronze, sure.


A:

• Confirmed. We'll include ClickHouse memory analysis in the `postgres_history` review as well.

It's already recorded in **OPT-08**.


Q:

› By the way, we running each dbt model in separate airflow task, spending valuable time. Is there a possibility to run a few dbt models in one task?


A:

• I’ll check how our Airflow operator selects dbt models and how grouping them would affect Kafka waits, retries, and downstream sensors.

• Yes! And I think this is a promising optimization, particularly for `events__hourly`.

Our current [get_dbt_run_task](airflow/dags/extentions/dbt/operators.py) uses `DbtRunLocalOperator` with:

```python
models=[model_name],
```

The operator already supports multiple models in a single dbt invocation. We could execute the equivalent of:

```bash
dbt run --select int_lfg_search_events int_lfg_request_events --threads 1
```

### Potential benefits

- Fewer Airflow tasks and scheduling operations.
- Fewer dbt process startups and project parsing operations.
- Reduced MWAA worker occupancy.
- Explicit control over parallelism within each batch using `--threads`.

### Potential impact on `events__hourly`

Assuming we preserve individual Kafka sensors:

| | Current | Grouped example |
|---|---:|---:|
| Kafka sensors | 27 | 27 |
| dbt tasks | 27 | 6 |
| Empty operators | 2 | 2 |
| Total tasks | 56 | 35 |
| dbt invocations | 27 | 6 |

That's **78% fewer dbt invocations**.

### Trade-offs

- A batch must wait until all its Kafka topics are ready.
- Retrying a failed batch may rerun successful models.
- We lose individual model status in the Airflow UI.
- Existing downstream sensors reference individual model task IDs.
- Multiple dbt threads per task would require reconsidering pool capacity.

### My recommendation

Start with small groups of lightweight models that have similar Kafka availability and no individual downstream dependencies. Keep `--threads 1` initially to isolate the benefit of reducing startup overhead.

Given that most of our event INSERT queries take approximately 100–200 milliseconds, I suspect orchestration and dbt initialization account for a substantial portion of execution time. We should measure that to confirm.

I've recorded this as **OPT-09 — Batch lightweight dbt models in one Airflow task**, alongside our earlier Spark compaction optimization proposal. No code changes yet.


Q:

› Wonderful! We need to note this possible optimisation explicitly, as a result of current task and proposal for the 'optimization' task. Current scope denies such optimisations in current task.


A:

• I’ll mark dbt batching as out of scope for this task and include it in the merge request notes as a proposal for the separate optimization task.

• Recorded explicitly in our task notes:

- **REQ-04** — Internal workload optimizations are outside the current scope.
- **OPT-09** — Batch lightweight dbt models into a single Airflow task, proposed for the separate optimization task.
- **ROL-01** — Include this finding in the current merge request description.

We'll continue collecting optimization opportunities as we review DAGs, leaving implementation for the dedicated task.


Q:

› Super, thanks!


A:

• You're welcome! Ready for `postgres_history` whenever you are.


Q:

› OK, postgres_history info: 216 tasks, '''
Max Run Duration	00:24:05
Mean Run Duration	00:20:05
Min Run Duration	00:15:53
'''


A:

• I’ll record the 216 tasks and run durations, check `postgres_history` dependencies and ClickHouse usage, and apply the agreed `prep` changes while preserving the current schedule and limits.

• The checked-out configuration lists 53 tables, which gives 212 tasks. The UI count of 216 would fit 54 tables. I’ll verify the local count with Airflow and keep both figures in the notes.

• ## `postgres_history` — Bronze

Recorded the statistics and applied `prep` to [postgres_history.py](airflow/dags/batch/imports/postgres_history/postgres_history.py).

### Current configuration

| Parameter | Value |
|---|---:|
| Tasks | 216 |
| Start minute | `:00` |
| Max active runs | 2 |
| Max active tasks | 16 |
| DAG timeout | Unset |
| Kafka sensor timeout | 45 min |
| Catchup | Enabled |
| Min duration | 00:15:53 |
| Mean duration | 00:20:05 |
| Max duration | 00:24:05 |

### Internal structure

54 independent table pipelines, each consisting of four sequential tasks.

```text
Kafka sensor
    ↓
dbt raw history
    ↓
dbt SCD2
    ↓
Schema contract check
```

Both dbt tasks have `depends_on_past=True`.

### Downstream DAGs

| DAG | Layer |
|---|---|
| `dimensions__hourly` | Silver |
| `postgres_dumps` | Silver |
| `entities` | Silver |
| `common_metrics` | Gold |
| `marts__analytics` | Gold |

They depend on individual SCD2 tasks, so downstream processing can begin before the entire DAG finishes.

### Considerations

- This DAG occupies roughly one-third of our hourly processing window.
- Its 45-minute Kafka timeout leaves little time for downstream processing if data arrives late.
- We already observed a **15.32 GiB** ClickHouse query for `postgres_history__tribe__scd2`. I'd investigate its frequency before increasing concurrency.

One minor discrepancy resolved during validation — our feature branch contains 53 tables, while `main` and `develop` include an additional `coin_gift_card_stock` table. I verified that their configuration produces exactly 216 tasks.

**All local checks passed.** Schedule, concurrency and timeouts remain unchanged pending our discussion.


Q:

› OK, it is a vital dag, as it build data sources for silver and gold. So, according to my observations on kafka, more optimal start would be '1' minute, not '0'. And we should tune-up timeouts for dag, kafka, and dbt tasks.


A:

• I’ll trace how a `:01` start affects Kafka, dbt partitions, and downstream sensors, then set the timeouts against the observed run times and the shared hourly deadline.

• The Kafka sensor already rounds its cutoff to the hour, and dbt receives only the date and hour. I’ve updated the five downstream DAGs to target `:01`. I also found a rollout risk in Airflow’s timetable logic, so I’ll simulate the first run after the switch.

• The simulation confirmed that Airflow can schedule the last `:00` partition again at `:01`. Daily sensors also need historical `:00` runs during the transition. I’ll record both issues for rollout. For now, I’m using 35 minutes for the DAG, 10 for Kafka, and 10 per dbt attempt.

• Updated `postgres_history` and all five downstream DAGs.

### New configuration

| Parameter | Previous | New |
|---|---:|---:|
| Start minute | `:00` | **`:01`** |
| DAG timeout | Unset | **35 min** |
| Kafka sensor timeout | 45 min | **10 min** |
| dbt execution timeout | Unset | **10 min** |
| Max active tasks | 16 | 16 |
| Max active runs | 2 | 2 |

I've chosen these initial timeout values because of the DAG's importance. The 35-minute limit provides almost 11 minutes of headroom over the observed maximum and leaves approximately 24 minutes for downstream processing, assuming an on-time start.

### Downstream dependencies

Extracted `DAG_START_MINUTES` into a shared, import-safe [schedule.py](airflow/dags/batch/imports/postgres_history/schedule.py). Updated all 44 tested downstream sensors accordingly.

Verified that Kafka timestamp boundaries and dbt hourly partitions remain unchanged.

### Rollout considerations

Airflow simulation confirmed two important risks:

- The schedule transition can reprocess the last hourly partition.
- Daily downstream sensors spanning the transition may wait for historical `:01` runs that do not exist.

Both are recorded in our rollout notes.

**Validation passed** — DAG parsing, serialization, timeout checks, downstream logical dates, midnight partition boundaries and 10 related unit tests.

I'd leave concurrency unchanged until we investigate `postgres_history` ClickHouse memory consumption in more detail.


Q:

› I think 40 min for dag, 10 min for kafka timeout, 10 min for dbt -- should be OK


A:

• I’ll raise the DAG timeout to 40 minutes, keep both 10-minute limits, and verify the resulting Airflow configuration.

• Updated and verified.

| Timeout | Final value |
|---|---:|
| DAG | **40 min** |
| Kafka sensor | **10 min** |
| dbt task | **10 min** |

All validation checks passed. Task notes updated.


Q:

› Why do we need to extract DAG_START_MINUTES into separate module? Is there top-level dag code rules violations again?


A:

• I’ll check what importing `postgres_history.py` actually triggers and compare it with the side effects we saw in `compactions`.

• Yes, we have a similar issue again, although less severe than with `compactions`.

At the bottom of `postgres_history.py`, we have:

```python
get_postgres_history_dag()
```

Importing `DAG_START_MINUTES` directly from this module would also:

- Read `config_production.yaml`.
- Construct the entire DAG with 212 tasks.
- Register the DAG under the importing module in Airflow.

I verified this experimentally using `entities.py`:

| Import source | DAGs registered | Tasks constructed |
|---|---|---:|
| `schedule.py` | `entities` | 5 |
| `postgres_history.py` | `entities`, `postgres_history` | 217 |

Unlike `compactions`, neither approach triggered S3 calls.

The top-level DAG construction itself is standard Airflow practice. The problem arises when another DAG imports that module.

**I'd keep `schedule.py` separate.** It allows explicit schedule dependencies without unnecessary DAG construction or duplicate registration.


Q:

› Got it, valid point. But I think we should apply 'compactions' naming convention here


A:

• I’ll align the filenames with `compactions`, update the imports, and verify that Airflow discovers `postgres_history` only from its DAG entry point.

• Applied the `compactions` naming convention.

- [postgres_history.py](airflow/dags/batch/imports/postgres_history/postgres_history.py) — shared schedule, safe to import.
- [postgres_history_dag.py](airflow/dags/batch/imports/postgres_history/postgres_history_dag.py) — DAG definition and construction.

Updated all downstream imports and explanatory docstrings.

Verified that only `postgres_history_dag.py` registers the DAG. All previous validation checks passed.


Q:

› Great! All downstream tasks, they wait on 'check_schema_contract' or 'dbt_run__scd2"?


A:

• All downstream sensors wait for **`dbt_run__scd2`**.

```text
wait_kafka
    ↓
dbt_run__raw_history
    ↓
dbt_run__scd2 ──────────→ Downstream DAGs
    ↓
check_schema_contract
```

This applies to all five downstream DAGs and all 44 verified sensors.

Consequently, a failed `check_schema_contract` task can fail the `postgres_history` DAG while downstream processing continues successfully.


Q:

› Cool! Can we increase max active tasks to 20?


A:

• I’ll raise `postgres_history` from 16 to 20 active tasks and verify that the two-run limit, timeouts, and downstream waits stay unchanged.

• Increased `max_active_tasks` from **16 to 20**.

All other parameters remain unchanged. Local validation passed for both configurations and all 44 downstream sensors.

I've also recorded a rollout reminder to monitor ClickHouse memory consumption and MWAA worker queue delays. Production capacity at this concurrency remains unverified.


Q:

› Is that dag have high-memory-consumption queries?


A:

• Yes. Our earlier ClickHouse investigation identified two particularly interesting queries from `postgres_history`.

| Model | Executions | Avg duration | Peak memory |
|---|---:|---:|---:|
| `postgres_history__tribe__scd2` | 1 | 19.16 s | **15.32 GiB** |
| `postgres_history__game__scd2` | 1 | 4.93 s | **3.10 GiB** |

The `tribe` query alone consumed approximately **55% of the ClickHouse server memory limit** of 27.69 GiB.

However, our previous query grouped results by `normalized_query_hash`, which may differ between dbt invocations because of generated temporary table names. We cannot conclude that these are isolated occurrences.

Before approving the concurrency increase to 20, I'd run one more targeted query.

### Query 10 — PostgreSQL history model resource consumption

```sql
SELECT
    splitByString(
        '__dbt_new_data_',
        arrayFirst(
            t -> startsWith(t, 'intermediate.postgres_history__')
                 AND position(t, '__dbt_new_data_') > 0,
            tables
        )
    )[1] AS model,
    count() AS executions,
    round(avg(query_duration_ms) / 1000, 2) AS avg_sec,
    round(max(query_duration_ms) / 1000, 2) AS max_sec,
    formatReadableSize(avg(memory_usage)) AS avg_memory,
    formatReadableSize(max(memory_usage)) AS max_memory,
    formatReadableSize(sum(read_bytes)) AS total_read
FROM system.query_log
WHERE event_date >= yesterday()
    AND query_start_time >= now() - INTERVAL 24 HOUR
    AND user = 'gameram_dbt'
    AND type = 'QueryFinish'
    AND is_initial_query = 1
    AND query_kind = 'Insert'
    AND arrayExists(
        t -> startsWith(t, 'intermediate.postgres_history__')
             AND position(t, '__dbt_new_data_') > 0,
        tables
    )
GROUP BY model
ORDER BY max(memory_usage) DESC
LIMIT 30;
```

This should help us determine whether high memory consumption is a recurring characteristic of the SCD2 models and whether increasing concurrency is reasonable.


Q:

› query result: '''--  ### Query 10 — PostgreSQL history model resource consumption
--  This should help us determine whether high memory consumption is a recurring characteristic of the SCD2 models and whether increasing concurrency is reasonable.

  SELECT
      splitByString(
          '__dbt_new_data_',
          arrayFirst(
              t -> startsWith(t, 'intermediate.postgres_history__')
                   AND position(t, '__dbt_new_data_') > 0,
              tables
          )
      )[1] AS model,
      count() AS executions,
      round(avg(query_duration_ms) / 1000, 2) AS avg_sec,
      round(max(query_duration_ms) / 1000, 2) AS max_sec,
      formatReadableSize(avg(memory_usage)) AS avg_memory,
      formatReadableSize(max(memory_usage)) AS max_memory,
      formatReadableSize(sum(read_bytes)) AS total_read
  FROM system.query_log
  WHERE event_date >= yesterday()
      AND query_start_time >= now() - INTERVAL 24 HOUR
      AND user = 'gameram_dbt'
      AND type = 'QueryFinish'
      AND is_initial_query = 1
      AND query_kind = 'Insert'
      AND arrayExists(
          t -> startsWith(t, 'intermediate.postgres_history__')
               AND position(t, '__dbt_new_data_') > 0,
          tables
      )
  GROUP BY model
  ORDER BY max(memory_usage) DESC
  LIMIT 30;
/*
model                                                           |executions|avg_sec|max_sec|avg_memory|max_memory|total_read|
----------------------------------------------------------------+----------+-------+-------+----------+----------+----------+
intermediate.postgres_history__tribe__scd2                      |        48|   4.22|  19.16|467.71 MiB|15.32 GiB |177.58 GiB|
intermediate.postgres_history__account__scd2                    |        48|  16.62|   53.8|452.77 MiB|1.13 GiB  |550.92 GiB|
intermediate.postgres_history__post__scd2                       |        48|  11.47|  38.47|221.86 MiB|525.78 MiB|509.55 GiB|
intermediate.postgres_history__game__scd2                       |        48|   1.03|   4.72|125.27 MiB|279.08 MiB|38.12 GiB |
intermediate.postgres_history__image_info__scd2                 |        48|   7.61|   23.0|95.73 MiB |207.58 MiB|146.91 GiB|
intermediate.postgres_history__tribe                            |        48|   2.12|   4.89|12.05 MiB |177.93 MiB|28.62 MiB |
intermediate.postgres_history__mobile_device_info__scd2         |        48|   4.47|  25.07|72.78 MiB |159.58 MiB|140.71 GiB|
intermediate.postgres_history__account_subscriptions__scd2      |        48|  11.51|  37.65|63.97 MiB |154.67 MiB|456.79 GiB|
intermediate.postgres_history__comment__scd2                    |        48|   1.92|    7.4|73.13 MiB |148.46 MiB|56.92 GiB |
intermediate.postgres_history__account_games__scd2              |        48|    8.3|  31.46|57.96 MiB |136.13 MiB|355.50 GiB|
intermediate.postgres_history__account_status__scd2             |        48|   2.12|   9.89|61.81 MiB |126.22 MiB|53.63 GiB |
intermediate.postgres_history__device_languages__scd2           |        48|    2.4|  12.31|58.20 MiB |124.13 MiB|66.77 GiB |
intermediate.postgres_history__moderation_chat_message__scd2    |        48|   1.49|    7.7|62.96 MiB |123.73 MiB|28.51 GiB |
intermediate.postgres_history__post_likes__scd2                 |        48|   3.59|  17.92|53.14 MiB |115.16 MiB|130.86 GiB|
intermediate.postgres_history__account_languages__scd2          |        48|   2.33|  15.08|55.34 MiB |115.01 MiB|55.81 GiB |
intermediate.postgres_history__udidacc_games__scd2              |        48|   6.42|  27.09|56.97 MiB |113.42 MiB|185.06 GiB|
intermediate.postgres_history__video_info__scd2                 |        48|   0.68|   3.61|56.43 MiB |112.82 MiB|9.69 GiB  |
intermediate.postgres_history__account_device__scd2             |        48|   2.06|   9.83|54.24 MiB |112.18 MiB|50.31 GiB |
intermediate.postgres_history__account_explore_goals_games__scd2|        48|   2.29|  16.45|56.20 MiB |110.55 MiB|53.72 GiB |
intermediate.postgres_history__play_together_poll__scd2         |        48|   0.32|   1.52|52.28 MiB |108.39 MiB|2.80 GiB  |
intermediate.postgres_history__account_platforms__scd2          |        48|   0.82|   7.33|52.56 MiB |105.08 MiB|14.23 GiB |
intermediate.postgres_history__post_image_info__scd2            |        48|   1.53|  12.04|52.47 MiB |104.69 MiB|23.88 GiB |
intermediate.postgres_history__moderation_chat__scd2            |        48|   0.36|   1.65|53.31 MiB |102.83 MiB|3.80 GiB  |
intermediate.postgres_history__comment_claimed__scd2            |        48|   0.22|   0.92|47.47 MiB |95.07 MiB |406.73 MiB|
intermediate.postgres_history__account_explore_goals__scd2      |        48|   3.69|  16.09|46.68 MiB |93.86 MiB |69.81 GiB |
intermediate.postgres_history__account_claimed__scd2            |        48|    0.3|   1.97|47.20 MiB |92.48 MiB |3.50 GiB  |
intermediate.postgres_history__account_survey__scd2             |        48|   1.36|   5.94|44.94 MiB |91.15 MiB |55.43 GiB |
intermediate.postgres_history__comment_likes__scd2              |        48|   0.67|    3.9|44.39 MiB |90.56 MiB |14.07 GiB |
intermediate.postgres_history__playerid__scd2                   |        48|   0.47|   4.52|45.72 MiB |89.24 MiB |7.96 GiB  |
intermediate.postgres_history__post_claimed__scd2               |        48|    0.4|   3.01|45.17 MiB |88.58 MiB |4.70 GiB  |
*/
'''


A:

• I’ll calculate how much the `tribe` spike affected its average and check what these results tell us about the 20-task limit.

• Interesting results. We have **one exceptional memory consumer**, several computationally expensive models, and a relatively lightweight majority.

### 1. Most resource-intensive models

| Model (SCD2) | Avg memory | Peak memory | Max duration | Daily reads |
|---|---:|---:|---:|---:|
| `tribe` | 467.71 MiB | **15.32 GiB** | 19.16 s | 177.58 GiB |
| `account` | 452.77 MiB | 1.13 GiB | 53.80 s | 550.92 GiB |
| `post` | 221.86 MiB | 525.78 MiB | 38.47 s | 509.55 GiB |
| `game` | 125.27 MiB | 279.08 MiB | 4.72 s | 38.12 GiB |
| `image_info` | 95.73 MiB | 207.58 MiB | 23.00 s | 146.91 GiB |
| `account_subscriptions` | 63.97 MiB | 154.67 MiB | 37.65 s | 456.79 GiB |

### 2. The `tribe` anomaly

We can calculate the average memory consumption excluding its largest query:

- Average across 48 queries — 467.71 MiB.
- Maximum — 15.32 GiB.
- Average across the remaining 47 queries — **143.88 MiB**.

This confirms that the 15.32 GiB consumption was exceptional within this sample. Its cause and recurrence over longer periods remain unknown.

### 3. Is concurrency of 20 reasonable?

The sum of the 20 largest distinct model memory peaks is approximately **19.33 GiB**, including the `tribe` anomaly. The other 19 account for just 4.01 GiB.

This is an illustrative scenario. Other DAGs, background operations, backfills and queries outside our sample can consume additional memory.

I would keep `max_active_tasks=20` as a monitored rollout. The ClickHouse CPU and read workload also deserve attention, given the substantial data volumes processed by SCD2 models.

### 4. Future optimization candidates

I've recorded these findings in our task notes. For the separate optimization task, I would prioritize:

1. Investigating the `tribe` memory anomaly.
2. Reducing the volume of data repeatedly read by SCD2 models, particularly `account`, `post`, `account_subscriptions` and `account_games`.

**My recommendation is to retain the current configuration**, with explicit monitoring of ClickHouse memory failures and DAG execution durations after deployment.


Q:

› OK, I agree.


A:

• Agreed. `postgres_history` configuration is finalized.

- Schedule — `:01` UTC
- Max active tasks — 20
- Max active runs — 2
- DAG timeout — 40 minutes
- Kafka timeout — 10 minutes
- dbt timeout — 10 minutes

Rollout considerations and future optimization proposals are recorded. Ready for your commit.


Q:

› Not yet. What number of attempts (retries) we have here for dbt tasks?


A:

• Both dbt tasks (`dbt_run__raw_history` and `dbt_run__scd2`) inherit `retries=3` from [get_dbt_run_task](airflow/dags/extentions/dbt/operators.py).

That means **4 attempts in total** per task, each with a 10-minute execution timeout.

With retry delays, this can exceed our 40-minute DAG timeout.


Q:

› OK, got it. If some query will fail (e.g. with memory problems) it will be retried. Good enough, isn't it?


A:

• Yes, I think it's good enough.

A transient ClickHouse memory failure can be resolved naturally by retrying after competing queries have finished.

The current configuration provides:
- **3 retries** per dbt task.
- **10-minute timeout** per attempt.
- **40-minute DAG timeout** as an overall safeguard.

Some retries may never execute if the DAG timeout is reached, which is acceptable given our hourly processing window.

I'd keep the current retry configuration and monitor recurring memory failures after rollout.


Q:

› Lets change start time to '0', I check again and I don't see benefits of setting it to '1'.


A:

• I’ll move `postgres_history` back to `:00`, verify that all five downstream DAGs follow it, and remove the rollout warnings specific to the `:01` shift.

• Restored `postgres_history` to **`:00` UTC**.

All 44 downstream sensors automatically follow the shared schedule. Validation passed, and the schedule transition risks have been removed from the rollout notes.

Timeouts, concurrency and retries remain unchanged.


Q:

› One other thing before review: would this dag benefit from batching dbt models execution?


A:

• I’ll check how the raw history and SCD2 models depend on each other and what batching would mean for retries and downstream waits.

• Yes! I think `postgres_history` is an excellent candidate for batching, particularly because each table has two sequential dbt tasks with identical input parameters.

### Proposed optimization

**Current:**
```text
wait_kafka
    ↓
dbt_run__raw_history
    ↓
dbt_run__scd2
    ↓
check_schema_contract
```

**Proposed:**
```text
wait_kafka
    ↓
dbt_run__history_and_scd2
    ↓
check_schema_contract
```

For example:

```bash
dbt run --select postgres_history__account postgres_history__account__scd2
```

I checked the dbt implementation. The SCD2 generation macro uses `ref()` to reference its corresponding raw history model, allowing dbt to determine execution order automatically. The local manifest confirms this dependency for 41 of the 54 model pairs. The remaining 13 require verification after model generation.

### Expected benefits

| Metric | Current | Proposed | Reduction |
|---|---:|---:|---:|
| Kafka sensors | 54 | 54 | — |
| dbt tasks | 108 | 54 | 50% |
| Schema checks | 54 | 54 | — |
| Total tasks | 216 | 162 | 25% |
| Daily dbt invocations | 2,592 | 1,296 | 50% |

That's **1,296 fewer dbt startups per day**, excluding retries.

### Trade-offs

- A failed SCD2 model would cause raw history to be reprocessed on retry.
- The combined execution timeout needs reconsideration.
- `depends_on_past` would apply to the entire pair, potentially reducing backfill parallelism.
- We should preserve the existing `dbt_run__scd2` task ID for downstream compatibility.

I'd prioritize this optimization because the models already share a Kafka dependency, execution order and hourly partition parameters. Actual execution-time savings would need benchmarking.

I've recorded this explicitly as **OPT-10 — One dbt invocation per PostgreSQL history table**, for our separate optimization task. No code changes.


Q:

› Good catch, thanks! And after that we could batch some more, probably, combining different 'tables' into one dbt run?


A:

• I’ll check how batching across tables would affect Kafka readiness, retries, and downstream sensors, and record it as a follow-up to OPT-10.

• Exactly! We could approach this optimization in two stages.

### Stage 1 — Batch models per table (OPT-10)

One dbt invocation executes both raw history and SCD2 models for a single table.

### Stage 2 — Batch multiple tables (OPT-11)

One dbt invocation executes both models for several tables, for example:

```bash
dbt run --select \
    postgres_history__account_status \
    postgres_history__account_status__scd2 \
    postgres_history__account_types \
    postgres_history__account_types__scd2 \
    --threads 1
```

### Potential reduction

Assuming 54 tables and retaining individual Kafka sensors and schema checks:

| Configuration | dbt invocations | Total tasks |
|---|---:|---:|
| Current | 108 | 216 |
| One table per batch | 54 | 162 |
| Two tables per batch | 27 | 135 |
| Three tables per batch | 18 | 126 |
| Six tables per batch | 9 | 117 |

### How I would group tables

- Similar Kafka replication delays.
- Similar execution durations.
- Low memory consumption.
- Similar downstream dependencies.
- Low failure rates.

I'd initially keep heavyweight models such as `tribe`, `account` and `post` separate, along with tables critical to hourly downstream processing.

The main disadvantage is that one delayed Kafka topic or failed model could affect the entire batch. Existing downstream sensors waiting for individual SCD2 tasks would also require consideration.

**Recorded as OPT-11 — Multi-table dbt batching**, to be evaluated after OPT-10 in our separate optimization task. No implementation in the current scope.


Q:

› Great! We will use those optimisation proposals when we will be working on optimisation task, not now.


A:

• Agreed. OPT-09, OPT-10 and OPT-11 are recorded for the future optimization task.

We'll keep the current scope focused on scheduling, concurrency, timeouts and `prep` refactoring. No dbt batching changes will be introduced.


Q:

› Good. Changes approved and commited.


A:

• I’ll verify the commit, update the task notes, and check which Bronze DAG comes next.

• Confirmed commit `9d770e77`. Working tree is clean, and task notes are updated.

**Bronze progress — 3 of 7 completed.**

Next up: `clickhouse__kafka_staging`, currently scheduled at **03:00 UTC**.


Q:

› OK, this will have to wait until tomorrow. Before I go: basically, for this three bronze dags the main limit is max number of concurrent tasks in airflow? If we update MWAA to, say, 20 workers, we could expect that dags finish earlier?


A:

• I’ll check the MWAA scaling limits and compare them with the three DAGs’ concurrency settings so we can separate potential speedups from what the measurements already show.

• Yes, I suspect **MWAA worker capacity is one of our main bottlenecks**, especially during the first 20 minutes of every hour. Increasing the maximum worker count to 20 could improve execution times considerably, although we need measurements to confirm that.

### 1. Current demand

| DAG | Tasks | Max active tasks | Mean duration |
|---|---:|---:|---:|
| `compactions` | 185 | 20 | 09:21 |
| `events__hourly` | 56 | 20 | 12:34 |
| `postgres_history` | 216 | 20 | 20:05 |
| **Total** | **457** | **60** | |

All three DAGs start within the first minute of every hour.

### 2. Current MWAA capacity

With `celery.worker_autoscale = 3,2`:

| Parameter | Current | Proposed |
|---|---:|---:|
| Maximum workers | 10 | 20 |
| Maximum tasks per worker | 3 | 3 |
| **Maximum worker capacity** | **30** | **60** |
| Combined Bronze concurrency limits | 60 | 60 |

Currently, these three DAGs alone could theoretically demand twice our maximum worker capacity. Meanwhile, other DAGs also need workers.

### 3. Would every DAG benefit equally?

| DAG | Expected benefit | Other potential bottlenecks |
|---|---|---|
| `compactions` | Moderate | Kafka replication, EMR capacity |
| `events__hourly` | Potentially high | Kafka replication, dbt initialization |
| `postgres_history` | Potentially high | ClickHouse CPU, memory and disk throughput |

Our Airflow pools would still impose their individual 30-slot limits.

### 4. One important consideration

MWAA scales workers dynamically based on running and queued tasks. Increasing the maximum worker count doesn't guarantee immediate availability of those workers. [AWS MWAA autoscaling documentation](https://docs.aws.amazon.com/mwaa/latest/userguide/mwaa-autoscaling.html)

Since we have a predictable hourly workload, increasing the **minimum** worker count might also improve execution times by reducing scaling delays.

### 5. My recommendation

Before changing infrastructure, let's investigate these CloudWatch metrics over a representative 24-hour period:

- `RunningTasks`
- `QueuedTasks`
- Actual worker count
- Worker CPU and memory utilization
- Scheduler CPU utilization

If we consistently see 30 running tasks alongside a substantial queue, we'll have strong evidence supporting the increase.

**I would consider 20 maximum workers a reasonable candidate for an experiment.** However, I'd first establish our baseline after deploying the current scheduling changes, so we can independently measure the benefit of each improvement.

This is worth investigating as a separate infrastructure optimization.


Q:

› Agree, make a note about separate infra optimization, please


A:

• I’ll add a separate MWAA optimization proposal to the task notes, including what to measure before testing a higher worker limit.

• Recorded as **OPT-12 — Separate infrastructure optimization for MWAA worker capacity**.

The proposal includes:

- Collecting a 24-hour baseline after schedule changes are deployed.
- Identifying worker capacity and autoscaling bottlenecks.
- Evaluating an increase from 10 to 20 maximum workers.
- Evaluating minimum worker count separately.
- Measuring performance improvements, resource utilization and costs.

Explicitly outside the current task's scope.


Q:

› Perfect!


A:

• I’ll use the export-session-dialog skill to export today’s conversation and verify the saved file.

## 2026-12-17 airflow schedule

Q:

› Hi, where were we?


A:

• I’ll check the branch and task notes to confirm where we left off and what’s next.

• Hi! Welcome back.

We're working on **MLDE-183 — Airflow schedule balancing**.

### Current progress

| Layer | Completed | Total |
|---|---:|---:|
| Infrastructure | 6 | 6 |
| Bronze | 3 | 7 |
| Silver | 0 | 5 |
| Gold | 0 | 17 |

Yesterday we finished `postgres_history`. All changes are committed, and the working tree is clean.

### Completed Bronze DAGs

| DAG | Start | Max tasks | DAG timeout |
|---|---|---:|---:|
| `compactions` | :01 | 20 | 30 min |
| `events__hourly` | :00 | 20 | 30 min |
| `postgres_history` | :00 | 20 | 40 min |

We also recorded separate optimization proposals for dbt batching and MWAA worker capacity.

### Remaining Bronze DAGs

1. **`clickhouse__kafka_staging`** — 03:00 UTC
2. `entities__dbt_daily` — 03:00 UTC
3. `adjoe_reports__daily` — 06:00 UTC
4. `users_moderation_candidates` — every 7 minutes

We're ready to continue with **`clickhouse__kafka_staging`**. As usual, I'll need its task count and run duration statistics.


Q:

› Yes, exactly. Before we start with clickhouse__kafka_staging, I was thinking that the first three bronze dags all wait on kafka topics, right? In that case, wouldn't it be more effective if we use 'dataset' conception for kafka topics? I'm not really familiar with this concept, but I think it worth considering?


A:

• I’ll check what each DAG actually waits for and how Airflow Datasets would handle our hourly partitions, late topics, and backfills.

• Yes! I think this is definitely worth considering, particularly because I found some duplication between our Bronze DAGs.

## 1. What are Airflow Datasets?

A Dataset is a logical representation of a data resource. It allows Airflow to schedule DAGs based on data availability.

Traditionally, we have:

```text
Scheduled DAG
    ↓
Wait for data
    ↓
Process data
```

With Datasets, we could have:

```text
Data producer
    ↓
Dataset updated
    ↓
Consumer DAG triggered
    ↓
Process data
```

Multiple DAGs can subscribe to the same Dataset.

A simplified example:

```python
chat_messages = Dataset("kafka://chat-message-event")
```

A producer task declares:

```python
outlets=[chat_messages]
```

And a consumer DAG declares:

```python
@dag(
    schedule=[chat_messages],
    ...
)
```

When the producer task succeeds, Airflow records a Dataset update and schedules the consumer.

This functionality is available in our Airflow 2.10.3. [Airflow Datasets documentation](https://airflow.apache.org/docs/apache-airflow/2.10.3/authoring-and-scheduling/datasets.html)

## 2. Our current situation

I checked all three DAGs and their configurations.

| DAG | Kafka sensors | Consumer group |
|---|---:|---|
| `compactions` | 37 | `connect-kafkaToS3` |
| `events__hourly` | 27 | `connect-kafkaToS3` |
| `postgres_history` | 54 | `connect-CDCS3SinkConnectorProduction` |
| **Total** | **118** | |

Interestingly, **20 Kafka topics are shared between `compactions` and `events__hourly`**, according to our repository configuration. They even use the same Kafka brokers and consumer group.

For example, currently:

```text
Kafka: chat-message-event
    │
    ├── KafkaSensor → compactions → Spark
    │
    └── KafkaSensor → events__hourly → dbt
```

We independently check the same readiness condition twice.

Conceptually, we could instead have:

```text
Kafka: chat-message-event
    │
    └── Shared readiness check
            │
            ▼
       Dataset updated
            │
            ├── compactions → Spark
            │
            └── events__hourly → dbt
```

## 3. There are several complications

### Dataset readiness

Our custom `KafkaTimestampSensor` does something quite sophisticated. It checks whether the Kafka Connect consumer group has committed offsets through the required hourly boundary for every partition.

Airflow Datasets cannot perform this check themselves. We would still need a producer responsible for determining readiness.

Ideally, our Dataset would represent **an exported hourly partition in S3**, because that is what our processing jobs actually consume.

### Hourly partitioning

Our existing convention requires processing a specific partition:

```text
dt=2026-12-17/hour=10
```

Dataset scheduling does not automatically guarantee one DAG run per hourly partition. Multiple updates can be consolidated into a single run.

We would need explicit handling of:

- Partition identification.
- Late data.
- Empty partitions.
- Missed hours.
- Backfills.
- Duplicate notifications.

### DAG-level scheduling

Datasets trigger entire DAGs. Our current sensors release individual processing branches independently.

For example, if 26 of 27 event topics are ready, we can already process those 26. A DAG requiring updates from all 27 Datasets would have to wait for the slowest topic.

We could lose valuable parallelism.

### Worker utilization

Our Kafka sensors already use:

```python
mode="reschedule"
poke_interval=120
```

They release worker slots between checks. Consequently, the potential savings would primarily come from reducing repeated checks, scheduling overhead and readiness detection latency. [Airflow sensor documentation](https://airflow.apache.org/docs/apache-airflow/2.10.3/core-concepts/sensors.html)

## 4. Potential optimization approaches

| Approach | Potential benefit | Complexity |
|---|---|---|
| Shared Kafka readiness checks | Eliminate duplicate checks | Medium |
| Deferrable Kafka sensors | Reduce worker and scheduling overhead | Medium |
| Airflow Datasets | Event-driven orchestration | High |
| Producer-generated hourly completion markers | Avoid repeated Kafka offset queries | High |
| External readiness service publishing Dataset events | Centralized, reusable readiness detection | High |

## 5. My recommendation

I would investigate this as a separate architectural optimization. The most promising starting point is **sharing hourly data readiness information across DAGs** while preserving independent processing of each topic.

Airflow Datasets could be part of that solution, although I would avoid replacing our existing hourly scheduling with Dataset scheduling until we have addressed the partitioning and backfill requirements.

I've recorded this as **OPT-13 — Evaluate shared Kafka sink readiness for hourly Bronze DAGs**.

No implementation changes in our current task.


Q:

› Interesting, sure worth considering, but later in dedicated task, not now. You documented potential optimization approaches, with motivation and possible problems?


A:

• OPT-13 has the motivation and main risks, but it doesn’t list all five approaches. I’ll expand it with the trade-offs and what to measure in the dedicated task.

• Yes. I've expanded **OPT-13** in our [task notes](.local/MLDE-183-airflow-schedule.md) to include:

- **Motivation** — 118 hourly Kafka sensors, including 20 potentially duplicated readiness checks.
- **Five optimization approaches** — expected benefits, implementation considerations and potential problems for each.
- **Correctness requirements** — hourly partitioning, independent topic processing, late data, retries and backfills.
- **Evaluation plan** — baseline measurements, pilot implementation and validation scenarios.
- **References** — Airflow documentation and our existing Kafka sensor implementation.

Explicitly deferred to a dedicated optimization task. No code changes.


Q:

› Great, thanks!


A:

• You're welcome! Ready to continue with `clickhouse__kafka_staging` whenever you are.


Q:

› DAG clickhouse__kafka_staging details: 2 tasks, '''
Max Run Duration	00:05:54
Mean Run Duration	00:03:19
Min Run Duration	00:01:37
'''


A:

• I’ll record the run times, check what the two models process and who depends on them, then apply `prep` while keeping the current schedule and limits.

• Both models read S3 output from `compactions`, but the DAG has no sensor checking that those files are ready. I’ll document that dependency and keep the Bronze tag under our explicit-wait rule. I’ll also preserve your local change that builds both tasks from a model list.

• ## `clickhouse__kafka_staging` — Bronze

Statistics recorded and `prep` applied, preserving your model-list refactoring.

### Current configuration

| Parameter | Value |
|---|---:|
| Tasks | 2 |
| Schedule | 03:00 UTC daily |
| Max active tasks | 6 |
| Max active runs | 3 |
| DAG timeout | Unset |
| dbt retries | 3 |
| Min duration | 00:01:37 |
| Mean duration | 00:03:19 |
| Max duration | 00:05:54 |

### Dependencies

Both tasks are independent dbt models:

- `stg_s3_kafka__post_seen_queue`
- `events__moderation_events`

**Interesting finding:** both models consume S3 Parquet files produced by `compactions`, although there are no explicit Airflow dependencies.

Technically, this is an implicit Silver-layer dependency. I've retained the Bronze classification according to our existing convention.

No explicit downstream DAG dependencies were found.

### My recommendations

- Move execution into our **05:00–10:00 UTC** low-activity window.
- Set DAG timeout to **15 minutes**.
- Set dbt execution timeout to **10 minutes**.
- Preserve existing concurrency settings for backfills.

All local validation checks passed. Schedule and timeouts remain unchanged pending your decision.


Q:

› I agree with your recommendations, but first we need to dig a little deeper: we need evidence that both dbt models read 'compactions' output, and we need to find consumers for both dbt models.


A:

• I’ll trace each model from the `compactions` output path through the dbt macros to its ClickHouse table, then search for consumers by model name and physical table name. I’ll leave the schedule and timeouts unchanged during the investigation.

• I traced both inputs to the same S3 prefixes that `compactions` writes. Across seven repositories, the only direct name matches were the Airflow producer and dbt documentation. I’ll check the dbt dependency graph next and prepare a read-only ClickHouse query for consumers outside Git, such as dashboards.

• I've investigated both models across the Airflow, ETL and DWH repositories. We have convincing evidence of their upstream dependencies and an interesting finding regarding consumers.

## 1. Evidence of dependency on `compactions`

### Producer side

The [compaction_dag.py](airflow/dags/batch/imports/compaction_dag.py#L123) DAG executes the Spark job [S3ToParquet.scala](etl/src/main/scala/com/gameram/batch/extract/S3ToParquet.scala#L35), which writes hourly partitioned Parquet files.

The [s3ToParquet.yaml](configs/etl/batch/s3ToParquet.yaml) configuration explicitly defines both destinations:

| Topic | Output path |
|---|---|
| `post-seen-queue` | `s3://gameram-data/parquet/post-seen-queue/` |
| `moderation-events` | `s3://gameram-data/parquet/moderation-events/` |

### Consumer side — `stg_s3_kafka__post_seen_queue`

In the `gameram-dwh/gameram_dbt` repository:

`models/staging/s3/kafka/stg_s3_kafka__post_seen_queue.sql`, line 28:

```sql
from {{ kafka_compaction__post_seen_queue(var('date')) }}
```

The corresponding macro calls:

```sql
{{ get_kafka_compaction_path('post-seen-queue', date, hour) }}
```

Which resolves to:

```text
s3://gameram-data/parquet/post-seen-queue/dt=YYYY-MM-DD/hour=*/*.parquet
```

**Dependency confirmed.**

Interestingly, the model's own SQL comment identifies it as a legacy ingestion model intended for replacement.

### Consumer side — `events__moderation_events`

`models/marts/analytics/moderation/events__moderation_events.sql`, lines 29–31:

```sql
from {{ ref('s3_kafka_compaction__moderation_events') }}

where dt = query_date
```

The referenced reader model calls:

```sql
from {{ kafka_compaction__moderation_events() }}
```

Its macro resolves to:

```text
s3://gameram-data/parquet/moderation-events/dt=*/hour=*/*.parquet
```

The consuming model filters by the requested date.

**Dependency confirmed.**

### Complete lineage

```text
compactions
    │
    ├── post-seen-queue → S3 Parquet
    │                         ↓
    │              stg_s3_kafka__post_seen_queue
    │
    └── moderation-events → S3 Parquet
                              ↓
                s3_kafka_compaction__moderation_events
                              ↓
                    events__moderation_events
```

Consequently, I would reconsider our classification. From the data-flow perspective, **`clickhouse__kafka_staging` belongs to Silver**, despite having no explicit Airflow sensors.

## 2. Downstream consumers

I regenerated the CDC models in a temporary project copy and performed a fresh `dbt parse`, producing a manifest containing 836 nodes.

| Physical ClickHouse table | dbt downstream models | Airflow downstream waits |
|---|---:|---:|
| `s3_kafka.stg_s3_kafka__post_seen_queue` | 0 | 0 |
| `analytics.events__moderation_events` | 0 | 0 |

I also searched all seven available Git repositories, including `analytics`, `back`, `data`, `gameram-dwh` and `gameram-data-deployments`.

**No direct consumers found in repository source code.** The only additional matches were documentation references.

However, we still need to investigate:

- Superset dashboards and datasets.
- Analysts' queries.
- External applications.
- ClickHouse views and materialized views.

## 3. Production ClickHouse investigation

Let's check actual usage over the last 30 days, subject to query log retention.

### Query 11 — Actual table consumers

```sql
SELECT
    table_name,
    user,
    client_name,
    query_kind,
    count() AS executions,
    min(event_time) AS first_seen,
    max(event_time) AS last_seen,
    formatReadableSize(sum(read_bytes)) AS total_read
FROM system.query_log
ARRAY JOIN tables AS table_name
WHERE event_date >= today() - 30
    AND type = 'QueryFinish'
    AND is_initial_query = 1
    AND table_name IN (
        's3_kafka.stg_s3_kafka__post_seen_queue',
        'analytics.events__moderation_events'
    )
GROUP BY
    table_name,
    user,
    client_name,
    query_kind
ORDER BY
    table_name,
    executions DESC;
```

This includes the producer's own queries, which we'll distinguish from consumers. [ClickHouse query log documentation](https://clickhouse.com/docs/operations/system-tables/query_log)

### Query 12 — Dependent ClickHouse views

```sql
SELECT
    database,
    name,
    engine,
    as_select
FROM system.tables
WHERE engine IN (
    'View',
    'MaterializedView',
    'LiveView',
    'WindowView'
)
AND (
    positionCaseInsensitive(
        as_select,
        'stg_s3_kafka__post_seen_queue'
    ) > 0
    OR positionCaseInsensitive(
        as_select,
        'events__moderation_events'
    ) > 0
)
ORDER BY database, name;
```

[ClickHouse system.tables documentation](https://clickhouse.com/docs/operations/system-tables/tables)

## 4. Preliminary conclusion

We may have encountered a DAG whose outputs are no longer actively consumed. The legacy comment in the first model makes this possibility particularly interesting.

Let's establish actual consumption before deciding on scheduling, classification or additional dependencies.

I've recorded the investigation in **VAL-24**. No further code changes.


Q:

› Yes, interesting. I think possible consumers are using Superset. Query results: '''
--  ### Query 10 — PostgreSQL history model resource consumption
--  This should help us determine whether high memory consumption is a recurring characteristic of the SCD2 models and whether increasing concurrency is reasonable.

  SELECT
      splitByString(
          '__dbt_new_data_',
          arrayFirst(
              t -> startsWith(t, 'intermediate.postgres_history__')
                   AND position(t, '__dbt_new_data_') > 0,
              tables
          )
      )[1] AS model,
      count() AS executions,
      round(avg(query_duration_ms) / 1000, 2) AS avg_sec,
      round(max(query_duration_ms) / 1000, 2) AS max_sec,
      formatReadableSize(avg(memory_usage)) AS avg_memory,
      formatReadableSize(max(memory_usage)) AS max_memory,
      formatReadableSize(sum(read_bytes)) AS total_read
  FROM system.query_log
  WHERE event_date >= yesterday()
      AND query_start_time >= now() - INTERVAL 24 HOUR
      AND user = 'gameram_dbt'
      AND type = 'QueryFinish'
      AND is_initial_query = 1
      AND query_kind = 'Insert'
      AND arrayExists(
          t -> startsWith(t, 'intermediate.postgres_history__')
               AND position(t, '__dbt_new_data_') > 0,
          tables
      )
  GROUP BY model
  ORDER BY max(memory_usage) DESC
  LIMIT 30;
/*
model                                                           |executions|avg_sec|max_sec|avg_memory|max_memory|total_read|
----------------------------------------------------------------+----------+-------+-------+----------+----------+----------+
intermediate.postgres_history__tribe__scd2                      |        48|   4.22|  19.16|467.71 MiB|15.32 GiB |177.58 GiB|
intermediate.postgres_history__account__scd2                    |        48|  16.62|   53.8|452.77 MiB|1.13 GiB  |550.92 GiB|
intermediate.postgres_history__post__scd2                       |        48|  11.47|  38.47|221.86 MiB|525.78 MiB|509.55 GiB|
intermediate.postgres_history__game__scd2                       |        48|   1.03|   4.72|125.27 MiB|279.08 MiB|38.12 GiB |
intermediate.postgres_history__image_info__scd2                 |        48|   7.61|   23.0|95.73 MiB |207.58 MiB|146.91 GiB|
intermediate.postgres_history__tribe                            |        48|   2.12|   4.89|12.05 MiB |177.93 MiB|28.62 MiB |
intermediate.postgres_history__mobile_device_info__scd2         |        48|   4.47|  25.07|72.78 MiB |159.58 MiB|140.71 GiB|
intermediate.postgres_history__account_subscriptions__scd2      |        48|  11.51|  37.65|63.97 MiB |154.67 MiB|456.79 GiB|
intermediate.postgres_history__comment__scd2                    |        48|   1.92|    7.4|73.13 MiB |148.46 MiB|56.92 GiB |
intermediate.postgres_history__account_games__scd2              |        48|    8.3|  31.46|57.96 MiB |136.13 MiB|355.50 GiB|
intermediate.postgres_history__account_status__scd2             |        48|   2.12|   9.89|61.81 MiB |126.22 MiB|53.63 GiB |
intermediate.postgres_history__device_languages__scd2           |        48|    2.4|  12.31|58.20 MiB |124.13 MiB|66.77 GiB |
intermediate.postgres_history__moderation_chat_message__scd2    |        48|   1.49|    7.7|62.96 MiB |123.73 MiB|28.51 GiB |
intermediate.postgres_history__post_likes__scd2                 |        48|   3.59|  17.92|53.14 MiB |115.16 MiB|130.86 GiB|
intermediate.postgres_history__account_languages__scd2          |        48|   2.33|  15.08|55.34 MiB |115.01 MiB|55.81 GiB |
intermediate.postgres_history__udidacc_games__scd2              |        48|   6.42|  27.09|56.97 MiB |113.42 MiB|185.06 GiB|
intermediate.postgres_history__video_info__scd2                 |        48|   0.68|   3.61|56.43 MiB |112.82 MiB|9.69 GiB  |
intermediate.postgres_history__account_device__scd2             |        48|   2.06|   9.83|54.24 MiB |112.18 MiB|50.31 GiB |
intermediate.postgres_history__account_explore_goals_games__scd2|        48|   2.29|  16.45|56.20 MiB |110.55 MiB|53.72 GiB |
intermediate.postgres_history__play_together_poll__scd2         |        48|   0.32|   1.52|52.28 MiB |108.39 MiB|2.80 GiB  |
intermediate.postgres_history__account_platforms__scd2          |        48|   0.82|   7.33|52.56 MiB |105.08 MiB|14.23 GiB |
intermediate.postgres_history__post_image_info__scd2            |        48|   1.53|  12.04|52.47 MiB |104.69 MiB|23.88 GiB |
intermediate.postgres_history__moderation_chat__scd2            |        48|   0.36|   1.65|53.31 MiB |102.83 MiB|3.80 GiB  |
intermediate.postgres_history__comment_claimed__scd2            |        48|   0.22|   0.92|47.47 MiB |95.07 MiB |406.73 MiB|
intermediate.postgres_history__account_explore_goals__scd2      |        48|   3.69|  16.09|46.68 MiB |93.86 MiB |69.81 GiB |
intermediate.postgres_history__account_claimed__scd2            |        48|    0.3|   1.97|47.20 MiB |92.48 MiB |3.50 GiB  |
intermediate.postgres_history__account_survey__scd2             |        48|   1.36|   5.94|44.94 MiB |91.15 MiB |55.43 GiB |
intermediate.postgres_history__comment_likes__scd2              |        48|   0.67|    3.9|44.39 MiB |90.56 MiB |14.07 GiB |
intermediate.postgres_history__playerid__scd2                   |        48|   0.47|   4.52|45.72 MiB |89.24 MiB |7.96 GiB  |
intermediate.postgres_history__post_claimed__scd2               |        48|    0.4|   3.01|45.17 MiB |88.58 MiB |4.70 GiB  |
*/





--### Query 11 — Actual table consumers
--  This includes the producer's own queries, which we'll distinguish from consumers.
  SELECT
      table_name,
      user,
      client_name,
      query_kind,
      count() AS executions,
      min(event_time) AS first_seen,
      max(event_time) AS last_seen,
      formatReadableSize(sum(read_bytes)) AS total_read
  FROM system.query_log
  ARRAY JOIN tables AS table_name
  WHERE event_date >= today() - 30
      AND type = 'QueryFinish'
      AND is_initial_query = 1
      AND table_name IN (
          's3_kafka.stg_s3_kafka__post_seen_queue',
          'analytics.events__moderation_events'
      )
  GROUP BY
      table_name,
      user,
      client_name,
      query_kind
  ORDER BY
      table_name,
      executions DESC;
/*
table_name                            |user       |client_name                                                                 |query_kind|executions|first_seen         |last_seen          |total_read|
--------------------------------------+-----------+----------------------------------------------------------------------------+----------+----------+-------------------+-------------------+----------+
analytics.events__moderation_events   |gameram_dbt|ClickHouse dbt-adapters/1.16.7 dbt-clickhouse/1.9.6 clickhouse-driver/0.2.11|Insert    |        31|2026-11-17 03:02:29|2026-12-17 03:01:23|1.10 MiB  |
analytics.events__moderation_events   |gameram_dbt|ClickHouse dbt-adapters/1.16.7 dbt-clickhouse/1.9.6 clickhouse-driver/0.2.11|Delete    |        31|2026-11-17 03:02:29|2026-12-17 03:01:23|0.00 B    |
s3_kafka.stg_s3_kafka__post_seen_queue|gameram_dbt|ClickHouse dbt-adapters/1.16.7 dbt-clickhouse/1.9.6 clickhouse-driver/0.2.11|Delete    |        31|2026-11-17 03:01:39|2026-12-17 03:02:52|0.00 B    |
s3_kafka.stg_s3_kafka__post_seen_queue|gameram_dbt|ClickHouse dbt-adapters/1.16.7 dbt-clickhouse/1.9.6 clickhouse-driver/0.2.11|Insert    |        31|2026-11-17 03:01:39|2026-12-17 03:02:53|1.68 GiB  |
*/



--  ### Query 12 — Dependent ClickHouse views
  SELECT
      database,
      name,
      engine,
      as_select
  FROM system.tables
  WHERE engine IN (
      'View',
      'MaterializedView',
      'LiveView',
      'WindowView'
  )
  AND (
      positionCaseInsensitive(
          as_select,
          'stg_s3_kafka__post_seen_queue'
      ) > 0
      OR positionCaseInsensitive(
          as_select,
          'events__moderation_events'
      ) > 0
  )
  ORDER BY database, name;
 /*
database|name|engine|as_select|
--------+----+------+---------+
*/
'''


A:

• I’ll record the ClickHouse results and check whether the workspace has Superset dashboard or dataset definitions that could reveal consumers outside the query log.

• Very interesting! We now have strong evidence that both models may be unused.

### 1. Consumer investigation results

| Consumer | `stg_s3_kafka__post_seen_queue` | `events__moderation_events` |
|---|---:|---:|
| Airflow downstream DAGs | 0 | 0 |
| dbt downstream models | 0 | 0 |
| ClickHouse dependent views | 0 | 0 |
| SELECT queries over 31 days | 0 | 0 |
| Superset queries observed | 0 | 0 |
| dbt INSERT queries | 31 | 31 |
| dbt DELETE queries | 31 | 31 |

The only observed activity is consistent with the models refreshing themselves every day.

### 2. What about Superset?

We haven't ruled it out completely. There could be:

- Registered datasets that nobody has queried recently.
- Infrequently accessed dashboards.
- Cached dashboard results.
- Virtual datasets referencing these tables.

We should check the Superset metadata database to establish whether such dependencies exist.

### 3. Potential replacement models

Interestingly, both topics already have corresponding models in our `events__hourly` DAG.

| Daily model | Potential hourly replacement |
|---|---|
| `s3_kafka.stg_s3_kafka__post_seen_queue` | `events.int_post_seen_queue_events` |
| `analytics.events__moderation_events` | `events.int_moderation_events` |

We would need to verify their semantic and schema compatibility before considering replacement.

### 4. My recommendation

I would consider `clickhouse__kafka_staging` a **candidate for decommissioning**, subject to Superset dependency verification and confirmation from the analytics team.

For our current task, I suggest:

- Keep the DAG active.
- Apply the agreed scheduling and timeout improvements.
- Record potential decommissioning as a separate optimization proposal.
- Avoid introducing additional dependencies until we establish whether these models are still needed.

I've recorded the investigation results in **VAL-25**.

Do you have access to the Superset metadata database? We could investigate registered datasets, charts and dashboards directly.


Q:

› I agree. But we wont go deeper now, not the current scope. Lets document the proposal for future improvement, with found evidence. And implement agreed scheduling improvements


A:

• I’ll document the evidence for a future decommissioning review and apply the agreed timeouts. I’ll check the existing schedule for a low-activity slot and verify that the move preserves the daily partition.

• Implemented the changes in [clickhouse__kafka_staging.py](airflow/dags/dwh/clickhouse__kafka_staging.py).

| Parameter | Previous | New |
|---|---:|---:|
| Schedule (UTC) | 03:00 | **06:42** |
| DAG timeout | Unset | **15 min** |
| dbt execution timeout | Unset | **10 min** |
| Max active tasks | 6 | 6 |
| Max active runs | 3 | 3 |

I selected 06:42 to avoid early-hour workload congestion and the ClickHouse backup window.

### Future optimization

Recorded **OPT-14 — Review whether `clickhouse__kafka_staging` can be retired**, including all collected evidence, potential replacement models and remaining Superset dependency checks.

### Validation

All local checks passed. The schedule transition may reprocess the last logical date once, which I've documented in the rollout notes.

The DAG remains active. Ready for review.


Q:

› Great, thanks! Lets move it to 6:50. And to Silver category, with explanation 'why silver' in the docstring


A:

• I’ll move the DAG to 06:50 UTC, update its tag and docstring to explain the dependency on `compactions`, and reconcile the layer counts in the task notes.

• Updated `clickhouse__kafka_staging`:

- **Schedule:** 06:50 UTC daily.
- **Layer:** Silver.
- **Docstring:** explains that both models consume Parquet partitions produced by the Bronze `compactions` DAG, despite having no explicit Airflow sensors.

Task notes and inventory updated. We now have 6 Bronze and 6 Silver DAGs.

All local checks passed. Ready for review.


Q:

› Great, approved, commited.


A:

• I’ll verify the commit and update the task notes with our progress and the next Bronze DAG.

• Confirmed commit `29783a8e`. Working tree is clean, and task notes are updated.

**Progress:** Bronze 3/6, Silver 1/6.

Next up — `entities__dbt_daily`, currently scheduled at **03:00 UTC**.


Q:

› DAG entities__dbt_daily: tasks 1, '''
Max Run Duration	00:12:10
Mean Run Duration	00:07:53
Min Run Duration	00:05:03
'''


A:

• I’ll record the timings and trace `plus_subscription_intervals` through dbt before applying `prep`. I’ll also check how this DAG’s trigger timetable determines the processing date.

• This DAG has the same implicit `compactions` dependency as `clickhouse__kafka_staging`, so I’ll use Silver here too. The model rebuilds the full table from available Parquet history and ignores the date Airflow passes. Moving it later could change which events it includes.

• ## `entities__dbt_daily` — Silver

Statistics recorded and [prep applied](airflow/dags/batch/entities/entities__dbt_daily.py).

### Current configuration

| Parameter | Value |
|---|---:|
| Tasks | 1 |
| Schedule | 03:00 UTC daily |
| DAG timeout | Unset |
| Task timeout | Unset |
| Retries | 3 |
| Catchup | Enabled |
| Min duration | 00:05:03 |
| Mean duration | 00:07:53 |
| Max duration | 00:12:10 |

### Dependencies

We have another implicit dependency on `compactions`.

```text
compactions
    ↓
S3 Parquet /plus-subscription-event/
    ↓
s3_kafka_compaction__plus_subscription_event
    ↓
analytics.plus_subscription_intervals
```

I've classified it as **Silver**, following our previous decision.

### Interesting findings

- The dbt model rebuilds the entire table every day, reading all available historical partitions.
- The `date` variable supplied by Airflow is unused by the model.
- No downstream Airflow sensors or dbt models were found. External consumers remain unverified.
- Our previous ClickHouse investigation identified a query consuming **2.68 GiB** of memory and running for **257 seconds** for this model.

### My recommendations

| Parameter | Proposed |
|---|---:|
| Schedule | 05:40 UTC |
| DAG timeout | 25 min |
| Task timeout | 15 min |
| Max active runs | 1 |
| Catchup | Disabled |

Since every execution rebuilds the entire table, concurrent runs and historical catchups appear unnecessary. Moving the schedule later may include newer subscription events, which we should consider.

All local checks passed. Only `prep` changes have been applied so far.


Q:

› Agree. Lets move it to 8:45


A:

• I’ll set `entities__dbt_daily` to 08:45 UTC with the agreed timeouts, one active run, and catchup disabled. I’ll also check the timing against the ClickHouse backup and verify the schedule in Airflow.

• Updated `entities__dbt_daily` with the agreed configuration.

| Parameter | New value |
|---|---|
| Schedule | **08:45 UTC** |
| DAG timeout | 25 min |
| Task timeout | 15 min |
| Max active runs | 1 |
| Catchup | Disabled |
| Retries | 3 (unchanged) |

All local validation checks passed.

Recorded rollout considerations, including possible same-day duplicate execution during the schedule transition and overlap with the ClickHouse backup snapshot.

Ready for review.


Q:

› Explain 'overlap with the ClickHouse backup snapshot' please


A:

• I’ll check the backup task sequence against your event log to distinguish snapshot completion from the point when ClickHouse can serve queries again.

• I meant that the **snapshot creation process** might still be running when `entities__dbt_daily` starts.

Remember the event log you provided for `clickhouse_backup`? If we extrapolate that execution to our new schedule:

| Event | Estimated time (UTC) |
|---|---|
| Backup starts | 07:55:00 |
| Snapshot initiated and recovery task completed | 07:56:16 |
| ClickHouse availability confirmed | 07:56:29 |
| `entities__dbt_daily` starts | **08:45:00** |
| Snapshot completion confirmed | 08:45:48 |
| Backup DAG finishes | 08:46:08 |

ClickHouse is already available approximately 48 minutes before our dbt task starts.

The overlap is therefore with the background EBS snapshot operation, which is an expected part of our backup architecture.

**I don't consider this a scheduling problem.** In fact, all our hourly ClickHouse workloads starting at 08:00 already operate during that snapshot creation period.

08:45 is perfectly reasonable.


Q:

› Ah, OK, minor detail not worth mentioning.


A:

• I’ll remove the snapshot overlap from the rollout notes and keep the warning about a possible second run on the day of the schedule change.

• Removed the snapshot overlap from the rollout notes. The 08:45 schedule remains unchanged.


Q:

› Approved and commited.


A:

• I’ll verify the commit, update the task notes, and confirm what’s left in Bronze.

• Confirmed commit `cd209e98`. Working tree is clean, and task notes are updated.

**Progress:** Bronze 3/5, Silver 2/7.

Remaining Bronze DAGs:
1. `adjoe_reports__daily` — 06:00 UTC.
2. `users_moderation_candidates` — every 7 minutes.

Let's continue with `adjoe_reports__daily`.


Q:

› DAG adjoe_reports__daily: 3 tasks, '''
Max Run Duration	00:11:42
Mean Run Duration	00:09:44
Min Run Duration	00:08:01
'''


A:

• I’ll record the timings, check the three tasks and their dependencies, and apply `prep` without changing the schedule or limits.

• ## `adjoe_reports__daily` — Bronze

Statistics recorded and [prep applied](airflow/dags/dwh/adjoe_reports__daily.py).

### Current configuration

| Parameter | Value |
|---|---:|
| Tasks | 3 |
| Schedule | 06:00 UTC daily |
| Max active tasks | 4 |
| Max active runs | 1 |
| DAG timeout | 8 hours |
| Task timeout | 30 min |
| Load retries | 12 |
| Retry delay | 30 min |
| Catchup | Disabled |
| Min duration | 00:08:01 |
| Mean duration | 00:09:44 |
| Max duration | 00:11:42 |

### Internal structure

This DAG uses dynamic task mapping. Its three task definitions produce **15 task instances** during a regular execution.

```text
get_report_days
    ├── load_revenue × 7
    └── load_user_ad_data × 7
```

It reloads the previous seven complete days from the external adjoe API, saves raw reports to S3 and updates two ClickHouse tables:

- `analytics.adjoe_revenue`
- `analytics.adjoe_user_ad_data_daily`

No explicit downstream Airflow dependencies or consuming dbt models were found.

### Recommendations

- Move the schedule to **06:40 UTC**, avoiding the hourly processing peak.
- Preserve the existing concurrency and timeout settings.

The eight-hour DAG timeout looks excessive at first glance, but it accommodates external reports that are pending generation. The retry policy explicitly allows six hours of waiting between attempts.

### Validation

40 offline tests passed, along with DAG parsing and serialization checks. Six integration tests were excluded because Docker is unavailable.

Only `prep` changes have been applied.


Q:

› Agree. Lets move it to 10:45.


A:

• I’ll move `adjoe_reports__daily` to 10:45 UTC, update the README and schedule test, and verify that it still reloads the same seven complete days.

• Moved `adjoe_reports__daily` to **10:45 UTC**.

- Preserved concurrency, retries and timeouts.
- Updated README, tests and task notes.
- Recorded the potential duplicate execution during rollout.

All 40 offline tests passed. Six Docker-dependent tests were excluded.

Ready for review.


Q:

› Do we need hardcoded schedule in tests? I prefer more flexible solution


A:

• I’ll update the test to follow the DAG’s schedule constants and check that it still catches changes to the daily cadence or UTC timing.

• Agreed. Removed the hardcoded schedule from the tests.

The new test uses `DAG_START_HOUR` and `DAG_START_MINUTES` and verifies that Airflow schedules seven consecutive daily runs at the configured UTC time.

Future schedule adjustments won't require test changes.

**Validation:** 41 tests passed, 6 Docker-dependent tests excluded.


Q:

› Super, much better, thanks! Approved and commited.


A:

• I’ll verify the commit, update the task notes, and confirm the last Bronze DAG on our list.

• Confirmed commit `1cce691f`. Working tree is clean, and task notes are updated.

**Progress:** Bronze 4/5, Silver 2/7.

Our last Bronze DAG is `users_moderation_candidates`, scheduled every 7 minutes.


Q:

› DAG users_moderation_candidates, 3 tasks, '''
Max Run Duration	00:04:07
Mean Run Duration	00:01:26
Min Run Duration	00:00:25'''


A:

• I’ll record the timings and trace the three tasks and their dependencies. For `prep`, I’ll preserve the seven-minute interval and check how it relates to the processing window and timeouts.

• I found an implicit dependency on `postgres_history`. The moderation rules use a ClickHouse snapshot of blocked email domains backed by its SCD2 table. I’ll apply the same Silver classification we used for the other confirmed data dependencies, without adding a wait to the seven-minute cycle.

• ## `users_moderation_candidates` — Silver

Statistics recorded and [prep applied](airflow/dags/online/moderation/generate_candidates.py).

### Current configuration

| Parameter | Value |
|---|---:|
| Tasks | 3 |
| Schedule | Every 7 minutes |
| Max active tasks | 1 |
| Max active runs | 1 |
| DAG timeout | 7 min |
| Catchup | Disabled |
| Min duration | 00:00:25 |
| Mean duration | 00:01:26 |
| Max duration | 00:04:07 |

### Dependencies

Another implicit dependency discovered in the dbt models:

```text
postgres_history
    ↓
postgres_history__blocked_email_domains__scd2
    ↓
postgres_snapshot__blocked_email_domains
    ↓
domain_group → facts → rules
    ↓
users_moderation_accum
```

The moderation pipeline combines live events with the latest available blocked email domains snapshot.

I've classified it as **Silver** and explained why in the docstring.

### Time budget

| Task | Maximum execution budget |
|---|---:|
| dbt model | 180 sec |
| Metrics collection, first attempt | 110 sec |
| Retry delay | 10 sec |
| Metrics collection, second attempt | 110 sec |
| **Total** | **410 sec** |
| DAG timeout | 420 sec |

Only 10 seconds remain for orchestration overhead in the worst case. However, the observed maximum duration leaves 173 seconds of headroom.

### Recommendation

**Keep the existing schedule, concurrency and timeouts.**

This is an online moderation pipeline with a dedicated alerting mechanism. Its seven-minute cadence also naturally distributes executions across different minutes of the hour.

All local validation checks passed. Only `prep` changes were applied.

With this reclassification, our inventory now contains **4 Bronze and 8 Silver DAGs**. All four Bronze DAGs have been reviewed.


Q:

› Well, I would set max tasks 2, and leave it in Bronze. Blocked email domains dependency is imlicit indeed and it is very slow changing table, so in practice this dependency is irrelevant


A:

• I’ll set `max_active_tasks` to 2, restore the Bronze tag, and document why the blocked-domain snapshot doesn’t govern this DAG’s schedule. I’ll also verify which tasks can now run together.

• Updated `users_moderation_candidates`:

- **Layer:** Bronze.
- **Max active tasks:** 2.
- **Max active runs:** 1, unchanged.
- **Schedule:** Every 7 minutes, unchanged.

The docstring explains why the slowly changing blocked email domains dependency does not affect scheduling.

Metrics collection and the completion task can now proceed independently after dbt succeeds.

Task notes updated. All local validation checks passed. Ready for review.


Q:

› OK, approved and commited.


A:

• I’ll verify the commit, mark Bronze complete in the task notes, and check which Silver DAGs remain.

• Confirmed commit `95e441b7`. Working tree is clean, and task notes are updated.

**Bronze layer completed!**

| Layer | Reviewed | Total |
|---|---:|---:|
| Infrastructure | 6 | 6 |
| Bronze | 5 | 5 |
| Silver | 2 | 7 |
| Gold | 0 | 17 |
| **Total** | **13** | **35** |

### Remaining Silver DAGs

1. `dimensions__hourly`
2. `postgres_dumps`
3. `game_recommendations_datasets`
4. `compactions_daily_sensors`
5. `entities`

I'd suggest starting with **`dimensions__hourly`**, as it directly depends on `postgres_history` and is important for downstream Gold processing.


Q:

› OK, give me the usual table for silver dags (#      DAG                            Schedule (UTC)     Frequency)


A:

• | # | DAG | Schedule (UTC) | Frequency |
|---:|---|---|---|
| 1 | `dimensions__hourly` | `:00` | Hourly |
| 2 | `postgres_dumps` | `:00` | Hourly |
| 3 | `game_recommendations_datasets` | `:15` | Hourly |
| 4 | `compactions_daily_sensors` | `00:15` | Daily |
| 5 | `entities` | `00:15` | Daily |
| 6 | `clickhouse__kafka_staging` ✅ | `06:50` | Daily |
| 7 | `entities__dbt_daily` ✅ | `08:45` | Daily |

✅ Already reviewed and committed.

**Total:** 7 DAGs — 3 hourly, 4 daily.


Q:

› DAG dimensions__hourly: 11 tasks, '''
Max Run Duration	00:28:03
Mean Run Duration	00:22:30
Min Run Duration	00:17:15
```


A:

• I’ll record the timings, trace the upstream waits and downstream consumers, and check how the 11 tasks share the hourly window. I’ll keep scheduling and concurrency unchanged during `prep`.

• Both dbt branches wait for the same six `postgres_history` tasks. I also found that six downstream DAGs import the start minute directly from the DAG file. I’ll test whether that registers `dimensions__hourly` under the importing file, as we saw with `postgres_history`.

• ## `dimensions__hourly` — Silver

Statistics recorded and [prep applied](airflow/dags/dwh/dimensions_hourly.py).

### Current configuration

| Parameter | Value |
|---|---:|
| Tasks | 11 |
| Schedule | `:00` UTC hourly |
| Max active tasks | 2 |
| Max active runs | 1 |
| DAG timeout | 60 min |
| Task timeout | 60 min |
| Sensor timeout | 60 min |
| dbt retries | 3 |
| Catchup | Enabled |
| Min duration | 00:17:15 |
| Mean duration | 00:22:30 |
| Max duration | 00:28:03 |

### Upstream dependencies

Six sensors wait for corresponding `postgres_history` SCD2 tasks:

- `account`
- `account_device`
- `account_languages`
- `blocked_email_domains`
- `device_languages`
- `mobile_device_info`

### Internal structure

```text
6 × postgres_history sensors
            │
            ├── dbt user_profile_history ─────┐
            │                                 │
            └── dbt dim_locale                │
                    ↓                         │
                move_locale_to_s3             │
                    ↓                         │
                create_success_marker ────────┤
                                              ↓
                                             done
```

### Downstream dependencies

**10 active Gold DAGs** depend on `user_profile_history`.

| Hourly | Daily |
|---|---|
| `content_makers` | `chats__daily` |
| `feed_als_features` | `common_metrics` |
| `games_opensearch` | `gyml_basic_index` |
| `gyml_gnn_user_index_update_v2` | `marts__analytics` |
| | `moderation__daily` |
| | `top_content` |

### Interesting findings

**1. DAG import side effects**

Six downstream DAGs import `DAG_START_MINUTES` directly from `dimensions_hourly.py`. I reproduced the same unintended DAG registration we encountered with `compactions` and `postgres_history`.

I recommend applying our established module separation convention here too.

**2. Implicit dependency on `language`**

Both dbt models consume `postgres_snapshot__language`, but there is no corresponding sensor. This may be intentional if the language dictionary changes infrequently.

**3. Execution time**

The measured duration includes waiting for `postgres_history`. Comparing their statistics:

| DAG | Mean | Max |
|---|---:|---:|
| `postgres_history` | 20:05 | 24:05 |
| `dimensions__hourly` | 22:30 | 28:03 |

These durations overlap substantially. We need individual task timings to distinguish actual computation from waiting.

### Preliminary recommendations

- Consider moving the start to `:10` or `:15` to reduce unnecessary sensor activity.
- Increase `max_active_tasks` to 6, allowing all six sensors to check concurrently.
- Preserve `max_active_runs=1`.
- Investigate individual task durations before reducing timeouts.
- Separate the shared schedule module from DAG construction.

Only `prep` changes have been applied. All local validation checks passed.


Q:

› I just discover that in current schedule we are waiting 15 min for postgres_history, so 22 min run duration is 15+7 where 7 is run-time, cool?


A:

• Exactly! That's a very useful observation.

| Phase | Duration |
|---|---:|
| Waiting for `postgres_history` | ~15 min |
| Actual processing | ~7 min |
| **Total DAG duration** | **~22 min** |

This also means that although `postgres_history` takes 20 minutes on average, the six tables we depend on are generally available earlier.

Moving `dimensions__hourly` to `:15` could eliminate most unnecessary sensor checks while preserving approximately the same completion time of `:22`.

Another benefit is freeing Airflow scheduler and worker resources during the busiest part of the hour.

I'd propose:

| Parameter | Current | Proposed |
|---|---:|---:|
| Start minute | `:00` | **`:15`** |
| Max active tasks | 2 | **6** |
| Max active runs | 1 | 1 |
| DAG timeout | 60 min | **25 min** |
| Sensor timeout | 60 min | **15 min** |
| Task timeout | 60 min | **10 min** |

That gives us a nominal completion deadline of `:40`, leaving 20 minutes for the remaining Gold-layer processing.


Q:

› I agree. Probably we could move it even to ':10' in hope that our optimisation would speed-up postgres_history, don't you think?


A:

• Yes, I prefer `:10` as well. We've increased `postgres_history` concurrency from 16 to 20, so earlier data availability is plausible.

| Scenario | Start `:10` | Start `:15` |
|---|---:|---:|
| Upstream ready at `:10` | Finish `:17` | Finish `:22` |
| Upstream ready at `:12` | Finish `:19` | Finish `:22` |
| Upstream ready at `:15` | Finish `:22` | Finish `:22` |
| Upstream ready at `:20` | Finish `:27` | Finish `:27` |

These are approximate estimates assuming seven minutes of processing and immediate readiness detection.

Starting at `:10` gives us an opportunity to benefit from upstream improvements while still eliminating ten minutes of unnecessary sensor activity.

I'd also slightly increase the proposed sensor timeout to accommodate delayed upstream runs.

| Parameter | Proposed |
|---|---:|
| Start minute | **`:10`** |
| Max active tasks | 6 |
| Max active runs | 1 |
| DAG timeout | 25 min |
| Sensor timeout | 20 min |
| Task timeout | 10 min |

This gives us a nominal DAG deadline of `:35`, leaving 25 minutes for Gold-layer processing.


Q:

› Great! And we need to solve import problem as well


A:

• I’ll apply the `:10` schedule and agreed limits, split the import-safe module from the DAG entry point, and verify that downstream sensors still target the right logical hour.

• I found four daily DAGs with hardcoded `:00` targets and three manually triggered GYML workflows that also resolve profile hours to `:00`. I’ll update those sensor targets to follow the shared minute while preserving the requested data hour and S3 paths. I’ll also check what happens to historical runs at cutover.

• The import test now registers no DAG from the shared module. I also verified all 15 profile sensors across 13 DAGs. The cutover simulation exposed two risks: Airflow can repeat the last processed hour, and older runs have `:00` logical dates. I’ll cover the historical lookup and record the rollout steps.

• The focused tests passed, including a day containing both `:00` and `:10` runs. The 24-hour and manual sensors now check Airflow’s run history for older dates. I’ll verify that lookup against a local Airflow database and confirm the other PostgreSQL sensors kept their original timeouts.

• Implemented the agreed changes and resolved the import problem.

### Final configuration

| Parameter | Previous | New |
|---|---:|---:|
| Start minute | `:00` | **`:10`** |
| Max active tasks | 2 | **6** |
| Max active runs | 1 | 1 |
| DAG timeout | 60 min | **25 min** |
| Sensor timeout | 60 min | **20 min** |
| Task timeout | 60 min | **10 min** |

### Module separation

Following our established convention:

- [dimensions_hourly.py](airflow/dags/dwh/dimensions_hourly.py) — shared schedule constant, safe to import.
- [dimensions_hourly_dag.py](airflow/dags/dwh/dimensions_hourly_dag.py) — DAG construction and task definitions.

### Validation

- Verified all six upstream sensors and 15 downstream sensors across 13 DAGs.
- Added historical lookup support for manual GYML runs and the daily 24-hour sensor.
- Verified that importing the shared module registers no DAG.
- **31 tests passed.** The full import check required a local Paramiko compatibility workaround.

Rollout considerations are recorded, including potential duplicate processing of the last hourly partition during transition.

Ready for review.


Q:

› I'm not happy with naming: in external_tasks module you're using 'from dwh.dimensions_hourly import DAG_START_MINUTES' but it should be imported like 'from dwh.dimensions_hourly import DIM_HOURLY_DAG_START_MINUTES' or so


A:

• I’ll use `DAG_START_MINUTES as DIM_HOURLY_DAG_START_MINUTES` in `external_tasks.py`, matching the other consumers, and update the test that patches that name.

• Updated the import in `external_tasks.py` to match our existing convention:

```python
from dwh.dimensions_hourly import DAG_START_MINUTES as DIM_HOURLY_DAG_START_MINUTES
```

Updated the corresponding test. All 31 tests passed.


Q:

› Also you changed logic in function 'gyml_run_dth_execution_date' but its name and signature tell us nothing about 'profile'. I think you should leave that parser as it was, and add something like 'user_profile_run_dth'


A:

• I’ll restore `gyml_run_dth_execution_date` as the UTC hour parser, move profile lookup into `user_profile_run_dth`, and update both training sensors and their tests.

• Restored `gyml_run_dth_execution_date` to its original implementation and added `user_profile_run_dth` for profile-specific execution date resolution.

Both GYML training sensors now use the new function.

Added a regression test confirming that the original parser performs no database lookups. **All 32 tests passed.**


Q:

› Good, approved and commited, thanks


A:

• I’ll verify the commit, mark `dimensions__hourly` complete in the notes, and confirm the remaining Silver DAGs.

• Confirmed commit `c9e6a3d9`. Working tree is clean, and task notes are updated.

**Silver progress — 3/7 completed.**

| # | Remaining DAG | Schedule (UTC) | Frequency |
|---:|---|---|---|
| 1 | `postgres_dumps` | `:00` | Hourly |
| 2 | `game_recommendations_datasets` | `:15` | Hourly |
| 3 | `compactions_daily_sensors` | `00:15` | Daily |
| 4 | `entities` | `00:15` | Daily |

Next up — **`postgres_dumps`**.


Q:

› Sorry, it will have to wait tomorrow. Export today’s session, please


A:

• I’ll use the export-session-dialog skill to export today’s conversation and verify the saved transcript.

## 2026-12-18 dwh schema drift

Q:

› Hi, in this session we will be working on 'detected schema drift' in postresql db. Airflow task popup an alert: ''':warning: PostgreSQL schema drift detected. Create mr in gameram-dwh/gameram_dbt with label cdc and update schemas
Table: public.coin_purchase
Connection: gameram_prod_conn
Contract: /usr/local/airflow/dags/external_files/gameram_prod_schemas.json
Dag: postgres_history
Task: postgres_history__coin_purchase__tg.check_schema_contract
Execution Time: 2026-12-18 08:00:00+00:00
Log Url: https://6d11a15d-f335-429a-a2cd-71fd3fc3f24d-vpce.c67.airflow.us-east-1.on.aws/dags/postgres_history/grid?dag_run_id=scheduled__2026-12-18T08%3A00%3A00%2B00%3A00&task_id=postgres_history__coin_purchase__tg.check_schema_contract&base_date=2026-12-18T08%3A00%3A00%2B0000&tab=logs
Diff:
json
{
  "added_columns": [
    {
      "admin_comment": {
        "is_nullable": true,
        "ordinal_position": 39,
        "pg_type": "text"
      }
    },
    {
      "admin_id": {
        "is_nullable": true,
        "ordinal_position": 38,
        "pg_type": "int8"
      }
    },
    {
      "plus_revoke_comment": {
        "is_nullable": true,
        "ordinal_position": 42,
        "pg_type": "text"
      }
    },
    {
      "plus_revoked_at": {
        "is_nullable": true,
        "ordinal_position": 40,
        "pg_type": "timestamp"
      }
    },
    {
      "plus_revoked_by": {
        "is_nullable": true,
        "ordinal_position": 41,
        "pg_type": "int8"
      }
    }
  ]
}
'''. Actual table schema will be provided in next message


A:

• Got it. The `public.coin_purchase` table has five new nullable columns.

| Column | PostgreSQL type | Position |
|---|---|---:|
| `admin_id` | `int8` | 38 |
| `admin_comment` | `text` | 39 |
| `plus_revoked_at` | `timestamp` | 40 |
| `plus_revoked_by` | `int8` | 41 |
| `plus_revoke_comment` | `text` | 42 |

I'll wait for the actual table schema before making changes. Then we'll check the schema contract, CDC ingestion, and affected dbt models, following existing repository conventions.


Q:

› actual schema: '''
CREATE TABLE public.coin_purchase (
	id bigserial NOT NULL,
	account_id int8 NOT NULL,
	request_id uuid NOT NULL,
	item_type public."coin_item_type" NOT NULL,
	tier public."coin_tier" NOT NULL,
	country_code varchar(2) NOT NULL,
	price_coins int8 NOT NULL,
	brand public."gift_card_brand" NULL,
	provider public."gift_card_provider" NULL,
	provider_brand_id text NULL,
	provider_product_id text NULL,
	face_value numeric(12, 2) NULL,
	face_currency varchar(3) NULL,
	delivery_type public."gift_card_delivery_type" NULL,
	price_usd numeric(12, 2) NULL,
	redeem_instructions text NULL,
	plus_days int2 NULL,
	status public."coin_purchase_status" DEFAULT 'PENDING'::coin_purchase_status NOT NULL,
	provider_order_id text NULL,
	redeem_data bytea NULL,
	provider_cost numeric(12, 2) NULL,
	provider_cost_currency varchar(3) NULL,
	failure_reason text NULL,
	created_at timestamp DEFAULT CURRENT_TIMESTAMP NOT NULL,
	updated_at timestamp DEFAULT CURRENT_TIMESTAMP NOT NULL,
	finished_at timestamp NULL,
	description text NULL,
	plus_subscription_id int8 NULL,
	failure_code text NULL,
	provider_cost_base numeric(12, 2) NULL,
	provider_cost_fee numeric(12, 2) NULL,
	plus_activated_at timestamp NULL,
	plus_expires_at timestamp NULL,
	plus_holder_account_id int8 NULL,
	ip inet NULL,
	order_attempt_count int4 DEFAULT 0 NOT NULL,
	order_next_attempt_at timestamp NULL,
	admin_id int8 NULL,
	admin_comment text NULL,
	plus_revoked_at timestamp NULL,
	plus_revoked_by int8 NULL,
	plus_revoke_comment text NULL,
	CONSTRAINT ck_coin_purchase_admin CHECK ((((admin_id IS NULL) = (admin_comment IS NULL)) AND ((admin_id IS NULL) OR (item_type = 'PLUS_GIFT'::coin_item_type)))),
	CONSTRAINT ck_coin_purchase_failure_code CHECK (((failure_code IS NULL) OR (status = 'FAILED'::coin_purchase_status))),
	CONSTRAINT ck_coin_purchase_failure_reason CHECK (((status = 'FAILED'::coin_purchase_status) = (failure_reason IS NOT NULL))),
	CONSTRAINT ck_coin_purchase_finished_at CHECK (((status = 'PENDING'::coin_purchase_status) = (finished_at IS NULL))),
	CONSTRAINT ck_coin_purchase_item_fields CHECK ((((item_type = 'GIFT_CARD'::coin_item_type) AND (brand IS NOT NULL) AND (provider IS NOT NULL) AND (provider_brand_id IS NOT NULL) AND (face_value IS NOT NULL) AND (face_value > (0)::numeric) AND (face_currency IS NOT NULL) AND (delivery_type IS NOT NULL) AND (price_usd IS NOT NULL) AND (price_usd > (0)::numeric) AND (plus_days IS NULL)) OR ((item_type = ANY (ARRAY['PLUS'::coin_item_type, 'PLUS_GIFT'::coin_item_type])) AND (plus_days IS NOT NULL) AND (plus_days > 0) AND (brand IS NULL) AND (provider IS NULL) AND (provider_brand_id IS NULL) AND (provider_product_id IS NULL) AND (face_value IS NULL) AND (face_currency IS NULL) AND (delivery_type IS NULL) AND (price_usd IS NULL) AND (redeem_instructions IS NULL) AND (provider_order_id IS NULL) AND (redeem_data IS NULL)))),
	CONSTRAINT ck_coin_purchase_order_attempt_count CHECK ((order_attempt_count >= 0)),
	CONSTRAINT ck_coin_purchase_plus_activated CHECK (((plus_activated_at IS NULL) OR ((item_type = ANY (ARRAY['PLUS'::coin_item_type, 'PLUS_GIFT'::coin_item_type])) AND (status = 'COMPLETED'::coin_purchase_status)))),
	CONSTRAINT ck_coin_purchase_plus_expires_at CHECK (((item_type = ANY (ARRAY['PLUS'::coin_item_type, 'PLUS_GIFT'::coin_item_type])) = (plus_expires_at IS NOT NULL))),
	CONSTRAINT ck_coin_purchase_plus_holder CHECK (((item_type = ANY (ARRAY['PLUS'::coin_item_type, 'PLUS_GIFT'::coin_item_type])) = (plus_holder_account_id IS NOT NULL))),
	CONSTRAINT ck_coin_purchase_plus_revoked CHECK ((((plus_revoked_at IS NULL) = (plus_revoked_by IS NULL)) AND ((plus_revoked_at IS NULL) = (plus_revoke_comment IS NULL)) AND ((plus_revoked_at IS NULL) OR (item_type = ANY (ARRAY['PLUS'::coin_item_type, 'PLUS_GIFT'::coin_item_type]))))),
	CONSTRAINT ck_coin_purchase_plus_subscription CHECK (((plus_subscription_id IS NULL) OR ((item_type = ANY (ARRAY['PLUS'::coin_item_type, 'PLUS_GIFT'::coin_item_type])) AND (plus_activated_at IS NOT NULL)))),
	CONSTRAINT ck_coin_purchase_price CHECK (((price_coins > 0) OR ((admin_id IS NOT NULL) AND (price_coins = 0)))),
	CONSTRAINT ck_coin_purchase_provider_cost CHECK (((provider_cost IS NULL) = (provider_cost_currency IS NULL))),
	CONSTRAINT ck_coin_purchase_provider_cost_parts CHECK ((((provider_cost_base IS NULL) = (provider_cost_fee IS NULL)) AND ((provider_cost_base IS NULL) OR (provider_cost IS NOT NULL)))),
	CONSTRAINT ck_coin_purchase_redeem_data CHECK (((redeem_data IS NULL) OR (status = 'COMPLETED'::coin_purchase_status))),
	CONSTRAINT pk_coin_purchase PRIMARY KEY (id),
	CONSTRAINT uk_coin_purchase_account_request UNIQUE (account_id, request_id),
	CONSTRAINT uk_coin_purchase_provider_order UNIQUE (provider, provider_order_id),
	CONSTRAINT fk_coin_purchase_plus_subscription FOREIGN KEY (plus_subscription_id) REFERENCES public.plus_subscriptions(id) ON DELETE SET NULL
);
CREATE INDEX idx_coin_purchase_account ON public.coin_purchase USING btree (account_id, id);
CREATE INDEX idx_coin_purchase_gift_card_updated_at ON public.coin_purchase USING btree (updated_at) WHERE (item_type = 'GIFT_CARD'::coin_item_type);
CREATE INDEX idx_coin_purchase_pending ON public.coin_purchase USING btree (created_at) WHERE (status = 'PENDING'::coin_purchase_status);
CREATE INDEX idx_coin_purchase_plus_expires_pending ON public.coin_purchase USING btree (plus_expires_at) WHERE ((plus_expires_at IS NOT NULL) AND (plus_activated_at IS NULL));
CREATE INDEX idx_coin_purchase_plus_holder ON public.coin_purchase USING btree (plus_holder_account_id, id) WHERE (plus_holder_account_id IS NOT NULL);
CREATE INDEX idx_coin_purchase_plus_subscription ON public.coin_purchase USING btree (plus_subscription_id) WHERE (plus_subscription_id IS NOT NULL);
CREATE UNIQUE INDEX ux_coin_purchase_request_id ON public.coin_purchase USING btree (request_id);

-- Table Triggers

create trigger trg_coin_purchase_updated_at before
update
    on
    public.coin_purchase for each row execute function set_updated_at();
'''


A:

• I’ll trace `coin_purchase` through the repository and compare the contract and dbt models with the supplied DDL.

• The contract and CDC config both stop at column 37. I also found two outdated statements in the docs. The DDL allows `PLUS_GIFT` and a zero price for admin-issued gifts. I’ll update those descriptions alongside the five new fields.

• The CDC generator produced the expected nullable types and a microsecond timestamp conversion for `plus_revoked_at`. The test suite stopped during setup because `testcontainers` is missing. I’ll check the generated schema and all four documentation entries directly.

• Updated the `coin_purchase` schema drift locally.

### Changes

| Column | PostgreSQL | ClickHouse |
|---|---|---|
| `admin_id` | `int8` | `Nullable(Int64)` |
| `admin_comment` | `text` | `Nullable(String)` |
| `plus_revoked_at` | `timestamp` | `Nullable(DateTime64(6))` |
| `plus_revoked_by` | `int8` | `Nullable(Int64)` |
| `plus_revoke_comment` | `text` | `Nullable(String)` |

### Updated files

- `configs/cdc/gameram_prod/airflow/table_schemas.json`
- `configs/cdc/gameram_prod/tables/generated/coin_purchase.yaml`
- `models/documentation/source_cdc_complete.yml`
- `models/documentation/source_cdc_readers.yml`

### Validation

- ✅ CDC configuration regenerated successfully.
- ✅ All 42 columns match between the contract and generated configuration.
- ✅ YAML, JSON and Git diff checks passed.
- ⚠️ Full pytest suite blocked by missing `testcontainers` dependency.

**Deployment pending.** Changes remain uncommitted locally. The GitLab MR needs the `cdc` label to trigger the CDC pipeline. Production Airflow has not been modified.


Q:

› Well, you chose a wrong path and don't collect enough information before actually doing something. You have to rollback changes and ask me about any additional instructions and/or information I have for you


A:

• I’ll verify the diff, revert only my edits, and check that the working tree is back to its original state.

• All changes have been rolled back. The working tree is clean.

I moved ahead prematurely without gathering your full instructions.

**What additional instructions, context, or information do you have for me regarding this schema drift?**

I'll wait for your guidance before proceeding.


Q:

› Yes, I have a few information blocks that could help us with this task. I'll ley you know when I finish providing info, OK?


A:

• Of course. Send the information blocks one by one. I'll wait until you explicitly tell me you're finished before analyzing or making any changes.


Q:

› Yes, I have a few information blocks that could help us with this task. I'll let you know when I finish providing info, OK?


A:

• Understood. I'll wait for all the information blocks and your explicit signal that you're finished before proceeding.


Q:

› Before making changes we need to create a new branch, name it 'fix/coin_purchase-schema'. After that look for instructions in docs -- how to deal with schema drift. After that lets discuss our next steps.


A:

• Noted. Once you confirm you've finished providing information, we'll proceed in this order:

1. Create and switch to `fix/coin_purchase-schema`.
2. Find and review the repository's schema drift documentation.
3. Discuss the proposed next steps together.
4. Make changes only after we agree on the approach.

I'll wait for your remaining information.


Q:

› Well, I finished providing information for this step. Go


A:

• I’ll check the working tree, create `fix/coin_purchase-schema`, then review the schema drift instructions and pause for discussion before editing files.

• ## 1. Branch created ✅

- **Branch:** `fix/coin_purchase-schema`
- **Based on:** `main`
- **Working tree:** Clean

No files have been modified.

## 2. Documentation findings

I found three relevant documents:

- [README.md — CDC CI workflow](gameram_dbt/README.md#L797)
- [tools/README.md — Schema generation](gameram_dbt/tools/README.md#L131)
- [history_tables.md — Schema drift replay](gameram_dbt/docs/history_tables.md#L557)

The documented workflow uses GitLab CI to automatically regenerate and commit schema contracts and CDC configurations.

Since `coin_purchase` is already registered in `configurator_prod.yaml` and all five new columns use supported PostgreSQL types, I see no need for manual configuration changes at this stage.

## 3. Proposed next steps

### Phase 1 — Trigger CDC automation

1. Create an empty commit, as explicitly supported by the documentation.
   ```bash
   git commit --allow-empty -m "ci: trigger CDC schema update for coin_purchase"
   ```
2. Push the branch to GitLab.
3. Create an MR targeting `main` with the **`cdc`** label.
4. Wait for the CI jobs:
   - `build-cdc-table-schemas`
   - `create-cdc`

### Phase 2 — Review generated changes

5. Verify the generated schema against the PostgreSQL DDL you provided.
6. Check for unrelated schema changes.
7. Review pipeline results and merge when approved.

### Phase 3 — Airflow recovery

After deployment, the documentation prescribes chronological replay of both raw history and SCD2 tasks, starting from the first detected drift hour through the latest completed hour.

Our candidate starting point is **2026-12-18 08:00 UTC**, subject to confirming that this was the first drift occurrence.

All five columns are nullable and additive, so the documented standard replay procedure applies.

---

**My recommendation is to proceed with the empty commit and CDC-labelled MR.**

Before proceeding, do you have any additional instructions regarding the commit, MR, or schema drift workflow?


Q:

› Can you check and provide evidence that new columns are compatible with automated pipeline?


A:

• I’ll check the actual CI jobs and type mappings, then run the generator against a temporary copy of the contract with the five new columns. I’ll keep the branch unchanged.

• ## Conclusion

**All five new columns are compatible with the existing automated CDC configurator and generator.** No changes to the Python type mappings or table registration are required.

I verified this through source code inspection and a successful local simulation using the actual CDC tools.

## 1. PostgreSQL type support

Source: [types.py, lines 211–220](gameram_dbt/tools/src/cdc/pipelines/configurator/types.py#L211-L220)

The configurator explicitly supports all three PostgreSQL types involved:

```python
PGType.INT8: NoOpTypeCast(CHType.INT64),
PGType.TEXT: NoOpTypeCast(CHType.STRING),
PGType.TIMESTAMP: CHExpression(
    expression_template="fromUnixTimestamp64Micro({column_name})",
    input_type=CHType.INT64,
    output_type=CHType.DATETIME64_6,
),
```

The expected mappings are:

| Column | PostgreSQL | Debezium reader | ClickHouse history | Supported |
|---|---|---|---|---|
| `admin_id` | `int8` | Int64 | Int64 | ✅ |
| `admin_comment` | `text` | String | String | ✅ |
| `plus_revoked_at` | `timestamp` | Int64 | DateTime64(6) | ✅ |
| `plus_revoked_by` | `int8` | Int64 | Int64 | ✅ |
| `plus_revoke_comment` | `text` | String | String | ✅ |

All five retain their nullable property.

## 2. Timestamp precision compatibility

There is one additional validation worth highlighting.

Source: [tables.py, lines 61–78](gameram_dbt/tools/src/cdc/pipelines/configurator/tables.py#L61-L78)

The configurator rejects PostgreSQL timestamps with non-standard precision.

```python
TIMESTAMP_STANDARD_PRECISION = 6
```

Your DDL specifies:

```sql
plus_revoked_at timestamp NULL
```

This uses PostgreSQL's standard microsecond precision, which is compatible with the configurator.

The existing `coin_purchase` configuration already uses the same conversion for `plus_activated_at`, `plus_expires_at` and `order_next_attempt_at`.

## 3. Actual local pipeline simulation

I created an isolated temporary environment outside the repository and performed the following:

1. Loaded the existing PostgreSQL schema contract.
2. Passed the five new columns through `PGColumnInfo.from_record()`, using metadata corresponding to your DDL.
3. Added them to a temporary schema contract.
4. Executed the actual `configure-cdc` command.
5. Executed the actual `generate-cdc` command.
6. Compared the generated configurations against the repository versions.

These are the same generator commands used by [GitLab CI, lines 85–86](gameram_dbt/.gitlab-ci.yml#L85-L86).

### Results

| Validation | Result |
|---|---|
| PostgreSQL metadata parsing | ✅ Passed |
| `configure-cdc` | ✅ Passed |
| `generate-cdc` | ✅ Passed |
| All 42 columns in correct order | ✅ Passed |
| Nullable properties preserved | ✅ Passed |
| Timestamp conversion generated | ✅ Passed |
| Unrelated table configurations unchanged | ✅ Passed |

### Actual generated YAML

The configurator produced the following additions:

```yaml
- name: admin_id
  type:
    name: Int64
    nullable: true
- name: admin_comment
  type:
    name: String
    nullable: true
- name: plus_revoked_at
  type:
    name: Int64
    nullable: true
- name: plus_revoked_by
  type:
    name: Int64
    nullable: true
- name: plus_revoke_comment
  type:
    name: String
    nullable: true
```

It also automatically generated the required timestamp cast:

```yaml
- column_name: plus_revoked_at
  expression: '''fromUnixTimestamp64Micro(plus_revoked_at) as plus_revoked_at'''
  resulting_type:
    name: DateTime64(6)
    nullable: true
```

The generated dbt configuration macro contained the corresponding conversion:

```python
'plus_revoked_at': {
    'type_cast_expression': 'fromUnixTimestamp64Micro(plus_revoked_at) as plus_revoked_at',
    'type_cast_result': {
        'type': 'DateTime64(6)',
        'nullable': True,
    }
}
```

## 4. Schema drift recovery compatibility

According to [history_tables.md — Schema drift replay](gameram_dbt/docs/history_tables.md#L557), the automated recovery procedure supports compatible additive schema changes.

Our case satisfies the documented conditions:

| Condition | Result |
|---|---|
| Only new columns added | ✅ |
| No columns removed | ✅ |
| No columns renamed | ✅ |
| No existing types changed | ✅ |
| No primary key changes | ✅ |
| No new non-nullable defaults | ✅ |
| All new types supported | ✅ |

The existing `on_schema_change: append_new_columns` mechanism should handle these additions during replay.

## 5. Remaining limitations

The local simulation verifies configuration and model generation. It does not establish that production PostgreSQL introspection, GitLab CI, ClickHouse execution or Airflow replay will succeed. Those remain to be verified during deployment.

## Recommendation

Proceed with the standard **empty commit → MR with `cdc` label → automated schema generation** workflow.

Based on the evidence, I see no technical reason to manually modify the schema contracts, generated configurations or configurator source code.

**Repository state remains unchanged.** We are on `fix/coin_purchase-schema`, with a clean working tree and no new commits.


Q:

› Great, thanks! One other thing, earlier you mentioned some outdated info in docs? Something else we could fix for this table?


A:

• I’ll compare the `coin_purchase` documentation across all four CDC models with your DDL and flag which corrections the schema supports directly.

• Yes! I found a broader documentation gap than I originally noticed.

## 1. Outdated business rules

Comparing the existing documentation against your PostgreSQL DDL reveals several discrepancies.

| Field | Current documentation | Actual schema |
|---|---|---|
| `item_type` | `GIFT_CARD`, `PLUS` | Also supports `PLUS_GIFT` |
| `price_coins` | Always greater than zero | Can be zero for admin-issued gifts |
| `plus_days` | Only populated for `PLUS` | Populated for `PLUS` and `PLUS_GIFT` |
| `updated_at` | Usually reflects status changes | Also covers subsequent updates, including revocation |
| Purchase lifecycle | Describes purchase completion and failure | Also needs to account for subscription activation and revocation |

The first three are directly contradicted by the supplied DDL constraints.

## 2. Missing column documentation

Currently, **only 26 of the 42 PostgreSQL columns are documented** across all four CDC models.

There are 11 previously undocumented columns, in addition to the five new ones.

| Group | Missing columns |
|---|---|
| Purchase details | `description` |
| Subscription | `plus_subscription_id`, `plus_activated_at`, `plus_expires_at`, `plus_holder_account_id` |
| Failure handling | `failure_code` |
| Provider costs | `provider_cost_base`, `provider_cost_fee` |
| Network | `ip` |
| Order retries | `order_attempt_count`, `order_next_attempt_at` |
| Administration 🆕 | `admin_id`, `admin_comment` |
| Revocation 🆕 | `plus_revoked_at`, `plus_revoked_by`, `plus_revoke_comment` |

## 3. Missing business rules and relationships

The DDL also provides useful information for analysts that we could document:

- The distinction between the purchaser (`account_id`) and subscription holder (`plus_holder_account_id`).
- The foreign key relationship with `plus_subscriptions.id`.
- The conditions under which a purchase can have zero cost.
- The relationship between subscription activation, expiration and revocation.
- The requirement that all three revocation fields are populated together.
- The relationship between provider costs and their components.
- The distinction between `failure_code` and `failure_reason`.

Some business semantics, such as retry scheduling and refund behaviour for free gifts, would benefit from confirmation against backend documentation.

## 4. Affected files

Two documentation files cover all four models:

| File | Models |
|---|---|
| [source_cdc_readers.yml](gameram_dbt/models/documentation/source_cdc_readers.yml#L8712) | Debezium S3 reader |
| [source_cdc_complete.yml](gameram_dbt/models/documentation/source_cdc_complete.yml#L14692) | History, SCD2 history, snapshot |

## 5. My recommendation

We could use this opportunity to bring `coin_purchase` documentation fully up to date.

- Document all 16 missing columns.
- Correct outdated business rules.
- Update model-level descriptions and relationships.
- Follow the repository's Russian-language documentation conventions.
- Leave schema generation entirely to CI.

**This would also give us a meaningful commit to trigger the CDC pipeline**, eliminating the need for an empty commit.

A possible commit message:

```text
docs: update coin_purchase CDC documentation and business rules
```

Before implementing this, I'd like to check whether you have access to the backend documentation referenced in the repository — `back:docs/sources/coins.md` — or any additional business context about these changes.

That would help us document the intended behaviour accurately.

No changes have been made.


Q:

› Wonderful! I agree with your proposal. You should have access to 'back' repository, check '/workspace/back/' directory


A:

• I’ll check `/workspace/back/` for the coin purchase docs and implementation, then use that evidence to update and validate the four dbt descriptions.

• The backend confirms that official gifts cost zero and create no `coin_transaction` row. It also distinguishes purchase completion from activation, and `plus_expires_at` is the activation deadline. I’ll make those distinctions explicit and document how to track transfers and revocations.

• All four descriptions now cover the 42 source columns. I’ll run dbt parsing against the locally generated models and compare the YAML with `HEAD` to verify that unrelated models stayed unchanged.

• The YAML comparison passed. Only the four intended models changed, and each documents all 42 fields in source order. My first test generated models before copying in the project’s handwritten overrides, which caused duplicates. I’ve rerun generation in the correct order and will confirm the final parse before committing locally.

• I found the backend documentation in `/workspace/back/docs/sources/coins.md` and verified the relevant implementation.

## Documentation updated

Both files now cover all 42 PostgreSQL columns across all four CDC models.

- [source_cdc_complete.yml](gameram_dbt/models/documentation/source_cdc_complete.yml)
- [source_cdc_readers.yml](gameram_dbt/models/documentation/source_cdc_readers.yml)

The updates include all 16 missing column descriptions, corrected business rules, relationships, and references to BACK-2668 and BACK-2680.

## Important backend findings

- Official gifts cost zero coins and create no `coin_transaction` record.
- `COMPLETED` does not guarantee subscription activation.
- `plus_expires_at` represents the activation deadline.
- Gifts can be transferred multiple times.
- Revocation can shorten an activated subscription by its unused gifted days.

## Validation

| Check | Result |
|---|---|
| All 42 columns documented across four models | ✅ |
| YAML validation | ✅ |
| dbt parse with generated CDC models | ✅ |
| Unrelated models unchanged | ✅ |
| Git diff checks | ✅ |

The schema contracts and generated configurations remain untouched, ready for CI automation.

## Git status

Branch `fix/coin_purchase-schema` contains the two modified documentation files. The commit attempt failed because Git author identity is missing.

**What Git author name and email should I use for this repository?** I'll configure them locally and commit the changes.


Q:

› Thanks, I review the changes and commit only after approval. It's my responcibility.


A:

• Understood. I'll leave all changes uncommitted for your review. Going forward, I'll treat committing, pushing, and creating merge requests as your responsibility unless you explicitly instruct me otherwise.

The branch `fix/coin_purchase-schema` is ready for your review.


Q:

› Great! Approved, commited. After that I followed instructions for automated deploy and now I'm waiting gitlab CI/CD pipeline to finish.


A:

• Great! Once the GitLab pipeline finishes, we can:

1. Review the CI-generated schema contract and CDC configuration changes.
2. Verify that only the expected five columns were added.
3. Check the pipeline test results.
4. Discuss the Airflow history and SCD2 replay procedure after deployment.

I'll wait for your update.


Q:

› I did most of that already, I'm waiting for deployment gitlab pipeline.


A:

• Understood. We're waiting for the GitLab deployment pipeline to finish.

Once deployment succeeds, we can focus on Airflow recovery and verifying that the schema drift is resolved.


Q:

› Yes, gitlab finished, all green. Now I have to replay AF (airflow) tasksk?


A:

• Yes. According to [history_tables.md — Schema drift replay](gameram_dbt/docs/history_tables.md#L557), the next step is to replay the affected Airflow tasks.

### 1. Identify the replay interval

- **DAG:** `postgres_history`
- **Table:** `coin_purchase`
- **Start:** `2026-12-18 08:00:00 UTC`, assuming this was the first detected drift hour.
- **End:** Latest completed hourly DAG run.

### 2. Clear the affected tasks

For the entire replay interval, clear the `coin_purchase` tasks responsible for:

- Raw history — `postgres_history__coin_purchase`
- SCD2 history — `postgres_history__coin_purchase__scd2`

Replay must proceed chronologically, with raw history preceding SCD2 for each hour.

### 3. Verify recovery

- Schema contract check passes.
- Both history layers complete successfully.
- All five new columns appear in ClickHouse.
- No further schema drift alerts occur.

**No full refresh, manual `ALTER TABLE`, or SCD2 truncation should be necessary** for this additive schema change.

Before clearing anything, I'd recommend confirming the exact Airflow task names and dependencies in the DAG implementation. We may have access to the Airflow repository under `/workspace/`.


Q:

› Replay in AF done, all green, thanks!


A:

• Great! The `public.coin_purchase` schema drift recovery is complete. ✅

- Five new columns supported by CDC.
- Documentation updated.
- GitLab deployment successful.
- Airflow history and SCD2 replay successful.

Thanks for walking through the entire process together!


Q:

› Do we have skill for resolving similar schema drifts?


A:

• I’ll check the installed skills and repository-local workflows for schema drift guidance.

• We don't currently have a dedicated skill for PostgreSQL CDC schema drift resolution.

The existing [dbt-development skill](gameram_dbt/.agents/skills/dbt-development/SKILL.md) mentions schema drift briefly, but doesn't cover our end-to-end workflow.

**I'd recommend creating a dedicated `cdc-schema-drift` skill** based on this session.

It could cover:

1. **Information gathering** — Airflow alert, PostgreSQL DDL, additional user instructions.
2. **Branch preparation** — `fix/<table>-schema`.
3. **Compatibility assessment** — type mappings, nullability, precision and automated generation checks.
4. **Documentation review** — compare dbt documentation against backend documentation and implementation.
5. **Implementation** — update documentation while leaving generated configurations to CI.
6. **Validation** — isolated CDC generation, YAML validation and dbt parsing.
7. **GitLab workflow** — user-controlled commits, MR with `cdc` label and deployment.
8. **Airflow recovery** — replay interval, raw history, SCD2 and verification.

It should also distinguish additive changes from potentially breaking changes requiring explicit migration.

I'd suggest storing it alongside the existing project skills:

```text
gameram_dbt/.agents/skills/cdc-schema-drift/SKILL.md
```

Would you like us to create this skill together?


Q:

› I think we definetely should create such skill, this task popup periodically. I agree with your plan, with emphasis on information gathering stage (AF alert, postgresql DDL, available documentation, user instructions, etc). Also vital stage is compatibility validation, along with explicit instructions for user actions. OK?


A:

• I’ll use the skill-creator skill to build the repository-local workflow. I’ll make information gathering and compatibility checks explicit steps before any edits, and separate your GitLab and Airflow actions from the agent’s work.

• The helper passed a dry run with two synthetic columns supplied out of order. It regenerated the CDC config and models in a temporary directory, checked the column order and nullability, and passed `dbt parse`. I’ll now test cases that should stop the workflow, including mixed changes and unsupported timestamp precision.

• Created the **`cdc-schema-drift`** skill alongside the existing dbt skills.

### Workflow

| Stage | Responsibility |
|---|---|
| Information gathering | Collect Airflow alert, DDL, documentation, backend implementation and user instructions |
| Compatibility validation | Verify types, precision, nullability, mappings and automated generation |
| Documentation | Identify missing fields and outdated business rules |
| Implementation | Prepare agreed changes and validate them |
| GitLab deployment | Provide explicit instructions for your review, commit, MR and deployment |
| Airflow recovery | Guide replay, chronological ordering and verification |

### Built-in validation

I also created a reusable Python helper that simulates CDC generation in an isolated temporary directory without modifying the working tree.

| Test | Result |
|---|---|
| Skill structure validation | ✅ |
| Compatible nullable additions | ✅ |
| CDC generation and dbt parsing | ✅ |
| Reject mixed schema changes | ✅ |
| Reject unsupported timestamp precision | ✅ |
| Detect existing columns | ✅ |
| Flag non-nullable additions | ✅ |

### Created files

- [SKILL.md](gameram_dbt/.agents/skills/cdc-schema-drift/SKILL.md)
- [check_additions.py](gameram_dbt/.agents/skills/cdc-schema-drift/scripts/check_additions.py)
- [openai.yaml](gameram_dbt/.agents/skills/cdc-schema-drift/agents/openai.yaml)

### Future usage

You can start a session with:

> Use `$cdc-schema-drift`. I received the following Airflow alert. I'll provide additional information in subsequent messages.

The skill explicitly instructs the agent to wait until you finish providing information and preserves your ownership of commits, pushes, merge requests and Airflow operations.

**All three files are uncommitted on `main`, ready for your review.**


Q:

› By the way, the schema drift could contain not one but few tables sometimes. Can we support this scenario?


A:

• I’ll use the skill-creator skill to extend the workflow and helper for multiple tables, including cases where one table needs a migration and the others have routine additions.

• The two-table simulation passed across `public` and `config_service`. The helper verified that exactly the two expected configs changed. I’ll check single-table compatibility and make sure the skill gives separate replay instructions when tables started drifting at different hours.


Q:

› Most of the time we have added columns, so it is a 'happy path'


A:

• Agreed. I've updated the skill to treat **added columns across one or multiple tables as the happy path**.

### Default workflow

1. Collect all Airflow alerts, corresponding DDLs and additional instructions.
2. Validate compatibility for each table.
3. Run one combined CDC generation simulation.
4. Update affected documentation.
5. Prepare changes for one branch and one `cdc`-labelled MR.
6. Provide table-specific Airflow replay instructions.

The skill will maintain a summary like this:

| Table | Added columns | Compatibility | Replay from (UTC) |
|---|---:|---|---|
| `public.coin_purchase` | 5 | ✅ Compatible | 08:00 |
| `public.coin_transaction` | 2 | ✅ Compatible | 10:00 |

If any table contains potentially breaking changes, the skill will flag it separately and investigate before recommending deployment.

### Validation completed

- ✅ Single-table simulation
- ✅ Multi-table simulation across different PostgreSQL schemas
- ✅ Detection of incompatible changes within a batch
- ✅ Duplicate table detection
- ✅ Skill structure validation

Everything remains uncommitted for your review.


Q:

› Great! Could you move it to a new branch named 'feature/cdc-schema-drift-skill'?


A:

• I’ll create the branch and verify that all three skill files are there and still uncommitted.

• Created and switched to `feature/cdc-schema-drift-skill` from `main`.

All three skill files are preserved, unstaged and uncommitted, ready for your review.


Q:

› Approved, commited. Thanks, very productive session!


A:

• You're welcome! A productive session indeed.

- ✅ Resolved `coin_purchase` schema drift.
- ✅ Updated documentation for all 42 columns.
- ✅ Successfully deployed and replayed Airflow tasks.
- ✅ Created a reusable, multi-table `cdc-schema-drift` skill.

Next time a similar alert appears, we have a tested workflow ready to use.


Q:

› Export today’s session, please


A:

• I’ll use the export-session-dialog skill to find today’s conversation and export it.
