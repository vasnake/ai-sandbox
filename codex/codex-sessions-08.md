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
