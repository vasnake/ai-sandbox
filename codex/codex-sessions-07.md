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

## 2026-12-07 airflow spark-submit

Q:

› Hi, today we will be working on a new task related to 'airflow' subproject. We will be documenting decisions and important information in this file: '.local/MLDE-667-af-spark.md'. All information blocks should have short stable id for future references


A:

• I’ll check the Airflow project guidance and the task notes file, then set up a format with stable IDs for future entries.

• Updated the [MLDE-667 working log](/workspace/data/.local/MLDE-667-af-spark.md) with stable IDs for the reference convention (`LOG-01`), the current Airflow problem (`REQ-01`), and the proposed Spark job lifecycle (`REQ-02`). I’ll assign each new block a unique ID and keep it fixed through edits.


Q:

› OK, now take a look at how we start our spark-submit jobs until today


A:

• I’ll trace how the current Airflow DAGs submit Spark jobs and monitor them, then record the paths I find in the working log.

• The batch DAGs pass an EMR step ID to the sensor. I also found a streaming restart DAG that queries YARN directly, so I’ll record how each path handles job status and retries.

• Airflow starts Spark jobs by adding a step to an existing EMR on EC2 cluster. EMR runs `spark-submit --deploy-mode cluster` through `command-runner.jar`. The submission task returns an **EMR step ID** in XCom, and the batch sensor uses that ID to poll EMR for completion. [Step templates](/workspace/data/airflow/dags/args/__init__.py:85) · [Batch TaskGroup](/workspace/data/airflow/dags/batch/feed/__init__.py:32)

- **Batch failure and timeout.** A sensor retry checks the same step again. A sensor timeout fails the Airflow task and can leave Spark running. The batch path has no YARN application ID handoff, timeout cancellation, or automatic resubmission. [Airflow timeout behavior](https://airflow.apache.org/docs/apache-airflow/2.10.3/core-concepts/tasks.html#timeouts)
- **Streaming restart.** `streaming_emr_restart` already queries YARN directly. It finds running applications by name, kills them by application ID, backs up checkpoints, resubmits through EMR steps, and checks that the expected number of applications are running. [Streaming restart DAG](/workspace/data/airflow/dags/infra/streaming_cluster_restart.py:117)

I recorded the findings as `CUR-01` through `CUR-04` in the [MLDE-667 working log](/workspace/data/.local/MLDE-667-af-spark.md:20). The review covers the repository DAGs and pinned provider code. Live MWAA and EMR settings remain unverified.


Q:

› Yes, correct, thanks. We will not be touching streaming apps, for now I'm only interested in batch spark-submit apps.


A:

• I’ll add the batch-only scope to the working log with its own stable ID.

• Recorded `SCOPE-01` in the [MLDE-667 working log](/workspace/data/.local/MLDE-667-af-spark.md:20). The current scope is batch `spark-submit` applications only.


Q:

› Now, I'm thinking that we don't need 'emr step' functionality for running spark apps. What do you think about that?


A:

• I’ll check what EMR steps currently give the batch jobs and what the repository already supports for submitting directly to the cluster.

• Yes. For batch Spark jobs, I’d favor **direct `spark-submit` on the EMR primary node**, with YARN as the source of truth for application status and Airflow handling timeouts and retries. EMR steps are one way to launch `spark-submit`. SSH or SSM Run Command can also launch it on the cluster. [EMR command runner](https://docs.aws.amazon.com/emr/latest/ReleaseGuide/emr-commandrunner.html) · [AWS Run Command](https://docs.aws.amazon.com/systems-manager/latest/userguide/run-command.html)

The critical case is a submission that reaches YARN just before Airflow loses the response. Give each intended submission a unique YARN tag so Airflow can recover the application ID before retrying. On a job timeout, request cancellation and wait for a terminal YARN state before launching a replacement. [Spark on YARN](https://dist.apache.org/repos/dist/release/spark/docs/3.5.5/running-on-yarn.html)

Direct submission bypasses the current **six-step EMR concurrency limit** and the step logs. I’d pilot it on one batch DAG to verify remote access, launcher log capture, and the intended concurrency. There’s already an SSM helper in the repo, but access to the batch primary node remains unverified. [Batch cluster configuration](/workspace/data/configs/etl/batch/batchEmrCluster.yaml:138) · [SSM helper](/workspace/data/airflow/dags/extentions/ec2/operators.py:302)

Recorded this as a proposal under `OPT-01` through `OPT-03` in the [working log](/workspace/data/.local/MLDE-667-af-spark.md:44).


Q:

› Oh, I forgot about concurrency limit, add it to our recuirements, please


A:

• I’ll add the concurrency limit as its own requirement, using the current batch cluster setting of six.

• Added [REQ-03](/workspace/data/.local/MLDE-667-af-spark.md:20). Each EMR batch cluster gets six concurrent Spark attempts shared across Airflow DAGs, matching the current EMR setting. Additional attempts, including retries, wait for a slot. Each slot is held until the YARN application reaches a terminal state or submission is confirmed to have failed before creating one.


Q:

› OK, great! About SSM helper, where do we use it?


A:

• I’ll trace the SSM helper’s call sites and check which DAGs use them.

• The `clickhouse_backup` DAG used the generic SSM helper to restart ClickHouse and check its containers after an EC2 snapshot. MLDE-627 replaced those calls with `ensure_runtime()`, which still uses SSM Run Command directly. I found zero current callers of the generic helper in the repository. [Generic helper](/workspace/data/airflow/dags/extentions/ec2/operators.py:302) · [Current ClickHouse implementation](/workspace/data/airflow/dags/extentions/ec2/clickhouse_snapshot.py:61)

I recorded this under [CUR-05](/workspace/data/.local/MLDE-667-af-spark.md:60). ClickHouse is the existing SSM example. Access to the batch EMR primary node still needs verification.


Q:

› Interesting. Do you think that using SSM would be better than SSH? We used SSH in ML train dags and it works just fine


A:

• I’ll check how the ML training DAGs configure SSH and what would carry over to the batch EMR primary node.

• I’d start with **SSH** if MWAA can reach and authenticate to the batch EMR primary node over the private network. The ML training DAGs already give us working patterns for remote execution and command output. For Spark, the SSH command would end after submission, and Airflow would use the YARN application ID for monitoring and cancellation. [ALS SSH task](/workspace/data/airflow/dags/batch/feed/__init__.py:89) · [GYML SSH hook](/workspace/data/airflow/dags/batch/gyml/train_tasks/train.py:52)

**SSM is preferable if we want IAM-based access without opening inbound port 22 or distributing SSH keys.** That requires the EMR primary node to be managed by Systems Manager and MWAA to have the relevant IAM permissions. The training DAGs establish that SSH works for their hosts. For EMR, we still need to verify private reachability, credentials, and host identity when the cluster is replaced. [EMR SSH](https://docs.aws.amazon.com/emr/latest/ManagementGuide/emr-connect-master-node-ssh.html) · [AWS Run Command](https://docs.aws.amazon.com/systems-manager/latest/userguide/run-command.html)

I recorded SSH as the preferred starting point in [OPT-04](/workspace/data/.local/MLDE-667-af-spark.md:64).


Q:

› And we could implement it in such a way that allow us to replace it with SSM with ease?


A:

• I’ll add the proposed boundary between remote command execution and the Spark job lifecycle to the working log.

• Yes. Give the batch TaskGroup one small interface for running `spark-submit` on the EMR primary node. Resolve both the private hostname and the EC2 instance ID from `CLUSTER_ID`. SSH uses the hostname, and a future SSM launcher uses the instance ID. Both report the command result or an unknown outcome if the response is lost.

Keep YARN application ID recovery, monitoring, cancellation, retries, and the six-job limit in shared code. Then switching to SSM changes only how the command is delivered. I’d start with one SSH implementation and add SSM when needed.

Recorded this in [OPT-05](/workspace/data/.local/MLDE-667-af-spark.md:70).


Q:

› Actually, it is not a good idea to derive host parameters from CLUSTER_ID each time we want to start spark job. Better to use airflow variables and parameters in constructors in each implementation, don't you think?


A:

• I’ll update the design to pass the target through launcher parameters and check how that fits the existing Airflow configuration patterns.

• Yes. I’d pass each launcher its own constructor parameters. SSH takes an Airflow connection ID and an optional hostname override. SSM takes an EC2 instance ID. Resolve Variable-backed values when the task runs, and keep SSH credentials in the Airflow connection. That removes the per-submission EMR lookup.

When replacing the batch cluster, update the launch target and YARN endpoint together. Record the endpoint alongside each submitted application ID so monitoring and cancellation still reach the original cluster.

Updated [OPT-05](/workspace/data/.local/MLDE-667-af-spark.md:70) and removed the per-submission lookup from the earlier proposals.


Q:

› OK. We will be testing our new spark jobs runner on a dag 'dag_id="games_opensearch"'.


A:

• I’ll check how `games_opensearch` submits Spark jobs and record it as the pilot DAG.

• Recorded `games_opensearch` as the pilot DAG in [PILOT-01](/workspace/data/.local/MLDE-667-af-spark.md:78). The integration point is the `GameRegionCounts` TaskGroup, between the upstream data checks and the S3 success-marker check that gates the OpenSearch update.

The DAG allows one active run and has a 60-minute run timeout. Timeout and retry tests need to fit within that budget, and the shared six-job limit needs a separate concurrent check.


Q:

› I was thinking, could we create our runner as a class with expressive and laconic usage pattern? It would be nice to use it like: '''runner = SparkRunner(*args, **kwargs); af_task = runner.run(spark_job)''' where 'spark_job' is a wrapper for a spark job parameters. By the way, we have only two kinds of spark jobs: scala (jar file, class name), and pyspark, with different sets of parameters.


A:

• I’ll check how the current DAGs build Scala and PySpark commands, then record a compact runner API that covers both.

• Yes. I’d use one `SparkRunner` and two typed job definitions. `runner.run(spark_job)` would return an Airflow `TaskGroup` so the DAG can chain it like the current Spark group.

```python
runner = SparkRunner(launcher=launcher, yarn_endpoint=yarn_endpoint)

spark_job = ScalaSparkJob(
    name="GameRegionCounts",
    jar_path=BATCH_JAR_PATH,
    main_class="com.gameram.batch.games.GameRegionCounts",
    app_args=game_region_counts_args,
)

spark_tasks = runner.run(spark_job)
```

`PySparkJob` would take a Python entry point and optional Python dependencies and environment archives. Both job types would accept Spark submit options separately from application arguments. The runner would handle submission, YARN monitoring, cancellation, retries, and concurrency for both.

I recorded the proposed interface in [API-01](/workspace/data/.local/MLDE-667-af-spark.md:84).


Q:

› So, in the end, we will have class for commands execution on remote host, class as job runner, and a class for job parameters? Am I forgetting something?


A:

• I’ll add the component responsibilities to the working log and note which pieces the DAG needs to construct.

• Yes. From the DAG’s point of view, there are three pieces:

- **Remote launcher** runs the command over SSH or SSM and reports the outcome.
- **`SparkRunner`** builds the Airflow `TaskGroup` and coordinates submission, monitoring, cancellation, and retries.
- **Job definition** holds the parameters for one application, as either `ScalaSparkJob` or `PySparkJob`.

Two responsibilities sit inside the runner: **YARN operations** to find, monitor, and cancel applications, and **shared state** to recover an interrupted submission and enforce the six-job limit across DAGs. The DAG author still only calls `runner.run(spark_job)`.

Recorded this in [API-02](/workspace/data/.local/MLDE-667-af-spark.md:92).


Q:

› Great! Now, lets discuss the problem of timeout. We need one timeout for spark-job, so if it is not terminated in time we kill it. And we need another timeout for the job as a whole. E.g. we have timeout for spark job 5 min, and total job timeout 20 min. In that case if job can't finish in 5 min, we kill it and run again, up to 4 times until total timeout ends? Can we do that in airflow?


A:

• I’ll check Airflow’s timeout and retry behavior, especially what happens to the YARN application when the overall deadline expires.

• Yes. Airflow can run this policy, and I’d have `SparkRunner` enforce both deadlines so it can cancel the YARN application before retrying.

- **5 minutes per attempt.** If the application is still active at the deadline, request a YARN kill and confirm it has stopped before launching a replacement.
- **20 minutes total.** I’d count from when the runner starts, including queueing, retry delays, and cleanup between attempts. Each attempt gets at most five minutes or whatever time remains, whichever is shorter. At 20 minutes, stop launching attempts and cancel any active application. Confirmation can finish after the deadline.
- **Four attempts maximum.** That’s one initial attempt and up to three retries. Keep this cap explicit because fast failures could otherwise allow more than four attempts, while cleanup delays could leave time for fewer.

Airflow’s `execution_timeout` can serve as an outer guard with time reserved for cleanup. The built-in sensor timeout fails the sensor immediately, so the runner needs to own the YARN cancellation and retry logic. [Airflow timeout behavior](https://airflow.apache.org/docs/apache-airflow/2.10.3/core-concepts/tasks.html#timeouts)

Recorded the two deadlines and the proposed clock behavior in [REQ-04](/workspace/data/.local/MLDE-667-af-spark.md:24).


Q:

› Yes, good idea. We can use one timeout for spark app and max. number of retries. No need for total timeout. It should be easy to understand and implement, don't it?


A:

• I’ll simplify the requirement to a per-attempt timeout and a maximum retry count.

• Yes. A per-attempt timeout and a maximum retry count are simpler to configure and implement. With `attempt_timeout=5 minutes` and `max_retries=3`, the runner can make up to four attempts. On timeout, it asks YARN to kill the application and confirms termination before retrying.

Five minutes applies to each attempt from submission, including time in the YARN queue. Waiting for a concurrency slot and confirming cancellation can bring the full run past 20 minutes.

Updated [REQ-04](/workspace/data/.local/MLDE-667-af-spark.md:24) to reflect the simplified policy.


Q:

› Great! Keep in mind that this numbers are just for example. In reality it should be configuration parameters for each job.


A:

• I’ll put both settings on the job definitions and mark the numbers as examples only.

• Each `ScalaSparkJob` and `PySparkJob` will supply its own `attempt_timeout` and `max_retries`. The five-minute timeout and three retries are examples only. Updated [REQ-04](/workspace/data/.local/MLDE-667-af-spark.md:24) and [API-01](/workspace/data/.local/MLDE-667-af-spark.md:90).


Q:

› OK, do we have all the information we need for implementation?


A:

• I’ll check the requirements against `games_opensearch` and identify what we need before coding and before a live pilot.

• **Yes, we have enough to start implementing the runner and its tests.** The API, Scala and PySpark job parameters, SSH launcher, per-job timeout and retries, and `games_opensearch` integration point are defined.

The main design item is **enforcing the six-job limit**. If the pilot shares a cluster with legacy EMR-step DAGs, both paths need to count toward the limit. The runner also needs to keep counting a YARN application if its Airflow worker disappears.

Before a live pilot, we need to confirm MWAA’s SSH access, YARN status and cancellation permissions, the actual `GameRegionCounts` timeout and retry count, and the intended S3 and OpenSearch targets.

Recorded this in [READY-01](/workspace/data/.local/MLDE-667-af-spark.md:104).


Q:

› I was thinking that probably we could relax a little that requirement about 'six-job limit'. YARN scheduler doing a great job queuing our apps. Probably we could just ask yarn about 'count running jobs' before starting our next job. And start it only if number of running jobs less than a threshold. If not, wait 1 minute and try again. On the other hand, do we really need to control this in airflow? Let yarn do its job. What do you think? I'm in doubt


A:

• I’ll check what YARN already enforces and how relying on its queue would affect the per-attempt timeout.

• I’d **let YARN handle queueing and concurrency for the pilot**. A pre-submit count of `RUNNING` apps is useful for monitoring. As a limit, it has a race: two DAGs can both see five running apps and submit at the same time. It also misses apps already queued in `ACCEPTED`. If we later need a hard cap, I’d configure it on the YARN queue shared by the batch jobs. [YARN CapacityScheduler](https://hadoop.apache.org/docs/r3.4.1/hadoop-yarn/hadoop-yarn-site/CapacityScheduler.html)

I’d make one related change: **start the per-attempt timeout when the application reaches `RUNNING`**. Otherwise, a busy cluster could cause Airflow to kill and resubmit an app that was simply waiting its turn. The runner still needs to cancel a queued application if the DAG stops or times out.

I recorded the proposal in [OPT-06](/workspace/data/.local/MLDE-667-af-spark.md:114) and marked the six-job requirement as under review.


Q:

› I think you are right. We always could add complexity later.


A:

• I’ll update the requirements to make YARN responsible for queueing and start the attempt timeout when the application reaches `RUNNING`.

• YARN will handle queueing and concurrency for the pilot. Airflow will submit and track each application by ID, and the per-attempt timeout will start when YARN reports `RUNNING`. Time spent in the queue won’t consume the attempt’s execution budget.

Updated [REQ-03](/workspace/data/.local/MLDE-667-af-spark.md:20) and [REQ-04](/workspace/data/.local/MLDE-667-af-spark.md:24), and recorded the decision in [OPT-06](/workspace/data/.local/MLDE-667-af-spark.md:112).


Q:

› Great! Ready to implement?


A:

• Yes. We’re ready to implement the SSH-backed `SparkRunner`, support Scala and PySpark job definitions, and wire it into `games_opensearch` as the first pilot. YARN will handle queueing, and each job will supply its own attempt timeout and retry count.

Before a live run, we’ll need the MWAA SSH and YARN access settings and the actual timeout and retry values for `GameRegionCounts`. We can build and test the runner locally with simulated SSH and YARN responses in the meantime.


Q:

› I have all this data, except actual timeout for GameRegionCounts. Lets start with 10 minutes and 3 attempts.


A:

• I’ll record the pilot settings as a 10-minute timeout per attempt and three attempts total.

• Recorded in [PILOT-01](/workspace/data/.local/MLDE-667-af-spark.md:84): `GameRegionCounts` gets 10 minutes per attempt and up to three attempts total, so `max_retries=2`. Each attempt’s timer starts when YARN reports `RUNNING`.


Q:

› Yarn acccess you can reuse from the dag that restart streaming apps. SSH connct name will be 'BATCH_EMR_SSH_CONNECTION'.


A:

• I’ll record the SSH connection name and the ResourceManager REST pattern we can reuse from the streaming restart DAG.

• Recorded in [PILOT-02](/workspace/data/.local/MLDE-667-af-spark.md:90). The pilot will use `BATCH_EMR_SSH_CONNECTION` for submission and reuse the streaming restart DAG’s ResourceManager REST pattern for status checks and cancellation, pointed at the configured batch YARN endpoint.


Q:

› And emr cluster master node IP address will be in AF variable 'BATCH_EMR_MASTER_NODE_IP'


A:

• I’ll add that Variable to the pilot configuration as the batch primary node address.

• Updated [PILOT-02](/workspace/data/.local/MLDE-667-af-spark.md:90). The runner will read `BATCH_EMR_MASTER_NODE_IP` at task execution and use it for both the SSH host and the YARN ResourceManager endpoint on port `8088`.


Q:

› Great! Ready?


A:

• Yes. We’re ready to implement `SparkRunner` and wire it into `games_opensearch`. The pilot has its SSH connection, batch primary node Variable, YARN access pattern, and retry policy: 10 minutes per running attempt, up to three attempts total.


Q:

› OK, lets go


A:

• I’ll implement the runner and wire it into `games_opensearch`, then verify the lifecycle with simulated SSH and YARN responses.

• The pilot DAG now builds with the new TaskGroup. I’m checking Airflow’s worker-resume behavior so polling releases the worker and a resumed task can recover the same YARN application.

• The simulated lifecycle tests passed. A local Airflow run also verified that the task persists the application ID, defers, and resumes without submitting a duplicate. I’ll finish the repository checks and record what still needs live verification.

• Implemented the SSH-backed [SparkRunner](/workspace/data/airflow/dags/extentions/spark/runner.py:27) for Scala and PySpark, and wired it into [games_opensearch](/workspace/data/airflow/dags/batch/games/games_opensearch.py:176).

YARN handles queueing. `GameRegionCounts` gets 10 minutes per attempt from the first `RUNNING` observation, with up to three attempts total. The runner confirms cancellation before submitting a replacement and uses the submission tag to recover from an interrupted SSH response.

All 11 targeted tests passed. A local Airflow 2.10.3 smoke test also verified that the DAG parses and the runner defers and resumes without submitting twice. Live MWAA and EMR verification is pending. The full Docker-backed suite was unavailable locally. [Implementation notes](/workspace/data/.local/MLDE-667-af-spark.md:120)


Q:

› docker-based suite? I have docker on my host, I can run tests, just give me commands to run and I send you results


A:

• I’ll check the test fixtures and CI commands so you can run the same suite from your host.

• From the repo root, with Docker running:

```bash
cd airflow
docker info
uv sync --locked --dev
uv pip install --python .venv/bin/python -r tests/requirements-test.txt
uv run --locked --no-sync python -m pytest -ra --tb=short
```

The suite starts its own test containers. [Airflow CI test job](/workspace/data/airflow/.gitlab-ci.yml:12)

To run only the 11 Spark runner tests, use this from `airflow/` after `uv sync`. These tests use simulated SSH and YARN, so they can run without Docker.

```bash
uv run --locked --no-sync python -m unittest tests.dags.test_spark_runner -v
```

Send the final test summary and the first failure traceback if anything fails.


Q:

› results: '''=================================================================================================================== warnings summary ===================================================================================================================
tests/dags/test_clickhouse_native_backup.py::NativeBackupTest::test_manual_two_task_dag_serializes
tests/dags/test_clickhouse_native_backup.py::NativeBackupTest::test_manual_two_task_dag_serializes
  /home/vlk/data/gitlab/gameram/data/airflow/.venv/lib/python3.11/site-packages/flask_sqlalchemy/__init__.py:14: DeprecationWarning: '_app_ctx_stack' is deprecated and will be removed in Flask 2.3.
    from flask import _app_ctx_stack, abort, current_app, request

tests/dags/test_clickhouse_native_backup.py::NativeBackupTest::test_manual_two_task_dag_serializes
  /home/vlk/data/gitlab/gameram/data/airflow/.venv/lib/python3.11/site-packages/flask_appbuilder/models/sqla/__init__.py:105: MovedIn20Warning: Deprecated API features detected! These feature(s) are not compatible with SQLAlchemy 2.0. To prevent incompatible upgrades prior to updating applications, ensure requirements files are pinned to "sqlalchemy<2.0". Set environment variable SQLALCHEMY_WARN_20=1 to show all deprecation warnings.  Set environment variable SQLALCHEMY_SILENCE_UBER_WARNING=1 to silence this message. (Background on SQLAlchemy 2.0 at: https://sqlalche.me/e/b8d9)
    @as_declarative(name="Model", metaclass=ModelDeclarativeMeta)

tests/dags/test_clickhouse_native_backup.py::NativeBackupTest::test_manual_two_task_dag_serializes
  /home/vlk/data/gitlab/gameram/data/airflow/.venv/lib/python3.11/site-packages/flask_appbuilder/filemanager.py:7: DeprecationWarning: '_request_ctx_stack' is deprecated and will be removed in Flask 2.3.
    from flask.globals import _request_ctx_stack

tests/dags/test_clickhouse_native_backup.py::NativeBackupTest::test_manual_two_task_dag_serializes
tests/dags/test_clickhouse_native_backup.py::NativeBackupTest::test_manual_two_task_dag_serializes
  /home/vlk/data/gitlab/gameram/data/airflow/.venv/lib/python3.11/site-packages/flask_appbuilder/filemanager.py:13: DeprecationWarning: '_app_ctx_stack' is deprecated and will be removed in Flask 2.3.
    from flask import _app_ctx_stack

tests/dags/test_clickhouse_native_backup.py::NativeBackupTest::test_manual_two_task_dag_serializes
  /home/vlk/data/gitlab/gameram/data/airflow/.venv/lib/python3.11/site-packages/marshmallow_sqlalchemy/convert.py:17: DeprecationWarning: The '__version__' attribute is deprecated and will be removed in in a future version. Use feature detection or 'importlib.metadata.version("marshmallow")' instead.
    _META_KWARGS_DEPRECATED = Version(ma.__version__) >= Version("3.10.0")

tests/dags/test_clickhouse_native_backup.py::NativeBackupTest::test_manual_two_task_dag_serializes
  /home/vlk/data/gitlab/gameram/data/airflow/.venv/lib/python3.11/site-packages/flask_appbuilder/widgets.py:9: DeprecationWarning: '_request_ctx_stack' is deprecated and will be removed in Flask 2.3.
    from flask.globals import _request_ctx_stack

tests/dags/test_clickhouse_native_backup.py::NativeBackupTest::test_manual_two_task_dag_serializes
  /home/vlk/data/gitlab/gameram/data/airflow/.venv/lib/python3.11/site-packages/cosmos/plugin/__init__.py:215: RemovedInAirflow3Warning: The 'has_access' decorator is deprecated. Please use one of the decorator `has_access_*`defined in airflow/www/auth.py instead.
    @has_access(MENU_ACCESS_PERMISSIONS)

tests/dags/test_clickhouse_native_backup.py::NativeBackupTest::test_manual_two_task_dag_serializes
tests/dags/test_clickhouse_native_backup.py::NativeBackupTest::test_manual_two_task_dag_serializes
  /home/vlk/data/gitlab/gameram/data/airflow/.venv/lib/python3.11/site-packages/connexion/decorators/validation.py:16: DeprecationWarning: Accessing jsonschema.draft4_format_checker is deprecated and will be removed in a future release. Instead, use the FORMAT_CHECKER attribute on the corresponding Validator.
    from jsonschema import Draft4Validator, ValidationError, draft4_format_checker

tests/dags/test_clickhouse_native_backup.py::NativeBackupTest::test_manual_two_task_dag_serializes
tests/dags/test_clickhouse_native_backup.py::NativeBackupTest::test_manual_two_task_dag_serializes
  /home/vlk/data/gitlab/gameram/data/airflow/.venv/lib/python3.11/site-packages/connexion/json_schema.py:16: DeprecationWarning: jsonschema.RefResolver is deprecated as of v4.18.0, in favor of the https://github.com/python-jsonschema/referencing library, which provides more compliant referencing behavior as well as more flexible APIs for customization. A future release will remove RefResolver. Please file a feature request (on referencing) if you are missing an API for the kind of customization you need.
    from jsonschema import Draft4Validator, RefResolver

tests/dags/test_clickhouse_native_backup.py::NativeBackupTest::test_manual_two_task_dag_serializes
  /home/vlk/data/gitlab/gameram/data/airflow/.venv/lib/python3.11/site-packages/connexion/json_schema.py:17: DeprecationWarning: jsonschema.exceptions.RefResolutionError is deprecated as of version 4.18.0. If you wish to catch potential reference resolution errors, directly catch referencing.exceptions.Unresolvable.
    from jsonschema.exceptions import RefResolutionError, ValidationError  # noqa

tests/dags/test_clickhouse_native_backup.py::NativeBackupTest::test_manual_two_task_dag_serializes
  /home/vlk/data/gitlab/gameram/data/airflow/.venv/lib/python3.11/site-packages/cosmos/plugin/__init__.py:222: RemovedInAirflow3Warning: The 'has_access' decorator is deprecated. Please use one of the decorator `has_access_*`defined in airflow/www/auth.py instead.
    @has_access(MENU_ACCESS_PERMISSIONS)

tests/dags/test_clickhouse_native_backup.py::NativeBackupTest::test_manual_two_task_dag_serializes
  /home/vlk/data/gitlab/gameram/data/airflow/.venv/lib/python3.11/site-packages/cosmos/plugin/__init__.py:237: RemovedInAirflow3Warning: The 'has_access' decorator is deprecated. Please use one of the decorator `has_access_*`defined in airflow/www/auth.py instead.
    @has_access(MENU_ACCESS_PERMISSIONS)

tests/dags/test_clickhouse_native_backup.py::NativeBackupTest::test_manual_two_task_dag_serializes
  /home/vlk/data/gitlab/gameram/data/airflow/.venv/lib/python3.11/site-packages/cosmos/plugin/__init__.py:249: RemovedInAirflow3Warning: The 'has_access' decorator is deprecated. Please use one of the decorator `has_access_*`defined in airflow/www/auth.py instead.
    @has_access(MENU_ACCESS_PERMISSIONS)

-- Docs: https://docs.pytest.org/en/stable/how-to/capture-warnings.html
========================================================================================================== 132 passed, 17 warnings in 52.10s ============'''


A:

• The full suite passed. I’ll add the host result to the implementation notes.

• The full Airflow suite passed: **132 tests in 52.10 seconds**. All 17 warnings were dependency deprecations from the ClickHouse backup DAG serialization test.

Recorded the result in [VAL-01](/workspace/data/.local/MLDE-667-af-spark.md:126). The live `games_opensearch` pilot on MWAA and EMR is still pending.


Q:

› Now I'll work on code review, I'll be back with results


A:

• Sounds good. I’ll wait for your review findings.


Q:

› Sorry, I have to run now, will continue tomorrow.


A:

• No problem. We can pick up with your code review tomorrow.


Q:

› Export today’s session, please


A:

• I’ll use the export-session-dialog skill to save today’s conversation as a Markdown transcript.

## 2026-12-08 airflow spark-submit

Q:

› Hi, where were we?


A:

• We’re at **code review for MLDE-667**. The batch `SparkRunner` is implemented and wired into the `games_opensearch` pilot. It submits over SSH, lets YARN handle queueing, and gives `GameRegionCounts` up to three attempts with a 10-minute timeout starting when the runner first sees `RUNNING`. [Pilot DAG](/workspace/data/airflow/dags/batch/games/games_opensearch.py:176)

Your full Airflow test run passed with **132 tests**. You were about to review the code. The live MWAA/EMR pilot is still pending. [Working notes](/workspace/data/.local/MLDE-667-af-spark.md:120)


Q:

› Yes, exactly. Well, I've finished review and left some commentaries about things I don't understand and/or think should be done differently. Take a look and lets solve them one-by-one, OK?


A:

• I’ll locate your review comments and start with the first one.

• Resolved the first review comment. `_cancel_failed_task` now runs YARN cleanup only when the callback context contains a `_SparkRunOperator`. I verified the callback with a Spark task, an unrelated task, and a missing task. All 11 Spark runner tests passed. [Code](/workspace/data/airflow/dags/extentions/spark/runner.py:26) · [REV-01](/workspace/data/.local/MLDE-667-af-spark.md:130)

Next is how to resolve the YARN host once per DAG run and share it across Spark jobs.


Q:

› I meant 'find next note, show it to me and ask about meaning and details, if unclear or solution could have different options'


A:

• The next note is on host discovery in [runner.py](/workspace/data/airflow/dags/extentions/spark/runner.py:63):

> TODO: as long as we using extra task to decode variable name to host address, we can use CLUSTER_ID variable to get master host address from EMR, like in streaming.

The adjacent notes suggest resolving the host once per DAG run and passing it to every Spark job. I’d put that task in the DAG and pass its output to `SparkRunner`, so the runner only needs a host address.

Should that task look up the EMR primary node from `CLUSTER_ID` once per DAG run, or read `BATCH_EMR_MASTER_NODE_IP` once per DAG run? Both share the result across jobs. The EMR lookup also picks up primary-node changes automatically.


Q:

› When I introduce BATCH_EMR_MASTER_NODE_IP variable, I was hoping that will simplify DAG operations. But it did not. We starting env. discovering task anyway. In that case we could reuse solution from streaming restart dag and use CLUSTER_ID variable to discover master host ip, we don't need BATCH_EMR_MASTER_NODE_IP at all. Am I missing something?


A:

• I’ll check the streaming lookup and how sharing its result would affect submission recovery.

• Yes. A single discovery task can use `CLUSTER_ID` to look up the running EMR primary node and pass its private IP to every `SparkRunner` in that DAG run. That removes `BATCH_EMR_MASTER_NODE_IP` and keeps EMR discovery in the DAG. We can follow the streaming restart lookup, which already calls `ListInstances` and filters for a running primary node. [Streaming lookup](/workspace/data/airflow/dags/infra/streaming_cluster_restart.py:170)

Two details matter: MWAA needs `elasticmapreduce:ListInstances` access to the batch cluster, and each Spark job still needs its own recovery state. Today that state lives on the per-job discovery task. If we share the discovery task, we should store each job’s state under a key scoped to its full Airflow task ID and keep the original IP with the attempt. That way cleanup can still reach the cluster where the job was submitted. [Current recovery state](/workspace/data/airflow/dags/extentions/spark/runner.py:145)


Q:

› OK, we should note access requirements for later, when we discuss deployment requirements. About recovery state for attempts, do we really need some extra task for each spark job for saving info there? Or some other ways exists?


A:

• I’ll note the EMR permission for deployment and check which state Airflow keeps across deferrals and retries.

• We can drop the extra task per Spark job. I’d use the **one discovery task per DAG run** to hold both the resolved host and a separate XCom entry for each job’s recovery state. Key each entry by the runner’s full Airflow task ID so multiple Spark jobs can share discovery safely. Each runner writes its submission tag before launching, then records the application ID and deadline as they become known.

Airflow clears a task’s own XComs when it retries. Deferral arguments survive normal polling, but they don’t cover a worker dying after SSH submission and before the task defers. Storing recovery state under the discovery task covers that window with the state storage we already use. [Airflow XCom retries](https://airflow.apache.org/docs/apache-airflow/2.10.3/core-concepts/xcoms.html) · [Airflow deferral](https://airflow.apache.org/docs/apache-airflow/2.10.3/authoring-and-scheduling/deferring.html#triggering-deferral)

I recorded `ListInstances` permission, SSH reachability, and YARN access in [DEP-01](/workspace/data/.local/MLDE-667-af-spark.md:134).


Q:

› If we saving a few concurrent spark jobs state in one task xcom, is it possible to get a race condition?


A:

• I’ll check how Airflow writes XCom entries and what happens when two Spark jobs update the same discovery task’s XComs.

• Yes, if two jobs write the **same XCom key**. A shared dictionary would be vulnerable: both jobs could read the old value, update their own entry, and then one write would overwrite the other.

Use **one XCom key per runner task instance**, based on its full task ID and its map index if mapped. Airflow 2.10.3 replaces only the matching key, so concurrent jobs with distinct keys won’t overwrite each other. [Airflow XCom implementation](/workspace/data/airflow/.venv/lib/python3.11/site-packages/airflow/models/xcom.py:258)

The remaining risk is rerunning the discovery task while Spark jobs are active. Airflow clears that task’s XComs before rerunning it, which can erase all the recovery records. If we need to support rediscovery mid-run, I’d store recovery state separately. [REV-02](/workspace/data/.local/MLDE-667-af-spark.md:138)


Q:

› OK, probably the best solution for that would be one synthetic lightweight task for each spark job. Something like 'spark_job_state_task'. Any objections?


A:

• I’ll check how an empty task would behave as the state owner, including when someone clears tasks for a rerun.

• I’d use a lightweight `spark_job_state` task inside each Spark TaskGroup. Each job gets its own recovery record, and the DAG can still discover the EMR primary IP once and share it across jobs.

One detail matters for manual reruns. Airflow marks a plain `EmptyOperator` successful without executing it, so clearing and rerunning it leaves the old XCom in place. I’d use a tiny TaskFlow task so clearing a **completed** Spark TaskGroup starts a fresh submission, while retrying the runner task alone resumes the recorded attempt. [Scheduler behavior](/workspace/data/airflow/.venv/lib/python3.11/site-packages/airflow/models/dagrun.py:1568)

Does that match how you’d expect manual reruns to work? I recorded the design in [REV-03](/workspace/data/.local/MLDE-667-af-spark.md:142).


Q:

› Yes, but we have to document this nuance in code and dag docstring.


A:

• I’ll add the shared EMR discovery task and a separate state task for each Spark job, then document how clearing the runner or the whole TaskGroup affects recovery.

• Implemented shared EMR discovery from `CLUSTER_ID` and a separate `spark_job_state` task for each Spark job. The rerun behavior is documented in both the [state task](/workspace/data/airflow/dags/extentions/spark/runner.py:60) and the [DAG docstring](/workspace/data/airflow/dags/batch/games/games_opensearch.py:175).

- Clear only `run_spark_job` to reuse the recorded attempt.
- After the YARN application has ended, clear the whole Spark TaskGroup to reset its state and submit a fresh application.

All 12 targeted tests passed. A local Airflow run with simulated services verified both clearing paths. [REV-03](/workspace/data/.local/MLDE-667-af-spark.md:142)

The next review note asks whether the fixed `run_spark_job` task ID is safe when a DAG has multiple Spark jobs. [Review comment](/workspace/data/airflow/dags/extentions/spark/runner.py:72)


Q:

› OK, is it? If we have a few spark jobs in one dag?


A:

• I’ll verify the generated task IDs for different Spark jobs and for two uses of the same job.

• Yes. Airflow prefixes each child task ID with its TaskGroup ID, so a DAG can have both `spark_First__tg.run_spark_job` and `spark_Second__tg.run_spark_job`. If you add the same job twice, give each call a distinct `group_id`.

I verified both cases and documented the rule in the [runner API](/workspace/data/airflow/dags/extentions/spark/runner.py:50).

The next review note proposes renaming `max_retries` to `max_attempts` to distinguish Spark submissions from Airflow task retries. [Review comment](/workspace/data/airflow/dags/extentions/spark/runner.py:83)


Q:

› OK, do you have any objections to this proposal? Would it be better or it will bring unexpected complexity?


A:

• I’d rename it to `max_attempts`. It makes the pilot configuration read directly: `max_attempts=3` means up to three Spark submissions, including the first. Airflow’s `retries=1` remains a separate setting for recovering the runner task.

The change is small. Attempt numbering already starts at 1, so we can compare it directly with `max_attempts` and require a minimum of 1. The pilot moves from `max_retries=2` to `max_attempts=3` with the same behavior.


Q:

› Super, do it please


A:

• I’ll rename the Spark job setting to `max_attempts` and verify that the pilot still submits at most three times.

• Renamed the Spark job setting to `max_attempts`. It includes the initial submission, so `GameRegionCounts` uses `max_attempts=3`. All 13 runner tests passed, including the one-attempt and three-attempt limits. [Pilot configuration](/workspace/data/airflow/dags/batch/games/games_opensearch.py:220) · [REV-05](/workspace/data/.local/MLDE-667-af-spark.md:152)

The next review notes ask what Airflow’s `retries=1` and `retry_delay=30 seconds` do and whether their names should be clearer. [Review comments](/workspace/data/airflow/dags/extentions/spark/runner.py:85)


Q:

› Yes, I don't really understand, how it affects our operator, and why you selected those values?


A:

• I’ll trace which failures reach Airflow’s retry logic and which ones the Spark runner handles itself.

• `retries=1` gives Airflow one chance to restart `run_spark_job` after a retryable task failure, such as a worker dying. `retry_delay=30 seconds` is how long Airflow waits before that retry becomes eligible. The restarted operator reads `spark_job_state` and resumes tracking the recorded YARN application or looks it up by submission tag. [Runner code](/workspace/data/airflow/dags/extentions/spark/runner.py:153) · [Airflow worker failure behavior](https://airflow.apache.org/docs/apache-airflow/2.10.3/core-concepts/tasks.html#zombie-undead-tasks)

Spark failures and timeouts follow `max_attempts`. Once that limit is exhausted, the runner raises `AirflowFailException`, which bypasses Airflow’s task retry. [Runner code](/workspace/data/airflow/dags/extentions/spark/runner.py:330) · [Airflow exceptions](https://airflow.apache.org/docs/apache-airflow/2.10.3/core-concepts/tasks.html#special-exceptions)

I picked **one retry** to give a worker interruption one recovery chance. **30 seconds** was a starting value to give a transient failure time to clear. We have no measurements behind that delay. I’d keep both for the pilot and explain their purpose in a comment beside the standard Airflow arguments.


Q:

› OK, agree. Probably we should add to class docstring a description, where we separate airflow parameters from our custom parameters


A:

• I’ll add that distinction to the operator docstring and explain the retry settings where they’re passed to Airflow.

• Updated the [operator docstring](/workspace/data/airflow/dags/extentions/spark/runner.py:109) to distinguish Airflow’s task recovery settings from the runner’s Spark attempt settings. It explains when the single Airflow retry and its 30-second delay apply, and how the restarted task uses the saved attempt. All 13 runner tests passed. [REV-06](/workspace/data/.local/MLDE-667-af-spark.md:156)

The next review note asks what `lookup_deadline` means and how it affects the Spark job lifecycle. [Review comment](/workspace/data/airflow/dags/extentions/spark/runner.py:99)


Q:

› Yes, this definetely required some documentation and single point of definition. As I understand it, it depends on yarn queue load/overload and should be selected carefully. And what happened when lookup timeout run out?


A:

• I’ll check when the lookup window starts and what the runner does if YARN still has no matching application when it expires.

• The **three-minute lookup window** starts before SSH submission and covers the time until YARN can report the application. An app in `ACCEPTED` already satisfies the lookup. Queue length alone doesn’t drive this setting, though an overloaded ResourceManager can delay visibility. The duration is defined in one place. [Timeout definition](/workspace/data/airflow/dags/extentions/spark/runner.py:24)

If a lookup returns no application after the deadline:

- A known nonzero `spark-submit` exit with no captured application ID counts as a failed Spark attempt. The runner tries again if `max_attempts` allows it.
- Otherwise, the task fails with the application ID or submission tag. It launches no replacement because the original application could still exist. [Expiry handling](/workspace/data/airflow/dags/extentions/spark/runner.py:293)

A transient YARN request error currently postpones the deadline check, so an outage can extend polling beyond three minutes. I documented that in [REV-07](/workspace/data/.local/MLDE-667-af-spark.md:160). All 13 runner tests passed.

Should three minutes also be a hard deadline when YARN is unreachable, or should the runner keep polling for recovery?


Q:

› I think that 3 min. is not enough and it should be 15 minutes. In that case we could make it a hard deadline.


A:

• I’ll set the lookup window to 15 minutes and make it a hard cutoff for unresolved submissions, including when YARN is unreachable.

• Set the submission lookup window to **15 minutes**, starting before SSH submission. A YARN report in `ACCEPTED` satisfies the lookup. If the application is still unresolved at the cutoff, the runner stops scheduling lookup polls, even when YARN is unreachable. The final result can arrive later if Airflow is delayed or a REST request is in flight. [Timeout definition](/workspace/data/airflow/dags/extentions/spark/runner.py:24) · [REV-07](/workspace/data/.local/MLDE-667-af-spark.md:160)

All **16 runner tests passed**, including the outage and late-visibility cases.

The next review note asks about the separate Spark execution `deadline`. [Review comment](/workspace/data/airflow/dags/extentions/spark/runner.py:104)


Q:

› wait a sec, I'm still in 'lookup deadline'. We need explanatory documentation, probably in form of a comment for line where it defined


A:

• I’ll add the explanation beside the timeout constant and clarify what `lookup_deadline=None` means in the saved attempt.

• Added comments at the [15-minute timeout constant](/workspace/data/airflow/dags/extentions/spark/runner.py:22) and the [saved `lookup_deadline` field](/workspace/data/airflow/dags/extentions/spark/runner.py:104). They explain when the clock starts, why `ACCEPTED` satisfies the lookup, what happens at expiry, and when the saved deadline becomes `None`.


Q:

› OK, about execution deadline, probably 'exec_deadline' would be better; and we need to explain, what is it and why it could be None


A:

• I’ll rename the field to `exec_deadline` and document when it’s set and why it can be `None`. I’ll also keep the runner able to read attempts saved under the old field name.

• Renamed the field to [`exec_deadline`](/workspace/data/airflow/dags/extentions/spark/runner.py:107). The comment explains that the first `RUNNING` report starts the execution clock. The field is `None` while the application is queued, and it can stay `None` if the first observed state is already terminal.

Saved attempts using the old `deadline` field retain their original cutoff. All 17 runner tests passed. [REV-08](/workspace/data/.local/MLDE-667-af-spark.md:166)

The next review note asks for a lifecycle overview in the operator docstring. [Review comment](/workspace/data/airflow/dags/extentions/spark/runner.py:132)


Q:

› why do we need using the old 'deadline'? we didn't run anything yet


A:

• Since the runner has never been deployed, I’ll remove the compatibility code for old XCom records and its test.

• We don’t need it. I added compatibility for records that don’t exist. I removed that code and its test. The runner now uses only `exec_deadline`, and all 16 remaining tests passed. [REV-08](/workspace/data/.local/MLDE-667-af-spark.md:166)


Q:

› yes, I see. We working on better naming already, but working flow is undocumented yet. We need terse but readable overwiew of a lifecycle and what airflow tools do we use to implement it


A:

• I’ll add a short lifecycle walkthrough to the operator docstring, with the Airflow mechanism used at each step.

• Added a short [lifecycle overview](/workspace/data/airflow/dags/extentions/spark/runner.py:115) covering submission, YARN lookup, polling, timeout, cancellation, and replacement. It explains how the runner uses XCom to preserve state, `DateTimeTrigger` to release the worker between polls, and Airflow callbacks for cleanup.

All 16 runner tests passed. [REV-09](/workspace/data/.local/MLDE-667-af-spark.md:170)


Q:

› good, thanks. Next note?


A:

• I’ll locate the next comment and check how Airflow handles the two entry points it mentions.

• The next note asks why `execute()` and `execute_complete()` both call `_advance()`. [Review comment](/workspace/data/airflow/dags/extentions/spark/runner.py:211)

Airflow calls `execute()` when the task starts and calls the method we name in `defer()` when the timer fires. We chose `execute_complete()` for that second callback. In our runner, both paths reload the same XCom state and continue the same lifecycle.

Airflow 2.10.3 supports using `execute()` for both paths if it accepts `event=None`. I’d use one entry point here because the timer event carries no information the runner needs. Shall we collapse the two methods? [Airflow deferral docs](https://airflow.apache.org/docs/apache-airflow/2.10.3/authoring-and-scheduling/deferring.html#triggering-deferral)


Q:

› OK, I got it. Well, semantically it is different methods, inhereted 'execute' and timer triggered 'next_iteration' of some sort. Could we call 'execute' from 'next_iteration'?


A:

• I’ll check how Airflow treats a direct call to `execute()` from a timer callback.

• We could, but I’d keep the two entry points and have both call `_advance()`. Airflow 2.10.3 wraps `execute()` with a guard. Calling it directly from the timer callback can trigger a warning or raise an exception, because Airflow supplies the execution marker only when it invokes `execute()` itself. [Airflow guard](/workspace/data/airflow/.venv/lib/python3.11/site-packages/airflow/models/baseoperator.py:385) · [Task dispatch](/workspace/data/airflow/.venv/lib/python3.11/site-packages/airflow/models/taskinstance.py:710)

I’d rename `execute_complete()` to `resume_polling()`. That makes the distinction clear: Airflow starts the task through `execute()`, and the timer resumes it through `resume_polling()`. Both advance the same saved attempt.


Q:

› Excellent! resume_polling it is


A:

• I’ll rename the timer callback to `resume_polling()` and keep `_advance()` shared by both entry points.

• Renamed the timer callback to [`resume_polling()`](/workspace/data/airflow/dags/extentions/spark/runner.py:211). Both Airflow entry points call `_advance()`. All 16 runner tests passed, including callback dispatch through Airflow. [REV-10](/workspace/data/.local/MLDE-667-af-spark.md:174)

The next note asks where the runner checks the execution timeout and cancels the application. [Review comment](/workspace/data/airflow/dags/extentions/spark/runner.py:224)


Q:

› yes, I see. It is the consequence of splitting logic to poll and advance functions. Probably the docstring for both functions should solve the issue. Docstring should describe the scope of the function and its responsibility


A:

• I’ll document the split where it matters. `_advance()` decides whether to submit or resume, and `_poll()` handles YARN status, execution timeout, and cancellation.

• Added docstrings for [`_advance()`](/workspace/data/airflow/dags/extentions/spark/runner.py:215) and [`_poll()`](/workspace/data/airflow/dags/extentions/spark/runner.py:308). `_advance()` decides whether to resume the saved attempt or submit a new one. `_poll()` reads YARN status, checks the deadlines, and handles cancellation and terminal outcomes. All 16 runner tests passed.

The next note proposes renaming `number` to `attempt_number`. [Review comment](/workspace/data/airflow/dags/extentions/spark/runner.py:231)


Q:

› Yes, I assume you don't mind?


A:

• I’ll use `attempt_number` throughout the runner and its saved state.

• Renamed `number` to `attempt_number` in the runner and its saved XCom state. The first attempt is `1`. All 16 runner tests passed. [REV-12](/workspace/data/.local/MLDE-667-af-spark.md:182)

The next note asks why `_advance()` handles ResourceManager request errors instead of `_poll()`. [Review comment](/workspace/data/airflow/dags/extentions/spark/runner.py:239)


Q:

› Yes, it seems strange, to catch requests errors in place where no requests used. What do you think, how we could do it better?


A:

• I’d move the handler into `_poll()` and catch `requests.RequestException` around the two places that call YARN: the application lookup and the cancellation request. Both can use one small handler for the existing policy: defer on a transient error, enforce the lookup deadline while the submission is unresolved, and fail on a permanent HTTP error.

That gives `_advance()` one job: load the saved attempt, decide whether to submit, and call `_poll()`. It also keeps the cancellation case visible in the code. If a kill request fails temporarily, the runner polls the same application again and waits for a terminal state before submitting a replacement.


Q:

› lets try it


A:

• I’ll move request error handling into `_poll()` and verify that a temporary cancellation failure keeps the runner on the same application.

• Moved ResourceManager error handling into [`_poll()`](/workspace/data/airflow/dags/extentions/spark/runner.py:291), beside the lookup and cancellation calls. All 16 runner tests passed. The cancellation test now verifies that a temporary error keeps the same attempt and that a replacement waits for YARN to report termination. [REV-13](/workspace/data/.local/MLDE-667-af-spark.md:186)

The next note asks to log the full Spark submission command and its target host. [Review comment](/workspace/data/airflow/dags/extentions/spark/runner.py:259)


Q:

› Yes, I think we should have in logs an exact text of running command. We don't pass any secrets in arguments, so is is safe


A:

• I’ll add the submission host to the runner log and check where the exact SSH command is recorded.

• The submission log now includes the host, attempt number, and tag. Airflow’s SSH hook logs the exact command at INFO, and the launcher logs it alongside the host at DEBUG. The logged command includes the rendered and quoted arguments and the `timeout` wrapper. All 16 runner tests passed. [SSH launcher](/workspace/data/airflow/dags/extentions/spark/remote.py:48) · [REV-14](/workspace/data/.local/MLDE-667-af-spark.md:190)

The next note asks how to make `--master yarn` and `--deploy-mode cluster` explicit to callers. [Review comment](/workspace/data/airflow/dags/extentions/spark/runner.py:262)


Q:

› OK, this parameters define mode for all spark jobs controlled by this runner. It is important, because user could expect different mode. So, I think we shold explicitly document this mode and make it perfectly clear for user.


A:

• I’ll document YARN cluster mode in the public `SparkRunner` API and the pilot DAG docstring.

• Documented the deployment mode in the [public `SparkRunner` API](/workspace/data/airflow/dags/extentions/spark/runner.py:47) and the [pilot DAG](/workspace/data/airflow/dags/batch/games/games_opensearch.py:171). Every Scala and PySpark job uses `--master yarn --deploy-mode cluster`, so the Spark driver runs in the YARN cluster. All 16 runner tests passed. [REV-15](/workspace/data/.local/MLDE-667-af-spark.md:194)


Q:

› Maybe we should reflect this mode in the name of the runner?


A:

• Yes. I’d name it `YarnClusterSparkRunner`. That makes both fixed settings visible at the call site: YARN as the cluster manager and `cluster` as the deploy mode. The name still works with either SSH or SSM as the launcher.


Q:

› Agree, and actual runner also should be renamed


A:

• I’ll rename the public builder and the Airflow operator to reflect YARN cluster mode, then update their callers and tests.

• Renamed the public builder to `YarnClusterSparkRunner` and the Airflow operator to `_YarnClusterSparkOperator`. Updated the pilot DAG, cleanup callbacks, and tests. The DAG parsed and serialized successfully, and all 16 runner tests passed. [Runner](/workspace/data/airflow/dags/extentions/spark/runner.py:50) · [REV-16](/workspace/data/.local/MLDE-667-af-spark.md:198)


Q:

› Great! Next note?


A:

• I’ll locate the next comment and check which control-flow exits it refers to.

• The next note asks how to make `_poll()`’s early exits easier to see. [Review comment](/workspace/data/airflow/dags/extentions/spark/runner.py:310)

I’d rename `_wait()` to `_defer_until_next_poll()` and `_fail_attempt()` to `_retry_or_fail_attempt()`. Both already have `NoReturn` annotations. The names would make it clear at the call site that control leaves `_poll()`. A short comment at the cancellation branch can explain that the next poll checks whether YARN has confirmed termination.

Does that address the concern, or would you prefer a change to the control flow itself?


Q:

› I'm not sure how we could change a flow, to make it more readable. But I agree with your proposal, and also we should mark each implicit exit point by appropriate comment


A:

• I’ll rename the helpers and add a short comment at each implicit exit explaining why it defers or fails the task.

• Renamed the helpers to `_defer_until_next_poll()` and `_retry_or_fail_attempt()`. Added comments at each implicit exit explaining what causes deferral, replacement, or task failure. All 16 runner tests passed. [Polling code](/workspace/data/airflow/dags/extentions/spark/runner.py:303) · [REV-17](/workspace/data/.local/MLDE-667-af-spark.md:202)

The next note asks to log the raw SSH exit code and the last 1,024 characters of stdout and stderr. [Review comment](/workspace/data/airflow/dags/extentions/spark/remote.py:64)


Q:

› yes, we should do that for observability


A:

• I’ll log the raw SSH exit code before normalization and add the last 1,024 characters of each output stream at debug level.

• The SSH launcher now logs the raw exit code at INFO and the last 1,024 characters of stdout and stderr at DEBUG. The runner still receives the full output for YARN application ID detection. All 16 runner tests passed. [SSH launcher](/workspace/data/airflow/dags/extentions/spark/remote.py:64) · [REV-18](/workspace/data/.local/MLDE-667-af-spark.md:206)

The next note asks what the exit codes treated as an unknown submission outcome mean. [Review comment](/workspace/data/airflow/dags/extentions/spark/remote.py:76)


Q:

› Yes, magic numbers should be explained, using comments nearby


A:

• I’ll verify the exit-code conventions and document why the launcher treats each case as an uncertain submission.

• Documented the exit codes beside the check. `-1` means the SSH server supplied no exit status, `124` means GNU `timeout` expired, and `128+` covers possible signal exits, including the conventional SSH error code `255`. In these cases YARN may already have accepted the application. All 16 runner tests passed. [Code](/workspace/data/airflow/dags/extentions/spark/remote.py:75) · [REV-19](/workspace/data/.local/MLDE-667-af-spark.md:210)

The next note asks why the YARN client divides `finishedTime` by 1,000. [Review comment](/workspace/data/airflow/dags/extentions/spark/yarn.py:18)


Q:

› yes, again magic number. We should explain why is that


A:

• I’ll check the units in YARN’s response and document the conversion beside the code.

• Added a comment explaining that YARN returns `finishedTime` in epoch milliseconds, so dividing by 1,000 puts it in the same units as `exec_deadline`. Zero becomes `None` because the application hasn’t finished. All 16 runner tests passed. [Code](/workspace/data/airflow/dags/extentions/spark/yarn.py:18) · [YARN REST API](https://hadoop.apache.org/docs/r3.4.1/hadoop-yarn/hadoop-yarn-site/ResourceManagerRest.html#Cluster_Application_API)

The next note asks why the YARN client wraps some hosts in square brackets. [Review comment](/workspace/data/airflow/dags/extentions/spark/yarn.py:33)


Q:

› yes, interesting question, why? On the other hand probably we could simplify it, given that we recieve host from emr description, which is normalized already, probably


A:

• I’ll check what EMR returns and whether a normalized address still needs brackets in the YARN URL.

• The brackets are required for an IPv6 literal in a URL. Even if EMR returns a normalized address such as `2001:db8::1`, the YARN URL must use `http://[2001:db8::1]:8088`. IPv4 addresses and DNS names go in as-is. [RFC 3986, host syntax](https://www.rfc-editor.org/rfc/rfc3986.html#section-3.2.2)

I’d keep the one-line conversion and document that `YarnClient` takes a bare hostname or IP address. That fits the earlier decision to keep the runner independent of EMR discovery. We could simplify it further if we want to explicitly limit the client to IPv4 and DNS names.


Q:

› IP6, thats why, got it.


A:

• I’ll replace the review TODO with a comment explaining the IPv6 URL syntax.

• Added the IPv6 explanation beside the [URL construction](/workspace/data/airflow/dags/extentions/spark/yarn.py:32) and verified that IPv4 addresses, DNS names, and IPv6 addresses all parse with port `8088`.

The next note proposes making the YARN HTTP request timeout configurable. [Review comment](/workspace/data/airflow/dags/extentions/spark/yarn.py:40)


Q:

› yes, less hardcoding, more parameters


A:

• I’ll add one configurable YARN HTTP timeout for lookup, status checks, and cancellation, with a 10-second default.

• Added `yarn_request_timeout` to `YarnClusterSparkRunner`, with a 10-second default. The same setting applies to application lookup, status checks, and cancellation, including cleanup. All 16 runner tests passed. [Runner configuration](/workspace/data/airflow/dags/extentions/spark/runner.py:50) · [REV-22](/workspace/data/.local/MLDE-667-af-spark.md:222)

The next note asks to log the applications found when more than one matches a submission tag. [Review comment](/workspace/data/airflow/dags/extentions/spark/yarn.py:51)


Q:

› yes, we could add that info into error data


A:

• I’ll add the matching application IDs and YARN states to the duplicate-tag error.

• The duplicate-tag error now includes the submission tag and every matching application’s ID and YARN state. All 17 runner tests passed. [YARN lookup](/workspace/data/airflow/dags/extentions/spark/yarn.py:39) · [REV-23](/workspace/data/.local/MLDE-667-af-spark.md:226)

The next note asks why an HTTP 404 from YARN is treated as “application not found.” [Review comment](/workspace/data/airflow/dags/extentions/spark/yarn.py:61)


Q:

› probably reference to yarn api would suffice


A:

• I’ll find the YARN API reference that documents this endpoint’s 404 response and link it beside the check.

• Added the [YARN REST API example](https://hadoop.apache.org/docs/r3.4.1/hadoop-yarn/hadoop-yarn-site/WebServicesIntro.html#JSON_response_with_Error_response) beside the [404 check](/workspace/data/airflow/dags/extentions/spark/yarn.py:59). It shows that the ResourceManager returns HTTP 404 for an unknown application ID.

That closes the last inline review comment. All 17 runner tests passed. [REV-24](/workspace/data/.local/MLDE-667-af-spark.md:230)


Q:

› Perfect, thanks! Tomorrow we start E2E testing, looking forward to it


A:

• Tomorrow we’ll start end-to-end testing with `games_opensearch`. The code review is complete, and all 17 runner tests passed. See you then!


Q:

› Export today’s session, please


A:

• I’ll use the export-session-dialog skill to save today’s conversation as a Markdown transcript.

## 2026-12-09 airflow spark-submit

Q:

› Hi, ready to continue?


A:

• Yes. We’re ready for end-to-end testing of `games_opensearch` on MWAA and EMR. The review is complete, and all 17 runner tests passed. First up is verifying that MWAA can discover the batch EMR primary node, connect over SSH, and query YARN. [Deployment notes](/workspace/data/.local/MLDE-667-af-spark.md:134)


Q:

› Actually, before we dive into testing, I want to discuss with you a few nuances.


A:

• Sure. Let’s go through them one at a time before starting end-to-end testing. What’s the first nuance?


Q:

› Lets check that all queries to yarn are logged: query text before and result after request


A:

• I’ll trace the YARN requests used by the Spark runner and check what gets logged before and after each call.

• The runner logs lifecycle events, but the client doesn’t log every HTTP request and response. I’ll add logging in the shared YARN client so lookup, polling, cancellation, and cleanup all use it.

• The batch YARN client now logs every lookup, status check, and cancellation. Before sending, it logs the HTTP method, full URL with query parameters, and any request body. Afterward, it logs the HTTP status and response body at INFO, or the transport error at WARNING.

All 18 runner tests passed, including checks for log order, HTTP 404, and timeouts. [YARN client](/workspace/data/airflow/dags/extentions/spark/yarn.py:44) · [OBS-01](/workspace/data/.local/MLDE-667-af-spark.md:234)


Q:

› Great! Next: I was thinking about unique spark-job tag and its semantics. Probably, as a tag, we could use combination of spark-job name and dag execution_date (transformed to something like 2612091324)? What do you think?


A:

• I’ll check how the runner uses the tag during recovery and whether the same job and date can produce more than one submission.

• I’d use the job name and UTC Airflow logical date as a readable prefix, then keep a unique suffix for each submission. For example, `gameregioncounts-2612091324-a2-<uuid>` tells you the job, logical date, and Spark attempt at a glance.

The suffix matters because a retry or a manual TaskGroup rerun can submit another application for the same job and date. A manual rerun can even repeat the attempt number. Generate the tag once before each new submission, save it in XCom, and reuse it when recovering that same submission. That keeps YARN lookup unambiguous. [Current tag handling](/workspace/data/airflow/dags/extentions/spark/runner.py:257) · [Spark YARN tags](https://dist.apache.org/repos/dist/release/spark/docs/3.5.5/running-on-yarn.html)


Q:

› You see, that exactly what I was thinking: we should not allow to run the same job for the same hour concurrently. If job with this name and date-hour running already, we should fail with message explaining the duplicate. This logic is kind of a 'bonus' we have using our custom runner. On the other hand, from more narrow point of view, uuid just fine, but no 'bonus'. Am I missing something?


A:

• I’ll check how the pilot identifies its data hour and whether a shared YARN tag could enforce the duplicate rule.

• The duplicate rule is useful. The missing piece is **atomicity**. YARN tags let us find matching applications. If two runners check at the same time, both can see no match and submit. [YARN application lookup API](https://hadoop.apache.org/docs/r3.4.1/hadoop-yarn/hadoop-yarn-site/ResourceManagerRest.html#Cluster_Applications_API)

I’d keep two identifiers: a **job-and-data-hour tag** to detect duplicates, and a **unique attempt tag** to recover the exact submission after an SSH interruption. The duplicate check should include queued applications in `ACCEPTED`, since they can start later. For `GameRegionCounts`, the data hour should come from `data_interval_start`, which already determines the output partition. [Pilot DAG](/workspace/data/airflow/dags/batch/games/games_opensearch.py:129)

For the pilot, `max_active_runs=1` already serializes runs of `games_opensearch`. I’d keep the UUID for now. If we want a strict guarantee across DAGs or other submitters, we’ll need a shared reservation keyed by job and data hour that only one submitter can acquire.


Q:

› Yes, I see. In that case we don't need extra complexity just for the sake of it. Lets just use tag combined from name, execution_date, attempt and uuid. By the way, logical date and execution_date -- what should we use?


A:

• I’ll use `logical_date` for the tag and verify Airflow’s date semantics and YARN’s tag limits before wiring it in.

• Use `logical_date`. Airflow 2.10.3 exposes the same value as `execution_date`, which is the legacy name. The tag uses that date as a run label. `GameRegionCounts` uses `data_interval_start` for its output partition. [Airflow template reference](https://airflow.apache.org/docs/apache-airflow/2.10.3/templates-ref.html)

The runner now generates one tag per submission, for example `gameregioncounts-2612091324-a2-<uuid>`. It saves the tag before submission and reuses it when recovering that attempt. A fresh submission gets a new UUID.

All 19 runner tests passed, and the pilot DAG parsed and serialized successfully. [Tag generation](/workspace/data/airflow/dags/extentions/spark/runner.py:265) · [OBS-02](/workspace/data/.local/MLDE-667-af-spark.md:238)


Q:

› Cool! Now more complicated matter: spark-job time budget. On the one side of the spectrum we could use exactly two parameters 'attempt_timeout' and 'max_attempts', and count time from the submission moment, ignoring lookup and other stages, until time run out or job get terminal status. On the other side of the spectrum we could use different timeouts for different job stages: from submission to accepted, from accepted to running, from running to terminal status. Do you see this spectrum of possibilities for job timeouts management?


A:

• Yes. The trade-off is between **a predictable wall-clock budget** and **letting a busy YARN queue absorb load**.

| Policy | What it buys you | Trade-off |
|---|---|---|
| One timeout from submission to terminal state | Two job settings, `attempt_timeout` and `max_attempts`. Each attempt has a clear time budget. | Queueing consumes that budget. A busy cluster can cause Airflow to cancel and resubmit healthy jobs before they run. |
| Separate lookup and execution windows | Bounds how long Airflow waits to identify the application and gives Spark its full execution budget once it starts. | Queueing can extend the overall run. |
| Separate submission, queue, and execution windows | Lets us distinguish a submission problem, a capacity problem, and a slow Spark job. | More settings to tune, plus a decision about whether queue expiry should trigger another submission. |

Our pilot is already in the middle. It has a **15-minute submission lookup cutoff**, starts `attempt_timeout` on the first `RUNNING` report, and lets the DAG’s **60-minute run timeout** bound queueing. [Lookup policy](/workspace/data/.local/MLDE-667-af-spark.md:160) · [Pilot settings](/workspace/data/.local/MLDE-667-af-spark.md:84)

I’d keep that for the pilot and measure how long applications spend waiting to start. If queue time regularly consumes the DAG budget, we’ll have a concrete reason to add a queue timeout and decide how to handle it.


Q:

› Yes, you are explained it perfectly. But there is another side: the first policy have advantage that user don't have to be an expert in yarn, queues and implementation internals. User needs to just define acceptable time window for the job and number of attempts. It is easy, but we have to pay for that (see trade-off). And I'm not sure yet, is it worth it?


A:

• The simpler policy is worth it if the DAG author’s intent is **“give this attempt ten minutes to produce a result”**, regardless of where the time goes. If the intent is **“give Spark ten minutes to compute once it has resources”**, charging queue time against that budget can kill healthy jobs before they start.

Our current API already asks the DAG author for just two values, `attempt_timeout` and `max_attempts`. The 15-minute lookup cutoff is internal. So the decision is really about **what the timeout promises**, rather than how much the user needs to know about YARN.

I’d keep the current policy for the pilot and measure queue time alongside execution time. If we decide the timeout should be wall-clock, I’d handle expiry while queued separately from an execution failure. Immediately resubmitting to the same busy queue can spend another attempt without making progress.


Q:

› Probably you are right. Lets keep the curent policy, but documentation should be clear about trade-off and consequences. OK?


A:

• I’ll document what the timeout covers, what can extend the overall run, and how the pilot’s DAG timeout bounds queueing.

• Documented the trade-off in the [runner API](/workspace/data/airflow/dags/extentions/spark/runner.py:62), the [pilot DAG](/workspace/data/airflow/dags/batch/games/games_opensearch.py:177), and [TIME-01](/workspace/data/.local/MLDE-667-af-spark.md:244).

Each attempt gets its full execution budget once YARN reports `RUNNING`. The trade-off is that submission, queueing, and cancellation can push elapsed time beyond `attempt_timeout × max_attempts`. The pilot’s 60-minute DAG timeout includes upstream waits and queueing, and the failure callback attempts YARN cleanup.

All 19 runner tests passed.


Q:

› Wonderful! Now we are ready for e2e tests. Lets make a plan: what behaviour should check in isolation each test-run, how much test-runs we need.


A:

• I’ll turn the agreed lifecycle into isolated test runs, separating the real pilot from the cases that deliberately inject failures.

• I’d plan **8 DAG runs**. Start with one normal `games_opensearch` run. Use a controllable Spark probe on the same MWAA and batch EMR stack for the other seven, so fault tests leave the pilot’s S3 and OpenSearch data alone.

| Run | Behavior to isolate | Pass condition |
|---|---|---|
| 1 | Normal pilot | One YARN application succeeds, the S3 success marker appears, and OpenSearch updates for the selected partition. |
| 2 | Queueing | The application stays `ACCEPTED` longer than its execution timeout, then runs and succeeds on the first attempt. |
| 3 | Spark failure and retry | Attempt 1 fails in YARN. Attempt 2 gets a new ID and tag and succeeds. |
| 4 | Execution timeout and retry | Attempt 1 reaches `KILLED` before the runner submits attempt 2, which succeeds. |
| 5 | Attempt limit | Three failures produce exactly three submissions. Airflow fails the task and blocks downstream work. |
| 6 | Lost SSH response after submission | The runner recovers the original application by tag. Only one application is submitted. |
| 7 | Unresolved submission | YARN never reports a match. The runner fails at the 15-minute lookup cutoff without resubmitting. |
| 8 | DAG timeout while queued | The DAG times out while the application is `ACCEPTED`, and the failure callback cancels it. |

Before run 1, verify EMR discovery, SSH and YARN reachability from MWAA, the Airflow triggerer, and the intended data targets. Record the Airflow run ID, YARN tags and application IDs, state transitions, and request logs for each run. [Deployment requirements](/workspace/data/.local/MLDE-667-af-spark.md:134)

To verify manual reruns, use a completed probe run. Clear the runner alone to confirm it reuses the saved result, then clear the whole TaskGroup to confirm it submits a fresh application. That adds **two clear operations**, with no additional DAG run. [E2E-01](/workspace/data/.local/MLDE-667-af-spark.md:248)


Q:

› On the whole, I agree, good plan. But I don't know how do I force yarn to keep app in the 'ACCEPTED' state, for example?


A:

• I’ll check the batch EMR configuration and YARN’s queue controls for a reproducible way to hold the probe in `ACCEPTED`.

• Use a **dedicated YARN test queue that allows one running application**. If the test cluster uses CapacityScheduler, configure this on a leaf queue named `root.e2e`:

```properties
yarn.scheduler.capacity.root.e2e.max-parallel-apps=1
```

1. Submit a lightweight Spark app with `--queue e2e` and wait for `RUNNING`.
2. Submit the probe to the same queue. YARN holds it in `ACCEPTED` while the first app occupies the slot. Confirm the probe’s state in the YARN response logs. [YARN application limits](https://hadoop.apache.org/docs/r3.4.1/hadoop-yarn/hadoop-yarn-site/CapacityScheduler.html)

For **run 2**, hold the slot longer than the probe’s `attempt_timeout`, then stop the first app. The probe should start with the same application ID and its full execution budget. For **run 8**, hold the slot until the DAG times out and verify that cleanup moves the queued probe to `KILLED` before releasing the slot.

I’d prepare this on a test cluster. EMR 7.10.0 documents a ResourceManager restart when reconfiguring `capacity-scheduler`. [EMR configuration](https://docs.aws.amazon.com/emr/latest/ReleaseGuide/emr-7100-release.html) · [E2E-02](/workspace/data/.local/MLDE-667-af-spark.md:267)


Q:

› OK, got it, thanks.


A:

• You’re welcome. The queue setup is recorded in [E2E-02](/workspace/data/.local/MLDE-667-af-spark.md:267) for both the queueing and DAG-timeout tests.


Q:

› By the way, we forgot to limit internal spark 'attempts', like add to spark-submit parameter '--conf spark.yarn.maxAppAttempts=1'. Probably we should add to runner some sort of 'default parameters' for spark-submit, and make it customizable/expandable, don't you think?


A:

• I’ll verify how Spark handles YARN application attempts and option precedence, then add the limit and a place for shared submission defaults.

• The runner now supplies `spark.yarn.maxAppAttempts=1` after the shared and per-job options. YARN excludes some failures, including preemption, from that limit. I’ve documented that nuance and added a check for it to the driver-failure E2E scenario.

• `YarnClusterSparkRunner` now sets `spark.yarn.maxAppAttempts=1` on every Scala and PySpark submission. The job’s `max_attempts` still governs how many fresh applications the runner can submit. YARN may retry failures it excludes from its count, such as preemption. [Spark on YARN](https://dist.apache.org/repos/dist/release/spark/docs/3.5.5/running-on-yarn.html) · [YARN retry accounting](https://raw.githubusercontent.com/apache/hadoop/rel/release-3.4.1/hadoop-yarn-project/hadoop-yarn/hadoop-yarn-server/hadoop-yarn-server-resourcemanager/src/main/java/org/apache/hadoop/yarn/server/resourcemanager/rmapp/attempt/RMAppAttemptImpl.java#L1486)

The runner accepts `default_spark_options` for shared settings. Each job can override a shared `--conf` value through `spark_options`. Runner-managed settings, including the attempt limit, take precedence. [Runner](/workspace/data/airflow/dags/extentions/spark/runner.py:52) · [Spark argument parser](https://raw.githubusercontent.com/apache/spark/v3.5.5/core/src/main/scala/org/apache/spark/deploy/SparkSubmitArguments.scala#L411)

All 19 targeted tests passed. I recorded the decision as [ATT-01](/workspace/data/.local/MLDE-667-af-spark.md:273) and updated the driver-failure E2E scenario to verify the limit on live YARN. That run is pending.


Q:

› why do you hardcoded maxAttempts? I was thinking to put it in default options


A:

• I treated the limit as part of the runner’s retry policy. I’ll move it into the shared defaults so it can be overridden.

• I hardcoded it because I treated YARN retries as part of the runner’s retry policy. I’ve moved `spark.yarn.maxAppAttempts=1` into the built-in submission defaults. You can override it for a runner through `default_spark_options` or for a single job through `spark_options`. The pilot uses the default of `1`. [Runner](/workspace/data/airflow/dags/extentions/spark/runner.py:53) · [Decision ATT-01](/workspace/data/.local/MLDE-667-af-spark.md:273)

All 19 targeted tests passed, including the option precedence check.


Q:

› Well, it is part of of the policy, but 'kinda'. It is more of a suggestion, like 'if we manage retries ourselves, why bother yarn'. So, I think it should not be hardcoded. Agree?


A:

• Agreed. `spark.yarn.maxAppAttempts=1` is a sensible default when Airflow already handles retries. It’s now an overridable submission default. A runner or an individual job can choose a different YARN limit, while `max_attempts` controls how many fresh applications Airflow can submit.


Q:

› Great! Starting E2E test, wish me luck


A:

• Good luck with the `games_opensearch` E2E run!


Q:

› I'm trying to run 'uv run --locked --dev python -B -m pytest' from 'airflow' dir, but getting 'airflow/.venv/bin/python: No module named pytest' error. I've run 'uv sync --dev --locked' before but obviously its not enough. How to run tests properly?


A:

• I’ll check how the Airflow project declares its test dependencies and compare that with the CI test command.

• `uv sync --dev --locked` succeeded because `pytest` isn’t in the `dev` group. Airflow CI installs it and the integration-test dependencies from [tests/requirements-test.txt](/workspace/data/airflow/tests/requirements-test.txt).

From `airflow/`, run:

```bash
uv run --python 3.11.15 --locked --with-requirements tests/requirements-test.txt \
  python -B -m pytest -ra --tb=short
```

This loads the test dependencies without changing `uv.lock`. Have Docker running for the full suite. To run just the Spark runner tests, append `tests/dags/test_spark_runner.py`.

I verified that the command collects all 140 tests. The Spark subset ran with 18 passing and one failing, `test_unreachable_yarn_cannot_extend_submission_lookup`. The full suite requires Docker, which is unavailable in this workspace.


Q:

› I found failing test: '''======================================================================================================================= FAILURES =======================================================================================================================
________________________________________________________________________________________ SparkRunnerTest.test_unreachable_yarn_cannot_extend_submission_lookup _________________________________________________________________________________________
dags/extentions/spark/runner.py:364: in _poll
    app = yarn.get_application(attempt.app_id)
/home/vlk/.local/share/uv/python/cpython-3.11.15-linux-x86_64-gnu/lib/python3.11/unittest/mock.py:1124: in __call__
    return self._mock_call(*args, **kwargs)
/home/vlk/.local/share/uv/python/cpython-3.11.15-linux-x86_64-gnu/lib/python3.11/unittest/mock.py:1128: in _mock_call
    return self._execute_mock_call(*args, **kwargs)
/home/vlk/.local/share/uv/python/cpython-3.11.15-linux-x86_64-gnu/lib/python3.11/unittest/mock.py:1183: in _execute_mock_call
    raise effect
dags/extentions/spark/runner.py:364: in _poll
    app = yarn.get_application(attempt.app_id)
/home/vlk/.local/share/uv/python/cpython-3.11.15-linux-x86_64-gnu/lib/python3.11/unittest/mock.py:1124: in __call__
    return self._mock_call(*args, **kwargs)
/home/vlk/.local/share/uv/python/cpython-3.11.15-linux-x86_64-gnu/lib/python3.11/unittest/mock.py:1128: in _mock_call
    return self._execute_mock_call(*args, **kwargs)
/home/vlk/.local/share/uv/python/cpython-3.11.15-linux-x86_64-gnu/lib/python3.11/unittest/mock.py:1183: in _execute_mock_call
    raise effect
E   requests.exceptions.Timeout: ResourceManager unreachable

The above exception was the direct cause of the following exception:
tests/dags/test_spark_runner.py:217: in test_unreachable_yarn_cannot_extend_submission_lookup
    self.assertEqual(self.defer(), cutoff)
tests/dags/test_spark_runner.py:83: in defer
    self.resume()
tests/dags/test_spark_runner.py:88: in resume
    return self.operator.resume_execution(
/home/vlk/.cache/uv/archive-v0/GC2LBm5On8NrMs4-/lib/python3.11/site-packages/airflow/models/baseoperator.py:1804: in resume_execution
    return execute_callable(context)
dags/extentions/spark/runner.py:258: in resume_polling
    return self._advance(context)
dags/extentions/spark/runner.py:285: in _advance
    return self._poll(ti, attempt)
dags/extentions/spark/runner.py:369: in _poll
    self._handle_yarn_request_error(attempt, error)
dags/extentions/spark/runner.py:471: in _handle_yarn_request_error
    raise self._lookup_timeout(attempt) from error
E   airflow.exceptions.AirflowFailException: Could not reconcile YARN submission application_12345_0001 before the lookup deadline
------------------------------------------------------------------------------------------------------------------ Captured log call -------------------------------------------------------------------------------------------------------------------
INFO     airflow.task.operators.extentions.spark.runner._YarnClusterSparkOperator:runner.py:313 Submitting Spark attempt 1 on 192.0.2.1 with tag gameregioncounts-2612091324-a1-146f0ff25e0c4a4f8488f5ff40dcb612
INFO     airflow.task.operators.extentions.spark.runner._YarnClusterSparkOperator:runner.py:346 Submitted YARN application application_12345_0001
WARNING  airflow.task.operators.extentions.spark.runner._YarnClusterSparkOperator:runner.py:466 Temporary YARN request failure: ResourceManager unreachable
WARNING  airflow.task.operators.extentions.spark.runner._YarnClusterSparkOperator:runner.py:466 Temporary YARN request failure: ResourceManager unreachable
=============================================================================================================== short test summary info ================================================================================================================
FAILED tests/dags/test_spark_runner.py::SparkRunnerTest::test_unreachable_yarn_cannot_extend_submission_lookup - airflow.exceptions.AirflowFailException: Could not reconcile YARN submission application_12345_0001 before the lookup deadline
!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!!! stopping after 1 failures !!!!!'''


A:

• I’ll reproduce the lookup-deadline failure and trace which clock the test and runner use.

• The latest commit shortened the runner’s lookup window to five minutes, while the tests still assumed fifteen. I’ll preserve the committed setting and have the tests use the deadline the runner saves.

• Fixed the failing test. The runner’s lookup window is now five minutes, but the test still advanced the clock to just before the old 15-minute cutoff. By then, the runner’s deadline had already passed.

The deadline tests now use the timestamp saved by the runner to check behavior just before, at, and after the cutoff. I kept the five-minute setting from the latest commit, removed the stale duration from the docstrings, and recorded the change in [REV-25](/workspace/data/.local/MLDE-667-af-spark.md:279).

All 19 Spark runner tests passed with the CI test dependencies. The full Docker suite remains unverified.


Q:

› Yep, thats what we get when values are hardcoded.


A:

• Exactly. The timeout belongs in one place. The tests now check behavior around the deadline the runner actually records, so changing the duration won’t leave the tests working from a stale value.


Q:

› oops, airflow reported an error: '''Broken DAG: [/usr/local/airflow/dags/extentions/spark/runner.py]
Traceback (most recent call last):
  File "<frozen importlib._bootstrap>", line 241, in _call_with_frames_removed
  File "/usr/local/airflow/dags/extentions/spark/runner.py", line 17, in <module>
    from .jobs import PySparkJob, ScalaSparkJob
ImportError: attempted relative import with no known parent package'''


A:

• I’ll check how Airflow discovers the Spark helpers, then reproduce the failure through the DAG loader and fix it.

• I reproduced the import error with Airflow’s DAG loader. The existing ignore rule skips `extentions` in glob mode but lets Airflow scan it in regexp mode. I’ll fix the rule for both modes and use absolute imports so the runner also loads if Airflow scans it directly.

• Fixed the Broken DAG error. Airflow’s regexp discovery mode was scanning `runner.py` as a standalone file, where relative imports have no parent package. The runner now uses absolute imports, and `.airflowignore` skips `extentions/` in both regexp and glob modes. [Airflow module imports](https://airflow.apache.org/docs/apache-airflow/2.10.3/administration-and-deployment/modules_management.html)

I verified that Airflow can load the runner directly and parse and serialize `games_opensearch` with test configuration. All 19 Spark runner tests passed. The fix is recorded in [REV-26](/workspace/data/.local/MLDE-667-af-spark.md:283). MWAA deployment and E2E verification are pending.


Q:

› e2e test #3 failed. Look at the log:
```log
20e7ae72d398
*** Reading remote log from Cloudwatch log_group: mwaa-local-v2.10.3-v.fedulov-Task log_stream: dag_id=games_opensearch/run_id=manual__2026-12-09T16_51_27.125464+00_00/task_id=emr_GameRegionCounts__tg.run_spark_job/attempt=1.log.
[2026-12-09, 17:22:08 UTC] {local_task_job_runner.py:123} ▼ Pre task execution logs
[2026-12-09, 17:22:08 UTC] {taskinstance.py:2613} INFO - Dependencies all met for dep_context=non-requeueable deps ti=<TaskInstance: games_opensearch.emr_GameRegionCounts__tg.run_spark_job manual__2026-12-09T16:51:27.125464+00:00 [queued]>
[2026-12-09, 17:22:08 UTC] {taskinstance.py:2613} INFO - Dependencies all met for dep_context=requeueable deps ti=<TaskInstance: games_opensearch.emr_GameRegionCounts__tg.run_spark_job manual__2026-12-09T16:51:27.125464+00:00 [queued]>
[2026-12-09, 17:22:08 UTC] {taskinstance.py:2866} INFO - Starting attempt 1 of 2
[2026-12-09, 17:22:08 UTC] {taskinstance.py:2889} INFO - Executing <Task(_YarnClusterSparkOperator): emr_GameRegionCounts__tg.run_spark_job> on 2026-12-09 16:51:27.125464+00:00
[2026-12-09, 17:22:08 UTC] {standard_task_runner.py:72} INFO - Started process 2627 to run task
[2026-12-09, 17:22:08 UTC] {standard_task_runner.py:104} INFO - Running: ['***', 'tasks', 'run', 'games_opensearch', 'emr_GameRegionCounts__tg.run_spark_job', 'manual__2026-12-09T16:51:27.125464+00:00', '--job-id', '972', '--raw', '--subdir', 'DAGS_FOLDER/batch/games/games_opensearch.py', '--cfg-path', '/tmp/tmp4btv23i1']
[2026-12-09, 17:22:08 UTC] {standard_task_runner.py:105} INFO - Job 972: Subtask emr_GameRegionCounts__tg.run_spark_job
[2026-12-09, 17:22:08 UTC] {task_command.py:467} INFO - Running <TaskInstance: games_opensearch.emr_GameRegionCounts__tg.run_spark_job manual__2026-12-09T16:51:27.125464+00:00 [running]> on host 20e7ae72d398
[2026-12-09, 17:22:08 UTC] {taskinstance.py:3132} INFO - Exporting env vars: AIRFLOW_CTX_DAG_OWNER='***' AIRFLOW_CTX_DAG_ID='games_opensearch' AIRFLOW_CTX_TASK_ID='emr_GameRegionCounts__tg.run_spark_job' AIRFLOW_CTX_EXECUTION_DATE='2026-12-09T16:51:27.125464+00:00' AIRFLOW_CTX_TRY_NUMBER='1' AIRFLOW_CTX_DAG_RUN_ID='manual__2026-12-09T16:51:27.125464+00:00'
[2026-12-09, 17:22:08 UTC] {taskinstance.py:731} ▲▲▲ Log group end
[2026-12-09, 17:22:08 UTC] {runner.py:316} INFO - Submitting Spark attempt 1 on 10.0.3.226 with tag gameregioncounts-2612091651-a1-55b670914e5241e9a88407f28738d907
[2026-12-09, 17:22:08 UTC] {base.py:84} INFO - Retrieving connection 'BATCH_EMR_SSH_CONNECTION'
[2026-12-09, 17:22:08 UTC] {ssh.py:312} WARNING - No Host Key Verification. This won't protect against Man-In-The-Middle attacks
[2026-12-09, 17:22:09 UTC] {transport.py:1944} INFO - Connected (version 2.0, client OpenSSH_9.9)
[2026-12-09, 17:22:09 UTC] {transport.py:1944} INFO - Authentication (publickey) successful!
[2026-12-09, 17:22:09 UTC] {ssh.py:497} INFO - Running command: timeout --kill-after=10s 120s spark-submit --conf spark.yarn.maxAppAttempts=1 --name GameRegionCounts --class com.gameram.batch.games.GameRegionCounts --master yarn --deploy-mode cluster --conf spark.yarn.submit.waitAppCompletion=false --conf spark.yarn.tags=gameregioncounts-2612091651-a1-55b670914e5241e9a88407f28738d907 s3://gameram-personal/v.fedulov/etl_3.5.5_2.12-0.0.241-all.jar s3://gameram-jobs/data/etl/v0.0.241/batch/gameRegionCounts.yaml s3://gameram-jobs/data/etl/v0.0.241/batch/clickhouseConfig.yaml *** '2026-11-25 15:2026-12-09 15'
[2026-12-09, 17:22:13 UTC] {ssh.py:543} INFO - 26/12/09 17:22:12 WARN NativeCodeLoader: Unable to load native-hadoop library for your platform... using builtin-java classes where applicable
[2026-12-09, 17:22:13 UTC] {ssh.py:543} INFO - 26/12/09 17:22:13 WARN DependencyUtils: Skip remote jar s3://gameram-personal/v.fedulov/etl_3.5.5_2.12-0.0.241-all.jar.
[2026-12-09, 17:22:13 UTC] {ssh.py:543} INFO - 26/12/09 17:22:13 INFO DefaultNoHARMFailoverProxyProvider: Connecting to ResourceManager at ip-10-0-3-226.ec2.internal/10.0.3.226:8032
[2026-12-09, 17:22:13 UTC] {ssh.py:543} INFO - 26/12/09 17:22:13 INFO Configuration: resource-types.xml not found
[2026-12-09, 17:22:13 UTC] {ssh.py:543} INFO - 26/12/09 17:22:13 INFO ResourceUtils: Unable to find 'resource-types.xml'.
[2026-12-09, 17:22:13 UTC] {ssh.py:543} INFO - 26/12/09 17:22:13 INFO Client: Verifying our application has not requested more than the maximum memory capability of the cluster (5632 MB per container)
[2026-12-09, 17:22:13 UTC] {ssh.py:543} INFO - 26/12/09 17:22:13 INFO Client: Will allocate AM container, with 2432 MB memory including 384 MB overhead
[2026-12-09, 17:22:13 UTC] {ssh.py:543} INFO - 26/12/09 17:22:13 INFO Client: Setting up container launch context for our AM
[2026-12-09, 17:22:13 UTC] {ssh.py:543} INFO - 26/12/09 17:22:13 INFO Client: Setting up the launch environment for our AM container
[2026-12-09, 17:22:13 UTC] {ssh.py:543} INFO - 26/12/09 17:22:13 INFO Client: Preparing resources for our AM container
[2026-12-09, 17:22:13 UTC] {ssh.py:543} INFO - 26/12/09 17:22:13 WARN Client: Neither spark.yarn.jars nor spark.yarn.archive is set, falling back to uploading libraries under SPARK_HOME.
[2026-12-09, 17:22:15 UTC] {ssh.py:543} INFO - 26/12/09 17:22:15 INFO Client: Uploading resource file:/mnt/tmp/spark-5923f459-45ae-40be-8d18-e0480c40b20b/__spark_libs__10832294468210073493.zip -> hdfs://ip-10-0-3-226.ec2.internal:8020/user/hadoop/.sparkStaging/application_1790248871652_167354/__spark_libs__10832294468210073493.zip
[2026-12-09, 17:22:16 UTC] {ssh.py:543} INFO - 26/12/09 17:22:16 INFO EMRFSToS3AConfigMapping: Mapping EMRFS config fs.s3.sts.endpoint to S3A config fs.s3a.assumed.role.sts.endpoint
[2026-12-09, 17:22:16 UTC] {ssh.py:543} INFO - 26/12/09 17:22:16 INFO EMRFSToS3AConfigMapping: Mapping EMRFS config fs.s3.buffer.dir to S3A config fs.s3a.buffer.dir
[2026-12-09, 17:22:16 UTC] {ssh.py:543} INFO - 26/12/09 17:22:16 INFO MetricsConfig: Loaded properties from hadoop-metrics2.properties
[2026-12-09, 17:22:16 UTC] {ssh.py:543} INFO - 26/12/09 17:22:16 INFO MetricsSystemImpl: Scheduled Metric snapshot period at 300 second(s).
[2026-12-09, 17:22:16 UTC] {ssh.py:543} INFO - 26/12/09 17:22:16 INFO MetricsSystemImpl: s3a-file-system metrics system started
[2026-12-09, 17:22:16 UTC] {ssh.py:543} INFO - SLF4J: Failed to load class "org.slf4j.impl.StaticLoggerBinder".
[2026-12-09, 17:22:16 UTC] {ssh.py:543} INFO - SLF4J: Defaulting to no-operation (NOP) logger implementation
[2026-12-09, 17:22:16 UTC] {ssh.py:543} INFO - SLF4J: See http://www.slf4j.org/codes.html#StaticLoggerBinder for further details.
[2026-12-09, 17:22:17 UTC] {ssh.py:543} INFO - 26/12/09 17:22:17 INFO Client: Uploading resource s3://gameram-personal/v.fedulov/etl_3.5.5_2.12-0.0.241-all.jar -> hdfs://ip-10-0-3-226.ec2.internal:8020/user/hadoop/.sparkStaging/application_1790248871652_167354/etl_3.5.5_2.12-0.0.241-all.jar
[2026-12-09, 17:22:19 UTC] {ssh.py:543} INFO - 26/12/09 17:22:19 INFO Client: Uploading resource file:/etc/hudi/conf.dist/hudi-defaults.conf -> hdfs://ip-10-0-3-226.ec2.internal:8020/user/hadoop/.sparkStaging/application_1790248871652_167354/hudi-defaults.conf
[2026-12-09, 17:22:19 UTC] {ssh.py:543} INFO - 26/12/09 17:22:19 INFO Client: Uploading resource file:/mnt/tmp/spark-5923f459-45ae-40be-8d18-e0480c40b20b/__spark_conf__10363199913135535978.zip -> hdfs://ip-10-0-3-226.ec2.internal:8020/user/hadoop/.sparkStaging/application_1790248871652_167354/__spark_conf__.zip
[2026-12-09, 17:22:19 UTC] {ssh.py:543} INFO - 26/12/09 17:22:19 INFO SecurityManager: Changing view acls to: hadoop
[2026-12-09, 17:22:19 UTC] {ssh.py:543} INFO - 26/12/09 17:22:19 INFO SecurityManager: Changing modify acls to: hadoop
[2026-12-09, 17:22:19 UTC] {ssh.py:543} INFO - 26/12/09 17:22:19 INFO SecurityManager: Changing view acls groups to:
[2026-12-09, 17:22:19 UTC] {ssh.py:543} INFO - 26/12/09 17:22:19 INFO SecurityManager: Changing modify acls groups to:
[2026-12-09, 17:22:19 UTC] {ssh.py:543} INFO - 26/12/09 17:22:19 INFO SecurityManager: SecurityManager: authentication disabled; ui acls disabled; users with view permissions: hadoop; groups with view permissions: EMPTY; users with modify permissions: hadoop; groups with modify permissions: EMPTY
[2026-12-09, 17:22:19 UTC] {ssh.py:543} INFO - 26/12/09 17:22:19 INFO Client: Submitting application application_1790248871652_167354 to ResourceManager
[2026-12-09, 17:22:19 UTC] {ssh.py:543} INFO - 26/12/09 17:22:19 INFO YarnClientImpl: Submitted application application_1790248871652_167354
[2026-12-09, 17:22:19 UTC] {ssh.py:543} INFO - 26/12/09 17:22:19 INFO Client: Application report for application_1790248871652_167354 (state: ACCEPTED)
[2026-12-09, 17:22:19 UTC] {ssh.py:543} INFO - 26/12/09 17:22:19 INFO Client:
[2026-12-09, 17:22:19 UTC] {ssh.py:543} INFO - 	 client token: N/A
[2026-12-09, 17:22:19 UTC] {ssh.py:543} INFO - 	 diagnostics: AM container is launched, waiting for AM container to Register with RM
[2026-12-09, 17:22:19 UTC] {ssh.py:543} INFO - 	 ApplicationMaster host: N/A
[2026-12-09, 17:22:19 UTC] {ssh.py:543} INFO - 	 ApplicationMaster RPC port: -1
[2026-12-09, 17:22:19 UTC] {ssh.py:543} INFO - 	 queue: root.default
[2026-12-09, 17:22:19 UTC] {ssh.py:543} INFO - 	 start time: 1796836939588
[2026-12-09, 17:22:19 UTC] {ssh.py:543} INFO - 	 final status: UNDEFINED
[2026-12-09, 17:22:19 UTC] {ssh.py:543} INFO - 	 tracking URL: http://ip-10-0-3-226.ec2.internal:20888/proxy/application_1790248871652_167354/
[2026-12-09, 17:22:19 UTC] {ssh.py:543} INFO - 	 user: hadoop
[2026-12-09, 17:22:19 UTC] {ssh.py:543} INFO - 26/12/09 17:22:19 INFO ShutdownHookManager: Shutdown hook called
[2026-12-09, 17:22:19 UTC] {ssh.py:543} INFO - 26/12/09 17:22:19 INFO ShutdownHookManager: Deleting directory /mnt/tmp/spark-5923f459-45ae-40be-8d18-e0480c40b20b
[2026-12-09, 17:22:19 UTC] {ssh.py:543} INFO - 26/12/09 17:22:19 INFO ShutdownHookManager: Deleting directory /mnt/tmp/spark-8283678d-ae84-49db-a12f-3799f65e44ec
[2026-12-09, 17:22:19 UTC] {ssh.py:543} INFO - 26/12/09 17:22:19 INFO MetricsSystemImpl: Stopping s3a-file-system metrics system...
[2026-12-09, 17:22:19 UTC] {ssh.py:543} INFO - 26/12/09 17:22:19 INFO MetricsSystemImpl: s3a-file-system metrics system stopped.
[2026-12-09, 17:22:19 UTC] {ssh.py:543} INFO - 26/12/09 17:22:19 INFO MetricsSystemImpl: s3a-file-system metrics system shutdown complete.
[2026-12-09, 17:22:19 UTC] {remote.py:66} INFO - SSH command `timeout --kill-after=10s 120s spark-submit --conf spark.yarn.maxAppAttempts=1 --name GameRegionCounts --class com.gameram.batch.games.GameRegionCounts --master yarn --deploy-mode cluster --conf spark.yarn.submit.waitAppCompletion=false --conf spark.yarn.tags=gameregioncounts-2612091651-a1-55b670914e5241e9a88407f28738d907 s3://gameram-personal/v.fedulov/etl_3.5.5_2.12-0.0.241-all.jar s3://gameram-jobs/data/etl/v0.0.241/batch/gameRegionCounts.yaml s3://gameram-jobs/data/etl/v0.0.241/batch/clickhouseConfig.yaml *** '2026-11-25 15:2026-12-09 15'` on host `10.0.3.226` completed with exit code `0`
[2026-12-09, 17:22:19 UTC] {runner.py:347} INFO - Submitted YARN application application_1790248871652_167354
[2026-12-09, 17:22:19 UTC] {yarn.py:48} INFO - YARN request GET http://10.0.3.226:8088/ws/v1/cluster/apps/application_1790248871652_167354
[2026-12-09, 17:22:20 UTC] {crypto.py:82} WARNING - empty cryptography key - values will not be stored encrypted.
[2026-12-09, 17:22:20 UTC] {taskinstance.py:288} INFO - Pausing task as DEFERRED. dag_id=games_opensearch, task_id=emr_GameRegionCounts__tg.run_spark_job, run_id=manual__2026-12-09T16:51:27.125464+00:00, execution_date=20261209T165127, start_date=20261209T172208
[2026-12-09, 17:22:20 UTC] {taskinstance.py:340} ▼ Post task execution logs
[2026-12-09, 17:22:21 UTC] {temporal.py:70} INFO - trigger starting
[2026-12-09, 17:22:21 UTC] {temporal.py:74} INFO - 53 seconds remaining; sleeping 10 seconds
[2026-12-09, 17:22:22 UTC] {local_task_job_runner.py:260} INFO - Task exited with return code 100 (task deferral)
[2026-12-09, 17:22:22 UTC] {local_task_job_runner.py:245} ▲▲▲ Log group end
[2026-12-09, 17:22:31 UTC] {temporal.py:74} INFO - 43 seconds remaining; sleeping 10 seconds
[2026-12-09, 17:22:41 UTC] {temporal.py:74} INFO - 33 seconds remaining; sleeping 10 seconds
[2026-12-09, 17:22:51 UTC] {temporal.py:74} INFO - 23 seconds remaining; sleeping 10 seconds
[2026-12-09, 17:23:01 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:23:02 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:23:03 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:23:04 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:23:05 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:23:06 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:23:07 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:23:08 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:23:09 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:23:10 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:23:11 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:23:12 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:23:13 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:23:14 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:23:15 UTC] {temporal.py:85} INFO - yielding event with payload DateTime(2026, 12, 9, 17, 23, 15, 55623, tzinfo=Timezone('UTC'))
[2026-12-09, 17:23:15 UTC] {triggerer_job_runner.py:631} INFO - Trigger games_opensearch/manual__2026-12-09T16:51:27.125464+00:00/emr_GameRegionCounts__tg.run_spark_job/-1/1 (ID 4) fired: TriggerEvent<DateTime(2026, 12, 9, 17, 23, 15, 55623, tzinfo=Timezone('UTC'))>
[2026-12-09, 17:23:17 UTC] {local_task_job_runner.py:123} ▼ Pre task execution logs
[2026-12-09, 17:23:17 UTC] {taskinstance.py:2613} INFO - Dependencies all met for dep_context=non-requeueable deps ti=<TaskInstance: games_opensearch.emr_GameRegionCounts__tg.run_spark_job manual__2026-12-09T16:51:27.125464+00:00 [queued]>
[2026-12-09, 17:23:17 UTC] {taskinstance.py:2613} INFO - Dependencies all met for dep_context=requeueable deps ti=<TaskInstance: games_opensearch.emr_GameRegionCounts__tg.run_spark_job manual__2026-12-09T16:51:27.125464+00:00 [queued]>
[2026-12-09, 17:23:17 UTC] {taskinstance.py:2864} INFO - Resuming after deferral
[2026-12-09, 17:23:17 UTC] {taskinstance.py:2889} INFO - Executing <Task(_YarnClusterSparkOperator): emr_GameRegionCounts__tg.run_spark_job> on 2026-12-09 16:51:27.125464+00:00
[2026-12-09, 17:23:17 UTC] {standard_task_runner.py:72} INFO - Started process 2651 to run task
[2026-12-09, 17:23:17 UTC] {standard_task_runner.py:104} INFO - Running: ['***', 'tasks', 'run', 'games_opensearch', 'emr_GameRegionCounts__tg.run_spark_job', 'manual__2026-12-09T16:51:27.125464+00:00', '--job-id', '973', '--raw', '--subdir', 'DAGS_FOLDER/batch/games/games_opensearch.py', '--cfg-path', '/tmp/tmpj_r_7xxg']
[2026-12-09, 17:23:17 UTC] {standard_task_runner.py:105} INFO - Job 973: Subtask emr_GameRegionCounts__tg.run_spark_job
[2026-12-09, 17:23:17 UTC] {task_command.py:467} INFO - Running <TaskInstance: games_opensearch.emr_GameRegionCounts__tg.run_spark_job manual__2026-12-09T16:51:27.125464+00:00 [running]> on host 20e7ae72d398
[2026-12-09, 17:23:17 UTC] {taskinstance.py:731} ▲▲▲ Log group end
[2026-12-09, 17:23:17 UTC] {yarn.py:48} INFO - YARN request GET http://10.0.3.226:8088/ws/v1/cluster/apps/application_1790248871652_167354
[2026-12-09, 17:23:18 UTC] {runner.py:434} INFO - YARN application application_1790248871652_167354 is running
[2026-12-09, 17:23:18 UTC] {crypto.py:82} WARNING - empty cryptography key - values will not be stored encrypted.
[2026-12-09, 17:23:18 UTC] {taskinstance.py:288} INFO - Pausing task as DEFERRED. dag_id=games_opensearch, task_id=emr_GameRegionCounts__tg.run_spark_job, run_id=manual__2026-12-09T16:51:27.125464+00:00, execution_date=20261209T165127, start_date=20261209T172208
[2026-12-09, 17:23:18 UTC] {taskinstance.py:340} ▼ Post task execution logs
[2026-12-09, 17:23:19 UTC] {temporal.py:70} INFO - trigger starting
[2026-12-09, 17:23:19 UTC] {temporal.py:74} INFO - 53 seconds remaining; sleeping 10 seconds
[2026-12-09, 17:23:19 UTC] {local_task_job_runner.py:260} INFO - Task exited with return code 100 (task deferral)
[2026-12-09, 17:23:19 UTC] {local_task_job_runner.py:245} ▲▲▲ Log group end
[2026-12-09, 17:23:29 UTC] {temporal.py:74} INFO - 43 seconds remaining; sleeping 10 seconds
[2026-12-09, 17:23:39 UTC] {temporal.py:74} INFO - 33 seconds remaining; sleeping 10 seconds
[2026-12-09, 17:23:49 UTC] {temporal.py:74} INFO - 23 seconds remaining; sleeping 10 seconds
[2026-12-09, 17:23:59 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:24:00 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:24:01 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:24:02 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:24:03 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:24:04 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:24:05 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:24:06 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:24:07 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:24:08 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:24:09 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:24:10 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:24:11 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:24:12 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:24:13 UTC] {temporal.py:85} INFO - yielding event with payload DateTime(2026, 12, 9, 17, 24, 13, 3274, tzinfo=Timezone('UTC'))
[2026-12-09, 17:24:13 UTC] {triggerer_job_runner.py:631} INFO - Trigger games_opensearch/manual__2026-12-09T16:51:27.125464+00:00/emr_GameRegionCounts__tg.run_spark_job/-1/1 (ID 5) fired: TriggerEvent<DateTime(2026, 12, 9, 17, 24, 13, 3274, tzinfo=Timezone('UTC'))>
[2026-12-09, 17:24:15 UTC] {local_task_job_runner.py:123} ▼ Pre task execution logs
[2026-12-09, 17:24:15 UTC] {taskinstance.py:2613} INFO - Dependencies all met for dep_context=non-requeueable deps ti=<TaskInstance: games_opensearch.emr_GameRegionCounts__tg.run_spark_job manual__2026-12-09T16:51:27.125464+00:00 [queued]>
[2026-12-09, 17:24:15 UTC] {taskinstance.py:2613} INFO - Dependencies all met for dep_context=requeueable deps ti=<TaskInstance: games_opensearch.emr_GameRegionCounts__tg.run_spark_job manual__2026-12-09T16:51:27.125464+00:00 [queued]>
[2026-12-09, 17:24:15 UTC] {taskinstance.py:2864} INFO - Resuming after deferral
[2026-12-09, 17:24:15 UTC] {taskinstance.py:2889} INFO - Executing <Task(_YarnClusterSparkOperator): emr_GameRegionCounts__tg.run_spark_job> on 2026-12-09 16:51:27.125464+00:00
[2026-12-09, 17:24:15 UTC] {standard_task_runner.py:72} INFO - Started process 2673 to run task
[2026-12-09, 17:24:15 UTC] {standard_task_runner.py:104} INFO - Running: ['***', 'tasks', 'run', 'games_opensearch', 'emr_GameRegionCounts__tg.run_spark_job', 'manual__2026-12-09T16:51:27.125464+00:00', '--job-id', '974', '--raw', '--subdir', 'DAGS_FOLDER/batch/games/games_opensearch.py', '--cfg-path', '/tmp/tmpdipymawo']
[2026-12-09, 17:24:15 UTC] {standard_task_runner.py:105} INFO - Job 974: Subtask emr_GameRegionCounts__tg.run_spark_job
[2026-12-09, 17:24:15 UTC] {task_command.py:467} INFO - Running <TaskInstance: games_opensearch.emr_GameRegionCounts__tg.run_spark_job manual__2026-12-09T16:51:27.125464+00:00 [running]> on host 20e7ae72d398
[2026-12-09, 17:24:15 UTC] {taskinstance.py:731} ▲▲▲ Log group end
[2026-12-09, 17:24:15 UTC] {yarn.py:48} INFO - YARN request GET http://10.0.3.226:8088/ws/v1/cluster/apps/application_1790248871652_167354
[2026-12-09, 17:24:16 UTC] {crypto.py:82} WARNING - empty cryptography key - values will not be stored encrypted.
[2026-12-09, 17:24:16 UTC] {taskinstance.py:288} INFO - Pausing task as DEFERRED. dag_id=games_opensearch, task_id=emr_GameRegionCounts__tg.run_spark_job, run_id=manual__2026-12-09T16:51:27.125464+00:00, execution_date=20261209T165127, start_date=20261209T172208
[2026-12-09, 17:24:16 UTC] {taskinstance.py:340} ▼ Post task execution logs
[2026-12-09, 17:24:17 UTC] {temporal.py:70} INFO - trigger starting
[2026-12-09, 17:24:17 UTC] {temporal.py:74} INFO - 53 seconds remaining; sleeping 10 seconds
[2026-12-09, 17:24:17 UTC] {local_task_job_runner.py:260} INFO - Task exited with return code 100 (task deferral)
[2026-12-09, 17:24:17 UTC] {local_task_job_runner.py:245} ▲▲▲ Log group end
[2026-12-09, 17:24:27 UTC] {temporal.py:74} INFO - 43 seconds remaining; sleeping 10 seconds
[2026-12-09, 17:24:37 UTC] {temporal.py:74} INFO - 33 seconds remaining; sleeping 10 seconds
[2026-12-09, 17:24:47 UTC] {temporal.py:74} INFO - 23 seconds remaining; sleeping 10 seconds
[2026-12-09, 17:24:57 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:24:58 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:24:59 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:25:00 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:25:01 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:25:02 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:25:03 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:25:04 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:25:05 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:25:06 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:25:07 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:25:08 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:25:09 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:25:10 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:25:11 UTC] {temporal.py:85} INFO - yielding event with payload DateTime(2026, 12, 9, 17, 25, 11, 79728, tzinfo=Timezone('UTC'))
[2026-12-09, 17:25:11 UTC] {triggerer_job_runner.py:631} INFO - Trigger games_opensearch/manual__2026-12-09T16:51:27.125464+00:00/emr_GameRegionCounts__tg.run_spark_job/-1/1 (ID 6) fired: TriggerEvent<DateTime(2026, 12, 9, 17, 25, 11, 79728, tzinfo=Timezone('UTC'))>
[2026-12-09, 17:25:14 UTC] {local_task_job_runner.py:123} ▼ Pre task execution logs
[2026-12-09, 17:25:14 UTC] {taskinstance.py:2613} INFO - Dependencies all met for dep_context=non-requeueable deps ti=<TaskInstance: games_opensearch.emr_GameRegionCounts__tg.run_spark_job manual__2026-12-09T16:51:27.125464+00:00 [queued]>
[2026-12-09, 17:25:14 UTC] {taskinstance.py:2613} INFO - Dependencies all met for dep_context=requeueable deps ti=<TaskInstance: games_opensearch.emr_GameRegionCounts__tg.run_spark_job manual__2026-12-09T16:51:27.125464+00:00 [queued]>
[2026-12-09, 17:25:14 UTC] {taskinstance.py:2864} INFO - Resuming after deferral
[2026-12-09, 17:25:14 UTC] {taskinstance.py:2889} INFO - Executing <Task(_YarnClusterSparkOperator): emr_GameRegionCounts__tg.run_spark_job> on 2026-12-09 16:51:27.125464+00:00
[2026-12-09, 17:25:14 UTC] {standard_task_runner.py:72} INFO - Started process 2695 to run task
[2026-12-09, 17:25:14 UTC] {standard_task_runner.py:104} INFO - Running: ['***', 'tasks', 'run', 'games_opensearch', 'emr_GameRegionCounts__tg.run_spark_job', 'manual__2026-12-09T16:51:27.125464+00:00', '--job-id', '975', '--raw', '--subdir', 'DAGS_FOLDER/batch/games/games_opensearch.py', '--cfg-path', '/tmp/tmp7ric3yiy']
[2026-12-09, 17:25:14 UTC] {standard_task_runner.py:105} INFO - Job 975: Subtask emr_GameRegionCounts__tg.run_spark_job
[2026-12-09, 17:25:14 UTC] {task_command.py:467} INFO - Running <TaskInstance: games_opensearch.emr_GameRegionCounts__tg.run_spark_job manual__2026-12-09T16:51:27.125464+00:00 [running]> on host 20e7ae72d398
[2026-12-09, 17:25:14 UTC] {taskinstance.py:731} ▲▲▲ Log group end
[2026-12-09, 17:25:14 UTC] {yarn.py:48} INFO - YARN request GET http://10.0.3.226:8088/ws/v1/cluster/apps/application_1790248871652_167354
[2026-12-09, 17:25:14 UTC] {runner.py:490} WARNING - YARN application application_1790248871652_167354: FINISHED/FAILED. Scheduling Spark attempt 2
[2026-12-09, 17:25:14 UTC] {crypto.py:82} WARNING - empty cryptography key - values will not be stored encrypted.
[2026-12-09, 17:25:14 UTC] {taskinstance.py:288} INFO - Pausing task as DEFERRED. dag_id=games_opensearch, task_id=emr_GameRegionCounts__tg.run_spark_job, run_id=manual__2026-12-09T16:51:27.125464+00:00, execution_date=20261209T165127, start_date=20261209T172208
[2026-12-09, 17:25:14 UTC] {taskinstance.py:340} ▼ Post task execution logs
[2026-12-09, 17:25:15 UTC] {temporal.py:70} INFO - trigger starting
[2026-12-09, 17:25:15 UTC] {temporal.py:74} INFO - 54 seconds remaining; sleeping 10 seconds
[2026-12-09, 17:25:15 UTC] {local_task_job_runner.py:260} INFO - Task exited with return code 100 (task deferral)
[2026-12-09, 17:25:15 UTC] {local_task_job_runner.py:245} ▲▲▲ Log group end
[2026-12-09, 17:25:25 UTC] {temporal.py:74} INFO - 44 seconds remaining; sleeping 10 seconds
[2026-12-09, 17:25:35 UTC] {temporal.py:74} INFO - 34 seconds remaining; sleeping 10 seconds
[2026-12-09, 17:25:45 UTC] {temporal.py:74} INFO - 24 seconds remaining; sleeping 10 seconds
[2026-12-09, 17:25:55 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:25:56 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:25:57 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:25:58 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:25:59 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:26:00 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:26:01 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:26:02 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:26:03 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:26:04 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:26:05 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:26:06 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:26:07 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:26:08 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:26:09 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:26:10 UTC] {temporal.py:85} INFO - yielding event with payload DateTime(2026, 12, 9, 17, 26, 9, 628584, tzinfo=Timezone('UTC'))
[2026-12-09, 17:26:10 UTC] {triggerer_job_runner.py:631} INFO - Trigger games_opensearch/manual__2026-12-09T16:51:27.125464+00:00/emr_GameRegionCounts__tg.run_spark_job/-1/1 (ID 7) fired: TriggerEvent<DateTime(2026, 12, 9, 17, 26, 9, 628584, tzinfo=Timezone('UTC'))>
[2026-12-09, 17:26:12 UTC] {local_task_job_runner.py:123} ▼ Pre task execution logs
[2026-12-09, 17:26:12 UTC] {taskinstance.py:2613} INFO - Dependencies all met for dep_context=non-requeueable deps ti=<TaskInstance: games_opensearch.emr_GameRegionCounts__tg.run_spark_job manual__2026-12-09T16:51:27.125464+00:00 [queued]>
[2026-12-09, 17:26:12 UTC] {taskinstance.py:2613} INFO - Dependencies all met for dep_context=requeueable deps ti=<TaskInstance: games_opensearch.emr_GameRegionCounts__tg.run_spark_job manual__2026-12-09T16:51:27.125464+00:00 [queued]>
[2026-12-09, 17:26:12 UTC] {taskinstance.py:2864} INFO - Resuming after deferral
[2026-12-09, 17:26:12 UTC] {taskinstance.py:2889} INFO - Executing <Task(_YarnClusterSparkOperator): emr_GameRegionCounts__tg.run_spark_job> on 2026-12-09 16:51:27.125464+00:00
[2026-12-09, 17:26:12 UTC] {standard_task_runner.py:72} INFO - Started process 2717 to run task
[2026-12-09, 17:26:12 UTC] {standard_task_runner.py:104} INFO - Running: ['***', 'tasks', 'run', 'games_opensearch', 'emr_GameRegionCounts__tg.run_spark_job', 'manual__2026-12-09T16:51:27.125464+00:00', '--job-id', '976', '--raw', '--subdir', 'DAGS_FOLDER/batch/games/games_opensearch.py', '--cfg-path', '/tmp/tmpfoc_ey92']
[2026-12-09, 17:26:12 UTC] {standard_task_runner.py:105} INFO - Job 976: Subtask emr_GameRegionCounts__tg.run_spark_job
[2026-12-09, 17:26:12 UTC] {task_command.py:467} INFO - Running <TaskInstance: games_opensearch.emr_GameRegionCounts__tg.run_spark_job manual__2026-12-09T16:51:27.125464+00:00 [running]> on host 20e7ae72d398
[2026-12-09, 17:26:12 UTC] {taskinstance.py:731} ▲▲▲ Log group end
[2026-12-09, 17:26:12 UTC] {runner.py:316} INFO - Submitting Spark attempt 2 on 10.0.3.226 with tag gameregioncounts-2612091651-a2-6f51b11043cf4e9cb4e1597c0253d57f
[2026-12-09, 17:26:12 UTC] {base.py:84} INFO - Retrieving connection 'BATCH_EMR_SSH_CONNECTION'
[2026-12-09, 17:26:12 UTC] {ssh.py:312} WARNING - No Host Key Verification. This won't protect against Man-In-The-Middle attacks
[2026-12-09, 17:26:12 UTC] {transport.py:1944} INFO - Connected (version 2.0, client OpenSSH_9.9)
[2026-12-09, 17:26:13 UTC] {transport.py:1944} INFO - Authentication (publickey) successful!
[2026-12-09, 17:26:13 UTC] {ssh.py:497} INFO - Running command: timeout --kill-after=10s 120s spark-submit --conf spark.yarn.maxAppAttempts=1 --name GameRegionCounts --class com.gameram.batch.games.GameRegionCounts --master yarn --deploy-mode cluster --conf spark.yarn.submit.waitAppCompletion=false --conf spark.yarn.tags=gameregioncounts-2612091651-a2-6f51b11043cf4e9cb4e1597c0253d57f s3://gameram-personal/v.fedulov/etl_3.5.5_2.12-0.0.241-all.jar s3://gameram-jobs/data/etl/v0.0.241/batch/gameRegionCounts.yaml s3://gameram-jobs/data/etl/v0.0.241/batch/clickhouseConfig.yaml *** '2026-11-25 15:2026-12-09 15'
[2026-12-09, 17:26:16 UTC] {ssh.py:543} INFO - 26/12/09 17:26:16 WARN NativeCodeLoader: Unable to load native-hadoop library for your platform... using builtin-java classes where applicable
[2026-12-09, 17:26:16 UTC] {ssh.py:543} INFO - 26/12/09 17:26:16 WARN DependencyUtils: Skip remote jar s3://gameram-personal/v.fedulov/etl_3.5.5_2.12-0.0.241-all.jar.
[2026-12-09, 17:26:16 UTC] {ssh.py:543} INFO - 26/12/09 17:26:16 INFO DefaultNoHARMFailoverProxyProvider: Connecting to ResourceManager at ip-10-0-3-226.ec2.internal/10.0.3.226:8032
[2026-12-09, 17:26:17 UTC] {ssh.py:543} INFO - 26/12/09 17:26:16 INFO Configuration: resource-types.xml not found
[2026-12-09, 17:26:17 UTC] {ssh.py:543} INFO - 26/12/09 17:26:16 INFO ResourceUtils: Unable to find 'resource-types.xml'.
[2026-12-09, 17:26:17 UTC] {ssh.py:543} INFO - 26/12/09 17:26:16 INFO Client: Verifying our application has not requested more than the maximum memory capability of the cluster (5632 MB per container)
[2026-12-09, 17:26:17 UTC] {ssh.py:543} INFO - 26/12/09 17:26:16 INFO Client: Will allocate AM container, with 2432 MB memory including 384 MB overhead
[2026-12-09, 17:26:17 UTC] {ssh.py:543} INFO - 26/12/09 17:26:16 INFO Client: Setting up container launch context for our AM
[2026-12-09, 17:26:17 UTC] {ssh.py:543} INFO - 26/12/09 17:26:16 INFO Client: Setting up the launch environment for our AM container
[2026-12-09, 17:26:17 UTC] {ssh.py:543} INFO - 26/12/09 17:26:16 INFO Client: Preparing resources for our AM container
[2026-12-09, 17:26:17 UTC] {ssh.py:543} INFO - 26/12/09 17:26:16 WARN Client: Neither spark.yarn.jars nor spark.yarn.archive is set, falling back to uploading libraries under SPARK_HOME.
[2026-12-09, 17:26:18 UTC] {ssh.py:543} INFO - 26/12/09 17:26:18 INFO Client: Uploading resource file:/mnt/tmp/spark-29c25537-aae3-4e86-a71c-33e6a4f1db53/__spark_libs__6499018514777387450.zip -> hdfs://ip-10-0-3-226.ec2.internal:8020/user/hadoop/.sparkStaging/application_1790248871652_167363/__spark_libs__6499018514777387450.zip
[2026-12-09, 17:26:42 UTC] {local_task_job_runner.py:123} ▼ Pre task execution logs
[2026-12-09, 17:26:42 UTC] {taskinstance.py:2603} INFO - Dependencies not met for <TaskInstance: games_opensearch.emr_GameRegionCounts__tg.run_spark_job manual__2026-12-09T16:51:27.125464+00:00 [running]>, dependency 'Task Instance State' FAILED: Task is in the 'running' state.
[2026-12-09, 17:26:42 UTC] {taskinstance.py:2603} INFO - Dependencies not met for <TaskInstance: games_opensearch.emr_GameRegionCounts__tg.run_spark_job manual__2026-12-09T16:51:27.125464+00:00 [running]>, dependency 'Task Instance Not Running' FAILED: Task is in the running state
[2026-12-09, 17:26:42 UTC] {local_task_job_runner.py:166} INFO - Task is not able to be run
[2026-12-09, 17:27:34 UTC] {ssh.py:543} INFO - 26/12/09 17:27:34 WARN DataStreamer: Exception in createBlockOutputStream blk_1076354322_5337057
[2026-12-09, 17:27:34 UTC] {ssh.py:543} INFO - java.net.SocketTimeoutException: 75000 millis timeout while waiting for channel to be ready for read. ch : java.nio.channels.SocketChannel[connected local=/10.0.3.226:36934 remote=/10.0.3.102:9866]
[2026-12-09, 17:27:34 UTC] {ssh.py:543} INFO - 	at org.apache.hadoop.net.SocketIOWithTimeout.doIO(SocketIOWithTimeout.java:163) ~[hadoop-client-api-3.4.1-amzn-2.jar:?]
[2026-12-09, 17:27:34 UTC] {ssh.py:543} INFO - 	at org.apache.hadoop.net.SocketInputStream.read(SocketInputStream.java:161) ~[hadoop-client-api-3.4.1-amzn-2.jar:?]
[2026-12-09, 17:27:34 UTC] {ssh.py:543} INFO - 	at org.apache.hadoop.net.SocketInputStream.read(SocketInputStream.java:131) ~[hadoop-client-api-3.4.1-amzn-2.jar:?]
[2026-12-09, 17:27:34 UTC] {ssh.py:543} INFO - 	at org.apache.hadoop.net.SocketInputStream.read(SocketInputStream.java:118) ~[hadoop-client-api-3.4.1-amzn-2.jar:?]
[2026-12-09, 17:27:34 UTC] {ssh.py:543} INFO - 	at java.io.FilterInputStream.read(FilterInputStream.java:82) ~[?:?]
[2026-12-09, 17:27:34 UTC] {ssh.py:543} INFO - 	at java.io.FilterInputStream.read(FilterInputStream.java:82) ~[?:?]
[2026-12-09, 17:27:34 UTC] {ssh.py:543} INFO - 	at org.apache.hadoop.hdfs.protocolPB.PBHelperClient.vintPrefixed(PBHelperClient.java:544) ~[hadoop-client-api-3.4.1-amzn-2.jar:?]
[2026-12-09, 17:27:34 UTC] {ssh.py:543} INFO - 	at org.apache.hadoop.hdfs.DataStreamer.createBlockOutputStream(DataStreamer.java:1931) [hadoop-client-api-3.4.1-amzn-2.jar:?]
[2026-12-09, 17:27:34 UTC] {ssh.py:543} INFO - 	at org.apache.hadoop.hdfs.DataStreamer.setupPipelineForCreate(DataStreamer.java:1842) [hadoop-client-api-3.4.1-amzn-2.jar:?]
[2026-12-09, 17:27:34 UTC] {ssh.py:543} INFO - 	at org.apache.hadoop.hdfs.DataStreamer.run(DataStreamer.java:752) [hadoop-client-api-3.4.1-amzn-2.jar:?]
[2026-12-09, 17:27:34 UTC] {ssh.py:543} INFO - 26/12/09 17:27:34 WARN DataStreamer: Error Recovery for BP-616676460-10.0.3.226-1790248839268:blk_1076354322_5337057 in pipeline [DatanodeInfoWithStorage[10.0.3.102:9866,DS-f028a3b1-b348-40c1-b030-2c1c56e03d7a,DISK], DatanodeInfoWithStorage[10.0.3.163:9866,DS-10836ecf-0255-4e79-8921-db1a6e53f888,DISK], DatanodeInfoWithStorage[10.0.3.68:9866,DS-2a9b7fb3-3886-42eb-9b1c-e6782b3b591a,DISK]]: datanode 0(DatanodeInfoWithStorage[10.0.3.102:9866,DS-f028a3b1-b348-40c1-b030-2c1c56e03d7a,DISK]) is bad.
[2026-12-09, 17:27:34 UTC] {ssh.py:543} INFO - 26/12/09 17:27:34 WARN DataStreamer: Abandoning BP-616676460-10.0.3.226-1790248839268:blk_1076354322_5337057
[2026-12-09, 17:27:34 UTC] {ssh.py:543} INFO - 26/12/09 17:27:34 WARN DataStreamer: Excluding datanode DatanodeInfoWithStorage[10.0.3.102:9866,DS-f028a3b1-b348-40c1-b030-2c1c56e03d7a,DISK]
[2026-12-09, 17:27:34 UTC] {ssh.py:543} INFO - 26/12/09 17:27:34 INFO EMRFSToS3AConfigMapping: Mapping EMRFS config fs.s3.sts.endpoint to S3A config fs.s3a.assumed.role.sts.endpoint
[2026-12-09, 17:27:34 UTC] {ssh.py:543} INFO - 26/12/09 17:27:34 INFO EMRFSToS3AConfigMapping: Mapping EMRFS config fs.s3.buffer.dir to S3A config fs.s3a.buffer.dir
[2026-12-09, 17:27:34 UTC] {ssh.py:543} INFO - 26/12/09 17:27:34 INFO MetricsConfig: Loaded properties from hadoop-metrics2.properties
[2026-12-09, 17:27:34 UTC] {ssh.py:543} INFO - 26/12/09 17:27:34 INFO MetricsSystemImpl: Scheduled Metric snapshot period at 300 second(s).
[2026-12-09, 17:27:34 UTC] {ssh.py:543} INFO - 26/12/09 17:27:34 INFO MetricsSystemImpl: s3a-file-system metrics system started
[2026-12-09, 17:27:34 UTC] {ssh.py:543} INFO - SLF4J: Failed to load class "org.slf4j.impl.StaticLoggerBinder".
[2026-12-09, 17:27:34 UTC] {ssh.py:543} INFO - SLF4J: Defaulting to no-operation (NOP) logger implementation
[2026-12-09, 17:27:34 UTC] {ssh.py:543} INFO - SLF4J: See http://www.slf4j.org/codes.html#StaticLoggerBinder for further details.
[2026-12-09, 17:27:35 UTC] {ssh.py:543} INFO - 26/12/09 17:27:35 INFO Client: Uploading resource s3://gameram-personal/v.fedulov/etl_3.5.5_2.12-0.0.241-all.jar -> hdfs://ip-10-0-3-226.ec2.internal:8020/user/hadoop/.sparkStaging/application_1790248871652_167363/etl_3.5.5_2.12-0.0.241-all.jar
[2026-12-09, 17:27:37 UTC] {ssh.py:543} INFO - 26/12/09 17:27:37 INFO Client: Uploading resource file:/etc/hudi/conf.dist/hudi-defaults.conf -> hdfs://ip-10-0-3-226.ec2.internal:8020/user/hadoop/.sparkStaging/application_1790248871652_167363/hudi-defaults.conf
[2026-12-09, 17:27:37 UTC] {ssh.py:543} INFO - 26/12/09 17:27:37 INFO Client: Uploading resource file:/mnt/tmp/spark-29c25537-aae3-4e86-a71c-33e6a4f1db53/__spark_conf__12921459546357340098.zip -> hdfs://ip-10-0-3-226.ec2.internal:8020/user/hadoop/.sparkStaging/application_1790248871652_167363/__spark_conf__.zip
[2026-12-09, 17:28:14 UTC] {ssh.py:543} INFO - 26/12/09 17:28:14 INFO ShutdownHookManager: Shutdown hook called
[2026-12-09, 17:28:14 UTC] {ssh.py:543} INFO - 26/12/09 17:28:14 INFO ShutdownHookManager: Deleting directory /mnt/tmp/spark-29c25537-aae3-4e86-a71c-33e6a4f1db53
[2026-12-09, 17:28:14 UTC] {ssh.py:543} INFO - 26/12/09 17:28:14 INFO ShutdownHookManager: Deleting directory /mnt/tmp/spark-aaa0ff8b-932f-4c4a-964e-4441a7c56670
[2026-12-09, 17:28:24 UTC] {remote.py:66} INFO - SSH command `timeout --kill-after=10s 120s spark-submit --conf spark.yarn.maxAppAttempts=1 --name GameRegionCounts --class com.gameram.batch.games.GameRegionCounts --master yarn --deploy-mode cluster --conf spark.yarn.submit.waitAppCompletion=false --conf spark.yarn.tags=gameregioncounts-2612091651-a2-6f51b11043cf4e9cb4e1597c0253d57f s3://gameram-personal/v.fedulov/etl_3.5.5_2.12-0.0.241-all.jar s3://gameram-jobs/data/etl/v0.0.241/batch/gameRegionCounts.yaml s3://gameram-jobs/data/etl/v0.0.241/batch/clickhouseConfig.yaml *** '2026-11-25 15:2026-12-09 15'` on host `10.0.3.226` completed with exit code `-1`
[2026-12-09, 17:28:24 UTC] {yarn.py:48} INFO - YARN request GET http://10.0.3.226:8088/ws/v1/cluster/apps?applicationTags=gameregioncounts-2612091651-a2-6f51b11043cf4e9cb4e1597c0253d57f
[2026-12-09, 17:28:24 UTC] {crypto.py:82} WARNING - empty cryptography key - values will not be stored encrypted.
[2026-12-09, 17:28:24 UTC] {taskinstance.py:288} INFO - Pausing task as DEFERRED. dag_id=games_opensearch, task_id=emr_GameRegionCounts__tg.run_spark_job, run_id=manual__2026-12-09T16:51:27.125464+00:00, execution_date=20261209T165127, start_date=20261209T172208
[2026-12-09, 17:28:24 UTC] {taskinstance.py:340} ▼ Post task execution logs
[2026-12-09, 17:28:25 UTC] {temporal.py:70} INFO - trigger starting
[2026-12-09, 17:28:25 UTC] {temporal.py:74} INFO - 54 seconds remaining; sleeping 10 seconds
[2026-12-09, 17:28:25 UTC] {local_task_job_runner.py:260} INFO - Task exited with return code 100 (task deferral)
[2026-12-09, 17:28:25 UTC] {local_task_job_runner.py:245} ▲▲▲ Log group end
[2026-12-09, 17:28:35 UTC] {temporal.py:74} INFO - 44 seconds remaining; sleeping 10 seconds
[2026-12-09, 17:28:45 UTC] {temporal.py:74} INFO - 34 seconds remaining; sleeping 10 seconds
[2026-12-09, 17:28:55 UTC] {temporal.py:74} INFO - 24 seconds remaining; sleeping 10 seconds
[2026-12-09, 17:29:05 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:29:06 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:29:07 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:29:08 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:29:09 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:29:10 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:29:11 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:29:12 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:29:13 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:29:14 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:29:15 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:29:16 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:29:17 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:29:18 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:29:19 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:29:20 UTC] {temporal.py:85} INFO - yielding event with payload DateTime(2026, 12, 9, 17, 29, 19, 763617, tzinfo=Timezone('UTC'))
[2026-12-09, 17:29:20 UTC] {triggerer_job_runner.py:631} INFO - Trigger games_opensearch/manual__2026-12-09T16:51:27.125464+00:00/emr_GameRegionCounts__tg.run_spark_job/-1/1 (ID 8) fired: TriggerEvent<DateTime(2026, 12, 9, 17, 29, 19, 763617, tzinfo=Timezone('UTC'))>
[2026-12-09, 17:29:23 UTC] {local_task_job_runner.py:123} ▼ Pre task execution logs
[2026-12-09, 17:29:23 UTC] {taskinstance.py:2613} INFO - Dependencies all met for dep_context=non-requeueable deps ti=<TaskInstance: games_opensearch.emr_GameRegionCounts__tg.run_spark_job manual__2026-12-09T16:51:27.125464+00:00 [queued]>
[2026-12-09, 17:29:23 UTC] {taskinstance.py:2613} INFO - Dependencies all met for dep_context=requeueable deps ti=<TaskInstance: games_opensearch.emr_GameRegionCounts__tg.run_spark_job manual__2026-12-09T16:51:27.125464+00:00 [queued]>
[2026-12-09, 17:29:23 UTC] {taskinstance.py:2864} INFO - Resuming after deferral
[2026-12-09, 17:29:23 UTC] {taskinstance.py:2889} INFO - Executing <Task(_YarnClusterSparkOperator): emr_GameRegionCounts__tg.run_spark_job> on 2026-12-09 16:51:27.125464+00:00
[2026-12-09, 17:29:23 UTC] {standard_task_runner.py:72} INFO - Started process 2759 to run task
[2026-12-09, 17:29:23 UTC] {standard_task_runner.py:104} INFO - Running: ['***', 'tasks', 'run', 'games_opensearch', 'emr_GameRegionCounts__tg.run_spark_job', 'manual__2026-12-09T16:51:27.125464+00:00', '--job-id', '978', '--raw', '--subdir', 'DAGS_FOLDER/batch/games/games_opensearch.py', '--cfg-path', '/tmp/tmpgxehu2tl']
[2026-12-09, 17:29:23 UTC] {standard_task_runner.py:105} INFO - Job 978: Subtask emr_GameRegionCounts__tg.run_spark_job
[2026-12-09, 17:29:23 UTC] {task_command.py:467} INFO - Running <TaskInstance: games_opensearch.emr_GameRegionCounts__tg.run_spark_job manual__2026-12-09T16:51:27.125464+00:00 [running]> on host 20e7ae72d398
[2026-12-09, 17:29:23 UTC] {taskinstance.py:731} ▲▲▲ Log group end
[2026-12-09, 17:29:23 UTC] {yarn.py:48} INFO - YARN request GET http://10.0.3.226:8088/ws/v1/cluster/apps?applicationTags=gameregioncounts-2612091651-a2-6f51b11043cf4e9cb4e1597c0253d57f
[2026-12-09, 17:29:23 UTC] {crypto.py:82} WARNING - empty cryptography key - values will not be stored encrypted.
[2026-12-09, 17:29:23 UTC] {taskinstance.py:288} INFO - Pausing task as DEFERRED. dag_id=games_opensearch, task_id=emr_GameRegionCounts__tg.run_spark_job, run_id=manual__2026-12-09T16:51:27.125464+00:00, execution_date=20261209T165127, start_date=20261209T172208
[2026-12-09, 17:29:23 UTC] {taskinstance.py:340} ▼ Post task execution logs
[2026-12-09, 17:29:24 UTC] {local_task_job_runner.py:260} INFO - Task exited with return code 100 (task deferral)
[2026-12-09, 17:29:24 UTC] {local_task_job_runner.py:245} ▲▲▲ Log group end
[2026-12-09, 17:29:25 UTC] {temporal.py:70} INFO - trigger starting
[2026-12-09, 17:29:25 UTC] {temporal.py:74} INFO - 53 seconds remaining; sleeping 10 seconds
[2026-12-09, 17:29:35 UTC] {temporal.py:74} INFO - 43 seconds remaining; sleeping 10 seconds
[2026-12-09, 17:29:45 UTC] {temporal.py:74} INFO - 33 seconds remaining; sleeping 10 seconds
[2026-12-09, 17:29:55 UTC] {temporal.py:74} INFO - 23 seconds remaining; sleeping 10 seconds
[2026-12-09, 17:30:05 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:30:06 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:30:07 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:30:08 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:30:09 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:30:10 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:30:11 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:30:12 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:30:13 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:30:14 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:30:15 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:30:16 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:30:17 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:30:18 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:30:19 UTC] {temporal.py:85} INFO - yielding event with payload DateTime(2026, 12, 9, 17, 30, 18, 613940, tzinfo=Timezone('UTC'))
[2026-12-09, 17:30:19 UTC] {triggerer_job_runner.py:631} INFO - Trigger games_opensearch/manual__2026-12-09T16:51:27.125464+00:00/emr_GameRegionCounts__tg.run_spark_job/-1/1 (ID 9) fired: TriggerEvent<DateTime(2026, 12, 9, 17, 30, 18, 613940, tzinfo=Timezone('UTC'))>
[2026-12-09, 17:30:22 UTC] {local_task_job_runner.py:123} ▼ Pre task execution logs
[2026-12-09, 17:30:22 UTC] {taskinstance.py:2613} INFO - Dependencies all met for dep_context=non-requeueable deps ti=<TaskInstance: games_opensearch.emr_GameRegionCounts__tg.run_spark_job manual__2026-12-09T16:51:27.125464+00:00 [queued]>
[2026-12-09, 17:30:22 UTC] {taskinstance.py:2613} INFO - Dependencies all met for dep_context=requeueable deps ti=<TaskInstance: games_opensearch.emr_GameRegionCounts__tg.run_spark_job manual__2026-12-09T16:51:27.125464+00:00 [queued]>
[2026-12-09, 17:30:22 UTC] {taskinstance.py:2864} INFO - Resuming after deferral
[2026-12-09, 17:30:22 UTC] {taskinstance.py:2889} INFO - Executing <Task(_YarnClusterSparkOperator): emr_GameRegionCounts__tg.run_spark_job> on 2026-12-09 16:51:27.125464+00:00
[2026-12-09, 17:30:22 UTC] {standard_task_runner.py:72} INFO - Started process 2781 to run task
[2026-12-09, 17:30:22 UTC] {standard_task_runner.py:104} INFO - Running: ['***', 'tasks', 'run', 'games_opensearch', 'emr_GameRegionCounts__tg.run_spark_job', 'manual__2026-12-09T16:51:27.125464+00:00', '--job-id', '979', '--raw', '--subdir', 'DAGS_FOLDER/batch/games/games_opensearch.py', '--cfg-path', '/tmp/tmpr18amnt7']
[2026-12-09, 17:30:22 UTC] {standard_task_runner.py:105} INFO - Job 979: Subtask emr_GameRegionCounts__tg.run_spark_job
[2026-12-09, 17:30:22 UTC] {task_command.py:467} INFO - Running <TaskInstance: games_opensearch.emr_GameRegionCounts__tg.run_spark_job manual__2026-12-09T16:51:27.125464+00:00 [running]> on host 20e7ae72d398
[2026-12-09, 17:30:22 UTC] {taskinstance.py:731} ▲▲▲ Log group end
[2026-12-09, 17:30:22 UTC] {yarn.py:48} INFO - YARN request GET http://10.0.3.226:8088/ws/v1/cluster/apps?applicationTags=gameregioncounts-2612091651-a2-6f51b11043cf4e9cb4e1597c0253d57f
[2026-12-09, 17:30:22 UTC] {crypto.py:82} WARNING - empty cryptography key - values will not be stored encrypted.
[2026-12-09, 17:30:22 UTC] {taskinstance.py:288} INFO - Pausing task as DEFERRED. dag_id=games_opensearch, task_id=emr_GameRegionCounts__tg.run_spark_job, run_id=manual__2026-12-09T16:51:27.125464+00:00, execution_date=20261209T165127, start_date=20261209T172208
[2026-12-09, 17:30:22 UTC] {taskinstance.py:340} ▼ Post task execution logs
[2026-12-09, 17:30:23 UTC] {temporal.py:70} INFO - trigger starting
[2026-12-09, 17:30:23 UTC] {temporal.py:74} INFO - 49 seconds remaining; sleeping 10 seconds
[2026-12-09, 17:30:24 UTC] {local_task_job_runner.py:260} INFO - Task exited with return code 100 (task deferral)
[2026-12-09, 17:30:24 UTC] {local_task_job_runner.py:245} ▲▲▲ Log group end
[2026-12-09, 17:30:33 UTC] {temporal.py:74} INFO - 39 seconds remaining; sleeping 10 seconds
[2026-12-09, 17:30:43 UTC] {temporal.py:74} INFO - 29 seconds remaining; sleeping 10 seconds
[2026-12-09, 17:30:53 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:30:54 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:30:55 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:30:56 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:30:57 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:30:58 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:30:59 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:31:00 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:31:01 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:31:02 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:31:03 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:31:04 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:31:05 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:31:06 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:31:07 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:31:08 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:31:09 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:31:10 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:31:11 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:31:12 UTC] {temporal.py:79} INFO - sleeping 1 second...
[2026-12-09, 17:31:13 UTC] {temporal.py:85} INFO - yielding event with payload DateTime(2026, 12, 9, 17, 31, 12, 535382, tzinfo=Timezone('UTC'))
[2026-12-09, 17:31:13 UTC] {triggerer_job_runner.py:631} INFO - Trigger games_opensearch/manual__2026-12-09T16:51:27.125464+00:00/emr_GameRegionCounts__tg.run_spark_job/-1/1 (ID 10) fired: TriggerEvent<DateTime(2026, 12, 9, 17, 31, 12, 535382, tzinfo=Timezone('UTC'))>
```


A:

• I’ll trace the two Spark attempts against the runner’s retry logic and check why the YARN response logs are missing.

• E2E #3 confirmed that Airflow starts a replacement after a Spark failure. It didn’t confirm that the replacement can finish successfully.

- **Attempt 1** reached `FINISHED/FAILED` at 17:25:14 UTC. Airflow resumed the same task try and started attempt 2 with a fresh tag at 17:26:12.
- **Attempt 2** hit a 75-second HDFS DataNode read timeout while staging Spark libraries. The remote submit command then hit its 120-second limit, and SSH returned `-1` without a `Submitted application` confirmation. The runner treated the submission as ambiguous and looked it up by tag to avoid a duplicate.

The excerpt ends when the five-minute lookup timer fires, before the next task log. The YARN response bodies are at `DEBUG`, which explains why this INFO log shows only the requests. To close out this run, check the task log immediately after **17:31:13 UTC** and query YARN for `application_1790248871652_167363`. The first application's `/appattempts` endpoint can also verify its ApplicationMaster attempt count. [YARN REST API](https://hadoop.apache.org/docs/r3.4.1/hadoop-yarn/hadoop-yarn-site/ResourceManagerRest.html)

I recorded the result in [E2E-03](/workspace/data/.local/MLDE-667-af-spark.md:287).


Q:

› oops, my bad, I miss that log is interrupded, the rest is: '''
[2026-12-09T17:31:13.467+0000] {temporal.py:85} INFO - yielding event with payload DateTime(2026, 12, 9, 17, 31, 12, 535382, tzinfo=Timezone('UTC'))
[2026-12-09T17:31:13.467+0000] {triggerer_job_runner.py:631} INFO - Trigger games_opensearch/manual__2026-12-09T16:51:27.125464+00:00/emr_GameRegionCounts__tg.run_spark_job/-1/1 (ID 10) fired: TriggerEvent<DateTime(2026, 12, 9, 17, 31, 12, 535382, tzinfo=Timezone('UTC'))>
[2026-12-09T17:31:16.135+0000] {local_task_job_runner.py:123} INFO - ::group::Pre task execution logs
[2026-12-09T17:31:16.146+0000] {taskinstance.py:2613} INFO - Dependencies all met for dep_context=non-requeueable deps ti=<TaskInstance: games_opensearch.emr_GameRegionCounts__tg.run_spark_job manual__2026-12-09T16:51:27.125464+00:00 [queued]>
[2026-12-09T17:31:16.150+0000] {taskinstance.py:2613} INFO - Dependencies all met for dep_context=requeueable deps ti=<TaskInstance: games_opensearch.emr_GameRegionCounts__tg.run_spark_job manual__2026-12-09T16:51:27.125464+00:00 [queued]>
[2026-12-09T17:31:16.150+0000] {taskinstance.py:2864} INFO - Resuming after deferral
[2026-12-09T17:31:16.157+0000] {taskinstance.py:2889} INFO - Executing <Task(_YarnClusterSparkOperator): emr_GameRegionCounts__tg.run_spark_job> on 2026-12-09 16:51:27.125464+00:00
[2026-12-09T17:31:16.162+0000] {standard_task_runner.py:72} INFO - Started process 2803 to run task
[2026-12-09T17:31:16.165+0000] {standard_task_runner.py:104} INFO - Running: ['***', 'tasks', 'run', 'games_opensearch', 'emr_GameRegionCounts__tg.run_spark_job', 'manual__2026-12-09T16:51:27.125464+00:00', '--job-id', '980', '--raw', '--subdir', 'DAGS_FOLDER/batch/games/games_opensearch.py', '--cfg-path', '/tmp/tmpell3upnk']
[2026-12-09T17:31:16.165+0000] {standard_task_runner.py:105} INFO - Job 980: Subtask emr_GameRegionCounts__tg.run_spark_job
[2026-12-09T17:31:16.203+0000] {task_command.py:467} INFO - Running <TaskInstance: games_opensearch.emr_GameRegionCounts__tg.run_spark_job manual__2026-12-09T16:51:27.125464+00:00 [running]> on host 20e7ae72d398
[2026-12-09T17:31:16.263+0000] {taskinstance.py:731} INFO - ::endgroup::
[2026-12-09T17:31:16.272+0000] {yarn.py:48} INFO - YARN request GET http://10.0.3.226:8088/ws/v1/cluster/apps?applicationTags=gameregioncounts-2612091651-a2-6f51b11043cf4e9cb4e1597c0253d57f
[2026-12-09T17:31:16.545+0000] {taskinstance.py:3311} ERROR - Task failed with exception
Traceback (most recent call last):
  File "/usr/local/airflow/.local/lib/python3.11/site-packages/airflow/models/taskinstance.py", line 767, in _execute_task
    result = _execute_callable(context=context, **execute_callable_kwargs)
             ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/usr/local/airflow/.local/lib/python3.11/site-packages/airflow/models/taskinstance.py", line 733, in _execute_callable
    return ExecutionCallableRunner(
           ^^^^^^^^^^^^^^^^^^^^^^^^
  File "/usr/local/airflow/.local/lib/python3.11/site-packages/airflow/utils/operator_helpers.py", line 252, in run
    return self.func(*args, **kwargs)
           ^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/usr/local/airflow/.local/lib/python3.11/site-packages/airflow/models/baseoperator.py", line 1804, in resume_execution
    return execute_callable(context)
           ^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/usr/local/airflow/dags/extentions/spark/runner.py", line 261, in resume_polling
    return self._advance(context)
           ^^^^^^^^^^^^^^^^^^^^^^
  File "/usr/local/airflow/dags/extentions/spark/runner.py", line 288, in _advance
    return self._poll(ti, attempt)
           ^^^^^^^^^^^^^^^^^^^^^^^
  File "/usr/local/airflow/dags/extentions/spark/runner.py", line 388, in _poll
    raise self._lookup_timeout(attempt)
airflow.exceptions.AirflowFailException: Could not reconcile YARN submission gameregioncounts-2612091651-a2-6f51b11043cf4e9cb4e1597c0253d57f before the lookup deadline
[2026-12-09T17:31:16.553+0000] {taskinstance.py:1225} INFO - Immediate failure requested. Marking task as FAILED. dag_id=games_opensearch, task_id=emr_GameRegionCounts__tg.run_spark_job, run_id=manual__2026-12-09T16:51:27.125464+00:00, execution_date=20261209T165127, start_date=20261209T172208, end_date=20261209T173116
[2026-12-09T17:31:16.553+0000] {taskinstance.py:1563} INFO - Executing callback at index 0: _cancel_failed_task
[2026-12-09T17:31:16.559+0000] {yarn.py:48} INFO - YARN request GET http://10.0.3.226:8088/ws/v1/cluster/apps?applicationTags=gameregioncounts-2612091651-a2-6f51b11043cf4e9cb4e1597c0253d57f
[2026-12-09T17:31:18.831+0000] {yarn.py:48} INFO - YARN request GET http://10.0.3.226:8088/ws/v1/cluster/apps?applicationTags=gameregioncounts-2612091651-a2-6f51b11043cf4e9cb4e1597c0253d57f
[2026-12-09T17:31:21.107+0000] {yarn.py:48} INFO - YARN request GET http://10.0.3.226:8088/ws/v1/cluster/apps?applicationTags=gameregioncounts-2612091651-a2-6f51b11043cf4e9cb4e1597c0253d57f
[2026-12-09T17:31:21.378+0000] {runner.py:518} WARNING - No YARN application visible for submission tag gameregioncounts-2612091651-a2-6f51b11043cf4e9cb4e1597c0253d57f
[2026-12-09T17:31:21.390+0000] {taskinstance.py:340} INFO - ::group::Post task execution logs
[2026-12-09T17:31:21.390+0000] {standard_task_runner.py:124} ERROR - Failed to execute job 980 for task emr_GameRegionCounts__tg.run_spark_job (Could not reconcile YARN submission gameregioncounts-2612091651-a2-6f51b11043cf4e9cb4e1597c0253d57f before the lookup deadline; 2803)
Traceback (most recent call last):
  File "/usr/local/airflow/.local/lib/python3.11/site-packages/airflow/task/task_runner/standard_task_runner.py", line 117, in _start_by_fork
    ret = args.func(args, dag=self.dag)
          ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/usr/local/airflow/.local/lib/python3.11/site-packages/airflow/cli/cli_config.py", line 49, in command
    return func(*args, **kwargs)
           ^^^^^^^^^^^^^^^^^^^^^
  File "/usr/local/airflow/.local/lib/python3.11/site-packages/airflow/utils/cli.py", line 116, in wrapper
    return f(*args, **kwargs)
           ^^^^^^^^^^^^^^^^^^
  File "/usr/local/airflow/.local/lib/python3.11/site-packages/airflow/cli/commands/task_command.py", line 483, in task_run
    task_return_code = _run_task_by_selected_method(args, _dag, ti)
                       ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/usr/local/airflow/.local/lib/python3.11/site-packages/airflow/cli/commands/task_command.py", line 256, in _run_task_by_selected_method
    return _run_raw_task(args, ti)
           ^^^^^^^^^^^^^^^^^^^^^^^
  File "/usr/local/airflow/.local/lib/python3.11/site-packages/airflow/cli/commands/task_command.py", line 341, in _run_raw_task
    return ti._run_raw_task(
           ^^^^^^^^^^^^^^^^^
  File "/usr/local/airflow/.local/lib/python3.11/site-packages/airflow/utils/session.py", line 97, in wrapper
    return func(*args, session=session, **kwargs)
           ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/usr/local/airflow/.local/lib/python3.11/site-packages/airflow/models/taskinstance.py", line 3005, in _run_raw_task
    return _run_raw_task(
           ^^^^^^^^^^^^^^
  File "/usr/local/airflow/.local/lib/python3.11/site-packages/airflow/models/taskinstance.py", line 273, in _run_raw_task
    TaskInstance._execute_task_with_callbacks(
  File "/usr/local/airflow/.local/lib/python3.11/site-packages/airflow/models/taskinstance.py", line 3159, in _execute_task_with_callbacks
    result = self._execute_task(context, task_orig)
             ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/usr/local/airflow/.local/lib/python3.11/site-packages/airflow/models/taskinstance.py", line 3183, in _execute_task
    return _execute_task(self, context, task_orig)
           ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/usr/local/airflow/.local/lib/python3.11/site-packages/airflow/models/taskinstance.py", line 767, in _execute_task
    result = _execute_callable(context=context, **execute_callable_kwargs)
             ^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/usr/local/airflow/.local/lib/python3.11/site-packages/airflow/models/taskinstance.py", line 733, in _execute_callable
    return ExecutionCallableRunner(
           ^^^^^^^^^^^^^^^^^^^^^^^^
  File "/usr/local/airflow/.local/lib/python3.11/site-packages/airflow/utils/operator_helpers.py", line 252, in run
    return self.func(*args, **kwargs)
           ^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/usr/local/airflow/.local/lib/python3.11/site-packages/airflow/models/baseoperator.py", line 1804, in resume_execution
    return execute_callable(context)
           ^^^^^^^^^^^^^^^^^^^^^^^^^
  File "/usr/local/airflow/dags/extentions/spark/runner.py", line 261, in resume_polling
    return self._advance(context)
           ^^^^^^^^^^^^^^^^^^^^^^
  File "/usr/local/airflow/dags/extentions/spark/runner.py", line 288, in _advance
    return self._poll(ti, attempt)
           ^^^^^^^^^^^^^^^^^^^^^^^
  File "/usr/local/airflow/dags/extentions/spark/runner.py", line 388, in _poll
    raise self._lookup_timeout(attempt)
airflow.exceptions.AirflowFailException: Could not reconcile YARN submission gameregioncounts-2612091651-a2-6f51b11043cf4e9cb4e1597c0253d57f before the lookup deadline
[2026-12-09T17:31:22.788+0000] {local_task_job_runner.py:266} INFO - Task exited with return code 1
[2026-12-09T17:31:22.789+0000] {local_task_job_runner.py:245} INFO - ::endgroup::
'''


A:

• The continuation confirms the task’s final state. I’ll add the lookup failure and the cleanup result to the E2E notes.

• The rest of the log confirms that Airflow marked the task `FAILED` at **17:31:16 UTC**, just after the five-minute lookup deadline. The failure callback checked the second attempt’s tag three more times and found no visible YARN application. The runner made no third submission, avoiding a possible duplicate while the second submission’s outcome was uncertain.

This run verified the retry after attempt 1 failed, then exercised the ambiguous-submission behavior planned for E2E #7. **E2E #3 still needs a successful second attempt and verification of the first application’s ApplicationMaster attempt count.** I updated [E2E-03](/workspace/data/.local/MLDE-667-af-spark.md:287).


Q:

› and there is no application_1790248871652_167363 in yarn


A:

• I’ll add the direct YARN check to the E2E notes.

• That confirms YARN had no record of the second application when checked. The ID in the HDFS staging path shows Spark had an ID to stage files under, but the submit command timed out before it reported a successful submission. I recorded the direct YARN check in [E2E-03](/workspace/data/.local/MLDE-667-af-spark.md:287).


Q:

› Explain please, what we seen was expected behaviour?


A:

• Yes. The runner behaved as designed, but E2E #3 still fell short of its success criterion.

1. **The first Spark application failed.** YARN reported `FINISHED/FAILED`, so Airflow started attempt 2 with a fresh tag. That’s the retry behavior #3 was meant to verify.
2. **The replacement timed out during HDFS staging.** SSH returned `-1`, which means it received no exit status. From the runner’s point of view, YARN might have accepted the application before the connection closed. The runner therefore looked it up by tag.
3. **The lookup deadline expired.** The runner failed the task without starting attempt 3. `max_attempts=3` is a ceiling. An ambiguous submission can stop the run early because launching another application could duplicate work. Your later YARN check confirmed the replacement ID was absent.

So we verified both the retry after a confirmed Spark failure and the cutoff after an ambiguous submission. **To pass #3, we still need the replacement application to succeed and to verify the first application’s YARN attempt count.**


Q:

› I'm not happy with this result, but we have to deal with it tomorrow. I have to run now.


A:

• We’ll pick up tomorrow with the HDFS staging timeout and whether the runner should handle that failure differently. The run and its outcome are recorded in [E2E-03](/workspace/data/.local/MLDE-667-af-spark.md:287). See you tomorrow.


Q:

› Export today’s session, please


A:

• I’ll use the export-session-dialog skill to save today’s conversation as a Markdown transcript.

## 2026-12-10 airflow spark-submit

Q:

› Hi, where were we?


A:

• We paused during E2E test #3 for the batch Spark runner in `games_opensearch`.

- The first Spark application reported `FINISHED/FAILED`. Airflow correctly submitted a replacement with a fresh tag.
- The replacement hit an HDFS DataNode timeout while staging Spark libraries. The SSH command timed out without a confirmed exit status, so the runner searched YARN by tag for five minutes, then failed the task without starting a third submission. Your direct YARN check also found no record of the replacement application.

The runner followed the current policy for an ambiguous submission. **The open question is whether we want to handle this kind of staging failure differently.** E2E #3 still needs a successful replacement and verification of the first application’s YARN ApplicationMaster attempt count. [E2E-03 notes](/workspace/data/.local/MLDE-667-af-spark.md:287)


Q:

› Yes, we have to clarify and tune-up our 'state machine'. But before that we need to fix tests, that suffer from hardcoded conditions. For example: '''======================================================================================================================= FAILURES =======================================================================================================================
_________________________________________________________________________________ SparkRunnerTest.test_pyspark_submission_orders_defaults_job_options_and_runner_flags _________________________________________________________________________________
tests/dags/test_spark_runner.py:323: in test_pyspark_submission_orders_defaults_job_options_and_runner_flags
    self.assertEqual(
E   AssertionError: Lists differ: ['spa[24 chars]park.executor.memory=2g', '--conf', 'spark.yar[475 chars]-07'] != ['spa[24 chars]park.yarn.maxAppAttempts=1', '--conf', 'spark.[516 chars]-07']
E
E   First differing element 2:
E   'spark.executor.memory=2g'
E   'spark.yarn.maxAppAttempts=1'
E
E   Second list contains 2 additional elements.
E   First extra element 28:
E   '--date'
E
E   Diff is 686 characters long. Set self.maxDiff to None to see it.
'''


A:

• I’ll check the current runner contract and update the tests to assert option precedence and command boundaries without assuming a fixed list of defaults.

• I reproduced four failures. The tests still expect built-in options to be prepended, the old SSH completion message, and YARN responses at INFO. I’ll update those assertions and tie the timing checks to their fixtures.

• Fixed all four failing Spark runner tests. The PySpark test now verifies that explicit runner defaults replace the built-in options, and that shared options, job options, runner flags, and application arguments reach `spark-submit` in order. The timeout and retry tests use the configured job values, and the transport tests check the current SSH and YARN logs. [REV-27](/workspace/data/.local/MLDE-667-af-spark.md:295)

All 19 targeted tests passed with the CI test dependencies. The state-machine review is still pending.


Q:

› Great, thanks! By the way, we use DEBUG level in logs but I don't see debug records in airflow UI. Where should I set debug level to see it in logs?


A:

• I’ll check the logging setting for your MWAA local runner and how it affects the task logs shown in the Airflow UI.

• For your **local MWAA 2.10.3** environment, set the task log level in `images/airflow/2.10.3/run.sh` in the `amazon-mwaa-docker-images` checkout. [MWAA launch script](https://github.com/aws/amazon-mwaa-docker-images/blob/main/images/airflow/2.10.3/run.sh)

```bash
MWAA__LOGGING__AIRFLOW_TASK_LOGS_ENABLED="true"
MWAA__LOGGING__AIRFLOW_TASK_LOG_LEVEL="DEBUG"
```

Relaunch the local environment so the containers pick up the new setting. Then open the **Log** tab for a new `run_spark_job` attempt and look for `YARN response`. Existing logs will only contain the records captured when those tasks ran.

On **managed MWAA**, edit the environment’s **CloudWatch logging** settings and set **Task logs** to `DEBUG`. [AWS logging guide](https://docs.aws.amazon.com/mwaa/latest/userguide/monitoring-airflow.html)

I recorded both settings in [OBS-03](/workspace/data/.local/MLDE-667-af-spark.md:299).


Q:

› Super, it works, thanks.


A:

• Glad it works. We can now see the YARN responses in the next E2E run.


Q:

› Not yet. We need to tune-up spark-job state machine. I think you agree with me that implementation of a runner is basically a loop on a state, controlled by timeouts?


A:

• Yes. I’d describe it as a loop over **persisted attempt state**. Each time Airflow wakes the task, the runner loads that state, checks YARN when needed, and decides whether to wait, cancel, submit a replacement, or finish. Airflow deferral schedules the next iteration without holding a worker slot.

**YARN reports drive the normal transitions. Deadlines govern how long the runner waits when a transition hasn’t happened.** The lookup deadline limits how long we wait for a submission to become visible. The execution deadline starts when we first observe `RUNNING`. The attempt limit caps how many fresh applications we can submit.

E2E #3 exposed a transition worth reviewing first. After SSH returned no exit status and YARN stayed empty through the lookup deadline, the runner failed the task. The policy question is **what evidence is enough to move from “submission outcome unknown” to “safe to retry”?**


Q:

› I think, first we could update submission timeout, what it is now, 120 seconds? Our test show that is not enough, let it be 5 minutes. Next problem: if submission return 'not success' we are using lookup time for checking if yarn accepted the job, by tag, right? Let it be another 5 minutes. By the way, those constants should be collected in one place and documented clearly. OK, if yarn still can't find job by tag we could assume that job is failed to start, and try next attempt. Can you see any problems with this logic?


A:

• I’ll check when the two timers start and how the runner handles an empty YARN lookup versus a failed request.

• The lookup clock currently starts before SSH, so raising the command timeout alone would let submission use up the lookup window. I’ll make the two five-minute windows sequential and keep the ambiguous-submission retry rule as a separate decision.

• I changed the runner to give `spark-submit` **five minutes**, then start a separate **five-minute YARN lookup window** when the launcher returns. The runner looks up the application by ID if Spark reported one, or by tag otherwise. Previously, lookup time started before SSH, so a slow submission could use up the entire lookup window. Both defaults are documented together. [Timeout definitions](/workspace/data/airflow/dags/extentions/spark/timeouts.py) · [TIME-02](/workspace/data/.local/MLDE-667-af-spark.md:303)

The remaining trade-off is duplicate writes. A successful YARN query with zero matches means the application wasn’t visible at that moment. If it appears after the cutoff, it could run alongside the replacement and write the same partition. A YARN request error gives us even less evidence.

If we accept that risk, I’d retry an ambiguous submission only when **Spark reported no application ID and a successful final tag lookup returned zero matches**. A match means we should track the existing application. A request error should leave the outcome unresolved. I left the retry rule unchanged for now.

All 20 targeted tests passed, including a simulated slow submission that still gets the full lookup window.


Q:

› Yes, I agree with 'retry an ambiguous submission only when Spark reported no application ID and a successful final tag lookup returned zero matches'.


A:

• I’ll add that rule and test the cutoff cases for an empty tag lookup, an existing application, and an unavailable ResourceManager.

• Implemented the agreed rule. At the lookup deadline, the runner can start a fresh Spark attempt if submission failed or was ambiguous, Spark reported no application ID, and the final YARN tag lookup succeeded with zero matches. The replacement uses a fresh tag and counts toward `max_attempts`.

If the final lookup finds an application, the runner tracks it even if the response arrives after the deadline. A failed or invalid lookup leaves the outcome unresolved and prevents a replacement.

All 23 Spark runner tests passed. I recorded the rule and updated E2E scenario #7 in [REC-01](/workspace/data/.local/MLDE-667-af-spark.md:307). Live E2E verification is pending.


Q:

› Lets consider this idea: what if we use one unique tag per job, not per attempt? In that case we can check (by tag) on each loop iteration that we have one or less spark apps in yarn? If we find more that one app, we could kill all of them and make another attempt? Is that a bad idea?


A:

• I’ll check how YARN lists applications by tag and how a shared tag would affect recovery and duplicate detection.

• A shared tag is a good way to **detect** overlapping attempts. I’d keep both tags. Give each job execution one tag that survives retries and deferrals, and keep a unique tag per submission so we can recover the exact attempt after losing the SSH response. Spark supports multiple YARN tags. [Spark on YARN](https://dist.apache.org/repos/dist/release/spark/docs/3.5.5/running-on-yarn.html)

I’d check the shared tag **before submitting a replacement**. Count only nonterminal applications, including queued ones. Otherwise, a completed first attempt and a running second attempt would look like a duplicate. Checking on every poll could catch a late arrival, but the lookup and submission are separate operations, so polling can’t guarantee that two apps never overlap. [YARN applications API](https://hadoop.apache.org/docs/r3.4.1/hadoop-yarn/hadoop-yarn-site/ResourceManagerRest.html#Cluster_Applications_API)

If we find two active apps, I’d report both IDs and stop automatic resubmission. Killing both could interrupt the healthy attempt, and any writes already made would remain. Automated cleanup would need a rule for choosing which app to keep and confirming the other has stopped.

I recorded the proposal in [REC-02](/workspace/data/.local/MLDE-667-af-spark.md:313).


Q:

› Counting nonterminal apps is a good catch, thanks. And I think we should count them during whole lifecycle, not only during submission and lookup. And my idea is really simple: we submit new attempt only if yarn reports 0 nonterminal apps by app tag; we detect an error if yarn reports more than 1 nonterminal apps by app tag, on any stage of a lifecycle. I agree that killing 'all of them' is not a good idea, we should report an unrecoverable error with clear message and running apps identification, probably. In that case we don't need an attempt tag, why should we?


A:

• I’ll add the lifecycle-wide check to the design notes and pin down what a shared tag can tell us when SSH loses the application ID.

• I agree with the guard. On every lifecycle poll, count nonterminal applications under the job execution tag, and check again just before submitting. **Zero** permits a new attempt, **one** blocks submission, and **more than one** fails the task immediately with the matching application IDs and states.

I’d keep the attempt tag for one case we’ve already seen in E2E: SSH returns without an application ID. Suppose attempt 1 failed, then attempt 2 was accepted and finished before the first successful lookup. The shared tag returns two terminal applications and zero active ones. The attempt tag tells us whether attempt 2 succeeded, failed, or never appeared in YARN. That distinction determines whether to finish the task or spend another attempt.

The shared tag answers **“Is anything still active for this job execution?”** The attempt tag answers **“What happened to the submission I just made?”** I recorded both roles in [REC-02](/workspace/data/.local/MLDE-667-af-spark.md:313).


Q:

› In case attempt finish before lookup, which is not impossible but highly improbable, we can check app status. What we need, at the end of a day, is a job that finished with success. Attempt tag is still not necessary I think


A:

• I’ll capture the shared-tag design and check how it interacts with the existing execution timeout.

• Agreed. If success belongs to the **job execution as a whole**, one tag per execution is enough. A lookup can find a `FINISHED/SUCCEEDED` application even if SSH lost its ID and it completed before the first poll. Airflow can still count submissions to enforce `max_attempts`.

I’d evaluate each lookup in this order:

1. **More than one nonterminal app:** fail immediately and report their IDs and states.
2. **One nonterminal app:** monitor it. Wait for it to terminate before declaring success or submitting again.
3. **Zero nonterminal apps:** check the terminal reports for a qualifying success before considering a replacement.

The open policy choice is what qualifies as success. Today, the runner treats an app that finishes after its execution deadline as timed out, even if YARN reports `SUCCEEDED`. I’d preserve that behavior and keep the deadline tied to the application ID. That still works with a single tag. [REC-02](/workspace/data/.local/MLDE-667-af-spark.md:313)


Q:

› Agree, attempt deadline is not a hard requirement but a tool for detect hanging spark job. I can say it again: our final goal is to get successfuly finished spark app inside a predictable time window


A:

• I’ll record the distinction between the timeout that triggers cancellation and the time window for the whole job.

• Agreed. The **attempt deadline tells us when to request cancellation**. If YARN reports `FINISHED/SUCCEEDED` before cancellation takes effect and within the outer time window, we can accept the result. If YARN reports `KILLED` or `FAILED`, we can use the next attempt once the shared-tag check shows zero active apps.

For `games_opensearch`, the existing 60-minute DAG timeout is the outer window, and upstream tasks use part of it. `attempt_timeout × max_attempts` alone can’t predict wall-clock time because submission, lookup, queueing, and cancellation also take time.

I recorded the distinction in [REC-03](/workspace/data/.local/MLDE-667-af-spark.md:321).


Q:

› Well, we can calculate the 'worth case scenario' time window for given parameters?


A:

• We can calculate the **budget for the phases we time**, but we can’t derive a hard worst-case runtime from the current job parameters alone.

| Timed phase | Per attempt | Up to 3 attempts |
|---|---:|---:|
| `spark-submit` | 5 min | 15 min |
| YARN lookup | 5 min | 15 min |
| Spark execution before cancellation is requested | 10 min | 30 min |
| **Total** | **20 min** | **60 min** |

That leaves out YARN queueing, cancellation confirmation, and delays between polls or retries. In particular, a job can stay `ACCEPTED` without starting its execution clock.

For `games_opensearch`, the **60-minute DAG timeout** is the outer budget, and upstream work already spends some of it. So three attempts are allowed, but the DAG may run out of time before all three get their full budgets. The timeout ends the Airflow run and triggers cleanup. YARN may take longer to confirm that the application has stopped.


Q:

› Well, I can't see a better solution without overcomlicating it, do you?


A:

• I’d keep it simple. Use the existing DAG timeout for the wall-clock budget, the Spark execution timeout to detect a stalled attempt, and `max_attempts` to cap resubmissions. Let YARN handle queueing. The attempt count is a ceiling, so some runs will have time for fewer attempts.

The shared-tag guard gives us one clear rule throughout the lifecycle. Monitor one active app, fail with IDs and states if there’s more than one, and consider a replacement only when there are zero active apps and no successful result. I don’t see enough benefit in adding separate queue or cancellation timers for the pilot.


Q:

› Yes, exactly. One other thing: if we agree that what we have here is a 'state machine', I think we should implement it as a state machine, with proper state definitions and clear state transitions. With proper isolation and concern separation it could produce a piece of good engineering and be comprehencible, readable, maintainable, as well as modifiable and extendable. Don't you think?


A:

• I’ll capture a concrete state model in the design notes so we can review the transitions before changing the runner.

• Yes. I’d make the phases explicit and put the transition rules in one place. Today, you have to infer the phase from a combination of the application ID, deadline, timeout flag, and outcome.

| Phase | Main transition |
|---|---|
| **Ready to submit** | Submit only after YARN reports zero active apps and there’s no successful result for the job execution. |
| **Looking up** | Reconcile the submission by its shared tag. Follow a visible app, accept a terminal success, or apply the retry rule at the cutoff. |
| **Monitoring** | Start the execution clock on the first `RUNNING` report. A terminal result advances the job. A deadline triggers cancellation. |
| **Cancelling** | Wait for a terminal YARN result before considering a replacement. A success that wins the race against cancellation can still satisfy the job. |
| **Succeeded / Failed** | Persist the final result so a resumed task can report it. |

The transition logic should take the saved state, an observation, and the current time, then return the next state and action. The Airflow operator handles XCom, deferral, SSH, and YARN calls. For example, it persists the outstanding submission **before** invoking SSH so a resumed worker can reconcile it safely.

A small enum and a transition function should be enough. That gives us a way to test cases like a successful app discovered after a lost SSH response without running Airflow or mocking an entire polling loop. I recorded the design in [REC-04](/workspace/data/.local/MLDE-667-af-spark.md:327).


Q:

› Probably we should wrap it in class, for namespace benefits?


A:

• I’ll add the class boundary to the design notes.

• Yes. A small `SparkJobStateMachine` class gives the transition rules and fixed policy settings a clear home. I’d give it one public method, `advance(state, observation, now)`, that returns the updated state and the action to take.

Keep the job state in a separate serializable dataclass. The Airflow operator loads it from XCom, calls `advance`, saves the result, and performs the action. That keeps the class easy to test and lets a different worker resume from the same state after deferral. [REC-04](/workspace/data/.local/MLDE-667-af-spark.md:327)


Q:

› Perfect! Don't forget about logging transition reasons before each transition. And documenting intentions in state machine would be nice


A:

• I’ll add the transition logging and documentation requirements to REC-04.

• Added both requirements to [REC-04](/workspace/data/.local/MLDE-667-af-spark.md:327). Before each state change, the operator will log the old state, new state, reason, execution tag, and relevant YARN application IDs at INFO. Polls that stay in the same state won’t repeat the transition log.

The state machine docstring will explain the lifecycle and why the ordering matters, especially checking for success before resubmitting and waiting for YARN to confirm a terminal state after requesting cancellation.


Q:

› Yes, exactly. Along with limitations and possible corner cases. I think we are ready to refactor our solution, don't we?


A:

• Yes. I’ll implement the state machine, wire it into the Airflow operator, and test the shared-tag guard, worker recovery, and cancellation races.

• The runner now uses one tag across attempts and checks it on every poll. I’m verifying that duplicate detection prevents both resubmission and automatic cleanup, and that a success can still complete the job when it arrives during cancellation.

• Refactored the batch Spark runner into an explicit `SparkJobStateMachine`. It decides the next state and action. The Airflow operator handles SSH, YARN, XCom, and deferral, and logs each transition with its reason before saving the new state or acting on it. [State machine](/workspace/data/airflow/dags/extentions/spark/state_machine.py:65) · [Transition logging](/workspace/data/airflow/dags/extentions/spark/runner.py:230)

Each job execution uses one YARN tag across attempts. The runner checks it before submitting and on every lifecycle poll. Two active apps fail the task with both IDs and states and disable automatic cancellation. With zero active apps, the runner checks for a successful result before retrying. A success that wins the race against cancellation can still complete the job while the DAG run is active.

The notes cover the limits, including the gap between checking YARN and submitting, and how already-deferred tasks resume using their last saved tag. [REC-04](/workspace/data/.local/MLDE-667-af-spark.md:327)

All 30 Spark runner tests passed, and `games_opensearch` parsed and serialized. The broader DAG tests had 99 passes and five setup errors because Docker is unavailable here. Live E2E verification is pending.


Q:

› Great! Should we update E2E tests cases?


A:

• Yes. I’ll update the E2E plan for shared tags, transition logs, and the new overlap and cancellation behavior.

• Yes. I updated the [E2E plan](/workspace/data/.local/MLDE-667-af-spark.md:248) from eight runs to ten.

- **New #9:** Introduce a second active app under the same execution tag during monitoring. Verify that the task fails with both application IDs and states, without submitting a replacement or killing either app.
- **New #10:** Let Spark finish while cancellation is pending. Verify `cancelling -> succeeded` and exactly one submission.
- **Updated existing cases:** Verify that retries share one tag, that recovery can find a success even when SSH never returns the application ID, and that transition reasons are logged before submit or kill requests.

The [probe setup notes](/workspace/data/.local/MLDE-667-af-spark.md:275) describe how to reproduce both new cases. Live runs are pending.


Q:

› Good. Tests are green: '''airflow$ uv run --locked --dev --with-requirements tests/requirements-test.txt python -B -m pytest -x -svv --tb=short --disable-warnings --log-cli-level=WARNING
=========================================================================================================== 151 passed, 9 warnings in 47.86s '''


A:

• I’ll record the full-suite result in the task notes.

• Recorded the full Airflow suite result in [VAL-02](/workspace/data/.local/MLDE-667-af-spark.md:349). **151 passed, 9 warnings in 47.86 seconds.** The updated live E2E cases are still pending.


Q:

› About the notes, in the beginning of the file we should add the list of used abbreviations (like ATT-?? or REV-??) with definitions


A:

• I’ll add a legend near the top of the notes with a definition for each ID prefix.

• Added a [section ID legend](/workspace/data/.local/MLDE-667-af-spark.md:9) near the top of the notes. It defines all 17 prefixes, including `ATT` for Spark submission defaults and YARN application attempts, and `REV` for code review findings and follow-up changes. All existing IDs were preserved.


Q:

› Perfect! Now I will reviewe and test our solution. I'll get back to you with results


A:

• Sounds good. I’ll pick up from your review and test results when you’re back.


Q:

› I don't undersand, in this (state machine) code: '''        # previously tracked app
        tracked = next((app for app in apps if app.id == state.app_id), None)

        if active:
            if (
                state.phase != Phase.READY
                and state.app_id is not None
                and tracked is None
            ):
                # Have active app but not one we're tracking.
                # Another app may be an older attempt that appeared late.
                # Keep the known ID until its outcome is visible under the same tag.
                if state.phase != Phase.LOOKING_UP or (
                    state.lookup_deadline is not None and now >= state.lookup_deadline
                ):
                    # we're not waiting after spark-submit, or we're hitting lookup deadline
                    return self._fail(
                        state,
                        f"YARN application {state.app_id} is missing while "
                        f"{active[0].id} ({active[0].state}) is active for tag {state.tag}",
                        application_ids=(state.app_id, active[0].id),
                        cleanup_allowed=False,
                    )
''' we are failing the job or just attempt?


A:

• It fails the **whole Airflow Spark task**. `_fail()` puts the state machine in `Phase.FAILED`, and the operator raises `AirflowFailException`. The runner won’t start another Spark attempt, and `cleanup_allowed=False` leaves the visible application alone.

The branch means: “We know the ID of the app we submitted, but YARN shows a different active app under the same execution tag.” During lookup, the runner waits until the lookup deadline for the known ID to appear. Once it’s monitoring or cancelling, the same mismatch fails immediately. The reason is that the runner can neither confirm what happened to the known app nor safely assume the visible app is its replacement.


Q:

› I think we can safely assume that visible app is its replacement. I think we should issue a working and continue tracking the active app. Until we see more than one app -- we're good. Am I wrong?


A:

• I’ll check the current branch and update it to warn and track the sole active app under the execution tag. The duplicate guard will still fail if a later poll sees two active apps.

• I agree. The shared tag identifies the job execution, so the runner can follow the **only active app YARN reports** without knowing which submission produced it.

I updated the runner to warn with both application IDs and the execution tag, then track the visible app with its own execution deadline. This uses no additional submission attempt. If a later poll sees both apps active, the task still fails and reports both. The check can only detect overlap while the task is polling.

All 32 Spark runner tests passed. [REV-28](/workspace/data/.local/MLDE-667-af-spark.md:384)


Q:

› By the way, we need documentation for enums 'Phase' and 'Action'. It's inconvenient when in IDE I can't see meaning of enum value in tooltip.


A:

• I’ll add a description beside each enum member so its meaning is available where you use it in the IDE.

• Added a short docstring beside each of the 11 `Phase` and `Action` members so IDEs can show the meaning on hover. I verified that every member is documented and that syntax and formatting checks pass. Hover display depends on the IDE’s Python tooling. [Enums](/workspace/data/airflow/dags/extentions/spark/state_machine.py:9) · [Pylance hover documentation](https://github.com/microsoft/pylance-release/blob/main/docs/howto/docstring-resolution-order.md)


Q:

› I don't understand, in runner code: '''                case Action.CANCEL:
                    assert state.app_id is not None
                    try:
                        yarn.kill_application_by_id(state.app_id)
                    except requests.RequestException as error:
                        observation = self._request_error(error)
                        if observation.permanent_error:
                            transition = machine.advance(
                                state, observation, timezone.utcnow().timestamp()
                            )
                            self._record_transition(ti, state, transition)
                            raise AirflowFailException(transition.reason) from error
                    self._defer_until_next_poll()
''' we deferring with what state? I don't see the state change here. We're sending signal to kill to yarn, and then what? Explain please


A:

• We defer in **`Phase.CANCELLING`**. The state change happens just before this `match` block. When the machine sees that the execution deadline has passed, it returns a transition to `CANCELLING` with `Action.CANCEL`. The runner logs and saves that state to XCom before sending the kill request.

Sending the request doesn’t confirm that the app has stopped. On the next poll, the runner reloads `CANCELLING` and checks YARN:

- **The app is still active:** send the kill request again and defer.
- **YARN reports `KILLED` or `FAILED`:** consider a replacement, subject to the attempt limit and the shared-tag check.
- **YARN reports `FINISHED/SUCCEEDED`:** accept the result if the DAG run is still active. The app finished before cancellation took effect.

The exception block handles the **kill request itself**. A transient error leaves the saved phase as `CANCELLING` and defers. A permanent error records `FAILED` and ends the Airflow task.


Q:

› OK, I think I've got it, thanks


A:

• You’re welcome.


Q:

› Another one not clear for me, code: '''
                case Action.WAIT:
                    deadline = (
                        state.lookup_deadline
                        if state.phase == Phase.LOOKING_UP
                        else (
                            state.exec_deadline
                            if state.phase == Phase.MONITORING
                               and observation.error is None
                            else None
                        )
                    )''', what is the meaning on None for deadline here?


A:

• `None` means **wake up after the normal `poll_interval`**. This variable only controls when Airflow schedules the next poll. It doesn’t clear any deadline stored in the job state.

When a deadline is present, the runner wakes at whichever comes first: the regular poll time or that deadline. While a Spark app is queued, its execution deadline hasn’t started, so the runner polls normally. If a YARN request fails during monitoring, the runner also polls normally. That avoids an immediate retry loop if the saved execution deadline has already passed and YARN is still unreachable.


Q:

› OK, got it.


A:

• Got it.


Q:

› Explain please, why is this 'permanent?: '''        permanent = (
            response is not None
            and 400 <= response.status_code < 500
            and response.status_code not in {408, 429}
        )
'''


A:

• `permanent` means **the runner treats this request failure as a reason to fail the Airflow task immediately**. It’s a retry policy. For errors like `400` (bad request) or `403` (forbidden), polling again with the same request and credentials is unlikely to help.

The two exceptions are `408` (request timeout) and `429` (rate limited). Both can clear on a later poll. Connection failures with no HTTP response and `5xx` responses also go through the transient-error path.

So `permanent` is a shorthand for “fail immediately under our policy.” Some `4xx` errors can be temporary in context. For example, a `404` during application discovery could mean the app hasn’t become visible yet.


Q:

› So, 404 should be an exception?


A:

• I’ll check which YARN requests can return `404` and what it means for each one.

• Yes, for a `404` on a specific application. The meaning depends on the endpoint.

- **Get by application ID:** Already handled. `get_application_by_id()` returns `None` when YARN doesn’t know the ID. [YARN 404 example](https://hadoop.apache.org/docs/r3.4.1/hadoop-yarn/hadoop-yarn-site/WebServicesIntro.html#JSON_response_with_Error_response)
- **List by tag:** Keep `404` as an error. A successful response with zero matches is what can authorize a replacement.
- **Kill by application ID:** I’d handle `404` by polling by tag again. The app may have disappeared between the status check and the kill request. A `404` alone doesn’t confirm that the app was killed or that it’s safe to submit another one. [YARN application state API](https://hadoop.apache.org/docs/r3.4.1/hadoop-yarn/hadoop-yarn-site/ResourceManagerRest.html#Cluster_Application_State_API)

So I’d handle it in the cancellation path and leave the general `4xx` rule as it is.


Q:

› OK, I finished review. Code is OK but not perfect. I think state machine could be implemented a bit simpler and clear. But unfortunately, we have no time for another round of refactoring.


A:

• I’ll note that the review is complete and the state-machine simplification is deferred.

• Recorded the review as complete and the simplification as deferred in [REV-29](/workspace/data/.local/MLDE-667-af-spark.md:388). The next step is to run the updated E2E cases against the reviewed implementation.


Q:

› oops, it seems I broke something: '''FAILURES =======================================================================================================================
____________________________________________________________________________________ SparkRunnerTest.test_ambiguous_submission_retries_after_final_empty_tag_lookup ____________________________________________________________________________________
tests/dags/test_spark_runner.py:354: in test_ambiguous_submission_retries_after_final_empty_tag_lookup
    self.rm.list_applications.assert_called_once_with(tag)
/home/vlk/.local/share/uv/python/cpython-3.11.15-linux-x86_64-gnu/lib/python3.11/unittest/mock.py:950: in assert_called_once_with
    raise AssertionError(msg)
E   AssertionError: Expected 'list_applications' to be called once. Called 0 times.
'''


A:

• I’ll check whether the test is mocking the current YARN method or whether the runner is skipping the final lookup.

• Fixed. The runner was making the final lookup through `list_applications_by_tag()`, while the test was watching the old `list_applications()` mock. I updated the tests for all three renamed YARN methods and added `autospec=True` so stale mock names fail immediately.

All 32 Spark runner tests passed. No production code changes were needed. [REV-30](/workspace/data/.local/MLDE-667-af-spark.md)


Q:

› OK, tomorrow I will run E2E tests, and we should wrap it up. Today was deadline for this task.


A:

• Understood. The review is complete and all 32 targeted tests pass. Live E2E is the remaining verification. When you have tomorrow’s results, we’ll record them and wrap up MLDE-667.


Q:

› unit testa are green: '''
airflow$ uv run --locked --dev --with-requirements tests/requirements-test.txt python -B -m pytest -x -svv --tb=short --disable-warnings --log-cli-level=WARNING
...
======== 153 passed, 9 warnings in 46.95s
'''


A:

• I’ll add this latest full-suite result to the task notes.

• Recorded in [VAL-03](/workspace/data/.local/MLDE-667-af-spark.md:396). The full Airflow suite passed **153 tests** in 46.95 seconds, with 9 warnings. Live E2E is the remaining verification.


Q:

› OK, we need gitlab merge-request description


A:

• I’ll use the gitlab-mr-description skill to draft the Russian MR description from the branch diff and the recorded test results.

• The branch still contains two E2E-only changes that matter for merge review. The pilot uses a personal S3 JAR and bypasses its downstream tasks, and the shared Scala helper has Parquet writes disabled. I’ll flag those explicitly in the MR description.

• **Целевая ветка:** `develop`
**Заголовок MR:** `MLDE-667: прямой запуск batch Spark-приложений из Airflow`

**Перед слиянием:** в ветке остались отладочный JAR из личного S3-бакета, отключённые задачи ожидания данных и обновления OpenSearch, а также закомментированная запись Parquet в общем `SparkApp.write`. Последнее затрагивает и другие ETL-джобы, которые используют этот метод. [DAG](/workspace/data/airflow/dags/batch/games/games_opensearch.py:28) · [SparkApp.scala](/workspace/data/etl/src/main/scala/com/gameram/SparkApp.scala:57)

### Краткое описание

```markdown
MLDE-667 переводит запуск `GameRegionCounts` в `games_opensearch` с EMR Steps на прямой `spark-submit` по SSH в режиме YARN cluster. Новый раннер сохраняет состояние в XCom, отслеживает приложения через YARN и управляет отменой и повторными запусками. Полный набор тестов Airflow прошёл: 153 теста, 9 предупреждений. Перед слиянием нужно убрать отладочную изоляцию DAG, восстановить запись Parquet в `SparkApp.write` и завершить E2E-проверку.
```

### Оптимальное описание

```markdown
## Цель

Перевести batch Spark-задачу `GameRegionCounts` в DAG `games_opensearch` с EMR Steps на прямой `spark-submit` по SSH в режиме YARN cluster.

## Изменения

- Добавлен `YarnClusterSparkRunner` для Scala и PySpark. Раннер сохраняет состояние в XCom и освобождает воркер Airflow между опросами YARN.
- Для всех попыток одного запуска используется общий YARN-тег. Раннер восстанавливает состояние по тегу после потери SSH-ответа и завершает задачу с идентификаторами приложений, если одновременно видит несколько активных приложений.
- Для `GameRegionCounts` настроено до трёх отправок. Таймер выполнения на 10 минут запускается при первом наблюдении `RUNNING`. По истечении таймера раннер запрашивает отмену и ждёт конечного статуса перед повторной отправкой.
- DAG определяет приватный IP головного узла EMR по `CLUSTER_ID` и подключается через `BATCH_EMR_SSH_CONNECTION`.

## Перед слиянием

- Вернуть штатный `BATCH_JAR_PATH`, ожидание файлов в S3 и обновление OpenSearch.
- Восстановить запись Parquet в общем `SparkApp.write`, который используют и другие ETL-джобы.
- Проверить `elasticmapreduce:ListInstances` для роли MWAA, доступ по SSH и доступ к YARN ResourceManager.

Полный набор тестов Airflow прошёл: 153 теста, 9 предупреждений, 46,95 с. E2E на MWAA и EMR предстоит завершить.
```

### Полное описание

```markdown
## Цель

Перевести запуск `GameRegionCounts` в DAG `games_opensearch` на прямой `spark-submit` по SSH. Airflow управляет жизненным циклом batch-приложения, а YARN выделяет ресурсы и планирует выполнение.

## Добавлено

- `YarnClusterSparkRunner` и типизированные описания `ScalaSparkJob` и `PySparkJob`. Общие параметры `spark-submit` можно задать при создании раннера, а параметры конкретной задачи — в её описании.
- Машина состояний для отправки, поиска приложения, мониторинга, отмены и завершения. Состояние хранится в XCom отдельной задачи внутри TaskGroup. Переходы протоколируются с причиной, тегом и известными идентификаторами приложений.
- Общий YARN-тег для всех попыток одного запуска. Раннер проверяет его перед отправкой и при каждом опросе. Если видит несколько активных приложений, завершает задачу с их идентификаторами и статусами, оставляя приложения для диагностики.
- Тесты переходов, восстановления после потери SSH-ответа, повторной отправки и отмены.

## Удалено

- Из пути запуска `GameRegionCounts` удалена связка `EmrAddStepsOperator` и `WatchEmrStepSensor`.

## Изменено

- В `games_opensearch` добавлено определение приватного IP головного узла EMR по `CLUSTER_ID`. Для SSH используется `BATCH_EMR_SSH_CONNECTION`.
- Для пилота задано до трёх отправок. По умолчанию команда `spark-submit` ограничена пятью минутами, затем у раннера есть отдельные пять минут на поиск приложения. Таймер выполнения на 10 минут начинается при первом наблюдении `RUNNING`. У DAG есть общий тайм-аут 60 минут, включая ожидание upstream-задач.
- Для `spark.yarn.maxAppAttempts` задано переопределяемое значение по умолчанию `1`. Повторными отправками приложений управляет раннер.
- Правило `.airflowignore` исключает `extentions/` из поиска DAG, а в README добавлена команда запуска тестов Airflow.

## Перед слиянием

- Вернуть штатный `BATCH_JAR_PATH` вместо JAR из личного S3-бакета. Подключить обратно ожидание файлов в S3 и обновление OpenSearch.
- Восстановить запись Parquet в `SparkApp.write`. Этот общий метод используется за пределами `GameRegionCounts`.
- Проверить право `elasticmapreduce:ListInstances` у роли MWAA, доступ к головному узлу EMR по SSH и доступ к YARN ResourceManager для чтения статусов и отмены приложений.

## Проверка

- Полный набор тестов Airflow: 153 прошли, 9 предупреждений, 46,95 с.
- Предстоит завершить E2E на MWAA и EMR, включая повторную отправку после сбоя, восстановление по тегу, обнаружение дубликатов, отмену и прохождение цепочки S3 → OpenSearch.
```


Q:

› Export today’s session, please


A:

• I’ll use the export-session-dialog skill to save today’s conversation as a Markdown transcript.
