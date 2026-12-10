import logging
import time
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Any

from celery import Celery
from dagster import (
    DagsterInstance,
    DagsterRun,
    Field,
    Noneable,
    Permissive,
    StringSource,
    _check as check,
)
from dagster._core.events import EngineEventData
from dagster._core.launcher import (
    CheckRunHealthResult,
    LaunchRunContext,
    ResumeRunContext,
    RunLauncher,
    WorkerStatus,
)
from dagster._grpc.types import ExecuteRunArgs, ResumeRunArgs
from dagster._serdes import ConfigurableClass, ConfigurableClassData, pack_value
from typing_extensions import Self, override

# Retry constants for health check — absorb transient broker/inspect failures
# before reporting UNKNOWN or FAILED to the stock monitoring daemon.
HEALTH_CHECK_MAX_RETRIES = 3
HEALTH_CHECK_RETRY_DELAY_SECONDS = 5.0

# Task state SUCCESS with the run still unfinished is only tolerated this long
# (the run terminal event is normally written before the task returns).
TASK_SUCCESS_TERMINAL_GRACE_SECONDS = 60.0

# Soft (unconfirmed) health outcomes — empty ping reply, PENDING, broker errors —
# must repeat for this many consecutive monitoring cycles before FAILED is
# reported. Stock dagster core acts immediately on any non-RUNNING/SUCCESS
# status, so this confirmation MUST live in the launcher: unconfirmed cycles
# report RUNNING (treat-as-alive) instead of UNKNOWN.
DEFAULT_WORKER_HEALTH_CONFIRMATION_CYCLES = 5

# Backstop against unbounded strike-dict growth (entries for runs that finished
# mid-streak are never individually cleaned; the daemon process restart also
# clears them).
_MAX_TRACKED_HEALTH_STRIKES = 1000

# Reply wait for control-plane pings. Kept generous: an in-pod probe at 10s
# stayed healthy throughout an incident where a 2s wait failed every attempt.
DEFAULT_PING_TIMEOUT_SECONDS = 10.0

# How long to listen on the events channel for corroborating worker heartbeats
# after an empty ping reply. Workers heartbeat every ~2s (celery default), so
# this window spans several intervals.
HEARTBEAT_LISTEN_TIMEOUT_SECONDS = 6.0

from dagster_celery.config import DEFAULT_CONFIG, TASK_EXECUTE_JOB_NAME, TASK_RESUME_JOB_NAME
from dagster_celery.control import ENSURE_TASK_DEAD_COMMAND, TERMINATE_GRACE_SECONDS
from dagster_celery.defaults import task_default_queue
from dagster_celery.make_app import make_app
from dagster_celery.tags import (
    DAGSTER_CELERY_QUEUE_TAG,
    DAGSTER_CELERY_RUN_PRIORITY_TAG,
    DAGSTER_CELERY_TASK_ID_TAG,
    DAGSTER_CELERY_WORKER_HOSTNAME_TAG,
)
from dagster_celery.tasks import create_execute_job_task, create_resume_job_task

if TYPE_CHECKING:
    from celery.result import AsyncResult
    from dagster._config import UserConfigSchema


class CeleryRunLauncher(RunLauncher, ConfigurableClass):
    """Dagster [Run Launcher](https://docs.dagster.io/guides/deploy/execution/run-launchers) which
    starts runs as Celery tasks.

    Supports run worker crash detection and automatic resume. When ``run_monitoring``
    is enabled in ``dagster.yaml``, the daemon periodically calls
    ``check_run_worker_health`` which pings the Celery worker via the
    ``inspect`` API. If the worker is unreachable the run is marked as
    failed and, when ``max_resume_run_attempts > 0``, resumed on a
    healthy worker.

    Requires a persistent result backend (e.g. Redis) so that task state
    survives worker restarts.

    Configuration (fork-specific fields, on top of the upstream ones):

    - ``worker_health_confirmation_cycles`` (int, default 5): consecutive
      monitoring cycles a soft health failure must persist before the run
      worker is reported FAILED. Unconfirmed cycles report the worker as
      alive, so a broker or network blip does not kill a healthy run.
    - ``ping_timeout`` (float, default 10.0): seconds to wait for a worker
      reply to a health-check ping.

    ``terminate`` also asks the worker fleet to confirm that a revoked task
    actually died, through the ``ensure_task_dead`` control command. That
    behaviour is internal and has no config field — see
    ``dagster_celery.control``.
    """

    _instance: DagsterInstance  # pyright: ignore[reportIncompatibleMethodOverride]
    celery: Celery

    def __init__(
        self,
        default_queue: str,
        broker: str | None = None,
        backend: str | None = None,
        include: list[str] | None = None,
        config_source: dict | None = None,
        inst_data: ConfigurableClassData | None = None,
        worker_health_confirmation_cycles: int | None = None,
        ping_timeout: float | None = None,
        free_concurrency_slots_on_resume: bool | None = None,
    ) -> None:
        self._inst_data = check.opt_inst_param(inst_data, "inst_data", ConfigurableClassData)

        self.broker = check.opt_str_param(broker, "broker", default=broker)
        self.backend = check.opt_str_param(backend, "backend", default=backend)
        self.include = check.opt_list_param(include, "include", of_type=str)
        self.config_source = dict(
            DEFAULT_CONFIG, **check.opt_dict_param(config_source, "config_source")
        )
        self.default_queue = check.str_param(default_queue, "default_queue")
        self.worker_health_confirmation_cycles = check.opt_int_param(
            worker_health_confirmation_cycles,
            "worker_health_confirmation_cycles",
            default=DEFAULT_WORKER_HEALTH_CONFIRMATION_CYCLES,
        )
        self.ping_timeout = check.opt_float_param(
            ping_timeout, "ping_timeout", default=DEFAULT_PING_TIMEOUT_SECONDS
        )
        self.free_concurrency_slots_on_resume = check.opt_bool_param(
            free_concurrency_slots_on_resume,
            "free_concurrency_slots_on_resume",
            default=False,
        )
        # Consecutive soft-failure strikes per run_id, held in the (long-lived)
        # monitoring daemon process.
        self._worker_health_strikes: dict[str, int] = {}

        self.celery = make_app(
            app_args=self.app_args(),
        )

        if backend and backend.startswith("rpc://"):
            logging.getLogger(__name__).warning(
                "CeleryRunLauncher is configured with the 'rpc://' result backend. "
                "Crash detection via worker ping requires a persistent result backend "
                "(e.g. Redis). With 'rpc://', task state is lost when a worker crashes "
                "and monitoring falls back to the PENDING/UNKNOWN detection path."
            )

        super().__init__()

    def app_args(self) -> dict:
        return {
            "broker": self.broker,
            "backend": self.backend,
            "include": self.include,
            "config_source": self.config_source,
            "task_default_queue": self.default_queue,
        }

    @contextmanager
    def _control_app(self) -> Iterator[Celery]:
        """Short-lived Celery app for control-plane calls (pings, inventory, events).

        The long-lived app's control mailbox reply routing can silently rot in the
        daemon process (observed as deterministic empty ping replies from a live
        worker for days, while a fresh CLI client pinging the same worker over the
        same broker never failed). A fresh app per call carries none of that state.
        """
        app = make_app(app_args=self.app_args())
        try:
            yield app
        finally:
            try:
                app.close()
            except Exception:
                logging.getLogger(__name__).warning(
                    "Failed to close short-lived celery control app", exc_info=True
                )

    def launch_run(self, context: LaunchRunContext) -> None:
        run = context.dagster_run
        job_origin = check.not_none(run.job_code_origin)

        args = ExecuteRunArgs(
            job_origin=job_origin,
            run_id=run.run_id,
            instance_ref=self._instance.get_ref(),
            set_exit_code_on_failure=True,
        )

        task = create_execute_job_task(self.celery)
        task_signature = task.si(
            execute_job_args_packed=pack_value(args),
        )

        self._launch_celery_task_run(
            run=run,
            task_signature=task_signature,
            routing_key=TASK_EXECUTE_JOB_NAME,
        )

    def terminate(self, run_id: str) -> bool:
        """Revoke the run's Celery task, and ask the fleet to confirm it died.

        ``revoke(terminate=True)`` only sends SIGTERM to the billiard child.
        Dagster's op-concurrency-pool wait loop does not check the captured
        interrupt, so a step waiting on a pool absorbs the signal and keeps its
        Celery slot until it finally starts — 14 hours later in the auren-aes
        2026-08-31 incident. This method therefore also broadcasts the
        ``ensure_task_dead`` control command, and the worker that owns the task
        kills the child itself if it is still running after the grace period.

        The confirmation cannot happen here. ``Request.terminate`` empties the
        worker's request tables the moment SIGTERM is sent, so the fleet
        inventory reports the task gone whether or not the child died, and a
        second SIGKILL revoke resolves against nothing — see
        ``dagster_celery.control`` for the traced call paths.

        Both calls are publish-only: this method never waits for a worker to
        reply, and never sleeps. (A publish can still stall on a broker
        brownout, exactly as the revoke above it can.) That matters because it
        runs on the webserver request thread
        (``queued_run_coordinator.cancel_run``), in the backfill daemon's serial
        loop over up to 500 runs (``dagster/_core/execution/backfill.py``), and
        in run monitoring. The worker logs the kill; the launcher reports no
        engine event for it.

        The run status is deliberately left alone. ``check_run_timeout``
        (``dagster/_daemon/monitoring/run_monitoring.py``) reports CANCELING,
        calls this method, then force-marks the run FAILED — and
        ``_force_mark_as_failed`` skips a run that is already finished, so
        reporting the run canceled here would flip the max-runtime outcome from
        FAILURE to CANCELED. A run left stuck in CANCELING is resolved by
        ``monitor_canceling_run`` after ``run_monitoring.cancel_timeout_seconds``.
        """
        run = self._instance.get_run_by_id(run_id)
        if run is None:
            return False

        # Deliberately NO `run.is_finished` guard (unlike other launchers): run
        # monitoring calls this AFTER marking the run failed, precisely to revoke
        # the celery task of a worker that may still be alive and executing.
        # Adding the guard would silently disable the zombie-worker protection.
        task_id = run.tags.get(DAGSTER_CELERY_TASK_ID_TAG)
        if task_id is None:
            return False

        result: AsyncResult = self.celery.AsyncResult(task_id)
        result.revoke(terminate=True)

        self._broadcast_ensure_task_dead(task_id)

        return True

    def _broadcast_ensure_task_dead(self, task_id: str) -> None:
        """Ask every worker to SIGKILL `task_id` if it outlives the grace period.

        Fire-and-forget: `reply=False`, no waiting. A worker running an older
        build does not have the command and ignores the broadcast, so launcher
        and workers can be rolled out independently — the silent no-op is by
        design. A broadcast failure is logged and swallowed, because the SIGTERM
        has already gone out and terminate() must still report success.
        """
        try:
            with self._control_app() as app:
                app.control.broadcast(
                    ENSURE_TASK_DEAD_COMMAND,
                    arguments={
                        "task_id": task_id,
                        "grace_seconds": TERMINATE_GRACE_SECONDS,
                    },
                    reply=False,
                )
        except Exception:
            logging.getLogger(__name__).warning(
                "Failed to broadcast %s for task %s; the task keeps only the SIGTERM.",
                ENSURE_TASK_DEAD_COMMAND,
                task_id,
                exc_info=True,
            )

    @property
    def supports_resume_run(self) -> bool:
        return True

    def resume_run(self, context: ResumeRunContext) -> None:
        run = context.dagster_run
        job_origin = check.not_none(run.job_code_origin)

        # The prior worker may still be alive — health checks can false-positive
        # during a broker/network brownout — and two workers must not execute the
        # same run concurrently. Best-effort: the revoke broadcast may not reach a
        # worker that is currently partitioned from the broker.
        # This revoke stays SIGTERM-only, with no `ensure_task_dead` broadcast:
        # unlike `terminate`, its target may be a healthy worker that is merely
        # partitioned, and it must be given the chance to shut the run down
        # cleanly rather than be killed mid-write.
        prior_task_id = run.tags.get(DAGSTER_CELERY_TASK_ID_TAG)
        # Asked before the revoke: Request.terminate empties the worker's request
        # tables at once, so after it the inventory reports the task gone either way.
        prior_task_gone = (
            self.free_concurrency_slots_on_resume
            and bool(prior_task_id)
            and self._tagged_worker_lost_task(run, prior_task_id)
        )
        if prior_task_id:
            try:
                prior_result: AsyncResult = self.celery.AsyncResult(prior_task_id)
                prior_result.revoke(terminate=True)
            except Exception:
                logging.getLogger(__name__).warning(
                    "Failed to revoke prior Celery task %s before resuming run %s.",
                    prior_task_id,
                    run.run_id,
                    exc_info=True,
                )

        if prior_task_gone:
            self._free_dead_worker_concurrency_slots(run)

        args = ResumeRunArgs(
            job_origin=job_origin,
            run_id=run.run_id,
            instance_ref=self._instance.get_ref(),
            set_exit_code_on_failure=True,
        )

        task = create_resume_job_task(self.celery)
        task_signature = task.si(
            resume_job_args_packed=pack_value(args),
        )

        self._launch_celery_task_run(
            run=run,
            task_signature=task_signature,
            routing_key=TASK_RESUME_JOB_NAME,
        )

    def _free_dead_worker_concurrency_slots(self, run: DagsterRun) -> None:
        """Release the pool slots the dead worker's steps still hold.

        Dagster frees a run's claimed slots only after the run ends
        (``free_slots_after_run_end_seconds``). A step killed mid-execution keeps
        its claim, so the resumed worker re-plans the steps and waits on the slot
        its own run holds, until the run ends. With a pool limit of 1 that also
        blocks every other run of the pool. Only called when
        ``free_concurrency_slots_on_resume`` is set, which asserts that every
        step runs inside the run worker process (``in_process_executor``), and
        once the worker that ran the prior task answered that it no longer
        holds it (see ``_tagged_worker_lost_task``). The freed slots go to the
        runs already pending on the pool first; the resumed run re-enqueues
        behind them.
        Best-effort: a failure here must not block the resume.
        """
        storage = self._instance.event_log_storage
        try:
            if not storage.supports_global_concurrency_limits:
                return
            claimed = [
                slot.step_key
                for key in storage.get_concurrency_keys()
                for slot in storage.get_concurrency_info(key).claimed_slots
                if slot.run_id == run.run_id
            ]
            # Also drops the dead worker's pending-step rows; the resumed worker
            # enqueues its own when it reaches each step.
            storage.free_concurrency_slots_for_run(run.run_id)
            if claimed:
                self._instance.report_engine_event(
                    "Freed the concurrency slots held by the dead run worker's steps.",
                    run,
                    EngineEventData({"Steps": ", ".join(sorted(claimed))}),
                    cls=self.__class__,
                )
        except Exception:
            logging.getLogger(__name__).warning(
                "Failed to free concurrency slots before resuming run %s.",
                run.run_id,
                exc_info=True,
            )

    def _tagged_worker_lost_task(self, run: DagsterRun, task_id: str) -> bool:
        """Did the worker that ran ``task_id`` answer that it no longer holds it?

        The worker named in the run's hostname tag must itself answer
        ``query_task``, and its answer must not contain the task: either the same
        worker after its child died, or, with one pod per StatefulSet identity, a
        restarted pod that replaced the one that ran it. ``query_task`` reads the
        worker's whole request table (active and reserved) in one reply, so a
        task moving from reserved to active cannot slip between two snapshots,
        and a silent or partitioned owner never counts as an answer. The fleet
        inventory is then asked too, so a task found on any other worker keeps
        the claims. No tag, no reply from that hostname, or an error all return
        False.
        """
        hostname = run.tags.get(DAGSTER_CELERY_WORKER_HOSTNAME_TAG)
        if not hostname:
            return False
        try:
            with self._control_app() as app:
                inspector = app.control.inspect(
                    destination=[hostname],
                    timeout=self.ping_timeout,
                )
                reply = inspector.query_task(task_id)
        except Exception:
            logging.getLogger(__name__).warning(
                "query_task for task %s failed before resuming run %s.",
                task_id,
                run.run_id,
                exc_info=True,
            )
            return False

        if not isinstance(reply, dict) or not isinstance(reply.get(hostname), dict):
            return False
        if task_id in reply[hostname]:
            return False
        return self._task_found_in_fleet(task_id) is not True

    def _launch_celery_task_run(
        self,
        run: DagsterRun,
        task_signature: Celery.Task,
        routing_key: str,
    ) -> None:
        run_priority = _get_run_priority(run)
        queue = run.tags.get(DAGSTER_CELERY_QUEUE_TAG, self.default_queue)

        self._instance.report_engine_event(
            "Creating Celery run worker job task",
            run,
            cls=self.__class__,
        )

        result: AsyncResult = task_signature.apply_async(
            priority=run_priority,
            queue=queue,
            routing_key=f"{queue}.{routing_key}",
        )

        self._instance.add_run_tags(
            run.run_id,
            {DAGSTER_CELERY_TASK_ID_TAG: result.task_id},
        )

        self._instance.report_engine_event(
            "Celery task has been forwarded to the broker.",
            run,
            EngineEventData(
                {
                    "Run ID": run.run_id,
                    "Celery Task ID": result.task_id,
                    "Celery Queue": queue,
                }
            ),
            cls=self.__class__,
        )

    @property
    def supports_check_run_worker_health(self) -> bool:
        return True

    def check_run_worker_health(self, run: DagsterRun) -> CheckRunHealthResult:
        """Check whether the Celery worker running this task is alive.

        Hard evidence (task state FAILURE, task SUCCESS without a run terminal
        event) is reported as FAILED immediately. Soft outcomes — empty ping
        reply, PENDING, broker errors — are indistinguishable from a transient
        broker/network disruption, so they report RUNNING (treat-as-alive) until
        `worker_health_confirmation_cycles` consecutive monitoring cycles agree,
        and only then FAILED. Stock dagster core acts on any non-RUNNING/SUCCESS
        status immediately, which is why the confirmation lives here rather than
        in the monitoring daemon.

        An empty ping reply corroborated by a fresh worker heartbeat event is
        reported as healthy RUNNING directly (resets strikes) — see
        ``_ping_hostname``; only uncorroborated soft failures accumulate strikes.
        """
        raw = self._check_run_worker_health_raw(run)
        return self._confirm_worker_health(
            run.run_id, raw, task_id=run.tags.get(DAGSTER_CELERY_TASK_ID_TAG)
        )

    def _veto_failure_if_task_alive(
        self, failure: CheckRunHealthResult, task_id: str | None
    ) -> CheckRunHealthResult:
        """Last gate before a run worker is declared dead.

        Death is only reported when a positive check corroborates it. If the fleet
        says the task is still executing, the FAILED verdict is vetoed; if the
        fleet cannot be reached at all, that silence is recorded in the message
        but does not by itself keep the verdict from standing (the caller has
        already exhausted pings, heartbeats and the confirmation cycles).
        """
        if not task_id:
            return failure

        found = self._task_found_in_fleet(task_id)
        if found is True:
            logging.getLogger(__name__).warning(
                "Vetoing FAILED verdict for task %s: it is still in a worker's"
                " inventory fleet-wide. Original verdict: %s",
                task_id,
                failure.msg,
            )
            return CheckRunHealthResult(
                WorkerStatus.RUNNING,
                f"Worker health check reported failure ({failure.msg}) but task {task_id} is"
                " still present in a worker's inventory fleet-wide — treating as alive.",
            )

        corroboration = (
            "no worker in the fleet holds this task"
            if found is False
            else "fleet-wide inventory was inconclusive (no worker replied)"
        )
        return CheckRunHealthResult(
            WorkerStatus.FAILED,
            f"{failure.msg} Corroboration: {corroboration}.",
        )

    def _task_found_in_fleet(self, task_id: str) -> bool | None:
        """Is this task in ANY worker's active/reserved inventory, fleet-wide?

        Silence from one hostname is not death. Before a run worker is declared
        dead we ask every worker whether it is running this task: a pod may have
        been rescheduled under a different hostname, or the tagged hostname's
        reply path may be degraded while the task runs on happily elsewhere.

        Returns True (found — demonstrably alive), False (fleet answered and
        nobody holds it — corroborates death), or None (nobody answered at all,
        so this signal is unusable and must not be read as death).
        """
        logger = logging.getLogger(__name__)
        try:
            with self._control_app() as app:
                inspector = app.control.inspect(timeout=self.ping_timeout)
                active = inspector.active()
                reserved = inspector.reserved()
        except Exception as e:
            logger.warning("Fleet-wide task inventory failed for task %s: %s", task_id, e)
            return None

        if not active and not reserved:
            # No worker replied — cannot distinguish "nobody has it" from "nobody
            # is listening". Inconclusive, never evidence of death.
            return None

        for inventory in (active or {}, reserved or {}):
            for tasks in inventory.values():
                for task in tasks or ():
                    if task.get("id") == task_id:
                        return True
        return False

    def _confirm_worker_health(
        self, run_id: str, raw: CheckRunHealthResult, task_id: str | None = None
    ) -> CheckRunHealthResult:
        if len(self._worker_health_strikes) > _MAX_TRACKED_HEALTH_STRIKES:
            self._worker_health_strikes.clear()

        if raw.status in (WorkerStatus.RUNNING, WorkerStatus.SUCCESS):
            self._worker_health_strikes.pop(run_id, None)
            return raw

        if raw.status == WorkerStatus.FAILED:
            # Hard evidence — but a FAILED verdict kills and relaunches a run, so
            # give the fleet one last chance to prove the task is still executing
            # somewhere before we act on it.
            self._worker_health_strikes.pop(run_id, None)
            return self._veto_failure_if_task_alive(raw, task_id)

        strikes = self._worker_health_strikes.get(run_id, 0) + 1
        if strikes >= self.worker_health_confirmation_cycles:
            self._worker_health_strikes.pop(run_id, None)
            return self._veto_failure_if_task_alive(
                CheckRunHealthResult(
                    WorkerStatus.FAILED,
                    f"Worker health unconfirmed for {strikes} consecutive checks: {raw.msg}",
                ),
                task_id,
            )

        self._worker_health_strikes[run_id] = strikes
        return CheckRunHealthResult(
            WorkerStatus.RUNNING,
            f"Worker health unconfirmed"
            f" (check {strikes}/{self.worker_health_confirmation_cycles}), treating as"
            f" alive: {raw.msg}",
        )

    def _check_run_worker_health_raw(self, run: DagsterRun) -> CheckRunHealthResult:
        """Single-cycle health probe.

        A run missing the celery task id tag short-circuits into task-id recovery
        from the worker inventory (see ``_recover_task_id``) before the retry loop;
        unrecoverable runs report UNKNOWN. Transient failures (PENDING/broker
        errors) retry up to HEALTH_CHECK_MAX_RETRIES times before reporting
        UNKNOWN, which `_confirm_worker_health` then absorbs into the strike
        counter.
        """
        logger = logging.getLogger(__name__)
        task_id = run.tags.get(DAGSTER_CELERY_TASK_ID_TAG)
        if not task_id:
            # launch_run died between apply_async and add_run_tags (or the tag is
            # empty): the task may be executing, but the result backend cannot be
            # queried without its id. Recover the id from the workers' active and
            # reserved task inventories and re-tag the run — restoring both
            # monitorability and revocability. When the run is in no inventory the
            # task is not executing anywhere reachable: report UNKNOWN and let the
            # strike counter decide (FAILED after N cycles frees monitoring to
            # resume the run; a stale broker-queued duplicate of the original task
            # is rejected by the delivery guard in tasks.py).
            task_id = self._recover_task_id(run)
            if not task_id:
                return CheckRunHealthResult(
                    WorkerStatus.UNKNOWN,
                    f"Run has no {DAGSTER_CELERY_TASK_ID_TAG} tag and was not found in"
                    " any worker's active/reserved task inventory — the celery task id"
                    " was never recorded (launch likely failed after task submission).",
                )

        last_result: CheckRunHealthResult | None = None
        for attempt in range(1, HEALTH_CHECK_MAX_RETRIES + 1):
            result: AsyncResult = self.celery.AsyncResult(task_id)
            task_status = result.state

            if task_status == "SUCCESS":
                return self._check_task_success_run_terminal(run, result)
            if task_status == "FAILURE":
                return CheckRunHealthResult(WorkerStatus.FAILED, "Celery task failed.")
            if task_status == "STARTED":
                ping_result = self._ping_worker(run, result, task_id)
                if ping_result.status == WorkerStatus.RUNNING:
                    return ping_result
                # Ping failed — might be transient, retry
                last_result = ping_result
            else:
                # PENDING, RETRYING, etc. PENDING may mean the result backend lost
                # the task meta (e.g. redis restart); if the run worker tagged the
                # run with its hostname, ping it directly instead of giving up.
                tagged_hostname = run.tags.get(DAGSTER_CELERY_WORKER_HOSTNAME_TAG)
                if tagged_hostname:
                    ping_result = self._ping_hostname(tagged_hostname, task_id=task_id)
                    if ping_result.status == WorkerStatus.RUNNING:
                        return ping_result
                    last_result = CheckRunHealthResult(
                        ping_result.status,
                        f"Task status {task_status}; {ping_result.msg}",
                    )
                else:
                    last_result = CheckRunHealthResult(
                        WorkerStatus.UNKNOWN, f"Unknown task status: {task_status}"
                    )

            if attempt < HEALTH_CHECK_MAX_RETRIES:
                logger.info(
                    "Health check attempt %d/%d for run %s returned %s — retrying in %.0fs. %s",
                    attempt,
                    HEALTH_CHECK_MAX_RETRIES,
                    run.run_id,
                    last_result.status if last_result else "N/A",
                    HEALTH_CHECK_RETRY_DELAY_SECONDS,
                    last_result.msg if last_result else "",
                )
                time.sleep(HEALTH_CHECK_RETRY_DELAY_SECONDS)

        logger.warning(
            "Health check for run %s exhausted %d retries. Final status: %s — %s",
            run.run_id,
            HEALTH_CHECK_MAX_RETRIES,
            last_result.status if last_result else "N/A",
            last_result.msg if last_result else "",
        )
        return last_result  # type: ignore[return-value]

    def _recover_task_id(self, run: DagsterRun) -> "str | None":
        """Find the celery task executing this run when the task id tag is missing.

        Broadcasts an active/reserved inventory request to all workers and matches
        the run id inside the task arguments. On a match the run is re-tagged so
        subsequent health checks, ``terminate`` and ``resume_run`` can address the
        task again; the recovered id is still used for the current check when the
        tag write fails.
        """
        logger = logging.getLogger(__name__)
        try:
            with self._control_app() as app:
                inspector = app.control.inspect(timeout=self.ping_timeout)
                inventories = (inspector.active() or {}, inspector.reserved() or {})
        except Exception as e:
            logger.warning(
                "Failed to inspect the worker task inventory while recovering the"
                " celery task id for run %s: %s",
                run.run_id,
                e,
            )
            return None

        for inventory in inventories:
            for tasks in inventory.values():
                for task in tasks or ():
                    if run.run_id not in f"{task.get('args')}{task.get('kwargs')}":
                        continue
                    task_id = task.get("id")
                    if not task_id:
                        continue
                    try:
                        self._instance.add_run_tags(
                            run.run_id, {DAGSTER_CELERY_TASK_ID_TAG: task_id}
                        )
                    except Exception:
                        logger.warning(
                            "Recovered celery task id %s for run %s but re-tagging"
                            " failed; using it for this check only.",
                            task_id,
                            run.run_id,
                            exc_info=True,
                        )
                    logger.info(
                        "Recovered celery task id %s for run %s from the worker task inventory.",
                        task_id,
                        run.run_id,
                    )
                    return task_id
        return None

    def _check_task_success_run_terminal(
        self, run: DagsterRun, result: "AsyncResult"
    ) -> CheckRunHealthResult:
        """Task state SUCCESS is only healthy if the run reached a terminal state.

        A duplicate (redelivered) execution of the run worker task exits as a no-op
        and overwrites the result backend with SUCCESS while the run is still in
        flight; trusting it unconditionally leaves crashed runs STARTED forever.
        """
        current_run = self._instance.get_run_by_id(run.run_id)
        if current_run is None or current_run.is_finished:
            return CheckRunHealthResult(WorkerStatus.SUCCESS)

        date_done = result.date_done
        if date_done is not None:
            if date_done.tzinfo is None:
                date_done = date_done.replace(tzinfo=timezone.utc)
            elapsed = (datetime.now(timezone.utc) - date_done).total_seconds()
            if elapsed < TASK_SUCCESS_TERMINAL_GRACE_SECONDS:
                return CheckRunHealthResult(
                    WorkerStatus.RUNNING,
                    "Celery task succeeded; waiting for the run terminal event.",
                )

        return CheckRunHealthResult(
            WorkerStatus.FAILED,
            f"Celery task {result.id} reports SUCCESS but run {run.run_id} never reached a"
            f" terminal state (status: {current_run.status}). The task result was likely"
            " overwritten by a duplicate delivery, or the worker exited without finalizing"
            " the run.",
        )

    def _ping_worker(
        self, run: DagsterRun, result: "AsyncResult", task_id: str | None = None
    ) -> CheckRunHealthResult:
        """Ping the Celery worker for a STARTED task. Single attempt, no retries.

        Prefers the hostname tagged on the run by the executing worker over the
        result-backend meta, which a duplicate delivery may have overwritten. The
        task id is threaded through so a reply can be identity-checked against the
        worker's own request table — see ``_confirm_task_on_worker``.
        """
        logger = logging.getLogger(__name__)
        worker_hostname = run.tags.get(
            DAGSTER_CELERY_WORKER_HOSTNAME_TAG
        ) or self._get_worker_hostname(result)
        if not worker_hostname:
            logger.warning(
                "Cannot determine Celery worker hostname from task result. "
                "Reporting worker status as UNKNOWN."
            )
            return CheckRunHealthResult(
                WorkerStatus.UNKNOWN,
                "Cannot determine Celery worker hostname from task result.",
            )

        return self._ping_hostname(worker_hostname, task_id=task_id)

    def _confirm_task_on_worker(
        self, inspector: Any, worker_hostname: str, task_id: str
    ) -> CheckRunHealthResult:
        """Confirm the worker that answered the ping still holds this task.

        A ping reply proves the *hostname* is alive, not that it is still running
        our task. Celery workers run as StatefulSets with stable ordinal hostnames,
        so when the pod owning a hostname dies mid-task and Kubernetes brings up a
        replacement — rolling deploy, node eviction, KEDA scale-down-then-up — the
        new pod answers to the same hostname. Trusting the ping alone reports a
        crashed run as RUNNING until ``max_runtime``.

        ``query_task`` asks the worker whether that id is in its own request table.
        A definitive "no" is decisive (retrying cannot make the id appear there);
        anything ambiguous degrades to UNKNOWN so the strike counter decides.
        """
        logger = logging.getLogger(__name__)
        try:
            task_query_response = inspector.query_task(task_id)
        except Exception as e:
            logger.warning(
                "Failed to query task %s on Celery worker %s: %s. Reporting UNKNOWN.",
                task_id,
                worker_hostname,
                e,
            )
            return CheckRunHealthResult(
                WorkerStatus.UNKNOWN,
                f"Failed to query task {task_id} on Celery worker {worker_hostname}: {e}",
            )

        if worker_hostname not in (task_query_response or {}):
            # It answered the ping moments ago but not this query — it may have gone
            # away between the two round trips. Ambiguous, not a confirmed mismatch.
            return CheckRunHealthResult(
                WorkerStatus.UNKNOWN,
                f"No query_task reply from Celery worker {worker_hostname} for task {task_id}.",
            )

        if task_id in (task_query_response[worker_hostname] or {}):
            return CheckRunHealthResult(WorkerStatus.RUNNING)

        return CheckRunHealthResult(
            WorkerStatus.FAILED,
            f"Celery worker {worker_hostname} responded to ping but has no record of task"
            f" {task_id}. The worker hostname was likely reused by an unrelated task after a"
            " pod restart / KEDA scale-down-then-up cycle.",
        )

    def _ping_hostname(
        self, worker_hostname: str, task_id: str | None = None
    ) -> CheckRunHealthResult:
        logger = logging.getLogger(__name__)
        try:
            with self._control_app() as app:
                inspector = app.control.inspect(
                    destination=[worker_hostname],
                    timeout=self.ping_timeout,
                )
                ping_response = inspector.ping()
                if (
                    ping_response
                    and isinstance(ping_response, dict)
                    and worker_hostname in ping_response
                ):
                    if not task_id:
                        return CheckRunHealthResult(WorkerStatus.RUNNING)
                    return self._confirm_task_on_worker(inspector, worker_hostname, task_id)
        except Exception as e:
            logger.warning(
                "Failed to ping Celery worker %s: %s. Reporting worker status as UNKNOWN.",
                worker_hostname,
                e,
            )
            return CheckRunHealthResult(
                WorkerStatus.UNKNOWN,
                f"Failed to ping Celery worker {worker_hostname}: {e}",
            )
        # Reaching here means the ping produced no reply from this hostname — a
        # successful reply is resolved (and identity-checked) inside the block above.
        #
        # An empty reply is NOT proof of death: the request-reply chain has more
        # failure modes on the requester side than on the worker (broker brownout,
        # rotten reply routing). Workers publish heartbeat/task events every few
        # seconds on an independent one-way channel — a fresh event from this
        # hostname is positive evidence of life and overrides the lost ping.
        if self._worker_heartbeat_seen(worker_hostname):
            logger.warning(
                "Celery worker %s did not reply to ping but published a heartbeat"
                " event — treating as alive. The control reply path may be degraded.",
                worker_hostname,
            )
            return CheckRunHealthResult(
                WorkerStatus.RUNNING,
                f"Celery worker {worker_hostname} did not reply to ping but published"
                " a heartbeat event — treating as alive.",
            )

        # No reply and no heartbeat: report UNKNOWN so the strike counter decides,
        # instead of failing the run on a single lost ping (which strands a zombie
        # worker that later overwrites the FAILURE status with SUCCESS).
        return CheckRunHealthResult(
            WorkerStatus.UNKNOWN,
            f"Celery worker {worker_hostname} did not reply to ping within the timeout"
            " and no heartbeat event was observed.",
        )

    def _worker_heartbeat_seen(
        self,
        worker_hostname: str,
        listen_timeout: float = HEARTBEAT_LISTEN_TIMEOUT_SECONDS,
    ) -> bool:
        """Listen briefly on the celery events channel for any event from the worker.

        Workers send heartbeats every ~2s (plus task events) when started with
        ``--events``; observing one is positive evidence of life that does not
        depend on the pidbox request-reply plumbing. Returns False on any error or
        when events are disabled — degrading to the strike path, never blocking.

        The listen window is enforced as a wall-clock deadline from the consumer's
        per-iteration hook. ``capture``'s own ``timeout`` cannot do this: kombu's
        ``ConsumerMixin.consume`` resets its elapsed counter on every event it
        drains, so that timeout only fires after ``listen_timeout`` seconds of
        silence from *every* worker on the channel. On a server with more than one
        worker the channel is never that quiet, and a dead target worker would
        otherwise hold the run-monitoring thread forever.
        """
        seen = False
        try:
            with self._control_app() as app, app.connection_for_read() as connection:

                def on_event(event: dict) -> None:
                    nonlocal seen
                    if event.get("hostname") == worker_hostname:
                        seen = True
                        receiver.should_stop = True

                receiver = app.events.Receiver(connection, handlers={"*": on_event})
                deadline = time.monotonic() + listen_timeout

                def stop_at_deadline() -> None:
                    if time.monotonic() >= deadline:
                        receiver.should_stop = True

                # ConsumerMixin calls on_iteration() once per loop pass — including
                # passes that drained an event — so the deadline is honoured whether
                # the channel is idle or busy.
                receiver.on_iteration = stop_at_deadline
                try:
                    receiver.capture(limit=None, timeout=listen_timeout, wakeup=False)
                except TimeoutError:
                    pass
        except Exception as e:
            logging.getLogger(__name__).warning(
                "Failed to listen for heartbeat events from Celery worker %s: %s",
                worker_hostname,
                e,
            )
            return False
        return seen

    @staticmethod
    def _get_worker_hostname(result: "AsyncResult") -> "str | None":
        """Extract the worker hostname from an AsyncResult.

        The hostname is available via result.info when the task has been started,
        or via result.worker on some backends.
        """
        # Try result.info dict (standard approach)
        info = result.info
        if isinstance(info, dict) and "hostname" in info:
            return info["hostname"]

        # Try result.worker attribute (available on some backends)
        worker = getattr(result, "worker", None)
        if isinstance(worker, str) and worker:
            return worker

        return None

    @override
    def get_run_worker_debug_info(
        self, run: DagsterRun, include_container_logs: bool | None = True
    ) -> str | None:
        task_id = run.tags.get(DAGSTER_CELERY_TASK_ID_TAG)

        task_status = None
        worker = None
        if task_id:
            result: AsyncResult = self.celery.AsyncResult(task_id)
            task_status = result.state
            worker = result.worker

        return str(
            {
                "run_id": run.run_id,
                "celery_task_id": task_id,
                "task_status": task_status,
                "worker": worker,
            }
        )

    @property
    def inst_data(self) -> ConfigurableClassData | None:
        return self._inst_data

    @classmethod
    def config_type(cls) -> "UserConfigSchema":
        return {
            "broker": Field(
                Noneable(StringSource),
                is_required=False,
                description=(
                    "The URL of the Celery broker. Default: "
                    "'pyamqp://guest@{os.getenv('DAGSTER_CELERY_BROKER_HOST',"
                    "'localhost')}//'."
                ),
            ),
            "backend": Field(
                Noneable(StringSource),
                is_required=False,
                default_value="rpc://",
                description=(
                    "The URL of the Celery results backend. Default: 'rpc://'. "
                    "Note: crash detection via worker ping requires a persistent "
                    "backend such as Redis (e.g. 'redis://localhost:6379/0'). "
                    "The default 'rpc://' backend loses task state on worker "
                    "crash, falling back to the PENDING/UNKNOWN detection path."
                ),
            ),
            "include": Field(
                [str],
                is_required=False,
                description="List of modules every worker should import",
            ),
            "default_queue": Field(
                StringSource,
                is_required=False,
                description="The default queue to use when a run does not specify "
                "Celery queue tag.",
                default_value=task_default_queue,
            ),
            "config_source": Field(
                Noneable(Permissive()),
                is_required=False,
                description="Additional settings for the Celery app.",
            ),
            "worker_health_confirmation_cycles": Field(
                int,
                is_required=False,
                default_value=DEFAULT_WORKER_HEALTH_CONFIRMATION_CYCLES,
                description=(
                    "Consecutive monitoring cycles a soft worker-health failure (empty"
                    " ping reply, PENDING task state, broker errors) must persist before"
                    " the run worker is reported FAILED. Unconfirmed cycles report the"
                    " worker as alive, absorbing transient broker/network disruptions."
                ),
            ),
            "ping_timeout": Field(
                float,
                is_required=False,
                default_value=DEFAULT_PING_TIMEOUT_SECONDS,
                description=(
                    "Seconds to wait for a worker's reply to the health-check ping."
                    " An empty reply is further corroborated against worker heartbeat"
                    " events before counting toward the failure strike threshold."
                ),
            ),
            "free_concurrency_slots_on_resume": Field(
                bool,
                is_required=False,
                default_value=False,
                description=(
                    "Before resuming a run whose worker died, free the concurrency"
                    " slots its steps still hold, once the worker named in the run's"
                    " hostname tag answers that it no longer holds the run task."
                    " Dagster otherwise frees them only when the run ends, so the"
                    " resumed run waits on its own run's slots. Only safe when every"
                    " job launched here uses in_process_executor: with any executor"
                    " that runs steps outside the run worker process (multiprocess,"
                    " celery, k8s), steps can outlive the run worker and their slots"
                    " would be released while they still run."
                ),
            ),
        }

    @classmethod
    def from_config_value(
        cls, inst_data: ConfigurableClassData, config_value: Mapping[str, Any]
    ) -> Self:
        return cls(inst_data=inst_data, **config_value)


def _get_run_priority(run: DagsterRun) -> int:
    if DAGSTER_CELERY_RUN_PRIORITY_TAG not in run.tags:
        return 0
    try:
        return int(run.tags[DAGSTER_CELERY_RUN_PRIORITY_TAG])
    except ValueError:
        return 0
