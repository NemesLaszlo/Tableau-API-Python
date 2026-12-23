"""Background jobs, extract refresh tasks and schedules."""

from __future__ import annotations

import time as clock
from collections.abc import Iterable
from datetime import time

from xsdata.models.datatype import XmlTime

from ..attributes import ApiVersionAttribute, OnPremiseOnlyAttribute
from ..exceptions import TableauJobException
from ..models.tableau_session import TableauSession
from ..models.ts_api import (
    BackgroundJobListType,
    BackgroundJobType,
    ExtractListType,
    ExtractType,
    FrequencyDetailsType,
    IntervalType,
    IntervalTypeHours,
    IntervalTypeMinutes,
    IntervalTypeValue,
    IntervalTypeWeekDay,
    JobType,
    PaginationType,
    ScheduleListType,
    ScheduleType,
    ScheduleTypeExecutionOrder,
    ScheduleTypeFrequency,
    ScheduleTypeType,
    TaskExtractRefreshType,
    TaskListType,
    TaskRunFlowType,
    TaskType,
    TsRequest,
)
from ._base import BaseClient

WeekDays = IntervalTypeWeekDay | Iterable[IntervalTypeWeekDay]
MonthDay = int | IntervalTypeValue


class TableauJobsTasksSchedulesClient(BaseClient):
    """Background jobs, extract refresh tasks and the schedules of a Tableau Server."""

    namespace = "jobs_tasks_schedules"

    # Jobs

    @ApiVersionAttribute(3, 1)
    def cancel_job(self, session: TableauSession, job_id: str) -> None:
        """Cancel a job."""
        self._send("PUT", session, "jobs", job_id)

    @ApiVersionAttribute(2, 0)
    def query_job(self, session: TableauSession, job_id: str) -> JobType:
        """Get the state of a job. ``finish_code`` is 0 for success, 1 for an error and 2 for cancelled."""
        return self._one(JobType, "GET", session, "jobs", job_id)

    @ApiVersionAttribute(2, 0)
    def wait_for_job(
        self, session: TableauSession, job: JobType | str, timeout: float | None = None, poll_interval: float = 5
    ) -> JobType:
        """Wait until a job has finished.

        Args:
            session: The session to use.
            job: The job, as returned by a method that starts one, or its LUID.
            timeout: Longest time to wait, in seconds. No limit by default.
            poll_interval: Seconds between two checks.

        Returns:
            The finished job.

        Raises:
            TableauJobException: The job failed or was cancelled.
            TimeoutError: The job was not finished in time. It goes on running.
        """
        job_id = job.id if isinstance(job, JobType) else job
        deadline = None if timeout is None else clock.monotonic() + timeout
        while True:
            state = self.query_job(session, job_id or "")
            if state.completed_at is not None:
                if state.finish_code:
                    raise TableauJobException(state)
                return state
            wait = poll_interval
            if deadline is not None:
                wait = min(wait, deadline - clock.monotonic())
                if wait <= 0:
                    raise TimeoutError(f"Job {job_id} did not finish within {timeout} s")
            clock.sleep(wait)

    @ApiVersionAttribute(3, 1)
    def query_jobs(
        self,
        session: TableauSession,
        page_size: int = 100,
        page_number: int = 1,
        filter_expression: str | None = None,
    ) -> tuple[PaginationType, list[BackgroundJobType]]:
        """List the jobs of the site, one page at a time, for example with the filter ``status:eq:Failed``."""
        return self._page(
            BackgroundJobListType,
            lambda found: found.background_job,
            session,
            "jobs",
            page_size=page_size,
            page_number=page_number,
            params=[("filter", filter_expression)],
        )

    # Extract refresh tasks

    @ApiVersionAttribute(2, 6)
    def get_extract_refresh_task(self, session: TableauSession, task_id: str) -> TaskExtractRefreshType | None:
        """Get an extract refresh task."""
        return self._one(TaskType, "GET", session, "tasks", "extractRefreshes", task_id).extract_refresh

    @ApiVersionAttribute(2, 6)
    def get_extract_refresh_tasks(
        self, session: TableauSession
    ) -> tuple[list[TaskExtractRefreshType], list[TaskRunFlowType], list[ScheduleType]]:
        """List the extract refresh tasks of the site.

        Returns:
            The extract refreshes, then the flow runs and the schedules that some versions list with them. The
            schedule of an extract refresh is in its ``schedule``.
        """
        found = self._find(TaskListType, "GET", session, "tasks", "extractRefreshes")
        tasks = found.task if found else []
        return (
            [task.extract_refresh for task in tasks if task.extract_refresh],
            [task.flow_run for task in tasks if task.flow_run],
            [task.schedule for task in tasks if task.schedule],
        )

    @ApiVersionAttribute(2, 6)
    def run_extract_refresh_task(self, session: TableauSession, task_id: str) -> JobType:
        """Run an extract refresh task now. See :meth:`wait_for_job`."""
        path = ("tasks", "extractRefreshes", task_id, "runNow")
        return self._one(JobType, "POST", session, *path, body=TsRequest())

    @ApiVersionAttribute(3, 6)
    def delete_extract_refresh_task(self, session: TableauSession, task_id: str) -> None:
        """Delete an extract refresh task."""
        self._send("DELETE", session, "tasks", "extractRefreshes", task_id)

    @ApiVersionAttribute(2, 2)
    @OnPremiseOnlyAttribute()
    def query_extract_refresh_tasks(
        self, session: TableauSession, schedule_id: str, page_size: int = 100, page_number: int = 1
    ) -> tuple[PaginationType, list[ExtractType]]:
        """List the extract refreshes of a schedule, one page at a time."""
        return self._page(
            ExtractListType,
            lambda found: found.extract,
            session,
            "schedules",
            schedule_id,
            "extracts",
            page_size=page_size,
            page_number=page_number,
        )

    # Schedules

    @ApiVersionAttribute(2, 2)
    @OnPremiseOnlyAttribute()
    def query_schedules(
        self, session: TableauSession, page_size: int = 100, page_number: int = 1
    ) -> tuple[PaginationType, list[ScheduleType]]:
        """List the schedules of the server, one page at a time."""
        return self._page(
            ScheduleListType,
            lambda found: found.schedule,
            session,
            "schedules",
            site=False,
            page_size=page_size,
            page_number=page_number,
        )

    @ApiVersionAttribute(3, 8)
    @OnPremiseOnlyAttribute()
    def query_schedule(self, session: TableauSession, schedule_id: str) -> ScheduleType:
        """Get a schedule with the details of its frequency."""
        return self._one(ScheduleType, "GET", session, "schedules", schedule_id, site=False)

    @ApiVersionAttribute(2, 3)
    @OnPremiseOnlyAttribute()
    def create_hourly_schedule(
        self,
        session: TableauSession,
        name: str,
        priority: int,
        schedule_type: ScheduleTypeType,
        execution_order: ScheduleTypeExecutionOrder,
        start_time: time,
        end_time: time | None = None,
        minutes_between_jobs: IntervalTypeMinutes | None = None,
        hours_between_jobs: IntervalTypeHours | None = None,
    ) -> ScheduleType:
        """Create a schedule that runs several times a day.

        Args:
            session: The session to use.
            name: Its name.
            priority: 1 (first) to 100 (last).
            schedule_type: What it runs: extract refreshes, subscriptions or flows, for example.
            execution_order: Whether its tasks run in parallel or one after another.
            start_time: The first run of the day.
            end_time: No run after this time.
            minutes_between_jobs: The interval in minutes.
            hours_between_jobs: The interval in hours. Pass either this or the minutes.
        """
        details = _frequency(start_time, end_time, _hourly(minutes_between_jobs, hours_between_jobs))
        frequency = ScheduleTypeFrequency.HOURLY
        return self._create(session, name, priority, schedule_type, execution_order, frequency, details)

    @ApiVersionAttribute(2, 3)
    @OnPremiseOnlyAttribute()
    def create_daily_schedule(
        self,
        session: TableauSession,
        name: str,
        priority: int,
        schedule_type: ScheduleTypeType,
        execution_order: ScheduleTypeExecutionOrder,
        start_time: time,
    ) -> ScheduleType:
        """Create a schedule that runs once a day. For the arguments, see :meth:`create_hourly_schedule`."""
        details = _frequency(start_time)
        frequency = ScheduleTypeFrequency.DAILY
        return self._create(session, name, priority, schedule_type, execution_order, frequency, details)

    @ApiVersionAttribute(2, 3)
    @OnPremiseOnlyAttribute()
    def create_weekly_schedule(
        self,
        session: TableauSession,
        name: str,
        priority: int,
        schedule_type: ScheduleTypeType,
        execution_order: ScheduleTypeExecutionOrder,
        start_time: time,
        day_to_run: WeekDays,
    ) -> ScheduleType:
        """Create a schedule that runs on one or more days of the week.

        For the other arguments, see :meth:`create_hourly_schedule`.
        """
        details = _frequency(start_time, intervals=_weekly(day_to_run))
        frequency = ScheduleTypeFrequency.WEEKLY
        return self._create(session, name, priority, schedule_type, execution_order, frequency, details)

    @ApiVersionAttribute(2, 3)
    @OnPremiseOnlyAttribute()
    def create_monthly_schedule(
        self,
        session: TableauSession,
        name: str,
        priority: int,
        schedule_type: ScheduleTypeType,
        execution_order: ScheduleTypeExecutionOrder,
        start_time: time,
        day_to_run: MonthDay = 1,
    ) -> ScheduleType:
        """Create a schedule that runs once a month, on day 1 to 31 or on ``IntervalTypeValue.LAST_DAY``.

        For the other arguments, see :meth:`create_hourly_schedule`.
        """
        details = _frequency(start_time, intervals=_monthly(day_to_run))
        frequency = ScheduleTypeFrequency.MONTHLY
        return self._create(session, name, priority, schedule_type, execution_order, frequency, details)

    @ApiVersionAttribute(2, 3)
    @OnPremiseOnlyAttribute()
    def update_schedule(
        self,
        session: TableauSession,
        schedule_id: str,
        new_name: str | None = None,
        new_priority: int | None = None,
        new_execution_order: ScheduleTypeExecutionOrder | None = None,
        new_state: str | None = None,
    ) -> ScheduleType:
        """Change a schedule but not when it runs. What is left None stays as it is.

        Args:
            session: The session to use.
            schedule_id: LUID of the schedule.
            new_name: Its new name.
            new_priority: 1 (first) to 100 (last).
            new_execution_order: Whether its tasks run in parallel or one after another.
            new_state: ``Active`` or ``Suspended``.
        """
        _check_priority(new_priority)
        schedule = ScheduleType(
            name=new_name, priority=new_priority, execution_order=new_execution_order, state=new_state
        )
        return self._update(session, schedule_id, schedule)

    @ApiVersionAttribute(2, 3)
    @OnPremiseOnlyAttribute()
    def update_to_hourly_schedule(
        self,
        session: TableauSession,
        schedule_id: str,
        start_time: time,
        end_time: time | None = None,
        minutes_between_jobs: IntervalTypeMinutes | None = None,
        hours_between_jobs: IntervalTypeHours | None = None,
    ) -> ScheduleType:
        """Let a schedule run several times a day."""
        details = _frequency(start_time, end_time, _hourly(minutes_between_jobs, hours_between_jobs))
        schedule = ScheduleType(frequency=ScheduleTypeFrequency.HOURLY, frequency_details=details)
        return self._update(session, schedule_id, schedule)

    @ApiVersionAttribute(2, 3)
    @OnPremiseOnlyAttribute()
    def update_to_daily_schedule(self, session: TableauSession, schedule_id: str, start_time: time) -> ScheduleType:
        """Let a schedule run once a day."""
        schedule = ScheduleType(frequency=ScheduleTypeFrequency.DAILY, frequency_details=_frequency(start_time))
        return self._update(session, schedule_id, schedule)

    @ApiVersionAttribute(2, 3)
    @OnPremiseOnlyAttribute()
    def update_to_weekly_schedule(
        self, session: TableauSession, schedule_id: str, start_time: time, day_to_run: WeekDays
    ) -> ScheduleType:
        """Let a schedule run on one or more days of the week."""
        details = _frequency(start_time, intervals=_weekly(day_to_run))
        schedule = ScheduleType(frequency=ScheduleTypeFrequency.WEEKLY, frequency_details=details)
        return self._update(session, schedule_id, schedule)

    @ApiVersionAttribute(2, 3)
    @OnPremiseOnlyAttribute()
    def update_to_monthly_schedule(
        self, session: TableauSession, schedule_id: str, start_time: time, day_to_run: MonthDay
    ) -> ScheduleType:
        """Let a schedule run once a month, on day 1 to 31 or on ``IntervalTypeValue.LAST_DAY``."""
        details = _frequency(start_time, intervals=_monthly(day_to_run))
        schedule = ScheduleType(frequency=ScheduleTypeFrequency.MONTHLY, frequency_details=details)
        return self._update(session, schedule_id, schedule)

    @ApiVersionAttribute(2, 3)
    @OnPremiseOnlyAttribute()
    def delete_schedule(self, session: TableauSession, schedule_id: str) -> None:
        """Delete a schedule."""
        self._send("DELETE", session, "schedules", schedule_id, site=False)

    def _create(
        self,
        session: TableauSession,
        name: str,
        priority: int,
        schedule_type: ScheduleTypeType,
        execution_order: ScheduleTypeExecutionOrder,
        frequency: ScheduleTypeFrequency,
        details: FrequencyDetailsType,
    ) -> ScheduleType:
        _check_priority(priority)
        schedule = ScheduleType(
            name=name,
            priority=priority,
            type_value=schedule_type,
            execution_order=execution_order,
            frequency=frequency,
            frequency_details=details,
        )
        return self._one(ScheduleType, "POST", session, "schedules", site=False, body=schedule)

    def _update(self, session: TableauSession, schedule_id: str, schedule: ScheduleType) -> ScheduleType:
        return self._one(ScheduleType, "PUT", session, "schedules", schedule_id, site=False, body=schedule)


def _check_priority(priority: int | None) -> None:
    if priority is not None and not 1 <= priority <= 100:
        raise ValueError("The priority must be between 1 and 100")


def _frequency(
    start: time, end: time | None = None, intervals: list[IntervalType] | None = None
) -> FrequencyDetailsType:
    # Tableau takes whole seconds without an offset.
    return FrequencyDetailsType(
        start=XmlTime(start.hour, start.minute, start.second),
        end=XmlTime(end.hour, end.minute, end.second) if end else None,
        intervals=FrequencyDetailsType.Intervals(interval=intervals) if intervals else None,
    )


def _hourly(minutes: IntervalTypeMinutes | None, hours: IntervalTypeHours | None) -> list[IntervalType]:
    if minutes is None and hours is None:
        raise ValueError("Pass minutes_between_jobs or hours_between_jobs")
    intervals = []
    if minutes is not None:
        intervals.append(IntervalType(minutes=minutes))
    if hours is not None:
        intervals.append(IntervalType(hours=hours))
    return intervals


def _weekly(days: WeekDays) -> list[IntervalType]:
    days = [days] if isinstance(days, str) else list(days)
    if not days:
        raise ValueError("Pass at least one day to run")
    return [IntervalType(week_day=day) for day in days]


def _monthly(day: MonthDay) -> list[IntervalType]:
    if not isinstance(day, IntervalTypeValue) and not 1 <= day <= 31:
        raise ValueError("The day of the month must be between 1 and 31, or IntervalTypeValue.LAST_DAY")
    return [IntervalType(month_day=day)]
