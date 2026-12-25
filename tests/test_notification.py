"""알림 Job 매니페스트와 deployment 의 순수한 부분만 확인한다. k8s 는 부르지 않는다."""

from datetime import date
import re

import pytest

from neki_workflow.deployments.notification import (
    holiday_explore,
    weekend_explore,
    weekly_reminder,
)
from neki_workflow.flows.notification.job import (
    FIREBASE_KEY,
    JOBS,
    RESOURCES,
    SECRET,
    TIMEOUT_SECONDS,
    manifest,
)


def _container(m):
    return m["spec"]["template"]["spec"]["containers"][0]


@pytest.mark.parametrize("job_name", JOBS)
def test_manifest_follows_the_one_shot_contract(job_name):
    m = manifest("image", job_name, date(2026, 12, 15), run_at="2026-12-15_200000", namespace="prefect")
    assert re.fullmatch(r"notify-2026-12-15-200000-[0-9a-f]{32}", m["metadata"]["name"])
    assert len(m["metadata"]["name"]) <= 63
    assert m["metadata"]["labels"] == {"neki-batch-job": job_name}
    assert _container(m)["args"] == [
        f"--spring.batch.job.name={job_name}",
        "businessDate=2026-12-15",
    ]
    assert m["spec"]["backoffLimit"] == 0
    assert m["spec"]["activeDeadlineSeconds"] == TIMEOUT_SECONDS
    assert _container(m)["resources"] == RESOURCES


def test_firebase_key_is_mounted_where_the_batch_profile_reads_it():
    m = manifest("image", "weeklyReminderJob", date(2026, 12, 15), run_at="2026-12-15_200000", namespace="prefect")
    mount = _container(m)["volumeMounts"][0]
    volume = m["spec"]["template"]["spec"]["volumes"][0]
    assert mount["name"] == volume["name"]
    assert mount["mountPath"] == "/etc/firebase"
    assert mount["readOnly"] is True
    assert volume["secret"] == {
        "secretName": SECRET,
        "items": [{"key": FIREBASE_KEY, "path": "firebase-service-account.json"}],
    }
    # 파일만 마운트하고 env 는 search-index 와 같이 셋만 넘긴다.
    assert {e["name"] for e in _container(m)["env"]} == {"TZ", "SPRING_PROFILES_ACTIVE", "JASYPT_PASSWORD"}


def test_unknown_job_is_rejected():
    with pytest.raises(ValueError, match="알림 잡"):
        manifest("image", "searchIndexJob", date(2026, 12, 15), run_at="2026-12-15_200000", namespace="prefect")


@pytest.mark.parametrize(
    ("module", "name", "job_name", "cron"),
    [
        (weekly_reminder, "weekly-reminder", "weeklyReminderJob", "0 20 * * *"),
        (weekend_explore, "weekend-explore", "weekendExploreJob", "0 18 * * FRI,SAT,SUN"),
        (holiday_explore, "holiday-explore", "holidayExploreJob", "0 9 * * *"),
    ],
)
def test_deployments_keep_the_original_kst_schedule_and_start_paused(module, name, job_name, cron):
    deployment = module.build()
    assert deployment.name == name
    assert deployment.parameters == {"job_name": job_name}
    assert deployment.concurrency_limit == 1
    assert deployment.paused is True
    [schedule] = deployment.schedules
    assert schedule.schedule.cron == cron
    assert schedule.schedule.timezone == "Asia/Seoul"
