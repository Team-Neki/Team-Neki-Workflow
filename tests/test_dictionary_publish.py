"""사전 발행 Job 의 인자와 deployment 설정을 확인한다. k8s 는 부르지 않는다."""

import re

from neki_workflow.deployments.dictionary_publish import build
from neki_workflow.flows.common.batch_job import manifest
from neki_workflow.flows.common.discord import notify_failure
from neki_workflow.flows.dictionary_publish import dictionary_publish
from neki_workflow.flows.dictionary_publish.job import args


def test_publish_passes_version_and_actor_and_schedule_passes_neither():
    assert args(3, 12) == ["--spring.batch.job.name=dictionaryPublishJob", "version=3", "actorId=12"]
    assert args(3, None) == ["--spring.batch.job.name=dictionaryPublishJob", "version=3"]
    assert args(None, None) == ["--spring.batch.job.name=dictionaryPublishJob"]


def test_long_prefix_job_name_still_fits_k8s_limit():
    m = manifest("image", "dictionary-publish", args(1, None), run_at="2026-12-26_100000")
    name = m["metadata"]["name"]
    assert re.fullmatch(r"dictionary-publish-2026-12-26-100000-[0-9a-f]+", name)
    assert len(name) == 63
    assert m["spec"]["template"]["spec"]["containers"][0]["args"] == args(1, None)


def test_deployment_runs_every_two_hours_and_serial():
    deployment = build()
    assert (deployment.flow_name, deployment.name) == ("dictionary-publish", "dictionary-publish")
    assert deployment.concurrency_limit == 1
    assert deployment.schedules[0].schedule.cron == "0 */2 * * *"
    assert deployment.schedules[0].schedule.timezone == "Asia/Seoul"


def test_failure_and_crash_are_reported_to_discord():
    assert dictionary_publish.on_failure_hooks == [notify_failure]
    assert dictionary_publish.on_crashed_hooks == [notify_failure]
