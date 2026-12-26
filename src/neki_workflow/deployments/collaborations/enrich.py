"""브랜드 소식 DB 반영 deployment. 매일 04:30 KST. 04:00 증분 수집이 실측 최대 약 8분이라 30분 뒤에 둔다."""

from prefect.deployments.runner import RunnerDeployment
from prefect.schedules import Cron

from neki_workflow.flows.collaborations.enrich import collaborations_enrich


def build() -> RunnerDeployment:
    return collaborations_enrich.to_deployment(
        name="collaborations-enrich",
        concurrency_limit=1,
        schedule=Cron("30 4 * * *", timezone="Asia/Seoul"),
    )
