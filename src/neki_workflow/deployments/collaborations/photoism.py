"""브랜드 소식 수집 deployment. 매일 04:00 KST. DB 반영은 collaborations-enrich가 04:30에 한다."""

from prefect.deployments.runner import RunnerDeployment
from prefect.schedules import Cron

from neki_workflow.flows.collaborations.collect.photoism import photoism_collaborations


def build() -> RunnerDeployment:
    return photoism_collaborations.to_deployment(
        name="photoism-collaborations",
        schedule=Cron("0 4 * * *", timezone="Asia/Seoul"),
    )
