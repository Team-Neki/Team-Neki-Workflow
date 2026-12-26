"""브랜드 소식 수집 deployment. 매일 04:00 KST. DB 반영은 collaborations-enrich가 04:30에 한다."""

from prefect.deployments.runner import RunnerDeployment
from prefect.schedules import Cron

from neki_workflow.flows.collaborations.collect.photosignature import photosignature_collaborations


def build() -> RunnerDeployment:
    return photosignature_collaborations.to_deployment(
        name="photosignature-collaborations",
        schedule=Cron("0 4 * * *", timezone="Asia/Seoul"),
    )
