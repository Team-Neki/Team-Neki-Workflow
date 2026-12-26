"""브랜드 소식 DB 반영 deployment. 수집 주기가 정해질 때까지 수동 실행만 등록한다."""

from prefect.deployments.runner import RunnerDeployment

from neki_workflow.flows.collaborations.enrich import collaborations_enrich


def build() -> RunnerDeployment:
    return collaborations_enrich.to_deployment(name="collaborations-enrich", concurrency_limit=1)
