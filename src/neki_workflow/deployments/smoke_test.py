"""smoke-test 플로 스케줄 정의."""

from prefect.deployments.runner import RunnerDeployment

from neki_workflow.flows.smoke_test import smoke_test


def build() -> RunnerDeployment:
    # 배포 확인용이라 스케줄 없이 수동 실행만 받는다.
    return smoke_test.to_deployment(name="smoke-test")
