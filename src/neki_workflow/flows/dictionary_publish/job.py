"""서버의 검색 사전 발행 잡(dictionaryPublishJob)을 띄우는 task.

발행 규칙(S3 키, 활성 버전, 롤백, 이력)은 Team-Neki-Server apps/batch 와 domain 의
PublicationService 에 있다(BACKEND-336). 여기서는 인자만 정한다. Job 을 띄우고
기다리는 일은 flows/common/batch_job.py 가 한다.
"""

from prefect import task

from neki_workflow.flows.common.batch_job import run_batch_job

JOB_NAME = "dictionaryPublishJob"


def args(version: int | None, actor_id: int | None) -> list[str]:
    """batch 잡 인자. version 이 없으면 스케줄 실행(활성 버전을 S3 와 맞춤)이다.

    없는 값은 넘기지 않는다. 서버 잡은 직전 실행의 파라미터를 물려받지 않으므로
    빠진 키는 그대로 없는 것이다.
    """
    result = [f"--spring.batch.job.name={JOB_NAME}"]
    if version is not None:
        result.append(f"version={version}")
    if actor_id is not None:
        result.append(f"actorId={actor_id}")
    return result


@task
def run_dictionary_publish(version: int | None, actor_id: int | None, *, run_at: str) -> bool:
    """발행 Job 을 띄우고 끝나기를 기다린다. 띄웠으면 True, 이미지가 없어 건너뛰면 False."""
    return run_batch_job("dictionary-publish", args(version, actor_id), run_at=run_at)
