"""서버의 검색 색인 잡(searchIndexJob)을 띄우는 task.

색인(BACKEND-65)은 Python 이 아니라 Team-Neki-Server apps/batch 의 Spring Batch
잡이다. 정규화 규칙이 색인과 검색 질의에서 같은 Kotlin 함수여야 하기 때문이다.
Job 을 띄우고 기다리는 일은 flows/common/batch_job.py 가 한다.

enrich flow 안에서 부르지 않는다. 묶으면 enrich 재시도가 색인을 되풀이하고 색인
실패가 enrich 를 실패로 만든다. collect 와 enrich 처럼 별도 deployment 로 두고
시각으로 순서를 맞춘다. 색인은 그 시점의 tb_photo_booth_enriched 현재 세대를
읽는다. 같은 businessDate 로 다시 돌려도 결과가 같다(멱등).
"""

from datetime import date

from prefect import task

from neki_workflow.flows.common.batch_job import run_batch_job

JOB_NAME = "searchIndexJob"


def args(cycle: date) -> list[str]:
    """batch 잡 인자. businessDate 는 어느 수집 사이클의 카드인지다."""
    return [f"--spring.batch.job.name={JOB_NAME}", f"businessDate={cycle:%Y-%m-%d}"]


@task
def run_search_index(cycle: date, *, run_at: str) -> bool:
    """색인 Job 을 띄우고 끝나기를 기다린다. 띄웠으면 True, 이미지가 없어 건너뛰면 False."""
    return run_batch_job("search-index", args(cycle), run_at=run_at)
