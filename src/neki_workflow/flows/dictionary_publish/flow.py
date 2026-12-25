"""서버의 검색 사전 발행 잡을 k8s Job 으로 띄운다.

두 경로로 돈다.

- 어드민 발행 버튼 : admin-api 가 이 deployment 에 version, actor_id 를 넣어 flow
  run 을 만든다. 그 버전을 S3 에 올리고 활성 버전으로 바꾼다(활성보다 낮으면 롤백)
- 스케줄 : 2시간마다 인자 없이 돈다. 어드민에서 켠 경우에만 활성 버전이 S3 에
  같은 내용으로 있는지 보고 없거나 다르면 다시 올린다

결과(성공·실패)는 서버가 발행 이력(TB_PUBLICATION_HISTORY)에 남기고, 업로드가
실패하면 잡이 실패해 이 flow 도 실패하고 Discord 로 알린다. 없는 버전이나 잡 기동
실패는 발행 이력에도 남지 않아 이 알림이 유일한 신호다. NEKI_BATCH_IMAGE 가 없으면 경고만 남기고
끝난다.
"""

from typing import Any

from prefect import flow, get_run_logger

from neki_workflow.flows.common.discord import notify_failure
from neki_workflow.flows.dictionary_publish.job import run_dictionary_publish
from neki_workflow.flows.stores.common.storage import run_at


@flow(
    name="dictionary-publish",
    log_prints=True,
    on_failure=[notify_failure],
    on_crashed=[notify_failure],
)
def dictionary_publish(version: int | None = None, actor_id: int | None = None) -> dict[str, Any]:
    """발행 Job 을 띄우고 완료를 기다린다. Job 이 실패하면 flow 도 실패한다.

    version 을 주면 그 버전을 발행하고, 비우면 스케줄 실행이다. actor_id 는 발행을
    요청한 관리자 id 로 이력에 남는다. UI 에서 직접 실행하면 비워 둔다.
    """
    logger = get_run_logger()

    launched = run_dictionary_publish(version, actor_id, run_at=run_at())
    if launched:
        logger.info("사전 발행 잡 완료 (version=%s)", version if version is not None else "스케줄")

    return {"version": version, "launched": launched}
