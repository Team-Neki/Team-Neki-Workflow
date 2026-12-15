"""서버의 알림 발송 잡(weeklyReminderJob, weekendExploreJob, holidayExploreJob)을
k8s Job 으로 띄운다.

세 잡은 이 flow 하나를 job_name 파라미터만 달리한 deployment 셋으로 돈다. 스케줄은
deployment 에 있다. 이 flow 는 Job 을 만들고 끝나기를 기다리는 것뿐이다.
"""

from datetime import date
from typing import Any

from prefect import flow, get_run_logger

from neki_workflow.flows.notification.job import run_notification
from neki_workflow.flows.stores.common.manifest import target_date as cycle_date
from neki_workflow.flows.stores.common.storage import run_at


@flow(name="notification", log_prints=True)
def notification(job_name: str, target_date: date | None = None) -> dict[str, Any]:
    """알림 Job 을 띄우고 완료를 기다린다. Job 이 실패하면 flow 도 실패한다.

    target_date 는 batch 에 넘기는 businessDate 다. 비우면 이 run 의 예약
    시각(KST)이다. 같은 값으로 다시 돌려도 이미 보낸 사용자에게는 다시 보내지 않는다.
    """
    logger = get_run_logger()

    cycle = target_date or cycle_date()
    launched = run_notification(job_name, cycle, run_at=run_at())
    if launched:
        logger.info("알림 완료 (%s, businessDate=%s)", job_name, cycle)

    return {"job": job_name, "cycle": f"{cycle:%Y-%m-%d}", "launched": launched}
