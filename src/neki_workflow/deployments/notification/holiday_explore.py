"""공휴일 탐색 알림(holidayExploreJob) deployment. 매일 09:00 KST, 공휴일이 아니면 서버 잡이 보낼 대상 없이 끝난다.

원본 Team-Neki-Notification 스케줄러의 cron(0 0 9 * * *)을 KST 로 옮긴 것이다.
등록할 때 멈춘 상태로 둔다. 서버 batch 이미지가 이 잡을 갖고 Notification 앱의
스케줄러를 멈추는 시점에 UI 에서 켠다. 그 뒤로는 deploy.py 가 켠 상태를 보존한다.
동시 실행은 concurrency_limit=1 로 막는다.
"""

from prefect.deployments.runner import RunnerDeployment
from prefect.schedules import Cron

from neki_workflow.flows.notification import notification


def build() -> RunnerDeployment:
    return notification.to_deployment(
        name="holiday-explore",
        parameters={"job_name": "holidayExploreJob"},
        concurrency_limit=1,
        paused=True,
        schedule=Cron("0 9 * * *", timezone="Asia/Seoul"),
    )
