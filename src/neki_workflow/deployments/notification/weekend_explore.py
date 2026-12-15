"""주말 탐색 알림(weekendExploreJob) deployment. 금·토·일 18:00 KST.

원본 Team-Neki-Notification 스케줄러의 cron(0 0 18 * * FRI,SAT,SUN)을 KST 로 옮긴 것이다.
등록할 때 멈춘 상태로 둔다. 서버 batch 이미지가 이 잡을 갖고 Notification 앱의
스케줄러를 멈추는 시점에 UI 에서 켠다. 그 뒤로는 deploy.py 가 켠 상태를 보존한다.
동시 실행은 concurrency_limit=1 로 막는다.
"""

from prefect.deployments.runner import RunnerDeployment
from prefect.schedules import Cron

from neki_workflow.flows.notification import notification


def build() -> RunnerDeployment:
    return notification.to_deployment(
        name="weekend-explore",
        parameters={"job_name": "weekendExploreJob"},
        concurrency_limit=1,
        paused=True,
        schedule=Cron("0 18 * * FRI,SAT,SUN", timezone="Asia/Seoul"),
    )
