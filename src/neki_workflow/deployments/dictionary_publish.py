"""검색 사전 발행 deployment.

어드민 발행 버튼이 이 deployment 에 flow run 을 만든다(이름 dictionary-publish/
dictionary-publish 로 찾는다. 바꾸면 Team-Neki-Server 의 PrefectPublicationRunner
도 바꿔야 한다). 스케줄은 2시간마다(짝수 시 정각 KST)로, 인자 없이 돌아 활성 버전을 S3 와
맞춘다. 실제로 맞출지(켜짐, 주기)는 어드민의 발행 설정을 서버 잡이 본다.

동시 실행은 concurrency_limit=1 로 줄 세운다. 발행 버튼과 스케줄 실행이 겹치면
나중 것이 기다린다. 서버 잡도 발행 설정 행 락으로 줄 서므로 이것은 Job 파드를
쓸데없이 겹쳐 띄우지 않기 위한 것이다.

스케줄은 여기서만 바꾼다. UI 에서 붙인 스케줄은 worker 롤링 때 deploy.py 가
deployment 를 다시 등록하면서 지워진다.
"""

from prefect.deployments.runner import RunnerDeployment
from prefect.schedules import Cron

from neki_workflow.flows.dictionary_publish import dictionary_publish


def build() -> RunnerDeployment:
    return dictionary_publish.to_deployment(
        name="dictionary-publish",
        concurrency_limit=1,
        schedule=Cron("0 */2 * * *", timezone="Asia/Seoul"),
    )
