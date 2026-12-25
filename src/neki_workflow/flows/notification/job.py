"""서버의 알림 발송 잡을 k8s Job 으로 띄우고 끝나기를 기다린다.

알림 발송(BACKEND-135)은 Team-Neki-Notification 앱의 스케줄러에서 Team-Neki-Server
apps/batch 의 Spring Batch 잡으로 옮겨졌다. 이 모듈은 search-index 와 같은
one-shot 계약으로 띄우고 기다리는 것만 책임진다. 대상 판정, 중복 방지, FCM 발송은
서버 잡의 것이다.

search-index 와 다른 점은 Firebase 서비스 계정 키 하나다. batch 의 staging·prod
프로파일은 file:/etc/firebase/firebase-service-account.json 을 읽으므로 같은
네임스페이스의 Secret prefect-workflow 에서 FIREBASE_SERVICE_ACCOUNT_JSON 키만
그 경로에 파일로 마운트한다. 키가 없으면 파드가 CreateContainerConfigError 로 뜨지
않아 타임아웃까지 기다린 뒤 flow 가 실패한다. 조용히 발송 없이 끝나지 않는다.

이미지, 네임스페이스, 대기 방식은 search_index.job 의 것을 그대로 쓴다.
"""

import asyncio
import os
import re
from datetime import date
from typing import Any
from uuid import uuid4

from prefect import get_run_logger, task
from prefect_kubernetes.credentials import KubernetesCredentials
from prefect_kubernetes.jobs import KubernetesJob, KubernetesJobRun

from neki_workflow.flows.search_index.job import (
    FINISHED_JOB_TTL,
    IMAGE_ENV,
    RESOURCES,
    SECRET,
    job_namespace,
)

# 서버 apps/batch 의 잡 이름. deployment 가 이 중 하나를 넘긴다.
JOBS = ("weeklyReminderJob", "weekendExploreJob", "holidayExploreJob")

# Secret prefect-workflow 안의 키. 파일 이름과 달리 env 이름 규칙을 지켜야
# flow run 파드의 envFrom 이 건너뛰지 않는다.
FIREBASE_KEY = "FIREBASE_SERVICE_ACCOUNT_JSON"
FIREBASE_DIR = "/etc/firebase"
FIREBASE_FILE = "firebase-service-account.json"

# 대상은 수백 명 단위이고 한 건이 FCM 호출 하나다. 파드가 안 뜨는 경우(키·이미지
# 없음)에 무한정 기다리지 않게 search-index 와 같은 상한을 둔다.
TIMEOUT_SECONDS = 1800


def manifest(
    image: str,
    job_name: str,
    cycle: date,
    *,
    run_at: str,
    namespace: str | None = None,
) -> dict[str, Any]:
    """Job 매니페스트.

    이름은 notify-<실행 시각>-<UUID hex> 로 57자다. 잡 종류까지 넣으면 63자를
    넘으므로 종류는 label 로 남긴다.
    """
    if job_name not in JOBS:
        raise ValueError(f"알 수 없는 알림 잡입니다: {job_name}")
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}_\d{6}", run_at) is None:
        raise ValueError("run_at은 YYYY-MM-DD_HHMMSS 형식이어야 합니다.")
    name = f"notify-{run_at.replace('_', '-')}-{uuid4().hex}"

    return {
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {
            "name": name,
            "namespace": namespace or job_namespace(),
            "labels": {"neki-batch-job": job_name},
        },
        "spec": {
            "backoffLimit": 0,
            "activeDeadlineSeconds": TIMEOUT_SECONDS,
            "ttlSecondsAfterFinished": FINISHED_JOB_TTL,
            "template": {
                "spec": {
                    "restartPolicy": "Never",
                    "containers": [
                        {
                            "name": "neki-batch",
                            "image": image,
                            "args": [
                                f"--spring.batch.job.name={job_name}",
                                f"businessDate={cycle:%Y-%m-%d}",
                            ],
                            "env": [
                                {"name": "TZ", "value": "Asia/Seoul"},
                                {
                                    "name": "SPRING_PROFILES_ACTIVE",
                                    "valueFrom": {
                                        "secretKeyRef": {
                                            "name": SECRET,
                                            "key": "SPRING_PROFILES_ACTIVE",
                                        }
                                    },
                                },
                                {
                                    "name": "JASYPT_PASSWORD",
                                    "valueFrom": {
                                        "secretKeyRef": {
                                            "name": SECRET,
                                            "key": "JASYPT_PASSWORD",
                                        }
                                    },
                                },
                            ],
                            "volumeMounts": [
                                {
                                    "name": "firebase-credentials",
                                    "mountPath": FIREBASE_DIR,
                                    "readOnly": True,
                                }
                            ],
                            "resources": RESOURCES,
                        }
                    ],
                    "volumes": [
                        {
                            "name": "firebase-credentials",
                            "secret": {
                                "secretName": SECRET,
                                "items": [{"key": FIREBASE_KEY, "path": FIREBASE_FILE}],
                            },
                        }
                    ],
                }
            },
        },
    }


async def _wait_for_completion(run: KubernetesJobRun) -> None:
    """Pod 생성 전과 로그 읽기를 포함한 대기 전체를 실제 경과 시간으로 제한한다."""
    async with asyncio.timeout(TIMEOUT_SECONDS):
        await run.await_for_completion(print_func=print)


@task
def run_notification(job_name: str, cycle: date, *, run_at: str) -> bool:
    """알림 Job 을 띄우고 끝나기를 기다린다. 띄웠으면 True, 이미지가 없어 건너뛰면 False.

    Job 실패는 RuntimeError, 대기 시간 초과는 TimeoutError 로 flow 가 실패한다.
    재시도를 붙이지 않는다. 서버 잡이 notification_log 로 이미 보낸 사용자를
    건너뛰므로 flow 를 다시 돌리면 남은 대상에게만 보낸다.
    """
    logger = get_run_logger()

    image = os.environ.get(IMAGE_ENV)
    if not image:
        logger.warning(
            "%s 가 없어 알림 Job 을 띄우지 않습니다. 로컬이거나 GitOps 의 neki-images "
            "ConfigMap 이 아직 없는 것입니다.",
            IMAGE_ENV,
        )
        return False

    namespace = job_namespace()
    job = KubernetesJob(
        v1_job=manifest(image, job_name, cycle, run_at=run_at, namespace=namespace),
        credentials=KubernetesCredentials(),
        namespace=namespace,
        timeout_seconds=TIMEOUT_SECONDS,
        delete_after_completion=False,
    )
    name = job.v1_job["metadata"]["name"]
    logger.info("알림 Job 시작: %s (%s, %s, businessDate=%s)", name, job_name, image, cycle)

    run = job.trigger()
    asyncio.run(_wait_for_completion(run))

    logger.info("알림 Job 완료: %s", name)
    return True
