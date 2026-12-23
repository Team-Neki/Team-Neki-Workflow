"""배포 직후 새 이미지로 Job 파드가 뜨고 task가 실행되는지 확인하는 smoke test.

S3·DB에 쓰지 않는다.
"""

import os

import prefect
from prefect import flow, get_run_logger, task


@task(retries=2, retry_delay_seconds=1)
def report_runtime() -> dict[str, str | None]:
    runtime = {
        "image": os.environ.get("WORKFLOW_IMAGE"),
        "prefect_version": prefect.__version__,
    }
    get_run_logger().info("image=%(image)s prefect=%(prefect_version)s", runtime)
    return runtime


@flow(name="smoke-test")
def smoke_test() -> dict[str, str | None]:
    return report_runtime()
