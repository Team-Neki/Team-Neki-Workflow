"""smoke-test flow는 실행 이미지와 Prefect 버전을 돌려준다."""

import logging

import prefect

from neki_workflow.flows.smoke_test import flow


def test_reports_image_and_prefect_version(monkeypatch):
    monkeypatch.setenv("WORKFLOW_IMAGE", "ghcr.io/team-neki/team-neki-workflow:test")
    monkeypatch.setattr(flow, "get_run_logger", lambda: logging.getLogger(__name__))
    monkeypatch.setattr(flow, "report_runtime", flow.report_runtime.fn)

    assert flow.smoke_test.fn() == {
        "image": "ghcr.io/team-neki/team-neki-workflow:test",
        "prefect_version": prefect.__version__,
    }
