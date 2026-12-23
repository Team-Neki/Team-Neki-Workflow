"""제목·운영 기간 추출 규칙. 사례는 2026-12-23 staging 수집 원문의 실제 표기다."""

from datetime import date

import pytest

from neki_workflow.flows.collaborations.common.post import CollectedPost
from neki_workflow.flows.collaborations.enrich import extract


def post(title=None, body=None, frame_period_raw=None):
    return CollectedPost(
        brand_code="PHOTOISM", source_key="photoism-instagram", external_id="x", source_url="u",
        observed_at="2026-12-23T00:00:00+00:00", raw_content={}, source_type="instagram",
        title=title, body=body, frame_period_raw=frame_period_raw,
    )


@pytest.mark.parametrize(("title", "body", "expected"), [
    # 게시판 제목이 있으면 그대로
    ("[8월] 산리오", None, "[8월] 산리오"),
    # Instagram: 점자 빈칸(U+2800) 줄과 해시태그만 있는 줄은 건너뛴다
    (None, "⠀\nPHOTOISM X 안재현\n\n📅 26.12.15 – 27.01.31", "PHOTOISM X 안재현"),
    ("⠀", "⠀\nPHOTOISM X 안재현", "PHOTOISM X 안재현"),
    (None, "#EVENT\n#이벤트\nHearts2Hearts X DON'T LXXK UP", "Hearts2Hearts X DON'T LXXK UP"),
    (None, "📸✨\n[PHOTOGRAY X JYP]", "[PHOTOGRAY X JYP]"),
    (None, "🎉 견생네컷 스타필드 안성점 OPEN! 🐶📸", "🎉 견생네컷 스타필드 안성점 OPEN! 🐶📸"),
    (None, "⠀\n#해시태그", None),
    (None, None, None),
])
def test_title(title, body, expected):
    assert extract.title(post(title, body)) == expected


def test_title_is_cut_to_column_size():
    assert len(extract.title(post(body="가" * 300))) == extract.TITLE_MAX


@pytest.mark.parametrize(("raw", "published", "expected"), [
    ("2023.01.01~01.31", "2023-12-07", ("2023-01-01", "2023-01-31")),
    ("2023.07.01~0731", "2023-12-07", ("2023-07-01", "2023-07-31")),
    ("2023.0801~09.30", "2023-12-07", ("2023-08-01", "2023-09-30")),
    ("2021.11.15 ~ 2021.1130", "2023-12-06", ("2021-11-15", "2021-11-30")),
    ("2023.09~10.31", "2023-12-07", ("2023-09-01", "2023-10-31")),
    ("2022.01.01 ~ 01..31", "2023-12-06", ("2022-01-01", "2022-01-31")),
    ("2024.05.16-6.16", "2024-05-16", ("2024-05-16", "2024-06-16")),
    ("2024.06~30", "2024-05-31", ("2024-06-01", "2024-06-30")),
    ("2024.09.04-08", "2024-09-09", ("2024-09-04", "2024-09-08")),
    ("2024.11.08-01-08", "2024-11-07", ("2024-11-08", "2025-01-08")),
    ("2024.11.11-2025.01.11", "2024-11-11", ("2024-11-11", "2025-01-11")),
    ("2025.03.28.04.02", "2025-03-31", ("2025-03-28", "2025-04-02")),
    ("2025.06.01.~07.31", "2025-06-05", ("2025-06-01", "2025-07-31")),
    ("25.12.01~26.02.28", "2025-12-01", ("2025-12-01", "2026-02-28")),
    ("2024.11.01~", "2024-10-31", ("2024-11-01", None)),
    ("2026.01~", "2026-01-14", ("2026-01-01", None)),
    # 연도가 없으면 게시일에 가까운 해. 12월 말 게시물의 1월은 다음 해
    ("02.01~03.31", "2026-01-28", ("2026-02-01", "2026-03-31")),
    ("01.01~02.28", "2025-12-29", ("2026-01-01", "2026-02-28")),
    ("07.01~ 08.31", "2026-06-29", ("2026-07-01", "2026-08-31")),
    ("09.01~", "2026-09-01", ("2026-09-01", None)),
    # 없는 날짜는 지어내지 않는다
    ("2023.09.01~09.31", "2023-12-07", (None, None)),
    ("2023.02.01~29", "2024-02-02", (None, None)),
    ("07.01~ 09.31", "2026-07-01", (None, None)),
])
def test_board_period(raw, published, expected):
    found = extract.period(post(frame_period_raw=raw), date.fromisoformat(published))
    assert found == tuple(None if value is None else date.fromisoformat(value) for value in expected)


@pytest.mark.parametrize(("body", "published", "expected"), [
    ("📅 26.12.15 – 27.01.31\n▪ 당첨자 추첨 | 02/12(금)", "2026-12-14", ("2026-12-15", "2027-01-31")),
    ("26.11.11(수) ~ 27.03.16(화)까지 전국 포토그레이 매장에서", "2026-11-10", ("2026-11-11", "2027-03-16")),
    ("12/11(금) ~ 1/11(월)까지 전국 포토그레이 매장에서", "2026-12-10", ("2026-12-11", "2027-01-11")),
    ("12/22(화) ~ 3/21(일) 까지", "2026-12-21", ("2026-12-22", "2027-03-21")),
    ("✔️12/03 - 01/31", "2026-12-02", ("2026-12-03", "2027-01-31")),
    ("2026. 06. 26. ― 07. 31.\n2026. 08. 07. (개별 발표)", "2026-06-24", ("2026-06-26", "2026-07-31")),
    ("2026. 07. 10. (금) – 07. 26. (일) | 17일 간", "2026-07-09", ("2026-07-10", "2026-07-26")),
    ("2026년 11월 6일 금요일 - 12월 31일 목요일", "2026-11-05", ("2026-11-06", "2026-12-31")),
    ("8월 19일 (수) – 8월 23일 (일) | 5일 간", "2026-08-19", ("2026-08-19", "2026-08-23")),
    # 앞줄은 끝이 없는 범위, 뒷줄은 닫힌 범위면 닫힌 범위
    ("11/28(금) ~ 기숙사 배정 프레임\n11/28(금) ~ 12/31(수) 크리스마스 프레임", "2025-11-26",
     ("2025-11-28", "2025-12-31")),
    ("📅26.09.21 ~", "2026-09-21", ("2026-09-21", None)),
    # 시각 범위와 날짜 하나는 기간이 아니다
    ("12/11(금) | 13:00 ~ 18:00\n12/12(토) | 12:00 ~ 17:00", "2026-12-10", (None, None)),
    ("12/24(목) 09:00~16:30", "2026-12-23", (None, None)),
    ("📆 2026.12.21(MON)", "2026-12-19", (None, None)),
    ("Here’s your pose guide 📖", "2026-10-06", (None, None)),
])
def test_caption_period(body, published, expected):
    found = extract.period(post(body=body), date.fromisoformat(published))
    assert found == tuple(None if value is None else date.fromisoformat(value) for value in expected)


def test_period_without_published_date_needs_explicit_year():
    assert extract.period(post(frame_period_raw="02.01~02.28"), None) == (None, None)
    assert extract.period(post(frame_period_raw="2026.02.01~02.28"), None) == (date(2026, 2, 1), date(2026, 2, 28))
