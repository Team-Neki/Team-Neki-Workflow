"""하루필름 공식 Instagram의 게시물과 이미지를 수집한다. 규칙은 common/instagram.py에 있다.

2026-12 하루필름이 소식을 Instagram으로 옮겨 공지 게시판(/notices) 수집을 그만뒀다.
"""

from prefect import flow

from neki_workflow.flows.collaborations.common.instagram import collect_account
from neki_workflow.flows.stores.common.platform import Platform

ACCOUNT = "haru.film_"
SOURCE_KEY = "harufilm-instagram"


@flow(name="harufilm-collaborations", log_prints=True)
def harufilm_collaborations(
    max_posts: int | None = None, persist: bool = True, delay_seconds: float = 2.0,
) -> dict[str, int | dict[str, str]]:
    return collect_account(
        account=ACCOUNT, brand_code=Platform.HARU_FILM, source_key=SOURCE_KEY,
        max_posts=max_posts, persist=persist, delay_seconds=delay_seconds,
    )
