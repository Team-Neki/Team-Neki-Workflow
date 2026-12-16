"""돈룩업 공식 Instagram의 게시물과 이미지를 수집한다. 규칙은 common/instagram.py에 있다."""

from prefect import flow

from neki_workflow.flows.collaborations.common.instagram import collect_account
from neki_workflow.flows.stores.common.platform import Platform

ACCOUNT = "dontlookup.official"
SOURCE_KEY = "dontlookup-instagram"


@flow(name="dontlxxkup-collaborations", log_prints=True)
def dontlxxkup_collaborations(
    max_posts: int | None = None, persist: bool = True, delay_seconds: float = 2.0,
) -> dict[str, int | dict[str, str]]:
    return collect_account(
        account=ACCOUNT, brand_code=Platform.DONT_LXXK_UP, source_key=SOURCE_KEY,
        max_posts=max_posts, persist=persist, delay_seconds=delay_seconds,
    )
