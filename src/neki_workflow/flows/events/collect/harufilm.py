"""하루필름 공지의 원문과 이미지를 수집한다. 이미지 OCR은 enrich 책임이다."""

import re
from urllib.parse import urljoin, urlsplit

from bs4 import BeautifulSoup
from prefect import flow

from neki_workflow.flows.events.common.post import CollectedPost
from neki_workflow.flows.events.common.web import checked_url, collect_posts
from neki_workflow.flows.stores.common.platform import Platform

# 2026-11 사이트 개편으로 /301/ 게시판이 없어졌다. 게시물 ID 체계가 달라 source_key도 새로 둔다.
LIST_URL = "https://harufilm.com/notices"
HOSTS = ("harufilm.com", "www.harufilm.com")
SOURCE_KEY = "harufilm-notices"


def parse_posts(html: str, observed_at: str) -> list[CollectedPost]:
    """목록 링크의 /notices/<id>를 ID로 쓴다. 목록에 고정 공지 표시가 없다."""
    soup = BeautifulSoup(html, "html.parser")
    posts: dict[str, CollectedPost] = {}
    for link in soup.select("main li > a[href]"):
        url = urljoin(LIST_URL, link["href"])
        match = re.fullmatch(r"/notices/(\d+)/?", urlsplit(url).path)
        if match is None:
            continue
        # 공지 링크만 호스트를 검사한다. 목록 영역의 다른 링크가 목록 전체를 실패시키지 않는다.
        url = checked_url(url, HOSTS)
        external_id = match.group(1)
        title = link.select_one("p")
        published = link.select_one("time")
        posts[external_id] = CollectedPost(
            brand_code=Platform.HARU_FILM, source_key=SOURCE_KEY, external_id=external_id,
            source_url=f"{LIST_URL}/{external_id}", observed_at=observed_at,
            raw_content={"listing": html, "detail": None},
            title=title.get_text(strip=True) or None if title else None,
            published_at_raw=published.get("datetime") or published.get_text(strip=True) or None
            if published else None,
        )
    return list(posts.values())


@flow(name="harufilm-events", log_prints=True)
def harufilm_events(
    max_posts: int | None = None, persist: bool = True, delay_seconds: float = 1.0,
) -> dict[str, int | dict[str, str]]:
    """공지 전체를 수집 대상으로 삼는다. 기간 미표기나 이미지 0장도 제외하지 않는다."""
    return collect_posts(
        source_key=SOURCE_KEY, list_url=LIST_URL, source_hosts=HOSTS, image_hosts=HOSTS,
        parser=parse_posts, detail_selector=".notice-content", max_posts=max_posts,
        persist=persist, delay_seconds=delay_seconds,
    )
