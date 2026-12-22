"""Instagram 공개 프로필·게시물 수집. 로그인·인증·차단을 우회하지 않는다.

일반 HTTP 요청에는 게시물 데이터가 없는 빈 화면이 와서 headless Chromium으로 받는다.
목록과 게시물 데이터는 응답 HTML의 내장 JSON에 이미 있으므로 문서 요청만 보내고
하위 요청은 막는다. 페이지당 Instagram 요청이 1건이 된다.
"""

import json
import random
import time
from collections.abc import Iterator
from functools import partial
from urllib.parse import urlsplit

import httpx
from bs4 import BeautifulSoup
from playwright.sync_api import Error as PlaywrightError
from playwright.sync_api import sync_playwright
from prefect import task

from neki_workflow.flows.collaborations.common.post import CollectedImage, CollectedPost
from neki_workflow.flows.collaborations.common.web import (
    SourceUnavailable, checked_url, collect_posts, retry_request,
)

HOSTS = ("www.instagram.com",)
IMAGE_HOSTS = (".cdninstagram.com", ".fbcdn.net")
BLOCKED_PATHS = ("/accounts/login", "/challenge", "/checkpoint")
VIDEO = 2
MAX_DELAY_SECONDS = 60
PIN_MARGIN_MS = 3 * 24 * 60 * 60 * 1000


@task(retries=3, retry_delay_seconds=[2, 5, 10], retry_condition_fn=retry_request)
def fetch_document(url: str, *, hosts: tuple[str, ...], delay_seconds: float) -> str:
    """응답 HTML 원본을 돌려준다. 렌더링 후 DOM이 아니라 서버가 보낸 문서 그대로다."""
    checked_url(url, hosts)
    # 일정한 주기로 보이지 않도록 매 요청 전 delay_seconds~1분 사이에서 무작위로 쉰다.
    time.sleep(random.uniform(delay_seconds, max(delay_seconds, MAX_DELAY_SECONDS)))
    try:
        with sync_playwright() as playwright:
            browser = playwright.chromium.launch()
            try:
                page = browser.new_page(locale="en-US")
                page.route("**/*", lambda r: r.continue_() if r.request.resource_type == "document" else r.abort())
                response = page.goto(url, wait_until="domcontentloaded", timeout=30_000)
                final = urlsplit(page.url)
                if response is None:
                    raise httpx.TransportError("응답이 없습니다.")
                if response.status in (401, 403, 429) or final.path.startswith(BLOCKED_PATHS):
                    raise SourceUnavailable(f"출처 접근 중단: HTTP {response.status} {final.path}")
                checked_url(page.url, hosts)
                if response.status >= 400:
                    raise httpx.HTTPStatusError(
                        f"HTTP {response.status}", request=httpx.Request("GET", url),
                        response=httpx.Response(response.status),
                    )
                return response.text()
            finally:
                browser.close()
    except PlaywrightError as error:
        # 시간 초과·네트워크 오류는 웹 게시판의 연결 오류와 같게 다룬다(재시도 후 미완료).
        raise httpx.TransportError(str(error)) from error


def media(html: str) -> Iterator[dict]:
    """내장 JSON에서 게시물 노드(code·media_type을 가진 객체)를 문서 순서대로 찾는다."""
    def walk(value):
        if isinstance(value, dict):
            if isinstance(value.get("code"), str) and "media_type" in value:
                yield value
                return
            for child in value.values():
                yield from walk(child)
        elif isinstance(value, list):
            for child in value:
                yield from walk(child)

    for script in BeautifulSoup(html, "html.parser").select("script[type='application/json']"):
        try:
            data = json.loads(script.string or "")
        except json.JSONDecodeError:
            continue
        yield from walk(data)


def author(node: dict) -> str | None:
    return (node.get("user") or {}).get("username")


def caption(node: dict) -> str | None:
    return (node.get("caption") or {}).get("text") or None


def uploaded_ms(node: dict) -> int:
    """media ID(pk) 상위 비트는 업로드 시각(ms)이다. 비교에만 쓰므로 기준 시점은 더하지 않는다."""
    return int(node["pk"]) >> 23


def pinned(nodes: list[dict], account: str) -> set[str]:
    """고정 게시물은 표시 없이 목록 앞에 모인다. 뒤의 등록 계정 게시물보다 3일 넘게 오래된 게시물을 고정으로 본다.

    게시물마다 따로 판정하므로 최근 고정 게시물이 앞에 있어도 그 뒤의 오래된 고정 게시물을 거른다.
    3일 여유는 예약 게시물의 업로드·게시 시각 차이 때문이다. 그보다 최근인 고정 게시물은 걸러지지 않고,
    3일 넘게 미리 예약한 게시물은 고정으로 잘못 볼 수 있어 건너뛴 ID를 로그에 남긴다.
    """
    return {
        node["code"] for i, node in enumerate(nodes)
        if any(author(n) == account and uploaded_ms(n) - PIN_MARGIN_MS > uploaded_ms(node) for n in nodes[i + 1:])
    }


def profile_nodes(html: str) -> list[dict]:
    """목록 HTML의 게시물 노드. 같은 shortcode가 여러 번 나오면 처음 것만 쓴다. enrich도 저장된 목록으로 고정 판정을 다시 한다."""
    first: dict[str, dict] = {}
    for node in media(html):
        first.setdefault(node["code"], node)
    return list(first.values())


def parse_profile(
    html: str, observed_at: str, *, account: str, brand_code: str, source_key: str
) -> list[CollectedPost]:
    """프로필 첫 화면의 게시물. 고정 게시물, 다른 계정이 올린 공동 게시물과 동영상은 제외한다."""
    nodes = profile_nodes(html)
    skipped = pinned(nodes, account)
    if skipped:
        print(f"고정 게시물로 보고 건너뜀: {sorted(skipped)}")
    posts: dict[str, CollectedPost] = {}
    for node in nodes:
        code = node["code"]
        if author(node) != account or node["media_type"] == VIDEO or code in skipped:
            continue
        text = caption(node)
        posts[code] = CollectedPost(
            brand_code=brand_code, source_key=source_key, external_id=code,
            source_url=f"https://www.instagram.com/{account}/p/{code}/", observed_at=observed_at,
            raw_content={"listing": html, "detail": None}, source_type="instagram",
            title=next((line.strip() for line in (text or "").splitlines() if line.strip()), None),
        )
    return list(posts.values())


def read_post(post: CollectedPost, html: str) -> None:
    """같은 shortcode의 게시물 JSON에서 캡션·게시 시각·이미지를 읽는다. 동영상 항목은 건너뛴다."""
    node = next((n for n in media(html) if n["code"] == post.external_id and "taken_at" in n), None)
    if node is None:
        raise ValueError("게시물 데이터를 찾지 못했습니다. 페이지 구조를 확인하세요.")
    post.raw_content["detail"] = html
    post.body = caption(node)
    post.published_at_raw = str(node["taken_at"])
    post.image_list_complete = True
    for order, item in enumerate(node.get("carousel_media") or [node]):
        if item.get("media_type") == VIDEO:
            continue
        candidates = (item.get("image_versions2") or {}).get("candidates") or []
        if not candidates:
            post.image_list_complete = False
            continue
        # 첫 후보가 원본 크기다. 서명된 URL이라 쿼리를 바꾸면 거부된다.
        post.images.append(CollectedImage(order, candidates[0]["url"]))


def collect_account(
    *, account: str, brand_code: str, source_key: str,
    max_posts: int | None, persist: bool, delay_seconds: float,
) -> dict[str, int | dict[str, str]]:
    return collect_posts(
        source_key=source_key, list_url=f"https://www.instagram.com/{account}/", source_hosts=HOSTS,
        image_hosts=IMAGE_HOSTS, fetch=fetch_document, read=read_post, paged=False,
        parser=partial(parse_profile, account=account, brand_code=brand_code, source_key=source_key),
        max_posts=max_posts, persist=persist, delay_seconds=delay_seconds,
    )
