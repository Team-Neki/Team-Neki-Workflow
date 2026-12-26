"""웹 수집의 HTTP·이미지 검증과 부분 실패 처리. 출처별 파서는 collect에 둔다."""

import hashlib
import time
import warnings
from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from io import BytesIO
from itertools import count
from urllib.parse import urljoin, urlsplit

import httpx
from botocore.exceptions import ClientError
from bs4 import BeautifulSoup
from PIL import Image
from prefect import get_run_logger, task

from neki_workflow.flows.collaborations.common.post import CollectedImage, CollectedPost
from neki_workflow.flows.collaborations.common.storage import (
    bucket, complete_post, merge_index, post_prefix, put_listing, put_object, put_post, read_completed, read_index,
    read_listing, utc_string,
)

MAX_BYTES = 10 * 1024 * 1024
MAX_PIXELS = 40_000_000
INCOMPLETE_DAYS = 7
IMAGE_EXTENSIONS = {"image/jpeg": "jpg", "image/png": "png", "image/webp": "webp", "image/gif": "gif"}
IMAGE_TYPES = {"JPEG": "image/jpeg", "PNG": "image/png", "WEBP": "image/webp", "GIF": "image/gif"}


class SourceUnavailable(RuntimeError):
    """차단·로그인 요구는 해당 출처의 후속 요청까지 중단한다."""


# fetch(url, *, hosts, delay_seconds) -> HTML. 웹 게시판은 fetch_page, Instagram은 브라우저로 받는다.
Fetch = Callable[..., str]


def retry_request(task, task_run, state) -> bool:
    try:
        state.result()
    except (SourceUnavailable, ValueError):
        return False
    except httpx.HTTPStatusError as error:
        return error.response.status_code >= 500
    except Exception:
        return True
    return False


def permanent(error: Exception) -> bool:
    """재시도해도 결과가 같은 실패. 5xx·네트워크 오류는 다음 실행에서 다시 시도한다."""
    if isinstance(error, httpx.HTTPStatusError):
        return error.response.status_code < 500
    return isinstance(error, ValueError)


def allowed_host(hostname: str | None, hosts: tuple[str, ...]) -> bool:
    """`.`으로 시작하는 항목은 그 도메인의 하위 호스트를 허용한다(CDN 노드 이름이 바뀌는 출처)."""
    return hostname in hosts or any(h.startswith(".") and (hostname or "").endswith(h) for h in hosts)


def checked_url(url: str, hosts: tuple[str, ...]) -> str:
    parsed = urlsplit(url)
    if (parsed.scheme != "https" or not allowed_host(parsed.hostname, hosts)
            or parsed.username or parsed.password or parsed.port not in (None, 443)):
        raise ValueError("허용되지 않은 수집 URL입니다.")
    return url


def request(url: str, *, hosts: tuple[str, ...], delay_seconds: float) -> bytes:
    """본문 크기를 제한하고 리디렉션의 목적지도 요청 전에 검사한다."""
    with httpx.Client(timeout=30, follow_redirects=False) as client:
        for _ in range(6):
            checked_url(url, hosts)
            time.sleep(delay_seconds)
            with client.stream("GET", url) as response:
                if response.status_code in (401, 403, 429):
                    raise SourceUnavailable(f"출처 접근 중단: HTTP {response.status_code}")
                if response.is_redirect:
                    location = response.headers.get("location")
                    if not location:
                        raise ValueError("리디렉션 주소가 없습니다.")
                    url = urljoin(url, location)
                    continue
                response.raise_for_status()
                data = bytearray()
                for chunk in response.iter_bytes():
                    data.extend(chunk)
                    if len(data) > MAX_BYTES:
                        raise ValueError("수집 파일이 10 MiB 상한을 넘었습니다.")
                return bytes(data)
    raise ValueError("리디렉션 횟수가 상한을 넘었습니다.")


@task(retries=3, retry_delay_seconds=[2, 5, 10], retry_condition_fn=retry_request)
def fetch_page(url: str, *, hosts: tuple[str, ...], delay_seconds: float) -> str:
    html = request(url, hosts=hosts, delay_seconds=delay_seconds).decode("utf-8")
    soup = BeautifulSoup(html, "html.parser")
    title = soup.title.get_text().lower() if soup.title else ""
    if soup.select_one('input[type="password"], #challenge-form') or "just a moment" in title:
        raise SourceUnavailable("로그인 또는 challenge 페이지가 반환됐습니다.")
    return html


def validate_image(data: bytes) -> str:
    """확장자·HTTP 헤더를 믿지 않고 실제 이미지 구조와 디코딩을 확인한다."""
    with warnings.catch_warnings():
        warnings.simplefilter("error", Image.DecompressionBombWarning)
        with Image.open(BytesIO(data)) as image:
            content_type = IMAGE_TYPES.get(image.format)
            if not content_type or image.width * image.height > MAX_PIXELS:
                raise ValueError("지원하지 않는 이미지 형식 또는 크기입니다.")
            image.verify()
        with Image.open(BytesIO(data)) as image:
            image.load()
    return content_type


def https_image_url(url: str, hosts: tuple[str, ...]) -> str:
    """본문에 http로 적힌 허용 호스트 이미지는 https로 받는다(포토시그니처 2024~2025 게시물). 원문 주소는 바꾸지 않는다."""
    parsed = urlsplit(url)
    if parsed.scheme == "http" and allowed_host(parsed.hostname, hosts):
        return parsed._replace(scheme="https").geturl()
    return url


@task(retries=3, retry_delay_seconds=[2, 5, 10], retry_condition_fn=retry_request)
def collect_image(
    image: CollectedImage, *, prefix: str, hosts: tuple[str, ...], persist: bool, delay_seconds: float
) -> CollectedImage:
    data = request(https_image_url(image.source_url, hosts), hosts=hosts, delay_seconds=delay_seconds)
    try:
        content_type = validate_image(data)
    except (OSError, SyntaxError, Image.DecompressionBombError, Image.DecompressionBombWarning) as error:
        raise ValueError("유효한 이미지 파일이 아닙니다.") from error
    digest = hashlib.sha256(data).hexdigest()
    extension = IMAGE_EXTENSIONS[content_type]
    key = f"{prefix}/images/{digest}.{extension}"
    if persist:
        put_object(data, key=key, content_type=content_type)
    return CollectedImage(
        image.image_order, image.source_url, key if persist else None,
        digest, content_type, len(data),
    )


def read_detail(post: CollectedPost, html: str, *, selector: str) -> None:
    soup = BeautifulSoup(html, "html.parser")
    content = soup.select_one(selector)
    if content is None:
        # detail은 상세를 확인한 원문 표시라 비워 두고, 파서를 고친 뒤 다시 파싱할 응답만 따로 남긴다.
        post.raw_content["detail_unparsed"] = html
        raise ValueError("상세 본문을 찾지 못했습니다. 페이지 구조를 확인하세요.")
    # 선택자가 깨져도 다시 파싱할 수 있게 응답 HTML 전체를 가공 없이 남긴다.
    post.raw_content["detail"] = html
    post.body = content.get_text("\n", strip=True) or None
    post.image_list_complete = True
    for order, node in enumerate(content.select("img")):
        src = node.get("data-original") or node.get("data-src") or node.get("src")
        if not src or src.startswith("data:"):
            post.image_list_complete = False
            continue
        post.images.append(CollectedImage(order, urljoin(post.source_url, src)))


def collect_post(
    post: CollectedPost, *, source_hosts: tuple[str, ...], image_hosts: tuple[str, ...],
    fetch: Fetch, read: Callable[[CollectedPost, str], None], persist: bool, delay_seconds: float,
) -> tuple[str, str | None, str | None]:
    """상세와 이미지를 받는다. (결과, 사유, 완료 시각)을 돌려주며 결과는 collected·incomplete·failed다."""
    logger = get_run_logger()
    try:
        html = fetch(post.source_url, hosts=source_hosts, delay_seconds=delay_seconds)
        post.observed_at = datetime.now(timezone.utc).isoformat()
        read(post, html)
    except SourceUnavailable:
        raise
    except (httpx.HTTPError, ValueError) as error:
        logger.warning("%s 상세 수집 실패: %s", post.external_id, error)
        if persist and "detail_unparsed" in post.raw_content:
            put_post(post)
        return "incomplete", f"상세 수집 실패: {error}", None
    if persist:
        put_post(post)
    missing = [] if post.image_list_complete else ["읽을 수 없는 이미지 주소"]
    retryable = False
    try:
        for position, image in enumerate(post.images):
            try:
                post.images[position] = collect_image(
                    image, prefix=post_prefix(post), hosts=image_hosts, persist=persist, delay_seconds=delay_seconds
                )
            except (httpx.HTTPError, ValueError) as error:
                logger.warning("%s 이미지 %d 미확보: %s", post.external_id, image.image_order, error)
                missing.append(f"이미지 {image.image_order}: {error}")
                retryable = retryable or not permanent(error)
    finally:
        # 중간 차단에도 이미 확보한 파일 참조는 잃지 않는다. S3 오류는 전파한다.
        if persist:
            logger.info("원문 저장: %s", put_post(post))
    if persist:
        completed_at = complete_post(post)
        if completed_at is not None:
            return "collected", None, completed_at
    elif post.image_list_complete is True and all(image.sha256 for image in post.images):
        return "collected", None, None
    if retryable:
        return "incomplete", "; ".join(missing), None
    # 재시도해도 같은 원인만 남았다. 매 실행 다시 받지 않도록 실패로 남긴다.
    return "failed", "영구 실패: " + "; ".join(missing), None


def collect_posts(
    *, source_key: str, list_url: str, source_hosts: tuple[str, ...],
    image_hosts: tuple[str, ...], parser: Callable[[str, str], list[CollectedPost]],
    read: Callable[[CollectedPost, str], None], max_posts: int | None, persist: bool, delay_seconds: float,
    fetch: Fetch | None = None, paged: bool = True,
) -> dict[str, int | dict[str, str]]:
    """새 게시물과 인덱스의 미완료 게시물을 수집한다.

    목록은 최신순으로 읽다가 인덱스에 있는 ID(상태 무관)를 만나면 멈춘다. 미완료는 목록을 거치지 않고
    listing.json의 상세 URL로 다시 받고, 처음 미완료로 기록한 뒤 INCOMPLETE_DAYS가 지나면 실패로 바꾼다.
    paged=False인 출처는 목록이 한 페이지뿐이라 멈추지 않고 인덱스에 없는 ID를 모두 처리한다.
    고정 게시물이 앞에 와도 그 뒤의 새 게시물을 놓치지 않기 위해서다.
    """
    fetch = fetch or fetch_page
    if max_posts is not None and max_posts <= 0:
        raise ValueError("max_posts는 양수여야 합니다.")
    if delay_seconds < 0:
        raise ValueError("delay_seconds는 0 이상이어야 합니다.")
    if persist:
        bucket()
    index, _ = read_index(source_key) if persist else ({}, None)
    logger = get_run_logger()
    records: dict[str, CollectedPost] = {}
    for page in count(1):
        url = str(httpx.URL(list_url).copy_merge_params({"page": page})) if paged else list_url
        html = fetch(url, hosts=source_hosts, delay_seconds=delay_seconds)
        found = parser(html, datetime.now(timezone.utc).isoformat())
        if not found:
            if page == 1:
                raise ValueError("목록 게시물이 없습니다. 빈 목록 또는 파서 변경 확인이 필요합니다.")
            break
        known = next((i for i, post in enumerate(found) if post.external_id in index), None) if paged else None
        new = [post for post in found[:known] if post.external_id not in records and post.external_id not in index]
        for post in new:
            records[post.external_id] = post
        # 최신순이라 아는 ID 뒤는 이미 처리한 게시물이다. 같은 목록이 반복되는 출처도 여기서 끝난다.
        if not paged or known is not None or not new or (max_posts is not None and len(records) >= max_posts):
            break
    posts = list(records.values())[:max_posts]
    summary = dict(discovered=len(posts), retried=0, collected=0, recovered=0, incomplete=0, failed=0)
    reasons: dict[str, str] = {}
    additions: dict[str, tuple[str, str]] = {}
    now = datetime.now(timezone.utc)
    targets: list[tuple[CollectedPost, str]] = []
    for post in posts:
        if post.source_key != source_key:
            raise ValueError("목록 게시물의 출처가 요청과 다릅니다.")
        saved_at = read_completed(post) if persist else None
        if saved_at is not None:
            additions[post.external_id] = ("complete", saved_at)
            summary["recovered"] += 1
            continue
        # 상세 요청이 실패해도 목록 원문은 남고, 미완료 재수집이 여기서 시작한다.
        if persist:
            put_listing(post)
        targets.append((post, utc_string(now)))
    discovered = len(targets)
    for external_id, (status, recorded_at) in sorted(index.items()):
        if status != "incomplete":
            continue
        if now - datetime.fromisoformat(recorded_at) >= timedelta(days=INCOMPLETE_DAYS):
            additions[external_id] = ("failed", utc_string(now))
            summary["failed"] += 1
            reasons[external_id] = f"영구 실패: {INCOMPLETE_DAYS}일 넘게 미완료"
            continue
        try:
            targets.append((read_listing(source_key, external_id), recorded_at))
        except ClientError as error:
            if error.response["Error"]["Code"] != "NoSuchKey":
                raise
            additions[external_id] = ("failed", utc_string(now))
            summary["failed"] += 1
            reasons[external_id] = "영구 실패: 목록 원문(listing.json)이 없음"
            continue
        summary["retried"] += 1
    detailed = 0
    for position, (post, incomplete_since) in enumerate(targets):
        result, reason, completed_at = collect_post(
            post, source_hosts=source_hosts, image_hosts=image_hosts, fetch=fetch, read=read,
            persist=persist, delay_seconds=delay_seconds,
        )
        # 파서 깨짐은 이번 목록에서 새로 찾은 게시물로만 판정한다. 재수집 대상은 삭제(404)여도 7일 동안 미완료로 남는다.
        detailed += position < discovered and post.raw_content.get("detail") is not None
        summary[result] += 1
        if reason:
            reasons[post.external_id] = reason
        if result == "collected":
            if completed_at is not None:
                additions[post.external_id] = ("complete", completed_at)
        elif result == "incomplete":
            additions[post.external_id] = ("incomplete", incomplete_since)
        else:
            additions[post.external_id] = ("failed", utc_string(datetime.now(timezone.utc)))
    # 상세가 전부 실패해도 미완료 기록(기한 기준 시각)과 failed·recovered는 먼저 남긴다.
    # max_posts 실행은 인덱스에 남기지 않는다. 앞쪽 N건만 들어가면 다음 실행이 그 ID에서 멈춰 뒤 게시물을 영영 보지 못한다.
    if persist and additions and max_posts is None:
        merge_index(source_key, additions)
    if discovered and not detailed:
        raise RuntimeError("상세 수집이 전부 실패했습니다. 저장한 목록 원문을 확인하세요.")
    logger.info("수집 결과: %s, 사유: %s", summary, reasons)
    return {**summary, "reasons": reasons}
