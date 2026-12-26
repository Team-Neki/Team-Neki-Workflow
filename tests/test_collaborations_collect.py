"""원문 보존·부분 이미지 실패·중복 저장 계약. 외부 사이트나 DB에 쓰지 않는다."""

import re
from copy import deepcopy
from functools import partial
from io import BytesIO
from urllib.parse import urljoin, urlsplit
from unittest.mock import ANY, Mock

import httpx
import pytest
from bs4 import BeautifulSoup
from botocore.exceptions import ClientError
from PIL import Image

from neki_workflow.flows.collaborations.collect.photosignature import parse_posts as parse_signature
from neki_workflow.flows.collaborations.common import storage, web
from neki_workflow.flows.collaborations.common.post import CollectedImage, CollectedPost

OBSERVED = "2026-10-19T03:00:00+00:00"
SIGNATURE = '''<div id="bo_gall"><ul class="listBox"><li>
<a href="/bbs/board.php?bo_table=frame&amp;wr_id=580"><div class="txtBox">
<h3>10월 프레임</h3><div class="bo_info"><span>10.01~12.31</span></div>
<!--<div class="bo_info"><span>2026-10-01</span></div>--></div></a></li></ul></div>'''
HARUFILM = '''<main><ul><li><a href="/notices/18"><div><p class="truncate font-semibold">하루필름 소식</p>
<p class="text-sm">Hello harufilm</p></div><time datetime="2026-11-05">2026-11-05</time></a></li></ul>
<input value="not-for-storage"><script>ignore()</script></main>'''
LIST_URL = "https://harufilm.com/notices"
HOSTS = ("harufilm.com",)


# 예전 하루필름 공지 게시판(2026-12 Instagram으로 이전) 형태의 예시 파서. 페이지 게시판 공통 동작을 검증한다.
def parse_harufilm(html: str, observed_at: str) -> list[CollectedPost]:
    """목록 링크의 /notices/<id>를 ID로 쓴다. 목록에 고정 공지 표시가 없다."""
    soup = BeautifulSoup(html, "html.parser")
    posts: dict[str, CollectedPost] = {}
    for link in soup.select("main li > a[href]"):
        url = web.checked_url(urljoin(LIST_URL, link["href"]), HOSTS)
        match = re.fullmatch(r"/notices/(\d+)/?", urlsplit(url).path)
        if match is None:
            continue
        external_id = match.group(1)
        title = link.select_one("p")
        published = link.select_one("time")
        posts[external_id] = CollectedPost(
            brand_code="HARUFILM", source_key="harufilm-notices", external_id=external_id,
            source_url=f"{LIST_URL}/{external_id}", observed_at=observed_at,
            raw_content={"listing": html, "detail": None},
            title=title.get_text(strip=True) or None if title else None,
            published_at_raw=published.get("datetime") or published.get_text(strip=True) or None
            if published else None,
        )
    return list(posts.values())


def png() -> bytes:
    output = BytesIO()
    Image.new("RGB", (2, 2), "red").save(output, format="PNG")
    return output.getvalue()


def test_parsers_keep_raw_dates_and_missing_values():
    post = parse_signature(SIGNATURE, OBSERVED)[0]
    assert (post.external_id, post.published_at_raw, post.frame_period_raw) == (
        "580", "2026-10-01", "10.01~12.31"
    )
    assert post.source_url.endswith("bo_table=frame&wr_id=580")
    assert post.raw_content == {"listing": SIGNATURE, "detail": None}
    post = parse_harufilm(HARUFILM + HARUFILM, OBSERVED)[0]
    assert len(parse_harufilm(HARUFILM + HARUFILM, OBSERVED)) == 1
    assert (post.external_id, post.title, post.published_at_raw) == ("18", "하루필름 소식", "2026-11-05")
    assert post.source_url == "https://harufilm.com/notices/18"
    assert post.frame_period_raw is None
    assert parse_harufilm('<main><ul><li><a href="/notices">목록</a></li></ul></main>', OBSERVED) == []
    # 목록 응답은 script·input까지 가공 없이 남긴다.
    assert post.raw_content["listing"] == HARUFILM + HARUFILM
    missing = SIGNATURE.replace("2026-10-01", "unknown")
    assert parse_signature(missing, OBSERVED)[0].published_at_raw is None


def test_detail_keeps_original_order_and_marks_unknown_images():
    post = parse_harufilm(HARUFILM, OBSERVED)[0]
    html = '''<html><script>ignore()</script><div class="notice-content"><img src="/media/a.png">
    <img><img data-original="https://harufilm.com/media/b.png" src="placeholder"></div></html>'''
    web.read_detail(post, html, selector=".notice-content")
    assert [i.image_order for i in post.images] == [0, 2]
    assert post.image_list_complete is False
    assert post.images[0].source_url == "https://harufilm.com/media/a.png"
    assert post.images[1].source_url == "https://harufilm.com/media/b.png"
    assert post.raw_content["detail"] == html


def test_empty_detail_is_not_a_missing_container():
    post = parse_harufilm(HARUFILM, OBSERVED)[0]
    web.read_detail(post, '<div class="notice-content">텍스트만</div>', selector=".notice-content")
    assert post.images == [] and post.image_list_complete is True
    with pytest.raises(ValueError, match="상세 본문"):
        web.read_detail(post, "<html></html>", selector=".notice-content")


@pytest.mark.parametrize("url", ["http://harufilm.com/a", "https://127.0.0.1/a",
                                 "https://harufilm.com.evil/a", "https://user@harufilm.com/a"])
def test_urls_are_restricted(url):
    with pytest.raises(ValueError):
        web.checked_url(url, ("harufilm.com",))


def test_redirect_is_checked_before_request(monkeypatch):
    calls = []
    def handler(request):
        calls.append(str(request.url))
        return httpx.Response(302, headers={"location": "https://127.0.0.1/private"})
    client = httpx.Client
    monkeypatch.setattr(web.httpx, "Client", lambda **kw: client(transport=httpx.MockTransport(handler), **kw))
    with pytest.raises(ValueError):
        web.request("https://harufilm.com/notices", hosts=("harufilm.com",), delay_seconds=0)
    assert len(calls) == 1


@pytest.mark.parametrize("status", [401, 403, 429])
def test_blocked_source_does_not_retry(monkeypatch, status):
    client = httpx.Client
    monkeypatch.setattr(web.httpx, "Client", lambda **kw: client(
        transport=httpx.MockTransport(lambda r: httpx.Response(status)), **kw))
    with pytest.raises(web.SourceUnavailable):
        web.request("https://harufilm.com/notices", hosts=("harufilm.com",), delay_seconds=0)
    state = Mock()
    state.result.side_effect = web.SourceUnavailable("blocked")
    assert web.retry_request(None, None, state) is False


def test_image_validation_and_content_addressed_storage(monkeypatch):
    objects = {}
    def put_object(**kwargs):
        assert kwargs["IfNoneMatch"] == "*"
        key = kwargs["Key"]
        if key in objects:
            raise ClientError({"Error": {"Code": "PreconditionFailed"}}, "PutObject")
        objects[key] = kwargs["Body"]
    monkeypatch.setenv("S3_BUCKET", "test-bucket")
    monkeypatch.setattr(storage.boto3, "Session", lambda: Mock(client=lambda _: Mock(put_object=put_object)))
    data = png()
    monkeypatch.setattr(web, "request", lambda *a, **k: data)
    args = dict(prefix="collaborations/raw/harufilm-notices/18", hosts=("cdn.imweb.me",), persist=True, delay_seconds=0)
    a = web.collect_image.fn(CollectedImage(0, "https://cdn.imweb.me/a.jpg"), **args)
    b = web.collect_image.fn(CollectedImage(2, "https://cdn.imweb.me/b.png"), **args)
    assert a.s3_key == b.s3_key and len(objects) == 1
    assert a.s3_key == f"collaborations/raw/harufilm-notices/18/images/{a.sha256}.png"
    assert a.content_type == "image/png" and a.byte_size == len(data)
    post = parse_harufilm(HARUFILM, OBSERVED)[0]
    post.images = [a, b]
    assert storage.put_post.fn(post) == storage.put_post.fn(post)
    assert len(objects) == 2
    monkeypatch.setattr(web, "request", lambda *a, **k: b"<html>not an image</html>")
    with pytest.raises(ValueError, match="유효"):
        web.collect_image.fn(CollectedImage(0, "https://cdn.imweb.me/bad.png"), **args)
    assert len(objects) == 2


def test_http_image_on_allowed_host_is_requested_over_https(monkeypatch):
    requested = []
    monkeypatch.setattr(web, "request", lambda url, **k: requested.append(url) or png())
    args = dict(prefix="p", hosts=("photosignature.co.kr",), persist=False, delay_seconds=0)
    image = web.collect_image.fn(CollectedImage(0, "http://photosignature.co.kr/data/editor/a.jpg"), **args)
    assert requested == ["https://photosignature.co.kr/data/editor/a.jpg"]
    assert image.source_url == "http://photosignature.co.kr/data/editor/a.jpg"
    # 허용 호스트가 아니면 바꾸지 않고 기존처럼 거부한다.
    assert web.https_image_url("http://evil.example/a.jpg", ("photosignature.co.kr",)) == "http://evil.example/a.jpg"


def test_s3_errors_are_not_treated_as_duplicates(monkeypatch):
    monkeypatch.setenv("S3_BUCKET", "test")
    client = Mock()
    client.put_object.side_effect = ClientError({"Error": {"Code": "AccessDenied"}}, "PutObject")
    monkeypatch.setattr(storage.boto3, "Session", lambda: Mock(client=lambda _: client))
    with pytest.raises(ClientError):
        storage.put_object(b"data", key="key", content_type="image/png")


DETAIL = '<div class="notice-content"><img src="https://harufilm.com/media/a.jpg"><img src="https://harufilm.com/media/b.png"></div>'
RECENT = "2099-01-01T00:00:00Z"


def listing(*ids):
    """최신순 목록. 첫 ID가 가장 최근 게시물이다."""
    return "".join(HARUFILM.replace("/notices/18", f"/notices/{i}") for i in ids)


def run_collect(monkeypatch, image_error=None):
    snapshots = []
    monkeypatch.setenv("S3_BUCKET", "test")
    monkeypatch.setattr(web, "read_completed", lambda post: None)
    monkeypatch.setattr(web, "complete_post", Mock(return_value=None))
    monkeypatch.setattr(web, "read_index", lambda _: ({}, None))
    monkeypatch.setattr(web, "read_listing", Mock(side_effect=AssertionError("unexpected retry")))
    monkeypatch.setattr(web, "merge_index", Mock())
    monkeypatch.setattr(web, "get_run_logger", lambda: Mock())
    monkeypatch.setattr(web, "fetch_page", lambda url, **kw: DETAIL if "/notices/" in url else HARUFILM)
    listings = []
    monkeypatch.setattr(web, "put_listing", lambda post: listings.append(deepcopy(post)))
    def save(post):
        snapshots.append(deepcopy(post))
        return "s3://test/raw.json"
    monkeypatch.setattr(web, "put_post", save)
    def collect_image(image, **kw):
        if image.image_order == 0:
            raise image_error or ValueError("bad file")
        return CollectedImage(1, image.source_url, "collaborations/images/hash.png", "hash", "image/png", 50)
    monkeypatch.setattr(web, "collect_image", collect_image)
    kwargs = dict(source_key="harufilm-notices", list_url="https://harufilm.com/notices", source_hosts=("harufilm.com",),
                  image_hosts=("harufilm.com",), parser=parse_harufilm, read=partial(web.read_detail, selector=".notice-content"),
                  max_posts=None, persist=True, delay_seconds=0)
    return snapshots, listings, kwargs


def test_partial_failure_keeps_raw_and_records_incomplete(monkeypatch):
    snapshots, listings, kwargs = run_collect(monkeypatch, httpx.ConnectError("timeout"))
    merge = Mock()
    monkeypatch.setattr(web, "merge_index", merge)
    summary = web.collect_posts(**kwargs)
    assert (summary["incomplete"], summary["failed"]) == (1, 0)
    assert "timeout" in summary["reasons"]["18"]
    merge.assert_called_once_with("harufilm-notices", {"18": ("incomplete", ANY)})
    assert listings[0].raw_content["detail"] is None
    assert snapshots[0].raw_content["detail"] is not None
    assert snapshots[0].images[1].s3_key is None
    post = snapshots[-1]
    assert [i.image_order for i in post.images] == [0, 1]
    assert post.images[0].s3_key is None
    assert post.images[1].s3_key == "collaborations/images/hash.png"


def test_permanent_image_failure_is_recorded(monkeypatch):
    _, _, kwargs = run_collect(monkeypatch, ValueError("bad file"))
    merge = Mock()
    monkeypatch.setattr(web, "merge_index", merge)
    summary = web.collect_posts(**kwargs)
    assert (summary["incomplete"], summary["failed"]) == (0, 1)
    assert summary["reasons"]["18"].startswith("영구 실패")
    merge.assert_called_once_with("harufilm-notices", {"18": ("failed", ANY)})


def test_image_block_aborts_and_preserves_snapshot(monkeypatch):
    snapshots, _, kwargs = run_collect(monkeypatch, web.SourceUnavailable("blocked"))
    with pytest.raises(web.SourceUnavailable):
        web.collect_posts(**kwargs)
    assert snapshots[-1].raw_content["detail"] is not None
    assert len(snapshots[-1].images) == 2


def test_all_details_failed_is_visible(monkeypatch):
    snapshots, listings, kwargs = run_collect(monkeypatch)
    monkeypatch.setattr(web, "fetch_page", lambda url, **kw: "<html>changed</html>" if "/notices/" in url else HARUFILM)
    merge = Mock()
    monkeypatch.setattr(web, "merge_index", merge)
    with pytest.raises(RuntimeError, match="전부 실패"):
        web.collect_posts(**kwargs)
    # 실패로 끝나도 미완료 기록은 먼저 남겨 7일 기한의 기준 시각을 잃지 않는다.
    merge.assert_called_once_with("harufilm-notices", {"18": ("incomplete", ANY)})
    assert listings[0].raw_content["listing"]
    assert listings[0].image_list_complete is None
    # 선택자가 깨진 상세 응답도 detail을 채우지 않고 따로 남긴다.
    assert snapshots[-1].raw_content["detail"] is None
    assert snapshots[-1].raw_content["detail_unparsed"] == "<html>changed</html>"


def test_repeated_list_page_stops_without_duplicate_posts(monkeypatch):
    _, _, kwargs = run_collect(monkeypatch)
    calls = []
    def fetch(url, **kw):
        calls.append(url)
        return '<div class="notice-content">본문</div>' if "/notices/" in url else HARUFILM
    monkeypatch.setattr(web, "fetch_page", fetch)
    assert web.collect_posts(**kwargs)["discovered"] == 1
    assert len([url for url in calls if "page=" in url]) == 2


def test_listing_stops_at_first_known_id(monkeypatch):
    _, _, kwargs = run_collect(monkeypatch)
    monkeypatch.setattr(web, "read_index", lambda _: ({"18": ("complete", OBSERVED)}, "etag"))
    reads, calls = [], []
    def read(post):
        reads.append(post.external_id)
        return None
    def fetch(url, **kw):
        calls.append(url)
        return '<div class="notice-content">본문</div>' if "/notices/" in url else listing(20, 19, 18, 17)
    monkeypatch.setattr(web, "read_completed", read)
    monkeypatch.setattr(web, "fetch_page", fetch)
    monkeypatch.setattr(web, "complete_post", lambda post: OBSERVED)
    merge = Mock()
    monkeypatch.setattr(web, "merge_index", merge)
    assert web.collect_posts(**kwargs) == dict(
        discovered=2, retried=0, collected=2, recovered=0, incomplete=0, failed=0, reasons={})
    # 아는 ID(18) 뒤의 17은 이미 처리한 게시물이고, 다음 목록 페이지도 요청하지 않는다.
    assert reads == ["20", "19"]
    assert [url for url in calls if "page=" in url] == ["https://harufilm.com/notices?page=1"]
    merge.assert_called_once_with("harufilm-notices", {"20": ("complete", OBSERVED), "19": ("complete", OBSERVED)})


def test_any_indexed_status_stops_listing(monkeypatch):
    _, _, kwargs = run_collect(monkeypatch)
    monkeypatch.setattr(web, "read_index", lambda _: ({"18": ("failed", OBSERVED)}, "etag"))
    fetch = Mock(return_value=HARUFILM)
    monkeypatch.setattr(web, "fetch_page", fetch)
    monkeypatch.setattr(web, "read_completed", Mock(side_effect=AssertionError("indexed post read")))
    monkeypatch.setattr(web, "collect_image", Mock(side_effect=AssertionError("indexed image requested")))
    assert web.collect_posts(**kwargs)["discovered"] == 0
    assert fetch.call_count == 1


def test_single_page_source_skips_known_ids_without_stopping(monkeypatch):
    """Instagram처럼 고정 게시물(18)이 앞에 오는 한 페이지 목록은 그 뒤의 새 게시물도 처리한다."""
    _, _, kwargs = run_collect(monkeypatch)
    monkeypatch.setattr(web, "read_index", lambda _: ({"18": ("complete", OBSERVED), "17": ("failed", OBSERVED)}, "e"))
    reads, calls = [], []
    def read(post):
        reads.append(post.external_id)
        return OBSERVED
    def fetch(url, **kw):
        calls.append(url)
        return listing(18, 20, 17, 19)
    monkeypatch.setattr(web, "read_completed", read)
    summary = web.collect_posts(**kwargs, fetch=fetch, paged=False)
    assert (summary["discovered"], summary["recovered"]) == (2, 2)
    assert reads == ["20", "19"]
    assert calls == ["https://harufilm.com/notices"]


def test_incomplete_post_is_retried_from_listing_without_list_scan(monkeypatch):
    _, _, kwargs = run_collect(monkeypatch)
    saved = parse_harufilm(HARUFILM, OBSERVED)[0]
    monkeypatch.setattr(web, "read_index", lambda _: ({"18": ("incomplete", RECENT)}, "etag"))
    monkeypatch.setattr(web, "read_listing", Mock(return_value=saved))
    calls = []
    def fetch(url, **kw):
        calls.append(url)
        return '<div class="notice-content">본문</div>' if "/notices/" in url else listing(18, 17)
    monkeypatch.setattr(web, "fetch_page", fetch)
    monkeypatch.setattr(web, "complete_post", lambda post: OBSERVED)
    merge = Mock()
    monkeypatch.setattr(web, "merge_index", merge)
    assert web.collect_posts(**kwargs) == dict(
        discovered=0, retried=1, collected=1, recovered=0, incomplete=0, failed=0, reasons={})
    web.read_listing.assert_called_once_with("harufilm-notices", "18")
    assert calls == ["https://harufilm.com/notices?page=1", "https://harufilm.com/notices/18"]
    merge.assert_called_once_with("harufilm-notices", {"18": ("complete", OBSERVED)})


def test_failed_retry_alone_does_not_fail_the_run(monkeypatch):
    # 삭제된(404) 재수집 대상 하나 때문에 7일 동안 매 실행이 실패하지 않는다. 새 게시물이 없는 실행이다.
    _, _, kwargs = run_collect(monkeypatch)
    saved = parse_harufilm(HARUFILM, OBSERVED)[0]
    monkeypatch.setattr(web, "read_index", lambda _: ({"18": ("incomplete", RECENT)}, "etag"))
    monkeypatch.setattr(web, "read_listing", Mock(return_value=saved))
    def fetch(url, **kw):
        if "/notices/" in url:
            raise httpx.HTTPStatusError("404", request=httpx.Request("GET", url), response=httpx.Response(404))
        return listing(18, 17)
    monkeypatch.setattr(web, "fetch_page", fetch)
    merge = Mock()
    monkeypatch.setattr(web, "merge_index", merge)
    summary = web.collect_posts(**kwargs)
    assert (summary["discovered"], summary["retried"], summary["incomplete"]) == (0, 1, 1)
    merge.assert_called_once_with("harufilm-notices", {"18": ("incomplete", RECENT)})


def test_retry_that_stays_incomplete_keeps_first_time(monkeypatch):
    _, _, kwargs = run_collect(monkeypatch, httpx.ConnectError("timeout"))
    monkeypatch.setattr(web, "read_index", lambda _: ({"18": ("incomplete", RECENT)}, "etag"))
    monkeypatch.setattr(web, "read_listing", lambda *a: parse_harufilm(HARUFILM, OBSERVED)[0])
    merge = Mock()
    monkeypatch.setattr(web, "merge_index", merge)
    assert web.collect_posts(**kwargs)["incomplete"] == 1
    merge.assert_called_once_with("harufilm-notices", {"18": ("incomplete", RECENT)})


def test_expired_incomplete_becomes_failed_without_requests(monkeypatch):
    _, _, kwargs = run_collect(monkeypatch)
    monkeypatch.setattr(web, "read_index", lambda _: ({"18": ("incomplete", "2026-01-01T00:00:00Z")}, "etag"))
    fetch = Mock(return_value=HARUFILM)
    monkeypatch.setattr(web, "fetch_page", fetch)
    merge = Mock()
    monkeypatch.setattr(web, "merge_index", merge)
    summary = web.collect_posts(**kwargs)
    assert (summary["retried"], summary["failed"]) == (0, 1)
    assert "7일" in summary["reasons"]["18"]
    assert fetch.call_count == 1
    merge.assert_called_once_with("harufilm-notices", {"18": ("failed", ANY)})


def test_max_posts_run_never_writes_the_index(monkeypatch):
    _, _, kwargs = run_collect(monkeypatch)
    merge = Mock()
    monkeypatch.setattr(web, "merge_index", merge)
    web.collect_posts(**{**kwargs, "max_posts": 1})
    merge.assert_not_called()


def test_missing_listing_snapshot_fails_the_post(monkeypatch):
    _, _, kwargs = run_collect(monkeypatch)
    monkeypatch.setattr(web, "read_index", lambda _: ({"18": ("incomplete", RECENT)}, "etag"))
    monkeypatch.setattr(web, "read_listing", Mock(side_effect=ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")))
    merge = Mock()
    monkeypatch.setattr(web, "merge_index", merge)
    summary = web.collect_posts(**kwargs)
    assert summary["failed"] == 1 and "listing.json" in summary["reasons"]["18"]
    merge.assert_called_once_with("harufilm-notices", {"18": ("failed", ANY)})
    monkeypatch.setattr(web, "read_listing", Mock(side_effect=ClientError({"Error": {"Code": "AccessDenied"}}, "GetObject")))
    with pytest.raises(ClientError):
        web.collect_posts(**kwargs)


def test_missing_index_recovers_without_detail_requests(monkeypatch):
    _, _, kwargs = run_collect(monkeypatch)
    monkeypatch.setattr(web, "read_completed", lambda _: OBSERVED)
    fetch = Mock(side_effect=lambda url, **kw: HARUFILM)
    merge = Mock()
    monkeypatch.setattr(web, "fetch_page", fetch)
    monkeypatch.setattr(web, "merge_index", merge)
    result = web.collect_posts(**kwargs)
    assert result == dict(discovered=1, retried=0, collected=0, recovered=1, incomplete=0, failed=0, reasons={})
    assert all("/notices/" not in call.args[0] for call in fetch.call_args_list)
    merge.assert_called_once_with("harufilm-notices", {"18": ("complete", OBSERVED)})


def test_index_error_stops_before_source_requests(monkeypatch):
    _, _, kwargs = run_collect(monkeypatch)
    monkeypatch.setattr(web, "read_index", Mock(side_effect=ValueError("broken CSV")))
    fetch = Mock()
    monkeypatch.setattr(web, "fetch_page", fetch)
    with pytest.raises(ValueError, match="broken CSV"):
        web.collect_posts(**kwargs)
    fetch.assert_not_called()


@pytest.mark.parametrize("error,expected", [
    (ValueError("bad file"), True),
    (httpx.HTTPStatusError("", request=httpx.Request("GET", "https://a"), response=httpx.Response(404)), True),
    (httpx.HTTPStatusError("", request=httpx.Request("GET", "https://a"), response=httpx.Response(503)), False),
    (httpx.ConnectError("timeout"), False),
])
def test_permanent_failure_classification(error, expected):
    assert web.permanent(error) is expected


def test_preview_never_writes_s3(monkeypatch):
    monkeypatch.setattr(web, "request", lambda *a, **kw: png())
    write = Mock(side_effect=AssertionError("preview must not write"))
    monkeypatch.setattr(web, "put_object", write)
    image = web.collect_image.fn(
        CollectedImage(0, "https://cdn.imweb.me/a.jpg"),
        prefix="collaborations/raw/harufilm-notices/18", hosts=("cdn.imweb.me",), persist=False, delay_seconds=0,
    )
    assert image.sha256 is not None and image.s3_key is None
    write.assert_not_called()


def test_image_size_limit_is_enforced(monkeypatch):
    monkeypatch.setattr(web, "MAX_PIXELS", 1)
    with pytest.raises(ValueError, match="크기"):
        web.validate_image(png())


def test_completion_requires_all_images(monkeypatch):
    post = parse_harufilm(HARUFILM, OBSERVED)[0]
    write = Mock()
    monkeypatch.setattr(storage, "put_object", write)
    storage.complete_post.fn(post)
    post.image_list_complete = True
    post.images = [CollectedImage(0, "https://cdn.imweb.me/a.png")]
    storage.complete_post.fn(post)
    write.assert_not_called()
    monkeypatch.setattr(storage.read_completed, "fn", lambda _: OBSERVED)
    post.images[0].s3_key = "collaborations/raw/harufilm-notices/18/images/hash.png"
    storage.complete_post.fn(post)
    assert write.call_args.kwargs["key"] == "collaborations/raw/harufilm-notices/18/post.json"


