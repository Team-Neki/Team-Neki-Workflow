"""Instagram 목록·상세 해석과 차단 판정. 실제 Instagram이나 브라우저를 부르지 않는다."""

import json
from contextlib import contextmanager
from types import SimpleNamespace

import httpx
import pytest

from neki_workflow.flows.collaborations.common import instagram, web

OBSERVED = "2026-12-15T00:00:00+00:00"
ACCOUNT = "photogray_official"


def node(code, media_type=1, user=ACCOUNT, text="첫 줄\n둘째 줄", hours=0, **extra):
    """hours는 업로드 시각. pk 상위 비트에 ms로 들어간다."""
    pk = str(int(hours * 3_600_000) << 23)
    return {"code": code, "pk": pk, "media_type": media_type, "user": {"username": user}, "caption": {"text": text}, **extra}


def html(*nodes):
    """실제 응답처럼 게시물 노드가 깊이 중첩된 application/json 스크립트들."""
    scripts = [{"require": [[{"__bbox": {"result": {"data": {"edges": [{"node": n}]}}}}]]} for n in nodes]
    return "<html>" + "".join(f'<script type="application/json">{json.dumps(s)}</script>' for s in scripts) + \
        '<script type="application/json">{broken</script></html>'


def image(url):
    return {"image_versions2": {"candidates": [{"url": url}, {"url": url + "&small"}]}}


def parse(page):
    return instagram.parse_profile(page, OBSERVED, account=ACCOUNT, brand_code="PHOTOGRAY", source_key="photogray-instagram")


def test_profile_keeps_own_photos_in_order():
    page = html(node("PINNEDold", 8), node("NEWimage"), node("REELvideo", 2),
                node("OTHERcoauthor", user="popcon"), node("NEWimage"))
    posts = parse(page)
    assert [p.external_id for p in posts] == ["PINNEDold", "NEWimage"]
    post = posts[1]
    assert post.title == "첫 줄" and post.source_type == "instagram"
    assert post.source_url == "https://www.instagram.com/photogray_official/p/NEWimage/"
    assert post.raw_content == {"listing": page, "detail": None}
    assert parse(html(node("x", text=None)))[0].title is None
    assert parse("<html>login</html>") == []


def codes(*nodes):
    return [p.external_id for p in parse(html(*nodes))]


def test_leading_posts_older_than_later_posts_are_pinned():
    day = 24
    # 하루필름처럼 고정이 3개를 넘어도 앞쪽에서 시간순을 벗어난 게시물은 모두 고정이다.
    assert codes(node("PIN1", hours=10 * day), node("PIN2", hours=19 * day), node("NEW", hours=80 * day),
                 node("OLDER", hours=75 * day)) == ["NEW", "OLDER"]
    # 예약 게시물로 업로드 순서가 3일 안에서 뒤집힌 일반 게시물은 남긴다.
    assert codes(node("A", hours=50 * day), node("B", hours=52 * day), node("C", hours=49 * day)) == ["A", "B", "C"]
    # 게시물마다 판정한다. 최근 고정 게시물이 앞에 있어도 그 뒤의 오래된 고정 게시물을 거른다.
    assert codes(node("RECENTPIN", hours=79 * day), node("OLDPIN", hours=10 * day), node("NEW", hours=80 * day),
                 node("OLDER", hours=75 * day)) == ["RECENTPIN", "NEW", "OLDER"]
    # 다른 계정 게시물은 기준이 되지 않고, 뒤에 등록 계정 게시물이 없으면 고정으로 보지 않는다.
    assert codes(node("ONLY", hours=1), node("COLLAB", user="popcon", hours=90 * day)) == ["ONLY"]


def detail(**extra):
    other = node("MOREpost", taken_at=1, **image("https://scontent.cdninstagram.com/other.jpg"))
    return html(other, node("CAROUSEL", 8, taken_at=1794297602, **extra))


def test_carousel_keeps_order_skips_video_and_uses_first_candidate():
    post = parse(html(node("CAROUSEL", 8)))[0]
    items = [image("https://a.cdninstagram.com/0.jpg?stp=dst-jpg"), {"media_type": 2, **image("https://v.jpg")},
             image("https://a.cdninstagram.com/2.jpg")]
    page = detail(carousel_media=items)
    instagram.read_post(post, page)
    assert [(i.image_order, i.source_url) for i in post.images] == [
        (0, "https://a.cdninstagram.com/0.jpg?stp=dst-jpg"), (2, "https://a.cdninstagram.com/2.jpg")]
    assert post.image_list_complete is True
    assert (post.published_at_raw, post.body) == ("1794297602", "첫 줄\n둘째 줄")
    assert post.raw_content["detail"] == page


def test_single_photo_and_missing_candidates():
    post = parse(html(node("CAROUSEL")))[0]
    instagram.read_post(post, detail(**image("https://a.fbcdn.net/one.jpg")))
    assert [i.source_url for i in post.images] == ["https://a.fbcdn.net/one.jpg"]
    post = parse(html(node("CAROUSEL")))[0]
    instagram.read_post(post, detail(carousel_media=[{"media_type": 1}]))
    assert post.images == [] and post.image_list_complete is False


def test_detail_without_post_data_is_a_detail_failure():
    post = parse(html(node("CAROUSEL")))[0]
    with pytest.raises(ValueError, match="게시물 데이터"):
        instagram.read_post(post, html(node("CAROUSEL")))  # taken_at 없는 목록용 노드
    assert post.raw_content["detail"] is None


@pytest.mark.parametrize("host", ["scontent-icn2-1.cdninstagram.com", "x.fbcdn.net"])
def test_cdn_subdomains_are_allowed(host):
    assert web.checked_url(f"https://{host}/a.jpg", instagram.IMAGE_HOSTS)


@pytest.mark.parametrize("host", ["cdninstagram.com.evil", "evilcdninstagram.com", "instagram.com"])
def test_other_hosts_are_rejected(host):
    with pytest.raises(ValueError):
        web.checked_url(f"https://{host}/a.jpg", instagram.IMAGE_HOSTS)


def fake_browser(monkeypatch, status, final_url):
    routes = []
    page = SimpleNamespace(url=final_url, route=lambda pattern, handler: routes.append(handler),
                           goto=lambda url, **kw: SimpleNamespace(status=status, text=lambda: "<html>raw</html>"))
    browser = SimpleNamespace(new_page=lambda **kw: page, close=lambda: None)

    @contextmanager
    def playwright():
        yield SimpleNamespace(chromium=SimpleNamespace(launch=lambda: browser))
    monkeypatch.setattr(instagram, "sync_playwright", playwright)
    monkeypatch.setattr(instagram.time, "sleep", lambda seconds: None)
    return page, routes


def fetch():
    return instagram.fetch_document.fn(
        "https://www.instagram.com/photogray_official/", hosts=instagram.HOSTS, delay_seconds=0)


@pytest.mark.parametrize("status,final", [
    (429, "https://www.instagram.com/photogray_official/"),
    (403, "https://www.instagram.com/photogray_official/"),
    (200, "https://www.instagram.com/accounts/login/?next=%2Fphotogray_official%2F"),
    (200, "https://www.instagram.com/challenge/action/"),
])
def test_block_or_login_stops_the_source(monkeypatch, status, final):
    fake_browser(monkeypatch, status, final)
    with pytest.raises(web.SourceUnavailable):
        fetch()


def test_fetch_returns_raw_document_and_blocks_subrequests(monkeypatch):
    _, routes = fake_browser(monkeypatch, 200, "https://www.instagram.com/photogray_official/")
    assert fetch() == "<html>raw</html>"
    calls = []
    for kind in ("document", "script", "xhr", "image"):
        route = SimpleNamespace(request=SimpleNamespace(resource_type=kind),
                                continue_=lambda k=kind: calls.append(("continue", k)),
                                abort=lambda k=kind: calls.append(("abort", k)))
        routes[0](route)
    assert calls == [("continue", "document"), ("abort", "script"), ("abort", "xhr"), ("abort", "image")]


@pytest.mark.parametrize("status,retried", [(404, False), (500, True)])
def test_http_errors_follow_web_retry_rules(monkeypatch, status, retried):
    fake_browser(monkeypatch, status, "https://www.instagram.com/photogray_official/")
    with pytest.raises(httpx.HTTPStatusError) as error:
        fetch()
    state = SimpleNamespace(result=lambda: (_ for _ in ()).throw(error.value))
    assert web.retry_request(None, None, state) is retried


def test_browser_errors_become_transport_errors(monkeypatch):
    page, _ = fake_browser(monkeypatch, 200, "https://www.instagram.com/photogray_official/")
    def fail(url, **kw):
        raise instagram.PlaywrightError("net::ERR_TIMED_OUT")
    page.goto = fail
    with pytest.raises(httpx.TransportError):
        fetch()


def test_waits_random_interval_up_to_one_minute(monkeypatch):
    fake_browser(monkeypatch, 200, "https://www.instagram.com/photogray_official/")
    waits = []
    monkeypatch.setattr(instagram.time, "sleep", waits.append)
    for _ in range(50):
        instagram.fetch_document.fn(
            "https://www.instagram.com/photogray_official/", hosts=instagram.HOSTS, delay_seconds=2)
    assert all(2 <= w <= 60 for w in waits) and max(waits) - min(waits) > 10
