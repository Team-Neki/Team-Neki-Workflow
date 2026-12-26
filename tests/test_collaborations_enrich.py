"""브랜드 소식 반영의 입력 선택, 고정 게시물 제외, 값 변환, WebP 변환. S3와 DB는 부르지 않는다."""

import json
from dataclasses import asdict
from datetime import date, datetime
from io import BytesIO
from unittest.mock import Mock

import psycopg
import pytest
from PIL import Image

from neki_workflow.flows.collaborations.common.post import CollectedImage, CollectedPost
from neki_workflow.flows.collaborations.enrich import flow as enrich

ACCOUNT = "photogray_official"
SOURCE = "photogray-instagram"
LISTED = "2026-12-16T17:30:00+00:00"
DETAILED = "2026-12-16T17:34:46.278644+00:00"


def node(code, days, user=ACCOUNT):
    """pk 상위 비트가 업로드 시각(ms)인 실제 목록 노드 모양."""
    return {"code": code, "pk": str(int(days * 86_400_000) << 23), "media_type": 1, "user": {"username": user}}


def listing_html(*nodes):
    scripts = [{"require": [[{"__bbox": {"result": {"data": {"edges": [{"node": n}]}}}}]]} for n in nodes]
    return "<html>" + "".join(f'<script type="application/json">{json.dumps(s)}</script>' for s in scripts) + "</html>"


PROFILE = listing_html(node("PINNED", 10), node("NEW", 80), node("OLDER", 75))


def post(code="NEW", *, images=1, observed=DETAILED, source_type="instagram", **extra):
    return CollectedPost(
        brand_code="PHOTOGRAY", source_key=SOURCE, external_id=code,
        source_url=f"https://www.instagram.com/{ACCOUNT}/p/{code}/", observed_at=observed,
        raw_content={"listing": PROFILE, "detail": "<html/>"}, source_type=source_type,
        image_list_complete=True, published_at_raw="1764144000",
        images=[CollectedImage(i, f"https://cdn/{i}", f"collaborations/raw/k/{i}.png", f"{i:064x}") for i in range(images)],
        **extra,
    )


def png(mode="RGBA", size=(3, 2), color=(10, 20, 30, 0)):
    output = BytesIO()
    Image.new(mode, size, color).save(output, "PNG")
    return output.getvalue()


def test_observed_at_becomes_naive_kst_wall_clock():
    assert enrich.to_kst("2026-12-16T15:30:00+00:00") == datetime(2026, 12, 17, 0, 30)
    assert enrich.to_kst("2026-12-16T17:34:46.278644Z") == datetime(2026, 12, 17, 2, 34, 46, 278644)


def test_published_on_by_source_type():
    # 2026-12-16T15:30Z 는 KST 로 다음 날이다.
    assert enrich.published_on(_with(post(), published_at_raw="1797435000")) == date(2026, 12, 17)
    web = _with(post(source_type="website"), published_at_raw="2023-12-07")
    assert enrich.published_on(web) == date(2023, 12, 7)
    assert enrich.published_on(_with(web, published_at_raw="2023.12.07")) is None
    assert enrich.published_on(_with(web, published_at_raw=None)) is None
    assert enrich.published_on(_with(post(), published_at_raw=" ")) is None


def _with(value, **changes):
    return CollectedPost(**{**asdict(value), "images": value.images, **changes})


def test_excerpt_is_stripped_body_or_null():
    assert enrich.excerpt(_with(post(), body="  캡션\n둘째 줄 \n")) == "캡션\n둘째 줄"
    assert enrich.excerpt(_with(post(), body=" \n")) is None
    assert enrich.excerpt(_with(post(), body=None)) is None


def test_excerpt_drops_leading_braille_blank_lines():
    assert enrich.excerpt(_with(post(), body=" \u2800\n\n\u2800 \r\n[콜라보]\r\n\u2800\n기간")) == "[콜라보]\r\n\u2800\n기간"
    assert enrich.excerpt(_with(post(), body="\u2800")) is None
    assert enrich.excerpt(_with(post(), body="\u2800 첫 줄")) == "\u2800 첫 줄"


def test_pinned_is_judged_again_from_stored_listing():
    assert enrich.is_pinned(post("PINNED"))
    assert not enrich.is_pinned(post("NEW")) and not enrich.is_pinned(post("OLDER"))
    # 웹 게시판에는 고정 판정이 없다.
    assert not enrich.is_pinned(_with(post("PINNED"), source_type="website"))


def test_media_key_depends_only_on_original_hash_and_setting():
    assert enrich.media_key("ab" * 32) == f"collaboration/{'ab' * 32}-q80.webp"
    assert enrich.media_key("ab" * 32) == enrich.media_key("ab" * 32) != enrich.media_key("cd" * 32)


def decoded(data):
    image = Image.open(BytesIO(data))
    assert image.format == "WEBP"
    return image


def test_webp_keeps_alpha_and_size():
    data, width, height = enrich.to_webp(png())
    image = decoded(data)
    assert (width, height) == image.size == (3, 2)
    assert image.mode == "RGBA" and image.getpixel((0, 0))[3] == 0


def test_webp_converts_palette_cmyk_and_applies_exif_rotation():
    palette = BytesIO()
    Image.new("P", (4, 4), 1).save(palette, "GIF", transparency=1)
    assert decoded(enrich.to_webp(palette.getvalue())[0]).mode == "RGBA"
    cmyk = BytesIO()
    Image.new("CMYK", (4, 2)).save(cmyk, "JPEG")
    assert decoded(enrich.to_webp(cmyk.getvalue())[0]).mode == "RGB"
    rotated = BytesIO()
    exif = Image.Exif()
    exif[0x0112] = 6  # 90도 회전해서 보여야 하는 사진
    Image.new("RGB", (4, 2)).save(rotated, "JPEG", exif=exif)
    assert enrich.to_webp(rotated.getvalue())[1:] == (2, 4)


def test_webp_shrinks_only_when_a_side_exceeds_the_format_limit():
    # 수집은 총 픽셀만 보므로 긴 상세 이미지가 complete로 들어온다
    data, width, height = enrich.to_webp(png("RGB", (100, 20_000), (1, 2, 3)))
    assert (width, height) == decoded(data).size == (82, 16_383)
    assert enrich.to_webp(png("RGB", (10, 16_383), (1, 2, 3)))[1:] == (10, 16_383)


def test_animated_gif_keeps_every_frame():
    frames = [Image.new("RGB", (5, 3), (i * 100, 0, 0)) for i in range(3)]
    gif = BytesIO()
    frames[0].save(gif, "GIF", save_all=True, append_images=frames[1:], duration=100, loop=0)
    data, width, height = enrich.to_webp(gif.getvalue())
    image = decoded(data)
    assert image.is_animated and image.n_frames == 3 and (width, height) == (5, 3)


@pytest.fixture
def raw(monkeypatch):
    """listing.json, post.json, 이미지 원본을 메모리에서 돌려준다."""
    store: dict[str, object] = {}
    reads: list[str] = []

    def read_listing(source_key, external_id):
        reads.append("listing")
        return store["listing"]

    def read_raw(key):
        reads.append(key.rsplit("/", 1)[-1])
        if key.endswith("post.json"):
            return json.dumps(asdict(store["post"])).encode()
        return png()

    monkeypatch.setattr(enrich.read_listing, "fn", read_listing)
    monkeypatch.setattr(enrich, "read_raw", read_raw)
    monkeypatch.setattr(enrich, "put_object", Mock())
    monkeypatch.setattr(enrich.table, "reflect", Mock(return_value=True))
    store["reads"] = reads
    return store


def run(code="NEW", persist=True):
    return enrich.reflect_post.fn(
        SOURCE, code, brand_code="PHOTOGRAY", brand_id=7, source_type="INSTAGRAM", persist=persist, target="media"
    )


def test_reflect_post_writes_kst_row_and_ordered_images(raw):
    raw["listing"] = _with(post(images=0), observed_at=LISTED)
    raw["post"] = _with(post(images=2), body=" \u2800\n[PHOTOGRAY X JYP]\n11/28(금) ~ 12/31(수) ")
    assert run() == "reflected"
    row, images, _ = enrich.table.reflect.call_args.args
    assert row == dict(
        brand_id=7, source_type="INSTAGRAM", external_id="NEW", source_url=f"https://www.instagram.com/{ACCOUNT}/p/NEW/",
        title="[PHOTOGRAY X JYP]", excerpt="[PHOTOGRAY X JYP]\n11/28(금) ~ 12/31(수)",
        published_on=date(2025, 11, 26), start_on=date(2025, 11, 28), end_on=date(2025, 12, 31),
        first_observed_at=datetime(2026, 12, 17, 2, 30), source_observed_at=datetime(2026, 12, 17, 2, 34, 46, 278644),
    )
    assert images == [(enrich.media_key(f"{i:064x}"), 3, 2) for i in range(2)]
    assert [call.kwargs["key"] for call in enrich.put_object.call_args_list] == [key for key, *_ in images]
    assert all(call.kwargs["target"] == "media" for call in enrich.put_object.call_args_list)


def test_reflect_post_skips_pinned_before_reading_post(raw):
    raw["listing"] = post("PINNED")
    assert run("PINNED") == "pinned"
    assert raw["reads"] == ["listing"]


def test_reflect_post_never_publishes_partial_or_empty_posts(raw):
    raw["listing"] = post()
    raw["post"] = post(images=0)
    assert run() == "no_images"
    missing = post(images=2)
    missing.images[1].s3_key = None
    raw["post"] = missing
    with pytest.raises(ValueError):
        run()
    raw["post"] = _with(post(), brand_code="PHOTOISM")
    with pytest.raises(ValueError):
        run()
    enrich.table.reflect.assert_not_called()


def test_already_converted_image_is_not_read_or_converted_again(raw):
    raw["listing"] = post()
    raw["post"] = post(images=2)
    done = enrich.media_key(f"{0:064x}")
    assert enrich.reflect_post.fn(
        SOURCE, "NEW", brand_code="PHOTOGRAY", brand_id=7, source_type="INSTAGRAM", persist=True, target="media",
        converted={done: (1080, 1350)},
    ) == "reflected"
    # 0번은 원본을 읽지 않고 저장된 크기를 쓴다. 1번만 원본을 읽어 변환하고 올린다.
    assert [r for r in raw["reads"] if r.endswith(".png")] == ["1.png"]
    assert [call.kwargs["key"] for call in enrich.put_object.call_args_list] == [enrich.media_key(f"{1:064x}")]
    _, images, _ = enrich.table.reflect.call_args.args
    assert images == [(done, 1080, 1350), (enrich.media_key(f"{1:064x}"), 3, 2)]


def test_converted_images_needs_both_bucket_object_and_db_size(monkeypatch):
    kept, deleted, unsized = (enrich.media_key(f"{i:064x}") for i in range(3))
    pages = [{"Contents": [{"Key": kept}, {"Key": unsized}]}]
    client = Mock()
    client.get_paginator.return_value.paginate.return_value = pages
    monkeypatch.setattr(enrich.boto3, "Session", lambda: Mock(client=lambda name: client))
    monkeypatch.setattr(enrich.table, "image_sizes", lambda: {kept: (3, 2), deleted: (4, 4)})
    # 버킷에서 지워진 키와 DB에 크기가 없는 키는 다시 변환 대상이다.
    assert enrich.converted_images("media") == {kept: (3, 2)}
    client.get_paginator.return_value.paginate.assert_called_once_with(Bucket="media", Prefix="collaboration/")
    assert enrich.converted_images(None) == {}


def test_dry_run_converts_without_writing(raw):
    raw["listing"] = post()
    raw["post"] = post(images=2)
    assert run(persist=False) == "reflected"
    enrich.put_object.assert_not_called()
    enrich.table.reflect.assert_not_called()


def test_older_observation_is_reported_not_written(raw):
    raw["listing"] = post()
    raw["post"] = post()
    enrich.table.reflect.return_value = False
    assert run() == "older"


@pytest.fixture
def source(monkeypatch):
    index = {"NEW": ("complete", "t"), "DONE": ("complete", "t"), "OLD": ("complete", "t"),
             "BROKEN": ("complete", "t"), "WAIT": ("incomplete", "t"), "GONE": ("failed", "t")}
    monkeypatch.setattr(enrich.read_index, "fn", lambda source_key: (index, None))
    monkeypatch.setattr(enrich.read_listing, "fn", lambda source_key, external_id: post(external_id))
    monkeypatch.setattr(enrich, "get_run_logger", Mock)

    def reflect(source_key, external_id, **kwargs):
        if external_id == "BROKEN":
            raise OSError("변환 실패")
        return "reflected"

    calls = Mock(side_effect=reflect)
    monkeypatch.setattr(enrich, "reflect_post", calls)
    return calls


def test_every_complete_post_is_processed_every_run(source):
    # 이미 반영된 게시물도 다시 가공한다. 바뀐 규칙이 기존 행에 적용되는 경로다.
    summary = enrich.enrich_source(SOURCE, brands={"PHOTOGRAY": 7}, persist=True, target="media")
    assert sorted(call.args[1] for call in source.call_args_list) == ["BROKEN", "DONE", "NEW", "OLD"]
    assert summary["complete"] == 4 and summary["not_complete"] == 2
    assert summary["reflected"] == 3 and summary["failed"] == 1
    assert list(summary["failures"]) == ["BROKEN"]


def test_row_lock_fails_only_that_post_but_connection_loss_stops_the_run(source):
    source.side_effect = lambda source_key, external_id, **kwargs: (_ for _ in ()).throw(
        psycopg.errors.LockNotAvailable("lock timeout")) if external_id == "NEW" else "reflected"
    summary = enrich.enrich_source(SOURCE, brands={"PHOTOGRAY": 7}, persist=True, target="media")
    assert summary["reflected"] == 3 and list(summary["failures"]) == ["NEW"]
    source.side_effect = psycopg.OperationalError("connection lost")
    with pytest.raises(psycopg.OperationalError):
        enrich.enrich_source(SOURCE, brands={"PHOTOGRAY": 7}, persist=True, target="media")


def test_missing_brand_mapping_stops_the_source(source):
    with pytest.raises(ValueError, match="PHOTOGRAY"):
        enrich.enrich_source(SOURCE, brands={}, persist=True, target="media")
    source.assert_not_called()
