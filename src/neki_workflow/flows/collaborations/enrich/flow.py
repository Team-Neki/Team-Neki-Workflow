"""collect가 남긴 완료 원문을 앱 DB tb_collaboration, tb_collaboration_image에 반영한다. BACKEND-329.

정책은 docs/spec/collaborations-enrich.md가 정본이다.
"""

import os
from datetime import date, datetime
from io import BytesIO
from collections.abc import Mapping
from typing import Any
from urllib.parse import urlsplit

import boto3
import psycopg
from PIL import Image, ImageOps
from prefect import flow, get_run_logger, task

from neki_workflow.flows.collaborations.common.instagram import pinned, profile_nodes
from neki_workflow.flows.collaborations.common.post import CollectedPost
from neki_workflow.flows.collaborations.common.storage import (
    bucket, load_post, put_object, read_index, read_listing, retry_storage,
)
from neki_workflow.flows.collaborations.enrich import extract, table
from neki_workflow.flows.stores.common.manifest import KST

WEBP_QUALITY = 80
# WebP 형식의 한 변 상한. 넘으면 저장이 실패한다
WEBP_MAX_SIDE = 16383
MEDIA_BUCKET_ENV = "MEDIA_S3_BUCKET"
# 서버 /file/image/<key> 가 서빙하는 서비스 미디어 버킷 안의 prefix. pose/, logo/ 와 같은 단수형
MEDIA_PREFIX = "collaboration"
RAW_PREFIX = "collaborations/raw/"
SOURCE_TYPES = {"website": "WEB", "instagram": "INSTAGRAM"}
# OperationalError의 하위 클래스지만 연결 장애가 아니라 그 행의 문제라 게시물 실패로 센다
ROW_ERRORS = (psycopg.errors.LockNotAvailable, psycopg.errors.DeadlockDetected, psycopg.errors.QueryCanceled)


def media_bucket() -> str:
    value = os.environ.get(MEDIA_BUCKET_ENV)
    if not value:
        raise RuntimeError(
            f"{MEDIA_BUCKET_ENV} 환경변수가 없습니다. 서버 aws.s3.bucket 과 같은 서비스 미디어 버킷을 "
            "prefect-workflow Secret 에 넣으세요."
        )
    return value


def to_kst(value: str) -> datetime:
    """원문 observed_at(UTC ISO)을 앱 DB 규약인 시간대 없는 KST 벽시계로 바꾼다."""
    return datetime.fromisoformat(value).astimezone(KST).replace(tzinfo=None)


def published_on(post: CollectedPost) -> date | None:
    """Instagram은 taken_at(Unix 초)의 KST 날짜, 웹 게시판은 YYYY-MM-DD 문자열. 그 밖은 NULL."""
    raw = (post.published_at_raw or "").strip()
    if not raw:
        return None
    if post.source_type == "instagram":
        return datetime.fromtimestamp(int(raw), KST).date()
    try:
        return date.fromisoformat(raw)
    except ValueError:
        return None


def excerpt(post: CollectedPost) -> str | None:
    """첫머리의 빈 줄을 지우고 앞뒤 공백을 뗀다. Instagram이 줄을 띄우려고 쓰는 점자 빈칸(U+2800)은 strip()이 공백으로 보지 않는다."""
    lines = (post.body or "").splitlines(keepends=True)
    while lines and not lines[0].replace("\u2800", "").strip():
        lines.pop(0)
    return "".join(lines).strip() or None


def is_pinned(listing: CollectedPost) -> bool:
    """collect와 같은 규칙으로 저장된 목록 HTML에서 고정 게시물을 다시 판정한다. 추가 요청은 없다."""
    if listing.source_type != "instagram":
        return False
    account = urlsplit(listing.source_url).path.split("/")[1]
    return listing.external_id in pinned(profile_nodes(listing.raw_content["listing"] or ""), account)


def media_key(sha256: str) -> str:
    """원본 해시와 변환 설정만으로 정해진다. 같은 키의 변환본은 다시 만들지 않으므로(converted_images),
    회전·투명도·움직이는 이미지 처리처럼 변환 결과가 바뀌는 수정은 이 접미사를 바꿔 새 키로 전부 다시 변환한다."""
    return f"{MEDIA_PREFIX}/{sha256}-q{WEBP_QUALITY}.webp"


def to_webp(data: bytes) -> tuple[bytes, int, int]:
    """WebP 품질 80, 투명도 유지, 해상도 그대로(한 변이 형식 상한을 넘을 때만 비율대로 줄임). 움직이는 GIF는 프레임을 모두 담은 animated WebP."""
    with Image.open(BytesIO(data)) as image:
        animated = getattr(image, "is_animated", False)
        if animated:
            # 프레임별 모드 변환은 Pillow WebP 저장이 한다. convert()는 첫 프레임만 남긴다.
            frame = image
        else:
            # 회전 정보(EXIF)는 WebP에 옮기지 않으므로 픽셀에 적용한다.
            frame = ImageOps.exif_transpose(image)
            if frame.mode not in ("RGB", "RGBA"):
                frame = frame.convert("RGBA" if frame.has_transparency_data else "RGB")
            if max(frame.size) > WEBP_MAX_SIDE:
                frame.thumbnail((WEBP_MAX_SIDE, WEBP_MAX_SIDE))
        output = BytesIO()
        frame.save(output, "WEBP", quality=WEBP_QUALITY, save_all=animated)
        return output.getvalue(), frame.width, frame.height


def converted_images(target: str | None) -> dict[str, tuple[int, int]]:
    """이미 변환한 키와 크기. 미디어 버킷에 객체가 있고 DB에 크기가 남은 키만 고른다.

    버킷에서 지워졌거나 DB에 크기가 없으면 그 이미지만 원본에서 다시 변환한다. persist=False는 비워 전부 변환한다.
    """
    if target is None:
        return {}
    pages = boto3.Session().client("s3").get_paginator("list_objects_v2").paginate(
        Bucket=target, Prefix=f"{MEDIA_PREFIX}/"
    )
    stored = {item["Key"] for page in pages for item in page.get("Contents", [])}
    return {key: size for key, size in table.image_sizes().items() if key in stored}


def read_raw(key: str) -> bytes:
    return boto3.Session().client("s3").get_object(Bucket=bucket(), Key=key)["Body"].read()


def list_sources() -> list[str]:
    response = boto3.Session().client("s3").list_objects_v2(Bucket=bucket(), Prefix=RAW_PREFIX, Delimiter="/")
    return sorted(p["Prefix"][len(RAW_PREFIX):].rstrip("/") for p in response.get("CommonPrefixes", []))


@task(retries=2, retry_delay_seconds=[5, 30], retry_condition_fn=retry_storage)
def reflect_post(
    source_key: str, external_id: str, *, brand_code: str, brand_id: int, source_type: str,
    persist: bool, target: str | None, converted: Mapping[str, tuple[int, int]] | None = None,
) -> str:
    """게시물 하나를 반영하고 결과(reflected, pinned, no_images, older)를 돌려준다."""
    listing = read_listing.fn(source_key, external_id)
    if is_pinned(listing):
        return "pinned"
    post = load_post(read_raw(f"{RAW_PREFIX}{source_key}/{external_id}/post.json"))
    for saved in (listing, post):
        if (saved.source_key, saved.external_id, saved.brand_code, SOURCE_TYPES.get(saved.source_type)) != (
            source_key, external_id, brand_code, source_type
        ):
            raise ValueError("원문의 식별자·브랜드·출처 유형이 출처의 것과 다릅니다.")
    if not post.images:
        return "no_images"
    if post.image_list_complete is not True or any(not image.s3_key or not image.sha256 for image in post.images):
        raise ValueError("완료 원문에 확보하지 못한 이미지가 있습니다.")
    images: list[tuple[str, int, int]] = []
    for image in post.images:
        key = media_key(image.sha256)
        if converted and key in converted:
            width, height = converted[key]
        else:
            data, width, height = to_webp(read_raw(image.s3_key))
            if persist:
                put_object(data, key=key, content_type="image/webp", target=target)
        images.append((key, width, height))
    published = published_on(post)
    start_on, end_on = extract.period(post, published)
    row = dict(
        brand_id=brand_id, source_type=source_type, external_id=external_id, source_url=post.source_url,
        title=extract.title(post), excerpt=excerpt(post), published_on=published, start_on=start_on, end_on=end_on,
        first_observed_at=min(to_kst(listing.observed_at), to_kst(post.observed_at)),
        source_observed_at=to_kst(post.observed_at),
    )
    if not persist:
        return "reflected"
    return "reflected" if table.reflect(row, images, datetime.now(KST).replace(tzinfo=None)) else "older"


def enrich_source(
    source_key: str, *, brands: dict[str, int], persist: bool, target: str | None,
    converted: Mapping[str, tuple[int, int]] | None = None,
) -> dict[str, Any]:
    """출처 하나. 브랜드 매핑이 없으면 그 출처만 멈추고, 게시물 실패는 나머지를 끝까지 처리한다."""
    logger = get_run_logger()
    index, _ = read_index.fn(source_key)
    complete = sorted(external_id for external_id, (status, _) in index.items() if status == "complete")
    summary: dict[str, Any] = dict(
        complete=len(complete), not_complete=len(index) - len(complete),
        reflected=0, pinned=0, no_images=0, older=0, failed=0,
    )
    if not complete:
        return summary
    # 출처 안의 게시물은 브랜드와 유형이 같다. 첫 목록 원문 하나로 정하고 게시물마다 다시 확인한다.
    probe = read_listing.fn(source_key, complete[0])
    if probe.brand_code not in brands:
        raise ValueError(f"tb_brand.code 매핑 누락: {probe.brand_code}")
    brand_id, source_type = brands[probe.brand_code], SOURCE_TYPES[probe.source_type]
    failures: dict[str, str] = {}
    for external_id in complete:
        try:
            result = reflect_post(
                source_key, external_id, brand_code=probe.brand_code, brand_id=brand_id,
                source_type=source_type, persist=persist, target=target, converted=converted,
            )
        except Exception as error:
            if isinstance(error, psycopg.OperationalError) and not isinstance(error, ROW_ERRORS):
                raise
            logger.warning("%s/%s 반영 실패: %r", source_key, external_id, error)
            summary["failed"] += 1
            failures[external_id] = repr(error)
            continue
        summary[result] += 1
        if result == "pinned":
            logger.info("%s/%s 고정 게시물로 보고 건너뜀", source_key, external_id)
    if failures:
        summary["failures"] = failures
    return summary


@flow(name="collaborations-enrich", log_prints=True)
def collaborations_enrich(persist: bool = True) -> dict[str, Any]:
    """S3 원문 저장소의 완료 원문을 WebP로 바꿔 서비스 미디어 버킷에 올리고 앱 DB에 반영한다.

    매 실행 완료 원문 전체를 다시 가공해 반영하므로 규칙을 바꿔 배포하면 다음 실행에서 기존 행에도 적용된다.
    persist=False는 원문을 읽고 이미지 변환까지 하지만 미디어 버킷과 DB에 쓰지 않는다. DB는 읽는다.
    게시물이나 출처가 하나라도 실패하면 나머지를 끝까지 처리한 뒤 실행을 실패로 끝낸다.
    """
    logger = get_run_logger()
    target = media_bucket() if persist else None
    brands, ready = table.read_state()
    if not ready:
        if persist:
            raise RuntimeError("tb_collaboration 에 제목·기간 컬럼이 없습니다. 서버 Flyway V58을 먼저 적용하세요.")
        logger.warning("tb_collaboration 에 제목·기간 컬럼이 없습니다. 서버 V58 전에는 반영할 수 없습니다.")
    converted = converted_images(target) if ready else {}
    logger.info("이미 변환한 이미지 %d장은 원본을 읽지 않고 건너뜀", len(converted))
    results: dict[str, Any] = {}
    failed = False
    for source_key in list_sources():
        try:
            results[source_key] = enrich_source(
                source_key, brands=brands, persist=persist, target=target, converted=converted
            )
        except psycopg.OperationalError:
            raise
        except Exception as error:
            logger.error("%s 출처 반영 중단: %r", source_key, error)
            results[source_key] = {"error": repr(error)}
            failed = True
            continue
        failed = failed or results[source_key]["failed"] > 0
        logger.info("%s: %s", source_key, results[source_key])
    if failed:
        raise RuntimeError(f"반영하지 못한 게시물이나 출처가 있습니다: {results}")
    return {"persisted": persist, "sources": results}
