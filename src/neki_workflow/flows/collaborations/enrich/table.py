"""브랜드 소식 반영 SQL. 스키마는 서버 Flyway(V56~V58)가 소유하고 여기서는 읽고 쓰기만 한다."""

from datetime import datetime
from typing import Any

from neki_workflow.flows.common.postgres import connect

# 매 실행 같은 관측을 다시 써서 바뀐 규칙이 기존 행에도 적용된다. 더 오래된 관측만 막는다.
# first_observed_at, created_at, admin_* 는 처음 넣은 값을 그대로 둔다.
UPSERT = """
INSERT INTO tb_collaboration AS current (
    brand_id, source_type, external_id, source_url, title, excerpt, kind, published_on, start_on, end_on,
    first_observed_at, source_observed_at, created_at, updated_at
) VALUES (
    %(brand_id)s, %(source_type)s, %(external_id)s, %(source_url)s, %(title)s, %(excerpt)s, NULL, %(published_on)s,
    %(start_on)s, %(end_on)s, %(first_observed_at)s, %(source_observed_at)s, %(now)s, %(now)s
)
ON CONFLICT (brand_id, source_type, external_id) DO UPDATE SET
    source_url = EXCLUDED.source_url,
    title = EXCLUDED.title,
    excerpt = EXCLUDED.excerpt,
    kind = EXCLUDED.kind,
    published_on = EXCLUDED.published_on,
    start_on = EXCLUDED.start_on,
    end_on = EXCLUDED.end_on,
    source_observed_at = EXCLUDED.source_observed_at,
    updated_at = EXCLUDED.updated_at
WHERE current.source_observed_at <= EXCLUDED.source_observed_at
RETURNING id
"""

INSERT_IMAGE = """
INSERT INTO tb_collaboration_image (collaboration_id, image_order, storage_key, width, height)
VALUES (%s, %s, %s, %s, %s)
"""


def read_state() -> tuple[dict[str, int], bool]:
    """브랜드 code -> id와, 서버 V58(제목·기간 컬럼)이 적용됐는지를 읽는다."""
    with connect() as connection, connection.cursor() as cursor:
        cursor.execute("SELECT to_regclass('tb_collaboration') IS NOT NULL")
        if not cursor.fetchone()[0]:
            raise RuntimeError("tb_collaboration 이 없습니다. 서버 Flyway V56을 먼저 적용하세요.")
        cursor.execute(
            "SELECT count(*) FROM pg_attribute WHERE attrelid = to_regclass('tb_collaboration') "
            "AND attname IN ('title', 'start_on', 'end_on') AND NOT attisdropped"
        )
        ready = cursor.fetchone()[0] == 3
        cursor.execute("SELECT code, id FROM tb_brand WHERE deleted_at IS NULL AND code IS NOT NULL")
        brands: dict[str, int] = {}
        for code, brand_id in cursor.fetchall():
            if code in brands:
                raise ValueError(f"중복 브랜드 code: {code}")
            brands[code] = brand_id
    return brands, ready


def image_sizes() -> dict[str, tuple[int, int]]:
    """반영된 변환본의 크기. 같은 키는 같은 원본·같은 변환이라 크기가 같다."""
    with connect() as connection, connection.cursor() as cursor:
        cursor.execute(
            "SELECT DISTINCT storage_key, width, height FROM tb_collaboration_image "
            "WHERE width IS NOT NULL AND height IS NOT NULL"
        )
        return {key: (width, height) for key, width, height in cursor.fetchall()}


def reflect(row: dict[str, Any], images: list[tuple[str, int, int]], now: datetime) -> bool:
    """게시물과 이미지 행을 한 트랜잭션으로 쓴다. 반영 조건에 막히면 아무것도 바꾸지 않고 False."""
    with connect() as connection, connection.cursor() as cursor:
        cursor.execute("SET LOCAL lock_timeout = '5s'")
        cursor.execute(UPSERT, {**row, "now": now})
        written = cursor.fetchone()
        if written is None:
            return False
        cursor.execute("DELETE FROM tb_collaboration_image WHERE collaboration_id = %s", (written[0],))
        cursor.executemany(
            INSERT_IMAGE, [(written[0], order, *image) for order, image in enumerate(images)]
        )
    return True
