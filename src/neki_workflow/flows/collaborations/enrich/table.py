"""브랜드 소식 반영 SQL. 스키마는 서버 Flyway(V56, V57)가 소유하고 여기서는 읽고 쓰기만 한다."""

from datetime import datetime
from typing import Any

from neki_workflow.flows.common.postgres import connect

# 반영 조건: 새 행이거나, 보강 버전이 다르거나, 같은 버전에서 더 새 관측일 때만 덮는다.
# first_observed_at, created_at, admin_* 는 처음 넣은 값을 그대로 둔다.
UPSERT = """
INSERT INTO tb_collaboration AS current (
    brand_id, source_type, external_id, source_url, excerpt, kind, published_on,
    first_observed_at, source_observed_at, enrich_version, created_at, updated_at
) VALUES (
    %(brand_id)s, %(source_type)s, %(external_id)s, %(source_url)s, %(excerpt)s, NULL, %(published_on)s,
    %(first_observed_at)s, %(source_observed_at)s, %(enrich_version)s, %(now)s, %(now)s
)
ON CONFLICT (brand_id, source_type, external_id) DO UPDATE SET
    source_url = EXCLUDED.source_url,
    excerpt = EXCLUDED.excerpt,
    kind = EXCLUDED.kind,
    published_on = EXCLUDED.published_on,
    source_observed_at = EXCLUDED.source_observed_at,
    enrich_version = EXCLUDED.enrich_version,
    updated_at = EXCLUDED.updated_at
WHERE current.enrich_version <> EXCLUDED.enrich_version
    OR current.source_observed_at < EXCLUDED.source_observed_at
RETURNING id
"""

INSERT_IMAGE = """
INSERT INTO tb_collaboration_image (collaboration_id, image_order, storage_key, width, height)
VALUES (%s, %s, %s, %s, %s)
"""


def read_state() -> tuple[dict[str, int], dict[tuple[int, str, str], int], bool]:
    """브랜드 code -> id, 반영된 게시물 -> enrich_version, kind NULL 허용 여부를 한 번에 읽는다."""
    with connect() as connection, connection.cursor() as cursor:
        cursor.execute(
            "SELECT attnotnull FROM pg_attribute WHERE attrelid = to_regclass('tb_collaboration') "
            "AND attname = 'kind' AND NOT attisdropped"
        )
        kind = cursor.fetchone()
        if kind is None:
            raise RuntimeError("tb_collaboration 이 없습니다. 서버 Flyway V56을 먼저 적용하세요.")
        cursor.execute("SELECT code, id FROM tb_brand WHERE deleted_at IS NULL AND code IS NOT NULL")
        brands: dict[str, int] = {}
        for code, brand_id in cursor.fetchall():
            if code in brands:
                raise ValueError(f"중복 브랜드 code: {code}")
            brands[code] = brand_id
        cursor.execute("SELECT brand_id, source_type, external_id, enrich_version FROM tb_collaboration")
        versions = {(b, s, e): v for b, s, e, v in cursor.fetchall()}
    return brands, versions, not kind[0]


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
