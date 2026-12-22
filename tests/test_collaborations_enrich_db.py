"""전용 Postgres 의 임시 schema 에 서버 V56 을 적용하고 브랜드 소식 반영 SQL 을 검증한다.

반영 조건(더 오래된 관측이 덮지 않음, 보강 버전이 다르면 다시 씀)과 이미지 행 교체, 관리자 컬럼 보존은
SQL 의 WHERE 와 트랜잭션에 있어 실제 DB 로 확인한다.

STORES_SYNC_TEST_DATABASE_URL 을 명시해야 실행한다(test_stores_sync_db 와 같은 DB). 앱 DATABASE_URL 은
읽지 않는다. 서버 checkout 이 형제 디렉토리에 없으면 COLLABORATIONS_MIGRATION_FILE 로 V56 을 지정한다.
V57(kind NULL 허용)은 여기서 ALTER 로 대신한다.
"""

import os
from contextlib import contextmanager
from datetime import date, datetime
from pathlib import Path
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql

from neki_workflow.flows.collaborations.enrich import table

TEST_DSN = os.environ.get("STORES_SYNC_TEST_DATABASE_URL")
pytestmark = pytest.mark.skipif(not TEST_DSN, reason="전용 테스트 DB가 지정되지 않았습니다")
NOW = datetime(2026, 12, 23, 9, 0)


@pytest.fixture
def db(monkeypatch):
    migration = Path(os.environ.get(
        "COLLABORATIONS_MIGRATION_FILE",
        str(Path(__file__).resolve().parents[2] / "Team-Neki-Server/modules/postgres/src/main/resources/db/migration"
            / "V56__create_collaboration_tables.sql"),
    ))
    assert migration.is_file(), "COLLABORATIONS_MIGRATION_FILE로 서버 V56 마이그레이션을 지정하세요"
    name = "test_collaborations_" + uuid4().hex
    with psycopg.connect(TEST_DSN, autocommit=True) as connection:
        connection.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(name)))
        connection.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(name)))
        connection.execute("CREATE TABLE tb_brand (id BIGSERIAL PRIMARY KEY, code VARCHAR(30), deleted_at TIMESTAMP)")
        connection.execute("INSERT INTO tb_brand (code) VALUES ('PHOTOGRAY'), ('PHOTOISM')")
        connection.execute(migration.read_text(encoding="utf-8"))

    @contextmanager
    def connect():
        with psycopg.connect(TEST_DSN, options=f"-c search_path={name}") as connection:
            yield connection

    monkeypatch.setattr(table, "connect", connect)
    try:
        yield connect
    finally:
        with psycopg.connect(TEST_DSN, autocommit=True) as connection:
            connection.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(name)))


def row(observed: datetime, version: int = 1, **changes):
    return dict(
        brand_id=1, source_type="INSTAGRAM", external_id="DRgx-xAEgMm",
        source_url="https://www.instagram.com/photogray_official/p/DRgx-xAEgMm/", excerpt="캡션",
        published_on=date(2025, 11, 26), first_observed_at=datetime(2026, 12, 17, 2, 30),
        source_observed_at=observed, enrich_version=version, **changes,
    )


def state(connect):
    with connect() as connection:
        post = connection.execute(
            "SELECT id, kind, excerpt, first_observed_at, source_observed_at, enrich_version, admin_hidden, created_at "
            "FROM tb_collaboration"
        ).fetchall()
        images = connection.execute(
            "SELECT image_order, storage_key, width, height FROM tb_collaboration_image ORDER BY image_order"
        ).fetchall()
    return post, images


def test_read_state_needs_v57_for_null_kind(db):
    brands, versions, nullable = table.read_state()
    assert brands == {"PHOTOGRAY": 1, "PHOTOISM": 2} and versions == {} and nullable is False
    with db() as connection:
        connection.execute("ALTER TABLE tb_collaboration ALTER COLUMN kind DROP NOT NULL")
    assert table.read_state()[2] is True


def test_older_observation_never_overwrites_and_images_are_replaced(db):
    with db() as connection:
        connection.execute("ALTER TABLE tb_collaboration ALTER COLUMN kind DROP NOT NULL")
    first = datetime(2026, 12, 17, 2, 34)
    images = [("collaboration/a-q80.webp", 1080, 1350), ("collaboration/b-q80.webp", 1080, 1080)]
    assert table.reflect(row(first), images, NOW)
    (post,), stored = state(db)
    assert post[1] is None and post[4] == first and post[7] == NOW
    assert stored == [(0, *images[0]), (1, *images[1])]
    with db() as connection:
        connection.execute("UPDATE tb_collaboration SET admin_hidden = TRUE")

    # 같은 관측, 더 오래된 관측은 아무것도 바꾸지 않는다.
    assert not table.reflect(row(first, excerpt="바뀜"), images[:1], NOW)
    assert not table.reflect(row(datetime(2026, 12, 1), excerpt="바뀜"), images[:1], NOW)
    assert state(db) == ([post], stored)

    # 새 관측은 이미지 행을 지우고 다시 넣는다. id, first_observed_at, created_at, admin_hidden 은 그대로다.
    later = datetime(2026, 12, 20)
    assert table.reflect(row(later, first_observed_at=datetime(2026, 12, 19), excerpt="새"), images[1:], datetime(2026, 12, 24))
    (updated,), stored = state(db)
    assert (updated[0], updated[2], updated[3], updated[4], updated[6], updated[7]) == (
        post[0], "새", post[3], later, True, NOW
    )
    assert stored == [(0, *images[1])]

    # 보강 버전이 다르면 관측이 더 오래돼도 다시 쓴다.
    assert table.reflect(row(first, version=2), images, NOW)
    assert state(db)[0][0][5] == 2
