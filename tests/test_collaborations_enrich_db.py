"""전용 Postgres 의 임시 schema 에 서버 V56~V58 을 적용하고 브랜드 소식 반영 SQL 을 검증한다.

반영 조건(더 오래된 관측이 덮지 않음, 같은 관측은 다시 씀)과 이미지 행 교체, 관리자 컬럼 보존은
SQL 의 WHERE 와 트랜잭션에 있어 실제 DB 로 확인한다.

STORES_SYNC_TEST_DATABASE_URL 을 명시해야 실행한다(test_stores_sync_db 와 같은 DB). 앱 DATABASE_URL 은
읽지 않는다. 서버 checkout 이 형제 디렉토리에 없으면 COLLABORATIONS_MIGRATION_DIR 로 서버 migration 디렉토리를 지정한다.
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
MIGRATIONS = ("V56__create_collaboration_tables.sql", "V57__allow_null_collaboration_kind.sql",
              "V58__add_collaboration_title_period_admin_override.sql")


def migration_dir() -> Path:
    return Path(os.environ.get(
        "COLLABORATIONS_MIGRATION_DIR",
        str(Path(__file__).resolve().parents[2] / "Team-Neki-Server/modules/postgres/src/main/resources/db/migration"),
    ))


def migrate(connect, *names: str) -> None:
    with connect() as connection:
        for name in names:
            path = migration_dir() / name
            assert path.is_file(), f"COLLABORATIONS_MIGRATION_DIR로 서버 {name} 가 있는 디렉토리를 지정하세요"
            connection.execute(path.read_text(encoding="utf-8"))


@pytest.fixture
def db(monkeypatch):
    name = "test_collaborations_" + uuid4().hex
    with psycopg.connect(TEST_DSN, autocommit=True) as connection:
        connection.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(name)))
        connection.execute(sql.SQL("SET search_path TO {}").format(sql.Identifier(name)))
        connection.execute("CREATE TABLE tb_brand (id BIGSERIAL PRIMARY KEY, code VARCHAR(30), deleted_at TIMESTAMP)")
        connection.execute("INSERT INTO tb_brand (code) VALUES ('PHOTOGRAY'), ('PHOTOISM')")

    @contextmanager
    def connect():
        with psycopg.connect(TEST_DSN, options=f"-c search_path={name}") as connection:
            yield connection

    monkeypatch.setattr(table, "connect", connect)
    migrate(connect, MIGRATIONS[0])
    try:
        yield connect
    finally:
        with psycopg.connect(TEST_DSN, autocommit=True) as connection:
            connection.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(name)))


def row(observed: datetime, **changes):
    return {**dict(
        brand_id=1, source_type="INSTAGRAM", external_id="DRgx-xAEgMm",
        source_url="https://www.instagram.com/photogray_official/p/DRgx-xAEgMm/", title="[PHOTOGRAY X JYP]",
        excerpt="캡션", published_on=date(2025, 11, 26), start_on=date(2025, 11, 28), end_on=date(2025, 12, 31),
        first_observed_at=datetime(2026, 12, 17, 2, 30), source_observed_at=observed,
    ), **changes}


def state(connect):
    with connect() as connection:
        post = connection.execute(
            "SELECT id, kind, title, excerpt, start_on, end_on, first_observed_at, source_observed_at, "
            "admin_title, admin_hidden, created_at FROM tb_collaboration"
        ).fetchall()
        images = connection.execute(
            "SELECT image_order, storage_key, width, height FROM tb_collaboration_image ORDER BY image_order"
        ).fetchall()
    return post, images


def test_read_state_needs_v58_columns(db):
    assert table.read_state() == ({"PHOTOGRAY": 1, "PHOTOISM": 2}, False)
    migrate(db, *MIGRATIONS[1:])
    assert table.read_state()[1] is True


def test_same_observation_is_rewritten_and_older_never_overwrites(db):
    migrate(db, *MIGRATIONS[1:])
    first = datetime(2026, 12, 17, 2, 34)
    images = [("collaboration/a-q80.webp", 1080, 1350), ("collaboration/b-q80.webp", 1080, 1080)]
    assert table.reflect(row(first), images, NOW)
    (post,), stored = state(db)
    assert post[1] is None and post[2] == "[PHOTOGRAY X JYP]" and post[4:6] == (date(2025, 11, 28), date(2025, 12, 31))
    assert stored == [(0, *images[0]), (1, *images[1])]
    with db() as connection:
        connection.execute("UPDATE tb_collaboration SET admin_title = '관리자 제목', admin_hidden = TRUE")

    # 같은 관측을 바뀐 규칙으로 다시 쓰면 enrich 값과 이미지는 바뀌고 관리자 값과 처음 값은 그대로다.
    assert table.reflect(row(first, title="새 규칙 제목", start_on=None, end_on=None), images[:1], datetime(2026, 12, 24))
    (again,), stored = state(db)
    assert again[2] == "새 규칙 제목" and again[4:6] == (None, None)
    assert (again[0], again[6], again[8], again[9], again[10]) == (post[0], post[6], "관리자 제목", True, NOW)
    assert stored == [(0, *images[0])]

    # 더 오래된 관측은 아무것도 바꾸지 않는다.
    assert not table.reflect(row(datetime(2026, 12, 1), excerpt="바뀜"), images, NOW)
    assert state(db) == ([again], stored)
