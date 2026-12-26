"""원문에서 서빙용 제목과 운영 기간을 뽑는다. BACKEND-333.

규칙은 2026-12-23 staging에 수집된 원문(포토시그니처 573건, Instagram 86건)의 실제 표기로 정했고,
tests/test_collaborations_extract.py가 그 사례를 고정한다. 날짜를 지어내지 않는 것이 우선이라 확신할 수 없으면 None이다.
"""

import re
import unicodedata
from datetime import date

from neki_workflow.flows.collaborations.common.post import CollectedPost

TITLE_MAX = 255
MAX_DAYS = 366

# 연도는 4자리나 2자리(26.12.15). 월·일 사이는 . 이나 /, 한글은 "2026년 11월 6일".
# 공백은 줄바꿈을 넘지 않는다. 넘으면 다음 줄 첫 숫자를 일로 읽는다.
NUMERIC = r"(?:(\d{4}|\d{2})[ \t]*\.[ \t]*)?(\d{1,2})[ \t]*[./][ \t]*(\d{1,2})\.?"
KOREAN = r"(?:(\d{4})[ \t]*년[ \t]*)?(\d{1,2})[ \t]*월[ \t]*(\d{1,2})[ \t]*일"
WEEKDAY = r"(?:[ \t]*\([^)\n]{1,5}\)|[ \t]*[월화수목금토일]요일|[ \t]*(?:MON|TUE|WED|THU|FRI|SAT|SUN)\b)?"
DATE = r"(?<!\d)(?:" + NUMERIC + "|" + KOREAN + ")" + WEEKDAY
# 범위 구분자: ~ - – — ―
CLOSED = re.compile(DATE + r"[ \t]*[~\-–—―][ \t]*" + DATE)
# "26.09.21 ~" 처럼 끝이 없는 범위. 시작일만 쓰고 종료일은 None.
OPEN = re.compile(DATE + r"[ \t]*~(?![ \t]*\d)")


def meaningful(line: str) -> str | None:
    """Instagram이 줄을 띄우려고 쓰는 점자 빈칸(U+2800), 해시태그만 있는 줄, 글자·숫자가 없는 줄은 제목이 아니다."""
    text = line.replace("⠀", "").strip()
    if not text or re.fullmatch(r"(?:#\S+\s*)+", text):
        return None
    if not any(unicodedata.category(char)[0] in "LN" for char in text):
        return None
    return text


def title(post: CollectedPost) -> str | None:
    """출처가 준 제목(웹 게시판)이 있으면 그것, 없으면 본문의 의미 있는 첫 줄."""
    for line in [post.title or "", *(post.body or "").splitlines()]:
        if text := meaningful(line):
            return text[:TITLE_MAX]
    return None


def nearest_year(published: date | None, month: int, day: int) -> int | None:
    """연도 없는 날짜는 게시일에 가장 가까운 해로 본다(12월 게시물의 "1월"은 다음 해)."""
    if published is None:
        return None
    candidates = []
    for year in (published.year - 1, published.year, published.year + 1):
        try:
            candidates.append((abs((date(year, month, day) - published).days), year))
        except ValueError:
            continue
    return min(candidates)[1] if candidates else None


def full_year(value: str | None) -> int | None:
    return None if value is None else int(value) + (2000 if len(value) == 2 else 0)


def resolve(
    start: tuple[int | None, int, int], end: tuple[int | None, int | None, int] | None, published: date | None
) -> tuple[date | None, date | None]:
    """(연, 월, 일) 조각을 날짜로 만든다. 날짜가 없거나 거꾸로거나 1년보다 길면 둘 다 None."""
    try:
        year = start[0] or nearest_year(published, start[1], start[2])
        if year is None:
            return None, None
        first = date(year, start[1], start[2])
        if end is None:
            return first, None
        last = date(end[0] or year, end[1] or start[1], end[2])
        if end[0] is None and last < first:
            last = date(last.year + 1, last.month, last.day)
    except ValueError:
        return None, None
    if not 0 <= (last - first).days <= MAX_DAYS:
        return None, None
    return first, last


def numbers(text: str) -> list[str]:
    """숫자 묶음. 연도가 아닌 4자리(0731, 1130)는 월일 두 개로 나눈다."""
    out = []
    for token in re.findall(r"\d+", text):
        out += [token[:2], token[2:]] if len(token) == 4 and not token.startswith("20") else [token]
    return out


def board_period(raw: str, published: date | None) -> tuple[date | None, date | None]:
    """포토시그니처 게시판 기간 필드. 2023.01.01~01.31, 2024.09.04-08, 02.01~, 2024.06~30, 25.12.01~26.02.28 등."""
    text = raw.strip()
    split = re.search(r"~|(?<=\d)\s*[-–]\s*(?=\d)", text)
    if split:
        left, right = numbers(text[:split.start()]), numbers(text[split.end():])
    else:
        # 구분자가 빠진 2025.03.28.04.02
        tokens = numbers(text)
        left, right = tokens[:3], tokens[3:]
        if len(right) != 2:
            return None, None
    if len(left) == 3:
        start = (full_year(left[0]), int(left[1]), int(left[2]))
    elif len(left) == 2 and len(left[0]) == 4:
        # 2026.01~ 처럼 월까지만 있으면 그 달 1일부터
        start = (int(left[0]), int(left[1]), 1)
    elif len(left) == 2:
        start = (None, int(left[0]), int(left[1]))
    else:
        return None, None
    if not right:
        end = None
    elif len(right) == 3:
        end = (full_year(right[0]), int(right[1]), int(right[2]))
    elif len(right) == 2:
        end = (None, int(right[0]), int(right[1]))
    elif len(right) == 1:
        # 2024.09.04-08, 2024.06~30 은 같은 달의 일
        end = (None, None, int(right[0]))
    else:
        return None, None
    return resolve(start, end, published)


def date_parts(groups: tuple[str | None, ...]) -> tuple[int | None, int, int]:
    """DATE 한 개의 그룹(숫자형 연·월·일, 한글형 연·월·일)에서 채워진 쪽을 고른다."""
    year, month, day = groups[0:3] if groups[1] is not None else groups[3:6]
    return full_year(year), int(month), int(day)


def caption_period(text: str, published: date | None) -> tuple[date | None, date | None]:
    """Instagram 캡션에서 처음으로 성립하는 날짜 범위. 시각 범위(13:00 ~ 18:00)와 날짜 하나(발표일)는 쓰지 않는다."""
    for match in CLOSED.finditer(text):
        groups = match.groups()
        first, last = resolve(date_parts(groups[:6]), date_parts(groups[6:]), published)
        if first is not None:
            return first, last
    for match in OPEN.finditer(text):
        first, last = resolve(date_parts(match.groups()), None, published)
        if first is not None:
            return first, last
    return None, None


def period(post: CollectedPost, published: date | None) -> tuple[date | None, date | None]:
    """게시판 기간 필드가 있으면 그것, 못 읽으면 본문. 둘 다 못 찾으면 (None, None)."""
    if post.frame_period_raw:
        found = board_period(post.frame_period_raw, published)
        if found[0] is not None:
            return found
    return caption_period("\n".join(filter(None, [post.title, post.body])), published)
