# 브랜드 소식 DB 반영(enrich)

설계: [브랜드 소식 파이프라인 HLD](https://sprint.suitestudy.com:4641/wiki/cmve1qomb005hka01j1l6xpm9) 2.1·2.2·2.3·3절,
[브랜드 소식 DB 반영 LLD](https://sprint.suitestudy.com:4641/wiki/cmx1uknn3002pj301mwqueoxn),
[enrich 입력 원문 선택 ADR](https://sprint.suitestudy.com:4641/wiki/cmw6t0otv006nl601zproyv70).
구현 티켓: BACKEND-329, BACKEND-333(제목·운영 기간, 매 실행 전체 반영). collect가 남긴 원문 계약은 `docs/spec/collaborations-collect.md`가 정본이다.

**이 문서가 정본입니다.** 코드와 어긋나면 문서가 맞고 코드가 틀린 것입니다. 동작을 바꾸려면 이 문서를 먼저 고치고 같은 PR에서 코드를 맞춥니다.

## 범위

- S3 원문 저장소(`S3_BUCKET`)의 `collaborations/raw/<source_key>/` 아래 출처를 모두 읽어 앱 DB `tb_collaboration`, `tb_collaboration_image`에 반영. 출처 목록은 prefix 나열로 정하며 출처를 실행 인자로 받지 않음
- 이미지는 원본을 WebP로 바꿔 서비스 미디어 버킷(`MEDIA_S3_BUCKET`)에 올리고 DB에는 그 키만 씀. 출처 이미지 URL은 쓰지 않음
- 분류(`kind`)는 하지 않음. 모든 행이 NULL(미분류)
- 매 실행 완료 원문 전체를 다시 가공해 반영함. 규칙을 바꿔 배포하면 다음 실행에서 기존 행에도 적용되며 버전 번호를 관리하지 않음. enrich는 원문 저장소만 읽어 출처 사이트에 요청하지 않으므로 실행 횟수가 크롤링 부하와 무관함
- 공개 범위 판단은 없음. 수집한 게시물을 모두 반영하고 Instagram 고정 게시물만 뺌
- 제목과 운영 기간은 원문 텍스트에서 규칙으로 추출(아래 절). HLD 2.4의 이미지 OCR은 하지 않음
- 관리자 덮어쓰기(`admin_title`, `admin_excerpt`, `admin_period_override`·`admin_start_on`·`admin_end_on`, `admin_hidden`)는 Admin만 씀. 서빙은 관리자 값이 있으면 그 값을 씀. 기간은 `admin_period_override`가 참일 때 관리자 날짜를 NULL(종료일 없음)까지 그대로 씀. 상태(진행 중·예정·종료)와 신규 여부는 저장하지 않고 API가 응답할 때 날짜로 계산
- 테이블 스키마는 Team-Neki-Server Flyway(V56 생성, V57 `kind` NULL 허용, V58 제목·기간·관리자 덮어쓰기 추가와 `enrich_version` NULL 허용)가 소유. `enrich_version`은 쓰지 않으며 서버가 다음 버전에서 지움. enrich는 DDL을 실행하지 않음

## 입력 선택

- 출처별 `collected.csv`에서 `complete`인 게시물만 대상. `incomplete`·`failed`는 건너뛰고 건수(`not_complete`)만 남김
- 입력 원문은 게시물 폴더의 `post.json`(완료 원문)과 `listing.json`(목록 원문) 둘
- ADR은 단계별 원문 중 상세가 있는 것의 observed_at 최대를 기준으로 삼고 미확보 이미지를 이전 원문에서 보완하도록 정했음. HLD 2.1이 "이미지를 모두 확보한 게시물만 반영"으로 바꾸면서 반영 대상은 이미지까지 모두 저장한 관측이 있는 게시물뿐이고, collect는 그런 관측에서만 `post.json`을 만들며 `complete`는 다시 수집하지 않으므로 `post.json`이 곧 마지막 관측임. 그래서 단계별 원문을 나열하지 않고 `post.json`을 읽음
- 이 선택으로 빠지는 경우 둘: 서로 다른 관측의 이미지를 합쳐야만 완성되는 게시물(재수집은 이미지를 처음부터 다시 받고, Instagram은 이미지 URL이 서명돼 관측마다 달라 source_url 보완이 성립하지 않음), 같은 게시물을 동시에 수집해 `post.json`보다 늦은 관측이 생긴 경우(먼저 저장된 `post.json`을 씀)
- `post.json`은 조건부 생성이라 바뀌지 않지만, 규칙이 바뀌었을 수 있으므로 이미 반영된 게시물도 매 실행 다시 읽어 가공함. 이미지는 이미 변환한 것을 건너뜀(아래 이미지 절)
- `post.json`의 `image_list_complete`가 true가 아니거나 `s3_key`·`sha256`이 빠진 이미지가 있으면 그 게시물은 실패
- 이미지가 0장인 게시물은 반영하지 않음(`no_images`). HLD 2.1 "0장이면 반영하지 않음"

구현 : `src/neki_workflow/flows/collaborations/enrich/flow.py:179` `complete = sorted(`,
`src/neki_workflow/flows/collaborations/enrich/flow.py:145` `if not post.images:`

## Instagram 고정 게시물 제외

- `*-instagram` 출처는 게시물의 `listing.json` 목록 HTML로 collect와 같은 `pinned()` 판정을 다시 함. 외부 요청 없음. 고정이면 `post.json`을 읽지 않고 `pinned`로 셈
- 계정은 원문 `source_url`(`https://www.instagram.com/<계정>/p/<shortcode>/`)에서 읽음
- BACKEND-326 전에 수집된 고정 게시물이 원문 저장소에 남아 있어서 필요함. 2026-12-23 staging 기준 13건: 포토그레이 DRgx-xAEgMm, DfjbUaHklQX, DgXCIWGEsaw / 포토이즘 DdiQlJAo2oF, DgZEo3AkykU, DgopUJAjR8e / 인생네컷 Db7zAdthMPW / 하루필름 DeJPDZvlF25, DeJPH6DFB_Y, DeJPMi3FG4r, DegCeYbGVqX, DegCi0SGUJa, DegCm1ZmZ2e
- 판정 규칙의 한계(3일 여유)는 collect 문서의 Instagram 절과 같음. 이미 반영된 행을 고정으로 바꿔 지우지는 않음

구현 : `src/neki_workflow/flows/collaborations/enrich/flow.py:74` `def is_pinned(`,
`src/neki_workflow/flows/collaborations/common/instagram.py:113` `def profile_nodes(`

## 제목·운영 기간 추출

규칙은 2026-12-23 staging에 수집된 원문(포토시그니처 573건, Instagram 86건)의 실제 표기로 정했고 `tests/test_collaborations_extract.py`가 그 사례를 고정함. 날짜를 지어내지 않는 것이 우선이라 확신할 수 없으면 NULL로 두고 관리자가 고침.

- 제목: 원문 `title`(웹 게시판 제목)이 있으면 그것, 없으면 본문의 첫 의미 있는 줄. 점자 빈칸(U+2800)만 있는 줄, 해시태그만 있는 줄, 글자·숫자가 없는 줄(이모지만)은 건너뜀. 255자에서 자름. 다듬지 않고 원문 표기 그대로(`[PHOTOGRAY X JYP]`, `PHOTOISM X 안재현`)
- 운영 기간(게시판): 포토시그니처 `frame_period_raw`를 범위 구분자(`~`, 숫자 사이 `-`)로 나눠 양쪽의 숫자를 읽음. 연도 아닌 4자리(`0731`)는 월일, 2자리 연도(`25.12.01`)는 2000년대. 시작이 연·월뿐이면(`2026.01~`) 그 달 1일. 끝이 일뿐이면(`2024.09.04-08`) 시작과 같은 달. 끝이 없으면(`02.01~`) 종료일 NULL
- 운영 기간(캡션): Instagram 본문에서 처음으로 성립하는 `날짜 + 구분자(~ - – — ―) + 날짜`. 날짜는 `26.12.15`, `2026. 06. 26.`, `12/11(금)`, `2026년 11월 6일 금요일`, `8월 19일 (수)` 꼴. 닫힌 범위가 없을 때만 `26.09.21 ~` 같은 끝 없는 범위를 씀. 시각 범위(`13:00 ~ 18:00`)와 날짜 하나(발표일, 오픈일)는 기간이 아님. 공백은 줄바꿈을 넘지 않음
- 게시판 필드를 못 읽으면 본문에서 찾음
- 연도가 없으면 게시일(`published_on`)에 가장 가까운 해(12월 게시물의 `01.01`은 다음 해). 종료일에 연도가 없고 시작일보다 앞서면 다음 해. 게시일도 없으면 NULL
- 없는 날짜(`09.31`, 평년 `02.29`), 종료일이 시작일보다 앞서는 경우, 366일보다 긴 범위는 둘 다 NULL
- 한계: 캡션의 첫 범위가 운영 기간이 아니라 응모 기간일 수 있음(돈룩업 공연 응모). 원문에 연도가 잘못 적힌 경우(포토시그니처 219 `2023.01.01~31`, 2024년 1월 게시)는 그대로 씀. 2026-12-23 기준 시작일 추출: 포토시그니처 563/573(실패 10건은 모두 없는 날짜), 포토이즘 25/28, 포토그레이 17/26, 인생네컷 10/12, 돈룩업 5/8, 하루필름 0/12(기간 없는 게시물)

구현 : `src/neki_workflow/flows/collaborations/enrich/extract.py:38` `def title(`,
`src/neki_workflow/flows/collaborations/enrich/extract.py:92` `def board_period(`,
`src/neki_workflow/flows/collaborations/enrich/extract.py:133` `def caption_period(`,
`src/neki_workflow/flows/collaborations/enrich/extract.py:147` `def period(`

## 값 변환

| 컬럼 | 값 |
|---|---|
| `brand_id` | 원문 `brand_code`를 `tb_brand.code`(`deleted_at IS NULL`)로 찾은 id. V56 주석의 `TB_BRAND.platform`은 V39에서 없어져 `code`를 씀 |
| `source_type` | 원문 `website` -> `WEB`, `instagram` -> `INSTAGRAM`. 그 밖의 값은 그 출처 실패 |
| `external_id` | 원문 `external_id`(wr_id, shortcode) |
| `source_url` | 원문 `source_url` |
| `title` | 위 제목 규칙 |
| `excerpt` | 원문 `body`에서 첫머리의 빈 줄(공백·점자 빈칸(U+2800)만 있는 줄)을 지우고 앞뒤 공백을 뗀 값. 비면 NULL |
| `kind` | NULL |
| `published_on` | Instagram은 `published_at_raw`(Unix 초)의 KST 날짜. 웹 게시판은 `YYYY-MM-DD`면 그 날짜, 아니면 NULL. 없으면 NULL |
| `start_on`·`end_on` | 위 운영 기간 규칙. 못 찾으면 NULL |
| `first_observed_at` | 처음 넣을 때 `listing.json`과 `post.json`의 observed_at 중 이른 것. `listing.json`은 목록에서 처음 발견할 때 한 번만 저장되므로 게시물 원문 중 가장 이름. 갱신 때는 바꾸지 않음 |
| `source_observed_at` | `post.json`의 observed_at |
| `created_at`·`updated_at` | 반영 시각. `created_at`은 처음 넣을 때만 |
| `admin_*` | 쓰지 않음. `admin_hidden`·`admin_period_override`는 DB 기본값 FALSE, 나머지는 NULL |
| `enrich_version` | 쓰지 않음(NULL). 이전 Workflow가 쓴 값은 그대로 남음 |

- 시각은 모두 시간대 없는 `TIMESTAMP`에 KST 벽시계. 원문의 UTC ISO 문자열을 KST로 바꾸고 시간대를 뗌
- 브랜드와 출처 유형은 출처의 첫 완료 게시물 `listing.json`에서 정하고, 게시물마다 `listing.json`·`post.json`의 식별자·브랜드·유형이 같은지 확인. 다르면 그 게시물 실패

구현 : `src/neki_workflow/flows/collaborations/enrich/flow.py:33` `SOURCE_TYPES = `,
`src/neki_workflow/flows/collaborations/enrich/flow.py:48` `def to_kst(`,
`src/neki_workflow/flows/collaborations/enrich/flow.py:53` `def published_on(`,
`src/neki_workflow/flows/collaborations/enrich/flow.py:66` `def excerpt(`,
`src/neki_workflow/flows/collaborations/enrich/flow.py:187` `probe = `,
`src/neki_workflow/flows/collaborations/enrich/flow.py:140` `for saved in (listing, post):`

## 이미지 변환과 서비스 미디어 버킷

- 원문 저장소의 원본(`images/<sha256>.<ext>`)을 WebP 품질 80으로 바꿈. 투명도 유지, 해상도 그대로. 한 변이 WebP 상한 16383px를 넘는 이미지만 비율대로 줄임(움직이는 GIF는 줄이지 않아 그 게시물이 실패함). `width`·`height`는 변환본 크기
- 회전 정보(EXIF orientation)는 픽셀에 적용함. WebP에 EXIF를 옮기지 않아 그대로 두면 눕혀 보임
- 팔레트·CMYK 등은 투명 정보가 있으면 RGBA, 없으면 RGB로 바꿔 저장
- 움직이는 GIF는 모든 프레임을 담은 animated WebP. 프레임별 변환은 Pillow WebP 저장(`save_all`)이 함
- 키는 `collaboration/<원본 sha256>-q80.webp`. 원본 해시와 변환 설정만으로 정해져 재실행해도 같고, 설정을 바꾸면 새 키. 조건부 생성(If-None-Match)으로 같은 키가 있으면 건너뜀
- 이미 변환한 이미지는 원본을 읽지 않음. 실행 시작 때 미디어 버킷의 `collaboration/` 키 목록과 DB 이미지 행의 크기(`storage_key` → `width`·`height`)를 한 번 읽고, 둘 다 있는 키는 그 크기를 씀. 버킷에서 지워졌거나 DB에 크기가 없는 키는 그 이미지만 원본에서 다시 변환해 같은 키로 올림. 원문 저장소의 원본까지 없으면 그 게시물은 실패. `persist=False`는 전부 변환
- 같은 키를 다시 만들지 않으므로(조건부 생성도 같음) 회전·투명도·움직이는 이미지 처리처럼 변환 결과가 바뀌는 수정은 키 접미사를 바꿔 새 키로 전부 다시 변환함. 옛 키 객체는 참조 없이 남음
- 버킷은 서버 `aws.s3.bucket`(Team-Neki-Server `modules/aws/src/main/resources/application-s3.yaml`)과 같은 서비스 미디어 버킷. staging `yapp-neki-staging-ap-northeast-2`, prod `yapp-neki-ap-northeast-2`. Workflow는 `MEDIA_S3_BUCKET`으로 받음
- 서버는 `TB_MEDIA`·포즈처럼 `storage_key`를 `<server.url>/file/image/<key>`로 내려주고 `FileController`가 같은 버킷에서 키 그대로 읽어 확장자로 Content-Type(`image/webp`)을 정함. prefix 제한이 없어 `collaboration/`도 그대로 서빙됨. mock API(BACKEND-320)가 쓰는 `collaboration/mock/`과 같은 prefix이고 해시 이름이라 겹치지 않음
- 변환본은 실행 사이에 지우지 않음. 원본 바이너리는 원문 저장소에만 둠

구현 : `src/neki_workflow/flows/collaborations/enrich/flow.py:88` `def to_webp(`,
`src/neki_workflow/flows/collaborations/enrich/flow.py:107` `def converted_images(`,
`src/neki_workflow/flows/collaborations/enrich/table.py:58` `def image_sizes(`,
`src/neki_workflow/flows/collaborations/enrich/flow.py:82` `def media_key(`,
`src/neki_workflow/flows/collaborations/enrich/flow.py:29` `MEDIA_BUCKET_ENV`,
`src/neki_workflow/flows/collaborations/common/storage.py:25` `def put_object(`

## DB 반영

- 게시물 하나가 트랜잭션 하나. 유일 키 `(brand_id, source_type, external_id)`로 upsert해 id를 받고, 그 게시물의 이미지 행을 지운 뒤 0부터 빈 번호 없이 다시 넣음(동영상은 collect가 이미 뺐고 원문 `image_order`의 빈 번호는 다시 매김)
- 반영 조건: 새 행이거나, `source_observed_at`이 기존 행보다 오래되지 않았을 때 덮음. 같은 관측도 다시 써서 바뀐 규칙이 적용됨. 더 오래된 관측이면 게시물·이미지 행을 바꾸지 않고 `older`로 셈
- 이미지 업로드는 DB 반영 전에 끝냄. DB가 참조하는 키는 반영 시점에 미디어 버킷에 있음
- `admin_*` 컬럼, `first_observed_at`, `created_at`은 갱신하지 않음. 원문이 사라져도 행을 지우지 않음
- 실행 시작 때 `title`·`start_on`·`end_on` 컬럼이 없으면(서버 V58 전) `persist=True`는 바로 실패. `tb_collaboration`이 없으면(V56 전) 실패. V58은 `enrich_version`의 NOT NULL만 풀어 V58 뒤에도 이전 Workflow(값을 씀)로 롤백할 수 있음. 서버 V58 적용 후 배포

구현 : `src/neki_workflow/flows/collaborations/enrich/table.py:10` `UPSERT = `,
`src/neki_workflow/flows/collaborations/enrich/table.py:28` `WHERE current.source_observed_at <= EXCLUDED.source_observed_at`,
`src/neki_workflow/flows/collaborations/enrich/table.py:68` `def reflect(`,
`src/neki_workflow/flows/collaborations/enrich/table.py:38` `def read_state(`,
`src/neki_workflow/flows/collaborations/enrich/flow.py:223` `brands, ready = table.read_state()`

## 실패 처리

| 장애 | 단위 | 동작 |
|---|---|---|
| 원문 읽기·이미지 변환·미디어 버킷 쓰기 실패 | 게시물 | task 재시도(S3 일시 오류만 2회) 뒤에도 남으면 그 게시물을 반영하지 않고 다음 게시물 진행. 중간 결과를 DB에 남기지 않고 다음 실행에서 처음부터 다시 함 |
| 브랜드 매핑 누락, CSV 읽기 실패, 알 수 없는 출처 유형 | 출처 | 그 출처만 멈추고 다른 출처 진행 |
| 행 잠금 대기 초과, 교착, 쿼리 취소 | 게시물 | 연결 장애가 아니므로 그 게시물만 실패로 세고 다음 게시물 진행 |
| DB 연결 장애(위를 뺀 `OperationalError`) | 실행 | 즉시 실패. 이미 올린 변환본은 다음 실행에서 같은 키라 건너뜀 |
| `MEDIA_S3_BUCKET` 없음, V58 전 | 실행 | 시작 직후 실패(`persist=True`) |

- 게시물·출처 실패가 하나라도 있으면 나머지를 끝까지 처리한 뒤 실행을 실패로 끝냄. 결과는 flow 로그에 남고 기존 Prefect 실패 Discord 알림으로 드러남
- 입력이 없다는 이유로 행을 지우거나 숨기지 않음

구현 : `src/neki_workflow/flows/collaborations/enrich/flow.py:172` `def enrich_source(`,
`src/neki_workflow/flows/collaborations/enrich/flow.py:131` `def reflect_post(`

## 실행

- flow `collaborations-enrich`, deployment `collaborations-enrich`(staging `-stg`). 매일 04:30 KST(collect 04:00의 30분 뒤). 그때까지 끝나지 않은 수집분은 다음 날 반영됨. 동시 실행 1
- `persist=False`는 원문을 읽고 이미지 변환·값 변환까지 하지만 미디어 버킷과 DB에 쓰지 않음. DB는 읽음(브랜드 매핑, 스키마). `MEDIA_S3_BUCKET`이 없어도 됨. V58 전이면 경고만 남김
- 반환값은 출처별 `complete`, `not_complete`, `reflected`, `pinned`, `no_images`, `older`, `failed`와 실패 사유(`failures`). `persist=False`의 `reflected`는 반영 예정 건수
- 필요한 환경변수: `S3_BUCKET`(원문 읽기), `MEDIA_S3_BUCKET`(서비스 미디어 버킷 쓰기), `DATABASE_URL`. AWS 자격 증명은 boto3 기본 체인으로 원문 버킷 읽기와 미디어 버킷 `collaboration/`의 `ListBucket`·`PutObject` 권한이 있어야 함. prod·staging 키(IAM 사용자 `yapp`)는 `AmazonS3FullAccess`라 따로 줄 권한이 없음

구현 : `src/neki_workflow/flows/collaborations/enrich/flow.py:214` `def collaborations_enrich(`,
`src/neki_workflow/deployments/collaborations/enrich.py:9` `def build(`,
`src/neki_workflow/flows/collaborations/enrich/flow.py:26` `WEBP_QUALITY = 80`

## 변경 검증

- `make check`: 입력 선택(완료 전체), 제목·운영 기간 추출(실제 표기 사례), 고정 게시물 재판정, 값 변환, KST, WebP 변환(투명도, 팔레트, CMYK, EXIF 회전, 움직이는 GIF), 키 결정성, 부분·빈 게시물 제외, 브랜드 매핑 누락
- `make test-enrich-db`(전용 테스트 DB): 서버 V56~V58로 만든 테이블에서 같은 관측 재반영, 오래된 관측 무시, 이미지 행 교체, 관리자 컬럼·`first_observed_at`·`created_at` 보존, V58 전 판정
- `make collaborations-enrich-dry-run`: 출처별 `reflected`·`pinned` 건수와 실패가 없는지. 고정 게시물 수가 위 13건과 맞는지
- 실제 반영은 두 번 돌려 둘째 실행도 `failed` 없이 같은 건수가 `reflected`이고 DB 값이 같은지 확인
