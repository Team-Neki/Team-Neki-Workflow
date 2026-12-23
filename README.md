# Team Neki Workflow

이 문서는 Prefect 기반 워크플로 저장소의 구조와 실행 방법을 다룹니다.

## 디렉토리 구조

도메인별로 워크플로와 배포 설정을 묶습니다. 지점은 `stores` 아래에서
collect, enrich, sync 로 나눕니다. 브랜드별 지점 수집기는 collect 아래에 둡니다.
로컬은 `uv sync`의 editable 설치로, 운영 이미지는 `PYTHONPATH=/opt/prefect/src`로
`neki_workflow` 패키지를 찾습니다.

```text
src/neki_workflow/
  deployments/
    stores/               지점 배포 설정: collect, 브랜드별 단독 실행, enrich, sync
    search_index.py       검색 색인 배포 설정
  flows/
    stores/
      collect/             지점 수집 총괄과 브랜드별 수집기
      enrich/              법정동 보강
      sync/                지점 마스터 동기화
      common/              지점 스키마·적재·수집 공통 코드
    search_index/          검색 색인 Job 실행
    common/                도메인 공통 DB 연결·알림
aws/config                로컬 개발용 AWS 프로파일
compose.yaml              로컬 S3 (LocalStack)
serve.py                  로컬 개발용 - 한 프로세스로 서빙
deploy.py                 운영 배포용 - work pool에 스케줄 등록
Dockerfile                운영 이미지 - worker와 flow run이 같이 씀
.github/workflows/        ci.yml (PR 검증), build.yml (main merge 시 이미지 푸시, GitOps 갱신)
docs/spec/                수집 파이프라인 정책 (정본). 항목마다 구현 위치 anchor
docs/runbook.md           배포 절차와 장애 대응
AGENTS.md                 공통 규칙과 작업별 문서 안내
docs/hld/, docs/lld/       실행 모델과 구현 설계
docs/runbook/             개발·검증 절차
tests/                    순수 판정 테스트. make check 가 돌림
```

의존 방향은 단방향입니다.

```text
src/neki_workflow/deployments/  ->  src/neki_workflow/flows/<도메인>/<작업>/flow.py  ->  task 모듈
```

`src/neki_workflow/flows/`는 스케줄을 모르고, 워크플로 안에서 task 모듈은 `flow.py`를 import하지
않습니다. 이 방향이 깨지면 분리의 의미가 없어집니다.

## 실행 모델

UI나 cron이 워크플로를 직접 실행하지는 않습니다. flow run 레코드를 만들어둘 뿐이고,
`serve.py`나 worker가 API를 주기적으로 확인하다 집어갑니다.

```text
[UI / cron]  ->  [Prefect API]  <-  폴링  <-  [serve.py / worker]  ->  [flow] -> [task]
```

따라서 실행 프로세스가 없으면 run이 `SCHEDULED`에 쌓이기만 하고, 버튼을 눌러도
폴링 주기만큼(기본 10초) 지연이 생깁니다.

운영에서는 worker가 k3s 클러스터 안에 있고, flow run은 worker와 같은 이미지의 Job
파드로 뜹니다. 코드가 클러스터에 들어가는 경로는 [운영 배포](#운영-배포)에 있습니다.

## 수집 파이프라인

지점 수집은 collect, enrich, index 세 단계로 나뉩니다. collect 와 enrich 는 이
저장소의 flow 이고, index 는 서버 batch 의 잡을 `search-index` flow 가 k8s Job 으로
띄웁니다. 정책의 정본은 `docs/spec/` 의 문서입니다. 여기서는 모양만 보입니다.

```text
[사이트]  ->  collect  ->  enrich  ->  index
                 |           |          |
              원본 그대로  외부 보강   색인 가공
```

브랜드 11개를 `stores_collect` 가 스레드로 한 번에 돌립니다. 한 브랜드가 실패해도
나머지는 적재하고, 실패한 브랜드는 읽는 시점에 7일 안의 최근 사이클로 대신합니다.

```text
s3://<bucket>/
  collect/
    platform=LIFEFOURCUTS/
      dt=2026-08-02/                              대상 일자 (사이클)
        2026-08-02_040009.csv                     실행 시각
        _raw/2026-08-02_040009/page-001.html …    응답 원문. Athena 가 무시하는 숨김 폴더
```

어느 CSV 가 현재인지는 S3 가 아니라 Postgres `tb_store_collect_manifest` 가 압니다.
적재 한 번이 한 행이고 덮어쓰지 않으며, 다음 단계는 `manifest.read_cycle` 이 정해 주는
행의 `s3_path` 만 따라갑니다. 그래서 수집 flow 에는 `DATABASE_URL` 이 필요합니다.

## 보강 파이프라인 (enrich)

`stores-enrich` 는 매일 05:00 KST 에 collect 가 남긴 브랜드별 최신 CSV 를 읽어
Kakao `coord2regioncode` 로 법정동 코드를 붙이고,
Postgres `tb_photo_booth_enriched` 세대로 남깁니다. 좌표가 직전 세대와 같은
지점은 Kakao 를 부르지 않습니다. 정책은 `docs/spec/enrich-pipeline.md` 가
정본입니다.

색인은 별도 flow `search-index` 가 띄웁니다. 서버 batch 의 `searchIndexJob` 을
k8s Job 으로 만들고 종료 코드를 flow 결과로 삼습니다. 정책은
`docs/spec/search-index.md` 가 정본입니다.

`stores-sync`는 enrich 현재 세대를 지점 마스터에 증분 반영하는 수동 flow입니다.
`(platform, idx)`로 같은 지점을 갱신하며 `locationId`, 관리자 보정과 노출 설정을
유지합니다. 서버 Flyway V34 적용이 선행되어야 합니다. `make stores-sync-dry-run`은
쓰기 없이 예상 건수를 확인하고, `make stores-sync`는 실제 반영합니다.
정책과 어드민/색인 연결 계약은 [지점 동기화 정책](docs/spec/stores-sync.md)에 있습니다.
현재 검색 색인은 여전히 enrich를 직접 읽습니다. 단일 지점 원천으로의 서버 전환과
기존 카카오 수집 중지 전에는 정기 실행하지 않습니다.

## 네이밍 규약

- 파일, 모듈 : snake_case (e.g. `daily_sync.py`)
- flow 함수 : snake_case, 접미사 없음 (e.g. `def daily_sync(...)`)
- `@flow(name=)` : kebab-case, UI 표시명 (e.g. `"daily-sync"`)
- deployment name : kebab-case (e.g. `"daily-sync"`, `"daily-sync-backfill"`)
- task 함수 : 동사로 시작 (e.g. `fetch_orders`, `upload_report`)

deployment는 대응 flow와 같은 도메인에 둡니다. `deployments/stores/photoism.py`는
`flows/stores/collect/photoism.py`를 실행합니다. 기존 Prefect flow와 deployment의
등록 이름은 경로를 이동해도 유지합니다.

## 워크플로 추가하기

`serve.py`와 `deploy.py`는 건드리지 않습니다. flow와 deployment를 추가합니다.

먼저 `src/neki_workflow/flows/<도메인>/<작업>/`을 만들고 task를 역할별 모듈에 담습니다.
브랜드 수집기는 `collect/<브랜드>.py`, 별도 task는 `collect/<브랜드>_stores.py`로 추가하며
브랜드별 하위 폴더는 만들지 않습니다. 지점 flow가 함께 쓰는 코드는 `src/neki_workflow/flows/stores/common/`에 둡니다.
도메인을 가로질러 공유하는 코드만 `src/neki_workflow/flows/common/`에 둡니다.

```python
# src/neki_workflow/flows/example/daily_sync/orders.py
from prefect import task


@task(retries=2)
def fetch_orders() -> list[dict]:
    ...
```

같은 디렉토리의 `flow.py`에서 순서를 조립합니다.

```python
# src/neki_workflow/flows/example/daily_sync/flow.py
from prefect import flow

from neki_workflow.flows.example.daily_sync.orders import fetch_orders


@flow(name="daily-sync")
def daily_sync() -> None:
    fetch_orders()
```

`__init__.py`에서 flow만 재노출합니다.

```python
# src/neki_workflow/flows/example/daily_sync/__init__.py
from neki_workflow.flows.example.daily_sync.flow import daily_sync

__all__ = ["daily_sync"]
```

마지막으로 `src/neki_workflow/deployments/example/daily_sync.py`에 `RunnerDeployment`를 반환하는 `build()`를
정의합니다. `serve.py`와 `deploy.py`가 이 이름으로 찾아가므로 함수명은 반드시
`build`여야 합니다.

```python
from prefect.deployments.runner import RunnerDeployment

from neki_workflow.flows.example.daily_sync import daily_sync


def build() -> RunnerDeployment:
    return daily_sync.to_deployment(name="daily-sync", cron="0 3 * * *")
```

## 로컬 실행

`make`가 진입점입니다. 인자 없이 실행하면 명령 목록이 나옵니다.

```bash
make
```

```text
  help            명령 목록을 출력한다
  setup           의존성을 uv.lock 기준으로 설치한다
  check           임포트와 deployment 수집을 확인한다
  smoke-test      배포 확인용 smoke-test 워크플로를 실행한다
  lifefourcuts    인생네컷 지점을 수집한다
  photoism        포토이즘 지점을 수집한다
  dontlxxkup      돈룩업 지점을 수집한다
  photosignature  포토시그니처 지점을 수집한다
  photogray       포토그레이 지점을 수집한다 (KAKAO_API_KEY 필요)
  planbstudio     플랜비스튜디오 지점을 수집한다
  picdot          픽닷 지점을 수집한다 (KAKAO_API_KEY 필요)
  monomansion     모노맨션 지점을 수집한다 (KAKAO_API_KEY 필요)
  harufilm        하루필름 지점을 수집한다 (KAKAO_API_KEY 필요)
  photolabplus    포토랩플러스 지점을 수집한다 (KAKAO_API_KEY 필요)
  broomstudio     비룸스튜디오 지점을 수집한다 (KAKAO_API_KEY 필요)
  collect         전체 브랜드를 병렬로 수집한다
  localstack      로컬 S3(LocalStack)를 띄운다
  localstack-down 로컬 S3를 내린다
  s3-init         로컬 버킷을 만든다
  s3-ls           적재된 키를 나열한다
  serve           로컬 개발용으로 deployment를 서빙한다
  server          Prefect 서버를 띄운다
  deploy          work pool에 스케줄을 등록한다
  build           wheel을 빌드하고 포함된 패키지를 확인한다
  image           컨테이너 이미지를 빌드하고 안에서 deployment 수집을 확인한다
  clean           빌드 산출물과 캐시를 지운다
```

### 준비

`uv`만 있으면 됩니다. 가상환경을 따로 만들거나 활성화하지 않아도 됩니다.

```bash
make setup
```

내부적으로 `uv run`을 씁니다. `uv run`은 `.venv`가 없으면 만들고 `uv.lock`에 맞춰
채운 뒤 실행하므로, 클론 직후 `make smoke-test`를 바로 실행해도 동작합니다.

**`uv.lock`은 반드시 커밋된 것을 그대로 씁니다.** 지우고 다시 만들면 팀원마다 다른
버전이 설치되어 로컬에서만 재현되는 문제가 생깁니다.

환경변수는 `.env.example`을 복사해서 채웁니다.

```bash
cp .env.example .env
```

### 로컬 S3

수집 결과를 적재하려면 S3가 필요합니다. 로컬은 LocalStack을 씁니다.
Docker를 실행하고, 저장소 루트에 `.env.example`을 복사한 `.env`를 준비합니다.

```bash
make localstack
```

`docker compose up`으로 컨테이너를 띄우고 버킷까지 만듭니다. 적재된 내용은
`make s3-ls`로 확인하고, 다 쓰면 `make localstack-down`으로 내립니다. 컨테이너를
내리면 버킷 내용도 사라집니다. LocalStack 커뮤니티 판은 상태를 보존하지 않기
때문인데, `make localstack`이 버킷을 다시 만들어주므로 재생성 비용은 없습니다.

**로컬과 운영의 차이는 환경변수뿐입니다.** 코드는 endpoint를 모릅니다.

- 로컬 : `AWS_PROFILE=neki-local`. `aws/config`의 `endpoint_url`이 LocalStack을 가리킴
- 운영 : 프로파일을 쓰지 않음. k8s Secret이 `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`,
  `AWS_DEFAULT_REGION`을 파드 환경변수로 넣고 boto3 기본 자격증명 체인이 집어감

```text
AWS_PROFILE=neki-local   ->  http://localhost:4576
운영 (환경변수)          ->  https://s3.ap-northeast-2.amazonaws.com
```

`aws/config`에 있는 키는 LocalStack이 검증하지 않는 더미라 커밋되어 있습니다.
실제 자격증명은 이 파일에 두지 않습니다.

호스트 포트는 **4576**, 컨테이너 내부 포트는 4566입니다. 다른 프로젝트가 호스트
포트를 이미 쓰고 있다면 `.env`의 `LOCALSTACK_PORT`와 `AWS_ENDPOINT_URL`을 함께
변경합니다. `AWS_ENDPOINT_URL`은 프로파일의 `endpoint_url`보다 우선합니다.

```dotenv
AWS_CONFIG_FILE=aws/config
AWS_PROFILE=neki-local
S3_BUCKET=team-neki-workflow-local
LOCALSTACK_PORT=4576
AWS_ENDPOINT_URL=http://localhost:4576
```

`make`는 `.env`를 읽습니다. 직접 실행할 때는 `uv run --env-file .env ...`로
지정합니다. 로컬 버킷 생성과 저장된 객체 확인은 다음 명령으로 수행합니다.

```bash
make s3-init
make s3-ls
```

### 워크플로 실행

서버 없이 flow만 돌려볼 때 씁니다.

```bash
make smoke-test
make lifefourcuts
make photoism
make dontlxxkup
make photosignature
make photogray
make planbstudio
make picdot
make monomansion
make harufilm
make photolabplus
make broomstudio
make collect
make enrich
make search-index
```

`enrich` 는 `collect` 가 남긴 브랜드별 최신 CSV 에 Kakao 로 법정동 코드를 붙여
`tb_photo_booth_enriched` 테이블에만 적재합니다. 결과는 S3 에 쓰지 않습니다. 두 번 돌리면
둘째는 전부 재사용이라 Kakao 를 부르지 않습니다. 정책은
`docs/spec/enrich-pipeline.md` 에 있습니다. `search-index` 는 로컬에서
`NEKI_BATCH_IMAGE` 가 없어 경고 후 끝납니다.

`picdot`, `monomansion`, `photogray`, `harufilm`, `photolabplus`, `broomstudio`는
Kakao Local API를 호출하므로 `KAKAO_API_KEY`가 필요합니다. `planbstudio`,
`photosignature`, `lifefourcuts`, `photoism`, `dontlxxkup`은 키가 없어도 돌지만
좌표 보정만 건너뜁니다. `.env`에 넣어두면
`make`가 알아서 읽습니다. `uv run`은 `.env`를 자동으로 읽지 않으므로, Makefile을 거치지
않고 직접 실행할 때는 `uv run --env-file .env ...`로 지정해야 합니다.

Kakao Developers에서 앱을 만들고 `앱` > `플랫폼 키` > **REST API 키**를 씁니다.
서버 호출용이라 플랫폼 등록이나 비즈 앱 전환은 필요 없습니다.

포토랩플러스는 사이트에 지점 목록이 있는데도 Kakao를 씁니다. 지역 탭이 무규칙한
`iframe`(`tab000`, `tab00`)으로 나뉘어 있고 사람이 손으로 만든 텍스트 위젯이라
주소가 두 줄로 쪼개진 항목이 있으며, 무엇보다 제주 지점 주소로 서울 주소가 들어가
있는 등 **사이트가 틀린 값을 줍니다.** 자세한 근거는
`src/neki_workflow/flows/stores/collect/photolabplus.py`의 docstring에 있습니다.

비룸스튜디오는 브랜드 사이트가 아니라 Kakao 장소검색만이 수집원입니다.
`broomstudio.co.kr`이 `www`, `m` 서브도메인까지 모두 NXDOMAIN이라 긁을 사이트가
없습니다. 표기가 `비룸스튜디오`와 `비룸 스튜디오`로 갈려 있어 flow가 질의어를
목록으로 받습니다. 기본값은 공백 없는 표기이며, 어느 쪽이 전량을 잡는지는 키를
확보한 뒤 `total_count`로 확인해야 합니다.

지점 수집 워크플로는 모두 결과를 S3에 적재하므로 `make localstack`이 먼저 떠 있어야
합니다. 적재 없이 파싱만 확인하려면 `persist`를 끕니다.

```bash
uv run --env-file .env python -c \
  "from neki_workflow.flows.stores.collect.picdot import picdot_stores; picdot_stores(persist=False)"
```

좌표 보정까지 끄려면 `geocode`도 함께 끕니다. 파싱만 볼 때는 Kakao를 부를 이유가
없습니다.

```bash
uv run --env-file .env python -c \
  "from neki_workflow.flows.stores.collect.planbstudio import planbstudio_stores; \
   planbstudio_stores(persist=False, geocode=False)"
```

`make check`는 임포트와 deployment 수집, `docs/spec` 의 anchor, `tests/` 의 단위
테스트를 확인합니다. 구조를 바꾼 뒤 회귀를 빠르게 잡을 때 유용합니다.

### UI로 확인하기

터미널 두 개가 필요합니다. 먼저 서버를 띄웁니다.

```bash
make server
```

다른 터미널에서 deployment를 서빙합니다.

```bash
make serve
```

`http://127.0.0.1:4200/deployments`에서 Run 버튼으로 실행할 수 있습니다. **두
프로세스가 모두 떠 있어야 합니다.** 하나라도 없으면 목록에 안 뜨거나 눌러도
`SCHEDULED`에서 멈춥니다.

`make serve`는 `PREFECT_API_URL`을 대신 넣어줍니다. 직접 `python serve.py`를 실행할
때는 이 값을 지정해야 합니다. 기본 프로파일이 `ephemeral`이라 지정하지 않으면
프로세스 안에 임시 서버가 떴다 사라져 UI로 접근할 수 없습니다.

포트를 바꾸려면 변수를 넘깁니다.

```bash
make server PORT=4300
make serve PORT=4300
```

## 운영 배포

운영에서는 `serve.py`를 쓰지 않습니다. 코드는 컨테이너 이미지로 k3s 클러스터에
들어가고, 스케줄 등록은 클러스터 안에서 일어납니다. Prefect 서버가 외부에 노출되어
있지 않으므로 GitHub Actions는 서버에 접근하지 않습니다. Actions가 하는 일은 이미지
푸시와 GitOps 레포 태그 커밋 둘뿐입니다.

```text
main merge (stg) / Actions 수동 실행 environment=stg|prod (선택한 환경)
  -> build.yml      이미지 빌드, ghcr.io/team-neki/team-neki-workflow:<version>-<sha7> 와 :prod/:stg 푸시
  -> build.yml      해당 환경의 GitOps worker.yaml 에 불변 image 태그 커밋
  -> ArgoCD         worker Deployment 롤링
  -> initContainer  /opt/prefect 에서 python deploy.py (deployment 등록 갱신, pause 보존)
  -> 다음 flow run 부터 새 이미지
```

worker와 flow run(Job 파드)이 같은 이미지를 씁니다. 이미지에 `WORKFLOW_IMAGE`로 자기
참조가 구워져 있어 `deploy.py`가 그 값을 각 deployment의 `job_variables.image`에
넣습니다. 태그의 version은 `pyproject.toml`에서 읽습니다.

Prefect API 와 실행 기록은 공유합니다. 기존 `prefect` 네임스페이스의 worker 는 prod,
새 `prefect-stg` 네임스페이스의 worker 는 stg 입니다. 최초 GitOps 설정은
`replicas: 0`이므로 이미지·Secret 준비 후 GitOps에서 1로 변경해야 합니다.
자세한 순서는 `docs/runbook.md`의 staging 최초 활성화 절을 따릅니다. work pool 은 각각 `neki-pool` 과
`neki-stg-pool` 이며, stg deployment 이름에는 `-stg` 가 붙습니다. 새 stg deployment 는
처음에 pause 상태로 등록되므로 수동 확인 후 필요한 스케줄을 켭니다. 자격증명
(`KAKAO_API_KEY`, `DATABASE_URL`, `S3_BUCKET` 등)은 각 네임스페이스의 k8s Secret
`prefect-workflow`가 flow run Job 파드 환경변수로 넣습니다. worker 파드가 아니라 Job
파드입니다. flow 코드는 Job 안에서 돌기 때문에 worker에 env를 넣어도 flow에는
전달되지 않습니다. IAM role은 없고 코드는 환경변수만 봅니다. 매니페스트와 RBAC은
GitOps 레포 `overlays/prefect/` 와 `overlays/prefect-stg/` 에 있습니다.

`DATABASE_URL`은 `legal-dong`, `subway-station`이 앱 DB(Team-Neki-Server의
PostgreSQL)에 적재할 때 쓰고, 지점 수집 flow가 `tb_store_collect_manifest`에 적재
위치를 남길 때도 씁니다. Prefect 메타DB가 아닙니다. 없으면 flow가 시작 직후
`RuntimeError`로 실패합니다. 새 flow가 환경변수를 추가로 읽으면 GitOps의
두 overlay 의 `workflow-secret.example.yaml`에 키를 같이 추가합니다.

### Actions 준비

secrets는 둘뿐입니다.

- `GITHUB_TOKEN` : 자동 제공. GHCR 푸시에 씀
- `GITOPS_PAT` : Team-Neki 조직 secret. GitOps 레포에 contents:write 권한이 있는 PAT로
  다른 저장소 CI와 같은 것을 씀. 조직 설정에서 이 저장소에 Repository access를 열어야 함

첫 푸시 뒤에는 GHCR 패키지를 public으로 바꿔야 클러스터가 인증 없이 당길 수
있습니다. Actions로는 바꿀 수 없어 한 번 손으로 합니다.

1. `https://github.com/orgs/Team-Neki/packages/container/team-neki-workflow/settings`
2. Danger Zone > Change visibility > Public

절차와 장애 대응은 `docs/runbook.md`에 있습니다.

### 이미지 확인

```bash
make image
```

이미지를 빌드하고 운영과 같은 조건(uid 1001, 읽기 전용 루트)으로 안에서 prefect
버전, deployment 수집, `WORKFLOW_IMAGE`를 확인합니다. PR의 `ci.yml`도 같은 것을
돌립니다.

### 로컬에서 직접 등록하기

클러스터 API로 터널을 열면 `make deploy`가 그대로 동작합니다. 이미지 밖에서
실행하므로 `WORKFLOW_IMAGE`를 직접 넘겨야 flow run 파드 이미지가 지정됩니다.

```bash
kubectl -n prefect port-forward svc/prefect-server 4200:4200
WORKFLOW_IMAGE=ghcr.io/team-neki/team-neki-workflow:main make deploy WORK_POOL=neki-pool
```

`make deploy`는 스케줄만 등록하고 끝납니다. 실행은 클러스터의 worker가 담당합니다.

### pause가 배포에 지워지는 문제

Prefect는 deployment를 등록할 때 기존 정의를 통째로 덮어씁니다. 따라서 운영자가
UI에서 꺼둔 스케줄이 배포할 때마다 되살아납니다. Airflow에서 DAG를 pause하면 그
상태가 유지되는 것과 다릅니다.

`serve.py`는 프로세스가 뜰 때마다 재등록하므로 재시작할 때마다 풀리고, `deploy()`를
직접 호출하는 방식도 배포할 때마다 풀립니다. 스케줄의 `active`를 대신 꺼도
마찬가지로 되살아납니다. 반면 Prefect 서버나 worker의 재시작은 정의를 건드리지
않으므로 pause가 유지됩니다.

`deploy.py`는 배포 전 `paused`와 각 스케줄의 `active`를 읽어두고 등록 payload 에 반영해 이
문제를 막습니다. 반대로 UI에서 다시 켠 것을 배포가 도로 끄지도 않습니다.

**따라서 운영 스케줄 등록은 반드시 `deploy.py`를 거쳐야 합니다.** `prefect deploy`나
`flow.deploy()`를 직접 호출하면 보존 로직을 건너뛰어 꺼둔 스케줄이 되살아납니다.

## 브랜드 소식 수집 (collaborations)

정책은 `docs/spec/collaborations-collect.md`, 상위 설계는
[Sprint HLD](https://sprint.suitestudy.com:4641/wiki/cmve1qomb005hka01j1l6xpm9)입니다.
포토시그니처 프레임과 인생네컷·포토이즘·포토그레이·돈룩업·하루필름 공식 Instagram을
`flows/collaborations/collect/`에서 수집합니다.
OCR·기간 판정은 보류했고 운영 DB 반영은 아래 enrich의 책임입니다.

- 브랜드: 실행 인자 없음. 출처 모듈이 `Platform` 값(`tb_brand.code`)을 원문 `brand_code`에 기록. 운영 `brand_id` 변환은 enrich 책임
- 목록: 최신순으로 읽다가 `collected.csv`에 있는 ID를 만나면 멈춤. 인덱스가 비어 있는 첫 실행은 게시판 끝까지 읽음
- Instagram: 로그인 없이 headless Chromium으로 공개 프로필 첫 화면(최근 12개)과 게시물 페이지만 받음. 고정 게시물이 앞에 오므로 멈추지 않고 인덱스에 없는 ID를 모두 처리. 로컬 실행 전 `uv run playwright install --only-shell chromium`으로 브라우저를 받음
- 미완료: CSV에 `incomplete`로 남기고 다음 실행에서 `listing.json`으로 다시 수집. 7일 넘게 미완료면 `failed`
- `max_posts`: 로컬 확인용 새 게시물 수 제한, 기본 제한 없음
- `persist=False`: 인덱스를 읽지 않고 S3 쓰기 없이 원문·이미지 다운로드와 검증 수행. 게시판 끝까지 읽지 않도록 `max_posts`와 함께 씀
- 수동 deployment: `photosignature-collaborations`, `harufilm-collaborations`, `lifefourcuts-collaborations`, `photoism-collaborations`, `photogray-collaborations`, `dontlxxkup-collaborations`. cron 없음

```bash
make photosignature-collaborations
make harufilm-collaborations    # Instagram 출처
```

DB 반영은 `collaborations-enrich`가 맡습니다(정책 `docs/spec/collaborations-enrich.md`). 완료 원문(`post.json`)의
이미지를 WebP로 바꿔 서비스 미디어 버킷 `MEDIA_S3_BUCKET`의 `collaboration/` 아래에 올리고
`tb_collaboration`, `tb_collaboration_image`에 씁니다. Instagram 고정 게시물과 이미지 0장 게시물은 뺍니다.
서버 V57(`kind` NULL 허용)이 필요하고 수동 deployment이며 cron이 없습니다.

```bash
make collaborations-enrich-dry-run   # 미디어 버킷·DB 쓰기 없이 예상 건수
make collaborations-enrich
```

### 로컬 S3 저장 (LocalStack)

로컬 `.env`는 `.env.example`의 `neki-local` 프로파일을 사용합니다.
`AWS_ENDPOINT_URL=http://localhost:4576`, `LOCALSTACK_PORT=4576`,
`S3_BUCKET=team-neki-workflow-local`을 서로 맞춥니다. Docker가 실행 중이어야 합니다.
수집 코드의 환경 분기 없이 boto3가 이 설정으로 LocalStack에 연결합니다.

```bash
# .env가 없다면 .env.example을 복사해 준비
make localstack

make photosignature-collaborations
make harufilm-collaborations
make s3-ls
```

`make` 명령은 `.env`를 읽습니다. Python을 직접 실행할 때는
`uv run --env-file .env`를 사용해야 같은 LocalStack 설정이 적용됩니다.
로컬에서 소량만 확인하려면 flow 인자에 `max_posts=1, persist=True`를 지정합니다.
`make localstack-down`으로 컨테이너를 삭제하면 로컬 버킷 데이터도 사라집니다.

기존 `S3_BUCKET`·AWS 자격증명을 사용하며 DB 접속은 필요하지 않습니다.
게시물별 `collaborations/raw/<출처>/<게시물 ID>/`에 원문 JSON과 `images/<해시>.<확장자>`를
저장합니다. 상세 확인과 이미지 저장이 모두 끝나면 `post.json`을 남깁니다.
수집이 끝난 ID는 출처별 `collected.csv`(`external_id,status,recorded_at`)에 모아
배치 시작 시 한 번 읽습니다. `status`는 완료(`complete`) 또는 영구 실패(`failed`)입니다.
CSV에 있는 ID는 상세·이미지·완료 원문 조회를 생략하고, 없는 ID만 `post.json`으로
복구하거나 신규 수집합니다. 배치 종료 시 새 ID를 조건부 병합 저장합니다.
flow는 `discovered`, `skipped`, `collected`, `recovered`, `incomplete`, `failed` 건수와
미완료·영구 실패 ID별 사유 `reasons`를 반환합니다.
갱신·복구 상세는 [CSV 완료 인덱스 LLD](docs/lld/collaborations-web-collect.md)에 있습니다.
5xx·네트워크 오류로 미완료된 게시물은 다음 실행에서 다시 수집합니다. `data:` 주소·이미지 4xx·
파일 검증 실패만 남은 게시물은 영구 실패로 기록해 생략하며, 다시 수집하려면 CSV에서
해당 행을 지웁니다. 완료된 게시물의 수정·삭제는 자동 감지하지 않습니다.

이미지 검증은 Pillow로 수행합니다. HTTP 오류 페이지나 손상된 파일은 이미지로
저장하지 않습니다. 개별 파일 실패는 URL·원문 순서와 함께 남기고, 차단 응답은
해당 출처 수집을 중단합니다. 보존 기간·정기 실행 주기는 아직 적용하지 않습니다.
