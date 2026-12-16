# 운영 이미지. worker 와 flow run(Job 파드)이 같은 이미지를 쓴다.
#
# 베이스의 prefect 는 3.8.5 다. pyproject 가 prefect==3.8.5 로 고정되어 있어
# uv.lock 을 그대로 설치해도 베이스의 prefect/prefect-kubernetes 가 교체되지
# 않는다. 베이스 태그를 올릴 때는 pyproject 의 prefect 버전도 같이 올린다.
FROM prefecthq/prefect:3.8.5-python3.13-kubernetes

# Instagram 수집용 headless Chromium. 의존성 설치보다 앞에 두어 uv.lock 이 바뀌어도
# 이 레이어(약 640MB)는 CI 캐시에서 그대로 재사용되고 노드도 다시 받지 않는다.
# 브라우저는 playwright 패키지 버전에 묶이므로 pyproject 의 playwright 고정값과 같아야 한다
# (아래 의존성 설치가 다르면 빌드를 멈춘다). 실행 사용자(1001)도 읽도록 HOME 밖에 둔다.
ARG PLAYWRIGHT_VERSION=1.66.0
ENV PLAYWRIGHT_BROWSERS_PATH=/opt/ms-playwright
RUN uv pip install --system --no-cache playwright==$PLAYWRIGHT_VERSION \
    && python -m playwright install --with-deps --only-shell chromium \
    && rm -rf /var/lib/apt/lists/*

# prefect 진입점이 시스템 파이썬을 쓰므로 .venv 를 만들지 않고 시스템에 설치한다.
# uv 는 베이스에 들어 있다. lock 파일은 런타임에 필요 없으므로 복사하지 않는다.
WORKDIR /opt/prefect
RUN --mount=type=bind,source=pyproject.toml,target=pyproject.toml \
    --mount=type=bind,source=uv.lock,target=uv.lock \
    uv export --frozen --no-dev --no-emit-project -o /tmp/requirements.txt \
    && uv pip install --system --no-cache -r /tmp/requirements.txt \
    && rm /tmp/requirements.txt \
    && python -c "from importlib.metadata import version; v = version('playwright'); \
assert v == '$PLAYWRIGHT_VERSION', f'pyproject playwright {v} != Dockerfile PLAYWRIGHT_VERSION $PLAYWRIGHT_VERSION'"

# to_deployment() 의 entrypoint 가 cwd 기준 상대경로이므로 worker 와 Job 모두
# 여기서 실행한다. 소스를 복사해 Python 이 패키지를 찾게 한다.
COPY src/ src/
COPY deploy.py ./
ENV PYTHONPATH=/opt/prefect/src

# 이미지가 자기 참조를 알아야 deploy.py 가 Job 파드 이미지를 같은 태그로 지정한다.
ARG IMAGE_REF
ENV WORKFLOW_IMAGE=$IMAGE_REF
