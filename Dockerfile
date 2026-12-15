FROM python:3.12-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential git libmariadb-dev libmariadb-dev-compat pkg-config \
    && rm -rf /var/lib/apt/lists/*

RUN groupadd --system appgroup && useradd --system --create-home --gid appgroup appuser
RUN mkdir -p /usr/src/app
RUN chown -R appuser:appgroup /usr/src/app/

USER appuser
WORKDIR /usr/src/app
ENV PYTHONDONTWRITEBYTECODE 1
ENV PYTHONUNBUFFERED 1
ENV PIP_ROOT_USER_ACTION=ignore

COPY --chown=appuser:appgroup . /usr/src/app/
ENV PATH="/usr/src/app/venv/bin:$PATH"

RUN python -m venv /usr/src/app/venv/
RUN pip install --upgrade pip
RUN pip install .
RUN pip uninstall -y ensembl-hive

CMD ["/usr/src/app/venv/bin/python", "/usr/src/app/src/ensembl/production/metadata/grpc/service.py"]
