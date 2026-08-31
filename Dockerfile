# Pinned, reproducible dbt/Python image -- a developer's local
# `scripts/{validate,test}.sh` and CI's own invocation of the same scripts,
# inside this same image, get identical behavior, not "works on my machine."
FROM python:3.12-slim

ARG DBT_VERSION=1.9.4
ARG DBT_SNOWFLAKE_VERSION=1.9.4

ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1
ENV DBT_PROFILES_DIR=/workspace/profiles

WORKDIR /workspace

# Retry loop: transient Debian-mirror hash mismatches on a fresh
# `apt-get update` are a known, real-world CI flake class -- retrying the
# whole update+install a few times is standard mitigation, not specific to
# this image.
RUN for i in 1 2 3 4 5; do \
      apt-get update && apt-get install -y --no-install-recommends git curl build-essential && break; \
      echo "apt-get attempt $i failed, retrying..." && sleep 5; \
    done \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir \
      "dbt-core==${DBT_VERSION}" \
      "dbt-snowflake==${DBT_SNOWFLAKE_VERSION}" \
      -r requirements.txt

RUN useradd --create-home --shell /bin/bash dbtuser
COPY --chown=dbtuser:dbtuser . .
USER dbtuser

ENTRYPOINT ["dbt"]
CMD ["--version"]
