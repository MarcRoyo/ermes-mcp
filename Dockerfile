# syntax=docker/dockerfile:1
FROM python:3.14-slim AS builder

# pandas 2.3.2 needs a source build on CPython 3.14 Linux x86-64.
RUN apt-get update && apt-get install -y --no-install-recommends build-essential \
    && rm -rf /var/lib/apt/lists/*

RUN --mount=type=cache,target=/root/.cache/pip \
    pip install poetry==2.5.1

WORKDIR /home/user/app
ENV POETRY_VIRTUALENVS_IN_PROJECT=true \
    POETRY_NO_INTERACTION=1

COPY pyproject.toml poetry.lock ./
RUN --mount=type=cache,target=/root/.cache/pip \
    --mount=type=cache,target=/root/.cache/pypoetry \
    poetry install --only main --no-root

FROM python:3.14-slim AS runtime

RUN apt-get update && apt-get install -y --no-install-recommends libstdc++6 libgomp1 \
    && rm -rf /var/lib/apt/lists/*

RUN useradd -m -u 1000 user
ENV HOME=/home/user \
    PATH=/home/user/app/.venv/bin:$PATH

WORKDIR /home/user/app
RUN mkdir -p data cache delta_data && chown user:user . data cache delta_data

COPY --from=builder /home/user/app/.venv ./.venv
COPY --chown=user:user *.py ./
COPY --from=financial --chown=user:user patrimony_admin.py financial_ids.py bank_accounts.py bank_accounts_admin.py ./

USER user
EXPOSE 8182

CMD ["python", "-u", "MCPCustomServer.py"]
