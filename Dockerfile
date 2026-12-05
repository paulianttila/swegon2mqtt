FROM python:3.11-alpine

ARG APP=app.py
ARG USER=app
ARG GROUP=app

RUN mkdir -p /app
WORKDIR /app

COPY pyproject.toml uv.lock /app/
COPY --from=ghcr.io/astral-sh/uv:0.7.9 /uv /bin/uv

RUN uv sync --frozen --no-dev

COPY src /app

RUN addgroup -S ${GROUP} && adduser -S ${USER} -G ${GROUP}

USER ${USER}
ENV APP=${APP}

CMD uv run --no-sync ${APP}
