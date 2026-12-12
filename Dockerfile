# Market app image (the pokemon-momentum container). The repo is mounted at /app by
# docker-compose, so code changes need only a restart; rebuild after editing requirements.txt.
#
# Pinned so a rebuild installs what was tested (2026-12-11): the base image to a Python patch
# release and Debian version, pip itself, every package (requirements.txt) and everything
# underneath them (constraints.txt). Bump on purpose, build a test image, run the tests, then
# rebuild the live container (operator runbook, "Upgrading Python packages").
FROM python:3.12.13-slim-trixie

ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1

WORKDIR /app

RUN apt-get update && apt-get install -y \
    git \
    curl \
    build-essential \
    p7zip-full \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt constraints.txt /app/
RUN pip install --no-cache-dir pip==26.1.2 && \
    pip install --no-cache-dir -r requirements.txt -c constraints.txt

COPY . /app

CMD ["bash"]
