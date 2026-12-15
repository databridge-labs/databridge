FROM ghcr.io/astral-sh/uv:0.9.18 AS uv
FROM ubuntu:24.04 AS development
ENV DEBIAN_FRONTEND=noninteractive UV_PROJECT_ENVIRONMENT=/opt/venv UV_LINK_MODE=copy
RUN apt-get update && apt-get install -y --no-install-recommends python3 python3-venv python3-dev ca-certificates git zsh build-essential cmake ninja-build && rm -rf /var/lib/apt/lists/*
COPY --from=uv /uv /uvx /usr/local/bin/
RUN mkdir -p /workspace /opt/venv && chown -R ubuntu:ubuntu /workspace /opt/venv
USER ubuntu
RUN touch /home/ubuntu/.zshrc
WORKDIR /workspace
ENV PATH="/opt/venv/bin:$PATH"
CMD ["zsh"]
