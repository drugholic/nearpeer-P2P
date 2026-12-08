FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app
COPY pyproject.toml README.md LICENSE ./
COPY src ./src
RUN pip install . \
 && useradd --system --create-home peer \
 && mkdir /data && chown peer /data

USER peer
ENV NEARPEER_HOST=0.0.0.0 \
    NEARPEER_DATA_DIR=/data
VOLUME /data
EXPOSE 7400

HEALTHCHECK --interval=10s --timeout=2s \
  CMD python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:7400/health')"

ENTRYPOINT ["nearpeer"]
CMD ["serve"]
