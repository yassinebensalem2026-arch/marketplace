# Contexte de build : racine du dépôt (voir docker-compose.yml)
FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 PIP_NO_CACHE_DIR=1
WORKDIR /srv
COPY libs/market_common /srv/libs/market_common
COPY services/inventory/requirements.txt /srv/requirements.txt
RUN pip install /srv/libs/market_common -r /srv/requirements.txt
COPY services/inventory/inventory_service /srv/inventory_service
RUN useradd -r -u 10001 app && chown -R app /srv
USER app
EXPOSE 8000
HEALTHCHECK --interval=10s --timeout=3s --start-period=20s --retries=5 \
  CMD python -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://localhost:8000/healthz', timeout=2).status==200 else 1)"
CMD ["uvicorn", "inventory_service.main:app", "--host", "0.0.0.0", "--port", "8000"]
