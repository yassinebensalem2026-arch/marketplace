FROM python:3.12-slim
ENV PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1
WORKDIR /app
RUN pip install "httpx>=0.27" "confluent-kafka>=2.3"
COPY simulator/simulator.py /app/simulator.py
RUN useradd -r -u 10001 app
USER app
CMD ["python", "simulator.py"]
