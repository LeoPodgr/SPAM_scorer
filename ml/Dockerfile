# syntax=docker/dockerfile:1
FROM python:3.11-slim
WORKDIR /app

ENV PYTHONUNBUFFERED=1

COPY requirements.txt .
RUN pip install --no-cache-dir --index-url https://download.pytorch.org/whl/cpu torch==2.8.0 \
    && pip install --no-cache-dir -r requirements.txt

ENV HF_HOME=/opt/huggingface
RUN python -c "from sentence_transformers import SentenceTransformer; SentenceTransformer('BAAI/bge-m3', device='cpu')"
ENV HF_HUB_OFFLINE=1

COPY *.py ./
COPY model/spam.cbm model/spam.cbm
RUN useradd --uid 10001 --create-home appuser
USER appuser
CMD ["python", "worker.py"]
