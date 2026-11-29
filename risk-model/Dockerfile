FROM python:3.12-slim
WORKDIR /app
ENV PYTHONPATH=/app PYTHONUNBUFFERED=1 MODEL_DIR=/app/model SKIP_FEEDBACK=1
COPY common/requirements.txt /app/common-requirements.txt
COPY risk-model/requirements.txt /app/service-requirements.txt
RUN pip install --no-cache-dir -r /app/common-requirements.txt -r /app/service-requirements.txt
COPY common/ /app/common/
COPY risk-model/ /app/
RUN python /app/train.py && chown -R 10001:10001 /app
EXPOSE 8000
CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8000"]
