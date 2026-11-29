FROM python:3.12-slim
WORKDIR /app
ENV PYTHONPATH=/app PYTHONUNBUFFERED=1
COPY common/requirements.txt /app/common-requirements.txt
COPY notification-svc/requirements.txt /app/service-requirements.txt
RUN pip install --no-cache-dir -r /app/common-requirements.txt -r /app/service-requirements.txt
COPY common/ /app/common/
COPY notification-svc/ /app/service/
RUN cp /app/service/* /app/ 2>/dev/null || true
EXPOSE 8000
CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8000"]
