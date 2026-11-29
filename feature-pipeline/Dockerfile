FROM python:3.12-slim
WORKDIR /app
ENV PYTHONPATH=/app PYTHONUNBUFFERED=1
COPY common/requirements.txt /app/common-requirements.txt
COPY feature-pipeline/requirements.txt /app/service-requirements.txt
RUN pip install --no-cache-dir -r /app/common-requirements.txt -r /app/service-requirements.txt
COPY common/ /app/common/
COPY feature-pipeline/app.py /app/app.py
CMD ["python", "/app/app.py"]
