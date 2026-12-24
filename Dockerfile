FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY learn.py pipeline.py server.py index.html incident.jsonl ./
USER 10001
ENTRYPOINT ["python","-u","learn.py"]
CMD ["serve"]
