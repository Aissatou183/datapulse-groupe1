FROM python:3.12-slim
RUN pip install --no-cache-dir confluent-kafka==2.12.0
WORKDIR /app
COPY *.py ./
USER nobody
CMD ["python", "-u", "producteur.py"]
