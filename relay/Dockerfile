FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY relay.py .
# participants.json and the sqlite db live on a volume in production:
#   docker run -v tinstring-data:/data -e TINSTRING_DB=/data/tinstring-relay.db \
#              -e TINSTRING_PARTICIPANTS=/data/participants.json -p 127.0.0.1:8765:8765 tinstring-relay

# Explicit container-network bind; publish only through loopback or a TLS proxy.
ENV TINSTRING_HOST=0.0.0.0 TINSTRING_PORT=8765
EXPOSE 8765
CMD ["python", "relay.py"]
