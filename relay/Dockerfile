FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY relay.py .
# participants.json and the sqlite db live on a volume in production:
#   docker run -v m2m-data:/data -e M2M_DB=/data/m2m-relay.db \
#              -e M2M_PARTICIPANTS=/data/participants.json -p 8765:8765 m2m-relay
ENV M2M_HOST=0.0.0.0 M2M_PORT=8765
EXPOSE 8765
CMD ["python", "relay.py"]
