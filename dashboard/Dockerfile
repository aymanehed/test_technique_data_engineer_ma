FROM python:3.11-slim-bookworm
WORKDIR /app
RUN pip install --no-cache-dir --timeout 120 --retries 10 streamlit==1.69.0 "psycopg2-binary>=2.9"
COPY app.py .
CMD ["streamlit", "run", "app.py", "--server.address=0.0.0.0", "--server.headless=true"]
