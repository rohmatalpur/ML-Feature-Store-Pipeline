FROM python:3.11-slim

WORKDIR /app

RUN pip install --no-cache-dir \
    "feast[redis]==0.40.0" \
    "fastapi==0.110.0" \
    "uvicorn==0.27.0" \
    "pydantic==2.6.0" \
    "python-dotenv==1.0.0" \
    "psycopg2-binary==2.9.9"

COPY feature_repo/ /app/feature_repo/
COPY serving/main.py /app/serving/main.py

EXPOSE 8000
CMD ["uvicorn", "serving.main:app", "--host", "0.0.0.0", "--port", "8000"]
