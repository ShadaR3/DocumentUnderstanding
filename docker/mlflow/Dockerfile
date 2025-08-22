FROM python:3.12-slim

COPY requirements.txt .

RUN pip install --no-cache-dir -r requirements.txt

WORKDIR /mlflow

EXPOSE 5000

ENTRYPOINT ["mlflow"]
CMD ["server", "--backend-store-uri", "sqlite:///mlflow.db", "--default-artifact-root", "s3://mlflow", "--host", "0.0.0.0", "--port", "5000"]
