FROM python:3.11-slim
WORKDIR /app
COPY request_service/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY request_service/ .
COPY proto/ /proto/
RUN python -m grpc_tools.protoc -I/proto --python_out=. --grpc_python_out=. /proto/validation.proto
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8001"]
