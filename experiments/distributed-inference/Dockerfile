FROM python:3.12-slim-bookworm
WORKDIR /app
RUN pip install --no-cache-dir 'numpy==2.4.2' 'onnxruntime-gpu[cuda,cudnn]==1.24.4'
COPY applecider_wire.py applecider_worker.py inference_queue.py ./
COPY cider_fusion_plus_embedding.onnx ./
USER 65532:65532
ENTRYPOINT ["python", "-B", "applecider_worker.py", "--model", "/app/cider_fusion_plus_embedding.onnx"]
