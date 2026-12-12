FROM python:3.12-slim-bookworm
WORKDIR /app
RUN pip install --no-cache-dir \
    'numpy==2.4.2' 'onnxruntime-gpu[cuda,cudnn]==1.24.4' 'nvidia-cudnn-cu12==9.28.1.4'
COPY experiments/distributed-inference/applecider_wire.py \
     experiments/distributed-inference/applecider_worker.py \
     experiments/distributed-inference/inference_queue.py \
     experiments/distributed-inference/triton_adapter.py \
     experiments/distributed-inference/triton_model_config.py ./
COPY data/models/cider_fusion_plus_embedding.onnx data/models/btsbot-v2.0.0.onnx ./models/
RUN printf '%s\n' \
      '6f8b8d8aea02e714942d793e7ae7b0fdc152f2fa0fb94170b7e682b37ed5f570  models/cider_fusion_plus_embedding.onnx' \
      '38f61e6013067d9929b9ff3f52ecd9d42aa702c324347944d2ee14d09c9aeba2  models/btsbot-v2.0.0.onnx' \
    | sha256sum --check
USER 65532:65532
ENTRYPOINT ["python", "-B", "/app/applecider_worker.py", "--model", "/app/models/cider_fusion_plus_embedding.onnx", "--btsbot-model", "/app/models/btsbot-v2.0.0.onnx"]
