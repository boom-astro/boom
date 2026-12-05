"""Build a Triton model repository from the ONNX assets in the worker image."""

import argparse
from pathlib import Path
from shutil import copyfile

from applecider_wire import BATCH_LIMIT
from triton_adapter import MAX_IN_FLIGHT, MODEL_REPOSITORY, MODELS


def tensor(name, dtype, shape):
    dims = ", ".join(str(size) for size in shape)
    return f'  {{ name: "{name}" data_type: TYPE_{dtype} dims: [{dims}] }}'


def batching_delay_ms(value):
    delay = int(value)
    if not 0 <= delay <= (2**64 - 1) // 1000:
        raise argparse.ArgumentTypeError(
            "delay must be nonnegative and fit in uint64 microseconds"
        )
    return delay


def build_repository(source, repository, batching_delays_ms=None):
    batching_delays_ms = batching_delays_ms or {}
    for name, (filename, layout, widths, outputs) in MODELS.items():
        model = repository / name
        version = model / "1"
        version.mkdir(parents=True, exist_ok=True)
        copyfile(source / filename, version / "model.onnx")
        inputs = ",\n".join(
            tensor(key, "BOOL" if dtype == "?" else "FP32", shape)
            for key, (shape, dtype) in layout.items()
        )
        shapes = dict(zip(outputs, widths, strict=True))
        if name == "applecider":
            shapes["evidence"] = 8
        results = ",\n".join(
            tensor(key, "FP32", [size]) for key, size in shapes.items()
        )
        delay_ms = batching_delays_ms.get(name)
        batching = ""
        if delay_ms is not None:
            batching = f"""dynamic_batching {{
  max_queue_delay_microseconds: {delay_ms * 1000}
  default_queue_policy {{ max_queue_size: {MAX_IN_FLIGHT} }}
}}
"""
        (model / "config.pbtxt").write_text(f'''name: "{name}"
platform: "onnxruntime_onnx"
max_batch_size: {BATCH_LIMIT}
{batching}input [
{inputs}
]
output [
{results}
]
instance_group [{{ count: 1 kind: KIND_GPU }}]
parameters {{ key: "intra_op_thread_count" value {{ string_value: "1" }} }}
parameters {{ key: "inter_op_thread_count" value {{ string_value: "1" }} }}
optimization {{
  execution_accelerators {{
    gpu_execution_accelerator [
      {{
        name: "cuda"
        parameters {{ key: "cudnn_conv_use_max_workspace" value: "0" }}
        parameters {{ key: "arena_extend_strategy" value: "kSameAsRequested" }}
        parameters {{ key: "use_tf32" value: "0" }}
      }}
    ]
  }}
}}
''')


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=Path("/app/models"))
    parser.add_argument("--repository", type=Path, default=MODEL_REPOSITORY)
    for model in MODELS:
        parser.add_argument(
            f"--{model}-batching-delay-ms",
            type=batching_delay_ms,
            help=f"Enable dynamic batching for {model} with this delay. Omit to disable.",
        )
    args = parser.parse_args()
    delays = {model: getattr(args, f"{model}_batching_delay_ms") for model in MODELS}
    build_repository(args.source, args.repository, delays)
