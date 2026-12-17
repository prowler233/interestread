"""本地 BGE-M3 编码：标题/摘要的稠密与稀疏词权重向量，只在本机推理。

不联网、不调用 API；由 Workflow 的主题语义筛选自动使用。
"""
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
import threading

_INFERENCE_LOCK = threading.Lock()


@dataclass(frozen=True)
class ModelBundle:
    tokenizer: object
    session: object
    input_names: tuple[str, ...]
    output_names: tuple[str, ...]
    version: str
    unused_token_ids: frozenset[int]


@dataclass(frozen=True)
class HybridVector:
    """BGE-M3 同一次前向得到的稠密向量（已 L2 归一化）与稀疏词权重。"""
    dense: tuple[float, ...]
    sparse: dict[int, float]


@lru_cache(maxsize=2)
def _load_bundle(model_path: str, tokenizer_path: str, threads: int, version: str):
    import onnxruntime as ort
    from tokenizers import Tokenizer

    tokenizer = Tokenizer.from_file(tokenizer_path)
    tokenizer.enable_truncation(max_length=512)
    tokenizer.enable_padding()
    options = ort.SessionOptions()
    options.intra_op_num_threads = int(threads)
    options.inter_op_num_threads = 1
    options.execution_mode = ort.ExecutionMode.ORT_SEQUENTIAL
    session = ort.InferenceSession(model_path, options, providers=["CPUExecutionProvider"])
    unused = {tokenizer.token_to_id(token) for token in
              ("<s>", "</s>", "<pad>", "<unk>", "<mask>")}
    unused.discard(None)
    return ModelBundle(
        tokenizer=tokenizer, session=session,
        input_names=tuple(item.name for item in session.get_inputs()),
        output_names=tuple(item.name for item in session.get_outputs()),
        version=version, unused_token_ids=frozenset(unused),
    )


def available(settings) -> bool:
    return (Path(getattr(settings, "embedding_model_path", "")).is_file()
            and Path(getattr(settings, "embedding_tokenizer_path", "")).is_file())


def dense_cosine(left, right) -> float:
    return sum(a * b for a, b in zip(left, right, strict=False))


def sparse_cosine(left: dict[int, float], right: dict[int, float]) -> float:
    """稀疏词权重向量的余弦相似度，归一化到 [0, 1]。"""
    if not left or not right:
        return 0.0
    if len(left) > len(right):
        left, right = right, left
    dot = sum(weight * right.get(token_id, 0.0) for token_id, weight in left.items())
    if dot <= 0:
        return 0.0
    left_norm = sum(weight * weight for weight in left.values()) ** 0.5
    right_norm = sum(weight * weight for weight in right.values()) ** 0.5
    return max(0.0, min(1.0, dot / max(left_norm * right_norm, 1e-9)))


def hybrid_similarity(candidate: HybridVector, prototype: HybridVector, *,
                      dense_weight: float, sparse_weight: float) -> float:
    """稠密余弦线性映射到 [0,1] 后与稀疏余弦按权重融合。"""
    total = float(dense_weight) + float(sparse_weight)
    if total <= 0:
        raise ValueError("稠密与稀疏权重之和必须大于 0")
    dense = max(0.0, min(1.0, (dense_cosine(candidate.dense, prototype.dense) + 1.0) / 2.0))
    sparse = sparse_cosine(candidate.sparse, prototype.sparse)
    return (dense_weight * dense + sparse_weight * sparse) / total


class LocalEmbedder:
    """BGE-M3 ONNX：同一次前向返回 L2 归一化的稠密向量和稀疏词权重向量。"""

    def __init__(self, settings):
        self.model_path = str(settings.embedding_model_path)
        self.tokenizer_path = str(settings.embedding_tokenizer_path)
        self.version = str(getattr(settings, "embedding_model_version", "bge-m3-int8-v1"))
        self.threads = int(getattr(settings, "embedding_onnx_threads", 2))

    def encode_hybrid(self, texts) -> list[HybridVector]:
        texts = list(texts)
        if not texts:
            return []
        import numpy as np

        bundle = _load_bundle(self.model_path, self.tokenizer_path, self.threads, self.version)
        dense_name = next((name for name in bundle.output_names if "dense" in name.lower()),
                          bundle.output_names[0])
        sparse_name = next((name for name in bundle.output_names if "sparse" in name.lower()), None)
        output_names = [dense_name, *(name for name in [sparse_name] if name)]
        result = []
        for start in range(0, len(texts), 16):
            batch = texts[start:start + 16]
            encoded = bundle.tokenizer.encode_batch(batch)
            arrays = {
                "input_ids": np.asarray([item.ids for item in encoded], dtype=np.int64),
                "attention_mask": np.asarray([item.attention_mask for item in encoded], dtype=np.int64),
                "token_type_ids": np.asarray([item.type_ids for item in encoded], dtype=np.int64),
            }
            inputs = {name: arrays[name] for name in bundle.input_names if name in arrays}
            with _INFERENCE_LOCK:
                outputs = bundle.session.run(output_names, inputs)
            dense_values = np.asarray(outputs[0], dtype=np.float32)
            dense_values = dense_values / np.maximum(
                np.linalg.norm(dense_values, axis=1, keepdims=True), 1e-9)
            sparse_values = None
            if sparse_name is not None:
                sparse_values = np.asarray(outputs[1], dtype=np.float32)
                if sparse_values.ndim == 3:
                    sparse_values = sparse_values.squeeze(-1)
            for row_index, encoding in enumerate(encoded):
                sparse = {}
                if sparse_values is not None:
                    for token_id, weight in zip(encoding.ids,
                                                sparse_values[row_index].tolist(), strict=True):
                        token_id = int(token_id)
                        weight = float(weight)
                        if (token_id in bundle.unused_token_ids or weight <= 0
                                or weight <= sparse.get(token_id, 0.0)):
                            continue
                        sparse[token_id] = weight
                result.append(HybridVector(
                    dense=tuple(float(value) for value in dense_values[row_index].tolist()),
                    sparse=sparse,
                ))
        return result

    def encode(self, texts) -> list[list[float]]:
        """兼容旧的稠密向量调用。"""
        return [list(vector.dense) for vector in self.encode_hybrid(texts)]
