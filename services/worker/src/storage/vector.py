import asyncio
from functools import lru_cache
from typing import List, Sequence

import numpy as np

EMBED_MODEL = "BAAI/bge-small-en-v1.5"
EMBED_DIM = 384


@lru_cache(maxsize=1)
def _model():
    # Lazy: the ONNX model (~130MB) downloads/loads on first use, not at import.
    from fastembed import TextEmbedding
    return TextEmbedding(EMBED_MODEL)


async def generate_embeddings(texts: List[str]) -> List[List[float]]:
    """Batch-embeds passages with local CPU ONNX bge-small (384 dims), off the event loop."""
    if not texts:
        return []
    return await asyncio.to_thread(lambda: [v.tolist() for v in _model().embed(texts)])


async def embed_query(text: str) -> List[float]:
    """Embeds a search query (bge query-side encoding) for k-NN and semantic cache lookups."""
    return await asyncio.to_thread(lambda: next(iter(_model().query_embed(text))).tolist())


def cosine(a: Sequence[float], b: Sequence[float]) -> float:
    a, b = np.asarray(a, dtype=np.float32), np.asarray(b, dtype=np.float32)
    denom = float(np.linalg.norm(a) * np.linalg.norm(b))
    return float(a @ b) / denom if denom else 0.0
