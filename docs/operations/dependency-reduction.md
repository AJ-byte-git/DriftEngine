# Dependency Reduction — sentence-transformers Removal

**Project:** Autonomous Schema Drift & ETL Migration Engine  
**Date:** 2026-09-20  
**Change Type:** Dependency optimization  

---

> A record of a change made on 2026-09-20. The embedding model is now `gemini-embedding-001`.

## Summary

`sentence-transformers` was removed from `requirements.txt` and the local embedding fallback was removed from `app/semantic/embeddings.py`. This reduced the Docker build download size by **~98%**, from approximately **2.5 GB to 43 MB**.

---

## Why sentence-transformers Was There

The project uses Gemini `text-embedding-004` (external API) as the primary embedding provider. `sentence-transformers` was included solely as a **local fallback** — it would only activate if the Gemini API call failed at runtime. Under normal operation it was never loaded or used.

The fallback model was `all-MiniLM-L6-v2` (384-dim vectors, zero-padded to 768 to match the pgvector column).

---

## The Problem

`sentence-transformers` has a mandatory dependency on `torch` (PyTorch). On **Linux x86_64**, PyTorch's PyPI wheel hardcodes 11 NVIDIA CUDA libraries as required dependencies — regardless of whether a GPU exists on the machine. These are not optional extras; they are declared in PyTorch's `requires_dist` metadata and pip installs them unconditionally.

**Packages that were pulled in:**

| Package | Approximate Size |
|---|---|
| `torch` wheel (Linux x86_64) | ~797 MB |
| `nvidia-cudnn-cu12` | ~570 MB |
| `nvidia-cublas-cu12` | ~400 MB |
| `nvidia-cusparse-cu12` | ~180 MB |
| `nvidia-cufft-cu12` | ~120 MB |
| `nvidia-nccl-cu12` | ~120 MB |
| `nvidia-cusolver-cu12` | ~110 MB |
| `triton` | ~100 MB |
| `nvidia-cuda-nvrtc-cu12` | ~23 MB |
| `nvidia-cuda-cupti-cu12` | ~12 MB |
| `nvidia-curand-cu12` | ~3 MB |
| `nvidia-cuda-runtime-cu12` + `nvidia-nvtx-cu12` | ~2 MB |
| `sentence-transformers` itself | ~245 KB |
| `transformers`, `tokenizers`, `safetensors`, `scikit-learn`, `scipy`, `numpy`, `Pillow` | ~75 MB |
| **Total (fallback stack)** | **~2.5 GB** |

The project Dockerfile uses `--no-cache-dir`, so every build re-downloads the entire stack from scratch.

---

## The Decision

Since:
- The fallback only activates when Gemini's embedding API is unreachable
- The project uses Gemini as primary for all LLM and embedding calls
- The CUDA libraries provide zero value on a CPU-only Docker container
- Downtime tolerance for embedding failures is acceptable (the graph raises `EmbeddingUnavailableError` which is already handled gracefully)

The decision was made to **remove the fallback entirely** rather than keep ~2.5 GB of dependencies for a rarely-used code path.

---

## Files Changed

### `requirements.txt`
- Removed: `sentence-transformers==3.1.1`

### `app/semantic/embeddings.py`
- Removed: `_LOCAL_MODEL_NAME` constant
- Removed: `_get_local_model()` function (lazy-loaded `SentenceTransformer` singleton)
- Removed: `_embed_local()` async function
- Removed: `lru_cache` import
- Updated: `embed()` now calls Gemini only; raises `EmbeddingUnavailableError` directly on API failure
- Updated: module docstring and inline comments to reflect single-provider design
- Public interface **unchanged**: `embed(text) -> tuple[list[float], str]` still returns `(vector, "gemini")`

---

## Size Comparison

| Metric | Before | After |
|---|---|---|
| Total build download | ~2.5 GB | ~43 MB |
| NVIDIA packages | ~1.6 GB | 0 |
| `torch` wheel | ~797 MB | 0 |
| All other dependencies | ~43 MB | ~43 MB |
| **Reduction** | | **~98%** |

---

## Current Embedding Behaviour

```
embed(text) called
    │
    └─► Gemini text-embedding-004 (external API)
            │
            ├─► SUCCESS → returns (vector[768], "gemini")
            │
            └─► FAILURE → raises EmbeddingUnavailableError
                            └─► caught by semantic_node.py
                                └─► returns empty RAG context
                                    (LLM still called, without RAG examples)
```

The `EmbeddingUnavailableError` degradation path was already implemented in `app/graph/nodes/semantic_node.py` — the system continues without RAG context rather than failing the entire ingestion request.

---

## For Contributors

- Do **not** re-add `sentence-transformers` or `torch` to `requirements.txt` without discussing it first
- Do **not** add a local embedding fallback back to `app/semantic/embeddings.py` without discussing it first
- The `EmbeddingUnavailableError` class remains in `embeddings.py` and its contract is unchanged — callers handle it the same way
- The `embedding_model_used` field in `SemanticContext` and vector memory metadata will always be `"gemini"` going forward
- If a fallback is ever needed again, use the **CPU-only torch index** to avoid NVIDIA bloat:
  ```
  pip install torch --index-url https://download.pytorch.org/whl/cpu
  ```
  This brings torch down to ~200 MB with zero NVIDIA packages.
