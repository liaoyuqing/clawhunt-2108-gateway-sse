# on_chunk hook interface

The gateway exposes a single transformation seam so a follow-up ticket can add
de-redaction / restore logic without touching the relay loop.

```python
OnChunk = Callable[[bytes], "bytes | Awaitable[bytes]"]
```

- **Input**: one upstream SSE frame as raw `bytes` (already a `data: {...}\n\n`
  block). The hook runs on every content chunk, immediately before the chunk is
  handed to the HTTP layer.
- **Output**: a `bytes` frame (sync return) or an awaitable resolving to one
  (`async def` hook). Returning the input unchanged is the default behaviour.
- **Default**: `_identity` — pass-through, i.e. this gateway only relays.
- **Error frames and `[DONE]` bypass the hook**: it only sees vendor content
  chunks, so a future redactor never has to parse terminal frames.
- **Wiring**: `build_app(..., on_chunk=my_hook)` or
  `SSEGateway(..., on_chunk=my_hook)`.

Example (masked-token restore stub):

```python
def restore(chunk: bytes) -> bytes:
    return chunk.replace(b"<MASK>", b"REDACTED")
```

See `tests/test_on_chunk_hook.py` for identity, sync-transform and async-transform
cases exercised through the real ASGI app.

