# localinfer — a real local model server for conduit's `Own` leg

conduit's gateway has two upstream legs. The rented leg talks to a provider; the
`Own` leg talks to **our own inference**, which is webtrainer / apeiron /
modelfold behind `ai-gateway`. This tool is the smallest real thing that leg can
be pointed at: Qwen2.5-0.5B on candle, served on `servelet`, OpenAI-compatible.

```sh
# one shot, prints the completion and the model's own token counts
cargo run --release -- /home/ctown/models/qwen25-05b "Say hi" 8
# {"text":" to your friends and family with this fun","usage":{"prompt_tokens":2,"completion_tokens":8,...}}

# as a server on the shape conduit speaks
cargo run --release -- --serve /home/ctown/models/qwen25-05b 127.0.0.1:8135

CONDUIT_LOCAL_UPSTREAM=http://127.0.0.1:8135/v1 \
CONDUIT_LOCAL_MODELS=modelfold-local conduit ...
```

`/home/ctown/models/qwen25-05b` is safetensors + `config.json` + `tokenizer.json`,
which is what candle loads; no GGUF and no llama.cpp anywhere in this path.

## Measured

| | |
|---|---|
| load + 8 tokens, cold CLI | 6.45 s wall, 2.9 GiB peak RSS |
| 25 prompt + 4 completion tokens, warm server | ~1.4 s |
| through conduit, resold | 25 in / 4 out → **3 µ$ billable, 0 cost, 3 µ$ margin** |

## Two candle 0.8.4 defects this had to work around, both measured

1. **The KV cache is appended on every `forward` regardless of `seqlen_offset`.**
   Decoding one token at a time with `offset = len-1` therefore fails on the
   second step with `broadcast_add lhs [1,14,25,101] rhs [1,1,25,25]`: the cache
   has grown, the square causal mask (built from `seq_len` alone) has not.
2. **`ModelForCausalLM::clear_kv_cache()` between requests is not enough** —
   within one request each step still appends. The code clears the cache
   *per step* and re-feeds the whole sequence at `offset = 0`. That is O(n²) in
   tokens and completely fine for a 20–64 token reply, and it is the only shape
   the two rules above accept.

Also: `config.json` for Qwen2 does not carry the token ids, so `eos` is read from
`tokenizer_config.json`'s `eos_token` and resolved through the tokenizer.

## Not claimed

Greedy decoding, f32, one generation at a time behind a mutex. This is a working
inference path to prove the `Own` leg end to end; it is not a fast server, and
its throughput numbers would be meaningless beside a batched runtime.
