# localinfer — apeiron serving the `Own` leg

conduit's gateway has two upstream legs. The rented leg talks to a provider; the
`Own` leg talks to **our own inference** — webtrainer / apeiron / modelfold behind
`ai-gateway`. This is the smallest real thing that leg can be pointed at:
**apeiron on a GGUF**, served on `servelet`, OpenAI-compatible.

No candle, no llama.cpp. `apeiron::engine::loader::Engine` runs the model on the
int8-activation kernel and stops at end-of-turn; `apeiron::format::bpe::Bpe`
tokenizes.

```sh
# one shot
localinfer <model.gguf> <tokenizer.json> "Reply with one word: pong" 6
# {"text":"Pong!","elapsed_ms":1223,"usage":{"prompt_tokens":25,"completion_tokens":3,...},
#  "served_by":"apeiron/q8act-cpu"}

# as a server on the shape conduit speaks
localinfer --serve <model.gguf> <tokenizer.json> 127.0.0.1:8137
CONDUIT_LOCAL_UPSTREAM=http://127.0.0.1:8137/v1 CONDUIT_LOCAL_MODELS=modelfold-local …
```

## Measured, same machine, same prompt, Qwen2.5-0.5B-Instruct

| | apeiron q8act | candle f32 |
|---|---|---|
| peak RSS | **606 MiB** | 2.9 GiB |
| load + reply | **1.49 s** (3 tokens) | 6.45 s (8 tokens) |
| decode | 16.76 tok/s | ~16 tok/s |
| through conduit | 25 in / 3 out → 3 µ$ billable, cost 0, margin 3 | — |

The candle column is kept only as the number that was replaced: the same model,
the same machine, four times the memory and four times the cold start, for no
gain in tokens per second.

## What was a defect worth recording

The candle path needed two workarounds for KV-cache/mask mismatches
(`broadcast_add lhs [1,14,25,101] rhs [1,1,25,25]`). apeiron has neither problem:
`engine.state(n)` reserves the positions, `prefill_state` consumes the prompt,
`next_token_state` advances one token, and the state is per-request by
construction. Deleting candle deleted both workarounds.

## Not claimed

Greedy decoding, one generation at a time behind a mutex, CPU only. It is a
working inference path with real token counts, not a fast server.
