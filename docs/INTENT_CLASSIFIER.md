# Milvus intent classification

The orchestrator normalizes canonical UUIDs to the literal token `<uuid>`
before requesting the subject resource. MCP embeds the text it receives.
Direct callers should apply the same substitution for comparable scores.
The planner and agents receive the original message.

Use placeholders in `${ERMES_DATA_ROOT}/config-agent/data/finances.json`,
for example `Canvia l'assentament <uuid> a la categoria Regals`.
Run the MCP tool `load_intents` to embed missing examples. It skips existing
subject/text pairs and preserves other rows. It does not remove obsolete examples.

MCP retrieves the nearest examples for each message. The closest example
proposes an intent. Other examples can confirm that proposal or reveal a
close competitor. They cannot promote a different label by majority vote.

```mermaid
flowchart TD
    Q["Embed user message"] --> K["Retrieve top k from Milvus"]
    K --> M{"Clear lead over other intents?"}
    M -->|No| F{"LLM fallback enabled?"}
    M -->|Yes| S{"Strong similarity?"}
    S -->|Yes| A["Return intent to router"]
    S -->|No| C{"Consensus enabled and all checks pass?"}
    C -->|Yes| A
    C -->|No| F
    F -->|Yes| L["LLM intent classifier"]
    F -->|No| R["Conversational handling"]
```

## Configuration

Edit `$ERMES_DATA_ROOT/config-agent/data/intent_classifier.yaml`. MCP reads
this file on each request through the existing read-only intent data mount.
Missing files and omitted fields use these defaults.

```yaml
intent_classifier:
  retrieval:
    top_k: 10
    metric_type: COSINE

  similarity:
    strong_threshold: 0.70
    minimum_threshold: 0.60
    minimum_mean: 0.55
    minimum_margin: 0.03

  consensus:
    enabled: true
    minimum_candidates: 5
    minimum_support: 4
    minimum_ratio: 0.80
    minimum_weighted_ratio: 0.80
    weight_power: 2.0

  fallback:
    enabled: true
```

## Decision rules

1. **Check the margin.** Subtract the best score for a different intent from
   the top score. Reject ties and margins below `minimum_margin`, even for
   strong matches. With no rival, the margin is null and this check passes.
2. **Strong match.** Accept a score at or above `strong_threshold` directly.
3. **Consensus.** Otherwise require consensus to be enabled and every
   minimum below to be met. Include weak hits in the calculations.

| Setting | Measurement |
| --- | --- |
| `minimum_threshold` | Best similarity |
| `minimum_mean` | Average similarity of hits supporting the proposed intent |
| `minimum_candidates` | Total hits returned, even when fewer than `top_k` |
| `minimum_support` | Hits supporting the proposed intent |
| `minimum_ratio` | Support divided by total hits |
| `minimum_weighted_ratio` | Supporting weight divided by total weight |

Each hit weighs `max(score, 0) ** weight_power`. Zero total weight gives a
weighted ratio of zero. For ten hits, the default ratio requires eight votes.
A label must also have a corresponding intent JSON file.

## Example and diagnosis

For “digues els meus assentaments contables de desembre”, the recorded
top score was 0.6785. All ten hits supported `finances`, with mean 0.6063
and both ratios equal to 1. The router accepts the consensus threshold
of 0.60 and proceeds to financial planning.

Look for `Intent classification:` in MCP logs. The subject resource returns
the measurements and a reason such as `strong`, `consensus`, `ambiguous`,
`insufficient_evidence` or `unsupported_intent`. Rejections return
`out_of_scope`. An empty index or failed search returns degraded status.

Disabling fallback skips LLM **intent classification** on rejection or a
degraded response. It still permits conversation. If MCP is unreachable or
the YAML is invalid, the router cannot read that flag and uses its default
LLM fallback.

## Index compatibility

New indexes use the configured metric. For an existing IP index with unit
embeddings, MCP normalizes the query and verifies the returned vector norms
so inner products give cosine scores. Non-unit hits in this mode or a
conflicting metric cause degraded classification. Changing YAML never
rebuilds or deletes an index. Use IP explicitly only for an IP index with
scores calibrated to the configured thresholds.
