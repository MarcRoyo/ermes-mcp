# Milvus intent classification

This legacy resource remains available for direct callers and index
maintenance. Normal conversations use cached lexical retrieval in the
orchestrator. MCP still supplies domain definitions. The embedding model and
Milvus client initialize lazily on explicit use. The settings below only
affect the legacy interface. To reproduce historical lookups, replace
canonical UUIDs with the literal token `<uuid>` before encoding the request.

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
    M -->|No| F["Return out_of_scope"]
    M -->|Yes| S{"Strong similarity?"}
    S -->|Yes| A["Return accepted subject"]
    S -->|No| C{"Consensus enabled and all checks pass?"}
    C -->|Yes| A
    C -->|No| F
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
and both ratios equal to 1. This example passes the historical consensus threshold of 0.60.

Look for `Intent classification:` in MCP logs. The subject resource returns
the measurements and a reason such as `strong`, `consensus`, `ambiguous`,
`insufficient_evidence` or `unsupported_intent`. Rejections return
`out_of_scope`. An empty index or failed search returns degraded status.

The fallback flag remains response metadata for legacy callers. It has no
effect on the current Planner.

## Index compatibility

New indexes use the configured metric. For an existing IP index with unit
embeddings, MCP normalizes the query and verifies the returned vector norms
so inner products give cosine scores. Non-unit hits in this mode or a
conflicting metric cause degraded classification. Changing YAML never
rebuilds or deletes an index. Use IP explicitly only for an IP index with
scores calibrated to the configured thresholds.
