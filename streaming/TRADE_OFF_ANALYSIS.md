# HealthProcessAI — Sprint 1 Empirical Trade-Off Analysis

This report evaluates the two architectural design trade-offs implemented as runtime controls in the Sprint 1 Local Airlock streaming module:

1. **Trade-Off A (`WINDOW_TIME_BASIS`):** `event_time` vs. `ingestion_time` window eviction under out-of-order hospital EHR arrivals.
2. **Trade-Off B (`min_edge_count`):** $k$-threshold rare-edge suppression balancing patient re-identification protection against rare clinical signal retention.

All results were generated deterministically against the live `WindowBuffer` and `Step2PipelineAdapter` (`core/step2_process_mining.py`) using `streaming/benchmark_tradeoffs.py` inside the CPU-only Docker container (`seed=42`).

## 1. Benchmark Setup & Dataset Profile

- **Dataset:** `sepsis_event_log.csv` (public synthetic sepsis event log)
- **Scale:** `1,686` events across `13` patient cases and `53` distinct clinical activities
- **Clinical Time Span:** `2024-01-01T00:00:39` to `2024-01-03T23:37:30` (`71.6` hours)
- **Calibration Note:** Because the full log spans `71.6` hours (shorter than a `72h` window, where zero eviction occurs), the rolling benchmark uses a **24-hour clinical-day sliding window** evaluated across `10` evenly spaced checkpoints (`delay_fraction=15%`, `245` delayed events per run).

**Reproduction command:**
```bash
docker compose exec airlock-api python -m streaming.benchmark_tradeoffs --window-hours 24
```

---

## 2. Trade-Off A: `event_time` vs. `ingestion_time` Under Out-of-Order EHR Delays

Hospital EHR feeds routinely exhibit delayed manual charting and batch-flushed laboratory uploads (Munoz-Gama et al., 2022, D9/C6; Kuruppu Appuhamilage et al., 2025). To test both eviction policies, 15% of events were assigned arrival delays of `2h`, `6h`, `12h`, and `30h` (exceeding the `24h` window) while preserving true clinical timestamps. Each checkpoint was compared against the undelayed clinical ground truth.

| Delay (h) | Time Basis | Immediate Late Drops | Mean Stale Events / Win | Mean Edge Jaccard | Mean Duration MAE (h) | Mean Case Delta |
| :---: | :--- | :---: | :---: | :---: | :---: | :---: |
| 2h | `event_time` | 0 / 245 | 0.9 | 0.591 | 0.141 | +0.00 |
| 2h | `ingestion_time` | 0 / 245 | 6.3 | 0.584 | 0.141 | +0.00 |
| 6h | `event_time` | 0 / 245 | 0.9 | 0.603 | 0.118 | +0.00 |
| 6h | `ingestion_time` | 0 / 245 | 16.0 | 0.582 | 0.128 | +0.00 |
| 12h | `event_time` | 0 / 245 | 0.9 | 0.625 | 0.111 | +0.00 |
| 12h | `ingestion_time` | 0 / 245 | 29.3 | 0.578 | 0.135 | +0.00 |
| **30h** | **`event_time`** | **135 / 245** | **0.6** | **0.675** | **0.096** | **+0.00** |
| **30h** | **`ingestion_time`** | **0 / 245** | **41.7** | **0.590** | **0.161** | **+0.00** |

### Empirical Observations
1. **Temporal Purity vs. Completeness:** Under severe delays (`30h > 24h` window), `event_time` drops `55.1%` (`135 / 245`) of delayed arrivals to preserve an accurate clinical-day window (`0.6` stale events/window, `0.096h` duration MAE). `ingestion_time` prevents all drops (`0 / 245`), but pulls `41.7` stale historical events into the active window, increasing duration MAE by `68%` (`0.161h`) and lowering Edge Jaccard to `0.590`.
2. **Simultaneous-Timestamp Tie-Breaking Artifact:** Even at a `2h` delay with zero drops, Edge Jaccard starts at `0.591`. Inspection of `sepsis_event_log.csv` shows that bundled lab panels (e.g., `Lab_Test_WBC`, `Lab_Test_Lactate`) share identical microsecond timestamps. Because `WindowBuffer._build_frame()` currently breaks ties using arrival sequence (`seq`), delaying a single lab result alters its relative order within a simultaneous batch and generates phantom directly-follows edges. *(Sprint 2 candidate improvement: deterministic lexicographical tie-breaking on `(case, event_ts, activity)` or explicit concurrency handling.)*
3. **Minor Lag in `event_time` Stale Count (`0.6–0.9`):** `WindowBuffer` evicts relative to the latest observed `event_ts` watermark (`anchor_ts`) rather than wall-clock evaluation time (`cp`). When no event arrives right at `cp`, `anchor_ts` trails slightly behind `cp`, retaining `< 1` boundary event per window.

### Recommendation for Sprint 1 Default
- **Default to `WINDOW_TIME_BASIS=event_time`** for clinical pathway monitoring, where distorting real-time ward bottleneck durations with multi-day stale charting is riskier than omitting overdue retrospective updates.
- Retain `WINDOW_TIME_BASIS=ingestion_time` as an opt-in mode for batch-heavy hospital feeds where completeness outweighs strict clinical-day alignment.

---

## 3. Trade-Off B: `min_edge_count` ($k$-Threshold) Privacy-vs-Utility Sweep

Rare transitions in a Directly-Follows Graph (DFG) expose unique patient trajectories to re-identification (Mannhardt et al., 2019), yet infrequent pathways in healthcare can also capture meaningful clinical workarounds or safety deviations (Munoz-Gama et al., 2022, D2 vs. C7). We swept `min_edge_count` across $k \in \{1, 2, 3, 5, 10\}$ on both the latest `24h` operational window and the full `71.6h` log.

| Scope | $k$ | Cases / Events | Retained Edges | Suppressed Edges (%) | Volume Retained (%) | Connected Activities | Matrix Non-Zero |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| Latest 24h Window | 1 | 13 / 686 | 125 | 0 (0.0%) | 673 (100.0%) | 35 / 35 | 125 |
| **Latest 24h Window** | **2** | **13 / 686** | **64** | **61 (48.8%)** | **612 (90.9%)** | **26 / 35** | **64** |
| Latest 24h Window | 3 | 13 / 686 | 43 | 82 (65.6%) | 570 (84.7%) | 25 / 35 | 43 |
| Latest 24h Window | 5 | 13 / 686 | 30 | 95 (76.0%) | 526 (78.2%) | 24 / 35 | 30 |
| Latest 24h Window | 10 | 13 / 686 | 19 | 106 (84.8%) | 454 (67.5%) | 18 / 35 | 19 |
| Full Sepsis Log | 1 | 13 / 1686 | 346 | 0 (0.0%) | 1673 (100.0%) | 53 / 53 | 346 |
| **Full Sepsis Log** | **2** | **13 / 1686** | **174** | **172 (49.7%)** | **1501 (89.7%)** | **50 / 53** | **174** |
| Full Sepsis Log | 3 | 13 / 1686 | 114 | 232 (67.1%) | 1381 (82.5%) | 46 / 53 | 114 |
| Full Sepsis Log | 5 | 13 / 1686 | 66 | 280 (80.9%) | 1218 (72.8%) | 39 / 53 | 66 |
| Full Sepsis Log | 10 | 13 / 1686 | 30 | 316 (91.3%) | 981 (58.6%) | 32 / 53 | 30 |

### Empirical Observations
1. **Clear Pareto Elbow at `k = 2`:** Raising `min_edge_count` from `1` to `2` eliminates **48.8%–49.7%** of unique edges (all singleton transitions attributable to a single patient instance) while preserving **89.7%–90.9%** of total clinical transition volume.
2. **Window-Size Sensitivity (D2 vs. C7):** On the full `71.6h` log, `k = 2` retains `50 / 53` activities (`94.3%`). On the sparser `24h` slice (`686` events), `k = 2` disconnects `9` low-frequency activities (`26 / 35`). Pushing to `k >= 5` erodes clinical fidelity steeply (`27%–41%` volume loss on the full log).
3. **Zero Matrix Leakage Verified:** Across every threshold, `Matrix Non-Zero` equals `Retained Edges` (`125 -> 64 -> 43 -> 30 -> 19` and `346 -> 174 -> 114 -> 66 -> 30`), confirming suppressed transitions cannot leak via `process_matrix`.

### Honest Privacy Boundary & Limitations
- **`min_edge_count` is a structural safeguard, not formal Differential Privacy:** Suppressing count-1 edges prevents naive singleton trajectory disclosure, but does not provide $(\epsilon, \delta)$-differential privacy guarantees against differencing attacks across overlapping sliding windows or repeat patient admissions (Mannhardt et al., 2019).
- **Performance Duration Egress:** As noted by Mannhardt et al. (2019), formal privacy accounting for continuous transition durations (`dfg_performance_hours`) and cross-window privacy budgets requires a dedicated privacy engine (candidate Tier 2 upgrade).

### Recommendation for Sprint 1 Default
- Keep **`MIN_EDGE_COUNT=2`** as the recommended default for external/LLM-facing egress (suppressing ~50% of singleton edges at ~10% volume cost), while preserving `min_edge_count=1` via query parameter for trusted, in-hospital exploratory debugging when rare clinical workarounds (D2) must be inspected.