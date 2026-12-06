"""Reproducible empirical trade-off benchmarks for HealthProcessAI Sprint 1.

Evaluates:
  1. Trade-off A: event_time vs. ingestion_time windowing under simulated out-of-order EHR delays.
  2. Trade-off B: min_edge_count (k-threshold) privacy suppression vs. clinical utility retention.
"""

from __future__ import annotations

import argparse
import random
import logging
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Sequence, Tuple

from streaming.pipeline_adapter import Step2PipelineAdapter
from streaming.replayer import load_projected_events
from streaming.schemas import EventPayload
from streaming.window_buffer import WindowBuffer, WindowConfig, _to_utc_naive


@dataclass(frozen=True)
class ScheduledEvent:
    payload: EventPayload
    event_ts: datetime
    ingest_ts: datetime
    delayed: bool


def _load_validated_events(csv_path: str) -> List[Tuple[EventPayload, datetime]]:
    raw = load_projected_events(csv_path, chronological=True)
    validated: List[Tuple[EventPayload, datetime]] = []
    for row in raw:
        payload = EventPayload.model_validate(row)
        validated.append((payload, _to_utc_naive(payload.timestamp)))
    validated.sort(key=lambda item: item[1])
    return validated


def _build_checkpoints(
    t_min: datetime,
    t_max: datetime,
    window_size: timedelta,
    num_checkpoints: int,
) -> List[datetime]:
    first_cp = t_min + window_size
    if first_cp >= t_max or num_checkpoints <= 1:
        return [t_max]
    span_seconds = (t_max - first_cp).total_seconds()
    return [
        first_cp + timedelta(seconds=span_seconds * i / (num_checkpoints - 1))
        for i in range(num_checkpoints)
    ]


def _jaccard(edges_a: set[str], edges_b: set[str]) -> float:
    union = edges_a | edges_b
    if not union:
        return 1.0
    return len(edges_a & edges_b) / len(union)


def _duration_mae_hours(
    perf_a: Dict[str, float], perf_b: Dict[str, float]
) -> Optional[float]:
    shared = set(perf_a.keys()) & set(perf_b.keys())
    if not shared:
        return None
    return sum(abs(perf_a[e] - perf_b[e]) for e in shared) / len(shared)


def _simulate_delayed_stream(
    events: Sequence[Tuple[EventPayload, datetime]],
    delay_hours: float,
    delay_fraction: float,
    seed: int,
) -> List[ScheduledEvent]:
    rng = random.Random(seed)
    delay_delta = timedelta(hours=delay_hours)
    scheduled: List[ScheduledEvent] = []
    for payload, event_ts in events:
        is_delayed = delay_hours > 0 and (rng.random() < delay_fraction)
        ingest_ts = event_ts + delay_delta if is_delayed else event_ts
        scheduled.append(
            ScheduledEvent(
                payload=payload,
                event_ts=event_ts,
                ingest_ts=ingest_ts,
                delayed=is_delayed,
            )
        )
    # Real-world arrival order at the airlock is ingestion time
    scheduled.sort(key=lambda item: (item.ingest_ts, item.event_ts))
    return scheduled


def run_tradeoff_a(
    events: Sequence[Tuple[EventPayload, datetime]],
    window_hours: int = 24,
    delay_hours_list: Sequence[float] = (2.0, 6.0, 12.0, 30.0),
    delay_fraction: float = 0.15,
    num_checkpoints: int = 10,
    seed: int = 42,
) -> List[Dict[str, object]]:
    """Compare event_time vs. ingestion_time across simulated out-of-order arrival delays."""
    window_size = timedelta(hours=window_hours)
    adapter = Step2PipelineAdapter()

    t_min = events[0][1]
    t_max = events[-1][1]
    checkpoints = _build_checkpoints(t_min, t_max, window_size, num_checkpoints)

    # Pre-compute clean undelayed clinical ground truth at each checkpoint
    clean_buf = WindowBuffer(
        WindowConfig(mode="sliding", time_basis="event_time", window_size=window_size)
    )
    clean_snapshots = []
    clean_idx = 0
    for cp in checkpoints:
        while clean_idx < len(events) and events[clean_idx][1] <= cp:
            payload, ev_ts = events[clean_idx]
            clean_buf.add_event(payload, received_at=ev_ts)
            clean_idx += 1
        frame = clean_buf.snapshot()
        clean_snapshots.append(adapter.evaluate_window(frame, min_edge_count=1))

    results: List[Dict[str, object]] = []
    for delay_h in delay_hours_list:
        stream = _simulate_delayed_stream(
            events=events,
            delay_hours=delay_h,
            delay_fraction=delay_fraction,
            seed=seed,
        )
        total_delayed = sum(1 for item in stream if item.delayed)

        for basis in ("event_time", "ingestion_time"):
            buf = WindowBuffer(
                WindowConfig(mode="sliding", time_basis=basis, window_size=window_size)
            )
            anchor_ts: Optional[datetime] = None
            immediate_drops = 0

            jaccards: List[float] = []
            maes: List[float] = []
            stale_counts: List[int] = []
            case_deltas: List[int] = []

            idx = 0
            for cp, gt_resp in zip(checkpoints, clean_snapshots):
                while idx < len(stream) and stream[idx].ingest_ts <= cp:
                    ev = stream[idx]
                    basis_dt = ev.event_ts if basis == "event_time" else ev.ingest_ts
                    if anchor_ts is None or basis_dt > anchor_ts:
                        anchor_ts = basis_dt
                    if basis_dt < (anchor_ts - window_size):
                        immediate_drops += 1
                    buf.add_event(ev.payload, received_at=ev.ingest_ts)
                    idx += 1

                frame = buf.snapshot()
                resp = adapter.evaluate_window(frame, min_edge_count=1)

                clinical_cutoff = cp - window_size
                if not frame.df.empty:
                    stale = int((frame.df["timestamp"] < clinical_cutoff).sum())
                else:
                    stale = 0
                stale_counts.append(stale)

                jaccards.append(
                    _jaccard(set(gt_resp.dfg_frequency.keys()), set(resp.dfg_frequency.keys()))
                )
                mae = _duration_mae_hours(
                    gt_resp.dfg_performance_hours, resp.dfg_performance_hours
                )
                if mae is not None:
                    maes.append(mae)
                case_deltas.append(resp.metrics.num_cases - gt_resp.metrics.num_cases)

            # Drain remaining events past t_max to capture full-stream late drops
            while idx < len(stream):
                ev = stream[idx]
                basis_dt = ev.event_ts if basis == "event_time" else ev.ingest_ts
                if anchor_ts is None or basis_dt > anchor_ts:
                    anchor_ts = basis_dt
                if basis_dt < (anchor_ts - window_size):
                    immediate_drops += 1
                buf.add_event(ev.payload, received_at=ev.ingest_ts)
                idx += 1

            results.append(
                {
                    "delay_hours": delay_h,
                    "delayed_events": total_delayed,
                    "time_basis": basis,
                    "immediate_drops": immediate_drops,
                    "mean_stale_events": sum(stale_counts) / len(stale_counts),
                    "mean_edge_jaccard": sum(jaccards) / len(jaccards),
                    "mean_perf_mae_hours": (sum(maes) / len(maes)) if maes else None,
                    "mean_case_delta": sum(case_deltas) / len(case_deltas),
                }
            )

    return results


def _sweep_frame_k(
    frame_label: str,
    buffer: WindowBuffer,
    k_values: Sequence[int],
) -> List[Dict[str, object]]:
    adapter = Step2PipelineAdapter()
    frame = buffer.snapshot()
    baseline = adapter.evaluate_window(frame, min_edge_count=1)

    total_edges_k1 = len(baseline.dfg_frequency)
    total_volume_k1 = sum(baseline.dfg_frequency.values())
    total_activities_k1 = baseline.metrics.num_activities

    rows: List[Dict[str, object]] = []
    for k in k_values:
        resp = adapter.evaluate_window(frame, min_edge_count=k)
        retained_edges = len(resp.dfg_frequency)
        retained_volume = sum(resp.dfg_frequency.values())

        connected_acts: set[str] = set()
        for edge in resp.dfg_frequency:
            src, dst = edge.split(" -> ", 1)
            connected_acts.add(src)
            connected_acts.add(dst)

        matrix_nonzero = sum(
            1
            for row_map in resp.process_matrix.values()
            for val in row_map.values()
            if val > 0
        )

        rows.append(
            {
                "scope": frame_label,
                "k": k,
                "cases": resp.metrics.num_cases,
                "events": resp.metrics.total_events,
                "retained_edges": retained_edges,
                "suppressed_edges": resp.suppressed_edges,
                "suppressed_edges_pct": (
                    (resp.suppressed_edges / total_edges_k1 * 100.0)
                    if total_edges_k1
                    else 0.0
                ),
                "retained_volume": retained_volume,
                "volume_retained_pct": (
                    (retained_volume / total_volume_k1 * 100.0)
                    if total_volume_k1
                    else 0.0
                ),
                "connected_activities": len(connected_acts),
                "total_activities": total_activities_k1,
                "matrix_nonzero_cells": matrix_nonzero,
            }
        )
    return rows


def run_tradeoff_b(
    events: Sequence[Tuple[EventPayload, datetime]],
    window_hours: int = 72,
    k_values: Sequence[int] = (1, 2, 3, 5, 10),
) -> List[Dict[str, object]]:
    """Sweep min_edge_count (k) across both the latest sliding window and the full log."""
    rows: List[Dict[str, object]] = []

    # 1. Latest operational sliding window (default 72h)
    win_buf = WindowBuffer(
        WindowConfig(
            mode="sliding",
            time_basis="event_time",
            window_size=timedelta(hours=window_hours),
        )
    )
    for payload, ev_ts in events:
        win_buf.add_event(payload, received_at=ev_ts)
    rows.extend(_sweep_frame_k(f"Latest {window_hours}h Window", win_buf, k_values))

    # 2. Full event log
    span_hours = max(
        1, int((events[-1][1] - events[0][1]).total_seconds() // 3600) + 24
    )
    full_buf = WindowBuffer(
        WindowConfig(
            mode="sliding",
            time_basis="event_time",
            window_size=timedelta(hours=span_hours),
            max_buffer_events=max(100_000, len(events) + 10),
        )
    )
    for payload, ev_ts in events:
        full_buf.add_event(payload, received_at=ev_ts)
    rows.extend(_sweep_frame_k("Full Sepsis Log", full_buf, k_values))

    return rows


def format_markdown_report(
    csv_path: str,
    events: Sequence[Tuple[EventPayload, datetime]],
    window_hours: int,
    delay_fraction: float,
    num_checkpoints: int,
    seed: int,
    results_a: Sequence[Dict[str, object]],
    results_b: Sequence[Dict[str, object]],
) -> str:
    t_min = events[0][1]
    t_max = events[-1][1]
    span_hours = (t_max - t_min).total_seconds() / 3600.0
    unique_cases = len({p.case for p, _ in events})
    unique_acts = len({p.activity for p, _ in events})

    lines: List[str] = [
        "# Sprint 1 Empirical Trade-Off Benchmark Output",
        "",
        "## Dataset Profile",
        f"- **Source CSV:** `{csv_path}`",
        f"- **Events / Cases / Activities:** `{len(events)}` / `{unique_cases}` / `{unique_acts}`",
        f"- **Clinical Time Span:** `{t_min.isoformat()}` -> `{t_max.isoformat()}` (`{span_hours:.1f}` hours)",
        f"- **Config:** `window_hours={window_hours}`, `delay_fraction={delay_fraction:.0%}`, `checkpoints={num_checkpoints}`, `seed={seed}`",
        "",
        "## Experiment A: `event_time` vs. `ingestion_time` Under Simulated EHR Delays",
        "",
        "| Delay (h) | Time Basis | Immediate Late Drops | Mean Stale Events/Win | Mean Edge Jaccard | Mean Duration MAE (h) | Mean Case Delta |",
        "| :---: | :--- | :---: | :---: | :---: | :---: | :---: |",
    ]

    for r in results_a:
        mae_str = (
            f"{r['mean_perf_mae_hours']:.3f}"
            if r["mean_perf_mae_hours"] is not None
            else "N/A"
        )
        lines.append(
            f"| {r['delay_hours']:.0f}h | `{r['time_basis']}` | {r['immediate_drops']} / {r['delayed_events']} "
            f"| {r['mean_stale_events']:.1f} | {r['mean_edge_jaccard']:.3f} | {mae_str} | {r['mean_case_delta']:+.2f} |"
        )

    lines.extend(
        [
            "",
            "## Experiment B: `min_edge_count` ($k$-Threshold) Privacy-vs-Utility Sweep",
            "",
            "| Scope | $k$ | Cases / Events | Retained Edges | Suppressed Edges (%) | Volume Retained (%) | Connected Activities | Matrix Non-Zero |",
            "| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: |",
        ]
    )

    for r in results_b:
        lines.append(
            f"| {r['scope']} | {r['k']} | {r['cases']} / {r['events']} | {r['retained_edges']} "
            f"| {r['suppressed_edges']} ({r['suppressed_edges_pct']:.1f}%) "
            f"| {r['retained_volume']} ({r['volume_retained_pct']:.1f}%) "
            f"| {r['connected_activities']} / {r['total_activities']} | {r['matrix_nonzero_cells']} |"
        )

    return "\n".join(lines)


def main() -> None:
    logging.getLogger("core.step2_process_mining").setLevel(logging.WARNING)
    parser = argparse.ArgumentParser(
        description="Run reproducible Sprint 1 empirical trade-off benchmarks."
    )
    parser.add_argument("--csv", default="sepsis_event_log.csv")
    parser.add_argument("--window-hours", type=int, default=24)
    parser.add_argument("--delay-fraction", type=float, default=0.15)
    parser.add_argument("--checkpoints", type=int, default=10)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    events = _load_validated_events(args.csv)
    results_a = run_tradeoff_a(
        events=events,
        window_hours=args.window_hours,
        delay_fraction=args.delay_fraction,
        num_checkpoints=args.checkpoints,
        seed=args.seed,
    )
    results_b = run_tradeoff_b(
        events=events,
        window_hours=args.window_hours,
    )
    print(
        format_markdown_report(
            csv_path=args.csv,
            events=events,
            window_hours=args.window_hours,
            delay_fraction=args.delay_fraction,
            num_checkpoints=args.checkpoints,
            seed=args.seed,
            results_a=results_a,
            results_b=results_b,
        )
    )


if __name__ == "__main__":
    main()