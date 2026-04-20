from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable

from actorflow.observability.events import RuntimeEvent
from actorflow.observability.metrics import InMemoryMetrics


class JsonLineEventExporter:
    def __init__(self, path: str | Path) -> None:
        self._path = Path(path)
        self._path.parent.mkdir(parents=True, exist_ok=True)

    def export(self, events: Iterable[RuntimeEvent]) -> None:
        with self._path.open("a", encoding="utf-8") as fh:
            for event in events:
                fh.write(
                    json.dumps(
                        {
                            "event_type": event.event_type,
                            "actor_id": event.actor_id,
                            "message_id": event.message_id,
                            "message_type": event.message_type,
                            "timestamp_ns": event.timestamp_ns,
                            "details": event.details,
                        },
                        sort_keys=True,
                    )
                    + "\n"
                )


class MetricsSnapshotExporter:
    def snapshot(self, metrics: InMemoryMetrics) -> dict[str, object]:
        return {
            "counters": dict(metrics.counters),
            "timings_ms": {name: list(values) for name, values in metrics.timings_ms.items()},
            "gauges": dict(metrics.gauges),
        }


class PrometheusTextMetricsExporter:
    def export(self, metrics: InMemoryMetrics) -> str:
        lines: list[str] = []
        for name, value in sorted(metrics.counters.items()):
            metric = name.replace('.', '_')
            lines.append(f"# TYPE {metric} counter")
            lines.append(f"{metric} {value}")
        for name, value in sorted(metrics.gauges.items()):
            metric = name.replace('.', '_')
            lines.append(f"# TYPE {metric} gauge")
            lines.append(f"{metric} {value}")
        for name, samples in sorted(metrics.timings_ms.items()):
            metric = name.replace('.', '_')
            if samples:
                avg = sum(samples) / len(samples)
                lines.append(f"# TYPE {metric}_avg gauge")
                lines.append(f"{metric}_avg {avg}")
                lines.append(f"# TYPE {metric}_count gauge")
                lines.append(f"{metric}_count {len(samples)}")
        return "\n".join(lines) + ("\n" if lines else "")


@dataclass(frozen=True, slots=True)
class OTelSpan:
    trace_id: str
    span_id: str
    parent_span_id: str | None
    name: str
    start_time_ns: int
    end_time_ns: int | None = None
    status: str = 'OK'
    attributes: dict[str, Any] | None = None


class OpenTelemetrySpanExporter:
    def export(self, events: Iterable[RuntimeEvent]) -> list[dict[str, Any]]:
        spans: dict[str, OTelSpan] = {}
        for event in events:
            details = event.details or {}
            if event.event_type == 'trace.started':
                span_id = str(details.get('span_id'))
                spans[span_id] = OTelSpan(
                    trace_id=str(details.get('trace_id')),
                    span_id=span_id,
                    parent_span_id=details.get('parent_span_id'),
                    name=event.message_type or 'actorflow.message',
                    start_time_ns=event.timestamp_ns,
                    attributes={
                        'actor.id': event.actor_id,
                        'message.id': event.message_id,
                        'message.type': event.message_type,
                    },
                )
            elif event.event_type in {'trace.finished', 'trace.failed'}:
                trace_id = str(details.get('trace_id')) if details.get('trace_id') is not None else None
                target: OTelSpan | None = None
                for candidate in spans.values():
                    if candidate.trace_id == trace_id and candidate.end_time_ns is None:
                        target = candidate
                if target is None:
                    continue
                spans[target.span_id] = OTelSpan(
                    trace_id=target.trace_id,
                    span_id=target.span_id,
                    parent_span_id=target.parent_span_id,
                    name=target.name,
                    start_time_ns=target.start_time_ns,
                    end_time_ns=event.timestamp_ns,
                    status='ERROR' if event.event_type == 'trace.failed' else 'OK',
                    attributes={**(target.attributes or {}), **({'error.type': details.get('error')} if details.get('error') else {})},
                )
        return [
            {
                'trace_id': span.trace_id,
                'span_id': span.span_id,
                'parent_span_id': span.parent_span_id,
                'name': span.name,
                'start_time_ns': span.start_time_ns,
                'end_time_ns': span.end_time_ns,
                'status': span.status,
                'attributes': span.attributes or {},
            }
            for span in spans.values()
        ]
