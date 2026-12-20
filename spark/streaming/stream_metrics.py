"""Échantillonne l'état et le dernier micro-lot d'une requête Spark."""
import json
import os
from datetime import datetime, timezone
from pathlib import Path

DIRECTORY = Path('/opt/project/data/stream_telemetry')


def write_heartbeat(query, stage, active, progress):
    """Publie un fichier atomique sans inclure les données des commandes."""
    try:
        DIRECTORY.mkdir(parents=True, exist_ok=True)
        progress = progress or {}
        record = {
            'stage': stage,
            'observed_at': datetime.now(timezone.utc).isoformat(),
            'active': active,
            'query_id': str(query.id),
            'batch_id': progress.get('batchId'),
            'input_rows': progress.get('numInputRows', 0),
            'duration_ms': (progress.get('durationMs') or {}).get('triggerExecution'),
        }
        temporary = DIRECTORY / (stage + '.tmp')
        temporary.write_text(json.dumps(record), encoding='utf-8')
        os.replace(temporary, DIRECTORY / (stage + '.json'))
    except Exception as exc:
        print(f'Télémétrie {stage} indisponible : {type(exc).__name__}', flush=True)


def await_stream(query, stage, continuous):
    """Attend la fin et émet un signal périodique en mode continu."""
    if not continuous:
        query.awaitTermination()
        return
    progress = None
    try:
        while query.isActive:
            latest = query.lastProgress
            if latest and latest.get('numInputRows', 0) > 0:
                progress = latest
            write_heartbeat(query, stage, True, progress)
            if query.awaitTermination(15):
                break
    finally:
        write_heartbeat(query, stage, False, progress)
