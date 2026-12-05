"""Run bookkeeping in etl.run and quarantine rows in etl.rejected_record.

Run rows are written on their own connection in autocommit mode, so a run that
fails and rolls back its data still leaves a 'failed' record behind.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field

import psycopg


@dataclass
class RunCounts:
    read: int = 0
    written: int = 0
    rejected: int = 0
    warnings: list[str] = field(default_factory=list)


def start_run(conninfo: str, pipeline: str, step: str, source_code: str, parameters: dict) -> int:
    with psycopg.connect(conninfo, autocommit=True) as conn:
        row = conn.execute(
            """INSERT INTO etl.run (pipeline, step, source_code, parameters)
               VALUES (%s, %s, %s, %s) RETURNING run_id""",
            (pipeline, step, source_code, json.dumps(parameters)),
        ).fetchone()
    return row[0]


def finish_run(conninfo: str, run_id: int, status: str, counts: RunCounts, error_message: str | None = None) -> None:
    with psycopg.connect(conninfo, autocommit=True) as conn:
        conn.execute(
            """UPDATE etl.run
                  SET finished_at = now(), status = %s, records_read = %s, records_written = %s,
                      records_rejected = %s, error_message = %s,
                      parameters = parameters || jsonb_build_object('warnings', %s::jsonb)
                WHERE run_id = %s""",
            (status, counts.read, counts.written, counts.rejected, error_message,
             json.dumps(counts.warnings), run_id),
        )


def quarantine(conn: psycopg.Connection, run_id: int, target_table: str, source_code: str,
               source_ref: str, reason_code: str, reason_detail: str, payload: dict) -> None:
    conn.execute(
        """INSERT INTO etl.rejected_record
               (run_id, target_table, source_code, source_ref, reason_code, reason_detail, payload)
           VALUES (%s, %s, %s, %s, %s, %s, %s)""",
        (run_id, target_table, source_code, source_ref, reason_code, reason_detail, json.dumps(payload)),
    )
