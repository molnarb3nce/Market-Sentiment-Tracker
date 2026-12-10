"""Generate nifi/mst_flow.json, a NiFi 2.x flow definition for the pipeline.

Import: in the NiFi UI drag a Process Group onto the canvas, click the upload
icon in the dialog and choose mst_flow.json. Regenerate after editing:
    python nifi/build_flow.py

Layout (one process group):
- Daily chain (CRON 23:30 New York, after the close and after Alpaca's evening
  batch): prices -> alpaca -> attention -> sentiment -> dwh.
- History chain (run on demand: right-click the trigger, "Run Once"):
  hf -> attention (full backfill from 2021) -> sentiment -> dwh -> ml -> analysis.

Each step is an ExecuteStreamCommand running `python -m mst_pipeline <step>`.
Exit 0 goes to the next step. A non-zero exit is routed on execution.status:
1 (partial: data loaded, records quarantined or a DQ error check failed) logs a
warning and continues; anything else is retried up to 3 times, 10 minutes
apart, then logged as an error and stopped. The Python steps are idempotent, so
a retry cannot double-load data.

Identifiers are derived from names, so regenerating gives the same file.
"""

from __future__ import annotations

import json
import uuid
from pathlib import Path

NIFI_VERSION = "2.13.0"
PYTHON = "/opt/mst-venv/bin/python"
WORKDIR = "/opt/mst/pipeline"
OUT = Path(__file__).with_name("mst_flow.json")
NS = uuid.UUID("6f1c8e1a-3d4b-4f5e-9a7b-2c1d0e9f8a7b")
GROUP_ID = str(uuid.uuid5(NS, "group"))
BUNDLE = {"group": "org.apache.nifi", "artifact": "nifi-standard-nar", "version": NIFI_VERSION}
STD = "org.apache.nifi.processors.standard."

processors: list[dict] = []
connections: list[dict] = []
labels: list[dict] = []


def _id(name: str) -> str:
    return str(uuid.uuid5(NS, name))


def processor(name: str, kind: str, x: float, y: float, properties: dict, auto_terminate=(),
              schedule=("TIMER_DRIVEN", "0 sec"), penalty="30 sec", state="ENABLED",
              execution_node="ALL") -> str:
    pid = _id(name)
    processors.append({
        "identifier": pid, "instanceIdentifier": pid, "name": name, "comments": "",
        "position": {"x": x, "y": y}, "type": STD + kind, "bundle": BUNDLE,
        "properties": properties, "propertyDescriptors": {}, "style": {},
        "schedulingStrategy": schedule[0], "schedulingPeriod": schedule[1], "executionNode": execution_node,
        "penaltyDuration": penalty, "yieldDuration": "1 sec", "bulletinLevel": "WARN",
        "runDurationMillis": 0, "concurrentlySchedulableTaskCount": 1,
        "autoTerminatedRelationships": list(auto_terminate), "scheduledState": state,
        "retryCount": 10, "retriedRelationships": [], "backoffMechanism": "PENALIZE_FLOWFILE",
        "maxBackoffPeriod": "10 mins", "componentType": "PROCESSOR", "groupIdentifier": GROUP_ID,
    })
    return pid


def connect(src: str, dst: str, relationships: list[str]) -> None:
    by_id = {p["identifier"]: p["name"] for p in processors}
    cid = _id(f"{src}->{dst}:{','.join(relationships)}")
    connections.append({
        "identifier": cid, "instanceIdentifier": cid, "name": "",
        "source": {"id": src, "type": "PROCESSOR", "groupId": GROUP_ID, "name": by_id[src]},
        "destination": {"id": dst, "type": "PROCESSOR", "groupId": GROUP_ID, "name": by_id[dst]},
        "labelIndex": 1, "zIndex": 0, "selectedRelationships": relationships,
        "backPressureObjectThreshold": 100, "backPressureDataSizeThreshold": "100 MB",
        "flowFileExpiration": "0 sec", "prioritizers": [], "bends": [],
        "loadBalanceStrategy": "DO_NOT_LOAD_BALANCE", "partitioningAttribute": "",
        "loadBalanceCompression": "DO_NOT_COMPRESS", "componentType": "CONNECTION",
        "groupIdentifier": GROUP_ID,
    })


def step(chain: str, step_name: str, args: str, x: float, y: float, on_done: str | None) -> str:
    """One pipeline step with its partial/failure handling. Returns the step processor id."""
    label = f"{chain}: {step_name}"
    run = processor(label, "ExecuteStreamCommand", x, y, {
        "Working Directory": WORKDIR, "Command Path": PYTHON,
        "Command Arguments Strategy": "Command Arguments Property",
        "Command Arguments": f"-m;mst_pipeline;{args}", "Argument Delimiter": ";",
        "Ignore STDIN": "true", "Max Attribute Length": "4000",
    }, auto_terminate=["original"])
    route = processor(f"{label} exit code", "RouteOnAttribute", x + 420, y, {
        "Routing Strategy": "Route to Property name",
        "partial": "${execution.status:equals('1')}",
    })
    retry = processor(f"{label} retry", "RetryFlowFile", x + 420, y + 140, {
        "Retry Attribute": "flowfile.retries", "Maximum Retries": "3", "Penalize Retries": "true",
        "Fail on Nonnumerical Overwrite": "false", "Reuse Mode": "reset",
    }, penalty="10 min")
    failed = processor(f"{label} failed", "LogMessage", x + 840, y + 140, {
        "Log Level": "error", "Log Prefix": "MST ",
        "Log Message": f"{label} failed after retries (exit ${{execution.status}}): see etl.run and the "
                       f"NiFi bulletin. ${{execution.error}}",
    }, auto_terminate=["success"])
    warn = processor(f"{label} partial", "LogMessage", x + 840, y, {
        "Log Level": "warn", "Log Prefix": "MST ",
        "Log Message": f"{label} finished partial: data loaded, see etl.rejected_record / etl.dq_check_result",
    }, auto_terminate=[] if on_done else ["success"])
    connect(run, route, ["nonzero status"])
    connect(route, warn, ["partial"])
    connect(route, retry, ["unmatched"])
    connect(retry, run, ["retry"])
    connect(retry, failed, ["retries_exceeded", "failure"])
    if on_done:
        connect(run, on_done, ["output stream"])
        connect(warn, on_done, ["success"])
    else:
        processors[[p["identifier"] for p in processors].index(run)]["autoTerminatedRelationships"].append(
            "output stream")
    return run


def chain(name: str, steps: list[tuple[str, str]], y: float, trigger_schedule, trigger_state: str) -> None:
    done = processor(f"{name}: finished", "LogMessage", 200 + 360 * 0, y + 300 * len(steps), {
        "Log Level": "info", "Log Prefix": "MST ", "Log Message": f"{name} chain finished",
    }, auto_terminate=["success"])
    nxt = done
    for i in reversed(range(len(steps))):
        step_name, args = steps[i]
        nxt = step(name, step_name, args, 200, y + 300 * i + 150, nxt)
    trigger = processor(f"{name}: trigger", "GenerateFlowFile", 200, y, {
        "File Size": "0B", "Batch Size": "1", "Data Format": "Text", "Unique FlowFiles": "false",
        "Character Set": "UTF-8",
        # NiFi allows "primary node only" just for processors without incoming connections.
    }, schedule=trigger_schedule, state=trigger_state, execution_node="PRIMARY")
    connect(trigger, nxt, ["success"])


chain("Daily", [("prices", "prices"), ("alpaca", "alpaca"), ("attention", "attention"),
                ("sentiment", "sentiment"), ("dwh", "dwh")],
      0, ("CRON_DRIVEN", "0 30 23 * * ?"), "ENABLED")
chain("History", [("hf", "hf"), ("attention", "attention;--start;2021-01-01"), ("sentiment", "sentiment"),
                  ("dwh", "dwh"), ("ml", "ml"), ("analysis", "analysis")],
      0, ("TIMER_DRIVEN", "1 day"), "DISABLED")
# Move the history chain to the right of the daily one.
for p in processors:
    if p["name"].startswith("History"):
        p["position"]["x"] += 1500
labels.append({
    "identifier": _id("label"), "instanceIdentifier": _id("label"), "componentType": "LABEL",
    "groupIdentifier": GROUP_ID, "position": {"x": 200, "y": -120}, "width": 1200.0, "height": 80.0,
    "zIndex": 0, "style": {"font-size": "14px"},
    "label": "Daily chain runs at 23:30 New York. History chain: enable the trigger and use Run Once.\n"
             "Exit 1 = partial (continues with a warning); other non-zero exits retry 3x, 10 min apart.",
})

flow = {
    "flowContents": {
        "identifier": GROUP_ID, "instanceIdentifier": GROUP_ID, "name": "Market Sentiment Tracker",
        "comments": "Generated by nifi/build_flow.py", "position": {"x": 0, "y": 0},
        "processGroups": [], "remoteProcessGroups": [], "processors": processors, "inputPorts": [],
        "outputPorts": [], "connections": connections, "labels": labels, "funnels": [],
        "controllerServices": [], "defaultFlowFileExpiration": "0 sec",
        "defaultBackPressureObjectThreshold": 10000, "defaultBackPressureDataSizeThreshold": "1 GB",
        "scheduledState": "ENABLED", "executionEngine": "INHERITED", "maxConcurrentTasks": 1,
        "statelessFlowTimeout": "1 min", "flowFileConcurrency": "UNBOUNDED",
        "flowFileOutboundPolicy": "STREAM_WHEN_AVAILABLE", "componentType": "PROCESS_GROUP",
    },
    "externalControllerServices": {}, "parameterContexts": {}, "flowEncodingVersion": "1.0",
    "parameterProviders": {}, "latest": False,
}

if __name__ == "__main__":
    OUT.write_text(json.dumps(flow, indent=2) + "\n", encoding="utf-8")
    print(f"wrote {OUT} ({len(processors)} processors, {len(connections)} connections)")
