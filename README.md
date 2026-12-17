# OPC UA Simulation Server

This repository contains a Python gateway for a two-station factory simulation. It exposes robot and conveyor state through OPC UA, receives operation requests over MQTT, and publishes AAS-oriented telemetry and correlated operation replies.

The implementation is in `server.py` and uses `asyncua` and `aiomqtt`.

## Requirements

- Python 3.10 or newer
- An MQTT broker listening on `localhost:1883`
- Python packages `asyncua` and `aiomqtt`

Create an environment and install the Python dependencies:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install asyncua aiomqtt
```

The repository does not start an MQTT broker. Start one separately before running the server.

## Running the server

```powershell
python server.py
```

By default the process creates `Station_01` and `Station_02`, connects to MQTT at `localhost:1883`, and listens for OPC UA clients on port `4840`. Stop it with `Ctrl+C`.

The following environment variables are supported:

| Variable | Default | Purpose |
| --- | --- | --- |
| `STATION_IDS` | `Station_01,Station_02` | Comma-separated OPC UA station objects to create. |
| `OPCUA_SESSION_TIMEOUT_MS` | `86400000` | Minimum and maximum OPC UA session timeout, in milliseconds. |
| `RUN_ID` | Generated UUID | Shared experiment identifier written to the clock, fault, simulation-interval, and fallback OIP timing logs. |
| `CLOCK_PROBE_HOST` | `127.0.0.1` | Host providing the four-timestamp clock-probe endpoint. |
| `CLOCK_PROBE_PORT` | `8765` | Clock-probe TCP port. |
| `CLOCK_PROBE_SAMPLES` | `100` | Number of measured exchanges in each probe phase. |
| `CLOCK_PROBE_WARMUP_SAMPLES` | `10` | Number of unrecorded warm-up exchanges in each phase. |
| `CLOCK_PROBE_INTERVAL_SECONDS` | `0.01` | Delay between measured exchanges. |
| `CLOCK_PROBE_TIMEOUT_SECONDS` | `5` | Timeout for one connection or exchange. |
| `CLOCK_PROBE_CONNECT_TIMEOUT_SECONDS` | `30` | Overall time allowed for the probe endpoint to become available. |

The MQTT host and OPC UA port are currently fixed in `server.py`.

## OPC UA interface

The server binds to `opc.tcp://0.0.0.0:4840`. A client on the same machine should connect to:

```text
opc.tcp://localhost:4840
```

Only the `NoSecurity` policy is enabled. The namespace URI is:

```text
http://openindustryproject.github.io/robot0
```

Each configured station has this structure below `Objects/FactoryFloor`:

```text
Station_XX
├── Robot
│   ├── Command       Int16    (initial value: 1)
│   ├── Execute       Boolean  (initial value: false)
│   ├── Done          Boolean  (initial value: false)
│   ├── GripperState  Boolean  (initial value: false)
│   └── FaultActive   Boolean  (initial value: false)
└── ConveyorBelt
    ├── Running       Boolean  (initial value: true)
    ├── Speed         Float    (initial value: 1.0)
    └── LaserSensor   Float    (initial value: 0.0)
```

All variables are writable so the external simulation can update sensor and robot feedback. In the intended handshake, the gateway drives `Command`, `Execute`, and `GripperState`; the robot simulation drives `Done` and `FaultActive`; and the conveyor simulation drives `LaserSensor`.

When any robot's `FaultActive` value changes from `false` to `true`, the server
appends the detection time and resource identifiers to the shared
`fault_timestamps.csv` file. Returning the value to `false` is not logged.
The CSV columns are `run_id,timestamp_unix_us,timestamp_utc,station_id,robot_id`.

Robot operations are rejected until that robot reports `Done=true` while `Execute=false`.

## MQTT input

The server subscribes to both operation patterns:

| Topic pattern | Routing behavior |
| --- | --- |
| `simulation/<StationId>/operations/<operation>` | Sends the request to the station and uses its local robot for robot operations. |
| `simulation/robots/<RobotId>/operations/<operation>` | Selects a specific robot as executor. For `moveBox`, the source asset in `params.SourcePosition` selects the destination station. Only robot operations are accepted. |

The fixed topic segments (`simulation`, `robots`, and `operations`) are case-sensitive. Station IDs, robot IDs, and operation names are matched case-insensitively. `SourcePosition` and `TargetPosition` route values are case-sensitive.

### Recommended request envelope

Use a correlated JSON envelope. Keep its `operation` value consistent with the operation in the topic:

```json
{
  "requestId": "request-123",
  "runId": "experiment-01",
  "stationId": "Station_01",
  "robotId": "Robot_02",
  "operation": "moveBox",
  "params": {
    "SourcePosition": "urn:agent-aas:asset-instance:conveyor01",
    "TargetPosition": "urn:agent-aas:entity:oip-factory01:pallet01"
  }
}
```

`requestId` enables acknowledgement messages. `runId` is optional and is used to group timing samples in `OIP_server_logs.csv`. `robotId` is optional on a station-routed request; on a robot-routed request, if supplied, it must match the robot in the topic.

Every `moveBox` request must use the exact source-asset and target-entity URNs configured in the route matrix below. For a robot-routed `moveBox`, the server also uses `SourcePosition` to find the station whose pending box detection will be consumed. `stationId` is not used to select that station, but, if supplied, it must match the station resolved from `SourcePosition`. For a robot-routed `moveToHome`, the destination is the selected robot's own station and any supplied `stationId` must match it.

### Supported operations

| Operation | Parameters | Behavior |
| --- | --- | --- |
| `conveyorRunning` | `{"value": true}` or `{"running": true}` | Sets the requested running state. A detected box keeps the applied state false. |
| `conveyorSpeed` | `{"value": 1.0}` or `{"speed": 1.0}` | Sets a non-negative target speed. A detected box keeps the applied speed at `0.0`. |
| `moveBox` | `{"SourcePosition": "<source-asset-URN>", "TargetPosition": "<target-entity-URN>"}` | Consumes one confirmed, unconsumed box detection at the destination station and executes the configured pick-and-place sequence. |
| `moveToHome` | `{"value": true}` or `{"move": true}` | Requires a boolean-like true value and sends robot command `0`. False and invalid values are rejected. |

For backwards compatibility, station-routed conveyor requests can also use scalar payloads such as `true` or `1.0`, or a parameter object without the outer request envelope. Scalar requests do not produce replies because they have no `requestId`.

The simulation server uses this explicit, experiment-specific `moveBox` route matrix:

| Executor | Destination | Source | Target | Sequence |
| --- | --- | --- | --- | --- |
| `Robot_01` | `Station_01` | `urn:agent-aas:asset-instance:conveyor01` | `urn:agent-aas:entity:oip-factory01:pallet01` | `station_01_sequence` |
| `Robot_02` | `Station_01` | `urn:agent-aas:asset-instance:conveyor01` | `urn:agent-aas:entity:oip-factory01:pallet01` | `station_01_sequence` |
| `Robot_02` | `Station_02` | `urn:agent-aas:asset-instance:conveyor02` | `urn:agent-aas:entity:oip-factory01:pallet01` | `station_02_sequence` |

The destination station is resolved from the source asset. The route table and motion sequences represent local simulation-controller knowledge; the external orchestrator selects resources using their AAS descriptions. Other robots or source-target combinations are rejected unless their local routes are added to `_build_robot_sequences()`. The configured routes should remain consistent with the reachability relationships advertised by the corresponding AAS models.

Example using Mosquitto to assign `Robot_02` to a box at `Station_02`:

```powershell
mosquitto_pub -h localhost -t "simulation/robots/Robot_02/operations/moveBox" -m '{"requestId":"request-123","stationId":"Station_02","robotId":"Robot_02","operation":"moveBox","params":{"SourcePosition":"urn:agent-aas:asset-instance:conveyor02","TargetPosition":"urn:agent-aas:entity:oip-factory01:pallet01"}}'
```

## MQTT output

All messages use QoS 1.

### Telemetry

State changes are published, without retain, to:

```text
oip/telemetry
```

Payload format:

```json
{
  "assetId": "urn:agent-aas:asset-instance:conveyor01",
  "semanticId": "urn:agent-aas:semantics:IsRunning:1",
  "value": true,
  "eventId": "urn:agent-aas:asset-instance:conveyor01:<server-instance-id>:00000001"
}
```

The server emits these semantic values:

| Asset | Semantic ID | Value |
| --- | --- | --- |
| Conveyor | `urn:agent-aas:semantics:IsRunning:1` | Boolean running state |
| Conveyor | `urn:agent-aas:semantics:ActualConveyorSpeed:1` | Current numeric speed |
| Conveyor | `urn:agent-aas:semantics:WorkpiecePresent:1` | Boolean box presence |
| Robot | `urn:agent-aas:semantics:IsMoving:1` | Boolean execution state |
| Robot | `urn:agent-aas:semantics:FaultActive:1` | Boolean fault state |

Asset IDs are derived from the generated equipment ID. For example, `Station_01` uses `urn:agent-aas:asset-instance:robot01` and `urn:agent-aas:asset-instance:conveyor01`.

### Operation replies

Requests with a `requestId` receive acknowledgements on:

```text
simulation/<StationId>/replies/<operation>
```

A valid operation publishes `started` and then `completed`. Validation errors, unsupported routes, robot readiness failures, and execution errors publish `failed`, with an `error` field. Robot-operation replies also identify the selected `robotId`.

Some robot-routed requests can be rejected before a destination station is known—for example, an unknown robot, a topic/payload robot mismatch, or a missing or unknown `SourcePosition`. These failures are logged but cannot be published to a station reply topic. Once the source station has been resolved, failures (including a conflicting `stationId`) are published on that station's reply topic.

```json
{
  "requestId": "request-123",
  "stationId": "Station_01",
  "robotId": "Robot_02",
  "operation": "moveBox",
  "status": "completed",
  "timestamp": 1788523200.0
}
```

Replies are not retained.

### Server availability

The retained `simulation/server/status` message contains `online`, `serverInstanceId`, and a Unix `timestamp`. The server publishes `online=true` after connecting. A last will and the normal shutdown path publish `online=false`.

## Box detection and robot behavior

The laser sensor is sampled every `0.05` seconds. A box is present when its distance is strictly between `0.01` and `0.5` for two consecutive samples. On a confirmed detection, the server:

1. Creates one pending pick token.
2. Stops the conveyor and applies speed `0.0`.
3. Publishes the corresponding conveyor telemetry changes.
4. Records `t0` immediately before publishing `WorkpiecePresent=true`.

The sensor must remain outside the detection range for `0.25` seconds before the box state clears and detection is re-armed. The requested conveyor running state and speed are remembered and restored when it is safe to restart.

During a robot command, the server waits for this `Done` handshake:

1. `Done=true` before issuing the command.
2. `Done=false` within 5 seconds after the rising edge on `Execute`.
3. `Done=true` again within 30 seconds to signal completion.

Robot operations using the same executor are serialized by that robot's lock, including when `Robot_02` services both stations.

## OIP timing log

For `moveBox`, `t0` is recorded immediately before the server publishes the `WorkpiecePresent=true` (`Box_present`) telemetry. `t5` is recorded when the MQTT operation message is delivered to the server listener. Both timestamps are Unix epoch time in integer microseconds. The server appends one correlated row per accepted `moveBox` request to `OIP_server_logs.csv`:

```text
request_id,run_id,station_id,robot_id,sample_in_run,t0_unix_us,t5_unix_us
```

The sample counter resets when `runId` changes. Each accepted `moveBox` request consumes the pending `t0` and logs one timing pair. At startup, an existing CSV must have exactly this header; otherwise the server raises an error and asks you to move or rename the old log.

## Cross-environment clock probe

The server measures its clock offset relative to the Python-agent environment before box detection begins and again after the configured pickup target has completed. Each phase performs 10 warm-up exchanges followed by 100 measured exchanges by default.

For each four-timestamp exchange, the server calculates the agent clock offset relative to the server clock as

```text
offset = ((t2 - t1) + (t3 - t4)) / 2
```

and the round-trip delay as

```text
delay = (t4 - t1) - (t3 - t2)
```

Here, `t1` and `t4` are recorded by the simulation server and `t2` and `t3` by the Python agent. Following the minimum-delay principle of the NTP clock-filter algorithm, the summary selects the offset associated with the smallest measured round-trip delay. This is an NTP-style measurement procedure, not a complete NTP implementation.

All measured exchanges are appended to `clock_probe_raw.csv`. The selected offset, minimum delay, approximate uncertainty, and descriptive statistics for the lowest-delay 10% of samples are appended to `clock_probe_summary.csv`. Both files include `run_id` and the `before` or `after` phase so that the separate analysis script can apply the clock correction to cross-environment timestamps.

## Tests

Run the unit tests with:

```powershell
python -m unittest discover -s tests -v
```
