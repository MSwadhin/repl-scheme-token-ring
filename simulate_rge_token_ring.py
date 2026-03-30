#!/usr/bin/env python3

import json
from copy import deepcopy
from pathlib import Path


def ensure_output_dirs(base_dir):
    base_dir.mkdir(exist_ok=True)
    (base_dir / "mss_logs").mkdir(exist_ok=True)
    (base_dir / "queues").mkdir(exist_ok=True)


def sort_queue(queue):
    return sorted(
        queue,
        key=lambda req: (
            req["priority"] if req["priority"] is not None else 10**9,
            req["request_id"],
        ),
    )


def format_request_line(request):
    return (
        f"{request['request_id']}: mh={request['mh_id']}, local_mss={request['local_mss']}, "
        f"h_count={request['h_count']}, tag={request['tag']}, "
        f"priority={request['priority']}, state={request['state']}"
    )


def make_request_id(event_id, mh_id, h_count):
    return f"{event_id}_{mh_id}_C{h_count}"


def write_text(path, lines):
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def write_ring_view(output_dir, scenario):
    lines = [
        "RGE REPLICATION TOKEN-RING SCHEME",
        "",
        "Logical MSS ring:",
        " -> ".join(scenario["logical_ring"] + [scenario["logical_ring"][0]]),
        "",
        "Cells and resident MHs:",
    ]

    for cell in scenario["mss_cells"]:
        lines.append(f"{cell['mss_id']}: {', '.join(cell['mhs'])}")

    lines.extend(
        [
            "",
            "Priority interpretation:",
            "Smaller final priority number means earlier global order and therefore higher service precedence at the queue front.",
            "",
            "Protocol alignment:",
            "1. MH sends req(h, h_count) to its local MSS.",
            "2. The local MSS sends a copy of the request to all MSSs.",
            "3. Each MSS first marks the request as undeliverable and assigns a temporary priority.",
            "4. The local MSS chooses the maximum temporary priority as the final priority.",
            "5. All MSSs update the request to deliverable and reorder their delivery queues.",
            "6. When the token reaches an MSS, it may serve the highest-priority deliverable local request.",
            "7. On release(h, h_count), the local MSS broadcasts delete(h, h_count) to all MSSs.",
        ]
    )

    write_text(output_dir / "01_logical_ring.txt", lines)


def write_trace(output_dir, trace_lines):
    lines = [
        "RGE REPLICATION REQUEST AND GRANT TRACE",
        "",
        "Queue rule: the deliverable request at the front of the queue has the highest service precedence.",
        "",
    ]
    lines.extend(trace_lines)
    write_text(output_dir / "02_request_grant_trace.txt", lines)


def write_mss_logs(output_dir, logical_ring, request_logs):
    for mss_id in logical_ring:
        lines = [f"REQUEST LOG FOR {mss_id}", ""]
        lines.append("Smaller priority number means earlier global order.")
        lines.append("")
        for request in sort_queue(request_logs[mss_id]):
            lines.append(format_request_line(request))
        write_text(output_dir / "mss_logs" / f"{mss_id}_request_log.txt", lines)


def write_queue_snapshots(output_dir, logical_ring, queue_snapshots):
    for mss_id in logical_ring:
        snapshot = queue_snapshots[mss_id]
        lines = [f"QUEUE SNAPSHOT FOR {mss_id}", ""]
        lines.append("Before service:")
        if snapshot["before"]:
            for request in snapshot["before"]:
                lines.append(format_request_line(request))
        else:
            lines.append("No requests in delivery queue.")

        lines.append("")
        lines.append("Served request:")
        if snapshot["served"]:
            lines.append(format_request_line(snapshot["served"]))
        else:
            lines.append("No request served when the token arrived.")

        lines.append("")
        lines.append("After service:")
        if snapshot["after"]:
            for request in snapshot["after"]:
                lines.append(format_request_line(request))
        else:
            lines.append("No requests remain in the delivery queue.")

        write_text(output_dir / "queues" / f"{mss_id}_queue_after_service.txt", lines)


def write_index(output_dir):
    lines = [
        "FILES GENERATED",
        "",
        "01_logical_ring.txt",
        "02_request_grant_trace.txt",
        "mss_logs/<MSS>_request_log.txt",
        "queues/<MSS>_queue_after_service.txt",
    ]
    write_text(output_dir / "00_output_index.txt", lines)


def simulate(input_path, output_dir):
    scenario = json.loads(Path(input_path).read_text(encoding="utf-8"))
    logical_ring = scenario["logical_ring"]
    mh_state = {entry["mh_id"]: deepcopy(entry) for entry in scenario["mh_state"]}
    delivery_queues = {mss_id: [] for mss_id in logical_ring}
    request_logs = {mss_id: [] for mss_id in logical_ring}
    trace_lines = []

    ensure_output_dirs(output_dir)
    write_ring_view(output_dir, scenario)

    for movement in scenario.get("movement_events", []):
        mh_id = movement["mh_id"]
        new_mss = movement["new_mss"]
        mh_state[mh_id]["current_mss"] = new_mss
        if "h_count" in movement:
            mh_state[mh_id]["h_count"] = movement["h_count"]
        trace_lines.append(
            f"{mh_id} sends join({mh_id}) to {new_mss} with h_count={mh_state[mh_id]['h_count']}."
        )
        trace_lines.append("")

    for request_event in scenario["request_events"]:
        mh_id = request_event["mh_id"]
        local_mss = mh_state[mh_id]["current_mss"]
        h_count = mh_state[mh_id]["h_count"]
        request_id = make_request_id(request_event["event_id"], mh_id, h_count)

        trace_lines.append(
            f"{mh_id} sends req({mh_id}, {h_count}) to local MSS {local_mss} as request {request_id}."
        )
        trace_lines.append(
            f"{local_mss} starts the two-phase ordering protocol for {request_id}."
        )
        other_msss = [mss_id for mss_id in logical_ring if mss_id != local_mss]
        trace_lines.append(
            f"{local_mss} forwards {request_id} to all other MSSs: {', '.join(other_msss)}."
        )

        temp_priorities = {}
        for mss_id in logical_ring:
            highest = max(
                (
                    req["priority"]
                    for req in delivery_queues[mss_id]
                    if req["state"] in {"queued", "deliverable"}
                ),
                default=0,
            )
            temp_priority = highest + 1
            temp_priorities[mss_id] = temp_priority

            replica = {
                "request_id": request_id,
                "mh_id": mh_id,
                "local_mss": local_mss,
                "h_count": h_count,
                "tag": "undeliverable",
                "priority": temp_priority,
                "state": "queued",
            }
            delivery_queues[mss_id].append(replica)
            request_logs[mss_id].append(replica)

            trace_lines.append(
                f"{local_mss} sends a copy of {request_id} to {mss_id}; "
                f"{mss_id} marks it undeliverable and proposes temporary priority {temp_priority}."
            )

        final_priority = max(temp_priorities.values())
        trace_lines.append(
            f"{local_mss} collects temporary priorities {temp_priorities} and chooses "
            f"final priority {final_priority} for {request_id}."
        )

        for mss_id in logical_ring:
            for req in delivery_queues[mss_id]:
                if req["request_id"] == request_id:
                    req["priority"] = final_priority
                    req["tag"] = "deliverable"
                    req["state"] = "deliverable"
            delivery_queues[mss_id] = sort_queue(delivery_queues[mss_id])
            trace_lines.append(
                f"{mss_id} updates {request_id} to deliverable with final priority {final_priority} "
                f"and resorts its delivery queue."
            )

        trace_lines.append("")

    queue_snapshots = {}
    ring_order = logical_ring[:]

    start_index = ring_order.index(scenario["token_start_mss"])
    ordered_ring = ring_order[start_index:] + ring_order[:start_index]

    for mss_id in ordered_ring:
        before = deepcopy(sort_queue(delivery_queues[mss_id]))
        served = None

        trace_lines.append(f"Token arrives at {mss_id}.")
        local_candidates = [
            req
            for req in sort_queue(delivery_queues[mss_id])
            if req["tag"] == "deliverable"
            and req["local_mss"] == mss_id
            and req["h_count"] == mh_state[req["mh_id"]]["h_count"]
        ]

        for request in sort_queue(delivery_queues[mss_id]):
            is_local = request["local_mss"] == mss_id
            current_count = mh_state[request["mh_id"]]["h_count"]
            count_matches = request["h_count"] == current_count
            if request["tag"] == "deliverable" and is_local and count_matches:
                served = deepcopy(request)
                served["state"] = "served"
                if local_candidates:
                    candidate_summary = ", ".join(
                        f"{req['request_id']}({req['mh_id']}, priority={req['priority']})"
                        for req in local_candidates
                    )
                    trace_lines.append(
                        f"Deliverable requests in cell {mss_id}: {candidate_summary}."
                    )
                trace_lines.append(
                    f"{mss_id} grants the token to {request['mh_id']} for {request['request_id']} "
                    f"because it has the highest-priority request in cell {mss_id}."
                )
                trace_lines.append(
                    f"{request['mh_id']} uses the token and sends release({request['mh_id']}, {request['h_count']}) "
                    f"to {mss_id}."
                )
                break

        if served is None:
            trace_lines.append(f"{mss_id} cannot serve any local deliverable request during this token visit.")
            queue_snapshots[mss_id] = {
                "before": before,
                "served": None,
                "after": deepcopy(before),
            }
            trace_lines.append("")
            continue

        delete_message = f"delete({served['mh_id']}, {served['h_count']})"
        for replica_mss in logical_ring:
            for req in request_logs[replica_mss]:
                if req["request_id"] == served["request_id"]:
                    req["state"] = "deleted"
            delivery_queues[replica_mss] = [
                req
                for req in delivery_queues[replica_mss]
                if req["request_id"] != served["request_id"]
            ]
            delivery_queues[replica_mss] = sort_queue(delivery_queues[replica_mss])
            trace_lines.append(
                f"{mss_id} broadcasts {delete_message} for {served['request_id']} to {replica_mss}; "
                f"{replica_mss} deletes the request from its queue."
            )

        after = deepcopy(sort_queue(delivery_queues[mss_id]))
        queue_snapshots[mss_id] = {
            "before": before,
            "served": served,
            "after": after,
        }
        trace_lines.append("")

    write_trace(output_dir, trace_lines)
    write_mss_logs(output_dir, logical_ring, request_logs)
    write_queue_snapshots(output_dir, logical_ring, queue_snapshots)
    write_index(output_dir)


def main():
    simulate("input_scenario.json", Path("outputs"))


if __name__ == "__main__":
    main()
