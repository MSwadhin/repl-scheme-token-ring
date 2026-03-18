#!/usr/bin/env python3

import json
from pathlib import Path


def build_scenario():
    return {
        "scheme": "RGE replication scheme over a logical token ring of MSSs",
        "reference_pages": [34, 35, 36, 37, 38],
        "logical_ring": ["MSS1", "MSS2", "MSS3", "MSS4"],
        "token_start_mss": "MSS1",
        "mss_cells": [
            {"mss_id": "MSS1", "mhs": ["MH1", "MH2", "MH3"]},
            {"mss_id": "MSS2", "mhs": ["MH4", "MH5", "MH6"]},
            {"mss_id": "MSS3", "mhs": ["MH7", "MH8", "MH9"]},
            {"mss_id": "MSS4", "mhs": ["MH10", "MH11", "MH12"]},
        ],
        "mh_state": [
            {"mh_id": "MH1", "current_mss": "MSS1", "h_count": 1},
            {"mh_id": "MH2", "current_mss": "MSS1", "h_count": 1},
            {"mh_id": "MH5", "current_mss": "MSS2", "h_count": 1},
            {"mh_id": "MH6", "current_mss": "MSS2", "h_count": 1},
            {"mh_id": "MH7", "current_mss": "MSS3", "h_count": 1},
            {"mh_id": "MH8", "current_mss": "MSS3", "h_count": 1},
            {"mh_id": "MH10", "current_mss": "MSS4", "h_count": 1},
            {"mh_id": "MH11", "current_mss": "MSS4", "h_count": 1},
        ],
        "movement_events": [],
        "request_events": [
            {"event_id": "E1", "mh_id": "MH2"},
            {"event_id": "E2", "mh_id": "MH1"},
            {"event_id": "E3", "mh_id": "MH5"},
            {"event_id": "E4", "mh_id": "MH6"},
            {"event_id": "E5", "mh_id": "MH8"},
            {"event_id": "E6", "mh_id": "MH7"},
            {"event_id": "E7", "mh_id": "MH11"},
            {"event_id": "E8", "mh_id": "MH10"},
        ],
    }


def main():
    Path("input_scenario.json").write_text(
        json.dumps(build_scenario(), indent=2) + "\n",
        encoding="utf-8",
    )


if __name__ == "__main__":
    main()
