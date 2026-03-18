# RGE Replication Token-Ring Simulation

This project simulates the RGE replication scheme for the token-ring mutual exclusion algorithm.

## Files

- `generate_input.py`: generates the simulation input JSON file.
- `input_scenario.json`: generated input used by the simulator.
- `simulate_rge_token_ring.py`: runs the simulation using the JSON input.
- `outputs/`: contains all generated text outputs and logs.

## Requirements

- Python 3

## How to Run

From the project directory:

```bash
python3 generate_input.py
python3 simulate_rge_token_ring.py
```

## What These Commands Do

- `python3 generate_input.py`
  - Creates or updates `input_scenario.json`.

- `python3 simulate_rge_token_ring.py`
  - Reads `input_scenario.json`.
  - Simulates the RGE replication token-ring scheme.
  - Writes all required outputs to text files inside `outputs/`.

## Output Files

Main output index:

- `outputs/00_output_index.txt`

Required deliverables:

- `outputs/01_logical_ring.txt`
- `outputs/02_request_grant_trace.txt`
- `outputs/mss_logs/MSS1_request_log.txt`
- `outputs/mss_logs/MSS2_request_log.txt`
- `outputs/mss_logs/MSS3_request_log.txt`
- `outputs/mss_logs/MSS4_request_log.txt`
- `outputs/queues/MSS1_queue_after_service.txt`
- `outputs/queues/MSS2_queue_after_service.txt`
- `outputs/queues/MSS3_queue_after_service.txt`
- `outputs/queues/MSS4_queue_after_service.txt`

## Notes

- The simulator is file-based: it does not rely on console output for the required results.
- If you change the scenario in `generate_input.py`, run both commands again to regenerate the JSON input and all output files.
