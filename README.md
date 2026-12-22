# Madad_project_SDAIA

Madad - Modern Data Engineering

## 1. Overview & Boundaries
Madad is a compact order-event mini-lakehouse built with PySpark and Delta Lake for the fulfilment workflow. It helps operations and analytics consumers track order events reliably across batch and streaming runs by landing raw arrivals in Bronze, validating and routing records into Silver, Quarantine, and Audit, and publishing deterministic `09:00 UTC` Gold snapshots. This pipeline prepares shipment and order-state features; it does not train, evaluate, or deploy machine learning models.

All input data are synthetic workshop fixtures.
- **IDs & timestamps:** `order_id` identifies the order, `event_id` identifies the logical event, and `arrival_id` identifies each ingestion attempt. Event time (when the event occurred) is distinct from arrival/availability time (when it became available to the pipeline).
- **Grain:** `Silver` stores one event per `event_id`; `Gold` stores one row per eligible order per daily snapshot.

    
## 2. Repository Structure
- `README.md`: Project overview, architecture notes, run steps, and final evidence.
- `notebooks/Madad.ipynb`: Cumulative Colab notebook covering Days 1–3, assertions, and self-check output.


## 3. Main Steps
- **DAY 01 — Bronze Landing:** Write raw order events to Delta Bronze while preserving `source_file`. Compare ETL and ELT on the same business question (`12` raw arrivals; both paths return `O1`, `O2`, and `O3`).
- **DAY 02 — Validate & Publish:** Apply a data contract to publish Silver, quarantine invalid or conflicting rows, record exact replays in Audit, and build point-in-time `09:00 UTC` Gold snapshots (`12 = 9 unique + 2 quarantined + 1 replay`; `5` Gold snapshots).
- **DAY 03 — Stream & Reconcile:** Stream two JSON file drops into Bronze using Spark Structured Streaming with a persistent checkpoint, restart on the same checkpoint, and reconcile with batch (`17 = 12 unique + 3 quarantined + 2 replays`; `5` Gold snapshots; replay reads `0` new rows).

## 4. Key Technical Notes & Evidence
- **Contract rejection & recovery:** Malformed, unknown-enum, or conflicting arrivals are isolated in Quarantine without overwriting Silver, and re-runs remain idempotent. In the Day 2 shipment-contract test, a deliberate `delivery_before_shipment` violation on `O1` raised `ContractError` before writing to Gold, keeping the prior Delta version intact until targeted reprocessing from Silver.
- **Why `A16` is not a new Silver event:** `A16` is classified as an `exact_replay` (`position > 1` with a matching business fingerprint for its `event_id`), so `classify()` routes it to `AUDIT` instead of `accepted` (`SILVER`), and `persist_events()` only inserts new accepted events.
- **Why `E15` is excluded from the `09:00 UTC` snapshot:** `E15` is accepted into `SILVER`, but it occurred before `09:00` and arrived at `10:05`, so `features()` filters it out of the `09:00:00` snapshot under `(event_ts < cutoff) & (arrival_ts < cutoff)`.
- **Evidence:** Refer to the final self-check cell in `notebooks/Madad.ipynb` (and `run_report.json` if committed). Runtime data folders, Delta logs, and checkpoints are excluded.


## 5. How to Run
1. Open `notebooks/Madad.ipynb` in a fresh Colab runtime.
2. Run the Setup cell, then execute Day 01, Day 02, and Day 03 in order.
3. Confirm all assertions pass and compare counts against the expected targets above.

## Quick Summary: ETL vs. ELT & Core Fields
- **ETL vs. ELT:** ETL transforms records before landing, whereas ELT lands raw arrivals first (Bronze) and applies contract validation, deduplication, and snapshot logic downstream (Silver/Audit/Quarantine → Gold).
- **Core fields:** `arrival_id` tracks each ingestion attempt, `event_id` identifies the logical event for deduplication/conflict checks, `order_id` groups order history, and `event_ts` / `arrival_ts` govern ordering and the `< 09:00:00 UTC` cutoff.

Reference : https://github.com/almiyead-rgb/madad-ae306-data-engineering-labs
