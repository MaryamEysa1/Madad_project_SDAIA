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


## 6. Final Result (checkpoint )
Checked T1.1: PASS Checked T1.2: PASS Checked T1.3: PASS Checked T2.1: PASS Checked T2.2: PASS Checked T2.3: PASS Checked T2.4: PASS Checked T2.5: PASS Checked T3.1: PASS Checked T3.3: PASS Checked T3.4: PASS

Madad technical self-check
Checker revision: 2026-12-15 r2. Run: 2026-12-22T14:18:22+00:00 Automatically verified technical points: 65 / 65. Trainer review: 15 additional technical points; not scored here. Administrative points (20), attendance, and the final score out of 100 are not assessed here. This is a self-check of the currently running synthetic project, not an official grade or proof of the submitted commit.

T1.1 · Day 1 / fixture → Bronze — PASS (5/5)
PASS: Verified against the expected project evidence.
PASS: Verified against the expected project evidence.
T1.2 · Day 1 / fixture → source and Bronze — PASS (5/5)
PASS: Verified against the expected project evidence.
PASS: Verified against the expected project evidence.
T1.3 · Day 1 / query → ETL and ELT — PASS (5/5)
PASS: Verified against the expected project evidence.
PASS: Verified against the expected project evidence.
T2.1 · Day 2 / contract → Quarantine — PASS (6/6)
PASS: Verified against the expected project evidence.
PASS: Verified against the expected project evidence.
T2.2 · Day 2 / contract → Silver and replay audit — PASS (6/6)
PASS: Verified against the expected project evidence.
PASS: Verified against the expected project evidence.
T2.3 · Day 2 / gold → grain and warehouse join — PASS (5/5)
PASS: Verified against the expected project evidence.
PASS: Verified against the expected project evidence.
T2.4 · Day 2 / gold → feature cutoff — PASS (7/7)
PASS: Verified against the expected project evidence.
PASS: Verified against the expected project evidence.
T2.5 · Day 2 / failtest → quality gate and Gold versions — PASS (6/6)
PASS: Verified against the expected project evidence.
PASS: Verified against the expected project evidence.
T3.1 · Day 3 / watch → streaming input and checkpoint — PASS (8/8)
PASS: Verified against the expected project evidence.
PASS: Verified against the expected project evidence.
T3.3 · Day 3 / reconcile → independent batch comparison — PASS (6/6)
PASS: Verified against the expected project evidence.
PASS: Verified against the expected project evidence.
T3.4 · Day 3 / reconcile → parity and report — PASS (6/6)
PASS: Single-request and bulk snapshots agree for O2 and O5.
PASS: Verified against the expected project evidence.

## Quick Summary: ETL vs. ELT & Core Fields
- **ETL vs. ELT:** ETL transforms records before landing, whereas ELT lands raw arrivals first (Bronze) and applies contract validation, deduplication, and snapshot logic downstream (Silver/Audit/Quarantine → Gold).
- **Core fields:** `arrival_id` tracks each ingestion attempt, `event_id` identifies the logical event for deduplication/conflict checks, `order_id` groups order history, and `event_ts` / `arrival_ts` govern ordering and the `< 09:00:00 UTC` cutoff.

Reference : https://github.com/almiyead-rgb/madad-ae306-data-engineering-labs

SDAIA Link : https://github.com/SDAIAAcademy

developed by Maryam Eysa alotaibi 
