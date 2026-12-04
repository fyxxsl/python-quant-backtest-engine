# Python Quantitative Backtest & Execution Engine (`python-quant-backtest-engine`)

A modular Python quantitative research, backtesting, and automated execution framework featuring **SQLite state persistence**, **resumable checkpointing**, **deterministic state machines**, and **technical execution logic**.

## Key Features

- **Backtesting & Factor Evaluation**: Event-driven and periodic backtest runners (`backtest_engine.py`, `backtest_weekly.py`, `backtest_turnover_pb.py`).
- **SQLite Persistence & Checkpointing**: Decoupled database core (`db_core.py`) and state checkpointing (`checkpoint.py`) for crash-safe resumption across runs.
- **Order Execution & State Machine**: Explicit position synchronization (`sync_position.py`), finite state transitions (`state_machine.py`), and multi-version live execution adapters (`live_engine.py`, `live_engine_v2.py`, `live_engine_weekly.py`).
- **Market Data Ingestion**: Offline cache validation and historical K-line/CSV ingestion utilities (`data_engine.py`, `download_kline.py`, `format_csv.py`).

## Configuration

All runtime account credentials and local paths are configured via environment variables (never hardcoded). See `.env.example`:

```bash
cp .env.example .env
```

- `QUANT_DB_PATH`: Path to the SQLite checkpoint/state database
- `QMT_ACCOUNT_ID`: Broker/simulation account identifier (required only for live/sim execution)
- `QMT_USERDATA_PATH`: Local terminal userdata directory (required only for live/sim execution)

## Disclaimer

Provided strictly for quantitative research, backtesting architecture demonstration, and educational purposes.
