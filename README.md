# ChurnGuard

ChurnGuard is a configurable telecom customer-churn and tower-health early-warning project. Real Pakistani telecom data is not public, so all data is synthetic and comes from one live, resumable simulator. The simulator produces reproducible master data and event streams that feed a medallion pipeline (Bronze, Silver, Gold).

## Status

| Step | What | Status |
|---|---|---|
| 1 | Setup (config, Kafka topics, S3 prefixes) | Done |
| 2 | Master data (towers, packages, field teams) | Done |
| 3 | Simulator core (clock, state store, checkpoint, engine) | Done |
| 4 | Customers, profiles and a first simple usage stream | Done |
| 5 | Tower health (tower metrics, network events, health effect on usage) | Done |
| 6 | Usage speed check (about 110 microseconds per event, no change needed) | Skipped |
| 7 | Recharge, packages and spend (billing) | Done |
| 8 | Lifecycle (churn) | Done |
| 9 | Offers and promotions (treatment/control holdout, daily triggers, `offer_events`) | Done |
| 10 | Dirty data (nulls, duplicates, late events) | Done |
| 11 | Kafka ingestion (9 topics, deterministic partition keys, async batch replay, DLQ) | Done |
| 12 | S3 Bronze storage (masters snapshot uploader, micro-batched gzip consumer) | Done |
| 13 | Full 180-day simulation & S3 Bronze backfill (17,419,605 local events; S3 Bronze 17,589,554 objects-lines (17,321,950 unique event_id), 0 DLQ) | Done |
| 14 | Silver PySpark ETL (`verify_silver` PASS) | Done |
| 15 | Gold: five cutoffs (2026-06-02, 06-16, 06-30, 07-14, 07-28); 105,739 rows; label = CHURNED within 60 days of cutoff; features use only pre-cutoff data | Done |
| 16 | Churn model: HistGradientBoosting trained across five cutoffs (105,739 rows), customer_id 80/20 split, no class_weight; ROC-AUC 0.562, PR-AUC 0.148, top-10% precision 16.0% | Done |
| 17 | Tower alerts Module A: rule-based; outage recall 74%, median lead time 12.5 h, episode precision 19% vs 1.5% base rate | Done |
| 18 | Offers analysis: treatment vs control; no significant effect | Done |
| 19 | Tower tables: status, performance, profile, alert report, alert impact | Done |
| 20 | Tower outage risk Module B: HistGradientBoosting, ROC-AUC 0.84, PR-AUC 0.53, recall 71%; detects hardware and congestion, not fibre_cut or power_cut | Done |
| 21 | UI data tables: customer tables | Done |
| 22 | FastAPI backend: team-ID login, bcrypt, JWT, lockout, OPEN/ACKNOWLEDGED/RESOLVED alert workflow, SQLAlchemy on SQLite, PostgreSQL-ready | Done |
| 23 | Streamlit UI: role-based Overview, Alerts, Towers, Tower Detail, Customers, Customer Detail, Churn, Offers and Teams pages | Done |
| 24 | Customer and analytics UI: customer detail, churn zones and role-specific analytics | Done |
| 25 | Demo scripts: tower down, recover and cleanup | Done |

Remaining: complaints model, customer and offer demos, live (streaming) pipeline, PostgreSQL, Docker and React frontend.

Live pipeline (PowerShell): `python -m live.run_live --dry-run` then `python -m live.run_live --cycles 1 --seconds-per-day 600`; guide: [docs/core/step29_live_pipeline.md](docs/core/step29_live_pipeline.md).

Step 4 produces `customer_events`, `profile_events` and `usage_events`. Step 5 adds `tower_metrics_events` (hourly) and `network_events` (outage START and END), and tower health now changes `dropped_calls` and moves customers off a DOWN tower. Step 7 adds `recharge_events` and `package_events` and fills `active_package_ids`, `spend_from_package` and `spend_from_balance` in `usage_events`. Step 8 adds daily lifecycle decisions and `lifecycle_events`. Step 9 adds daily offer evaluation, treatment/control holdout, and `offer_events` (plus discounted or free `package_events` on acceptance). Step 10 adds post-hook dirty data injection (nulls, exact duplicates, and SQLite-persisted late events). Step 11 provisions the 9 Kafka topics (54 partitions) and replays local JSONL streams into Kafka with asynchronous batching, atomic checkpointing, and DLQ routing. Step 12 uploads master snapshots and consumes the 9 Kafka topics into date-partitioned `.jsonl.gz` objects in AWS S3 Bronze (`raw/`). Step 13 completes the full 180-day historical backfill of **17,419,605 local events; S3 Bronze 17,589,554 objects-lines (17,321,950 unique event_id)** into S3 Bronze with zero DLQ records.

## Architecture

```mermaid
flowchart LR
    SIM["Simulator<br/>clock + state"] --> JSONL["Local JSONL events"]
    JSONL --> KAFKA["Kafka topics"]
    KAFKA --> BRONZE["S3 raw (Bronze)"]
    BRONZE --> SILVER["Cleansed (Silver)"]
    SILVER --> GOLD["Curated (Gold)"]
    GOLD --> MODELS["Churn model, tower alerts and tower risk"]
    GOLD --> UIDATA[("data/ui Parquet")]
    MODELS --> UIDATA
    UIDATA --> BACKEND["FastAPI + SQLite"]
    BACKEND --> DASH["Streamlit dashboard"]
    BACKEND -.-> PG[("PostgreSQL")]

    classDef done fill:#d4edda,stroke:#2e7d32,color:#000
    classDef wip fill:#fff3cd,stroke:#b8860b,color:#000
    classDef todo fill:#eeeeee,stroke:#888888,color:#000
    class SIM,JSONL,KAFKA,BRONZE done
    class SILVER done
    class GOLD,MODELS,UIDATA,BACKEND,DASH done
    class PG todo
```

Green is built, yellow is in progress, grey is planned. Local JSONL generation, Kafka topic replay, and AWS S3 Bronze ingestion (17,419,605 local events; S3 Bronze 17,589,554 objects-lines (17,321,950 unique event_id) across 180 simulated days) are complete. Gold, models and tower solutions are built. Master data (`tower_master`, `packages_master`, `field_teams_master`) uploads directly to S3 Bronze (`raw/masters/`), bypassing Kafka.

### How the pieces connect

### Gold, models and tower solutions

```mermaid
flowchart TD
    SILVER[("data/silver/")] --> GOLD["gold/"]
    GOLD --> CHURN["churn_model/"]
    SILVER --> TA["tower_alerts/"]
    SILVER --> TML["tower_ml/"]
    SILVER --> OFFERS["offers_analysis/"]
    TA --> TABLES["tower_tables/"]
    TA --> COMBINED["tower_alerts_combined"]
    TML --> COMBINED
    GOLD --> UIDATA[("data/ui/ Parquet")]
    CHURN --> UIDATA
    TA --> UIDATA
    TABLES --> UIDATA
    TML --> UIDATA
    COMBINED --> UIDATA
    OFFERS --> UIDATA
    UIDATA --> BACKEND["backend/: FastAPI + SQLite"]
    BACKEND --> APP["ui/: Streamlit"]
```

- **Gold:** builds cutoff-safe churn features and labels for five cutoffs from 2026-06-02 to 2026-07-28. It contains 105,739 rows; labels mean CHURNED within 60 days.
- **Churn model:** HistGradientBoosting is selected from five cutoffs (105,739 rows), using a customer_id 80/20 split without class_weight; random-split ROC-AUC is 0.562, PR-AUC 0.148 and top-10% precision 16.0%. Scoring on 2026-09-27 covered 22,335 customers (22,302 currently ACTIVE). Zones rank scored ACTIVE customers: top 10% RED, next 20% AMBER, remainder GREEN.
- **Module A (`tower_alerts/`):** produces rule-based outage alerts with 74% outage recall, 12.5 h median lead time and 19% episode precision (1.5% base rate). Alerts use the nearest same-city field team.
- **Module B (`tower_ml/`):** predicts outages in the next 24 hours; recall is 71%, with ROC-AUC 0.84 and PR-AUC 0.53. Hardware and congestion are detected, while fibre_cut and power_cut are not.
- **Tower tables:** `tower_tables/` builds status, performance, profile, alert report and alert impact tables. These and combined alert outputs are written for the UI.
- **Offers analysis:** compares treatment and control outcomes, including recharge and 30-day churn. The overall effect is not significant.
- **Backend and dashboard:** package outputs are materialized as Parquet under `data/ui/`; FastAPI serves the SQLite-backed alert workflow to the Streamlit role-based pages.

The Module B hardware and congestion causes each recalled 29/29 and 3/3 outages, while fibre_cut and power_cut both recalled 0 outages. Module A uses the existing rule and backtest results; offers analysis reports treatment/control uplift and 95% confidence intervals.

```mermaid
flowchart TD
    CFG["config/config.yaml<br/>config/config_test.yaml"]
    CSV["config/reference/operator_packages.csv"]
    COMMON["simulator/common.py<br/>load_config, IDs, make_rng"]

    subgraph MAS["simulator/masters"]
        TOW["towers.py"]
        PKG["packages.py"]
        TEAM["field_teams.py"]
    end

    RUNM["simulator/run_masters.py"]
    RAWM[("data/raw/*_master/*.jsonl")]

    subgraph CUST["simulator/customers"]
        GEN["generator.py<br/>build_customer"]
        EVT["events.py<br/>customer and profile events"]
        CHOOK["hook.py<br/>burst and daily signups"]
    end

    subgraph BIL["simulator/billing"]
        BENG["engine.py<br/>package choice, recharge, quota and spend"]
        BEVT["events.py<br/>recharge and package events"]
        BHOOK["hooks.py<br/>package and recharge hooks, at-risk recharge gate"]
    end

    subgraph USE["simulator/usage"]
        UGEN["generator.py<br/>persona, usage event, health effect"]
        UHOOK["hook.py<br/>usage, billing and at-risk scale"]
    end

    subgraph TWR["simulator/towers"]
        TMODEL["model.py<br/>signal, health, failures"]
        TEVT["events.py<br/>metrics and network events"]
        THOOK["hook.py<br/>6 hourly steps per band"]
    end

    subgraph OFF["simulator/offers"]
        OMODEL["model.py<br/>offer types, rules, discounts, calendar"]
        OENGINE["engine.py<br/>holdout, frequency cap, triggers, acceptance"]
        OEVT["events.py<br/>offer_events"]
        OHOOK["hooks.py<br/>daily offers, acceptance and expiry"]
    end

    subgraph LIFE["simulator/lifecycle"]
        LMODEL["model.py<br/>churn and risk constants"]
        LENGINE["engine.py<br/>risk, churn and status transitions"]
        LEVT["events.py<br/>lifecycle_events"]
        LHOOK["hooks.py<br/>daily lifecycle decision"]
    end

    subgraph DIRTY["simulator/dirty"]
        DMODEL["model.py<br/>dirty rates and nullable fields"]
        DPROC["processor.py<br/>nulls, duplicates, late events"]
    end

    subgraph CORE["simulator/core"]
        CLOCK["clock.py<br/>SimClock"]
        STORE["state_store.py<br/>StateStore, customer_daily, offer_state,<br/>lifecycle state, delayed_events"]
        CKPT["checkpoint.py<br/>config_hash, resume"]
        ENGINE["engine.py<br/>Simulator, BandContext, post_hooks"]
    end

    subgraph ING["ingestion"]
        ISET["settings.py & topics.py<br/>9 topics, partition keys"]
        IADM["kafka_admin.py<br/>topic provisioning"]
        IREP["replay.py & producer.py<br/>async resumable replay, DLQ"]
        IMAS["masters_uploader.py<br/>gzip master snapshots"]
        ICON["consumer.py<br/>micro-batched S3 writer"]
    end

    DB[("state/sim_state.db")]
    HOOKS["hooks, in order<br/>customers → package → recharge → usage → tower → offer → lifecycle<br/>post_hooks: dirty data"]
    EVENTS[("JSONL event files")]
    KAFKA[("Kafka 3.9 KRaft<br/>9 event topics / 54 partitions")]
    S3B[("AWS S3 Bronze<br/>raw/masters & raw/events")]
    VERIFY["simulator/verify_core_pipeline.py"]

    CFG --> COMMON
    CSV --> PKG
    COMMON --> MAS
    MAS --> RUNM --> RAWM
    COMMON --> GEN
    TOW -->|"tower list"| GEN
    GEN --> CHOOK
    EVT --> CHOOK
    EVT -.->|"device_type_for"| UGEN
    UGEN --> UHOOK
    TOW -->|"tower list with neighbors"| UHOOK
    TOW -->|"tower list"| THOOK
    PKG -->|"package list"| BHOOK
    PKG -->|"package list"| UHOOK
    BENG --> BHOOK
    BEVT --> BHOOK
    BENG -.->|"quota deduction, spend"| UHOOK
    TMODEL --> THOOK
    TEVT --> THOOK
    UHOOK -.->|"band usage events"| THOOK
    THOOK -.->|"tower health, next band"| UHOOK
    PKG -->|"package list"| OHOOK
    UHOOK -.->|"band usage events"| OHOOK
    BHOOK -.->|"recharge events"| OHOOK
    OMODEL --> OENGINE
    OENGINE --> OHOOK
    OEVT --> OHOOK
    OHOOK -->|"offer_state and offer_daily"| STORE
    OHOOK --> HOOKS
    UHOOK -.->|"usage events"| LHOOK
    LMODEL --> LENGINE
    LENGINE --> LHOOK
    LEVT --> LHOOK
    LHOOK -->|"daily status and risk state"| STORE
    STORE -.->|"status and at-risk usage scale"| UHOOK
    STORE -.->|"at-risk recharge gate"| BHOOK
    DMODEL --> DPROC
    DPROC -->|"post_hooks"| HOOKS
    DPROC <-->|"delayed_events"| STORE
    CFG -->|"6 config_hash values"| CKPT
    CLOCK --> ENGINE
    CKPT --> ENGINE
    STORE --> ENGINE
    STORE <--> DB
    CHOOK --> HOOKS
    BHOOK --> HOOKS
    UHOOK --> HOOKS
    THOOK --> HOOKS
    LHOOK --> HOOKS
    ENGINE <--> HOOKS
    ENGINE --> EVENTS
    VERIFY -.->|"runs and checks"| ENGINE

    CFG --> ISET
    ISET --> IADM --> KAFKA
    EVENTS --> IREP --> KAFKA
    RAWM --> IMAS --> S3B
    KAFKA --> ICON --> S3B

    subgraph SILV["silver/"]
        SSET["settings.py"]
        SSPARK["spark_session.py"]
        SCOMMON["common.py"]
        SSCHEMA["schemas.py"]
        SBSYNC["bronze_sync.py"]
        SRUN["run.py"]
        SVERIFY["verify_silver.py"]
        subgraph STABLES["silver/tables/"]
            SDIMS["dims.py"]
            SCUSTOMERS["customers.py"]
            SUSAGE["usage.py"]
            SFACTS["facts.py"]
            SLIFECYCLE["lifecycle.py"]
            SNETWORK["network.py"]
        end
        SSET --> SSPARK
        SCOMMON --> SRUN
        SSCHEMA --> SRUN
        SSPARK --> SRUN
        SRUN --> SDIMS
        SRUN --> SCUSTOMERS
        SRUN --> SUSAGE
        SRUN --> SFACTS
        SRUN --> SLIFECYCLE
        SRUN --> SNETWORK
        SSET --> SBSYNC
    end

    LOCALBRONZE[("local data/bronze/")]
    SPARKTABLES["Spark tables"]
    SILVERDATA[("data/silver/ (Parquet)")]
    S3B --> SBSYNC --> LOCALBRONZE --> SPARKTABLES --> SILVERDATA --> SVERIFY
    SDIMS --> SPARKTABLES
    SCUSTOMERS --> SPARKTABLES
    SUSAGE --> SPARKTABLES
    SFACTS --> SPARKTABLES
    SLIFECYCLE --> SPARKTABLES
    SNETWORK --> SPARKTABLES
```

`common.py` is shared by everything: config loading, ID formats, and a seeded random generator per entity (`make_rng`), so the same entity always gets the same values.

The master builders read the config (and the Jazz package CSV) and `run_masters.py` writes them to `data/raw/`.

The customer generator uses the tower list to give each customer a home tower in their own city. `events.py` turns a new customer into `customer_events` and `profile_events` records. The customer hook decides how many customers sign up in each band.

The billing engine holds the rules for choosing a package, recharging, taking usage from package quotas and charging the rest from balance. The package hook buys, renews and expires packages, and the recharge hook tops up prepaid customers with a low balance.

The usage generator builds one usage record per customer per band. The usage hook runs it for every ACTIVE customer, passes the previous band's tower health, and then applies the billing rules to fill the package and spend fields. Towers passed to it must come from `add_neighbors(build_towers(cfg))`, so roaming to a neighbor tower works.

The tower model decides signal, health and failures. The tower hook runs after the usage hook, uses this band's usage events to get each tower's traffic, and writes `tower_metrics_events` and `network_events`.

The offer hook runs after the tower hook and before the lifecycle hook. It records per-band usage and recharge activity, resolves open offers at the end of Evening, and evaluates new offers with a deterministic ~10% control holdout and a 7-day / 30-day frequency cap.

The lifecycle hook runs last among the main hooks. It records each band's usage in `customer_daily`, makes the daily churn/inactivity decision at the end of Evening, updates hidden customer state, and emits `lifecycle_events`. Its status changes take effect from the next day's Night band.

The dirty-data post-hook (`simulator/dirty/processor.py`) runs after all main hooks and before JSONL output. It injects controlled nulls, exact duplicate events, and late events (persisted in SQLite `delayed_events` so stop-and-resume stays deterministic).

The engine combines the clock, the SQLite state store and the checkpoint, and calls hooks and post-hooks. Each hook returns `(topic, event)` pairs. `BandContext.band_events` lets a hook see the events of the hooks before it.

The ingestion layer (`ingestion/`) bridges local files to AWS S3 Bronze: `kafka_admin.py` provisions the 9 topics on the local Kafka 3.9 KRaft broker, `replay.py` and `producer.py` stream JSONL lines with asynchronous batching, atomic byte-offset checkpoints, and DLQ routing, `masters_uploader.py` uploads compressed master snapshots directly to `raw/masters/`, and `consumer.py` micro-batches Kafka records into date-partitioned `.jsonl.gz` objects in `raw/events/` before committing offsets.

## What happens in one time band

1. Open a SQLite transaction.
2. Run each hook in order; each returns the events it produced.
   - **Customer hook:** signs up this band's new customers (SQLite row plus `customer_events` and `profile_events`).
   - **Package hook:** expires, renews or buys packages for ACTIVE customers (`package_events`).
   - **Recharge hook:** tops up prepaid customers whose balance is below 50 PKR (`recharge_events`).
   - **Usage hook:** one `usage_events` record per ACTIVE customer, including customers who signed up in this same band. It reads the tower health saved at the end of the previous band, takes the usage from active package quotas first and charges the rest from balance (this can also write `package_events` for an exhausted package).
   - **Tower hook:** counts this band's traffic per tower from the usage events, runs six hourly steps per tower, writes `tower_metrics_events` and `network_events`, and saves the tower state.
   - **Offer hook:** records this band's usage and recharge activity, and at the end of Evening resolves open offers then evaluates new offers. Treatment customers can receive SENT, ACCEPTED or EXPIRED records; control customers get HELD with no sent offer. The rules enforce 7-day / 30-day frequency caps and one OPEN offer per customer.
   - **Lifecycle hook (last):** adds this band's usage to `customer_daily`; at the end of Evening it makes one daily lifecycle decision per customer and writes any `lifecycle_events`. A new status applies from the next day's Night band.
3. Run `post_hooks` (dirty data): release any `delayed_events` due at this band, inject deterministic nulls on non-envelope/non-primary-key fields, hold late events in SQLite `delayed_events` for future bands, and emit exact duplicate events.
4. Append the events to JSONL files, one file per topic.
5. Save the checkpoint (band index, next customer number) and commit the transaction.
6. Advance the clock. In live mode, wait between bands.

If a band crashes, the transaction rolls back and the band runs again. Events are deterministic (`event_id` comes from the seed), so any duplicates are removed by `event_id` downstream.

## Customer and usage model (Step 4)

**Customers.** The first `initial_burst_days` days bring initial customers, with a decaying shape (each day is `burst_decay` times the previous day, normalized). After that `new_per_day` customers sign up daily. A day's customers are split equally across its four bands. Customer numbers start at 1 (`C0000001`).

Profile fields are drawn from fixed shares set in `simulator/customers/events.py`:

| Field | Values (share) |
|---|---|
| `age_band` | 18-24 (25%), 25-34 (35%), 35-44 (22%), 45-54 (12%), 55+ (6%) |
| `gender` | male (60%), female (40%) |
| `language_pref` | Urdu (65%), English (25%), Regional (10%) |
| `arpu_band` | low, mid, high; prepaid leans low and mid (overall about 40/40/20) |
| `acquisition_channel` | retailer (55%), online (15%), campaign (15%), referral (10%), other (5%) |
| `device_type` | smartphone_android (62%), smartphone_ios (8%), feature_phone (30%) |

Phone and CNIC are masked from the start (`0334-xxxx09`, `xxxxx-xxxxx45-7`). The last CNIC digit follows gender (odd for male, even for female).

**Usage.** One record per ACTIVE customer per band:

- Each customer gets a persona from their device: feature phones are `call_heavy` or `sms_heavy` with almost no data; smartphones are `call_heavy`, `whatsapp_only` or `data_heavy`. The persona sets the daily average of on-net, off-net and international minutes, SMS and data (split into WhatsApp, social, video, browsing and other). After the Step 7 calibration the daily averages are lower (for example `call_heavy` about 6 on-net minutes and 30 MB a day).
- A fixed per-customer factor (0.5x to 1.8x) and a per-band noise (about plus or minus 25%) make customers differ. A day's use is split across the bands as Night 10%, Morning 30%, Afternoon 25%, Evening 35%.
- In 85% of bands the customer is on the home tower, otherwise on one of its three neighbor towers (same city). If the chosen tower is DOWN, the customer uses the home tower or a neighbor that is not DOWN; in a city with one tower the customer stays on the DOWN tower.
- `dropped_calls`: calls are estimated as minutes divided by 3, and each call drops with a base chance of 1.5% on a healthy tower. This chance is multiplied by 3 (DEGRADED), 8 (CRITICAL) or 20 (DOWN).
- Usage is taken from the active package first, then charged from balance at out-of-bundle rates; the three package and spend fields are filled (Step 7).

## Tower health model (Step 5)

Each tower has a signal (dBm) and a health state: HEALTHY (above -95 dBm), DEGRADED (-95 to -105), CRITICAL (below -105) or DOWN. A healthy tower can:

- fail suddenly (0.01% per hour), with no warning;
- fail slowly: the signal falls in a straight line over 1 to 7 days, then the tower goes DOWN;
- have a short dip of 2 to 8 hours that recovers by itself (a false alarm, 5 times more likely when load is above 1.0).

DOWN lasts 3 to 12 hours. Load is the band's real traffic (`active_users` from usage events divided by the tower's `capacity_users`), split over six hours with fixed weights. The hidden state (`precursor_active`, `failure_at`) stays in SQLite and is never published. Full details and numbers: `docs/core/step5_tower_health.md`.

## Billing model (Step 7)

- **Recharge:** a prepaid customer with a balance below 50 PKR recharges 100, 200, 300, 500 or 1000 PKR (by `arpu_band`) through retailer, easypaisa, jazzcash, app or card.
- **Packages:** a customer with no active package buys one with a small chance per band (about 15% of customers never do). The type follows the persona, the price tier follows `arpu_band`, prepaid customers buy only what they can afford, and package regions are mapped to our eight cities. Packages can auto-renew, expire, run out of quota (and be bought again as an add-on). `package_events` has six actions.
- **Spend:** quota is used first, then balance at out-of-bundle rates (on-net 1.5, off-net 2.5, international 15 PKR per minute, SMS 0.5 PKR, data 0.1 PKR per MB). `spend_from_package` is the value of the covered usage at those rates, not the PKR paid. A prepaid balance never goes below 0 (usage and `dropped_calls` are scaled down instead). Postpaid customers keep a balance of 0 and their bill is in `spend_from_balance`.
- **Calibration:** in an 11-day run with about 20,000 customers, prepaid spend was about 796 PKR per month and 53% of customers held a package. Full details and numbers: `docs/core/step7_billing.md`.

## Lifecycle and churn model (Step 8)

- **Daily decision:** once a day, at the end of the Evening band, every ACTIVE customer gets a churn chance: a small base chance times `(1 + risk score)` times noise (prepaid; postpaid is half). The risk score adds up four parts: price (by `arpu_band`), usage drop (last 7 days against the 28-day weekly average), network quality (dropped calls over calls in the last 7 days) and zero balance (prepaid only).
- **At-risk:** a hidden state (never published, never a model feature). A customer whose risk score crosses 0.75 uses 60% less and recharges rarely, and has 1.6x the churn chance, until the score stays low for 14 days.
- **Prepaid inactivity:** 14 days with no usage means SUSPENDED, 30 days means CHURNED. Postpaid has no balance, so it goes straight from ACTIVE to CHURNED. SUSPENDED customers can come back (REACTIVATED) with a recharge, 3% per day; CHURNED is final.
- **Reasons:** `churn_reason` (HIGH_PRICE, POOR_NETWORK, USAGE_DECLINE, INACTIVITY, COMPETITOR_OFFER) is ground truth only. SUSPENDED and CHURNED customers produce no usage events. Full details: `docs/core/step8_lifecycle.md`.

## Offers and promotions model (Step 9)

- **Six offer types:** `DATA_BOOST`, `CALL_BUNDLE`, `RECHARGE_BONUS`, `WEEKEND_SPECIAL`, `EVENT_OFFER` and `CRICKET_PACK`; the daily triggers use low balance (`balance`), usage rise (`usage_mix`), weekends (`weekend`) or 2026 calendar events (`event`: `PSL11_Final`, `Eid_ul_Adha`, `Independence_Day`, `England_Test1`).
- **Treatment/control holdout:** a deterministic ~10% of customers is held out as control (`HELD`, no offer sent); treatment customers receive `SENT`, then `ACCEPTED` or `EXPIRED`. The rules allow at most 1 offer per 7 days (max 3 in 30 days, including `HELD`) and at most 1 OPEN offer per customer at a time.
- **Acceptance:** accepting a discounted package offer deducts the discounted price for prepaid customers and emits a non-auto-renewing `package_events` PURCHASE; reaching a `RECHARGE_BONUS` target grants a free reward package. Full details: `docs/core/step9_offers.md`.

## Dirty data model (Step 10)

- **Post-hook injection:** runs after all simulation hooks and before JSONL write (`simulator/dirty/processor.py`), so inter-hook logic stays clean while Bronze/Silver ingestion gets realistic anomalies.
- **Three anomaly types:** ~1.5% null injection on non-envelope/non-primary-key fields, ~0.5% exact duplicate events (same `event_id`), and ~1.5% late events held in SQLite (`delayed_events`) for 1 to 8 bands (up to 48 hours) and emitted with their original `event_time`. Full details: `docs/core/step10_dirty_data.md`.

## Kafka ingestion model (Step 11)

- **Nine topics:** `customer_events`, `profile_events`, `usage_events`, `recharge_events`, `package_events`, `offer_events`, and `lifecycle_events` are partitioned by `customer_id`; `tower_metrics_events` is partitioned by `tower_id`; `network_events` is partitioned by `region` (6 partitions each = 54 partitions total, 30-day retention on a local WSL2 Kafka 3.9 KRaft broker).
- **Resumable async replay & DLQ:** `ingestion/replay.py` reads local `.jsonl` files, uses asynchronous batching (`batch_size=256KB`, `linger_ms=50`) with non-blocking error callbacks (~25k+ msg/sec), tracks line offsets atomically in `state/producer_ckpt.json` so restarts never duplicate already-sent lines, supports `--limit` for bounded smoke tests, and routes malformed JSON lines to a Dead Letter Queue instead of crashing. Full details: `docs/core/step11_kafka_ingestion.md`.

## S3 Bronze storage model (Step 12 & Step 13 Backfill)

- **Masters vs. events:** `ingestion/masters_uploader.py` compresses `tower_master`, `packages_master`, and `field_teams_master` into `s3://churnguard-data-bilawal/raw/masters/<master>/snapshot_date=YYYY-MM-DD/<master>.jsonl.gz`.
- **At-least-once S3 consumer:** `ingestion/consumer.py` consumes all 9 Kafka topics (54 partitions), groups records into micro-batches (`batch_records=50000`, `batch_seconds=15` for full backfill; `batch_records=5000`, `batch_seconds=60` default), writes gzip-compressed NDJSON files partitioned by topic and PKT event date (the date part of event_time) (`raw/events/<topic>/dt=YYYY-MM-DD/batch_<utc>_<uuid8>.jsonl.gz`, plus `raw/dlq/dt=YYYY-MM-DD/` for unparseable payloads), and calls `consumer.commit()` only after every S3 `put_object` call succeeds. Full 180-day backfill completed with **17,419,605 local events; S3 Bronze 17,589,554 objects-lines (17,321,950 unique event_id)** and **0 DLQ** records. Full details: `docs/core/step12_s3_bronze.md`.
- **Parquet upload layout:** `raw/` is the existing Bronze area; `ingestion/medallion_uploader.py` maps local `data/silver/`, `data/gold/`, `data/models/`, and `data/ui/` to `cleansed/`, `curated/`, `models/`, and `ui/`, preserving relative Parquet paths.

## Silver model (Step 14)

- Silver runs PySpark 4.2.1 in local mode on WSL2 Ubuntu with Java 17 and writes snappy-compressed Parquet to `data/silver/`.
- `python -m silver.bronze_sync` syncs S3 Bronze into `data/bronze/` from a Windows PowerShell venv; the completed sync covered 4,658 files (691 MB).
- Silver contains 20 tables across dimensions, customer status history, facts, derived tables, and staging.
- Dimensions include `dim_tower` (110), `dim_package` (29), `dim_field_team` (25), `tower_neighbors` (330), `dim_customer` (29,515), and `customers_current` (29,515).
- Customer history is SCD2 (`customer_status_history`, 37,810); facts include `fact_usage` (14,990,217, partitioned by `event_date`), `fact_recharge` (281,314), `fact_package_events` (828,631), `fact_offer_events` (680,139), `fact_lifecycle_events` (8,295), `fact_network_events` (292), and `fact_tower_metrics` (474,035).
- Derived tables are `subscriptions` (225,111), `offers` (363,259), `outages` (146), and `tower_hourly_grid` (475,200); staging tables are `customer_events` (29,512) and `profile_events` (29,515).
- Rules: deduplicate by `event_id`, quarantine rejects under `_rejects/` (currently 0), keep nulls with deterministic imputation only and a `<col>_imputed` flag, derive `event_date` from `event_time` in PKT, and mark orphans with `customer_known`, `tower_known`, and `package_known`.
- Each table has a DQ report under `_dq/<table>.json`; run metadata is in `_manifest/`. Silver has no features or labels; never use `churn_reason`, `at_risk`, or `inactivity_days` as Gold features.
- Verification: `python -m silver.verify_silver` reports `RESULT PASS`. Details: [docs/core/step14_silver.md](docs/core/step14_silver.md).

### Silver table flow

```mermaid
flowchart TD
    BRONZETOPICS["Bronze topics"] --> CLEAN["Clean: dedup, rejects, imputation"]
    CLEAN --> FACTS["Facts"]
    CLEAN --> CUSTOMERPROFILE["customer_events + profile_events"]
    CUSTOMERPROFILE --> DIMCUSTOMER["dim_customer"]
    CLEAN --> LIFECYCLE["lifecycle_events"]
    LIFECYCLE --> STATUSHISTORY["customer_status_history"]
    STATUSHISTORY --> CURRENTCUSTOMERS["customers_current"]
    CLEAN --> PACKAGEEVENTS["package_events"]
    PACKAGEEVENTS --> SUBSCRIPTIONS["subscriptions"]
    CLEAN --> OFFEREVENTS["offer_events"]
    OFFEREVENTS --> OFFERS["offers"]
    CLEAN --> NETWORKEVENTS["network_events"]
    NETWORKEVENTS --> OUTAGES["outages"]
    CLEAN --> TOWERMETRICS["tower_metrics"]
    CLEAN --> DIMTOWER["dim_tower"]
    TOWERMETRICS --> TOWERGRID["tower_hourly_grid"]
    OUTAGES --> TOWERGRID
    DIMTOWER --> TOWERGRID

    classDef done fill:#d4edda,stroke:#2e7d32,color:#000
    class BRONZETOPICS,CLEAN,FACTS,CUSTOMERPROFILE,DIMCUSTOMER,LIFECYCLE,STATUSHISTORY,CURRENTCUSTOMERS,PACKAGEEVENTS,SUBSCRIPTIONS,OFFEREVENTS,OFFERS,NETWORKEVENTS,OUTAGES,TOWERMETRICS,DIMTOWER,TOWERGRID done
```

## Project structure

```text
config/                 Runtime and test configuration; reference inputs
  reference/            Jazz package CSV and its source note
data/                   Generated output (git-ignored)
  raw/                  Generated master-data and event JSONL output
  bronze/               S3 Bronze files synced for Silver
  silver/               Silver Parquet tables and metadata
  reference/            Source snapshots used during development
  test_run*/            Output of the verification script
docs/                   Project, schema, and data-flow documentation
  core/                 Simulator core, tower health, billing, lifecycle, offers, dirty-data, Kafka, and S3 notes
  medallion/            Bronze and Silver layer documentation
  master/               Master-data summary and data flow
  schema/               Event schemas (event_schemas.md)
  tools/                Package-data scraping notes
gold/                   settings, features, labels, run, verify_gold
churn_model/            churn model training
  train.py              Model training and scoring
offers_analysis/        Treatment/control offer uplift analysis
  run.py                Analysis entry point
tower_alerts/           Module A rule-based tower alerts
  rules.py              Alert rules and backtest metrics
  run.py                Alert history and UI entry point
tower_tables/           Tower status, performance, profile and impact tables
  run.py                Tower-table entry point
tower_ml/               Module B tower-outage risk model
  train.py              ML dataset, training and evaluation
backend/                FastAPI backend, SQLAlchemy and authentication
  settings.py, db.py, models.py, security.py, main.py
  routers/auth.py       Signup, login and current-user routes
  routers/tower.py      Tower alert workflow routes
  seed_demo.py          Demo account and database seeding
ingestion/              Kafka and AWS S3 Bronze pipeline
  settings.py           Kafka/S3 config loader and topic retention/partition defaults
  topics.py             9-topic registry and deterministic partition key mapping
  kafka_admin.py        Idempotent Kafka topic creation via AdminClient
  producer.py           Async batched Kafka producer wrapper with flush and DLQ support
  replay.py             Resumable JSONL-to-Kafka replay with atomic checkpointing
  masters_uploader.py   Gzip snapshot uploader for master tables to S3 raw/masters/
  consumer.py           Micro-batched Kafka-to-S3 Bronze consumer with at-least-once commits
simulator/
  core/                 Four-band clock, simulation engine (`post_hooks`), checkpoints, state store
  customers/            Customer generator, customer and profile events, signup hook
  usage/                Usage generator and usage hook
  billing/              Recharge and package rules, billing events, package and recharge hooks
  towers/               Tower health model, hourly and outage events, tower hook
  lifecycle/            Churn risk, lifecycle events and daily lifecycle hook
  offers/               Offer rules, treatment/control holdout, offer_events and offer hook
  dirty/                Post-hook dirty data model and processor (nulls, duplicates, late events)
  masters/              Tower, package, and field-team master builders
  common.py             Shared config, ID, and random-seed helpers
  run_masters.py        Master-data generation entry point
  verify_core_pipeline.py   End-to-end check of all hooks and dirty-data post-hook (16 checks)
silver/                 PySpark Silver ETL package
  settings.py           Silver paths, Spark defaults, and S3 settings
  spark_session.py      Local Spark session setup
  common.py             Shared Silver transformations and helpers
  schemas.py            Silver table schemas
  bronze_sync.py        S3 Bronze to local data/bronze/ sync
  run.py                Silver table ETL entry point
  verify_silver.py      Silver data quality and row-count verification
  tables/               dims, customers, usage, facts, lifecycle, network modules
data/ui/                Parquet datasets read by the dashboard
ui/                     Streamlit role-based dashboard
  app.py, data.py, api_client.py, settings.py
  views/                overview, alerts, towers, tower_detail, customers,
                        customer_detail, churn, offers, teams (9 pages)
    _components.py      Shared page components
  customer_tables.py    Customer table output builder
  common.py             Shared helpers; tower_alerts imports nearest_team and to_pkt
demo/                   Tower alert demo scripts
  tower_down.py         Create a tower-down alert demo
  tower_recover.py      Recover the demo tower
  cleanup.py            Remove demo state
state/                  SQLite runtime state and producer checkpoints (git-ignored)
tests/                  Automated tests (341 passed, 10 skipped)
  test_silver_*.py      Silver ETL tests (run in WSL)
tools/                  Source-checking and package-data scripts
```

## Key design rules

- **Time:** the simulated clock moves in four six-hour bands per day (Night, Morning, Afternoon, Evening). History runs fast (backfill, 180 days), then the simulator can continue live. Tower state uses an hour index (`band index x 6 + hour`).
- **Events vs state:** events are the real data and go to JSONL, then Kafka, then S3. The SQLite state store only remembers what the simulator needs to continue (balances, packages, status, tower state, offers, delayed events, the current band) and keeps no history. Do not delete `state/` during a run.
- **Reproducible:** a fixed seed plus a per-entity random generator, so adding customers or towers later does not change existing ones.
- **Resumable:** a restart continues from the saved band. The verification script stops runs midway and checks that both clean and dirty resumed outputs match full runs.
- **Config fingerprint:** `seed`, `start_date`, and the four `ids` values form a `config_hash`. If any of these change after a run has started, the simulator stops instead of mixing old and new data. Scale settings (customers, history days, rates) can change.
- **No zone or city copies:** `customer_events` has no zone, and SQLite has no city column. A customer's connected tower changes from band to band, so zone and city come from the tower (`tower_id` joined to the tower master).
- **Shared device type:** `device_type_for(cfg, n)` gives the same device every time, so the customer event and the usage generator always agree.
- **Hidden ground truth:** at-risk state, churn reasons, and the tower failure state (`precursor_active`, `failure_at`) are never published as events or model features.
- **Tower traffic is real:** tower load comes from the band's usage events, not from a guess. Tower failures reach usage one band later. DOWN hours have no tower metrics event, so tower totals are not equal to totals taken from usage events.
- **Real package prices:** package prices come from real Jazz packages and are much cheaper per unit than the out-of-bundle rates, so buying a package makes sense for customers.
- **At-least-once Bronze delivery:** `ingestion/consumer.py` never commits Kafka consumer offsets until every S3 `put_object` call in the micro-batch succeeds; a failed upload leaves offsets uncommitted for safe retry, and downstream Silver ETL deduplicates by `event_id`.

## Setup

From the project root in PowerShell:

```powershell
python -m venv venv
.\venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

## Run

Generate master data using the main configuration:

Run in PowerShell:

```powershell
python -m simulator.run_masters --config config/config.yaml
```

Use the smaller configuration for a test-sized master-data run:

Run in PowerShell:

```powershell
python -m simulator.run_masters --config config/config_test.yaml
```

Run the test suite in PowerShell (last reported: 341 passed, 10 skipped; Silver tests are skipped on Windows and run in WSL):

```powershell
python -m pytest tests -q
```

Sync Bronze files from S3 to `data/bronze/` using the Windows venv:

Run in PowerShell:

```powershell
.\venv\Scripts\Activate.ps1
python -m silver.bronze_sync
```

Run the Silver ETL and verify it using the WSL venv:

Run in WSL Ubuntu:

```bash
source ~/venvs/churnguard/bin/activate
python -m silver.run --table all
python -m silver.verify_silver
```

Run Silver tests in WSL (not Windows):

```bash
source ~/venvs/churnguard/bin/activate
python -m pytest tests/test_silver_*.py -v
```

Run Gold and model solutions in WSL:

```bash
source ~/venvs/churnguard/bin/activate
python -m gold.run
python -m gold.verify_gold
python -m churn_model.train
python -m tower_ml.train
python -m offers_analysis.run
```

`tower_ml.train` takes roughly 16 minutes.

Run tower alerts and UI tables in Windows PowerShell:

```powershell
python -m tower_alerts.run
python -m tower_tables.run
python -m ui.customer_tables
python -m ui.build_ui_data
```

Seed demo users in Windows PowerShell after setting `DEMO_PASSWORD` in the environment:

```powershell
python -m backend.seed_demo
```

Start the API in Windows PowerShell (terminal 1):

```powershell
uvicorn backend.main:app --reload
```

Start Streamlit in Windows PowerShell (terminal 2):

```powershell
streamlit run ui/app.py
```

Run the tower-down demo in Windows PowerShell:

```powershell
python -m demo.tower_down --tower T02011
```

Recover the demo tower in Windows PowerShell:

```powershell
python -m demo.tower_recover --tower T02011
```

Clean up the demo in Windows PowerShell:

```powershell
python -m demo.cleanup
```

Run the end-to-end check of the customer, billing, usage, tower, offer, lifecycle and dirty-data pipeline (test config; it writes only to `data/test_run*` and `state/test_sim*.db` and deletes them first):

Run in PowerShell:

```powershell
python -m simulator.verify_core_pipeline
```

It runs clean and dirty simulations (normal, same seed again, stopped and resumed) and prints PASS or FAIL for sixteen checks. These cover same-seed output (all nine topics), resume matching a full run, event counts and envelopes, masked phone and CNIC, valid customer and tower references, tower metrics and outage pairs, hidden-state privacy, tower dropped-call totals, recharge and package validity, usage spend and package fields, non-negative balances, lifecycle transitions, no usage for SUSPENDED or CHURNED customers, offer validation (`offer_events` groups, actions, trigger rules, and package purchase links), and dirty-data injection (nulls, duplicates, late arrivals, and dirty stop/resume determinism). The script raises the failure rates for its own run so that the short test has outages; the real constants in `simulator/towers/model.py` do not change.

Start the WSL2 Kafka 3.9 KRaft broker (once per reboot):

Run from PowerShell:

```powershell
wsl -d Ubuntu-22.04 -e bash -lc '/home/bilawal/kafka_2.13-3.9.2/bin/kafka-server-start.sh -daemon /home/bilawal/kafka_2.13-3.9.2/config/kraft/server.properties'
```

Provision the 9 Kafka topics:

Run in PowerShell:

```powershell
python -m ingestion.kafka_admin --config config/config.yaml
```

Replay local JSONL events into Kafka (use `--limit` for a bounded smoke test or omit it for full resumable replay):

Run in PowerShell:

```powershell
python -m ingestion.replay --config config/config_test.yaml --raw-dir data/test_run_dirty --limit 10
python -m ingestion.replay --config config/config.yaml --raw-dir data/raw --checkpoint state/producer_ckpt.json
```

Upload master snapshots and consume Kafka topics into AWS S3 Bronze (`raw/`):

Run in PowerShell:

```powershell
python -m ingestion.masters_uploader --config config/config.yaml --raw-dir data/raw
python -m ingestion.consumer --config config/config.yaml --idle-timeout-ms 5000
```

Master-data output is written under `data/raw/`. Full 180-day Bronze ingestion (**17,419,605 local events; S3 Bronze 17,589,554 objects-lines (17,321,950 unique event_id)**) is complete; Step 14 Silver ETL and `verify_silver` have passed.

## Configuration

`config/config.yaml` is the real configuration and `config/config_test.yaml` is a small one for tests (5 days, 100 customers, 1 to 3 towers per city).

| Section | What it controls |
|---|---|
| `seed`, `start_date`, `history_days` | Reproducibility and the simulated time range |
| `ids` | ID prefixes and widths (customers `C0000001`, towers `T01001`) |
| `customers` | Initial burst, burst length and decay (`burst_decay`), new customers per day, prepaid share |
| `geography` | Eight cities: customer share, towers, field teams |
| `churn`, `towers` | Churn target and timings; tower health thresholds (`critical_load`, signal thresholds, `failure_precursor_share`) |
| `dirty_data` | Deliberate nulls, duplicates, and late events |
| `kafka`, `s3` | Broker connection, topic retention, bucket name, and S3 micro-batching settings |

The profile shares, persona tables and usage constants live in code (`simulator/customers/events.py` and `simulator/usage/generator.py`), the tower model constants (failure rates, durations, signal levels, hourly weights) live in `simulator/towers/model.py` and `simulator/towers/hook.py`, and the billing constants (recharge amounts and shares, channel shares, buying chances, out-of-bundle rates, region mapping) live in `simulator/billing/engine.py`, not in the config.

## Roles and login

- **FT (field team):** can see only their own team's alerts and can Acknowledge or Resolve them.
- **RT (retention):** can access customers, churn, offers and towers.
- **MG (management):** can access all pages, including Teams.
- **Signup:** an FT `team_id` must exist in `data/silver/dim_field_team`; RT and MG signups require the invite codes configured in `.env`.
- **Secrets:** `JWT_SECRET`, invite codes and `DEMO_PASSWORD` belong in `.env`. `.env` is not committed; use `.env.example` as the template. Do not put real passwords or invite codes in this README.

## Known limitations

- The churn model's ROC-AUC of 0.562 is modest because about 90% of simulator churn comes from `HIGH_PRICE` and `COMPETITOR_OFFER`.
- `POOR_NETWORK` and `USAGE_DECLINE` are less likely churn causes in this simulator.
- Fibre-cut and power-cut outages are not detected as precursors, so alerts catch them only after the outage starts.
- MEDIUM alerts are noisy and produce false alarms.
- Offers have no significant overall effect on recharge or 30-day churn.
- Complaints data and a complaints model are not implemented.
- All data is synthetic.
- Churn zones rank scored ACTIVE customers on the score date recorded in `churn_scores.parquet`: top 10% RED, next 20% AMBER, remainder GREEN; SUSPENDED/CHURNED retain their status and unscored customers are NOT_SCORED.
- Module B selects the model using test PR-AUC, so this is an optimistic model-selection result.
- The UI reads Parquet files under `data/ui/`; live streaming is not implemented yet.
- The tower profile tier named `Needs attention` is shown in the UI as `Lowest 20%`.

## Documentation

- `docs/schema/event_schemas.md`: event and master schemas, Kafka keys, S3 partitions
- `docs/core/step3_simulator_core.md`: simulator core design
- `docs/core/step5_tower_health.md`: tower health design and numbers
- `docs/core/step7_billing.md`: recharge, packages and spend design and numbers
- `docs/core/step8_lifecycle.md`: lifecycle, at-risk state and churn rules
- `docs/core/step9_offers.md`: offers, treatment/control holdout and trigger rules
- `docs/core/step10_dirty_data.md`: dirty data injection rules and verification
- `docs/core/step11_kafka_ingestion.md`: Kafka 9-topic provisioning, async resumable replay, checkpointing, and DLQ
- `docs/core/step12_s3_bronze.md`: S3 Bronze master snapshots, micro-batched consumer, 17.5M backfill runbook, and at-least-once commits
- `docs/core/step14_silver.md`: Silver PySpark ETL, table rules, and verification
- `docs/core/step15_gold.md`: Gold churn features and label
- `docs/core/step16_model.md`: churn model training and metrics
- `docs/core/step17_tower_alerts.md`: tower alert rules and backtest
- `docs/core/step18_offers_analysis.md`: treatment/control offers uplift analysis
- `docs/core/step19_tower_tables.md`: tower status, performance, profile and impact tables
- `docs/core/step20_tower_ml.md`: tower outage-risk ML dataset and evaluation
- `docs/core/step21_ui_data.md`: UI Parquet tables, including customer tables
- `docs/core/step22_backend.md`: FastAPI authentication, alert workflow and database setup
- `docs/core/step23_ui.md`: role-based Streamlit UI and customer/analytics pages
- `docs/core/step24_ui_customers.md`: customer and analytics UI details
- `docs/core/step25_demo.md`: tower alert demo workflow
- `docs/core/step28_s3_medallion.md`: upload local Silver, Gold, model and UI Parquet files to S3
- `docs/medallion/silver_layer.md`: Silver layer documentation
- `docs/medallion/`: Bronze and Silver layer documentation
- `docs/master/`: master-data summary and data flow
- `docs/tools/`: how the Jazz package data was collected






















Requested chat rename
Completed with input: {
  "title": "Update project README",
  "automatic": true
}

Read , lines 1 to 240
Completed with input: {
  "path": "C:\\Users\\HM Traders\\Desktop\\Netsol\\Projects\\churnguard\\README.md",
  "view_range": [
    1,
    240
  ]
}

Read , lines 241 to 480
Completed with input: {
  "path": "C:\\Users\\HM Traders\\Desktop\\Netsol\\Projects\\churnguard\\README.md",
  "view_range": [
    241,
    480
  ]
}

Read , lines 481 to 700
Completed with input: {
  "path": "C:\\Users\\HM Traders\\Desktop\\Netsol\\Projects\\churnguard\\README.md",
  "view_range": [
    481,
    700
  ]
}

Find files matching `docs/core/step{15,16,17,18,19,20,21,22,23,24,25}*`

Read 
Completed with input: {
  "path": "C:\\Users\\HM Traders\\Desktop\\Netsol\\Projects\\churnguard\\docs\\core\\step24_ui_customers.md"
}

Read 
Completed with input: {
  "path": "C:\\Users\\HM Traders\\Desktop\\Netsol\\Projects\\churnguard\\docs\\core\\step23_ui.md"
}

Read 
Completed with input: {
  "path": "C:\\Users\\HM Traders\\Desktop\\Netsol\\Projects\\churnguard\\docs\\core\\step22_backend.md"
}

Read 
Completed with input: {
  "path": "C:\\Users\\HM Traders\\Desktop\\Netsol\\Projects\\churnguard\\docs\\core\\step25_demo.md"
}

Find files matching `ui/**/*.py`

Find files matching `backend/**/*.py`

Read , lines 385 to 495
Completed with input: {
  "path": "C:\\Users\\HM Traders\\Desktop\\Netsol\\Projects\\churnguard\\README.md",
  "view_range": [
    385,
    495
  ]
}

README ki requested sections aur existing docs links align kar raha hoon; test command nahi chalaunga, aapke diye hue count ko hi use karunga.

Edit 

Search for `nearest_team|to_pkt`

"Apply Patch" failed
Completed with input: "*** Begin Patch\n*** Update File: README.md\n@@\n gold/                   settings, features, labels, run, verify_gold\n churn_model/            churn model training\n   train.py              Model training and scoring\n+  outputs/              Model, scores, metrics and feature importance under data/\n offers_analysis/        Treatment/control offer uplift analysis\n   run.py                Analysis entry point\n tower_alerts/           Module A rule-based tower alerts\n   rules.py              Alert rules and backtest metrics\n   run.py                Alert history and UI entry point\n@@\n tower_ml/               Module B tower-outage risk model\n   train.py              ML dataset, training and evaluation\n+backend/                FastAPI backend, SQLAlchemy and authentication\n+  settings.py, db.py, models.py, security.py, main.py\n+  routers/auth.py       Signup, login and current-user routes\n+  routers/tower.py      Tower alert workflow routes\n+  seed_demo.py          Demo account and database seeding\n ingestion/              Kafka and AWS S3 Bronze pipeline\n@@\n-ui/                     Streamlit dashboard\n-  app.py                Streamlit app\n-  common.py             Shared UI helpers\n-  build_ui_data.py      UI Parquet build entry point\n-  pages/\n-    1_Field_Team.py     Field Team page\n+data/ui/                Parquet datasets read by the dashboard\n+ui/                     Streamlit role-based dashboard\n+  app.py, data.py, api_client.py, settings.py\n+  views/                overview, alerts, towers, tower_detail, customers,\n+                        customer_detail, churn, offers, teams (9 pages)\n+    _components.py      Shared page components\n+  customer_tables.py    Customer table output builder\n+  common.py             Shared helpers; tower_alerts uses nearest_team and to_pkt\n+demo/                   Tower alert demo scripts\n+  tower_down.py         Create a tower-down alert demo\n+  tower_recover.py      Recover the demo tower\n+  cleanup.py            Remove demo state\n state/                  SQLite runtime state and producer checkpoints (git-ignored)\n-tests/                  Automated tests (341 passed)\n+tests/                  Automated tests (341 passed, 10 skipped)\n   test_silver_*.py      Silver ETL tests (run in WSL)\n@@\n Run Gold and model solutions in WSL:\n \n Run in WSL Ubuntu:\n@@\n python -m tower_ml.train\n python -m offers_analysis.run\n ```\n \n-`tower_ml.train` takes roughly 16 minutes.\n+`tower_ml.train` takes roughly 16 minutes.\n \n-Run tower alerts and UI tables in Windows PowerShell:\n+Run tower alerts and UI tables in Windows PowerShell:\n \n ```powershell\n python -m tower_alerts.run\n python -m tower_tables.run\n+python -m ui.customer_tables\n python -m ui.build_ui_data\n-streamlit run ui/app.py\n ```\n \n+Seed demo users in Windows PowerShell after setting `DEMO_PASSWORD` in the environment:\n+\n+```powershell\n+python -m backend.seed_demo\n+```\n+\n+Start the API in Windows PowerShell (terminal 1):\n+\n+```powershell\n+uvicorn backend.main:app --reload\n+```\n+\n+Start Streamlit in Windows PowerShell (terminal 2):\n+\n+```powershell\n+streamlit run ui/app.py\n+```\n+\n+Run the tower-down demo in Windows PowerShell:\n+\n+```powershell\n+python -m demo.tower_down --tower T02011\n+```\n+\n+Recover the demo tower in Windows PowerShell:\n+\n+```powershell\n+python -m demo.tower_recover --tower T02011\n+```\n+\n+Clean up the demo in Windows PowerShell:\n+\n+```powershell\n+python -m demo.cleanup\n+```\n+\n@@\n ## Configuration\n@@\n The profile shares, persona tables and usage constants live in code (`simulator/customers/events.py` and `simulator/usage/generator.py`), the tower model constants (failure rates, durations, signal levels, hourly weights) live in `simulator/towers/model.py` and `simulator/towers/hook.py`, and the billing constants (recharge amounts and shares, channel shares, buying chances, out-of-bundle rates, region mapping) live in `simulator/billing/engine.py`, not in the config.\n \n+## Roles and login\n+\n+- **FT (field team):** can see only their own team's alerts and can Acknowledge or Resolve them.\n+- **RT (retention):** can access customers, churn, offers and towers.\n+- **MG (management):** can access all pages, including Teams.\n+- **Signup:** an FT `team_id` must exist in `data/silver/dim_field_team`; RT and MG signups require the invite codes configured in `.env`.\n+- **Secrets:** `JWT_SECRET`, invite codes and `DEMO_PASSWORD` belong in `.env`. `.env` is not committed; use `.env.example` as the template. Do not put real passwords or invite codes in this README.\n+\n ## Known limitations\n \n-- The churn model's ROC-AUC of 0.60 is modest because about 90% of churn from `HIGH_PRICE` and `COMPETITOR_OFFER` is linked more to simulator behavior and chance than to stable model features.\n-- `POOR_NETWORK` and `USAGE_DECLINE` churn are rarer and harder for the model to distinguish.\n-- Fibre-cut and power-cut outages usually have no precursor signal, so the early-warning rules miss them and may only create a HIGH alert after the outage starts.\n+- The churn model's ROC-AUC of 0.60 is modest: about 90% of simulator churn comes from `HIGH_PRICE` and `COMPETITOR_OFFER`, which are less tied to observed behavior.\n+- `POOR_NETWORK` and `USAGE_DECLINE` are less likely churn causes in this simulator.\n+- Fibre-cut and power-cut outages are not detected as precursors, so alerts catch them only after the outage starts.\n - MEDIUM alerts are noisy and produce false alarms.\n - Offers have no significant overall effect on recharge or 30-day churn.\n - Complaints data and a complaints model are not implemented.\n - All data is synthetic.\n-- Module B selects the model using test PR-AUC, so this is an optimistic model-selection result.\n+- Churn zones are rank-based on the score date recorded in `churn_scores.parquet`: top 10% RED, next 20% AMBER, and the rest GREEN.\n+- Module B selects the model using test PR-AUC, so this is an optimistic model-selection result.\n+- The UI reads Parquet files under `data/ui/`; live streaming is not implemented yet.\n - The tower profile tier named `Needs attention` is shown in the UI as `Lowest 20%`.\n@@\n - `docs/core/step19_tower_tables.md`: tower status, performance, profile and impact tables\n - `docs/core/step20_tower_ml.md`: tower outage-risk ML dataset and evaluation\n+- `docs/core/step21_ui_data.md`: UI Parquet tables, including customer tables\n+- `docs/core/step22_backend.md`: FastAPI authentication, alert workflow and database setup\n+- `docs/core/step23_ui.md`: role-based Streamlit UI and customer/analytics pages\n+- `docs/core/step24_ui_customers.md`: customer and analytics UI details\n+- `docs/core/step25_demo.md`: tower alert demo workflow\n*** End Patch\n"
Tool execution failed: Failed to apply patch: Error: Failed to find expected lines in C:\Users\HM Traders\Desktop\Netsol\Projects\churnguard\README.md:
Run Gold and model solutions in WSL:

Run in WSL Ubuntu:

Read , lines 365 to 445
Completed with input: {
  "path": "C:\\Users\\HM Traders\\Desktop\\Netsol\\Projects\\churnguard\\README.md",
  "view_range": [
    365,
    445
  ]
}

Read , lines 510 to 680
Completed with input: {
  "path": "C:\\Users\\HM Traders\\Desktop\\Netsol\\Projects\\churnguard\\README.md",
  "view_range": [
    510,
    680
  ]
}

Edit 

Edit 

Edit 

Ran terminal command: git --no-pager diff --stat README.md; git status --short

Read , lines 1 to 115
Completed with input: {
  "path": "C:\\Users\\HM Traders\\Desktop\\Netsol\\Projects\\churnguard\\README.md",
  "view_range": [
    1,
    115
  ]
}

Read , lines 435 to 515
Completed with input: {
  "path": "C:\\Users\\HM Traders\\Desktop\\Netsol\\Projects\\churnguard\\README.md",
  "view_range": [
    435,
    515
  ]
}

Read , lines 550 to 700
Completed with input: {
  "path": "C:\\Users\\HM Traders\\Desktop\\Netsol\\Projects\\churnguard\\README.md",
  "view_range": [
    550,
    700
  ]
}

Read , lines 690 to 760
Completed with input: {
  "path": "C:\\Users\\HM Traders\\Desktop\\Netsol\\Projects\\churnguard\\README.md",
  "view_range": [
    690,
    760
  ]
}

Ran terminal command: git --no-pager diff --check -- README.md; git --no-pager diff --stat README.md

README mein status steps 15–25, architecture diagrams, project structure, run commands, roles/login, known limitations aur docs list update ki. Test command nahi chalaya; README mein aapka diya count, **341 passed, 10 skipped**, likha hai.

`README.md` ka diff stat:

```text
 README.md | 164 ++++++++++++++++++++++++++++++++++++++++++++------------------
 1 file changed, 118 insertions(+), 46 deletions(-)
```

Worktree mein `.vscode/` untracked hai; use nahi chheda.

Everything up-to-date
 M README.md
?? .vscode/
