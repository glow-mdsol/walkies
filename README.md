# Walkies

**Walkies** is an open-source web application designed for individuals with diabetes across all regimens (**Closed-Loop AID Pumps** such as MiniMed 780G and Tandem Control-IQ, **Standard Insulin Pumps**, **Multiple Daily Injections / MDI**, and **Non-Insulin / Lifestyle therapy**, as well as **Non-Diabetic CGM users**) and wearable users across **multi-sport activities** (walking, hiking, running, cycling, strength/resistance training, HIIT, swimming, rowing, yoga, and indoor non-GPS sessions).

The platform aligns and visualizes both **per-activity performance metrics** (heart rate, personalized `%HRR` zones, pace, cadence, power, elevation profile, outdoor distance or indoor elapsed-time axes) and **24-hour / multi-day Garmin intraday step and activity epochs (`15-minute` buckets)** with physiological and glycemic signals (continuous blood glucose from Medtronic CareLink, Dexcom Share/Clarity, and Tandem t:connect, basal deliveries, bolus timing, closed-loop automation, and active insulin-on-board).

---

## Key Features

- **Multi-Sport Activity Support & Indoor Non-GPS Parity**: Imports all recorded Garmin exercise sports (`session`/`sport`/`lap`/power/cadence FIT parsing), automatically classifies physiological modality (`aerobic`, `interval`, `resistance`, `mixed`) with 2-click manual overrides and library filtering, renders time-axis charts (`elapsed_min`) and power/HR-drift decoupling for indoor workouts without GPS, and detects back-to-back paired sessions (`<= 60 min`, e.g., resistance before aerobic).
- **Personalized Heart Rate Reserve (`%HRR`) & Weight-Based Recovery**: Replaces generic HR defaults with ACSM Karvonen `%HRR` intensity zones using user-configured `max_hr` (or Tanaka `208 - 0.7 × age`), manual or Garmin-synced `resting_hr`, and optional `weight_kg` for concrete `0.4 g/kg` bedtime recovery carbohydrate estimates (Scott et al., 2021).

- **24-Hour & Multi-Day Epochal Activity Correlation**: Ingests 15-minute Garmin intraday step counts, active time, heart rate, and activity classifications (`sedentary`, `walking`, `running`, `cycling`, `generic`) and correlates them with 24-hour CGM traces, IOB, and 1–2 hour post-activity lag glucose changes across 1-day, 7-day, 14-day, and 30-day rolling windows.
- **One-Handed Mobile Food Logging & Offline Support**: Mobile-first PWA food & fueling logger with **1-Tap Log Now** tiles for prior foods (with `Undo` toast), **Open Food Facts barcode scanning** (`html5-qrcode`), hybrid text lookup (personal history → built-in staples → Open Food Facts), quick **Time** (`Now / -15m / -30m / -1h`) and **Location / GPS** tagging, collapsible **More details** for retrospective carbs/macros/notes, and a **local-first offline outbox** (idempotent sync + lazy GPS/barcode enrichment when back online).
- **Food & Fueling Analytics Overlays**: Aligns logged food entries onto the **24-hour CGM timeline** (orange dashed carb markers, daily totals, and post-food `+60m` glucose delta), **Multi-Day Living Trends** (`Logged Carbs` KPI and daily breakdown column), and **Activity Analysis** (`Pre` / `During` / `Post` fueling markers, total carbs, and `g/h during` rate on both outdoor distance and indoor time axes). GPS coordinates and `location_label` are stripped from all public share links.
- **Multi-Track Distance Alignment**: Synchronizes Garmin GPS and biometric tracks with CGM and insulin pump data along route distance, while deduplicating recorded FIT walks from intraday step epochs so steps are never double-counted.
- **Generalized Diabetic Regimen & Unit Support**: Supports Closed-Loop Pump, Standard Pump, Multiple Daily Injections (MDI), Non-Insulin / Lifestyle, and Non-Diabetic CGM profiles, with user-selectable **`mmol/L` or `mg/dL`** display units across all charts, metrics, slopes, and clinical threshold settings.
- **Multi-Provider Cloud Sync & CSV Import**:
  - **Direct Cloud Sync**: Automated synchronization with **Garmin Connect**, **Medtronic CareLink Cloud**, and **Dexcom Share** (US and International/OUS regions), supporting a 7-day default lookback or custom date ranges up to 30 days.
  - **Unified CSV Import**: Auto-detects and imports **Medtronic CareLink**, **Dexcom Clarity** (`mmol/L` or `mg/dL`), and **Tandem t:connect** CSV exports.
- **Dynamic Map Visualization**: Interactive Leaflet maps with route polyline color shading based on heart rate zones or glucose levels, complete with hourly progress markers.
- **Pharmacokinetic Active Insulin (IOB)**: Dynamic active bolus decay curve calculation driven by customizable insulin profiles (Fiasp, NovoRapid, Humalog, Apidra, Actrapid, Humulin S, or custom kinetics).
- **Evidence-Based Metabolic & Exertion Analytics**: Time In Range (`%TIR`), Time Below/Above Range (`%TBR`/`%TAR`), glycemic variability (`%CV`), ATTD consensus sustained hypoglycemia episode detection (`≥15 min`), `>15 min` CGM sensor gap detection, HR drift / decoupling analysis, weather strain evaluation, and exercise risk / recovery guidance grounded in peer-reviewed clinical literature.
- **Secure Sharing Links**: Generate revocable public read-only links to share individual walk analyses, single-day 24-hour summaries, or multi-day aggregate reports with healthcare providers or caregivers without exposing private account data.

---

## Screenshots

Walkies separates **Exercise** (workout-focused analytics in emerald) and **Lifestyle** (24-hour & multi-day glycemic correlation in indigo) via a top-level mode switcher, with full **Light** and **Dark** theme support.

### Exercise Mode — Multi-Sport Activity Library

![Walkies multi-sport activity library](img/walks.png)

*Browse outdoor and indoor multi-sport activities (hiking, running, strength/resistance, cycling, and more) with sport and physiological modality filters, cumulative KPIs, slide-over provider sync, and one-click activity import.*

---

### Activity Overview & Interactive HR-Zone Route Map

![Walkies activity analysis overview and map](img/analysis.png)

*Correlates distance, duration, pace, cadence, heart rate, and weather strain with an interactive Leaflet GPS map shaded by personalized `%HRR` effort zones and hourly progress markers.*

---

### Glucose, Basal Delivery, SmartGuard & Active Insulin (IOB)

![Walkies glucose, SmartGuard, and active insulin chart](img/alt_insulin.png)

*Aligns CGM sensor glucose, automated/manual basal deliveries, bolus spikes, pharmacokinetic active insulin decay (driven by your active insulin profile), and SmartGuard predicted-low suspend/resume markers along the session.*

---

### Stress & Aerobic Decoupling

![Walkies stress and aerobic decoupling charts](img/stress.png)

*Compares observed heart rate against expected heart rate heuristics to detect cardiac drift, physiological strain, and multi-session decoupling trends.*

---

### Lifestyle Mode — 24-Hour Daily Timeline (Dark Mode)

![Walkies 24-hour lifestyle daily timeline in dark mode](img/lifestyle_daily.png)

*Combines 15-minute Garmin intraday step/activity epochs with 24-hour CGM traces, meal boluses, pharmacokinetic IOB curves, resting HR, and Time in Range (`%TIR`) KPIs.*

---

### Lifestyle Mode — Multi-Day Living Trends

![Walkies 14-day lifestyle trends dashboard](img/lifestyle_trends.png)

*Tracks rolling 7-, 14-, and 30-day step volume against daily Time in Range (`%TIR`), mean glucose, and active-step glycemic sensitivity.*

---

### Lifestyle Mode — One-Handed Quick Food Log & Barcode Scanner (Dark Mode)

![Walkies one-handed quick food log and barcode scanner in dark mode](img/food_log.png)

*Designed for fast, one-handed logging while walking or running: 1-tap favourite tiles log immediately with an `Undo` toast, a merged input handles both custom entries and hybrid nutrition lookup (prior foods, staples, Open Food Facts), the **Scan** button opens a camera barcode scanner, and GPS/time chips keep entry minimal while carbs, macros, and notes stay tucked under **More details** for retrospective editing.*

---

### Lifestyle Mode — Food & Fueling Markers on the 24-Hour CGM Timeline

![Walkies 24-hour CGM timeline with food and fueling markers](img/lifestyle_daily_food.png)

*Correlates logged meals and exercise fueling (`45g`, `27g`, `48g` orange dashed markers) directly against 15-minute activity epochs, continuous glucose, and active insulin decay — with daily totals, meal context, and location right below.*

---

## Clinical Profiles, Insulin Kinetics & Modular Integrations

Walkies includes a configurable clinical and physiological profile system (ACSM Karvonen `%HRR` zones + weight-based recovery targets) alongside pharmacokinetic insulin templates to model active insulin on board (IOB) accurately.

### Rapid-Acting Insulin Kinetics & `%HRR` Physiology Setup

![Walkies clinical and insulin profile setup](img/insulin_prof.png)

Predefined clinical kinetic templates are included for common insulin analogs:
- **Fiasp** (Ultra-Rapid)
- **NovoRapid** (Rapid)
- **Humalog** (Rapid)
- **Apidra** (Rapid)
- **Actrapid** (Short-Acting / Regular)
- **Humulin S** (Short-Acting / Regular)
- **Custom Kinetics** (User-defined onset, peak window, and total DIA)

### Unified Provider Integrations (Dark Mode)

![Walkies modular provider integrations in dark mode](img/integrations.png)

*Manifest-driven Integrations tab supporting Garmin Connect (with configurable auto-fetch lookback), Medtronic CareLink, and Dexcom Share/Clarity with uniform session-expiry detection and one-click reconnection.*

---

## Supported Data Inputs

| Source | Ingestion Mode | Data Extracted |
|---|---|---|
| **Garmin Connect / Watches** | Cloud Sync & `.fit` upload | Recorded walk GPS/elevation/HR tracks, 15-minute intraday step & activity epochs, daily wellness summaries |
| **Medtronic CareLink** | Cloud Sync & `.csv` upload | 24-hour CGM sensor glucose (`SG`), basal rates, bolus volumes, carb entries, SmartGuard states |
| **Dexcom Share & Clarity** | Cloud Sync (US/OUS) & `.csv` upload | 5-minute CGM readings (`EGV` in `mmol/L` or `mg/dL`), fast/long-acting insulin logs, carb entries |
| **Tandem t:connect** | `.csv` upload | CGM readings (`EGV`), basal rate changes, boluses, carb entries, Control-IQ exercise/suspend events |
| **GPS / Mapping Tools** | `.gpx` upload | Route tracks and waypoints (optional fallback) |

---

## Clinical Parameters

- **Glucose Display Units**: Configurable per user (`mmol/L` default or `mg/dL`, `1 mmol/L = 18.0182 mg/dL`); canonical backend storage uses `mmol/L`
- **Target Glucose Range (default)**: 4.0 – 8.0 mmol/L (72 – 144 mg/dL), customizable per user
- **Hypoglycemia Threshold (default)**: ≤ 3.9 mmol/L (70 mg/dL), customizable per user (ATTD consensus: ≥15 consecutive minutes for sustained episode counting)
- **Hyperglycemia Threshold (default)**: ≥ 12.9 mmol/L (232 mg/dL), customizable per user
- **Default Carb Ratio (ICR)**: 5 g/U
- **Default Insulin Sensitivity (ISF)**: 2.0 mmol/L per U (36 mg/dL per U)
- **Standard Duration of Insulin Action (DIA)**: ~4 hours (peak action ~75 min for rapid-acting analogs)

---

## Documentation

- **[Contributing Guide](CONTRIBUTING.md)**: Branching strategy, Spec Kit / literature-first workflow, testing requirements, and pull request guidelines.
- **[Developer Guide](DEVELOPMENT.md)**: Local development setup, environment configuration, database migrations, Docker Compose, testing, and API reference.
- **[Deployment Guide](DEPLOYMENT.md)**: Production deployment on Google Cloud Platform (Cloud Run, Firebase Hosting, Neon PostgreSQL), self-hosting on VPS, and health data governance (UK GDPR / HIPAA).
- **[Analysis Catalogue](Analysis.md)**: Detailed breakdown of implemented and planned physiological, glycemic, and environmental metrics.

---

## License

This project is licensed under the MIT License. See the [LICENSE](LICENSE) file for details.