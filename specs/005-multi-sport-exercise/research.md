# Phase 0 Research: Multi-Sport Exercise Telemetry, Indoor Workouts & Personalized Intensity Zones

**Feature**: `005-multi-sport-exercise`  
**Date**: 2026-11-29  
**Spec**: [spec.md](./spec.md)

This document resolves all architectural, telemetry-parsing, and evidence-based physiological design decisions required to generalize Walkies from outdoor walking/hiking to a first-class multi-sport **Activity** platform while preserving 100% backward compatibility with existing walk records, analytics, and public share links.

---

## 1. Canonical Domain Model (`Activity`) & Backward Compatibility

### Decision
Adopt **Activity** as the canonical, generic domain concept across the UI, analytics semantics, sync flows, and new API endpoints (`/api/activities/...`), treating walking (`sport_type = "walking"`) as one sport type among many. Preserve 100% backward compatibility with existing on-disk directories (`{DATA_DIR}/{user_sub}/{YYYY-MM-DD}/{id}/`), existing SQLite/PostgreSQL table names (`walk_analytics`, `walk_sources`, `share_links`, `activity_epochs.linked_walk_id`), existing public share tokens (`share_type='walk'`), and all `/api/walks/...` HTTP routes (retained as FastAPI aliases to the same handlers, mirroring the existing `/api/user/settings` + `/api/settings` pattern). Legacy `meta.json` files lacking `sport_type` default transparently at read time to `sport_type = "walking"`, `modality = "aerobic"`, `is_indoor = False`.

### Rationale
- Directly satisfies the user clarification (*"Lets make the activity generic; walks are an example"*) and `FR-002`, `FR-010`, `FR-013`, `SC-004`.
- Avoiding destructive table renames or directory moves eliminates migration risk for both SQLite and PostgreSQL deployments and ensures zero downtime or broken share links.
- FastAPI supports stacking multiple route decorators (`@app.get("/api/activities")` + `@app.get("/api/walks")`) with zero handler duplication.

### Alternatives Considered
- **Rename DB tables (`walk_analytics` → `activity_analytics`) and drop `/api/walks` routes**: Rejected due to high migration complexity across SQLite/PostgreSQL adapters, breaking existing API clients/tests, and violating strict scope boundaries (Constitution Principle V).
- **Keep "Walk" as primary UI terminology and bolt on a secondary "Workout" tab**: Rejected because it contradicts the explicit user clarification and fragments single-user exercise history.

---

## 2. Binary Garmin FIT Parsing & Multi-Provider Sport Normalization

### Decision
1. Extend the zero-dependency binary FIT parser (`backend/telemetry/walk_parsers.py`) to extract:
   - **Record messages (`global_msg_num == 20`)**: existing fields `253` (`timestamp` + 5-bit compressed timestamp rollover), `0`/`1` (`lat`/`lon` sint32 semicircles), `2`/`78` (`altitude`/`enhanced_altitude`), `3` (`heart_rate` uint8), `5` (`distance` uint32 cm → m); **plus** `4` (`cadence` uint8 rpm/spm, invalid `0xFF`), `6` (`speed` uint16 m/s × 1000, invalid `0xFFFF`), `73` (`enhanced_speed` uint32 m/s × 1000, invalid `0xFFFFFFFF`), `7` (`power` uint16 W, invalid `0xFFFF`), and `13` (`temperature` sint8 °C, invalid `0x7F`).
   - **Session messages (`global_msg_num == 18`)**: `5` (`sport` enum uint8), `6` (`sub_sport` enum uint8), `7` (`total_elapsed_time` uint32 `/1000`), `9` (`total_distance` uint32 `/100`), `11` (`total_calories` uint16), `16` (`avg_heart_rate` uint8), `17` (`max_heart_rate` uint8), `18` (`avg_cadence` uint8), `19` (`max_cadence` uint8), `20` (`avg_power` uint16), `21` (`max_power` uint16).
   - **Sport messages (`global_msg_num == 12`)**: fallback `0` (`sport` enum uint8) and `1` (`sub_sport` enum uint8) when `session` is absent.
   - **Lap messages (`global_msg_num == 19`)**: lap `start_time` (field `2`), `total_elapsed_time` (field `7`), `total_distance` (field `9`), `avg_heart_rate` (field `15`), `max_heart_rate` (field `16`), `avg_power` (field `19`), and `intensity` (field `23`: `0=active`, `1=rest`, `2=warmup`, `3=cooldown`, `5=interval`) to support interval detection and lap summaries.
2. Centralize sport/sub-sport enum tables, Garmin Connect `activityType.typeKey` normalization, indoor detection, and physiological modality classification in a new pure-Python module `backend/telemetry/activity_types.py`.
3. Remove the `act_type not in ("walking", "hiking")` filter in both `backend/telemetry/sync_service.py` (`auto_import_garmin_workouts_for_dates`) and `backend/main.py` (`POST /api/garmin/sync`), importing all recorded Garmin exercise activities while preserving `garmin_activity_id` + `start_time` deduplication.

### Rationale
- Matches Garmin's official FIT SDK Profile message/field definitions while preserving Walkies' lightweight, pure-Python parser (no heavy C-extension dependencies required, fast deterministic execution, preserves existing compressed-timestamp rollover logic mandated by Constitution Constraints).
- Unrecognized FIT sport IDs or Garmin `typeKey` strings fall back safely to `sport_type = "other"`, `modality = "mixed"` without aborting ingestion (`FR-001`, `FR-002`, Edge Case: Sport Name Variants).

### Alternatives Considered
- **Add `fitparse` or `garmin-fit-sdk` third-party dependency**: Rejected to avoid adding a large binary/profile dependency and breaking existing test fixtures that construct compact synthetic FIT binary buffers directly against `walk_parsers.py`.

---

## 3. Canonical Physiological Modality Classification (`aerobic`, `interval`, `resistance`, `mixed`)

### Decision
Classify every activity deterministically into one of four canonical physiological modalities grounded in the T1DEXI cohort taxonomy (Riddell et al., 2023):

| Canonical Modality | Primary Sport / Sub-Sport Mappings | Telemetry Refinement Rule |
| :--- | :--- | :--- |
| **`aerobic`** | `walking`, `hiking`, `running` (street/trail/treadmill), `cycling` (road/gravel/mountain/indoor/virtual), `swimming` (lap/open water), `rowing`, `elliptical`, `stair_climbing`, `cross_country_skiing`, `cardio` | Default for continuous endurance sports; **promoted to `interval`** if HR/lap telemetry exhibits `>= 3` distinct intermittent high-intensity bursts (`>= 85% HRmax` lasting `>= 10 s` separated by recovery drops) OR `>= 3` FIT laps flagged as `interval`/`active`+`rest` alternation with high HR variability (`CV >= 12%`) (Parent et al., 2024). |
| **`interval`** | `hiit`, `interval_training`, `crossfit`, `tabata`, `track_running` (with intervals), `squash`, `tennis`, `football`/`soccer`, `basketball` | High-intensity intermittent/anaerobic-aerobic mix. |
| **`resistance`** | `strength_training`, `weight_training`, `calisthenics`, `bouldering`, `rock_climbing`, `functional_strength` | Resistance/anaerobic load; smaller acute drop or transient catecholamine rise. |
| **`mixed`** | `yoga`, `pilates`, `multisport`, `alpine_skiing`, `other`, unrecognized watch types | Fallback/blended category; always user-overridable in <= 2 clicks (`FR-003`, `US5`). |

User overrides persist `modality_override` in `meta.json` (and `modality_source = "override"`), taking strict precedence over auto-classification and immediately invalidating cached analytics.

### Clinical Literature Basis
- **Riddell MC et al. (T1DEXI Study Group)**, *Diabetes Care* 2023;46(4):704–713 (`doi:10.2337/dc22-1721`, PMID `36795053`, ref #23): Largest real-world CGM + exercise study (`N = 497` adults with T1D) comparing structured aerobic, interval (HIIT), and resistance sessions. Demonstrated a robust acute drop gradient: **aerobic** (`-1.0` to `-1.2 mmol/L` over 30 min) > **interval** (`-0.8 mmol/L`) > **resistance** (`-0.5 mmol/L`), establishing the 3 core physiological modalities plus a fallback `mixed` class.
- **Parent C et al.**, *Diabetes Res Clin Pract* 2024;210:111631 (`doi:10.1016/j.diabres.2024.111631`, PMID `38513989`, ref #19): Demonstrated that intermittent high-intensity bursts (`>= 85% HRmax`) within aerobic work attenuate glucose drop by `~1.47 mmol/L` vs continuous moderate exercise, justifying HR-burst promotion from `aerobic` to `interval` / IHE context.
- **Tonoli C et al.**, *Sports Med* 2012;42(12):1059–1080 (`doi:10.1007/BF03262312`, PMID `23134339`, ref #5): Meta-analysis confirming distinct acute glycemic effect sizes across continuous aerobic, high-intensity intermittent, and resistance modalities.

### Alternatives Considered
- **Modality-only derived from sport name (ignoring HR bursts/laps)**: Rejected because watches often record track intervals or Peloton HIIT rides under generic `running` or `indoor_cycling`.
- **More granular 8+ clinical sub-modalities**: Rejected to keep UI filter chips, clinical rules, and T1DEXI evidence mapping clear and uncluttered.

---

## 4. Indoor & Non-GPS Workout Analytics (Time-Indexed Fallback)

### Decision
1. Detect indoor/non-GPS status via `is_indoor = (sub_sport in INDOOR_SUB_SPORTS) or (len(gps_track) == 0)`.
2. Attach `elapsed_min` (float minutes relative to activity start; negative during the `-30 min` pre-activity buffer, `0..duration_min` during the workout, positive during the `+30 min` post-activity buffer) to **every** timeline series point (`activity`, `bg`, `basal`, `bolus`, `smartguard`, `stressAnalytics.series`, `insulinStressEffect.series`).
3. Set `xAxisMode = "distance"` when positive distance progression exists (`walk_distance_end is not None and walk_distance_end > 0.05` km); otherwise `xAxisMode = "time"`. Frontend charts bind `<XAxis>` to `distance_km` (`km`) or `elapsed_min` (`min`) dynamically and omit the Leaflet GPS map & Open-Meteo weather panel cleanly when `mapTrack` is empty (`is_indoor`).
4. Update `_stress_decoupling_analytics` to support three effort modes:
   - `mode = "distance"` (existing outdoor speed + uphill grade + heat regression when `dist_m > 0`).
   - `mode = "power"` (indoor cycling/rowing when `power_w > 0` on `>= 8` points: regress HR against Watts to detect cardiac drift / decoupling without GPS!).
   - `mode = "hr_drift"` (indoor strength/HIIT/cardio lacking both distance and power: compute cardiac strain & drift relative to session baseline HR / `%HRR` over elapsed time so indoor sessions never return empty metrics).
5. Update `_insulin_stress_effect_analytics` to stop discarding segments when `dist_m is None or dist_m <= 0`, computing time-indexed `hr_load` from personalized `%HRR` (with `uphill_load = 0` and `heat_load = 0` when indoor), weighted by a modality potentiation factor (`aerobic: 1.0`, `interval: 0.85`, `resistance: 0.70`, `mixed: 0.85` aligned with T1DEXI acute glycemic drop ratios), and keeping all series rows regardless of `distance_km`.

### Rationale
- Directly fixes the two existing indoor failure modes uncovered in code audit (`walk_exercise.py:298`, `walk_exercise.py:515`, and `WalkAnalysisView.jsx:610-654` distance-keyed `Map` collapse).
- Preserves identical output semantics for outdoor GPS walks/runs/rides while giving indoor workouts full parity (`FR-004`, `FR-011`, `SC-002`).

### Alternatives Considered
- **Synthesize fake distance from duration × assumed speed for indoor workouts**: Rejected because fabricated distance violates clinical/telemetry accuracy (Constitution Principle I) and misleads users viewing strength or stationary workouts.

---

## 5. Personalized Heart Rate Reserve (`%HRR`) Intensity Zones & `weight_kg`

### Decision
1. Store four optional physiological profile fields in `user_settings`: `age` (`5–110`), `max_hr` (`100–230` bpm), `resting_hr` (`30–120` bpm), and `weight_kg` (`15.0–300.0` kg), enforcing `resolved_max_hr - resolved_resting_hr >= 20` bpm on save.
2. Resolve `(hr_max, hr_rest)` deterministically with transparent provenance (`hrBasis`):
   - **`hr_max`**: `user_settings.max_hr` (`"user_max_hr"`) → else **Tanaka formula** `round(208 - 0.7 * age)` (`"age_tanaka"`) → else conservative fallback `175` bpm (`"default_fallback"`).
   - **`hr_rest`**: `user_settings.resting_hr` (`"user_resting_hr"`) → else most recent non-null `daily_wellness_summaries.resting_hr` on or before the activity date within a 30-day lookback (`"wellness_sync"`) → else conservative fallback `60` bpm (`"default_fallback"`).
   - Safety guard: if a synced wellness `resting_hr` violates `hr_max - hr_rest < 20`, fall back to `min(60, hr_max - 40)` and record `hr_rest_source = "default_fallback"`.
3. Compute **ACSM Karvonen `%HRR`** zones:
   $$\text{\%HRR} = \frac{\text{HR} - \text{HR}_{\text{rest}}}{\text{HR}_{\text{max}} - \text{HR}_{\text{rest}}} \times 100$$
   - **Light**: `< 40% HRR`
   - **Moderate**: `40–59% HRR`
   - **Vigorous**: `>= 60% HRR`
   - Use personalized `hr_max` for `_detect_ihe_bursts` (`>= 85% HRmax`) and personalized `(hr_max, hr_rest)` for `_insulin_stress_effect_analytics` (`hr_load = clamp(%HRR / 100, 0.0, 1.4)`), replacing all hardcoded `175` bpm / `<110, 110–129, 130–149, 150+` constants.
4. When `weight_kg` is provided, compute concrete gram estimates for Scott et al. (2021) recovery carbohydrate guidance:
   - Bedtime / evening recovery snack (`0.4 g/kg`): `round(0.4 * weight_kg)` g (alongside the consensus formula `"0.4 g/kg (Scott et al. 2021)"`).
   - Post-endurance rapid refuelling range (`1.0–1.2 g/kg/h` when duration `>= 1.5 h` and aerobic/interval): `round(1.0 * weight_kg)`–`round(1.2 * weight_kg)` g/h.

### Clinical Literature Basis
- **Tanaka H, Monahan KD, Seals DR**, *J Am Coll Cardiol* 2001;37(1):153–156 (`doi:10.1016/S0735-1097(00)01054-8`, PMID `11153730`): Meta-analysis (`351` studies, `18,712` subjects) proving `208 - 0.7 × age` is substantially more accurate than `220 - age` across adult ages and independent of sex or habitual physical activity.
- **ACSM Guidelines / Kanaley JA et al.**, *Med Sci Sports Exerc* 2022;54(2):353–368 (`doi:10.1249/MSS.0000000000002800`, PMID `35029593`, ref #32): Standardizes `%HRR` (Karvonen) intensity bands (`Light <40%`, `Moderate 40–59%`, `Vigorous >=60%`) for exercise prescription in diabetes.
- **Scott SN et al.**, *Lancet Diabetes Endocrinol* 2021;9(5):304–317 (`doi:10.1016/S2213-8587(21)00054-1`, PMID `33864810`, ref #20): Establishes the `0.4 g/kg` bedtime carbohydrate snack without bolus to prevent delayed nocturnal hypoglycemia after prolonged/intense exercise and `1.0–1.2 g/kg/h` post-endurance glycogen replenishment.

### Alternatives Considered
- **Classic `220 - age` formula**: Rejected because it systematically underestimates `HRmax` in adults aged `> 40` and overestimates in younger adults compared with Tanaka (2001).
- **Absolute `%HRmax` zones without `HRrest`**: Rejected because `%HRR` accounts for individual resting bradycardia/fitness and aligns directly with ACSM clinical standards (`FR-006`) while leveraging `daily_wellness_summaries.resting_hr` already synced from Garmin.

---

## 6. Modality-Aware Glycemic Context & Paired Back-to-Back Session Detection

### Decision
1. **Modality-Aware Risk & Preparation (`_exercise_risk_profile`)**:
   - Stratify pre-activity target range, expected acute glucose trajectory note, bolus/basal adjustment guidance, carbohydrate rate, and delayed recovery monitoring by `(modality, intensity, user_type)`:
     - **`aerobic`** (Riddell 2017, ref #1; Riddell 2023, ref #23; Zaharieva 2020, ref #6): Highest acute drop risk; insulin-user pre-exercise target `7.0–10.0 mmol/L` (AID temp target `8.3 mmol/L` / `150 mg/dL` started `90 min` prior); full intensity-stratified bolus (`25/50/75%`) & basal (`50/65/80%`) reduction ranges and `15–30 g/h` carbs.
     - **`interval`** (Riddell 2023, ref #23; Parent 2024, ref #19): Intermediate acute drop with potential brief catecholamine spike during vigorous bursts; pre-exercise target `7.0–10.0 mmol/L`; moderated bolus (`25/25/50%`) & basal (`25/50/60%`) reductions and `10–20 g/h` carbs if `> 45 min`; highlight IHE burst count & delayed post-exercise monitoring.
     - **`resistance`** (Riddell 2023, ref #23; Yardley 2012, ref #26): Smallest acute drop or flat/mildly rising trajectory during session due to counter-regulatory hormones; pre-exercise target `5.0–10.0 mmol/L`; smaller/no pre-exercise bolus reduction (`0/0/25%`, basal `0/20/30%`, `0–15 g/h` carbs unless starting BG `< 5.5 mmol/L` or high IOB); explicitly highlight delayed `6–12 h` insulin sensitivity window.
     - **`mixed`** (Colberg 2016, ref #2): Intermediate blended guidance (`6.5–10.0 mmol/L`, bolus `25/35/50%`, basal `30/50/60%`, `10–20 g/h`).
     - **Regimen Adaptation**: For `diabetic_lifestyle` (non-insulin T2D, Kanaley 2022 ref #32; Engeroff 2023 ref #33) and `non_diabetic_cgm` / `non_diabetic` (Bowler 2023 ref #37), suppress insulin bolus/basal adjustment prescriptions and surface regimen-appropriate context (postprandial attenuation & 48–72 h insulin sensitivity cadence for lifestyle/T2D; carbohydrate fueling availability for non-diabetic CGM users).
     - **Non-Diagnostic Disclaimer**: Every `riskProfile` payload includes an explicit `disclaimer` field noting retrospective, informational decision-support only.
2. **Paired Back-to-Back Session Order Detection (`<= 60 min`)**:
   - Implement `detect_paired_sessions(day_activities: list[dict], max_gap_minutes: int = 60)` scanning all same-day activities for a user ordered by `start_time`.
   - Link any adjacent pair `(first, second)` where `-5 <= gap_minutes <= 60` (allowing minor watch stop/start timestamp jitter up to 5 min overlap).
   - Classify `order_pattern`:
     - `resistance_before_aerobic`: Explicitly note Yardley et al. (2012) finding that resistance before aerobic exercise attenuates acute glycemic drop and stabilizes post-exercise glucose compared with aerobic-first ordering.
     - `aerobic_before_resistance`: Note greater acute drop exposure during the initial aerobic phase and sustained delayed hypoglycemia vigilance.
     - `resistance_before_interval`, `interval_before_aerobic`, `same_modality`, `other_sequence`: Provide neutral sequence context and combined window BG delta (`combined_bg_delta_mmol`) when CGM data covers both sessions.
   - Expose paired sessions in both single-activity analysis (`payload["pairedSessions"]`) and daily correlation analysis (`daily_payload["paired_sessions"]`).

### Clinical Literature Basis
- **Yardley JE et al.**, *Diabetes Care* 2012;35(4):669–675 (`doi:10.2337/dc11-1844`, PMID `22374639`, ref #26): Randomized crossover trial demonstrating that performing resistance exercise before aerobic exercise causes less acute decline in blood glucose and fewer hypoglycemic events than aerobic before resistance.
- **Bergford S et al. (T1DEXI)**, *Diabetes Technol Ther* 2023;25(9):602–611 (`doi:10.1089/dia.2023.0140`, PMID `37294539`, ref #24) & **Bisno DI et al. (T1DEXI)**, *Diabetes Care* 2026 (`doi:10.2337/dc26-0381`, ref #25): Reinforce starting BG, pre-exercise RoC, IOB, time-of-day, and prior-24h TBR as key risk modifiers.
- **Kanaley JA et al.**, *Med Sci Sports Exerc* 2022 (`doi:10.1249/MSS.0000000000002800`, ref #32) & **Bowler AM et al.**, *Int J Sport Nutr Exerc Metab* 2023 (`doi:10.1123/ijsnem.2022-0139`, ref #37): Ground non-insulin T2D and non-diabetic athlete CGM interpretations.

---

## 7. Deterministic Cache Invalidation & `ANALYTICS_VERSION`

### Decision
1. Increment `ANALYTICS_VERSION` in `backend/analytics/db.py` from `"2026-10-22-v3"` to `"2026-11-29-v4"`.
2. Extend `walk_source_hash` (with an optional `context_fingerprint: dict | None = None` parameter so existing unit tests calling `walk_source_hash(source_rows)` remain compatible) to incorporate:
   - User physiological & clinical settings (`age`, `max_hr`, `resting_hr`, `weight_kg`, `user_type`, `target_low_mmol`, `target_high_mmol`, `hypo_threshold_mmol`, `hyper_threshold_mmol`) and resolved `wellness_resting_hr`.
   - Same-day sibling activity signatures `(id, start_time, end_time, modality)` so paired-session annotations invalidate automatically whenever a second workout is uploaded/synced or its modality is overridden on the same day.
   - Because `meta.json` resides inside the activity directory, modifying `modality_override` already changes `walk_source_rows` content hash immediately.
3. Extend `daily_source_hash` in `backend/analytics/service.py` to include each linked activity's `(sport_type, modality, is_indoor, end_time)` and physiological settings (`age`, `max_hr`, `resting_hr`, `weight_kg`).

### Rationale
- Guarantees Constitution Principle III (Deterministic & Versioned Analytics), `FR-007`, and `SC-003`: changing `max_hr`, `resting_hr`, `age`, `weight_kg`, or a modality override invalidates cached analytics deterministically on the very next read without manual cache clearing.

---

## 8. Heuristic Approximations & Non-Diagnostic Caveats

All new and updated models carry explicit caveats documented here and surfaced in the UI:
1. **Tanaka `208 - 0.7 × age`** has a standard error of `~10 bpm` across individuals; observed `max_hr` is preferred when known, and `hrBasis` clearly labels the source (`user_max_hr` vs `age_tanaka` vs `default_fallback`).
2. **Modality potentiation weights** in `_insulin_stress_effect_analytics` (`aerobic=1.0`, `interval=0.85`, `resistance=0.70`, `mixed=0.85`) are directional heuristic proxies scaled from T1DEXI mean acute drop ratios, not pharmacokinetic dose calculators.
3. **Indoor HR-drift strain score** (when neither GPS distance nor power is available) is an empirical cardiovascular-drift trend indicator rather than an absolute metabolic load score.
4. **All glycemic risk profiles, preparation ranges, and weight-based carbohydrate estimates** are retrospective, informational decision-support summaries grounded in published clinical consensus (references #1, #6, #19, #20, #23–#26, #32, #37) and MUST NOT be used as automated dosing instructions without clinical review.
