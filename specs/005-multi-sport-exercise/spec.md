# Feature Specification: Multi-Sport Exercise Telemetry, Indoor Workouts & Personalized Intensity Zones

**Feature Branch**: `005-multi-sport-exercise`

**Created**: 2026-11-29

**Status**: Draft

**Input**: User description: "Broaden the exercise, and update the references" + "Lets make the activity generic; walks are an example"

## Clarifications

### Session 2026-11-29

- Q: Should "walks" remain the primary domain concept with other sports bolted on, or should activities be generalized? → A: Make **Activity** the canonical, generic first-class domain concept across the application (UI labels, analytics, sync, and storage semantics); walking is simply one example sport type among many, while keeping existing walk records and share links backward-compatible.

## User Scenarios & Testing *(mandatory)*

### User Story 1 - Multi-Sport Activity Import & Modality Classification (Priority: P1)

As an active user who performs varied workouts (walking, hiking, running, cycling, strength/resistance training, high-intensity interval training, swimming, or mixed sports), I want the application to import and analyze all of my recorded workout activities rather than filtering only for walks and hikes, and automatically classify each session by sport and physiological modality, so that I can evaluate how different types of exercise affect my blood glucose in one unified workspace.

**Why this priority**: Broadening ingestion and classification beyond walking/hiking is the core foundation required for Walkies to function as a generalized exercise and glycemic management platform.

**Independent Test**: Import recorded workout files or sync activities covering multiple sports (e.g., an outdoor run, a cycling ride, and a strength session) alongside overlapping continuous glucose data; verify each session appears in the activity library with its detected sport label, physiological modality classification, and sport-relevant telemetry metrics (such as pace, cadence, or power when present) aligned to blood glucose.

**Acceptance Scenarios**:

1. **Given** an authenticated user uploads or syncs a recorded running, cycling, swimming, HIIT, or strength workout alongside overlapping glucose records, **When** the workout is ingested and analyzed, **Then** the system detects the recorded sport type, assigns a physiological modality category (Aerobic Continuous, Interval/HIIT, Resistance/Strength, or Mixed/Other), and renders the activity-glucose analysis view with sport-appropriate summary metrics.
2. **Given** a user syncs activities from their connected wearable provider over a date window containing both walking and non-walking workouts, **When** manual or automatic activity sync runs, **Then** all supported exercise types are eligible for import (not restricted exclusively to walking and hiking) and are deduplicated against previously imported sessions.
3. **Given** previously imported walking and hiking records and existing public share links already exist in the user's account, **When** the multi-sport upgrade is deployed, **Then** 100% of legacy walks and share links remain accessible, accurately labeled as walking/hiking, and seamlessly rendered without breaking changes.

---

### User Story 2 - Indoor & Non-GPS Workout Analysis (Priority: P1)

As a user who exercises indoors (such as treadmill running, stationary cycling, gym resistance training, rowing, or studio classes), I want workouts that have no outdoor GPS track or zero GPS distance to still import cleanly and produce full time-aligned glycemic, heart-rate intensity, and insulin-potentiation analytics, so that indoor training sessions receive the same metabolic insights as outdoor routes.

**Why this priority**: A large share of real-world strength, HIIT, and winter/everyday training occurs indoors without GPS; currently indoor workouts cannot compute effort or stress-insulin analytics when GPS distance is absent.

**Independent Test**: Import an indoor resistance or stationary cycling workout containing heart-rate (and optionally cadence or power) time series with zero GPS coordinates and zero GPS distance; verify the analysis view loads cleanly without map errors, computes duration, intensity zone distribution, glycemic response, and time-indexed effort/insulin-potentiation metrics.

**Acceptance Scenarios**:

1. **Given** an uploaded or synced indoor workout contains heart-rate timestamps but no GPS coordinates or positive distance, **When** the user views the workout analysis, **Then** the system computes full time-indexed glucose phases, heart-rate intensity zones, and insulin-exertion overlap analytics without failing or silently returning empty effort metrics.
2. **Given** a workout lacks GPS coordinates, **When** the analysis interface renders, **Then** the GPS map section gracefully omits the route map (or shows a clear indoor-session indicator) and presents time-axis charts instead of empty distance-axis plots.
3. **Given** an indoor cycling or rowing session includes power output or cadence measurements alongside heart rate, **When** the analysis computes summary metrics, **Then** average/peak power and cadence are surfaced as workout summary indicators.

---

### User Story 3 - Personalized Heart Rate Reserve (`%HRR`) Intensity Zones (Priority: P2)

As a user whose age, fitness level, and resting heart rate differ from generic defaults, I want the application to calculate my exercise intensity zones and high-intensity burst thresholds using my personal resting heart rate and maximum heart rate (Heart Rate Reserve), so that Light, Moderate, and Vigorous intensity labels accurately reflect my true physiological effort.

**Why this priority**: Hardcoding a single maximum heart rate misclassifies exertion across ages and fitness levels, which directly skews intensity-based glycemic risk and preparation guidance.

**Independent Test**: Configure custom maximum heart rate (or age) and resting heart rate in User Settings (or allow resting heart rate to draw from daily wearable wellness records), analyze a workout, and verify that Light (`<40% HRR`), Moderate (`40–59% HRR`), and Vigorous (`>=60% HRR`) time distributions and intensity classifications recalculate deterministically and invalidate stale cached analytics.

**Acceptance Scenarios**:

1. **Given** a user configures their maximum heart rate (or date of birth / age) and optional body weight in User Settings, **When** they save settings and open any workout analysis, **Then** cached workout analytics recompute using personalized Heart Rate Reserve zones (`%HRR`) combining the user's max HR and resting HR.
2. **Given** a user has not entered a custom resting heart rate but has synced daily wearable wellness summaries containing resting heart rate, **When** workout analytics are computed, **Then** the system uses the user's recent recorded resting heart rate (falling back to a documented conservative default when unavailable) and clearly displays the HR basis used.
3. **Given** a user specifies their body weight in User Settings, **When** post-exercise recovery guidance includes weight-based carbohydrate suggestions (such as evening recovery refuelling), **Then** the system displays both the personalized gram estimate and the underlying consensus formula.

---

### User Story 4 - Modality-Aware Glycemic Context & Paired Session Order Detection (Priority: P2)

As a person managing blood glucose around diverse workouts, I want the system to tailor retrospective glycemic context and preparation notes to each workout's physiological modality (aerobic continuous vs. interval/HIIT vs. resistance/strength) and detect back-to-back mixed sessions (such as strength training immediately before an aerobic session), so that the insights reflect clinical evidence on how each exercise type behaves differently.

**Why this priority**: Real-world clinical evidence (T1DEXI; Yardley et al.) shows aerobic workouts produce substantially larger acute glucose drops than interval or resistance workouts, and performing resistance before aerobic exercise blunts subsequent drops.

**Independent Test**: Analyze a resistance workout, an interval workout, and an aerobic workout with comparable durations and starting glucose; verify each surfaces modality-specific expected glycemic behavior and preparation notes, and verify that two consecutive workouts within 60 minutes (resistance followed by aerobic) are flagged as a paired sequence with order context.

**Acceptance Scenarios**:

1. **Given** a completed resistance/strength session with flat or mildly rising glucose, **When** the user inspects the glycemic risk and recovery panel, **Then** the interpretation notes that resistance training typically causes smaller acute drops (or transient catecholamine-mediated rises) than steady aerobic exercise while still warranting monitoring for delayed post-exercise sensitivity.
2. **Given** a completed aerobic continuous workout versus an interval/HIIT workout, **When** the user reviews next-session preparation notes, **Then** modality-appropriate glucose drop expectations and fueling/insulin adjustment ranges are presented with clear non-diagnostic disclaimers.
3. **Given** a user completes a resistance workout followed within 60 minutes by an aerobic workout on the same day, **When** the workouts or daily timeline are analyzed, **Then** the system identifies the paired session sequence and notes the observed resistance-before-aerobic ordering alongside the resulting glycemic trajectory.

---

### User Story 5 - Multi-Sport Activity Library Filtering & Modality Override (Priority: P3)

As a user with a growing library of different workouts, I want to filter my activity list by sport type or physiological modality and manually correct a workout's modality tag if my watch recorded a generic activity type (such as "Other" or "Cardio"), so that my workout history stays organized and modality-specific analytics stay accurate.

**Why this priority**: Wearables frequently label gym circuits, Peloton classes, or mixed sports generically; allowing filtering and lightweight user overrides keeps historical classification accurate without extra friction.

**Independent Test**: Filter the activity library by sport (e.g., Running, Cycling, Strength) and verify only matching sessions are shown; edit a workout labeled "Other" to "Resistance/Strength" and verify cached analytics and modality-specific context update immediately.

**Acceptance Scenarios**:

1. **Given** a user's activity library contains walks, runs, rides, and strength sessions, **When** they select a sport or modality filter chip, **Then** the activity list narrows immediately to matching sessions with clear sport badges and summary metrics.
2. **Given** a workout was imported with a generic watch sport category (e.g., "Other" or "Fitness Equipment"), **When** the user updates the activity's modality classification, **Then** the override is persisted, analytics recompute deterministically, and the updated badge appears across both the activity list and daily timeline.

---

### Edge Cases

- **Missing Heart Rate Telemetry**: For workouts recorded without heart-rate data (e.g., phone-only GPS walk/run or basic stopwatch session), the system still computes duration, distance/pace (if GPS present), glycemic phases, and modality tagging without crashing, clearly noting that HR-based intensity zones are unavailable.
- **Zero-Distance Indoor Sessions**: Workouts with `0 km` distance MUST fall back to time-axis charts (`minutes from start`) and time-indexed effort models rather than dividing by zero or hiding charts.
- **Invalid or Extreme Physiological Settings**: User-supplied `max_hr`, `resting_hr`, `age`, or `weight_kg` values MUST be validated within safe physiological bounds (e.g., `resting_hr < max_hr`, reasonable adult/youth ranges) to prevent division-by-zero or nonsensical `%HRR` percentages.
- **Sport Name Variants Across Devices**: Different wearable models emit varied sport/sub-sport identifiers (e.g., `trail_running`, `indoor_cycling`, `strength_training`, `lap_swimming`, `hiit`, `elliptical`); unrecognized variants MUST map gracefully to a valid fallback (`mixed` / `other`) without failing ingestion.
- **Multi-Workout Days & Daily Epoch Deduplication**: When a user logs two or more workouts of different sports on the same calendar day (e.g., morning strength + afternoon run), all workouts link cleanly to the daily timeline without double-counting ambient daily steps.
- **Backward Compatibility & Cache Invalidation**: Existing walks lacking explicit `sport_type` metadata default seamlessly to `walking` (`aerobic`) and recompute deterministically when analytics versioning increments.

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001**: The system MUST extract recorded sport type, sub-sport, cadence, power output, speed, and lap metadata (when present) during workout ingestion rather than discarding non-walking fields.
- **FR-002**: The system MUST treat **Activity** as the generic, first-class workout concept across manual uploads and wearable provider syncs (both manual and automatic historical fetches), importing all recorded exercise activity types (such as walking, hiking, running, cycling, strength/resistance training, HIIT/intervals, swimming, rowing, yoga, and general fitness) rather than restricting imports to walking and hiking.
- **FR-003**: The system MUST automatically classify every imported workout into a canonical physiological modality (`aerobic`, `interval`, `resistance`, or `mixed`) derived from its sport metadata and heart-rate/intensity pattern, while allowing users to override the modality classification for any workout.
- **FR-004**: The system MUST support full glycemic, heart-rate intensity, and insulin-exertion analytics for indoor and non-GPS workouts with zero GPS coordinates or zero distance by falling back to time-indexed effort computation and time-axis visualizations.
- **FR-005**: The system MUST store optional personalized physiological settings per user — `age` (or `max_hr`), `resting_hr` override, and `weight_kg` — with strict range validation ensuring `resting_hr < max_hr`.
- **FR-006**: The system MUST compute personalized exercise intensity zones using Heart Rate Reserve (`%HRR`: Light `<40%`, Moderate `40–59%`, Vigorous `>=60%`), drawing from the user's configured `max_hr` (or age-derived default) and configured or daily-synced `resting_hr`, with a transparent fallback when user parameters are absent.
- **FR-007**: The system MUST invalidate cached workout analytics whenever a user updates physiological settings (`max_hr`, `resting_hr`, `age`, `weight_kg`), overrides a workout's modality, or when the analytics schema version increments.
- **FR-008**: The system MUST tailor retrospective glycemic risk interpretations and next-session preparation notes to the workout's physiological modality (`aerobic`, `interval`, `resistance`, `mixed`), citing evidence-based expectations with explicit non-diagnostic disclaimers, and calculate concrete gram estimates for weight-based recovery suggestions whenever `weight_kg` is provided.
- **FR-009**: The system MUST detect paired back-to-back exercise sessions occurring within 60 minutes of each other on the same day and surface sequence-order context (e.g., resistance before aerobic vs. aerobic before resistance) in workout and daily views.
- **FR-010**: The system MUST allow users to filter the activity library by sport type and physiological modality while preserving 100% backward compatibility with existing walk IDs, metadata, daily timeline links, and public share links.
- **FR-011**: The system MUST display sport-appropriate summary metrics (e.g., distance/pace for running, distance/power/cadence for cycling, duration/HR zones/load for indoor strength) and gracefully omit GPS maps on non-GPS indoor sessions.
- **FR-012**: The system MUST preserve canonical `mmol/L` storage, UTC timestamps, `mmol/L` vs. `mg/dL` display unit switching, and strict per-user tenant isolation across all new sport metadata and physiological settings.
- **FR-013**: The user interface (navigation tabs, library headings, upload/sync flows, analysis summaries, and preparation notes) MUST adopt generic **Activity** terminology (with each session's specific sport — such as Walking, Running, Cycling, Strength, or HIIT — displayed as a sport badge/attribute) rather than walk-only copy.

### Key Entities *(include if feature involves data)*

- **Activity Metadata**: Extended per-session descriptor including canonical `id`, `name`, `date`, `sport_type` (e.g., `walking`, `hiking`, `running`, `cycling`, `strength_training`, `hiit`, `swimming`, `other`), `sub_sport` (e.g., `indoor_cycling`, `treadmill`, `trail`), `modality` (`aerobic`, `interval`, `resistance`, `mixed`), `modality_override` (optional user correction), and `is_indoor` boolean flag.
- **Physiological Profile Settings**: Per-user optional parameters (`age`, `max_hr`, `resting_hr`, `weight_kg`) used to derive personalized `%HRR` zones and weight-based recovery estimates.
- **Paired Session Sequence**: Derived relationship linking two workouts for the same user on the same day separated by `<=60` minutes, recording session order (e.g., `resistance_before_aerobic`, `aerobic_before_resistance`, `same_modality`) and combined glycemic window impact.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: 100% of supported multi-sport workouts (walking, hiking, running, cycling, strength/resistance, HIIT, swimming, and indoor non-GPS sessions) import, classify, and render complete glycemic and intensity analyses with zero unhandled errors.
- **SC-002**: 100% of indoor workouts lacking GPS tracks compute time-indexed intensity zones, glycemic phases, and insulin-exertion overlap analytics without failing or displaying broken maps.
- **SC-003**: Updating a user's `max_hr`, `resting_hr`, `weight_kg`, or a workout's modality override recomputes affected analytics deterministically within 2 seconds and reflects immediately on the next view.
- **SC-004**: 100% of legacy walks and existing public share links created prior to this feature continue to load and display accurately with zero data migration loss.
- **SC-005**: Users can filter their activity library by sport or modality and override a misclassified workout's modality in 2 clicks or fewer.

## Assumptions

- Existing route-fingerprinting and weather-wind exposure analytics remain active for outdoor GPS workouts and are cleanly skipped (returning `null`/not-applicable rather than errors) for indoor non-GPS workouts.
- **Activity** is the canonical domain model; walking is simply one sport type (`sport_type = "walking"`) rather than a special-cased entity. Previously imported walk records lacking explicit `sport_type` metadata default to `walking` (`aerobic`) so 100% of legacy records, identifiers, and public share links remain backward-compatible with zero migration loss.
- Standard age-estimated maximum heart rate (`220 - age`, or Tanaka `208 - 0.7 * age` — exact formula to be finalized in planning) is used only as a fallback when the user has not entered an observed `max_hr`; when neither `age` nor `max_hr` is set, the existing conservative fallback applies and is transparently labeled.
- External wearable provider syncs (Garmin Connect) will import all supported exercise activity types within the configured date window while continuing to deduplicate by provider activity ID and start timestamp.
- All glycemic risk and preparation outputs remain informational, retrospective decision-support summaries grounded in the peer-reviewed studies recorded in `references.md` (including Riddell 2017/2023, Scott 2021, Yardley 2012, Kanaley 2022, Bowler 2023) and carry explicit non-diagnostic disclaimers.
