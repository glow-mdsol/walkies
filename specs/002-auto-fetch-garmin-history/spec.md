# Feature Specification: Automatic Historical Garmin Data Fetching

**Feature Branch**: `002-auto-fetch-garmin-history`

**Created**: 2026-10-25

**Status**: Draft

**Input**: User description: "automatically fetch historical garmin data when the UI needs it"

## User Scenarios & Testing *(mandatory)*

### User Story 1 - On-Demand Auto-Fetch for Historical Daily and Multi-Day Views (Priority: P1)

As a person with diabetes and a connected Garmin wearable, I want the system to automatically retrieve my historical 15-minute wellness epochs, step counts, and activity breakdowns whenever I navigate to a past date or date range in the Daily Activity & Glycemic view, so that I can immediately view time-aligned physical movement alongside my continuous glucose data without having to manually open sync dialogs, specify dates, or trigger manual sync operations.

**Why this priority**: Eliminating manual sync friction when exploring historical data is the core objective of this feature. Users should be able to freely browse their calendar and past trends and see their exertion telemetry populated on demand.

**Independent Test**: Can be independently tested by connecting a Garmin account, navigating to an un-synced historical date within the last 30 days in the Daily Aggregate view, and verifying that the system identifies missing data, retrieves the date's 15-minute epochs and daily summary, and updates the timeline and correlation statistics without manual sync actions.

**Acceptance Scenarios**:

1. **Given** an authenticated user with a connected Garmin account navigating to a historical date that currently has no local Garmin wellness records, **When** the daily view is requested, **Then** the system automatically initiates a fetch for that date from Garmin, displays a subtle, non-blocking loading status (e.g., "Fetching Garmin data for [Date]..."), and automatically updates the view with populated step epochs, resting heart rate, and movement categories once complete.
2. **Given** a user viewing a multi-day range (e.g., 7, 14, or 30 days) where some dates have cached Garmin data and other dates are missing, **When** the range view is opened, **Then** the system automatically identifies only the missing dates in that window, fetches only those specific dates from Garmin, and recomputes the aggregate correlation without re-fetching already cached dates.
3. **Given** a historical date where Garmin returns zero recorded activity (e.g., the user did not wear their watch on that day), **When** the auto-fetch completes with no records found, **Then** the system marks that date as checked so that subsequent views of the same date render the empty state immediately without re-querying Garmin repeatedly.

---

### User Story 2 - Automatic Recorded Workout (Walk/Hike) Ingestion for Historical Dates (Priority: P2)

As a Garmin user who records dedicated walking and hiking workouts, I want any recorded walk/hike activities that took place during a requested historical date window to be automatically imported and linked to that day's timeline and continuous glucose data, so that I have high-resolution GPS tracks and workout-level glycemic metrics without manual file uploads or manual activity imports.

**Why this priority**: Recorded workouts represent key glycemic exertion events. Bringing them in alongside epochal steps ensures daily summaries and walk lists reflect all structured exercise.

**Independent Test**: Can be independently tested by requesting a historical date known to contain a recorded Garmin walk that has not yet been imported into Walkies, and verifying that the workout is imported, deduplicated against existing records, linked with matching CGM data, and visible in both the walk list and daily timeline.

**Acceptance Scenarios**:

1. **Given** an authenticated user requesting historical data for a date or date range where Garmin contains recorded walking or hiking workouts, **When** the on-demand fetch is executed, **Then** the system automatically imports those activities, extracts GPS and telemetry streams, and links them into the daily epoch timeline without duplicating daily step totals.
2. **Given** an existing walk in the system that was previously imported without full sensor alignment, **When** new historical Garmin data or aligning CGM data is auto-fetched for that date, **Then** the system automatically links the aligning glycemic events to the walk and refreshes walk analytics.
3. **Given** repeated requests or overlapping historical windows, **When** recorded activities are auto-fetched, **Then** the system recognizes existing activities by their Garmin activity identifier or timestamp and avoids duplicate imports.

---

### User Story 3 - Guardrails, Rate Limiting, Session Management & User Control (Priority: P3)

As a user, I want the system to manage background Garmin requests responsibly—preventing rate limit throttling, handling expired sessions cleanly, avoiding infinite retry loops, and allowing me to control auto-fetch behavior in settings—so that my third-party account remains secure, healthy, and responsive.

**Why this priority**: Automated on-demand fetching against third-party wearable APIs requires robust rate limiting, error boundaries, and user consent to ensure system reliability and avoid account penalties.

**Independent Test**: Can be tested by simulating an expired Garmin session or triggering rapid navigation across multiple un-synced dates, verifying that requests are queued and throttled, rate limits are respected, clear re-auth guidance is shown upon session expiration, and toggling off the feature in user settings disables automatic fetching.

**Acceptance Scenarios**:

1. **Given** an expired or invalid Garmin session when the system attempts an auto-fetch, **When** the upstream service returns an authentication error, **Then** the system stops further auto-fetch attempts, displays an informative message alerting the user that their Garmin connection needs re-authentication, and continues to display existing local data.
2. **Given** a user navigating rapidly between several historical dates, **When** multiple auto-fetches are triggered in short succession, **Then** the system queues or bounds concurrent upstream requests and applies cooldown intervals to prevent exceeding upstream rate limits.
3. **Given** a user who does not have a connected Garmin account, or who has disabled "Automatic Historical Fetch" in User Settings, **When** they view historical dates, **Then** the system skips auto-fetch attempts entirely and immediately renders whatever local data exists.
4. **Given** an unauthenticated visitor accessing a read-only public share link, **When** they view the shared date or range, **Then** the system NEVER attempts an upstream provider auto-fetch.

---

### Edge Cases

- **Dates Beyond Provider Retention**: When a user selects a historical date beyond Garmin's detailed epoch retention window (e.g., older than 90 days), the system attempts retrieval gracefully, logs the limitation, and clearly informs the user if granular 15-minute epoch data is no longer provided by the wearable service for that time period.
- **Negative Caching for Inactive / Unworn Days**: If Garmin is queried for a past date and confirms zero steps or recorded wellness metrics, the system caches this "known empty" status with an expiration policy so repeated navigation to that day does not continuously hammer Garmin servers.
- **Concurrent Requests for Overlapping Date Windows**: If the user opens a 14-day range view while navigating individual days, overlapping date requests are merged or deduplicated in flight so only a single upstream fetch request per date is executed.
- **Upstream Temporary Outage or Server Errors (5xx)**: If Garmin Connect is temporarily unavailable or returns server errors during auto-fetch, the system displays a transient warning notice, logs the event in system diagnostics, and falls back to rendering local data without blocking UI interactivity.
- **Timezone Travel on Historical Dates**: If historical epochs span timezone changes or daylight saving transitions, the system aligns epochs by UTC timestamps and respects the user's recorded local date/time metadata.

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001**: System MUST automatically detect when historical Garmin wellness telemetry (15-minute activity epochs and daily wellness summaries) is missing locally for any date or date range requested by an authenticated user in the UI.
- **FR-002**: System MUST initiate on-demand fetching of missing Garmin data for requested dates when the user has an active, authenticated Garmin connection, without requiring the user to open a sync modal or manually trigger a sync button.
- **FR-003**: System MUST selectively fetch only the specific dates or date ranges identified as missing or stale, preserving and reusing all existing cached daily records.
- **FR-004**: System MUST automatically import any recorded walking or hiking workouts from Garmin corresponding to the requested historical date window, linking them to the daily timeline and existing continuous glucose monitor (CGM) traces.
- **FR-005**: System MUST bound automatic historical fetch requests to a maximum lookback window (defaulting to 30 days, configurable up to 90 days) to prevent unintended large historical downloads.
- **FR-006**: System MUST maintain a "known empty" record for dates queried that returned zero activity from Garmin, preventing repeated redundant upstream API calls for days the wearable was not worn.
- **FR-007**: System MUST provide clear, non-blocking visual indicators in the UI while historical data is actively being fetched, ensuring the user interface remains interactive and responsive.
- **FR-008**: System MUST deduplicate in-flight fetch requests for identical or overlapping dates to ensure only one upstream fetch is dispatched per date at any time.
- **FR-009**: System MUST enforce request rate limits and backoff intervals when querying upstream wearable APIs to protect user accounts from throttling or temporary bans.
- **FR-010**: System MUST detect expired or revoked Garmin credentials during auto-fetch, suspend automated requests, and present an actionable re-authentication prompt in the UI.
- **FR-011**: System MUST provide a toggle in User Settings allowing users to enable or disable automatic historical fetching according to their preference.
- **FR-012**: System MUST strictly restrict auto-fetch operations to authenticated account owners, ensuring public read-only share links never trigger upstream provider calls.
- **FR-013**: System MUST automatically recompute and refresh cached daily analytics and walk-level correlation summaries once newly fetched historical data is ingested.

### Key Entities *(include if feature involves data)*

- **Historical Date Coverage Record**: Represents the synchronization status of a specific calendar date for a user, tracking whether data is cached, whether the date is confirmed empty, the timestamp of the last fetch attempt, and any error states.
- **On-Demand Fetch Task**: Represents an active or queued background retrieval operation for a target date range, managing deduplication, retry policies, progress status, and UI notification events.
- **Historical Sync Settings**: User-specific configuration preferences, including whether auto-fetch is enabled, the maximum allowable auto-fetch lookback range in days, and notification preferences.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: For an un-synced historical date within the last 30 days, navigating to the date in the UI populates complete 15-minute epoch and activity data within 5 seconds under normal network conditions, requiring 0 manual clicks from the user.
- **SC-002**: Redundant upstream requests for previously fetched dates or known-empty dates are reduced to 0% during an active user session.
- **SC-003**: In multi-day range views where partial data is already present locally, the system fetches only the missing dates, reducing unnecessary network data transfer by at least 70% compared to a full-window re-fetch.
- **SC-004**: 100% of newly fetched historical walking/hiking workouts are automatically linked with concurrent continuous glucose records whenever CGM telemetry exists for that time window.
- **SC-005**: In the event of an upstream service outage or expired session, 0 application crashes or infinite retry loops occur; the UI displays an actionable explanation within 3 seconds while maintaining full access to cached local data.

## Assumptions

- Users utilizing this feature have successfully connected their Garmin account in Walkies and have valid stored session credentials.
- Upstream wearable service availability and detailed epoch retention are subject to Garmin Connect API capabilities and historical retention limits (typically up to 90 days for 15-minute wellness epochs).
- The default lookback limit for automatic on-demand fetching is 30 days to balance comprehensive historical coverage with fast load times and API quota preservation; dates older than 30 days can still be fetched via manual sync range selection if supported by the provider.
- Manual sync tools and date range pickers in the UI will remain available for explicit force-refreshing or broader historical backfills.
- Continuous glucose monitor (CGM) synchronization (Medtronic CareLink, Dexcom, Tandem) will continue to operate through existing provider mechanisms, and auto-fetched Garmin data will seamlessly integrate with any existing or subsequent CGM records.
- Shared link viewers operate in read-only mode and cannot initiate upstream provider syncs on behalf of the link creator.
