/**
 * Canonical multi-sport activity labels, icon keys, modality metadata,
 * and sport-appropriate telemetry formatters.
 */

export const SPORT_META = {
  walking: { label: 'Walking', icon: 'footprints', cadenceUnit: 'spm' },
  hiking: { label: 'Hiking', icon: 'mountain', cadenceUnit: 'spm' },
  running: { label: 'Running', icon: 'footprints', cadenceUnit: 'spm' },
  cycling: { label: 'Cycling', icon: 'bike', cadenceUnit: 'rpm' },
  strength_training: { label: 'Strength', icon: 'dumbbell', cadenceUnit: null },
  hiit: { label: 'HIIT', icon: 'zap', cadenceUnit: null },
  swimming: { label: 'Swimming', icon: 'waves', cadenceUnit: null },
  rowing: { label: 'Rowing', icon: 'waves', cadenceUnit: 'spm' },
  yoga: { label: 'Yoga / Mobility', icon: 'sparkles', cadenceUnit: null },
  cardio: { label: 'Cardio', icon: 'heart-pulse', cadenceUnit: null },
  winter_sports: { label: 'Winter Sports', icon: 'snowflake', cadenceUnit: null },
  other: { label: 'Other Activity', icon: 'activity', cadenceUnit: null },
}

export const MODALITY_META = {
  aerobic: {
    label: 'Aerobic',
    shortLabel: 'Aerobic',
    color: 'var(--status-info)',
    bg: 'var(--status-info-bg)',
    border: 'var(--status-info-border)',
    badgeClass: 'badge-modality-aerobic',
    description: 'Continuous endurance effort; typically drives the largest acute glucose decline.',
  },
  interval: {
    label: 'Interval / HIIT',
    shortLabel: 'Interval',
    color: 'var(--status-warn)',
    bg: 'var(--status-warn-bg)',
    border: 'var(--status-warn-border)',
    badgeClass: 'badge-modality-interval',
    description: 'Intermittent high-intensity bursts; intermediate acute drop with potential brief rises.',
  },
  resistance: {
    label: 'Resistance / Strength',
    shortLabel: 'Resistance',
    color: 'var(--status-purple)',
    bg: 'var(--status-purple-bg)',
    border: 'var(--status-purple-border)',
    badgeClass: 'badge-modality-resistance',
    description: 'Strength/anaerobic load; smallest acute drop or mild rise with delayed sensitivity.',
  },
  mixed: {
    label: 'Mixed / Other',
    shortLabel: 'Mixed',
    color: 'var(--text-secondary)',
    bg: 'var(--surface-tint)',
    border: 'var(--border-strong)',
    badgeClass: 'badge-modality-mixed',
    description: 'Blended or unclassified activity modality.',
  },
}

export const MODALITY_OPTIONS = [
  { value: 'aerobic', label: 'Aerobic Continuous' },
  { value: 'interval', label: 'Interval / HIIT' },
  { value: 'resistance', label: 'Resistance / Strength' },
  { value: 'mixed', label: 'Mixed / Other' },
  { value: 'auto', label: 'Auto-Detect' },
]

export function getSportMeta(sportType) {
  const key = String(sportType || 'walking').toLowerCase()
  return SPORT_META[key] || {
    label: key.replace(/_/g, ' ').replace(/\b\w/g, (c) => c.toUpperCase()),
    icon: 'activity',
    cadenceUnit: null,
  }
}

export function getModalityMeta(modality) {
  const key = String(modality || 'aerobic').toLowerCase()
  return MODALITY_META[key] || MODALITY_META.mixed
}

export function formatPaceMinKm(paceMinKm) {
  if (paceMinKm == null || !Number.isFinite(Number(paceMinKm)) || Number(paceMinKm) <= 0) {
    return '—'
  }
  const totalSecs = Math.round(Number(paceMinKm) * 60)
  const mins = Math.floor(totalSecs / 60)
  const secs = totalSecs % 60
  return `${mins}:${String(secs).padStart(2, '0')} /km`
}

export function formatPowerW(watts) {
  if (watts == null || !Number.isFinite(Number(watts))) return '—'
  return `${Math.round(Number(watts))} W`
}

export function formatCadence(cadence, unit = null) {
  if (cadence == null || !Number.isFinite(Number(cadence))) return '—'
  const u = unit ? ` ${unit}` : ''
  return `${Math.round(Number(cadence))}${u}`
}

export function formatDurationH(durationH) {
  if (durationH == null || !Number.isFinite(Number(durationH))) return '—'
  const totalMins = Math.round(Number(durationH) * 60)
  const h = Math.floor(totalMins / 60)
  const m = totalMins % 60
  return h > 0 ? `${h}h ${m}m` : `${m}m`
}

export function formatOrderPatternLabel(orderPattern) {
  const map = {
    resistance_before_aerobic: 'Resistance → Aerobic',
    aerobic_before_resistance: 'Aerobic → Resistance',
    resistance_before_interval: 'Resistance → Interval',
    interval_before_aerobic: 'Interval → Aerobic',
    same_modality: 'Back-to-Back Same Modality',
    other_sequence: 'Back-to-Back Sessions',
  }
  return map[orderPattern] || 'Paired Sessions'
}
