/**
 * Canonical multi-sport activity labels, icons, modality metadata,
 * and sport-appropriate telemetry formatters.
 */

export const SPORT_META = {
  walking: { label: 'Walking', icon: '🚶', cadenceUnit: 'spm' },
  hiking: { label: 'Hiking', icon: '🥾', cadenceUnit: 'spm' },
  running: { label: 'Running', icon: '🏃', cadenceUnit: 'spm' },
  cycling: { label: 'Cycling', icon: '🚴', cadenceUnit: 'rpm' },
  strength_training: { label: 'Strength', icon: '🏋️', cadenceUnit: null },
  hiit: { label: 'HIIT', icon: '⚡', cadenceUnit: null },
  swimming: { label: 'Swimming', icon: '🏊', cadenceUnit: null },
  rowing: { label: 'Rowing', icon: '🚣', cadenceUnit: 'spm' },
  yoga: { label: 'Yoga / Mobility', icon: '🧘', cadenceUnit: null },
  cardio: { label: 'Cardio', icon: '❤️', cadenceUnit: null },
  winter_sports: { label: 'Winter Sports', icon: '⛷️', cadenceUnit: null },
  other: { label: 'Other Activity', icon: '🏅', cadenceUnit: null },
}

export const MODALITY_META = {
  aerobic: {
    label: 'Aerobic',
    shortLabel: 'Aerobic',
    color: '#2563eb',
    bg: '#eff6ff',
    border: '#bfdbfe',
    description: 'Continuous endurance effort; typically drives the largest acute glucose decline.',
  },
  interval: {
    label: 'Interval / HIIT',
    shortLabel: 'Interval',
    color: '#d97706',
    bg: '#fffbeb',
    border: '#fde68a',
    description: 'Intermittent high-intensity bursts; intermediate acute drop with potential brief rises.',
  },
  resistance: {
    label: 'Resistance / Strength',
    shortLabel: 'Resistance',
    color: '#7c3aed',
    bg: '#f5f3ff',
    border: '#ddd6fe',
    description: 'Strength/anaerobic load; smallest acute drop or mild rise with delayed sensitivity.',
  },
  mixed: {
    label: 'Mixed / Other',
    shortLabel: 'Mixed',
    color: '#475569',
    bg: '#f1f5f9',
    border: '#cbd5e1',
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
    icon: '🏅',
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
