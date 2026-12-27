const OUTBOX_KEY = 'walkies.food.outbox.v1'
const RECENT_CACHE_KEY = 'walkies.food.recent.v1'
const DAILY_CACHE_PREFIX = 'walkies.food.daily.v1.'

function safeReadJson(key, fallback) {
  try {
    const raw = window.localStorage.getItem(key)
    return raw ? JSON.parse(raw) : fallback
  } catch {
    return fallback
  }
}

function safeWriteJson(key, value) {
  try {
    window.localStorage.setItem(key, JSON.stringify(value))
  } catch {
    // ignore storage quota or privacy-mode errors
  }
}

export function generateClientUuid() {
  if (typeof crypto !== 'undefined' && typeof crypto.randomUUID === 'function') {
    return crypto.randomUUID()
  }
  return `local-${Date.now()}-${Math.random().toString(16).slice(2, 10)}`
}

export function isNetworkError(err) {
  if (typeof navigator !== 'undefined' && navigator.onLine === false) return true
  if (!err) return false
  const msg = String(err.message || err)
  return (
    err.name === 'TypeError' ||
    /failed to fetch|networkerror|network request failed|load failed|offline/i.test(msg)
  )
}

export function isCoordinateLabel(label) {
  return /^-?\d+\.\d+\s*,\s*-?\d+\.\d+$/.test(String(label || '').trim())
}

export function getPendingFoodOps() {
  const ops = safeReadJson(OUTBOX_KEY, [])
  return Array.isArray(ops) ? ops : []
}

export function setPendingFoodOps(ops) {
  safeWriteJson(OUTBOX_KEY, Array.isArray(ops) ? ops : [])
}

export function enqueueFoodCreate(payload, { pendingBarcode = null } = {}) {
  const id = payload.id || generateClientUuid()
  const entryPayload = { ...payload, id }
  const op = {
    opId: generateClientUuid(),
    type: 'create',
    id,
    payload: entryPayload,
    pendingBarcode: pendingBarcode || null,
    queuedAt: new Date().toISOString(),
  }
  const next = [...getPendingFoodOps().filter((item) => !(item.type === 'create' && item.id === id)), op]
  setPendingFoodOps(next)
  return op
}

export function enqueueFoodDelete(id) {
  const current = getPendingFoodOps()
  const hadPendingCreate = current.some((item) => item.type === 'create' && item.id === id)
  if (hadPendingCreate) {
    // Cancel unsynced create locally so it never hits the server
    setPendingFoodOps(current.filter((item) => item.id !== id))
    return { canceledLocal: true }
  }
  const op = {
    opId: generateClientUuid(),
    type: 'delete',
    id,
    queuedAt: new Date().toISOString(),
  }
  setPendingFoodOps([...current.filter((item) => !(item.type === 'delete' && item.id === id)), op])
  return { canceledLocal: false, op }
}

export function removePendingOp(opId) {
  setPendingFoodOps(getPendingFoodOps().filter((item) => item.opId !== opId))
}

export function cacheRecentFoods(priorFoods, recentLocations) {
  safeWriteJson(RECENT_CACHE_KEY, {
    prior_foods: Array.isArray(priorFoods) ? priorFoods : [],
    recent_locations: Array.isArray(recentLocations) ? recentLocations : [],
    cachedAt: new Date().toISOString(),
  })
}

export function readCachedRecentFoods() {
  const cached = safeReadJson(RECENT_CACHE_KEY, null)
  if (!cached) return { prior_foods: [], recent_locations: [] }
  return {
    prior_foods: Array.isArray(cached.prior_foods) ? cached.prior_foods : [],
    recent_locations: Array.isArray(cached.recent_locations) ? cached.recent_locations : [],
  }
}

export function cacheDailyEntries(dateStr, entries) {
  if (!dateStr) return
  safeWriteJson(`${DAILY_CACHE_PREFIX}${dateStr}`, Array.isArray(entries) ? entries : [])
}

export function readCachedDailyEntries(dateStr) {
  if (!dateStr) return []
  const cached = safeReadJson(`${DAILY_CACHE_PREFIX}${dateStr}`, [])
  return Array.isArray(cached) ? cached : []
}

export function mergeEntriesWithOutbox(dateStr, serverEntries, ops = getPendingFoodOps()) {
  const deletedIds = new Set(ops.filter((o) => o.type === 'delete').map((o) => o.id))
  const byId = new Map()

  for (const entry of serverEntries || []) {
    if (!deletedIds.has(entry.id)) {
      byId.set(entry.id, entry)
    }
  }
  for (const op of ops) {
    if (op.type !== 'create' || deletedIds.has(op.id)) continue
    if (op.payload?.local_date === dateStr && !byId.has(op.id)) {
      byId.set(op.id, {
        ...op.payload,
        _pending: true,
        _pendingBarcode: op.pendingBarcode || null,
      })
    }
  }

  return Array.from(byId.values()).sort((a, b) =>
    String(b.logged_at_utc || '').localeCompare(String(a.logged_at_utc || '')),
  )
}

export function summarizeFoodEntries(entries) {
  let totalCarbs = 0
  let totalCalories = 0
  for (const entry of entries || []) {
    if (entry.carbs_g != null && !Number.isNaN(Number(entry.carbs_g))) {
      totalCarbs += Number(entry.carbs_g)
    }
    if (entry.calories_kcal != null && !Number.isNaN(Number(entry.calories_kcal))) {
      totalCalories += Number(entry.calories_kcal)
    }
  }
  return {
    total_carbs_g: Math.round(totalCarbs * 10) / 10,
    total_calories_kcal: Math.round(totalCalories * 10) / 10,
  }
}
