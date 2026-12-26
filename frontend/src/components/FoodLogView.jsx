import { useCallback, useEffect, useRef, useState } from 'react'
import {
  ChevronDown,
  ChevronLeft,
  ChevronRight,
  ChevronUp,
  Clock,
  Globe,
  History,
  Loader2,
  LocateFixed,
  MapPin,
  Pencil,
  Plus,
  RotateCcw,
  Search,
  Sparkles,
  Trash2,
  UtensilsCrossed,
  X,
} from 'lucide-react'
import { useToast } from '../context/ToastContext'
import { useConfirm } from '../context/ConfirmContext'

const MEAL_CONTEXTS = [
  { value: 'meal', label: 'Meal' },
  { value: 'snack', label: 'Snack' },
  { value: 'pre_exercise', label: 'Pre-Exercise' },
  { value: 'during_exercise', label: 'During' },
  { value: 'post_exercise', label: 'Recovery' },
  { value: 'hypo_treatment', label: 'Hypo Rescue' },
]

const MEAL_CONTEXT_LABELS = Object.fromEntries(MEAL_CONTEXTS.map((m) => [m.value, m.label]))

const UNIT_OPTIONS = [
  'serving',
  'g',
  'ml',
  'piece',
  'pieces',
  'slice',
  'slices',
  'bar',
  'pack',
  'bowl',
  'cup',
  'tbsp',
  'tablets',
  'handful',
]

const PORTION_MULTIPLIERS = [0.5, 1, 1.5, 2]

const DEFAULT_LOCATION_SUGGESTIONS = ['Home', 'Work', 'Trail / Outdoors', 'Café', 'Gym']

function pad2(n) {
  return String(n).padStart(2, '0')
}

function toLocalDateTimeInput(dateObj) {
  return `${dateObj.getFullYear()}-${pad2(dateObj.getMonth() + 1)}-${pad2(dateObj.getDate())}T${pad2(dateObj.getHours())}:${pad2(dateObj.getMinutes())}`
}

function toLocalDateIso(dateObj) {
  return `${dateObj.getFullYear()}-${pad2(dateObj.getMonth() + 1)}-${pad2(dateObj.getDate())}`
}

function shiftDateIso(dateStr, deltaDays) {
  const [y, m, d] = dateStr.split('-').map(Number)
  const dt = new Date(y, m - 1, d)
  dt.setDate(dt.getDate() + deltaDays)
  return toLocalDateIso(dt)
}

function formatLocalTime(isoStr) {
  if (!isoStr) return ''
  const dt = new Date(isoStr)
  if (Number.isNaN(dt.getTime())) return isoStr.slice(11, 16)
  return dt.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' })
}

function round1(val) {
  return Math.round(val * 10) / 10
}

export default function FoodLogView({ apiFetch, onFoodChanged }) {
  const toast = useToast()
  const confirm = useConfirm()

  // Selected diary date
  const [selectedDate, setSelectedDate] = useState(() => toLocalDateIso(new Date()))
  const [entries, setEntries] = useState([])
  const [summary, setSummary] = useState({ total_carbs_g: 0, total_calories_kcal: 0 })
  const [loadingEntries, setLoadingEntries] = useState(false)

  // Prior food recall & recent locations
  const [priorFoods, setPriorFoods] = useState([])
  const [recentLocations, setRecentLocations] = useState([])

  // Hybrid food lookup state
  const [searchQuery, setSearchQuery] = useState('')
  const [lookupOpen, setLookupOpen] = useState(false)
  const [lookupLoading, setLookupLoading] = useState(false)
  const [lookupResults, setLookupResults] = useState({ prior: [], catalog: [], remote_ok: true })
  const lookupBoxRef = useRef(null)
  const lookupSeqRef = useRef(0)

  // Form state
  const [editingId, setEditingId] = useState(null)
  const [description, setDescription] = useState('')
  const [amount, setAmount] = useState('1')
  const [unit, setUnit] = useState('serving')
  const [carbsG, setCarbsG] = useState('')
  const [proteinG, setProteinG] = useState('')
  const [fatG, setFatG] = useState('')
  const [caloriesKcal, setCaloriesKcal] = useState('')
  const [mealContext, setMealContext] = useState('meal')
  const [loggedAtLocal, setLoggedAtLocal] = useState(() => toLocalDateTimeInput(new Date()))
  const [locationLabel, setLocationLabel] = useState('')
  const [latitude, setLatitude] = useState(null)
  const [longitude, setLongitude] = useState(null)
  const [locating, setLocating] = useState(false)
  const [notes, setNotes] = useState('')
  const [source, setSource] = useState('manual')
  const [externalFoodId, setExternalFoodId] = useState(null)
  const [showMoreMacros, setShowMoreMacros] = useState(false)
  const [saving, setSaving] = useState(false)

  // Base reference values for portion multiplier buttons (0.5x / 1x / 1.5x / 2x)
  const [portionBase, setPortionBase] = useState(null)
  const [activeMultiplier, setActiveMultiplier] = useState(1)

  const fetchRecent = useCallback(async () => {
    if (!apiFetch) return
    try {
      const res = await apiFetch('/api/food/recent?limit=12')
      if (!res.ok) return
      const data = await res.json()
      setPriorFoods(data.prior_foods || [])
      setRecentLocations(data.recent_locations || [])
    } catch {
      // non-fatal
    }
  }, [apiFetch])

  const fetchEntries = useCallback(
    async (dateStr) => {
      if (!apiFetch) return
      setLoadingEntries(true)
      try {
        const res = await apiFetch(`/api/food/entries?date=${encodeURIComponent(dateStr)}`)
        if (!res.ok) throw new Error('Could not load food entries')
        const data = await res.json()
        setEntries(data.entries || [])
        setSummary(data.summary || { total_carbs_g: 0, total_calories_kcal: 0 })
      } catch (err) {
        toast.error('Failed to load food log', err.message)
      } finally {
        setLoadingEntries(false)
      }
    },
    [apiFetch, toast],
  )

  useEffect(() => {
    fetchRecent()
  }, [fetchRecent])

  useEffect(() => {
    fetchEntries(selectedDate)
  }, [selectedDate, fetchEntries])

  // Close lookup dropdown on outside click
  useEffect(() => {
    const onDown = (e) => {
      if (lookupBoxRef.current && !lookupBoxRef.current.contains(e.target)) {
        setLookupOpen(false)
      }
    }
    document.addEventListener('mousedown', onDown)
    return () => document.removeEventListener('mousedown', onDown)
  }, [])

  // Debounced hybrid food lookup (prior foods -> built-in staples -> Open Food Facts)
  useEffect(() => {
    const q = searchQuery.trim()
    if (!q) {
      setLookupResults({ prior: priorFoods.slice(0, 6), catalog: [], remote_ok: true })
      setLookupLoading(false)
      return undefined
    }
    const seq = ++lookupSeqRef.current
    setLookupLoading(true)
    const timer = window.setTimeout(async () => {
      try {
        const res = await apiFetch(
          `/api/food/lookup?q=${encodeURIComponent(q)}&include_remote=true&limit=14`,
        )
        if (!res.ok) return
        const data = await res.json()
        if (seq === lookupSeqRef.current) {
          setLookupResults({
            prior: data.prior || [],
            catalog: data.catalog || [],
            remote_ok: data.remote_ok !== false,
          })
        }
      } catch {
        // ignore transient lookup errors
      } finally {
        if (seq === lookupSeqRef.current) {
          setLookupLoading(false)
        }
      }
    }, 260)
    return () => window.clearTimeout(timer)
  }, [searchQuery, apiFetch, priorFoods])

  const resetForm = (preserveDate = false) => {
    setEditingId(null)
    setDescription('')
    setAmount('1')
    setUnit('serving')
    setCarbsG('')
    setProteinG('')
    setFatG('')
    setCaloriesKcal('')
    setMealContext('meal')
    if (!preserveDate) {
      setLoggedAtLocal(toLocalDateTimeInput(new Date()))
    }
    setLocationLabel('')
    setLatitude(null)
    setLongitude(null)
    setNotes('')
    setSource('manual')
    setExternalFoodId(null)
    setPortionBase(null)
    setActiveMultiplier(1)
    setSearchQuery('')
  }

  const applyFoodTemplate = (item, explicitSource) => {
    const baseAmt = item.amount != null ? Number(item.amount) : 1
    const baseUnit = item.unit || 'serving'
    const baseCarbs = item.carbs_g != null ? Number(item.carbs_g) : null
    const baseProtein = item.protein_g != null ? Number(item.protein_g) : null
    const baseFat = item.fat_g != null ? Number(item.fat_g) : null
    const baseKcal = item.calories_kcal != null ? Number(item.calories_kcal) : null

    setEditingId(null)
    setDescription(item.description || '')
    setAmount(String(baseAmt))
    setUnit(UNIT_OPTIONS.includes(baseUnit) ? baseUnit : baseUnit)
    setCarbsG(baseCarbs != null ? String(round1(baseCarbs)) : '')
    setProteinG(baseProtein != null ? String(round1(baseProtein)) : '')
    setFatG(baseFat != null ? String(round1(baseFat)) : '')
    setCaloriesKcal(baseKcal != null ? String(round1(baseKcal)) : '')
    if (item.meal_context) setMealContext(item.meal_context)
    if (item.last_location_label && !locationLabel) {
      setLocationLabel(item.last_location_label)
    }
    setSource(explicitSource || item.source || 'prior_recall')
    setExternalFoodId(item.external_food_id || null)
    setPortionBase({
      amount: baseAmt,
      carbs_g: baseCarbs,
      protein_g: baseProtein,
      fat_g: baseFat,
      calories_kcal: baseKcal,
    })
    setActiveMultiplier(1)
    setLookupOpen(false)
    setSearchQuery('')
  }

  const handleApplyMultiplier = (mult) => {
    setActiveMultiplier(mult)
    const base = portionBase || {
      amount: Number(amount) || 1,
      carbs_g: carbsG !== '' ? Number(carbsG) : null,
      protein_g: proteinG !== '' ? Number(proteinG) : null,
      fat_g: fatG !== '' ? Number(fatG) : null,
      calories_kcal: caloriesKcal !== '' ? Number(caloriesKcal) : null,
    }
    if (!portionBase) setPortionBase(base)
    setAmount(String(round1(base.amount * mult)))
    if (base.carbs_g != null) setCarbsG(String(round1(base.carbs_g * mult)))
    if (base.protein_g != null) setProteinG(String(round1(base.protein_g * mult)))
    if (base.fat_g != null) setFatG(String(round1(base.fat_g * mult)))
    if (base.calories_kcal != null) setCaloriesKcal(String(round1(base.calories_kcal * mult)))
  }

  const setRelativeTime = (offsetMinutes) => {
    const dt = new Date(Date.now() + offsetMinutes * 60 * 1000)
    setLoggedAtLocal(toLocalDateTimeInput(dt))
  }

  const handleUseGps = () => {
    if (!navigator.geolocation) {
      toast.warning('Location unavailable', 'This browser does not support GPS geolocation.')
      return
    }
    setLocating(true)
    navigator.geolocation.getCurrentPosition(
      async (pos) => {
        const lat = Number(pos.coords.latitude.toFixed(6))
        const lon = Number(pos.coords.longitude.toFixed(6))
        setLatitude(lat)
        setLongitude(lon)
        try {
          const res = await apiFetch(`/api/food/reverse-geocode?lat=${lat}&lon=${lon}`)
          if (res.ok) {
            const data = await res.json()
            if (data.location_label) {
              setLocationLabel(data.location_label)
            }
          } else {
            setLocationLabel(`${lat.toFixed(4)}, ${lon.toFixed(4)}`)
          }
        } catch {
          setLocationLabel(`${lat.toFixed(4)}, ${lon.toFixed(4)}`)
        } finally {
          setLocating(false)
        }
      },
      (err) => {
        setLocating(false)
        toast.warning('Could not read GPS location', err.message || 'You can enter or pick a location label manually.')
      },
      { enableHighAccuracy: false, timeout: 8000, maximumAge: 120000 },
    )
  }

  const handleSubmit = async (e) => {
    e.preventDefault()
    const cleanDesc = description.trim()
    if (!cleanDesc) {
      toast.warning('Description required', 'Enter or pick a food item to log.')
      return
    }
    setSaving(true)
    try {
      const localDt = loggedAtLocal ? new Date(loggedAtLocal) : new Date()
      const validDt = Number.isNaN(localDt.getTime()) ? new Date() : localDt
      const entryLocalDate = toLocalDateIso(validDt)

      const payload = {
        description: cleanDesc,
        amount: amount !== '' ? Number(amount) : null,
        unit: unit || null,
        carbs_g: carbsG !== '' ? Number(carbsG) : null,
        protein_g: proteinG !== '' ? Number(proteinG) : null,
        fat_g: fatG !== '' ? Number(fatG) : null,
        calories_kcal: caloriesKcal !== '' ? Number(caloriesKcal) : null,
        meal_context: mealContext,
        logged_at_utc: validDt.toISOString(),
        local_date: entryLocalDate,
        tz_offset_mins: -validDt.getTimezoneOffset(),
        location_label: locationLabel.trim() || null,
        latitude,
        longitude,
        notes: notes.trim() || null,
        source,
        external_food_id: externalFoodId,
      }

      const url = editingId ? `/api/food/entries/${encodeURIComponent(editingId)}` : '/api/food/entries'
      const method = editingId ? 'PUT' : 'POST'
      const res = await apiFetch(url, {
        method,
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload),
      })
      const data = await res.json().catch(() => ({}))
      if (!res.ok) throw new Error(data.detail || 'Failed to save food entry')

      toast.success(
        editingId ? 'Food entry updated' : 'Food logged',
        `${cleanDesc}${payload.carbs_g != null ? ` · ${payload.carbs_g}g carbs` : ''}`,
      )
      resetForm(false)
      setSelectedDate(entryLocalDate)
      fetchEntries(entryLocalDate)
      fetchRecent()
      onFoodChanged?.()
    } catch (err) {
      toast.error('Could not save food entry', err.message)
    } finally {
      setSaving(false)
    }
  }

  const handleEditEntry = (entry) => {
    setEditingId(entry.id)
    setDescription(entry.description || '')
    setAmount(entry.amount != null ? String(entry.amount) : '')
    setUnit(entry.unit || 'serving')
    setCarbsG(entry.carbs_g != null ? String(entry.carbs_g) : '')
    setProteinG(entry.protein_g != null ? String(entry.protein_g) : '')
    setFatG(entry.fat_g != null ? String(entry.fat_g) : '')
    setCaloriesKcal(entry.calories_kcal != null ? String(entry.calories_kcal) : '')
    setMealContext(entry.meal_context || 'meal')
    setLoggedAtLocal(toLocalDateTimeInput(new Date(entry.logged_at_utc)))
    setLocationLabel(entry.location_label || '')
    setLatitude(entry.latitude ?? null)
    setLongitude(entry.longitude ?? null)
    setNotes(entry.notes || '')
    setSource(entry.source || 'manual')
    setExternalFoodId(entry.external_food_id || null)
    setPortionBase(null)
    setActiveMultiplier(1)
    if (entry.protein_g != null || entry.fat_g != null || entry.calories_kcal != null || entry.notes) {
      setShowMoreMacros(true)
    }
    window.scrollTo({ top: 0, behavior: 'smooth' })
  }

  const handleRelogEntry = (entry) => {
    applyFoodTemplate(
      {
        ...entry,
        last_location_label: entry.location_label,
      },
      'prior_recall',
    )
    setLoggedAtLocal(toLocalDateTimeInput(new Date()))
    window.scrollTo({ top: 0, behavior: 'smooth' })
    toast.info('Ready to log again', `Pre-filled "${entry.description}" for right now.`)
  }

  const handleDeleteEntry = async (entry) => {
    const ok = await confirm({
      title: 'Delete food entry?',
      description: `Remove "${entry.description}" (${formatLocalTime(entry.logged_at_utc)}) from your food log?`,
      confirmLabel: 'Delete',
      tone: 'danger',
    })
    if (!ok) return
    try {
      const res = await apiFetch(`/api/food/entries/${encodeURIComponent(entry.id)}`, {
        method: 'DELETE',
      })
      if (!res.ok) throw new Error('Delete failed')
      toast.info('Food entry deleted')
      if (editingId === entry.id) resetForm()
      fetchEntries(selectedDate)
      fetchRecent()
      onFoodChanged?.()
    } catch (err) {
      toast.error('Delete failed', err.message)
    }
  }

  const mergedLocationChips = [
    ...recentLocations.map((loc) => ({
      label: loc.location_label,
      lat: loc.latitude,
      lon: loc.longitude,
      recent: true,
    })),
    ...DEFAULT_LOCATION_SUGGESTIONS.filter(
      (lbl) => !recentLocations.some((r) => r.location_label.toLowerCase() === lbl.toLowerCase()),
    ).map((lbl) => ({ label: lbl, lat: null, lon: null, recent: false })),
  ].slice(0, 7)

  const unitChoices = unit && !UNIT_OPTIONS.includes(unit) ? [unit, ...UNIT_OPTIONS] : UNIT_OPTIONS

  return (
    <div className="food-view">
      {/* Fast Mobile-First Logger Card */}
      <section className="card food-logger-card">
        <div className="food-logger-header">
          <div style={{ display: 'flex', alignItems: 'center', gap: '0.55rem' }}>
            <span className="sport-icon-badge" style={{ width: 34, height: 34 }}>
              <UtensilsCrossed size={17} />
            </span>
            <div>
              <h2 style={{ margin: 0, textTransform: 'none', fontSize: '1.05rem', letterSpacing: '-0.01em', color: 'var(--text)' }}>
                {editingId ? 'Edit Food Entry' : 'Log Food & Fueling'}
              </h2>
              <span className="hint" style={{ margin: 0 }}>
                Recall your prior foods, search Open Food Facts, or type anything quickly.
              </span>
            </div>
          </div>
          {editingId && (
            <button type="button" className="btn-secondary" onClick={() => resetForm(false)}>
              <X size={14} /> Cancel Edit
            </button>
          )}
        </div>

        {/* Hybrid Search & Lookup Box */}
        <div className="food-lookup-box" ref={lookupBoxRef}>
          <div className="food-search-input-wrap">
            <Search size={16} className="food-search-icon" />
            <input
              type="search"
              className="food-search-input"
              placeholder="Search prior foods or look up nutrition (e.g. banana, porridge, gel)…"
              value={searchQuery}
              onFocus={() => setLookupOpen(true)}
              onChange={(e) => {
                setSearchQuery(e.target.value)
                setLookupOpen(true)
              }}
              aria-label="Search prior foods or lookup nutrition"
            />
            {lookupLoading ? (
              <Loader2 size={15} className="icon-spin food-search-right" />
            ) : searchQuery ? (
              <button
                type="button"
                className="food-search-clear"
                aria-label="Clear food search"
                onClick={() => {
                  setSearchQuery('')
                  setLookupOpen(false)
                }}
              >
                <X size={15} />
              </button>
            ) : null}
          </div>

          {lookupOpen && (searchQuery.trim() || lookupResults.prior.length > 0) && (
            <div className="food-lookup-dropdown" role="listbox" aria-label="Food lookup results">
              {lookupResults.prior.length > 0 && (
                <div className="food-lookup-group">
                  <div className="food-lookup-group-title">
                    <History size={12} />
                    <span>Your Prior Foods</span>
                  </div>
                  {lookupResults.prior.map((item, idx) => (
                    <button
                      key={`prior-${idx}-${item.description}`}
                      type="button"
                      className="food-lookup-item"
                      onClick={() => applyFoodTemplate(item, 'prior_recall')}
                    >
                      <div className="food-lookup-item-main">
                        <span className="food-lookup-item-name">{item.description}</span>
                        <span className="food-lookup-item-meta">
                          {item.amount} {item.unit}
                          {item.use_count > 1 ? ` · logged ${item.use_count}×` : ''}
                        </span>
                      </div>
                      {item.carbs_g != null && (
                        <span className="badge-pill mono-num">{item.carbs_g}g carbs</span>
                      )}
                    </button>
                  ))}
                </div>
              )}

              {lookupResults.catalog.length > 0 && (
                <div className="food-lookup-group">
                  <div className="food-lookup-group-title">
                    <Globe size={12} />
                    <span>Nutrition Lookup (Staples &amp; Open Food Facts)</span>
                  </div>
                  {lookupResults.catalog.map((item, idx) => (
                    <button
                      key={`cat-${idx}-${item.description}`}
                      type="button"
                      className="food-lookup-item"
                      onClick={() => applyFoodTemplate(item, item.source)}
                    >
                      <div className="food-lookup-item-main">
                        <span className="food-lookup-item-name">{item.description}</span>
                        <span className="food-lookup-item-meta">
                          {item.amount} {item.unit}
                          {item.calories_kcal != null ? ` · ${Math.round(item.calories_kcal)} kcal` : ''}
                          {item.source === 'open_food_facts' ? ' · Open Food Facts' : ' · Built-in'}
                        </span>
                      </div>
                      {item.carbs_g != null && (
                        <span className="badge-pill mono-num">{item.carbs_g}g carbs</span>
                      )}
                    </button>
                  ))}
                </div>
              )}

              {searchQuery.trim() && !lookupLoading && lookupResults.prior.length === 0 && lookupResults.catalog.length === 0 && (
                <div className="food-lookup-empty">
                  <span>No matches for &ldquo;{searchQuery.trim()}&rdquo;.</span>
                  <button
                    type="button"
                    className="btn-secondary"
                    style={{ padding: '0.28rem 0.65rem', fontSize: '0.78rem' }}
                    onClick={() => {
                      setDescription(searchQuery.trim())
                      setSource('manual')
                      setLookupOpen(false)
                      setSearchQuery('')
                    }}
                  >
                    Use &ldquo;{searchQuery.trim()}&rdquo; as custom food
                  </button>
                </div>
              )}

              {!lookupResults.remote_ok && searchQuery.trim().length >= 2 && (
                <div className="food-lookup-offline-note">
                  Live Open Food Facts lookup unavailable — showing your prior foods &amp; offline staples.
                </div>
              )}
            </div>
          )}
        </div>

        {/* One-Tap Prior Food Recall Chips */}
        {priorFoods.length > 0 && (
          <div className="food-quick-recall">
            <div className="food-section-mini-label">
              <Sparkles size={12} />
              <span>Quick Recall</span>
            </div>
            <div className="food-chip-strip">
              {priorFoods.slice(0, 8).map((item) => (
                <button
                  key={item.description}
                  type="button"
                  className="food-recall-chip"
                  onClick={() => applyFoodTemplate(item, 'prior_recall')}
                >
                  <span>{item.description}</span>
                  {item.carbs_g != null && (
                    <span className="mono-num food-recall-chip-carb">{item.carbs_g}g</span>
                  )}
                </button>
              ))}
            </div>
          </div>
        )}

        {/* Main Entry Form */}
        <form onSubmit={handleSubmit} className="food-form">
          <div className="field">
            <label htmlFor="food-description">What did you eat or drink?</label>
            <input
              id="food-description"
              type="text"
              className="food-input-lg"
              placeholder="e.g. Porridge with berries, Banana, Isotonic gel"
              value={description}
              onChange={(e) => setDescription(e.target.value)}
              required
            />
          </div>

          {/* Amount, Unit, Carbs Row */}
          <div className="food-metrics-row">
            <div className="field">
              <label htmlFor="food-amount">Amount</label>
              <input
                id="food-amount"
                type="number"
                inputMode="decimal"
                step="any"
                min="0"
                className="food-input-lg mono-num"
                placeholder="1"
                value={amount}
                onChange={(e) => {
                  setAmount(e.target.value)
                  setActiveMultiplier(null)
                }}
              />
            </div>

            <div className="field">
              <label htmlFor="food-unit">Unit</label>
              <select
                id="food-unit"
                className="food-input-lg"
                value={unit}
                onChange={(e) => setUnit(e.target.value)}
              >
                {unitChoices.map((u) => (
                  <option key={u} value={u}>
                    {u}
                  </option>
                ))}
              </select>
            </div>

            <div className="field">
              <label htmlFor="food-carbs">
                Carbs (g) <span className="optional">(opt)</span>
              </label>
              <input
                id="food-carbs"
                type="number"
                inputMode="decimal"
                step="any"
                min="0"
                className="food-input-lg mono-num"
                placeholder="e.g. 27"
                value={carbsG}
                onChange={(e) => {
                  setCarbsG(e.target.value)
                  setActiveMultiplier(null)
                }}
              />
            </div>
          </div>

          {/* Quick Portion Scaling Pills */}
          {(portionBase || amount || carbsG) && (
            <div className="food-inline-chips">
              <span className="food-chip-prefix">Portion:</span>
              {PORTION_MULTIPLIERS.map((m) => (
                <button
                  key={m}
                  type="button"
                  className={`filter-pill${activeMultiplier === m ? ' filter-pill--active' : ''}`}
                  onClick={() => handleApplyMultiplier(m)}
                >
                  {m}×
                </button>
              ))}
            </div>
          )}

          {/* Meal Context Chips */}
          <div className="field">
            <label>Context</label>
            <div className="food-chip-strip">
              {MEAL_CONTEXTS.map((ctx) => (
                <button
                  key={ctx.value}
                  type="button"
                  className={`filter-pill${mealContext === ctx.value ? ' filter-pill--active' : ''}`}
                  onClick={() => setMealContext(ctx.value)}
                >
                  {ctx.label}
                </button>
              ))}
            </div>
          </div>

          {/* Time Picker + Quick Chips */}
          <div className="field">
            <label htmlFor="food-time">
              <Clock size={12} style={{ verticalAlign: '-2px', marginRight: 4 }} />
              Time
            </label>
            <div className="food-time-row">
              <input
                id="food-time"
                type="datetime-local"
                className="food-input-lg mono-num"
                value={loggedAtLocal}
                onChange={(e) => setLoggedAtLocal(e.target.value)}
                required
              />
              <div className="food-time-chips">
                <button type="button" className="filter-pill" onClick={() => setRelativeTime(0)}>
                  Now
                </button>
                <button type="button" className="filter-pill" onClick={() => setRelativeTime(-15)}>
                  -15m
                </button>
                <button type="button" className="filter-pill" onClick={() => setRelativeTime(-30)}>
                  -30m
                </button>
                <button type="button" className="filter-pill" onClick={() => setRelativeTime(-60)}>
                  -1h
                </button>
              </div>
            </div>
          </div>

          {/* Location Input + GPS Button + Recent Location Chips */}
          <div className="field">
            <label htmlFor="food-location">
              <MapPin size={12} style={{ verticalAlign: '-2px', marginRight: 4 }} />
              Location <span className="optional">(optional)</span>
            </label>
            <div className="food-location-row">
              <input
                id="food-location"
                type="text"
                className="food-input-lg"
                placeholder="e.g. Home, Keswick Café, Trailhead"
                value={locationLabel}
                onChange={(e) => {
                  setLocationLabel(e.target.value)
                  if (!e.target.value.trim()) {
                    setLatitude(null)
                    setLongitude(null)
                  }
                }}
              />
              <button
                type="button"
                className="btn-secondary food-gps-btn"
                onClick={handleUseGps}
                disabled={locating}
              >
                {locating ? <Loader2 size={15} className="icon-spin" /> : <LocateFixed size={15} />}
                <span>{locating ? 'Locating…' : 'Use GPS'}</span>
              </button>
            </div>
            {latitude != null && longitude != null && (
              <span className="hint mono-num" style={{ margin: '0.15rem 0 0' }}>
                GPS pinned: {latitude.toFixed(4)}, {longitude.toFixed(4)}
              </span>
            )}
            <div className="food-chip-strip" style={{ marginTop: '0.35rem' }}>
              {mergedLocationChips.map((loc) => (
                <button
                  key={loc.label}
                  type="button"
                  className={`filter-pill${locationLabel.toLowerCase() === loc.label.toLowerCase() ? ' filter-pill--active' : ''}`}
                  onClick={() => {
                    setLocationLabel(loc.label)
                    setLatitude(loc.lat)
                    setLongitude(loc.lon)
                  }}
                >
                  <MapPin size={11} />
                  <span>{loc.label}</span>
                </button>
              ))}
            </div>
          </div>

          {/* Collapsible Protein / Fat / Calories / Notes */}
          <div>
            <button
              type="button"
              className="btn-ghost"
              style={{ padding: '0.3rem 0.55rem', fontSize: '0.8rem' }}
              onClick={() => setShowMoreMacros((v) => !v)}
            >
              {showMoreMacros ? <ChevronUp size={14} /> : <ChevronDown size={14} />}
              <span>{showMoreMacros ? 'Hide extra macros & notes' : 'Add protein, fat, calories or notes'}</span>
            </button>

            {showMoreMacros && (
              <div className="food-extra-macros">
                <div className="food-metrics-row">
                  <div className="field">
                    <label htmlFor="food-protein">Protein (g)</label>
                    <input
                      id="food-protein"
                      type="number"
                      inputMode="decimal"
                      step="any"
                      min="0"
                      className="food-input-lg mono-num"
                      placeholder="0"
                      value={proteinG}
                      onChange={(e) => setProteinG(e.target.value)}
                    />
                  </div>
                  <div className="field">
                    <label htmlFor="food-fat">Fat (g)</label>
                    <input
                      id="food-fat"
                      type="number"
                      inputMode="decimal"
                      step="any"
                      min="0"
                      className="food-input-lg mono-num"
                      placeholder="0"
                      value={fatG}
                      onChange={(e) => setFatG(e.target.value)}
                    />
                  </div>
                  <div className="field">
                    <label htmlFor="food-kcal">Calories</label>
                    <input
                      id="food-kcal"
                      type="number"
                      inputMode="decimal"
                      step="any"
                      min="0"
                      className="food-input-lg mono-num"
                      placeholder="0"
                      value={caloriesKcal}
                      onChange={(e) => setCaloriesKcal(e.target.value)}
                    />
                  </div>
                </div>

                <div className="field">
                  <label htmlFor="food-notes">Notes</label>
                  <input
                    id="food-notes"
                    type="text"
                    className="food-input-lg"
                    placeholder="e.g. Pre-bolused 10 min early, high-fat meal"
                    value={notes}
                    onChange={(e) => setNotes(e.target.value)}
                  />
                </div>
              </div>
            )}
          </div>

          <button type="submit" className="btn-primary food-submit-btn" disabled={saving}>
            <Plus size={17} />
            <span>{saving ? 'Saving…' : editingId ? 'Update Food Entry' : 'Save Food Entry'}</span>
          </button>
        </form>
      </section>

      {/* Daily Food Diary */}
      <section className="card">
        <div className="food-diary-header">
          <div>
            <h2 style={{ margin: 0 }}>Food Diary — {selectedDate}</h2>
            <span className="hint" style={{ margin: 0 }}>
              {entries.length} {entries.length === 1 ? 'entry' : 'entries'}
              {summary.total_carbs_g > 0 ? ` · ${summary.total_carbs_g}g carbs` : ''}
              {summary.total_calories_kcal > 0 ? ` · ${Math.round(summary.total_calories_kcal)} kcal` : ''}
            </span>
          </div>

          <div className="food-date-nav">
            <button
              type="button"
              className="btn-icon"
              aria-label="Previous day"
              onClick={() => setSelectedDate((d) => shiftDateIso(d, -1))}
            >
              <ChevronLeft size={16} />
            </button>
            <input
              type="date"
              className="mono-num"
              value={selectedDate}
              onChange={(e) => e.target.value && setSelectedDate(e.target.value)}
              style={{ maxWidth: 148, padding: '0.35rem 0.5rem', fontSize: '0.82rem' }}
            />
            <button
              type="button"
              className="btn-icon"
              aria-label="Next day"
              onClick={() => setSelectedDate((d) => shiftDateIso(d, 1))}
            >
              <ChevronRight size={16} />
            </button>
          </div>
        </div>

        {loadingEntries ? (
          <div className="empty" style={{ padding: '1.5rem' }}>
            Loading food log…
          </div>
        ) : entries.length === 0 ? (
          <div className="empty" style={{ padding: '1.5rem' }}>
            No food logged for {selectedDate} yet. Use the form above or tap a quick-recall chip.
          </div>
        ) : (
          <div className="food-entries-list">
            {entries.map((entry) => (
              <article key={entry.id} className="food-entry-row">
                <div className="food-entry-main">
                  <div className="food-entry-title-line">
                    <span className="mono-num food-entry-time">{formatLocalTime(entry.logged_at_utc)}</span>
                    <strong className="food-entry-name">{entry.description}</strong>
                    <span className="badge-pill">{MEAL_CONTEXT_LABELS[entry.meal_context] || entry.meal_context}</span>
                  </div>

                  <div className="food-entry-meta">
                    {entry.amount != null && (
                      <span className="mono-num">
                        {entry.amount} {entry.unit || 'serving'}
                      </span>
                    )}
                    {entry.carbs_g != null && (
                      <span className="mono-num food-entry-carbs">{entry.carbs_g}g carbs</span>
                    )}
                    {entry.calories_kcal != null && (
                      <span className="mono-num">{Math.round(entry.calories_kcal)} kcal</span>
                    )}
                    {entry.location_label && (
                      <span className="food-entry-loc">
                        <MapPin size={12} />
                        <span>{entry.location_label}</span>
                      </span>
                    )}
                  </div>

                  {entry.notes && <p className="food-entry-notes">{entry.notes}</p>}
                </div>

                <div className="food-entry-actions">
                  <button
                    type="button"
                    className="btn-secondary"
                    style={{ padding: '0.32rem 0.6rem', fontSize: '0.76rem' }}
                    title="Log this food again now"
                    onClick={() => handleRelogEntry(entry)}
                  >
                    <RotateCcw size={13} />
                    <span>Again</span>
                  </button>
                  <button
                    type="button"
                    className="btn-icon"
                    aria-label={`Edit ${entry.description}`}
                    title="Edit"
                    onClick={() => handleEditEntry(entry)}
                  >
                    <Pencil size={14} />
                  </button>
                  <button
                    type="button"
                    className="btn-icon"
                    aria-label={`Delete ${entry.description}`}
                    title="Delete"
                    onClick={() => handleDeleteEntry(entry)}
                  >
                    <Trash2 size={14} />
                  </button>
                </div>
              </article>
            ))}
          </div>
        )}
      </section>
    </div>
  )
}
