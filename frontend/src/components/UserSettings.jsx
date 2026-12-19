import { useState, useEffect } from 'react'
import { AlertTriangle, ArrowLeft, Shield, User } from 'lucide-react'
import SystemLogsSection from './SystemLogsSection'
import DexcomSyncModal from './DexcomSyncModal'
import { mmolToDisplay, displayToMmol } from '../utils/glucoseUnits'
import { useToast } from '../context/ToastContext'
import { useConfirm } from '../context/ConfirmContext'

export const DEFAULT_USER_SETTINGS = {
  user_type: 'non_diabetic',
  insulin_type: 'None',
  glucose_unit: 'mmol/L',
  target_low_mmol: 4.0,
  target_high_mmol: 8.0,
  hypo_threshold_mmol: 3.9,
  hyper_threshold_mmol: 12.9,
  pump_brand_model: '',
  cgm_provider: 'none',
  basal_rates: { default: 0.8, exercise: 0.5 },
  carb_ratios: { default: 5 },
  insulin_sensitivity_factor: 2.0,
  correction_threshold: 8.0,
  exercise_correction_factor: 1.5,
  iob_calculation_method: 'exponential',
  insulin_profile: {
    name: 'NovoRapid',
    onsetMins: 15,
    earlyActionMins: 30,
    peakMinHours: 1.0,
    peakMaxHours: 2.0,
    durationMinHours: 3.0,
    durationMaxHours: 5.0,
  },
  garmin_email: null,
  carelink_email: null,
  dexcom_username: null,
  dexcom_region: 'ous',
  auto_fetch_garmin: true,
  max_auto_fetch_days: 30,
  is_admin: false,
  age: '',
  max_hr: '',
  resting_hr: '',
  weight_kg: '',
}

export const INSULIN_TEMPLATES = [
  {
    name: 'NovoRapid (Rapid)',
    profile: {
      name: 'NovoRapid',
      onsetMins: 15,
      earlyActionMins: 30,
      peakMinHours: 1.0,
      peakMaxHours: 2.0,
      durationMinHours: 3.0,
      durationMaxHours: 5.0,
    }
  },
  {
    name: 'Humalog (Rapid)',
    profile: {
      name: 'Humalog',
      onsetMins: 15,
      earlyActionMins: 30,
      peakMinHours: 1.0,
      peakMaxHours: 2.0,
      durationMinHours: 3.0,
      durationMaxHours: 5.0,
    }
  },
  {
    name: 'Fiasp (Ultra-Rapid)',
    profile: {
      name: 'Fiasp',
      onsetMins: 5,
      earlyActionMins: 20,
      peakMinHours: 0.5,
      peakMaxHours: 1.5,
      durationMinHours: 3.0,
      durationMaxHours: 5.0,
    }
  },
  {
    name: 'Apidra (Rapid)',
    profile: {
      name: 'Apidra',
      onsetMins: 15,
      earlyActionMins: 30,
      peakMinHours: 1.0,
      peakMaxHours: 2.0,
      durationMinHours: 3.0,
      durationMaxHours: 5.0,
    }
  },
  {
    name: 'Actrapid (Short-Acting / Regular)',
    profile: {
      name: 'Actrapid',
      onsetMins: 30,
      earlyActionMins: 60,
      peakMinHours: 2.0,
      peakMaxHours: 4.0,
      durationMinHours: 5.0,
      durationMaxHours: 8.0,
    }
  },
  {
    name: 'Humulin S (Short-Acting / Regular)',
    profile: {
      name: 'Humulin S',
      onsetMins: 30,
      earlyActionMins: 60,
      peakMinHours: 2.0,
      peakMaxHours: 4.0,
      durationMinHours: 5.0,
      durationMaxHours: 8.0,
    }
  },
  {
    name: 'Custom (Enter manually)',
    profile: {
      name: 'Custom',
      onsetMins: 15,
      earlyActionMins: 30,
      peakMinHours: 1.0,
      peakMaxHours: 2.0,
      durationMinHours: 3.0,
      durationMaxHours: 5.0,
    }
  }
]

const getMatchingTemplateName = (profile) => {
  if (!profile) return 'Custom'
  const match = INSULIN_TEMPLATES.find(t => 
    t.profile.name === profile.name &&
    t.profile.onsetMins === profile.onsetMins &&
    t.profile.earlyActionMins === profile.earlyActionMins &&
    t.profile.peakMinHours === profile.peakMinHours &&
    t.profile.peakMaxHours === profile.peakMaxHours &&
    t.profile.durationMinHours === profile.durationMinHours &&
    t.profile.durationMaxHours === profile.durationMaxHours
  )
  return match ? match.profile.name : 'Custom'
}

function num(v, dec) {
  return Number.isFinite(v) ? v.toFixed(dec) : '–'
}

function FieldRow({ label, hint, children }) {
  return (
    <div className="setup-field-row">
      <div className="setup-field-label">
        <span>{label}</span>
        {hint && <span className="setup-field-hint">{hint}</span>}
      </div>
      <div className="setup-field-inputs">{children}</div>
    </div>
  )
}

export default function UserSettings({
  userSettings,
  onSave,
  isRegistration,
  onBack,
  onDeleteAccount,
  apiFetch,
  initialTab = 'clinical',
  garminSessionExpired = false,
  autoOpenGarminReconnect = false,
  onGarminReconnected,
}) {
  const [form, setForm] = useState(() => {
    if (userSettings && userSettings.updated_at) {
      let userType = userSettings.user_type
      if (!userType) {
        if (userSettings.insulin_type === 'ClosedLoopPump') userType = 'diabetic_closed_loop'
        else if (userSettings.insulin_type === 'Pump') userType = 'diabetic_pump'
        else if (userSettings.insulin_type === 'MDI') userType = 'diabetic_mdi'
        else userType = 'non_diabetic'
      }
      // Pre-populate with backend data, filling missing defaults
      return {
        user_type: userType,
        insulin_type: userSettings.insulin_type || 'None',
        glucose_unit: userSettings.glucose_unit || 'mmol/L',
        target_low_mmol: userSettings.target_low_mmol ?? 4.0,
        target_high_mmol: userSettings.target_high_mmol ?? 8.0,
        hypo_threshold_mmol: userSettings.hypo_threshold_mmol ?? 3.9,
        hyper_threshold_mmol: userSettings.hyper_threshold_mmol ?? 12.9,
        pump_brand_model: userSettings.pump_brand_model || '',
        cgm_provider: userSettings.cgm_provider || 'none',
        basal_rates: userSettings.basal_rates || { ...DEFAULT_USER_SETTINGS.basal_rates },
        carb_ratios: userSettings.carb_ratios || { ...DEFAULT_USER_SETTINGS.carb_ratios },
        insulin_sensitivity_factor: userSettings.insulin_sensitivity_factor ?? DEFAULT_USER_SETTINGS.insulin_sensitivity_factor,
        correction_threshold: userSettings.correction_threshold ?? DEFAULT_USER_SETTINGS.correction_threshold,
        exercise_correction_factor: userSettings.exercise_correction_factor ?? DEFAULT_USER_SETTINGS.exercise_correction_factor,
        iob_calculation_method: userSettings.iob_calculation_method || DEFAULT_USER_SETTINGS.iob_calculation_method,
        insulin_profile: userSettings.insulin_profile || { ...DEFAULT_USER_SETTINGS.insulin_profile },
        garmin_email: userSettings.garmin_email || null,
        carelink_email: userSettings.carelink_email || null,
        dexcom_username: userSettings.dexcom_username || null,
        dexcom_region: userSettings.dexcom_region || 'ous',
        auto_fetch_garmin: userSettings.auto_fetch_garmin !== undefined ? Boolean(userSettings.auto_fetch_garmin) : DEFAULT_USER_SETTINGS.auto_fetch_garmin,
        max_auto_fetch_days: userSettings.max_auto_fetch_days !== undefined ? Number(userSettings.max_auto_fetch_days) : DEFAULT_USER_SETTINGS.max_auto_fetch_days,
        is_admin: Boolean(userSettings.is_admin),
      }
    }
    return { ...DEFAULT_USER_SETTINGS }
  })
  
  const toast = useToast()
  const confirm = useConfirm()
  const [saving, setSaving] = useState(false)
  const [error, setError] = useState(null)
  const [saved, setSaved] = useState(false)

  const [deletingAccount, setDeletingAccount] = useState(false)
  const [deleteError, setDeleteError] = useState(null)
  const [activeTab, setActiveTab] = useState(initialTab)

  const handleDeleteAccount = async () => {
    const ok = await confirm({
      title: 'Permanently delete your account?',
      description: 'This permanently erases your profile, connected provider tokens, and all recorded activity and glycemic telemetry. This action cannot be undone.',
      confirmLabel: 'Delete Account',
      tone: 'danger',
    })
    if (!ok) return
    setDeletingAccount(true)
    setDeleteError(null)
    try {
      await onDeleteAccount()
    } catch (err) {
      setDeleteError(err.message || 'Failed to delete account')
      setDeletingAccount(false)
    }
  }

  const handleTemplateChange = (e) => {
    const name = e.target.value
    const template = INSULIN_TEMPLATES.find(t => t.profile.name === name)
    if (template) {
      updateRoot('insulin_profile', { ...template.profile })
    }
  }

  const updateRoot = (key, val) => {
    setSaved(false)
    setForm(prev => ({ ...prev, [key]: val }))
  }

  const updateNested = (parentKey, childKey, rawVal) => {
    const val = childKey === 'name' ? rawVal : Number(rawVal)
    setSaved(false)
    setForm(prev => {
      const parentObj = { ...(prev[parentKey] || {}) }
      parentObj[childKey] = val
      
      // Keep range relationships sane in real-time for insulin profile
      if (parentKey === 'insulin_profile') {
        if (childKey === 'peakMinHours' && parentObj.peakMinHours >= parentObj.peakMaxHours) {
          parentObj.peakMaxHours = Math.round((parentObj.peakMinHours + 0.5) * 10) / 10
        }
        if (childKey === 'peakMaxHours' && parentObj.peakMaxHours <= parentObj.peakMinHours) {
          parentObj.peakMinHours = Math.round((parentObj.peakMaxHours - 0.5) * 10) / 10
        }
        if (childKey === 'durationMinHours' && parentObj.durationMinHours >= parentObj.durationMaxHours) {
          parentObj.durationMaxHours = Math.round((parentObj.durationMinHours + 0.5) * 10) / 10
        }
        if (childKey === 'durationMaxHours' && parentObj.durationMaxHours <= parentObj.durationMinHours) {
          parentObj.durationMinHours = Math.round((parentObj.durationMaxHours - 0.5) * 10) / 10
        }
      }
      return { ...prev, [parentKey]: parentObj }
    })
  }

  const handleSave = async () => {
    setError(null)
    setSaved(false)

    // Client-side physiological bounds validation
    const parseOptNum = (val) => (val === '' || val === null || val === undefined ? null : Number(val))
    const ageVal = parseOptNum(form.age)
    const maxHrVal = parseOptNum(form.max_hr)
    const restHrVal = parseOptNum(form.resting_hr)
    const weightVal = parseOptNum(form.weight_kg)

    if (ageVal !== null && (!Number.isInteger(ageVal) || ageVal < 5 || ageVal > 110)) {
      setError('Age must be a whole number between 5 and 110 years.')
      return
    }
    if (maxHrVal !== null && (!Number.isInteger(maxHrVal) || maxHrVal < 100 || maxHrVal > 230)) {
      setError('Max Heart Rate must be a whole number between 100 and 230 bpm.')
      return
    }
    if (restHrVal !== null && (!Number.isInteger(restHrVal) || restHrVal < 30 || restHrVal > 120)) {
      setError('Resting Heart Rate must be a whole number between 30 and 120 bpm.')
      return
    }
    if (weightVal !== null && (!Number.isFinite(weightVal) || weightVal < 15 || weightVal > 300)) {
      setError('Body Weight must be between 15 and 300 kg.')
      return
    }
    const effectiveMaxHr = maxHrVal ?? (ageVal !== null ? Math.round(208 - 0.7 * ageVal) : 175)
    if (restHrVal !== null && effectiveMaxHr - restHrVal < 20) {
      setError(`Resting Heart Rate (${restHrVal} bpm) must be at least 20 bpm below Max Heart Rate (${effectiveMaxHr} bpm).`)
      return
    }

    setSaving(true)
    try {
      await onSave({
        ...form,
        age: ageVal,
        max_hr: maxHrVal,
        resting_hr: restHrVal,
        weight_kg: weightVal,
      })
      setSaved(true)
    } catch (err) {
      setError(err.message || 'Failed to save settings')
    } finally {
      setSaving(false)
    }
  }

  const isGarminExpired = Boolean(
    garminSessionExpired || userSettings?.garmin_session_expired || userSettings?.garmin_session_status === 'expired',
  )
  const [garminEmailInput, setGarminEmailInput] = useState(() => form.garmin_email || '')
  const [garminPasswordInput, setGarminPasswordInput] = useState('')
  const [garminMfaCode, setGarminMfaCode] = useState('')
  const [garminStatus, setGarminStatus] = useState(() => {
    if (!form.garmin_email) return 'idle'
    if (autoOpenGarminReconnect) return 'reconnecting'
    if (isGarminExpired) return 'expired'
    return 'connected'
  })
  const [garminError, setGarminError] = useState(null)

  const [carelinkFile, setCarelinkFile] = useState(null)
  const [carelinkStatus, setCarelinkStatus] = useState(() => form.carelink_email ? 'connected' : 'idle')
  const [carelinkError, setCarelinkError] = useState(null)
  const [uploadingCarelink, setUploadingCarelink] = useState(false)

  useEffect(() => {
    if (!form.garmin_email) {
      setGarminStatus('idle')
      return
    }
    setGarminEmailInput((prev) => prev || form.garmin_email)
    setGarminStatus((curr) => {
      if (curr === 'connecting' || curr === 'mfa_required' || curr === 'reconnecting') return curr
      if (autoOpenGarminReconnect) return 'reconnecting'
      return isGarminExpired ? 'expired' : 'connected'
    })
  }, [form.garmin_email, isGarminExpired, autoOpenGarminReconnect])

  useEffect(() => {
    if (form.carelink_email) {
      setCarelinkStatus('connected')
    } else {
      setCarelinkStatus('idle')
    }
  }, [form.carelink_email])

  const handleCarelinkUpload = async (e) => {
    e.preventDefault()
    if (!carelinkFile) return
    setUploadingCarelink(true)
    setCarelinkError(null)
    const formData = new FormData()
    formData.append('file', carelinkFile)
    try {
      const res = await apiFetch('/api/carelink/upload-token', {
        method: 'POST',
        body: formData,
      })
      const payload = await res.json().catch(() => ({}))
      if (!res.ok) throw new Error(payload.detail || 'Upload failed')

      setCarelinkStatus('connected')
      updateRoot('carelink_email', payload.username)
      toast.success('Connected to CareLink', `Signed in as ${payload.username}`)
    } catch (err) {
      setCarelinkStatus('error')
      setCarelinkError(err.message)
    } finally {
      setUploadingCarelink(false)
    }
  }

  const handleCarelinkDisconnect = async () => {
    const ok = await confirm({
      title: 'Disconnect Medtronic CareLink?',
      description: 'This deletes your stored CareLink session tokens. Existing imported data remains intact.',
      confirmLabel: 'Disconnect CareLink',
      tone: 'danger',
    })
    if (!ok) return
    try {
      const updatedSettings = { ...form, carelink_email: null }
      const res = await apiFetch('/api/user/settings', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(updatedSettings),
      })
      if (!res.ok) throw new Error('Failed to disconnect settings')
      setCarelinkStatus('idle')
      setCarelinkFile(null)
      updateRoot('carelink_email', null)
      toast.info('Disconnected from CareLink')
    } catch (err) {
      toast.error('Disconnect failed', err.message)
    }
  }

  const handleGarminConnect = async (e) => {
    e.preventDefault()
    if (!garminEmailInput || !garminPasswordInput) return
    setGarminStatus('connecting')
    setGarminError(null)
    try {
      const res = await apiFetch('/api/garmin/login', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ email: garminEmailInput, password: garminPasswordInput })
      })
      const payload = await res.json().catch(() => ({}))
      if (!res.ok) throw new Error(payload.detail || 'Connection failed')

      if (payload.status === 'mfa_required') {
        setGarminStatus('mfa_required')
      } else {
        setGarminStatus('connected')
        setGarminPasswordInput('')
        setGarminMfaCode('')
        updateRoot('garmin_email', garminEmailInput)
        onGarminReconnected?.()
        toast.success('Connected to Garmin Connect', 'Fresh session established.')
      }
    } catch (err) {
      setGarminStatus(form.garmin_email ? 'reconnecting' : 'error')
      setGarminError(err.message)
    }
  }

  const handleGarminMfaSubmit = async (e) => {
    e.preventDefault()
    if (!garminMfaCode) return
    setGarminStatus('connecting')
    setGarminError(null)
    try {
      const res = await apiFetch('/api/garmin/login', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ email: garminEmailInput, mfa_code: garminMfaCode })
      })
      const payload = await res.json().catch(() => ({}))
      if (!res.ok) throw new Error(payload.detail || 'MFA validation failed')

      setGarminStatus('connected')
      setGarminPasswordInput('')
      setGarminMfaCode('')
      updateRoot('garmin_email', garminEmailInput)
      onGarminReconnected?.()
      toast.success('Connected to Garmin Connect', 'Two-factor session established.')
    } catch (err) {
      setGarminStatus('mfa_required')
      setGarminError(err.message)
    }
  }

  const handleGarminDisconnect = async () => {
    const ok = await confirm({
      title: 'Disconnect Garmin Connect?',
      description: 'This deletes your cached Garmin OAuth tokens. Previously imported activities remain in your library.',
      confirmLabel: 'Disconnect Garmin',
      tone: 'danger',
    })
    if (!ok) return
    try {
      const updatedSettings = { ...form, garmin_email: null }
      const res = await apiFetch('/api/user/settings', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(updatedSettings),
      })
      if (!res.ok) throw new Error('Failed to disconnect settings')
      setGarminStatus('idle')
      setGarminEmailInput('')
      setGarminPasswordInput('')
      setGarminMfaCode('')
      updateRoot('garmin_email', null)
      onGarminReconnected?.()
      toast.info('Disconnected from Garmin Connect')
    } catch (err) {
      toast.error('Disconnect failed', err.message)
    }
  }

  // Pharmacokinetic preview metrics
  const profile = form.insulin_profile || DEFAULT_USER_SETTINGS.insulin_profile
  const peakMid = ((profile.peakMinHours || 0) + (profile.peakMaxHours || 0)) / 2
  const durationMid = ((profile.durationMinHours || 0) + (profile.durationMaxHours || 0)) / 2
  const onsetEnd = (profile.onsetMins || 0) / 60 + (profile.earlyActionMins || 0) / 60

  return (
    <div className="insulin-setup">
      <div className="insulin-setup-header">
        {onBack && !isRegistration && (
          <button type="button" className="btn-back" onClick={onBack}>
            <ArrowLeft size={15} />
            <span>Back</span>
          </button>
        )}
        <h2>{isRegistration ? 'Complete Your Profile Registration' : 'Settings'}</h2>
      </div>

      <p className="insulin-setup-description">
        {isRegistration
          ? 'Before using Walkies, please complete your profile. This personalizes glycemic thresholds, insulin decay, and %HRR effort zones.'
          : 'Configure your clinical profile, physiological %HRR parameters, connected providers, and diagnostic logs.'}
      </p>

      <div className="analysis-tabs home-tabs" style={{ justifyContent: 'flex-start' }}>
        <button
          className={`home-tab${activeTab === 'clinical' ? ' home-tab--active' : ''}`}
          onClick={() => setActiveTab('clinical')}
          type="button"
        >
          Clinical &amp; Physiology
        </button>
        <button
          className={`home-tab${activeTab === 'garmin' ? ' home-tab--active' : ''}`}
          onClick={() => setActiveTab('garmin')}
          type="button"
        >
          Garmin Sync
        </button>
        <button
          className={`home-tab${activeTab === 'carelink' ? ' home-tab--active' : ''}`}
          onClick={() => setActiveTab('carelink')}
          type="button"
        >
          CareLink Sync
        </button>
        <button
          className={`home-tab${activeTab === 'dexcom' ? ' home-tab--active' : ''}`}
          onClick={() => setActiveTab('dexcom')}
          type="button"
        >
          Dexcom Sync
        </button>
        <button
          className={`home-tab${activeTab === 'logs' ? ' home-tab--active' : ''}`}
          onClick={() => setActiveTab('logs')}
          type="button"
        >
          System Logs
        </button>
      </div>

      <div className="card insulin-setup-card">
        {activeTab === 'clinical' && (
          <>
        <FieldRow label="Account Access Role" hint="Platform diagnostic access level and permissions">
          <div style={{ display: 'flex', alignItems: 'center', gap: '0.65rem', paddingTop: '0.2rem', flexWrap: 'wrap' }}>
            {form.is_admin ? (
              <span
                className="badge-pill"
                style={{
                  padding: '0.24rem 0.65rem',
                  fontSize: '0.8rem',
                  background: 'var(--status-info-bg)',
                  color: 'var(--status-info)',
                  borderColor: 'var(--status-info-border)',
                }}
              >
                <Shield size={13} />
                <span>Administrator</span>
              </span>
            ) : (
              <span className="badge-pill" style={{ padding: '0.24rem 0.65rem', fontSize: '0.8rem' }}>
                <User size={13} />
                <span>Standard User</span>
              </span>
            )}
            <span style={{ fontSize: '0.8rem', color: 'var(--text-muted)' }}>
              {form.is_admin
                ? 'Full cross-tenant diagnostic console and platform maintenance privileges'
                : 'Diagnostic logs are strictly isolated to your account'}
            </span>
          </div>
        </FieldRow>

        <FieldRow label="User Profile & Therapy Regimen" hint="Select your diabetic or metabolic regimen">
          <select
            className="setup-text-input"
            value={form.user_type}
            onChange={(e) => {
              const ut = e.target.value
              let it = 'None'
              if (ut === 'diabetic_closed_loop') it = 'ClosedLoopPump'
              else if (ut === 'diabetic_pump') it = 'Pump'
              else if (ut === 'diabetic_mdi') it = 'MDI'
              setSaved(false)
              setForm(prev => ({ ...prev, user_type: ut, insulin_type: it }))
            }}
            style={{ maxWidth: '380px', padding: '0.45rem' }}
          >
            <option value="diabetic_closed_loop">Diabetic — Automated Closed-Loop Pump (780G / Control-IQ / Omnipod 5)</option>
            <option value="diabetic_pump">Diabetic — Standard Insulin Pump</option>
            <option value="diabetic_mdi">Diabetic — Multiple Daily Injections (MDI / Basal-Bolus)</option>
            <option value="diabetic_lifestyle">Diabetic — Non-Insulin / Oral Meds / Lifestyle</option>
            <option value="non_diabetic_cgm">Non-Diabetic with CGM</option>
            <option value="non_diabetic">Non-Diabetic without CGM</option>
          </select>
        </FieldRow>

        <FieldRow label="Preferred Glucose Display Unit" hint="All charts, stats, slopes, and thresholds adapt to this unit">
          <select
            className="setup-text-input"
            value={form.glucose_unit || 'mmol/L'}
            onChange={(e) => updateRoot('glucose_unit', e.target.value)}
            style={{ maxWidth: '220px', padding: '0.45rem' }}
          >
            <option value="mmol/L">mmol/L (International Standard)</option>
            <option value="mg/dL">mg/dL (US / Mass Standard)</option>
          </select>
        </FieldRow>

        {form.user_type !== 'non_diabetic' && (
          <>
            <FieldRow label={`Target Glucose Range (${form.glucose_unit})`} hint="Clinical range used for Time in Range (TIR) calculations">
              <div className="setup-range-row">
                <span className="setup-range-label">Low</span>
                <input
                  type="number"
                  className="setup-text-input"
                  style={{ width: '90px' }}
                  step={form.glucose_unit === 'mg/dL' ? '1' : '0.1'}
                  value={mmolToDisplay(form.target_low_mmol, form.glucose_unit)}
                  onChange={(e) => updateRoot('target_low_mmol', displayToMmol(e.target.value, form.glucose_unit))}
                />
                <span className="setup-range-label">High</span>
                <input
                  type="number"
                  className="setup-text-input"
                  style={{ width: '90px' }}
                  step={form.glucose_unit === 'mg/dL' ? '1' : '0.1'}
                  value={mmolToDisplay(form.target_high_mmol, form.glucose_unit)}
                  onChange={(e) => updateRoot('target_high_mmol', displayToMmol(e.target.value, form.glucose_unit))}
                />
                <span className="setup-value">{form.glucose_unit}</span>
              </div>
            </FieldRow>

            <FieldRow label={`Hypo & Hyper Thresholds (${form.glucose_unit})`} hint="Thresholds for sustained hypoglycemia (≥15m) and hyperglycemia">
              <div className="setup-range-row">
                <span className="setup-range-label">Hypo ≤</span>
                <input
                  type="number"
                  className="setup-text-input"
                  style={{ width: '90px' }}
                  step={form.glucose_unit === 'mg/dL' ? '1' : '0.1'}
                  value={mmolToDisplay(form.hypo_threshold_mmol, form.glucose_unit)}
                  onChange={(e) => updateRoot('hypo_threshold_mmol', displayToMmol(e.target.value, form.glucose_unit))}
                />
                <span className="setup-range-label">Hyper ≥</span>
                <input
                  type="number"
                  className="setup-text-input"
                  style={{ width: '90px' }}
                  step={form.glucose_unit === 'mg/dL' ? '1' : '0.1'}
                  value={mmolToDisplay(form.hyper_threshold_mmol, form.glucose_unit)}
                  onChange={(e) => updateRoot('hyper_threshold_mmol', displayToMmol(e.target.value, form.glucose_unit))}
                />
                <span className="setup-value">{form.glucose_unit}</span>
              </div>
            </FieldRow>
          </>
        )}

        {form.insulin_type === 'None' && (
          <div className="setup-preview" style={{ background: 'var(--status-ok-bg)', borderColor: 'var(--status-ok-border)', color: 'var(--text)' }}>
            <span className="setup-preview-label" style={{ color: 'var(--status-ok)' }}>Non-Insulin Configuration:</span>
            <span>No insulin or pump-specific parameters are required. Click &ldquo;Save Profile&rdquo; to continue.</span>
          </div>
        )}

        {form.insulin_type !== 'None' && (
          <>
            {/* Pump Brand & Model (Pump-only) */}
            {(form.insulin_type === 'Pump' || form.insulin_type === 'ClosedLoopPump') && (
              <>
                <FieldRow label="Pump Brand & Model" hint="e.g. Medtronic 780G, Tandem t:slim X2">
                  <input
                    type="text"
                    className="setup-text-input"
                    value={form.pump_brand_model}
                    onChange={(e) => updateRoot('pump_brand_model', e.target.value)}
                    placeholder="e.g. Medtronic 780G"
                  />
                </FieldRow>

                <FieldRow label="Default Basal Rate" hint="Default basal rate in Units/hour">
                  <div className="setup-slider-row">
                    <input
                      type="number"
                      className="setup-text-input"
                      style={{ width: '100px' }}
                      step="0.05"
                      min="0"
                      value={form.basal_rates.default}
                      onChange={(e) => updateNested('basal_rates', 'default', e.target.value)}
                    />
                    <span className="setup-value">U/h</span>
                  </div>
                </FieldRow>

                <FieldRow label="Exercise Basal Rate" hint="Exercise-adjusted basal rate in Units/hour">
                  <div className="setup-slider-row">
                    <input
                      type="number"
                      className="setup-text-input"
                      style={{ width: '100px' }}
                      step="0.05"
                      min="0"
                      value={form.basal_rates.exercise}
                      onChange={(e) => updateNested('basal_rates', 'exercise', e.target.value)}
                    />
                    <span className="setup-value">U/h</span>
                  </div>
                </FieldRow>
              </>
            )}

            {/* General Diabetic Settings */}
            <FieldRow label="Carb Ratio" hint="Grams of carbs covered by 1 Unit of insulin">
              <div className="setup-slider-row">
                <input
                  type="number"
                  className="setup-text-input"
                  style={{ width: '100px' }}
                  step="0.5"
                  min="0.1"
                  value={form.carb_ratios.default}
                  onChange={(e) => updateNested('carb_ratios', 'default', e.target.value)}
                />
                <span className="setup-value">g/U</span>
              </div>
            </FieldRow>

            <FieldRow label="Insulin Sensitivity Factor (ISF)" hint="BG drop expected from 1 Unit of insulin">
              <div className="setup-slider-row">
                <input
                  type="number"
                  className="setup-text-input"
                  style={{ width: '100px' }}
                  step={form.glucose_unit === 'mg/dL' ? '1' : '0.1'}
                  min="0.1"
                  value={mmolToDisplay(form.insulin_sensitivity_factor, form.glucose_unit)}
                  onChange={(e) => updateRoot('insulin_sensitivity_factor', displayToMmol(e.target.value, form.glucose_unit))}
                />
                <span className="setup-value">{form.glucose_unit} per U</span>
              </div>
            </FieldRow>

            <FieldRow label="Correction Target Threshold" hint="Target blood glucose value to correct down to">
              <div className="setup-slider-row">
                <input
                  type="number"
                  className="setup-text-input"
                  style={{ width: '100px' }}
                  step={form.glucose_unit === 'mg/dL' ? '1' : '0.1'}
                  min="3.0"
                  value={mmolToDisplay(form.correction_threshold, form.glucose_unit)}
                  onChange={(e) => updateRoot('correction_threshold', displayToMmol(e.target.value, form.glucose_unit))}
                />
                <span className="setup-value">{form.glucose_unit}</span>
              </div>
            </FieldRow>

            <FieldRow label="Exercise Correction Factor" hint="Multiplier to reduce insulin action during exercise">
              <div className="setup-slider-row">
                <input
                  type="range"
                  min="1.0"
                  max="2.5"
                  step="0.1"
                  value={form.exercise_correction_factor}
                  onChange={(e) => updateRoot('exercise_correction_factor', e.target.value)}
                />
                <span className="setup-value">{num(form.exercise_correction_factor, 1)}x</span>
              </div>
            </FieldRow>

            <FieldRow label="Insulin-On-Board Method" hint="Pharmacokinetic decay calculation model">
              <select
                className="setup-text-input"
                value={form.iob_calculation_method}
                onChange={(e) => updateRoot('iob_calculation_method', e.target.value)}
                style={{ maxWidth: '280px', padding: '0.45rem' }}
              >
                <option value="exponential">Exponential (DIA Peak-aligned)</option>
                <option value="linear">Linear Decay (Straight Line)</option>
              </select>
            </FieldRow>

            {/* Rapid Acting Insulin PK Setup */}
            <h3 style={{ fontSize: '0.85rem', textTransform: 'uppercase', color: 'var(--text-faint)', borderBottom: '1px solid var(--border-muted)', paddingBottom: '0.3rem', marginTop: '1rem', marginBottom: '0.75rem' }}>
              Rapid-Acting Insulin Profile
            </h3>

            <FieldRow label="Select Insulin Template" hint="Select a predefined profile or custom">
              <select
                className="setup-text-input"
                value={getMatchingTemplateName(form.insulin_profile)}
                onChange={handleTemplateChange}
                style={{ maxWidth: '280px', padding: '0.45rem' }}
              >
                {INSULIN_TEMPLATES.map(t => (
                  <option key={t.profile.name} value={t.profile.name}>
                    {t.name}
                  </option>
                ))}
              </select>
            </FieldRow>

            <FieldRow label="Insulin Name" hint="e.g. NovoRapid, Humalog, Fiasp">
              <input
                type="text"
                className="setup-text-input"
                value={profile.name}
                maxLength={40}
                onChange={(e) => updateNested('insulin_profile', 'name', e.target.value)}
              />
            </FieldRow>

            <FieldRow label="Onset time" hint="Minutes before insulin begins acting">
              <div className="setup-slider-row">
                <input
                  type="range"
                  min={1}
                  max={60}
                  step={1}
                  value={profile.onsetMins}
                  onChange={(e) => updateNested('insulin_profile', 'onsetMins', e.target.value)}
                />
                <span className="setup-value">{profile.onsetMins} min</span>
              </div>
            </FieldRow>

            <FieldRow label="Early action time" hint="Minutes from onset to main action phase">
              <div className="setup-slider-row">
                <input
                  type="range"
                  min={10}
                  max={90}
                  step={5}
                  value={profile.earlyActionMins}
                  onChange={(e) => updateNested('insulin_profile', 'earlyActionMins', e.target.value)}
                />
                <span className="setup-value">{profile.earlyActionMins} min</span>
              </div>
            </FieldRow>

            <FieldRow label="Peak action window" hint="Hours when insulin effect is at maximum">
              <div className="setup-range-row">
                <span className="setup-range-label">From</span>
                <input
                  type="range"
                  min={0.5}
                  max={4}
                  step={0.25}
                  value={profile.peakMinHours}
                  onChange={(e) => updateNested('insulin_profile', 'peakMinHours', e.target.value)}
                />
                <span className="setup-value">{num(profile.peakMinHours, 2)} h</span>
                <span className="setup-range-label">to</span>
                <input
                  type="range"
                  min={0.75}
                  max={5}
                  step={0.25}
                  value={profile.peakMaxHours}
                  onChange={(e) => updateNested('insulin_profile', 'peakMaxHours', e.target.value)}
                />
                <span className="setup-value">{num(profile.peakMaxHours, 2)} h</span>
              </div>
            </FieldRow>

            <FieldRow label="Total duration range" hint="Hours for full insulin action clearance">
              <div className="setup-range-row">
                <span className="setup-range-label">From</span>
                <input
                  type="range"
                  min={1}
                  max={8}
                  step={0.5}
                  value={profile.durationMinHours}
                  onChange={(e) => updateNested('insulin_profile', 'durationMinHours', e.target.value)}
                />
                <span className="setup-value">{num(profile.durationMinHours, 1)} h</span>
                <span className="setup-range-label">to</span>
                <input
                  type="range"
                  min={1.5}
                  max={10}
                  step={0.5}
                  value={profile.durationMaxHours}
                  onChange={(e) => updateNested('insulin_profile', 'durationMaxHours', e.target.value)}
                />
                <span className="setup-value">{num(profile.durationMaxHours, 1)} h</span>
              </div>
            </FieldRow>

            <div className="setup-preview">
              <span className="setup-preview-label">Active PK Profile:</span>
              <span>
                {profile.name} · onset {profile.onsetMins} min · early action {profile.earlyActionMins} min ·
                peak {num(peakMid, 2)} h · duration {num(durationMid, 1)} h ·
                action starts at {num(onsetEnd, 2)} h
              </span>
            </div>
          </>
        )}

        {/* Physiological Profile Section (%HRR Zones & Weight-Based Recovery) */}
        <h3 className="setup-section-title" style={{ marginTop: '1.5rem' }}>
          Physiological Profile (Heart Rate Reserve Zones &amp; Recovery)
        </h3>
        <p className="hint" style={{ marginBottom: '0.85rem' }}>
          Used to compute personalized ACSM Karvonen %HRR intensity zones (Light &lt;40%, Moderate 40–59%, Vigorous ≥60%) and weight-based recovery carbohydrate guidance (Scott et al., 2021). Saving changes recalculates activity analytics automatically.
        </p>

        <FieldRow
          label="Age (years)"
          hint="Optional (5–110). Used for Tanaka HRmax estimate (208 − 0.7 × age) if Max HR is blank."
        >
          <input
            type="number"
            className="setup-text-input"
            min={5}
            max={110}
            step={1}
            placeholder="e.g. 38"
            value={form.age ?? ''}
            onChange={(e) => updateRoot('age', e.target.value)}
            style={{ maxWidth: '160px' }}
          />
        </FieldRow>

        <FieldRow
          label="Max Heart Rate (bpm)"
          hint="Optional (100–230). Observed peak HR takes precedence over age-estimated HRmax."
        >
          <input
            type="number"
            className="setup-text-input"
            min={100}
            max={230}
            step={1}
            placeholder="e.g. 185"
            value={form.max_hr ?? ''}
            onChange={(e) => updateRoot('max_hr', e.target.value)}
            style={{ maxWidth: '160px' }}
          />
        </FieldRow>

        <FieldRow
          label="Resting Heart Rate Override (bpm)"
          hint="Optional (30–120). Leave blank to automatically use your recent Garmin daily wellness resting HR."
        >
          <input
            type="number"
            className="setup-text-input"
            min={30}
            max={120}
            step={1}
            placeholder="Auto from Garmin"
            value={form.resting_hr ?? ''}
            onChange={(e) => updateRoot('resting_hr', e.target.value)}
            style={{ maxWidth: '160px' }}
          />
        </FieldRow>

        <FieldRow
          label="Body Weight (kg)"
          hint="Optional (15–300). Calculates concrete gram targets for post-exercise recovery (0.4 g/kg bedtime snack)."
        >
          <input
            type="number"
            className="setup-text-input"
            min={15}
            max={300}
            step={0.5}
            placeholder="e.g. 75"
            value={form.weight_kg ?? ''}
            onChange={(e) => updateRoot('weight_kg', e.target.value)}
            style={{ maxWidth: '160px' }}
          />
        </FieldRow>

        {/* Garmin Connect Sync Section */}
            {/* Form Action buttons */}
            <div className="setup-actions">
              <button className="btn-primary" onClick={handleSave} disabled={saving}>
                {saving ? 'Saving...' : 'Save Profile'}
              </button>
              {saved && <span className="msg-ok">Profile saved successfully.</span>}
            </div>

            {/* Danger Zone */}
            {!isRegistration && (
              <div style={{ marginTop: '3rem', paddingTop: '2rem', borderTop: '1px solid rgba(190, 47, 47, 0.25)' }}>
                <h3 style={{ color: '#be2f2f', fontSize: '1.05rem', fontWeight: 700, marginBottom: '0.5rem', textTransform: 'none', letterSpacing: 'normal' }}>Danger Zone</h3>
                <p className="hint" style={{ marginBottom: '1.2rem', color: 'var(--text-muted)' }}>
                  Permanently delete your account, clinical configurations, and all uploaded activity/CGM telemetry data. This action is irreversible.
                </p>
                <button
                  className="btn-danger"
                  type="button"
                  onClick={handleDeleteAccount}
                  disabled={deletingAccount}
                >
                  {deletingAccount ? 'Deleting Account...' : 'Delete My Account & Data'}
                </button>
                {deleteError && <p className="msg-error" style={{ marginTop: '0.75rem', color: '#be2f2f' }}>{deleteError}</p>}
              </div>
            )}
          </>
        )}

        {activeTab === 'garmin' && (
          <div style={{ padding: '0.5rem 0' }}>
            <p className="hint" style={{ marginBottom: '1.5rem' }}>
              Link your Garmin account to automatically sync all recorded exercise activities (walks, hikes, runs, rides, strength, HIIT, indoor sessions) and 15-minute intraday wellness epochs. Credentials are only used in-memory during sync setup and never stored in the database.
            </p>

            {garminStatus === 'connected' ? (
              <div
                className="setup-preview"
                style={{
                  display: 'flex',
                  justifyContent: 'space-between',
                  alignItems: 'center',
                  flexWrap: 'wrap',
                  gap: '0.75rem',
                  margin: '0.5rem 0 1.5rem',
                  padding: '0.85rem 1.1rem',
                  background: 'var(--status-ok-bg)',
                  borderColor: 'var(--status-ok-border)',
                }}
              >
                <div style={{ display: 'flex', flexDirection: 'column', gap: '0.15rem' }}>
                  <span className="setup-preview-label" style={{ color: 'var(--status-ok)' }}>Connected</span>
                  <span style={{ fontSize: '0.9rem', color: 'var(--text)' }}>
                    Account: <strong>{form.garmin_email}</strong>
                  </span>
                </div>
                <div style={{ display: 'flex', gap: '0.5rem', flexWrap: 'wrap' }}>
                  <button
                    className="btn-secondary"
                    type="button"
                    onClick={() => {
                      setGarminEmailInput(form.garmin_email || '')
                      setGarminPasswordInput('')
                      setGarminError(null)
                      setGarminStatus('reconnecting')
                    }}
                  >
                    Reconnect
                  </button>
                  <button className="btn-danger" type="button" onClick={handleGarminDisconnect}>
                    Disconnect Account
                  </button>
                </div>
              </div>
            ) : garminStatus === 'expired' ? (
              <div
                style={{
                  display: 'flex',
                  justifyContent: 'space-between',
                  alignItems: 'center',
                  flexWrap: 'wrap',
                  gap: '0.85rem',
                  margin: '0.5rem 0 1.5rem',
                  padding: '0.95rem 1.15rem',
                  borderRadius: 'var(--radius-lg)',
                  background: 'var(--status-warn-bg)',
                  border: '1px solid var(--status-warn-border)',
                }}
              >
                <div style={{ display: 'flex', flexDirection: 'column', gap: '0.2rem' }}>
                  <span style={{ fontWeight: 700, fontSize: '0.88rem', color: 'var(--status-warn)', display: 'inline-flex', alignItems: 'center', gap: '0.4rem' }}>
                    <AlertTriangle size={15} />
                    <span>Session Expired</span>
                  </span>
                  <span style={{ fontSize: '0.86rem', color: 'var(--text)' }}>
                    Your Garmin Connect session for <strong>{form.garmin_email}</strong> has expired. Re-enter your credentials to refresh tokens without losing any data.
                  </span>
                </div>
                <div style={{ display: 'flex', gap: '0.5rem', flexWrap: 'wrap' }}>
                  <button
                    className="btn-primary"
                    type="button"
                    onClick={() => {
                      setGarminEmailInput(form.garmin_email || '')
                      setGarminPasswordInput('')
                      setGarminError(null)
                      setGarminStatus('reconnecting')
                    }}
                  >
                    Reconnect Garmin
                  </button>
                  <button className="btn-danger" type="button" onClick={handleGarminDisconnect}>
                    Disconnect
                  </button>
                </div>
              </div>
            ) : (
              <div style={{ marginBottom: '1.5rem' }}>
                {form.garmin_email && garminStatus !== 'mfa_required' && (
                  <div
                    style={{
                      marginBottom: '0.9rem',
                      padding: '0.7rem 0.9rem',
                      borderRadius: 'var(--radius)',
                      background: isGarminExpired ? 'var(--status-warn-bg)' : 'var(--status-info-bg)',
                      border: `1px solid ${isGarminExpired ? 'var(--status-warn-border)' : 'var(--status-info-border)'}`,
                      color: 'var(--text)',
                      fontSize: '0.84rem',
                      display: 'flex',
                      alignItems: 'center',
                      justifyContent: 'space-between',
                      gap: '0.6rem',
                      flexWrap: 'wrap',
                    }}
                  >
                    <span>
                      <strong>{isGarminExpired ? 'Reconnect Expired Session:' : 'Refresh Garmin Session:'}</strong>{' '}
                      Sign in again to replace cached OAuth tokens for <strong>{form.garmin_email}</strong>.
                    </span>
                    <button
                      type="button"
                      className="btn-secondary"
                      style={{ padding: '0.24rem 0.6rem', fontSize: '0.76rem' }}
                      onClick={() => {
                        setGarminError(null)
                        setGarminStatus(isGarminExpired ? 'expired' : 'connected')
                      }}
                    >
                      Cancel
                    </button>
                  </div>
                )}
                {garminStatus === 'mfa_required' ? (
                  <form onSubmit={handleGarminMfaSubmit} style={{ display: 'flex', flexDirection: 'column', gap: '0.8rem', maxWidth: '380px' }}>
                    <div style={{ padding: '0.65rem 0.85rem', background: 'var(--status-info-bg)', border: '1px solid var(--status-info-border)', borderRadius: 'var(--radius)', color: 'var(--status-info)', fontSize: '0.85rem' }}>
                      <strong>Two-Factor Authentication:</strong> A verification code was sent by Garmin to your email or authenticator. Please enter it below.
                    </div>
                    <div style={{ display: 'flex', flexDirection: 'column', gap: '0.35rem' }}>
                      <label style={{ fontSize: '0.85rem', color: 'var(--text-muted)' }}>Verification Code</label>
                      <input
                        type="text"
                        className="setup-text-input"
                        placeholder="e.g. 123456"
                        value={garminMfaCode}
                        onChange={(e) => setGarminMfaCode(e.target.value)}
                        autoFocus
                        required
                      />
                    </div>
                    <div style={{ display: 'flex', gap: '0.5rem', marginTop: '0.25rem' }}>
                      <button className="btn-primary" type="submit" disabled={garminStatus === 'connecting'} style={{ padding: '0.5rem 1rem' }}>
                        {garminStatus === 'connecting' ? 'Verifying Code...' : 'Submit Verification Code'}
                      </button>
                      <button
                        className="btn-secondary"
                        type="button"
                        onClick={() => {
                          setGarminStatus(form.garmin_email ? 'reconnecting' : 'idle')
                          setGarminError(null)
                          setGarminMfaCode('')
                        }}
                        style={{ padding: '0.5rem 1rem' }}
                      >
                        ← Back to Login
                      </button>
                    </div>
                    {garminError && (
                      <div style={{ marginTop: '0.5rem', padding: '0.65rem 0.85rem', background: 'var(--status-danger-bg)', border: '1px solid var(--status-danger-border)', borderRadius: 'var(--radius)', color: 'var(--status-danger)', fontSize: '0.85rem' }}>
                        {garminError}
                      </div>
                    )}
                  </form>
                ) : (
                  <form onSubmit={handleGarminConnect} style={{ display: 'flex', flexDirection: 'column', gap: '1rem', maxWidth: '380px' }}>
                    <div style={{ display: 'flex', flexDirection: 'column', gap: '0.35rem' }}>
                      <label style={{ fontSize: '0.85rem', color: 'var(--text-muted)' }}>Garmin Email Address</label>
                      <input
                        type="email"
                        className="setup-text-input"
                        placeholder="e.g. you@example.com"
                        value={garminEmailInput}
                        onChange={(e) => {
                          setGarminEmailInput(e.target.value)
                          if (garminError) setGarminError(null)
                        }}
                        required
                      />
                    </div>
                    <div style={{ display: 'flex', flexDirection: 'column', gap: '0.35rem' }}>
                      <label style={{ fontSize: '0.85rem', color: 'var(--text-muted)' }}>Garmin Password</label>
                      <input
                        type="password"
                        className="setup-text-input"
                        placeholder="Enter password"
                        value={garminPasswordInput}
                        onChange={(e) => {
                          setGarminPasswordInput(e.target.value)
                          if (garminError) setGarminError(null)
                        }}
                        required
                      />
                    </div>
                    <button className="btn-primary" type="submit" disabled={garminStatus === 'connecting'} style={{ alignSelf: 'flex-start', padding: '0.55rem 1.2rem' }}>
                      {garminStatus === 'connecting'
                        ? 'Connecting to Garmin…'
                        : form.garmin_email
                          ? 'Reconnect Garmin Account'
                          : 'Connect Garmin Account'}
                    </button>

                    {garminError && (
                      <div style={{
                        marginTop: '0.25rem',
                        padding: '0.75rem 1rem',
                        background: 'var(--status-danger-bg)',
                        border: '1px solid var(--status-danger-border)',
                        borderRadius: 'var(--radius)',
                        color: 'var(--status-danger)',
                        fontSize: '0.86rem',
                        display: 'flex',
                        alignItems: 'center',
                        gap: '0.5rem'
                      }}>
                        <AlertTriangle size={16} style={{ flexShrink: 0 }} />
                        <span>{garminError}</span>
                      </div>
                    )}
                  </form>
                )}
              </div>
            )}

            <div style={{ marginTop: '1.5rem', paddingTop: '1.5rem', borderTop: '1px solid var(--border)' }}>
              <h4 style={{ fontSize: '0.95rem', fontWeight: 600, marginBottom: '0.75rem' }}>Auto-Fetch Automation</h4>
              <p className="hint" style={{ marginBottom: '1rem' }}>
                Automatically retrieve missing historical 15-minute epochs and workouts when browsing dates in the daily timeline.
              </p>

              <div style={{ display: 'flex', flexDirection: 'column', gap: '1rem', maxWidth: '480px' }}>
                <label style={{ display: 'flex', alignItems: 'center', gap: '0.65rem', cursor: 'pointer', fontSize: '0.9rem' }}>
                  <input
                    type="checkbox"
                    checked={Boolean(form.auto_fetch_garmin)}
                    onChange={(e) => updateRoot('auto_fetch_garmin', e.target.checked)}
                    style={{ width: '1.1rem', height: '1.1rem', cursor: 'pointer' }}
                  />
                  <span>Auto-fetch historical Garmin data on view</span>
                </label>

                <div style={{ display: 'flex', flexDirection: 'column', gap: '0.35rem' }}>
                  <label style={{ fontSize: '0.85rem', color: 'var(--text-muted)' }}>
                    Maximum Lookback Window (days)
                  </label>
                  <input
                    type="number"
                    className="setup-text-input"
                    min={1}
                    max={90}
                    value={form.max_auto_fetch_days || 30}
                    onChange={(e) => {
                      const v = parseInt(e.target.value, 10)
                      updateRoot('max_auto_fetch_days', isNaN(v) ? 30 : Math.min(Math.max(1, v), 90))
                    }}
                    style={{ maxWidth: '120px' }}
                  />
                  <span style={{ fontSize: '0.78rem', color: 'var(--text-muted)' }}>
                    Historical auto-fetch queries are clamped to at most {form.max_auto_fetch_days || 30} days (1–90).
                  </span>
                </div>

                <div style={{ marginTop: '0.5rem' }}>
                  <button className="btn-primary" type="button" onClick={handleSave} disabled={saving} style={{ padding: '0.5rem 1.2rem' }}>
                    {saving ? 'Saving...' : 'Save Garmin Settings'}
                  </button>
                  {saved && <span className="msg-ok" style={{ marginLeft: '1rem' }}>Settings saved.</span>}
                  {error && <span className="msg-error" style={{ marginLeft: '1rem', color: '#be2f2f' }}>{error}</span>}
                </div>
              </div>
            </div>
          </div>
        )}

        {activeTab === 'carelink' && (
          <div style={{ padding: '0.5rem 0' }}>
            <p className="hint" style={{ marginBottom: '1.5rem' }}>
              Link your Medtronic CareLink account by uploading your <code>logindata.json</code> token file. This file can be generated locally using the CLI login script.
            </p>

            {carelinkStatus === 'connected' ? (
              <div className="setup-preview" style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', margin: '0.5rem 0 1.5rem', padding: '0.85rem 1.1rem' }}>
                <div>
                  <span className="setup-preview-label" style={{ color: 'var(--primary)' }}>Connected</span>
                  <span style={{ fontSize: '0.9rem' }}>Account: <strong>{form.carelink_email}</strong></span>
                </div>
                <button className="btn-secondary" type="button" onClick={handleCarelinkDisconnect} style={{ color: '#be2f2f', borderColor: 'rgba(190, 47, 47, 0.4)', padding: '0.45rem 1rem' }}>
                  Disconnect Account
                </button>
              </div>
            ) : (
              <div style={{ marginBottom: '1.5rem' }}>
                <form onSubmit={handleCarelinkUpload} style={{ display: 'flex', flexDirection: 'column', gap: '1rem', maxWidth: '400px' }}>
                  <div style={{ display: 'flex', flexDirection: 'column', gap: '0.35rem' }}>
                    <label style={{ fontSize: '0.85rem', color: 'var(--text-muted)' }}>Upload logindata.json</label>
                    <input
                      type="file"
                      accept=".json"
                      onChange={(e) => setCarelinkFile(e.target.files[0])}
                      style={{ padding: '0.35rem 0' }}
                      required
                    />
                  </div>
                  <button className="btn-primary" type="submit" disabled={uploadingCarelink} style={{ alignSelf: 'flex-start', padding: '0.55rem 1.2rem' }}>
                    {uploadingCarelink ? 'Connecting to CareLink...' : 'Upload & Connect'}
                  </button>
                </form>

                {carelinkStatus === 'error' && carelinkError && (
                  <p className="msg-error" style={{ marginTop: '0.75rem' }}>
                    {carelinkError}
                  </p>
                )}

                <section style={{ marginTop: '2rem', borderTop: '1px dashed var(--border-muted)', paddingTop: '1.5rem' }}>
                  <h4 style={{ fontSize: '0.9rem', color: 'var(--text-normal)', marginBottom: '0.5rem' }}>How to generate logindata.json:</h4>
                  <ol style={{ fontSize: '0.85rem', color: 'var(--text-muted)', paddingLeft: '1.2rem', display: 'flex', flexDirection: 'column', gap: '0.4rem' }}>
                    <li>Clone the community API script locally: <code>git clone https://github.com/ondrej1024/carelink-python-client.git</code></li>
                    <li>Install its python prerequisites: <code>pip install selenium-wire requests curlify</code></li>
                    <li>Run <code>python carelink_carepartner_api_login.py</code> (or add <code>--us</code> for US accounts).</li>
                    <li>Follow the browser automation window to sign in and solve any reCAPTCHA.</li>
                    <li>This creates <code>logindata.json</code> in that folder. Select and upload it here!</li>
                  </ol>
                </section>
              </div>
            )}
          </div>
        )}

        {activeTab === 'dexcom' && (
          <div style={{ padding: '0.5rem 0' }}>
            <p className="hint" style={{ marginBottom: '1rem' }}>
              Connect your Dexcom Share account (US or International / Outside US) for direct cloud CGM synchronization across both daily 24-hour views and GPS walks.
            </p>
            <DexcomSyncModal
              apiFetch={apiFetch}
              currentUsername={form.dexcom_username || ''}
              currentRegion={form.dexcom_region || 'ous'}
              onConnected={(payload) => {
                updateRoot('dexcom_username', payload.username)
                updateRoot('dexcom_region', payload.region)
                updateRoot('cgm_provider', 'dexcom')
              }}
            />
          </div>
        )}

        {activeTab === 'logs' && (
          <div style={{ padding: '0.25rem 0' }}>
            <SystemLogsSection apiFetch={apiFetch} isAdmin={Boolean(form.is_admin)} />
          </div>
        )}
      </div>
    </div>
  )
}
