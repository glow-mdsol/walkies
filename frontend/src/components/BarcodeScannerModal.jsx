import { useEffect, useId, useRef, useState } from 'react'
import { Html5Qrcode, Html5QrcodeSupportedFormats } from 'html5-qrcode'
import { Camera, Loader2, ScanBarcode, X } from 'lucide-react'

const SUPPORTED_FORMATS = [
  Html5QrcodeSupportedFormats.EAN_13,
  Html5QrcodeSupportedFormats.EAN_8,
  Html5QrcodeSupportedFormats.UPC_A,
  Html5QrcodeSupportedFormats.UPC_E,
  Html5QrcodeSupportedFormats.CODE_128,
]

export default function BarcodeScannerModal({ open, onClose, onDetected }) {
  const rawId = useId()
  const readerId = `barcode-reader-${rawId.replace(/[^a-zA-Z0-9_-]/g, '')}`
  const scannerRef = useRef(null)
  const detectedRef = useRef(false)

  const [starting, setStarting] = useState(false)
  const [cameraError, setCameraError] = useState('')
  const [manualCode, setManualCode] = useState('')

  useEffect(() => {
    if (!open) return undefined

    let cancelled = false
    detectedRef.current = false
    setCameraError('')
    setStarting(true)
    setManualCode('')

    const scanner = new Html5Qrcode(readerId, {
      formatsToSupport: SUPPORTED_FORMATS,
      verbose: false,
    })
    scannerRef.current = scanner

    const stopSafely = async () => {
      try {
        if (scanner.isScanning) {
          await scanner.stop()
        }
      } catch {
        // ignore stop errors on unmount/close
      }
      try {
        scanner.clear()
      } catch {
        // ignore clear errors
      }
    }

    scanner
      .start(
        { facingMode: 'environment' },
        {
          fps: 10,
          qrbox: { width: 260, height: 140 },
          aspectRatio: 1.5,
        },
        async (decodedText) => {
          if (detectedRef.current || cancelled) return
          const digits = String(decodedText || '').replace(/\D+/g, '')
          if (digits.length < 8) return
          detectedRef.current = true
          await stopSafely()
          if (!cancelled) {
            onDetected?.(digits)
          }
        },
        () => {
          // ignore per-frame decode misses
        },
      )
      .then(() => {
        if (!cancelled) setStarting(false)
      })
      .catch((err) => {
        if (cancelled) return
        setStarting(false)
        const msg = err?.message || String(err || '')
        if (/permission|notallowed/i.test(msg)) {
          setCameraError('Camera permission denied. Allow camera access or type the barcode below.')
        } else {
          setCameraError('Camera unavailable on this device. Type the barcode digits below instead.')
        }
      })

    return () => {
      cancelled = true
      stopSafely()
      scannerRef.current = null
    }
  }, [open, readerId, onDetected])

  useEffect(() => {
    if (!open) return undefined
    const onKeyDown = (e) => {
      if (e.key === 'Escape') onClose?.()
    }
    window.addEventListener('keydown', onKeyDown)
    return () => window.removeEventListener('keydown', onKeyDown)
  }, [open, onClose])

  if (!open) return null

  const handleManualSubmit = (e) => {
    e.preventDefault()
    const digits = manualCode.replace(/\D+/g, '')
    if (digits.length < 8 || digits.length > 14) {
      setCameraError('Enter an 8–14 digit EAN or UPC barcode.')
      return
    }
    onDetected?.(digits)
  }

  return (
    <div
      className="modal-overlay food-barcode-overlay"
      role="dialog"
      aria-modal="true"
      aria-label="Scan food barcode"
      onClick={(e) => {
        if (e.target === e.currentTarget) onClose?.()
      }}
    >
      <div className="card food-barcode-modal">
        <div className="food-barcode-header">
          <div style={{ display: 'flex', alignItems: 'center', gap: '0.5rem' }}>
            <ScanBarcode size={18} />
            <h3 style={{ margin: 0, fontSize: '1rem' }}>Scan Food Barcode</h3>
          </div>
          <button
            type="button"
            className="btn-icon"
            aria-label="Close barcode scanner"
            onClick={() => onClose?.()}
          >
            <X size={18} />
          </button>
        </div>

        <div className="food-barcode-stage">
          <div id={readerId} className="food-barcode-reader" />
          {starting && (
            <div className="food-barcode-status">
              <Loader2 size={18} className="icon-spin" />
              <span>Starting camera…</span>
            </div>
          )}
          {cameraError && (
            <div className="food-barcode-error">
              <Camera size={16} />
              <span>{cameraError}</span>
            </div>
          )}
        </div>

        <form onSubmit={handleManualSubmit} className="food-barcode-manual">
          <input
            type="text"
            inputMode="numeric"
            className="food-input-lg mono-num"
            placeholder="Or enter barcode (e.g. 5000159461122)"
            aria-label="Enter barcode number manually"
            value={manualCode}
            onChange={(e) => setManualCode(e.target.value)}
          />
          <button type="submit" className="btn-primary" style={{ minHeight: 44, flexShrink: 0 }}>
            Look Up
          </button>
        </form>
      </div>
    </div>
  )
}
