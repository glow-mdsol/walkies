import { createContext, useCallback, useContext, useEffect, useMemo, useState } from 'react'

const THEME_STORAGE_KEY = 'walkies.theme'

const ThemeContext = createContext({
  theme: 'light',
  isDark: false,
  toggleTheme: () => {},
  setTheme: () => {},
})

function resolveInitialTheme() {
  if (typeof window === 'undefined') return 'light'
  try {
    const saved = window.localStorage.getItem(THEME_STORAGE_KEY)
    if (saved === 'light' || saved === 'dark') return saved
    if (window.matchMedia && window.matchMedia('(prefers-color-scheme: dark)').matches) {
      return 'dark'
    }
  } catch {
    // Ignore storage access errors
  }
  return 'light'
}

export function ThemeProvider({ children }) {
  const [theme, setThemeState] = useState(resolveInitialTheme)

  useEffect(() => {
    document.documentElement.dataset.theme = theme
    try {
      window.localStorage.setItem(THEME_STORAGE_KEY, theme)
    } catch {
      // Ignore storage access errors
    }
  }, [theme])

  const setTheme = useCallback((next) => {
    setThemeState(next === 'dark' ? 'dark' : 'light')
  }, [])

  const toggleTheme = useCallback(() => {
    setThemeState((prev) => (prev === 'dark' ? 'light' : 'dark'))
  }, [])

  const value = useMemo(
    () => ({
      theme,
      isDark: theme === 'dark',
      toggleTheme,
      setTheme,
    }),
    [theme, toggleTheme, setTheme],
  )

  return <ThemeContext.Provider value={value}>{children}</ThemeContext.Provider>
}

export function useTheme() {
  return useContext(ThemeContext)
}

export function useChartTheme() {
  const { isDark } = useTheme()
  return useMemo(
    () =>
      isDark
        ? {
            grid: '#243047',
            axis: '#94a3b8',
            tooltipBg: '#182032',
            tooltipBorder: '#354563',
            tooltipText: '#f1f5f9',
            tirFill: 'rgba(52, 211, 153, 0.12)',
            hypoFill: 'rgba(248, 113, 113, 0.12)',
            surfaceTint: '#1a2234',
            cursorFill: 'rgba(148, 163, 184, 0.08)',
          }
        : {
            grid: '#e2e8f0',
            axis: '#64748b',
            tooltipBg: '#ffffff',
            tooltipBorder: '#e2e8f0',
            tooltipText: '#0f172a',
            tirFill: 'rgba(16, 185, 129, 0.10)',
            hypoFill: 'rgba(220, 38, 38, 0.08)',
            surfaceTint: '#f1f5f9',
            cursorFill: 'rgba(100, 116, 139, 0.08)',
          },
    [isDark],
  )
}
