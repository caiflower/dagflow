import { useCallback } from 'react';
import { create } from 'zustand';
import zh, { type TranslationKey } from './locales/zh';
import en from './locales/en';

export type Locale = 'zh' | 'en';
export type { TranslationKey };

const STORAGE_KEY = 'dagflow-locale';

const DICTIONARIES: Record<Locale, Record<TranslationKey, string>> = {
  zh,
  en,
};

function detectInitialLocale(): Locale {
  try {
    const saved = localStorage.getItem(STORAGE_KEY);
    if (saved === 'zh' || saved === 'en') {
      return saved;
    }
  } catch {
    // Ignore storage access errors in restricted environments.
  }
  if (typeof navigator !== 'undefined' && navigator.language) {
    return navigator.language.toLowerCase().startsWith('zh') ? 'zh' : 'en';
  }
  return 'zh';
}

function applyHtmlLang(locale: Locale) {
  if (typeof document !== 'undefined') {
    document.documentElement.lang = locale === 'zh' ? 'zh-CN' : 'en';
  }
}

interface I18nState {
  locale: Locale;
  setLocale: (locale: Locale) => void;
  toggleLocale: () => void;
}

const initialLocale = detectInitialLocale();
applyHtmlLang(initialLocale);

export const useI18nStore = create<I18nState>((set, get) => ({
  locale: initialLocale,
  setLocale: (locale) => {
    try {
      localStorage.setItem(STORAGE_KEY, locale);
    } catch {
      // Ignore storage access errors.
    }
    applyHtmlLang(locale);
    set({ locale });
  },
  toggleLocale: () => {
    const next: Locale = get().locale === 'zh' ? 'en' : 'zh';
    get().setLocale(next);
  },
}));

export function translate(
  locale: Locale,
  key: TranslationKey,
  params?: Record<string, string | number>,
): string {
  const dict = DICTIONARIES[locale] || zh;
  let text = dict[key] ?? zh[key] ?? key;
  if (params) {
    for (const [k, v] of Object.entries(params)) {
      text = text.replaceAll(`{${k}}`, String(v));
    }
  }
  return text;
}

export function useI18n() {
  const locale = useI18nStore((s) => s.locale);
  const setLocale = useI18nStore((s) => s.setLocale);
  const toggleLocale = useI18nStore((s) => s.toggleLocale);

  const t = useCallback(
    (key: TranslationKey, params?: Record<string, string | number>) =>
      translate(locale, key, params),
    [locale],
  );

  return { locale, setLocale, toggleLocale, t };
}
