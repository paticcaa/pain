import en from './en.js';
import zhCN from './zh-CN.js';

const catalogs = {en, 'zh-CN': zhCN};
export const languages = Object.entries(catalogs).map(([code, messages]) => [code, messages.nativeName]);
const preference = 'pain.locale';

function preferredLocale() {
  try {
    const saved = localStorage.getItem(preference);
    if (Object.hasOwn(catalogs, saved)) return saved;
  } catch {
    // Storage can be disabled even on a first-party page.
  }
  for (const language of navigator.languages?.length ? navigator.languages : [navigator.language]) {
    const primary = language.toLowerCase().split('-')[0];
    const match = languages.find(([code]) => code.split('-')[0] === primary);
    if (match) return match[0];
  }
  return 'en';
}

export let locale = preferredLocale();
export let t = catalogs[locale];
document.documentElement.lang = locale;

export function setLocale(value) {
  if (!Object.hasOwn(catalogs, value)) return;
  locale = value;
  t = catalogs[locale];
  document.documentElement.lang = locale;
  try {
    localStorage.setItem(preference, locale);
  } catch {
    // The in-memory selection still applies for the rest of this visit.
  }
}

export function impactMessage(impact, fallback) {
  return impact && Object.hasOwn(t.impact, impact.kind) ? t.impact[impact.kind](impact) : fallback;
}

export function stepMessage({kind, instance}) {
  return instance ? t[kind] + ' ' + instance : t.steps[kind];
}

export function errorMessage(error) {
  if (!Object.hasOwn(t.errors, error.code)) return error.message;
  return `${t.errors[error.code]} · ${error.message}`;
}

// pctl reports the target in its diagnostic, not as a separate field.
export function errorAddress(message) {
  return message.match(/\b(?:\d{1,3}\.){3}\d{1,3}:\d{1,5}\b/)?.[0];
}

export function errorSummary({code,message}, action, {name,config} = {}) {
  if (!code) return message;
  const address = errorAddress(message);
  const failure = t.failed[action];
  const parts = [name,failure];
  if (code === 'conflict' && config?.machines.some(m => `${m.host}:${m.pctl_port}` === address)) {
    parts.push(t.agentConflict(address));
  } else {
    if (!failure || code !== 'operation_failed') {
      parts.push(Object.hasOwn(t.errors,code) ? t.errors[code] : t.errors.request_failed);
    }
    parts.push(address);
  }
  return parts.filter(Boolean).join(' · ');
}

// Reuse the formatters when the console polls a large cluster.
const dates = new Map();
export function when(milliseconds, timeStyle = 'short') {
  const key = locale + timeStyle;
  if (!dates.has(key)) dates.set(key, new Intl.DateTimeFormat(locale, {dateStyle: 'medium', timeStyle}));
  return dates.get(key).format(milliseconds);
}

const units = new Map();
const intervals = [['day',86400], ['hour',3600], ['minute',60], ['second',1]];
export function duration(seconds) {
  if (seconds == null) return '—';
  const first = intervals.findIndex(([, size]) => seconds >= size || size === 1);
  return intervals.slice(first,first+2).map(([unit, size]) => {
    const key = locale + unit;
    if (!units.has(key)) units.set(key, new Intl.NumberFormat(locale, {style: 'unit', unit, unitDisplay: 'narrow'}));
    const n = Math.floor(seconds / size);
    seconds %= size;
    return units.get(key).format(n);
  }).join(' ');
}
