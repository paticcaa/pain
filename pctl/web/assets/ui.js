import { errorMessage, t, when } from './i18n.js';

// Small shared view primitives. Treat names, CLI errors and logs as plain text.
export const $ = (query, parent = document) => parent.querySelector(query);
export const esc = value => String(value ?? '').replace(/[&<>"']/g,
  char => ({'&':'&amp;', '<':'&lt;', '>':'&gt;', '"':'&quot;', "'":'&#39;'}[char]));

export const roleLabels = { yama: 'Yama', asura: 'Asura', oni: 'Oni' };

export function memberStatus(member) {
  if (!member) return '';
  const parts = [member.online ? t.online : t.offline];
  if (member.node.role === 'asura') parts.push(t.memberCounts(member.replica_count, member.leader_count));
  return parts.join(' · ');
}

export function lastHeartbeat(member) {
  return member.last_heartbeat_ms ? t.lastHeartbeat(when(member.last_heartbeat_ms,'medium')) : t.noHeartbeat;
}

export { dialogs, icon } from './snow.js';

export function snow(component, props) {
  return `<rinne-ui data-props="${esc(JSON.stringify({component,...props}))}"></rinne-ui>`;
}

export const input = props => snow('input', props);

export function submitButton(text) {
  return snow('button', {text, type:'submit', variant:'filled', size:'md', class:'primary'});
}

export function tabs(label, active, entries, group) {
  return snow('tabs', {label, active, roles:group === 'role',
    items:entries.map(([value, label]) => ({
      value, label, role:group === 'role' ? value : undefined,
      id:group === 'action' ? value + '-tab' : 'tab-' + value,
      controls:group === 'action' ? 'results' : group === 'logs' ? 'output' : group + '-' + value,
    }))});
}

export function button(action, text, glyph, kind = '', name = '', id = '') {
  const variant = kind.includes('primary') ? 'filled' : kind.includes('secondary') ? 'gray'
    : /ghost|link/.test(kind) ? 'borderless' : 'outline';
  const size = /link|ghost/.test(kind) ? 'sm' : 'md';
  return snow('button', {text, glyph, variant, class:kind, type:'button', size,
    iconOnly:kind.includes('icon-only'), compact:kind.includes('compact'), 'data-action':action, 'data-name':name,
    'data-id':id, title:text, 'aria-label':text});
}

export function badge(state, label, background = false) {
  if (!label && !Object.hasOwn(t.states, state)) state = 'unknown';
  return snow('chip', {class:'badge ' + state, text:label || t.states[state],
    variant:background ? 'background' : 'default'});
}

export function processStatus(row) {
  if (!row.transition && row.health === 'running' && row.membership?.online === false) {
    return {state:'unhealthy', chip:badge('unhealthy',t.offline)};
  }
  return {state:row.health, chip:badge(row.transition || row.health)};
}

export async function request(path, body, signal) {
  const response = await fetch('/api/v1' + path, body === undefined ? {signal} : {
    method: 'POST', headers: {'Content-Type': 'application/json', 'X-Pctl': '1'},
    body: JSON.stringify(body), signal
  }).catch(() => { throw new Error(t.networkError); });
  const result = await response.json().catch(() => null);
  return responseData(result, response.status);
}

function responseData(result, status) {
  if (result?.api_version !== 1 || typeof result.ok !== 'boolean' ||
      (!result.ok && typeof result.error?.message !== 'string')) {
    throw new Error(t.invalidResponse(status));
  }
  if (!result.ok) throw Object.assign(new Error(), result.error, {message: errorMessage(result.error)});
  return result.data;
}

// Send the file directly and show transfer progress separately from validation.
export function uploadPackage(file, progress, signal) {
  return new Promise((resolve, reject) => {
    const xhr = new XMLHttpRequest();
    xhr.open('POST', '/api/v1/packages?' + new URLSearchParams({name:file.name}));
    xhr.responseType = 'json';
    xhr.setRequestHeader('X-Pctl', '1');
    xhr.setRequestHeader('Content-Type', 'application/octet-stream');
    xhr.upload.onprogress = event => progress(Math.floor(100 * event.loaded / file.size));
    xhr.onerror = xhr.onabort = () => reject(new Error(t.networkError));
    xhr.onload = () => {
      try { resolve(responseData(xhr.response, xhr.status)); }
      catch (error) { reject(error); }
    };
    signal.addEventListener('abort', () => xhr.abort(), {once:true});
    xhr.send(file);
  });
}

let toastTimer;
export function toast(message, failed = false) {
  const el = $('#toast');
  el.hidden = false;
  el.innerHTML = snow('toast', {text:message, positive:!failed});
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => { el.hidden = true; }, failed ? 6500 : 2800);
}

export async function copyText(text) {
  if (navigator.clipboard) {
    await navigator.clipboard.writeText(text).catch(() => { throw new Error(t.copyFailed); });
  } else {
    // LAN HTTP is not a secure context, so Clipboard API can be unavailable.
    const field = document.createElement('textarea');
    field.value = text;
    field.className = 'offscreen';
    document.body.append(field);
    field.select();
    const success = document.execCommand('copy');
    field.remove();
    if (!success) throw new Error(t.copyFailed);
  }
  toast(t.copied);
}
