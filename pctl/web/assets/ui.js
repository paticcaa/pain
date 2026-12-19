// Small shared view primitives. Treat names, CLI errors and logs as plain text.
export const $ = (query, parent = document) => parent.querySelector(query);
export const esc = value => String(value ?? '').replace(/[&<>"']/g,
  char => ({'&':'&amp;', '<':'&lt;', '>':'&gt;', '"':'&quot;', "'":'&#39;'}[char]));

export const roleLabels = { yama: 'Yama (RS)', asura: 'Asura (MS)', oni: 'Oni (CS)' };

const paths = {
  cluster: 'M12 2 2 7l10 5 10-5z M2 12l10 5 10-5 M2 17l10 5 10-5',
  box: 'm12 2 9 5v10l-9 5-9-5V7z M3 7l9 5 9-5 M12 12v10',
  server: 'M3 4h18v6H3zM3 14h18v6H3zM6 7h1m-1 10h1',
  check: 'm5 12 4 4L19 6',
  circle: 'M21 12a9 9 0 1 1-18 0 9 9 0 1 1 18 0 M8 12l3 3 5-6',
  stop: 'M5 5h14v14H5z',
  play: 'M6 4l14 8-14 8z',
  plus: 'M5 12h14M12 5v14',
  back: 'm11 5-7 7 7 7M4 12h16',
  down: 'm6 9 6 6 6-6',
  right: 'm9 6 6 6-6 6',
  external: 'M14 4h6v6M20 4 9 15M10 5H4v15h15v-6',
  close: 'M6 6l12 12M6 18 18 6',
  edit: 'M14 5l5 5M4 20l5-1L21 7l-4-4L5 15z',
  terminal: 'M3 4h18v16H3zM7 9l3 3-3 3m6 0h4',
  log: 'M5 3h10l4 4v14H5zM14 3v5h5M8 12h8m-8 4h6',
  refresh: 'M20 10a8 8 0 1 0-1.6 7M20 4v6h-6',
  copy: 'M9 9h11v12H9zM5 15H3V3h11v2',
  more: 'M5 12h.1m6.9 0h.1m6.9 0h.1',
  search: 'M17 10a7 7 0 1 1-14 0 7 7 0 0 1 14 0m-2 5 6 6',
  trash: 'M4 7h16M9 7V4h6v3M6 7l1 14h10l1-14m-8 4v6m4-6v6',
  alert: 'M12 3 2 21h20zM12 9v5m0 3v.1',
  info: 'M21 12a9 9 0 1 1-18 0 9 9 0 1 1 18 0 M12 11v5m0-9v.1',
  clock: 'M21 12a9 9 0 1 1-18 0 9 9 0 1 1 18 0 M12 7v5l3 2',
  pause: 'M9 5v14m6-14v14',
  light: 'M13 2 4 14h7l-1 8 10-12h-7z',
};

export function icon(name, size = 17) {
  return `<svg width="${size}" height="${size}" viewBox="0 0 24 24" fill="none"
    stroke="currentColor" stroke-width="${name === 'more' ? 3.8 : 1.8}"
    stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="${paths[name]}"/></svg>`;
}

export function button(action, text, glyph, kind = '', name = '', id = '') {
  const label = kind.includes('icon-only') ? '' : esc(text);
  return `<button type="button" class="${kind}" data-action="${action}" data-name="${esc(name)}"
    data-id="${esc(id)}" title="${esc(text)}" aria-label="${esc(text)}">${glyph ? icon(glyph) : ''}${label}</button>`;
}

// TODO(i18n) Move pctl's console and CLI messages, including deployment steps and warnings, into locale resources.
const labels = {
  running: '运行中', stopped: '已停止', unhealthy: '异常', exited: '异常退出',
  draft: '待部署', failed: '部署失败', deploying: '部署中', partial: '部分运行',
  updating: '更新中', starting: '启动中', stopping: '停止中', restarting: '重启中', unknown: '未知',
};

export function badge(state) {
  if (!Object.hasOwn(labels, state)) state = 'unknown';
  return `<span class="badge ${state}"><i></i>${labels[state] ?? '未知'}</span>`;
}

export const when = seconds => new Date(seconds * 1000).toLocaleString('sv-SE').slice(0,16);
export function duration(s) {
  if (s === null) return '—';
  if (s < 60) return `${s} 秒`;
  if (s < 3600) return `${Math.floor(s/60)} 分 ${s%60} 秒`;
  if (s < 86400) return `${Math.floor(s/3600)} 小时 ${Math.floor(s%3600/60)} 分`;
  return `${Math.floor(s/86400)} 天 ${Math.floor(s%86400/3600)} 小时`;
}

export async function request(path, body) {
  const response = await fetch('/api/v1' + path, body === undefined ? {} : {
    method: 'POST', headers: {'Content-Type': 'application/json', 'X-Pctl': '1'},
    body: JSON.stringify(body)
  });
  const result = await response.json().catch(() => null);
  if (result?.api_version !== 1) throw new Error(`管理接口响应异常 (HTTP ${response.status})`);
  if (!result.ok) throw Object.assign(new Error(result.error.message), result.error);
  return result.data;
}

let toastTimer;
export function toast(message, failed = false) {
  const el = $('#toast');
  el.hidden = false;
  el.className = failed ? 'error' : '';
  el.textContent = message;
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => { el.hidden = true; }, failed ? 6500 : 2800);
}

export async function copyText(text) {
  if (navigator.clipboard) {
    await navigator.clipboard.writeText(text);
  } else {
    // LAN HTTP is not a secure context, so Clipboard API can be unavailable.
    const field = document.createElement('textarea');
    field.value = text;
    field.className = 'offscreen';
    document.body.append(field);
    field.select();
    const success = document.execCommand('copy');
    field.remove();
    if (!success) throw new Error('复制失败，请手动选择文本复制');
  }
  toast('已复制到剪贴板');
}
