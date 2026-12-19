import { impactMessage, setLocale, t } from './i18n.js';
import { $, copyText, esc, request, toast } from './ui.js';
import { detail, header, overview } from './views.js';
import { configure } from './deployment.js';
import { confirmAction, copyCluster, createPool, poolInfo, instanceInfo, systemInfo } from './forms.js';
import { closeLogs, showLogs, updateLogInfo } from './logs.js';

const main = $('#main');
const base = '/clusters';
const pending = new Set();
let info, current, list, revision = 0, timer, previous;
let filters = {query:'', role:'', health:''};

function selected() {
  const name = location.hash.slice(2);
  return /^[a-zA-Z0-9][a-zA-Z0-9_-]{0,47}$/.test(name) ? name : '';
}

function drawHeader() {
  const name = selected();
  $('#header').innerHTML = header(info, name);
  document.title = (name || t.management) + ' · Pain';
}

function applyFilters() {
  if (!$('#query')) return;
  let matches = 0;
  for (const row of main.querySelectorAll('tbody tr')) {
    const {role, state, key} = row.dataset;
    const status = ['stopped','running'].includes(state) ? state : 'error';
    row.hidden = Boolean((filters.role && filters.role !== role) ||
      (filters.health && filters.health !== status) || !key.includes(filters.query.trim().toLowerCase()));
    if (!row.hidden) matches++;
  }
  $('#no-match').hidden = matches > 0;
}

function draw() {
  if (current?.state === 'scaling' && $('#modal[open] .scale-plan')) $('#modal').close();
  const content = current ? detail(current) : overview(list);
  if (current) updateLogInfo(current);
  if (main.querySelector('.menu[open]')) return;
  const active = document.activeElement;
  const focusId = main.contains(active) ? active.id : '';
  const range = focusId === 'query' ? [active.selectionStart, active.selectionEnd] : null;
  const tableScroll = $('.table-wrap')?.scrollLeft || 0;
  if (previous !== content) {
    main.innerHTML = content;
    previous = content;
    if ($('.table-wrap')) $('.table-wrap').scrollLeft = tableScroll;
    if ($('#query')) {
      for (const [key,value] of Object.entries(filters)) $('#' + key).value = value;
      applyFilters();
      if (focusId && $('#' + focusId)) {
        $('#' + focusId).focus({preventScroll:true});
        if (range) $('#query').setSelectionRange(...range);
      }
    }
  }
  main.setAttribute('aria-busy','false');
}

function schedule() {
  clearTimeout(timer);
  timer = setTimeout(() => {
    if (document.hidden) schedule();
    else refresh();
  }, pending.size || current?.busy ? 700 : 3000);
}

async function refresh(manual = false) {
  const token = ++revision;
  const name = selected();
  try {
    if (!info) {
      info = await request('/version');
      drawHeader();
    }
    const data = await request(name ? base + '/' + name : base);
    if (token !== revision) return;
    current = name ? data : null;
    if (!name) list = data;
    draw();
    if (manual) toast(t.refreshed);
  } catch (error) {
    if (token !== revision) return;
    if (error.code === 'not_found' && name) {
      toast(t.missingCluster,true);
      location.hash = '#/';
    } else {
      previous = null;
      main.setAttribute('aria-busy','false');
      main.innerHTML = `<section class="panel empty"><h2>${t.loadFailed}</h2>
        <p>${esc(error.message)}</p><button data-action="refresh">${t.retry}</button></section>`;
    }
  } finally {
    if (token === revision) schedule();
  }
}

async function save(path, data) {
  const result = await request(path,data);
  toast(t.saved);
  location.hash = '#/' + result.name;
  await refresh();
}

async function operate(path, body, name, action, id) {
  if (pending.has(name)) throw new Error(t.busy);
  pending.add(name);
  if (action === 'deploy') location.hash = '#/' + name;
  const dialog = $('#modal');
  const scaleForm = action === 'scale' && $('.scale-plan',dialog);
  if (dialog.open && !scaleForm) dialog.close();
  try {
    schedule();
    const data = await request(path,body);
    if (action === 'delete' && selected() === name) location.hash = '#/';
    toast(`${name}${id ? ' / ' + id : ''} · ${t.completed[action]}`);
    return data;
  } catch (error) {
    if (scaleForm && dialog.open && dialog.contains(scaleForm)) throw error;
    if (error.code === 'confirmation_required') {
      confirmAction(actionTitle(action,name,id), impactMessage(error.impact,error.reason), error.confirm,
        form => operate(path,form,name,action,id));
    } else toast(error.message,true);
  } finally {
    pending.delete(name);
    await refresh();
  }
}

function actionTitle(action, name, id) {
  return t[action] + ' ' + name + (id ? ' / ' + id : '');
}

function destructive(c, action, id, run) {
  const label = actionTitle(action,c.name,id);
  if (action === 'delete') {
    return confirmAction(label, t.impact.delete_cluster(c), c.name, run);
  }
  const target = id ? c.instances.find(row => row.id === id) : c;
  if (target.stop_warning) return confirmAction(label, impactMessage(target.stop_impact,target.stop_warning), id || c.name, run);
  if (!id) return confirmAction(label, t.confirmStop, c.name, run);
  confirmAction(label, t.confirmInstance(t[action],id), '', run);
}

async function handleClick(event) {
  const el = event.target.closest('[data-action]');
  if (!el) return;
  const {action, name, id} = el.dataset;
  el.closest('.menu')?.removeAttribute('open');
  if (action === 'refresh') return refresh(true);
  if (action === 'info') return systemInfo(await request('/version'));
  if (action === 'new') return configure(null,info,data => save(base,data));
  if (action === 'endpoint') return copyText(current.endpoint);
  if (action === 'args') return instanceInfo(current.instances.find(row => row.id === id));
  if (action === 'logs') return showLogs(name,current.instances.find(row => row.id === id));
  const path = base + '/' + name;
  if (action === 'new-pool') return createPool(current, async data => {
    const result = await request(path + '/pools', data);
    toast(t.poolReady(result.name));
    await refresh();
  });
  if (action === 'pool-info') return poolInfo(await request(path + '/pools/' + id));
  if (action === 'edit') {
    const cluster = await request(path);
    return configure(cluster,info,data => save(path+'/edit',data));
  }
  if (action === 'copy') return copyCluster(name,data => save(path+'/copy',data));
  const c = current || list.clusters.find(item => item.name === name);
  if (!c || pending.has(name)) return;
  const url = path + (id ? '/instances/'+id : '') + '/' + action;
  const run = data => operate(url,data,name,action,id);
  if (action === 'scale') return configure(c,info,run,true);
  if (['stop','restart','delete'].includes(action)) return destructive(c,action,id,run);
  await run({});
}

for (const root of [main,$('#header')]) {
  root.addEventListener('click',event => handleClick(event).catch(e => toast(e.message,true)));
}
$('#header').addEventListener('change', event => {
  if (event.target.id !== 'language') return;
  setLocale(event.target.value);
  $('#toast').hidden = true;
  main.querySelectorAll('.menu[open]').forEach(menu => { menu.open = false; });
  drawHeader();
  $('#language').focus({preventScroll:true});
  if (previous) draw();
  else {
    main.textContent = t.loading;
    refresh();
  }
});
main.addEventListener('input', event => {
  if (Object.hasOwn(filters,event.target.id)) {
    filters[event.target.id] = event.target.value;
    applyFilters();
  }
});
document.addEventListener('click',event => {
  for (const menu of main.querySelectorAll('.menu[open]')) {
    if (!menu.contains(event.target)) menu.open = false;
  }
});
window.addEventListener('hashchange', () => {
  closeLogs();
  if ($('#modal').open) $('#modal').close();
  filters = {query:'', role:'', health:''};
  main.querySelectorAll('.menu').forEach(menu => { menu.open = false; });
  window.scrollTo(0,0);
  drawHeader();
  refresh();
});
document.addEventListener('visibilitychange', () => { if (!document.hidden) refresh(); });
drawHeader();
main.textContent = t.loading;
refresh();
