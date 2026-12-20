import { impactMessage, setLocale, t } from './i18n.js';
import { $, copyText, esc, request, toast } from './ui.js';
import { detail, header, overview } from './views.js';
import { configure } from './deployment.js';
import { runtimeFlags } from './flags.js';
import { approveUpgrade, confirmAction, copyCluster, createPool, poolInfo, instanceInfo, systemInfo } from './forms.js';
import { closeDrawer, showDetails, showLogs, updateDrawer } from './logs.js';
import { closeSelect, setValue } from './select.js';

const main = $('#main');
const base = '/clusters';
const pending = new Set();
let info, current, list, revision = 0, timer, previous;
const emptyFilters = () => ({processes:{query:'',role:'',health:''}, events:{query:'',level:'',object:''}});
let tab = 'processes', filters = emptyFilters(), timeline = {}, displayedEvents = [];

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
  const selected = filters[tab];
  const query = selected.query.trim().toLowerCase();
  const events = tab === 'events';
  const rows = main.querySelectorAll('tr[data-key]');
  let matches = 0;
  for (const row of rows) {
    const {role,state,key,level,object} = row.dataset;
    const status = ['stopped','running'].includes(state) ? state : 'error';
    const mismatch = events
      ? (selected.level && selected.level !== level) || (selected.object && selected.object !== object)
      : (selected.role && selected.role !== role) || (selected.health && selected.health !== status);
    row.hidden = Boolean(mismatch || !key.includes(query));
    if (!row.hidden) matches++;
  }
  const count = (events ? t.eventCount : t.processCount)(rows.length);
  $('#matches').textContent = matches === rows.length ? count : `${matches} / ${count}`;
  $('.toolbar [data-action=clear]').hidden = !Object.values(selected).some(Boolean);
  $('#no-match').hidden = matches > 0;
}

function draw() {
  if (current?.state === 'scaling' && $('#modal[open] .scale-plan')) $('#modal').close();
  if (current) updateDrawer(current);
  if (main.inert || main.querySelector('.menu[open], .select[aria-expanded=true]')) return;
  const content = current ? detail(current,tab === 'events',timeline) : overview(list);
  if (previous !== content) {
    const active = document.activeElement;
    const focus = main.contains(active) ? active : null;
    const range = focus?.id === 'query' ? [focus.selectionStart,focus.selectionEnd] : null;
    const tableScroll = $('.table-wrap')?.scrollLeft || 0;
    main.innerHTML = content;
    previous = content;
    displayedEvents = timeline.events || [];
    if ($('.table-wrap')) $('.table-wrap').scrollLeft = tableScroll;
    if ($('#query')) {
      for (const [key,value] of Object.entries(filters[tab])) {
        if (key === 'query') $('#query').value = value;
        else setValue($('#' + key),value);
      }
      applyFilters();
    }
    if (focus) {
      const {action,name,id} = focus.dataset;
      const next = focus.id ? $('#' + focus.id) : action && main.querySelector(
        `button[data-action="${action}"]${name ? `[data-name="${name}"]` : ''}${id ? `[data-id="${id}"]` : ''}`);
      next?.focus({preventScroll:true});
      if (range) next?.setSelectionRange(...range);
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
    if (name && tab === 'events') {
      // A timeline error must not disable cluster management or the process tab.
      const history = await request(base + '/' + name + '/events').catch(e => ({error:e.message}));
      if (token !== revision) return;
      timeline = history;
    }
    current = name ? data : null;
    if (!name) list = data;
    draw();
    if (manual && (tab !== 'events' || !timeline.error)) toast(t.refreshed);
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

async function requestOperation(path, body, name, action) {
  for (;;) {
    try {
      return await request(path,body);
    } catch (error) {
      if (error.code !== 'confirmation_required' || error.impact?.kind !== 'upgrade_agents') throw error;
      if (!await approveUpgrade(name,action,error.impact)) return false;
      // Keep all placements and ports when resubmitting an expansion.
      body = {...body,confirm:error.confirm};
    }
  }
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
    const data = await requestOperation(path,body,name,action);
    if (data === false) return false;
    if (action === 'delete' && selected() === name) location.hash = '#/';
    toast(`${name}${id ? ' / ' + id : ''} · ${t.completed[action]}`);
    return data;
  } catch (error) {
    if (scaleForm && dialog.open && dialog.contains(scaleForm)) throw error;
    if (error.code === 'confirmation_required') {
      confirmAction(actionTitle(action,name,id), impactMessage(error.impact,error.reason), error.confirm,
        form => operate(path,form,name,action,id));
    } else if (error.code === 'operation_failed' && t.failed[action]) {
      toast(name + ' · ' + t.failed[action],true);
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
  if (action === 'events' || action === 'processes') {
    if (action === tab) return;
    tab = action;
    draw();
    $('#' + tab + '-tab').focus({preventScroll:true});
    return refresh();
  }
  if (action === 'clear') {
    filters[tab] = emptyFilters()[tab];
    previous = null;
    draw();
    $('#query').focus({preventScroll:true});
    return;
  }
  if (action === 'operation') return showDetails(el,current);
  if (action === 'event') {
    const event = displayedEvents.find(item => item.id === Number(id));
    const trigger = el.matches('button') ? el : $('button',el);
    if (event) showDetails(trigger,current,event);
    return;
  }
  if (action === 'info') return systemInfo(await request('/version'));
  if (action === 'new') return configure(null,info,data => save(base,data));
  if (action === 'endpoint') return copyText(current.endpoint);
  if (action === 'args') return instanceInfo(current.instances.find(row => row.id === id));
  if (action === 'logs') return showLogs(el,name,current.instances.find(row => row.id === id));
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
  if (action === 'flags') return runtimeFlags(url,id,refresh);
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
  if (Object.hasOwn(filters[tab],event.target.id)) {
    filters[tab][event.target.id] = event.target.value;
    applyFilters();
  }
});
document.addEventListener('keydown',event => {
  const menu = main.querySelector('.menu[open]');
  if (menu && event.key === 'Escape') {
    menu.open = false;
    $('summary',menu).focus();
  }
  if (!event.target.matches('[role=tab]')) return;
  const tabs = [...event.target.closest('[role=tablist]').querySelectorAll('[role=tab]')];
  const i = tabs.indexOf(event.target), n = tabs.length;
  const next = {ArrowLeft:(i+n-1)%n,ArrowRight:(i+1)%n,Home:0,End:n-1}[event.key];
  if (next != null) {
    event.preventDefault();
    tabs[next].focus();
    tabs[next].click();
  }
});
document.addEventListener('click',event => {
  for (const menu of main.querySelectorAll('.menu[open]')) {
    if (!menu.contains(event.target)) menu.open = false;
  }
});
window.addEventListener('hashchange', () => {
  closeDrawer();
  closeSelect();
  for (const dialog of document.querySelectorAll('dialog[open]')) dialog.close();
  tab = 'processes';
  timeline = {};
  filters = emptyFilters();
  main.querySelectorAll('.menu').forEach(menu => { menu.open = false; });
  window.scrollTo(0,0);
  drawHeader();
  refresh();
});
document.addEventListener('visibilitychange', () => { if (!document.hidden) refresh(); });
drawHeader();
main.textContent = t.loading;
refresh();
