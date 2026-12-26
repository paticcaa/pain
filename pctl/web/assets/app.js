import { errorSummary, impactMessage, languages, locale, setLocale, t } from './i18n.js';
import { mountDashboard } from './snow.js';
import { $, button, copyText, dialogs, esc, request, toast } from './ui.js';
import { detail, header, overview } from './views.js';
import { configure } from './deployment.js';
import { runtimeFlags } from './flags.js';
import { requestOperation, confirmAction, copyCluster, createPool, eventFilters, poolInfo, instanceInfo, systemInfo } from './forms.js';
import { readTimeline } from './events.js';
import { closeDrawer, showDetails, showLogs, updateDrawer } from './logs.js';
import { setValue } from './select.js';

const main = $('#main');
const base = '/clusters';
const pending = new Set();
let info, current, list, revision = 0, timer, previous, dashboard;
const emptyFilters = () => ({processes:{query:'',role:'',health:''}, events:{query:'',level:'',instance:'',source:''}});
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
  if (!$('#query') || $('#event-history')?.inert) return;
  const selected = filters[tab];
  const query = selected.query.trim().toLowerCase();
  const events = tab === 'events';
  const rows = main.querySelectorAll('tr[data-key]');
  let matches = 0;
  for (const row of rows) {
    const {role,state,key} = row.dataset;
    const status = ['stopped','running'].includes(state) ? state : 'error';
    const mismatch = !events && ((selected.role && selected.role !== role) || (selected.health && selected.health !== status));
    row.hidden = Boolean(mismatch || !key.includes(query));
    if (!row.hidden) matches++;
  }
  const count = events ? (timeline.next_cursor ? t.loadedEvents : t.eventCount) : t.processCount;
  let label = count(rows.length);
  if (matches !== rows.length) label = events ? t.eventMatches(matches,rows.length) : `${matches} / ${label}`;
  $('#matches').textContent = events && !timeline.events ? '' : label;
  $('.toolbar [data-action=clear]').hidden = !Object.values(selected).some(Boolean);
  const empty = $('#no-match');
  if (empty) empty.hidden = matches > 0;
}

function draw() {
  if (current?.state === 'scaling' && $('#modal .scale-plan')) dialogs.close($('#modal'));
  if (current) updateDrawer(current);
  if (main.inert || main.querySelector('button[aria-expanded=true]')) return;
  const content = current ? detail(current,tab,timeline,filters.events) : overview(list);
  displayedEvents = timeline.events || [];
  if (previous !== content) {
    const active = document.activeElement;
    const focus = main.contains(active) ? active : null;
    const range = focus?.id === 'query' ? [focus.selectionStart,focus.selectionEnd] : null;
    const tableScroll = $('.table-wrap')?.scrollLeft || 0;
    main.innerHTML = content;
    previous = content;
    if ($('.table-wrap')) $('.table-wrap').scrollLeft = tableScroll;
    if ($('#query')) {
      for (const [key,value] of Object.entries(filters[tab])) {
        if (key === 'query') $('#query').value = value;
        else if ($('#' + key,main)) setValue($('#' + key,main),value);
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

async function refresh(action = '') {
  clearTimeout(timer);
  if (dashboard) return;
  const token = ++revision;
  const name = selected();
  try {
    if (!info) {
      info = await request('/version');
      if (token !== revision) return;
      drawHeader();
    }
    // Paging and filtering only query the event store, even on a large cluster.
    const eventsOnly = (action === 'earlier' || action === 'latest') && !timeline.expired && current?.name === name;
    const data = eventsOnly ? current : await request(name ? base + '/' + name : base);
    if (token !== revision) return;
    if (name && tab === 'events') {
      // A timeline error must not disable cluster management or the process tab.
      const reading = () => main.inert || $('.event-table :focus') || $('.event-table')?.getBoundingClientRect().top < 0;
      const history = await readTimeline(data,filters.events,timeline,action,reading);
      if (token !== revision) return;
      timeline = history;
    }
    current = name ? data : null;
    if (!name) list = data;
    draw();
    if (action === 'refresh' && (tab !== 'events' || !timeline.error && !timeline.expired)) toast(t.refreshed);
  } catch (error) {
    if (token !== revision) return;
    if (error.code === 'not_found' && name) {
      toast(t.missingCluster,true);
      location.hash = '#/';
    } else {
      previous = null;
      main.setAttribute('aria-busy','false');
      main.innerHTML = `<section class="panel empty"><h2>${t.loadFailed}</h2>
        <p>${esc(error.message)}</p>${button('refresh',t.retry)}</section>`;
    }
  } finally {
    if (token === revision) schedule();
  }
}

async function save(path, data, name = data.name) {
  const result = await requestOperation(path,data,name,'save');
  if (!result) return false;
  toast(t.saved);
  location.hash = '#/' + result.name;
  await refresh();
}

async function operate(path, body, name, action, id) {
  if (pending.has(name)) throw new Error(t.busy);
  pending.add(name);
  if (action === 'deploy') location.hash = '#/' + name;
  const dialog = $('#modal');
  const scaleForm = action === 'scale' && dialog && $('.scale-plan',dialog);
  if (dialog && !scaleForm) dialogs.close(dialog);
  try {
    schedule();
    const data = await requestOperation(path,body,name,action);
    if (data === false) return false;
    if (action === 'delete' && selected() === name) location.hash = '#/';
    toast(`${name}${id ? ' / ' + id : ''} · ${t.completed[action]}`);
    return data;
  } catch (error) {
    if (scaleForm && dialog.isConnected && dialog.contains(scaleForm)) throw error;
    if (error.code === 'confirmation_required') {
      confirmAction(actionTitle(action,name,id), impactMessage(error.impact,error.reason), error.confirm,
        form => operate(path,form,name,action,id));
    } else {
      toast(errorSummary(error,action,current?.name === name ? current : {name}),true);
    }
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

function changeEventFilters(values) {
  Object.assign(filters.events,values);
  timeline = {};
  // Keep the picker mounted until it closes, but retire its old results now.
  $('#event-history').inert = true;
  $('#matches').textContent = t.loading;
  previous = null;
  return refresh('latest');
}

async function handleAction(el, {action, name, id}) {
  if (action === 'refresh') return refresh(action);
  if (action === 'event-filters') return eventFilters(filters.events,changeEventFilters);
  if (action === 'latest') {
    await refresh(action);
    $('#events-tab')?.focus();
    return;
  }
  if (action === 'earlier') {
    el.disabled = true;
    const count = main.querySelectorAll('.event-table tbody tr:not([hidden])').length;
    await refresh(action);
    if (el.isConnected) el.disabled = false;
    if (timeline.error) $('.event-error button')?.focus({preventScroll:true});
    else main.querySelectorAll('.event-table tbody tr:not([hidden]) button')[count]?.focus({preventScroll:true});
    return;
  }
  if (action === 'clear') {
    filters[tab] = emptyFilters()[tab];
    previous = null;
    if (tab === 'events') {
      timeline = {};
      refresh('latest');
    }
    draw();
    $('#query').focus({preventScroll:true});
    return;
  }
  if (action === 'operation' || action === 'history') return showDetails(el,current);
  if (action === 'event') {
    const event = displayedEvents.find(item => item.id === id);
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
    return configure(cluster,info,data => save(path+'/edit',data,name));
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
  root.addEventListener('click', event => {
    const target = event.target.closest('[data-action]');
    if (target) handleAction(target,target.dataset).catch(e => toast(errorSummary(e),true));
  });
}
main.addEventListener('command', event => {
  handleAction($('button',event.target),event.detail).catch(e => toast(errorSummary(e),true));
});
$('#header').addEventListener('change', event => {
  if (event.target.id !== 'language') return;
  setLocale(event.target.value);
  $('#toast').hidden = true;
  drawHeader();
  $('#language').focus({preventScroll:true});
  if (previous) draw();
  else {
    main.textContent = t.loading;
    refresh();
  }
});
main.addEventListener('tabchange', event => {
  tab = event.detail;
  draw();
  $('#' + tab + '-tab').focus({preventScroll:true});
  refresh();
});
main.addEventListener('input', event => {
  if (filters[tab] && Object.hasOwn(filters[tab],event.target.id)) {
    if (tab === 'events' && event.target.id !== 'query') {
      changeEventFilters({[event.target.id]:event.target.value});
      return;
    }
    filters[tab][event.target.id] = event.target.value;
    applyFilters();
  }
});
// Sample routes have their own data and never poll the management API.
// Keep #/ and #/<cluster> reserved for the live console.
function openPage() {
  if (!location.hash || location.hash.startsWith('#/demo/')) {
    if (!dashboard) {
      ++revision;
      clearTimeout(timer);
      current = previous = null;
      $('#header').hidden = true;
      $('#header').replaceChildren();
      main.replaceChildren();
      main.classList.add('dashboard');
      main.setAttribute('aria-busy','false');
      dashboard = mountDashboard(main, {
        language:locale, languages,
        catalog(value) {
          if (value) setLocale(value);
          return t;
        }
      });
    }
    dashboard.show(location.hash);
    return;
  }
  if (dashboard) {
    dashboard.close();
    dashboard = null;
    main.classList.remove('dashboard');
    $('#header').hidden = false;
  }
  drawHeader();
  if (!previous) main.textContent = t.loading;
  refresh();
}

window.addEventListener('hashchange', () => {
  closeDrawer();
  for (const form of [...document.querySelectorAll('.forms form')].reverse()) dialogs.close(form);
  tab = 'processes';
  timeline = {};
  filters = emptyFilters();
  window.scrollTo(0,0);
  openPage();
});
document.addEventListener('visibilitychange', () => { if (!document.hidden) refresh(); });
openPage();
