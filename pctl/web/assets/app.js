import { $, copyText, esc, icon, request, toast } from './ui.js';
import { detail, header, overview } from './views.js';
import { configure, confirmAction, copyCluster, createPool, poolInfo, instanceInfo, systemInfo } from './forms.js';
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
      $('#header').innerHTML = header(info);
    }
    const data = await request(name ? base + '/' + name : base);
    if (token !== revision) return;
    current = name ? data : null;
    if (!name) list = data;
    $('#crumb').innerHTML = name ? icon('right',15) + esc(name) : '';
    document.title = (name || '集群管理') + ' · Pain';
    draw();
    if (manual) toast('状态已更新');
  } catch (error) {
    if (token !== revision) return;
    if (error.code === 'not_found' && name) {
      toast('该集群已移除',true);
      location.hash = '#/';
    } else {
      previous = null;
      main.innerHTML = `<section class="panel empty"><h2>无法获取集群状态</h2>
        <p>${esc(error.message)}</p><button data-action="refresh">重试</button></section>`;
    }
  } finally {
    if (token === revision) schedule();
  }
}

async function save(path, data) {
  const result = await request(path,data);
  toast('配置已保存');
  location.hash = '#/' + result.name;
  await refresh();
}

async function operate(path, body, name, label, action) {
  if (pending.has(name)) throw new Error('当前集群已有操作正在执行');
  pending.add(name);
  const target = action === 'deploy' ? '#/' + name : location.hash;
  if (action === 'deploy') location.hash = target;
  const dialog = $('#modal');
  if (dialog.open) dialog.close();
  try {
    schedule();
    const data = await request(path,body);
    if (action === 'delete' && selected() === name) location.hash = '#/';
    toast(`${name} · ${label}完成`);
    return data;
  } catch (error) {
    if (error.code === 'confirmation_required') {
      confirmAction(label, error.reason, error.confirm, form => operate(path,form,name,label,action));
    } else toast(error.message,true);
  } finally {
    pending.delete(name);
    await refresh();
  }
}

function destructive(c, action, id, run) {
  const op = {stop:'停止',restart:'重启',delete:'删除'}[action];
  const label = op + ' ' + c.name + (id ? ' / ' + id : '');
  if (action === 'delete') {
    return confirmAction(label, `将永久删除 ${c.directory} 下的配置、数据和日志。此操作无法撤销。`, c.name, run);
  }
  const target = id ? c.instances.find(row => row.id === id) : c;
  if (target.stop_warning) return confirmAction(label, target.stop_warning, id || c.name, run);
  if (!id) return confirmAction(label, '确认停止该集群？', c.name, run);
  confirmAction(label, `确认${op}进程 ${id}？操作期间该实例将不可用。`, '', run);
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
    toast(result.name + ' 已就绪');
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
  const run = data => operate(url,data,name,el.title,action);
  if (['stop','restart','delete'].includes(action)) return destructive(c,action,id,run);
  await run({});
}

for (const root of [main,$('#header')]) {
  root.addEventListener('click',event => handleClick(event).catch(e => toast(e.message,true)));
}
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
  refresh();
});
document.addEventListener('visibilitychange', () => { if (!document.hidden) refresh(); });
refresh();
