import { duration, t } from './i18n.js';
import { eventDetails, operationDetails, operationRows } from './events.js';
import { $, button, copyText, esc, input, lastHeartbeat, memberStatus, processStatus, request, snow, tabs, toast } from './ui.js';

const tail = 200;
const drawer = $('#drawer');
let session;

function openDrawer(trigger, title, body, mode) {
  closeDrawer();
  session = {trigger};
  drawer.innerHTML = `<div class="shade" data-action="dismiss"></div>
    <section class="log-panel ${mode}" role="dialog" aria-labelledby="drawer-title" aria-modal="true">
      <div class="dialog-head"><h2 id="drawer-title">${title}</h2>
        ${button('dismiss',t.close,'close','icon-only ghost')}</div>
      ${body}
    </section>`;
  drawer.hidden = false;
  $('#main').inert = $('#header').inert = true;
  document.body.classList.add('drawer-open');
  $('button',drawer).focus({preventScroll:true});
  return session;
}

export function closeDrawer() {
  if (!session) return;
  clearInterval(session.timer);
  const {trigger} = session;
  session = null;
  drawer.hidden = true;
  drawer.replaceChildren();
  drawer.onclick = null;
  $('#main').inert = $('#header').inert = false;
  document.body.classList.remove('drawer-open');
  trigger.focus({preventScroll:true});
}

export function showDetails(trigger, cluster, event) {
  const history = trigger.dataset.action === 'history';
  const id = event ? event.operation_id : cluster.deployment?.operation_id;
  const title = history ? t.operationHistory : id ? t.operationDetails : t.eventDetail;
  const current = openDrawer(trigger,title,'<div class="detail-body"></div>','detail-panel');
  const body = $('.detail-body',drawer);
  const heading = $('#drawer-title',drawer);
  const path = `/clusters/${cluster.name}/operations`;
  const rows = [];
  let cursor, scroll = 0, sequence = 0;

  function list(focus) {
    heading.textContent = t.operationHistory;
    body.innerHTML = (rows.length ? operationRows(rows) : `<p class="muted">${t.idle}</p>`) +
      (cursor ? button('earlier',t.earlier,null,'ghost') : '');
    body.scrollTop = scroll;
    if (focus) $(`[data-id="${focus}"]`,body)?.focus({preventScroll:true});
  }

  async function load() {
    const token = ++sequence;
    const next = $('[data-action="earlier"]',body);
    if (next) next.disabled = true;
    else body.textContent = t.loading;
    try {
      const data = await request(path + (cursor ? '?cursor=' + encodeURIComponent(cursor) : ''));
      if (current !== session || token !== sequence) return;
      scroll = body.scrollTop;
      rows.push(...data.operations);
      cursor = data.next_cursor;
      list(next && data.operations[0]?.operation_id);
    } catch (err) {
      if (current !== session || token !== sequence) return;
      if (next) {
        next.disabled = false;
        toast(err.message,true);
      } else body.innerHTML = `<p class="alert">${esc(err.message)}</p>${button('earlier',t.retry)}`;
    }
  }

  function attempt(id) {
    const token = ++sequence;
    scroll = body.scrollTop;
    heading.textContent = t.operationDetails;
    body.innerHTML = (history ? button('back',t.toHistory,'back','ghost','',id) : '') +
      `<div class="attempt">${t.loading}</div>`;
    body.scrollTop = 0;
    if (history) $('[data-action="back"]',body).focus({preventScroll:true});
    const pane = $('.attempt',body);
    let loading = false;
    async function render(latest) {
      if (loading) return;
      loading = true;
      try {
        // Follow this operation ID even if another attempt has since started.
        const op = latest?.operation_id === id ? latest : await request(path + '/' + id);
        if (current !== session || token !== sequence) return;
        const restore = pane.contains(document.activeElement);
        pane.innerHTML = operationDetails(cluster.name,op);
        if (restore) $('[data-action="copy"]',pane).focus({preventScroll:true});
        current.update = op.status === 'running' ? render : null;
        const row = rows.findIndex(item => item.operation_id === id);
        if (row >= 0) rows[row] = op;
      } catch (err) {
        pane.innerHTML = `<p class="alert">${esc(err.message)}</p>${button('attempt',t.retry,null,'','',id)}`;
      } finally {
        loading = false;
      }
    }
    render();
  }

  drawer.onclick = e => {
    const data = e.target.closest('[data-action]')?.dataset;
    if (!data) return;
    if (data.action === 'dismiss') closeDrawer();
    if (data.action === 'earlier') load();
    if (data.action === 'attempt') attempt(data.id);
    if (data.action === 'back') {
      sequence++;
      current.update = null;
      list(data.id);
    }
    if (data.action === 'copy') copyText(data.id || $('#output',drawer).textContent).catch(e => toast(e.message,true));
  };
  if (history) load();
  else if (id) attempt(id);
  else body.innerHTML = eventDetails(cluster.name,event);
}

function processInfo(cluster, row) {
  const member = memberStatus(row.membership);
  return `<dt>${t.cluster}</dt><dd>${esc(cluster)}</dd><dt>${t.listenAddress}</dt><dd>${esc(row.endpoint)}</dd>
    <dt>${t.pid}</dt><dd>${row.pid || '—'}</dd><dt>${t.uptime}</dt><dd>${duration(row.uptime_seconds)}</dd>
    ${member ? `<dt>${t.membership}</dt><dd>${esc(member)}<br><small>${esc(lastHeartbeat(row.membership))}</small></dd>` : ''}
    <dt>${t.workDir}</dt><dd>${esc(row.directory)}</dd>`;
}

export function updateDrawer(cluster) {
  session?.update?.(cluster.deployment);
  if (!session || session.cluster !== cluster.name) return;
  const row = cluster.instances.find(i => i.id === session.id);
  if (!row) return closeDrawer();
  $('.log-panel h2',drawer).innerHTML = esc(row.id) + ' ' + processStatus(row).chip;
  $('.log-info dl',drawer).innerHTML = processInfo(cluster.name,row);
  $('.log-info .snowui-accordion',drawer).closest('rinne-ui').control.setText(row.args.join('\n'));
  const error = $('.log-info .alert',drawer);
  error.textContent = row.error || '';
  error.hidden = !row.error;
}

export function showLogs(trigger, cluster, row) {
  const current = openDrawer(trigger,esc(row.id) + ' ' + processStatus(row).chip,`
      <div class="log-info">
        <dl>${processInfo(cluster,row)}</dl>
        ${snow('disclosure',{label:t.nextArguments,text:row.args.join('\n')})}
        <p class="alert" ${row.error?'':'hidden'}>${esc(row.error)}</p>
      </div>
      <div class="log-switch">
        ${tabs(t.logs,'service',[['service',t.serviceLog],['stdout',t.stdout]],'logs')}
      </div>
      <div class="log-actions">${input({id:'filter',type:'search',placeholder:t.filterLogs,'aria-label':t.filterLogs})}
        ${button('toggle',t.pause,'pause') }${button('copy',t.copyLogs,'copy','icon-only')}</div>
      <p class="log-meta"></p><pre id="output" tabindex="0" role="tabpanel" aria-labelledby="tab-service">${t.loadingLogs}</pre>
    `,'instance-panel');
  Object.assign(current,{cluster, id:row.id, source:'service', paused:false, text:'', sequence:0});
  const output = $('#output');
  function render() {
    const term = $('#filter').value.toLowerCase();
    const lines = current.text.split('\n').filter(line => line && line.toLowerCase().includes(term));
    const atEnd = output.scrollHeight - output.scrollTop - output.clientHeight < 40;
    const oldTop = output.scrollTop;
    output.textContent = lines.join('\n') || (term ? t.noMatchingLogs : t.noLogs);
    output.scrollTop = atEnd ? output.scrollHeight : oldTop;
    $('.log-meta', drawer).textContent = `${t.logCount(tail, lines.length)} · ${current.paused ? t.paused : t.refreshRate}`;
  }
  async function refresh() {
    const sequence = ++current.sequence;
    current.loading = true;
    try {
      const data = await request(`/clusters/${cluster}/instances/${row.id}/logs?source=${current.source}&tail=${tail}`);
      if (session !== current || sequence !== current.sequence) return;
      current.text = data.text;
      render();
    } catch (e) {
      if (session === current && sequence === current.sequence) {
        $('.log-meta', drawer).textContent = e.message;
        if (!current.text) output.textContent = t.noLogs;
      }
    } finally {
      if (sequence === current.sequence) current.loading = false;
    }
  }
  $('#filter').oninput = render;
  $('.log-switch',drawer).addEventListener('tabchange', event => {
    current.source = event.detail;
    current.text = '';
    output.textContent = t.loadingLogs;
    output.setAttribute('aria-labelledby','tab-' + current.source);
    refresh();
  });
  drawer.onclick = event => {
    const el = event.target.closest('button, .shade');
    if (!el) return;
    if (el.dataset.action === 'dismiss') closeDrawer();
    if (el.dataset.action === 'copy') copyText(output.textContent).catch(e => toast(e.message, true));
    if (el.dataset.action === 'toggle') {
      current.paused = !current.paused;
      current.sequence++;
      el.closest('rinne-ui').outerHTML = current.paused ? button('toggle',t.resume,'play') : button('toggle',t.pause,'pause');
      $('[data-action="toggle"]',drawer).focus({preventScroll:true});
      if (!current.paused) refresh();
      render();
    }
  };
  current.timer = setInterval(() => {
    // A remote pctl request can take longer than one polling interval.
    if (!document.hidden && !current.paused && !current.loading) refresh();
  }, 3000);
  refresh();
}

document.addEventListener('keydown', event => {
  if (!session) return;
  if (event.key === 'Escape') return closeDrawer();
  if (event.key !== 'Tab') return;
  const items = [...drawer.querySelectorAll('button,input,[tabindex="0"]')];
  const first = items[0], last = items.at(-1);
  if (document.activeElement === (event.shiftKey ? first : last)) {
    event.preventDefault();
    (event.shiftKey ? last : first).focus();
  }
});
