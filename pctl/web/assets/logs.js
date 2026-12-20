import { t } from './i18n.js';
import { eventDetails, operationDetails } from './events.js';
import { $, badge, button, copyText, esc, request, toast } from './ui.js';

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
  const op = cluster.deployment;
  const html = event ? eventDetails(cluster.name,event) : operationDetails(cluster.name,op);
  const current = openDrawer(trigger,event ? t.eventDetail : t.operationDetails,
    `<div class="detail-body">${html}</div>`,'detail-panel');
  // Follow only this attempt. Historical event snapshots remain unchanged.
  if (!event && !op.finished_at_ms) current.started = op.started_at_ms;
  drawer.onclick = e => {
    const action = e.target.closest('[data-action]')?.dataset.action;
    if (action === 'dismiss') closeDrawer();
    if (action === 'copy') copyText($('#output',drawer).textContent).catch(e => toast(e.message,true));
  };
}

export function updateDrawer(cluster) {
  if (session?.started != null && cluster.deployment.started_at_ms === session.started) {
    const body = $('.detail-body',drawer);
    body.innerHTML = operationDetails(cluster.name,cluster.deployment);
    if (cluster.deployment.finished_at_ms) delete session.started;
  }
  if (!session || session.cluster !== cluster.name) return;
  const row = cluster.instances.find(i => i.id === session.id);
  if (!row) return closeDrawer();
  $('.log-panel h2',drawer).innerHTML = esc(row.id) + ' ' + badge(row.transition || row.health);
  $('#log-pid',drawer).textContent = row.pid || '—';
  const code = $('.log-info details code',drawer);
  const args = row.args.map(esc).join('<br>');
  if (code.innerHTML !== args) code.innerHTML = args;
  const error = $('.log-info .alert',drawer);
  error.textContent = row.error || '';
  error.hidden = !row.error;
}

export function showLogs(trigger, cluster, row) {
  const current = openDrawer(trigger,esc(row.id) + ' ' + badge(row.health),`
      <div class="log-info">
        <dl><dt>${t.cluster}</dt><dd>${esc(cluster)}</dd><dt>${t.listenAddress}</dt><dd>${esc(row.endpoint)}</dd>
        <dt>${t.pid}</dt><dd id="log-pid">${row.pid || '—'}</dd><dt>${t.workDir}</dt><dd>${esc(row.directory)}</dd></dl>
        <details><summary>${t.nextArguments}</summary><code>${row.args.map(esc).join('<br>')}</code></details>
        <p class="alert" ${row.error?'':'hidden'}>${esc(row.error)}</p>
      </div>
      <div class="log-switch">
        <button class="tab selected" data-source="service">${t.serviceLog}</button>
        <button class="tab" data-source="stdout">${t.stdout}</button>
      </div>
      <div class="log-actions"><input id="filter" type="search" placeholder="${t.filterLogs}" aria-label="${t.filterLogs}">
        ${button('toggle',t.pause,'pause') }${button('copy',t.copyLogs,'copy','icon-only')}</div>
      <p class="log-meta"></p><pre id="output" tabindex="0">${t.loadingLogs}</pre>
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
  drawer.onclick = async event => {
    const el = event.target.closest('button, .shade');
    if (!el) return;
    if (el.dataset.source) {
      drawer.querySelectorAll('.tab').forEach(tab => tab.classList.toggle('selected', tab === el));
      current.source = el.dataset.source;
      current.text = '';
      output.textContent = t.loadingLogs;
      await refresh();
    }
    if (el.dataset.action === 'dismiss') closeDrawer();
    if (el.dataset.action === 'copy') copyText(output.textContent).catch(e => toast(e.message, true));
    if (el.dataset.action === 'toggle') {
      current.paused = !current.paused;
      current.sequence++;
      el.outerHTML = current.paused ? button('toggle',t.resume,'play') : button('toggle',t.pause,'pause');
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
  const items = [...drawer.querySelectorAll('button,input,summary,[tabindex="0"]')];
  const first = items[0], last = items.at(-1);
  if (document.activeElement === (event.shiftKey ? first : last)) {
    event.preventDefault();
    (event.shiftKey ? last : first).focus();
  }
});
