import { t } from './i18n.js';
import { $, badge, button, copyText, esc, request, toast } from './ui.js';

const tail = 200;
const drawer = $('#drawer');
let session;

export function closeLogs() {
  if (!session) return;
  clearInterval(session.timer);
  session = null;
  drawer.hidden = true;
  drawer.replaceChildren();
  drawer.onclick = null;
  $('#main').inert = $('#header').inert = false;
  document.body.classList.remove('drawer-open');
}

export function updateLogInfo(cluster) {
  if (!session || session.cluster !== cluster.name) return;
  const row = cluster.instances.find(i => i.id === session.id);
  if (!row) return closeLogs();
  $('.log-panel h2',drawer).innerHTML = esc(row.id) + ' ' + badge(row.transition || row.health);
  $('#log-pid',drawer).textContent = row.pid || '—';
  const error = $('.log-info .alert',drawer);
  error.textContent = row.error || '';
  error.hidden = !row.error;
}

export function showLogs(cluster, row) {
  closeLogs();
  const current = session = {cluster, id: row.id, source: 'service', paused: false, text: '', sequence: 0};
  drawer.hidden = false;
  $('#main').inert = $('#header').inert = true;
  document.body.classList.add('drawer-open');
  drawer.innerHTML = `
    <div class="shade" data-action="dismiss"></div>
    <section class="log-panel" role="dialog" aria-label="${t.instanceDetails}" aria-modal="true">
      <div class="dialog-head"><h2>${esc(row.id)} ${badge(row.health)}</h2>
        ${button('dismiss',t.close,'close','icon-only ghost')}</div>
      <div class="log-info">
        <dl><dt>${t.cluster}</dt><dd>${esc(cluster)}</dd><dt>${t.listenAddress}</dt><dd>${esc(row.endpoint)}</dd>
        <dt>${t.pid}</dt><dd id="log-pid">${row.pid || '—'}</dd><dt>${t.workDir}</dt><dd>${esc(row.directory)}</dd></dl>
        <details><summary>${t.arguments}</summary><code>${row.args.map(esc).join('<br>')}</code></details>
        <p class="alert" ${row.error?'':'hidden'}>${esc(row.error)}</p>
      </div>
      <div class="log-switch">
        <button class="tab selected" data-source="service">${t.serviceLog}</button>
        <button class="tab" data-source="stdout">${t.stdout}</button>
      </div>
      <div class="log-actions"><input id="filter" type="search" placeholder="${t.filterLogs}" aria-label="${t.filterLogs}">
        ${button('toggle',t.pause,'pause') }${button('copy',t.copyLogs,'copy','icon-only')}</div>
      <p class="log-meta"></p><pre id="output" tabindex="0">${t.loadingLogs}</pre>
    </section>`;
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
    if (el.dataset.action === 'dismiss') closeLogs();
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
  $('button',drawer).focus();
  refresh();
}

document.addEventListener('keydown', event => {
  if (event.key === 'Escape') closeLogs();
});
