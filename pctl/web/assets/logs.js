import { $, badge, button, copyText, esc, request, toast } from './ui.js';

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
    <section class="log-panel" role="dialog" aria-label="实例详情" aria-modal="true">
      <div class="dialog-head"><h2>${esc(row.id)} ${badge(row.health)}</h2>
        ${button('dismiss','关闭','close','icon-only ghost')}</div>
      <div class="log-info">
        <dl><dt>所属集群</dt><dd>${esc(cluster)}</dd><dt>监听地址</dt><dd>${esc(row.endpoint)}</dd>
        <dt>进程 PID</dt><dd id="log-pid">${row.pid || '—'}</dd><dt>工作目录</dt><dd>${esc(row.directory)}</dd></dl>
        <details><summary>启动参数</summary><code>${row.args.map(esc).join('<br>')}</code></details>
        <p class="alert" ${row.error?'':'hidden'}>${esc(row.error)}</p>
      </div>
      <div class="log-switch">
        <button class="tab selected" data-source="service">服务日志</button>
        <button class="tab" data-source="stdout">标准输出</button>
      </div>
      <div class="log-actions"><input id="filter" type="search" placeholder="过滤日志" aria-label="过滤日志">
        ${button('toggle','暂停刷新','pause') }${button('copy','复制日志','copy','icon-only')}</div>
      <p class="log-meta"></p><pre id="output" tabindex="0">正在读取日志…</pre>
    </section>`;
  const output = $('#output');
  function render() {
    const term = $('#filter').value.toLowerCase();
    const lines = current.text.split('\n').filter(line => line && line.toLowerCase().includes(term));
    const atEnd = output.scrollHeight - output.scrollTop - output.clientHeight < 40;
    const oldTop = output.scrollTop;
    output.textContent = lines.join('\n') || (term ? '没有匹配的日志' : '暂无日志');
    output.scrollTop = atEnd ? output.scrollHeight : oldTop;
    $('.log-meta', drawer).textContent = `最近 200 行  ·  已显示 ${lines.length} 行  ·  ${current.paused ? '已暂停' : '每 3 秒刷新'}`;
  }
  async function refresh() {
    const sequence = ++current.sequence;
    try {
      const data = await request(`/clusters/${cluster}/instances/${row.id}/logs?source=${current.source}&tail=200`);
      if (session !== current || sequence !== current.sequence) return;
      current.text = data.text;
      render();
    } catch (e) {
      if (session === current && sequence === current.sequence) $('.log-meta', drawer).textContent = e.message;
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
      output.textContent = '正在读取日志…';
      await refresh();
    }
    if (el.dataset.action === 'dismiss') closeLogs();
    if (el.dataset.action === 'copy') copyText(output.textContent).catch(e => toast(e.message, true));
    if (el.dataset.action === 'toggle') {
      current.paused = !current.paused;
      current.sequence++;
      el.textContent = current.paused ? '继续刷新' : '暂停刷新';
      el.setAttribute('aria-label', el.textContent);
      if (!current.paused) refresh();
      render();
    }
  };
  current.timer = setInterval(() => {
    if (!document.hidden && !current.paused) refresh();
  }, 3000);
  $('button',drawer).focus();
  refresh();
}

document.addEventListener('keydown', event => {
  if (event.key === 'Escape') closeLogs();
});
