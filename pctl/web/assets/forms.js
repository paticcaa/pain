import { $, button, esc, icon } from './ui.js';

const dialog = $('#modal');
const nameField = `<label>集群名称<input name="name" autofocus required autocomplete="off" maxlength="48"
    pattern="[a-zA-Z0-9][a-zA-Z0-9_\\-]*" placeholder="例如 dev 或 staging"></label>
    <small>使用字母、数字、下划线或短横线，首字符为字母或数字。</small>`;

function open(title, content, submit, fn, danger = false) {
  dialog.innerHTML = `<form>
    <div class="dialog-head"><h2>${esc(title)}</h2>${button('close','关闭','close','icon-only ghost')}</div>
    <div class="dialog-body">${content}<p class="alert" role="alert" hidden></p></div>
    <div class="dialog-foot">${button('close','取消')}<button class="${danger?'danger':'primary'}" type="submit">${submit}</button></div>
  </form>`;
  const form = $('form', dialog);
  for (const control of form.querySelectorAll('[data-action="close"]')) control.onclick = () => dialog.close();
  form.onsubmit = async event => {
    event.preventDefault();
    const alert = $('.alert', form);
    const commit = $('button[type="submit"]', form);
    alert.hidden = true;
    commit.disabled = true;
    try {
      await fn(Object.fromEntries(new FormData(form)));
      if (dialog.contains(form)) dialog.close();
    } catch (error) {
      alert.textContent = error.message;
      alert.hidden = false;
      alert.scrollIntoView({block:'nearest'});
      commit.disabled = false;
    }
  };
  dialog.showModal();
  return form;
}

export function configure(cluster, info, submit) {
  const items = cluster?.config.instances || [];
  const count = (role, n) => items.filter(i => i.role === role).length || n;
  const edit = Boolean(cluster);
  const form = open(edit ? '编辑集群 · ' + cluster.name : '创建集群', `
    ${edit ? '' : nameField}
    <section class="template">
      <div class="line"><strong>单机多进程</strong><span class="tag">本机</span></div>
      <p id="summary"></p>
      <small>保存配置后，点击「部署并启动」才会启动服务。</small>
    </section>
    <details><summary>${icon('down')} 高级配置</summary>
      <label>本机 IPv4 地址<input name="host" required value="${esc(cluster?.host || info.default_host)}"></label>
      <div class="pair"><label>Deva 数量<input type="number" name="devas" min="1" max="31" required value="${count('deva',3)}"></label>
        <label>Manusya 数量<input type="number" name="manusyas" min="1" max="64" required value="${count('manusya',1)}"></label></div>
      <label class="check"><input type="checkbox" name="tracing" ${(cluster?.config.tracing ?? info.monitoring) ? 'checked' : ''}>将追踪数据发送至本机 Jaeger</label>
      <p class="caption">端口分配</p><small>留空时自动分配空闲端口。建议使用奇数个 Deva。</small>
      <div id="ports" class="pair"></div>
    </details>`, '保存配置', async data => {
    const request = {
      host: data.host.trim(), tracing: Boolean(data.tracing),
      devas: Number(data.devas), manusyas: Number(data.manusyas), ports: {},
    };
    const octets = request.host.split('.');
    if (octets.length !== 4 || octets.some(n => !/^(0|[1-9]\d{0,2})$/.test(n) || Number(n) > 255)) {
      $('details', form).open = true;
      form.elements.host.focus();
      throw new Error('请输入本机的 IPv4 地址，例如 127.0.0.1。');
    }
    if (!edit) request.name = data.name.trim();
    const assigned = new Map();
    for (const input of form.querySelectorAll('#ports input')) {
      if (input.value && assigned.has(input.value)) {
        $('details', form).open = true;
        input.focus();
        throw new Error(`${assigned.get(input.value)} 和 ${input.name} 不能使用同一个端口。`);
      }
      if (input.value) assigned.set(input.value, input.name);
      if (input.value || edit) request.ports[input.name] = Number(input.value);
    }
    await submit(request);
  });
  const fields = $('#ports', form);
  const ports = new Map(items.map(i => [i.id, i.port]));
  function topology() {
    for (const input of fields.querySelectorAll('input')) ports.set(input.name, input.value);
    const d = Math.min(31, Math.max(1, Number(form.elements.devas.value)));
    const m = Math.min(64, Math.max(1, Number(form.elements.manusyas.value)));
    $('#summary', form).textContent = `1 Asura   ·   ${d} Deva   ·   ${m} Manusya`;
    const names = ['asura-1', ...Array.from({length:d}, (_,i) => 'deva-'+(i+1)),
      ...Array.from({length:m}, (_,i) => 'manusya-'+(i+1))];
    fields.innerHTML = names.map(id => `<label>${id}<input type="number" min="1024" max="65535"
      name="${id}" value="${esc(ports.get(id))}" placeholder="自动"></label>`).join('');
  }
  form.elements.devas.oninput = form.elements.manusyas.oninput = topology;
  form.addEventListener('invalid', e => { if (e.target.closest('details')) $('details', form).open = true; }, true);
  topology();
}

export function copyCluster(name, submit) {
  open('复制集群配置', `<p>复制 <b>${esc(name)}</b> 的进程规格到新集群。将重新分配端口和工作目录，数据和日志保持独立。</p>${nameField}`,
    '创建副本', submit);
}

export function confirmAction(title, reason, target, submit) {
  const form = open(title, `<p class="warning">${icon('alert',20)}<span>${esc(reason)}</span></p>
    ${target ? `<label>请输入 <b>${esc(target)}</b> 确认操作<input autofocus required autocomplete="off" name="confirm"></label>` : ''}`,
    '确认操作', async data => {
      if (target && data.confirm !== target) throw new Error('输入的名称不匹配');
      await submit(data);
    }, true);
  if (target) {
    const input = form.elements.confirm;
    const control = $('button[type="submit"]', form);
    control.disabled = true;
    input.oninput = () => { control.disabled = input.value !== target; };
  }
}

export function instanceInfo(row) {
  open('启动参数 · ' + row.id, `<dl>
    <dt>监听地址</dt><dd>${esc(row.endpoint)}</dd>
    <dt>工作目录</dt><dd>${esc(row.directory)}</dd>
    <dt>启动参数</dt><dd>${row.args.map(esc).join('<br>')}</dd>
  </dl>`, '知道了', () => {});
}

export function systemInfo(info) {
  open('系统信息', `<dl>
     <dt>Web 控制台</dt><dd>v${esc(info.web)}</dd>
     <dt>pctl</dt><dd>v${esc(info.pctl)}</dd>
     <dt>已安装的核心版本</dt><dd>${esc(info.core?.version || info.core_error?.message || '未安装')}</dd>
     <dt>数据目录</dt><dd>${esc(info.home)}</dd>
    </dl><p class="warning">${icon('alert',20)}<span>当前未启用登录认证。可访问本页面的人员均可查看日志、启停及删除集群。</span></p>`,
    '知道了', () => {});
}
