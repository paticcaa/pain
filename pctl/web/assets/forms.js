import { errorMessage, t } from './i18n.js';
import { $, button, esc, icon, roleLabels } from './ui.js';

const dialog = $('#modal');
const nameField = (label = t.clusterName, example = t.nameExample) => `<label>${label}<input name="name" autofocus required autocomplete="off" maxlength="48"
    pattern="[a-zA-Z0-9][a-zA-Z0-9_\\-]*" placeholder="${example}"></label>
    <small>${t.nameHint}</small>`;

function open(title, content, submit, fn, danger = false) {
  dialog.innerHTML = `<form>
    <div class="dialog-head"><h2 id="dialog-title">${esc(title)}</h2>${button('close',t.close,'close','icon-only ghost')}</div>
    <div class="dialog-body">${content}<p class="alert" role="alert" hidden></p></div>
    <div class="dialog-foot">${button('close',t.cancel)}<button class="${danger?'danger':'primary'}" type="submit">${submit}</button></div>
  </form>`;
  const form = $('form', dialog);
  // Browser validation messages otherwise follow the browser, even after a language switch.
  form.addEventListener('invalid', ({target}) => {
    const section = target.closest('details');
    if (section) section.open = true;
    const message = target.validity.valueMissing ? t.required
      : target.type === 'number' ? t.numberRange(target.min, target.max) : t.nameHint;
    target.setCustomValidity(message);
  }, true);
  form.addEventListener('input', ({target}) => target.setCustomValidity(''));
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
  const form = open(edit ? t.editCluster + ' · ' + cluster.name : t.createCluster, `
    ${edit ? '' : nameField()}
    <section class="template">
      <div class="line"><strong>${t.singleHost}</strong><span class="tag">${t.local}</span></div>
      <p id="summary"></p>
      <small>${t.deployHint}</small>
    </section>
    <details><summary>${icon('down')} ${t.advanced}</summary>
      <label>${t.host}<input name="host" required value="${esc(cluster?.host || info.default_host)}"></label>
      <div class="pair"><label>${t.instances(roleLabels.asura)}<input type="number" name="asuras" min="1" max="31" required value="${count('asura',3)}"></label>
        <label>${t.instances(roleLabels.oni)}<input type="number" name="onis" min="1" max="64" required value="${count('oni',1)}"></label></div>
      <label class="check"><input type="checkbox" name="tracing" ${(cluster?.config.tracing ?? info.monitoring) ? 'checked' : ''}>${t.tracing}</label>
      <p class="caption">${t.ports}</p><small>${t.portsHint}</small>
      <div id="ports" class="pair"></div>
    </details>`, t.save, async data => {
    const request = {
      host: data.host.trim(), tracing: Boolean(data.tracing),
      asuras: Number(data.asuras), onis: Number(data.onis), ports: {},
    };
    const octets = request.host.split('.');
    if (octets.length !== 4 || octets.some(n => !/^(0|[1-9]\d{0,2})$/.test(n) || Number(n) > 255)) {
      $('details', form).open = true;
      form.elements.host.focus();
      throw new Error(t.invalidHost);
    }
    if (!edit) request.name = data.name.trim();
    const assigned = new Map();
    for (const input of form.querySelectorAll('#ports input')) {
      if (input.value && assigned.has(input.value)) {
        $('details', form).open = true;
        input.focus();
        throw new Error(t.duplicatePort(assigned.get(input.value), input.name));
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
    const counts = {
      yama: 1,
      asura: Math.min(31, Math.max(1, Number(form.elements.asuras.value))),
      oni: Math.min(64, Math.max(1, Number(form.elements.onis.value))),
    };
    const roles = Object.entries(counts);
    $('#summary', form).textContent = roles.map(([role,n]) => `${n} ${roleLabels[role]}`).join(' · ');
    const names = roles.flatMap(([role,n]) => Array.from({length:n}, (_,i) => `${role}-${i+1}`));
    fields.innerHTML = names.map(id => `<label>${id}<input type="number" min="1024" max="65535"
      name="${id}" value="${esc(ports.get(id))}" placeholder="${t.automatic}"></label>`).join('');
  }
  form.elements.asuras.oninput = form.elements.onis.oninput = topology;
  topology();
}

export function copyCluster(name, submit) {
  open(t.copyCluster, `<p>${t.copyHint(`<b>${esc(name)}</b>`)}</p>${nameField()}`,
    t.createCopy, submit);
}

export function confirmAction(title, reason, target, submit) {
  const form = open(title, `<p class="warning">${icon('alert',20)}<span>${esc(reason)}</span></p>
    ${target ? `<label>${t.typeToConfirm(`<b>${esc(target)}</b>`)}<input autofocus required autocomplete="off" name="confirm"></label>` : ''}`,
    t.confirm, async data => {
      if (target && data.confirm !== target) throw new Error(t.mismatch);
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
  open(t.arguments + ' · ' + row.id, `<dl>
    <dt>${t.listenAddress}</dt><dd>${esc(row.endpoint)}</dd>
    <dt>${t.workDir}</dt><dd>${esc(row.directory)}</dd>
    <dt>${t.arguments}</dt><dd>${row.args.map(esc).join('<br>')}</dd>
  </dl>`, t.ok, () => {});
}

export function systemInfo(info) {
  open(t.systemInfo, `<dl>
     <dt>${t.webConsole}</dt><dd>v${esc(info.web)}</dd>
     <dt>pctl</dt><dd>v${esc(info.pctl)}</dd>
     <dt>${t.core}</dt><dd>${esc(info.core?.version || (info.core_error ? errorMessage(info.core_error) : t.notInstalled))}</dd>
     <dt>${t.dataDir}</dt><dd>${esc(info.home)}</dd>
    </dl><p class="warning">${icon('alert',20)}<span>${t.authentication}</span></p>`,
    t.ok, () => {});
}

export function createPool(cluster, submit) {
  const members = cluster.instances.map(row => row.membership).concat(cluster.external_members || []);
  const available = members.filter(m => m?.online && m.node.role === 'MS').length;
  const form = open(t.createPool + ' · ' + cluster.name, `
    ${nameField(t.poolName,t.poolExample)}
    <label class="caption">${t.replicas}<input name="replicas" type="number" required min="1" max="${available}" value="3"></label>
    <small>${available ? t.available(available) : t.noServers}</small>
    <details><summary>${icon('down')} ${t.customKeys}</summary>
      <label>${t.splitKeys}<textarea name="keys" rows="4" placeholder="/db/t100/&#10;/db/t200/"></textarea></label>
      <small>${t.splitHint}</small>
    </details>
    <section class="template"><div class="line"><strong id="pool-plan"></strong><span class="tag">Raft</span></div>
    <small>${t.accessHint}</small></section>`,
    t.createPool, data => submit({name:data.name, replicas:Number(data.replicas), split_keys:keys()}));
  $('button[type="submit"]', form).disabled = !available;
  const keys = () => form.elements.keys.value.split('\n').map(s => s.trim()).filter(Boolean);
  function summary() {
    const count = keys().length;
    const partitions = count ? count + 1 : 12;
    $('#pool-plan', form).textContent = t.plan(partitions, partitions * Number(form.elements.replicas.value));
  }
  form.oninput = summary;
  summary();
}

export function poolInfo(pool) {
  open(t.distribution + ' · ' + pool.name, `
    <p>${esc(t.placement(pool.partitions.length, pool.replica_count))}</p>
    <dl class="partition-list">${pool.partitions.map(p => `
      <dt>#${p.id}　<code>[${esc(p.start_key || '−∞')}, ${esc(p.end_key || '+∞')})</code></dt>
      <dd>${p.peers.map(peer => `<span>${esc(peer)}${peer === p.leader ? ' · Leader' : ''}
        ${p.active_peers.includes(peer) ? '' : ' · ' + t.unreported}</span>`).join('')}</dd>`).join('')}</dl>`,
    t.ok, () => {});
}
