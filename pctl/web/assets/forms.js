import { errorMessage, t } from './i18n.js';
import { $, button, esc, icon } from './ui.js';

export function subdialog(id) {
  const dialog = document.createElement('dialog');
  dialog.id = id;
  dialog.setAttribute('aria-labelledby',id + '-title');
  dialog.addEventListener('close',() => dialog.remove(),{once:true});
  document.body.append(dialog);
  return dialog;
}

export const nameField = (label = t.clusterName, example = t.nameExample) => `<label>${label}<input name="name" autofocus required autocomplete="off" maxlength="48"
    pattern="[a-zA-Z0-9][a-zA-Z0-9_\\-]*" placeholder="${example}"></label>
    <small>${t.nameHint}</small>`;

export function open(title, content, submit, fn, danger = false) {
  const dialog = $('#modal').open ? subdialog('confirmation') : $('#modal');
  dialog.innerHTML = `<form>
    <div class="dialog-head"><h2 id="${dialog.getAttribute('aria-labelledby')}">${esc(title)}</h2>${button('close',t.close,'close','icon-only ghost')}</div>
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
  form.addEventListener('input', ({target}) => {
    target.setCustomValidity('');
    $('.alert',form).hidden = true;
  }, true);
  for (const control of form.querySelectorAll('[data-action="close"]')) control.onclick = () => dialog.close();
  form.onsubmit = async event => {
    event.preventDefault();
    const alert = $('.alert', form);
    const commit = $('button[type="submit"]', form);
    alert.hidden = true;
    commit.disabled = true;
    try {
      if (await fn(Object.fromEntries(new FormData(form))) === false) {
        commit.disabled = false;
        return;
      }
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

export function approveUpgrade(name, action, plan) {
  const {agents,manager,version,build} = plan;
  const release = (version,hash) => `<code title="SHA-256 · ${esc(hash)}">${version ? 'v' + esc(version) : t.oldBuild} · ${esc(hash.slice(0,10))}</code>`;
  const rows = agents.map(a => `<li><code>${esc(a.addr)}</code>${release(a.version,a.build)}</li>`).join('');
  // A deployment normally spans several machines. List its ID only once.
  const archives = new Map();
  for (const agent of agents) {
    for (const id of agent.archive) {
      if (!archives.has(id)) archives.set(id,[]);
      archives.get(id).push(agent.addr);
    }
  }
  const archive = Array.from(archives, ([id,hosts]) => `<code>${esc(id)}${hosts.length === agents.length
    ? '' : ' · ' + hosts.map(esc).join(', ')}</code>`).join('');
  return new Promise(resolve => {
    let accepted = false;
    const form = open(t.upgradeAgents + ' · ' + name, `
      <p>${t.upgradeReason(agents.length)}</p>
      <div class="agent-plan">
        <div><strong>${t.targetBuild}</strong>${release(version,build)}</div>
        <ul>${rows}</ul>
      </div>
      <p>${t.upgradeEffect(`<code>${esc(manager)}</code>`)}</p>
      ${archive ? `<p class="warning">${icon('alert',18)}<span>${t.archiveEffect}${archive}</span></p>` : ''}
      <small>${t.upgradeBackup}</small>`,
      t.upgradeContinue[action], () => { accepted = true; });
    form.closest('dialog').addEventListener('close', () => resolve(accepted), {once:true});
    $('.dialog-foot [data-action=close]',form).focus({preventScroll:true});
  });
}

export function instanceInfo(row) {
  open(t.arguments + ' · ' + row.id, `<dl>
    <dt>${t.listenAddress}</dt><dd>${esc(row.endpoint)}</dd>
    <dt>${t.workDir}</dt><dd>${esc(row.directory)}</dd>
    <dt>${t.nextArguments}</dt><dd>${row.args.length ? row.args.map(esc).join('<br>') : esc(row.error)}</dd>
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
  const available = members.filter(m => m?.online && m.node.role === 'asura').length;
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
