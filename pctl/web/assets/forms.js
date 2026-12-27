import { errorMessage, t } from './i18n.js';
import { $, button, dialogs, esc, icon, input, request, snow, submitButton } from './ui.js';

export const nameField = (label = t.clusterName, example = t.nameExample) => `<label>${label}${input({
    name:'name', autofocus:true, required:true, autocomplete:'off', maxlength:48,
    pattern:'[a-zA-Z0-9][a-zA-Z0-9_\\-]*', placeholder:example})}</label>
    <small>${t.nameHint}</small>`;

export function open(title, content, submit, fn) {
  const form = dialogs.show($('#modal') ? 'confirmation' : 'modal',title,t.close,`
    <div class="dialog-body">${content}<p class="alert" role="alert" hidden></p></div>
    <div class="dialog-foot">${button('close',t.cancel)}${submitButton(submit)}</div>
  `);
  // Browser validation messages otherwise follow the browser, even after a language switch.
  form.addEventListener('invalid', ({target}) => {
    const message = target.validity.valueMissing ? t.required
      : target.type === 'datetime-local' ? t.eventRangeError
      : target.type === 'number' ? t.numberRange(target.min, target.max) : t.nameHint;
    target.setCustomValidity(message);
  }, true);
  form.addEventListener('input', ({target}) => {
    target.setCustomValidity('');
    $('.alert',form).hidden = true;
  }, true);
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
      dialogs.close(form);
    } catch (error) {
      alert.textContent = error.message;
      alert.hidden = false;
      alert.scrollIntoView({block:'nearest'});
      commit.disabled = false;
    }
  };
  $('#toast').hidden = true;
  return form;
}

export function copyCluster(name, submit) {
  open(t.copyCluster, `<p>${t.copyHint(`<b>${esc(name)}</b>`)}</p>${nameField()}`,
    t.createCopy, submit);
}

export function eventFilters(filters, apply) {
  const time = name => input({name,type:'datetime-local',step:1,value:filters[name]});
  open(t.eventOptions,`<div class="event-fields">
    <label>${t.eventKind}${input({name:'kind',value:filters.kind,autofocus:true,placeholder:'pain.member.offline',maxlength:128})}</label>
    <label>${t.eventObject}${input({name:'object',value:filters.object,placeholder:'oni:1',maxlength:255})}</label>
    <label>${t.receivedSince}${time('since')}</label>
    <label>${t.receivedUntil}${time('until')}</label>
  </div><small>${t.eventFilterHint}</small>`,t.applyFilters, data => {
    const since = data.since && Date.parse(data.since);
    const until = data.until && Date.parse(data.until);
    if (since < 0 || until < 0 || (data.since && data.until && since >= until)) throw new Error(t.eventRangeError);
    apply({...data,kind:data.kind.trim(),object:data.object.trim()});
  });
}

export function confirmAction(title, reason, target, submit) {
  const form = open(title, `<p class="warning">${icon('alert',20)}<span>${esc(reason)}</span></p>
    ${target ? `<label>${t.typeToConfirm(`<b>${esc(target)}</b>`)}${input({autofocus:true,required:true,autocomplete:'off',name:'confirm'})}</label>` : ''}`,
    t.confirm, async data => {
      if (target && data.confirm !== target) throw new Error(t.mismatch);
      await submit(data);
    });
  if (target) {
    const input = form.elements.confirm;
    const control = $('button[type="submit"]', form);
    control.disabled = true;
    input.oninput = () => { control.disabled = input.value !== target; };
  }
}

// Keep the original inputs and confirm only the inventory we just reviewed.
export async function requestOperation(path, body, name, action) {
  const owner = $('#modal');
  for (;;) {
    try {
      return await request(path,body);
    } catch (error) {
      if (error.code !== 'confirmation_required' || error.impact?.kind !== 'upgrade_agents') throw error;
      if (owner && !owner.isConnected) return false;
      if (!await approveUpgrade(name,action,error.impact)) return false;
      body = {...body,confirm:error.confirm};
    }
  }
}

function approveUpgrade(name, action, plan) {
  const {agents,manager_id,version,build} = plan;
  const release = (version,hash) => `<code title="SHA-256 · ${esc(hash)}">${version ? 'v' + esc(version) : t.oldBuild} · ${esc(hash.slice(0,10))}</code>`;
  const rows = agents.map(a => `<li><code>${esc(a.addr)}</code>${release(a.version,a.build)}</li>`).join('');
  return new Promise(resolve => {
    let accepted = false;
    const form = open(t.upgradeAgents + ' · ' + name, `
      <p>${t.upgradeReason(agents.length)}</p>
      <div class="agent-plan">
        <div><strong>${t.targetBuild}</strong>${release(version,build)}</div>
        <ul>${rows}</ul>
      </div>
      <p>${t.upgradeEffect(`<code>${esc(manager_id)}</code>`)}</p>
      <small>${t.upgradeBackup}</small>`,
      t.upgradeContinue[action], () => { accepted = true; });
    form.addEventListener('close', () => resolve(accepted), {once:true});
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
     <dt>${t.core}</dt><dd>${esc(info.core?.version || (info.core_error ? errorMessage(info.core_error) : t.notInstalled))}</dd>
     <dt>${t.dataDir}</dt><dd>${esc(info.home)}</dd>
    </dl><p class="warning">${icon('alert',20)}<span>${t.authentication}</span></p>`,
    t.ok, () => {});
}

export function createPool(cluster, submit, draft) {
  const members = cluster.instances.map(row => row.membership).concat(cluster.external_members || []);
  const available = members.filter(m => m?.online && m.node.role === 'asura').length;
  const form = open(t.createPool + ' · ' + cluster.name, `
    ${nameField(t.poolName,t.poolExample)}
    <label class="caption">${t.replicas}${input({name:'replicas',type:'number',required:true,min:1,max:available,value:draft?.replicas ?? 3})}</label>
    <small>${available ? t.available(available) : t.noServers}</small>
    ${snow('disclosure',{label:t.customKeys,hint:t.splitHint,active:draft?.split_keys.length ? 'details' : undefined,
      field:{label:t.splitKeys,name:'keys',placeholder:'/db/t100/\n/db/t200/'}})}
    <section class="template"><div class="line"><strong id="pool-plan"></strong>${snow('tag',{text:'Raft'})}</div>
    <small>${t.accessHint}</small></section>`,
    t.createPool, data => submit({name:data.name, replicas:Number(data.replicas), split_keys:keys()}));
  if (draft) {
    form.elements.name.value = draft.name;
    form.elements.keys.value = draft.split_keys.join('\n');
  }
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
