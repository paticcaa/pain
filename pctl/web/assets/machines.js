import { t } from './i18n.js';
import { $, button, copyText, esc, icon, input, request, snow, toast } from './ui.js';
import { requestOperation } from './forms.js';

const machine = ({host,pctl_port}) => ({host,name:host,pctl_port,slots:{yama:[],asura:[],oni:[]}});
const address = m => (m.name ?? m.host) + (m.pctl_port ? ':' + m.pctl_port : '');

function status(state, result, target) {
  if (state === 'failed') {
    const issue = Object.hasOwn(t.machineFailures,result.issue) ? result.issue : 'unknown';
    const [label, reason] = t.machineFailures[issue];
    return snow('machineIssue',{label,reason,target,error:result.error,
      original:t.originalError,copy:t.copyText,close:t.close});
  }
  const label = {ready:t.daemonReady,checking:t.checkingDaemon,waiting:t.pendingMachine}[state];
  return `<span class="machine-result">${icon(state === 'ready' ? 'circle' : 'clock')}${label}</span>`;
}

export function machineList(form, config, scale, defaultHost) {
  const step = $('#machines-step',form);
  const commit = $('button[type=submit]',form).closest('rinne-ui').control;
  const section = $('#machine-selection',form);
  section.innerHTML = `
    <label>${config ? t.addRemote : t.remoteList}
      ${snow('textarea',{name:'remote',rows:3,autocomplete:'off',spellcheck:false,autocapitalize:'off',
        'aria-describedby':'machine-format machine-error',placeholder:'10.0.0.12-14\nnode[01-03]:8181\n10.0.0.25:8081'})}</label>
    <small id="machine-format">${t.machineFormat}</small>
    <div class="machine-options">
      <div class="local-machine">
        ${snow('checkbox',{name:'include_local',checked:!config,text:t.includeLocal})}
        ${input({name:'host',autocomplete:'off',required:true,maxlength:253,value:defaultHost,'aria-label':t.localAddress})}
      </div>
      <label>${t.defaultPort}${input({name:'pctl_port',type:'number',min:1024,max:65535,required:true,value:8080})}</label>
    </div>
    <small id="machine-error" class="warn" role="alert" hidden></small>
    <div class="line machine-head"><strong>${t.previewMachines}</strong>
      <span id="machine-summary" role="status"></span>
      ${snow('checkbox',{name:'failed',text:t.onlyFailed})}
    </div>
    <ol id="machine-list"></ol>
    <small class="prepare-hint">${icon('info')}<span>${scale ? t.scaleMachineHint + ' ' : ''}${t.prepareHint}</span></small>`;
  const {remote,include_local:include,host,failed,pctl_port:port} = form.elements;
  const list = $('#machine-list',section);
  list.addEventListener('copy-error',event => copyText(event.detail).catch(e => toast(e.message,true)));
  const filterControl = failed.closest('rinne-ui');
  filterControl.hidden = true;
  const summary = $('#machine-summary',section);
  const error = $('#machine-error',section);
  const existing = (config?.machines || []).map(machine);
  if (config && !scale) {
    config.instances.forEach((i,order) => existing[i.machine].slots[i.role].push({port:i.port,order}));
  }
  let machines = existing.slice();
  let duplicates = 0;
  let revision = 0, timer, valid = false;

  function update(pending = false) {
    const ready = machines.filter(m => m.result?.ready).length;
    const checked = machines.length && machines.every(m => m.result);
    const count = pending || ready || checked ? t.preparedCount(ready,machines.length) : t.machineCount(machines.length);
    summary.textContent = count + (duplicates ? ' · ' + t.duplicates(duplicates) : '');
    commit.setText(pending ? t.preparing : !checked ? t.prepareNext :
      ready === machines.length ? t.toRoles : t.retryFailed);
    filterControl.hidden = !machines.some(m => m.result && !m.result.ready);
    if (filterControl.hidden && failed.checked) failed.click();
    const scroll = list.scrollTop;
    list.innerHTML = machines.map((m,index) => {
      const {result} = m;
      const state = result?.ready ? 'ready' : pending ? 'checking' : result ? 'failed' : 'waiting';
      const name = m.host === m.name ? m.name : m.name + ' → ' + m.host;
      const locked = scale && index < existing.length;
      return `<li class="machine" data-state="${state}" ${locked ? 'data-locked' : ''}>
        ${snow('number',{text:index+1})}<code title="${esc(name)}">${esc(name)}</code>
        <span class="machine-port">${m.pctl_port || t.local}</span>
        ${status(state,result,name + (m.pctl_port ? ':' + m.pctl_port : ''))}
        ${locked ? '' : button('remove-machine',t.removeMachine(m.name),'trash','ghost icon-only','',index)}</li>`;
    }).join('');
    list.scrollTop = scroll;
    filter();
  }

  function filter() {
    for (const row of list.children) row.hidden = failed.checked && !['failed','checking'].includes(row.dataset.state);
  }
  failed.onchange = filter;

  function invalid(message, field, submit, token) {
    error.textContent = message;
    error.hidden = false;
    field.setAttribute('aria-invalid','true');
    list.hidden = true;
    $('.machine-head',section).hidden = true;
    if (submit) {
      field.focus();
      if (token) field.setSelectionRange(token.index,token.index + token[0].length);
    }
    return false;
  }

  // Keep source offsets in the browser. Expansion is shared with pctl and never resolves DNS.
  async function preview(submit = false) {
    clearTimeout(timer);
    if (!form.isConnected) return false;
    if (valid) return true;
    const current = ++revision;
    const values = existing.map(address);
    if (include.checked) {
      if (host.value.includes(':')) return invalid(t.invalidHost,host,submit);
      values.push(host.value.trim());
    }
    const start = values.length;
    const tokens = Array.from(remote.value.matchAll(/[^\s,，]+/g));
    for (const [value] of tokens) values.push(value.includes(':') ? value : value + ':' + port.value);
    if (!values.length) return invalid(t.noMachines,remote,submit);
    let data;
    try {
      data = await request('/machines/preview',values);
    } catch (e) {
      if (current === revision && form.isConnected) return invalid(e.message,remote,submit);
      return false;
    }
    if (current !== revision || !form.isConnected) return false;
    if (data.issue) {
      const token = tokens[data.index-start];
      const reason = t.machineIssues[data.issue] || t.invalidHost;
      if (!token) return invalid(reason,host,submit);
      const line = remote.value.slice(0,token.index).split('\n').length;
      return invalid(t.inputProblem(line,token[0],reason),remote,submit,token);
    }
    const prior = new Map(machines.map(m => [address(m),m]));
    machines = data.machines.map(target => {
      const m = prior.get(address(target)) || machine(target);
      const token = tokens[target.input-start];
      m.explicitPort = token?.[0].includes(':');
      return m;
    });
    duplicates = data.duplicates;
    valid = true;
    list.inert = false;
    error.hidden = true;
    list.hidden = $('.machine-head',section).hidden = false;
    update();
    return true;
  }

  function changed() {
    ++revision;
    clearTimeout(timer);
    valid = false;
    list.inert = true;
    error.hidden = true;
    for (const field of [host,remote]) field.removeAttribute('aria-invalid');
    $('.local-machine',section).hidden = existing.some(m => !m.pctl_port);
    host.disabled = !include.checked;
    if (failed.checked) failed.click();
    commit.setText(t.prepareNext);
    timer = setTimeout(() => preview(),120);
  }
  for (const field of [host,include,remote,port]) field.oninput = changed;
  list.onclick = event => {
    const remove = event.target.closest('[data-action=remove-machine]');
    if (!remove) return;
    const index = Number(remove.dataset.id);
    remote.focus();
    if (index < existing.length) existing.splice(index,1);
    else if (!machines[index].pctl_port) return include.click();
    else {
      remote.value = machines.slice(existing.length).filter(m => m.pctl_port && m !== machines[index])
        .map(m => m.explicitPort ? address(m) : m.name).join('\n');
    }
    changed();
  };
  changed();

  async function prepare() {
    if (!await preview(true)) return;
    const hosts = new Set();
    for (const m of machines) {
      if (hosts.has(m.host)) throw new Error(m.host + ' · ' + t.machineIssues.alias);
      hosts.add(m.host);
    }
    if (machines.some(m => m.pctl_port) && machines.some(m => m.host.startsWith('127.')) &&
        machines.some(m => /^\d/.test(m.host) && !m.host.startsWith('127.'))) throw new Error(t.mixedNetwork);
    const todo = machines.filter(m => !m.result?.ready);
    if (!todo.length) return machines;
    // Check new names with the pinned addresses too, so a DNS alias cannot hide a duplicate.
    const batch = todo.some(m => !/^\d/.test(m.host)) ? machines : todo;
    const body = {machines:batch.map(({host,pctl_port}) => ({host,pctl_port}))};
    const name = config?.name || form.elements.name.value.trim();
    step.disabled = true;
    update(true);
    try {
      const response = await requestOperation('/machines/prepare',body,name,'prepare')
        .catch(e => {
          if (e.machines) return e;
          if (e.issue === 'alias') throw new Error(e.hosts.join(' / ') + ' → ' + e.host + ' · ' + t.machineIssues.alias);
          if (e.issue === 'network') throw new Error(t.mixedNetwork);
          if (Object.hasOwn(t.machineIssues,e.issue)) throw new Error(e.host + ' · ' + t.machineIssues[e.issue]);
          throw e;
        });
      if (!response || !form.isConnected) return;
      batch.forEach((m,index) => {
        m.result = response.machines[index];
        m.host = m.result.host;
      });
      if (machines.every(m => m.result.ready)) return machines;
    } finally {
      step.disabled = false;
      if (form.isConnected) {
        update();
        $('.machine[data-state=failed]',list)?.scrollIntoView({block:'nearest'});
      }
    }
  }
  return {prepare,update};
}
