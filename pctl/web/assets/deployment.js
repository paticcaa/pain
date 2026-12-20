import { t } from './i18n.js';
import { $, button, esc, icon, request, roleLabels, roleNames } from './ui.js';
import { confirmAction, nameField, open } from './forms.js';
import { select, setValue } from './select.js';
import { packageField, setupPackages } from './packages.js';

const roles = Object.keys(roleLabels);
const limits = {yama:1, asura:31, oni:64};
const counts = items => Object.fromEntries(roles.map(role => [role,items.filter(i => i.role === role).length]));
const blanks = n => Array.from({length:n}, () => ({port:''}));

function machineList(form, config, scale, defaultHost) {
  const list = $('#machine-list',form);
  const addButton = $('[data-action=add-machine]',form);
  const machines = [];
  const update = () => {
    addButton.disabled = machines.length >= 96;
    machines.forEach(({row,locked},index) => {
      $('b',row).textContent = index + 1;
      $('[data-action=remove-machine]',row).disabled = locked || machines.length === 1;
    });
  };
  function add(host,port,locked) {
    const row = document.createElement('div');
    row.className = 'machine';
    row.innerHTML = `<b></b><label><span>${t.machineType}</span>
        ${select('',t.machineType,[['local',t.local],['remote',t.remote]],port?'remote':'local','mode')}</label>
      <label><span>${t.machineAddress}</span><input name="host" required autocomplete="off"
        maxlength="253" placeholder="node02" value="${esc(host)}"></label>
      <label><span>${t.pctlPort}</span><input name="pctl_port" type="number" required min="1024" max="65535"
        value="${port || 8080}"></label>${button('remove-machine',t.removeMachine,'trash','ghost icon-only')}`;
    const machine = {row,locked,slots:{yama:[],asura:[],oni:[]}};
    const mode = $('.mode',row);
    const portField = $('[name=pctl_port]',row);
    mode.onchange = () => {
      portField.disabled = locked || mode.value === 'local';
      portField.closest('label').hidden = mode.value === 'local';
    };
    mode.onchange();
    mode.disabled = $('[name=host]',row).disabled = locked;
    $('[data-action=remove-machine]',row).onclick = () => {
      machines.splice(machines.indexOf(machine),1);
      row.remove();
      update();
    };
    machines.push(machine);
    list.append(row);
    update();
  }
  for (const m of config?.machines || [{host:defaultHost}]) add(m.host,m.pctl_port,scale);
  if (config && !scale) {
    config.instances.forEach((i,order) => machines[i.machine].slots[i.role].push({port:i.port,order}));
  }
  addButton.onclick = () => {
    add('',8080,false);
    $('[name=host]',machines.at(-1).row).focus();
  };
  return () => {
    const hosts = new Set();
    for (const m of machines) {
      const input = $('[name=host]',m.row);
      m.host = input.value.trim().toLowerCase();
      m.pctl_port = $('.mode',m.row).value === 'remote' ? Number($('[name=pctl_port]',m.row).value) : null;
      const parts = m.host.split('.');
      const [a,b] = parts.map(Number);
      const internal = a === 10 || (a === 172 && b >= 16 && b <= 31) || (a === 192 && b === 168);
      const ipv4 = (internal || a === 127) && parts.length === 4 &&
        parts.every(n => /^(0|[1-9]\d{0,2})$/.test(n) && Number(n) <= 255);
      const hostname = /^[a-z]/.test(m.host) && parts.every(n =>
        /^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$/.test(n));
      if (!ipv4 && !hostname) {
        input.focus();
        throw new Error(t.invalidHost);
      }
      if (hosts.has(m.host)) {
        input.focus();
        throw new Error(t.duplicateMachine(m.host));
      }
      hosts.add(m.host);
    }
    if (machines.some(m => m.pctl_port) && machines.some(m => m.host.startsWith('127.')) &&
        machines.some(m => /^\d/.test(m.host) && !m.host.startsWith('127.'))) throw new Error(t.mixedNetwork);
    return machines;
  };
}

// Templates describe role counts by position. Swapping a machine never copies
// the template author's IP addresses, reserved ports or deployment package.
function templatesPanel(form, machines, saved, draw, validate, first) {
  const select = $('#template',form);
  const remove = $('[data-action=delete-template]',form);
  const editor = $('#template-editor',form);
  const input = $('#template-name',form);
  const status = $('#template-status',form);
  const presets = [
    {name:t.balanced,roles:machines.map((_,i) => ({
      yama:Number(i === 0), asura:i < 31 ? Math.max(1,Math.ceil((3 - i)/machines.length)) : 0, oni:Number(i < 64)
    }))},
    {name:t.minimal,roles:[{yama:1,asura:1,oni:1}]},
  ];
  let templates;
  function options() {
    templates = presets.concat(saved);
    setValue(select,'',[['',t.custom],...templates.map((template,i) => [
      String(i),template.name + (i < presets.length ? '' : ' · ' + t.machineCount(template.roles.length)),
      template.roles.length > machines.length
    ])]);
    remove.hidden = true;
  }
  function custom() {
    setValue(select,'');
    remove.hidden = true;
    status.hidden = true;
  }
  function apply() {
    const template = templates[select.value];
    remove.hidden = !template || Number(select.value) < presets.length;
    status.hidden = editor.hidden = true;
    if (!template) return;
    machines.forEach((m,index) => {
      for (const role of roles) m.slots[role] = blanks(template.roles[index]?.[role] || 0);
    });
    draw();
  }
  function message(text,failed = false) {
    status.hidden = false;
    status.classList.toggle('warn',failed);
    status.textContent = text;
  }
  async function change(action, data) {
    const result = await request('/templates/' + action,data);
    saved.splice(0,saved.length,...result.templates);
    options();
  }
  options();
  select.onchange = apply;
  $('[data-action=save-template]',form).onclick = () => {
    editor.hidden = !editor.hidden;
    status.hidden = true;
    if (!editor.hidden) input.focus();
  };
  const control = $('[data-action=store-template]',form);
  input.onkeydown = event => {
    if (event.key === 'Enter' && !event.isComposing) {
      event.preventDefault();
      control.click();
    }
  };
  control.onclick = async () => {
    for (const amount of form.querySelectorAll('.amount')) {
      if (!amount.reportValidity()) return;
    }
    control.disabled = true;
    try {
      validate();
      const name = input.value.trim();
      if (!name) throw new Error(t.required);
      const slots = machines.map(m => Object.fromEntries(roles.map(role => [role,m.slots[role].length])));
      await change('create',{name,roles:slots});
      setValue(select,String(templates.findIndex((item,i) => i >= presets.length && item.name === name)));
      remove.hidden = false;
      input.value = '';
      editor.hidden = true;
      message(t.templateSaved);
    } catch (error) { message(error.message,true); }
    finally { control.disabled = false; }
  };
  remove.onclick = () => {
    const {name} = templates[select.value];
    confirmAction(t.deleteTemplate,t.confirmDeleteTemplate(name),'',async () => {
      await change('delete',{name});
      message(t.templateDeleted);
    });
  };
  if (first) { setValue(select,'0'); apply(); }
  return custom;
}

function roleEditor(form, machines, existing, scale, templates, first) {
  const panel = $('#roles',form);
  const base = counts(existing);
  const editable = scale ? ['asura','oni'] : roles;
  let custom, totals, assignments;

  function ports() {
    totals = {...base};
    assignments = [];
    for (const role of editable) {
      const slots = [];
      machines.forEach((m,index) => {
        const row = $(`[data-group="${role}"] [data-index="${index}"]`,panel);
        const area = $('.port-fields',row);
        area.replaceChildren();
        m.slots[role].forEach(slot => slots.push({slot,area,host:m.host}));
      });
      slots.sort((a,b) => (a.slot.order ?? Infinity) - (b.slot.order ?? Infinity));
      for (const {slot,area,host} of slots) {
        const id = role + '-' + (++totals[role]);
        const label = document.createElement('label');
        label.innerHTML = `${id}<input type="number" name="${id}" min="1024" max="65535"
          placeholder="${t.automatic}" value="${esc(slot.port)}">`;
        const field = $('input',label);
        field.oninput = () => { slot.port = field.value; };
        area.append(label);
        assignments.push({id,host,field});
      }
      $(`[data-group="${role}"] .count`,panel).textContent = scale ? '+' + slots.length : slots.length;
    }
    $('#summary',form).textContent = roles.map(r => `${totals[r]} ${roleLabels[r]}`).join(' · ');
  }

  function draw() {
    panel.innerHTML = editable.map(role => `<section class="role-group" data-group="${role}">
      <h3><span class="role-dot ${role}">${roleNames[role]}</span>${roleLabels[role]}
        <span class="count"></span></h3>
      ${machines.map((m,i) => {
        const n = m.slots[role].length;
        const old = existing.filter(row => row.machine === i && row.role === role).length;
        const max = limits[role] - base[role];
        const rs = role === 'yama';
        return `<div class="assignment" data-index="${i}">
          <label class="check"><input type="${rs?'radio':'checkbox'}" name="${role}-hosts"
            value="${i}" ${n ? 'checked' : ''} ${max ? '' : 'disabled'}>
            <span>${esc(m.host)}${scale ? `<small>${t.currentCount(old)}</small>` : ''}</span></label>
          ${rs ? '' : `<label class="quantity">${scale?t.addCount:t.quantity}
            <input type="number" class="amount" min="1" max="${max}" value="${n || 1}"
              name="${role}-count-${i}" required ${n ? '' : 'disabled'}></label>`}
          <div class="port-fields"></div>
        </div>`;
      }).join('')}</section>`).join('');
    for (const group of panel.querySelectorAll('.role-group')) {
      const role = group.dataset.group;
      for (const row of group.querySelectorAll('.assignment')) {
        const index = Number(row.dataset.index);
        const check = $('.check input',row);
        const amount = $('.amount',row);
        function update() {
          if (role === 'yama') {
            for (const m of machines) m.slots.yama = [];
            machines[index].slots.yama = blanks(1);
          } else {
            amount.disabled = !check.checked;
            if (check.checked && !amount.validity.valid) return;
            const size = check.checked ? Number(amount.value) : 0;
            const slots = machines[index].slots[role];
            slots.splice(size);
            slots.push(...blanks(size - slots.length));
          }
          custom?.();
          ports();
        }
        check.onchange = update;
        if (amount) amount.oninput = update;
      }
    }
    ports();
  }

  function validate() {
    if (totals.yama !== 1 || totals.asura < 1 || totals.asura > 31 || totals.oni < 1 || totals.oni > 64) {
      throw new Error(t.invalidRoles);
    }
    if (scale && !assignments.length) throw new Error(t.noGrowth);
  }
  draw();
  if (!scale) custom = templatesPanel(form,machines,templates,draw,validate,first);
  return () => {
    validate();
    const reserved = new Map(existing.map(i => [`${machines[i.machine].host}:${i.port}`,i.id]));
    for (const m of machines) if (m.pctl_port) reserved.set(`${m.host}:${m.pctl_port}`,'pctl');
    const data = {
      machines:machines.map(({host,pctl_port}) => ({host,pctl_port})),
      asuras:totals.asura, onis:totals.oni, placements:{}, ports:{}
    };
    for (const {id,host,field} of assignments) {
      const port = Number(field.value);
      const key = host + ':' + port;
      if (port && reserved.has(key)) {
        field.focus();
        throw new Error(t.duplicatePort(reserved.get(key),id));
      }
      if (port) reserved.set(key,id);
      data.placements[id] = host;
      data.ports[id] = port;
    }
    return data;
  };
}

function templateField() {
  return `<div class="template-field">
    <label for="template">${t.template}</label>
    <div class="line">
      ${select('template',t.template)}
      ${button('save-template',t.saveTemplate,'plus')}
      ${button('delete-template',t.deleteTemplate,'trash','ghost icon-only warn')}
    </div>
    <small>${t.templateHint}</small>
    <div class="line" hidden id="template-editor">
      <input id="template-name" autocomplete="off" maxlength="48" placeholder="${t.templateName}" aria-label="${t.templateName}">
      ${button('store-template',t.storeTemplate)}
    </div>
    <small id="template-status" role="status" hidden></small>
  </div>`;
}

export async function configure(cluster, info, submit, scale = false) {
  const config = cluster?.config;
  const [{packages},{templates}] = scale ? [{},{}] : await Promise.all([request('/packages'),request('/templates')]);
  const title = scale ? t.scale : config ? t.editCluster : t.createCluster;
  const form = open(title + (config ? ' · ' + config.name : ''), `
    <div class="deployment-steps"><span aria-current="step"><b>1</b>${t.machines}</span>
      ${icon('right',16)}<span><b>2</b>${t.configureRoles}</span></div>
    <fieldset id="machines-step">
      ${config ? '' : nameField()}
      <div class="line machine-head"><strong>${t.machines}</strong>
        ${button('add-machine',t.addMachine,'plus','link')}</div>
      <div id="machine-list"></div>
      <small>${scale ? t.scaleMachineHint : t.machineHint}</small>
      <small class="remote-hint">${t.bootstrapHint}</small>
      ${scale ? '' : packageField()}
    </fieldset>
    <fieldset id="roles-step" hidden disabled>
      ${scale ? `<p class="muted scale-plan">${t.scaleHint}</p>` : templateField()}
      <div class="plan-summary"><strong>${scale ? t.scalePlan : t.planTitle}</strong>
        <span id="summary"></span></div>
      <small>${t.roleHint}</small>
      <div id="roles"></div>
      ${scale ? '' : `<label class="check tracing"><input type="checkbox" name="tracing"
        ${(config?.tracing ?? info.monitoring) ? 'checked' : ''}>${t.tracing}</label><small>${t.deployHint}</small>`}
    </fieldset>`, t.next, async () => {
    if (!stepOne.hidden) {
      const machines = readMachines();
      readRoles = roleEditor(form,machines,scale ? config.instances : [],scale,templates,!config && !readRoles);
      step(true);
      return false;
    }
    const data = readRoles();
    if (!scale) {
      if (!config) data.name = form.elements.name.value.trim();
      data.package = $('#package',form).value;
      data.tracing = form.elements.tracing.checked;
    }
    stepTwo.disabled = back.disabled = true;
    if (scale) commit.textContent = t.preparing;
    try { return await submit(data); }
    finally {
      stepTwo.disabled = back.disabled = false;
      if (scale) commit.textContent = t.startAdded;
    }
  });
  const stepOne = $('#machines-step',form);
  const stepTwo = $('#roles-step',form);
  const commit = $('button[type=submit]',form);
  commit.insertAdjacentHTML('beforebegin',button('previous',t.previous,'back'));
  const back = $('[data-action=previous]',form);
  const readMachines = machineList(form,config,scale,info.default_host);
  let readRoles;
  if (!scale) setupPackages(form,info,packages,config?.package);
  function step(second) {
    stepOne.hidden = stepOne.disabled = second;
    stepTwo.hidden = stepTwo.disabled = back.hidden = !second;
    $('.alert',form).hidden = true;
    $('.dialog-body',form).scrollTop = 0;
    const steps = $('.deployment-steps',form).children;
    steps[second ? 0 : 2].removeAttribute('aria-current');
    steps[second ? 2 : 0].setAttribute('aria-current','step');
    commit.textContent = second ? (scale ? t.startAdded : t.save) : t.next;
  }
  back.hidden = true;
  back.onclick = () => step(false);
}
