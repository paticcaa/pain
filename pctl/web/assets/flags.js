import { t } from './i18n.js';
import { $, button, esc, icon, request, toast } from './ui.js';
import { open } from './forms.js';
import { select, setValue } from './select.js';

const choices = values => values.map(value => [value,value]);
const label = name => t.flagNames[name.replace(/^pain_(yama|asura|oni)_/,'')] || name;

// Keep the selected template as a snapshot. Only differences are cluster
// overrides, even after returning to the machine step or editing a draft.
export function roleFlags(config, specs) {
  let defaults = config?.template_flags || {};
  let changes = structuredClone(config?.flags || {});
  const filters = {};

  function load(values = {}) {
    defaults = values;
    changes = {};
  }

  function snapshot() {
    return Object.fromEntries(Object.entries(specs).map(([role,items]) => [role,
      Object.fromEntries(items.map(s => [s.name,changes[role]?.[s.name] ?? defaults[role]?.[s.name] ?? s.default]))
    ]));
  }

  function render(panel,role) {
    panel.innerHTML = `<div class="line"><h3>${t.roleFlags}</h3>
        <label class="search">${icon('search')}<input type="search" placeholder="${t.findFlag}"
          aria-label="${t.findFlag}" value="${esc(filters[role])}"></label>
      </div>
      <small class="flag-hint">${t.flagHint}</small>
      <small class="no-flags" hidden>${t.noFlags}</small>`;
    for (const spec of specs[role]) {
      const {name, min, runtime} = spec;
      const preset = defaults[role]?.[name];
      const base = preset ?? spec.default;
      const value = changes[role]?.[name] ?? base;
      const id = 'flag-' + role + '-' + name;
      const row = document.createElement('div');
      row.className = 'flag-row';
      row.dataset.flag = name;
      row.innerHTML = `<label for="${id}">${esc(label(name))}${runtime ? `<span class="tag">${t.liveFlag}</span>` : ''}
          <code>${esc(name)}</code></label>
        ${spec.choices.length ? select(id,name,choices(spec.choices),value) :
          `<input type="number" id="${id}" required min="${min}" max="2147483647" value="${esc(value)}" aria-label="${esc(name)}">`}
        <div class="flag-source"><small>${preset == null ? t.flagDefault : t.templateValue} ${esc(base)}</small>
          ${button('reset-flag',t.resetFlag,'refresh','link')}</div>`;
      const field = $('.select,input',row);
      const reset = $('[data-action=reset-flag]',row);
      function update() {
        const next = field.type === 'number' && field.validity.valid ? String(field.valueAsNumber) : field.value;
        reset.hidden = next === base;
        if (reset.hidden) {
          if (changes[role]) {
            delete changes[role][name];
            if (!Object.keys(changes[role]).length) delete changes[role];
          }
        } else (changes[role] ||= {})[name] = next;
      }
      field.oninput = update;
      reset.onclick = () => {
        if (spec.choices.length) setValue(field,base);
        else field.value = base;
        field.dispatchEvent(new Event('input',{bubbles:true}));
        field.focus({preventScroll:true});
      };
      update();
      panel.append(row);
    }
    const search = $('input[type=search]',panel);
    search.onkeydown = e => { if (e.key === 'Enter') e.preventDefault(); };
    search.oninput = () => {
      filters[role] = search.value;
      const query = search.value.trim().toLowerCase();
      for (const row of panel.querySelectorAll('.flag-row')) {
        row.hidden = !$('label',row).textContent.toLowerCase().includes(query);
      }
      $('.no-flags',panel).hidden = !!$('.flag-row:not([hidden])',panel);
    };
    search.oninput();
  }

  return {load,render,snapshot,data:() => ({template_flags:defaults,flags:changes})};
}

export function runtimeFlags(path, id, refresh) {
  let data;
  const form = open(t.runtimeFlags + ' · ' + id, `
    <div id="flag-status" role="status"><p></p>${button('reload-flags',t.refresh,'refresh')}</div>
    <fieldset class="runtime-flags" hidden>
      <div class="line"><label for="flag-name">${t.flagName}</label><code id="flag-pid"></code></div>
      ${select('flag-name',t.flagName)}
      <small id="flag-description"></small>
      <div class="flag-values">
        <div>${t.currentFlag}<code id="flag-current"></code></div>
        <div>${t.startupFlag}<code id="flag-startup"></code></div>
        <div>${t.roleValue}<code id="flag-role"></code></div>
      </div>
      <div class="line"><label for="flag-value">${t.newFlag}</label>${button('use-role',t.useRole,'refresh','link')}</div>
      ${select('flag-value',t.newFlag)}
      <label class="check"><input type="checkbox" name="persist">${t.persistFlag}</label>
      <small id="flag-effect" role="status"></small>
    </fieldset>`, t.applyFlag, async () => {
    if (controls.hidden || controls.disabled) return false;
    const {name,value:expected} = current();
    const body = {name,value:value.value,expected,pid:data.pid,persist:persist.checked};
    controls.disabled = true;
    try {
      await request(path,body);
    } catch (error) {
      if (error.code !== 'conflict') throw error;
      failed(error);
      return false;
    } finally { controls.disabled = false; }
    toast(id + ' · ' + (body.persist ? t.flagPersisted : t.flagApplied));
    await refresh();
  });
  const controls = $('.runtime-flags',form);
  const status = $('#flag-status',form);
  const reload = $('[data-action=reload-flags]',form);
  const commit = $('button[type=submit]',form);
  const input = $('#flag-name',form);
  const current = () => data.flags.find(s => s.name === input.value);
  const value = $('#flag-value',form);
  const persist = form.elements.persist;
  const reset = $('[data-action=use-role]',form);
  function update() {
    const flag = current();
    commit.disabled = !flag.reloadable ||
      (flag.value === value.value && (!persist.checked || flag.startup === value.value));
    reset.disabled = !flag.reloadable ||
      (value.value === flag.role_value && (persist.checked || flag.startup === flag.role_value));
    $('#flag-effect',form).textContent = !flag.reloadable ? t.flagReadOnly :
      !persist.checked ? t.temporaryHint(flag.startup) :
      value.value === flag.role_value ? t.clearFlagHint(id,value.value) : t.persistHint(id,value.value);
  }
  input.onchange = () => {
    const flag = current();
    $('#flag-description',form).textContent = label(flag.name);
    $('#flag-current',form).textContent = flag.value;
    $('#flag-startup',form).textContent = flag.startup;
    $('#flag-role',form).textContent = flag.role_value;
    setValue(value,flag.value,choices(flag.choices));
    persist.checked = false;
    value.disabled = persist.disabled = !flag.reloadable;
    update();
  };
  reset.onclick = () => {
    setValue(value,current().role_value);
    persist.checked = current().startup !== current().role_value;
    value.dispatchEvent(new Event('input',{bubbles:true}));
    value.focus();
  };
  persist.oninput = value.oninput = update;
  function failed(error) {
    controls.hidden = commit.hidden = true;
    status.hidden = reload.hidden = false;
    $('p',status).textContent = error.message;
    reload.focus();
  }
  // After a conflict, require a fresh read and a new choice before retrying.
  async function load() {
    commit.hidden = reload.hidden = true;
    $('p',status).textContent = t.loading;
    try {
      data = await request(path);
      const names = data.flags.map(s => s.name);
      setValue(input,names.includes(input.value) ? input.value : names[0],choices(names));
      $('#flag-pid',form).textContent = 'PID ' + data.pid;
      input.onchange();
      status.hidden = true;
      controls.hidden = commit.hidden = false;
      input.focus();
    } catch (error) { failed(error); }
  }
  reload.onclick = load;
  load();
}
