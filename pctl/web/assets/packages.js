import { t } from './i18n.js';
import { $, button, icon, request, uploadPackage } from './ui.js';
import { select, setValue } from './select.js';
import { subdialog } from './forms.js';

export function packageField() {
  return `<section class="package-picker">
    <label for="package">${t.deploymentPackage}</label>
    <div class="line">
      ${select('package',t.deploymentPackage)}
      ${button('import',t.importPackage,'upload')}
    </div>
    <small id="package-hint">${t.packageHint}</small>
    <small class="upload-status" role="status" hidden></small>
  </section>`;
}

export function setupPackages(form, info, packages, selected) {
  const field = $('#package',form);
  field.setAttribute('aria-describedby','package-hint');
  const status = $('.upload-status',form);
  const label = pkg => `${pkg.name} · v${pkg.version} · ${pkg.id.slice(0,8)}`;
  const options = [
    ['default',`${t.defaultPackage} · ${info.core ? 'v' + info.core.version : t.notInstalled}`],
    ...packages.map(pkg => [pkg.id,label(pkg)])
  ];
  if (selected && !packages.some(pkg => pkg.id === selected.id)) {
    options.push([selected.id,`${t.missingPackage} · ${label(selected)}`]);
  }
  setValue(field,selected?.id || 'default',options);
  field.onchange = () => { status.hidden = true; };
  $('[data-action=import]',form).onclick = () => importDialog(pkg => {
    const existing = options.find(([id]) => id === pkg.id);
    if (existing) existing[1] = label(pkg);
    else options.push([pkg.id,label(pkg)]);
    setValue(field,pkg.id,options);
    status.textContent = t.imported(pkg.name);
    status.hidden = false;
  });
}

// Keep the cluster form and its selection intact until the manager verifies the archive.
function importDialog(accept) {
  const dialog = subdialog('import-package');
  const sources = {file:t.localFile,url:'URL',remote:t.remoteHost};
  dialog.innerHTML = `<form novalidate>
    <div class="dialog-head"><h2 id="import-package-title">${t.importPackage}</h2>${button('close',t.close,'close','icon-only ghost')}</div>
    <div class="dialog-body">
      <div class="tabs" role="tablist" aria-label="${t.importPackage}">
        ${Object.entries(sources).map(([key,label]) => `<button type="button" role="tab" class="tab"
          id="tab-${key}" aria-controls="source-${key}" data-source="${key}">${label}</button>`).join('')}
      </div>
      <fieldset role="tabpanel" id="source-file" aria-labelledby="tab-file">
        <input type="file" id="archive" accept=".tar.gz,.tgz" hidden>
        <button class="dropzone" type="button">${icon('upload')}<span>${t.dropArchive}</span><strong>${t.chooseFile}</strong></button>
      </fieldset>
      <fieldset role="tabpanel" id="source-url" aria-labelledby="tab-url">
        <label>${t.downloadUrl}<input name="url" autocomplete="off" type="url" placeholder="https://example.com/pain-core.tar.gz"></label>
        <small>${t.urlHint}</small>
      </fieldset>
      <fieldset role="tabpanel" id="source-remote" aria-labelledby="tab-remote">
        <div class="line"><label>${t.host}<input name="host" autocomplete="off" placeholder="build-host"></label>
          <label>${t.remotePath}<input name="path" autocomplete="off" placeholder="/srv/releases/pain-core.tar.gz"></label></div>
        <small>${t.sshHint}</small>
      </fieldset>
      <small>${t.importHint}</small>
      <p class="import-status" role="status" hidden></p>
    </div>
    <div class="dialog-foot">${button('close',t.cancel)}<button type="submit" class="primary">${t.import}</button></div>
  </form>`;
  const form = $('form',dialog);
  const fields = form.elements;
  const commit = $('[type=submit]',form);
  const status = $('.import-status',form);
  const tabs = form.querySelectorAll('[role=tab]');
  const zone = $('.dropzone',form);
  const controller = new AbortController();
  let file, source, busy = false;
  function update() {
    const ready = source === 'file' ? file : source === 'url' ? fields.url.value.trim()
      : fields.host.value.trim() && fields.path.value.trim();
    commit.disabled = busy || !ready;
    for (const tab of tabs) tab.disabled = busy;
    for (const group of form.querySelectorAll('fieldset')) group.disabled = busy || group.hidden;
    status.hidden = true;
  }
  function switchTo(key) {
    source = key;
    for (const tab of tabs) {
      const active = tab.dataset.source === source;
      tab.setAttribute('aria-selected',String(active));
      tab.tabIndex = active ? 0 : -1;
      $('#' + tab.getAttribute('aria-controls'),form).hidden = !active;
    }
    update();
  }
  for (const tab of tabs) tab.onclick = () => switchTo(tab.dataset.source);
  switchTo('file');
  form.oninput = update;
  function choose(item) {
    if (!item || busy) return;
    file = item;
    $('span',zone).textContent = item.name;
    update();
  }
  zone.onclick = () => fields.archive.click();
  fields.archive.onchange = () => choose(fields.archive.files[0]);
  zone.ondragover = event => { event.preventDefault(); zone.classList.add('dragging'); };
  zone.ondragleave = () => zone.classList.remove('dragging');
  zone.ondrop = event => {
    event.preventDefault();
    zone.classList.remove('dragging');
    choose(event.dataTransfer.files[0]);
  };
  for (const el of form.querySelectorAll('[data-action=close]')) el.onclick = () => dialog.close();
  dialog.onclose = () => controller.abort();
  form.onsubmit = async event => {
    event.preventDefault();
    if (commit.disabled) return;
    const data = source === 'url' ? {url:fields.url.value.trim()} : {host:fields.host.value.trim(),path:fields.path.value.trim()};
    busy = true;
    update();
    status.hidden = false;
    status.classList.remove('alert');
    try {
      let pkg;
      if (source === 'file') {
        if (!/\.(tar\.gz|tgz)$/i.test(file.name) || !file.size || file.size > 1024**3) throw new Error(t.invalidArchive);
        const progress = n => { status.textContent = n < 100 ? t.uploading(file.name,n) : t.checkingPackage(file.name); };
        progress(0);
        pkg = await uploadPackage(file,progress,controller.signal);
      } else {
        status.textContent = t.fetchingPackage;
        pkg = await request('/packages/import',data,controller.signal);
      }
      if (dialog.open) {
        accept(pkg);
        dialog.close();
      }
    } catch (error) {
      if (!dialog.open) return;
      busy = false;
      update();
      status.hidden = false;
      status.classList.add('alert');
      status.textContent = t.importFailed(error.message);
      status.scrollIntoView({block:'nearest'});
    }
  };
  dialog.showModal();
}
