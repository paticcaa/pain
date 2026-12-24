import { t } from './i18n.js';
import { $, button, dialogs, input, request, submitButton, tabs as tabBar, uploadPackage } from './ui.js';
import { select, setValue } from './select.js';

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
  const sources = {file:t.localFile,url:'URL',remote:t.remoteHost};
  const form = dialogs.show('import-package',t.importPackage,t.close,`
    <div class="dialog-body">
      ${tabBar(t.importPackage,'file',Object.entries(sources),'source')}
      <fieldset role="tabpanel" id="source-file" aria-labelledby="tab-file">
        <input type="file" id="archive" accept=".tar.gz,.tgz" hidden>
        <div class="dropzone"><span>${t.dropArchive}</span>
          ${button('file',t.chooseFile,'upload')}</div>
      </fieldset>
      <fieldset role="tabpanel" id="source-url" aria-labelledby="tab-url">
        <label>${t.downloadUrl}${input({name:'url',autocomplete:'off',type:'url',placeholder:'https://example.com/pain-core.tar.gz'})}</label>
        <small>${t.urlHint}</small>
      </fieldset>
      <fieldset role="tabpanel" id="source-remote" aria-labelledby="tab-remote">
        <div class="line"><label>${t.host}${input({name:'host',autocomplete:'off',placeholder:'build-host'})}</label>
          <label>${t.remotePath}${input({name:'path',autocomplete:'off',placeholder:'/srv/releases/pain-core.tar.gz'})}</label></div>
        <small>${t.sshHint}</small>
      </fieldset>
      <small>${t.importHint}</small>
      <p class="import-status" role="status" hidden></p>
    </div>
    <div class="dialog-foot">${button('close',t.cancel)}${submitButton(t.import)}</div>
  `);
  form.noValidate = true;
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
      $('#' + tab.getAttribute('aria-controls'),form).hidden = tab.value !== source;
    }
    update();
  }
  form.addEventListener('tabchange', event => switchTo(event.detail));
  switchTo('file');
  form.oninput = update;
  function choose(item) {
    if (!item || busy) return;
    file = item;
    $('span',zone).textContent = item.name;
    update();
  }
  $('button',zone).onclick = () => fields.archive.click();
  fields.archive.onchange = () => choose(fields.archive.files[0]);
  zone.ondragover = event => { event.preventDefault(); zone.classList.add('dragging'); };
  zone.ondragleave = () => zone.classList.remove('dragging');
  zone.ondrop = event => {
    event.preventDefault();
    zone.classList.remove('dragging');
    choose(event.dataTransfer.files[0]);
  };
  form.addEventListener('close',() => controller.abort(),{once:true});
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
      if (form.isConnected) {
        accept(pkg);
        dialogs.close(form);
      }
    } catch (error) {
      if (!form.isConnected) return;
      busy = false;
      update();
      status.hidden = false;
      status.classList.add('alert');
      status.textContent = t.importFailed(error.message);
      status.scrollIntoView({block:'nearest'});
    }
  };
}
