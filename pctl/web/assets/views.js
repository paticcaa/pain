import { duration, errorMessage, languages, locale, t, when } from './i18n.js';
import { badge, button, esc, icon, roleLabels } from './ui.js';
import { select } from './select.js';
import { eventTable, progress } from './events.js';

export function header(info, name) {
  const links = info?.monitoring ? [['Jaeger',16686], ['Prometheus',9090]].map(([label, port]) =>
    `<a class="external" target="_blank" rel="noopener" href="http://${location.hostname}:${port}">${label} ${icon('external',14)}</a>`
  ).join('') : '';
  return `<nav><a class="brand" href="#/"><img src="/logo.svg" alt="" width="36" height="36"> Pain</a><span class="nav-line"></span>
    <a class="nav-main" href="#/">${t.management}</a><span id="crumb">${name ? icon('right',15) + esc(name) : ''}</span>
    <span class="spacer"></span>${links}
    <span class="host">${icon('server',15)} ${esc(location.hostname)}</span>
    ${select('language',t.language,languages,locale,'language')}
    ${button('info',t.systemInfo,'info','ghost icon-only')}</nav>`;
}

function empty() {
  return `<section class="panel empty">
    <svg width="288" height="166" viewBox="0 0 288 166" fill="none" aria-hidden="true">
      <defs>
        <pattern id="grid" width="14" height="14" patternUnits="userSpaceOnUse">
          <circle cx="7" cy="7" r="1.1" fill="#d3e3ea"/>
        </pattern>
        <linearGradient id="top"><stop stop-color="#e1fcf4"/><stop offset="1" stop-color="#bef0e2"/></linearGradient>
        <g id="unit" stroke="#188575" stroke-width="1.5" stroke-linejoin="round">
          <path d="m94 47 50 23 50-23v15l-50 23-50-23z" fill="#65cfb1"/>
          <path d="m94 47 50 23v15L94 62z" fill="#effdf9"/>
          <path d="m94 47 50-23 50 23-50 23z" fill="url(#top)"/>
          <path d="M103 58l19 9" stroke-linecap="round" stroke-width="2"/>
          <path d="m176 62 9-4" stroke="#f5fffd" stroke-linecap="round" stroke-width="3"/>
        </g>
      </defs>
      <rect width="288" height="152" fill="url(#grid)"/>
      <path d="m144 76 82 38-82 38-82-38z" fill="#edfaf6"/>
      <path d="m144 67 95 44-95 44-95-44z" stroke="#9fcfc5" stroke-dasharray="4 4"/>
      <path d="M95 82H52L36 66M193 72h41l19-18M95 105H65l-14 14H29M193 98h35l13 13h21" stroke="#92b8c3" stroke-width="1.5"/>
      <g stroke="#519d9c" fill="#f3fffb" stroke-width="1.6">
        <circle cx="35" cy="65" r="4"/><circle cx="254" cy="53" r="4"/>
        <circle cx="26" cy="119" r="4"/><circle cx="264" cy="111" r="4"/>
      </g>
      <use href="#unit" y="49"/><use href="#unit" y="25"/><use href="#unit"/>
      <path d="M131 47h26m-13-6v12" stroke="#16806a" stroke-width="3" stroke-linecap="round"/>
    </svg>
    <h2>${t.empty}</h2>
    <p>${t.emptyHint}</p>
    ${button('new',t.createCluster,'plus','primary')}
  </section>`;
}

function menu(actions, kind = '') {
  if (!actions.length) return '';
  return `<details class="menu ${kind}"><summary aria-label="${t.more}" title="${t.more}">${icon('more',18)}</summary>
    <div>${actions.join('')}</div></details>`;
}

function controls(c, detail = false, canScale = false) {
  if (c.busy) return `<span class="working">${t.working}</span>`;
  const controls = [], extra = [];
  if (detail) controls.push(button('copy',t.copyConfig,'copy','wide',c.name));
  extra.push(button('copy',t.copyConfig,'copy',detail?'ghost compact':'ghost',c.name));
  if (c.editable) extra.push(button('edit',t.editConfig,'edit','ghost',c.name));
  const kind = detail ? 'primary' : 'link';
  if (!c.installed) controls.push(button('deploy',c.state === 'failed'?t.retryDeploy:t.deploy,
    detail ? (c.state === 'failed'?'refresh':'play') : null,kind,c.name));
  if (c.installed && c.running < c.total) controls.push(button('start',detail?t.startCluster:t.start,detail?'play':null,kind,c.name));
  if (c.active) {
    const show = c.installed && c.running === c.total;
    if (show) controls.push(button('stop',detail?t.stopCluster:t.stop,detail?'stop':null,detail?'warn':'warn link',c.name));
    else extra.push(button('stop',detail?t.stopCluster:t.stop,'stop','ghost warn',c.name));
  } else extra.push(button('delete',t.deleteCluster,'trash','ghost warn',c.name));
  const onlyCompact = detail && extra.length === 1;
  if (detail) {
    extra.push(button('refresh',t.refresh,'refresh','ghost compact'));
    if (canScale) extra.push(button('scale',t.scale,'plus','ghost compact',c.name));
  }
  return controls.join('') + menu(extra,onlyCompact ? 'compact' : '');
}

export function overview({clusters, unavailable = []}) {
  const warnings = unavailable.map(c =>
    `<p class="alert">${esc(t.unreadableCluster(c.name))} ${esc(errorMessage(c.error))}</p>`).join('');
  const intro = `<div class="page-title"><div><h1>${t.management}</h1>
    <p>${t.intro}</p></div>`;
  if (!clusters.length && !warnings) return intro + '</div>' + empty();
  return intro + button('new',t.createCluster,'plus','primary') + `</div>${warnings}
    <section class="panel">
      <div class="panel-head"><h2>${t.clusters} <span class="count">${clusters.length}</span></h2>${refreshControls()}</div>
      <div class="table-wrap"><table><thead><tr>
        <th>${t.clusterName}</th><th>${t.status}</th><th>${t.runningProcesses}</th><th>${t.endpoint}</th><th>${t.created}</th><th>${t.actions}</th>
      </tr></thead><tbody>${clusters.map(c => `<tr>
        <td><a class="cluster-name" href="#/${c.name}"><i>${icon('cluster',19)}</i>${esc(c.name)}</a></td>
        <td>${badge(c.state)}</td>
        <td><span class="number">${c.running} <em>/ ${c.total}</em></span></td>
        <td><code>${esc(c.endpoint)}</code></td><td class="muted" data-label="${t.created}">${when(c.created_at * 1000)}</td>
        <td><div class="actions">
          <a href="#/${c.name}">${c.installed ? t.console : c.busy ? t.viewProgress : t.viewConfig}</a>
          ${controls(c)}
        </div></td></tr>`).join('')}
      </tbody></table></div>
    </section>`;
}

function refreshControls() {
  return `<div class="actions refresh"><span class="sync">${t.refreshRate}</span>${button('refresh',t.refresh,'refresh','icon-only ghost')}</div>`;
}

function tabs(events, draft) {
  return `<div class="tabs" role="tablist" aria-label="${t.console}">${[
    ['processes',draft ? t.instanceConfig : t.processManagement], ['events',t.events]
  ].map(([id,label],index) => `<button type="button" class="tab" role="tab" id="${id}-tab" data-action="${id}"
    aria-controls="results" aria-selected="${events === Boolean(index)}"
    tabindex="${events === Boolean(index) ? 0 : -1}">${label}</button>`).join('')}</div>`;
}

function toolbar(c, events) {
  const placeholder = events ? t.eventQuery : t.search;
  const filters = events
    ? select('level',t.filterLevel,[['',t.allLevels],...Object.entries(t.eventLevels)]) +
      select('object',t.filterInstance,[['',t.allInstances],...c.instances.map(({id}) => [id,id])])
    : select('role',t.filterRole,[['',t.allRoles],...Object.entries(roleLabels)]) +
      select('health',t.filterStatus,[['',t.allStates],['running',t.states.running],
        ['stopped',t.states.stopped],['error',t.states.unhealthy]]);
  return `<div class="toolbar">
    <div class="search-row"><label class="search">${icon('search')}<input id="query" type="search" placeholder="${placeholder}" aria-label="${placeholder}"></label>
      ${button('clear',t.clearFilters,null,'link')}</div>
    ${filters}
    <small id="matches"></small>
  </div>`;
}

function noMatch(events, total) {
  return `<div hidden id="no-match" class="placeholder">
    <i>${icon('search')}</i><h3>${events ? t.noEventMatches : t.noMatches}</h3>
    <p>${t.resetHint((events ? t.eventCount : t.processCount)(total))}</p>
    ${button('clear',events ? t.viewEvents : t.allProcesses)}
  </div>`;
}

function eventList(c, timeline) {
  if (timeline.error) return `<div class="placeholder"><h3>${t.eventFailed}</h3>
    <p>${esc(timeline.error)}</p>${button('refresh',t.retry)}</div>`;
  if (!timeline.events?.length) return `<p class="placeholder">${timeline.events ? t.noEvents : t.loading}</p>`;
  return toolbar(c,true) + eventTable(c.name,timeline.events) + noMatch(true,timeline.events.length);
}

function membership(member) {
  if (!member) return '';
  const counts = member.node.role === 'asura' ? ' · ' + t.memberCounts(member.replica_count, member.leader_count) : '';
  const last = member.last_heartbeat_ms ? t.lastHeartbeat(when(member.last_heartbeat_ms,'medium')) : t.noHeartbeat;
  return `<small class="heartbeat" title="${esc(last)}">${member.online ? t.online : t.offline}${esc(counts)}</small>`;
}

function externalMembers(members) {
  if (!members?.length) return '';
  return `<section class="panel">
    <div class="panel-head"><h2>${t.externalMembers} <span class="count">${members.length}</span></h2>
      <small>${t.externalHint}</small></div>
    ${members.map(m => `<div class="pool-row"><b>${roleLabels[m.node.role]}</b>
      <code>${esc(m.node.endpoint)}</code>${membership(m)}</div>`).join('')}
  </section>`;
}

function pools(c) {
  if (!c.initialized || !c.pools) return '';
  return `<section class="panel pools">
    <div class="panel-head"><h2>${t.pools} <span class="count">${c.pools.length}</span></h2>
      ${c.busy ? '' : button('new-pool',t.createPool,'plus','primary',c.name)}</div>
    ${c.pools.length ? c.pools.map(pool => `<div class="pool-row">
      <b>${esc(pool.name)}</b><span class="badge ${pool.ready ? 'running' : 'starting'}"><i></i>${pool.ready ? t.ready : t.notReady}</span>
      <span class="muted">${esc(t.placement(pool.partitions.length, pool.replica_count))}</span>
      ${button('pool-info',t.viewPartitions,'right','link',c.name,pool.name)}
    </div>`).join('') : `<p class="muted">${t.emptyPools}</p>`}
  </section>`;
}

function instance(c, row) {
  const active = Boolean(row.pid);
  const draft = c.state === 'draft';
  const extra = [];
  if (!draft) extra.push(button('args',t.arguments,null,'ghost',c.name,row.id));
  if (!c.busy && c.installed && row.health === 'running') {
    extra.push(button('flags',t.runtimeFlags,'edit','ghost',c.name,row.id));
  }
  if (!c.busy && c.installed && row.health !== 'unknown') {
    if (active) {
      extra.push(button('restart',t.restart,'refresh','ghost',c.name,row.id));
      extra.push(button('stop',t.stop,'stop','ghost warn',c.name,row.id));
    } else extra.push(button('start',t.start,'play','ghost',c.name,row.id));
  }
  const actions = draft ? button('args',t.arguments,null,'link',c.name,row.id)
    : button('logs',t.logs,null,'link',c.name,row.id) + menu(extra);
  return `<tr data-role="${row.role}" data-state="${row.health}" data-key="${row.id} ${row.endpoint}">
    <td><button class="instance" data-action="${draft?'args':'logs'}" data-name="${c.name}" data-id="${row.id}">
      <span class="role-dot ${row.role}">${roleLabels[row.role]}</span>${esc(row.id)}</button>
      </td>
    <td><code>${esc(row.endpoint)}</code>${membership(row.membership)}</td>
    <td data-label="PID">${row.pid || '—'}</td><td title="${esc(row.error)}">${badge(draft?'draft':row.transition || row.health)}</td>
    <td class="muted" data-label="${t.uptime}">${duration(row.uptime_seconds)}</td><td><div class="actions">${actions}</div></td></tr>`;
}

function processes(c, draft) {
  return `${draft ? '' : toolbar(c,false)}
    <div class="table-wrap"><table class="process-table"><thead><tr><th>${t.instanceName}</th>
      <th>${t.listenAddress}</th><th>PID</th><th>${t.status}</th><th>${t.uptime}</th><th>${t.actions}</th></tr></thead>
      <tbody>${c.instances.map(row => instance(c,row)).join('')}</tbody></table></div>
    ${draft ? '' : noMatch(false,c.total)}`;
}

export function detail(c, events, timeline) {
  const draft = c.state === 'draft';
  const pkg = c.config.package;
  const canScale = c.installed && !c.busy && c.initialized &&
    (c.instances.filter(i => i.role === 'asura').length < 31 || c.instances.filter(i => i.role === 'oni').length < 64);
  return `<div class="page-title cluster-head">
    <h1><span title="${esc(c.name)}">${esc(c.name)}</span>${badge(c.state)}</h1>
    <div class="metadata">
      <span>${icon('server')}<code title="${t.endpoint}">${esc(c.endpoint)}</code>${button('endpoint',t.copyEndpoint,'copy','icon-only ghost')}</span>
      <span class="package-name" title="${esc(pkg?.id)}">${icon('box')}
        <code>${pkg ? esc(pkg.name) : c.core ? 'Pain v' + esc(c.core.version) : t.defaultPackage}</code>
      </span>
      <span>${t.machineCount(c.config.machines.length)}</span>
      ${c.cluster_id ? `<span class="wide" title="${esc(c.cluster_id)}">${c.initialized ? t.initialized : t.waiting}</span>` : ''}
    </div>
    <div class="actions">${controls(c,true,canScale)}</div>
  </div>
  ${progress(c)}
  <section class="panel instances">
    <div class="panel-head">${tabs(events,draft)}
      <div class="actions">${refreshControls()}${canScale && !events ? button('scale',t.scale,'plus','primary',c.name) : ''}</div>
    </div>
    <div role="tabpanel" id="results" aria-labelledby="${events?'events':'processes'}-tab">
      ${events ? eventList(c,timeline) : processes(c,draft)}
    </div>
  </section>
  ${c.topology_error && !c.busy ? `<p class="alert">${esc(c.topology_error)}</p>` : ''}
  ${externalMembers(c.external_members)}
  ${pools(c)}
  <div class="footnote">${icon('info') }${t.dataWarning}</div>`;
}
