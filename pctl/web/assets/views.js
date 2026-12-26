import { duration, errorMessage, languages, locale, t, when } from './i18n.js';
import { badge, button, esc, icon, input, lastHeartbeat, memberStatus, processStatus, roleLabels, snow, tabs } from './ui.js';
import { select } from './select.js';
import { eventTable, progress } from './events.js';

export function header(info, name) {
  const links = info?.monitoring ? [['Jaeger',16686], ['Prometheus',9090]].map(([label, port]) =>
    snow('link',{class:'external',text:label,variant:'external',target:'_blank',rel:'noopener',href:`http://${location.hostname}:${port}`})
  ).join('') : '';
  const items = [{label:t.management,href:'#/'}];
  if (name) items.push({label:name});
  return `<div class="topbar"><a class="brand" href="#/"><img src="/logo.svg" alt="" width="32" height="32"> Pain</a>
    ${snow('breadcrumb',{ariaLabel:t.management,items})}
    <span class="spacer"></span>
    ${name ? '' : `<a class="demo-link" href="#/demo/east" aria-label="${t.dashboard.demo}" title="${t.dashboard.demo}">
      ${icon('overview',20)}<span class="wide">${t.dashboard.demo}</span></a>`}${links}
    <span class="host">${icon('server')} ${esc(location.hostname)}</span>
    ${select('language',t.language,languages,locale,'language')}
    ${button('info',t.systemInfo,'info','ghost icon-only')}</div>`;
}

function empty() {
  return `<section class="panel empty">
    ${icon('cluster',48)}
    <h2>${t.empty}</h2>
    <p>${t.emptyHint}</p>
    ${button('new',t.createCluster,'plus','primary')}
  </section>`;
}

function menu(items, name, id = '', header = false) {
  return items.length ? snow('menu', {label:t.more,items,name,id,header}) : '';
}

function controls(c, detail = false, canScale = false) {
  if (c.busy) return `<span class="working">${t.working}</span>`;
  const controls = [], extra = [];
  if (detail) controls.push(button('copy',t.copyConfig,'copy','wide',c.name));
  extra.push({action:'copy',text:t.copyConfig,glyph:'copy',compact:detail});
  if (c.editable) extra.push({action:'edit',text:t.editConfig,glyph:'edit'});
  const kind = detail ? 'primary' : 'link';
  if (!c.installed) controls.push(button('deploy',c.state === 'failed'?t.retryDeploy:t.deploy,
    detail ? (c.state === 'failed'?'refresh':'play') : null,kind,c.name));
  if (c.installed && c.running < c.total) controls.push(button('start',detail?t.startCluster:t.start,detail?'play':null,kind,c.name));
  if (c.active) {
    const show = c.installed && c.running === c.total;
    if (show) controls.push(button('stop',detail?t.stopCluster:t.stop,detail?'stop':null,detail?'warn':'warn link',c.name));
    else extra.push({action:'stop',text:detail?t.stopCluster:t.stop,glyph:'stop',warn:true});
  } else extra.push({action:'delete',text:t.deleteCluster,glyph:'trash',warn:true});
  if (detail) {
    extra.push({action:'refresh',text:t.refresh,glyph:'refresh',compact:true});
    if (canScale) extra.push({action:'scale',text:t.scale,glyph:'plus',compact:true});
  }
  return controls.join('') + menu(extra,c.name,'',detail);
}

function metrics(clusters) {
  return snow('metrics', {items:[
    [t.totalClusters, clusters.length],
    [t.runningClusters, clusters.filter(c => c.state === 'running').length],
    [t.draftClusters, clusters.filter(c => c.state === 'draft').length],
    [t.runningProcesses, clusters.reduce((sum, c) => sum + c.running, 0)],
  ]});
}

export function overview({clusters, unavailable = []}) {
  const warnings = unavailable.map(c =>
    `<p class="alert">${esc(t.unreadableCluster(c.name))} ${esc(errorMessage(c.error))}</p>`).join('');
  if (!clusters.length && !warnings) return `<div class="page-title"><h1>${t.management}</h1></div>` + empty();
  return `<div class="page-title"><h1>${t.management}</h1>${button('new',t.createCluster,'plus','primary')}</div>
    ${warnings || metrics(clusters)}
    <section class="panel">
      <div class="panel-head"><h2>${t.clusters}</h2>${refreshControls()}</div>
      <div class="table-wrap"><table><thead><tr>
        <th>${t.clusterName}</th><th>${t.status}</th><th>${t.runningProcesses}</th><th>${t.endpoint}</th><th>${t.created}</th><th>${t.actions}</th>
      </tr></thead><tbody>${clusters.map(c => `<tr>
        <td><div class="cluster-id"><i>${icon('cluster')}</i>
          ${snow('link',{class:'cluster-name',href:'#/'+c.name,text:c.name,title:c.name})}</div></td>
        <td>${badge(c.state)}</td>
        <td><span class="number">${c.running} <em>/ ${c.total}</em></span></td>
        <td><code>${esc(c.endpoint)}</code></td><td class="muted" data-label="${t.created}">${when(c.created_at * 1000)}</td>
        <td><div class="actions">
          ${snow('link',{href:'#/'+c.name,text:c.installed ? t.console : c.busy ? t.viewProgress : t.viewConfig})}
          ${controls(c)}
        </div></td></tr>`).join('')}
      </tbody></table></div>
    </section>`;
}

function refreshControls(live = true) {
  return `<div class="actions refresh">${live ? `<span class="sync">${t.refreshRate}</span>` : ''}${button('refresh',t.refresh,'refresh','icon-only ghost')}</div>`;
}

function clusterTabs(tab, draft) {
  return tabs(t.console,tab,[
    ['processes',draft ? t.instanceConfig : t.processManagement], ['events',t.events], ['monitoring',t.monitoring]
  ],'action');
}

function toolbar(c, events) {
  const placeholder = events ? t.eventQuery : t.search;
  const filter = (id,label,options) => select(id,label,options,'','filter');
  const filters = events
    ? filter('level',t.filterLevel,[['',t.allLevels],...Object.entries(t.eventLevels)]) +
      filter('instance',t.filterInstance,[['',t.allInstances],...c.instances.map(({id}) => [id,id])]) +
      filter('source',t.filterSource,[['',t.allSources],['pctl','pctl'],['yama',roleLabels.yama]]) +
      button('event-filters',t.eventOptions,'filter','ghost')
    : filter('role',t.filterRole,[['',t.allRoles],...Object.entries(roleLabels)]) +
      filter('health',t.filterStatus,[['',t.allStates],['running',t.states.running],
        ['stopped',t.states.stopped],['error',t.states.unhealthy]]);
  return `<div class="toolbar${events ? ' event-toolbar' : ''}">
    <div class="search-row"><label class="search">${icon('search')}${input({id:'query',type:'search',placeholder,'aria-label':placeholder})}</label>
      ${button('clear',t.clearFilters,null,'link')}</div>
    ${filters}
    <small id="matches"></small>
  </div>`;
}

function noMatch(events, total) {
  return `<div hidden id="no-match" class="placeholder">
    <i>${icon('search')}</i><h3>${events ? t.noEventMatches : t.noMatches}</h3>
    <p>${events ? t.eventSearchHint : t.resetHint(t.processCount(total))}</p>
    ${button('clear',events ? t.viewEvents : t.allProcesses)}
  </div>`;
}

function eventList(c, timeline, filters) {
  return toolbar(c,true) + `<div id="event-history">${eventResults(c,timeline,filters)}</div>`;
}

function eventResults(c, timeline, filters) {
  const details = [
    filters.kind && t.eventKind + ' ' + filters.kind,
    filters.object && t.eventObject + ' ' + filters.object,
    filters.since && t.receivedSince + ' ' + when(Date.parse(filters.since),'medium'),
    filters.until && t.receivedUntil + ' ' + when(Date.parse(filters.until),'medium'),
  ].filter(Boolean);
  let html = details.length ? `<small class="event-criteria">${esc(details.join(' · '))}</small>` : '';
  if (timeline.expired) return html + `<div class="placeholder" role="status">
    <h3>${t.eventGap}</h3><p>${t.eventExpired}</p>${button('latest',t.queryAgain,'refresh')}</div>`;
  const limit = timeline.history_limited && t.retainedFrom(when(timeline.from_ms,'medium'));
  const timed = filters.since || filters.until;
  if (limit && timed) html += `<p class="warning event-notice" role="status">${icon('info')}${limit}</p>`;
  const error = timeline.error;
  const retry = error ? `<div class="event-error" role="alert">
    <b>${t.eventFailed}</b><span>${esc(error.message)}</span>${button(error.action || 'refresh',t.retry,null,'ghost')}</div>` : '';
  if (error?.action !== 'earlier') html += retry;
  const rows = timeline.events;
  if (!rows) return html + (timeline.error ? '' : `<p class="placeholder">${t.loading}</p>`);
  if (!rows.length && !Object.values(filters).some(Boolean) && !timeline.newer) {
    return html + `<p class="placeholder">${t.noEvents}</p>`;
  }
  if (rows.length) html += eventTable(c.name,rows);
  html += noMatch(true,rows.length);
  if (error?.action === 'earlier') html += retry;
  else if (timeline.next_cursor) html += button('earlier',t.earlierEvents,'down','ghost event-earlier');
  if (limit && !timed) html += `<small class="event-boundary">${limit}</small>`;
  if (timeline.newer && error?.action !== 'latest') html += button('latest',t.newEvents,'refresh','primary event-latest');
  return html;
}

function externalMembers(members) {
  if (!members?.length) return '';
  return `<section class="panel">
    <div class="panel-head"><h2>${t.externalMembers} ${snow('tag',{text:members.length})}</h2>
      <small>${t.externalHint}</small></div>
    ${members.map(m => `<div class="pool-row"><b>${roleLabels[m.node.role]}</b>
      <code>${esc(m.node.endpoint)}</code><small title="${esc(lastHeartbeat(m))}">${esc(memberStatus(m))}</small></div>`).join('')}
  </section>`;
}

function pools(c) {
  if (!c.initialized || !c.pools) return '';
  return `<section class="panel pools">
    <div class="panel-head"><h2>${t.pools} ${snow('tag',{text:c.pools.length})}</h2>
      ${c.busy ? '' : button('new-pool',t.createPool,'plus','primary',c.name)}</div>
    ${c.pools.length ? c.pools.map(pool => `<div class="pool-row">
      <b>${esc(pool.name)}</b>${badge(pool.ready ? 'running' : 'starting',pool.ready ? t.ready : t.notReady)}
      <span class="muted">${esc(t.placement(pool.partitions.length, pool.replica_count))}</span>
      ${button('pool-info',t.viewPartitions,'right','link',c.name,pool.name)}
    </div>`).join('') : `<p class="muted">${t.emptyPools}</p>`}
  </section>`;
}

function processMenu(c, row) {
  const extra = [{action:'logs',text:t.logs}, {action:'args',text:t.arguments}];
  if (!c.busy && c.installed && row.health === 'running') {
    extra.push({action:'flags',text:t.runtimeFlags,glyph:'edit'});
  }
  if (!c.busy && c.installed && row.health !== 'unknown') {
    if (row.pid) {
      extra.push({action:'restart',text:t.restart,glyph:'refresh'});
      extra.push({action:'stop',text:t.stop,glyph:'stop',warn:true});
    } else extra.push({action:'start',text:t.start,glyph:'play'});
  }
  return menu(extra,c.name,row.id);
}

function instance(c, row, draft) {
  const {state,chip} = processStatus(row);
  const name = snow('button', {text:row.id, type:'button', class:'instance', size:'sm', variant:'borderless',
    bare:true, title:draft ? t.arguments : t.logs, 'data-action':draft ? 'args' : 'logs', 'data-name':c.name, 'data-id':row.id});
  return `<tr data-role="${row.role}" data-state="${state}" data-key="${esc(row.id)} ${esc(row.endpoint)}">
    <td>${name}</td><td title="${esc(row.endpoint)}"><code>${esc(row.endpoint)}</code></td>
    ${draft ? '' : `<td class="wide">${row.pid || '—'}</td>
      <td class="health" title="${esc(row.error || memberStatus(row.membership))}">${chip}</td>
      <td class="wide">${duration(row.uptime_seconds)}</td>`}
    <td><div class="actions">${draft ? button('args',t.arguments,'right','ghost icon-only',c.name,row.id) : processMenu(c,row)}</div></td>
  </tr>`;
}

function processes(c, draft) {
  return `${draft ? '' : toolbar(c,false)}
    <div class="table-wrap"><table class="process-table"><thead><tr><th>${t.instanceName}</th>
      <th>${t.listenAddress}</th>${draft ? '' : `<th>PID</th><th>${t.status}</th><th>${t.uptime}</th>`}
      <th aria-label="${t.actions}"></th></tr></thead>
      <tbody>${c.instances.map(row => instance(c,row,draft)).join('')}</tbody></table></div>
    ${draft ? '' : noMatch(false,c.total)}`;
}

export function detail(c, tab, timeline, filters) {
  const draft = c.state === 'draft';
  const monitoring = tab === 'monitoring';
  const pkg = c.config.package;
  const canScale = c.installed && !c.busy && c.initialized &&
    (c.instances.filter(i => i.role === 'asura').length < 31 || c.instances.filter(i => i.role === 'oni').length < 64);
  const scale = canScale && tab === 'processes' ? button('scale',t.scale,'plus','primary',c.name) : '';
  const results = monitoring ? snow('charts', {labels:t.sample}) : tab === 'events' ? eventList(c,timeline,filters) : processes(c,draft);
  const live = tab !== 'events' || !filters.until && !timeline.newer && !timeline.expired && !timeline.error;
  return `<div class="page-title cluster-head">
    <h1><span title="${esc(c.name)}">${esc(c.name)}</span>${badge(c.state)}</h1>
    <div class="metadata">
      <span>${icon('server')}<code title="${t.endpoint}">${esc(c.endpoint)}</code>${button('endpoint',t.copyEndpoint,'copy','icon-only ghost compact')}</span>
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
    <div class="panel-head">${clusterTabs(tab,draft)}
      ${monitoring ? '' : `<div class="actions">${refreshControls(live)}${scale}</div>`}
    </div>
    <div role="tabpanel" id="results" aria-labelledby="${tab}-tab">${results}</div>
  </section>
  ${c.topology_error && !c.busy ? `<p class="alert">${esc(c.topology_error)}</p>` : ''}
  ${externalMembers(c.external_members)}
  ${pools(c)}
  <div class="footnote">${icon('info') }${t.dataWarning}</div>`;
}
