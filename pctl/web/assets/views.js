import { badge, button, duration, esc, icon, roleLabels, when } from './ui.js';

const mark = `<svg width="35" height="35" viewBox="0 0 36 36" aria-hidden="true">
  <path fill="#62e0be" d="m3 8 15-7 15 7-15 7z"/>
  <path fill="#14a88c" d="m3 11 13.5 6.5V35L3 28.5z"/>
  <path fill="#bef8e6" d="M19.5 17.5 33 11v11l-13.5 6.5z"/>
</svg>`;

export function header(info) {
  const links = info.monitoring ? [['Jaeger',16686], ['Prometheus',9090]].map(([label, port]) =>
    `<a class="external" target="_blank" rel="noopener" href="http://${location.hostname}:${port}">${label} ${icon('external',14)}</a>`
  ).join('') : '';
  return `<nav><a class="brand" href="#/">${mark} Pain</a><span class="nav-line"></span>
    <a class="nav-main" href="#/">集群管理</a><span id="crumb"></span>
    <span class="spacer"></span>${links}
    <span class="host">${icon('server',15)} ${esc(location.hostname)}</span>
    ${button('info','系统信息','info','ghost icon-only')}</nav>`;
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
    <h2>还没有集群</h2>
    <p>从一个集群名称开始，保存配置后再部署。</p>
    ${button('new','创建集群','plus','primary')}
  </section>`;
}

function menu(cluster, actions, detail) {
  const extra = [];
  if (!detail && cluster.editable) extra.push(button('edit','编辑配置','edit','ghost',cluster.name));
  extra.push(button('copy','复制配置','copy','ghost',cluster.name));
  if (!cluster.active) extra.push(button('delete','删除集群','trash','ghost warn',cluster.name));
  return `<details class="menu"><summary aria-label="更多操作" title="更多操作">${icon('more',19)}</summary>
    <div>${actions.join('')}${extra.join('')}</div></details>`;
}

function controls(c, detail = false) {
  if (c.busy) return `<span class="working">正在处理</span>`;
  const controls = [];
  const extra = [];
  const kind = detail ? 'primary' : 'link';
  if (!c.installed) controls.push(button('deploy',c.state === 'failed'?'重试部署':'部署并启动',detail?'play':null,kind,c.name));
  if (c.installed && c.running < c.total) controls.push(button('start',detail?'启动集群':'启动',detail?'play':null,kind,c.name));
  if (c.active) {
    const target = detail || !controls.length ? controls : extra;
    target.push(button('stop',detail?'停止集群':'停止',detail?'stop':null,detail?'warn':target===extra?'warn ghost':'warn link',c.name));
  }
  return controls.join('') + menu(c,extra,detail);
}

export function overview({clusters, unavailable = []}) {
  const warnings = unavailable.map(c =>
    `<p class="alert">无法读取集群 ${esc(c.name)}。${esc(c.error.message)}</p>`).join('');
  const intro = `<div class="page-title"><div><h1>集群管理</h1>
    <p>在本机创建、部署和管理独立的 Pain 集群。</p></div>`;
  if (!clusters.length && !warnings) return intro + '</div>' + empty();
  return intro + button('new','创建集群','plus','primary') + `</div>${warnings}
    <section class="panel">
      <div class="panel-head"><h2>集群列表 <span class="count">${clusters.length}</span></h2>${refreshControls()}</div>
      <div class="table-wrap"><table><thead><tr>
        <th>集群名称</th><th>状态</th><th>运行进程</th><th>接入地址</th><th>创建时间</th><th>操作</th>
      </tr></thead><tbody>${clusters.map(c => `<tr>
        <td><a class="cluster-name" href="#/${c.name}"><i>${icon('cluster',19)}</i>${esc(c.name)}</a></td>
        <td>${badge(c.state)}</td>
        <td><span class="number">${c.running} <em>/ ${c.total}</em></span></td>
        <td><code>${esc(c.endpoint)}</code></td><td class="muted">${when(c.created_at)}</td>
        <td><div class="actions">
          <a href="#/${c.name}">${c.installed ? '控制台' : c.busy ? '查看进度' : '查看配置'}</a>
          ${controls(c)}
        </div></td></tr>`).join('')}
      </tbody></table></div>
    </section>`;
}

function refreshControls() {
  return `<div class="actions refresh"><span class="sync">每 3 秒刷新</span>${button('refresh','立即刷新','refresh','icon-only ghost')}</div>`;
}

function progress(c) {
  const steps = c.deployment.steps;
  if (c.state === 'updating' || (!c.busy && c.installed && !c.error) || (!steps.length && !c.error)) return '';
  return `<section class="panel progress"><h2>${c.busy?'操作进度':c.error?'操作未完成':'操作记录'}</h2>
    <ol>${steps.map((s,i) => {
      const last = i === steps.length - 1;
      const state = last && c.error ? 'alert' : last && c.busy ? 'clock' : 'circle';
      return `<li class="${state}">${icon(state,16)}${esc(s)}</li>`;
    }).join('')}</ol>${c.error ? `<p class="alert">${esc(c.error)}</p>` : ''}</section>`;
}

function metrics(c) {
  const stopped = c.instances.filter(row => row.health === 'stopped').length;
  const items = [
    ['进程总数',c.total,'server'], ['运行中',c.running,'circle'], ['已停止',stopped,'stop'],
    ['异常',c.total-c.running-stopped,'alert']
  ];
  return `<section class="panel metrics">${items.map(([label,value,glyph]) =>
    `<div><i class="${glyph}">${icon(glyph,21)}</i><span>${label}<strong>${value}</strong></span></div>`
  ).join('')}</section>`;
}

function filters() {
  return `<div class="toolbar">
    <label class="search">${icon('search')}<input id="query" type="search" placeholder="搜索实例或地址" aria-label="搜索实例"></label>
    <select id="role" aria-label="按角色筛选"><option value="">全部角色</option>
      ${Object.entries(roleLabels).map(([role,label]) => `<option value="${role}">${label}</option>`).join('')}</select>
    <select id="health" aria-label="按状态筛选"><option value="">全部状态</option>
      <option value="running">运行中</option><option value="stopped">已停止</option><option value="error">异常</option></select>
  </div>`;
}

function membership(member) {
  if (!member) return '';
  const counts = member.node.role === 'MS' ? ` · ${member.replica_count} 副本 · ${member.leader_count} Leader` : '';
  const last = member.last_heartbeat_ms ? new Date(member.last_heartbeat_ms).toLocaleString() : '尚无心跳';
  return `<small class="heartbeat" title="${esc(last)}">${member.online ? '心跳正常' : '心跳离线'}${counts}</small>`;
}

function externalMembers(members) {
  if (!members?.length) return '';
  return `<section class="panel">
    <div class="panel-head"><h2>外部成员 <span class="count">${members.length}</span></h2>
      <small>这些成员已在 RS 注册，进程由外部管理。</small></div>
    ${members.map(m => `<div class="pool-row"><b>${esc(m.node.role)}</b>
      <code>${esc(m.node.endpoint)}</code>${membership(m)}</div>`).join('')}
  </section>`;
}

function pools(c) {
  if (!c.initialized || !c.pools) return '';
  return `<section class="panel pools">
    <div class="panel-head"><h2>Pool <span class="count">${c.pools.length}</span></h2>
      ${c.busy ? '' : button('new-pool','创建 Pool','plus','primary',c.name)}</div>
    ${c.pools.length ? c.pools.map(pool => `<div class="pool-row">
      <b>${esc(pool.name)}</b><span class="badge ${pool.ready ? 'running' : 'starting'}"><i></i>${pool.ready ? '已就绪' : '未就绪'}</span>
      <span class="muted">${pool.partitions.length} 个分片 · 每片 ${pool.replica_count} 副本</span>
      ${button('pool-info','查看分片','right','link',c.name,pool.name)}
    </div>`).join('') : '<p class="muted">集群已初始化。创建第一个 Pool 后即可通过文件路径访问。</p>'}
  </section>`;
}

function instance(c, row) {
  const active = Boolean(row.pid);
  const draft = c.state === 'draft';
  let actions = draft ? button('args','启动参数',null,'link',c.name,row.id)
    : button('logs','日志',null,'link',c.name,row.id);
  if (!c.busy && c.installed && row.health !== 'unknown') {
    actions += active
      ? button('restart','重启',null,'link',c.name,row.id) + button('stop','停止',null,'link warn',c.name,row.id)
      : button('start','启动',null,'link',c.name,row.id);
  }
  return `<tr data-role="${row.role}" data-state="${row.health}" data-key="${row.id} ${row.endpoint}">
    <td><button class="instance" data-action="${draft?'args':'logs'}" data-name="${c.name}" data-id="${row.id}">
      <span class="role-dot ${row.role}">${row.role[0].toUpperCase()}</span>${esc(row.id)}</button>
      </td>
    <td><code>${esc(row.endpoint)}</code>${membership(row.membership)}</td>
    <td>${row.pid || '—'}</td><td title="${esc(row.error)}">${badge(draft?'draft':row.transition || row.health)}</td>
    <td class="muted">${duration(row.uptime_seconds)}</td><td><div class="actions">${actions}</div></td></tr>`;
}

export function detail(c) {
  const draft = !c.installed && c.state === 'draft';
  return `<a class="back" href="#/">${icon('back',15)} 全部集群</a>
    <div class="page-title"><div>
      <h1>${esc(c.name)} ${badge(c.state)}</h1>
      <div class="metadata"><span>接入地址 <code>${esc(c.endpoint)}</code>${button('endpoint','复制地址','copy','icon-only ghost')}</span>
        ${c.core ? `<span>Pain v${esc(c.core.version)}</span>` : ''}
        ${c.cluster_id ? `<span title="${esc(c.cluster_id)}">${c.initialized ? '已初始化' : '等待初始化'}</span>` : ''}
      </div>
    </div>
    <div class="actions">${c.editable ? button('edit','编辑配置','edit','',c.name) : ''}${controls(c,true)}</div></div>
    ${c.installed ? metrics(c) : ''}
    ${progress(c)}
    ${c.topology_error && !c.busy ? `<p class="alert">${esc(c.topology_error)}</p>` : ''}
    <section class="panel instances">
      <div class="panel-head"><h2>${draft?'实例配置':'进程管理'} <span class="count">${c.total}</span></h2>
      ${draft ? '<span class="muted">已预留端口，尚未启动进程</span>' : refreshControls()}</div>
      ${draft ? '' : filters()}
      <div class="table-wrap"><table><thead><tr><th>实例名称</th><th>监听地址</th><th>PID</th>
        <th>状态</th><th>运行时长</th><th>操作</th></tr></thead>
      <tbody>${c.instances.map(row => instance(c,row)).join('')}</tbody></table></div>
      <p hidden id="no-match">没有符合条件的进程</p>
    </section>
    ${externalMembers(c.external_members)}
    ${pools(c)}
    <div class="footnote">${icon('info',15)}Yama 重启后需要重新建池，旧 Pool 的数据无法通过新 Pool 访问。Oni 停止或重启后会丢失内存数据。</div>`;
}
