import { duration, stepMessage, t, when } from './i18n.js';
import { badge, button, esc, icon, request, roleLabels, snow } from './ui.js';

function operationLabel(op) {
  const labels = {running:t.executing, succeeded:t.completed, failed:t.failed, interrupted:t.interrupted};
  return labels[op.status][op.action];
}

function level(op) {
  return {running:'info', succeeded:'success', failed:'error', interrupted:'warning'}[op.status];
}

function elapsed(op) {
  const ms = Math.max(0,(op.finished_at_ms ?? Date.now()) - op.started_at_ms);
  return t.elapsed(ms < 1000 ? (ms / 1000).toFixed(1) + ' s' : duration(ms / 1000));
}

function summary(op) {
  const step = op.steps?.at(-1) ?? op.step;
  const count = op.steps?.length ?? op.step_count;
  if (op.status === 'succeeded') return [op.instance,t.stepsDone(count)].filter(Boolean).join(' · ');
  if (!step) return op.instance || t.recent;
  const label = op.status === 'failed' && step.kind === 'start' ? t.startupFailed(step.instance) : stepMessage(step);
  return t.stepNumber(count) + ' · ' + label;
}

export function progress(c) {
  const op = c.deployment;
  const state = op ? level(op) : 'info';
  const label = op ? operationLabel(op) : t.recent;
  const detail = op ? summary(op) : c.state === 'draft' ? t.reserved : t.idle;
  return `<section class="panel progress ${state}" aria-label="${t.recent}">
    <div><h2 role="status">${badge(state,label,true)}</h2>${op ? `<small>${elapsed(op)}</small>` : ''}</div>
    <p title="${esc(detail)}">${esc(detail)}</p>
    <div class="actions">
      ${button('history',t.operationHistory,'clock','ghost')}
      ${op ? button('operation',t.viewDetails,null,'secondary') : ''}
    </div>
  </section>`;
}

export function operationRows(rows) {
  return rows.map(op => `<div class="operation-row">
    ${badge(level(op),operationLabel(op))}
    <code>${esc(op.instance || t.revision(op.revision))}</code>
    ${button('attempt',when(op.started_at_ms,'medium'),'right','link','',op.operation_id)}
  </div>`).join('');
}

function failure(op) {
  if (op.status === 'interrupted') return `<p class="warning">${icon('alert')}${t.interruption}</p>`;
  if (!op.error) return '';
  const step = op.steps.at(-1);
  if (step?.kind === 'bootstrap') {
    return `<div class="failure"><strong>${icon('alert')} ${t.bootstrapFailed}</strong><p>${esc(op.error)}</p></div>`;
  }
  if (step?.kind !== 'start') return `<p class="alert">${icon('alert')}${esc(op.error)}</p>`;
  const title = t.startupFailed(step.instance);
  const hint = op.output ? t.inspectOutput : t.noOutput;
  return `<div class="failure">
    <strong>${icon('alert')} ${esc(title)}</strong>
    <p>${hint}</p>
    ${snow('disclosure',{label:t.originalError,text:op.error})}
  </div>`;
}

export function operationDetails(cluster, op) {
  const steps = op.steps.map(step => {
    const end = step.finished_at_ms;
    const glyph = step.status === 'succeeded' ? 'circle' : step.status === 'running' ? 'clock' : 'alert';
    const seconds = (Math.max(0,(end ?? Date.now()) - step.started_at_ms) / 1000).toFixed(1);
    return `<li class="step-${glyph}">${icon(glyph)}${esc(stepMessage(step))}<code>${seconds} s</code></li>`;
  }).join('');
  return `<div class="operation-head">
      ${badge(level(op),operationLabel(op))}
      <code>${esc(cluster)}${op.instance ? ' / ' + esc(op.instance) : ''}</code><small>${elapsed(op)}</small>
    </div>
    <small class="operation-time">${when(op.started_at_ms,'medium')} – ${op.finished_at_ms ? when(op.finished_at_ms,'medium') : t.working}</small>
    <div class="operation-reference">
      <small>${t.revision(op.revision)}</small>
      ${button('copy',t.copyOperationId,'copy','link','',op.operation_id)}
    </div>
    ${failure(op)}
    ${steps ? `<h3>${t.stepList}</h3><ol>${steps}</ol>` : ''}
    ${op.output ? `<div class="line"><h3>${t.startupOutput}</h3><code>stdout.log</code>
      ${button('copy',t.copyText,'copy','link')}</div>
      <pre tabindex="0" id="output">${esc(op.output)}</pre>` : ''}`;
}

function object(name, event) {
  return event.object || event.instance || name;
}

const pageSize = 50;

// Older pages belong to the original snapshot. Only the live end advances
// with each poll, even when no new records match the server-side filters.
export async function readTimeline(cluster, filters, timeline, action, reading) {
  const deployment = cluster.config.deployment_id;
  const expired = {deployment_id:deployment,expired:true};
  const read = async params => {
    const page = await request(`/clusters/${cluster.name}/events?` + new URLSearchParams(params));
    if (page.deployment_id !== deployment) throw Object.assign(new Error(),{code:'cursor_expired'});
    return page;
  };
  async function latest() {
    const params = {limit:pageSize};
    for (const [key,value] of Object.entries(filters)) {
      if (key === 'query' || !value) continue;
      params[key] = key === 'since' || key === 'until' ? Date.parse(value) : value;
    }
    const page = await read(params);
    return {...page,checkpoint:page.head_checkpoint ?? page.checkpoint};
  }
  try {
    if (action === 'latest') return await latest();
    if (timeline.deployment_id && timeline.deployment_id !== deployment) return expired;
    if (!action && (timeline.expired || timeline.error)) return timeline;
    if (!timeline.events) return await latest();
    const older = action === 'earlier';
    if (!older && (timeline.newer || !timeline.checkpoint)) {
      return action === 'refresh' ? await latest() : timeline;
    }
    const page = await read(older ? {cursor:timeline.next_cursor} : {after:timeline.checkpoint});
    const kept = timeline.events.filter(e => e.received_ms >= page.from_ms);
    const result = {...timeline,error:null};
    // Do not rebuild a long table on every tick of the retention clock.
    if (page.history_limited || kept.length < timeline.events.length) {
      result.history_limited = true;
      result.from_ms = page.from_ms;
    }
    if (older) {
      return {...result,expanded:true,events:kept.concat(page.events),next_cursor:page.next_cursor};
    }
    if (page.events.length && (timeline.expanded || reading())) {
      return {...result,events:kept,newer:true};
    }
    // Bound unattended tabs. Reopen at the latest page so the older cursor
    // always starts immediately below the rows we show, even after a burst.
    if (page.next_cursor || kept.length + page.events.length > 2 * pageSize) return await latest();
    return {...result,events:page.events.concat(kept),checkpoint:page.checkpoint};
  } catch (error) {
    if (error.code === 'cursor_expired') return expired;
    return {...timeline,expired:false,error:{message:error.message,action}};
  }
}

function description(event) {
  const labels = t.eventSummary;
  const fields = event.attributes;
  switch (event.kind) {
    case 'begin': return t.began[fields.action];
    case 'step': return stepMessage(fields.step);
    case 'finish': return operationLabel(fields) + ' · ' + summary({...fields,instance:event.instance});
    case 'copy': return labels.copy(fields.source);
    case 'flag': return labels.flag(fields.flag,fields.persist,event.error);
    case 'health': return labels.health(t.states[fields.health]);
    case 'pain.member.offline': return labels.timeout;
    case 'pain.member.online': return labels.recovered;
    case 'agent_upgrade': return event.error ? t.failed.upgrade : t.completed.upgrade;
    case 'pool': return event.error ? labels.poolFailed : labels.pool;
    case 'create': case 'edit': return labels[event.kind];
    default: return event.kind;
  }
}

function levelLabel(level) {
  return badge(level,t.eventLevels[level]);
}

export function eventDetails(name, event) {
  const fields = event.attributes;
  const source = Object.hasOwn(roleLabels,event.source) ? roleLabels[event.source] : event.source;
  return `<dl>
    <dt>${t.eventTime}</dt><dd>${when(event.time_ms,'medium')}</dd>
    <dt>${t.receivedTime}</dt><dd>${when(event.received_ms,'medium')}</dd>
    <dt>${t.eventLevel}</dt><dd>${levelLabel(event.level)}</dd>
    <dt>${t.eventSource}</dt><dd>${esc(source)}</dd>
    <dt>${t.eventKind}</dt><dd>${esc(event.kind)}</dd>
    <dt>${t.eventObject}</dt><dd>${esc(object(name,event))}</dd>
    ${event.instance ? `<dt>${t.instanceName}</dt><dd>${esc(event.instance)}</dd>` : ''}
    ${fields.endpoint ? `<dt>${t.listenAddress}</dt><dd>${esc(fields.endpoint)}</dd>` : ''}
    ${event.trace_id ? `<dt>Trace ID</dt><dd>${esc(event.trace_id)}</dd>` : ''}
    ${event.span_id ? `<dt>Span ID</dt><dd>${esc(event.span_id)}</dd>` : ''}
    <dt>${t.events}</dt><dd>${esc(description(event))}</dd>
    ${event.kind === 'agent_upgrade' ? `
    <dt>${t.currentBuild}</dt><dd>${esc(fields.previous.slice(0,10))}</dd>
    <dt>${t.targetBuild}</dt><dd>${esc(fields.build.slice(0,10))}</dd>
    ${fields.backup ? `<dt>${t.backupDirectory}</dt><dd>${esc(fields.backup)}</dd>` : ''}` : ''}
    </dl>${event.error ? `<p class="alert">${esc(Object.hasOwn(t.errors,event.error) ? t.errors[event.error] : event.error)}</p>` : ''}`;
}

export function eventTable(name, events) {
  return `<div class="table-wrap"><table class="event-table"><thead><tr>
    <th>${t.eventTime}</th><th>${t.eventLevel}</th><th>${t.eventObject}</th><th>${t.events}</th><th></th>
    </tr></thead><tbody>${events.map(event => {
      const target = object(name,event);
      const message = description(event);
      const key = [target,event.instance,event.kind,message].join(' ').toLowerCase();
      return `<tr data-action="event" data-id="${esc(event.id)}" data-key="${esc(key)}">
        <td><code>${when(event.time_ms,'medium')}</code></td>
        <td>${levelLabel(event.level)}</td><td><code title="${esc(target)}">${esc(target)}</code></td>
        <td>${button('event',message,null,'link','',event.id)}</td><td>${icon('right')}</td></tr>`;
    }).join('')}</tbody></table></div>`;
}
