import { duration, locale, stepMessage, t, when } from './i18n.js';
import { button, esc, icon } from './ui.js';

function operationLabel(op) {
  const labels = op.error ? t.failed : op.finished_at_ms ? t.completed : t.executing;
  return labels[op.action];
}

function elapsed(op) {
  const ms = Math.max(0,(op.finished_at_ms ?? Date.now()) - op.started_at_ms);
  return t.elapsed(ms < 1000 ? (ms / 1000).toFixed(1) + ' s' : duration(ms / 1000));
}

function summary(op) {
  const step = op.steps.at(-1);
  if (op.finished_at_ms && !op.error) return [op.instance,t.stepsDone(op.steps.length)].filter(Boolean).join(' · ');
  if (!step) return op.instance || t.recent;
  const label = op.error && step.kind === 'start' ? t.startupFailed(step.instance) : stepMessage(step);
  return t.stepNumber(op.steps.length) + ' · ' + label;
}

export function progress(c) {
  const op = c.deployment;
  const active = op.action && !op.finished_at_ms;
  const level = op.error ? 'error' : !op.action || active ? 'info' : 'success';
  const glyph = op.error ? 'alert' : !op.action || active ? 'clock' : 'circle';
  const label = op.action ? operationLabel(op) : t.recent;
  const detail = op.action ? summary(op) : c.state === 'draft' ? t.reserved : t.idle;
  return `<section class="panel progress ${level}" aria-label="${t.recent}">
    <i>${icon(glyph)}</i>
    <div><h2 role="status">${esc(label)}</h2>${op.action ? `<small>${elapsed(op)}</small>` : ''}</div>
    <p title="${esc(detail)}">${esc(detail)}</p>
    ${op.action ? button('operation',t.viewDetails,null,'link') : ''}
  </section>`;
}

function failure(op) {
  if (!op.error) return '';
  const step = op.steps.at(-1);
  if (step?.kind !== 'start') return `<p class="alert">${icon('alert')}${esc(op.error)}</p>`;
  return `<div class="failure">
    <strong>${icon('alert')} ${esc(t.startupFailed(step.instance))}</strong>
    <p>${op.output ? t.inspectOutput : t.noOutput}</p>
    <details><summary>${icon('right')} ${t.originalError}</summary><p>${esc(op.error)}</p></details>
  </div>`;
}

export function operationDetails(cluster, op) {
  const level = op.error ? 'failed' : op.finished_at_ms ? 'running' : 'starting';
  const steps = op.steps.map((step,index) => {
    const end = op.steps[index + 1]?.started_at_ms ?? op.finished_at_ms;
    const last = index === op.steps.length - 1;
    const glyph = last && op.error ? 'alert' : end == null ? 'clock' : 'circle';
    const seconds = (Math.max(0,(end ?? Date.now()) - step.started_at_ms) / 1000).toFixed(1);
    return `<li class="step-${glyph}">${icon(glyph)}${esc(stepMessage(step))}<code>${seconds} s</code></li>`;
  }).join('');
  return `<div class="operation-head">
      <span class="badge ${level}"><i></i>${esc(operationLabel(op))}</span>
      <code>${esc(cluster)}${op.instance ? ' / ' + esc(op.instance) : ''}</code><small>${elapsed(op)}</small>
    </div>
    <small class="operation-time">${when(op.started_at_ms,'medium')} – ${op.finished_at_ms ? when(op.finished_at_ms,'medium') : t.working}</small>
    ${failure(op)}
    ${steps ? `<h3>${t.stepList}</h3><ol>${steps}</ol>` : ''}
    ${op.output ? `<div class="line"><h3>${t.startupOutput}</h3><code>stdout.log</code>
      ${button('copy',t.copyText,'copy','link')}</div>
      <pre tabindex="0" id="output">${esc(op.output)}</pre>` : ''}`;
}

function object(name, event) {
  const op = event.operation;
  return event.agent || event.instance || event.step?.instance || op?.instance ||
    (op?.error && op.steps.at(-1)?.instance) || event.pool || name;
}

function description(event) {
  const labels = t.eventSummary;
  switch (event.kind) {
    case 'begin': return t.began[event.action];
    case 'step': return stepMessage(event.step);
    case 'finish': return operationLabel(event.operation) + ' · ' + summary(event.operation);
    case 'copy': return labels.copy(event.source);
    case 'flag': return labels.flag(event.flag,event.persist,event.error);
    case 'health': return labels.health(t.states[event.health]);
    case 'heartbeat': return event.online ? t.online : t.offline;
    case 'agent_upgrade': return event.error ? t.upgradeFailed : t.upgradeComplete;
    case 'pool': return event.error ? labels.poolFailed : labels.pool;
    default: return labels[event.kind];
  }
}

function levelLabel(level) {
  const glyph = {error:'alert',warning:'alert',info:'info',success:'circle'}[level];
  return `<span class="level ${level}">${icon(glyph)}${t.eventLevels[level]}</span>`;
}

export function eventDetails(name, event) {
  if (event.operation) return operationDetails(name,event.operation);
  return `<dl>
    <dt>${t.eventTime}</dt><dd>${when(event.time_ms,'medium')}</dd>
    <dt>${t.eventLevel}</dt><dd>${levelLabel(event.level)}</dd>
    <dt>${t.eventObject}</dt><dd>${esc(object(name,event))}</dd>
    <dt>${t.events}</dt><dd>${esc(description(event))}</dd>
    ${event.kind === 'agent_upgrade' ? `
    <dt>${t.currentBuild}</dt><dd>${esc(event.previous.slice(0,10))}</dd>
    <dt>${t.targetBuild}</dt><dd>${esc(event.build.slice(0,10))}</dd>
    ${event.backup ? `<dt>${t.backupDirectory}</dt><dd>${esc(event.backup)}</dd>` : ''}
    ${event.archive.length && event.backup ? `<dt>${t.archiveDeployment}</dt><dd>${event.archive.map(esc).join(', ')}</dd>` : ''}` : ''}
    </dl>${event.error ? `<p class="alert">${esc(event.error)}</p>` : ''}`;
}

export function eventTable(name, events) {
  const today = new Date().toDateString();
  const time = new Intl.DateTimeFormat(locale,{hourCycle:'h23',timeStyle:'medium'});
  return `<div class="table-wrap"><table class="event-table"><thead><tr>
    <th>${t.eventTime}</th><th>${t.eventLevel}</th><th>${t.eventObject}</th><th>${t.events}</th><th></th>
    </tr></thead><tbody>${events.map(event => {
      const target = object(name,event);
      const message = description(event);
      const date = new Date(event.time_ms);
      const stamp = date.toDateString() === today ? time.format(date) : when(event.time_ms,'medium');
      return `<tr data-action="event" data-id="${event.id}" data-level="${event.level}" data-object="${esc(target)}"
          data-key="${esc((target + ' ' + message).toLowerCase())}">
        <td title="${when(event.time_ms,'medium')}"><code>${stamp}</code></td>
        <td>${levelLabel(event.level)}</td><td><code>${esc(target)}</code></td>
        <td><button data-action="event" data-id="${event.id}">${esc(message)}</button></td><td>${icon('right')}</td></tr>`;
    }).join('')}</tbody></table></div>`;
}
