<script>
  import { Button, Chip } from '@snowui-design-system/components';
  import Picker from '../Picker.svelte';
  import { icon } from '../icons.js';
  import Metric from './Metric.svelte';
  import Meter from './Meter.svelte';
  import Period from './Period.svelte';

  let { t, base, view, period = $bindable() } = $props();
  const {cluster, hosts, machine, page, inventory, hostMetrics, upgradeIds} = $derived(view);
  const summary = $derived(page === 'overview');
  const source = $derived(base + '/machines');
  const labels = $derived({cpu:'CPU', memory:t.memory, io:t.io, network:t.network});

  function rate(bytes) {
    const units = ['B/s','KiB/s','MiB/s','GiB/s','TiB/s'];
    let i = 0;
    while (bytes >= 1024 && i < units.length-1) {
      bytes /= 1024;
      i++;
    }
    return {value:+bytes.toFixed(1), unit:units[i]};
  }

  function resources(host) {
    const {cpu,memory,read,write,rx,tx} = hostMetrics?.[host.machine_id] ?? {};
    const percent = n => Number.isFinite(n) ? {value:+n.toFixed(1), unit:'%'} : {};
    const speed = n => {
      const {value,unit} = rate(n);
      return value + ' ' + unit;
    };
    const traffic = (a,b,hint) => Number.isFinite(a) && Number.isFinite(b)
      ? {...rate(a+b), hint:hint(speed(a),speed(b))} : {};
    return {cpu:percent(cpu), memory:percent(memory), io:traffic(read,write,t.readWrite), network:traffic(rx,tx,t.rxTx)};
  }

  function sampleRange(from, to) {
    const start = new Date(from);
    const end = new Date(to);
    const sameDay = start.toDateString() === end.toDateString();
    return new Intl.DateTimeFormat(view.language, {
      timeStyle:'medium', dateStyle:sameDay ? undefined : 'short'
    }).formatRange(start,end);
  }

  const groups = $derived.by(() => {
    const unique = new Map();
    for (const {name,hosts} of inventory ?? []) {
      for (const host of hosts ?? []) {
        const key = host.machine_id || host.id;
        if (!unique.has(key)) unique.set(key,[]);
        unique.get(key).push({...host,name});
      }
    }
    return [...unique.values()];
  });
</script>

{#snippet upgradeNotice()}
  {#if upgradeIds.length}
    <div class="daemon-upgrade">
      {@html icon('info',20)}
      <div>
        <strong>{machine ? t.daemonUpdate : t.daemonUpdates(upgradeIds.length)}</strong>
        <small>{upgradeIds.every(id => !hostMetrics?.[id]) ? t.upgradeMetrics : t.upgradeHint}</small>
      </div>
      <Button type="button" size="md" variant="filled" data-action="upgrade" data-name={cluster.name}
        disabled={cluster.busy || view.pending}>
        {@html icon('upload')}{view.pending ? t.working : upgradeIds.length > 1 ? t.upgradeAll : t.upgradeDaemon}
      </Button>
    </div>
  {/if}
{/snippet}

{#snippet running(host)}
  {#if host.rows.length}
    <Chip class={'badge ' + (host.running === host.rows.length ? 'success' : 'warning')}>
      {host.running} / {host.rows.length}
    </Chip>
    {#if host.unknown}<small>{t.unknownCount(host.unknown)}</small>{/if}
  {:else}—{/if}
{/snippet}

{#snippet heartbeats(host)}
  {#if !host.members.length}—
  {:else if host.members.some(m => !m)}{t.states.unknown}
  {:else}
    {@const online = host.members.filter(m => m.online).length}
    <Chip class={'badge ' + (online === host.members.length ? 'success' : 'warning')}>
      {online} / {host.members.length}
    </Chip>
  {/if}
{/snippet}

{#if machine}
  {@const snapshot = hostMetrics?.[machine.machine_id]}
  {@const ranges = snapshot?.history ?? []}
  {@const history = ranges.find(row => row.span_ms >= +period * 3600000) ?? ranges.at(-1)}
  <a class="dash-back" href={source}>{@html icon('back')} {t.back(cluster.name + ' · ' + t.machines)}</a>
  <div class="dash-line">
    <div class="machine-name">
      <h1>
        <Picker id="machine-picker" kind="scope" label={t.switchMachine} value={machine.id}
          items={hosts.map(h => [h.id,h.id])} onselect={id => location.hash = source + '/' + id}/>
      </h1>
      <small>{machine.port ? 'pctl-daemon · ' + machine.port : t.localHost}</small>
    </div>
    <a href={base + '/events'}>{t.viewEvents} {@html icon('right',12)}</a>
  </div>
  {@render upgradeNotice()}
  <section class="machine-roles">
    <div class="dash-line">
      <h2><a href={base + '/instances'}>{t.clusterRoles} {@html icon('right',12)}</a></h2>
      <div class="machine-health">
        <small>{t.running}</small>{@render running(machine)}
        <small>{t.heartbeats}</small>{@render heartbeats(machine)}
      </div>
    </div>
    <div id="cluster-panel"></div>
    {#each machine.rows.filter(i => i.role === 'oni' && i.membership) as row}
      <small>{row.id} · {t.disks} · {row.membership.reported_disks.map(d => '#' + d.index).join(', ') || t.noDisks}</small>
    {/each}
  </section>
  <div class="dash-line">
    <div class="dash-line">
      <h2>{t.hostMetrics}</h2>
      <small>{#if history}
        {t.sampleRange} {sampleRange(history.from_ms,snapshot.time_ms)}
        {#if history.cpu.length < 2} · {t.collecting}{/if}
      {:else}{hostMetrics ? t.noMetrics : t.loading}{/if}</small>
    </div>
    <Period {t} bind:period/>
  </div>
  <div class="kpi-grid">
    {#each Object.entries(resources(machine)) as [key,metric]}
      <Metric label={labels[key]} value={metric.value ?? '—'} unit={metric.unit}
        hint={metric.hint} data={history?.[key]}/>
    {/each}
  </div>
{:else if page === 'all'}
  <div class="dash-line"><h1>{t.all}</h1>{#if inventory}<small>{t.machineCount(groups.length)}</small>{/if}</div>
  <small>{t.allHint}</small>
  {#if !inventory}<p>{t.loading}</p>
  {:else}
    {#each inventory.filter(c => !c.hosts) as c}
      <p class="alert">{t.unreadableCluster(c.name)}</p>
    {/each}
    <table class="dash-table all-table" aria-label={t.all}>
      <thead><tr><th>{t.machine}</th><th>{t.cluster}</th><th>{t.instances}</th><th>{t.running}</th><th></th></tr></thead>
      <tbody>
        {#each groups as group}
          {#each group as host,i}
            <tr class="linked-row">
              {#if !i}<td rowspan={group.length}><b>{host.id}</b></td>{/if}
              <td><a href={'#/' + host.name + '/machines/' + host.id}>{host.name}</a></td>
              <td>{host.roles || '—'}</td>
              <td>{@render running(host)}</td><td>{@html icon('right',12)}</td>
            </tr>
          {/each}
        {/each}
      </tbody>
    </table>
  {/if}
{:else}
  {#if !summary}
    <a class="dash-back" href={base}>{@html icon('back')} {t.back(cluster.name + ' · ' + t.overview)}</a>
    <div class="dash-line"><h1>{t.machines}</h1><small>{t.machineCount(hosts.length)}</small></div>
    {#if view.item}<p class="alert">{t.missingMachine}</p>{/if}
    {@render upgradeNotice()}
  {/if}
  <section class="machine-list">
    {#if summary}
      <div class="dash-line">
        <h2><a href={source}>{t.machines} {@html icon('right',12)}</a></h2>
        <small>{t.machineCount(hosts.length)}</small>
      </div>
    {/if}
    <table class="dash-table host-table" class:with-metrics={!summary} aria-label={t.machines}>
      <thead><tr>
        <th>{t.machine}</th><th>{t.clusterRoles}</th><th>{t.running}</th><th>{t.heartbeats}</th>
        {#if !summary}
          {#each Object.values(labels) as label}<th>{label}</th>{/each}
        {/if}
        <th></th>
      </tr></thead>
      <tbody>
        {#each summary ? hosts.slice(0,5) : hosts as host (host.id)}
          <tr class="linked-row">
            <td>
              <a href={source + '/' + host.id}>{host.id}</a>
              {#if upgradeIds.includes(host.machine_id)}<small class="upgrade-label">{t.updateAvailable}</small>{/if}
              <small class="mobile-roles">{host.roles}</small>
            </td>
            <td>{host.roles || '—'}</td>
            <td>{@render running(host)}</td>
            <td>{@render heartbeats(host)}</td>
            {#if !summary}
              {#each Object.entries(resources(host)) as [key,{value,unit,hint}]}
                <td data-label={labels[key]} title={hint}>
                  {#if value == null}—
                  {:else if unit === '%'}<Meter percent={value}/>{value}%
                  {:else}{value} {unit}{/if}
                </td>
              {/each}
            {/if}
            <td>{@html icon('right',12)}</td>
          </tr>
        {/each}
      </tbody>
    </table>
    {#if summary && hosts.length > 5}<a class="dash-back" href={source}>{t.viewMachines} {@html icon('right',12)}</a>{/if}
  </section>
{/if}
