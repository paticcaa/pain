<script>
  import { Chip, Tag } from '@snowui-design-system/components';
  import Picker from '../Picker.svelte';
  import { icon } from '../icons.js';
  import { sampleHost, series } from './sample.js';
  import Metric from './Metric.svelte';
  import Meter from './Meter.svelte';
  import Period from './Period.svelte';

  let { t, base, view, period = $bindable() } = $props();
  const {cluster, hosts, machine, page, inventory} = $derived(view);
  const summary = $derived(page === 'overview');
  const source = $derived(base + '/machines');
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
  {@const sample = sampleHost(machine.id)}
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
    <h2>{t.hostMetrics}<Tag class="sample-label">{t.sample.label}</Tag></h2>
    <Period {t} bind:period/>
  </div>
  <div class="kpi-grid">
    <Metric label="CPU" value={sample.cpu} unit="%" data={series(sample.cpu,+period,2)}/>
    <Metric label={t.memory} value={sample.memory} unit="%" data={series(sample.memory,+period,3,true)}/>
    <Metric label={t.io} value={sample.io} unit="MiB/s" hint={t.readWrite(sample.read,sample.io-sample.read)}
      data={series(sample.io,+period,4)}/>
    <Metric label={t.network} value={sample.network} unit="MiB/s" hint={t.rxTx(sample.rx,sample.network-sample.rx)}
      data={series(sample.network,+period,5)}/>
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
  {/if}
  <section class="machine-list">
    {#if summary}
      <div class="dash-line">
        <h2><a href={source}>{t.machines} {@html icon('right',12)}</a></h2>
        <small>{t.machineCount(hosts.length)}</small>
      </div>
    {/if}
    <table class="dash-table host-table" aria-label={t.machines}>
      <thead><tr>
        <th>{t.machine}</th><th>{t.clusterRoles}</th><th>{t.running}</th><th>{t.heartbeats}</th>
        {#if !summary}
          {#each ['CPU',t.memory,t.io] as label}
            <th>{label} <Tag class="sample-label">{t.sample.label}</Tag></th>
          {/each}
        {/if}
        <th></th>
      </tr></thead>
      <tbody>
        {#each summary ? hosts.slice(0,5) : hosts as host (host.id)}
          <tr class="linked-row">
            <td><a href={source + '/' + host.id}>{host.id}</a><small class="mobile-roles">{host.roles}</small></td>
            <td>{host.roles || '—'}</td>
            <td>{@render running(host)}</td>
            <td>{@render heartbeats(host)}</td>
            {#if !summary}
              {@const sample = sampleHost(host.id)}
              {#each [sample.cpu,sample.memory] as percent}
                <td><Meter {percent}/>{percent}%</td>
              {/each}
              <td>{sample.io} MiB/s</td>
            {/if}
            <td>{@html icon('right',12)}</td>
          </tr>
        {/each}
      </tbody>
    </table>
    {#if summary && hosts.length > 5}<a class="dash-back" href={source}>{t.viewMachines} {@html icon('right',12)}</a>{/if}
  </section>
{/if}
