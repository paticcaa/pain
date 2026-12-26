<script>
  import { tick } from 'svelte';
  import { MediaQuery } from 'svelte/reactivity';
  import { Button, Chip, Tag } from '@snowui-design-system/components';
  import { icon } from '../icons.js';
  import Picker from '../Picker.svelte';
  import { clusters, growth, machines } from './sample.js';
  import Performance from './Performance.svelte';
  import Capacity from './Capacity.svelte';
  import Hosts from './Hosts.svelte';
  import Resources from './Resources.svelte';
  import Metric from './Metric.svelte';
  import Meter from './Meter.svelte';

  let { language, languages, catalog } = $props();
  let messages = $state.raw(catalog());
  const t = $derived({...messages, ...messages.dashboard});
  const groups = [
    ['monitoring',['overview','performance','events']],
    ['resources',['capacity','machines','instances','pools']],
    ['global',['all']]
  ];
  const glyphs = {events:'clock', capacity:'server', all:'cluster'};
  const metrics = ['throughput','iops','latency'];
  const compact = new MediaQuery('(max-width: 960px)');
  let path = $state(location.hash);
  let menu = $state(false);
  let period = $state('1');
  let days = $state('7');
  let sort = $state('throughput');

  export function show(hash) {
    path = hash;
    menu = false;
  }

  const parts = $derived(path.split('/'));
  const cluster = $derived(clusters.find(c => c.name === parts[2]) ?? clusters[0]);
  const base = $derived('#/demo/' + cluster.name);
  const page = $derived(groups.some(([,pages]) => pages.includes(parts[3])) ? parts[3] : 'overview');
  const measure = $derived(metrics.includes(parts[4]) ? parts[4] : 'throughput');
  const source = $derived(base + '/' + page + (page === 'performance' ? '/' + measure : ''));
  const hosts = $derived(page === 'all' ? machines : cluster.machines);
  const machine = $derived(hosts.find(h => h.id === parts.at(-1)));
  const section = $derived(machine && page !== 'all' ? 'machines' : page);
  const active = $derived([...cluster.nodes].sort((a,b) => (b[sort] ?? -1) - (a[sort] ?? -1)));
  const reports = $derived(active.filter(node => node.throughput != null).length);
  const health = $derived([
    ['partitions', 12, 12, 'pools'],
    ['activeReplicas', 12*cluster.replicas, 12*cluster.replicas, 'pools'],
    ['heartbeats', cluster.members, cluster.members, 'instances'],
    ['connections', cluster.machines.filter(h => !h.disconnected).length, cluster.machines.length, 'machines'],
    ['running', cluster.running, cluster.instances.length, 'instances']
  ]);

  async function toggleMenu() {
    menu = !menu;
    await tick();
    document.querySelector(menu ? '#dash-nav [aria-current]' : '#nav-toggle').focus();
  }
</script>

<svelte:head><title>{machine?.id ?? t[section]} · {cluster.name} · Pain</title></svelte:head>
<svelte:window onkeydown={e => { if (menu && compact.current && e.key === 'Escape') toggleMenu(); }}/>

<div class="dash-header">
  <Button id="nav-toggle" type="button" variant="borderless" iconOnly aria-label={t.navigation}
    aria-expanded={menu} aria-controls="dash-nav" onclick={toggleMenu}>
    {@html icon(menu ? 'close' : 'menu',20)}
  </Button>
  <a class="brand" href={base}><img src="/logo.svg" alt="" width="28" height="28"> Pain</a>
  <small>{t.clusterName}</small>
  {#key cluster.name}
    <Picker id="cluster-picker" kind="scope" label={t.switchCluster} value={cluster.name}
      items={clusters.map(c => [c.name,c.name])} onselect={name => location.hash = '#/demo/' + name}/>
  {/key}
  <svelte:element this={page === 'overview' && !machine ? 'h1' : 'span'} class="section-name">{t[section]}</svelte:element>
  <Tag class="sample-label">{t.sample.label}</Tag>
  <span class="spacer"></span><small>{t.asOf}</small>
  <Picker id="language" kind="language" label={t.language} value={language} items={languages}
    onselect={value => messages = catalog(value)}/>
</div>
<div class="dash-body">
  {#if menu && compact.current}
    <button type="button" class="nav-dismiss" aria-label={t.close} tabindex="-1" onclick={toggleMenu}></button>
  {/if}
  <nav id="dash-nav" class:open={menu} aria-label={t.navigation}>
    {#each groups as [title,pages]}
      <small>{t[title]}</small>
      {#each pages as key}
        <a href={base + '/' + key} aria-current={section === key ? 'page' : undefined} onclick={() => menu = false}>
          {@html icon(glyphs[key] ?? key,20)}{t[key]}
        </a>
      {/each}
    {/each}
    <a href="#/" class="management-link">{@html icon('external',20)}{t.management}</a>
  </nav>
  <div class="dash-content" inert={menu && compact.current}>
    {#if machine || page === 'machines' || page === 'all'}
      {#key machine?.id}
        <Hosts {t} {base} {cluster} {page} {hosts} {machine} {source} bind:period/>
      {/key}
    {:else if page === 'overview'}
      <div class="kpi-grid">
        <Metric href={base + '/capacity'} label={t.freeSpace} value={cluster.storage.free.toFixed(1)}
          unit="TiB" hint={t.periods[24] + ' ' + growth(cluster.storage,1,true) + ' TiB'}/>
        {#each metrics as key}
          {@const [read,write] = cluster[key]}
          {@const latency = key === 'latency'}
          <Metric href={base + '/performance/' + key} label={latency ? t.writeLatency : t[key]}
            value={latency ? write : (read+write).toLocaleString('en-US')}
            unit={latency ? 'ms' : key === 'iops' ? t.perSecond : 'MiB/s'}
            hint={latency ? t.readP99 + ' ' + read + ' ms' : t.readWrite(read.toLocaleString('en-US'),write.toLocaleString('en-US'))}/>
        {/each}
      </div>
      {#if cluster.disconnected}
        <a class="dash-alert" href={source + '/' + cluster.disconnected.id}>
          <strong>{@html icon('alert')} {cluster.disconnected.id} {t.lost}</strong>
          <span>{t.alert}</span><b>{t.viewMachine} {@html icon('right',12)}</b>
        </a>
      {:else}
        <a class="dash-clear" href={base + '/events'}><Chip class="badge success">{t.noAlerts}</Chip>{t.viewEvents} {@html icon('right',12)}</a>
      {/if}
      <div class="overview-grid">
        <Performance {t} {cluster} {base} {metrics} bind:period/>
        <Capacity {t} {cluster} {base} {source}/>
        {@render activeMachines()}
        <section class="dash-panel cluster-health">
          <a class="dash-line" href={base + '/pools'}><h2>{t.health}</h2><small>{t.readyPools} {@html icon('right',12)}</small></a>
          {#each health as [label,count,total,route]}
            <a class="health-row" href={base + '/' + route}>
              {t[label]}<Chip class={'badge ' + (count === total ? 'success' : 'warning')}>{count} / {total}</Chip>
              {@html icon('right',12)}
            </a>
          {/each}
        </section>
      </div>
    {:else}
      <a class="dash-back" href={base}>{@html icon('back')} {t.back(cluster.name + ' · ' + t.overview)}</a>
      <div class="dash-line"><h1>{t[page]}</h1><small>{cluster.endpoint}</small></div>
      {#if page === 'capacity'}
        <Capacity {t} {cluster} {base} {source} full bind:days/>
      {:else if page === 'performance'}
        <Performance {t} {cluster} {base} {metrics} bind:period {measure}/>
        {@render activeMachines()}
      {:else}
        <Resources {t} {cluster} {source} tab={page}/>
      {/if}
    {/if}
  </div>
</div>

{#snippet activeMachines()}
  <section class="dash-panel active-machines">
    <div class="dash-line">
      <h2><a href={base + '/machines'}>{t.active} {@html icon('right',12)}</a></h2>
      <small>{cluster.name} · 10:30 · {t.reports(reports,active.length)}</small>
    </div>
    <table aria-label={t.active}>
      <thead><tr>
        <th>{t.machine}</th>
        {#each ['iops','throughput'] as key}
          <th aria-sort={sort === key ? 'descending' : undefined}>
            <button type="button" onclick={() => sort = key}>{t[key]}{sort === key ? ' ↓' : ''}</button>
            {#if key === 'throughput'}<span> MiB/s</span>{/if}
          </th>
        {/each}
        <th></th>
      </tr></thead>
      <tbody>
        {#each active as node (node.id)}
          <tr class="linked-row">
            <td><a href={source + '/' + node.id}>{node.id}</a><small>{node.roles}</small></td>
            {#each ['iops','throughput'] as key}
              <td>
                {#if node[key] == null}—{:else}
                  {#if key === sort}<Meter percent={100*node[key]/active[0][key]}/>{/if}
                  {node[key].toLocaleString('en-US')}
                {/if}
              </td>
            {/each}
            <td>{@html icon('right',12)}</td>
          </tr>
        {/each}
      </tbody>
    </table>
  </section>
{/snippet}
