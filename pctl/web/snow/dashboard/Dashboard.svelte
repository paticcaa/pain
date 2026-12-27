<script>
  import { tick } from 'svelte';
  import { MediaQuery } from 'svelte/reactivity';
  import { Button } from '@snowui-design-system/components';
  import { icon } from '../icons.js';
  import Picker from '../Picker.svelte';
  import { sampleMetrics } from './sample.js';
  import Performance from './Performance.svelte';
  import Capacity from './Capacity.svelte';
  import Hosts from './Hosts.svelte';
  import Metric from './Metric.svelte';

  let { initial, languages } = $props();
  let view = $state.raw(initial);
  const {cluster, page, item, machine, hosts, messages} = $derived(view);
  const t = $derived({...messages, ...messages.dashboard});
  const groups = [
    ['monitoring',['overview','performance','events']],
    ['resources',['capacity','machines','instances','pools']],
    ['global',['all']]
  ];
  const glyphs = {events:'clock', capacity:'server', all:'cluster'};
  const metrics = ['throughput','iops','latency'];
  const compact = new MediaQuery('(max-width: 960px)');
  let menu = $state(false);
  let period = $state('1');
  let days = $state('7');
  const base = $derived('#/' + cluster.name);
  const section = $derived(page === 'monitoring' ? 'instances' : page);
  const measure = $derived(metrics.includes(item) ? item : 'throughput');
  const members = $derived(hosts.flatMap(h => h.members));
  const unknown = $derived(hosts.reduce((n,h) => n + h.unknown,0));
  const sample = $derived(sampleMetrics(hosts));

  export function show(next) {
    if (next.page !== page || next.item !== item) menu = false;
    view = next;
  }

  async function toggleMenu() {
    menu = !menu;
    await tick();
    document.querySelector(menu ? '#dash-nav [aria-current]' : '#nav-toggle')?.focus();
  }
</script>

<svelte:head><title>{page === 'overview' ? '' : (machine?.id ?? t[section]) + ' · '}{cluster.name} · Pain</title></svelte:head>
<svelte:window onkeydown={e => { if (menu && compact.current && e.key === 'Escape') toggleMenu(); }}/>

<div class="dash-header">
  <Button id="nav-toggle" type="button" variant="borderless" iconOnly aria-label={t.navigation}
    aria-expanded={menu} aria-controls="dash-nav" onclick={toggleMenu}>
    {@html icon(menu ? 'close' : 'menu',20)}
  </Button>
  <a class="brand" href="#/"><img src="/logo.svg" alt="" width="28" height="28"> Pain</a>
  <small>{t.clusterName}</small>
  <Picker id="cluster-picker" kind="scope" label={t.switchCluster} value={cluster.name}
    items={view.names.map(name => [name,name])} onselect={name => location.hash = '#/' + name}/>
  <span class="section-name">{t[section]}</span>
  <span class="spacer"></span>
  <Picker id="language" kind="language" label={t.language} value={view.language} items={languages}/>
  <div id="dash-tools" class="actions"></div>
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
    {#if page === 'overview'}
      <div class="summary-head" id="cluster-panel"></div>
      <div class="kpi-grid">
        <Metric href={base + '/machines'} label={t.machines} value={hosts.length}
          hint={t.assigned(hosts.filter(h => h.rows.length).length)}/>
        <Metric href={base + '/instances'} label={t.running} value={cluster.running} unit={'/ ' + cluster.total}
          hint={unknown ? t.unknownCount(unknown) : t.instances}/>
        <Metric href={base + '/instances'} label={t.heartbeats}
          value={members.some(m => !m) ? '—' : members.filter(m => m.online).length}
          unit={'/ ' + members.length} hint="Asura · Oni"/>
        <Metric href={base + '/pools'} label={t.readyPools} value={cluster.pools?.filter(p => p.ready).length ?? '—'}
          unit={cluster.pools?.length ? '/ ' + cluster.pools.length : ''}
          hint={cluster.pools ? cluster.pools.length ? t.pools : t.noPools : t.states.unknown}/>
      </div>
      <Hosts {t} {base} {view} bind:period/>
      {#if sample.storage}
        <div class="overview-grid">
          <Performance {t} {sample} {base} {metrics} bind:period/>
          <Capacity {t} {sample} {base}/>
        </div>
      {/if}
    {:else if page === 'machines' || page === 'all'}
      {#key machine?.id}
        <Hosts {t} {base} {view} bind:period/>
      {/key}
    {:else if page === 'capacity' || page === 'performance'}
      <a class="dash-back" href={base}>{@html icon('back')} {t.back(cluster.name + ' · ' + t.overview)}</a>
      <div class="dash-line"><h1>{t[page]}</h1><small>{cluster.endpoint}</small></div>
      {#if !sample.storage}
        <small>{t.noOni}</small>
      {:else if page === 'capacity'}
        <Capacity {t} {sample} {base} full bind:days/>
      {:else}
        <Performance {t} {sample} {base} {metrics} bind:period {measure}/>
      {/if}
    {:else}
      <div class="management-content" id="cluster-panel"></div>
    {/if}
  </div>
</div>
