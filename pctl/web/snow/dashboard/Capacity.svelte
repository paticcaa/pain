<script>
  import { Segmented, Tag } from '@snowui-design-system/components';
  import { icon } from '../icons.js';
  import CapacityDonut from '../CapacityDonut.svelte';
  import { growth } from './sample.js';
  import Trend from './Trend.svelte';
  import Meter from './Meter.svelte';

  let { t, sample, base, full = false, days = $bindable('7') } = $props();
  const storage = $derived(sample.storage);
  const nodes = $derived([...sample.nodes].sort((a,b) => b.percent - a.percent));
  const peak = $derived(nodes[0]);
  const low = $derived(Math.min(...storage.trend));
  const high = $derived(Math.max(...storage.trend));
  const padding = $derived(Math.max(.2,(high-low)*.15));
  const min = $derived(Math.max(0,Math.floor((low-padding)*5)/5));
  const max = $derived(Math.ceil((high+padding)*5)/5);
  let index = $state(7);
</script>

{#snippet summary()}
  <section class="dash-panel storage-panel">
    <div class="dash-line">
      <h2>{#if full}{t.sample.capacity}{:else}<a href={base + '/capacity'}>{t.sample.capacity} {@html icon('right',12)}</a>{/if}<Tag class="sample-label">{t.sample.label}</Tag></h2>
      <small>{t.total(storage.total)}</small>
    </div>
    <CapacityDonut labels={t.sample} {storage}/>
    <div class="dash-line weekly">
      <div><small>{t.weekly}</small><b>{growth(storage,7)} TiB</b></div>
      {#if !full}<Trend data={storage.trend} {min} {max} spark/>{/if}
    </div>
    {#if nodes.length > 1}
      <a class="highest" href={base + '/machines/' + peak.id}>
        {t.highest}<b>{peak.id}</b><b>{peak.percent.toFixed(1)}%</b>{@html icon('right',12)}
      </a>
    {/if}
  </section>
{/snippet}

{#if full}
  {@const time = '12/' + (19+index) + ' 10:30'}
  {@const amount = storage.trend[index].toFixed(1) + ' TiB'}
  <small>{t.capacityHint}</small>
  <div class="storage-grid">
    {@render summary()}
    <section class="dash-panel">
      <div class="dash-line"><h2>{t.usedTrend}<Tag class="sample-label">{t.sample.label}</Tag></h2><small>{t.periods[168]} · TiB</small></div>
      <div class="dash-line"><small>{time}</small><strong>{amount}</strong></div>
      <div class="scaled-trend storage-trend">
        <div><span>{max.toFixed(1)}</span><span>{((max+min)/2).toFixed(1)}</span><span>{min.toFixed(1)}</span></div>
        <Trend data={storage.trend} {min} {max} bind:index label={t.usedTrend} description={time + ' · ' + amount}/>
        <div class="trend-axis">{#each storage.trend as _,i}<span>12/{19+i}</span>{/each}</div>
      </div>
    </section>
  </div>
  <section>
    <div class="dash-line">
      <h2>{t.byMachine}<Tag class="sample-label">{t.sample.label}</Tag></h2>
      <Segmented size="sm" aria-label={t.change} bind:value={days}
        items={[{value:'1',label:t.periods[24]}, {value:'7',label:t.periods[168]}]}/>
    </div>
    <small>{t.storageHint}</small>
    <table class="dash-table storage-table" aria-label={t.byMachine}>
      <thead><tr>
        <th>{t.machine}</th><th>{t.usage}</th><th>{t.remaining}</th><th>{t.utilization}</th><th>{t.change}</th><th></th>
      </tr></thead>
      <tbody>
        {#each nodes as node}
          <tr class="linked-row">
            <td><a href={base + '/machines/' + node.id}>{node.id}</a><small>{node.oni}</small></td>
            <td>{node.used.toFixed(1)} / {node.total}</td>
            <td>{node.free.toFixed(1)}</td>
            <td><Meter percent={node.percent}/>{node.percent.toFixed(1)}%</td>
            <td>{growth(node,+days)}</td><td>{@html icon('right',12)}</td>
          </tr>
        {/each}
      </tbody>
    </table>
  </section>
{:else}
  {@render summary()}
{/if}
