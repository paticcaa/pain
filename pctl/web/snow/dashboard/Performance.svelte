<script>
  import { Tab } from '@snowui-design-system/components';
  import { icon } from '../icons.js';
  import { series } from './sample.js';
  import Period from './Period.svelte';
  import Trend from './Trend.svelte';

  let { t, cluster, base, metrics, measure, period = $bindable() } = $props();
  let index = $state(48);
  const url = $derived(base + '/performance/');
  const tracks = $derived(metrics.map((key,i) => {
    const [r,w] = cluster[key];
    const read = series(r,+period,2*i+1);
    const write = series(w,+period,2*i+2);
    const latency = key === 'latency';
    return {
      key, read, write, data:latency ? write : read.map((value,j) => value + write[j]),
      label:latency ? t.writeP99 : t[key], unit:latency ? 'ms' : key === 'iops' ? t.perSecond : 'MiB/s',
      format:value => latency ? value.toFixed(1) : Math.round(value).toLocaleString('en-US')
    };
  }));
  const track = $derived(tracks.find(row => row.key === measure));

  function tick(i, full = false) {
    const sample = new Date(Date.UTC(2026,11,26,10,30) - (48-i)*period*3600000/48);
    const time = sample.toISOString().slice(11,16);
    const date = '12/' + sample.getUTCDate();
    if (full && period !== '1') return date + ' ' + time;
    return period === '168' ? date : time;
  }
</script>

{#snippet axis()}
  <div class="trend-axis">
    {#each [0,12,24,36,48] as i}<span>{tick(i)}</span>{/each}
  </div>
{/snippet}

{#if track}
  {@const max = Math.ceil(Math.max(...track.read,...track.write)*1.15/2)*2}
  {@const read = track.format(track.read[index])}
  {@const write = track.format(track.write[index])}
  <small>{t.performanceHint}</small>
  <Tab variant="underline" size="md" aria-label={t.performance} itemRole="tab" selectionFollowsFocus value={measure}
    items={metrics.map(value => ({value,label:t[value]}))} onChange={value => location.hash = url + value}/>
  <section class="dash-panel">
    <div class="dash-line"><h2>{t[measure]}</h2><Period {t} bind:period/></div>
    <div class="trend-legend">
      <span>{t.sample.read} {read}</span><span>{t.sample.write} {write}</span>
      <small>{tick(index,true)} · {track.unit}</small>
    </div>
    <div class="scaled-trend">
      <div><span>{max}</span><span>{max/2}</span><span>0</span></div>
      <Trend data={track.read} second={track.write} {max} bind:index label={t[measure]}
        description={tick(index,true) + ' · ' + t.readWrite(read,write) + ' ' + track.unit}/>
      {@render axis()}
    </div>
  </section>
{:else}
  <section class="dash-panel performance-panel">
    <div class="dash-line">
      <h2><a href={url + 'throughput'}>{t.clusterPerformance} {@html icon('right',12)}</a></h2>
      <Period {t} bind:period/>
    </div>
    <div class="tracks">
      {#each tracks as row}
        {@const value = row.format(row.data[index])}
        <a href={url + row.key}>
          {row.label} {@html icon('right',12)}
          <strong>{value} <span>{row.unit}</span></strong>
        </a>
        <Trend data={row.data} bind:index label={row.label}
          description={tick(index,true) + ' · ' + value + ' ' + row.unit}/>
      {/each}
      <small title={t.sampleTime}>{tick(index,true)}</small>
      {@render axis()}
    </div>
  </section>
{/if}
