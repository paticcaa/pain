<script>
  import { Chip, Tab } from '@snowui-design-system/components';
  import Picker from '../Picker.svelte';
  import { icon } from '../icons.js';
  import { series } from './sample.js';
  import Metric from './Metric.svelte';
  import Meter from './Meter.svelte';
  import Period from './Period.svelte';
  import Resources from './Resources.svelte';

  let { t, base, cluster, page, hosts, machine, source, period = $bindable() } = $props();
  const global = $derived(page === 'all');
  const allocation = $derived(!global && cluster.nodes.find(node => node.id === machine?.id));
  let tab = $state('instances');
</script>

{#if machine}
  <a class="dash-back" href={source}>
    {@html icon('back')} {t.back(global ? t.all : cluster.name + ' · ' + t[page])}
  </a>
  <div class="dash-line machine-title">
    <div>
      <div class="machine-name">
        <h1>
          <Picker id="machine-picker" kind="scope" label={t.switchMachine} value={machine.id}
            items={hosts.map(h => [h.id,h.id])} onselect={id => location.hash = source + '/' + id}/>
        </h1>
        <Chip class={'badge ' + (machine.disconnected ? 'warning' : 'success')}>
          {machine.disconnected ? t.lost : t.connected}
        </Chip>
      </div>
      <small>{machine.ip} · {t.countClusters(machine.clusters.length)} ·
        {machine.disconnected ? t.lastSample : t.cores + ' · ' + t.uptimeDays(machine.days)}
      </small>
    </div>
    {#if !machine.disconnected && tab === 'instances'}<Period {t} bind:period/>{/if}
  </div>
  {#if tab === 'instances'}
    {#if machine.disconnected}
      <p class="dash-note">{t.noSample}</p>
    {:else}
      {#if machine.clusters.length > 1}<small>{t.shared(machine.clusters.join(' · '))}</small>{/if}
      <div class="kpi-grid">
        <Metric label={t.hostCpu} value={machine.cpu} unit="%" hint={t.logicalCores}
          data={series(machine.cpu,+period,2)}/>
        <Metric label={t.hostMemory} value={machine.memory} unit="GiB" hint={t.totalMemory}
          data={series(machine.memory,+period,3,true)}/>
        <Metric label={t.io} value={machine.io} unit="MiB/s" hint={t.readWrite(machine.read,machine.io-machine.read)}
          data={series(machine.io,+period,4)} onclick={() => tab = 'disks'}/>
        <Metric label={t.network} value={machine.network} unit="MiB/s" hint={t.rxTx(machine.rx,machine.network-machine.rx)}
          data={series(machine.network,+period,5)}/>
      </div>
    {/if}
    {#if allocation}
      <div class="dash-note">
        <b>{cluster.name}</b>
        {#if allocation.throughput != null}
          <span>{allocation.throughput} MiB/s · {allocation.iops.toLocaleString('en-US')} IOPS</span>
        {/if}
        <span>Oni {t.sample.used} {allocation.used} / {allocation.total} TiB · {allocation.percent.toFixed(1)}%</span>
        <a href={base + '/capacity'}>{t.allocation} {@html icon('right',12)}</a>
      </div>
    {/if}
  {/if}
  <Tab variant="underline" size="md" aria-label={machine.id} itemRole="tab" selectionFollowsFocus bind:value={tab}
    items={['instances','disks','events'].map(value => ({value,label:t[value]}))}/>
  <Resources {t} {cluster} {source} {machine} {tab}/>
{:else}
  <a class="dash-back" href={base}>{@html icon('back')} {t.back(cluster.name + ' · ' + t.overview)}</a>
  <div class="dash-line"><h1>{t[page]}</h1>{#if !global}<small>{cluster.endpoint}</small>{/if}</div>
  <small>{global ? t.allHint : t.machinesHint}</small>
  <table class="host-table" aria-label={t[page]}>
    <thead><tr>
      <th>{t.machine}</th><th>{t.managementLink}</th><th>CPU</th><th>{t.memory}</th>
      <th>{global ? t.cluster : t.clusterRoles}</th><th>{global ? t.instance : t.io}</th><th></th>
    </tr></thead>
    <tbody>
      {#each hosts as host}
        {@const node = cluster.nodes.find(node => node.id === host.id)}
        <tr class="linked-row">
          <td><a href={source + '/' + host.id}>{host.id}</a><small>{host.ip}</small></td>
          <td><Chip class={'badge ' + (host.disconnected ? 'warning' : 'success')}>{host.disconnected ? t.lostShort : t.normal}</Chip></td>
          {#each [host.cpu,Math.round(host.memory/128*100)] as percent}
            <td>{#if host.disconnected}—{:else}<Meter {percent}/>{percent}%{/if}</td>
          {/each}
          <td>{global ? host.clusters.join(' · ') || t.unassigned : node.roles}</td>
          <td>{global ? host.instances.length : host.disconnected ? '—' : host.io + ' MiB/s'}</td>
          <td>{@html icon('right',12)}</td>
        </tr>
      {/each}
    </tbody>
  </table>
{/if}
