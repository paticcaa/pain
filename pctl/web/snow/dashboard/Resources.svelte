<script>
  import { Chip } from '@snowui-design-system/components';
  import { icon } from '../icons.js';
  import { machines } from './sample.js';

  let { t, cluster, machine, source, tab } = $props();
  const rows = $derived(machine
    ? [...machine.instances].sort((a,b) => Number(b.cluster === cluster.name) - Number(a.cluster === cluster.name))
    : cluster.instances.filter(row => tab !== 'pools' || row.role === 'asura'));
  let open = $state.raw(null);

  function target(row) {
    return machine ? '#/demo/' + row.cluster : source + '/' + row.host;
  }

  function status(row) {
    if (row.role === 'yama') return t.members(row.count);
    if (row.role === 'asura') return t.memberCounts(12,row.count);
    return t.slots(row.count);
  }
</script>

{#if tab === 'events'}
  {#if !machine}<small>{t.eventsHint}</small>{/if}
  <div>
    {#each (machine ?? cluster).events as event}
      <div class="dash-event">
        <small>{event.time}</small><span>{t[event.message]}</span>
        <a href={target(event)}>{machine ? event.cluster : event.host} {@html icon('right',12)}</a>
      </div>
    {:else}
      <p class="dash-note">{t.noEvents}</p>
    {/each}
  </div>
{:else if tab === 'disks'}
  {#if machine.disconnected}
    <p class="dash-note">{t.noDisks}</p>
  {:else}
    <table class="device-table" aria-label={t.disks}>
      <thead><tr><th>{t.device}</th><th>{t.sample.read}</th><th>{t.sample.write}</th><th>IOPS</th><th>{t.wait}</th></tr></thead>
      <tbody>
        {#each machine.disks as disk,i}
          <tr><td>nvme{i}n1</td><td>{disk.read} MiB/s</td><td>{disk.write} MiB/s</td><td>{disk.iops}</td><td>{disk.wait} ms</td></tr>
        {/each}
      </tbody>
    </table>
  {/if}
{:else}
  {#if tab === 'pools'}
    <small>{t.poolHint}</small>
    <section class="dash-panel">
      <div class="dash-line">
        <h2>{cluster.pool} <Chip class="badge success">{t.ready}</Chip></h2>
        <small>{t.placement(12,cluster.replicas)}</small>
      </div>
      <div class="pool-health">
        <span>{t.partitions}<strong>12 / 12</strong></span>
        <span>{t.activeReplicas}<strong>{12*cluster.replicas} / {12*cluster.replicas}</strong></span>
        <span>{t.machines}<strong>{cluster.machines.length}</strong></span>
      </div>
    </section>
  {:else if !machine}
    <small>{t.running} {cluster.running} / {rows.length} · {t.heartbeats} {cluster.members} / {cluster.members}</small>
  {/if}
  {#if rows.length}
    <table class="role-table" aria-label={t.instances}>
      <thead><tr>
        <th>{t.instanceName}</th><th>{machine ? t.cluster : t.machine}</th><th>{t.process}</th>
        <th>CPU</th><th>{t.memory}</th><th>{t.roleStatus}</th><th></th>
      </tr></thead>
      <tbody>
        {#each rows as row}
          {@const expanded = open === row}
          {@const owner = machine ? row.cluster : row.host}
          <tr class="linked-row">
            <td><button type="button" aria-expanded={expanded} onclick={() => open = expanded ? null : row}>{row.id}</button></td>
            <td>{owner}</td>
            <td><Chip class={'badge ' + (row.pid ? 'success' : 'warning')}>{row.pid ? t.states.running : t.states.unknown}</Chip></td>
            <td>{row.cpu == null ? '—' : row.cpu + '%'}</td>
            <td>{row.rss == null ? '—' : row.rss + ' GiB'}</td>
            <td>{status(row)}</td>
            <td>{@html icon('down',12)}</td>
          </tr>
          {#if expanded}
            <tr><td colspan="7">
              <div class="dash-note">
                <span>{machines.find(h => h.id === row.host).ip}:{row.port}</span>
                <span>PID {row.pid ?? t.states.unknown}</span>
                <Chip class="badge success">{row.role === 'yama' ? t.routing : t.online + ' · 10:29:59'}</Chip>
                <small>{status(row)} · {row.rss == null ? '—' : row.rss + ' GiB'}</small>
                <a href={target(row)}>{machine ? t.viewCluster : t.viewMachine} {owner} {@html icon('right',12)}</a>
              </div>
            </td></tr>
          {/if}
        {/each}
      </tbody>
    </table>
    {#if machine}<small>{t.processHint}</small>{/if}
  {:else}
    <p class="dash-note">{t.noRoles}</p>
  {/if}
{/if}
