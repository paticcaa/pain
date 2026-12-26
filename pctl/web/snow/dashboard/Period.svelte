<script>
  import { Segmented } from '@snowui-design-system/components';

  let { t, period = $bindable() } = $props();
</script>

<Segmented size="sm" aria-label={t.interval} bind:value={period}
  items={Object.entries(t.periods).map(([value,label]) => ({value,label}))}/>
