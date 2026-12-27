<script>
  import { Card } from '@snowui-design-system/components';
  import { icon } from '../icons.js';
  import Trend from './Trend.svelte';

  let { label, value, unit, hint, href, data } = $props();
</script>

<Card tag={href ? 'a' : 'div'} {href}
  column contentFill scrollable={false} interactive={false} class="kpi">
  <span class="dash-line">{label}{#if href}{@html icon('right',12)}{/if}</span>
  <strong>{value} <span>{unit}</span></strong>
  {#if data?.filter(Number.isFinite).length > 1}<Trend {data} spark/>{/if}
  {#if hint}<small>{hint}</small>{/if}
</Card>
