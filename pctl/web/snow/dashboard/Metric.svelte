<script>
  import { Card } from '@snowui-design-system/components';
  import { icon } from '../icons.js';
  import Trend from './Trend.svelte';

  let { label, value, unit, hint, href, onclick, data } = $props();
</script>

<Card tag={href ? 'a' : onclick ? 'button' : 'div'} {href} {onclick}
  column contentFill scrollable={false} interactive={false} class="kpi">
  <span class="dash-line">{label}{#if href || onclick}{@html icon('right',12)}{/if}</span>
  <strong>{value} <span>{unit}</span></strong>
  {#if data}<Trend {data} spark/>{/if}
  <small>{hint}</small>
</Card>
