<script>
  import { Card, Tag } from '@snowui-design-system/components';
  import dot from '@snowui-design-system/resources/assets/icons/snowui/fill/dot-circle.svg';
  import CapacityDonut from './CapacityDonut.svelte';

  let { labels } = $props();
</script>

{#snippet title(label)}
  <figcaption>{label}<small><Tag>{labels.label}</Tag></small></figcaption>
{/snippet}

<div class="charts">
  <Card tag="figure" column contentFill scrollable={false} class="throughput" interactive={false}>
    {@render title(labels.throughput)}
    <div class="legend">
      <Tag class="read"><span class="glyph glyph-12" aria-hidden="true">{@html dot}</span>{labels.read}</Tag>
      <Tag class="write"><span class="glyph glyph-12" aria-hidden="true">{@html dot}</span>{labels.write}</Tag>
      <small>MiB/s</small>
    </div>
    <div class="plot" role="img" aria-label={labels.trend}>
      <div class="scale"><span>300</span><span>200</span><span>100</span><span>0</span></div>
      <div class="lines">
        <img src="/line-01.svg" alt="">
        <img src="/line-02.svg" alt="">
      </div>
      <div class="hours"><span>00:00</span><span>06:00</span><span>12:00</span><span>18:00</span><span>24:00</span></div>
    </div>
  </Card>
  <Card tag="figure" column contentFill scrollable={false} class="storage" interactive={false}>
    {@render title(labels.capacity)}
    <CapacityDonut {labels}/>
  </Card>
</div>
