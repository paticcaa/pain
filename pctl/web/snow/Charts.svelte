<script>
  import { Button, Card, Tag, Text, Tooltip } from '@snowui-design-system/components';
  import dot from '@snowui-design-system/resources/assets/icons/snowui/fill/dot-circle.svg';

  let { labels } = $props();
  // The two-slice DonutChart variant includes these exact tooltip values.
  const capacity = [
    {key:'used', value:59.8, asset:'/donut-2b.svg#Frame', x:9},
    {key:'free', value:40.2, asset:'/donut-2a.svg#Frame', x:0}
  ];
  let hover = $state('');
  let focused = $state('');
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
    <div class="capacity">
      <div class="donut">
        <svg width="120" height="120" viewBox="0 0 120 120" aria-hidden="true">
          {#each capacity as slice}
            <use href={slice.asset} x={slice.x} onpointerenter={() => hover = slice.key}
              onpointerleave={() => hover = ''}/>
          {/each}
        </svg>
        {#each capacity as slice}
          <span class={'anchor ' + slice.key}>
            <Tooltip variant="dark" open={(hover || focused) === slice.key} offset={-12}>{slice.value}%</Tooltip>
          </span>
        {/each}
      </div>
      <div class="legend">
        {#each capacity as slice}
          <Button type="button" variant="borderless" bare size="sm" class={'slice ' + slice.key}
            aria-label={labels[slice.key] + ' ' + slice.value + ' TiB · ' + slice.value + '%'}
            onpointerenter={() => hover = slice.key} onpointerleave={() => hover = ''}
            onfocus={() => focused = slice.key} onblur={() => focused = ''}
            onkeydown={event => { if (event.key === 'Escape') hover = focused = ''; }}
            onclick={() => focused = slice.key}>
            <Tag><span class="glyph glyph-12" aria-hidden="true">{@html dot}</span>{labels[slice.key]}</Tag>
            <Text>{slice.value} TiB</Text>
          </Button>
        {/each}
      </div>
    </div>
  </Card>
</div>
