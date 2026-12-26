<script>
  import { Button, Tag, Text, Tooltip } from '@snowui-design-system/components';
  import dot from '@snowui-design-system/resources/assets/icons/snowui/fill/dot-circle.svg';

  let { labels, storage } = $props();
  const half = $props.id();
  const used = $derived(storage?.percent ?? 59.8);
  const degrees = $derived(360 * used / 100);
  const slices = $derived([
    {key:'used', asset:'/donut-2b.svg#Frame', x:9, percent:used},
    {key:'free', asset:'/donut-2a.svg#Frame', x:0, percent:100-used}
  ]);
  let hover = $state('');
  let focused = $state('');
</script>

<div class="capacity">
  <div class="donut">
    <svg width="120" height="120" viewBox="0 0 120 120" aria-hidden="true">
      {#if storage}
        <!-- Keep SnowUI's rounded ends at both dividers. Mirror the top seam
             at the usage angle, joining the two halves midway along each arc. -->
        <clipPath id={half}>
          <rect x="-1" y="-1" width="62" height="122" transform={`rotate(${degrees/2} 60 60)`}/>
        </clipPath>
        {#each [undefined, `rotate(${degrees} 60 60) translate(120 0) scale(-1 1)`] as transform}
          <g {transform} clip-path={`url(#${half})`}>
            <svg x="60" width="60" height="120" viewBox="60 0 60 120"
              onpointerenter={() => hover = 'used'} onpointerleave={() => hover = ''}>
              <use href={slices[0].asset} x={slices[0].x}/>
            </svg>
            <!-- Tile the shorter cyan slice to cover a full semicircle. -->
            <svg width="60" height="120" viewBox="0 0 60 120"
              onpointerenter={() => hover = 'free'} onpointerleave={() => hover = ''}>
              <use href={slices[1].asset}/>
              <use href={slices[1].asset} transform="rotate(-90 60 60)"/>
            </svg>
          </g>
        {/each}
      {:else}
        {#each slices as slice}
          <use href={slice.asset} x={slice.x} onpointerenter={() => hover = slice.key} onpointerleave={() => hover = ''}/>
        {/each}
      {/if}
    </svg>
    {#each slices as slice}
      {@const angle = Math.PI * slice.percent / 100}
      <span class={'anchor ' + slice.key}
        style:left={storage ? 60 + (slice.key === 'used' ? 45 : -45) * Math.sin(angle) + 'px' : undefined}
        style:top={storage ? 60 - 45 * Math.cos(angle) + 'px' : undefined}>
        <Tooltip variant="dark" open={(hover || focused) === slice.key} offset={-12}>{slice.percent.toFixed(1)}%</Tooltip>
      </span>
    {/each}
  </div>
  <div class="legend">
    {#each slices as slice}
      {@const amount = (storage?.[slice.key] ?? slice.percent).toFixed(1) + ' TiB'}
      <Button type="button" variant="borderless" bare size="sm" class={'slice ' + slice.key}
        aria-label={labels[slice.key] + ' ' + amount + ' · ' + slice.percent.toFixed(1) + '%'}
        onpointerenter={() => hover = slice.key} onpointerleave={() => hover = ''}
        onfocus={() => focused = slice.key} onblur={() => focused = ''}
        onkeydown={event => { if (event.key === 'Escape') hover = focused = ''; }}
        onclick={() => focused = slice.key}>
        <Tag><span class="glyph glyph-12" aria-hidden="true">{@html dot}</span>{labels[slice.key]}</Tag>
        <Text>{amount}</Text>
      </Button>
    {/each}
  </div>
</div>
