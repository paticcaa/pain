<script>
  let {
    data, second = [], min = 0, max, spark = false,
    index = $bindable(), label, description
  } = $props();

  const end = $derived(data.length-1);
  const top = $derived(max ?? Math.max(...data,...second)*1.1);
  const x = i => 100*i/end;
  const points = values => values.map((value,i) =>
    x(i).toFixed(2) + ',' + (100*(top-value)/(top-min)).toFixed(2)).join(' ');
  const line = $derived(points(data));
  const other = $derived(points(second));

  function inspect(event) {
    const {left,width} = event.currentTarget.getBoundingClientRect();
    index = Math.round(Math.min(1,Math.max(0,(event.clientX-left)/width))*end);
  }
</script>

<div class="trend" class:spark>
  <svg viewBox="0 0 100 100" preserveAspectRatio="none" aria-hidden="true">
    {#if !spark}
      {#each [1,50,99] as y}
        <line x1="0" y1={y} x2="100" y2={y} stroke="var(--line)" vector-effect="non-scaling-stroke"/>
      {/each}
    {/if}
    {#if !second.length}
      <polygon points={'0,100 ' + line + ' 100,100'} fill="currentColor" opacity=".07"/>
    {:else}
      <polyline points={other} stroke="var(--chart-blue)" stroke-dasharray="4 4" vector-effect="non-scaling-stroke"/>
    {/if}
    <polyline points={line} stroke="currentColor" vector-effect="non-scaling-stroke"/>
    {#if !spark && index !== end}
      <line x1={x(index)} y1="0" x2={x(index)} y2="100" stroke="var(--ink-80)" vector-effect="non-scaling-stroke"/>
    {/if}
  </svg>
  {#if !spark}
    <input type="range" min="0" max={end} bind:value={index} aria-label={label} aria-valuetext={description}
      onpointermove={inspect} onpointerleave={e => { if (e.pointerType === 'mouse') index = end; }}
      onblur={() => index = end}/>
  {/if}
</div>
