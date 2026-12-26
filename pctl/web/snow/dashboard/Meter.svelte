<script>
  let { percent } = $props();
</script>

<svg class="meter" width="60" height="6" aria-hidden="true">
  <rect width="100%" height="6" rx="3" fill="var(--line)"/>
  <rect width={percent + '%'} height="6" rx="3" fill="currentColor"/>
</svg>
