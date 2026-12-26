<script>
  import { onMount } from 'svelte';
  import { Select, Listbox, MenuItem } from '@snowui-design-system/components';
  import { icon } from './icons.js';
  import { narrow } from './layout.js';

  let { host, id, label, items, value, kind, onselect } = $props();
  const filter = $derived(kind === 'filter');
  const language = $derived(kind === 'language');
  const plain = $derived(language || kind === 'scope');
  const empty = $derived(items.find(([key]) => key === '')?.[1]);
  let trigger;

  onMount(() => {
    trigger = host ? host.querySelector('button[aria-haspopup="listbox"]') : document.getElementById(id);
    trigger.classList.add('select');
    if (kind) trigger.classList.add(kind);
    if (filter) trigger.setAttribute('role','combobox');
    setSelection(value);
  });

  export function setSelection(next, options) {
    if (options) items = [...options];
    value = trigger.value = next;
    trigger.title = items.find(([key]) => key === value)?.[1] || value;
  }

  function change() {
    setSelection(value);
    trigger.dispatchEvent(new Event('input', {bubbles:true}));
    trigger.dispatchEvent(new Event('change', {bubbles:true}));
    onselect?.(value);
  }

  function navigate(event) {
    if (!['Home','End'].includes(event.key) || trigger.getAttribute('aria-expanded') !== 'true') return;
    event.preventDefault();
    const enabled = item => !item[2];
    const target = event.key === 'End' ? items.findLastIndex(enabled) : items.findIndex(enabled);
    const option = document.getElementById(trigger.getAttribute('aria-activedescendant'));
    const key = option?.querySelector('[data-value]')?.dataset.value ?? value;
    const position = items.findIndex(item => item[0] === key);
    if (position < 0 || target < 0) return;
    for (let i = 0; i < Math.abs(target - position); i++) {
      trigger.dispatchEvent(new KeyboardEvent('keydown', {key:target > position ? 'ArrowDown' : 'ArrowUp', bubbles:true}));
    }
  }
</script>

<Select id={id || undefined} ariaLabel={label} bind:value class="picker"
  buttonTrigger={plain || filter} buttonBare={false} placeholder={empty}
  parts={{Button:{variant:plain ? 'borderless' : 'outline',size:plain || (filter && narrow.current) ? 'md' : 'sm'}}}
  onchange={change} onkeydown={navigate}>
  {#snippet triggerContent({label})}
    {#if language}{@html icon('globe')}{/if}
    <span>{label ?? empty}</span>
    {@html icon('down', filter && !narrow.current ? 12 : 16)}
  {/snippet}
  <Listbox as="listbox" placementMode="bottom" align={kind === 'language' ? 'end' : 'start'}>
    {#each items as [key, name, disabled] (key)}
      <MenuItem as="item" value={key} {disabled}><span data-value={key}>{name}</span></MenuItem>
    {/each}
  </Listbox>
</Select>
