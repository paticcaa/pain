<script>
  import { Select, Listbox, MenuItem } from '@snowui-design-system/components';
  import { icon } from './icons.js';
  import { narrow } from './layout.js';

  let { host, label, items, name, id, header } = $props();
  const medium = $derived(header || narrow.current);
  const choices = $derived(items.filter(item => !item.compact || narrow.current));

  function choose(action) {
    host.dispatchEvent(new CustomEvent('command', {bubbles:true, detail:{action, name, id}}));
  }
</script>

{#if choices.length}
  <Select id={id ? 'menu-' + id : undefined} class="menu" buttonTrigger buttonBare={false}
    ariaLabel={id ? label + ' · ' + id : label}
    selectionMode="action" onAction={choose}
    parts={{Button:{iconOnly:true, variant:header ? 'outline' : 'borderless', size:medium ? 'md' : 'sm'}}}>
    {#snippet triggerContent()}{@html icon('more',medium ? 20 : 16)}{/snippet}
    <Listbox as="listbox" placementMode="bottom" align="end" showCheck={false}>
      {#each choices as item (item.action)}
        <MenuItem as="item" value={item.action} class={item.warn ? 'warn' : ''}>
          {#if item.glyph}{@html icon(item.glyph)}{/if}
          {item.text}
        </MenuItem>
      {/each}
    </Listbox>
  </Select>
{/if}
