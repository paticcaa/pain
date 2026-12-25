<script>
  import { Button, Popover, hidePopover, isPopoverOpen } from '@snowui-design-system/components';
  import { icon } from './icons.js';

  let { host, label, target, reason, error, original, copy, close } = $props();
  const id = $props.id();
  const open = $derived(isPopoverOpen(id));
  let panel;

  $effect(() => {
    if (!open) return;
    const trigger = host.querySelector('button');
    const observer = new IntersectionObserver(([entry]) => {
      if (!entry.isIntersecting) hidePopover(id);
    });
    observer.observe(trigger);
    const frame = requestAnimationFrame(() => panel?.focus({preventScroll:true}));
    return () => {
      cancelAnimationFrame(frame);
      observer.disconnect();
      if (panel?.contains(document.activeElement)) trigger.focus({preventScroll:true});
    };
  });

  // The panel is portaled outside the form. Return to the row at either tab boundary.
  function navigate(event) {
    if (event.key !== 'Tab') return;
    const buttons = panel.querySelectorAll('button');
    const boundary = event.shiftKey ? buttons[0] : buttons[buttons.length-1];
    if (event.target === boundary || (event.shiftKey && event.target === panel)) {
      event.preventDefault();
      hidePopover(id);
    }
  }

  function copyError(event) {
    host.dispatchEvent(new CustomEvent('copy-error', {detail:error, bubbles:true}));
    event.currentTarget.focus({preventScroll:true});
  }
</script>

<Button type="button" class="machine-result" variant="borderless" size="sm"
  data-popover-target={id} aria-haspopup="dialog" aria-expanded={open} aria-controls={open ? id : undefined}>
  {@html icon('alert')}{label}{@html icon('right',12)}
</Button>
<Popover template {id} class="machine-popover" placement="top" size="md">
  <div bind:this={panel} {id} role="dialog" aria-label={label + ' · ' + target} tabindex="-1" onkeydown={navigate}>
    <div class="line">
      <strong>{label}</strong>
      <Button type="button" variant="borderless" size="sm" iconOnly aria-label={close}
        onclick={() => hidePopover(id)}>{@html icon('close')}</Button>
    </div>
    <code>{target}</code>
    {#if reason}<p>{reason}</p>{/if}
    {#if error}
      <div class="line">
        <span>{original}</span>
        <Button type="button" variant="borderless" size="sm" onclick={copyError}>
          {@html icon('copy',12)}{copy}
        </Button>
      </div>
      <pre>{error}</pre>
    {/if}
  </div>
</Popover>
