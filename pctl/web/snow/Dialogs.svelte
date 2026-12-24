<script>
  import { flushSync } from 'svelte';
  import { Dialog } from '@snowui-design-system/components';

  // SnowUI supports a single dialog. Keep the underlying form connected when
  // a package import or a confirmation temporarily takes its place.
  let pages = $state.raw([]);
  let open = $state(false);
  let session = $state(0);
  let current = $derived(pages.at(-1));
  let body;

  export function show(id, title, closeLabel, html) {
    const form = document.createElement('form');
    form.id = id;
    form.innerHTML = html;
    if (current) current.form.hidden = true;
    else session++;
    pages = [...pages, {form, title, closeLabel, trigger:document.activeElement}];
    open = true;
    flushSync();
    body.append(form);
    const first = form.querySelector('input[autofocus], [data-action=close]');
    first?.setAttribute('data-dialog-initial-focus', '');
    if (pages.length > 1) first?.focus({preventScroll:true});
    form.querySelector('[data-action=close]')?.addEventListener('click', () => close(form));
    return form;
  }

  export function close(form = current?.form) {
    if (!form || current?.form !== form) return;
    const {trigger} = current;
    pages = pages.slice(0,-1);
    open = Boolean(current);
    form.remove();
    if (current) {
      current.form.hidden = false;
      trigger?.focus({preventScroll:true});
    }
    form.dispatchEvent(new Event('close'));
  }

  function escape(event) {
    if (!open || event.key !== 'Escape' || event.defaultPrevented) return;
    event.preventDefault();
    close();
  }
</script>

<svelte:document onkeydown={escape}/>
{#key session}
  <Dialog bind:open title={current?.title} closeLabel={current?.closeLabel}
    size="md" separator closeOnOutside={false} closeOnEscape={false}
    onOpenChange={value => { if (!value) close(); }}>
    <div class="forms" bind:this={body}></div>
  </Dialog>
{/key}
