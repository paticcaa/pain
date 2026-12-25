<script>
  import {
    Accordion, AccordionItem, Badge, Breadcrumb, Button, Card, Checkbox, Chip, Frame, Input,
    Link, Radio, Tab, Tag, Text, Textarea, Toast
  } from '@snowui-design-system/components';
  import { icon } from './icons.js';
  import { narrow } from './layout.js';
  import Charts from './Charts.svelte';
  import MachineIssue from './MachineIssue.svelte';
  import Menu from './Menu.svelte';
  import Picker from './Picker.svelte';

  let { component, host, active, checked, text, glyph, hint, compact, ...props } = $props();
  let picker;

  export function setSelection(value, items) {
    picker.setSelection(value, items);
  }

  export function setActive(value) {
    active = value;
  }

  export function setChecked(value) {
    checked = value;
  }

  export function setText(value) {
    text = value;
  }

  // SnowUI's number buttons emit only a synthetic change. Forward the same
  // input event as typing, without replaying native changes on blur.
  function numberChange(event) {
    if (!event.isTrusted && event.currentTarget.type === 'number') {
      event.currentTarget.dispatchEvent(new Event('input', {bubbles:true}));
    }
  }
</script>

{#if component === 'button'}
  {@const size = props.iconOnly && !compact && narrow.current ? 'md' : props.size}
  <Button {...props} {size}>
    {#if glyph}{@html icon(glyph, (size === 'md' ? 16 : 12) + (props.iconOnly ? 4 : 0))}{/if}
    {#if !props.iconOnly}{text}{/if}
  </Button>
{:else if component === 'breadcrumb'}
  <Breadcrumb {...props}/>
{:else if component === 'link'}
  <Link {...props} underline="hover">{text}</Link>
{:else if component === 'chip'}
  <Chip {...props}>{text}</Chip>
{:else if component === 'tag'}
  <Tag {...props}>{text}</Tag>
{:else if component === 'number'}
  <Badge size={20} count={text} color="var(--number-color, var(--black-40))"/>
{:else if component === 'machineIssue'}
  <MachineIssue {host} {...props}/>
{:else if component === 'disclosure'}
  <Accordion variant="divided" size="sm" bind:value={active}>
    <AccordionItem value="details">
      <Frame as="title" row><Text>{props.label}</Text></Frame>
      <Frame as="content" column inert={active !== 'details'}>
        {#if props.field}
          <label>{props.field.label}<Textarea name={props.field.name} rows={4} placeholder={props.field.placeholder}/></label>
          <small>{hint}</small>
        {:else}
          <code>{text}</code>
        {/if}
      </Frame>
    </AccordionItem>
  </Accordion>
{:else if component === 'toast'}
  <Toast size="md" firstLine={false} {...props}><span>{text}</span></Toast>
{:else if component === 'charts'}
  <Charts labels={props.labels}/>
{:else if component === 'metrics'}
  <dl class="metrics">
    {#each props.items as [label, value]}
      <Card column gap={8} contentFill scrollable={false} interactive={false}>
        <dt>{label}</dt><dd>{value}</dd>
      </Card>
    {/each}
  </dl>
{:else if component === 'menu'}
  <Menu {host} {...props}/>
{:else if component === 'select'}
  <Picker bind:this={picker} {host} {...props}/>
{:else if component === 'tabs'}
  <Tab size="md" class={props.roles ? 'tabs role-tabs' : 'tabs'} variant="underline"
    bind:value={active} itemRole="tab" selectionFollowsFocus aria-label={props.label}
    onChange={detail => host.dispatchEvent(new CustomEvent('tabchange', {detail, bubbles:true}))}>
    {#each props.items as item}
      <Button as="item" size="md" role="tab" type="button" class="tab" value={item.value} id={item.id}
        aria-label={item.label} aria-controls={item.controls}
        data-role={item.role}>
        {item.label}
        {#if props.roles}<Tag class="count"><span></span></Tag>{/if}
      </Button>
    {/each}
  </Tab>
{:else if component === 'input'}
  <Input {...props} clearable={false} onchange={numberChange}/>
{:else if component === 'textarea'}
  <Textarea {...props}/>
{:else if component === 'checkbox'}
  <Checkbox {...props} {checked}>{text}{#if hint}<small>{hint}</small>{/if}</Checkbox>
{:else if component === 'radio'}
  <Radio {...props} bind:checked>{text}{#if hint}<small>{hint}</small>{/if}</Radio>
{/if}
