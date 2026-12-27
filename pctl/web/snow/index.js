import '@snowui-design-system/components/styles';
import { flushSync, mount, unmount } from 'svelte';
import Control from './Control.svelte';
import Dialogs from './Dialogs.svelte';
import Dashboard from './dashboard/Dashboard.svelte';

export const dialogs = mount(Dialogs, {target:document.body});

export { icon } from './icons.js';

export function mountDashboard(target, props) {
  const dashboard = flushSync(() => mount(Dashboard, {target, props}));
  return {show:view => flushSync(() => dashboard.show(view)), close:() => unmount(dashboard)};
}

// Keep the console's delegated events and form controls in the light DOM.
// Removing a view also disposes the SnowUI effects and window listeners.
customElements.define('rinne-ui', class extends HTMLElement {
  connectedCallback() {
    if (this.control) return;
    this.control = mount(Control, {target:this, props:{host:this, ...JSON.parse(this.dataset.props)}});
    flushSync();
  }

  disconnectedCallback() {
    if (this.control) unmount(this.control);
    this.control = null;
  }
});
