import { snow } from './ui.js';

export function select(id, label, items = [], value = '', kind = '') {
  return snow('select', {id,label,items,value,kind});
}

export function setValue(field, value, items) {
  field.closest('rinne-ui').control.setSelection(value,items);
}
