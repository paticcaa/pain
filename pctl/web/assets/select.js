import { esc, icon } from './ui.js';

// One pop-up for all single-choice fields, including dynamically edited forms.
// Each item is [value, label, disabled]. Browsing never changes the form value.
export function select(id, label, items = [], value = '', kind = '') {
  const title = items.find(([key]) => key === value)?.[1] || '';
  return `<button type="button" ${id ? `id="${id}"` : ''} class="select ${kind}" role="combobox"
    aria-label="${esc(label)}" aria-haspopup="listbox" aria-expanded="false"
    data-options="${esc(JSON.stringify(items))}" value="${esc(value)}" title="${esc(title)}">
    ${kind === 'language' ? icon('globe',16) : ''}<span>${esc(title)}</span>${icon('down',16)}</button>`;
}

export function setValue(field, value, items) {
  if (items) field.dataset.options = JSON.stringify(items);
  const options = items || JSON.parse(field.dataset.options);
  const item = options.find(([key]) => key === value);
  field.value = value;
  field.querySelector('span').textContent = field.title = item?.[1] || value;
}

let current;

export function closeSelect() {
  if (!current) return;
  const {field, list} = current;
  field.setAttribute('aria-expanded','false');
  field.removeAttribute('aria-controls');
  field.removeAttribute('aria-activedescendant');
  list.remove();
  current = null;
}

function place(field, list, alignRight = false) {
  const box = field.getBoundingClientRect();
  const style = list.style;
  const width = document.documentElement.clientWidth;
  style.minWidth = Math.min(box.width,width - 16) + 'px';
  style.left = '0px';
  const left = alignRight ? box.right - list.offsetWidth : box.left;
  style.left = Math.max(8,Math.min(left,width - list.offsetWidth - 8)) + 'px';
  const below = window.innerHeight - box.bottom - 12;
  const above = box.top - 12;
  const up = below < Math.min(288,list.scrollHeight + 2) && above > below;
  style.maxHeight = Math.min(288,Math.max(0,up ? above : below)) + 'px';
  style.top = (up ? box.top - 4 - list.offsetHeight : box.bottom + 4) + 'px';
}

function position() {
  if (current) {
    const {field,list} = current;
    if (!field.isConnected || !field.getClientRects().length) closeSelect();
    else place(field,list);
  }
  const menu = document.querySelector('.menu[open]');
  if (menu) place(menu.firstElementChild,menu.lastElementChild,true);
}

function highlight(index, keyboard) {
  const {list,field} = current;
  if (index < 0) return;
  current.index = index;
  const option = list.children[index];
  list.querySelector('.focused')?.classList.remove('focused');
  option.classList.toggle('focused',keyboard);
  field.setAttribute('aria-activedescendant',option.id);
  const top = option.offsetTop, bottom = top + option.offsetHeight;
  if (top < list.scrollTop) list.scrollTop = top;
  if (bottom > list.scrollTop + list.clientHeight) list.scrollTop = bottom - list.clientHeight;
}

function choose(index) {
  const {field,items} = current;
  if (!items[index] || items[index][2]) return;
  const value = items[index][0];
  closeSelect();
  field.focus({preventScroll:true});
  if (field.value === value) return;
  setValue(field,value,items);
  field.dispatchEvent(new Event('input',{bubbles:true}));
  field.dispatchEvent(new Event('change',{bubbles:true}));
}

function expand(field, keyboard) {
  closeSelect();
  const items = JSON.parse(field.dataset.options);
  const list = document.createElement('div');
  list.id = 'options';
  list.setAttribute('role','listbox');
  list.setAttribute('aria-label',field.getAttribute('aria-label'));
  list.innerHTML = items.map(([key,label,disabled],i) => `<div role="option" id="option-${i}"
    data-value="${esc(key)}" aria-selected="${key === field.value}" aria-disabled="${!!disabled}">
    <span>${esc(label)}</span>${key === field.value ? icon('check',16) : ''}</div>`).join('');
  (field.closest('dialog') || document.body).append(list);
  current = {field,list,items,index:-1};
  field.focus({preventScroll:true});
  field.setAttribute('aria-expanded','true');
  field.setAttribute('aria-controls',list.id);
  position();
  const selected = items.findIndex(([key,,disabled]) => key === field.value && !disabled);
  highlight(selected < 0 ? items.findIndex(item => !item[2]) : selected,keyboard);
  list.onmousedown = event => event.preventDefault();
  list.onclick = event => {
    const option = event.target.closest('[role=option]');
    if (option) choose([...list.children].indexOf(option));
  };
}

document.addEventListener('pointerdown',event => {
  if (current && !current.field.contains(event.target) && !current.list.contains(event.target)) closeSelect();
},true);
document.addEventListener('click',event => {
  const field = event.target.closest('button.select');
  if (field && !field.matches(':disabled')) {
    if (field === current?.field) closeSelect();
    else expand(field,event.detail === 0);
  }
});
document.addEventListener('keydown',event => {
  const field = event.target.closest('button.select');
  if (!field) return;
  const key = event.key;
  if (key === 'Tab') return closeSelect();
  if (key === 'Escape' && current) {
    event.preventDefault();
    closeSelect();
    return;
  }
  if (!['ArrowUp','ArrowDown','Home','End','Enter',' '].includes(key)) return;
  event.preventDefault();
  if (!current) return expand(field,true);
  if (key === 'Enter' || key === ' ') return choose(current.index);
  const delta = key === 'ArrowUp' || key === 'End' ? -1 : 1;
  const {items,index} = current;
  let i = key === 'Home' ? 0 : key === 'End' ? items.length - 1 : index + delta;
  while (items[i]?.[2]) i += delta;
  if (items[i]) highlight(i,true);
});
document.addEventListener('close', event => {
  if (current && event.target.contains(current.field)) closeSelect();
},true);
document.addEventListener('toggle',event => {
  if (event.target.matches('.menu[open]')) position();
},true);
document.addEventListener('scroll',event => {
  if (event.target !== current?.list) position();
},true);
window.addEventListener('resize',position);
