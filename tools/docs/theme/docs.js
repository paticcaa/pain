'use strict';

const english = document.documentElement.lang === 'en';
const tr = (cn, en) => english ? en : cn;
const root = new URL(document.body.dataset.root, location.href);
const menu = document.querySelector('.menu');
document.addEventListener('click', event => {
  if (!menu.contains(event.target)) menu.open = false;
});

const feedback = document.querySelector('#feedback');
let timer;
for (const block of document.querySelectorAll('.code-block')) {
  const copy = document.querySelector('#copy').content.firstElementChild.cloneNode(true);
  copy.addEventListener('click', async () => {
    try {
      await navigator.clipboard.writeText(block.querySelector('code').textContent.trimEnd());
      feedback.textContent = tr('已复制', 'Copied');
    } catch {
      feedback.textContent = tr('复制失败，请手动复制', 'Select and copy the code manually');
    }
    clearTimeout(timer);
    timer = setTimeout(() => { feedback.textContent = ''; }, 2000);
  });
  block.querySelector('.code-bar').append(copy);
}
for (const link of document.querySelectorAll('.source')) {
  link.append(document.querySelector('#external').content.cloneNode(true));
}

const outline = [...document.querySelectorAll('.toc a')];
const headings = [...document.querySelectorAll('article h2')];
function updateSection() {
  const index = headings.findLastIndex(heading => heading.getBoundingClientRect().top <= 108);
  const active = outline[Math.max(index, 0)];
  if (!active || active.hasAttribute('aria-current')) return;
  outline.forEach(link => link.removeAttribute('aria-current'));
  active.setAttribute('aria-current', 'location');
}
if (outline.length) {
  updateSection();
  document.addEventListener('scroll', updateSection, {passive: true});
}
document.querySelector('.local-toc')?.addEventListener('click', event => {
  if (event.target.closest('a')) event.currentTarget.open = false;
});
if (document.querySelector('.source')) {
  const language = document.querySelector('.language');
  const keepSymbol = () => {
    language.hash = document.querySelector('article h2:target, article h3:target') ? location.hash : '';
  };
  window.addEventListener('pageshow', keepSymbol);
  window.addEventListener('hashchange', keepSymbol);
}

// Use MkDocs' local section index. Substring matching also works for unsegmented Chinese.
const searchBox = document.querySelector('#search');
const dialog = document.querySelector('dialog#search');
const input = searchBox.querySelector('input');
const statusLine = searchBox.querySelector('[role=status]');
const results = searchBox.querySelector('.results');
let sections;

function search() {
  if (!sections) return;
  results.replaceChildren();
  const term = input.value.trim().toLowerCase();
  if (!term) {
    statusLine.textContent = tr('输入关键词，例如建池、open_pool 或 pctl。', 'Try a term like pool, open_pool or pctl.');
    return;
  }
  const matches = sections.filter(s => s.title.toLowerCase().includes(term) || s.text.toLowerCase().includes(term));
  matches.sort((a, b) => Number(b.title.toLowerCase().includes(term)) - Number(a.title.toLowerCase().includes(term)));
  statusLine.textContent = matches.length ? tr('匹配章节', 'Matching sections') : tr('没有匹配的章节', 'No matching sections');
  for (const match of matches) {
    const link = document.createElement('a');
    link.href = new URL(match.location, root);
    link.textContent = match.title;
    const snippet = document.createElement('span');
    const start = Math.max(0, match.text.toLowerCase().indexOf(term) - 30);
    snippet.textContent = (start ? '…' : '') + match.text.slice(start, start + 105);
    link.append(snippet);
    results.append(link);
  }
}

function openSearch() {
  menu.open = false;
  dialog?.showModal();
  input.focus();
  input.select();
}
input.addEventListener('focus', async () => {
  if (sections) return;
  statusLine.textContent = tr('正在加载索引…', 'Loading index…');
  try {
    const response = await fetch(new URL('search/search_index.json', root));
    if (!response.ok) throw new Error();
    const {docs} = await response.json();
    sections = docs.filter(s => s.location.includes('#') && s.location.startsWith('en/') === english);
    search();
  } catch {
    statusLine.textContent = tr('无法加载搜索索引，请重新打开搜索。', 'Could not load the index. Reopen search to try again.');
  }
});
input.addEventListener('input', search);
document.querySelector('#search-button')?.addEventListener('click', openSearch);
dialog?.addEventListener('click', event => {
  if (event.target === dialog || event.target.closest('a, button')) dialog.close();
});
searchBox.addEventListener('keydown', event => {
  if (event.isComposing) return;
  if (event.key === 'Escape') {
    event.preventDefault();
    if (dialog) dialog.close();
    else event.target.blur();
  }
  if (event.key === 'Enter' && event.target === input) results.firstElementChild?.click();
  if (event.key === 'ArrowDown' || event.key === 'ArrowUp') {
    event.preventDefault();
    const next = event.key === 'ArrowDown';
    const target = event.target.closest('a');
    if (target) ((next ? target.nextElementSibling : target.previousElementSibling) ?? input).focus();
    else (next ? results.firstElementChild : results.lastElementChild)?.focus();
  }
});
document.addEventListener('keydown', event => {
  if (searchBox.contains(event.target)) return;
  if (event.key === 'Escape' && menu.open) {
    menu.open = false;
    menu.querySelector('summary').focus();
  }
  if (event.key === '/' && !event.ctrlKey && !event.altKey && !event.metaKey) {
    event.preventDefault();
    openSearch();
  }
});
