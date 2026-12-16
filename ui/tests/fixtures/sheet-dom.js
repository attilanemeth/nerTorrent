import { createHttpTransport } from '../../transport-http.js';

// Minimal DOM for UI tests that mount elements or dispatch events.
class Element extends EventTarget {
  children = [];
  dataset = {};
  style = { setProperty(name, value) { this[name] = String(value); } };
  checked = false;
  #value = '';
  classList = {
    add: (name) => this.classList.toggle(name, true),
    replace: (before, after) => { this.className = this.className.replace(before, after); },
    toggle: (name, enabled) => {
      const classes = new Set((this.className ?? '').split(' ').filter(Boolean));
      if (enabled) classes.add(name); else classes.delete(name);
      this.className = Array.from(classes).join(' ');
    },
  };

  getBoundingClientRect() { return { left: 0, top: 0, right: 0, bottom: 0, width: 0, height: 0 }; }
  get firstChild() { return this.children[0] ?? null; }
  get nextSibling() { return this.parent?.children[this.parent.children.indexOf(this) + 1] ?? null; }
  insertBefore(child, reference) {
    if (child === reference) return;
    if (child.parent) child.remove();
    const index = reference == null ? this.children.length : this.children.indexOf(reference);
    this.children.splice(index, 0, child);
    child.parent = this;
  }
  get firstElementChild() { return this.children.find((child) => child.tag); }
  get value() { return this.#value; }
  set value(value) { this.#value = String(value); }

  constructor(tag, text = '') { super(); this.tag = tag; this.text = text; }
  get textContent() { return this.text + this.children.map((child) => child.textContent).join(''); }
  set textContent(text) { this.text = text; this.children = []; }
  setAttribute(name, value) {
    this[name] = value;
    if (name.startsWith('data-')) this.dataset[name.slice(5)] = value;
  }
  removeAttribute(name) { delete this[name]; }
  append(...children) {
    for (const child of children) {
      const node = child instanceof Element ? child : new Element(null, String(child));
      this.children.push(node);
      node.parent = this;
    }
  }
  replaceChildren(...children) { this.children = []; this.append(...children); }
  before(node) {
    const siblings = this.parent.children;
    siblings.splice(siblings.indexOf(this), 0, node);
    node.parent = this.parent;
  }
  remove() { this.parent.children = this.parent.children.filter((child) => child !== this); }
  find(matches) {
    if (matches(this)) return this;
    for (const child of this.children) {
      const match = child.find(matches);
      if (match) return match;
    }
    return null;
  }
  querySelector(selector) {
    if (selector.startsWith('.')) {
      const classes = selector.slice(1).split('.');
      return this.find((el) => classes.every((name) => el.className?.split(' ').includes(name)));
    }
    const tag = selector.split(':')[0];
    return this.find((el) => el.tag === tag);
  }
  focus() { document.activeElement = this; }
  scrollIntoView() {}
  select() {}
  click() { if (!this.disabled) this.dispatchEvent(new Event('click')); }
}

export function installSheetDom(extraIds = []) {
  const root = new Element('div');
  const viewport = new Element('div');
  const elements = { 'sheet-root': root, app: new Element('div'), toasts: new Element('div'), viewport };
  for (const id of extraIds) elements[id] = new Element('div');
  globalThis.Node = Element;
  globalThis.document = Object.assign(new EventTarget(), {
    activeElement: viewport,
    body: new Element('body'),
    documentElement: { dataset: {} },
    getElementById: (id) => elements[id],
    createElement: (tag) => new Element(tag),
    createTextNode: (text) => new Element(null, text),
    contains: (node) => Object.values(elements).some((el) => el.find((child) => child === node)),
  });
  return root;
}

// Each test file shares api.js with its native sheet tests. Swap the adapter for this test.
export async function useHttpSheetTransport(t, fetch) {
  const { ctx, transport } = await import('../../api.js');
  const http = await createHttpTransport({
    fetch: (url, init) => url === '/api/v1/info' ? Response.json({}) : fetch(url, init),
  });
  const previous = { ...transport };
  const caps = ctx.caps;
  Object.assign(transport, http);
  ctx.caps = http.caps;
  t.after(() => {
    for (const key of Object.keys(http)) {
      if (!Object.hasOwn(previous, key)) delete transport[key];
    }
    Object.assign(transport, previous);
    ctx.caps = caps;
  });
}
