// The sheet code builds its own DOM. Keep just the operations needed to show and close it.
class Element extends EventTarget {
  children = [];
  checked = false;
  value = '';
  classList = {
    replace: (before, after) => { this.className = this.className.replace(before, after); },
    toggle: (name, enabled) => {
      const classes = new Set((this.className ?? '').split(' ').filter(Boolean));
      if (enabled) classes.add(name); else classes.delete(name);
      this.className = Array.from(classes).join(' ');
    },
  };

  get firstElementChild() { return this.children.find((child) => child.tag); }

  constructor(tag, text = '') { super(); this.tag = tag; this.text = text; }
  get textContent() { return this.text + this.children.map((child) => child.textContent).join(''); }
  set textContent(text) { this.text = text; this.children = []; }
  setAttribute(name, value) { this[name] = value; }
  removeAttribute(name) { delete this[name]; }
  append(...children) {
    for (const child of children) {
      const node = child instanceof Element ? child : new Element(null, String(child));
      this.children.push(node);
      node.parent = this;
    }
  }
  replaceChildren(...children) { this.children = []; this.append(...children); }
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

export function installSheetDom() {
  const root = new Element('div');
  const viewport = new Element('div');
  const elements = { 'sheet-root': root, app: new Element('div'), viewport };
  globalThis.Node = Element;
  globalThis.document = {
    activeElement: viewport,
    documentElement: { dataset: {} },
    getElementById: (id) => elements[id],
    createElement: (tag) => new Element(tag),
    createTextNode: (text) => new Element(null, text),
    contains: (node) => Object.values(elements).some((el) => el.find((child) => child === node)),
  };
  return root;
}
