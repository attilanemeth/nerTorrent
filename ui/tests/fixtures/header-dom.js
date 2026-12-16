// Small DOM with capture/bubble dispatch so header and menu integration can be tested in Node.
class Target {
  listeners = new Map();

  addEventListener(type, handler, capture = false) {
    if (!this.listeners.has(type)) this.listeners.set(type, []);
    this.listeners.get(type).push({ handler, capture });
  }
}

export function fire(target, type, fields = {}) {
  const event = {
    target, type, defaultPrevented: false, stopped: false,
    preventDefault() { this.defaultPrevented = true; },
    stopPropagation() { this.stopped = true; },
    ...fields,
  };
  const path = [];
  for (let node = target; node; node = node.parentElement ?? node.eventParent) path.push(node);
  for (const capture of [true, false]) {
    for (const node of capture ? [...path].reverse() : path) {
      for (const listener of node.listeners.get(type) ?? []) {
        if (listener.capture === capture) listener.handler(event);
      }
      if (event.stopped) return event;
    }
  }
  return event;
}

class Element extends Target {
  children = [];
  dataset = {};
  style = {};
  attributes = new Map();
  pointers = new Set();
  revealed = [];
  className = '';
  scrollLeft = 0;
  offsetWidth = 208;
  offsetHeight = 100;
  classList = {
    contains: (name) => this.className.split(' ').includes(name),
    toggle: (name, enabled) => {
      const classes = new Set(this.className.split(' ').filter(Boolean));
      if (enabled) classes.add(name); else classes.delete(name);
      this.className = [...classes].join(' ');
    },
  };

  constructor(doc, tag) {
    super();
    this.doc = doc;
    this.tag = tag;
  }

  setAttribute(name, value) { this.attributes.set(name, String(value)); }
  getAttribute(name) { return this.attributes.get(name) ?? null; }
  removeAttribute(name) { this.attributes.delete(name); }
  get textContent() { return (this.text ?? '') + this.children.map((child) => child.textContent).join(''); }
  set textContent(text) { this.text = text; }
  append(...children) {
    for (const child of children) {
      child.remove();
      this.children.push(child);
      child.parentElement = this;
    }
  }
  replaceChildren(...children) {
    for (const child of [...this.children]) child.remove();
    this.append(...children);
  }
  remove() {
    if (!this.parentElement) return;
    if (this.contains(this.doc.activeElement)) this.doc.activeElement = this.doc.body;
    this.parentElement.children.splice(this.parentElement.children.indexOf(this), 1);
    this.parentElement = null;
  }
  contains(child) {
    for (let node = child; node; node = node.parentElement) {
      if (node === this) return true;
    }
    return false;
  }
  closest(selector) {
    for (let el = this; el; el = el.parentElement) {
      if (selector.startsWith('.') ? el.classList.contains(selector.slice(1)) : el.tag === selector) return el;
    }
    return null;
  }
  focus() { this.doc.activeElement = this; }
  click() { if (!this.disabled) fire(this, 'click', { detail: 0 }); }
  scrollIntoView(options) { this.revealed.push(options); }
  getBoundingClientRect() { return this.doc.measure(this); }
  setPointerCapture(id) { this.pointers.add(id); }
  hasPointerCapture(id) { return this.pointers.has(id); }
  releasePointerCapture(id) { this.pointers.delete(id); }
}

export function createHeaderDom() {
  const win = Object.assign(new Target(), { innerWidth: 1400, innerHeight: 800 });
  const doc = Object.assign(new Target(), { eventParent: win });
  doc.createElement = (tag) => new Element(doc, tag);
  doc.createTextNode = (text) => Object.assign(new Element(doc, null), { text });
  doc.measure = () => ({ left: 0, right: 0, width: 0, bottom: 25 });
  doc.body = doc.createElement('body');
  doc.body.eventParent = doc;
  doc.activeElement = doc.body;
  const viewport = doc.createElement('div');
  const thead = doc.createElement('div');
  const menuRoot = doc.createElement('div');
  doc.body.append(viewport, menuRoot);
  viewport.append(thead);
  doc.getElementById = (id) => id === 'menu-root' ? menuRoot : null;
  doc.contains = (el) => doc.body.contains(el);

  const phone = Object.assign(new Target(), { matches: false });
  win.matchMedia = () => phone;
  const frames = new Map();
  let nextFrame = 0;
  win.requestAnimationFrame = (callback) => {
    frames.set(++nextFrame, callback);
    return nextFrame;
  };
  win.cancelAnimationFrame = (id) => frames.delete(id);
  function flushFrames() {
    for (const [id, callback] of [...frames]) {
      frames.delete(id);
      callback();
    }
  }
  return { Element, doc, win, viewport, thead, menuRoot, frames, flushFrames, phone };
}
