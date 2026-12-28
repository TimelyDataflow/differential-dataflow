// One collection describes one tree. See projects/sheet/view.ddp for the row type.
function isHtml(shape) {
  const spell = s => s.is === 'tuple' ? `(${s.of.map(spell)})` : s.is === 'sum' ? `{${s.of.map(spell).join('|')}}` : s.is === 'list' ? `[${spell(s.of)}]` : s.is;
  return spell(shape) === '(int,{(int,int,[int])|([int],[int])|[int]|float|(int,int)})';
}

const htmlTags = new Set('section aside div h1 h2 h3 footer small b strong span input i code p table thead tbody tr th td button ul ol li label'.split(' '));
const htmlAttrs = new Set('id class title disabled placeholder aria-label aria-selected data-action data-edit data-kind'.split(' '));
const decimal = new Intl.NumberFormat('en-US', { maximumFractionDigits: 6, signDisplay: 'negative' });
const utf8 = new TextDecoder();
function propertyOf([id, tag, ...v]) {
  const text = bytes => utf8.decode(Uint8Array.from(bytes));
  if (!id || !Number.isSafeInteger(id)) throw Error('Use a nonzero, safe integer as a node id');
  if (tag === 0) {
    const [parent, order] = v, name = text(v.slice(2, -1));
    if (!htmlTags.has(name)) throw Error('Unsupported element ' + name);
    if (![parent, order].every(Number.isSafeInteger)) throw Error('Invalid parent or sibling order');
    return [id, 'node', { parent, order, name }];
  }
  if (tag === 1) {
    const end = v.indexOf(-Infinity), name = text(v.slice(0, end));
    if (!htmlAttrs.has(name)) throw Error('Unsupported attribute ' + name);
    return [id, name, text(v.slice(end + 1, -1))];
  }
  if (tag === 2) return [id, 'text', text(v.slice(0, -1))];
  if (tag === 3) return [id, 'text', decimal.format(v[0])];
  return [id, 'position', v];
}

class HtmlView {
  constructor(host, css, send, reads) {
    this.moved = new Set();
    this.held = new Map();
    this.nodes = new Map();
    this.root = document.createElement('main');
    this.root.tabIndex = 0;
    this.root.style.position = 'relative';
    const shadow = host.attachShadow({ mode: 'open' });
    shadow.append(Object.assign(document.createElement('style'), {textContent: css}), this.root);
    Object.assign(this, listenHtml(this.root, send, reads));
  }

  // A new run starts with empty row counts. Include previously held rows so we
  // also withdraw those that never appear in the new run.
  recount() { this.moved = new Set(this.held.keys()); }

  // First withdraw every old value, then install the new ones. In particular, numbers and
  // labels occupy the same slot. Only touch a node when one of its properties changed.
  update(rows) {
    if (this.invalid) {
      this.held.clear(); this.nodes.clear(); this.root.replaceChildren();
      this.moved = new Set(rows.keys());
    }
    this.invalid = true;
    const dirty = new Map();
    const change = ([id, name, value], add) => {
      if (!this.nodes.has(id)) this.nodes.set(id, { fields: new Map() });
      const node = this.nodes.get(id);
      if (!dirty.has(node)) dirty.set(node, { id, keys: new Set() });
      dirty.get(node).keys.add(name);
      if (!add) node.fields.delete(name);
      else if (node.fields.has(name)) throw Error(`Node ${id} has two values for ${name}`);
      else node.fields.set(name, value);
    };
    for (const key of this.moved) {
      if (this.held.has(key) && rows.get(key)?.n === 1) {
        this.moved.delete(key);
        continue;
      }
      if (this.held.has(key)) change(this.held.get(key), false);
      this.held.delete(key);
    }
    for (const key of this.moved) {
      const row = rows.get(key);
      if (!row) continue;
      if (row.n !== 1) throw Error('Each HTML row must have count one');
      const prop = propertyOf(row.row.sort);
      change(prop, true);
      this.held.set(key, prop);
    }
    this.moved.clear();

    // All elements exist before we link children. Detach moved subtrees first so even a
    // reversal of two ancestors works independently of the order of the changes.
    for (const [node, { id, keys }] of dirty) {
      const spec = node.fields.get('node');
      if (!spec && node.fields.size) throw Error(`Missing node ${id}`);
      if (!keys.has('node')) continue;
      node.el?.remove();
      if (!spec) { this.nodes.delete(id); continue; }
      if (!node.el) {
        node.el = document.createElement(spec.name);
        node.el.dataset.node = id;
      } else if (spec.name !== node.el.localName) throw Error('A node cannot change tag');
      node.el.order = spec.order;
    }
    for (const [node, {id, keys}] of dirty) {
      const {el, fields} = node;
      if (!fields.size || !keys.has('node')) continue;
      const {parent, order} = fields.get('node');
      const container = parent ? this.nodes.get(parent)?.el : this.root;
      if (!container || container.localName === 'input') throw Error(`Invalid parent ${parent} for node ${id}`);
      let prev = container.lastElementChild;
      while (prev && (prev.order > order || (prev.order === order && +prev.dataset.node > id))) prev = prev.previousElementSibling;
      container.insertBefore(el, prev ? prev.nextElementSibling : container.firstElementChild);
    }
    for (const [{el, fields}, {id, keys}] of dirty) {
      if (!fields.size) {
        if (el?.childElementCount) throw Error(`Removed parent ${id} still has children`);
        continue;
      }
      for (const key of keys) {
        const value = fields.get(key);
        if (key === 'node') continue;
        if (key === 'position') {
          el.style.position = value ? 'absolute' : '';
          el.style.left = value ? value[0] + 'px' : '';
          el.style.top = value ? value[1] + 'px' : '';
        } else if (key === 'text') {
          // A heading can have both a label and child elements.
          if (el.localName === 'input') {
            if (!el.matches(':focus') || el.value === el.defaultValue) el.value = value ?? '';
            el.defaultValue = value ?? '';
          }
          else if (el.firstChild?.nodeType === Node.TEXT_NODE) el.firstChild.data = value ?? '';
          else if (value) el.prepend(document.createTextNode(value));
        } else if (value === undefined) el.removeAttribute(key);
        else el.setAttribute(key, value);
      }
      if (keys.has('aria-selected') && fields.get('aria-selected') === 'true')
        el.scrollIntoView({block:'nearest', inline:'nearest', container:'nearest'});
    }
    this.invalid = false;
  }
}

// Record committed edits. The browser owns the caret, selection and composition while typing.
// A selected element can nominate an input by id for type-to-replace, double click and copy.
function listenHtml(root, send, reads) {
  const shadow = root.getRootNode();
  const editor = (source = root.querySelector('[aria-selected=true][data-edit]')) => {
    const id = source?.dataset.edit;
    if (id && Number.isSafeInteger(+id)) return root.querySelector(`input[data-node="${+id}"]`);
  };
  const report = (e, extra) => send({ focus: +(shadow.activeElement?.dataset.node ?? 0),
    shift: e?.shiftKey, modifier: e?.ctrlKey || e?.metaKey, ...extra });
  const focus = reads('focus');
  if (focus) root.onfocusin = e => report(e, {key:'focus'});
  root.onclick = e => {
    if (e.target.localName === 'input') return;
    const hit = e.target.closest('button,[data-action]') ?? e.target;
    if (!hit.dataset.node) return;
    if (editor()) root.focus({preventScroll:true});
    report(e, {target:+hit.dataset.node, key:hit.dataset.action ?? 'click'});
  };
  root.ondblclick = e => {
    editor(e.target)?.focus();
  };
  root.onfocusout = e => {
    const input = e.target;
    if (input.localName === 'input' && input.value !== input.defaultValue && root.isConnected) {
      report(e, {key:'change', fields:[[input.value]]});
      input.value = input.defaultValue;
    } else if (focus && root.isConnected && !root.contains(e.relatedTarget)) report(e, {key:'blur', focus:0});
  };
  root.onkeydown = e => {
    e.stopPropagation();
    if (e.isComposing || ['Shift','Control','Meta','Alt'].includes(e.key)) return;
    const input = e.target.localName === 'input', key = e.key;
    if (input) {
      if (!['Escape','Enter','Tab'].includes(key)) return;
      e.preventDefault();
      const value = e.target.value;
      e.target.value = e.target.defaultValue;
      report(e, {key, fields:key === 'Escape' ? [] : [[value]]});
      root.focus({preventScroll:true});
    } else {
      if (e.target.localName === 'button' && ['Enter',' ','Tab'].includes(key)) return;
      if (e.altKey || ((e.metaKey || e.ctrlKey) && key.toLowerCase() !== 'z')) return;
      const input = editor();
      if (input && (key === 'F2' || key.length === 1 && !e.metaKey && !e.ctrlKey)) {
        e.preventDefault();
        input.focus();
        if (key !== 'F2') input.value = key;
        return;
      }
      if (key === 'Tab' && !input) return;
      // Keep browser shortcuts, including reload and focus navigation.
      if (key.length !== 1 && !['ArrowUp','ArrowDown','ArrowLeft','ArrowRight','Backspace','Delete','Enter','Tab','Escape'].includes(key)) return;
      e.preventDefault();
      report(e, {key});
    }
  };
  root.oncopy = e => {
    const input = editor();
    if (!input || e.target.localName === 'input') return;
    e.preventDefault();
    e.clipboardData.setData('text/plain', input.defaultValue);
  };
  root.onpaste = e => {
    if (e.target.localName === 'input') return;
    const plain = e.clipboardData?.getData('text/plain');
    if (!plain) return;
    e.preventDefault();
    const text = plain.replace(/\r\n?/g,'\n').replace(/\n$/,'');
    report(e, {key:'paste', fields:text.split('\n').map(line => line.split('\t'))});
  };

  let resize, measure, frame;
  if (reads('bounds') || reads('pointer')) {
    measure = () => report(null, {bounds:[root.clientWidth, root.clientHeight]});
    resize = new ResizeObserver(measure);
    resize.observe(root);
  }
  if (reads('pointer')) {
    root.onpointermove = root.onpointerleave = e => {
      cancelAnimationFrame(frame);
      frame = requestAnimationFrame(() => {
        const box = root.getBoundingClientRect();
        const pointer = e.type === 'pointerleave' ? [-1, -1] :
          [Math.floor(e.clientX - box.left - root.clientLeft), Math.floor(e.clientY - box.top - root.clientTop)];
        report(e, {pointer, bounds:[root.clientWidth, root.clientHeight]});
      });
    };
  }
  return { measure, close() { resize?.disconnect(); cancelAnimationFrame(frame); } };
}
