// Draws a collection that describes a 3D scene, with WebGPU. The README gives the shape of its rows.
//
// The rows stay in GPU buffers from one step to the next, whatever the step. To go to another, forward
// or back, a scene is told which rows have changed, and sends those and nothing else.

// A collection is a scene by its shape: (mesh, Triangle ... | Instance ... | Camera ...), in that order.
const TRIANGLE = 0, INSTANCE = 1, CAMERA = 2;
const outline = s => s.is === 'int' || s.is === 'float' ? 'n' : s.is === 'tuple' ? `(${s.of.map(outline).join()})` : s.is === 'sum' ? `{${s.of.map(outline).join('|')}}` : s.is;
const isScene = is => outline(is) === '(n,{((n,n,n),(n,n,n),(n,n,n),(n,n,n))|((n,n,n),((n,n,n),(n,n,n),(n,n,n)),(n,n,n))|((n,n,n),(n,n,n),n,(n,n,n))})';

// A buffer holds a row's numbers just as the row does, in order: 12 for a triangle and 15 for an instance.
const SHADER = `
struct View { matrix: mat4x4f, eye: vec4f }
@group(0) @binding(0) var<uniform> view: View;
@group(1) @binding(0) var<storage, read> triangles: array<f32>;
@group(1) @binding(1) var<storage, read> instances: array<f32>;
struct Corner { @builtin(position) position: vec4f, @location(0) at: vec3f, @location(1) @interpolate(flat) color: vec3f }

fn triangle(i: u32) -> vec3f { return vec3f(triangles[i], triangles[i + 1], triangles[i + 2]); }
fn instance(i: u32) -> vec3f { return vec3f(instances[i], instances[i + 1], instances[i + 2]); }

@vertex fn corner(@builtin(vertex_index) v: u32, @builtin(instance_index) n: u32) -> Corner {
  let t = v / 3 * 12; let i = n * 15; let p = triangle(t + v % 3 * 3);
  let at = instance(i) + p.x * instance(i + 3) + p.y * instance(i + 6) + p.z * instance(i + 9);
  return Corner(view.matrix * vec4f(at, 1), at, triangle(t + 9) * instance(i + 12) / (255 * 255));
}
// A triangle is lit by which way it faces, on the side that is seen.
@fragment fn light(c: Corner) -> @location(0) vec4f {
  let across = normalize(cross(dpdx(c.at), dpdy(c.at)));
  let facing = select(-across, across, dot(across, view.eye.xyz - c.at) > 0);
  return vec4f(c.color * (0.55 + 0.15 * facing.y + 0.45 * max(0, dot(facing, normalize(vec3f(-3, 5, 2))))), 1);
}`;

// The GPU, or null where there is none to use. `lost` is called if it goes away later.
async function openGpu(lost) {
  try {
    const device = await (await navigator.gpu.requestAdapter()).requestDevice(), format = navigator.gpu.getPreferredCanvasFormat();
    const module = device.createShaderModule({ code: SHADER });
    const pipeline = await device.createRenderPipelineAsync({
      layout: 'auto', vertex: { module }, fragment: { module, targets: [{ format }] }, multisample: { count: 4 },
      depthStencil: { format: 'depth32float', depthWriteEnabled: true, depthCompare: 'greater' }, // 1 is near, and 0 is infinitely far
    });
    device.lost.then(lost);
    return { device, format, pipeline };
  } catch { return null; }
}

// Rows of `width` numbers each, packed at the front of a GPU buffer in no particular order.
class Pool {
  constructor(device, width) { Object.assign(this, { device, width, slots: new Map(), rows: [], data: new Float32Array(width * 4), changed: new Set() }); }
  get count() { return this.rows.length; }
  put(slot, row, numbers) {
    this.slots.set(row, slot); this.rows[slot] = row; this.changed.add(slot);
    if (this.data.length < this.rows.length * this.width) { const old = this.data; this.data = new Float32Array(old.length * 2); this.data.set(old); }
    this.data.set(numbers, slot * this.width);
  }
  // Take out some rows, and put in others: [row, numbers]. They take the places of those that went,
  // so that one row replacing another is one write, and rows from the end fill any places left over.
  change(gone, come) {
    const free = gone.map(row => { const slot = this.slots.get(row); this.slots.delete(row); return slot; }).sort((a, b) => a - b);
    for (const [row, numbers] of come) this.put(free.length ? free.pop() : this.count, row, numbers);
    while (free.length) {
      const slot = free.pop(), from = this.count - 1, row = this.rows.pop();
      if (slot < from) this.put(slot, row, this.data.slice(from * this.width, (from + 1) * this.width));
    }
  }
  // Send what changed, and return how many bytes that was. A buffer that is too small is replaced.
  send() {
    const { device, data, width, count } = this; let slots = [...this.changed].filter(s => s < count).sort((a, b) => a - b), sent = 0;
    this.changed.clear();
    if (this.buffer?.size !== data.byteLength) {
      this.buffer?.destroy();
      this.buffer = device.createBuffer({ size: data.byteLength, usage: GPUBufferUsage.STORAGE | GPUBufferUsage.COPY_DST });
      slots = [...this.rows.keys()];
    }
    for (let i = 0, j; i < slots.length; i = j) { // one write for each run of slots
      for (j = i + 1; slots[j] === slots[j - 1] + 1;) j++;
      device.queue.writeBuffer(this.buffer, slots[i] * width * 4, data, slots[i] * width, (j - i) * width);
      sent += (j - i) * width * 4;
    }
    return sent;
  }
}

// The size of a picture `width` pixels across, with sides in the ratio wide to high, and made smaller if a side is over `most`.
function fit(width, [wide, high], most) {
  const scale = Math.min(width / wide, most / wide, most / high);
  return [wide, high].map(side => Math.max(1, Math.round(side * scale)));
}

class Scene {
  constructor(gpu) {
    this.gpu = gpu;
    this.held = new Map();   // row -> its numbers, for every row that is drawn
    this.moved = new Set();  // rows whose counts may have changed since the last `update`
    this.meshes = new Map(); // mesh -> [its triangles, its instances]
    this.cameras = new Map();
    this.view = gpu.device.createBuffer({ size: 80, usage: GPUBufferUsage.UNIFORM | GPUBufferUsage.COPY_DST });
    this.viewGroup = gpu.device.createBindGroup({ layout: gpu.pipeline.getBindGroupLayout(0), entries: [{ binding: 0, resource: { buffer: this.view } }] });
  }
  // The rows are about to be counted again from nothing, so any that are held may be gone.
  recount() { for (const row of this.held.keys()) this.moved.add(row); }

  // Hold the rows that are present, given as row -> {row: {sort}, n}, by looking only at those that moved.
  // Returns how many bytes of triangles and of instances were sent.
  update(rows) {
    const changes = new Map(); // mesh -> for triangles, and for instances, [gone, come]
    for (const text of this.moved) {
      const now = rows.get(text), here = now?.n > 0;
      if (here === this.held.has(text)) continue;
      const numbers = here ? now.row.sort : this.held.get(text), kind = numbers[1];
      const mesh = text.slice(1, text.indexOf(',')); // as text, since a mesh may be any 64-bit integer, and `sort` rounds those
      if (here) this.held.set(text, numbers); else this.held.delete(text);
      if (kind === CAMERA) { if (here) this.cameras.set(text, numbers.slice(2)); else this.cameras.delete(text); continue; }
      if (!changes.has(mesh)) changes.set(mesh, [[[], []], [[], []]]);
      const [gone, come] = changes.get(mesh)[kind];
      if (here) come.push([text, numbers.slice(2)]); else gone.push(text);
    }
    this.moved.clear();
    const sent = [0, 0];
    for (const [mesh, kinds] of changes) {
      if (!this.meshes.has(mesh)) this.meshes.set(mesh, [new Pool(this.gpu.device, 12), new Pool(this.gpu.device, 15)]);
      const pools = this.meshes.get(mesh), before = pools.map(p => p.buffer);
      pools.forEach((pool, kind) => { pool.change(...kinds[kind]); sent[kind] += pool.send(); });
      if (!pools.some(p => p.count)) { pools.forEach(p => p.buffer.destroy()); this.meshes.delete(mesh); }
      else if (pools.some((p, i) => p.buffer !== before[i])) pools.group = this.gpu.device.createBindGroup({ layout: this.gpu.pipeline.getBindGroupLayout(1), entries: pools.map((p, binding) => ({ binding, resource: { buffer: p.buffer } })) });
    }
    return sent;
  }

  // How many triangles are drawn, with one for each instance of the mesh that it is in.
  get triangles() { return [...this.meshes.values()].reduce((sum, [t, i]) => sum + t.count * i.count, 0); }

  // Draw what is held on a canvas of any size. Without exactly one camera, there is nothing to see.
  draw(canvas) {
    const { device, format, pipeline } = this.gpu, { width, height } = canvas, usage = GPUTextureUsage.RENDER_ATTACHMENT;
    if (this.canvas !== canvas) { this.canvas = canvas; this.context = canvas.getContext('webgpu'); this.context.configure({ device, format, alphaMode: 'opaque' }); }
    if (this.color?.width !== width || this.color.height !== height) {
      this.color?.destroy(); this.depth?.destroy();
      [this.color, this.depth] = [format, 'depth32float'].map(format => device.createTexture({ size: [width, height], format, usage, sampleCount: 4 }));
    }
    const camera = this.cameras.size === 1 ? [...this.cameras.values()][0] : null, [r, g, b] = camera?.slice(7) ?? [0, 0, 0];
    const commands = device.createCommandEncoder(), pass = commands.beginRenderPass({
      colorAttachments: [{ view: this.color.createView(), resolveTarget: this.context.getCurrentTexture().createView(), clearValue: [r / 255, g / 255, b / 255, 1], loadOp: 'clear', storeOp: 'discard' }],
      depthStencilAttachment: { view: this.depth.createView(), depthClearValue: 0, depthLoadOp: 'clear', depthStoreOp: 'discard' },
    });
    if (camera) {
      device.queue.writeBuffer(this.view, 0, lens(camera, width / height));
      pass.setPipeline(pipeline); pass.setBindGroup(0, this.viewGroup);
      for (const pools of this.meshes.values()) if (pools.every(p => p.count)) { pass.setBindGroup(1, pools.group); pass.draw(pools[0].count * 3, pools[1].count); }
    }
    pass.end();
    device.queue.submit([commands.finish()]);
  }

  close() { for (const x of [this.view, this.color, this.depth, ...[...this.meshes.values()].flat().map(p => p.buffer)]) x?.destroy(); }
}

// What the shader needs to know of a camera: the matrix that takes places to the picture, by columns, and the eye.
function lens([ex, ey, ez, tx, ty, tz, angle], aspect) {
  const dot = (a, b) => a[0] * b[0] + a[1] * b[1] + a[2] * b[2], cross = (a, b) => [a[1] * b[2] - a[2] * b[1], a[2] * b[0] - a[0] * b[2], a[0] * b[1] - a[1] * b[0]];
  const unit = a => a.map(x => x / Math.hypot(...a)), eye = [ex, ey, ez], ahead = [tx - ex, ty - ey, tz - ez], away = Math.hypot(...ahead), z = unit(ahead);
  const x = unit(Math.hypot(z[0], z[2]) > 1e-6 ? cross(z, [0, 1, 0]) : [1, 0, 0]), y = cross(x, z); // looking straight up or down, x is still to the right
  const f = 1 / Math.tan(angle * Math.PI / 360), near = away / 100;
  const across = x.map(v => v * f / aspect), up = y.map(v => v * f);
  return new Float32Array([0, 1, 2].flatMap(i => [across[i], up[i], 0, z[i]]).concat(-dot(across, eye), -dot(up, eye), near, -dot(z, eye), ex, ey, ez, 1));
}
