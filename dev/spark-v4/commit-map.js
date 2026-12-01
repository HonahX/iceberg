/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
(() => {
  const picker = document.querySelector('#operation');
  const conditions = document.querySelector('#conditions');
  const viewport = window.matchMedia('(max-width: 42rem)');
  const boxWidth = 224;
  const boxHeight = 64;
  const graph = new Map();

  function targets(row, selector) {
    return Array.from(row.querySelectorAll(selector), (link) => link.hash.slice(1));
  }

  for (const row of document.querySelectorAll(
    '.capability-map tbody tr, .operation-map tbody tr',
  )) {
    const label = row.querySelector('th').textContent;
    const hashes = Array.from(row.querySelectorAll('.patches code'), (code) => code.textContent);
    const kind = row.dataset.kind || 'Operation';
    graph.set(row.id, {
      label,
      hashes,
      kind,
      parents: targets(row, '.depends a, .basis a'),
      conditional: targets(row, '.conditional a'),
    });
    if (kind === 'Operation') {
      picker.add(new Option(label, row.id));
      const link = document.createElement('a');
      link.href = '#explore';
      link.textContent = label;
      link.title = `Show the dependency graph for ${label}`;
      link.addEventListener('click', () => {
        picker.value = row.id;
        draw();
      });
      row.querySelector('th').replaceChildren(link);
    }
  }

  function element(tag, attributes = {}, content = '') {
    const el = document.createElementNS('http://www.w3.org/2000/svg', tag);
    for (const [key, value] of Object.entries(attributes)) el.setAttribute(key, value);
    if (content) el.textContent = content;
    return el;
  }

  function draw() {
    const selected = picker.value;
    const depth = new Map();
    const edges = [];
    function visit(id, level) {
      if ((depth.get(id) ?? -1) >= level) return;
      depth.set(id, level);
      const node = graph.get(id);
      for (const parent of node.parents) visit(parent, level + 1);
      if (conditions.checked && id === selected) {
        for (const parent of node.conditional) visit(parent, level + 1);
      }
    }
    visit(selected, 0);
    const levels = [];
    for (const [id, rank] of depth) {
      (levels[rank] ??= []).push(id);
      for (const parent of graph.get(id).parents) edges.push({ from: parent, to: id });
    }
    if (conditions.checked) {
      for (const parent of graph.get(selected).conditional)
        edges.push({ from: parent, to: selected, conditional: true });
    }
    levels.reverse();
    const narrow = viewport.matches;
    const columns = Math.max(...levels.map((group) => group.length));
    const width = narrow ? 320 : columns * (boxWidth + 16);
    const positions = new Map();
    for (const [rank, group] of levels.entries()) {
      const offset = (width - group.length * (boxWidth + 16)) / 2 + 8;
      group.forEach((id, i) =>
        positions.set(
          id,
          narrow
            ? { x: 6, y: 8 + positions.size * (boxHeight + 16) }
            : { x: offset + i * (boxWidth + 16), y: 8 + rank * (boxHeight + 44) },
        ),
      );
    }
    const height = Math.max(...Array.from(positions.values(), (point) => point.y)) + boxHeight + 8;
    const svg = element('svg', {
      viewBox: `0 0 ${width} ${height}`,
      width,
      height,
      role: 'group',
      'aria-labelledby': 'topology-title',
    });
    svg.append(
      element(
        'title',
        { id: 'topology-title' },
        `Commit dependencies for ${graph.get(selected).label}`,
      ),
    );
    const defs = element('defs');
    const marker = element('marker', {
      id: 'topology-arrow',
      viewBox: '0 0 8 8',
      markerWidth: 6,
      markerHeight: 6,
      refX: 7,
      refY: 4,
      orient: 'auto',
    });
    marker.append(element('path', { d: 'M0 0 L8 4 L0 8 Z', fill: '#54746d' }));
    defs.append(marker);
    svg.append(defs);
    const lanes = [];
    for (const edge of edges.sort((a, b) => positions.get(a.from).y - positions.get(b.from).y)) {
      const a = positions.get(edge.from);
      const b = positions.get(edge.to);
      let d;
      if (narrow) {
        let lane = lanes.findIndex((end) => end < a.y);
        if (lane < 0) lane = lanes.length;
        lanes[lane] = b.y;
        const rail = boxWidth + 15 + lane * 6;
        d = `M${a.x + boxWidth} ${a.y + 40} H${rail} V${b.y + 24} H${b.x + boxWidth}`;
      } else {
        const x1 = a.x + boxWidth / 2,
          x2 = b.x + boxWidth / 2;
        const y1 = a.y + boxHeight,
          mid = (y1 + b.y) / 2;
        d = `M${x1} ${y1} C${x1} ${mid} ${x2} ${mid} ${x2} ${b.y}`;
      }
      svg.append(
        element('path', {
          d,
          class: edge.conditional ? 'graph-edge conditional-edge' : 'graph-edge',
          'marker-end': 'url(#topology-arrow)',
        }),
      );
    }
    for (const [id, { x, y }] of positions) {
      const node = graph.get(id);
      const link = element('a', {
        href: `#${id}`,
        class: `graph-node node-${node.kind.toLowerCase()}`,
        transform: `translate(${x},${y})`,
      });
      link.append(element('title', {}, `${node.label} · ${node.kind} ${node.hashes.join(', ')}`));
      link.append(element('rect', { width: boxWidth, height: boxHeight, rx: 6 }));
      const label = element('text', { x: 10, y: 26, class: 'node-label' });
      if (node.label.length > 26) {
        const spaces = [...node.label.matchAll(/ /g)].map((match) => match.index);
        const mid = node.label.length / 2;
        const split = spaces.reduce((best, index) =>
          Math.abs(index - mid) < Math.abs(best - mid) ? index : best,
        );
        label.append(element('tspan', { x: 10, y: 19 }, node.label.slice(0, split)));
        label.append(element('tspan', { x: 10, y: 35 }, node.label.slice(split)));
      } else {
        label.textContent = node.label;
      }
      link.append(label);
      link.append(
        element(
          'text',
          { x: 10, y: 52, class: 'node-revision' },
          [node.kind, ...node.hashes].join(' · '),
        ),
      );
      svg.append(link);
    }
    document.querySelector('#topology .diagram').replaceChildren(svg);
    document.querySelector('#graph-status').textContent = ` · ${graph.get(selected).label}`;
  }
  picker.addEventListener('change', draw);
  conditions.addEventListener('change', draw);
  viewport.addEventListener('change', draw);
  const initial = location.hash.slice(1);
  if (graph.get(initial)?.kind === 'Operation') picker.value = initial;
  draw();
  document.querySelector('.graph-controls').hidden = false;
})();
