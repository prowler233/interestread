/* 仅渲染服务端校验后的声明数据；模型文本始终通过 textContent 写入。 */
(() => {
  const payload = document.getElementById('visualization-data');
  if (!payload) return;
  const data = JSON.parse(payload.textContent);
  const root = document.getElementById('visualization-root');
  const node = (tag, text, cls) => {
    const el = document.createElement(tag);
    if (text !== undefined) el.textContent = text;
    if (cls) el.className = cls;
    return el;
  };
  const svgNode = (tag, attrs, text) => {
    const el = document.createElementNS('http://www.w3.org/2000/svg', tag);
    Object.entries(attrs).forEach(([key, value]) => el.setAttribute(key, value));
    if (text !== undefined) el.textContent = text;
    return el;
  };
  const table = (dataset) => {
    const wrap = node('div', undefined, 'data-scroll');
    const el = node('table', undefined, 'data-table');
    const head = node('tr');
    ['分组', '资讯数量（篇）', '核对依据'].forEach(text => head.append(node('th', text)));
    const thead = node('thead'); thead.append(head); el.append(thead);
    const body = node('tbody');
    dataset.rows.forEach(row => {
      const tr = node('tr'); tr.append(node('td', row.label), node('td', row.value));
      const cell = node('td');
      const details = node('details'); details.append(node('summary', `查看 ${row.value} 篇资料`));
      row.news_item_ids.forEach(id => {
        const source = dataset.provenance.find(item => item.news_item_id === id);
        const a = node('a', source.title);
        a.href = `#source-${data.source_numbers[id]}`;
        details.append(a, node('br'));
      });
      cell.append(details); tr.append(cell); body.append(tr);
    });
    el.append(body); wrap.append(el); return wrap;
  };
  const chart = (dataset, type) => {
    const width = Math.max(240, Math.min(640, root.clientWidth - 40));
    const height = type === 'bar' ? Math.max(140, dataset.rows.length * 40 + 50) : 280;
    const svg = svgNode('svg', {viewBox: `0 0 ${width} ${height}`, role: 'img', 'aria-label': '所选资讯样本数量分布；详细数据可展开查看'});
    const max = Math.max(...dataset.rows.map(row => row.value), 1);
    // 坐标从零开始，避免裁剪坐标夸大差异。
    if (type === 'bar') {
      const labelWidth = Math.min(150, width * 0.3), plotWidth = width - labelWidth - 92;
      const labelChars = Math.max(3, Math.floor(labelWidth / 14) - 1);
      dataset.rows.forEach((row, i) => {
        const y = i * 40 + 20;
        const label = svgNode('text', {x: 0, y: y + 17}, row.label.length > labelChars ? row.label.slice(0, labelChars) + '…' : row.label);
        label.append(svgNode('title', {}, row.label)); svg.append(label);
        const bar = svgNode('rect', {x: labelWidth, y, width: plotWidth * row.value / max, height: 24, rx: 3, tabindex: 0});
        bar.append(svgNode('title', {}, `${row.label}：${row.value} 篇`)); svg.append(bar);
        const share = (100 * row.value / dataset.sample_size).toFixed(1);
        svg.append(svgNode('text', {x: width - 1, y: y + 17, 'text-anchor': 'end'}, `${row.value} · ${share}%`));
      });
      svg.append(svgNode('text', {x: labelWidth, y: height - 4}, '0'));
    } else {
      svg.append(svgNode('line', {x1: 40, y1: 225, x2: width - 30, y2: 225, class: 'axis'}));
      svg.append(svgNode('text', {x: 12, y: 229}, '0'));
      svg.append(svgNode('text', {x: 8, y: 30}, max));
      const points = dataset.rows.map((row, i) => [40 + (width - 70) * i / (dataset.rows.length - 1), 225 - 195 * row.value / max]);
      svg.append(svgNode('polyline', {points: points.map(p => p.join(',')).join(' '), fill: 'none', class: 'series'}));
      points.forEach(([x, y], i) => {
        const point = svgNode('circle', {cx: x, cy: y, r: 5, tabindex: 0});
        point.append(svgNode('title', {}, `${dataset.rows[i].label}：${dataset.rows[i].value} 篇`)); svg.append(point);
        if ((width - 70) / (points.length - 1) >= 32) {
          svg.append(svgNode('text', {x, y: y - 11, 'text-anchor': 'middle'}, dataset.rows[i].value));
        }
      });
      const last = points.length - 1;
      const shortDates = dataset.rows[0].label.slice(0, 4) === dataset.rows[last].label.slice(0, 4);
      const step = Math.ceil(last / Math.max(1, Math.floor((width - 70) / (shortDates ? 60 : 105))));
      dataset.rows.forEach((row, i) => {
        if (i !== last && (i % step || (i && last - i < step))) return;
        const anchor = shortDates ? 'middle' : i === 0 ? 'start' : i === last ? 'end' : 'middle';
        svg.append(svgNode('text', {x: points[i][0], y: 255, 'text-anchor': anchor},
          shortDates ? row.label.slice(5) : row.label));
      });
      if (shortDates) svg.append(svgNode('text', {x: width / 2, y: 277, 'text-anchor': 'middle'}, dataset.rows[0].label.slice(0, 4) + ' 年'));
    }
    return svg;
  };
  const charts = [];
  const chartHost = (dataset, type) => {
    const host = node('div');
    charts.push({host, dataset, type});
    host.append(chart(dataset, type)); return host;
  };
  // 新组件在协议目录、服务端校验和此注册表中共同实现，禁止接受任意脚本。
  const renderers = {
    metric: dataset => node('div', `${dataset.sample_size} 篇`, 'metric-value'),
    bar: dataset => chartHost(dataset, 'bar'),
    line: dataset => chartHost(dataset, 'line'),
    table
  };
  data.components.forEach((spec, index) => {
    document.querySelector(`#visualization-fallback #visual-${index + 1}`).removeAttribute('id');
    const dataset = data.datasets.find(item => item.dataset_id === spec.dataset_id);
    const card = node('article', undefined, 'visual-card'); card.id = `visual-${index + 1}`;
    card.append(node('h3', spec.title));
    card.append(node('p', `样本 ${dataset.sample_size} 篇 · 按资讯 ID 去重 · UTC+08:00`, 'visual-meta'));
    card.append(renderers[spec.component](dataset));
    card.append(node('p', dataset.scope, 'visual-meta'));
    if (spec.component !== 'table') {
      const details = node('details', undefined, 'visual-data');
      details.append(node('summary', '展开统计数据与依据'), table(dataset)); card.append(details);
    }
    if (spec.finding_indices.length) {
      const details = node('details', undefined, 'visual-analysis');
      details.append(node('summary', '展开相关分析'));
      spec.finding_indices.forEach(i => {
        const finding = data.findings[i];
        details.append(node('p', finding.text));
        finding.citations.forEach(citation => {
          const a = node('a', `[${data.source_numbers[citation.news_item_id]}] 原文证据`);
          a.href = `#finding-${i + 1}`; details.append(a, node('br'));
        });
      }); card.append(details);
    }
    root.append(card);
  });
  document.getElementById('visualization-fallback').hidden = true;
  window.addEventListener('resize', () => charts.forEach(({host, dataset, type}) => host.replaceChildren(chart(dataset, type))));
})();
