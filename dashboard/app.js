(function () {
  'use strict';

  var params = new URLSearchParams(window.location.search);
  var dataUrl = params.get('data') || './reconciliation.json';

  function el(tag, attrs, children) {
    var node = document.createElement(tag);
    Object.keys(attrs || {}).forEach(function (k) {
      if (k === 'text') node.textContent = attrs[k];
      else if (k === 'class') node.className = attrs[k];
      else node.setAttribute(k, attrs[k]);
    });
    (children || []).forEach(function (c) {
      if (c != null) node.appendChild(typeof c === 'string' ? document.createTextNode(c) : c);
    });
    return node;
  }

  function fmt(n) {
    return typeof n === 'number' ? n.toLocaleString('en-US') : (n == null ? '—' : String(n));
  }

  function shortHash(h) {
    if (h == null || h === '') return el('span', { class: 'hash', text: '—' });
    var s = String(h);
    return el('span', { class: 'hash', title: s, text: s.length > 16 ? s.slice(0, 12) + '…' : s });
  }

  function isMatch(status) {
    return String(status || '').toUpperCase() === 'MATCH';
  }

  function slug(name) {
    return 'obj-' + String(name).replace(/[^A-Za-z0-9_-]/g, '_');
  }

  function showError(message) {
    var banner = document.getElementById('status');
    banner.className = 'banner error';
    banner.textContent = '';
    banner.appendChild(el('div', { text: message }));
    banner.appendChild(el('div', { class: 'detail' }, [
      'Point the dashboard at a results file with ?data=…, e.g. ',
      el('a', { href: '?data=sample/reconciliation.json', text: 'all-match sample' }),
      ' or ',
      el('a', { href: '?data=sample/reconciliation-diff.json', text: 'one-mismatch sample' }),
      '.'
    ]));
  }

  function renderBanner(tables, data) {
    var ok = tables.filter(function (t) { return isMatch(t.status); }).length;
    var allOk = ok === tables.length && tables.length > 0;
    var banner = document.getElementById('status');
    banner.className = 'banner ' + (allOk ? 'ok' : 'bad');
    banner.textContent = '';
    var headline = ok + '/' + tables.length + ' objects reconciled';
    var detail = allOk
      ? 'Every table and stored-procedure output matches SQL Server row for row.'
      : (tables.length - ok) + ' object' + (tables.length - ok === 1 ? '' : 's') +
        ' need' + (tables.length - ok === 1 ? 's' : '') + ' attention — see the differences below.';
    if (data.overall_status) detail += ' Overall status: ' + data.overall_status + '.';
    banner.appendChild(el('div', { class: 'icon', 'aria-hidden': 'true', text: allOk ? '✓' : '!' }));
    banner.appendChild(el('div', {}, [
      el('div', { 'data-testid': 'verdict-headline', text: headline }),
      el('div', { class: 'detail', text: detail })
    ]));
  }

  function renderKpis(tables) {
    var rows = 0, checksumOk = 0, colTotal = 0, colOk = 0;
    tables.forEach(function (t) {
      rows += Number(t.source_rows) || 0;
      if (t.source_checksum != null && t.source_checksum === t.target_checksum) checksumOk++;
      (t.columns || []).forEach(function (c) {
        colTotal++;
        if (isMatch(c.status)) colOk++;
      });
    });
    var reconciled = tables.filter(function (t) { return isMatch(t.status); }).length;
    var procs = tables.filter(function (t) { return t.kind === 'proc'; }).length;
    var tiles = [
      { id: 'objects', label: 'Objects', value: fmt(tables.length), sub: (tables.length - procs) + ' tables · ' + procs + ' procedures', bad: reconciled !== tables.length },
      { id: 'rows', label: 'Rows compared', value: fmt(rows), sub: 'source rows checked against target', bad: false },
      { id: 'checksums', label: 'Checksum matches', value: checksumOk + '/' + tables.length, sub: 'whole-object SHA-256', bad: checksumOk !== tables.length },
      { id: 'columns', label: 'Column hashes matched', value: colOk + '/' + colTotal, sub: 'per-column SHA-256', bad: colOk !== colTotal }
    ];
    var box = document.getElementById('kpis');
    box.textContent = '';
    tiles.forEach(function (k) {
      box.appendChild(el('div', { class: 'kpi' + (k.bad ? ' bad' : ''), 'data-testid': 'kpi-' + k.id }, [
        el('div', { class: 'label', text: k.label }),
        el('div', { class: 'value', 'data-testid': 'kpi-' + k.id + '-value', text: k.value }),
        el('div', { class: 'sub', text: k.sub })
      ]));
    });
    box.hidden = false;
  }

  function renderCards(tables) {
    var box = document.getElementById('cards');
    box.textContent = '';
    tables.forEach(function (t) {
      var ok = isMatch(t.status);
      var rowsDiffer = t.source_rows !== t.target_rows;
      var sumDiffer = t.source_checksum !== t.target_checksum;
      var cols = t.columns || [];
      var colOk = cols.filter(function (c) { return isMatch(c.status); }).length;
      var table = el('table', { class: 'compare' }, [
        el('thead', {}, [el('tr', {}, [
          el('th', { text: '' }), el('th', { text: 'SQL Server (source)' }), el('th', { text: 'Databricks (target)' })
        ])]),
        el('tbody', {}, [
          el('tr', {}, [
            el('td', { text: 'Rows' }),
            el('td', { class: 'num', 'data-testid': 'source-rows', text: fmt(t.source_rows) }),
            el('td', { class: 'num' + (rowsDiffer ? ' mismatch' : ''), 'data-testid': 'target-rows', text: fmt(t.target_rows) })
          ]),
          el('tr', {}, [
            el('td', { text: 'Checksum' }),
            el('td', {}, [shortHash(t.source_checksum)]),
            el('td', { class: sumDiffer ? 'mismatch' : '' }, [shortHash(t.target_checksum)])
          ])
        ])
      ]);
      var foot = [colOk + ' of ' + cols.length + ' column hashes match'];
      if (!ok) {
        foot.push(' · ');
        foot.push(el('a', { href: '#diff-' + slug(t.name), text: 'view differences' }));
      }
      box.appendChild(el('article', {
        class: 'card' + (ok ? '' : ' bad'), id: slug(t.name), 'data-testid': 'card', 'data-name': t.name, 'data-status': ok ? 'MATCH' : 'DIFF'
      }, [
        el('div', { class: 'card-head' }, [
          el('div', {}, [
            el('div', { class: 'kind', text: t.kind === 'proc' ? 'Stored procedure output' : 'Table' }),
            el('div', { class: 'card-title', text: t.name })
          ]),
          el('span', { class: 'pill ' + (ok ? 'ok' : 'bad'), text: ok ? '✓ MATCH' : '✗ DIFF' })
        ]),
        table,
        el('div', { class: 'card-foot' }, foot)
      ]));
    });
    document.getElementById('objects-section').hidden = false;
  }

  function renderMatrix(tables) {
    var matrix = document.getElementById('matrix');
    matrix.textContent = '';
    matrix.appendChild(el('thead', {}, [el('tr', {}, [
      el('th', { text: 'Object' }), el('th', { text: 'Columns' }), el('th', { text: 'Matched' })
    ])]));
    var body = el('tbody');
    tables.forEach(function (t) {
      var cols = t.columns || [];
      var okCount = cols.filter(function (c) { return isMatch(c.status); }).length;
      var chips = el('div', { class: 'chips' });
      cols.forEach(function (c) {
        var ok = isMatch(c.status);
        chips.appendChild(el('span', {
          class: 'chip' + (ok ? '' : ' bad'),
          'data-testid': 'matrix-cell', 'data-status': ok ? 'MATCH' : 'DIFF',
          title: 'source ' + (c.source_hash || '—') + '\ntarget ' + (c.target_hash || '—'),
          text: (ok ? '✓ ' : '✗ ') + c.name
        }));
      });
      body.appendChild(el('tr', { 'data-testid': 'matrix-row', 'data-name': t.name }, [
        el('td', { class: 'obj', text: t.name }),
        el('td', {}, [chips]),
        el('td', { class: okCount === cols.length ? '' : 'mismatch', text: okCount + '/' + cols.length })
      ]));
    });
    matrix.appendChild(body);
    document.getElementById('matrix-section').hidden = false;
  }

  function diffValue(v) {
    if (v == null) return '—';
    return typeof v === 'object' ? JSON.stringify(v) : String(v);
  }

  function diffTable(rows) {
    var keys = [];
    rows.forEach(function (r) {
      Object.keys(r).forEach(function (k) { if (keys.indexOf(k) < 0) keys.push(k); });
    });
    return el('table', { 'data-testid': 'diff-rows' }, [
      el('thead', {}, [el('tr', {}, keys.map(function (k) { return el('th', { text: k.replace(/_/g, ' ') }); }))]),
      el('tbody', {}, rows.map(function (r) {
        return el('tr', {}, keys.map(function (k) { return el('td', { class: 'hash', text: diffValue(r[k]) }); }));
      }))
    ]);
  }

  function renderDiffBody(diffs) {
    if (diffs == null || diffs === '' || (Array.isArray(diffs) && diffs.length === 0)) return [];
    if (Array.isArray(diffs)) {
      if (diffs.every(function (d) { return d && typeof d === 'object' && !Array.isArray(d); })) return [diffTable(diffs)];
      return [el('ul', {}, diffs.map(function (d) { return el('li', { text: diffValue(d) }); }))];
    }
    if (typeof diffs === 'object') {
      var out = [];
      Object.keys(diffs).forEach(function (k) {
        var v = diffs[k];
        out.push(el('div', { class: 'why' }, [el('strong', { text: k.replace(/_/g, ' ') + ': ' })].concat(
          Array.isArray(v) || (v && typeof v === 'object') ? [] : [diffValue(v)])));
        if (Array.isArray(v) || (v && typeof v === 'object')) out = out.concat(renderDiffBody(Array.isArray(v) ? v : [v]));
      });
      return out;
    }
    return [el('div', { class: 'why', text: String(diffs) })];
  }

  function renderDiffs(tables) {
    var bad = tables.filter(function (t) { return !isMatch(t.status); });
    var box = document.getElementById('diffs');
    box.textContent = '';
    bad.forEach(function (t) {
      var reasons = [];
      if (t.source_rows !== t.target_rows) {
        reasons.push('Row count differs: ' + fmt(t.source_rows) + ' in SQL Server vs ' + fmt(t.target_rows) + ' in Databricks.');
      }
      if (t.source_checksum !== t.target_checksum) reasons.push('Whole-object checksum differs.');
      var badCols = (t.columns || []).filter(function (c) { return !isMatch(c.status); }).map(function (c) { return c.name; });
      if (badCols.length) reasons.push('Columns with different values: ' + badCols.join(', ') + '.');
      box.appendChild(el('div', { class: 'diff', id: 'diff-' + slug(t.name), 'data-testid': 'diff', 'data-name': t.name }, [
        el('h3', { text: t.name }),
        el('ul', {}, reasons.map(function (r) { return el('li', { text: r }); }))
      ].concat(renderDiffBody(t.diffs))));
    });
    document.getElementById('diff-section').hidden = bad.length === 0;
  }

  function renderFooter(data) {
    var runs = data.databricks_run_ids;
    var runText;
    if (Array.isArray(runs)) runText = runs.length ? runs.join(', ') : '—';
    else if (runs && typeof runs === 'object') {
      runText = Object.keys(runs).map(function (k) { return k + ': ' + runs[k]; }).join(' · ') || '—';
    } else runText = runs == null ? '—' : String(runs);
    var footer = document.getElementById('footer');
    footer.textContent = '';
    [
      ['Databricks run IDs', runText, 'run-ids'],
      ['Commit', data.commit_sha || '—', 'commit'],
      ['Generated', data.generated_at || '—', 'generated'],
      ['Data', dataUrl, 'source']
    ].forEach(function (f) {
      footer.appendChild(el('div', {}, [el('strong', { text: f[0] + ': ' }), el('code', { 'data-testid': 'footer-' + f[2], text: f[1] })]));
    });
    footer.hidden = false;
  }

  fetch(dataUrl, { cache: 'no-store' })
    .then(function (res) {
      if (!res.ok) throw new Error('Could not load ' + dataUrl + ' (HTTP ' + res.status + ').');
      return res.json();
    })
    .then(function (data) {
      var tables = Array.isArray(data.tables) ? data.tables : [];
      if (!tables.length) throw new Error(dataUrl + ' contains no reconciled objects.');
      renderBanner(tables, data);
      renderKpis(tables);
      renderCards(tables);
      renderMatrix(tables);
      renderDiffs(tables);
      renderFooter(data);
      document.body.setAttribute('data-ready', 'true');
    })
    .catch(function (err) {
      showError(err && err.message ? err.message : String(err));
      document.body.setAttribute('data-ready', 'error');
    });
})();
