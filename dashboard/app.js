(function () {
  'use strict';

  var params = new URLSearchParams(window.location.search);
  var dataUrl = params.get('data') || './reconciliation.json';
  var dataHref = null;
  try { dataHref = new URL(dataUrl, window.location.href); } catch (e) { /* reported below */ }

  function el(tag, attrs, children) {
    var node = document.createElement(tag);
    Object.keys(attrs || {}).forEach(function (k) {
      if (attrs[k] == null) return;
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
    if (s.length <= 16) return el('span', { class: 'hash', text: s });
    return el('span', { class: 'hash tip', tabindex: '0', title: s, 'aria-label': s, 'data-tip': s, text: s.slice(0, 12) + '…' });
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
      ? 'Every table and stored-procedure output has the same row count and canonical checksum on SQL Server and Databricks.'
      : (tables.length - ok) + ' object' + (tables.length - ok === 1 ? '' : 's') +
        ' need' + (tables.length - ok === 1 ? 's' : '') + ' attention — see the differences below.';
    if (data.overall_status) detail += ' Overall status: ' + data.overall_status + '.';
    banner.appendChild(el('div', { class: 'icon', 'aria-hidden': 'true', text: allOk ? '✓' : '!' }));
    banner.appendChild(el('div', {}, [
      data.sample === true ? el('div', { class: 'sample-tag', 'data-testid': 'sample-tag', text: 'Sample data · not a live run' }) : null,
      el('div', { 'data-testid': 'verdict-headline', text: headline }),
      el('div', { class: 'detail', text: detail })
    ]));
  }

  function renderKpis(tables) {
    var rows = 0, checksumOk = 0, colTotal = 0, colOk = 0;
    tables.forEach(function (t) {
      if (!/^missing$/i.test(t.status || '')) rows += Number(t.source_rows) || 0;
      if (t.source_checksum != null && t.source_checksum === t.target_checksum) checksumOk++;
      (t.columns || []).forEach(function (c) {
        colTotal++;
        if (/^(match|type_mismatch)$/i.test(c.status || '')) colOk++;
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

  function sidePanel(cls, label, rows, checksum, rowsBad, sumBad, side) {
    return el('div', { class: 'side ' + cls, 'data-testid': 'side-' + side }, [
      el('div', { class: 'side-label', text: label }),
      el('div', { class: 'side-rows' }, [
        el('span', { class: 'num' + (rowsBad ? ' mismatch' : ''), 'data-testid': side + '-rows', text: fmt(rows) }),
        el('span', { class: 'unit', text: ' rows' })
      ]),
      el('div', { class: 'side-sum' + (sumBad ? ' mismatch' : '') }, [el('span', { class: 'unit', text: 'checksum ' }), shortHash(checksum)])
    ]);
  }

  function renderCards(tables) {
    var box = document.getElementById('cards');
    box.textContent = '';
    tables.forEach(function (t) {
      var ok = isMatch(t.status);
      var missing = !ok && /^missing$/i.test(t.status || '');
      var state = ok ? 'MATCH' : (missing ? 'MISSING' : 'DIFF');
      var rowsDiffer = !missing && t.source_rows !== t.target_rows;
      var sumDiffer = !missing && t.source_checksum !== t.target_checksum;
      var cols = t.columns || [];
      var colOk = cols.filter(function (c) { return /^(match|type_mismatch)$/i.test(c.status || ''); }).length;
      var foot = [colOk + ' of ' + cols.length + ' column hashes match'];
      if (!ok) {
        foot.push(' · ');
        foot.push(el('a', { href: '#diff-' + slug(t.name), text: missing ? 'why it was not compared' : 'view differences' }));
      }
      box.appendChild(el('article', {
        class: 'card' + (ok ? '' : (missing ? ' missing' : ' bad')), id: slug(t.name), 'data-testid': 'card', 'data-name': t.name, 'data-status': state
      }, [
        el('div', { class: 'card-head' }, [
          el('div', { class: 'kind', text: t.kind === 'proc' ? 'Stored procedure output' : 'Table' }),
          el('div', { class: 'card-title', text: t.name })
        ]),
        el('div', { class: 'sbs' }, [
          sidePanel('legacy', 'Legacy · SQL Server 2022 (T-SQL)', t.source_rows, t.source_checksum, false, false, 'source'),
          el('div', {
            class: 'badge ' + (ok ? 'ok' : (missing ? 'missing' : 'bad')), 'data-testid': 'match-badge',
            title: ok ? 'Identical on both platforms' : (missing ? 'Not compared: could not be read on one platform (see the reason below)' : 'Platforms disagree')
          }, [
            el('span', { class: 'badge-icon', text: ok ? '=' : (missing ? '?' : '≠') }),
            el('span', { class: 'badge-text', text: state })
          ]),
          sidePanel('dbx', 'Databricks · Unity Catalog', t.target_rows, t.target_checksum, rowsDiffer, sumDiffer, 'target')
        ]),
        el('div', { class: 'card-foot' }, foot)
      ]));
    });
    document.getElementById('objects-section').hidden = false;
  }

  function when(ts) {
    return ts ? String(ts).replace('T', ' ').replace(/\.\d+/, '').replace(/Z$/, ' UTC') : '—';
  }

  function duration(s) {
    if (s == null || s === '' || isNaN(Number(s))) return '—';
    s = Number(s);
    if (s < 10) return (Math.round(s * 10) / 10) + 's';
    s = Math.round(s);
    var m = Math.floor(s / 60);
    return m ? m + 'm ' + (s % 60) + 's' : s + 's';
  }

  function statusPill(status) {
    var v = String(status || '—').toUpperCase();
    var cls = /^(SUCCESS|SUCCEEDED|OK|MATCH)$/.test(v) ? 'ok' : (/FAIL|ERROR|CANCEL|TIMEDOUT/.test(v) ? 'bad' : 'neutral');
    return el('span', { class: 'pill ' + cls, text: v });
  }

  function rowsBreakdown(r) {
    var keys = Object.keys(r);
    var total = keys.reduce(function (n, k) { return n + (Number(r[k]) || 0); }, 0);
    return [
      fmt(total),
      el('div', { class: 'step-rows-detail', text: keys.map(function (k) { return k + ' ' + (r[k] && typeof r[k] === 'object' ? diffValue(r[k]) : fmt(r[k])); }).join(' · ') })
    ];
  }

  function stepRows(r) {
    if (!r || typeof r !== 'object') return el('td', { class: 'num', 'data-testid': 'step-rows', text: fmt(r) });
    return el('td', { class: 'num', 'data-testid': 'step-rows' }, rowsBreakdown(r));
  }

  function safeUrl(u) {
    if (typeof u !== 'string' || !u.trim()) return null;
    try {
      var url = new URL(u);
      return url.protocol === 'https:' || url.protocol === 'http:' ? url.href : null;
    } catch (e) { return null; }
  }

  function facts(pairs) {
    return el('dl', { class: 'facts' }, pairs.reduce(function (acc, p) {
      return acc.concat([el('dt', { text: p[0] }), el('dd', { 'data-testid': p[2] || null }, [typeof p[1] === 'string' ? el('span', { text: p[1] }) : p[1]])]);
    }, []));
  }

  function miniTable(testid, head, rows) {
    return el('table', { class: 'mini', 'data-testid': testid }, [
      el('thead', {}, [el('tr', {}, head.map(function (h) { return el('th', { text: h }); }))]),
      el('tbody', {}, rows)
    ]);
  }

  var LOCAL_LABEL = 'Databricks runtime pending credential; executed on open-source Spark/Delta (the Databricks runtime engine)';

  function execBanner(exec, testid) {
    var live = /^databricks-serverless$/i.test(exec.mode || '');
    var text = exec.label ? String(exec.label)
      : live ? 'Executed on Databricks serverless'
      : /^local-oss-spark$/i.test(exec.mode || '') ? LOCAL_LABEL
      : 'Execution mode: ' + (exec.mode ? String(exec.mode) : 'not stated');
    return el('div', { class: 'exec-banner ' + (live ? 'live' : 'local'), 'data-testid': testid, 'data-mode': exec.mode || '', role: 'note' }, [
      el('span', { class: 'exec-icon', 'aria-hidden': 'true', text: live ? '✓' : '!' }),
      el('span', { text: text })
    ]);
  }

  function renderExecution(data) {
    var exec = data.databricks && typeof data.databricks === 'object' ? data.databricks.execution : null;
    var header = document.getElementById('exec-header');
    header.textContent = '';
    header.hidden = !(exec && typeof exec === 'object');
    if (!header.hidden) {
      var b = execBanner(exec, 'execution-header-text');
      header.className = b.className;
      header.setAttribute('data-mode', exec.mode || '');
      while (b.firstChild) header.appendChild(b.firstChild);
    }
  }

  function renderRuns(data) {
    var legacy = data.legacy, dbx = data.databricks;
    var box = document.getElementById('runs');
    box.textContent = '';
    if (legacy && typeof legacy === 'object') {
      var steps = Array.isArray(legacy.steps) ? legacy.steps : [];
      var secs = legacy.started_at && legacy.finished_at ? (Date.parse(legacy.finished_at) - Date.parse(legacy.started_at)) / 1000 : null;
      box.appendChild(el('section', { class: 'run-panel legacy', 'data-testid': 'run-before' }, [
        el('div', { class: 'run-tag', text: 'Before' }),
        el('h2', { text: 'Legacy · SQL Server 2022 (T-SQL)' }),
        facts([
          ['Engine', legacy.engine || '—', 'legacy-engine'],
          ['Container', el('code', { text: legacy.container_id || '—' }), 'legacy-container'],
          ['Started', when(legacy.started_at)],
          ['Finished', when(legacy.finished_at) + (secs != null && !isNaN(secs) ? ' (' + duration(secs) + ')' : '')]
        ]),
        miniTable('legacy-steps', ['Step', 'Rows', 'Duration', 'Status'], steps.map(function (s) {
          return el('tr', { 'data-testid': 'legacy-step' }, [
            el('td', { text: s.name || '—' }), stepRows(s.rows),
            el('td', { text: duration(s.duration_s) }), el('td', {}, [statusPill(s.status)])
          ]);
        }))
      ]));
    }
    if (dbx && typeof dbx === 'object') {
      var runs = Array.isArray(dbx.runs) ? dbx.runs : [];
      var host = safeUrl(dbx.workspace_host);
      box.appendChild(el('section', { class: 'run-panel dbx', 'data-testid': 'run-after' }, [
        el('div', { class: 'run-tag', text: 'After' }),
        el('h2', { text: 'Databricks · Unity Catalog' }),
        dbx.execution && typeof dbx.execution === 'object' ? execBanner(dbx.execution, 'execution-after') : null,
        facts([
          ['Workspace', host ? el('a', { href: host, target: '_blank', rel: 'noopener noreferrer', text: new URL(host).host }) : (dbx.workspace_host || '—'), 'dbx-host'],
          ['Runs', String(runs.length)],
          ['Succeeded', runs.filter(function (r) { return /^(SUCCESS|SUCCEEDED|OK)$/i.test(r.status || ''); }).length + '/' + runs.length]
        ].concat(dbx.row_counts && typeof dbx.row_counts === 'object' ? [['Rows', el('span', {}, rowsBreakdown(dbx.row_counts)), 'dbx-row-counts']] : [])),
        miniTable('dbx-runs', ['Task', 'Run', 'Started', 'Duration', 'Status'], runs.map(function (r) {
          var href = safeUrl(r.run_url);
          var id = r.run_id == null ? '—' : String(r.run_id);
          return el('tr', { 'data-testid': 'dbx-run' }, [
            el('td', { text: r.task || '—' }),
            el('td', {}, [href ? el('a', { href: href, target: '_blank', rel: 'noopener noreferrer', 'data-testid': 'run-link', text: id }) : el('code', { text: id })]),
            el('td', { text: when(r.started_at) }), el('td', { text: duration(r.duration_s) }), el('td', {}, [statusPill(r.status)])
          ]);
        }))
      ]));
    }
    box.hidden = !box.childNodes.length;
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
      var okCount = cols.filter(function (c) { return /^(match|type_mismatch)$/i.test(c.status || ''); }).length;
      var badCount = cols.filter(function (c) { return !/^(match|type_mismatch|missing)$/i.test(c.status || ''); }).length;
      var chips = el('div', { class: 'chips' });
      cols.forEach(function (c) {
        var ok = isMatch(c.status);
        var missing = !ok && /^missing$/i.test(c.status || '');
        var typeOnly = !ok && /^type_mismatch$/i.test(c.status || '');
        var typeNote = typeOnly ? 'type differs (values equal)\n' : '';
        chips.appendChild(el('span', {
          class: 'chip' + (ok ? '' : (missing ? ' missing' : (typeOnly ? ' type' : ' bad'))),
          'data-testid': 'matrix-cell', 'data-status': ok ? 'MATCH' : (missing ? 'MISSING' : (typeOnly ? 'TYPE' : 'DIFF')), tabindex: '0',
          title: typeNote + 'source ' + (c.source_hash || '—') + '\ntarget ' + (c.target_hash || '—'),
          'data-tip': t.name + ' · ' + c.name + '\n' + typeNote + 'source ' + (c.source_hash || '—') + '\ntarget ' + (c.target_hash || '—'),
          'aria-label': c.name + (ok ? ' matches' : (missing ? ' was not compared' : (typeOnly ? ': type differs, values equal' : ' differs'))) + '. source hash ' + (c.source_hash || 'none') + ', target hash ' + (c.target_hash || 'none'),
          text: (ok ? '✓ ' : (missing ? '? ' : (typeOnly ? '≠ ' : '✗ '))) + c.name
        }));
      });
      body.appendChild(el('tr', { 'data-testid': 'matrix-row', 'data-name': t.name }, [
        el('td', { class: 'obj', text: t.name }),
        el('td', {}, [chips]),
        el('td', { class: badCount ? 'mismatch' : (okCount === cols.length ? '' : 'not-compared'), 'data-testid': 'matrix-count', text: okCount + '/' + cols.length })
      ]));
    });
    matrix.appendChild(body);
    var focusBox = document.getElementById('matrix-focus');
    matrix.addEventListener('focusin', function (e) {
      var tip = e.target.getAttribute('data-tip');
      if (!tip) return;
      focusBox.textContent = tip;
      focusBox.hidden = false;
    });
    matrix.addEventListener('focusout', function () { focusBox.hidden = true; });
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
      if (/^missing$/i.test(t.status || '')) {
        var why = t.diffs && typeof t.diffs === 'object' && t.diffs.reason ? t.diffs.reason : 'could not be read on one platform';
        box.appendChild(el('div', { class: 'diff missing', id: 'diff-' + slug(t.name), 'data-testid': 'diff', 'data-name': t.name }, [
          el('h3', { text: t.name }),
          el('ul', {}, [el('li', { text: 'Not compared: ' + why + '.' })])
        ]));
        return;
      }
      if (t.source_rows !== t.target_rows) {
        reasons.push('Row count differs: ' + fmt(t.source_rows) + ' in SQL Server vs ' + fmt(t.target_rows) + ' in Databricks.');
      }
      if (t.source_checksum !== t.target_checksum) reasons.push('Whole-object checksum differs.');
      var badCols = [], unhashed = [], typeCols = [];
      (t.columns || []).forEach(function (c) {
        if (!isMatch(c.status)) {
          (/^missing$/i.test(c.status || '') ? unhashed : /^type_mismatch$/i.test(c.status || '') ? typeCols : badCols).push(c.name);
        }
      });
      if (badCols.length) reasons.push('Columns with different values: ' + badCols.join(', ') + '.');
      if (typeCols.length) reasons.push('Columns whose type differs (values equal): ' + typeCols.join(', ') + '.');
      if (unhashed.length) reasons.push('Columns not compared (hash missing on one platform): ' + unhashed.join(', ') + '.');
      box.appendChild(el('div', { class: 'diff', id: 'diff-' + slug(t.name), 'data-testid': 'diff', 'data-name': t.name }, [
        el('h3', { text: t.name }),
        el('ul', {}, reasons.map(function (r) { return el('li', { text: r }); }))
      ].concat(renderDiffBody(t.diffs))));
    });
    document.getElementById('diff-section').hidden = bad.length === 0;
  }

  function renderFooter(data) {
    var runs = data.databricks_run_ids;
    if (runs == null && data.databricks && Array.isArray(data.databricks.runs)) {
      runs = data.databricks.runs.map(function (r) { return r.run_id; });
    }
    var runText;
    if (Array.isArray(runs)) runText = runs.length ? runs.join(', ') : '—';
    else if (runs && typeof runs === 'object') {
      runText = Object.keys(runs).map(function (k) { return k + ': ' + runs[k]; }).join(' · ') || '—';
    } else runText = runs == null ? '—' : String(runs);
    var footer = document.getElementById('footer');
    footer.textContent = '';
    [
      ['Databricks run IDs', runText, 'run-ids'],
      [data.commit_sha_source === 'report_checkout' ? 'Commit (report checkout)' : 'Commit', data.commit_sha || '—', 'commit'],
      ['Generated', data.generated_at || '—', 'generated'],
      ['Data', dataUrl, 'source']
    ].forEach(function (f) {
      footer.appendChild(el('div', {}, [el('strong', { text: f[0] + ': ' }), el('code', { 'data-testid': 'footer-' + f[2], text: f[1] })]));
    });
    footer.hidden = false;
  }

  if (!dataHref || dataHref.origin !== window.location.origin) {
    showError('Refusing to load ' + dataUrl + ': reconciliation results must be served from this dashboard\'s own origin.');
    document.body.setAttribute('data-ready', 'error');
    return;
  }

  fetch(dataHref.href, { cache: 'no-store' })
    .then(function (res) {
      if (!res.ok) throw new Error('Could not load ' + dataUrl + ' (HTTP ' + res.status + ').');
      return res.json().catch(function () { throw new Error(dataUrl + ' is not valid JSON.'); });
    })
    .then(function (data) {
      var tables = Array.isArray(data.tables) ? data.tables : [];
      if (!tables.length) throw new Error(dataUrl + ' contains no reconciled objects.');
      renderBanner(tables, data);
      renderExecution(data);
      renderRuns(data);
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
