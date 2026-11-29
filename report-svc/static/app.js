(function () {
  const keyInput = document.getElementById('key');
  const filter = document.getElementById('filter');
  const rowsEl = document.getElementById('rows');
  const cardsEl = document.getElementById('cards');
  const historyEl = document.getElementById('history');
  keyInput.value = localStorage.getItem('pipeline-key') || '';
  keyInput.addEventListener('change', () => {
    localStorage.setItem('pipeline-key', keyInput.value);
    load();
  });
  filter.addEventListener('input', load);

  async function get(path) {
    const headers = {};
    if (keyInput.value) headers['X-Pipeline-Key'] = keyInput.value;
    const response = await fetch(path, { headers });
    if (!response.ok) throw new Error('HTTP ' + response.status);
    return response.json();
  }

  function el(tag, text, className) {
    const node = document.createElement(tag);
    if (text !== undefined && text !== null) node.textContent = String(text);
    if (className) node.className = className;
    return node;
  }

  function renderCards(summary) {
    cardsEl.replaceChildren();
    const values = [
      ['Students', summary.students], ['Scores', summary.total_scores],
      ['Average', summary.average_score],
      ['High + critical', (summary.by_level.high || 0) + (summary.by_level.critical || 0)],
    ];
    values.forEach(([label, value]) => {
      const card = el('div', null, 'card');
      card.append(el('span', label), el('b', value));
      cardsEl.append(card);
    });
  }

  async function load() {
    try {
      renderCards(await get('/risk/summary'));
      const scores = await get('/risk/latest?limit=100');
      const term = filter.value.trim().toLowerCase();
      const filtered = term ? scores.filter(s => String(s.student_id).toLowerCase().includes(term)) : scores;
      rowsEl.replaceChildren();
      filtered.forEach(score => {
        const tr = el('tr');
        tr.dataset.id = String(score.student_id);
        tr.append(el('td', score.student_id));
        const scoreCell = el('td');
        const meter = el('div', null, 'meter');
        const fill = el('i');
        const pct = Number(score.score) || 0;
        fill.style.width = Math.max(0, Math.min(100, pct)) + '%';
        meter.append(fill);
        scoreCell.append(meter, document.createTextNode(String(score.score)));
        tr.append(scoreCell, el('td', score.level, 'pill ' + String(score.level).replace(/[^a-z]/g, '')),
          el('td', score.model_version), el('td', new Date(score.scored_at).toLocaleString()));
        tr.addEventListener('click', async () => {
          const history = await get('/risk/history/' + encodeURIComponent(tr.dataset.id));
          historyEl.textContent = history.map(h =>
            new Date(h.scored_at).toLocaleString() + ' — ' + h.score + ' ' + h.level).join('  ·  ');
        });
        rowsEl.append(tr);
      });
    } catch (error) {
      historyEl.textContent = 'Unable to load data: ' + error.message;
    }
  }
  load();
})();
