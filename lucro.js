// Relatorio de lucro da loja: a loja informa o custo de cada produto (fica numa
// tabela separada, NUNCA aparece no cardapio publico). Cada pedido novo guarda o
// custo dos produtos daquele momento. O relatorio soma os pedidos entregues.
module.exports = function ({ app, pool, tokenDe }) {
  async function criar() {
    const qs = [
      'CREATE TABLE IF NOT EXISTS produtos_custo (produto_id INTEGER PRIMARY KEY, loja_id INTEGER NOT NULL, custo NUMERIC(10,2) NOT NULL, atualizado TIMESTAMPTZ DEFAULT NOW())',
      'ALTER TABLE orders ADD COLUMN IF NOT EXISTS custo_produtos NUMERIC(10,2)',
      'ALTER TABLE orders ADD COLUMN IF NOT EXISTS custo_incompleto BOOLEAN'
    ];
    for (const q of qs) { try { await pool.query(q); } catch (e) { console.error('[LUCRO] banco:', e.message); } }
  }
  const pronto = criar();
  const r2 = (v) => Math.round((parseFloat(v) || 0) * 100) / 100;
  const dataOk = (s) => /^\d{4}-\d{2}-\d{2}$/.test(String(s || ''));

  function qtdsDe(d) {
    const out = {};
    const add = (id, q) => { id = parseInt(id, 10); q = parseInt(q, 10) || 0; if (id > 0 && q > 0) out[id] = (out[id] || 0) + q; };
    if (Array.isArray(d.produtos_itens) && d.produtos_itens.length) { d.produtos_itens.forEach((i) => add(i && i.id, i && i.qtd)); return out; }
    if (d.produtos_qtd && typeof d.produtos_qtd === 'object') { Object.keys(d.produtos_qtd).forEach((k) => add(k, d.produtos_qtd[k])); return out; }
    (d.produtos_ids || []).forEach((x) => add(x, 1));
    return out;
  }

  // Pedido novo: grava o custo dos produtos (se a loja cadastrou custos)
  async function registrarCusto(pedido, d) {
    try {
      await pronto;
      const q = qtdsDe(d || {}); const ids = Object.keys(q).map(Number); if (!ids.length || !pedido) return;
      const l = (await pool.query("SELECT id FROM users WHERE username=$1 AND role='loja'", [pedido.loja_user])).rows[0]; if (!l) return;
      const cs = (await pool.query('SELECT produto_id, custo FROM produtos_custo WHERE loja_id=$1 AND produto_id = ANY($2::int[])', [l.id, ids])).rows;
      if (!cs.length) return; // loja nao usa custos
      const mapa = {}; cs.forEach((c) => { mapa[c.produto_id] = parseFloat(c.custo); });
      let total = 0, falta = false;
      ids.forEach((id) => { if (mapa[id] === undefined) falta = true; else total += mapa[id] * q[id]; });
      await pool.query('UPDATE orders SET custo_produtos=$1, custo_incompleto=$2 WHERE id=$3', [r2(total), falta, pedido.id]);
    } catch (e) { console.error('[LUCRO] custo do pedido:', e.message); }
  }

  app.get('/loja-custos', async (req, res) => {
    const lj = tokenDe(req, 'loja'); if (!lj) return res.status(401).json({ error: 'Entre de novo na loja.' });
    try {
      await pronto;
      const r = await pool.query('SELECT produto_id, custo FROM produtos_custo WHERE loja_id=$1', [lj.id]);
      const out = {}; r.rows.forEach((x) => { out[x.produto_id] = r2(x.custo); }); res.json(out);
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.post('/loja-custos', async (req, res) => {
    const lj = tokenDe(req, 'loja'); if (!lj) return res.status(401).json({ error: 'Entre de novo na loja.' });
    const c = (req.body && req.body.custos) || {};
    try {
      await pronto;
      const meus = new Set((await pool.query('SELECT id FROM produtos WHERE loja_id=$1', [lj.id])).rows.map((x) => x.id));
      let salvos = 0;
      for (const k of Object.keys(c)) {
        const id = parseInt(k, 10); if (!meus.has(id)) continue;
        const v = c[k];
        if (v === '' || v === null || v === undefined) { await pool.query('DELETE FROM produtos_custo WHERE produto_id=$1 AND loja_id=$2', [id, lj.id]); continue; }
        const n = r2(String(v).replace(',', '.')); if (!(n >= 0) || n > 100000) continue;
        await pool.query(`INSERT INTO produtos_custo (produto_id, loja_id, custo, atualizado) VALUES ($1,$2,$3,NOW())
          ON CONFLICT (produto_id) DO UPDATE SET custo=EXCLUDED.custo, atualizado=NOW() WHERE produtos_custo.loja_id=EXCLUDED.loja_id`, [id, lj.id, n]);
        salvos++;
      }
      res.json({ ok: true, salvos });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  // Relatorio: pedidos ENTREGUES no periodo (datas de Sao Paulo)
  app.get('/loja-lucro', async (req, res) => {
    const lj = tokenDe(req, 'loja'); if (!lj) return res.status(401).json({ error: 'Entre de novo na loja.' });
    const de = req.query.de, ate = req.query.ate;
    if (!dataOk(de) || !dataOk(ate)) return res.status(400).json({ error: 'Escolha as datas.' });
    try {
      await pronto;
      const u = (await pool.query('SELECT username FROM users WHERE id=$1', [lj.id])).rows[0]; if (!u) return res.status(404).json({ error: 'Loja não encontrada.' });
      const r = (await pool.query(`SELECT COUNT(*)::int AS pedidos,
          COALESCE(SUM(valor_pedido),0) AS recebido, COALESCE(SUM(desconto_promocao),0) AS descontos,
          COUNT(*) FILTER (WHERE custo_produtos IS NOT NULL)::int AS com_custo,
          COUNT(*) FILTER (WHERE custo_incompleto)::int AS custo_incompleto,
          COALESCE(SUM(valor_pedido) FILTER (WHERE custo_produtos IS NOT NULL),0) AS recebido_com_custo,
          COALESCE(SUM(custo_produtos),0) AS custo
        FROM orders WHERE loja_user=$1 AND status='entregue'
          AND ((created_at AT TIME ZONE 'UTC') AT TIME ZONE 'America/Sao_Paulo')::date BETWEEN $2::date AND $3::date`, [u.username, de, ate])).rows[0];
      const recebido = r2(r.recebido), descontos = r2(r.descontos), custo = r2(r.custo), recCusto = r2(r.recebido_com_custo);
      const lucro = r2(recCusto - custo);
      res.json({ de, ate, pedidos: r.pedidos, vendas: r2(recebido + descontos), descontos, recebido,
        pedidos_com_custo: r.com_custo, pedidos_sem_custo: r.pedidos - r.com_custo, pedidos_custo_incompleto: r.custo_incompleto,
        recebido_com_custo: recCusto, custo, lucro, margem: recCusto > 0 ? Math.round(lucro / recCusto * 1000) / 10 : null });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  return { pronto, registrarCusto };
};
