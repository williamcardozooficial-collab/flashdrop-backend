'use strict';
// ===== PEDIDO MINIMO E QUANTIDADE MINIMA =====
// Pedido minimo (users.pedido_minimo, R$): a soma dos produtos (antes do desconto da promocao, sem a tele) tem que
// chegar nesse valor. Vale pra todos os pedidos do cardapio e do robo atendente da loja.
// Quantidade minima (produtos.qtd_min): produto vendido em quantidade (ex.: mini pastel, minimo 50). Por padrao nenhum
// produto tem. Esse produto entra no carrinho como UMA linha com qtd (preco unitario x qtd) e sem observacao.
module.exports = function instalarMinimos(ctx) {
  const { app, pool, tokenDe } = ctx;
  const MAX_QTD = 100000;
  const h = (fn) => async (req, res) => { try { await fn(req, res); } catch (e) { if (!e.status) console.error('[MINIMOS]', e.message); if (!res.headersSent) res.status(e.status || 500).json({ error: e.status ? e.message : 'Erro no pedido mínimo.' }); } };
  const erro = (m, s) => { const e = new Error(m); e.status = s || 400; return e; };
  const reais = (v) => 'R$ ' + (Math.round((parseFloat(v) || 0) * 100) / 100).toFixed(2).replace('.', ',');

  const pronto = (async () => {
    const qs = [
      'ALTER TABLE users ADD COLUMN IF NOT EXISTS pedido_minimo DECIMAL DEFAULT 0',
      'ALTER TABLE produtos ADD COLUMN IF NOT EXISTS qtd_min INTEGER'
    ];
    for (const q of qs) { try { await pool.query(q); } catch (e) { console.error('[MINIMOS] coluna:', e.message); } }
  })();

  async function lojaPor(ref) {
    const r = await pool.query("SELECT id, username, pedido_minimo FROM users WHERE role='loja' AND (username=$1 OR id::text=$1)", [String(ref || '')]);
    return r.rows[0] || null;
  }
  const minimoDe = (l) => Math.max(0, parseFloat(l && l.pedido_minimo) || 0);

  // ---------- publico (cardapio) ----------
  app.get('/minimos/estado', h(async (req, res) => {
    await pronto;
    const l = await lojaPor(req.query.loja_id);
    if (!l) return res.json({ pedido_minimo: 0, produtos: {} });
    const pr = await pool.query('SELECT id, qtd_min FROM produtos WHERE loja_id=$1 AND qtd_min > 1', [l.id]);
    const prods = {}; pr.rows.forEach((x) => { prods[x.id] = parseInt(x.qtd_min, 10); });
    res.json({ pedido_minimo: minimoDe(l), produtos: prods });
  }));

  // ---------- loja ----------
  function lojaDoToken(req) { const lj = tokenDe(req, 'loja'); if (!lj) throw erro('Faça login de novo na loja.', 401); return lj; }
  app.post('/minimos/config', h(async (req, res) => {
    await pronto; const lj = lojaDoToken(req);
    const v = Math.max(0, Math.min(100000, Math.round((parseFloat(String((req.body || {}).pedido_minimo || 0).replace(',', '.')) || 0) * 100) / 100));
    const r = await pool.query('UPDATE users SET pedido_minimo=$2 WHERE id=$1 RETURNING pedido_minimo', [lj.id, v]);
    res.json({ ok: true, pedido_minimo: minimoDe(r.rows[0]) });
  }));
  app.post('/minimos/produto/:id', h(async (req, res) => {
    await pronto; const lj = lojaDoToken(req); const v = (req.body || {}).qtd_min;
    let q = v === null || v === '' || v === undefined ? null : Math.min(MAX_QTD, parseInt(v, 10) || 0);
    if (q !== null && q <= 1) q = null; // 0 ou 1 = sem quantidade minima
    const r = await pool.query('UPDATE produtos SET qtd_min=$3 WHERE id=$1 AND loja_id=$2 RETURNING id, qtd_min', [parseInt(req.params.id, 10) || 0, lj.id, q]);
    if (!r.rows.length) throw erro('Produto não encontrado.', 404);
    res.json({ ok: true, qtd_min: r.rows[0].qtd_min });
  }));

  // Quantas unidades de cada produto: produtos_qtd {id: qtd}; sem ele (pagina antiga), conta as vezes que o id aparece
  function qtdsDe(d) {
    const out = {};
    if (d.produtos_qtd && typeof d.produtos_qtd === 'object') {
      Object.keys(d.produtos_qtd).forEach((k) => { const id = parseInt(k, 10); const q = parseInt(d.produtos_qtd[k], 10) || 0; if (id > 0 && q > 0) out[id] = (out[id] || 0) + q; });
      return out;
    }
    (d.produtos_ids || []).forEach((x) => { const id = parseInt(x, 10); if (id > 0) out[id] = (out[id] || 0) + 1; });
    return out;
  }

  // Confere tudo (usado pelo POST /orders e pelo robo). Devolve a mensagem de erro, ou null se esta ok.
  async function conferir(lojaRef, subtotal, qtds) {
    await pronto;
    const l = await lojaPor(lojaRef); if (!l) return null;
    const ids = Object.keys(qtds || {}).map((x) => parseInt(x, 10)).filter((x) => x > 0);
    if (ids.length) {
      const r = await pool.query('SELECT id, nome, qtd_min FROM produtos WHERE loja_id=$1 AND id = ANY($2::int[]) AND qtd_min > 1', [l.id, ids]);
      for (const p of r.rows) { if ((qtds[p.id] || 0) < p.qtd_min) return 'O produto ' + p.nome + ' tem pedido mínimo de ' + p.qtd_min + ' unidades.'; }
    }
    const min = minimoDe(l);
    if (min > 0 && (parseFloat(subtotal) || 0) + 0.005 < min) return 'O pedido mínimo da loja é ' + reais(min) + ' em produtos. Faltam ' + reais(min - (parseFloat(subtotal) || 0)) + '.';
    return null;
  }

  // ---------- criacao do pedido ----------
  // Chamado no comeco do POST /orders (cardapio e robo). Devolve true quando ja respondeu (erro).
  async function antesDoPost(req, res) {
    const d = req.body || {};
    if (d.plataforma !== 'cardapio' || !d.loja_user) return false;
    try {
      // Soma dos produtos antes do desconto da promocao (o cliente escolheu esses produtos; a promocao e da loja)
      const sub = (parseFloat(d.valor_pedido) || 0) + (parseFloat(d.desconto_promocao) || 0);
      const msg = await conferir(d.loja_user, sub, qtdsDe(d));
      if (msg) { res.status(400).json({ error: msg, minimo: true }); return true; }
    } catch (e) { console.error('[MINIMOS] conferir:', e.message); }
    return false;
  }

  return { antesDoPost, conferir, minimoDe, lojaPor, pronto, reais };
};
