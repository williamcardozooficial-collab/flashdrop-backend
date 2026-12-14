// Sugestao no carrinho do cardapio online (ex: "Que tal uma bebida?").
// A loja escolhe a categoria (ou ate 9 produtos) e o texto. O cardapio mostra
// os produtos dentro do carrinho, com botao de adicionar, enquanto o cliente
// ainda nao pegou nenhum deles. Independente do robo atendente do WhatsApp.
module.exports = function ({ app, pool, tokenDe }) {
  async function criar() {
    const qs = [
      'ALTER TABLE users ADD COLUMN IF NOT EXISTS card_sug_ativo BOOLEAN DEFAULT false',
      'ALTER TABLE users ADD COLUMN IF NOT EXISTS card_sug_cat VARCHAR(120)',
      'ALTER TABLE users ADD COLUMN IF NOT EXISTS card_sug_prods TEXT',
      'ALTER TABLE users ADD COLUMN IF NOT EXISTS card_sug_texto VARCHAR(200)'
    ];
    for (const q of qs) { try { await pool.query(q); } catch (e) { console.error('[SUGESTAO] banco:', e.message); } }
  }
  const pronto = criar();
  const ids = (s) => String(s || '').split(',').map((x) => parseInt(x, 10)).filter((x) => x > 0).slice(0, 9);
  const saida = (u) => ({ ativo: !!u.card_sug_ativo, categoria: u.card_sug_cat || '', produtos: ids(u.card_sug_prods), texto: u.card_sug_texto || '' });
  const COLS = 'id, card_sug_ativo, card_sug_cat, card_sug_prods, card_sug_texto';

  app.get('/loja-sugestao', async (req, res) => {
    const lj = tokenDe(req, 'loja'); if (!lj) return res.status(401).json({ error: 'Entre de novo na loja.' });
    try { await pronto; const r = await pool.query('SELECT ' + COLS + ' FROM users WHERE id=$1', [lj.id]); res.json(r.rows[0] ? saida(r.rows[0]) : saida({})); }
    catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.post('/loja-sugestao', async (req, res) => {
    const lj = tokenDe(req, 'loja'); if (!lj) return res.status(401).json({ error: 'Entre de novo na loja.' });
    const b = req.body || {};
    const lista = (Array.isArray(b.produtos) ? b.produtos : []).map((x) => parseInt(x, 10)).filter((x) => x > 0);
    if (lista.length > 9) return res.status(400).json({ error: 'Marque no máximo 9 produtos.' });
    const cat = String(b.categoria || '').trim().slice(0, 120);
    if (b.ativo && !cat && !lista.length) return res.status(400).json({ error: 'Escolha a categoria (ou os produtos) pra sugerir.' });
    try {
      await pronto;
      const r = await pool.query('UPDATE users SET card_sug_ativo=$2, card_sug_cat=$3, card_sug_prods=$4, card_sug_texto=$5 WHERE id=$1 RETURNING ' + COLS,
        [lj.id, !!b.ativo, cat || null, lista.join(',') || null, String(b.texto || '').trim().slice(0, 200) || null]);
      res.json(saida(r.rows[0] || {}));
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  // Publico: o cardapio pergunta o que sugerir
  app.get('/cardapio-sugestao', async (req, res) => {
    try {
      await pronto;
      const r = await pool.query("SELECT " + COLS + " FROM users WHERE role='loja' AND (username=$1 OR id::text=$1)", [String(req.query.loja_id || '')]);
      const u = r.rows[0];
      if (!u || !u.card_sug_ativo) return res.json({ ativo: false });
      res.json(saida(u));
    } catch (e) { res.json({ ativo: false }); }
  });

  return { pronto };
};
