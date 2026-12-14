// Carrinho abandonado (SO COM O ROBO ATENDENTE LIGADO): o cardapio guarda o carrinho quando o
// cliente ja digitou o celular e nao finalizou. Depois de 30 min o robo da loja manda no WhatsApp
// o que ficou no carrinho e, se o cliente quiser, continua o pedido por la (atendente_whatsapp.js).
// Quando sai um pedido com o mesmo celular: se o robo ja tinha avisado, marca "virou pedido"; senao apaga.
// Sem o robo: nao guarda nada e o painel so mostra as instrucoes.
module.exports = function ({ app, pool, tokenDe }) {
  const { roboLigado } = require('./robo_ligado')(pool);
  const MIN_ESPERA = 30;       // minutos sem finalizar pra contar como abandonado
  const HORAS_MOSTRA = 72;     // aparece no painel por ate 3 dias
  const DIAS_APAGA = 7;        // apaga do banco depois de 7 dias
  async function criar() {
    try {
      await pool.query(`CREATE TABLE IF NOT EXISTS carrinhos_abandonados (id SERIAL PRIMARY KEY, loja_id INTEGER NOT NULL, tel8 VARCHAR(8) NOT NULL,
        telefone VARCHAR(30), nome VARCHAR(120), itens JSONB, total NUMERIC(10,2) DEFAULT 0, atualizado TIMESTAMPTZ DEFAULT NOW(), chamado_em TIMESTAMPTZ)`);
      await pool.query('CREATE UNIQUE INDEX IF NOT EXISTS carrinhos_abandonados_un ON carrinhos_abandonados (loja_id, tel8)');
      await pool.query('ALTER TABLE carrinhos_abandonados ADD COLUMN IF NOT EXISTS aviso_em TIMESTAMPTZ');
      await pool.query('ALTER TABLE carrinhos_abandonados ADD COLUMN IF NOT EXISTS pedido_id INTEGER');
    } catch (e) { console.error('[CARRINHO] banco:', e.message); }
  }
  const pronto = criar();
  const so = (t) => String(t || '').replace(/\D/g, '');
  const tel8De = (t) => so(t).slice(-8);
  async function lojaPor(ref) {
    const r = await pool.query("SELECT id FROM users WHERE role='loja' AND (username=$1 OR id::text=$1)", [String(ref || '')]);
    return r.rows[0] || null;
  }

  // Publico: o cardapio manda o carrinho (com celular) enquanto o cliente preenche
  app.post('/carrinho-rascunho', async (req, res) => {
    const b = req.body || {};
    try {
      await pronto;
      const tel = so(b.telefone);
      if (tel.length < 10 || tel.length > 13) return res.json({ ok: false });
      const l = await lojaPor(b.loja_id); if (!l) return res.json({ ok: false });
      if (!(await roboLigado(l.id))) return res.json({ ok: false }); // sem robo nao guarda
      const itens = (Array.isArray(b.itens) ? b.itens : []).slice(0, 50).map((i) => ({
        id: parseInt(i.id, 10) || null, nome: String(i.nome || '').slice(0, 120), qtd: Math.max(1, Math.min(999, parseInt(i.qtd, 10) || 1)), preco: Math.max(0, parseFloat(i.preco) || 0),
        adicionais: (Array.isArray(i.adicionais) ? i.adicionais : []).slice(0, 15).map((a) => String(a || '').slice(0, 120)), obs: String(i.obs || '').slice(0, 200) }));
      if (!itens.length) { await pool.query('DELETE FROM carrinhos_abandonados WHERE loja_id=$1 AND tel8=$2 AND pedido_id IS NULL', [l.id, tel8De(tel)]); return res.json({ ok: true }); }
      const total = Math.round(itens.reduce((s, i) => s + i.preco * i.qtd, 0) * 100) / 100;
      const qtd = (await pool.query('SELECT COUNT(*)::int AS n FROM carrinhos_abandonados WHERE loja_id=$1', [l.id])).rows[0].n;
      if (qtd > 500) await pool.query('DELETE FROM carrinhos_abandonados WHERE id IN (SELECT id FROM carrinhos_abandonados WHERE loja_id=$1 ORDER BY atualizado ASC LIMIT 50)', [l.id]);
      await pool.query(`INSERT INTO carrinhos_abandonados (loja_id, tel8, telefone, nome, itens, total, atualizado, chamado_em) VALUES ($1,$2,$3,$4,$5,$6,NOW(),NULL)
        ON CONFLICT (loja_id, tel8) DO UPDATE SET telefone=EXCLUDED.telefone, nome=EXCLUDED.nome, itens=EXCLUDED.itens, total=EXCLUDED.total, atualizado=NOW(), chamado_em=NULL, aviso_em=NULL, pedido_id=NULL`,
        [l.id, tel8De(tel), tel, String(b.nome || '').trim().slice(0, 120) || null, JSON.stringify(itens), total]);
      res.json({ ok: true });
    } catch (e) { res.json({ ok: false }); }
  });

  app.get('/loja-carrinhos', async (req, res) => {
    const lj = tokenDe(req, 'loja'); if (!lj) return res.status(401).json({ error: 'Entre de novo na loja.' });
    try {
      await pronto;
      await pool.query("DELETE FROM carrinhos_abandonados WHERE atualizado < NOW() - ($1 || ' days')::interval", [String(DIAS_APAGA)]);
      const robo = await roboLigado(lj.id);
      if (!robo) return res.json({ robo_ligado: false, carrinhos: [] });
      const r = await pool.query(`SELECT id, telefone, nome, itens, total, atualizado, aviso_em, pedido_id FROM carrinhos_abandonados
        WHERE loja_id=$1 AND atualizado < NOW() - ($2 || ' minutes')::interval AND atualizado > NOW() - ($3 || ' hours')::interval ORDER BY atualizado DESC LIMIT 100`,
        [lj.id, String(MIN_ESPERA), String(HORAS_MOSTRA)]);
      res.json({ robo_ligado: true, carrinhos: r.rows });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.delete('/loja-carrinhos/:id', async (req, res) => {
    const lj = tokenDe(req, 'loja'); if (!lj) return res.status(401).json({ error: 'Entre de novo na loja.' });
    try { await pool.query('DELETE FROM carrinhos_abandonados WHERE id=$1 AND loja_id=$2', [req.params.id, lj.id]); res.json({ ok: true }); }
    catch (e) { res.status(500).json({ error: e.message }); }
  });

  // Saiu pedido: tira o carrinho desse celular
  async function pedidoFeito(pedido) {
    try {
      const t8 = tel8De(pedido && pedido.telefone_cliente); if (t8.length < 8) return;
      const lojaQ = "loja_id IN (SELECT id FROM users WHERE username=$1)";
      // Robo ja tinha avisado: fica marcado que virou pedido (a loja ve o resultado); senao some
      await pool.query("UPDATE carrinhos_abandonados SET pedido_id=$3 WHERE tel8=$2 AND " + lojaQ + " AND aviso_em IS NOT NULL AND pedido_id IS NULL", [String(pedido.loja_user || ''), t8, pedido.id]);
      await pool.query("DELETE FROM carrinhos_abandonados WHERE tel8=$2 AND " + lojaQ + " AND aviso_em IS NULL", [String(pedido.loja_user || ''), t8]);
    } catch (e) { console.error('[CARRINHO] limpar:', e.message); }
  }

  return { pronto, pedidoFeito, MIN_ESPERA };
};
