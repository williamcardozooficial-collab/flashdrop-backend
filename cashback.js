// Cashback da loja: quando o pedido e ENTREGUE, o cliente (pelo celular) ganha
// X% do valor dos produtos de volta, pra usar como desconto nos produtos do
// proximo pedido nessa mesma loja. A loja arca. Nunca desconta a tele.
// O saldo vale N dias depois da ultima compra que gerou cashback.
// Só vale com o Atendente no WhatsApp (robô) ligado: sem robô não ganha nem usa (o saldo fica guardado).
// Pode ser em % (com teto opcional por pedido) ou valor fixo (R$) por pedido entregue.
module.exports = function ({ app, pool, tokenDe }) {
  const { roboLigado } = require('./robo_ligado')(pool);
  const ROBO_PAINEL = '🔒 O cashback só funciona com o Atendente no WhatsApp (robô) ligado. Ligue o robô na tela do 🤖 WhatsApp Bot.';
  async function criar() {
    const qs = [
      'ALTER TABLE users ADD COLUMN IF NOT EXISTS cashback_ativo BOOLEAN DEFAULT false',
      'ALTER TABLE users ADD COLUMN IF NOT EXISTS cashback_pct NUMERIC(5,2) DEFAULT 5',
      'ALTER TABLE users ADD COLUMN IF NOT EXISTS cashback_dias INTEGER DEFAULT 60',
      "ALTER TABLE users ADD COLUMN IF NOT EXISTS cashback_tipo VARCHAR(12) DEFAULT 'percentual'",
      'ALTER TABLE users ADD COLUMN IF NOT EXISTS cashback_valor NUMERIC(10,2)',
      'ALTER TABLE users ADD COLUMN IF NOT EXISTS cashback_max NUMERIC(10,2)',
      `CREATE TABLE IF NOT EXISTS cashback_saldo (loja_id INTEGER NOT NULL, tel8 VARCHAR(8) NOT NULL, telefone VARCHAR(30),
        saldo NUMERIC(10,2) DEFAULT 0, expira TIMESTAMPTZ, PRIMARY KEY (loja_id, tel8))`,
      `CREATE TABLE IF NOT EXISTS cashback_mov (id SERIAL PRIMARY KEY, loja_id INTEGER NOT NULL, tel8 VARCHAR(8) NOT NULL,
        order_id INTEGER, tipo VARCHAR(10) NOT NULL, valor NUMERIC(10,2) NOT NULL, created_at TIMESTAMPTZ DEFAULT NOW())`,
      'CREATE UNIQUE INDEX IF NOT EXISTS cashback_mov_un ON cashback_mov (order_id, tipo) WHERE order_id IS NOT NULL'
    ];
    for (const q of qs) { try { await pool.query(q); } catch (e) { console.error('[CASHBACK] banco:', e.message); } }
  }
  const pronto = criar();
  const r2 = (v) => Math.round((parseFloat(v) || 0) * 100) / 100;
  const tel8De = (t) => String(t || '').replace(/\D/g, '').slice(-8);
  async function lojaPor(ref, porUsername) {
    const q = porUsername ? "SELECT id, atend_ativo, cashback_ativo, cashback_pct, cashback_dias, cashback_tipo, cashback_valor, cashback_max FROM users WHERE role='loja' AND username=$1"
      : "SELECT id, atend_ativo, cashback_ativo, cashback_pct, cashback_dias, cashback_tipo, cashback_valor, cashback_max FROM users WHERE role='loja' AND (username=$1 OR id::text=$1)";
    return (await pool.query(q, [String(ref || '')])).rows[0] || null;
  }
  const cfg = (l) => ({ ativo: !!(l && l.cashback_ativo), tipo: (l && l.cashback_tipo) === 'valor' ? 'valor' : 'percentual', pct: parseFloat(l && l.cashback_pct) || 0,
    valor: parseFloat(l && l.cashback_valor) || 0, max: parseFloat(l && l.cashback_max) || 0, dias: parseInt(l && l.cashback_dias, 10) || 60, robo_ligado: !!(l && l.atend_ativo) });
  // Quanto o cliente ganha num pedido entregue (só nos produtos)
  function ganho(c, valorProdutos) {
    const v = Math.max(0, parseFloat(valorProdutos) || 0); if (v <= 0) return 0;
    let g = c.tipo === 'valor' ? c.valor : v * c.pct / 100;
    if (c.tipo === 'percentual' && c.max > 0) g = Math.min(g, c.max);
    return r2(Math.min(g, v));
  }
  const vale = (c) => c.ativo && c.robo_ligado && (c.tipo === 'valor' ? c.valor > 0 : c.pct > 0);

  async function saldoDe(lojaId, tel) {
    const t8 = tel8De(tel); if (t8.length < 8) return { saldo: 0, expira: null };
    const s = (await pool.query('SELECT saldo, expira FROM cashback_saldo WHERE loja_id=$1 AND tel8=$2', [lojaId, t8])).rows[0];
    if (!s || !s.expira || new Date(s.expira) < new Date()) return { saldo: 0, expira: null };
    return { saldo: r2(s.saldo), expira: s.expira };
  }
  // Quanto do saldo da pra usar num pedido (a loja precisa estar com cashback ligado)
  async function disponivel(lojaRef, tel) {
    await pronto;
    const l = await lojaPor(lojaRef); if (!l) return { ativo: false, saldo: 0 };
    const c = cfg(l); if (!c.robo_ligado) return { ativo: false, saldo: 0, robo_off: c.ativo };
    // Saldo (do cashback ou de prêmio de campanha) dá pra usar com o robô ligado, mesmo com o cashback normal desligado
    const s = await saldoDe(l.id, tel);
    if (!vale(c)) return s.saldo > 0 ? { ativo: true, da_cashback: false, saldo: s.saldo, expira: s.expira } : { ativo: false, saldo: 0 };
    return { ativo: true, da_cashback: true, tipo: c.tipo, pct: c.pct, valor: c.valor, max: c.max, saldo: s.saldo, expira: s.expira };
  }

  async function mover(lojaId, tel, valor, dias) {
    const t8 = tel8De(tel);
    const atual = await saldoDe(lojaId, tel);
    const novo = r2(Math.max(0, atual.saldo + valor));
    const novaExp = new Date(Date.now() + dias * 86400000);
    const expira = valor > 0 ? (atual.expira && new Date(atual.expira) > novaExp ? new Date(atual.expira) : novaExp) : (atual.expira || new Date());
    await pool.query(`INSERT INTO cashback_saldo (loja_id, tel8, telefone, saldo, expira) VALUES ($1,$2,$3,$4,$5)
      ON CONFLICT (loja_id, tel8) DO UPDATE SET saldo=EXCLUDED.saldo, expira=EXCLUDED.expira, telefone=EXCLUDED.telefone`, [lojaId, t8, String(tel || ''), novo, expira]);
  }

  // Pedido entregue: credita X% dos produtos (uma vez so por pedido)
  async function creditar(order) {
    try {
      await pronto;
      if (!order || tel8De(order.telefone_cliente).length < 8) return 0;
      if (!(/^cardapio/.test(String(order.plataforma || '')) || order.so_cardapio)) return 0; // só pedido do cardápio ou do robô
      const l = await lojaPor(order.loja_user, true); const c = cfg(l);
      if (!l || !vale(c)) return 0;
      const valor = ganho(c, order.valor_pedido);
      if (valor <= 0) return 0;
      const ins = await pool.query("INSERT INTO cashback_mov (loja_id, tel8, order_id, tipo, valor) VALUES ($1,$2,$3,'credito',$4) ON CONFLICT DO NOTHING RETURNING id",
        [l.id, tel8De(order.telefone_cliente), order.id, valor]);
      if (!ins.rows.length) return 0;
      await mover(l.id, order.telefone_cliente, valor, c.dias);
      return valor;
    } catch (e) { console.error('[CASHBACK] creditar:', e.message); return 0; }
  }

  // Pedido criado usando cashback: desconta do saldo (nunca mais que o saldo)
  async function usar(pedido, d) {
    try {
      await pronto;
      const pedidoV = r2(d && d.cashback_usado); if (pedidoV <= 0 || !pedido) return;
      if (!/^cardapio/.test(String(d.plataforma || ''))) return; // só pedido do cardápio ou do robô
      const l = await lojaPor(pedido.loja_user, true); if (!l || !cfg(l).robo_ligado) return;
      const s = await saldoDe(l.id, pedido.telefone_cliente);
      const valor = r2(Math.min(pedidoV, s.saldo)); if (valor <= 0) return;
      const ins = await pool.query("INSERT INTO cashback_mov (loja_id, tel8, order_id, tipo, valor) VALUES ($1,$2,$3,'uso',$4) ON CONFLICT DO NOTHING RETURNING id",
        [l.id, tel8De(pedido.telefone_cliente), pedido.id, valor]);
      if (!ins.rows.length) return;
      await mover(l.id, pedido.telefone_cliente, -valor, 0);
      if (valor < pedidoV) console.log('[CASHBACK] pedido #' + pedido.id + ' pediu R$ ' + pedidoV + ' de cashback mas o saldo era R$ ' + s.saldo);
    } catch (e) { console.error('[CASHBACK] usar:', e.message); }
  }

  // Pedido cancelado/retornado: devolve o cashback que tinha sido usado
  async function estornar(order) {
    try {
      await pronto;
      if (!order) return;
      const u = (await pool.query("SELECT loja_id, valor FROM cashback_mov WHERE order_id=$1 AND tipo='uso'", [order.id])).rows[0]; if (!u) return;
      const ins = await pool.query("INSERT INTO cashback_mov (loja_id, tel8, order_id, tipo, valor) VALUES ($1,$2,$3,'estorno',$4) ON CONFLICT DO NOTHING RETURNING id",
        [u.loja_id, tel8De(order.telefone_cliente), order.id, u.valor]);
      if (!ins.rows.length) return;
      const l = (await pool.query('SELECT cashback_dias FROM users WHERE id=$1', [u.loja_id])).rows[0];
      await mover(u.loja_id, order.telefone_cliente, r2(u.valor), parseInt(l && l.cashback_dias, 10) || 60);
    } catch (e) { console.error('[CASHBACK] estornar:', e.message); }
  }

  app.get('/loja-cashback', async (req, res) => {
    const lj = tokenDe(req, 'loja'); if (!lj) return res.status(401).json({ error: 'Entre de novo na loja.' });
    try {
      await pronto;
      const l = (await pool.query('SELECT id, atend_ativo, cashback_ativo, cashback_pct, cashback_dias, cashback_tipo, cashback_valor, cashback_max FROM users WHERE id=$1', [lj.id])).rows[0];
      const st = (await pool.query("SELECT COUNT(*)::int AS clientes, COALESCE(SUM(saldo),0) AS saldo FROM cashback_saldo WHERE loja_id=$1 AND saldo > 0 AND expira > NOW()", [lj.id])).rows[0];
      const mv = (await pool.query("SELECT COALESCE(SUM(valor) FILTER (WHERE tipo='credito'),0) AS dado, COALESCE(SUM(valor) FILTER (WHERE tipo='uso'),0) - COALESCE(SUM(valor) FILTER (WHERE tipo='estorno'),0) AS usado FROM cashback_mov WHERE loja_id=$1 AND created_at > NOW() - interval '30 days'", [lj.id])).rows[0];
      res.json(Object.assign(cfg(l), { clientes_com_saldo: st.clientes, saldo_em_aberto: r2(st.saldo), dado_30d: r2(mv.dado), usado_30d: r2(mv.usado) }));
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.post('/loja-cashback', async (req, res) => {
    const lj = tokenDe(req, 'loja'); if (!lj) return res.status(401).json({ error: 'Entre de novo na loja.' });
    const b = req.body || {};
    const tipo = b.tipo === 'valor' ? 'valor' : 'percentual';
    const pct = r2(b.pct), valor = r2(b.valor), max = r2(b.max), dias = parseInt(b.dias, 10);
    if (b.ativo && !(await roboLigado(lj.id))) return res.status(403).json({ error: ROBO_PAINEL, robo_off: true });
    if (b.ativo && tipo === 'percentual' && (!(pct >= 1) || pct > 50)) return res.status(400).json({ error: 'O cashback em % tem que ser de 1% a 50%.' });
    if (b.ativo && tipo === 'valor' && (!(valor > 0) || valor > 1000)) return res.status(400).json({ error: 'Coloque o valor do cashback por pedido (R$).' });
    if (b.ativo && (!(dias >= 7) || dias > 365)) return res.status(400).json({ error: 'A validade tem que ser de 7 a 365 dias.' });
    try {
      await pronto;
      await pool.query('UPDATE users SET cashback_ativo=$2, cashback_tipo=$3, cashback_pct=COALESCE($4, cashback_pct), cashback_valor=COALESCE($5, cashback_valor), cashback_max=$6, cashback_dias=COALESCE($7, cashback_dias) WHERE id=$1',
        [lj.id, !!b.ativo, tipo, pct >= 1 ? pct : null, valor > 0 ? valor : null, tipo === 'percentual' && max > 0 ? max : null, dias >= 7 ? dias : null]);
      res.json({ ok: true });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  // Publico: o cardapio pergunta o saldo do cliente
  app.post('/cashback/saldo', async (req, res) => {
    const b = req.body || {};
    try { res.json(await disponivel(b.loja_id, b.telefone)); }
    catch (e) { res.json({ ativo: false, saldo: 0 }); }
  });

  // Prêmio de campanha: credita um valor que vale 'dias' (uma vez por pedido). Vale mesmo com o cashback normal desligado.
  async function creditarExtra(lojaId, tel, valor, dias, orderId) {
    await pronto;
    valor = r2(valor); if (valor <= 0 || tel8De(tel).length < 8) return 0;
    const ins = await pool.query("INSERT INTO cashback_mov (loja_id, tel8, order_id, tipo, valor) VALUES ($1,$2,$3,'campanha',$4) ON CONFLICT DO NOTHING RETURNING id", [lojaId, tel8De(tel), orderId || null, valor]);
    if (!ins.rows.length) return 0;
    await mover(lojaId, tel, valor, dias);
    return valor;
  }

  return { pronto, disponivel, creditar, usar, estornar, creditarExtra };
};
