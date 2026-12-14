'use strict';
// ===== CUPONS DE DESCONTO DA LOJA =====
// A loja cria códigos (ex.: BRISA10): valor fixo (R$) ou %, pedido mínimo, validade, limite de uso no total e por cliente.
// REGRA DO DONO: o Flash Drop NÃO tem frete grátis. O cupom é desconto SÓ nos produtos (a loja arca); a tele é sempre cheia.
// Cupom não acumula com a promoção da loja: o cliente fica com o MAIOR desconto (um ou outro).
// O uso só conta quando o pedido é criado (POST /orders com cupom_codigo); o servidor confere o cupom de novo nessa hora.
module.exports = function instalarCupons(ctx) {
  const { app, pool, tokenDe } = ctx;
  const { roboLigado, MSG_ROBO_OFF } = require('./robo_ligado')(pool); // cupom só vale com o robô atendente ligado
  const pronto = (async () => {
    const qs = [
      `CREATE TABLE IF NOT EXISTS cupons_loja (id SERIAL PRIMARY KEY, loja_id INTEGER NOT NULL, codigo VARCHAR(30) NOT NULL,
         tipo VARCHAR(12) NOT NULL DEFAULT 'valor', valor DECIMAL NOT NULL DEFAULT 0, pedido_minimo DECIMAL DEFAULT 0,
         validade DATE, limite_total INTEGER, limite_por_cliente INTEGER DEFAULT 1, usos INTEGER DEFAULT 0,
         ativo BOOLEAN DEFAULT true, created_at TIMESTAMP DEFAULT NOW())`,
      'CREATE UNIQUE INDEX IF NOT EXISTS cupons_loja_codigo ON cupons_loja (loja_id, UPPER(codigo))',
      `CREATE TABLE IF NOT EXISTS cupons_uso (id SERIAL PRIMARY KEY, cupom_id INTEGER NOT NULL, loja_id INTEGER NOT NULL,
         order_id INTEGER, telefone VARCHAR(20), desconto DECIMAL DEFAULT 0, created_at TIMESTAMP DEFAULT NOW())`,
      'ALTER TABLE orders ADD COLUMN IF NOT EXISTS cupom_codigo VARCHAR(30)',
      'ALTER TABLE cupons_loja ADD COLUMN IF NOT EXISTS desconto_maximo DECIMAL',
      // Cupom pessoal (prêmio da campanha "Compre e ganhe", mandado pelo robô): só o celular dono usa, uma vez
      'ALTER TABLE cupons_loja ADD COLUMN IF NOT EXISTS telefone_dono VARCHAR(8)',
      'ALTER TABLE cupons_loja ADD COLUMN IF NOT EXISTS campanha_id INTEGER'
    ];
    for (const q of qs) { try { await pool.query(q); } catch (e) { console.error('[CUPOM] tabela:', e.message); } }
  })();

  const r2 = (v) => Math.round((parseFloat(v) || 0) * 100) / 100;
  const limparCodigo = (c) => String(c || '').toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 30);
  const fim8 = (t) => String(t || '').replace(/\D/g, '').slice(-8);
  const hojeSP = () => new Date(Date.now() - 3 * 3600000).toISOString().slice(0, 10);
  const reais = (v) => 'R$ ' + r2(v).toFixed(2).replace('.', ',');

  // Confere o cupom pra essa loja/pedido. Devolve { ok, desconto, cupom } ou { ok:false, motivo }
  async function avaliar(lojaId, codigo, subtotal, telefone) {
    await pronto;
    const cod = limparCodigo(codigo);
    if (!cod) return { ok: false, motivo: 'Digite o código do cupom.' };
    if (!(await roboLigado(lojaId))) return { ok: false, motivo: MSG_ROBO_OFF, robo_off: true };
    const c = (await pool.query('SELECT * FROM cupons_loja WHERE loja_id=$1 AND UPPER(codigo)=$2', [lojaId, cod])).rows[0];
    if (!c || !c.ativo) return { ok: false, motivo: 'Cupom inválido.' };
    if (c.telefone_dono) {
      if (fim8(telefone).length !== 8) return { ok: false, motivo: 'Digite seu celular antes de usar esse cupom.' };
      if (fim8(telefone) !== c.telefone_dono) return { ok: false, motivo: 'Esse cupom é de outro cliente.' };
    }
    if (c.validade) { const v = new Date(c.validade).toISOString().slice(0, 10); if (hojeSP() > v) return { ok: false, motivo: 'Esse cupom venceu.' }; }
    if (c.limite_total && (parseInt(c.usos, 10) || 0) >= parseInt(c.limite_total, 10)) return { ok: false, motivo: 'Esse cupom já foi usado o máximo de vezes.' };
    const sub = r2(subtotal);
    if (parseFloat(c.pedido_minimo) > 0 && sub < parseFloat(c.pedido_minimo)) return { ok: false, motivo: 'Esse cupom vale pra pedidos a partir de ' + reais(c.pedido_minimo) + ' em produtos.' };
    if (c.limite_por_cliente && fim8(telefone).length === 8) {
      const u = await pool.query("SELECT COUNT(*)::int AS n FROM cupons_uso WHERE cupom_id=$1 AND RIGHT(REGEXP_REPLACE(COALESCE(telefone,''),'\\D','','g'),8)=$2", [c.id, fim8(telefone)]);
      if (u.rows[0].n >= parseInt(c.limite_por_cliente, 10)) return { ok: false, motivo: c.limite_por_cliente == 1 ? 'Tu já usaste esse cupom.' : 'Tu já usaste esse cupom o máximo de vezes.' };
    }
    let desconto = c.tipo === 'percentual' ? sub * (parseFloat(c.valor) || 0) / 100 : parseFloat(c.valor) || 0;
    if (c.tipo === 'percentual' && parseFloat(c.desconto_maximo) > 0) desconto = Math.min(desconto, parseFloat(c.desconto_maximo)); // teto do desconto em %
    desconto = r2(Math.max(0, Math.min(desconto, sub))); // só nos produtos, nunca na tele
    if (desconto <= 0) return { ok: false, motivo: 'Esse cupom não dá desconto nesse pedido.' };
    return { ok: true, desconto, cupom: { id: c.id, codigo: c.codigo.toUpperCase(), tipo: c.tipo, valor: parseFloat(c.valor) } };
  }

  // Grava o uso depois que o pedido foi criado (confere de novo; se não vale mais, não grava)
  async function registrarUso(pedido, d) {
    try {
      const cod = limparCodigo(d && d.cupom_codigo); if (!cod || !pedido) return;
      if (!/^cardapio/.test(String(d.plataforma || ''))) return; // só pedido do cardápio ou do robô (nunca o lançado na mão)
      const loja = (await pool.query("SELECT id FROM users WHERE username=$1 AND role='loja'", [pedido.loja_user])).rows[0]; if (!loja) return;
      const subtotal = r2((parseFloat(d.valor_pedido) || 0) + (parseFloat(d.desconto_promocao) || 0) - (parseFloat(d.cashback_usado) || 0));
      const a = await avaliar(loja.id, cod, subtotal, d.telefone_cliente);
      if (!a.ok) { console.log('[CUPOM] pedido #' + pedido.id + ' com cupom ' + cod + ' que não vale mais: ' + a.motivo); return; }
      await pool.query('INSERT INTO cupons_uso (cupom_id, loja_id, order_id, telefone, desconto) VALUES ($1,$2,$3,$4,$5)', [a.cupom.id, loja.id, pedido.id, String(d.telefone_cliente || ''), a.desconto]);
      await pool.query('UPDATE cupons_loja SET usos=usos+1 WHERE id=$1', [a.cupom.id]);
      await pool.query('UPDATE orders SET cupom_codigo=$1 WHERE id=$2', [a.cupom.codigo, pedido.id]);
    } catch (e) { console.error('[CUPOM] registrar uso:', e.message); }
  }

  // ---------- painel da loja ----------
  const ROBO_PAINEL = '🔒 Cupons só funcionam com o Atendente no WhatsApp (robô) ligado. Ligue o robô na tela do 🤖 WhatsApp Bot.';
  function lojaDe(req, res) { const lj = tokenDe(req, 'loja'); if (!lj) { res.status(401).json({ error: 'Faça login de novo na loja.' }); return null; } return lj; }
  function dadosDe(b) {
    const codigo = limparCodigo(b.codigo);
    const tipo = b.tipo === 'percentual' ? 'percentual' : 'valor';
    const valor = r2(b.valor);
    if (codigo.length < 3) return { erro: 'O código precisa ter pelo menos 3 letras ou números (ex: BRISA10).' };
    if (!(valor > 0)) return { erro: 'Coloque o valor do desconto.' };
    if (tipo === 'percentual' && valor > 90) return { erro: 'O desconto em % vai até 90%.' };
    const validade = b.validade && /^\d{4}-\d{2}-\d{2}$/.test(b.validade) ? b.validade : null;
    const lt = parseInt(b.limite_total, 10), lc = parseInt(b.limite_por_cliente, 10);
    const dm = r2(b.desconto_maximo);
    return { codigo, tipo, valor, desconto_maximo: tipo === 'percentual' && dm > 0 ? dm : null, pedido_minimo: Math.max(0, r2(b.pedido_minimo)), validade, limite_total: lt > 0 ? lt : null, limite_por_cliente: lc > 0 ? lc : null, ativo: b.ativo !== false };
  }
  app.get('/loja-cupons', async (req, res) => {
    const lj = lojaDe(req, res); if (!lj) return; await pronto;
    try { res.json((await pool.query('SELECT * FROM cupons_loja WHERE loja_id=$1 AND campanha_id IS NULL ORDER BY ativo DESC, created_at DESC', [lj.id])).rows); }
    catch (e) { res.status(500).json({ error: e.message }); }
  });
  app.post('/loja-cupons', async (req, res) => {
    const lj = lojaDe(req, res); if (!lj) return; await pronto;
    if (!(await roboLigado(lj.id))) return res.status(403).json({ error: ROBO_PAINEL, robo_off: true });
    const d = dadosDe(req.body || {}); if (d.erro) return res.status(400).json({ error: d.erro });
    try {
      const r = await pool.query('INSERT INTO cupons_loja (loja_id,codigo,tipo,valor,desconto_maximo,pedido_minimo,validade,limite_total,limite_por_cliente,ativo) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10) RETURNING *',
        [lj.id, d.codigo, d.tipo, d.valor, d.desconto_maximo, d.pedido_minimo, d.validade, d.limite_total, d.limite_por_cliente, d.ativo]);
      res.json(r.rows[0]);
    } catch (e) { res.status(e.code === '23505' ? 400 : 500).json({ error: e.code === '23505' ? 'Tu já tens um cupom com esse código.' : e.message }); }
  });
  app.put('/loja-cupons/:id', async (req, res) => {
    const lj = lojaDe(req, res); if (!lj) return; await pronto;
    const b = req.body || {};
    // Desligar pode sempre; criar, editar ou ligar só com o robô ligado
    if (!(Object.keys(b).length === 1 && b.ativo === false) && !(await roboLigado(lj.id))) return res.status(403).json({ error: ROBO_PAINEL, robo_off: true });
    try {
      if (Object.keys(b).length === 1 && typeof b.ativo === 'boolean') { // só ligar/desligar
        const r = await pool.query('UPDATE cupons_loja SET ativo=$1 WHERE id=$2 AND loja_id=$3 RETURNING *', [b.ativo, req.params.id, lj.id]);
        return r.rows.length ? res.json(r.rows[0]) : res.status(404).json({ error: 'Cupom não encontrado.' });
      }
      const d = dadosDe(b); if (d.erro) return res.status(400).json({ error: d.erro });
      const r = await pool.query('UPDATE cupons_loja SET codigo=$1,tipo=$2,valor=$3,desconto_maximo=$4,pedido_minimo=$5,validade=$6,limite_total=$7,limite_por_cliente=$8,ativo=$9 WHERE id=$10 AND loja_id=$11 RETURNING *',
        [d.codigo, d.tipo, d.valor, d.desconto_maximo, d.pedido_minimo, d.validade, d.limite_total, d.limite_por_cliente, d.ativo, req.params.id, lj.id]);
      r.rows.length ? res.json(r.rows[0]) : res.status(404).json({ error: 'Cupom não encontrado.' });
    } catch (e) { res.status(e.code === '23505' ? 400 : 500).json({ error: e.code === '23505' ? 'Tu já tens um cupom com esse código.' : e.message }); }
  });
  app.delete('/loja-cupons/:id', async (req, res) => {
    const lj = lojaDe(req, res); if (!lj) return; await pronto;
    try { await pool.query('DELETE FROM cupons_loja WHERE id=$1 AND loja_id=$2', [req.params.id, lj.id]); res.json({ ok: true }); }
    catch (e) { res.status(500).json({ error: e.message }); }
  });

  // ---------- cardápio: conferir o cupom ----------
  app.post('/cupons/validar', async (req, res) => {
    const b = req.body || {};
    try { res.json(await avaliar(b.loja_id, b.codigo, b.subtotal, b.telefone)); }
    catch (e) { res.status(500).json({ ok: false, motivo: 'Não consegui conferir o cupom agora.' }); }
  });

  // Cria um cupom pessoal (prêmio de campanha). Devolve o código.
  async function criarPessoal(o) {
    await pronto;
    const pre = limparCodigo(o.prefixo || 'CUPOM').slice(0, 8) || 'CUPOM';
    const letras = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
    for (let k = 0; k < 6; k++) {
      let cod = pre; for (let i = 0; i < 4; i++) cod += letras[Math.floor(Math.random() * letras.length)];
      try {
        const r = await pool.query(`INSERT INTO cupons_loja (loja_id,codigo,tipo,valor,desconto_maximo,pedido_minimo,validade,limite_total,limite_por_cliente,ativo,telefone_dono,campanha_id)
          VALUES ($1,$2,$3,$4,$5,$6,$7,1,1,true,$8,$9) RETURNING codigo`, [o.lojaId, cod, o.tipo === 'percentual' ? 'percentual' : 'valor', r2(o.valor), o.desconto_maximo || null,
          Math.max(0, r2(o.pedido_minimo)), o.validade, fim8(o.telefone), o.campanhaId || null]);
        return r.rows[0].codigo;
      } catch (e) { if (e.code !== '23505') throw e; }
    }
    throw new Error('não consegui gerar o código');
  }
  // Tem algum cupom que esse cliente poderia usar? (pro robô saber se pergunta)
  async function temCupomPara(lojaId, telefone) {
    await pronto;
    try {
      const r = await pool.query(`SELECT 1 FROM cupons_loja WHERE loja_id=$1 AND ativo AND (validade IS NULL OR validade >= $2::date)
        AND (limite_total IS NULL OR usos < limite_total) AND (telefone_dono IS NULL OR telefone_dono=$3) LIMIT 1`, [lojaId, hojeSP(), fim8(telefone)]);
      return r.rows.length > 0;
    } catch (e) { return false; }
  }

  return { pronto, avaliar, registrarUso, limparCodigo, criarPessoal, temCupomPara };
};
