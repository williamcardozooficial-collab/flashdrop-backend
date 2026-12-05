'use strict';
// ===== AVISOS PRO WHATSAPP DA LOJA =====
// A loja marca "receber avisos" e informa outro numero (nao pode ser o mesmo que esta conectado no robo dela).
// O robo da loja manda pra esse numero: pedido novo que chegou e lembrete das encomendas (de manha no dia e 30 min antes).
// R$ 0,07 por aviso (igual as mensagens do robo); sem saldo o aviso nao sai (os alertas do painel continuam). Para o pedido do cardapio fechado ainda nao aceito, so o numero e o nome (os detalhes so depois de aceitar).
module.exports = function instalarAvisosLoja(ctx) {
  const { app, pool, axios, tokenDe, lojaBotUrl, lojaBotSecret } = ctx;
  const saldoBloqueadoLoja = ctx.saldoBloqueadoLoja || (async () => 0);
  const PRECO = 0.07;
  const dig = (v) => String(v || '').replace(/\D/g, '');
  const fim8 = (v) => dig(v).slice(-8);
  const p2 = (x) => String(x).padStart(2, '0');
  const DIAS = ['domingo', 'segunda', 'terça', 'quarta', 'quinta', 'sexta', 'sábado'];
  const br = (ms) => new Date(parseInt(ms, 10) - 3 * 3600000);
  function fmtAg(ms) { const d = br(ms); return DIAS[d.getUTCDay()] + ', ' + p2(d.getUTCDate()) + '/' + p2(d.getUTCMonth() + 1) + ' às ' + p2(d.getUTCHours()) + ':' + p2(d.getUTCMinutes()); }
  const reais = (v) => 'R$ ' + (Math.round((parseFloat(v) || 0) * 100) / 100).toFixed(2).replace('.', ',');
  function erro(msg, status) { const e = new Error(msg); e.status = status || 400; return e; }
  const h = (fn) => async (req, res) => {
    try { await fn(req, res); }
    catch (e) { if (!e.status) console.error('[AVISO_LOJA] Erro:', e.stack || e.message); if (!res.headersSent) res.status(e.status || 500).json({ error: e.status ? e.message : 'Erro nos avisos da loja: ' + e.message }); }
  };

  const pronto = (async () => {
    const qs = [
      'ALTER TABLE users ADD COLUMN IF NOT EXISTS aviso_loja_on BOOLEAN DEFAULT false',
      'ALTER TABLE users ADD COLUMN IF NOT EXISTS aviso_loja_tel VARCHAR(20)',
      'ALTER TABLE orders ADD COLUMN IF NOT EXISTS aviso_ag_manha_em TIMESTAMP',
      'ALTER TABLE orders ADD COLUMN IF NOT EXISTS aviso_ag_30_em TIMESTAMP'
    ];
    for (const q of qs) { try { await pool.query(q); } catch (e) { console.error('[AVISO_LOJA] coluna:', e.message); } }
  })();

  async function numeroDoRobo(lojaUser) {
    try { const r = await axios.get(lojaBotUrl + '/api/loja/' + encodeURIComponent(lojaUser) + '/status', { timeout: 8000 }); return r.data && r.data.phone ? String(r.data.phone) : null; }
    catch (e) { return null; }
  }
  async function enviar(lojaUser, texto) {
    await pronto;
    const r = await pool.query("SELECT id, name, username, credit, aviso_loja_on, aviso_loja_tel FROM users WHERE username=$1 AND role='loja'", [lojaUser]);
    const l = r.rows[0];
    if (!l || !l.aviso_loja_on || dig(l.aviso_loja_tel).length < 10) return false;
    const bloq = await Promise.resolve(saldoBloqueadoLoja(lojaUser)).then((v) => parseFloat(v) || 0).catch(() => 0);
    if ((parseFloat(l.credit) || 0) - bloq < PRECO) { console.log('[AVISO_LOJA] ' + lojaUser + ' sem saldo: aviso nao enviado'); return false; }
    try {
      await axios.post(lojaBotUrl + '/api/send-message', { lojaId: String(lojaUser), phone: dig(l.aviso_loja_tel), message: texto }, { headers: { 'x-bot-secret': lojaBotSecret }, timeout: 30000 });
    } catch (e) { console.error('[AVISO_LOJA] enviar ' + lojaUser + ':', e.message); return false; }
    try {
      await pool.query('UPDATE users SET credit = COALESCE(credit,0) - $1 WHERE id=$2', [PRECO, l.id]);
      await pool.query('INSERT INTO loja_wallet_events (loja_id, tipo, valor, descricao) VALUES ($1,$2,$3,$4)', [l.id, 'aviso_loja', PRECO, 'Aviso no WhatsApp da loja']);
      await pool.query('UPDATE platform_wallet SET balance = balance + $1, total_ganho = total_ganho + $1, updated_at=NOW() WHERE id=1', [PRECO]);
      await pool.query('INSERT INTO platform_events (tipo, valor, descricao) VALUES ($1,$2,$3)', ['receita_aviso_loja', PRECO, 'Aviso no WhatsApp da loja (' + (l.name || l.username) + ')']);
    } catch (e) { console.error('[AVISO_LOJA] cobrar ' + lojaUser + ':', e.message); }
    return true;
  }

  // ---------- pedido novo ----------
  function msgNovo(o) {
    const ag = parseInt(o.agendado_para, 10) > 0 ? '📅 *Encomenda pra ' + fmtAg(o.agendado_para) + '*\n' : '';
    if (o.so_cardapio && !o.so_cardapio_aceito_em) {
      return '🔔 *Chegou pedido novo!* #' + o.id + '\n' + ag + '👤 ' + (o.nome_cliente || '—') + '\n\nAbra o painel da loja pra aceitar.';
    }
    const itens = String(o.obs_coleta || '').replace(/^Itens:\s*/, '').trim();
    return '🔔 *Chegou pedido novo!* #' + o.id + '\n' + ag + '👤 ' + (o.nome_cliente || '—') + '\n' +
      (itens ? '🧾 ' + itens + '\n' : '') + '💰 Produtos: ' + reais(o.valor_pedido) + '\n\nAbra o painel da loja pra ver tudo.';
  }
  // Chamado no comeco do POST /orders (pedidos do cardapio e do robo). Quando o pedido sai, manda o aviso.
  function antesDoPost(req, res) {
    const d = req.body || {};
    if (d.plataforma !== 'cardapio' || !d.loja_user) return false;
    const jsonOrig = res.json.bind(res);
    res.json = function (body) {
      try {
        const id = body && (body.id || (body.pedido && body.pedido.id));
        if (id && res.statusCode < 400) {
          setTimeout(async () => {
            try { const r = await pool.query('SELECT * FROM orders WHERE id=$1', [id]); const o = r.rows[0]; if (o) await enviar(o.loja_user, msgNovo(o)); }
            catch (e) { console.error('[AVISO_LOJA] pedido novo:', e.message); }
          }, 3000);
        }
      } catch (e) {}
      return jsonOrig(body);
    };
    return false;
  }

  // ---------- lembretes das encomendas ----------
  async function lembretes() {
    await pronto;
    const agora = Date.now(), hoje = br(agora);
    const hojeStr = hoje.toISOString().slice(0, 10);
    const manha8 = Date.UTC(hoje.getUTCFullYear(), hoje.getUTCMonth(), hoje.getUTCDate(), 8 + 3, 0);
    const r = await pool.query(
      `SELECT o.id, o.loja_user, o.nome_cliente, o.agendado_para, o.status, o.so_cardapio, o.so_cardapio_aceito_em, o.created_at, o.aviso_ag_manha_em, o.aviso_ag_30_em
         FROM orders o JOIN users u ON u.username=o.loja_user AND u.role='loja'
        WHERE u.aviso_loja_on=true AND o.agendado_para > $1 AND o.agendado_para < $2
          AND o.status NOT IN ('cancelado','entregue') AND (o.aviso_ag_manha_em IS NULL OR o.aviso_ag_30_em IS NULL)`,
      [agora, agora + 2 * 86400000]);
    for (const o of r.rows) {
      const ag = parseInt(o.agendado_para, 10);
      const pend = o.so_cardapio && !o.so_cardapio_aceito_em ? '\n⚠️ Ainda não foi aceito no painel!' : '';
      if (!o.aviso_ag_30_em && ag - agora <= 30 * 60000) {
        const c = await pool.query('UPDATE orders SET aviso_ag_30_em=NOW(), aviso_ag_manha_em=COALESCE(aviso_ag_manha_em, NOW()) WHERE id=$1 AND aviso_ag_30_em IS NULL RETURNING id', [o.id]);
        if (c.rows.length) await enviar(o.loja_user, '⏰ *Encomenda daqui a pouco!* #' + o.id + '\n👤 ' + (o.nome_cliente || '—') + '\n📅 Entregar ' + fmtAg(ag) + pend);
        continue;
      }
      const criado = o.created_at ? new Date(o.created_at).getTime() : 0;
      if (!o.aviso_ag_manha_em && br(ag).toISOString().slice(0, 10) === hojeStr && agora >= manha8 && criado < manha8) {
        const c = await pool.query('UPDATE orders SET aviso_ag_manha_em=NOW() WHERE id=$1 AND aviso_ag_manha_em IS NULL RETURNING id', [o.id]);
        if (c.rows.length) await enviar(o.loja_user, '📅 *Encomenda pra hoje!* #' + o.id + '\n👤 ' + (o.nome_cliente || '—') + '\n🕒 Entregar ' + fmtAg(ag) + pend);
      }
    }
  }
  if (process.env.FD_TEST !== '1') setInterval(() => { lembretes().catch((e) => console.error('[AVISO_LOJA] lembretes:', e.message)); }, 60000);

  // ---------- configuracao (painel da loja) ----------
  function lojaDoToken(req) { const lj = tokenDe(req, 'loja'); if (!lj) throw erro('Faça login de novo na loja.', 401); return lj; }
  app.get('/aviso-loja/estado', h(async (req, res) => {
    await pronto; const lj = lojaDoToken(req);
    const r = await pool.query('SELECT aviso_loja_on, aviso_loja_tel FROM users WHERE id=$1', [lj.id]); const l = r.rows[0] || {};
    res.json({ on: !!l.aviso_loja_on, tel: l.aviso_loja_tel || '' });
  }));
  app.post('/aviso-loja/config', h(async (req, res) => {
    await pronto; const lj = lojaDoToken(req); const b = req.body || {};
    const on = !!b.on; let tel = dig(b.tel);
    if (tel.length > 11 && tel.indexOf('55') === 0) tel = tel.slice(2);
    if (on && (tel.length < 10 || tel.length > 11)) throw erro('Informe o WhatsApp com DDD (ex: 54 99999-9999).');
    if (on) {
      const robo = await numeroDoRobo(lj.username);
      if (robo && fim8(robo) === fim8(tel)) throw erro('Precisa ser outro número: o robô não consegue mandar mensagem pra ele mesmo.');
    }
    await pool.query('UPDATE users SET aviso_loja_on=$2, aviso_loja_tel=$3 WHERE id=$1', [lj.id, on, tel || null]);
    res.json({ ok: true, on, tel });
  }));

  return { antesDoPost, enviar, lembretes, pronto, ehNumeroDeAviso: (loja, tel) => !!(loja && loja.aviso_loja_tel && fim8(loja.aviso_loja_tel) === fim8(tel)) };
};
