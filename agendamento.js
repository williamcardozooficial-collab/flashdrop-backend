'use strict';
// ===== TEMPO DE PREPARO E PEDIDOS AGENDADOS (encomendas) =====
// Toda loja pode ter um tempo de preparo minimo (minutos). A loja que marca "precisa de agendamento" faz o cliente
// escolher data e hora de entrega, so dentro dos horarios da loja (os mesmos do abrir/fechar automatico:
// loja_horarios_semana) e respeitando o maior prazo do carrinho (a loja pode por um prazo diferente em cada produto).
// O pedido guarda agendado_para (ms). Pelo Flash Drop, ele so vai pros motoboys perto da hora (launch_at).
module.exports = function instalarAgendamento(ctx) {
  const { app, pool, tokenDe } = ctx;
  const TOLERANCIA_MS = 10 * 60 * 1000; // o cliente pode demorar uns minutos no checkout
  const MAX_DIAS = 60;
  const h = (fn) => async (req, res) => { try { await fn(req, res); } catch (e) { if (!e.status) console.error('[AGENDAMENTO]', e.message); if (!res.headersSent) res.status(e.status || 500).json({ error: e.status ? e.message : 'Erro no agendamento.' }); } };
  const erro = (m, s) => { const e = new Error(m); e.status = s || 400; return e; };

  const pronto = (async () => {
    const qs = [
      'ALTER TABLE users ADD COLUMN IF NOT EXISTS agend_ativo BOOLEAN DEFAULT false',
      'ALTER TABLE users ADD COLUMN IF NOT EXISTS preparo_min INTEGER DEFAULT 0',
      'ALTER TABLE produtos ADD COLUMN IF NOT EXISTS preparo_min INTEGER',
      'ALTER TABLE orders ADD COLUMN IF NOT EXISTS agendado_para BIGINT'
    ];
    for (const q of qs) { try { await pool.query(q); } catch (e) { console.error('[AGENDAMENTO] coluna:', e.message); } }
  })();

  // ---------- horarios ----------
  // loja_horarios_semana: { "0": [{abertura:"18:00", fechamento:"23:00"}], ... } (0 = domingo). Hora de Brasilia (UTC-3).
  function horarios(loja) { try { const s = JSON.parse(loja.loja_horarios_semana || '{}'); return s && typeof s === 'object' ? s : {}; } catch (e) { return {}; } }
  const temHorario = (sch) => Object.keys(sch).some((k) => (sch[k] || []).some((t) => t && t.abertura && t.fechamento));
  const brDe = (ms) => new Date(ms - 3 * 3600000); // campos UTC = hora de Brasilia
  function dentroDoHorario(sch, ms) {
    const b = brDe(ms); const dow = b.getUTCDay(); const hm = b.toISOString().slice(11, 16);
    const hoje = sch[dow] || [], ontem = sch[(dow + 6) % 7] || [];
    for (const t of hoje) { if (!t || !t.abertura || !t.fechamento) continue; if (t.abertura < t.fechamento ? (hm >= t.abertura && hm <= t.fechamento) : hm >= t.abertura) return true; }
    for (const t of ontem) { if (t && t.abertura && t.fechamento && t.abertura > t.fechamento && hm <= t.fechamento) return true; }
    return false;
  }
  function fmtQuando(ms) {
    const b = brDe(ms); const dias = ['dom', 'seg', 'ter', 'qua', 'qui', 'sex', 'sáb'];
    return dias[b.getUTCDay()] + ' ' + String(b.getUTCDate()).padStart(2, '0') + '/' + String(b.getUTCMonth() + 1).padStart(2, '0') + ' às ' + b.toISOString().slice(11, 16);
  }

  async function lojaPor(ref) {
    const r = await pool.query("SELECT id, username, agend_ativo, preparo_min, loja_horarios_semana FROM users WHERE role='loja' AND (username=$1 OR id::text=$1)", [String(ref || '')]);
    return r.rows[0] || null;
  }
  // Precisa agendar? Loja com "todos os produtos precisam de agendamento", ou algum produto do carrinho com antecedencia
  // propria (produto sem antecedencia = produto normal; os que ja existiam ficam assim). Prazo = o maior.
  async function prazoCarrinho(loja, idsProdutos) {
    let p = loja.agend_ativo ? (parseInt(loja.preparo_min, 10) || 0) : -1;
    const ids = (idsProdutos || []).map((x) => parseInt(x, 10)).filter((x) => x > 0);
    if (ids.length) {
      const r = await pool.query('SELECT MAX(preparo_min) m FROM produtos WHERE loja_id=$1 AND id = ANY($2::int[]) AND preparo_min IS NOT NULL', [loja.id, ids]);
      const m = parseInt(r.rows[0] && r.rows[0].m, 10); if (!isNaN(m) && m > p) p = m;
    }
    return p; // -1 = nao precisa agendar
  }

  // ---------- publico (cardapio) ----------
  app.get('/agendamento/estado', h(async (req, res) => {
    await pronto;
    const l = await lojaPor(req.query.loja_id);
    if (!l) return res.json({ ativo: false, preparo_min: 0 });
    const pr = await pool.query('SELECT id, preparo_min FROM produtos WHERE loja_id=$1 AND preparo_min IS NOT NULL', [l.id]);
    const prods = {}; pr.rows.forEach((x) => { prods[x.id] = parseInt(x.preparo_min, 10) || 0; });
    const sch = horarios(l);
    res.json({ ativo: !!l.agend_ativo && temHorario(sch), tem_horario: temHorario(sch), preparo_min: parseInt(l.preparo_min, 10) || 0, horarios: sch, produtos: prods, agora: Date.now(), max_dias: MAX_DIAS });
  }));

  // ---------- loja ----------
  function lojaDoToken(req) { const lj = tokenDe(req, 'loja'); if (!lj) throw erro('Faça login de novo na loja.', 401); return lj; }
  app.post('/agendamento/config', h(async (req, res) => {
    await pronto; const lj = lojaDoToken(req); const b = req.body || {};
    const min = b.preparo_min === undefined ? null : Math.max(0, Math.min(MAX_DIAS * 1440, parseInt(b.preparo_min, 10) || 0));
    const ativo = b.ativo === undefined ? null : !!b.ativo;
    if (ativo) { const l = await lojaPor(lj.id); if (!temHorario(horarios(l))) throw erro('Pra usar agendamento, cadastre antes os dias e horários da loja (Horário automático).'); }
    const r = await pool.query('UPDATE users SET preparo_min=COALESCE($2, preparo_min), agend_ativo=COALESCE($3, agend_ativo) WHERE id=$1 RETURNING agend_ativo, preparo_min', [lj.id, min, ativo]);
    res.json({ ok: true, ativo: !!r.rows[0].agend_ativo, preparo_min: parseInt(r.rows[0].preparo_min, 10) || 0 });
  }));
  app.post('/agendamento/produto/:id', h(async (req, res) => {
    await pronto; const lj = lojaDoToken(req); const v = (req.body || {}).preparo_min;
    const min = v === null || v === '' || v === undefined ? null : Math.max(0, Math.min(MAX_DIAS * 1440, parseInt(v, 10) || 0));
    if (min !== null) { const l = await lojaPor(lj.id); if (!temHorario(horarios(l))) throw erro('Pra produto com agendamento, cadastre antes os dias e horários da loja (Horário automático).'); }
    const r = await pool.query('UPDATE produtos SET preparo_min=$3 WHERE id=$1 AND loja_id=$2 RETURNING id, preparo_min', [parseInt(req.params.id, 10) || 0, lj.id, min]);
    if (!r.rows.length) throw erro('Produto não encontrado.', 404);
    res.json({ ok: true, preparo_min: r.rows[0].preparo_min });
  }));

  // ---------- criacao do pedido ----------
  // Chamado no comeco do POST /orders. Confere o agendamento e, quando o pedido sai, grava agendado_para nele.
  // Devolve true quando ja respondeu (erro).
  async function antesDoPost(req, res) {
    const d = req.body || {};
    if (d.plataforma !== 'cardapio' || !d.loja_user) return false;
    try {
      await pronto;
      const l = await lojaPor(d.loja_user); if (!l || !temHorario(horarios(l))) return false;
      const prazo = await prazoCarrinho(l, d.produtos_ids);
      if (prazo < 0) return false; // nada no carrinho precisa de agendamento
      const quando = parseInt(d.agendado_para, 10) || 0;
      if (!quando) { res.status(400).json({ error: 'Esse pedido precisa de agendamento: escolha o dia e o horário de entrega.', agendamento: true }); return true; }
      const minimo = Date.now() + prazo * 60000 - TOLERANCIA_MS;
      if (quando < minimo) { res.status(400).json({ error: 'Esse horário é cedo demais: a loja precisa de pelo menos ' + textoPrazo(prazo) + ' pra preparar. Escolha outro horário.', agendamento: true }); return true; }
      if (quando > Date.now() + MAX_DIAS * 86400000) { res.status(400).json({ error: 'Escolha uma data mais próxima.', agendamento: true }); return true; }
      if (!dentroDoHorario(horarios(l), quando)) { res.status(400).json({ error: 'A loja não entrega nesse horário. Escolha outro.', agendamento: true }); return true; }
      d._agendado = quando;
      d.obs_entrega_loja = ['📅 AGENDADO: ' + fmtQuando(quando), d.obs_entrega_loja].filter(Boolean).join(' | ');
      const jsonOrig = res.json.bind(res);
      res.json = function (body) {
        try { const id = body && (body.id || (body.pedido && body.pedido.id)); if (id) pool.query('UPDATE orders SET agendado_para=$2 WHERE id=$1', [id, quando]).catch((e) => console.error('[AGENDAMENTO] gravar:', e.message)); } catch (e) {}
        return jsonOrig(body);
      };
    } catch (e) { console.error('[AGENDAMENTO] conferir:', e.message); }
    return false;
  }
  function textoPrazo(min) {
    if (min >= 1440 && min % 1440 === 0) return (min / 1440) + (min === 1440 ? ' dia' : ' dias');
    if (min >= 60 && min % 60 === 0) return (min / 60) + (min === 60 ? ' hora' : ' horas');
    return min + ' minutos';
  }

  return { antesDoPost, dentroDoHorario, fmtQuando, textoPrazo, pronto };
};
