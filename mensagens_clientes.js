'use strict';
// ===== PREMIUM: MENSAGENS PARA OS CLIENTES CADASTRADOS DA LOJA (R$ 0,20 por mensagem enviada) =====
// Tipos: "ausente" (cliente que ja pediu e esta ha X dias sem pedir), "nunca" (cadastrado ha X dias e nunca pediu)
// e "promo" (a loja escreve e manda/agenda para os clientes marcados - por padrao todos).
// Texto do sistema ou da loja, com {nome} {dias} {loja} {cardapio}. Sempre termina com "Nao quer mais receber? Responda SAIR".
// Envio pelo robo do WhatsApp da loja, uma por vez com intervalo aleatorio de 1 a 30s (sem padrao), sem limite por dia, so a partir do horario
// escolhido e so com a loja online (senao a mensagem espera, sem cobrar). Cada envio: R$ 0,20 do saldo -> lucro no caixa.
// Mensagem que nao sai em 48h expira sem cobrar. Cliente que responde SAIR: o robo da loja marca "Nao enviar" (POST /msg-clientes/sair); a loja tambem pode marcar no cadastro.
const PRECO_MSG = 0.20;
const TIPO_EVENTO = 'premium_mensagem_cliente';
const INTERVALO_MIN_MS = 10 * 1000, INTERVALO_MAX_MS = 40 * 1000; // intervalo aleatorio entre mensagens (anti-bloqueio)
const intervaloAleatorio = () => INTERVALO_MIN_MS + Math.floor(Math.random() * (INTERVALO_MAX_MS - INTERVALO_MIN_MS + 1));
const EXPIRA_MS = 48 * 3600 * 1000;
const RODAPE = '\n\n_Não quer mais receber essas mensagens? Responda *SAIR*._';
const LINK_CARDAPIO = 'https://flashdrop-frontend-six.vercel.app/cardapio/';
const TEXTO_SISTEMA = {
  ausente: 'Oi {nome}! 😊 Faz {dias} dias que você não pede na {loja}... Estamos com saudade! 🥺\nBateu a fome? Faça seu pedido aqui: {cardapio}',
  nunca: 'Oi {nome}! 👋 Aqui é da {loja}.\nVocê ainda não experimentou o nosso cardápio! Dá uma olhada e faça seu pedido: {cardapio}'
};

module.exports = function instalarMensagensClientes(ctx) {
  const { app, pool, axios, tokenDe, saldoBloqueadoLoja, lojaBotUrl, lojaBotSecret } = ctx;
  const r2 = (v) => Math.round((parseFloat(v) || 0) * 100) / 100;
  const reais = (v) => 'R$ ' + r2(v).toFixed(2).replace('.', ',');
  const soDig = (t) => String(t || '').replace(/\D/g, '');
  function agoraSP() {
    const p = new Intl.DateTimeFormat('en-CA', { timeZone: 'America/Sao_Paulo', year: 'numeric', month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit', hour12: false }).formatToParts(new Date());
    const g = (t) => (p.find((x) => x.type === t) || {}).value;
    return { data: g('year') + '-' + g('month') + '-' + g('day'), min: (parseInt(g('hour'), 10) % 24) * 60 + parseInt(g('minute'), 10) };
  }
  const horaMin = (h) => { const m = /^(\d{1,2}):(\d{2})$/.exec(String(h || '')); return m ? Math.min(23, +m[1]) * 60 + Math.min(59, +m[2]) : null; };
  function diasDesde(ms) {
    const v = parseInt(ms, 10); if (!v) return null;
    const desde = new Date(v).toLocaleDateString('en-CA', { timeZone: 'America/Sao_Paulo' });
    const d = Math.round((Date.parse(agoraSP().data + 'T00:00:00Z') - Date.parse(desde + 'T00:00:00Z')) / 86400000);
    return d < 0 ? 0 : d;
  }

  async function criar() {
    const qs = [
      'ALTER TABLE users ADD COLUMN IF NOT EXISTS msgcli_config JSONB',
      'ALTER TABLE clientes_loja ADD COLUMN IF NOT EXISTS msgcli_sair BOOLEAN DEFAULT false',
      'ALTER TABLE clientes_loja ADD COLUMN IF NOT EXISTS msgcli_ausente_ref BIGINT',
      'ALTER TABLE clientes_loja ADD COLUMN IF NOT EXISTS msgcli_nunca_enviado BOOLEAN DEFAULT false',
      // Ultimo envio automatico (pra "mandar de novo a cada X dias" se o cliente continuar sem pedir)
      'ALTER TABLE clientes_loja ADD COLUMN IF NOT EXISTS msgcli_ultimo_auto BIGINT',
      `CREATE TABLE IF NOT EXISTS msgcli_fila (id SERIAL PRIMARY KEY, loja_id INTEGER NOT NULL, cliente_id INTEGER, celular VARCHAR(20) NOT NULL,
         tipo VARCHAR(10) NOT NULL, texto TEXT NOT NULL, agendado_para BIGINT NOT NULL, status VARCHAR(12) DEFAULT 'pendente',
         tentativas INTEGER DEFAULT 0, erro TEXT, criado_em TIMESTAMP DEFAULT NOW(), enviado_em TIMESTAMP)`,
      'CREATE INDEX IF NOT EXISTS msgcli_fila_pend ON msgcli_fila (status, loja_id, agendado_para)'
    ];
    for (const q of qs) { try { await pool.query(q); } catch (e) { console.error('[MSG CLIENTES] banco:', e.message); } }
  }
  const pronto = criar();

  // repetir: depois de quantos dias manda de novo pro mesmo cliente que continua sem pedir (0 = so uma vez)
  const PADRAO = { horario: '11:00', ausente: { ativo: false, dias: 15, modo: 'sistema', texto: '', repetir: 0 }, nunca: { ativo: false, dias: 7, modo: 'sistema', texto: '', repetir: 0 } };
  function config(u) {
    const c = (u && u.msgcli_config) || {};
    const tipo = (t) => Object.assign({}, PADRAO[t], c[t] || {});
    return { horario: horaMin(c.horario) !== null ? c.horario : PADRAO.horario, ausente: tipo('ausente'), nunca: tipo('nunca') };
  }
  function montar(texto, cli, loja, dias) {
    // Primeiro nome de verdade (com letra); cadastro com numero/codigo no lugar do nome ("097") fica sem nome: "Oi! 😊"
    const primeiro = (String(cli.nome || '').trim().split(/\s+/).find((w) => /[a-zà-ú]{2,}/i.test(w)) || '').replace(/[^a-zà-úA-ZÀ-Ú'-]/g, '');
    const nomeFmt = primeiro ? primeiro.charAt(0).toUpperCase() + primeiro.slice(1).toLowerCase() : '';
    const link = LINK_CARDAPIO + encodeURIComponent(loja.slug || loja.custom_id || 'cardapio');
    return String(texto || '').replace(/\s*\{nome\}/gi, nomeFmt ? ' ' + nomeFmt : '').replace(/\{dias\}/gi, dias === null || dias === undefined ? '' : String(dias))
      .replace(/\{loja\}/gi, loja.name || '').replace(/\{cardapio\}/gi, link).trim() + RODAPE;
  }
  // Hora agendada de hoje (no horario da loja) em ms; se ja passou, agora
  function proximoEnvio(horario) {
    const sp = agoraSP(); const alvo = horaMin(horario) || 0;
    return Date.now() + Math.max(0, alvo - sp.min) * 60000;
  }
  async function lojaDe(req, res) {
    const lj = tokenDe(req, 'loja'); if (!lj) { res.status(401).json({ error: 'Faça login de novo na loja.' }); return null; }
    const r = await pool.query("SELECT id, username, name, slug, custom_id, credit, loja_online, msgcli_config FROM users WHERE id=$1 AND role='loja'", [lj.id]);
    if (!r.rows.length) { res.status(404).json({ error: 'Loja não encontrada.' }); return null; }
    return r.rows[0];
  }
  async function resumo(lojaId) {
    const r = await pool.query("SELECT COUNT(*) FILTER (WHERE status='pendente') AS fila, COUNT(*) FILTER (WHERE status='enviado' AND enviado_em >= date_trunc('day', NOW() AT TIME ZONE 'America/Sao_Paulo') AT TIME ZONE 'America/Sao_Paulo') AS hoje, COUNT(*) FILTER (WHERE status='enviado' AND enviado_em >= NOW() - INTERVAL '30 days') AS mes FROM msgcli_fila WHERE loja_id=$1", [lojaId]);
    const x = r.rows[0] || {};
    return { na_fila: parseInt(x.fila) || 0, enviadas_hoje: parseInt(x.hoje) || 0, enviadas_30d: parseInt(x.mes) || 0 };
  }

  app.get('/msg-clientes/config', async (req, res) => {
    try {
      await pronto; const u = await lojaDe(req, res); if (!u) return;
      res.json(Object.assign({ preco: PRECO_MSG, textos_sistema: TEXTO_SISTEMA, config: config(u) }, await resumo(u.id)));
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.put('/msg-clientes/config', async (req, res) => {
    try {
      await pronto; const u = await lojaDe(req, res); if (!u) return;
      const b = req.body || {};
      if (horaMin(b.horario) === null) return res.status(400).json({ error: 'Escolha o horário de envio.' });
      const tipo = (t) => {
        const x = b[t] || {};
        const dias = parseInt(x.dias, 10);
        if (x.ativo && (!(dias >= 1) || dias > 365)) throw new Error('Informe os dias (de 1 a 365).');
        const modo = x.modo === 'proprio' ? 'proprio' : 'sistema';
        const texto = String(x.texto || '').slice(0, 1000);
        if (x.ativo && modo === 'proprio' && !texto.trim()) throw new Error('Escreva a sua mensagem ou use a do sistema.');
        const rep = Math.max(0, Math.min(365, parseInt(x.repetir, 10) || 0));
        return { ativo: !!x.ativo, dias: dias >= 1 ? Math.min(dias, 365) : PADRAO[t].dias, modo, texto, repetir: rep };
      };
      let cfg; try { cfg = { horario: b.horario, ausente: tipo('ausente'), nunca: tipo('nunca') }; } catch (eV) { return res.status(400).json({ error: eV.message }); }
      await pool.query('UPDATE users SET msgcli_config=$1 WHERE id=$2', [JSON.stringify(cfg), u.id]);
      // Desligou um tipo: tira da fila o que ainda nao saiu
      for (const t of ['ausente', 'nunca']) if (!cfg[t].ativo) await pool.query("UPDATE msgcli_fila SET status='cancelado' WHERE loja_id=$1 AND tipo=$2 AND status='pendente'", [u.id, t]);
      res.json(Object.assign({ ok: true, config: cfg }, await resumo(u.id)));
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  // Promocao: texto da loja para os clientes marcados (excluir = ids desmarcados). quando = ms (opcional, agendar)
  app.post('/msg-clientes/promocao', async (req, res) => {
    try {
      await pronto; const u = await lojaDe(req, res); if (!u) return;
      const b = req.body || {};
      const texto = String(b.texto || '').trim().slice(0, 1000);
      if (!texto) return res.status(400).json({ error: 'Escreva a mensagem da promoção.' });
      const excluir = Array.isArray(b.excluir) ? b.excluir.map((x) => parseInt(x, 10)).filter((x) => x > 0) : [];
      let quando = parseInt(b.quando, 10) || 0;
      if (quando && (quando < Date.now() - 60000 || quando > Date.now() + 30 * 86400000)) return res.status(400).json({ error: 'Escolha uma data de envio nos próximos 30 dias.' });
      if (!quando) quando = Date.now();
      const cr = await pool.query("SELECT id, nome, celular FROM clientes_loja WHERE loja_id=$1 AND msgcli_sair IS NOT TRUE AND length(regexp_replace(celular,'\\D','','g')) >= 10 AND NOT (id = ANY($2::int[])) ORDER BY codigo", [u.id, excluir]);
      if (!cr.rows.length) return res.status(400).json({ error: 'Nenhum cliente marcado para receber.' });
      const custo = r2(cr.rows.length * PRECO_MSG);
      if (b.so_calcular) return res.json({ ok: true, clientes: cr.rows.length, custo });
      for (const c of cr.rows) await pool.query("INSERT INTO msgcli_fila (loja_id, cliente_id, celular, tipo, texto, agendado_para) VALUES ($1,$2,$3,'promo',$4,$5)", [u.id, c.id, c.celular, montar(texto, c, u, null), quando]);
      console.log('[MSG CLIENTES] Promoção da loja ' + u.username + ': ' + cr.rows.length + ' mensagens na fila');
      res.json(Object.assign({ ok: true, clientes: cr.rows.length, custo }, await resumo(u.id)));
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  // Cancelar o que ainda esta na fila (ex.: promocao agendada errada)
  app.post('/msg-clientes/cancelar-fila', async (req, res) => {
    try {
      await pronto; const u = await lojaDe(req, res); if (!u) return;
      const r = await pool.query("UPDATE msgcli_fila SET status='cancelado' WHERE loja_id=$1 AND status='pendente' AND ($2::text IS NULL OR tipo=$2) RETURNING id", [u.id, req.body && req.body.tipo ? String(req.body.tipo) : null]);
      res.json(Object.assign({ ok: true, canceladas: r.rows.length }, await resumo(u.id)));
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  // O robo do WhatsApp da loja leu "SAIR" de um cliente: marca "nao enviar" e tira da fila (so o robo chama, com o segredo)
  const telBR = (t) => { let d = soDig(t); if ((d.length === 12 || d.length === 13) && d.startsWith('55')) d = d.slice(2); if (d.length === 10 && /[6-9]/.test(d[2])) d = d.slice(0, 2) + '9' + d.slice(2); return d; };
  app.post('/msg-clientes/sair', async (req, res) => {
    try {
      await pronto;
      if ((req.headers['x-bot-secret'] || '') !== lojaBotSecret) return res.status(403).json({ error: 'Sem permissão.' });
      const b = req.body || {}; const tel = telBR(b.phone);
      if (tel.length < 10) return res.json({ marcados: 0 });
      // No meio de um pedido com o atendente do WhatsApp, SAIR = cancelar o pedido (nao mexe nas mensagens automaticas)
      if (app.locals && app.locals.atendCancelar) { const resp = await app.locals.atendCancelar(b.lojaId, b.phone).catch(() => null); if (resp) return res.json({ marcados: 0, resposta: resp }); }
      const lr = await pool.query("SELECT id FROM users WHERE role='loja' AND (username=$1 OR id::text=$1)", [String(b.lojaId || '')]);
      if (!lr.rows.length) return res.json({ marcados: 0 });
      const lojaId = lr.rows[0].id;
      const cs = (await pool.query("SELECT id, celular FROM clientes_loja WHERE loja_id=$1 AND right(regexp_replace(celular,'\\D','','g'),8)=$2", [lojaId, tel.slice(-8)])).rows.filter((c) => telBR(c.celular) === tel);
      const ids = cs.map((c) => c.id);
      if (ids.length) {
        await pool.query('UPDATE clientes_loja SET msgcli_sair=true WHERE id = ANY($1::int[])', [ids]);
        await pool.query("UPDATE msgcli_fila SET status='cancelado' WHERE loja_id=$1 AND status='pendente' AND cliente_id = ANY($2::int[])", [lojaId, ids]).catch(() => {});
      }
      console.log('[MSG CLIENTES] SAIR de ' + tel + ' na loja ' + lojaId + ': ' + ids.length + ' cadastro(s) marcado(s)');
      res.json({ marcados: ids.length });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  // A loja marca/desmarca "Nao enviar mensagens" num cliente dela (quando o cliente pedir pra parar)
  app.put('/msg-clientes/cliente/:id', async (req, res) => {
    try {
      await pronto; const u = await lojaDe(req, res); if (!u) return;
      const nao = !!(req.body && req.body.nao_enviar);
      const r = await pool.query('UPDATE clientes_loja SET msgcli_sair=$1 WHERE id=$2 AND loja_id=$3 RETURNING id', [nao, parseInt(req.params.id, 10) || 0, u.id]);
      if (!r.rows.length) return res.status(404).json({ error: 'Cliente não encontrado.' });
      if (nao) await pool.query("UPDATE msgcli_fila SET status='cancelado' WHERE cliente_id=$1 AND status='pendente'", [r.rows[0].id]);
      res.json({ ok: true, nao_enviar: nao });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  // ---------- gera as mensagens automaticas (ausente / nunca pediu) ----------
  async function gerarAutomaticas() {
    try {
      await pronto;
      const lr = await pool.query("SELECT id, username, name, slug, custom_id, msgcli_config FROM users WHERE role='loja' AND msgcli_config IS NOT NULL AND (msgcli_config->'ausente'->>'ativo' = 'true' OR msgcli_config->'nunca'->>'ativo' = 'true')");
      for (const loja of lr.rows) {
        const cfg = config(loja);
        const quando = proximoEnvio(cfg.horario);
        const cr = await pool.query(
          `SELECT c.id, c.nome, c.celular, c.contador_desde, c.created_at, c.msgcli_ausente_ref, c.msgcli_nunca_enviado, COALESCE(c.msgcli_ultimo_auto, (SELECT (EXTRACT(EPOCH FROM MAX(f.criado_em)) * 1000)::bigint FROM msgcli_fila f WHERE f.cliente_id=c.id AND f.tipo IN ('ausente','nunca'))) AS msgcli_ultimo_auto,
             EXISTS (SELECT 1 FROM orders o WHERE o.loja_user=$2 AND o.status='entregue' AND right(regexp_replace(o.telefone_cliente,'\\D','','g'),10)=right(regexp_replace(c.celular,'\\D','','g'),10)) AS ja_pediu,
             EXISTS (SELECT 1 FROM msgcli_fila f WHERE f.cliente_id=c.id AND f.status='pendente') AS na_fila
           FROM clientes_loja c WHERE c.loja_id=$1 AND c.msgcli_sair IS NOT TRUE AND length(regexp_replace(c.celular,'\\D','','g')) >= 10`, [loja.id, loja.username]);
        const vezDeNovo = (c, rep) => rep > 0 && (parseInt(c.msgcli_ultimo_auto, 10) || 0) > 0 && Date.now() - parseInt(c.msgcli_ultimo_auto, 10) >= rep * 86400000;
        for (const c of cr.rows) {
          if (c.na_fila) continue;
          if (c.ja_pediu && cfg.ausente.ativo) {
            const dias = diasDesde(c.contador_desde);
            const jaMandou = String(c.msgcli_ausente_ref || '') === String(c.contador_desde || '');
            if (dias !== null && dias >= cfg.ausente.dias && (!jaMandou || vezDeNovo(c, parseInt(cfg.ausente.repetir, 10) || 0))) {
              const texto = montar(cfg.ausente.modo === 'proprio' ? cfg.ausente.texto : TEXTO_SISTEMA.ausente, c, loja, dias);
              await pool.query("INSERT INTO msgcli_fila (loja_id, cliente_id, celular, tipo, texto, agendado_para) VALUES ($1,$2,$3,'ausente',$4,$5)", [loja.id, c.id, c.celular, texto, quando]);
              await pool.query('UPDATE clientes_loja SET msgcli_ausente_ref=contador_desde, msgcli_ultimo_auto=$2 WHERE id=$1', [c.id, Date.now()]);
            }
          } else if (!c.ja_pediu && cfg.nunca.ativo && (!c.msgcli_nunca_enviado || vezDeNovo(c, parseInt(cfg.nunca.repetir, 10) || 0))) {
            const dias = diasDesde(c.created_at ? new Date(c.created_at).getTime() : c.contador_desde);
            if (dias !== null && dias >= cfg.nunca.dias) {
              const texto = montar(cfg.nunca.modo === 'proprio' ? cfg.nunca.texto : TEXTO_SISTEMA.nunca, c, loja, dias);
              await pool.query("INSERT INTO msgcli_fila (loja_id, cliente_id, celular, tipo, texto, agendado_para) VALUES ($1,$2,$3,'nunca',$4,$5)", [loja.id, c.id, c.celular, texto, quando]);
              await pool.query('UPDATE clientes_loja SET msgcli_nunca_enviado=true, msgcli_ultimo_auto=$2 WHERE id=$1', [c.id, Date.now()]);
            }
          }
        }
      }
    } catch (e) { console.error('[MSG CLIENTES] gerar:', e.message); }
  }

  // ---------- envia: 1 por loja com intervalo aleatorio (1 a 30s), so no horario, com a loja online e com saldo ----------
  const ultimoEnvio = {}; // loja_id -> quando pode mandar a proxima (ms)
  let rodando = false;
  async function enviarFila() {
    if (rodando) return; rodando = true;
    try {
      await pronto;
      await pool.query("UPDATE msgcli_fila SET status='expirado' WHERE status='pendente' AND agendado_para < $1", [Date.now() - EXPIRA_MS]);
      const lr = await pool.query("SELECT DISTINCT f.loja_id FROM msgcli_fila f WHERE f.status='pendente' AND f.agendado_para <= $1", [Date.now()]);
      const sp = agoraSP();
      for (const { loja_id } of lr.rows) {
        if (ultimoEnvio[loja_id] && Date.now() < ultimoEnvio[loja_id]) continue;
        const ur = await pool.query("SELECT id, username, name, credit, loja_online, msgcli_config FROM users WHERE id=$1 AND role='loja'", [loja_id]);
        const loja = ur.rows[0]; if (!loja || !loja.loja_online) continue; // loja fechada: espera
        const cfg = config(loja);
        const fr = await pool.query("SELECT * FROM msgcli_fila WHERE loja_id=$1 AND status='pendente' AND agendado_para <= $2 ORDER BY agendado_para, id LIMIT 1", [loja_id, Date.now()]);
        const m = fr.rows[0]; if (!m) continue;
        if (m.tipo !== 'promo' && sp.min < (horaMin(cfg.horario) || 0)) continue; // automaticas so a partir do horario
        const bloq = await Promise.resolve(saldoBloqueadoLoja(loja.username)).then((v) => parseFloat(v) || 0).catch(() => 0);
        if ((parseFloat(loja.credit) || 0) - bloq < PRECO_MSG) continue; // sem saldo: espera
        const trava = await pool.query("UPDATE msgcli_fila SET status='enviando', tentativas=tentativas+1 WHERE id=$1 AND status='pendente' RETURNING id", [m.id]);
        if (!trava.rows.length) continue;
        ultimoEnvio[loja_id] = Date.now() + intervaloAleatorio();
        try {
          await axios.post(lojaBotUrl + '/api/send-message', { lojaId: String(loja.username), phone: m.celular, message: m.texto }, { headers: { 'x-bot-secret': lojaBotSecret }, timeout: 90000 });
        } catch (eEnv) {
          const det = (eEnv.response && eEnv.response.data && eEnv.response.data.error) || eEnv.message;
          const numeroRuim = /nao encontrado/i.test(det);
          await pool.query("UPDATE msgcli_fila SET status=$2, erro=$3 WHERE id=$1", [m.id, numeroRuim || m.tentativas + 1 >= 5 ? 'erro' : 'pendente', String(det).slice(0, 300)]);
          continue;
        }
        await pool.query("UPDATE msgcli_fila SET status='enviado', enviado_em=NOW(), erro=NULL WHERE id=$1", [m.id]);
        try {
          await pool.query('UPDATE users SET credit = COALESCE(credit,0) - $1 WHERE id=$2', [PRECO_MSG, loja.id]);
          const nomeTipo = { ausente: 'cliente ausente', nunca: 'cliente que nunca pediu', promo: 'promoção' }[m.tipo] || m.tipo;
          await pool.query('INSERT INTO loja_wallet_events (loja_id, tipo, valor, descricao) VALUES ($1,$2,$3,$4)', [loja.id, TIPO_EVENTO, PRECO_MSG, 'Mensagem WhatsApp (' + nomeTipo + ')']);
          await pool.query('UPDATE platform_wallet SET balance = balance + $1, total_ganho = total_ganho + $1, updated_at=NOW() WHERE id=1', [PRECO_MSG]);
          await pool.query('INSERT INTO platform_events (tipo, valor, descricao) VALUES ($1,$2,$3)', ['receita_' + TIPO_EVENTO, PRECO_MSG, 'Mensagem pro cliente - ' + nomeTipo + ' (' + (loja.name || loja.username) + ')']);
        } catch (eCob) { console.error('[MSG CLIENTES] cobrança:', eCob.message); }
      }
    } catch (e) { console.error('[MSG CLIENTES] enviar:', e.message); }
    finally { rodando = false; }
  }
  if (!ctx.semTimers) {
    setTimeout(gerarAutomaticas, 2 * 60 * 1000); setInterval(gerarAutomaticas, 15 * 60 * 1000);
    setInterval(enviarFila, 1000);
  }
  return { gerarAutomaticas, enviarFila, montar, PRECO_MSG, _ultimoEnvio: ultimoEnvio };
};
