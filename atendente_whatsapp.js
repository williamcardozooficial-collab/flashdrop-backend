'use strict';
// ===== PREMIUM: ATENDENTE DO CARDAPIO NO WHATSAPP (robo por numeros, sem IA) =====
// O robo do WhatsApp DA LOJA atende o cliente sozinho: saudacao com menu (1 cardapio virtual, 2 pedir por aqui,
// 3 falar com atendente), categorias -> produtos -> opcoes (mesmas regras do cardapio: obrigatorio, quantidade,
// preco) -> observacao, um item por vez; endereco (salvos do cadastro/ultimo pedido, ou rua -> numero -> bairro ->
// casa/apto -> referencia; se nao achar, pede a localizacao do WhatsApp; se nao der, chama a loja); forma de pagamento
// (as que a loja marcou, com os avisos); resumo; e cria o pedido igual ao do cardapio (POST /orders).
// So com a loja online (cardapio aberto) e so em conversa privada. Se alguem da loja responder pelo celular, ou clicar
// em "Assumir" no painel, o robo para naquela conversa (30 min, ou ate a loja clicar em "Devolver pro robo"). R$ 0,10 por mensagem enviada pelo robo (7 dias gratis
// na 1a vez); teto de 40 mensagens cobradas por conversa sem pedido -> passa pra loja.
const PRECO_PIX = 0.50; const PRECO_MSG = 0.07;
const DIAS_TESTE = 7;
const TETO_SEM_PEDIDO = 40;
const PAUSA_MS = 30 * 60 * 1000;
const EXPIRA_MS = 30 * 60 * 1000;
const TL = require('./tele_loja');
const RECUPERAR_MS = 12 * 3600 * 1000; // resposta ao aviso de carrinho abandonado vale 12h
const CARRINHO_MIN = 30; // minutos sem finalizar no cardapio pro robo avisar
const CARRINHO_HORAS = 3; // so avisa carrinhos de ate 3h atras
const INATIVO_MS = 10 * 60 * 1000; // cliente parado no meio do pedido: encerra e avisa
const TIPO_EVENTO = 'premium_atendente_whatsapp';
const LINK_CARDAPIO = 'https://flashdrop-frontend-six.vercel.app/cardapio/';
const UA = { 'User-Agent': 'FlashDropDelivery/1.0 (atendente whatsapp)' };

module.exports = function instalarAtendente(ctx) {
  const { app, pool, axios, tokenDe, saldoBloqueadoLoja, lojaBotSecret, calcTele, disponibilidadePagamento, estadoFuncionamento, configFuncionamento } = ctx;
  const porta = ctx.porta || process.env.PORT || 3000;
  const urlInterna = ctx.urlInterna || ('http://127.0.0.1:' + porta);
  app.locals.atendCriando = app.locals.atendCriando || new Set();
  const r2 = (v) => Math.round((parseFloat(v) || 0) * 100) / 100;
  // Quantidade minima (minimos.js): o produto entra como UMA linha com qtd (preco unitario x qtd) e sem observacao
  const qtdL = (i) => Math.max(1, parseInt(i && i.qtd, 10) || 1);
  const valL = (i) => (parseFloat(i && i.preco) || 0) * qtdL(i);
  const qMin = (p) => { const q = parseInt(p && p.qtd_min, 10) || 0; return q > 1 ? q : 0; };
  const reais = (v) => 'R$ ' + r2(v).toFixed(2).replace('.', ',');
  const soDig = (t) => String(t || '').replace(/\D/g, '');
  const fim10 = (t) => soDig(t).slice(-10);
  // Telefone no padrao do sistema: DDD + numero (11 digitos). O WhatsApp manda com 55 na frente e, as vezes,
  // sem o 9 do celular (ex: 555491234567) - aqui vira 54991234567, igual ao cadastro e aos pedidos.
  function telBR(t) {
    let d = soDig(t);
    if ((d.length === 12 || d.length === 13) && d.startsWith('55')) d = d.slice(2);
    if (d.length === 10 && /[6-9]/.test(d[2])) d = d.slice(0, 2) + '9' + d.slice(2);
    return d;
  }
  const NUM = ['0️⃣', '1️⃣', '2️⃣', '3️⃣', '4️⃣', '5️⃣', '6️⃣', '7️⃣', '8️⃣', '9️⃣', '🔟'];
  const n = (i) => (NUM[i] || (i + ')')) + ' ';

  async function criar() {
    const qs = [
      'ALTER TABLE users ADD COLUMN IF NOT EXISTS atend_ativo BOOLEAN DEFAULT false',
      'ALTER TABLE users ADD COLUMN IF NOT EXISTS atend_teste_ate BIGINT',
      "ALTER TABLE users ADD COLUMN IF NOT EXISTS atend_formas VARCHAR(60) DEFAULT 'dinheiro,cartao,pix'",
      'ALTER TABLE users ADD COLUMN IF NOT EXISTS cobpix_teste_ate BIGINT',
      'ALTER TABLE users ADD COLUMN IF NOT EXISTS loja_online_desde BIGINT',
      'ALTER TABLE users ADD COLUMN IF NOT EXISTS agend_ativo BOOLEAN DEFAULT false',
      'ALTER TABLE users ADD COLUMN IF NOT EXISTS preparo_min INTEGER DEFAULT 0',
      'ALTER TABLE users ADD COLUMN IF NOT EXISTS loja_horarios_semana TEXT',
      'ALTER TABLE produtos ADD COLUMN IF NOT EXISTS preparo_min INTEGER',
      "ALTER TABLE users ADD COLUMN IF NOT EXISTS loja_cardapio_entrega VARCHAR(12) DEFAULT 'flashdrop'",
      'ALTER TABLE users ADD COLUMN IF NOT EXISTS loja_entrega_valor NUMERIC(10,2) DEFAULT 0',
      'ALTER TABLE users ADD COLUMN IF NOT EXISTS loja_entrega_tabela JSONB',
      'ALTER TABLE orders ADD COLUMN IF NOT EXISTS comprovante_em BIGINT',
      'ALTER TABLE users ADD COLUMN IF NOT EXISTS atend_ligado_em BIGINT',
      // Hora em que a loja ficou online (vale pra qualquer lugar que liga a loja): o robo responde so mensagens dai em diante
      `CREATE OR REPLACE FUNCTION fd_loja_online_desde() RETURNS trigger AS $$ BEGIN
         IF NEW.loja_online IS TRUE AND (OLD.loja_online IS DISTINCT FROM TRUE) THEN NEW.loja_online_desde := (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint; END IF;
         IF NEW.atend_ativo IS TRUE AND (OLD.atend_ativo IS DISTINCT FROM TRUE) THEN NEW.atend_ligado_em := (EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::bigint; END IF;
         RETURN NEW; END $$ LANGUAGE plpgsql`,
      'DROP TRIGGER IF EXISTS trg_fd_loja_online_desde ON users',
      'CREATE TRIGGER trg_fd_loja_online_desde BEFORE UPDATE ON users FOR EACH ROW EXECUTE FUNCTION fd_loja_online_desde()',
      'ALTER TABLE users ADD COLUMN IF NOT EXISTS atend_sug_ativo BOOLEAN DEFAULT false',
      'ALTER TABLE users ADD COLUMN IF NOT EXISTS atend_sug_cat VARCHAR(120)',
      'ALTER TABLE users ADD COLUMN IF NOT EXISTS atend_sug_prods TEXT',
      'ALTER TABLE users ADD COLUMN IF NOT EXISTS atend_sug_texto VARCHAR(200)',
      'ALTER TABLE orders ADD COLUMN IF NOT EXISTS cobpix_enviada BOOLEAN DEFAULT false',
      'ALTER TABLE orders ADD COLUMN IF NOT EXISTS cobpix_valor NUMERIC(10,2)',
      `CREATE TABLE IF NOT EXISTS atend_sessao (id SERIAL PRIMARY KEY, loja_id INTEGER NOT NULL, telefone VARCHAR(20) NOT NULL, chat_id TEXT,
         estado JSONB DEFAULT '{}', cobradas INTEGER DEFAULT 0, pausado_ate BIGINT DEFAULT 0, motivo_pausa VARCHAR(30),
         atualizado_em BIGINT DEFAULT 0, criado_em TIMESTAMP DEFAULT NOW(), UNIQUE (loja_id, telefone))`,
      'ALTER TABLE atend_sessao ADD COLUMN IF NOT EXISTS acum_valor NUMERIC(10,2) DEFAULT 0',
      'ALTER TABLE atend_sessao ADD COLUMN IF NOT EXISTS acum_msgs INTEGER DEFAULT 0',
      'ALTER TABLE atend_sessao ADD COLUMN IF NOT EXISTS acum_inicio BIGINT'
    ];
    for (const q of qs) { try { await pool.query(q); } catch (e) { console.error('[ATENDENTE] banco:', e.message); } }
  }
  const pronto = criar();

  function estadoLoja(u) {
    const t = parseInt(u.atend_teste_ate, 10) || 0; const agora = Date.now();
    return { ativo: !!u.atend_ativo, em_teste: t > agora, teste_ate: t || null, teste_usado: !!t, dias_teste_restantes: t > agora ? Math.ceil((t - agora) / 86400000) : 0, preco: PRECO_MSG,
      formas: formasAtend(u), pix_tem_chave: !!(u.cobpix_chave && u.cobpix_nome), preco_pix: PRECO_PIX,
      sugestao: { ativo: !!u.atend_sug_ativo, categoria: u.atend_sug_cat || '', produtos: idsSug(u), texto: u.atend_sug_texto || '' } };
  }
  const TEXTO_SUG = '🥤 Que tal uma bebida pra acompanhar?';
  function idsSug(u) { return String(u.atend_sug_prods || '').split(',').map((x) => parseInt(x, 10)).filter((x) => x > 0); }
  // Formas que a loja marcou pro robo oferecer: dinheiro, cartao, pix
  // maquina_loja = maquina de cartao com entregador da loja (sem ida e volta); maquina_fd = com entregador Flash Drop (ida e volta)
  const FORMAS_ATEND = ['dinheiro', 'aprox', 'maquina_loja', 'maquina_fd', 'pix'];
  const FORMAS_VELHAS = { cartao: ['aprox', 'maquina_loja', 'maquina_fd'], maquina: ['maquina_loja', 'maquina_fd'] };
  function formasAtend(u) {
    // aprox = cartao por aproximacao (so com entrega do Flash Drop); maquina = maquina de cartao. 'cartao' antigo = as duas.
    const v = u.atend_formas === null || u.atend_formas === undefined ? 'dinheiro,aprox,maquina_loja,maquina_fd,pix' : String(u.atend_formas);
    const out = [];
    v.split(',').map((x) => x.trim()).forEach((x) => { (FORMAS_VELHAS[x] || [x]).forEach((y) => { if (FORMAS_ATEND.indexOf(y) !== -1 && out.indexOf(y) === -1) out.push(y); }); });
    return out;
  }
  async function lojaDoToken(req, res) {
    const lj = tokenDe(req, 'loja'); if (!lj) { res.status(401).json({ error: 'Faça login de novo na loja.' }); return null; }
    const r = await pool.query("SELECT id, username, atend_ativo, atend_teste_ate, atend_formas, cobpix_chave, cobpix_nome, atend_sug_ativo, atend_sug_cat, atend_sug_prods, atend_sug_texto FROM users WHERE id=$1 AND role='loja'", [lj.id]);
    if (!r.rows.length) { res.status(404).json({ error: 'Loja não encontrada.' }); return null; }
    return r.rows[0];
  }
  const segredoOk = (req) => (req.headers['x-bot-secret'] || '') === lojaBotSecret;

  // ---------- rotas da loja ----------
  app.get('/atendente/config', async (req, res) => {
    try { await pronto; const u = await lojaDoToken(req, res); if (!u) return; res.json(estadoLoja(u)); }
    catch (e) { res.status(500).json({ error: e.message }); }
  });
  app.post('/atendente/config', async (req, res) => {
    try {
      await pronto; const u = await lojaDoToken(req, res); if (!u) return;
      const b = req.body || {};
      if (Array.isArray(b.formas)) {
        const fs = b.formas.map(String).filter((x) => FORMAS_ATEND.indexOf(x) !== -1);
        if (!fs.length) return res.status(400).json({ error: 'Deixe pelo menos uma forma de pagamento marcada.' });
        await pool.query('UPDATE users SET atend_formas=$2 WHERE id=$1', [u.id, fs.join(',')]);
      }
      if (b.sugestao && typeof b.sugestao === 'object') {
        const sg = b.sugestao;
        const ids = (Array.isArray(sg.produtos) ? sg.produtos : []).map((x) => parseInt(x, 10)).filter((x) => x > 0).slice(0, 9);
        const cat = String(sg.categoria || '').slice(0, 120);
        if (sg.ativo && !cat && !ids.length) return res.status(400).json({ error: 'Escolha a categoria (ou os produtos) pra sugerir.' });
        await pool.query('UPDATE users SET atend_sug_ativo=$2, atend_sug_cat=$3, atend_sug_prods=$4, atend_sug_texto=$5 WHERE id=$1', [u.id, !!sg.ativo, cat || null, ids.join(',') || null, String(sg.texto || '').trim().slice(0, 200) || null]);
      }
      let r;
      if (b.ativo !== undefined) {
        r = await pool.query('UPDATE users SET atend_ativo=$2, atend_teste_ate=CASE WHEN $2 AND atend_teste_ate IS NULL THEN $3::bigint ELSE atend_teste_ate END WHERE id=$1 RETURNING id, username, atend_ativo, atend_teste_ate, atend_formas, cobpix_chave, cobpix_nome, atend_sug_ativo, atend_sug_cat, atend_sug_prods, atend_sug_texto', [u.id, !!b.ativo, Date.now() + DIAS_TESTE * 86400000]);
      } else r = await pool.query('SELECT id, username, atend_ativo, atend_teste_ate, atend_formas, cobpix_chave, cobpix_nome, atend_sug_ativo, atend_sug_cat, atend_sug_prods, atend_sug_texto FROM users WHERE id=$1', [u.id]);
      res.json(Object.assign({ ok: true }, estadoLoja(r.rows[0])));
    } catch (e) { res.status(500).json({ error: e.message }); }
  });
  // Conversas que o robo esta atendendo agora (janelinha do painel)
  app.get('/atendente/conversas', async (req, res) => {
    try {
      await pronto; const u = await lojaDoToken(req, res); if (!u) return;
      const r = await pool.query("SELECT telefone, estado->>'etapa' AS etapa, estado->>'nome' AS nome, estado, pausado_ate, motivo_pausa, atualizado_em FROM atend_sessao WHERE loja_id=$1 AND (atualizado_em > $2 OR pausado_ate > $3) ORDER BY atualizado_em DESC LIMIT 20", [u.id, Date.now() - EXPIRA_MS, Date.now()]);
      const agora = Date.now();
      res.json(r.rows.map((x) => ({
        telefone: x.telefone, nome: x.nome || null, etapa: x.etapa,
        pausado: (parseInt(x.pausado_ate, 10) || 0) > agora, pediu_atendente: x.motivo_pausa === 'pediu_atendente' && (parseInt(x.pausado_ate, 10) || 0) > agora,
        motivo: x.motivo_pausa || null, rascunho: rascunhoDe(x.estado)
      })).filter((x) => (x.etapa && x.etapa !== 'fim' && !x.pausado) || (x.pausado && x.motivo !== 'pedido_feito')));
    } catch (e) { res.status(500).json({ error: e.message }); }
  });
  // O que o robo ja montou com o cliente (pra aba no "Novo pedido" da loja ir se preenchendo)
  function rascunhoDe(est) {
    if (typeof est === 'string') { try { est = JSON.parse(est); } catch (e) { est = {}; } }
    est = est || {}; const e = est.end || {};
    const comp = [e.complemento, e.bloco ? 'Bloco ' + e.bloco : '', e.apto ? 'Apto ' + e.apto : ''].filter(Boolean).join(' ');
    return {
      nome: est.nome || '', etapa: est.etapa || '',
      itens: (est.carrinho || []).map((i) => ({ id: i.id || null, nome: (qtdL(i) > 1 ? qtdL(i) + 'x ' : '') + i.nome, preco: r2(valL(i)), adicionais: i.adicionais || [], obs: i.obs || '' })),
      end: (e.rua || e.lat) ? { rua: e.rua || '', numero: e.numero || '', complemento: comp, bairro: e.bairro || '', cidade: e.cidade || '', ref: e.ref || '', lat: e.lat || null, lng: e.lng || null } : null,
      km: est.km || null, tele: est.tele || est.teleBase || null, pag: est.pag || null, troco: est.troco || null
    };
  }
  app.post('/atendente/assumir', async (req, res) => {
    try {
      await pronto; const u = await lojaDoToken(req, res); if (!u) return;
      const tel = telBR(req.body && req.body.telefone);
      await pool.query("UPDATE atend_sessao SET pausado_ate=$3, motivo_pausa='loja_assumiu' WHERE loja_id=$1 AND telefone=$2", [u.id, tel, Date.now() + PAUSA_MS]);
      res.json({ ok: true });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  // A loja terminou de atender: o robo volta a responder essa conversa (comeca do menu na proxima mensagem)
  app.post('/atendente/devolver', async (req, res) => {
    try {
      await pronto; const u = await lojaDoToken(req, res); if (!u) return;
      const tel = telBR(req.body && req.body.telefone);
      await pool.query("UPDATE atend_sessao SET pausado_ate=0, motivo_pausa=NULL, estado=$3, cobradas=0, atualizado_em=0 WHERE loja_id=$1 AND telefone=$2", [u.id, tel, JSON.stringify({ etapa: 'novo' })]);
      res.json({ ok: true });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  // ---------- rotas do robo da loja ----------
  // Quais lojas precisam ficar acordadas lendo mensagens (atendente ligado + loja online)
  app.get('/atendente/lojas-ativas', async (req, res) => {
    try {
      if (!segredoOk(req)) return res.status(403).json({ error: 'Unauthorized' });
      await pronto;
      const r = await pool.query("SELECT username, loja_online_desde, atend_ligado_em FROM users WHERE role='loja' AND atend_ativo=true AND loja_online=true");
      const desde = {};
      r.rows.forEach((x) => { const d = Math.max(parseInt(x.loja_online_desde, 10) || 0, parseInt(x.atend_ligado_em, 10) || 0); if (d) desde[x.username] = d; });
      res.json({ lojas: r.rows.map((x) => x.username), desde });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });
  // Cliente mandou foto/arquivo no WhatsApp da loja: se tem pedido no Pix aguardando, marca "mandou o comprovante"
  app.post('/atendente/comprovante', async (req, res) => {
    try {
      if (!segredoOk(req)) return res.status(403).json({ error: 'Unauthorized' });
      await pronto;
      const b = req.body || {}; const tel = telBR(b.phone); if (tel.length < 10) return res.json({ ok: false });
      const r = await pool.query(`UPDATE orders SET comprovante_em=$3 WHERE id = (
          SELECT id FROM orders WHERE loja_user=$1 AND right(regexp_replace(COALESCE(telefone_cliente,''),'\\D','','g'),8)=$2
            AND status NOT IN ('cancelado','entregue') AND created_at > NOW() - INTERVAL '6 hours'
            AND (tipo_pagamento IN ('pix_direto','pix') OR obs_entrega_loja LIKE '%Cliente vai pagar: PIX%')
          ORDER BY id DESC LIMIT 1) RETURNING id`, [String(b.lojaId || ''), tel.slice(-8), Date.now()]);
      if (r.rows.length) console.log('[ATENDENTE] comprovante do pedido #' + r.rows[0].id);
      res.json({ ok: !!r.rows.length, pedido: r.rows.length ? r.rows[0].id : null });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });
  // Alguem da loja respondeu pelo celular: o robo para nessa conversa
  app.post('/atendente/loja-respondeu', async (req, res) => {
    try {
      if (!segredoOk(req)) return res.status(403).json({ error: 'Unauthorized' });
      await pronto;
      const b = req.body || {}; const tel = telBR(b.phone);
      const lr = await pool.query("SELECT id FROM users WHERE role='loja' AND (username=$1 OR id::text=$1)", [String(b.lojaId || '')]);
      if (lr.rows.length && tel) await pool.query("UPDATE atend_sessao SET pausado_ate=$3, motivo_pausa='loja_respondeu' WHERE loja_id=$1 AND telefone=$2", [lr.rows[0].id, tel, Date.now() + PAUSA_MS]);
      res.json({ ok: true });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });
  // Mensagem do cliente -> respostas do robo
  app.post('/atendente/mensagem', async (req, res) => {
    try {
      if (!segredoOk(req)) return res.status(403).json({ error: 'Unauthorized' });
      await pronto;
      res.json({ respostas: await processar(req.body || {}) });
    } catch (e) { console.error('[ATENDENTE] mensagem:', e.message); res.json({ respostas: [] }); }
  });

  // ---------- dados ----------
  async function dadosLoja(lojaRef) {
    const r = await pool.query("SELECT id, username, name, slug, custom_id, address, lat, lng, credit, loja_online, loja_formas_pagamento, pix_key, pix_nome, cobpix_nome, cobpix_tipo, cobpix_chave, cobpix_teste_ate, atend_ativo, atend_teste_ate, atend_formas, atend_sug_ativo, atend_sug_cat, atend_sug_prods, atend_sug_texto, loja_entrega_modo, loja_entrega_valor, loja_entrega_tabela, loja_cardapio_entrega, agend_ativo, preparo_min, loja_horarios_semana FROM users WHERE role='loja' AND (username=$1 OR id::text=$1)", [String(lojaRef || '')]);
    return r.rows[0] || null;
  }
  async function cardapio(loja) {
    const cats = (await pool.query('SELECT id, nome, ordem FROM categorias_loja WHERE loja_id=$1 ORDER BY ordem ASC, id ASC', [loja.id])).rows;
    const prods = (await pool.query('SELECT * FROM produtos WHERE loja_id=$1 AND ativo IS NOT FALSE ORDER BY ordem, nome', [loja.id])).rows;
    const usados = new Set(); const lista = [];
    for (const c of cats) {
      const ps = prods.filter((p) => String(p.categoria) === String(c.nome) || String(p.categoria) === String(c.id));
      ps.forEach((p) => usados.add(p.id));
      if (ps.length) lista.push({ nome: c.nome, prods: ps });
    }
    const resto = prods.filter((p) => !usados.has(p.id));
    if (resto.length) lista.push({ nome: 'Outros', prods: resto });
    return lista;
  }
  const varsDe = (p) => { let v = p.variacoes; if (typeof v === 'string') { try { v = JSON.parse(v); } catch (e) { v = []; } } return Array.isArray(v) ? v.filter((g) => g && Array.isArray(g.opcoes) && g.opcoes.length) : []; };
  const nomeProd = (p) => String(p.nome || '').replace(/^\d+\s*-\s*/, '');
  function cidadeLoja(loja) { try { const a = JSON.parse(loja.address || '{}'); return a.cidade || 'Caxias do Sul'; } catch (e) { return 'Caxias do Sul'; } }
  function enderecoLoja(loja) { try { const a = JSON.parse(loja.address || '{}'); return { texto: [a.rua && (a.rua + (a.num ? ' ' + a.num : '')), a.bairro, a.cidade].filter(Boolean).join(', ') || loja.address, bairro: a.bairro || null }; } catch (e) { return { texto: loja.address || '', bairro: null }; } }

  // ---------- endereco ----------
  async function bairrosDaRua(rua, cidade) {
    try {
      const r = await axios.get('https://nominatim.openstreetmap.org/search', { params: { street: rua, city: cidade, state: 'Rio Grande do Sul', country: 'Brasil', format: 'json', addressdetails: 1, limit: 15 }, headers: UA, timeout: 12000 });
      const vistos = new Map();
      for (const x of r.data || []) {
        const a = x.address || {}; const b = a.suburb || a.neighbourhood || a.quarter || a.city_district || null;
        const ruaNome = a.road || a.pedestrian || null;
        if (b && !vistos.has(b.toLowerCase())) vistos.set(b.toLowerCase(), { bairro: b, rua: ruaNome, lat: parseFloat(x.lat), lng: parseFloat(x.lon) });
      }
      return [...vistos.values()].slice(0, 8);
    } catch (e) { return null; }
  }
  async function geocodificar(end) {
    try {
      const key = process.env.GOOGLE_MAPS_KEY;
      if (key) {
        const r = await axios.get('https://maps.googleapis.com/maps/api/geocode/json', { params: { address: end + ', Brasil', key, region: 'br' }, timeout: 10000 });
        const x = r.data && r.data.results && r.data.results[0];
        if (x && x.geometry && !/APPROXIMATE/.test(x.geometry.location_type || '')) return { lat: x.geometry.location.lat, lng: x.geometry.location.lng };
      }
    } catch (e) {}
    try {
      const r = await axios.get('https://nominatim.openstreetmap.org/search', { params: { q: end + ', Brasil', format: 'json', limit: 1 }, headers: UA, timeout: 10000 });
      if (r.data && r.data[0]) return { lat: parseFloat(r.data[0].lat), lng: parseFloat(r.data[0].lon) };
    } catch (e) {}
    return null;
  }
  // Rua que a busca gratuita nao achou (erro de digitacao, sem acento, faltando letra): tenta no Google,
  // que corrige o nome. So aceita se cair numa rua de verdade na mesma cidade.
  const semAc = (x) => String(x || '').normalize('NFD').replace(/[\u0300-\u036f]/g, '').toLowerCase().trim();
  async function ruaPeloGoogle(rua, numero, cidade) {
    const key = process.env.GOOGLE_MAPS_KEY; if (!key || !rua) return null;
    try {
      const r = await axios.get('https://maps.googleapis.com/maps/api/geocode/json', { params: { address: [rua, numero, cidade, 'RS', 'Brasil'].filter(Boolean).join(', '), key, region: 'br', language: 'pt-BR' }, timeout: 10000 });
      for (const x of (r.data && r.data.results) || []) {
        const tipos = x.types || []; if (!tipos.some((t) => /street_address|route|premise|subpremise/.test(t))) continue;
        const comp = (t) => { const c = (x.address_components || []).find((a) => (a.types || []).indexOf(t) !== -1); return c ? c.long_name : ''; };
        const cid = comp('administrative_area_level_2') || comp('locality');
        if (cidade && cid && semAc(cid) !== semAc(cidade)) continue;
        const nomeRua = comp('route'); if (!nomeRua) continue;
        return { rua: nomeRua, bairro: comp('sublocality_level_1') || comp('sublocality') || comp('neighborhood') || '', lat: x.geometry.location.lat, lng: x.geometry.location.lng };
      }
    } catch (e) {}
    return null;
  }
  // Sugestoes de endereco do Google (ate 5, como no Google Maps), so na cidade da loja
  async function sugerirRuas(rua, numero, cidade, perto) {
    const key = process.env.GOOGLE_MAPS_KEY; if (!key || !rua) return [];
    const input = [rua, numero].filter(Boolean).join(', ') + (cidade ? ', ' + cidade : '');
    const daCidade = (txt) => !cidade || semAc(txt).indexOf(semAc(cidade)) !== -1;
    const limpar = (txt) => String(txt || '').replace(/,?\s*(Brasil|Brazil)$/i, '').replace(/\s*-\s*RS$/i, '').replace(new RegExp(',?\\s*' + (cidade || '#').replace(/[.*+?^${}()|[\]\\]/g, '\\$&') + '\\s*$', 'i'), '').trim();
    let lista = [];
    try { // API classica
      const params = { input, key, language: 'pt-BR', components: 'country:br', types: 'address' };
      if (perto) { params.location = perto.lat + ',' + perto.lng; params.radius = 30000; }
      const r = await axios.get('https://maps.googleapis.com/maps/api/place/autocomplete/json', { params, timeout: 10000 });
      if (r.data && r.data.status && ['OK', 'ZERO_RESULTS'].indexOf(r.data.status) === -1) console.error('[ATENDENTE] sugestoes Google:', r.data.status, r.data.error_message || '');
      lista = ((r.data && r.data.predictions) || []).map((x) => x.description);
    } catch (e) { console.error('[ATENDENTE] sugestoes Google:', e.message); }
    if (!lista.length) {
      try { // API nova (se a classica nao estiver liberada)
        const body = { input, languageCode: 'pt-BR', includedRegionCodes: ['br'] };
        if (perto) body.locationBias = { circle: { center: { latitude: perto.lat, longitude: perto.lng }, radius: 30000 } };
        const r = await axios.post('https://places.googleapis.com/v1/places:autocomplete', body, { headers: { 'X-Goog-Api-Key': key }, timeout: 10000 });
        lista = ((r.data && r.data.suggestions) || []).map((x) => x.placePrediction && x.placePrediction.text && x.placePrediction.text.text).filter(Boolean);
      } catch (e) { console.error('[ATENDENTE] sugestoes Google (nova):', (e.response && e.response.status) || e.message); }
    }
    const vistos = new Set();
    return lista.filter(daCidade).map((d) => ({ consulta: d, texto: limpar(d) })).filter((x) => { const k = semAc(x.texto); if (!x.texto || vistos.has(k)) return false; vistos.add(k); return true; }).slice(0, 5);
  }
  async function reverso(lat, lng) {
    try {
      const r = await axios.get('https://nominatim.openstreetmap.org/reverse', { params: { lat, lon: lng, format: 'json' }, headers: UA, timeout: 10000 });
      const a = (r.data && r.data.address) || {};
      return { rua: a.road || a.pedestrian || a.street || '', bairro: a.suburb || a.neighbourhood || a.city_district || a.quarter || '', cidade: a.city || a.town || a.village || a.municipality || '', numero: a.house_number || '' };
    } catch (e) { return {}; }
  }
  // Coordenada da loja: a salva no cadastro; sem ela, acha pelo endereco da loja (igual o cardapio online faz)
  const cacheCoordLoja = new Map();
  async function coordLoja(loja) {
    const la = parseFloat(loja.lat), lo = parseFloat(loja.lng);
    if (isFinite(la) && isFinite(lo) && la !== 0 && lo !== 0) return { lat: la, lng: lo };
    const c = cacheCoordLoja.get(loja.id); if (c && Date.now() - c.em < 6 * 3600000) return c.v;
    const e = enderecoLoja(loja); let v = null;
    if (e.texto) { const g = await geocodificar(e.texto + ', Brasil'); if (g && isFinite(parseFloat(g.lat))) v = { lat: parseFloat(g.lat), lng: parseFloat(g.lng) }; }
    if (!v) console.error('[ATENDENTE] loja ' + loja.username + ' sem coordenada e sem endereço localizável: tele vai pelo mínimo');
    cacheCoordLoja.set(loja.id, { v, em: Date.now() }); return v;
  }
  // km de moto da loja ate o cliente: SEMPRE pela rota (estrada), nunca linha reta. Sem rota -> km null
  async function kmEntrega(loja, est) {
    const L = await coordLoja(loja); const la = parseFloat(est.end && est.end.lat), lo = parseFloat(est.end && est.end.lng);
    if (!L || !isFinite(la) || !isFinite(lo)) { console.error('[ATENDENTE] tele sem km (loja ' + loja.username + (L ? '' : ' sem coordenada') + (isFinite(la) ? '' : ', cliente sem coordenada') + ')'); return { km: null, L }; }
    est.coordLoja = L;
    let km = await kmRota(L.lat, L.lng, la, lo);
    if (km === null) { await new Promise((r) => setTimeout(r, 1500)); km = await kmRota(L.lat, L.lng, la, lo); }
    if (km === null) km = await kmGoogle(L.lat, L.lng, la, lo);
    if (km === null) console.error('[ATENDENTE] rota não calculada (loja ' + loja.username + ')');
    return { km: km === null ? null : Math.round(km * 10) / 10, L };
  }
  async function kmGoogle(la1, lo1, la2, lo2) {
    const key = process.env.GOOGLE_MAPS_KEY; if (!key) return null;
    try {
      const r = await axios.get('https://maps.googleapis.com/maps/api/directions/json', { params: { origin: la1 + ',' + lo1, destination: la2 + ',' + lo2, mode: 'driving', key }, timeout: 10000 });
      const l = r.data && r.data.routes && r.data.routes[0] && r.data.routes[0].legs && r.data.routes[0].legs[0];
      if (l && l.distance && l.distance.value) return l.distance.value / 1000;
    } catch (e) {}
    return null;
  }
  async function kmRota(la1, lo1, la2, lo2) {
    try {
      const r = await axios.get('https://router.project-osrm.org/route/v1/driving/' + lo1 + ',' + la1 + ';' + lo2 + ',' + la2, { params: { overview: 'false' }, timeout: 10000 });
      if (r.data && r.data.code === 'Ok' && r.data.routes && r.data.routes[0]) return r.data.routes[0].distance / 1000;
    } catch (e) {}
    return null;
  }
  async function enderecosSalvos(loja, tel) {
    const lista = [];
    try {
      const c = (await pool.query("SELECT * FROM clientes_loja WHERE loja_id=$1 AND right(regexp_replace(celular,'\\D','','g'),10)=$2 LIMIT 1", [loja.id, fim10(tel)])).rows[0];
      if (c) {
        if (c.rua) lista.push({ rua: c.rua, numero: c.numero || '', complemento: c.complemento || '', bairro: c.bairro || '', cidade: c.cidade || cidadeLoja(loja) });
        if (c.rua2) lista.push({ rua: c.rua2, numero: c.numero2 || '', complemento: c.complemento2 || '', bairro: c.bairro2 || '', cidade: c.cidade2 || c.cidade || cidadeLoja(loja) });
      }
      const o = (await pool.query("SELECT endereco_entrega, bairro_destino, complemento_entrega, entrega_lat, entrega_lng FROM orders WHERE loja_user=$1 AND right(regexp_replace(telefone_cliente,'\\D','','g'),10)=$2 AND endereco_entrega IS NOT NULL AND endereco_entrega <> 'Retirada na loja' ORDER BY id DESC LIMIT 1", [loja.username, fim10(tel)])).rows[0];
      if (o) {
        const partes = String(o.endereco_entrega).split(' - ')[0].split(',').map((x) => x.trim());
        const ult = { rua: partes[0] || '', numero: partes[1] || '', bairro: o.bairro_destino || partes[2] || '', cidade: partes[3] || cidadeLoja(loja), complemento: o.complemento_entrega || '', lat: parseFloat(o.entrega_lat) || null, lng: parseFloat(o.entrega_lng) || null, ultimo: true };
        const igual = lista.find((x) => x.rua.toLowerCase() === ult.rua.toLowerCase() && soDig(x.numero) === soDig(ult.numero));
        if (igual) { igual.lat = ult.lat; igual.lng = ult.lng; igual.ultimo = true; } else if (ult.rua) lista.push(ult);
      }
    } catch (e) { console.error('[ATENDENTE] enderecos salvos:', e.message); }
    return lista.slice(0, 3);
  }
  async function nomeConhecido(loja, tel) {
    try {
      const c = (await pool.query("SELECT nome FROM clientes_loja WHERE loja_id=$1 AND right(regexp_replace(celular,'\\D','','g'),10)=$2 LIMIT 1", [loja.id, fim10(tel)])).rows[0];
      const temLetra = (x) => /[a-zà-ú]{2,}/i.test(String(x || '')); // "097" (codigo no lugar do nome) nao vale: pergunta o nome
      if (c && temLetra(c.nome)) return c.nome;
      const o = (await pool.query("SELECT nome_cliente FROM orders WHERE loja_user=$1 AND right(regexp_replace(telefone_cliente,'\\D','','g'),10)=$2 AND nome_cliente IS NOT NULL ORDER BY id DESC LIMIT 1", [loja.username, fim10(tel)])).rows[0];
      return o && temLetra(o.nome_cliente) ? o.nome_cliente : null;
    } catch (e) { return null; }
  }
  const textoEnd = (e) => [e.rua && (e.rua + (e.numero ? ', ' + e.numero : '')), e.complemento, e.bairro].filter(Boolean).join(' - ');

  // ---------- textos ----------
  function saudacao(loja) {
    const h = parseInt(new Date().toLocaleString('en-US', { timeZone: 'America/Sao_Paulo', hour: 'numeric', hour12: false }), 10) % 24;
    return h < 12 ? 'Bom dia' : h < 18 ? 'Boa tarde' : 'Boa noite';
  }
  const msgMenu = (loja) => saudacao(loja) + '! 😊 Bem-vindo(a) à *' + (loja.name || 'loja') + '*.\n\nO que você deseja?\n' + n(1) + 'Fazer pedido pelo cardápio virtual\n' + n(2) + 'Pedir por aqui pelo WhatsApp\n' + n(3) + 'Falar com um atendente\n\nResponda com o número.';
  const linkDe = (loja) => LINK_CARDAPIO + encodeURIComponent(loja.slug || loja.custom_id || 'cardapio');
  function msgCats(cats, temCarrinho) {
    return '📋 *Cardápio*\nQual parte você quer ver?\n\n' + cats.map((c, i) => n(i + 1) + c.nome).join('\n') + '\n\n' + (temCarrinho ? '\n✅ *F* – Finalizar pedido' : '') + '\n' + n(0) + (temCarrinho ? 'Voltar ao seu pedido' : 'Voltar ao início');
  }
  function precoProd(p) {
    if (parseFloat(p.preco) > 0) return reais(p.preco);
    let m = null; varsDe(p).forEach((g) => g.opcoes.forEach((o) => { const x = parseFloat(o.preco); if (x > 0 && (m === null || x < m)) m = x; }));
    return m !== null ? 'a partir de ' + reais(m) : '';
  }
  const msgProds = (cat, temCar) => '*' + String(cat.nome).toUpperCase() + '*\n\n' + cat.prods.map((p, i) => n(i + 1) + nomeProd(p) + (precoProd(p) ? ' – ' + precoProd(p) + (qMin(p) ? ' cada' : '') : '') + (qMin(p) ? ' (mínimo ' + qMin(p) + ' un.)' : '')).join('\n') + '\n\n👉 Escolha *um produto por vez*. Depois você pode adicionar mais.' + (temCar ? '\n✅ *F* – Finalizar pedido' : '') + '\n' + n(0) + 'Voltar às categorias';
  function msgGrupo(p, g) {
    const max = parseInt(g.qtd, 10) || 0;
    const regra = g.obrigatorio ? (max === 1 ? 'Escolha 1 (obrigatório)' : 'Obrigatório' + (max > 1 ? ', escolha até ' + max : ', escolha quantas quiser')) : (max === 1 ? 'Opcional, escolha 1' : 'Opcional' + (max > 1 ? ', escolha até ' + max : ', escolha quantas quiser'));
    return '*' + nomeProd(p).toUpperCase() + '*\n' + g.nome + ' – ' + regra + (max !== 1 ? ' (ex: 1 e 3)' : '') + '\n\n' + g.opcoes.map((o, i) => n(i + 1) + o.nome + (parseFloat(o.preco) > 0 ? ' (+' + reais(o.preco) + ')' : '')).join('\n') + (g.obrigatorio ? '' : '\n' + n(0) + 'Nenhum, continuar');
  }
  // Todos os adicionais numa mensagem so, numerados em sequencia (1, 2, 3... atravessando os grupos)
  function regraGrupo(g) { const max = parseInt(g.qtd, 10) || 0; return g.obrigatorio ? (max === 1 ? 'obrigatório, escolha 1' : 'obrigatório' + (max > 1 ? ', até ' + max : '')) : (max === 1 ? 'opcional, até 1' : 'opcional' + (max > 1 ? ', até ' + max : '')); }
  // Todos os adicionais numa mensagem so: cada grupo com uma letra (A, B, C...) e cada opcao A1, A2, B1...
  const LETRAS = 'ABCDEFGHIJKLMNOPQRSTUVWXYZ';
  function msgAdic(p, gs) {
    let txt = '*' + nomeProd(p).toUpperCase() + '*' + (precoProd(p) ? ' – ' + precoProd(p) : '') + '\n'; // preco 0 (o tamanho define): "a partir de"

    gs.forEach((g, gi) => { const L = LETRAS[gi]; txt += '\n*' + L + ') ' + String(g.nome).toUpperCase() + '* (' + regraGrupo(g) + ')\n' + g.opcoes.map((o, oi) => '*' + L + (oi + 1) + '* – ' + o.nome + (parseFloat(o.preco) > 0 ? ' +' + reais(o.preco) : '')).join('\n') + '\n'; });
    // exemplo montado com as opcoes de verdade: uma do 1o grupo (ou do obrigatorio) e, se der, 2x de outro grupo
    const ex = []; const exNomes = [];
    const g0 = gs.findIndex((g) => g.obrigatorio) >= 0 ? gs.findIndex((g) => g.obrigatorio) : 0;
    ex.push(LETRAS[g0] + '1'); exNomes.push(gs[g0].opcoes[0].nome);
    const g1 = gs.findIndex((g, gi) => gi !== g0 && ((parseInt(g.qtd, 10) || 0) === 0 || (parseInt(g.qtd, 10) || 0) >= 2));
    if (g1 >= 0) { ex.push(LETRAS[g1] + '1', LETRAS[g1] + '1'); exNomes.push('2x ' + gs[g1].opcoes[0].nome); }
    else if ((parseInt(gs[g0].qtd, 10) || 0) !== 1 && gs[g0].opcoes[1]) { ex.push(LETRAS[g0] + '2'); exNomes.push(gs[g0].opcoes[1].nome); }
    const temObrig = gs.some((g) => g.obrigatorio);
    txt += '\n✍️ Responda *numa mensagem só* com os códigos separados por *vírgula*. Pra pedir 2 do mesmo, repita o código.';
    txt += '\nEx: *' + ex.join(', ') + '* = ' + exNomes.join(' e ');
    if (!qMin(p)) txt += '\n📝 Observação vai junto: *' + ex[0] + ', obs sem cebola*';
    if (!temObrig) txt += '\nNão quer nenhum? Responda 0️⃣.';
    return txt;
  }
  function lerAdic(p, gs, texto) {
    let t = String(texto || '').trim(); let obs = '';
    const mo = t.match(/\bobs\b[:.\-\s]*([\s\S]*)$/i);
    if (mo) { obs = mo[1].trim(); t = t.slice(0, mo.index); }
    const pares = [];
    let resto = t.replace(/\b([a-z])\s?(\d{1,2})\b/gi, (m0, L, d) => { pares.push({ gi: LETRAS.indexOf(L.toUpperCase()), oi: parseInt(d, 10) - 1, cod: L.toUpperCase() + d }); return ' '; });
    // so um grupo: aceita numero puro tambem ("1 2")
    if (gs.length === 1) resto = resto.replace(/\b(\d{1,2})\b/g, (m0, d) => { if (d === '0' || d === '00') return m0; pares.push({ gi: 0, oi: parseInt(d, 10) - 1, cod: 'A' + d }); return ' '; });
    const zero = /(^|\s)0(\s|$)/.test(resto); resto = resto.replace(/(^|\s)0(?=\s|$)/g, ' ');
    const sobra = (' ' + resto.replace(/[,;+]/g, ' ') + ' ').replace(/\s(e|mais|com)\s/gi, ' ').replace(/\s+/g, ' ').trim();
    if (!obs && /[a-zà-ú]{3,}/i.test(sobra)) obs = sobra; // "A1 sem cebola" -> obs
    if (!pares.length && !zero && !obs) return { erro: 'Responda com os códigos das opções, ex: *A1* 😉 (a lista está na mensagem acima).' };
    const fora = pares.find((x) => x.gi < 0 || !gs[x.gi] || !gs[x.gi].opcoes[x.oi]);
    if (fora) return { erro: 'O código *' + fora.cod + '* não está na lista 😅 Responda de novo.' };
    const cont = gs.map(() => ({}));
    pares.forEach((x) => { cont[x.gi][x.oi] = (cont[x.gi][x.oi] || 0) + 1; });
    for (let gi = 0; gi < gs.length; gi++) {
      const g = gs[gi]; const max = parseInt(g.qtd, 10) || 0;
      const tot = Object.values(cont[gi]).reduce((a, b) => a + b, 0);
      if (max > 0 && tot > max) return { erro: 'Em *' + LETRAS[gi] + ') ' + String(g.nome).toUpperCase() + '* dá pra escolher até ' + max + ' 😉 Responda de novo.' };
    }
    const faltam = gs.map((g, gi) => (g.obrigatorio && !Object.keys(cont[gi]).length ? gi : -1)).filter((gi) => gi >= 0);
    if (faltam.length) return { faltam, codigos: pares.map((x) => x.cod), obs }; // "0" ou so opcionais: pede so o obrigatorio
    let extra = 0; const ad = [];
    gs.forEach((g, gi) => Object.keys(cont[gi]).map(Number).sort((a, b) => a - b).forEach((oi) => {
      const q = cont[gi][oi]; const o = g.opcoes[oi]; const pr = (parseFloat(o.preco) || 0) * q; extra += pr;
      ad.push(g.nome + ': ' + (q > 1 ? q + 'x ' : '') + o.nome + (pr > 0 ? ' (+R$' + pr.toFixed(2) + ')' : ''));
    }));
    return { extra, ad, obs: obs.slice(0, 200) };
  }
  const totalItens = (car) => car.reduce((s, i) => s + valL(i), 0);
  function linhasCarrinho(car) { return car.map((i, k) => '• ' + (qtdL(i) > 1 ? qtdL(i) + 'x ' : '') + i.nome + (i.adicionais && i.adicionais.length ? ' (' + i.adicionais.map((a) => a.replace(/^[^:]+:\s*/, '').replace(/\s*\(\+R\$[\d.]+\)/, '')).join(', ') + ')' : '') + ' – ' + reais(valL(i)) + (i.obs ? '\n   📝 ' + i.obs : '')).join('\n'); }
  const msgCarrinho = (car) => '🛒 *Seu pedido até agora:*\n' + linhasCarrinho(car) + '\n\nTotal dos produtos: *' + reais(totalItens(car)) + '*\n\nO que deseja fazer?\n' + n(1) + 'Adicionar mais produtos\n' + n(2) + 'Finalizar pedido\n' + n(3) + 'Remover um item';
  const NOME_PAG = { pix_direto: '💸 PIX', dinheiro: '💵 Dinheiro', cartao_credito: '💳 Máquina de cartão (entregador Flash Drop)', cartao_debito: '💳 Máquina de cartão (entregador Flash Drop)', cartao_aproximacao: '💳 Cartão por aproximação', cartao: '💳 Máquina de cartão (entregador da loja)', aprox_loja: '💳 Cartão por aproximação' };
  function formasDe(loja) {
    let f = String(loja.loja_formas_pagamento || '').split(',').map((x) => x.trim()).filter(Boolean);
    if (!f.length) f = ['pix', 'dinheiro', 'cartao_credito'];
    return f.filter((x) => NOME_PAG[x]);
  }
  const AVISO_PAG = {
    dinheiro: '⚠️ O motoboy pode estar sem troco. Nesse caso o troco pode voltar pra você por Pix.',
    cartao_credito: '⚠️ Na máquina de cartão a tele é cobrada ida e volta (o motoboy leva a máquina e volta na loja).',
    cartao_debito: '⚠️ Na máquina de cartão a tele é cobrada ida e volta (o motoboy leva a máquina e volta na loja).',
    cartao_aproximacao: '⚠️ Pagamento no cartão somente por aproximação.'
  };

  // ---------- maquina de conversa ----------
  const TXT_CANCELADO = '❌ Pedido cancelado. Quando quiser pedir, é só mandar um *oi* 😉';
  // SAIR no meio de um pedido (o robo do WhatsApp pergunta antes de tratar como "parar as mensagens automaticas")
  async function cancelarSeEmPedido(lojaRef, phone) {
    const tel = telBR(phone); if (tel.length < 8) return null;
    const lr = await pool.query("SELECT id FROM users WHERE role='loja' AND (username=$1 OR id::text=$1)", [String(lojaRef || '')]);
    if (!lr.rows.length) return null;
    const s = (await pool.query('SELECT * FROM atend_sessao WHERE loja_id=$1 AND telefone=$2', [lr.rows[0].id, tel])).rows[0];
    if (!s) return null;
    const est = s.estado || {}; const agora = Date.now();
    if ((parseInt(s.pausado_ate, 10) || 0) > agora || (parseInt(s.atualizado_em, 10) || 0) < agora - EXPIRA_MS || ['novo', 'menu', 'fim', undefined].indexOf(est.etapa) !== -1) return null;
    await pool.query('UPDATE atend_sessao SET estado=$3, atualizado_em=$4 WHERE loja_id=$1 AND telefone=$2', [lr.rows[0].id, tel, JSON.stringify({ etapa: 'fim', nome: est.nome || null }), agora]);
    return TXT_CANCELADO;
  }
  // (SAIR ficou so pra parar as mensagens automaticas; no pedido, so CANCELAR)
  async function processar(b) {
    const tel = telBR(b.phone); if (tel.length < 8) return [];
    const loja = await dadosLoja(b.lojaId); if (!loja || !loja.atend_ativo || !loja.loja_online) return [];
    // Numero que a loja botou pra receber os avisos: e da propria loja, o robo nao atende como cliente
    try { const av = (await pool.query('SELECT aviso_loja_tel FROM users WHERE id=$1', [loja.id])).rows[0]; if (av && av.aviso_loja_tel && String(av.aviso_loja_tel).replace(/\D/g, '').slice(-8) === tel.slice(-8)) return []; } catch (e) {}
    let s = (await pool.query('SELECT * FROM atend_sessao WHERE loja_id=$1 AND telefone=$2', [loja.id, tel])).rows[0];
    const agora = Date.now();
    if (s && (parseInt(s.pausado_ate, 10) || 0) > agora) return []; // loja atendendo
    if (!s) s = (await pool.query('INSERT INTO atend_sessao (loja_id, telefone, chat_id, estado, atualizado_em) VALUES ($1,$2,$3,$4,$5) ON CONFLICT (loja_id, telefone) DO UPDATE SET chat_id=EXCLUDED.chat_id RETURNING *', [loja.id, tel, b.chatId || null, JSON.stringify({ etapa: 'novo' }), agora])).rows[0];
    let est = s.estado || {};
    const validade = est.etapa === 'recuperar' ? RECUPERAR_MS : EXPIRA_MS; // aviso de carrinho abandonado espera mais pela resposta
    if (!est.etapa || est.etapa === 'fim' || (parseInt(s.atualizado_em, 10) || 0) < agora - validade || (parseInt(s.pausado_ate, 10) || 0) > 0) est = { etapa: 'novo' };
    let cobradas = parseInt(s.cobradas, 10) || 0;
    if (est.etapa === 'novo') cobradas = 0;
    // Conversa ja comecada: o robo termina o atendimento mesmo sem saldo (o saldo pode ficar negativo).
    // Conversa nova so comeca com saldo.
    const conversaNova = ['novo', 'fim'].indexOf(est.etapa) !== -1;
    const st = estadoLoja(loja);
    const saida = []; let pausar = null;
    const msg = { tipo: b.tipo || 'chat', texto: String(b.texto || '').trim(), lat: parseFloat(b.lat), lng: parseFloat(b.lng), nomeContato: b.nomeContato || '' };
    const ETAPAS_FORA = ['novo', 'menu', 'fim'];
    const chamaAtend = /^\s*[#*]+\s*$/.test(msg.texto);
    if (chamaAtend) {
      // Cliente mandou # : chama a loja (alerta na tela)
      saida.push({ texto: '🙋 Pronto! Chamei um atendente da loja pra falar com você. Aguarde um pouquinho 😉' }); pausar = 'atendente';
    } else
    if (/^\s*\*?\s*(cancelar|cancela)\s*\*?\s*[.!]*\s*$/i.test(msg.texto) && ETAPAS_FORA.indexOf(est.etapa) === -1) {
      saida.push({ texto: TXT_CANCELADO }); est = { etapa: 'fim', nome: est.nome || null };
    } else
    if (/^\s*\*?\s*voltar?\s*\*?\s*[.!]*\s*$/i.test(msg.texto) && ['novo', 'fim'].indexOf(est.etapa) === -1) {
      // VOLTAR: volta pra pergunta anterior (repete a mensagem dela)
      const h = Array.isArray(est.hist) ? est.hist : [];
      if (h.length >= 2) { h.pop(); const ant = h[h.length - 1]; est = Object.assign(JSON.parse(ant.e), { hist: h }); ant.out.forEach((o) => saida.push(o)); }
      else if (h.length === 1) h[0].out.forEach((o) => saida.push(o));
      else saida.push({ texto: '↩️ Não tem pergunta anterior pra voltar.' });
      est._voltou = true;
    } else
    try { await passo(loja, tel, est, msg, saida, (m) => { pausar = m; }); }
    catch (e) { console.error('[ATENDENTE] passo:', e.message); saida.length = 0; saida.push({ texto: 'Ops, tive um probleminha aqui 😕 Vou chamar um atendente da loja pra te ajudar.' }); pausar = 'erro'; }
    if (est.chamarAtendente) { delete est.chamarAtendente; if (!pausar) pausar = 'atendente'; }
    // Guarda cada pergunta feita (pra poder VOLTAR). Sem QR/imagem; no maximo as 20 ultimas.
    if (est._voltou) delete est._voltou;
    else if (!pausar && est.etapa !== 'fim' && est.etapa !== 'novo' && saida.length) {
      const h = Array.isArray(est.hist) ? est.hist : []; const sem = Object.assign({}, est); delete sem.hist;
      h.push({ e: JSON.stringify(sem), out: saida.filter((o) => !o.qr).map((o) => Object.assign({}, o)) });
      est.hist = h.slice(-20);
    }
    if (!pausar && est.etapa !== 'fim' && saida.length) {
      let k = saida.length - 1; while (k >= 0 && (saida[k].qr || saida[k].loc)) k--;
      if (k >= 0 && !/falar com um atendente a qualquer momento/.test(saida[k].texto)) saida[k].texto += '\n\n🙋 _Pra falar com um atendente a qualquer momento, envie_ *#*';
    }
    // Teto por conversa sem pedido
    if (!pausar && !st.em_teste && cobradas + saida.length > TETO_SEM_PEDIDO && est.etapa !== 'fim') {
      saida.length = 0; saida.push({ texto: 'Vou chamar um atendente da loja pra continuar com você 😉 Aguarde um pouquinho.' }); pausar = 'teto';
    }
    // Cobranca: R$ 0,10 por mensagem enviada (fora do teste). Sem saldo: o robo fica quieto e a loja atende.
    const cobrar = st.em_teste || pausar === 'teto' ? 0 : saida.length;
    if (cobrar > 0) {
      const valor = r2(cobrar * PRECO_MSG);
      const bloq = await Promise.resolve(saldoBloqueadoLoja(loja.username)).then((v) => parseFloat(v) || 0).catch(() => 0);
      const deb = conversaNova
        ? await pool.query('UPDATE users SET credit = COALESCE(credit,0) - $1 WHERE id=$2 AND COALESCE(credit,0) - $3 >= $1 RETURNING credit', [valor, loja.id, bloq])
        : await pool.query('UPDATE users SET credit = COALESCE(credit,0) - $1 WHERE id=$2 RETURNING credit', [valor, loja.id]);
      if (!deb.rows.length) { console.log('[ATENDENTE] ' + loja.username + ' sem saldo: robo quieto (conversa nova)'); return []; }
      // O saldo da loja sai na hora; o extrato e o caixa recebem UMA linha por atendimento (no pedido ou quando a conversa expira)
      try { await pool.query('UPDATE atend_sessao SET acum_valor=COALESCE(acum_valor,0)+$3, acum_msgs=COALESCE(acum_msgs,0)+$4, acum_inicio=COALESCE(acum_inicio,$5) WHERE loja_id=$1 AND telefone=$2', [loja.id, tel, valor, cobrar, Date.now()]); }
      catch (eC) { console.error('[ATENDENTE] cobrança:', eC.message); }
    }
    cobradas = est.etapa === 'fim' ? 0 : cobradas + cobrar;
    await pool.query('UPDATE atend_sessao SET estado=$3, cobradas=$4, atualizado_em=$5, chat_id=COALESCE($6, chat_id), pausado_ate=$7, motivo_pausa=$8 WHERE loja_id=$1 AND telefone=$2',
      [loja.id, tel, JSON.stringify(est), cobradas, Date.now(), b.chatId || null, pausar ? Date.now() + PAUSA_MS : 0, pausar ? (pausar === 'atendente' ? 'pediu_atendente' : pausar) : null]);
    if (pausar === 'pedido_feito') await fecharAtendimento(loja.id, tel, est.ultimoPedido);
    return saida;
  }

  // Lanca no extrato da loja e no caixa o total de um atendimento (uma linha so)
  const hhmm = (ms) => new Date(ms).toLocaleTimeString('pt-BR', { hour: '2-digit', minute: '2-digit', timeZone: 'America/Sao_Paulo' });
  const telTxt = (t) => { const d = String(t || ''); return d.length === 11 ? '(' + d.slice(0, 2) + ') ' + d.slice(2, 7) + '-' + d.slice(7) : d; };
  async function fecharAtendimento(lojaId, tel, pedidoId) {
    const cli = await pool.connect();
    try {
      await cli.query('BEGIN');
      const r = await cli.query('SELECT acum_valor, acum_msgs, acum_inicio, atualizado_em FROM atend_sessao WHERE loja_id=$1 AND telefone=$2 FOR UPDATE', [lojaId, tel]);
      const x = r.rows[0]; const valor = x ? r2(parseFloat(x.acum_valor) || 0) : 0;
      if (!x || valor <= 0) { await cli.query('ROLLBACK'); return; }
      await cli.query('UPDATE atend_sessao SET acum_valor=0, acum_msgs=0, acum_inicio=NULL WHERE loja_id=$1 AND telefone=$2', [lojaId, tel]);
      const lj = (await cli.query('SELECT username, name FROM users WHERE id=$1', [lojaId])).rows[0] || {};
      const n = parseInt(x.acum_msgs, 10) || 0;
      const desc = 'Atendente WhatsApp - ' + (pedidoId ? 'Pedido #' + pedidoId : telTxt(tel) + ', ' + hhmm(parseInt(x.acum_inicio, 10) || Date.now()) + ' às ' + hhmm(parseInt(x.atualizado_em, 10) || Date.now()) + ' (sem pedido)') + ': ' + n + (n === 1 ? ' mensagem' : ' mensagens');
      await cli.query('INSERT INTO loja_wallet_events (loja_id, tipo, valor, descricao) VALUES ($1,$2,$3,$4)', [lojaId, TIPO_EVENTO, valor, desc]);
      await cli.query('UPDATE platform_wallet SET balance = balance + $1, total_ganho = total_ganho + $1, updated_at=NOW() WHERE id=1', [valor]);
      await cli.query('INSERT INTO platform_events (tipo, valor, descricao) VALUES ($1,$2,$3)', ['receita_' + TIPO_EVENTO, valor, desc + ' (' + (lj.name || lj.username || '') + ')']);
      await cli.query('COMMIT');
    } catch (e) { try { await cli.query('ROLLBACK'); } catch (e2) {} console.error('[ATENDENTE] fechar atendimento:', e.message); }
    finally { cli.release(); }
  }
  // Conversas que pararam (expiraram) sem pedido: lanca o total
  setInterval(async () => {
    try {
      await pronto;
      const r = await pool.query('SELECT loja_id, telefone FROM atend_sessao WHERE COALESCE(acum_valor,0) > 0 AND atualizado_em < $1 AND COALESCE(pausado_ate,0) < $2 LIMIT 50', [Date.now() - EXPIRA_MS, Date.now()]);
      for (const x of r.rows) await fecharAtendimento(x.loja_id, x.telefone, null);
    } catch (e) {}
  }, 5 * 60 * 1000).unref();

  // Inatividade: cliente parou de responder no meio do pedido por 10 min -> encerra e avisa (essa mensagem nao e cobrada)
  async function encerrarInativos() {
    if (!ctx.lojaBotUrl) return;
    const agora = Date.now();
    const r = await pool.query(`SELECT s.loja_id, s.telefone, s.atualizado_em, s.estado, u.username FROM atend_sessao s JOIN users u ON u.id=s.loja_id
      WHERE s.atualizado_em < $1 AND s.atualizado_em > $2 AND COALESCE(s.pausado_ate,0) = 0 AND u.atend_ativo = true AND u.loja_online = true
        AND COALESCE(s.estado->>'etapa','') NOT IN ('', 'novo', 'menu', 'fim', 'recuperar') LIMIT 30`, [agora - INATIVO_MS, agora - EXPIRA_MS]);
    for (const x of r.rows) {
      const est = x.estado || {};
      const up = await pool.query('UPDATE atend_sessao SET estado=$4, cobradas=0 WHERE loja_id=$1 AND telefone=$2 AND atualizado_em=$3 AND COALESCE(pausado_ate,0)=0 RETURNING telefone', [x.loja_id, x.telefone, x.atualizado_em, JSON.stringify({ etapa: 'fim', nome: est.nome || null })]);
      if (!up.rows.length) continue;
      try { await axios.post(ctx.lojaBotUrl + '/api/send-message', { lojaId: String(x.username), phone: x.telefone, message: '⏱️ Você ficou 10 minutos sem responder e nossa conversa foi encerrada. Quando quiser, é só mandar um *oi* 😉' }, { headers: { 'x-bot-secret': lojaBotSecret }, timeout: 30000 }); }
      catch (e) { console.error('[ATENDENTE] inatividade ' + x.telefone + ':', e.message); }
      await fecharAtendimento(x.loja_id, x.telefone, null);
    }
  }
  // ---------- AVISO DO ROBO (premio de campanha, cashback ganho): uma mensagem pro cliente ----------
  // So com o robo ligado. Cobra R$ 0,07 (fora do teste); sem saldo nao manda. Lanca no extrato junto do atendimento.
  async function enviarAviso(lojaRef, telefone, texto) {
    try {
      if (!ctx.lojaBotUrl) return false;
      const loja = await dadosLoja(lojaRef); if (!loja || !loja.atend_ativo) return false;
      const tel = telBR(telefone); if (tel.length < 10) return false;
      const st = estadoLoja(loja);
      if (!st.em_teste) {
        const bloq = await Promise.resolve(saldoBloqueadoLoja(loja.username)).then((v) => parseFloat(v) || 0).catch(() => 0);
        const deb = await pool.query('UPDATE users SET credit = COALESCE(credit,0) - $1 WHERE id=$2 AND COALESCE(credit,0) - $3 >= $1 RETURNING credit', [PRECO_MSG, loja.id, bloq]);
        if (!deb.rows.length) return false;
        await pool.query(`INSERT INTO atend_sessao (loja_id, telefone, estado, atualizado_em, acum_valor, acum_msgs, acum_inicio) VALUES ($1,$2,'{"etapa":"fim"}',$3,$4,1,$3)
          ON CONFLICT (loja_id, telefone) DO UPDATE SET acum_valor=COALESCE(atend_sessao.acum_valor,0)+$4, acum_msgs=COALESCE(atend_sessao.acum_msgs,0)+1, acum_inicio=COALESCE(atend_sessao.acum_inicio,$3)`,
          [loja.id, tel, Date.now(), PRECO_MSG]);
      }
      await axios.post(ctx.lojaBotUrl + '/api/send-message', { lojaId: String(loja.username), phone: tel, message: texto }, { headers: { 'x-bot-secret': lojaBotSecret }, timeout: 30000 });
      return true;
    } catch (e) { console.error('[ATENDENTE] aviso ' + telefone + ':', e.message); return false; }
  }

  // ---------- CARRINHO ABANDONADO NO CARDAPIO: o robo avisa o cliente e continua o pedido ----------
  // So lojas com o robo ligado e online. Uma vez por carrinho. Nao avisa quem esta conversando com o robo
  // ou com a loja. Cobra como mensagem do robo (fora do teste); sem saldo, nao avisa.
  async function avisarCarrinhos() {
    if (!ctx.lojaBotUrl) return 0;
    let r;
    try {
      r = await pool.query(`SELECT c.id, c.loja_id, c.telefone, c.nome, c.itens FROM carrinhos_abandonados c JOIN users u ON u.id=c.loja_id
        WHERE c.aviso_em IS NULL AND c.pedido_id IS NULL AND u.atend_ativo = true AND u.loja_online = true
          AND c.atualizado < NOW() - ($1 || ' minutes')::interval AND c.atualizado > NOW() - ($2 || ' hours')::interval
        ORDER BY c.atualizado ASC LIMIT 20`, [String(CARRINHO_MIN), String(CARRINHO_HORAS)]);
    } catch (e) { return 0; } // tabela ainda nao existe
    let enviados = 0;
    for (const c of r.rows) {
      try {
        const tel = telBR(c.telefone); if (tel.length < 10) { await pool.query('UPDATE carrinhos_abandonados SET aviso_em=NOW() WHERE id=$1', [c.id]); continue; }
        const loja = await dadosLoja(c.loja_id); if (!loja || !loja.atend_ativo || !loja.loja_online) continue;
        const agora = Date.now();
        const s = (await pool.query('SELECT * FROM atend_sessao WHERE loja_id=$1 AND telefone=$2', [loja.id, tel])).rows[0];
        if (s && (parseInt(s.pausado_ate, 10) || 0) > agora) continue; // loja falando com ele
        if (s && (parseInt(s.atualizado_em, 10) || 0) > agora - EXPIRA_MS && ['', 'novo', 'fim'].indexOf((s.estado || {}).etapa || '') === -1) continue; // conversando com o robo
        // Itens que ainda estao no cardapio
        const ids = (c.itens || []).map((i) => parseInt(i.id, 10)).filter((x) => x > 0);
        const ativos = ids.length ? new Set((await pool.query('SELECT id FROM produtos WHERE loja_id=$1 AND ativo IS NOT FALSE AND id = ANY($2::int[])', [loja.id, ids])).rows.map((x) => x.id)) : new Set();
        const car = (c.itens || []).filter((i) => ativos.has(parseInt(i.id, 10))).map((i) => ({ id: parseInt(i.id, 10), nome: nomeProd({ nome: i.nome }), preco: r2(i.preco), qtd: qtdL(i) > 1 ? qtdL(i) : undefined,
          adicionais: Array.isArray(i.adicionais) ? i.adicionais : [], obs: String(i.obs || ''), valido_promocao: true }));
        if (!car.length) { await pool.query('UPDATE carrinhos_abandonados SET aviso_em=NOW() WHERE id=$1', [c.id]); continue; }
        const primeiro = String(c.nome || '').trim().split(/\s+/)[0];
        const tot = r2(car.reduce((a, i) => a + valL(i), 0));
        const recTxt = 'Quer que eu finalize esse pedido por aqui?\n' + n(1) + 'Sim, finalizar\n' + n(2) + 'Não, obrigado';
        const texto = 'Oi' + (primeiro ? ' ' + primeiro : '') + '! 😊 Aqui é da *' + (loja.name || 'loja') + '*.\nVocê deixou isso no carrinho do nosso cardápio:\n\n' +
          linhasCarrinho(car) + '\n\n*Total dos produtos: ' + reais(tot) + '*\n\n' + recTxt;
        // Cobranca (fora do teste), igual a uma mensagem do robo numa conversa nova
        const st = estadoLoja(loja);
        if (!st.em_teste) {
          const bloq = await Promise.resolve(saldoBloqueadoLoja(loja.username)).then((v) => parseFloat(v) || 0).catch(() => 0);
          const deb = await pool.query('UPDATE users SET credit = COALESCE(credit,0) - $1 WHERE id=$2 AND COALESCE(credit,0) - $3 >= $1 RETURNING credit', [PRECO_MSG, loja.id, bloq]);
          if (!deb.rows.length) continue; // sem saldo: nao avisa
        }
        const marca = await pool.query('UPDATE carrinhos_abandonados SET aviso_em=NOW() WHERE id=$1 AND aviso_em IS NULL RETURNING id', [c.id]);
        if (!marca.rows.length) { if (!st.em_teste) await pool.query('UPDATE users SET credit = COALESCE(credit,0) + $1 WHERE id=$2', [PRECO_MSG, loja.id]); continue; }
        const est = { etapa: 'recuperar', carrinho: car, nome: String(c.nome || '').trim().slice(0, 60) || null, recTxt };
        await pool.query(`INSERT INTO atend_sessao (loja_id, telefone, estado, atualizado_em, cobradas, pausado_ate, motivo_pausa, acum_valor, acum_msgs, acum_inicio)
          VALUES ($1,$2,$3,$4,$5,0,NULL,$6,$7,$8) ON CONFLICT (loja_id, telefone) DO UPDATE SET estado=EXCLUDED.estado, atualizado_em=EXCLUDED.atualizado_em, cobradas=EXCLUDED.cobradas,
          pausado_ate=0, motivo_pausa=NULL, acum_valor=COALESCE(atend_sessao.acum_valor,0)+EXCLUDED.acum_valor, acum_msgs=COALESCE(atend_sessao.acum_msgs,0)+EXCLUDED.acum_msgs,
          acum_inicio=COALESCE(atend_sessao.acum_inicio, EXCLUDED.acum_inicio)`,
          [loja.id, tel, JSON.stringify(est), agora, st.em_teste ? 0 : 1, st.em_teste ? 0 : PRECO_MSG, st.em_teste ? 0 : 1, agora]);
        try { await axios.post(ctx.lojaBotUrl + '/api/send-message', { lojaId: String(loja.username), phone: tel, message: texto }, { headers: { 'x-bot-secret': lojaBotSecret }, timeout: 30000 }); enviados++; }
        catch (e) { console.error('[ATENDENTE] carrinho abandonado ' + tel + ':', e.message); }
      } catch (e) { console.error('[ATENDENTE] carrinho abandonado:', e.message); }
    }
    return enviados;
  }
  if (process.env.FD_TEST !== '1') setInterval(() => { pronto.then(avisarCarrinhos).catch((e) => console.error('[ATENDENTE] carrinhos:', e.message)); }, 2 * 60 * 1000).unref();
  if (process.env.FD_TEST !== '1') setInterval(() => { pronto.then(encerrarInativos).catch((e) => console.error('[ATENDENTE] inatividade:', e.message)); }, 60 * 1000).unref();

  function nums(texto) { return (String(texto).match(/\d+/g) || []).map((x) => parseInt(x, 10)); }
  // Cliente mandou mais de um numero ("1 e 2", "1,2", "1 2"): pedir um produto por vez
  function variosNumeros(texto) { const t = String(texto || '').trim(); return /^\d{1,2}(\s*(,|e|\+|\/|\s)\s*\d{1,2})+$/i.test(t); }
  const UM_POR_VEZ = '😉 *Um produto por vez!* Me manda só o número de um. Depois que ele entrar no pedido, você adiciona o outro.';
  // F / finalizar com algo no pedido: vai direto fechar
  function querFinalizar(texto, est) { return (est.carrinho || []).length > 0 && /^\s*(f|finalizar|finaliza|fechar|fechar pedido|finalizar pedido)\s*[.!]?\s*$/i.test(String(texto || '')); }
  async function finalizarPedido(loja, tel, est, diz) {
    est.etapa = 'carrinho';
    if (await faltaMinimo(loja, est, diz)) return;
    if (await oferecerSugestao(loja, est, diz)) return;
    return iniciarEndereco(loja, tel, est, diz);
  }
  // ---------- links do Google Maps ----------
  const ETAPAS_END = ['rua', 'numero', 'bairro', 'rua_sug', 'ref', 'end_escolha', 'tipo', 'tem_bloco', 'bloco', 'apto', 'loc', 'loc_conf', 'loc_rua', 'loc_bairro', 'loc_numero'];
  function linkMaps(texto) {
    const m = String(texto || '').match(/https?:\/\/(?:maps\.app\.goo\.gl|goo\.gl\/maps|(?:www\.)?google\.[a-z.]+\/maps|maps\.google\.[a-z.]+|g\.co\/kgs)[^\s]*/i);
    return m ? m[0] : null;
  }
  function coordsDoTexto(u) {
    let x = String(u || ''); try { x = decodeURIComponent(x); } catch (e) {}
    const pares = [/!3d(-?\d{1,2}\.\d+)!4d(-?\d{1,3}\.\d+)/, /[?&](?:q|query|ll|center|destination|daddr)=(-?\d{1,2}\.\d+),\s*(-?\d{1,3}\.\d+)/, /\/place\/(-?\d{1,2}\.\d+),\s*(-?\d{1,3}\.\d+)/, /\/search\/(-?\d{1,2}\.\d+),\s*\+?(-?\d{1,3}\.\d+)/, /@(-?\d{1,2}\.\d+),(-?\d{1,3}\.\d+)/];
    for (const re of pares) { const m = x.match(re); if (m) { const lat = parseFloat(m[1]), lng = parseFloat(m[2]); if (Math.abs(lat) <= 90 && Math.abs(lng) <= 180 && lat && lng) return { lat, lng }; } }
    return null;
  }
  async function coordsDoLink(url) {
    try {
      let atual = url;
      for (let i = 0; i < 6; i++) {
        const c = coordsDoTexto(atual); if (c) return c;
        const r = await axios.get(atual, { maxRedirects: 0, validateStatus: () => true, timeout: 8000, headers: { 'User-Agent': 'Mozilla/5.0 (Linux; Android 13) AppleWebKit/537.36 Chrome/120 Mobile Safari/537.36' } });
        const prox = r.headers && (r.headers.location || r.headers.Location);
        if (prox && r.status >= 300 && r.status < 400) { atual = new URL(prox, atual).toString(); continue; }
        const corpo = typeof r.data === 'string' ? r.data.slice(0, 400000) : '';
        const c2 = coordsDoTexto(corpo); if (c2) return c2;
        // So o nome do lugar no link (q=Rua X, 10...): acha pelo endereco
        let q = null; try { q = new URL(atual).searchParams.get('q'); } catch (e) {}
        if (q && /[a-z]/i.test(q)) { const g = await geocodificar(q); if (g) return { lat: parseFloat(g.lat), lng: parseFloat(g.lng) }; }
        return null;
      }
    } catch (e) { console.error('[ATENDENTE] link do mapa:', e.message); }
    return null;
  }
  function umNum(texto) { const t = String(texto).trim(); return /^\d{1,2}$/.test(t) ? parseInt(t, 10) : null; }

  async function passo(loja, tel, est, msg, saida, pausar) {
    const diz = (t, qr, loc) => saida.push(loc ? { texto: t, loc } : qr ? { texto: t, qr } : { texto: t });
    // Link do Google Maps (ex: alguem mandou a localizacao pelo Google): vira localizacao, como o pin do WhatsApp
    if (msg.tipo === 'chat' && linkMaps(msg.texto)) {
      const c = await coordsDoLink(linkMaps(msg.texto));
      if (c) msg = { tipo: 'location', lat: c.lat, lng: c.lng };
      else if (ETAPAS_END.indexOf(est.etapa) !== -1) { est.end = est.end || { cidade: cidadeLoja(loja) }; est.etapa = 'loc'; diz(msgLoc('Não consegui abrir esse link de mapa 😕')); return; }
      else { diz('Não consegui abrir esse link de mapa 😕 Quando eu pedir o endereço, mande a localização pelo 📎 *clipe* do WhatsApp.'); return reenviar(loja, est, diz); }
    }
    const t = msg.tipo === 'chat' ? msg.texto : '';
    const x = umNum(t);
    const naoEntendi = (prompt) => diz('Não entendi 😅 ' + (prompt || 'Responda com o número da opção.'));
    if (msg.tipo !== 'chat' && msg.tipo !== 'location') { diz('Por aqui eu entendo só texto e números 😉'); return reenviar(loja, est, diz); }
    if (msg.tipo === 'location' && est.etapa !== 'loc' && est.etapa !== 'conf_loc' && est.etapa !== 'conf_loc_env') {
      if (['rua', 'numero', 'bairro', 'ref', 'end_escolha', 'tipo', 'tem_bloco', 'bloco', 'apto', 'loc_conf', 'loc_rua', 'loc_bairro', 'loc_numero'].indexOf(est.etapa) !== -1) { est.end = est.end || { cidade: cidadeLoja(loja) }; est.etapa = 'loc'; }
      else { est.locPendente = { lat: msg.lat, lng: msg.lng }; diz('📍 Guardei sua localização pra entrega 😉'); return reenviar(loja, est, diz); }
    }
    if (/^menu$/i.test(t)) { est.etapa = 'menu'; diz(msgMenu(loja)); return; }

    switch (est.etapa) {
      case 'novo':
        est.etapa = 'menu'; est.carrinho = est.carrinho || []; if (!est.carrinho.length) { est.sugFeita = false; est.telConf = false; est.receber = null; est.agendado_para = null; est.agFeito = false; }
        diz(msgMenu(loja)); return;
      case 'menu':
        if (x === 1) { diz('🛒 Faça seu pedido pelo nosso cardápio virtual:\n' + linkDe(loja) + '\n\nSe preferir, responda *2* pra pedir por aqui.'); return; }
        if (x === 2) {
          // Flash Drop fechada: com o "cardapio fora do horario" ligado, o pedido vai como pedido do cardapio fechado
          // (loja aceita e paga a taxa, entrega da loja, pagamento combinado com a loja). Sem ele, so o link.
          // Loja escolheu "entrega propria" (mesmo com o Flash Drop aberto): funciona igual ao fora do horario
          if (!(await prepararPedidoAqui(loja, est, diz))) return;
          return irCats(loja, est, diz);
        }
        if (x === 3) { diz('👍 Já chamei um atendente da loja. Aguarde um pouquinho que já vamos te responder!'); pausar('atendente'); est.etapa = 'fim'; return; }
        diz(msgMenu(loja)); return;
      case 'recuperar': {
        // Carrinho abandonado no cardapio: o robo avisou e o cliente respondeu
        const sim = x === 1 || /^\s*(sim|s|quero|pode|bora|isso|ok|finalizar|finaliza)\b/i.test(t);
        const nao = x === 2 || /^\s*(n[aã]o|nao quero|não quero|n)\b/i.test(t);
        if (sim && !nao) {
          if (!(est.carrinho || []).length) { est.etapa = 'menu'; diz(msgMenu(loja)); return; }
          if (!(await prepararPedidoAqui(loja, est, diz))) { est.etapa = 'fim'; return; }
          diz('Show! 😊 Vamos finalizar seu pedido.');
          return finalizarPedido(loja, tel, est, diz);
        }
        if (nao) { est.carrinho = []; est.etapa = 'fim'; diz('Tudo bem! 😉 Quando quiser, é só mandar um *oi*.'); return; }
        naoEntendi(); diz(est.recTxt || 'Responda 1️⃣ pra finalizar ou 2️⃣ se não quiser.'); return;
      }
      case 'cats': {
        const cats = await cardapio(loja);
        if (querFinalizar(t, est)) return finalizarPedido(loja, tel, est, diz);
        if (variosNumeros(t)) { diz(UM_POR_VEZ + '\n\n' + msgCats(cats, (est.carrinho || []).length)); return; }
        if (x === 0) { if ((est.carrinho || []).length) { est.etapa = 'carrinho'; diz(msgCarrinho(est.carrinho)); } else { est.etapa = 'menu'; diz(msgMenu(loja)); } return; }
        if (x && cats[x - 1]) { est.cat = x - 1; est.etapa = 'prods'; diz(msgProds(cats[x - 1], (est.carrinho || []).length)); return; }
        naoEntendi(); diz(msgCats(cats, (est.carrinho || []).length)); return;
      }
      case 'prods': {
        const cats = await cardapio(loja); const cat = cats[est.cat];
        if (!cat || x === 0) return irCats(loja, est, diz);
        if (querFinalizar(t, est)) return finalizarPedido(loja, tel, est, diz);
        if (variosNumeros(t)) { diz(UM_POR_VEZ + '\n\n' + msgProds(cat, (est.carrinho || []).length)); return; }
        const p = x ? cat.prods[x - 1] : null;
        if (!p) { naoEntendi(); diz(msgProds(cat, (est.carrinho || []).length)); return; }
        est.atual = { id: p.id, gi: 0, escolhas: [] };
        const gs = varsDe(p);
        if (gs.length) { est.etapa = 'adic'; diz(msgAdic(p, gs)); return; }
        if (qMin(p)) return pedirQtd(p, est, diz, r2(p.preco), []);
        est.etapa = 'obs'; diz('*' + nomeProd(p).toUpperCase() + '* – ' + reais(p.preco) + '\n\nAlguma observação? (ex: sem cebola)\nEscreva aqui ou responda 0️⃣ pra pular.'); return;
      }
      case 'adic': {
        const p = await produto(loja, est.atual && est.atual.id); if (!p) return irCats(loja, est, diz);
        const gs = varsDe(p);
        const prev = est.atual.adicPrev || '';
        let tN = t;
        // Ja tinha anotado: da resposta nova so vale o grupo que faltava (se ele mandar tudo de novo, nao duplica)
        if (est.atual.adicFaltam) { const ok = est.atual.adicFaltam; tN = t.replace(/\b([a-z])\s?(\d{1,2})\b/gi, (m0, L) => (ok.indexOf(L.toUpperCase()) !== -1 ? m0 : ' ')); if (gs.length > 1) tN = tN.replace(/(^|\s)(\d{1,2})(?=\s|$|,)/g, (m0, sp, d) => sp + ok[0] + d); }
        const r = lerAdic(p, gs, (prev ? prev + ' ' : '') + tN);
        if (!r.obs && est.atual.adicObs) r.obs = est.atual.adicObs;
        if (r.faltam) {
          // Ja anotou o que veio; pede so o grupo obrigatorio que falta
          est.atual.adicPrev = r.codigos.join(' '); est.atual.adicObs = r.obs || est.atual.adicObs || ''; est.atual.adicFaltam = r.faltam.map((gi) => LETRAS[gi]);
          const gf = gs[r.faltam[0]]; const L = LETRAS[r.faltam[0]];
          diz((r.codigos.length ? '👍 Anotei: *' + r.codigos.join(', ') + '*.\n' : '') + 'Agora falta escolher em *' + L + ') ' + String(gf.nome).toUpperCase() + '* (obrigatório):\n' + gf.opcoes.map((o, oi) => '*' + L + (oi + 1) + '* – ' + o.nome + (parseFloat(o.preco) > 0 ? ' +' + reais(o.preco) : '')).join('\n') + '\n\nResponda só com o código, ex: *' + L + '1*');
          return;
        }
        if (r.erro) { est.atual.adicPrev = ''; est.atual.adicFaltam = null; diz(r.erro); return; }
        if (qMin(p)) return pedirQtd(p, est, diz, r2((parseFloat(p.preco) || 0) + r.extra), r.ad);
        est.carrinho = est.carrinho || [];
        est.carrinho.push({ id: p.id, nome: nomeProd(p), preco: r2((parseFloat(p.preco) || 0) + r.extra), adicionais: r.ad, obs: r.obs, valido_promocao: p.valido_promocao !== false });
        est.atual = null; est.etapa = 'carrinho';
        diz('✅ Adicionado!\n\n' + msgCarrinho(est.carrinho)); return;
      }
      case 'var': {
        const p = await produto(loja, est.atual && est.atual.id); if (!p) return irCats(loja, est, diz);
        const gs = varsDe(p); const g = gs[est.atual.gi]; if (!g) { est.etapa = 'obs'; diz('Alguma observação? Escreva aqui ou responda 0️⃣ pra pular.'); return; }
        const max = parseInt(g.qtd, 10) || 0;
        let esc = nums(t).filter((k) => k !== 0);
        const pulou = /^\s*0\s*$/.test(t);
        if (!t || (!esc.length && !pulou)) { naoEntendi(); diz(msgGrupo(p, g)); return; }
        esc = [...new Set(esc)];
        if (esc.some((k) => !g.opcoes[k - 1])) { diz('Opção inválida 😅'); diz(msgGrupo(p, g)); return; }
        if (g.obrigatorio && !esc.length) { diz('Essa escolha é obrigatória 😉'); diz(msgGrupo(p, g)); return; }
        if (max > 0 && esc.length > max) { diz('Você pode escolher no máximo ' + max + ' aqui.'); diz(msgGrupo(p, g)); return; }
        est.atual.escolhas[est.atual.gi] = esc.map((k) => k - 1);
        est.atual.gi++;
        if (gs[est.atual.gi]) { diz(msgGrupo(p, gs[est.atual.gi])); return; }
        if (qMin(p)) { const ex = extraEscolhas(p, est.atual.escolhas); return pedirQtd(p, est, diz, r2((parseFloat(p.preco) || 0) + ex.extra), ex.ad); }
        est.etapa = 'obs'; diz('Alguma observação? (ex: sem cebola)\nEscreva aqui ou responda 0️⃣ pra pular.'); return;
      }
      case 'obs': {
        const p = await produto(loja, est.atual && est.atual.id); if (!p) return irCats(loja, est, diz);
        const gs = varsDe(p); let extra = 0; const ad = [];
        (est.atual.escolhas || []).forEach((lst, gi) => (lst || []).forEach((oi) => { const g = gs[gi]; const o = g && g.opcoes[oi]; if (o) { const pr = parseFloat(o.preco) || 0; extra += pr; ad.push(g.nome + ': ' + o.nome + (pr > 0 ? ' (+R$' + pr.toFixed(2) + ')' : '')); } }));
        if (qMin(p)) return pedirQtd(p, est, diz, r2((parseFloat(p.preco) || 0) + extra), ad);
        const obs = /^\s*0\s*$/.test(t) ? '' : t.slice(0, 200);
        est.carrinho = est.carrinho || [];
        est.carrinho.push({ id: p.id, nome: nomeProd(p), preco: r2((parseFloat(p.preco) || 0) + extra), adicionais: ad, obs, valido_promocao: p.valido_promocao !== false });
        est.atual = null; est.etapa = 'carrinho';
        diz('✅ Adicionado!\n\n' + msgCarrinho(est.carrinho)); return;
      }
      case 'qtd': {
        const p = await produto(loja, est.atual && est.atual.id); if (!p) return irCats(loja, est, diz);
        const min = qMin(p) || 1; const q = parseInt(String(t).replace(/\D/g, ''), 10) || 0;
        if (!q) { diz('Responda só o *número* de unidades, ex: *' + min + '*'); return; }
        if (q < min) { diz('😉 O mínimo desse produto é *' + min + ' unidades*. Quantas unidades você quer?'); return; }
        if (q > 100000) { diz('Quantidade muito alta 😅 Quantas unidades você quer?'); return; }
        est.carrinho = est.carrinho || [];
        est.carrinho.push({ id: p.id, nome: nomeProd(p), preco: est.atual.precoUn, qtd: q, adicionais: est.atual.adUn || [], obs: '', valido_promocao: p.valido_promocao !== false });
        est.atual = null; est.etapa = 'carrinho';
        diz('✅ Adicionado!\n\n' + msgCarrinho(est.carrinho)); return;
      }
      case 'carrinho':
        if (x === 1) return irCats(loja, est, diz);
        if (x === 2 || querFinalizar(t, est)) return finalizarPedido(loja, tel, est, diz);
        if (x === 3) { est.etapa = 'remover'; diz('Qual item você quer remover?\n\n' + est.carrinho.map((i, k) => n(k + 1) + (qtdL(i) > 1 ? qtdL(i) + 'x ' : '') + i.nome + ' – ' + reais(valL(i))).join('\n') + '\n' + n(0) + 'Voltar'); return; }
        naoEntendi(); diz(msgCarrinho(est.carrinho)); return;
      case 'sugestao': {
        const ps = est.sugLista || [];
        if (x === 0 && /^\s*0\s*$/.test(t)) return iniciarEndereco(loja, tel, est, diz);
        const p = x ? await produto(loja, ps[x - 1]) : null;
        if (!p) { naoEntendi(); diz(est.sugTxt || ''); return; }
        est.atual = { id: p.id, gi: 0, escolhas: [] };
        const gs = varsDe(p);
        if (gs.length) { est.etapa = 'adic'; diz(msgAdic(p, gs)); return; }
        if (qMin(p)) return pedirQtd(p, est, diz, r2(p.preco), []);
        est.etapa = 'obs'; diz('*' + nomeProd(p).toUpperCase() + '* – ' + reais(p.preco) + '\n\nAlguma observação?\nEscreva aqui ou responda 0️⃣ pra pular.'); return;
      }
      case 'remover':
        if (x && est.carrinho[x - 1]) { const r = est.carrinho.splice(x - 1, 1)[0]; diz('🗑️ Removido: ' + r.nome); }
        if (!est.carrinho.length) { diz('Seu pedido ficou vazio.'); return irCats(loja, est, diz); }
        est.etapa = 'carrinho'; diz(msgCarrinho(est.carrinho)); return;
      case 'nome':
        if (t.length < 2) { diz('Qual o seu nome?'); return; }
        est.nome = t.slice(0, 80); return iniciarEndereco(loja, tel, est, diz);
      case 'end_escolha': {
        const ops = est.salvos || [];
        if (x && ops[x - 1]) {
          est.end = Object.assign({}, ops[x - 1]);
          if (est.end.lat && est.end.lng) return irPagamento(loja, est, diz);
          const c = await geocodificar([est.end.rua, est.end.numero, est.end.bairro, est.end.cidade].filter(Boolean).join(', '));
          if (c) { est.end.lat = c.lat; est.end.lng = c.lng; return pedirConfirmacaoPin(est, diz); }
          est.etapa = 'loc'; diz(msgLoc()); return;
        }
        if (x === ops.length + 1) { est.end = { cidade: cidadeLoja(loja) }; est.etapa = 'rua'; diz('📍 Qual o nome da *rua*?'); return; }
        naoEntendi(); diz(msgSalvos(ops)); return;
      }
      case 'rua':
        if (t.length < 3) { diz('📍 Qual o nome da *rua*?'); return; }
        est.end.rua = t.slice(0, 120); est.etapa = 'numero'; diz('Qual o *número*?'); return;
      case 'numero': {
        if (!t) { diz('Qual o *número*?'); return; }
        est.end.numero = t.slice(0, 15);
        const bs = await bairrosDaRua(est.end.rua, est.end.cidade || cidadeLoja(loja));
        if (bs && bs.length === 1) { est.end.bairro = bs[0].bairro; if (bs[0].rua) est.end.rua = bs[0].rua; est.etapa = 'tipo'; diz(msgTipo()); return; }
        if (bs && bs.length > 1) { est.bairros = bs; est.etapa = 'bairro'; diz('Encontrei essa rua em mais de um bairro. Qual é o seu?\n\n' + bs.map((q, i) => n(i + 1) + q.bairro).join('\n') + '\n' + n(0) + 'Não está na lista'); return; }
        // Nao achou: sugestoes do Google (ate 5) pro cliente escolher
        let perto = null; try { perto = await coordLoja(loja); } catch (eP) {}
        const sugs = await sugerirRuas(est.end.rua, est.end.numero, est.end.cidade || cidadeLoja(loja), perto);
        if (sugs.length) { est.sugs = sugs; est.etapa = 'rua_sug'; diz(msgSugs(sugs)); return; }
        // Sem sugestoes: tenta achar direto no Google (corrige erro de digitacao) antes de pedir a localizacao
        const g = await ruaPeloGoogle(est.end.rua, est.end.numero, est.end.cidade || cidadeLoja(loja));
        if (g) {
          const corrigiu = semAc(g.rua) !== semAc(est.end.rua);
          est.end.rua = g.rua; if (g.bairro) est.end.bairro = g.bairro;
          if (g.bairro) { if (corrigiu) diz('📍 Achei: *' + g.rua + ', ' + est.end.numero + '* – ' + g.bairro); est.etapa = 'tipo'; diz(msgTipo()); return; }
        }
        est.etapa = 'loc'; diz(msgLoc('Não encontrei essa rua 😕')); return;
      }
      case 'rua_sug': {
        const sugs = est.sugs || [];
        if (x === 0) { est.sugs = null; est.etapa = 'rua'; diz('✏️ Escreva o nome da *rua* de novo (confira se está certinho):'); return; }
        const sg = x ? sugs[x - 1] : null;
        if (!sg) { naoEntendi(); diz(msgSugs(sugs)); return; }
        const g = await ruaPeloGoogle(sg.consulta, '', est.end.cidade || cidadeLoja(loja));
        est.sugs = null;
        if (g && g.rua) {
          est.end.rua = g.rua; if (g.bairro) est.end.bairro = g.bairro;
          const num = (sg.texto.match(/,\s*(\d+[a-zA-Z]?)\b/) || [])[1]; if (num) est.end.numero = num;
          if (!est.end.bairro) { const pb = sg.texto.split(' - ')[1]; if (pb) est.end.bairro = pb.split(',')[0].trim(); }
          if (est.end.bairro) { est.etapa = 'tipo'; diz(msgTipo()); return; }
        }
        est.etapa = 'loc'; diz(msgLoc('Não consegui confirmar esse endereço 😕')); return;
      }
      case 'bairro': {
        const bs = est.bairros || [];
        if (x && bs[x - 1]) { est.end.bairro = bs[x - 1].bairro; if (bs[x - 1].rua) est.end.rua = bs[x - 1].rua; est.etapa = 'tipo'; diz(msgTipo()); return; }
        if (x === 0) { est.etapa = 'loc'; diz(msgLoc()); return; }
        naoEntendi(); return;
      }
      case 'tipo':
        if (x === 1) { est.end.tipo = 'casa'; return depoisTipo(loja, est, diz); }
        if (x === 2) { est.end.tipo = 'apto'; est.etapa = 'tem_bloco'; diz('Tem *bloco*?\n' + n(1) + 'Sim\n' + n(2) + 'Não'); return; }
        naoEntendi(); diz(msgTipo()); return;
      case 'tem_bloco':
        if (x === 1) { est.etapa = 'bloco'; diz('Qual o *bloco*?'); return; }
        if (x === 2) { est.etapa = 'apto'; diz('Qual o número do *apartamento*?'); return; }
        naoEntendi(); return;
      case 'bloco': if (!t) return; est.end.bloco = t.slice(0, 20); est.etapa = 'apto'; diz('Qual o número do *apartamento*?'); return;
      case 'apto': if (!t) return; est.end.apto = t.slice(0, 20); return depoisTipo(loja, est, diz);
      case 'ref': {
        est.end.ref = /^\s*0\s*$/.test(t) ? '' : t.slice(0, 150);
        const c = await geocodificar([est.end.rua, est.end.numero, est.end.bairro, est.end.cidade || cidadeLoja(loja)].filter(Boolean).join(', '));
        if (!c) { est.etapa = 'loc'; diz(msgLoc('Não consegui achar esse endereço no mapa 😕')); return; }
        est.end.lat = c.lat; est.end.lng = c.lng; return pedirConfirmacaoPin(est, diz);
      }
      case 'conf_loc': {
        // Cliente confere o pin do endereco digitado
        if (msg.tipo === 'location' && isFinite(msg.lat) && isFinite(msg.lng) && msg.lat && msg.lng) { est.end.lat = msg.lat; est.end.lng = msg.lng; est.end.porLocalizacao = true; diz('📍 Localização recebida, obrigado!'); return irPagamento(loja, est, diz); }
        if (x === 1) return irPagamento(loja, est, diz);
        if (x === 2) { est.etapa = 'conf_loc_env'; diz('Sem problema! 😉 Pode me enviar sua *localização*? Toque no 📎 *clipe* > *Localização* > *Localização atual*.\n\nSe não conseguir, responda *9* que eu chamo a loja.'); return; }
        naoEntendi(); diz('Esse ponto no mapa está certo?\n' + n(1) + 'Sim, está certo\n' + n(2) + 'Não, vou mandar minha localização'); return;
      }
      case 'conf_loc_env': {
        if (msg.tipo === 'location' && isFinite(msg.lat) && isFinite(msg.lng) && msg.lat && msg.lng) { est.end.lat = msg.lat; est.end.lng = msg.lng; est.end.porLocalizacao = true; diz('📍 Localização recebida, obrigado!'); return irPagamento(loja, est, diz); }
        if (x === 9) { diz('👍 Já chamei um atendente da loja pra te ajudar com o endereço. Aguarde um pouquinho!'); pausar('atendente'); est.etapa = 'fim'; return; }
        diz('📍 Me envia sua *localização*: toque no 📎 *clipe* > *Localização* > *Localização atual*.\nOu responda *9* que eu chamo a loja.'); return;
      }
      case 'loc': {
        const lat = msg.tipo === 'location' ? msg.lat : (est.locPendente && est.locPendente.lat);
        const lng = msg.tipo === 'location' ? msg.lng : (est.locPendente && est.locPendente.lng);
        if (isFinite(lat) && isFinite(lng) && lat && lng) { est.end = est.end || { cidade: cidadeLoja(loja) }; return usarLocalizacao(est, lat, lng, diz); }
        if (x === 9) { diz('👍 Já chamei um atendente da loja pra te ajudar com o endereço. Aguarde um pouquinho!'); pausar('atendente'); est.etapa = 'fim'; return; }
        // Escreveu o nome da rua de novo: tenta com ele
        if (!x && t.length >= 3 && /[a-zà-ú]{3}/i.test(t) && !/https?:\/\//i.test(t)) { est.end = est.end || { cidade: cidadeLoja(loja) }; est.end.rua = t.slice(0, 120); est.end.bairro = ''; est.etapa = 'numero'; diz('Qual o *número*?'); return; }
        diz(msgLoc()); return;
      }
      case 'ag_dia': {
        const d = parseInt((t.match(/\d{1,2}/) || [])[0], 10);
        if (!(d >= 1 && d <= 31)) { diz('Escreva só o *dia* da entrega, ex: *15*'); return; }
        est.agDia = d; est.etapa = 'ag_mes'; diz('E o *mês*? Responda o número (ex: *12*) ou o nome (ex: *dezembro*)'); return;
      }
      case 'ag_mes': {
        const mo = mesDe(t);
        if (!mo) { diz('Não entendi o mês 😅 Responda o número (ex: *12*) ou o nome (ex: *dezembro*)'); return; }
        const r = diaAgendavel(loja, est, est.agDia, mo);
        if (r.erro) { est.etapa = 'ag_dia'; diz(r.erro + '\n\nPra qual *dia* então? Escreva só o dia, ex: *15*'); return; }
        est.agData = r.data; est.agSlots = r.slots; est.agFaixas = r.faixas; est.etapa = 'ag_hora';
        diz(msgAgHora(r.texto, r.faixas)); return;
      }
      case 'ag_hora': {
        // Cliente escreve a hora: "15", "15h", "15:30", "15h30"
        const mh = String(t).toLowerCase().match(/(\d{1,2})\s*(?:h|:|horas?)?\s*(\d{2})?/);
        const hh = mh ? parseInt(mh[1], 10) : NaN, mm = mh && mh[2] ? parseInt(mh[2], 10) : 0;
        if (!(hh >= 0 && hh <= 23 && mm >= 0 && mm <= 59)) { diz('Escreva a *hora*, ex: *15h* ou *15:30*'); return; }
        const h = String(hh).padStart(2, '0') + ':' + String(mm).padStart(2, '0');
        const p = est.agData.split('-').map((v) => parseInt(v, 10)); const hm = [hh, mm];
        const quando = Date.UTC(p[0], p[1] - 1, p[2], hh + 3, mm);
        const dentro = (est.agFaixas || []).some((f) => h >= f[0] && h <= f[1]);
        if (!dentro) { diz('😕 A loja não entrega às ' + h + ' nesse dia. ' + faixasTxt(est.agFaixas) + '\nQual horário?'); return; }
        if (quando < Date.now() + (est.agPrazo || 0) * 60000) { diz('😕 ' + h + ' é cedo demais: a loja precisa de ' + txtPrazo(est.agPrazo || 0) + ' pra preparar. O primeiro horário possível nesse dia é ' + (est.agSlots || [])[0] + '.\nQual horário?'); return; }
        est.agendado_para = Date.UTC(p[0], p[1] - 1, p[2], hm[0] + 3, hm[1]); est.agFeito = true;
        diz('📅 Anotado: entrega ' + fmtAg(est.agendado_para) + '!');
        return iniciarEndereco(loja, tel, est, diz);
      }
      case 'tel_conf':
        if (x === 1) { est.telConf = true; est.receber = null; return iniciarEndereco(loja, tel, est, diz); }
        if (x === 2) { est.etapa = 'rec_nome'; diz('Qual o *nome* de quem vai receber?'); return; }
        naoEntendi(); diz(msgTelConf(tel)); return;
      case 'rec_nome':
        if (t.length < 2) { diz('Qual o *nome* de quem vai receber?'); return; }
        est.receber = { nome: t.slice(0, 80) }; est.etapa = 'rec_tel'; diz('📞 Qual o *telefone* de quem vai receber? (com DDD, ex: 54 99999-9999)'); return;
      case 'rec_tel': {
        const rt = telBR(t);
        if (rt.length !== 11) { diz('Esse número não parece certo 😅 Mande com DDD, ex: 54 99999-9999'); return; }
        est.receber = Object.assign(est.receber || {}, { tel: rt }); est.telConf = true;
        diz('👍 Anotado! O motoboy vai ligar pra *' + est.receber.nome + '* no ' + telTxt(rt) + '.');
        return iniciarEndereco(loja, tel, est, diz);
      }
      case 'loc_conf':
        if (x === 1) { est.etapa = 'loc_numero'; diz(msgNumeroLoc(est)); return; }
        if (x === 2) { est.etapa = 'loc_rua'; diz('Qual o nome certo da sua *rua*?'); return; }
        if (x === 3) { est.etapa = 'loc_bairro'; diz('Qual o nome do seu *bairro*?'); return; }
        naoEntendi(); diz('A rua e o bairro estão certos?\n' + n(1) + 'Sim, está certo\n' + n(2) + 'A rua está errada\n' + n(3) + 'O bairro é outro'); return;
      case 'loc_rua':
        if (t.length < 3) { diz('Qual o nome da sua *rua*?'); return; }
        est.end.rua = t.slice(0, 120); est.etapa = 'loc_numero'; diz(msgNumeroLoc(est)); return;
      case 'loc_bairro':
        if (t.length < 2) { diz('Qual o nome do seu *bairro*?'); return; }
        est.end.bairro = t.slice(0, 80); est.etapa = 'loc_numero'; diz(msgNumeroLoc(est)); return;
      case 'loc_numero':
        if (!t) return;
        if (!(/^\s*0\s*$/.test(t) && est.end.numero)) est.end.numero = t.slice(0, 15);
        est.etapa = 'tipo'; diz(msgTipo()); return;
      case 'pag': {
        const fs = est.formas || [];
        const f = x ? fs[x - 1] : null;
        if (!f) { naoEntendi(); diz(await msgPag(loja, est)); return; }
        if (f.indisponivel) { diz('Essa forma não está disponível agora 😕 Escolha outra.'); diz(await msgPag(loja, est)); return; }
        est.pag = f.id;
        if (f.id === 'dinheiro') { est.etapa = 'troco'; diz('💵 Vai precisar de troco? Responda *pra quanto* (ex: 100) ou 0️⃣ se não precisa.\n\n' + AVISO_PAG.dinheiro); return; }
        return antesResumo(loja, tel, est, diz);
      }
      case 'troco': {
        const v = parseFloat(String(t).replace(/[^\d,.]/g, '').replace(',', '.'));
        est.troco = /^\s*0\s*$/.test(t) || isNaN(v) ? null : r2(v);
        return antesResumo(loja, tel, est, diz);
      }
      case 'cupom': {
        // Cupom (só com o robô ligado; desconto só nos produtos)
        if (/^\s*(0|n|n[aã]o|nao tenho|não tenho|sem cupom|pular)\s*[.!]?\s*$/i.test(t)) { est.cupom = null; return antesResumo(loja, tel, est, diz); }
        const cod = String(t || '').toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 30);
        if (!cod) { diz('Digite o código do cupom ou 0️⃣ pra seguir sem cupom.'); return; }
        const subPromo = est.carrinho.reduce((a, i) => a + (i.valido_promocao !== false ? valL(i) : 0), 0);
        let v = null; try { v = (await axios.post(urlInterna + '/cupons/validar', { loja_id: loja.id, codigo: cod, subtotal: subPromo, telefone: tel }, { timeout: 8000 })).data; } catch (e) {}
        if (!v || !v.ok) { diz('😕 ' + ((v && v.motivo) || 'Não consegui conferir esse cupom.') + '\nDigite outro código ou 0️⃣ pra seguir sem cupom.'); return; }
        est.cupom = v.cupom.codigo; diz('✅ Cupom *' + v.cupom.codigo + '* aceito: -' + reais(v.desconto) + ' nos produtos.');
        return antesResumo(loja, tel, est, diz);
      }
      case 'usar_cb':
        if (x === 1 || x === 2) { est.usarCb = x === 1; est.cbFeito = true; return antesResumo(loja, tel, est, diz); }
        naoEntendi(); diz(est.cbTxt || ''); return;
      case 'resumo':
        if (x === 1) return confirmar(loja, tel, est, diz, pausar);
        if (x === 2) { est.etapa = 'carrinho'; diz(msgCarrinho(est.carrinho)); return; }
        if (x === 3) { est.etapa = 'fim'; diz('Pedido cancelado. Quando quiser, é só mandar uma mensagem 😉'); return; }
        naoEntendi(); diz(est.resumoTxt); return;
      default:
        est.etapa = 'menu'; diz(msgMenu(loja));
    }
  }
  // Endereco digitado: manda o pin no mapa pro cliente conferir antes de calcular a tele
  function pedirConfirmacaoPin(est, diz) {
    est.etapa = 'conf_loc';
    diz('📍 Seu endereço deu *neste ponto do mapa* 👇\n' + textoEnd(est.end) + '\n\nEstá certo?\n' + n(1) + 'Sim, está certo\n' + n(2) + 'Não, vou mandar minha localização', null, { lat: est.end.lat, lng: est.end.lng, nome: textoEnd(est.end).slice(0, 80) });
  }
  // ---------- encomendas (agendamento) ----------
  const MESES = ['janeiro', 'fevereiro', 'marco', 'abril', 'maio', 'junho', 'julho', 'agosto', 'setembro', 'outubro', 'novembro', 'dezembro'];
  function mesDe(t) {
    const s0 = String(t || '').toLowerCase().normalize('NFD').replace(/[\u0300-\u036f]/g, '').trim();
    const nn = parseInt((s0.match(/\d{1,2}/) || [])[0], 10); if (nn >= 1 && nn <= 12) return nn;
    const i = MESES.findIndex((m) => s0.indexOf(m.slice(0, 3)) !== -1); return i >= 0 ? i + 1 : 0;
  }
  function horariosLoja(loja) { try { const s1 = JSON.parse(loja.loja_horarios_semana || '{}'); return s1 && typeof s1 === 'object' ? s1 : {}; } catch (e) { return {}; } }
  async function prazoAg(loja, est) {
    const sch = horariosLoja(loja); if (!Object.keys(sch).some((k) => (sch[k] || []).some((x) => x && x.abertura && x.fechamento))) return -1;
    let p = loja.agend_ativo ? (parseInt(loja.preparo_min, 10) || 0) : -1;
    const ids = (est.carrinho || []).map((i) => parseInt(i.id, 10)).filter((v) => v > 0);
    if (ids.length) { const r = await pool.query('SELECT MAX(preparo_min) m FROM produtos WHERE loja_id=$1 AND id = ANY($2::int[]) AND preparo_min IS NOT NULL', [loja.id, ids]); const m = parseInt(r.rows[0] && r.rows[0].m, 10); if (!isNaN(m) && m > p) p = m; }
    return p;
  }
  const txtPrazo = (m) => (m % 1440 === 0 ? (m / 1440) + (m === 1440 ? ' dia' : ' dias') : m % 60 === 0 ? (m / 60) + (m === 60 ? ' hora' : ' horas') : m + ' minutos');
  const msgAgDia = (pz) => '📅 *Pra qual dia é a entrega?*' + (pz > 0 ? '\n_(a loja precisa de pelo menos ' + txtPrazo(pz) + ' pra preparar)_' : '') + '\nEscreva só o *dia*, ex: *15*';
  const DSEM = ['domingo', 'segunda', 'terça', 'quarta', 'quinta', 'sexta', 'sábado'];
  function fmtAg(ms) { const b = new Date(ms - 3 * 3600000); return DSEM[b.getUTCDay()] + ' ' + String(b.getUTCDate()).padStart(2, '0') + '/' + String(b.getUTCMonth() + 1).padStart(2, '0') + ' às ' + b.toISOString().slice(11, 16); }
  function slotsDia(sch, y, mo, d, minimo) {
    const dow = new Date(Date.UTC(y, mo - 1, d)).getUTCDay(); const out = [];
    (sch[dow] || []).forEach((x) => {
      if (!x || !x.abertura || !x.fechamento) return;
      const fim = x.abertura < x.fechamento ? x.fechamento : '23:59';
      const a = x.abertura.split(':').map(Number), f = fim.split(':').map(Number);
      for (let m = Math.ceil((a[0] * 60 + a[1]) / 30) * 30; m <= f[0] * 60 + f[1]; m += 30) {
        const hm = String(Math.floor(m / 60)).padStart(2, '0') + ':' + String(m % 60).padStart(2, '0');
        if (Date.UTC(y, mo - 1, d, Math.floor(m / 60) + 3, m % 60) >= minimo && out.indexOf(hm) === -1) out.push(hm);
      }
    });
    return out.sort().slice(0, 30);
  }
  function diaAgendavel(loja, est, d, mo) {
    const sch = horariosLoja(loja); const hoje = new Date(Date.now() - 3 * 3600000);
    let y = hoje.getUTCFullYear(); if (Date.UTC(y, mo - 1, d) < Date.UTC(y, hoje.getUTCMonth(), hoje.getUTCDate())) y++;
    const dt = new Date(Date.UTC(y, mo - 1, d)); if (dt.getUTCMonth() !== mo - 1) return { erro: '😅 Essa data não existe.' };
    if (dt.getTime() - Date.now() > 60 * 86400000) return { erro: '😅 Essa data está muito longe. Escolha uma data nos próximos 60 dias.' };
    const minimo = Date.now() + (est.agPrazo || 0) * 60000;
    const sl = slotsDia(sch, y, mo, d, minimo);
    const texto = DSEM[dt.getUTCDay()] + ' ' + String(d).padStart(2, '0') + '/' + String(mo).padStart(2, '0');
    const dow = dt.getUTCDay();
    const faixas = (sch[dow] || []).filter((x) => x && x.abertura && x.fechamento).map((x) => [x.abertura, x.abertura < x.fechamento ? x.fechamento : '23:59']);
    if (sl.length) return { data: y + '-' + String(mo).padStart(2, '0') + '-' + String(d).padStart(2, '0'), slots: sl, faixas, texto };
    if (!slotsDia(sch, y, mo, d, 0).length) return { erro: '😕 A loja não entrega na ' + texto + '.' };
    for (let i = 0; i <= 60; i++) { const x = new Date(Date.UTC(hoje.getUTCFullYear(), hoje.getUTCMonth(), hoje.getUTCDate() + i)); if (slotsDia(sch, x.getUTCFullYear(), x.getUTCMonth() + 1, x.getUTCDate(), minimo).length) return { erro: '😕 A ' + texto + ' é cedo demais: a loja precisa de ' + txtPrazo(est.agPrazo || 0) + ' pra preparar. A primeira data possível é ' + DSEM[x.getUTCDay()] + ' ' + String(x.getUTCDate()).padStart(2, '0') + '/' + String(x.getUTCMonth() + 1).padStart(2, '0') + '.' }; }
    return { erro: '😕 Não tem horário disponível nessa data.' };
  }
  const faixasTxt = (fx) => 'A loja entrega ' + (fx || []).map((f) => 'das ' + f[0] + ' às ' + f[1]).join(' e ') + '.';
  const msgAgHora = (texto, fx) => '🕐 *Qual horário* no dia ' + texto + '?\n' + faixasTxt(fx) + '\nEscreva a hora, ex: *' + ((fx && fx[0] && fx[0][0]) || '15:00').replace(':00', 'h') + '* ou *' + ((fx && fx[0] && fx[0][0]) || '15:00').replace(':00', ':30') + '*';
  const msgTelConf = (tel) => '📞 Quando chegar, o motoboy vai ligar no *' + telTxt(tel) + '*. Está certo?\n' + n(1) + 'Sim, esse número\n' + n(2) + 'Outro número (o pedido é pra outra pessoa)';
  const msgNumeroLoc = (est) => '👍 Certo! Qual o *número* da casa/prédio?' + (est.end.numero ? ' (responda 0️⃣ se é ' + est.end.numero + ')' : '');
  async function usarLocalizacao(est, lat, lng, diz) {
    est.locPendente = null;
    est.end.lat = lat; est.end.lng = lng; est.end.porLocalizacao = true;
    const rv = await reverso(lat, lng);
    if (rv.rua) est.end.rua = est.end.rua || rv.rua;
    if (rv.bairro) est.end.bairro = est.end.bairro || rv.bairro;
    if (rv.cidade) est.end.cidade = rv.cidade;
    // Confere a rua/bairro que o mapa achou (o pino vale pra tele; o nome do bairro fica como o cliente diz)
    if (!est.end.rua) { est.etapa = 'loc_rua'; diz('📍 Localização recebida!\n\nQual o nome da sua *rua*?'); return; }
    est.etapa = 'loc_conf';
    diz('📍 Localização recebida! Ela bate na *' + String(est.end.rua).toUpperCase() + '*' + (est.end.bairro ? ', bairro *' + String(est.end.bairro).toUpperCase() + '*' : '') + '.\n\n_Obs: às vezes o mapa mostra outro nome de bairro. O importante é a *rua* estar certa_ 😉\n\nEstá certo?\n' + n(1) + 'Sim, está certo\n' + n(2) + 'A rua está errada\n' + n(3) + 'O bairro é outro');
  }
  // Sugestao antes de finalizar (a loja liga e escolhe a categoria/produtos): oferece uma vez por pedido,
  // e nao oferece se o cliente ja pegou algo daquela categoria/daqueles produtos
  // Pedido pelo robo: confere se a Flash Drop esta aberta (ou o cardapio fora do horario) e marca est.fechado
  async function prepararPedidoAqui(loja, est, diz) {
    // Flash Drop fechada: com o "cardapio fora do horario" ligado, o pedido vai como pedido do cardapio fechado
    // (loja aceita e paga a taxa, entrega da loja, pagamento combinado com a loja). Sem ele, so o link.
    // Loja escolheu "entrega propria" (mesmo com o Flash Drop aberto): funciona igual ao fora do horario
    const f = estadoFuncionamento(await configFuncionamento(), Date.now());
    let cfAtivo = false; try { cfAtivo = !!((await pool.query('SELECT cardapio_fechado_ativo FROM settings WHERE id=1')).rows[0] || {}).cardapio_fechado_ativo; } catch (e) {}
    const fdFechado = !!(f && f.aberto_agora === false);
    est.fechado = fdFechado || (cfAtivo && loja.loja_cardapio_entrega === 'propria'); est.cfAtivo = cfAtivo;
    if (fdFechado && !cfAtivo) { diz('No momento os pedidos estão só pelo cardápio virtual 😉\n' + linkDe(loja)); return false; }
    return true;
  }
  async function oferecerSugestao(loja, est, diz) {
    if (!loja.atend_sug_ativo || est.sugFeita) return false;
    const cats = await cardapio(loja);
    const todos = [].concat(...cats.map((c) => c.prods.map((p) => Object.assign({ _cat: c.nome }, p))));
    const ids = idsSug(loja); const cat = String(loja.atend_sug_cat || '').trim().toLowerCase();
    let lista = ids.length ? ids.map((id) => todos.find((p) => p.id === id)).filter(Boolean) : todos.filter((p) => cat && String(p._cat).toLowerCase() === cat);
    lista = lista.slice(0, 9);
    if (!lista.length) return false;
    const naLista = new Set(lista.map((p) => p.id));
    const doCarrinho = (est.carrinho || []).map((i) => todos.find((p) => p.id === i.id)).filter(Boolean);
    if (doCarrinho.some((p) => naLista.has(p.id) || (cat && String(p._cat).toLowerCase() === cat))) return false;
    est.sugFeita = true; est.sugLista = lista.map((p) => p.id);
    est.sugTxt = (loja.atend_sug_texto || TEXTO_SUG) + '\n\n' + lista.map((p, i) => n(i + 1) + nomeProd(p) + ' – ' + reais(p.preco)).join('\n') + '\n' + n(0) + 'Não, obrigado. Finalizar';
    est.etapa = 'sugestao'; diz(est.sugTxt); return true;
  }
  async function produto(loja, id) { if (!id) return null; return (await pool.query('SELECT * FROM produtos WHERE id=$1 AND loja_id=$2 AND ativo IS NOT FALSE', [id, loja.id])).rows[0] || null; }
  // Produto com quantidade minima: pergunta quantas unidades (sem observacao)
  function pedirQtd(p, est, diz, precoUn, ad) {
    est.atual = Object.assign(est.atual || { id: p.id }, { precoUn: r2(precoUn), adUn: ad || [] });
    est.etapa = 'qtd';
    diz('*' + nomeProd(p).toUpperCase() + '* – ' + reais(precoUn) + ' cada\n\nQuantas unidades você quer? (mínimo *' + qMin(p) + '*)\nResponda só o número, ex: *' + qMin(p) + '*');
  }
  function extraEscolhas(p, escolhas) {
    const gs = varsDe(p); let extra = 0; const ad = [];
    (escolhas || []).forEach((lst, gi) => (lst || []).forEach((oi) => { const g = gs[gi]; const o = g && g.opcoes[oi]; if (o) { const pr = parseFloat(o.preco) || 0; extra += pr; ad.push(g.nome + ': ' + o.nome + (pr > 0 ? ' (+R$' + pr.toFixed(2) + ')' : '')); } }));
    return { extra, ad };
  }
  // Pedido minimo da loja (soma dos produtos): nao deixa finalizar abaixo dele
  async function faltaMinimo(loja, est, diz) {
    const mm = ctx.minimos; if (!mm) return false;
    let min = 0; try { min = mm.minimoDe(await mm.lojaPor(loja.id)); } catch (e) { return false; }
    const sub = totalItens(est.carrinho || []);
    if (!(min > 0) || sub + 0.005 >= min) return false;
    est.etapa = 'carrinho';
    diz('😉 O pedido mínimo da loja é *' + reais(min) + '* em produtos. Faltam *' + reais(min - sub) + '*.\n\n' + msgCarrinho(est.carrinho));
    return true;
  }
  async function irCats(loja, est, diz) { const cats = await cardapio(loja); if (!cats.length) { est.etapa = 'menu'; diz('O cardápio ainda está vazio 😕 Peça pelo link: ' + linkDe(loja)); return; } est.etapa = 'cats'; diz(msgCats(cats, (est.carrinho || []).length)); }
  async function reenviar(loja, est, diz) { if (est.etapa === 'menu' || est.etapa === 'novo') { est.etapa = 'menu'; diz(msgMenu(loja)); } else if (est.etapa === 'carrinho') diz(msgCarrinho(est.carrinho)); else if (est.etapa === 'resumo' && est.resumoTxt) diz(est.resumoTxt); }
  const msgTipo = () => 'É *casa* ou *apartamento*?\n' + n(1) + 'Casa\n' + n(2) + 'Apartamento / condomínio';
  const msgSugs = (sugs) => sugs.length === 1
    ? '🤔 Não achei exatamente essa rua. É esta?\n\n' + n(1) + sugs[0].texto + '\n' + n(0) + 'Não, escrever de novo'
    : '🤔 Não achei exatamente essa rua. Seria alguma destas?\n\n' + sugs.map((x, i) => n(i + 1) + x.texto).join('\n') + '\n' + n(0) + 'Nenhuma, escrever de novo';
  const msgLoc = (antes) => (antes ? antes + '\n\n' : '') + '📍 Pode me mandar sua *localização*? Toque no 📎 *clipe* > *Localização* > *Localização atual*.\n\n✏️ Ou escreva o *nome da rua* de novo (confira se está certinho).\n\nSe não conseguir, responda *9* que eu chamo a loja.';
  function msgSalvos(ops) { return '📍 Onde vamos entregar?\n\n' + ops.map((e, i) => n(i + 1) + textoEnd(e) + (e.ultimo ? ' (último pedido)' : '')).join('\n') + '\n' + n(ops.length + 1) + 'Outro endereço'; }
  async function iniciarEndereco(loja, tel, est, diz) {
    if (!(est.carrinho || []).length) return irCats(loja, est, diz);
    if (!est.nome) { const nm = await nomeConhecido(loja, tel); if (nm) est.nome = nm; else { est.etapa = 'nome'; diz('Pra finalizar, qual o seu *nome*?'); return; } }
    if (!est.telConf) { est.etapa = 'tel_conf'; diz(msgTelConf(tel)); return; }
    // Encomenda: pergunta o dia, o mes e o horario antes do endereco
    if (!est.agendado_para && !est.agFeito) {
      const pz = await prazoAg(loja, est);
      if (pz >= 0) { est.agPrazo = pz; est.etapa = 'ag_dia'; diz(msgAgDia(pz)); return; }
      est.agFeito = true;
    }
    if (est.locPendente) { const lp = est.locPendente; est.end = { cidade: cidadeLoja(loja) }; return usarLocalizacao(est, lp.lat, lp.lng, diz); }
    const ops = await enderecosSalvos(loja, tel);
    if (ops.length) { est.salvos = ops; est.etapa = 'end_escolha'; diz(msgSalvos(ops)); return; }
    est.end = { cidade: cidadeLoja(loja) }; est.etapa = 'rua'; diz('📍 Vamos ao endereço de entrega.\nQual o nome da *rua*?');
  }
  function depoisTipo(loja, est, diz) {
    const e = est.end; e.complemento = e.tipo === 'apto' ? [e.bloco ? 'Bloco ' + e.bloco : '', e.apto ? 'Apto ' + e.apto : ''].filter(Boolean).join(' ') : '';
    if (e.porLocalizacao) return irPagamento(loja, est, diz);
    est.etapa = 'ref'; diz('📝 Tem algum *complemento ou ponto de referência*?\n(ex: casa dos fundos, portão verde, perto do mercado)\nEscreva aqui ou responda 0️⃣ pra pular.');
  }
  async function msgPag(loja, est) {
    const total = totalItens(est.carrinho) + (est.teleBase || 0);
    let disp = { dinheiro_disponivel: true, cartao_aproximacao_disponivel: true };
    try { disp = await disponibilidadePagamento(loja.username, total); } catch (e) {}
    const marc = formasAtend(loja); const pixOk = marc.indexOf('pix') !== -1 && await podePix(loja);
    let ids;
    if (est.fechado) {
      // Cardapio fechado: entrega da loja, entao vale o que a loja marcou (dinheiro / cartao na maquininha da loja / pix)
      // Loja entrega: dinheiro, aproximacao e maquina sao cobrados pela loja (nao mexe no saldo do Flash Drop)
      ids = marc.filter((x) => x === 'dinheiro' || x === 'aprox' || x === 'maquina_loja').map((x) => x === 'maquina_loja' ? 'cartao' : x === 'aprox' ? 'aprox_loja' : x);
      if (pixOk) ids.push('pix_direto');
      est.formas = ids.map((id) => ({ id }));
    } else {
      const marcaDe = (id) => id === 'cartao_aproximacao' ? 'aprox' : (id === 'cartao_credito' || id === 'cartao_debito') ? 'maquina_fd' : id;
      ids = formasDe(loja).filter((id) => id !== 'pix_direto' && marc.indexOf(marcaDe(id)) !== -1);
      if (ids.indexOf('cartao_credito') !== -1) ids = ids.filter((id) => id !== 'cartao_debito'); // uma linha so pra maquina
      if (pixOk) ids.push('pix_direto');
      est.formas = ids.map((id) => ({ id, indisponivel: (id === 'dinheiro' && !disp.dinheiro_disponivel) || (id === 'cartao_aproximacao' && !disp.cartao_aproximacao_disponivel) }));
    }
    if (!est.formas.length) est.formas = [{ id: 'dinheiro' }];
    return '💰 Como você vai pagar?\n\n' + est.formas.map((f, i) => n(i + 1) + NOME_PAG[f.id] + (f.indisponivel ? ' (indisponível agora)' : '') + (f.id === 'cartao_credito' || f.id === 'cartao_debito' ? ' – a tele é cobrada ida e volta' : '') + (f.id === 'cartao_aproximacao' ? ' – somente por aproximação' : '') + (f.id === 'pix_direto' ? ' (código Pix aqui no WhatsApp)' : '')).join('\n');
  }
  // Pix pelo robo: precisa so da chave Pix da loja. Nao cobra os R$ 0,50 (a mensagem do QR conta como as outras, R$ 0,07)
  async function podePix(loja) { return !!(loja.cobpix_chave && loja.cobpix_nome && ctx.gerarPix); }
  async function irPagamento(loja, est, diz) {
    // Encomenda: com o cardapio fechado ligado vai pro card da loja (taxinha), no dia ela escolhe Flash Drop ou entrega propria
    if (est.agendado_para && est.cfAtivo) est.fechado = true;
    if (est.fechado) {
      // Pedido do cardapio fechado: pagamento combinado com a loja; tele por km (ou a loja informa, se ela marcou "sem valor")
      est.pag = null;
      const kmF = (await kmEntrega(loja, est)).km;
      est.km = kmF || 0;
      const fixo = loja.loja_entrega_modo === 'fixo' && parseFloat(loja.loja_entrega_valor) > 0;
      est.semValorEntrega = !fixo && (loja.loja_entrega_modo === 'sem_valor' || kmF === null); // sem rota: a loja informa a entrega
      // Tabela propria da loja (por km ou por faixa), com o km da rota
      const tab = !est.semValorEntrega && (loja.loja_entrega_modo === 'km' || loja.loja_entrega_modo === 'faixa') ? TL.calcular(loja.loja_entrega_modo, TL.limparTabela(loja.loja_entrega_tabela), est.km) : null;
      est.teleBase = est.semValorEntrega ? 0 : fixo ? r2(loja.loja_entrega_valor) : tab !== null ? r2(tab) : await calcTele({ loja_user: loja.username, distancia: est.km, entrega_lat: est.end.lat, entrega_lng: est.end.lng, tipo_pagamento: 'dinheiro' });
      est.etapa = 'pag'; diz(await msgPag(loja, est)); return;
    }
    const kmA = (await kmEntrega(loja, est)).km;
    if (kmA === null) { diz('😕 Não consegui calcular a entrega até esse endereço agora. Já chamei um atendente da loja pra te ajudar!'); est.etapa = 'fim'; est.chamarAtendente = true; return; }
    est.km = kmA;
    est.teleBase = await calcTele({ loja_user: loja.username, distancia: est.km, entrega_lat: est.end.lat, entrega_lng: est.end.lng, tipo_pagamento: 'dinheiro' });
    est.etapa = 'pag'; diz(await msgPag(loja, est));
  }
  // Antes do resumo: pergunta o cupom (se a loja tem cupom que ele pode usar) e oferece o cashback (se tem saldo)
  async function antesResumo(loja, tel, est, diz) {
    est.telCli = tel;
    if (!est.cupomFeito) {
      est.cupomFeito = true;
      let tem = false;
      try { tem = (await pool.query(`SELECT 1 FROM cupons_loja WHERE loja_id=$1 AND ativo AND (validade IS NULL OR validade >= (NOW() - interval '3 hours')::date)
        AND (limite_total IS NULL OR usos < limite_total) AND (telefone_dono IS NULL OR telefone_dono=$2) LIMIT 1`, [loja.id, String(tel).slice(-8)])).rows.length > 0; } catch (e) {}
      if (tem) { est.etapa = 'cupom'; diz('🎟️ Tem *cupom de desconto*? Digite o código.\nSe não tiver, responda 0️⃣'); return; }
    }
    if (!est.cbFeito) {
      est.cbFeito = true;
      let cb = null; try { cb = (await axios.post(urlInterna + '/cashback/saldo', { loja_id: loja.id, telefone: tel }, { timeout: 8000 })).data; } catch (e) {}
      if (cb && cb.ativo && cb.saldo > 0) {
        est.cbTxt = '💰 Você tem *' + reais(cb.saldo) + ' de cashback* nesta loja.\nUsar neste pedido (desconto nos produtos)?\n' + n(1) + 'Sim, usar\n' + n(2) + 'Não, guardar pra depois';
        est.etapa = 'usar_cb'; diz(est.cbTxt); return;
      }
      est.usarCb = false;
    }
    return irResumo(loja, est, diz);
  }
  async function irResumo(loja, est, diz) {
    est.tele = est.fechado ? (est.teleBase || 0) : await calcTele({ loja_user: loja.username, distancia: est.km, entrega_lat: est.end.lat, entrega_lng: est.end.lng, tipo_pagamento: est.pag });
    const sub = totalItens(est.carrinho); const subPromo = est.carrinho.reduce((s, i) => s + (i.valido_promocao !== false ? valL(i) : 0), 0);
    est.desconto = 0; est.promo = null; est.cupomCod = null; est.cbUsado = 0;
    try {
      const r = await axios.post(urlInterna + '/loja-promocoes/calcular-desconto', { loja_id: loja.id, subtotal: subPromo, forma_pagamento: est.pag, valor_frete: est.tele, cupom: est.cupom || null, telefone: est.telCli || null, usar_cashback: !!est.usarCb }, { timeout: 8000 });
      est.desconto = r2(r.data && r.data.desconto); est.promo = r.data && r.data.promo ? r.data.promo.nome : null;
      est.cupomCod = (r.data && r.data.promo && r.data.promo.cupom) || null; est.cbUsado = r2(r.data && r.data.cashback && r.data.cashback.usado);
    } catch (e) {}
    est.produtos = r2(Math.max(0, sub - est.desconto));
    const total = r2(est.produtos + est.tele);
    est.resumoTxt = '📝 *Resumo do pedido*\n\n' + linhasCarrinho(est.carrinho) + '\n\n' +
      (est.desconto > 0 ? '🎉 ' + (/^(Cupom|Cashback)/.test(est.promo || '') ? '' : 'Promoção ') + (est.promo || '') + ': -' + reais(est.desconto) + '\n' : '') +
      'Produtos: ' + reais(est.produtos) + '\n🛵 Entrega: ' + (est.fechado && est.semValorEntrega ? 'a loja vai te informar' : reais(est.tele)) + (est.pag === 'cartao_credito' || est.pag === 'cartao_debito' ? ' (ida e volta)' : '') + '\n*Total: ' + reais(total) + (est.fechado && est.semValorEntrega ? ' + entrega' : '') + '*\n\n' +
      (est.agendado_para ? '📅 *Entrega: ' + fmtAg(est.agendado_para) + '*\n' : '') + '👤 ' + (est.nome || '') + (est.receber && est.receber.tel ? '\n📞 Recebe: ' + est.receber.nome + ' – ' + telTxt(est.receber.tel) : '') + '\n📍 ' + textoEnd(est.end) + (est.end.ref ? '\n   Ref.: ' + est.end.ref : '') + '\n' +
      '💰 ' + (est.pag === 'combinar_loja' ? 'Forma de pagamento: combinar com a loja' : NOME_PAG[est.pag]) + (est.pag === 'dinheiro' && est.troco ? ' (troco pra ' + reais(est.troco) + ')' : '') + (AVISO_PAG[est.pag] && !est.fechado ? '\n' + AVISO_PAG[est.pag] : '') + '\n\n' +
      n(1) + 'Confirmar pedido\n' + n(2) + 'Alterar itens\n' + n(3) + 'Cancelar';
    est.etapa = 'resumo'; diz(est.resumoTxt);
  }
  async function confirmar(loja, tel, est, diz, pausar) {
    const e = est.end; const el = enderecoLoja(loja);
    const itens = est.carrinho.map((i) => qtdL(i) + 'x ' + i.nome + (i.adicionais && i.adicionais.length ? ' [' + i.adicionais.join(' | ') + ']' : '') + (i.obs ? ' (obs: ' + i.obs + ')' : '') + ' (R$' + valL(i).toFixed(2) + ')').join(' | ');
    const obsPromo = est.desconto > 0 ? ' | 🎉 PROMOÇÃO: ' + (est.promo || 'Promoção') + ' - Desconto R$ ' + est.desconto.toFixed(2) + ' nos produtos (loja arca com o desconto)' : '';
    const compEnt = [e.complemento, e.ref].filter(Boolean).join(' - ');
    const obsEnt = [est.fechado && est.pag ? '💰 Cliente vai pagar: ' + (NOME_PAG[est.pag] || est.pag).replace(/^\S+\s/, '') + (est.pag === 'pix_direto' ? ' (código Pix mandado pelo robô)' : '') : '', est.pag === 'dinheiro' && est.troco ? 'Troco para ' + reais(est.troco) : '', e.porLocalizacao ? '📍 Localização exata do cliente (mandada pelo WhatsApp, mais certa que o endereço): https://maps.google.com/?q=' + e.lat + ',' + e.lng : '', est.receber && est.receber.tel ? '📞 Receber: ' + est.receber.nome + ' – ' + telTxt(est.receber.tel) + ' (ligar pra esse número)' : '', '🤖 Pedido feito pelo atendente do WhatsApp'].filter(Boolean).join(' | ');
    const corpo = {
      loja_user: loja.username, loja_name: loja.name, endereco_coleta: el.texto, bairro_coleta: el.bairro,
      endereco_entrega: [e.rua, e.numero, e.bairro, e.cidade].filter(Boolean).join(', ') + (compEnt ? ' - ' + compEnt : ''),
      bairro_destino: e.bairro || null, nome_cliente: est.nome || 'Cliente WhatsApp', telefone_cliente: tel, cpf_cliente: null,
      cod_pedido: 'WA-' + Date.now().toString().slice(-6), cobrar_cliente: 'sim', valor_pedido: est.produtos, valor_produtos: est.produtos,
      valor_taxa_entrega: est.tele, desconto_promocao: est.desconto || 0, nome_promocao: est.promo || null, cupom_codigo: est.cupomCod || undefined, cashback_usado: est.cbUsado || 0, distancia: est.km,
      agendado_para: est.agendado_para || undefined, produtos_ids: (est.carrinho || []).map((i) => i.id), produtos_qtd: (est.carrinho || []).reduce((o, i) => { if (i.id) o[i.id] = (o[i.id] || 0) + qtdL(i); return o; }, {}),
      tipo_pagamento: est.fechado ? 'combinar_loja' : est.pag, valor_total: est.tele, valor_motoboy: 0, comissao: 0, obs_coleta: 'Itens: ' + itens + obsPromo,
      obs_entrega_loja: obsEnt, plataforma: 'cardapio', entrega_tipo: 'loja', status: 'pendente', complemento_coleta: null,
      complemento_entrega: compEnt || null, coleta_lat: (est.coordLoja && est.coordLoja.lat) || parseFloat(loja.lat) || null, coleta_lng: (est.coordLoja && est.coordLoja.lng) || parseFloat(loja.lng) || null, entrega_lat: e.lat, entrega_lng: e.lng
    };
    const chave = loja.username + '|' + fim10(tel);
    app.locals.atendCriando.add(chave);
    let pedido;
    try {
      const r = await axios.post(urlInterna + '/orders', corpo, { timeout: 30000, validateStatus: () => true });
      if (r.status >= 300) {
        const err = (r.data && r.data.error) || ('erro ' + r.status);
        if (r.status === 409 && (est.pag === 'dinheiro' || est.pag === 'cartao_aproximacao')) { est.etapa = 'pag'; diz('😕 ' + err); diz(await msgPag(loja, est)); return; }
        diz('😕 Não consegui enviar seu pedido: ' + err + '\nVou chamar um atendente da loja.'); est.etapa = 'fim'; return;
      }
      pedido = r.data;
    } finally { setTimeout(() => app.locals.atendCriando.delete(chave), 60000); }
    const so = !!(pedido && pedido.so_cardapio);
    const valorPix = so ? r2((est.produtos || 0) + (est.semValorEntrega ? 0 : (est.tele || 0))) : r2((parseFloat(pedido.valor_pedido) || 0) + (parseFloat(pedido.valor_total) || 0));
    if (so) diz('✅ *Pedido #' + pedido.id + ' enviado pra loja!*\n\nAssim que a loja aceitar, ela confirma aqui com você' + (est.semValorEntrega ? ' o valor da entrega' : '') + '. Obrigado! 😊');
    else diz('✅ *Pedido #' + pedido.id + ' enviado pra loja!*\nTotal: *' + reais(valorPix) + '*\n\nAssim que a loja aceitar você recebe a confirmação aqui. Obrigado! 😊');
    if (est.pag === 'pix_direto') {
      const nome = loja.cobpix_nome; const ch = loja.cobpix_chave;
      let cod = null; try { cod = ctx.gerarPix({ chave: ch, nome, cidade: cidadeLoja(loja), valor: valorPix, txid: 'FD' + pedido.id }); } catch (e2) {}
      if (cod) {
        diz('💸 *Pagamento no PIX: ' + reais(valorPix) + '*' + (so && est.semValorEntrega ? ' (produtos; a entrega a loja te informa)' : '') + '\nRecebedor: *' + nome + '*\nCopie o código abaixo e cole no app do banco, em *Pix Copia e Cola*, ou leia o QR Code.\n\n🧾📎 *IMPORTANTE: depois de pagar, ENVIE O COMPROVANTE AQUI nesta conversa!* 👇');
        diz(cod); diz('QR Code do Pix - ' + reais(valorPix), cod);
        await cobrarPix(loja, pedido.id, valorPix);
      } else diz('💸 A loja vai te passar a chave Pix por aqui.');
    }
    try { await pool.query('UPDATE orders SET cobpix_enviada=true WHERE id=$1', [pedido.id]); } catch (e3) {} // ja confirmado aqui: o Premium de confirmacao nao manda de novo
    est.cupomFeito = false; est.cbFeito = false; est.cupom = null; est.usarCb = false;
    est.etapa = 'fim'; est.carrinho = []; est.ultimoPedido = pedido.id; est.sugFeita = false; est.telConf = false; est.receber = null; est.agendado_para = null; est.agFeito = false;
    pausar('pedido_feito'); // depois do pedido (comprovante, duvidas) quem conversa e a loja
  }

  // Pix mandado pelo robo: so marca o pedido (sem os R$ 0,50 desde 07/12/2026; a mensagem do QR ja foi cobrada como as outras)
  async function cobrarPix(loja, pedidoId, valor) {
    try {
      await pool.query('UPDATE orders SET cobpix_enviada=true, cobpix_valor=$2 WHERE id=$1', [pedidoId, valor]);
    } catch (e) { console.error('[ATENDENTE] cobrança Pix pedido #' + pedidoId + ':', e.message); }
  }

  return { processar, PRECO_MSG, fecharAtendimento, encerrarInativos, avisarCarrinhos, enviarAviso, geo: { geocodificar, reverso, bairrosDaRua, kmRota, kmGoogle } };
};
