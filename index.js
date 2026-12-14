const jwt = require('jsonwebtoken'); // rebuild // v2
const express = require('express');
const cors = require('cors');
const { Pool } = require('pg');
const axios = require('axios');
const TelegramBot = require('node-telegram-bot-api');
require('dotenv').config();

const app = express();
app.use(cors({ origin: '*', methods: ['GET','POST','PUT','DELETE','OPTIONS'], allowedHeaders: ['Content-Type','Authorization'] }));
app.options('*', cors());
app.use('/admin/avisos-loja', express.json({ limit: '2mb' })); // avisos com imagem (imagem em base64)
app.use(express.json());

const pool = new Pool({ connectionString: process.env.DATABASE_URL, ssl: { rejectUnauthorized: false } });
// Rota iFood com varios pontos (rota_ifood.js): instalada antes do app.listen. So age em pedidos com rota_id.
let _rota = null;
// Cardapio com a Flash Drop fechada (cardapio_fechado.js): so age em pedidos so_cardapio ou com a chave do admin ligada.
let _cf = null;
let _cobpix = null; // Premium Cobranca Pix no WhatsApp (cobranca_pix.js)
let _admWpp = null; // Modo administrador no WhatsApp do sistema (admin_wpp.js)
let _msgcli = null; // Premium mensagens pros clientes da loja (mensagens_clientes.js)
let _atend = null; // Premium atendente do cardapio no WhatsApp (atendente_whatsapp.js)
// Grupo dos motoboys: anota em cada pedido se ele ja foi avisado no grupo principal/secundario
// (disponivel, em preparo, repost...). O "Pedido Cancelado" so vai pro grupo que ja tinha recebido o pedido.
pool.query('ALTER TABLE orders ADD COLUMN IF NOT EXISTS grupo1_avisado BOOLEAN DEFAULT false').catch(() => {});
pool.query('ALTER TABLE orders ADD COLUMN IF NOT EXISTS robo_manual BOOLEAN DEFAULT false').catch(() => {});
pool.query('ALTER TABLE orders ADD COLUMN IF NOT EXISTS grupo2_avisado BOOLEAN DEFAULT false')
  // Pedidos que ja estavam rodando antes desta mudanca: considera avisados (pra nao perder o "cancelado" deles)
  .then(() => pool.query("UPDATE orders SET grupo1_avisado=true, grupo2_avisado=true WHERE status IN ('em_preparo','pendente','aceito','na_loja','coletado','no_cliente') AND created_at < NOW() AND NOT grupo1_avisado AND created_at > NOW() - INTERVAL '2 days' AND id NOT IN (SELECT id FROM orders WHERE created_at > NOW() - INTERVAL '1 minute')"))
  .catch(() => {});
axios.interceptors.request.use((cfg) => {
  try {
    if (cfg && /\/api\/send-group-message$/.test(String(cfg.url || ''))) {
      const d = typeof cfg.data === 'string' ? JSON.parse(cfg.data) : (cfg.data || {});
      const m = String(d.message || '');
      const id = (m.match(/Pedido #(\d+)/) || [])[1];
      if (id && !/Pedido Cancelado/.test(m)) pool.query('UPDATE orders SET ' + (d.grupo === 'secundario' ? 'grupo2_avisado' : 'grupo1_avisado') + '=true WHERE id=$1', [parseInt(id, 10)]).catch(() => {});
    }
  } catch (e) {}
  return cfg;
});
let _avisosLog = null; // registro dos avisos do WhatsApp do sistema (avisos_log.js)
let _avisoLoja = null; // Avisos pro WhatsApp da loja: pedido novo e lembrete de encomenda (avisos_loja.js)
let _minimos = null; // Pedido minimo e quantidade minima (minimos.js)
let _cupons = null; let _carrinhos = null; let _cashback = null; let _lucro = null; let _campanhas = null; // Cupons de desconto da loja (cupons.js)
let _agend = null; // Tempo de preparo e pedidos agendados (agendamento.js)

// Registra um evento de aceite/cancelamento/timeout de motoboy num pedido, para
// manter o historico completo mesmo quando motoboy_id/motoboy_name do pedido
// sao sobrescritos por um novo motoboy. Nunca deve derrubar o fluxo principal.
async function registrarEventoMotoboyPedido(orderId, motoboyId, motoboyName, evento, descricao) {
  try {
    await pool.query(
      'INSERT INTO pedido_motoboy_eventos (order_id, motoboy_id, motoboy_name, evento, descricao) VALUES ($1,$2,$3,$4,$5)',
      [orderId, motoboyId || null, motoboyName || null, evento, descricao || null]
    );
  } catch (e) { console.error('[PEDIDO_MOTOBOY_EVENTOS] Erro ao registrar:', e.message); }
}

// ===== Contagem de entregas para premiacao (promocoes do dia e meta da indicacao de motoboy) =====
// Pedido normal: chamado a cada entrega. Rota iFood: chamado UMA vez por motoboy quando a rota termina (_premiacaoRota).
async function _promoContarEntrega(motoboyId, orderId) {
          const todayPromos = await pool.query(
            `SELECT * FROM promotions WHERE ativa=true AND tipo='dia'`
          );
          for (const promo of todayPromos.rows) {
            const today = new Date(Date.now()-3*60*60*1000).toISOString().slice(0,10);
            await pool.query(
              `INSERT INTO promotion_progress (promotion_id, motoboy_id, contagem, data_ref)
               VALUES ($1, $2, 1, $3)
               ON CONFLICT (promotion_id, motoboy_id, data_ref)
               DO UPDATE SET contagem = promotion_progress.contagem + 1`,
              [promo.id, motoboyId, today]
            );
            const prog = await pool.query(
              `SELECT * FROM promotion_progress WHERE promotion_id=$1 AND motoboy_id=$2 AND data_ref=$3`,
              [promo.id, motoboyId, today]
            );
            const p = prog.rows[0];
            if (p && p.contagem >= promo.meta_entregas && !p.pago) {
              const bonus = parseFloat(promo.valor_bonus);
              await pool.query(
                `UPDATE promotion_progress SET pago=true, pago_at=NOW() WHERE id=$1`,
                [p.id]
              );
              await pool.query(
                `UPDATE users SET balance = COALESCE(balance,0) + $1 WHERE id=$2`,
                [bonus, motoboyId]
              );
              await pool.query(
                'INSERT INTO motoboy_wallet_events (motoboy_id, tipo, valor, descricao, order_id) VALUES ($1,$2,$3,$4,$5)',
                [motoboyId, 'bonus_promo', bonus, 'Bonus promocao ' + promo.nome, orderId]
              );
              await pool.query(
                `UPDATE platform_wallet SET balance = balance - $1, total_sacado = total_sacado + $1, updated_at=NOW() WHERE id=1`,
                [bonus]
              );
              await pool.query(
                `INSERT INTO platform_events (tipo, valor, descricao, order_id) VALUES ('promocao', $1, $2, $3)`,
                [bonus, 'Bonus promocao ' + promo.nome + ' - motoboy id ' + motoboyId, orderId]
              );
              console.log('[PROMO] Bonus R$' + bonus + ' pago ao motoboy id=' + motoboyId);
            }
          }
}
async function _indicacaoMotoboyContar(motoboyId, orderId) {
  const refCfg = await pool.query('SELECT * FROM referral_settings WHERE id=1'); if (!refCfg.rows[0] || !refCfg.rows[0].ativo) return;
  const now = new Date();
            const mbRef = await pool.query(
              `SELECT r.* FROM referrals r WHERE r.referred_id=$1
               AND r.referred_role='motoboy' AND r.status_ref='ativo' AND r.bonus_pago=false`, [motoboyId]);
            if (mbRef.rows.length > 0) {
              const ref = mbRef.rows[0];
              const prazoOk = !ref.data_fim || new Date(ref.data_fim) > now;
              if (prazoOk) {
                await pool.query(`UPDATE referrals SET total_pedidos_validos = total_pedidos_validos + 1 WHERE id=$1`, [ref.id]);
                const updated = await pool.query('SELECT * FROM referrals WHERE id=$1', [ref.id]);
                const upd = updated.rows[0];
                console.log('[REFERRAL] Motoboy pedido contabilizado: ' + upd.total_pedidos_validos + '/' + upd.meta_pedidos);
                // Se atingiu a meta ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ pagar bÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ´nus automaticamente
                if (upd && upd.total_pedidos_validos >= upd.meta_pedidos && upd.meta_pedidos > 0) {
                  const bonus = parseFloat(upd.bonus_valor || 0);
                  if (bonus > 0) {
                    await pool.query('UPDATE users SET balance = balance + $1 WHERE id=$2', [bonus, upd.referrer_id]);
              await pool.query(
                'INSERT INTO motoboy_wallet_events (motoboy_id, tipo, valor, descricao, order_id) VALUES ($1,$2,$3,$4,$5)',
                [upd.referrer_id, 'bonus_indicacao', bonus, 'Bonus indicacao motoboy #' + orderId, orderId]
              );
                      await pool.query(`UPDATE platform_wallet SET balance = balance - $1, total_sacado = total_sacado + $1, updated_at=NOW() WHERE id=1`, [bonus]);
                    await pool.query(
                      `INSERT INTO referral_earnings (referrer_id, referred_id, order_id, valor, tipo)
                       VALUES ($1,$2,$3,$4,'bonus_meta_motoboy')`,
                      [upd.referrer_id, motoboyId, orderId, bonus]);
                    await pool.query(
                      `UPDATE referrals SET bonus_pago=true, total_ganho=$1,
                         data_conclusao=NOW(), status_ref='concluido' WHERE id=$2`, [bonus, upd.id]);
                    console.log('[REFERRAL] Bonus meta motoboy pago: R$' + bonus + ' ao indicador id=' + upd.referrer_id);
                  }
                }
              } else {
                // Prazo expirado ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ marcar como expirado
                await pool.query(`UPDATE referrals SET status_ref='expirado' WHERE id=$1`, [ref.id]);
                console.log('[REFERRAL] Indicacao motoboy expirada id=' + ref.id);
              }
            }
}
// Rota iFood terminada (nenhuma entrega em andamento): cada motoboy que entregou ao menos uma ganha 1 ponto, uma vez so
// (tabela rota_premiacao). Vale para o retorno a loja e para o socorro (a rota original conta para quem entregou nela;
// a rota de socorro conta para quem a fez).
const _ROTA_EM_ANDAMENTO = ['novo', 'em_preparo', 'rota_espera', 'pendente', 'aceito', 'na_loja', 'coletado', 'no_cliente'];
async function _premiacaoRota(rotaId) {
  try {
    const ps = (await pool.query('SELECT id, status, motoboy_id FROM orders WHERE rota_id=$1 ORDER BY id', [rotaId])).rows;
    if (!ps.length || ps.some((p) => _ROTA_EM_ANDAMENTO.includes(p.status))) return;
    const porMb = {}; ps.filter((p) => p.status === 'entregue' && p.motoboy_id).forEach((p) => { porMb[p.motoboy_id] = p.id; });
    for (const mb of Object.keys(porMb)) {
      const ins = await pool.query('INSERT INTO rota_premiacao (rota_id, motoboy_id) VALUES ($1,$2) ON CONFLICT DO NOTHING RETURNING rota_id', [rotaId, mb]);
      if (!ins.rows.length) continue;
      try { await _promoContarEntrega(parseInt(mb), porMb[mb]); } catch (e1) { console.error('[PROMO] Erro promocao (rota):', e1.message); }
      try { await _indicacaoMotoboyContar(parseInt(mb), porMb[mb]); } catch (e2) { console.error('[REFERRAL] Erro indicacao (rota):', e2.message); }
      console.log('[PROMO] Rota iFood #' + rotaId + ' terminada: +1 entrega para promoções do motoboy id=' + mb);
    }
  } catch (e) { console.error('[PROMO] Erro premiacao rota:', e.message); }
}

// SANITIZACAO DE INPUT - protecao XSS e SQL Injection
// Decodifica as entidades HTML que o sanitize antigo gravava no banco (&#x27; &#39; &quot; &lt; &gt; &amp;) -> texto puro
function _txtPuro(v) {
  if (v === null || v === undefined || typeof v !== 'string') return v;
  return v.replace(/&#x27;|&#39;/gi, "'").replace(/&quot;/gi, '"').replace(/&lt;/gi, '<').replace(/&gt;/gi, '>').replace(/&#x2F;/gi, '/').replace(/&amp;/gi, '&');
}
function sanitize(val) {
  if (val === null || val === undefined) return val;
  if (typeof val !== 'string') return val;
  // Texto e salvo PURO (sem entidades HTML como &#x27;): quem exibe em HTML escapa na hora de exibir.
  // < e > sao removidos (nome/endereco/obs nao precisam deles), entao nenhum texto salvo vira tag em tela nenhuma.
  return _txtPuro(val)
    .replace(/[<>]/g, '')
    .replace(/\/\//g, '')
    .replace(/--/g, '')
    .replace(/\/\*/g, '')
    .replace(/\*\//g, '')
    .replace(/;\s*(DROP|ALTER|CREATE|DELETE|UPDATE|INSERT|EXEC|EXECUTE|UNION|SELECT)/gi, '')
    .trim();
}
function san(obj, ...fields) {
  const out = { ...obj };
  fields.forEach(f => { if (out[f] !== undefined && out[f] !== null) out[f] = sanitize(String(out[f])); });
  return out;
}
function sanitizeAddress(val) { if (val === null || val === undefined) return val; if (typeof val !== 'string') return val; try { const obj = JSON.parse(val); const out = {}; Object.keys(obj).forEach(function(k){ out[k] = typeof obj[k] === 'string' ? sanitize(obj[k]) : obj[k]; }); return JSON.stringify(out); } catch (e) { return sanitize(val); } } // FIM SANITIZACAO

// Gera slug do nome da loja
function slugify(str){
  return str.toLowerCase().normalize('NFD').replace(/[\u0300-\u036f]/g,'').replace(/[^a-z0-9\s-]/g,'').trim().replace(/[\s_]+/g,'-').replace(/-+/g,'-');
}

// Telegram Bot
const bot = process.env.TELEGRAM_BOT_TOKEN ? new TelegramBot(process.env.TELEGRAM_BOT_TOKEN, {polling: true}) : null; async function sendPushToOnlineMotoboys(titulo, corpo, dataExtra) { try { const rPush = await pool.query("SELECT id, push_token, app_abre_auto FROM users WHERE role='motoboy' AND online=true AND push_token IS NOT NULL AND (blocked IS NOT TRUE) AND (blocked_until IS NULL OR blocked_until <= (EXTRACT(EPOCH FROM NOW()) * 1000)::BIGINT)"); if (dataExtra && dataExtra.orderId) rPush.rows = await _filtrarSaldoPedido(rPush.rows, { orderId: dataExtra.orderId }); if (!rPush.rows.length) return; let ocupadoIds = new Set(); try { const rOcupados = await pool.query("SELECT DISTINCT motoboy_id FROM orders WHERE motoboy_id IS NOT NULL AND status IN ('aceito','na_loja','coletado','no_cliente')"); ocupadoIds = new Set(rOcupados.rows.map(function(r){ return r.motoboy_id; })); } catch(eOcc) { console.error('[PUSH] Erro ao checar motoboys ocupados:', eOcc.message); } const mensagens = rPush.rows.map(function(row) { const ocupado = ocupadoIds.has(row.id); return { to: row.push_token, sound: ocupado ? null : 'default', title: titulo, body: corpo, data: Object.assign({}, dataExtra || {}, { silencioso: ocupado }), priority: 'high', channelId: ocupado ? 'pedidos_flashdrop_silencioso' : 'pedidos_flashdrop_v3', categoryId: 'novo_pedido' }; }); rPush.rows.forEach(function(row) { if (!ocupadoIds.has(row.id) && row.app_abre_auto === true) { mensagens.push({ to: row.push_token, data: Object.assign({}, dataExtra || {}, { abrirApp: true }), priority: 'high', ttl: 60, _contentAvailable: true }); } }); for (let i = 0; i < mensagens.length; i += 90) { const chunk = mensagens.slice(i, i + 90); await axios.post('https://exp.host/--/api/v2/push/send', chunk, { headers: { 'Content-Type': 'application/json', 'Accept': 'application/json', 'Accept-Encoding': 'gzip, deflate' } }).catch(function(eChunk) { console.error('[PUSH] Erro chunk:', eChunk.message); }); } } catch(ePush) { console.error('[PUSH] Erro ao enviar push:', ePush.message); } }
const ADMIN_ID = 738230199;

// Bot Commands
if (bot) {
  bot.onText(/\/registrar (.+)/, async (msg, match) => {
    const telegram_id = msg.from.id;
    const username = match[1];
    try {
      await pool.query('UPDATE users SET telegram_id=$1 WHERE username=$2', [telegram_id, username]);
      bot.sendMessage(telegram_id, 'Registrado! Voce recebera notificacoes de novos pedidos.');
    } catch(e) {
      bot.sendMessage(telegram_id, 'Erro ao registrar. Verifique seu username.');
    }
  });
  bot.on('location', async (msg) => {
    const telegram_id = msg.from.id;
    const {latitude, longitude} = msg.location;
    try {
      await pool.query('UPDATE users SET lat=$1, lng=$2, last_location_update=NOW() WHERE telegram_id=$3', [latitude, longitude, telegram_id]);
    } catch(e) {}
  });
}

// Gera e atribui um custom_id (M0000 para motoboy, L000000 para loja) garantido unico.
// Usa o MAIOR numero ja usado (nao a contagem) para nao reaproveitar numero de conta excluida,
// e tenta de novo em caso de colisao (corrida de duas pessoas se cadastrando ao mesmo tempo).
async function atribuirCustomIdUnico(userId, role) {
  let prefix, digits;
  if (role === 'motoboy') { prefix = 'M'; digits = 4; }
  else if (role === 'loja') { prefix = 'L'; digits = 6; }
  else return null;
  const maxRes = await pool.query(
    "SELECT COALESCE(MAX(CAST(SUBSTRING(custom_id FROM LENGTH($1)+1) AS INTEGER)), 0) AS maxnum FROM users WHERE role=$2 AND custom_id ~ ('^' || $1 || '[0-9]+$')",
    [prefix, role]
  );
  let next = parseInt(maxRes.rows[0].maxnum, 10) + 1;
  for (let tentativa = 0; tentativa < 30; tentativa++) {
    const candidato = prefix + String(next).padStart(digits, '0');
    try {
      await pool.query('UPDATE users SET custom_id=$1 WHERE id=$2', [candidato, userId]);
      return candidato;
    } catch (e) {
      if (e.code === '23505') { next++; continue; } // ja existe (colisao) - tenta o proximo numero
      throw e;
    }
  }
  throw new Error('Nao foi possivel gerar um ID unico para o usuario ' + userId + ' apos varias tentativas.');
}

// Regra: uma loja so pode ficar online se ja tiver foto/logo de perfil e pelo menos 3 produtos ativos no cardapio.
async function verificarPerfilLojaCompleto(lojaId) {
  const uRes = await pool.query('SELECT foto_url FROM users WHERE id=$1', [lojaId]);
  const fotoOk = !!(uRes.rows[0] && uRes.rows[0].foto_url && String(uRes.rows[0].foto_url).trim());
  const prodRes = await pool.query('SELECT COUNT(*) FROM produtos WHERE loja_id=$1 AND ativo=true', [lojaId]);
  const qtdProdutos = parseInt(prodRes.rows[0].count, 10) || 0;
  const faltando = [];
  if (!fotoOk) faltando.push('adicionar uma foto/logo no perfil');
  if (qtdProdutos < 3) faltando.push('cadastrar pelo menos 3 produtos no cardápio (tem ' + qtdProdutos + ')');
  return { ok: faltando.length === 0, faltando, qtdProdutos, fotoOk };
}

async function initDB() {
  await pool.query(`
    CREATE TABLE IF NOT EXISTS users (
      id SERIAL PRIMARY KEY,
      username VARCHAR(50) UNIQUE NOT NULL,
      password VARCHAR(100) NOT NULL,
      role VARCHAR(20) NOT NULL,
      name VARCHAR(100) NOT NULL,
      address TEXT,
      phone VARCHAR(30),
      vehicle VARCHAR(100),
      credit DECIMAL DEFAULT 0,
      balance DECIMAL DEFAULT 0,
      online BOOLEAN DEFAULT false,
      blocked BOOLEAN DEFAULT false,
      telegram_id BIGINT,
      lat DECIMAL,
      lng DECIMAL,
      last_location_update TIMESTAMP,
      created_at TIMESTAMP DEFAULT NOW()
    );
    CREATE TABLE IF NOT EXISTS orders (
      id SERIAL PRIMARY KEY,
      loja_user VARCHAR(50),
      loja_name VARCHAR(100),
      plataforma VARCHAR(50),
      endereco_coleta TEXT,
      endereco_entrega TEXT,
      bairro_destino VARCHAR(100),
      nome_cliente VARCHAR(100),
      telefone_cliente VARCHAR(30),
      cod_pedido VARCHAR(50),
      cobrar_cliente VARCHAR(20) DEFAULT 'nao',
      tipo_pagamento VARCHAR(20) DEFAULT 'dinheiro',
      valor_pedido DECIMAL DEFAULT 0,
      valor_total DECIMAL DEFAULT 0,
      valor_motoboy DECIMAL DEFAULT 0,
      comissao DECIMAL DEFAULT 0,
      distancia DECIMAL DEFAULT 0,
      previsao VARCHAR(10),
      obs TEXT,
      status VARCHAR(30) DEFAULT 'pendente',
      motoboy_name VARCHAR(100),
      motoboy_id INTEGER,
      pending_until BIGINT,
      arrive_deadline BIGINT,
      t_aceito TIMESTAMP,
      t_na_loja TIMESTAMP,
      t_coletado TIMESTAMP,
      t_no_cliente TIMESTAMP,
      t_entregue TIMESTAMP,
      created_at TIMESTAMP DEFAULT NOW(),
      notified_admin BOOLEAN DEFAULT false
    );
    CREATE TABLE IF NOT EXISTS settings (
      id SERIAL PRIMARY KEY,
      min_fee DECIMAL DEFAULT 8.00,
      price_per_km DECIMAL DEFAULT 2.50,
      arrancada DECIMAL DEFAULT 5.00,
      commission DECIMAL DEFAULT 2.00,
      max_per_motoboy INT DEFAULT 2,
      launch_delay_minutes INT DEFAULT 60
    );
    INSERT INTO settings (id) VALUES (1) ON CONFLICT DO NOTHING;
    INSERT INTO users (username,password,role,name) VALUES ('admin','admin123','admin','Administrador') ON CONFLICT DO NOTHING;
    INSERT INTO users (username,password,role,name,approved) VALUES ('FlashDropFinanceiro','financeiro123','financeiro','Financeiro',true) ON CONFLICT DO NOTHING;
    INSERT INTO users (username,password,role,name,approved,blocked) VALUES ('flashdrop_entrega_direta','${'x' + Math.random().toString(36).slice(2) + Math.random().toString(36).slice(2)}','loja','FlashDrop - Entrega Direta',true,true) ON CONFLICT DO NOTHING;
  `);

  // Migrations
  try { await pool.query("ALTER TABLE orders ADD COLUMN IF NOT EXISTS tipo_pagamento VARCHAR(20) DEFAULT 'dinheiro'"); } catch(e) {}
  try { await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS blocked_until BIGINT DEFAULT 0"); } catch(e) {}
  try { await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS penalty_count INTEGER DEFAULT 0"); } catch(e) {}
  try { await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS penalty_date TEXT"); } catch(e) {}
  try { await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS cpf VARCHAR(14)"); } catch(e) {}
  try { await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS approved BOOLEAN DEFAULT false"); } catch(e) {}
  try { await pool.query("UPDATE users SET approved=true WHERE (approved IS NULL OR approved=false) AND created_at < '2026-04-17 20:00:00'"); } catch(e) {}
  try { await pool.query("ALTER TABLE orders ADD COLUMN IF NOT EXISTS observacao_entrega TEXT"); } catch(e) {}
  try { await pool.query("ALTER TABLE orders ADD COLUMN IF NOT EXISTS telefone_loja VARCHAR(30)"); } catch(e) {}
  try { await pool.query("ALTER TABLE orders ALTER COLUMN motoboy_id TYPE INTEGER USING motoboy_id::INTEGER"); } catch(e) {}
  try { await pool.query("ALTER TABLE orders ADD COLUMN IF NOT EXISTS t_retornado TIMESTAMP"); } catch(e) {}
  try { await pool.query("ALTER TABLE orders ADD COLUMN IF NOT EXISTS complemento_coleta TEXT"); } catch(e) {}
  try { await pool.query("ALTER TABLE orders ADD COLUMN IF NOT EXISTS complemento_entrega TEXT"); } catch(e) {}
  try { await pool.query("ALTER TABLE orders ADD COLUMN IF NOT EXISTS bairro_coleta VARCHAR(100)"); } catch(e) {}
  try { await pool.query("ALTER TABLE orders ADD COLUMN IF NOT EXISTS obs_coleta TEXT"); } catch(e) {}
  try { await pool.query("ALTER TABLE orders ADD COLUMN IF NOT EXISTS obs_entrega_loja TEXT"); } catch(e) {}
  try { await pool.query("ALTER TABLE orders ADD COLUMN IF NOT EXISTS delivery_code VARCHAR(4)"); } catch(e) {}
    try { await pool.query("ALTER TABLE orders ADD COLUMN IF NOT EXISTS cpf_cliente VARCHAR(14)"); } catch(e) {}
    try { await pool.query("CREATE TABLE IF NOT EXISTS avaliacoes (id SERIAL PRIMARY KEY, order_id INTEGER UNIQUE, loja_user VARCHAR(50), cod_pedido VARCHAR(50), nota INTEGER NOT NULL, comentario TEXT, created_at TIMESTAMP DEFAULT NOW())"); } catch(e) {}
    try { await pool.query("ALTER TABLE settings ADD COLUMN IF NOT EXISTS price_per_km_acima DECIMAL DEFAULT 0"); } catch(e) {}
    try { await pool.query("ALTER TABLE settings ADD COLUMN IF NOT EXISTS km_limite_faixa DECIMAL DEFAULT 0"); } catch(e) {}
    try { await pool.query("ALTER TABLE settings ADD COLUMN IF NOT EXISTS commission_min DECIMAL DEFAULT 0"); } catch(e) {}
    try { await pool.query("ALTER TABLE orders ADD COLUMN IF NOT EXISTS desconto_promocao DECIMAL DEFAULT 0"); } catch(e) {}
    try { await pool.query("ALTER TABLE orders ADD COLUMN IF NOT EXISTS nome_promocao VARCHAR(200)"); } catch(e) {}

  // ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ MÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂDULO DE INDICAÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂO ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ
  try { await pool.query(`ALTER TABLE users ADD COLUMN IF NOT EXISTS referral_code VARCHAR(20) UNIQUE`); } catch(e) {}
  try { await pool.query(`ALTER TABLE users ADD COLUMN IF NOT EXISTS referred_by INTEGER`); } catch(e) {}
  try { await pool.query(`CREATE TABLE IF NOT EXISTS referral_settings (
    id INTEGER PRIMARY KEY DEFAULT 1,
    ativo BOOLEAN DEFAULT true,
    comissao_por_pedido_loja DECIMAL DEFAULT 0.50,
    bonus_motoboy_meta DECIMAL DEFAULT 150.00,
    meta_pedidos_motoboy INTEGER DEFAULT 100,
    prazo_meta_dias INTEGER DEFAULT 30,
    validade_indicacao_loja_dias INTEGER DEFAULT 90,
    updated_at TIMESTAMP DEFAULT NOW()
  )`); } catch(e) {}
  try { await pool.query(`INSERT INTO referral_settings (id) VALUES (1) ON CONFLICT DO NOTHING`); } catch(e) {}
  try { await pool.query(`ALTER TABLE referral_settings ADD COLUMN IF NOT EXISTS comissao_tipo_loja VARCHAR(20) DEFAULT 'fixo'`); } catch(e) {}
  try { await pool.query(`ALTER TABLE referral_settings ADD COLUMN IF NOT EXISTS comissao_percentual_loja DECIMAL DEFAULT 0`); } catch(e) {}
  try { await pool.query(`CREATE TABLE IF NOT EXISTS referrals (
    id SERIAL PRIMARY KEY,
    referrer_id INTEGER NOT NULL,
    referrer_name VARCHAR(100),
    referred_id INTEGER NOT NULL,
    referred_name VARCHAR(100),
    referred_role VARCHAR(20),
    status_ref VARCHAR(20) DEFAULT 'ativo',
    bonus_pago BOOLEAN DEFAULT false,
    bonus_valor DECIMAL DEFAULT 0,
    meta_pedidos INTEGER DEFAULT 0,
    total_pedidos_validos INTEGER DEFAULT 0,
    total_ganho DECIMAL DEFAULT 0,
    data_inicio TIMESTAMP DEFAULT NOW(),
    data_fim TIMESTAMP,
    data_conclusao TIMESTAMP,
    created_at TIMESTAMP DEFAULT NOW()
  )`); } catch(e) {}
  // Comissao personalizada por indicacao (loja): quando preenchida, substitui a
  // regra geral de referral_settings so para esta indicacao especifica. NULL =
  // usa a regra geral (comportamento padrao, igual antes dessas colunas existirem).
  try { await pool.query(`ALTER TABLE referrals ADD COLUMN IF NOT EXISTS comissao_tipo_custom VARCHAR(20)`); } catch(e) {}
  try { await pool.query(`ALTER TABLE referrals ADD COLUMN IF NOT EXISTS comissao_percentual_custom DECIMAL`); } catch(e) {}
  try { await pool.query(`ALTER TABLE referrals ADD COLUMN IF NOT EXISTS comissao_valor_custom DECIMAL`); } catch(e) {}
  try { await pool.query(`CREATE TABLE IF NOT EXISTS referral_earnings (
    id SERIAL PRIMARY KEY,
    referrer_id INTEGER NOT NULL,
    referred_id INTEGER,
    order_id INTEGER,
    valor DECIMAL DEFAULT 0,
    tipo VARCHAR(40),
    created_at TIMESTAMP DEFAULT NOW()
  )`); } catch(e) {}
  try {
    await pool.query(`CREATE TABLE IF NOT EXISTS withdrawals (
      id SERIAL PRIMARY KEY,
      motoboy_id INTEGER,
      motoboy_name VARCHAR(100),
      valor DECIMAL NOT NULL,
      pix_key TEXT NOT NULL,
      status VARCHAR(20) DEFAULT 'pendente',
      obs TEXT,
      created_at TIMESTAMP DEFAULT NOW(),
      updated_at TIMESTAMP DEFAULT NOW()
    )`);
  } catch(e) {}
  try { await pool.query("ALTER TABLE settings ADD COLUMN IF NOT EXISTS launch_delay_minutes INT DEFAULT 60"); } catch(e) {}
  try { await pool.query("ALTER TABLE withdrawals ALTER COLUMN motoboy_id DROP NOT NULL"); } catch(e) {}
  try { await pool.query("ALTER TABLE withdrawals ADD COLUMN IF NOT EXISTS loja_id INTEGER"); } catch(e) {}
  try { await pool.query("ALTER TABLE withdrawals ADD COLUMN IF NOT EXISTS loja_name VARCHAR(200)"); } catch(e) {}
  try { await pool.query("ALTER TABLE orders ADD COLUMN IF NOT EXISTS launch_at BIGINT DEFAULT 0"); } catch(e) {}
  try { await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS custom_id VARCHAR(20)"); } catch(e) {}
  try { await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS app_abre_auto BOOLEAN DEFAULT false"); } catch(e) {}
  // Garante que o ID (M0000/L000000) nunca se repita entre usuarios - so cria quando nao ha duplicata pendente
  try { await pool.query("CREATE UNIQUE INDEX IF NOT EXISTS idx_users_custom_id_unico ON users(custom_id) WHERE custom_id IS NOT NULL"); } catch(e) { console.log('custom_id unique index (pendente ate remover duplicatas existentes):', e.message); }
  try { await pool.query("ALTER TABLE orders ADD COLUMN IF NOT EXISTS notified_admin BOOLEAN DEFAULT false"); } catch(e) {}

  // === CREDIT LIMIT MIGRATIONS ===
  // credit_mode: 0=sem limite, 1=bloquear ao atingir limite, 2=nao pode ultrapassar somando valor do pedido
  try { await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS credit_mode INTEGER DEFAULT 0"); } catch(e) {}
  // custom_credit_limit: NULL = usa padrao da plataforma; valor definido = usa este individualmente
  try { await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS custom_credit_limit DECIMAL DEFAULT NULL"); } catch(e) {}
    try { await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS foto_url TEXT"); } catch(e) {} try { await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS bonus_por_entrega DECIMAL DEFAULT NULL"); } catch(e) {} try { await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS bonus_por_entrega_tipo VARCHAR(12) DEFAULT 'valor'"); } catch(e) {} try { await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS max_pedidos_individual INT DEFAULT NULL"); } catch(e) {}
try { await pool.query(`CREATE TABLE IF NOT EXISTS caixa_saque_config (id SERIAL PRIMARY KEY, motoboy_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE, percentual DECIMAL NOT NULL, ordem INTEGER DEFAULT 0, created_at TIMESTAMP DEFAULT NOW())`); } catch(e) {}
try { await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS pix_key TEXT DEFAULT NULL"); } catch(e) {}
try { await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS pix_nome VARCHAR(200) DEFAULT NULL"); } catch(e) {} try { await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS online_since BIGINT DEFAULT NULL"); } catch(e) {} try { await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS push_token TEXT DEFAULT NULL"); } catch(e) {}
  // Limite padrao de credito na tabela de configuracoes
  try { await pool.query("ALTER TABLE settings ADD COLUMN IF NOT EXISTS credit_limit DECIMAL DEFAULT 20.00"); } catch(e) {}
  // ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ TAXA CHUVA e TAXA NOTURNA ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ
  try { await pool.query("ALTER TABLE settings ADD COLUMN IF NOT EXISTS taxa_chuva DECIMAL DEFAULT 0"); } catch(e) {}
  try { await pool.query("ALTER TABLE settings ADD COLUMN IF NOT EXISTS taxa_chuva_ativa BOOLEAN DEFAULT false"); } catch(e) {}
  try { await pool.query("ALTER TABLE settings ADD COLUMN IF NOT EXISTS taxa_chuva_desconto_de VARCHAR(10) DEFAULT 'admin'"); } catch(e) {}
  try { await pool.query("ALTER TABLE settings ADD COLUMN IF NOT EXISTS taxa_noturna DECIMAL DEFAULT 0"); } catch(e) {}
  try { await pool.query("ALTER TABLE settings ADD COLUMN IF NOT EXISTS taxa_noturna_ativa BOOLEAN DEFAULT false"); } catch(e) {}
  try { await pool.query("ALTER TABLE settings ADD COLUMN IF NOT EXISTS taxa_noturna_hora_inicio VARCHAR(5) DEFAULT '22:00'"); } catch(e) {}
  try { await pool.query("ALTER TABLE settings ADD COLUMN IF NOT EXISTS taxa_noturna_hora_fim VARCHAR(5) DEFAULT '06:00'"); } catch(e) {} try { await pool.query("ALTER TABLE settings ADD COLUMN IF NOT EXISTS taxa_noturna_horarios TEXT DEFAULT NULL"); } catch(e) {} try { const _tnh = await pool.query("SELECT taxa_noturna_horarios, taxa_noturna_hora_inicio, taxa_noturna_hora_fim FROM settings WHERE id=1"); if (_tnh.rows.length && !_tnh.rows[0].taxa_noturna_horarios) { const _ini = _tnh.rows[0].taxa_noturna_hora_inicio || '22:00'; const _fim = _tnh.rows[0].taxa_noturna_hora_fim || '06:00'; const _sched = {}; for (let _d=0; _d<7; _d++) { _sched[_d] = { inicio: _ini, fim: _fim }; } await pool.query("UPDATE settings SET taxa_noturna_horarios=$1 WHERE id=1", [JSON.stringify(_sched)]); } } catch(e) {} try { await pool.query("ALTER TABLE settings ADD COLUMN IF NOT EXISTS taxa_cancelamento DECIMAL DEFAULT 0"); } catch(e) {}
  try { await pool.query("ALTER TABLE settings ADD COLUMN IF NOT EXISTS app_link TEXT DEFAULT ''"); } catch(e) {}
  try { await pool.query("ALTER TABLE settings ADD COLUMN IF NOT EXISTS wpp_link TEXT DEFAULT ''"); } catch(e) {}
  try { await pool.query("ALTER TABLE settings ADD COLUMN IF NOT EXISTS app_data TEXT DEFAULT ''"); } catch(e) {}
  try { await pool.query("ALTER TABLE settings ADD COLUMN IF NOT EXISTS perc_cartao_aprox DECIMAL DEFAULT 5.00"); } catch(e) {} try { await pool.query("ALTER TABLE settings ADD COLUMN IF NOT EXISTS historico_limpeza_dias INTEGER DEFAULT 30"); } catch(e) {} try { await pool.query("ALTER TABLE settings ADD COLUMN IF NOT EXISTS formas_pagamento_novo_pedido TEXT DEFAULT ''"); } catch(e) {}
    try { await pool.query("ALTER TABLE settings ADD COLUMN IF NOT EXISTS commission_type VARCHAR(12) DEFAULT 'valor'"); } catch(e) {} try { await pool.query("ALTER TABLE settings ADD COLUMN IF NOT EXISTS robo_pagamentos BOOLEAN DEFAULT false"); } catch(e) {} try { await pool.query("CREATE TABLE IF NOT EXISTS avisos_loja (id SERIAL PRIMARY KEY, titulo VARCHAR(200), imagem TEXT NOT NULL, lojas_alvo INTEGER[] DEFAULT NULL, ativo BOOLEAN NOT NULL DEFAULT true, expira_em TIMESTAMPTZ DEFAULT NULL, criado_em TIMESTAMPTZ NOT NULL DEFAULT NOW(), criado_por VARCHAR(100))"); await pool.query("CREATE TABLE IF NOT EXISTS avisos_loja_vistos (aviso_id INTEGER NOT NULL REFERENCES avisos_loja(id) ON DELETE CASCADE, loja_id INTEGER NOT NULL, visto_em TIMESTAMPTZ NOT NULL DEFAULT NOW(), PRIMARY KEY (aviso_id, loja_id))"); } catch(e) { console.error('[MIGRACAO] avisos_loja:', e.message); } try { await pool.query("ALTER TABLE avisos_loja ADD COLUMN IF NOT EXISTS repetir_login BOOLEAN NOT NULL DEFAULT false"); await pool.query("ALTER TABLE avisos_loja ADD COLUMN IF NOT EXISTS ordem INTEGER DEFAULT NULL"); await pool.query("UPDATE avisos_loja SET ordem=id WHERE ordem IS NULL"); await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS avisos_login_em TIMESTAMPTZ DEFAULT NULL"); } catch(e) { console.error('[MIGRACAO] avisos_loja ordem/repetir:', e.message); } try { await pool.query("ALTER TABLE settings ADD COLUMN IF NOT EXISTS funcionamento JSONB DEFAULT NULL"); } catch(e) {} try { await pool.query("ALTER TABLE settings ADD COLUMN IF NOT EXISTS offline_23h_ultima_data VARCHAR(10) DEFAULT NULL"); } catch(e) {} try { await pool.query("ALTER TABLE settings ADD COLUMN IF NOT EXISTS emprestimo_modo VARCHAR(12) DEFAULT 'manual'"); } catch(e) {} try { await pool.query("CREATE TABLE IF NOT EXISTS loja_motoboy_credito (id SERIAL PRIMARY KEY, loja_user VARCHAR(100) NOT NULL, motoboy_id INTEGER NOT NULL, limite NUMERIC(10,2) NOT NULL DEFAULT 0, created_at TIMESTAMP DEFAULT NOW(), updated_at TIMESTAMP DEFAULT NOW(), UNIQUE(loja_user, motoboy_id))"); } catch(e) {} try { await pool.query("ALTER TABLE loja_motoboy_credito ADD COLUMN IF NOT EXISTS devido NUMERIC(10,2) NOT NULL DEFAULT 0"); } catch(e) {} try { await pool.query("CREATE TABLE IF NOT EXISTS loja_motoboy_credito_eventos (id SERIAL PRIMARY KEY, loja_user VARCHAR(100) NOT NULL, motoboy_id INTEGER NOT NULL, valor NUMERIC(10,2) NOT NULL, descricao TEXT, order_id INTEGER, created_at TIMESTAMP DEFAULT NOW())"); } catch(e) {}
  // ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ TAXA EXTRA NOS PEDIDOS (armazenar taxas aplicadas) ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ
  try { await pool.query("ALTER TABLE orders ADD COLUMN IF NOT EXISTS taxa_extra_chuva DECIMAL DEFAULT 0"); } catch(e) {}
  try { await pool.query("ALTER TABLE orders ADD COLUMN IF NOT EXISTS taxa_extra_noturna DECIMAL DEFAULT 0"); } catch(e) {}
  try { await pool.query("ALTER TABLE orders ADD COLUMN IF NOT EXISTS chuva_desconto_de VARCHAR(10) DEFAULT 'admin'"); } catch(e) {}
  try { await pool.query("ALTER TABLE orders ADD COLUMN IF NOT EXISTS ifood_localizador VARCHAR(20)"); } catch(e) {}
  try { await pool.query("ALTER TABLE orders ADD COLUMN IF NOT EXISTS ifood_numero_pedido VARCHAR(20)"); } catch(e) {}
  try { await pool.query("ALTER TABLE orders ADD COLUMN IF NOT EXISTS ifood_nome_cliente VARCHAR(100)"); } catch(e) {}
  try { await pool.query("ALTER TABLE orders ADD COLUMN IF NOT EXISTS ifood_confirmado_em TIMESTAMP"); } catch(e) {}
  try { await pool.query("ALTER TABLE orders ADD COLUMN IF NOT EXISTS coleta_lat DOUBLE PRECISION"); } catch(e) {}
  try { await pool.query("ALTER TABLE orders ADD COLUMN IF NOT EXISTS coleta_lng DOUBLE PRECISION"); } catch(e) {}
  try { await pool.query("ALTER TABLE orders ADD COLUMN IF NOT EXISTS entrega_lat DOUBLE PRECISION"); } catch(e) {}
  try { await pool.query("ALTER TABLE orders ADD COLUMN IF NOT EXISTS entrega_lng DOUBLE PRECISION"); } catch(e) {}
  try { await pool.query("ALTER TABLE orders ADD COLUMN IF NOT EXISTS chegada_loja_auto BOOLEAN DEFAULT false"); } catch(e) {}
  try { await pool.query("ALTER TABLE orders ADD COLUMN IF NOT EXISTS chegada_cliente_auto BOOLEAN DEFAULT false"); } catch(e) {}
  try { await pool.query("ALTER TABLE orders ADD COLUMN IF NOT EXISTS t_em_preparo TIMESTAMP"); } catch(e) {}
  try { await pool.query("ALTER TABLE orders ADD COLUMN IF NOT EXISTS nome_coleta VARCHAR(100)"); } catch(e) {}
  try { await pool.query("ALTER TABLE orders ADD COLUMN IF NOT EXISTS telefone_coleta VARCHAR(30)"); } catch(e) {}

  // Auto-generate custom_id for existing users
  try {
    const existingUsers = await pool.query("SELECT id, role FROM users WHERE (custom_id IS NULL OR custom_id = '') AND role IN ('motoboy','loja')");
    for (const u of existingUsers.rows) {
      await atribuirCustomIdUnico(u.id, u.role);
    }
  } catch(e) { console.log('custom_id migration:', e.message); }

  try {
    await pool.query(`CREATE TABLE IF NOT EXISTS notices (
      id SERIAL PRIMARY KEY,
      title VARCHAR(200) NOT NULL,
      body TEXT NOT NULL,
      target VARCHAR(20) DEFAULT 'all',
      created_by VARCHAR(50) DEFAULT 'admin',
      created_at TIMESTAMP DEFAULT NOW()
    )`);
  } catch(e) {}

  // ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ CAIXA DA PLATAFORMA ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ
  try {
    await pool.query(`CREATE TABLE IF NOT EXISTS platform_wallet (
      id INTEGER PRIMARY KEY DEFAULT 1,
      balance DECIMAL DEFAULT 0,
      total_ganho DECIMAL DEFAULT 0,
      total_sacado DECIMAL DEFAULT 0,
      updated_at TIMESTAMP DEFAULT NOW()
    )`);
    await pool.query(`INSERT INTO platform_wallet (id) VALUES (1) ON CONFLICT DO NOTHING`);
  } catch(e) {}
  try {
    await pool.query(`CREATE TABLE IF NOT EXISTS platform_events (
      id SERIAL PRIMARY KEY,
      tipo VARCHAR(40) NOT NULL,
      valor DECIMAL NOT NULL,
      descricao TEXT,
      order_id INTEGER,
      created_at TIMESTAMP DEFAULT NOW()
    )`);
  } catch(e) {}
  try {
    await pool.query(`CREATE TABLE IF NOT EXISTS pedido_motoboy_eventos (
      id SERIAL PRIMARY KEY,
      order_id INTEGER NOT NULL,
      motoboy_id INTEGER,
      motoboy_name VARCHAR(100),
      evento VARCHAR(30) NOT NULL,
      descricao TEXT,
      created_at TIMESTAMP DEFAULT NOW()
    )`);
  } catch(e) {}

  // ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ PROMOÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂES DOS MOTOBOYS ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ
  try {
    await pool.query(`CREATE TABLE IF NOT EXISTS promotions (
      id SERIAL PRIMARY KEY,
      nome VARCHAR(200) NOT NULL,
      meta_entregas INTEGER NOT NULL DEFAULT 25,
      valor_bonus DECIMAL NOT NULL DEFAULT 30,
      tipo VARCHAR(20) NOT NULL DEFAULT 'dia',
      repetir BOOLEAN NOT NULL DEFAULT false,
      ativa BOOLEAN NOT NULL DEFAULT true,
      created_at TIMESTAMP DEFAULT NOW()
    )`);
  } catch(e) {}
  try {
    await pool.query(`CREATE TABLE IF NOT EXISTS promotion_progress (
      id SERIAL PRIMARY KEY,
      promotion_id INTEGER REFERENCES promotions(id) ON DELETE CASCADE,
      motoboy_id INTEGER NOT NULL,
      contagem INTEGER NOT NULL DEFAULT 0,
      data_ref DATE NOT NULL DEFAULT CURRENT_DATE,
      pago BOOLEAN NOT NULL DEFAULT false,
      pago_at TIMESTAMP,
      UNIQUE(promotion_id, motoboy_id, data_ref)
    )`);
  } catch(e) {}

  // ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ PROMOÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂES DA LOJA ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ
  try {
    await pool.query(`CREATE TABLE IF NOT EXISTS promocoes_loja (
      id SERIAL PRIMARY KEY,
      loja_id INTEGER NOT NULL,
      nome VARCHAR(200) NOT NULL,
      tipo VARCHAR(50) NOT NULL DEFAULT 'desconto_produto',
      valor_minimo DECIMAL NOT NULL DEFAULT 0,
      desconto_maximo DECIMAL DEFAULT NULL,
      formas_pagamento TEXT[] DEFAULT '{}',
      ativa BOOLEAN NOT NULL DEFAULT true,
      created_at TIMESTAMP DEFAULT NOW()
    )`);
  } catch(e) {}

  try {
    await pool.query(`CREATE TABLE IF NOT EXISTS produtos (
      id SERIAL PRIMARY KEY,
      loja_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
      nome VARCHAR(200) NOT NULL,
      descricao TEXT,
      preco DECIMAL DEFAULT 0,
      categoria VARCHAR(100),
      foto_url TEXT,
      ativo BOOLEAN DEFAULT true,
      ordem INTEGER DEFAULT 0,
      created_at TIMESTAMP DEFAULT NOW()
    )`);
  } catch(e) {}
  try { await pool.query("ALTER TABLE produtos ADD COLUMN IF NOT EXISTS variacoes JSONB DEFAULT NULL"); } catch(e) {}try { await pool.query("ALTER TABLE produtos ADD COLUMN IF NOT EXISTS valido_promocao BOOLEAN DEFAULT true"); } catch(e) {}
try { await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS loja_online BOOLEAN DEFAULT false"); } catch(e) {}
try { await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS loja_horario_offline VARCHAR(5) DEFAULT NULL"); } catch(e) {} try { await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS loja_fechamento_ultimo_dia VARCHAR(10) DEFAULT NULL"); } catch(e) {} try { await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS loja_horario_automatico BOOLEAN DEFAULT false"); } catch(e) {} try { await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS loja_horarios_semana TEXT DEFAULT NULL"); } catch(e) {}
try { await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS loja_formas_pagamento TEXT DEFAULT NULL"); } catch(e) {} try { await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS credito_emprestimo DECIMAL DEFAULT 0"); } catch(e) {} try { await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS limite_emprestimo_manual DECIMAL DEFAULT NULL"); } catch(e) {} try { await pool.query(`CREATE TABLE IF NOT EXISTS emprestimos_loja (id SERIAL PRIMARY KEY, loja_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE, valor_solicitado DECIMAL NOT NULL, valor_devido DECIMAL NOT NULL, valor_pago DECIMAL DEFAULT 0, status VARCHAR(20) DEFAULT 'pendente', criado_em TIMESTAMP DEFAULT NOW(), decidido_em TIMESTAMP, quitado_em TIMESTAMP)`); } catch(e) {}
try {
  await pool.query(`CREATE TABLE IF NOT EXISTS loja_wallet_events (
    id SERIAL PRIMARY KEY,
    loja_id INTEGER NOT NULL,
    tipo VARCHAR(40) NOT NULL,
    valor DECIMAL DEFAULT 0,
    descricao TEXT,
    order_id INTEGER,
    created_at TIMESTAMP DEFAULT NOW()
  )`);
} catch(e) {}
  try {
    await pool.query(`CREATE TABLE IF NOT EXISTS vitrine_config (
      id SERIAL PRIMARY KEY,
      loja_id INTEGER UNIQUE NOT NULL REFERENCES users(id) ON DELETE CASCADE,
      ativa BOOLEAN DEFAULT false,
      descricao_loja TEXT,
      banner_url TEXT,
      categoria_loja VARCHAR(100),
      tempo_entrega_min INTEGER,
      tempo_entrega_max INTEGER,
      created_at TIMESTAMP DEFAULT NOW()
    )`);
  } catch(e) {}

   try { await pool.query(`CREATE TABLE IF NOT EXISTS pagamento_restaurante (
      id SERIAL PRIMARY KEY,
      order_id INTEGER NOT NULL,
      motoboy_id INTEGER NOT NULL,
      motoboy_name VARCHAR(100),
      loja_user VARCHAR(50) NOT NULL,
      valor DECIMAL NOT NULL,
      status VARCHAR(20) DEFAULT 'pendente',
      expires_at BIGINT NOT NULL,
      created_at TIMESTAMP DEFAULT NOW()
    `); } catch(e) {}
  // ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ

  try { await pool.query(`
    CREATE TABLE IF NOT EXISTS categorias_loja (

  id SERIAL PRIMARY KEY,
      loja_id VARCHAR(20) NOT NULL,
      nome VARCHAR(100) NOT NULL,
      ordem INTEGER DEFAULT 0,
      created_at TIMESTAMP DEFAULT NOW()
    )
  `); } catch(e) {}
  // Add ordem column to existing categorias_loja tables
  try { await pool.query(`ALTER TABLE categorias_loja ADD COLUMN IF NOT EXISTS ordem INTEGER DEFAULT 0`); } catch(e) {}

  
try { await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS ultimo_login BIGINT DEFAULT NULL"); } catch(e) {}
try { await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS slug VARCHAR(100) UNIQUE"); } catch(e) {}
  try { await pool.query('ALTER TABLE users ADD COLUMN IF NOT EXISTS loja_bot_phone TEXT'); } catch(e) {}
  try { await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS loja_total_entregues INTEGER DEFAULT 0"); } catch(e) {}
  try { await pool.query("UPDATE users SET loja_total_entregues = sub.total FROM (SELECT loja_user, COUNT(*) as total FROM orders WHERE status='entregue' AND so_cardapio IS NOT TRUE GROUP BY loja_user) sub WHERE users.username = sub.loja_user AND users.loja_total_entregues = 0"); } catch(e) {} try { await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS motoboy_total_entregas INTEGER DEFAULT 0"); } catch(e) {} try { await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS motoboy_total_valor DECIMAL DEFAULT 0"); } catch(e) {} try { await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS motoboy_total_km DECIMAL DEFAULT 0"); } catch(e) {} try { await pool.query("ALTER TABLE users ADD COLUMN IF NOT EXISTS motoboy_ultima_entrega_at BIGINT DEFAULT NULL"); } catch(e) {} try { await pool.query("UPDATE users SET motoboy_total_entregas = sub.total, motoboy_total_valor = sub.valor, motoboy_total_km = sub.km, motoboy_ultima_entrega_at = sub.ultimo FROM (SELECT motoboy_id, COUNT(*) as total, SUM(COALESCE(valor_motoboy,0)) as valor, SUM(COALESCE(distancia,0)) as km, MAX(EXTRACT(EPOCH FROM created_at)*1000) as ultimo FROM orders WHERE status='entregue' AND motoboy_id IS NOT NULL GROUP BY motoboy_id) sub WHERE users.id = sub.motoboy_id AND users.motoboy_total_entregas = 0"); } catch(e) {}
  try { await pool.query("ALTER TABLE settings ADD COLUMN IF NOT EXISTS mp_access_token TEXT"); } catch(e) {}
  try { await pool.query("ALTER TABLE settings ADD COLUMN IF NOT EXISTS mp_auto BOOLEAN DEFAULT false"); } catch(e) {}  try { await pool.query("ALTER TABLE orders ADD COLUMN IF NOT EXISTS cancelado_por VARCHAR(20)"); } catch(e) {}
try {
  const _sls = await pool.query("SELECT id, name FROM users WHERE role='loja' AND (slug IS NULL OR slug='')");
  for (const _l of _sls.rows) {
    let _b=slugify(_l.name); let _s=_b; let _n=1;
    while(true){const _d=await pool.query("SELECT id FROM users WHERE slug=$1 AND id!=$2",[_s,_l.id]);if(!_d.rows.length)break;_s=_b+'-'+(++_n);}
    await pool.query("UPDATE users SET slug=$1 WHERE id=$2",[_s,_l.id]);
  }
} catch(e){console.log('slug migration:',e.message);}
  try { await pool.query(`CREATE TABLE IF NOT EXISTS motoboy_localizacao (id SERIAL PRIMARY KEY, motoboy_id INTEGER NOT NULL UNIQUE, order_id INTEGER, lat DOUBLE PRECISION NOT NULL, lng DOUBLE PRECISION NOT NULL, updated_at TIMESTAMP DEFAULT NOW())`); } catch(e) {}
try { await pool.query(`CREATE TABLE IF NOT EXISTS clientes_loja (id SERIAL PRIMARY KEY, loja_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE, codigo INTEGER NOT NULL, nome VARCHAR(200) NOT NULL, celular VARCHAR(20) NOT NULL, rua VARCHAR(200), numero VARCHAR(20), complemento VARCHAR(200), bairro VARCHAR(100), cidade VARCHAR(100), created_at TIMESTAMP DEFAULT NOW(), UNIQUE(loja_id, codigo))`); } catch(e) {} try { await pool.query("ALTER TABLE clientes_loja ADD COLUMN IF NOT EXISTS rua2 VARCHAR(200)"); } catch(e) {} try { await pool.query("ALTER TABLE clientes_loja ADD COLUMN IF NOT EXISTS numero2 VARCHAR(20)"); } catch(e) {} try { await pool.query("ALTER TABLE clientes_loja ADD COLUMN IF NOT EXISTS complemento2 VARCHAR(200)"); } catch(e) {} try { await pool.query("ALTER TABLE clientes_loja ADD COLUMN IF NOT EXISTS bairro2 VARCHAR(100)"); } catch(e) {} try { await pool.query("ALTER TABLE clientes_loja ADD COLUMN IF NOT EXISTS cidade2 VARCHAR(100)"); } catch(e) {} try { await pool.query("ALTER TABLE clientes_loja ADD CONSTRAINT clientes_loja_loja_celular_unique UNIQUE (loja_id, celular)"); } catch(e) {} try { await pool.query("ALTER TABLE clientes_loja ADD COLUMN IF NOT EXISTS contador_desde BIGINT"); } catch(e) {} try { await pool.query("UPDATE clientes_loja SET contador_desde=$1 WHERE contador_desde IS NULL", [Date.now()]); } catch(e) {}
  // Financeiro: estornos (correcao sem apagar o lancamento original) e arquivo de relatorios emitidos
  try { await pool.query(`CREATE TABLE IF NOT EXISTS financeiro_estornos (id SERIAL PRIMARY KEY, origem_tabela VARCHAR(40) NOT NULL, origem_id INTEGER NOT NULL, origem_tipo VARCHAR(40), valor DECIMAL NOT NULL, efeito_caixa DECIMAL NOT NULL DEFAULT 0, motivo TEXT NOT NULL, criado_por VARCHAR(100), created_at TIMESTAMP DEFAULT NOW(), UNIQUE(origem_tabela, origem_id))`); } catch(e) { console.error('[MIGRACAO] financeiro_estornos:', e.message); }
  try { await pool.query(`CREATE TABLE IF NOT EXISTS relatorios_emitidos (id SERIAL PRIMARY KEY, emitido_em TIMESTAMP DEFAULT NOW(), periodo_inicio DATE NOT NULL, periodo_fim DATE NOT NULL, emitido_por VARCHAR(100), totais JSONB, dados JSON NOT NULL)`); } catch(e) { console.error('[MIGRACAO] relatorios_emitidos:', e.message); }
  // Registros financeiros nao podem ser apagados (nem por outro caminho do codigo): trava no proprio banco
  try {
    await pool.query(`CREATE OR REPLACE FUNCTION fd_bloquear_delete_financeiro() RETURNS trigger AS $$ BEGIN RAISE EXCEPTION 'Registro financeiro (%) nao pode ser apagado. Use estorno.', TG_TABLE_NAME; END; $$ LANGUAGE plpgsql`);
    await pool.query(`CREATE OR REPLACE FUNCTION fd_bloquear_delete_pedido_entregue() RETURNS trigger AS $$ BEGIN IF OLD.status = 'entregue' THEN RAISE EXCEPTION 'Pedido entregue #% e registro financeiro e nao pode ser apagado.', OLD.id; END IF; RETURN OLD; END; $$ LANGUAGE plpgsql`);
  } catch(e) { console.error('[MIGRACAO] funcoes de trava financeira:', e.message); }
  // Uma tentativa por tabela: se alguma ainda nao existir, as outras continuam protegidas
  for (const t of ['platform_events', 'referral_earnings', 'withdrawals', 'loja_wallet_events', 'motoboy_wallet_events', 'financeiro_estornos', 'relatorios_emitidos']) {
    try {
      await pool.query(`DROP TRIGGER IF EXISTS fd_sem_delete ON ${t}`);
      await pool.query(`CREATE TRIGGER fd_sem_delete BEFORE DELETE ON ${t} FOR EACH ROW EXECUTE PROCEDURE fd_bloquear_delete_financeiro()`);
    } catch(e) { console.error('[MIGRACAO] trava de exclusao em ' + t + ':', e.message); }
  }
  // Relatorio emitido tambem nao pode ser alterado (2a via tem que sair igual)
  try {
    await pool.query(`DROP TRIGGER IF EXISTS fd_sem_update ON relatorios_emitidos`);
    await pool.query(`CREATE TRIGGER fd_sem_update BEFORE UPDATE ON relatorios_emitidos FOR EACH ROW EXECUTE PROCEDURE fd_bloquear_delete_financeiro()`);
  } catch(e) { console.error('[MIGRACAO] trava de alteracao em relatorios_emitidos:', e.message); }
  try {
    await pool.query(`DROP TRIGGER IF EXISTS fd_sem_delete_entregue ON orders`);
    await pool.query(`CREATE TRIGGER fd_sem_delete_entregue BEFORE DELETE ON orders FOR EACH ROW EXECUTE PROCEDURE fd_bloquear_delete_pedido_entregue()`);
  } catch(e) { console.error('[MIGRACAO] trava de exclusao de pedido entregue:', e.message); }
  console.log('DB initialized');
}

app.get('/health', (req, res) => res.json({ ok: true }));
// Conta interna usada pela pagina publica de entrega avulsa (sem loja/cadastro)
app.get('/orders/loja-entrega-direta', async (req, res) => {
  try {
    const r = await pool.query("SELECT id, username, name FROM users WHERE username='flashdrop_entrega_direta'");
    if (!r.rows.length) return res.status(404).json({ error: 'Conta de entrega direta nao encontrada.' });
    res.json(r.rows[0]);
  } catch(e) { res.status(500).json({ error: e.message }); }
});
// Bairro de coleta (loja) de um pedido - usado nas mensagens de WhatsApp (so bairro, sem endereco completo)
function _bairroColeta(o) { try { if (o.bairro_coleta) return o.bairro_coleta; const ec = typeof o.endereco_coleta === 'string' ? JSON.parse(o.endereco_coleta) : o.endereco_coleta; return (ec && ec.bairro) || ''; } catch (e) { return ''; } }
// === PENALIDADE PROGRESSIVA DO MOTOBOY ===
// Contagem por dia (America/Sao_Paulo, zera a meia-noite): 1a=10min, 2a=30min, 3a=1h, 4a=6h, 5a em diante=24h.
// Gatilhos: motoboy desiste de pedido aceito (PUT /orders/:id) e timeout de chegada na loja (checkLateArrivals).
const PENALIDADE_DURACOES_MS = [10 * 60 * 1000, 30 * 60 * 1000, 60 * 60 * 1000, 6 * 60 * 60 * 1000, 24 * 60 * 60 * 1000];
// Status que contam como pedido ativo do motoboy (mesmo criterio do limite de pedidos simultaneos)
const SQL_PEDIDO_ATIVO_MOTOBOY = "SELECT COUNT(*) FROM orders WHERE motoboy_id=$1 AND status NOT IN ('pendente','entregue','retornado','cancelado')";
function _hojeSP() { return new Date().toLocaleDateString('en-CA', { timeZone: 'America/Sao_Paulo' }); }
function _horaSP(ms) { try { return new Date(parseInt(ms)).toLocaleTimeString('pt-BR', { timeZone: 'America/Sao_Paulo', hour: '2-digit', minute: '2-digit' }); } catch (e) { return ''; } }
// Sufixo de dia quando o fim da penalidade cai em outro dia (SP): '' (hoje), ' de amanhã' ou ' do dia DD/MM'
function _sufixoDiaSP(ms) {
  try {
    const d = new Date(parseInt(ms)).toLocaleDateString('en-CA', { timeZone: 'America/Sao_Paulo' });
    const hoje = _hojeSP();
    if (d === hoje) return '';
    const amanha = new Date(hoje + 'T12:00:00Z'); amanha.setUTCDate(amanha.getUTCDate() + 1);
    if (d === amanha.toISOString().slice(0, 10)) return ' de amanhã';
    const p = d.split('-'); return ' do dia ' + p[2] + '/' + p[1];
  } catch (e) { return ''; }
}
function _penalidadeVigente(blockedUntil) { const bu = parseInt(blockedUntil) || 0; return bu > Date.now() ? bu : 0; }
function _msgPenalidade(bu) { return 'Você está com penalidade até ' + _horaSP(bu) + _sufixoDiaSP(bu) + ' (horário de Brasília). Não é possível aceitar novos pedidos.'; }
// Push de aviso de penalidade para o celular do motoboy. Notificacao comum: sem categoryId (sem botao
// "Aceitar"), sem orderId e sem abrirApp (nao dispara abertura automatica), canal padrao com som normal.
async function _enviarPushPenalidade(motoboyId, motivo, p, temAtivo) {
  const tRes = await pool.query('SELECT push_token FROM users WHERE id=$1', [motoboyId]);
  const token = tRes.rows.length > 0 ? tRes.rows[0].push_token : null;
  if (!token) return;
  const min = Math.round(p.duracaoMs / 60000);
  const corpo = (motivo ? motivo + ' ' : '') + p.count + 'ª penalidade do dia: ' + (min >= 60 ? (min / 60) + ' h' : min + ' min') +
    '. Você não pode aceitar pedidos até ' + _horaSP(p.blockedUntil) + _sufixoDiaSP(p.blockedUntil) + '.' +
    (temAtivo ? ' Termine sua entrega atual normalmente.' : '');
  await axios.post('https://exp.host/--/api/v2/push/send',
    [{ to: token, title: '⚠️ Penalidade aplicada', body: corpo, sound: 'default', priority: 'high', data: { tipo: 'penalidade' } }],
    { headers: { 'Content-Type': 'application/json', 'Accept': 'application/json' }, timeout: 10000 });
}
// Push para o motoboy quando ele chega no cliente (manual ou automatico): orienta a falar DIRETO com a loja em caso de problema.
// Notificacao comum (sem botao "Aceitar", sem orderId e sem abrirApp), igual ao aviso de penalidade.
// Mensagens automaticas ao cliente (textos do William, 19/10/2026). Iguais no bot principal e no loja-bot.
function _msgColetadoCliente(codigo, telLoja) {
  return '\uD83D\uDCE6 Pedido coletado!\n\n' +
    '\uD83D\uDD10 C\u00f3digo de entrega: *' + (codigo || '----') + '*\n\n' +
    (telLoja ? '\uD83D\uDCDE Qualquer d\u00favida: ' + _fmtTelefoneBR(telLoja) + '\n\n' : '') +
    '\uD83E\uDD16 _Esta \u00e9 uma mensagem autom\u00e1tica, n\u00e3o responder._';
}
function _msgChegouCliente() { return '\uD83D\uDEF5 O motoboy chegou!\n\n\uD83E\uDD16 _Esta \u00e9 uma mensagem autom\u00e1tica, n\u00e3o responder._'; }
function _fmtTelefoneBR(t) { const d = String(t || '').replace(/\D/g, '').replace(/^55(?=\d{10,11}$)/, ''); if (d.length === 11) return '(' + d.slice(0, 2) + ') ' + d.slice(2, 3) + ' ' + d.slice(3, 7) + '-' + d.slice(7); if (d.length === 10) return '(' + d.slice(0, 2) + ') ' + d.slice(2, 6) + '-' + d.slice(6); return String(t || '').trim(); }
async function _enviarPushChegadaCliente(order) {
  if (!order || !order.motoboy_id) return;
  const tRes = await pool.query('SELECT push_token FROM users WHERE id=$1', [order.motoboy_id]);
  const token = tRes.rows.length > 0 ? tRes.rows[0].push_token : null;
  if (!token) return;
  let lojaNome = _txtPuro(order.loja_name) || order.loja_user || 'loja'; let lojaTel = order.telefone_loja || null;
  try { const lRes = await pool.query('SELECT name, phone FROM users WHERE username=$1', [order.loja_user]); if (lRes.rows.length) { lojaNome = _txtPuro(order.loja_name) || lRes.rows[0].name || lojaNome; lojaTel = lojaTel || lRes.rows[0].phone; } } catch (eLoja) {}
  const telFmt = _fmtTelefoneBR(lojaTel);
  const corpo = 'Algum problema com a entrega? Fale direto com a loja: ' + lojaNome + (telFmt ? ' \u2013 ' + telFmt : ' (fale com a loja pelo telefone dela)');
  await axios.post('https://exp.host/--/api/v2/push/send',
    [{ to: token, title: '\uD83C\uDFE0 Chegou no cliente \u2013 pedido #' + order.id, body: corpo, sound: 'default', priority: 'high', data: { tipo: 'chegada_cliente' } }],
    { headers: { 'Content-Type': 'application/json', 'Accept': 'application/json' }, timeout: 10000 });
}
async function _motoboyTemPedidoAtivo(motoboyId) { const r = await pool.query(SQL_PEDIDO_ATIVO_MOTOBOY, [motoboyId]); return (parseInt(r.rows[0].count) || 0) > 0; }
async function aplicarPenalidadeMotoboy(motoboyId, motivo) {
  const hoje = _hojeSP();
  // Incremento atomico da contagem do dia (reinicia em 1 quando muda o dia)
  const cRes = await pool.query("UPDATE users SET penalty_count = CASE WHEN penalty_date = $1 THEN COALESCE(penalty_count,0) + 1 ELSE 1 END, penalty_date = $1 WHERE id=$2 RETURNING penalty_count", [hoje, motoboyId]);
  if (!cRes.rows.length) return null;
  const count = parseInt(cRes.rows[0].penalty_count) || 1;
  const duracaoMs = PENALIDADE_DURACOES_MS[Math.min(count, PENALIDADE_DURACOES_MS.length) - 1];
  const blockedUntil = Date.now() + duracaoMs;
  // Sem pedido ativo: fica offline ja. Com pedido ativo: continua online so para terminar.
  const temAtivo = await _motoboyTemPedidoAtivo(motoboyId);
  await pool.query('UPDATE users SET blocked_until=$1' + (temAtivo ? '' : ', online=false, online_since=NULL') + ' WHERE id=$2', [blockedUntil, motoboyId]);
  // Aviso por push sem bloquear o fluxo (erros so logados)
  _enviarPushPenalidade(motoboyId, motivo, { count, duracaoMs, blockedUntil }, temAtivo).catch(function (ePushPen) { console.error('[PENALIDADE] Erro push:', ePushPen.message); });
  return { count, duracaoMs, blockedUntil };
}
function _descPenalidade(p) { if (!p) return ''; const min = Math.round(p.duracaoMs / 60000); return p.count + 'a penalidade do dia, ' + (min >= 60 ? (min / 60) + 'h' : min + ' min') + ', ate ' + _horaSP(p.blockedUntil); }
// === INATIVIDADE DE CLIENTES DA LOJA ===
// clientes_loja.contador_desde (ms): ultimo pedido ENTREGUE do cliente na loja ou, se nunca teve, o cadastro.
// Clientes que ja existiam quando a regra entrou comecaram a contar no dia da migracao.
// Regra do William (10/12/2026): bateu X dias sem pedido, o cliente e excluido pelo job diario, sem aviso pra loja.
// Ate 31/12/2026: 150 dias. A partir de 01/01/2027: 90 dias (ja combinado com ele).
// (Pendente pra semana que vem: loja com o premium das mensagens pros clientes guarda os clientes por ate 1 ano.)
const CLIENTE_DIAS_AVISO = Infinity; // sem aviso
function _clienteDiasExclusao() { return _hojeSP() >= '2027-01-01' ? 90 : 150; }
// Dias de calendario (America/Sao_Paulo) entre a data de ms e hoje
function _diasDesdeSP(ms) {
  const v = parseInt(ms);
  if (!v) return null;
  const desde = new Date(v).toLocaleDateString('en-CA', { timeZone: 'America/Sao_Paulo' });
  const dias = Math.round((Date.parse(_hojeSP() + 'T00:00:00Z') - Date.parse(desde + 'T00:00:00Z')) / 86400000);
  return dias < 0 ? 0 : dias;
}
function _diasParaExclusaoCliente(dias) { return (dias !== null && dias >= CLIENTE_DIAS_AVISO) ? (_clienteDiasExclusao() - dias) : null; }
// Exclui so o cadastro do cliente (clientes_loja); pedidos/historico nao sao apagados
async function excluirClientesInativos() {
  try {
    // Pre-filtro por tempo corrido; a conta exata em dias de calendario (SP) e feita abaixo
    const limiteMs = Date.now() - (_clienteDiasExclusao() - 1) * 86400000;
    const r = await pool.query('SELECT id, loja_id, codigo, nome, contador_desde FROM clientes_loja WHERE contador_desde IS NOT NULL AND contador_desde < $1', [limiteMs]);
    let excluidos = 0;
    for (const c of r.rows) {
      const dias = _diasDesdeSP(c.contador_desde);
      if (dias === null || dias < _clienteDiasExclusao()) continue;
      // contador_desde no WHERE: se um pedido for entregue no meio do job, o cliente nao e excluido
      const del = await pool.query('DELETE FROM clientes_loja WHERE id=$1 AND contador_desde=$2', [c.id, c.contador_desde]);
      if (del.rowCount > 0) { excluidos++; console.log('[JOB] Cliente excluido por inatividade: id=' + c.id + ' loja_id=' + c.loja_id + ' codigo=' + c.codigo + ' nome=' + c.nome + ' dias=' + dias); }
    }
    console.log('[JOB] Exclusao de clientes inativos concluida: ' + excluidos + ' excluido(s)');
  } catch (e) { console.error('[JOB] Erro exclusao de clientes inativos:', e.message); }
}
// Roda uma vez por dia, na hora das 03:00 (SP)
let _ultimaExclusaoClientesSP = null;
function agendarExclusaoClientesInativos() {
  const horaSP = parseInt(new Date().toLocaleTimeString('en-GB', { timeZone: 'America/Sao_Paulo', hour: '2-digit', hourCycle: 'h23' }));
  const hoje = _hojeSP();
  if (horaSP === 3 && _ultimaExclusaoClientesSP !== hoje) { _ultimaExclusaoClientesSP = hoje; excluirClientesInativos(); }
}
// Linha de retorno a loja (so pedidos pagos com maquina): bairro para onde o motoboy volta = bairro da loja
// Grupo SECUNDARIO nao recebe nada de pedidos pagos em dinheiro ou cartao por aproximacao (pedido do William, 19/10/2026)
const _SEM_GRUPO2 = ['dinheiro', 'cartao_aproximacao'];
function _grupo2Permitido(o) { return !!o && _SEM_GRUPO2.indexOf(o.tipo_pagamento) === -1; }
// "Pedido em Preparo" NAO vai mais para o grupo SECUNDARIO (pedido do William, 20/11/2026): nem pedido normal nem rota.
// Grupo principal, Telegram e cliente continuam recebendo. Para voltar a mandar, troque para true.
const _PREPARO_NO_GRUPO2 = false;
// Linhas "Km:" e "R$:" do "Pedido Disponivel" (formato brasileiro). semGanho: sem a linha R$ (rota de 2+ entregas no secundario)
function _linhasKmGanho(km, ganho, semGanho) {
  return '\nKm: ' + (Math.round((parseFloat(km) || 0) * 10) / 10).toFixed(1).replace('.', ',') + ' km' +
    (semGanho ? '' : '\nR$: ' + (Math.round((parseFloat(ganho) || 0) * 100) / 100).toFixed(2).replace('.', ','));
}
function _linhaRetornoWpp(o) { return o.tipo_pagamento === 'maquina' ? ('\n\uD83D\uDD04 Retorno \u00e0 loja: ' + _bairroColeta(o)) : ''; }
// Mensagem "Pedido Disponivel no App" do grupo SECUNDARIO do WhatsApp (divulgacao para lojistas/motoboys)
const LINK_APP_MOTOBOY = 'https://play.google.com/store/apps/details?id=com.flashdrop.motoboy&pcampaignid=web_share';
const LINK_CADASTRO_LOJA = 'https://flashdrop-frontend-six.vercel.app/register.html?ref=JULI0390';
// opts (rota iFood): { km: km total, ganho: ganho total do motoboy, semGanho: true quando a rota tem 2+ entregas }
function _msgDisponivelSecundario(o, lojaNome, opts) {
  opts = opts || {};
  return '\uD83D\uDEB4 Pedido Dispon\u00EDvel no App!\n' +
    '\uD83D\uDCE6 Pedido #' + o.id + ' \u2014 ' + lojaNome + '\n' +
    '\uD83D\uDCCD Coleta: ' + _bairroColeta(o) + '\n' +
    '\uD83C\uDFE0 Entrega: ' + (o.bairro_destino || '') + _linhaRetornoWpp(o) +
    _linhasKmGanho(opts.km != null ? opts.km : o.distancia, opts.ganho != null ? opts.ganho : o.valor_motoboy, opts.semGanho);
  // (sem o "Acesse:" + link: quem se interessar chama no privado e o robo do admin explica o cadastro)
}
// Mensagem "Pedido em Preparo" do grupo SECUNDARIO (hora = lancamento previsto, Brasilia). linhasEntrega: rota iFood (bairros 1a/2a...)
function _msgPreparoSecundario(o, lojaNome, hora, linhasEntrega) {
  return '\uD83D\uDD25 Pedido em Preparo!' + (hora ? ' \u23F0 Lan\u00E7amento previsto no aplicativo \u00E0s ' + hora : '') + '\n' +
    '\uD83D\uDCE6 Pedido #' + o.id + ' \u2014 ' + lojaNome + '\n' +
    '\uD83D\uDCCD Coleta: ' + _bairroColeta(o) + '\n' +
    (linhasEntrega || ('\uD83C\uDFE0 Entrega: ' + (o.bairro_destino || '') + _linhaRetornoWpp(o))) + '\n' +
    '\n' +
    '\uD83D\uDD17 *Cadastre sua loja*\n' +
    LINK_CADASTRO_LOJA;
}
app.get('/debug/time', (req, res) => {
  const now = new Date();
  const brOffset = -3 * 60;
  const brTime = new Date(now.getTime() + brOffset * 60 * 1000);
  const hhmm = brTime.toISOString().slice(11, 16);
  res.json({ utc: now.toISOString(), brasilia_hhmm: hhmm, server_toTimeString: now.toTimeString().slice(0,5) });
});

const loginHandler = async (req, res) => {
  let { username, password } = req.body;
  if (typeof username === 'string') username = username.trim();
  if (typeof password === 'string') password = password.trim();
  const r = await pool.query('SELECT * FROM users WHERE username=$1 AND password=$2', [username, password]);
  if (r.rows.length === 0) return res.status(401).json({ error: 'Usuario ou senha invalidos.' });
  if (r.rows[0].blocked) return res.status(403).json({ error: 'Conta bloqueada.' });
  if (r.rows[0].approved === false) return res.status(403).json({ error: 'Cadastro aguardando aprovacao do administrador.' });
  const user = r.rows[0];
  const agora = Date.now();
  try { await pool.query('UPDATE users SET ultimo_login=$1 WHERE id=$2', [agora, user.id]); user.ultimo_login = agora; } catch(e) {}
  // Login com usuario/senha da loja: avisos "repetir a cada login" voltam a aparecer
  if (user.role === 'loja') { try { await pool.query('UPDATE users SET avisos_login_em=NOW() WHERE id=$1', [user.id]); } catch(e) {} }
  const token = jwt.sign({ id: user.id, username: user.username, role: user.role }, process.env.JWT_SECRET || 'flashdrop_secret_2024', { expiresIn: '90d' });
  res.json({ ...user, token });
};
app.post('/users/login', loginHandler);
app.post('/api/login', loginHandler);
app.post('/api/admin/login', loginHandler);

app.get('/users', async (req, res) => {
  const r = await pool.query('SELECT * FROM users');
  res.json(r.rows);
});

// GET /lojas/vitrine ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ lojas ativas ordenadas por pedidos entregues nos ultimos 7 dias
app.get('/lojas/vitrine', async (req, res) => {
  try {
    const r = await pool.query(`
      SELECT
        u.id, u.name, u.username, u.custom_id, u.address, u.foto_url, u.loja_online, u.blocked, u.loja_horario_automatico, u.loja_horarios_semana,
        COUNT(o.id) FILTER (WHERE o.status='entregue' AND o.created_at >= NOW() - INTERVAL '7 days') AS pedidos_entregues_7d, (SELECT AVG(nota)::numeric(10,2) FROM (SELECT nota FROM avaliacoes WHERE loja_user=u.username ORDER BY created_at DESC LIMIT 500) sub_av) AS avaliacao_media, (SELECT COUNT(*) FROM avaliacoes WHERE loja_user=u.username) AS avaliacao_total
      FROM users u
      LEFT JOIN orders o ON o.loja_user = u.username
      WHERE u.role = 'loja' AND u.blocked IS NOT TRUE AND (u.loja_online = true OR u.loja_horario_automatico = true)
      GROUP BY u.id
      ORDER BY u.loja_online DESC, pedidos_entregues_7d DESC, u.name ASC
    `);
    res.json(r.rows);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.get('/users/pending', async (req, res) => {
  try {
    const r = await pool.query("SELECT id,username,role,name,address,phone,vehicle,cpf,approved,created_at FROM users WHERE approved=false ORDER BY created_at ASC");
    res.json(r.rows);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

// Uso do app pelo motoboy (app/pagina aberta): a pagina chama GET /users/:id a cada 30 s (syncUser). A localizacao em
// segundo plano NAO conta. Serve para o auto-offline tirar quem fechou o app (sem pedido ativo).
function _marcarUsoApp(id) { if (!id) return; pool.query("UPDATE users SET last_app_activity=$1 WHERE id=$2 AND role='motoboy'", [Date.now(), parseInt(id) || 0]).catch(function(e) { console.error('[USO-APP]', e.message); }); }
app.get('/users/:id', async (req, res) => {
  try {
    const r = await pool.query('SELECT * FROM users WHERE id=$1', [req.params.id]);
    if (r.rows.length === 0) return res.status(404).json({ error: 'Nao encontrado' });
    if (r.rows[0].role === 'motoboy') _marcarUsoApp(r.rows[0].id);
    res.json(r.rows[0]);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.post('/users', async (req, res) => {
  try {
    const { username, password, role, name, address, phone, vehicle, cpf, telegram_id, custom_credit_limit, custom_id } = req.body;
    const _u = san({ username, name, vehicle }, 'username', 'name', 'vehicle'); _u.address = sanitizeAddress(address);
    const { username: s_user, name: s_name, address: s_addr, vehicle: s_veh } = _u;
    if (phone) {
      const dupPhone = await pool.query('SELECT id FROM users WHERE phone=$1', [phone]);
      if (dupPhone.rows.length > 0) return res.status(400).json({ error: 'Telefone ja cadastrado.' });
    }
    if (cpf && role === 'motoboy') {
      const dupCpf = await pool.query('SELECT id FROM users WHERE cpf=$1', [cpf]);
      if (dupCpf.rows.length > 0) return res.status(400).json({ error: 'CPF ja cadastrado.' });
    }
    const approved = true;
    const r = await pool.query(
      'INSERT INTO users (username,password,role,name,address,phone,vehicle,cpf,approved,telegram_id,custom_credit_limit) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11) RETURNING *',
      [s_user, password, role, s_name, s_addr, phone, s_veh, cpf || null, approved, telegram_id || null, custom_credit_limit || null]
    );
    if (custom_id && custom_id.trim()) {
      try {
        await pool.query('UPDATE users SET custom_id=$1 WHERE id=$2', [custom_id.trim().toUpperCase(), r.rows[0].id]);
        r.rows[0].custom_id = custom_id.trim().toUpperCase();
      } catch (eCid) {
        if (eCid.code === '23505') return res.status(400).json({ error: 'Esse ID (' + custom_id.trim().toUpperCase() + ') ja esta em uso por outro usuario.' });
        throw eCid;
      }
    } else {
      const newCid = await atribuirCustomIdUnico(r.rows[0].id, role);
      if (newCid) r.rows[0].custom_id = newCid;
    }
    res.json(r.rows[0]);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.post('/register', async (req, res) => {
  try {
    const { username, password, role, name, address, phone, vehicle, cpf, referral_code } = req.body;
    const _r = san({ username, name, vehicle }, 'username', 'name', 'vehicle'); _r.address = sanitizeAddress(address);
    const { username: r_user, name: r_name, address: r_addr, vehicle: r_veh } = _r;
    if (role === 'motoboy') {
      if (!cpf) return res.status(400).json({ error: 'CPF obrigatorio para motoboy.' });
      if (!/^\d{3}\.\d{3}\.\d{3}-\d{2}$/.test(cpf)) return res.status(400).json({ error: 'CPF invalido. Use o formato 000.000.000-00' });
    }
    if (!phone) return res.status(400).json({ error: 'Telefone obrigatorio.' });
    if (!/^\(\d{2}\) \d \d{4}-\d{4}$/.test(phone)) return res.status(400).json({ error: 'Telefone invalido. Use o formato (00) 0 0000-0000' });
    const dupUser = await pool.query('SELECT id FROM users WHERE username=$1', [username]);
    if (dupUser.rows.length > 0) return res.status(400).json({ error: 'Nome de usuario ja existe.' });
    const dupPhone = await pool.query('SELECT id FROM users WHERE phone=$1', [phone]);
    if (dupPhone.rows.length > 0) return res.status(400).json({ error: 'Telefone ja cadastrado.' });
    if (cpf) {
      const dupCpf = await pool.query('SELECT id FROM users WHERE cpf=$1', [cpf]);
      if (dupCpf.rows.length > 0) return res.status(400).json({ error: 'CPF ja cadastrado.' });
    }
    const r = await pool.query(
      'INSERT INTO users (username,password,role,name,address,phone,vehicle,cpf,approved) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,false) RETURNING id,username,role,name,approved',
      [r_user, password, role || 'motoboy', r_name, r_addr, phone, r_veh, cpf || null]
    );
    const regRole = role || 'motoboy';
    const rcid = await atribuirCustomIdUnico(r.rows[0].id, regRole);
    if (rcid) r.rows[0].custom_id = rcid;
    if (_admWpp) _admWpp.cadastroNovo(r.rows[0].id); // avisa os administradores no WhatsApp
        // Processar referral_code se fornecido
    if (referral_code && referral_code.trim()) {
      try {
        const refUser = await pool.query('SELECT * FROM users WHERE referral_code=$1', [referral_code.trim().toUpperCase()]);
        if (refUser.rows.length > 0) {
          const referrer = refUser.rows[0];
          const newUserId = r.rows[0].id;
          const newUserRole = role || 'motoboy';
          const refSettings = await pool.query('SELECT * FROM referral_settings WHERE id=1');
          const sets = refSettings.rows[0];
          if (sets && sets.ativo) {
            let metaPed = sets.meta_pedidos_motoboy || 100;
            let bonusVal = sets.bonus_motoboy_meta || 150;
            let dataFim = new Date();
            const diasValidade = newUserRole === 'loja' ? (sets.validade_indicacao_loja_dias || 90) : (sets.prazo_meta_dias || 30);
            dataFim.setDate(dataFim.getDate() + diasValidade);
            await pool.query(
              'INSERT INTO referrals (referrer_id, referrer_name, referred_id, referred_name, referred_role, status_ref, meta_pedidos, bonus_valor, data_inicio, data_fim) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,NOW(),$9)',
              [referrer.id, referrer.name, newUserId, r.rows[0].name, newUserRole, 'ativo', metaPed, bonusVal, dataFim.toISOString()]
            );
            await pool.query('UPDATE users SET referred_by=$1 WHERE id=$2', [referrer.id, newUserId]);
          }
        }
      } catch(refErr) { console.log('Referral link error:', refErr.message); }
    }
    if (bot) bot.sendMessage(ADMIN_ID, '\uD83D\uDCCB Novo Cadastro Pendente!\n\nNome: ' + r.rows[0].name + '\nUsuario: ' + r.rows[0].username + '\nFuncao: ' + r.rows[0].role + '\n\nAcesse o painel admin para aprovar.').catch(function(){});
        // Envia mensagem WhatsApp para o numero cadastrado
    try {
      const botUrl = process.env.BOT_URL;
      const botSecret = process.env.BOT_SECRET;
      if (botUrl && botSecret && phone) {
        const msg = 'Ol\u00e1 \ud83d\udc4b\nSeu cadastro foi recebido com sucesso e j\u00e1 est\u00e1 em an\u00e1lise. \ud83d\udd0e\nAssim que for aprovado, voc\u00ea ser\u00e1 avisado imediatamente. \u2705\nObrigado por fazer parte da Flash Drop \ud83d\ude80';
        await axios.post(`${botUrl}/api/send-message`, { phone, message: msg }, { headers: { 'x-bot-secret': botSecret }, timeout: 10000 });
      }
    } catch (wErr) { console.log('Erro WhatsApp cadastro:', wErr.message); }
    res.json({ ok: true, user: r.rows[0] });
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.post('/users/:id/approve', async (req, res) => {
  try {
        const _antes = await pool.query('SELECT approved FROM users WHERE id=$1', [req.params.id]);
        const r = await pool.query('UPDATE users SET approved=true WHERE id=$1 RETURNING id,username,password,name,phone,approved,role', [req.params.id]);
        if (_admWpp && r.rows[0] && _antes.rows[0] && _antes.rows[0].approved === false) _admWpp.feito('cadastro', r.rows[0], 'aprovado', _admWpp.quemDe(req));
            // Envia WhatsApp ao usuÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¡rio aprovado
    try {
      const botUrl = process.env.BOT_URL;
      const botSecret = process.env.BOT_SECRET;
      const phone = r.rows[0] && r.rows[0].phone; const username = r.rows[0] && r.rows[0].username; const password = r.rows[0] && r.rows[0].password; const role = r.rows[0] && r.rows[0].role;
      if (botUrl && botSecret && phone) {
        const msg = '\uD83C\uDF89 Parab\u00E9ns! Seu login foi aprovado com sucesso. \u2705\nAgora voc\u00EA j\u00E1 pode acessar nossa plataforma atrav\u00E9s do site abaixo:\n\uD83D\uDE80 ' + (role === "loja" ? "https://flashdrop-frontend-six.vercel.app/login.html" : "https://play.google.com/store/apps/details?id=com.flashdrop.motoboy&pcampaignid=web_share") + '\n\nSeu login \u00E9 "' + username + '"\n\nSua senha \u00E9 "' + password + '"\n\nSeja bem-vindo(a) \u00E0 Flash Drop! ' + (role === "loja" ? "\n\n\uD83D\uDCD6 Assim que entrar, toque no bot\u00E3o \"Instru\u00E7\u00F5es de Uso\" no topo da tela \u2014 tem v\u00EDdeos explicando tudo: como fazer pedido, chamar motoboy, cardapio virtual, saques e muito mais.\n\n" : "\n\n\uD83C\uDFA5 Veja aqui um tutorial explicando como funciona o app do motoboy:\nhttps://youtu.be/8TiJq9jlZFA\n\n\uD83D\uDCF2 Entre no nosso grupo do WhatsApp para ficar por dentro dos pedidos:\nhttps://chat.whatsapp.com/G5S1jN9dBzT1Zses0kC8hG?s=cl&p=a&mlu=4\n\n") + '\uD83D\uDC99';
        await axios.post(`${botUrl}/api/send-message`, { phone, message: msg }, { headers: { 'x-bot-secret': botSecret }, timeout: 10000 });
      }
    } catch (wErr) { console.log('Erro WhatsApp aprovacao:', wErr.message); }
    res.json(r.rows[0]);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.put('/users/:id', async (req, res) => {
  try {
    // Admin bloqueando: derruba o online junto
    if (req.body && req.body.blocked === true) { req.body.online = false; }
    // Usuario bloqueado nao pode ficar online (exceto quando o proprio pedido desbloqueia)
    if (req.body && req.body.online === true && req.body.blocked !== false) {
      const blkRes = await pool.query('SELECT blocked, blocked_until FROM users WHERE id=$1', [req.params.id]);
      if (blkRes.rows.length > 0 && blkRes.rows[0].blocked === true) {
        return res.status(403).json({ error: 'Conta bloqueada. Fale com o administrador.' });
      }
      // Penalidade vigente: so pode ficar online se tiver pedido ativo para terminar
      const buOnline = blkRes.rows.length > 0 ? _penalidadeVigente(blkRes.rows[0].blocked_until) : 0;
      if (buOnline && !(await _motoboyTemPedidoAtivo(req.params.id))) {
        return res.status(403).json({ error: 'Você está com penalidade até ' + _horaSP(buOnline) + _sufixoDiaSP(buOnline) + ' (horário de Brasília). Não é possível ficar online.' });
      }
    }
    if (req.body && req.body.online === true) { req.body.online_since = Date.now(); req.body.ultimo_login = Date.now(); } else if (req.body && req.body.online === false) { req.body.online_since = null; }

    if (req.body && req.body.loja_online === true) {
      const check = await verificarPerfilLojaCompleto(req.params.id);
      if (!check.ok) {
        return res.status(400).json({ error: 'Para ficar online, sua loja precisa ' + check.faltando.join(' e ') + '.' });
      }
    }

    const fields = req.body;
    const sets = Object.keys(fields).map((k,i) => `${k}=$${i+2}`).join(',');
    const vals = Object.values(fields);
    const r = await pool.query(`UPDATE users SET ${sets} WHERE id=$1 RETURNING *`, [req.params.id, ...vals]);
    res.json(r.rows[0]);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.delete('/users/:id', async (req, res) => {
  try {
    const _pend = await pool.query('SELECT id,name,role,approved FROM users WHERE id=$1', [req.params.id]).catch(() => ({ rows: [] }));
    await pool.query('DELETE FROM users WHERE id=$1', [req.params.id]);
    if (_admWpp && _pend.rows[0] && _pend.rows[0].approved === false) _admWpp.feito('cadastro', _pend.rows[0], 'recusado', _admWpp.quemDe(req));
    res.json({ ok: true });
  } catch(e) { res.status(500).json({ error: e.message }); }
});

// PUT /users/:id/referrer - admin define ou remove manualmente quem indicou uma loja/motoboy ja cadastrado
app.put('/users/:id/referrer', async (req, res) => {
  try {
    const userId = parseInt(req.params.id);
    const referrerIdRaw = req.body ? req.body.referrer_id : null;
    const userRes = await pool.query('SELECT * FROM users WHERE id=$1', [userId]);
    if (!userRes.rows.length) return res.status(404).json({ error: 'Usuario nao encontrado.' });
    const target = userRes.rows[0];

    if (!referrerIdRaw) {
      await pool.query('UPDATE users SET referred_by=NULL WHERE id=$1', [userId]);
      await pool.query("UPDATE referrals SET status_ref='cancelado' WHERE referred_id=$1 AND status_ref='ativo'", [userId]);
      return res.json({ ok: true, removed: true });
    }

    const refId = parseInt(referrerIdRaw);
    if (refId === userId) return res.status(400).json({ error: 'Um usuario nao pode indicar a si mesmo.' });
    const referrerRes = await pool.query('SELECT * FROM users WHERE id=$1', [refId]);
    if (!referrerRes.rows.length) return res.status(404).json({ error: 'Indicador nao encontrado.' });
    const referrer = referrerRes.rows[0];

    await pool.query("UPDATE referrals SET status_ref='cancelado' WHERE referred_id=$1 AND status_ref='ativo'", [userId]);

    const refSettings = await pool.query('SELECT * FROM referral_settings WHERE id=1');
    const sets = refSettings.rows[0] || {};
    const metaPed = sets.meta_pedidos_motoboy || 100;
    const bonusVal = sets.bonus_motoboy_meta || 150;
    const diasValidade = target.role === 'loja' ? (sets.validade_indicacao_loja_dias || 90) : (sets.prazo_meta_dias || 30);
    const dataFim = new Date();
    dataFim.setDate(dataFim.getDate() + diasValidade);

    await pool.query(
      'INSERT INTO referrals (referrer_id, referrer_name, referred_id, referred_name, referred_role, status_ref, meta_pedidos, bonus_valor, data_inicio, data_fim) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,NOW(),$9)',
      [referrer.id, referrer.name, userId, target.name, target.role, 'ativo', metaPed, bonusVal, dataFim.toISOString()]
    );
    await pool.query('UPDATE users SET referred_by=$1 WHERE id=$2', [refId, userId]);

    res.json({ ok: true, referrer: { id: referrer.id, name: referrer.name } });
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.get('/orders', async (req, res) => {
  const r = await pool.query('SELECT * FROM orders ORDER BY created_at DESC');
  let rows = _cf ? _cf.filtrarLista(r.rows, req) : r.rows;
  // Motoboy identificado (login): pedidos disponiveis em dinheiro/cartao por aproximacao so aparecem se ele passaria na
  // verificacao de saldo do aceite. Sem login (app Android atual), a lista vem completa como antes.
  const mbLista = _motoboyDaRequisicao(req);
  if (mbLista) _marcarUsoApp(mbLista);
  if (mbLista) {
    const exige = rows.filter(function(o) { return o.status === 'pendente' && !o.motoboy_id && _pedidoExigeSaldo(o); });
    if (exige.length) {
      const fora = new Set();
      await Promise.all(exige.map(function(o) { return _creditoAceiteMotoboy(mbLista, o).then(function(c) { if (!c.ok) fora.add(o.id); }).catch(function() {}); }));
      if (fora.size) rows = rows.filter(function(o) { return !fora.has(o.id); });
    }
  }
  // motoboy_ocupado_outra_loja: pedido aceito (motoboy ainda nao chegou na loja) cujo motoboy tem pedido ativo de OUTRA loja.
  // So o booleano: nada da outra loja nem do cliente vai junto. Rota iFood da mesma loja nao conta.
  const lojasDoMb = {};
  rows.forEach(function(o) { if (o.motoboy_id && ['aceito', 'na_loja', 'coletado', 'no_cliente'].indexOf(o.status) !== -1) (lojasDoMb[o.motoboy_id] = lojasDoMb[o.motoboy_id] || new Set()).add(o.loja_user); });
  rows = rows.map(function(o) {
    const outras = o.status === 'aceito' && o.motoboy_id && lojasDoMb[o.motoboy_id] && Array.from(lojasDoMb[o.motoboy_id]).some(function(l) { return l !== o.loja_user; });
    return Object.assign({}, o, { motoboy_ocupado_outra_loja: !!outras });
  });
  res.json(req.query.raw || !_rota ? rows : _rota.paraApp(rows));
});

app.post('/orders/consultar', async (req, res) => { try { const telefoneDigits = String((req.body && req.body.telefone) || '').replace(/\D/g, ''); const cpfDigits = String((req.body && req.body.cpf) || '').replace(/\D/g, ''); if (!telefoneDigits || !cpfDigits) return res.status(400).json({ error: 'Informe telefone e CPF.' }); const r = await pool.query(`SELECT id, loja_name, status, valor_pedido, valor_total, endereco_entrega, complemento_entrega, obs_coleta, obs_entrega_loja, previsao, distancia, delivery_code, created_at, cod_pedido FROM orders WHERE regexp_replace(telefone_cliente, '\\D', '', 'g') = $1 AND regexp_replace(cpf_cliente, '\\D', '', 'g') = $2 ORDER BY created_at DESC LIMIT 1`, [telefoneDigits, cpfDigits]); if (r.rows.length === 0) return res.json({ found: false }); res.json({ found: true, pedido: r.rows[0] }); } catch (e) { res.status(500).json({ error: e.message }); } }); app.post('/avaliacoes/validar', async (req, res) => { try { const codPedido = String((req.body && req.body.cod_pedido) || '').trim(); const deliveryCode = String((req.body && req.body.delivery_code) || '').trim(); if (!codPedido || !deliveryCode) return res.status(400).json({ error: 'Informe o numero do pedido e o codigo de entrega.' }); const numeroPedido = parseInt(codPedido, 10); if (!numeroPedido) return res.json({ ok: false, error: 'Numero do pedido invalido.' }); const r = await pool.query('SELECT id, loja_user, loja_name, status, cod_pedido, obs_coleta, created_at, t_entregue FROM orders WHERE id=$1 AND delivery_code=$2', [numeroPedido, deliveryCode]); if (r.rows.length === 0) return res.json({ ok: false, error: 'Pedido nao encontrado ou codigo de entrega incorreto.' }); const order = r.rows[0]; if (order.status !== 'entregue') return res.json({ ok: false, error: 'Este pedido ainda nao foi entregue.' }); if (order.t_entregue && (Date.now() - new Date(order.t_entregue).getTime()) > 24*60*60*1000) return res.json({ ok: false, error: 'O prazo de 24 horas para avaliar este pedido expirou.' }); const avRes = await pool.query('SELECT id FROM avaliacoes WHERE order_id=$1', [order.id]); if (avRes.rows.length > 0) return res.json({ ok: false, error: 'Este pedido ja foi avaliado.' }); res.json({ ok: true, pedido: { id: order.id, loja_name: order.loja_name, cod_pedido: order.cod_pedido, obs_coleta: order.obs_coleta, created_at: order.created_at } }); } catch (e) { res.status(500).json({ error: e.message }); } }); app.post('/avaliacoes', async (req, res) => { try { const codPedido = String((req.body && req.body.cod_pedido) || '').trim(); const deliveryCode = String((req.body && req.body.delivery_code) || '').trim(); const nota = parseInt(req.body && req.body.nota); let comentario = String((req.body && req.body.comentario) || '').trim(); if (comentario.length > 500) comentario = comentario.slice(0, 500); if (!codPedido || !deliveryCode) return res.status(400).json({ error: 'Informe o numero do pedido e o codigo de entrega.' }); if (!nota || nota < 1 || nota > 5) return res.status(400).json({ error: 'Nota invalida. Escolha de 1 a 5.' }); const numeroPedido = parseInt(codPedido, 10); if (!numeroPedido) return res.status(400).json({ error: 'Numero do pedido invalido.' }); const r = await pool.query('SELECT id, loja_user, status, t_entregue FROM orders WHERE id=$1 AND delivery_code=$2', [numeroPedido, deliveryCode]); if (r.rows.length === 0) return res.status(404).json({ error: 'Pedido nao encontrado ou codigo de entrega incorreto.' }); const order = r.rows[0]; if (order.status !== 'entregue') return res.status(400).json({ error: 'Este pedido ainda nao foi entregue.' }); if (order.t_entregue && (Date.now() - new Date(order.t_entregue).getTime()) > 24*60*60*1000) return res.status(400).json({ error: 'O prazo de 24 horas para avaliar este pedido expirou.' }); const avRes = await pool.query('SELECT id FROM avaliacoes WHERE order_id=$1', [order.id]); if (avRes.rows.length > 0) return res.status(400).json({ error: 'Este pedido ja foi avaliado.' }); await pool.query('INSERT INTO avaliacoes (order_id, loja_user, cod_pedido, nota, comentario) VALUES ($1,$2,$3,$4,$5)', [order.id, order.loja_user, codPedido, nota, comentario || null]); await pool.query('DELETE FROM avaliacoes WHERE loja_user=$1 AND id NOT IN (SELECT id FROM avaliacoes WHERE loja_user=$1 ORDER BY created_at DESC LIMIT 500)', [order.loja_user]); res.json({ ok: true }); } catch (e) { res.status(500).json({ error: e.message }); } }); app.get('/avaliacoes/media/:loja_user', async (req, res) => { try { const r = await pool.query('SELECT AVG(nota)::numeric(10,2) as media, COUNT(*) as total FROM (SELECT nota FROM avaliacoes WHERE loja_user=$1 ORDER BY created_at DESC LIMIT 500) sub', [req.params.loja_user]); const row = r.rows[0] || {}; res.json({ media: row.media ? parseFloat(row.media) : null, total: parseInt(row.total) || 0 }); } catch (e) { res.status(500).json({ error: e.message }); } }); app.get('/orders/entregues-total/:loja_user', async (req, res) => { try { const r = await pool.query("SELECT COUNT(*) as total FROM orders WHERE loja_user=$1 AND status='entregue' AND so_cardapio IS NOT TRUE", [req.params.loja_user]); res.json({ total: parseInt(r.rows[0].total) || 0 }); } catch (e) { res.status(500).json({ error: e.message }); } }); app.get('/avaliacoes/lista/:loja_user', async (req, res) => { try { const r = await pool.query('SELECT nota, comentario, cod_pedido, created_at FROM avaliacoes WHERE loja_user=$1 ORDER BY created_at DESC LIMIT 50', [req.params.loja_user]); res.json(r.rows); } catch (e) { res.status(500).json({ error: e.message }); } });

app.get('/api/pedidos', async (req, res) => {
  const r = await pool.query('SELECT o.*, u.name as loja_nome FROM orders o LEFT JOIN users u ON o.loja_user=u.username ORDER BY created_at DESC');
  res.json(r.rows.filter(o => !o.so_cardapio).map(o => ({...o, cliente_nome: o.nome_cliente, status: o.status || 'pendente', valor: o.valor_total})));
});

app.get('/api/lojas', async (req, res) => {
  const r = await pool.query("SELECT id, name as nome, address as endereco, phone as telefone, online as ativo, credit as saldo FROM users WHERE role='loja'");
  res.json(r.rows);
});

app.get('/api/motoboys', async (req, res) => {
  const r = await pool.query("SELECT id, name as nome, phone as telefone, vehicle as veiculo, online as disponivel, balance as saldo FROM users WHERE role='motoboy'");
  res.json(r.rows);
});

// === VERIFICACAO DE LIMITE DE CREDITO DO MOTOBOY ===
// Retorna se o motoboy pode aceitar corridas em dinheiro e qual modo esta ativo
app.get('/loja-motoboy-credito/:loja_user', async (req, res) => { try { const r = await pool.query('SELECT motoboy_id, limite, COALESCE(devido,0) as devido FROM loja_motoboy_credito WHERE loja_user=$1', [req.params.loja_user]); res.json(r.rows); } catch(e) { res.status(500).json({ error: e.message }); } }); app.put('/loja-motoboy-credito', async (req, res) => { try { const { loja_user, motoboy_id, limite } = req.body; if (!loja_user || !motoboy_id) return res.status(400).json({ error: 'loja_user e motoboy_id sao obrigatorios' }); const lim = parseFloat(limite); if (isNaN(lim) || lim < 0) return res.status(400).json({ error: 'limite invalido' }); const r = await pool.query('INSERT INTO loja_motoboy_credito (loja_user, motoboy_id, limite, updated_at) VALUES ($1,$2,$3,NOW()) ON CONFLICT (loja_user, motoboy_id) DO UPDATE SET limite=$3, updated_at=NOW() RETURNING loja_user, motoboy_id, limite', [loja_user, motoboy_id, lim]); res.json({ ok: true, credito: r.rows[0] }); } catch(e) { res.status(500).json({ error: e.message }); } }); app.post('/loja-motoboy-credito/pagamento', async (req, res) => { try { const { loja_user, motoboy_id, valor } = req.body; if (!loja_user || !motoboy_id) return res.status(400).json({ error: 'loja_user e motoboy_id sao obrigatorios' }); const valorPago = parseFloat(valor); if (isNaN(valorPago) || valorPago <= 0) return res.status(400).json({ error: 'valor invalido' }); const credRes = await pool.query('SELECT COALESCE(devido,0) as devido FROM loja_motoboy_credito WHERE loja_user=$1 AND motoboy_id=$2', [loja_user, motoboy_id]); const devidoAtual = credRes.rows.length ? (parseFloat(credRes.rows[0].devido) || 0) : 0; if (devidoAtual <= 0) return res.status(400).json({ error: 'Este motoboy nao possui debito com sua loja.' }); if (valorPago > devidoAtual) return res.status(400).json({ error: 'Valor nao pode ser maior que o devido (R$ ' + devidoAtual.toFixed(2) + ')' }); await pool.query('UPDATE loja_motoboy_credito SET devido = devido - $1, updated_at = NOW() WHERE loja_user=$2 AND motoboy_id=$3', [valorPago, loja_user, motoboy_id]); const lojaRes = await pool.query('SELECT id FROM users WHERE username=$1', [loja_user]); const motoboyRes = await pool.query('SELECT name FROM users WHERE id=$1', [motoboy_id]); const motoboyNome = motoboyRes.rows.length ? motoboyRes.rows[0].name : ('motoboy #' + motoboy_id); let novoCredit = null; if (lojaRes.rows.length > 0) { const lojaId = lojaRes.rows[0].id; await pool.query('UPDATE users SET credit = COALESCE(credit,0) - $1 WHERE id=$2', [valorPago, lojaId]); const atualizadoRes = await pool.query('SELECT COALESCE(credit,0) as credit FROM users WHERE id=$1', [lojaId]); novoCredit = parseFloat(atualizadoRes.rows[0].credit) || 0; try { await pool.query('INSERT INTO loja_wallet_events (loja_id, tipo, valor, descricao) VALUES ($1,$2,$3,$4)', [lojaId, 'pagamento_devido_motoboy', valorPago, 'Motoboy ' + motoboyNome + ' pagou R$ ' + valorPago.toFixed(2) + ' em dinheiro pessoalmente (quitacao de debito)']); } catch(eWevPagDev) {} } try { await pool.query('INSERT INTO loja_motoboy_credito_eventos (loja_user, motoboy_id, valor, descricao) VALUES ($1,$2,$3,$4)', [loja_user, motoboy_id, -valorPago, 'Pagamento em dinheiro recebido pessoalmente']); } catch(eCredEvPag) {} const novoRes = await pool.query('SELECT COALESCE(devido,0) as devido FROM loja_motoboy_credito WHERE loja_user=$1 AND motoboy_id=$2', [loja_user, motoboy_id]); res.json({ ok: true, devido: parseFloat(novoRes.rows[0].devido) || 0, credit: novoCredit }); } catch(e) { res.status(500).json({ error: e.message }); } }); app.get('/loja-motoboy-entregas/:loja_user', async (req, res) => { try { const r = await pool.query("SELECT motoboy_id, COUNT(*) as total FROM orders WHERE loja_user=$1 AND status='entregue' AND motoboy_id IS NOT NULL GROUP BY motoboy_id", [req.params.loja_user]); res.json(r.rows); } catch(e) { res.status(500).json({ error: e.message }); } }); app.get('/motoboy-credito-devido-total', async (req, res) => { try { const r = await pool.query('SELECT motoboy_id, SUM(COALESCE(devido,0)) as total_devido FROM loja_motoboy_credito GROUP BY motoboy_id'); res.json(r.rows.map(function(row){ return { motoboy_id: row.motoboy_id, total_devido: Math.round((parseFloat(row.total_devido)||0)*100)/100 }; })); } catch(e) { res.status(500).json({ error: e.message }); } }); async function abaterDevidoAutomatico(motoboyId) { try { const balRes = await pool.query('SELECT balance FROM users WHERE id=$1', [motoboyId]); if (!balRes.rows.length) return; let saldoDisponivel = parseFloat(balRes.rows[0].balance) || 0; if (saldoDisponivel <= 0) return; const dividasRes = await pool.query('SELECT loja_user, COALESCE(devido,0) as devido FROM loja_motoboy_credito WHERE motoboy_id=$1 AND COALESCE(devido,0) > 0 ORDER BY updated_at ASC', [motoboyId]); for (const divida of dividasRes.rows) { if (saldoDisponivel <= 0) break; const devidoAtual = parseFloat(divida.devido) || 0; const abater = Math.min(saldoDisponivel, devidoAtual); if (abater <= 0) continue; await pool.query('UPDATE loja_motoboy_credito SET devido = devido - $1, updated_at = NOW() WHERE loja_user=$2 AND motoboy_id=$3', [abater, divida.loja_user, motoboyId]); await pool.query('UPDATE users SET balance = balance - $1 WHERE id=$2', [abater, motoboyId]); try { await pool.query('INSERT INTO loja_motoboy_credito_eventos (loja_user, motoboy_id, valor, descricao) VALUES ($1,$2,$3,$4)', [divida.loja_user, motoboyId, -abater, 'Abatimento automatico do devido com saldo positivo do motoboy']); } catch(eAbateEv) {} saldoDisponivel = Math.round((saldoDisponivel - abater) * 100) / 100; } } catch (eAbate) { console.error('[ABATE_DEVIDO_AUTO] Erro:', eAbate.message); } } async function getSaldoBloqueadoLoja(lojaUsername) { try { const r = await pool.query('SELECT COALESCE(SUM(devido),0) as total FROM loja_motoboy_credito WHERE loja_user=$1', [lojaUsername]); return parseFloat(r.rows[0].total) || 0; } catch (eSaldoBloq) { console.error('[SALDO_BLOQUEADO_LOJA] Erro:', eSaldoBloq.message); return 0; } } app.get('/users/:id/credit-check', async (req, res) => {
  try {
    const mbRes = await pool.query('SELECT id, balance, credit_mode, custom_credit_limit FROM users WHERE id=$1', [req.params.id]);
    if (mbRes.rows.length === 0) return res.status(404).json({ error: 'Usuario nao encontrado.' });
    const mb = mbRes.rows[0];

    const settingsRes = await pool.query('SELECT credit_limit FROM settings WHERE id=1');
    const platformLimit = parseFloat(settingsRes.rows[0]?.credit_limit || 20.00);
    const effectiveLimit = mb.custom_credit_limit !== null ? parseFloat(mb.custom_credit_limit) : platformLimit;
    const balance = parseFloat(mb.balance || 0);
    const creditMode = parseInt(mb.credit_mode || 0);

    // Nova logica: custom_credit_limit define se motoboy pode pegar corridas em dinheiro
    // null ou 0 = bloqueado por padrao; > 0 = pode aceitar ate o limite
    const individualLimit = mb.custom_credit_limit !== null ? parseFloat(mb.custom_credit_limit) : 0;

    if (individualLimit <= 0) {
      return res.json({
        can_accept_cash: false,
        balance,
        individual_limit: individualLimit,
        blocked: true,
        message: 'Voce nao possui saldo suficiente para pegar este pedido. Procure manter saldo na plataforma para poder aceitar pedidos em dinheiro.'
      });
    }

    const blocked = balance <= -individualLimit;
    res.json({
      can_accept_cash: !blocked,
      balance,
      individual_limit: individualLimit,
      blocked,
      message: blocked ? 'Voce nao possui saldo suficiente para pegar este pedido. Procure manter saldo na plataforma para poder aceitar pedidos em dinheiro.' : null
    });
  } catch(e) { res.status(500).json({ error: e.message }); }
});

// ===== HORARIO DE FUNCIONAMENTO DA FLASH DROP =====
// Configuracao em settings.funcionamento (JSON): { ativo, dias: { '0'..'6': { aberto, turnos: [{ ini:'HH:MM', fim:'HH:MM' }, ...] } }, manual }
// dia 0 = domingo. Turno com fim <= inicio passa da meia-noite (ex.: 18:00-01:00). Horario de Brasilia.
// manual: null = segue o horario; 'fechado' = "Fechar agora" (fica fechado ate o admin clicar "Abrir agora" ou "Seguir horario");
// 'aberto' = "Abrir agora" (fica aberto ate o admin clicar "Fechar agora" ou "Seguir horario"). Com a chave geral desligada, sempre aberto.
const DIAS_SEMANA = ['domingo', 'segunda', 'terça', 'quarta', 'quinta', 'sexta', 'sábado'];
function _minutosHHMM(v) { const m = /^(\d{1,2}):(\d{2})$/.exec(String(v || '').trim()); if (!m) return null; const h = parseInt(m[1]), mi = parseInt(m[2]); if (h > 23 || mi > 59) return null; return h * 60 + mi; }
function _relogioSP(ms) {
  const parts = new Intl.DateTimeFormat('en-US', { timeZone: 'America/Sao_Paulo', year: 'numeric', month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit', weekday: 'short', hourCycle: 'h23' }).formatToParts(new Date(ms));
  const g = function(t) { const x = parts.find(function(p) { return p.type === t; }); return x ? x.value : ''; };
  const dia = ['Sun', 'Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat'].indexOf(g('weekday'));
  return { dia: dia, min: parseInt(g('hour')) * 60 + parseInt(g('minute')), data: g('year') + '-' + g('month') + '-' + g('day') };
}
function _turnosDoDia(cfg, dia) {
  const d = cfg && cfg.dias && cfg.dias[String(dia)];
  if (!d || !d.aberto) return [];
  return (d.turnos || []).map(function(t) { return { ini: _minutosHHMM(t && t.ini), fim: _minutosHHMM(t && t.fim) }; }).filter(function(t) { return t.ini !== null && t.fim !== null && t.ini !== t.fim; });
}
function _hhmm(min) { return String(Math.floor(min / 60)).padStart(2, '0') + ':' + String(min % 60).padStart(2, '0'); }
// Proxima abertura a partir de agora: { texto: 'hoje às 18:00' | 'amanhã às 11:00' | 'segunda às 11:00' } ou null
// ===== FERIADOS =====
// Tabela feriados (data DATE no calendario de Brasilia, nome opcional). No dia marcado a Flash Drop fica fechada o dia inteiro,
// como se fosse fora do horario o dia todo (vale por cima do "Abrir agora" e da chave geral); o cardapio fora do horario
// (so_cardapio) segue a regra normal dele. Para abrir num feriado, o admin remove a data.
// cfg.feriados chega do _configFuncionamento como { 'AAAA-MM-DD': 'nome' }.
function _somaDiasISO(iso, k) { const d = new Date(iso + 'T12:00:00Z'); d.setUTCDate(d.getUTCDate() + k); return d.toISOString().slice(0, 10); }
function _ehFeriado(cfg, iso) { return !!(cfg && cfg.feriados && Object.prototype.hasOwnProperty.call(cfg.feriados, iso)); }
function _proximaAbertura(cfg, agoraMs) {
  const sp = _relogioSP(agoraMs);
  for (let k = 0; k <= 14; k++) {
    const isoK = _somaDiasISO(sp.data, k);
    if (_ehFeriado(cfg, isoK)) continue;
    const dia = (sp.dia + k) % 7;
    const inicios = _turnosDoDia(cfg, dia).map(function(t) { return t.ini; }).filter(function(ini) { return k > 0 || ini > sp.min; }).sort(function(a, b) { return a - b; });
    if (inicios.length) return (k === 0 ? 'hoje' : k === 1 ? 'amanhã' : k < 7 ? DIAS_SEMANA[dia] : 'dia ' + isoK.slice(8, 10) + '/' + isoK.slice(5, 7)) + ' às ' + _hhmm(inicios[0]);
  }
  return null;
}
function estadoFuncionamento(cfg, agoraMs) {
  agoraMs = agoraMs || Date.now();
  const r = { usando_horario: !!(cfg && cfg.ativo), aberto_agora: true, motivo: 'horario_desligado', proxima_abertura: null, manual: (cfg && cfg.manual) || null };
  const sp = _relogioSP(agoraMs);
  if (_ehFeriado(cfg, sp.data)) {
    r.aberto_agora = false; r.motivo = 'feriado'; r.feriado = { data: sp.data, nome: cfg.feriados[sp.data] || null };
    r.proxima_abertura = r.usando_horario ? _proximaAbertura(cfg, agoraMs) : null;
    r.mensagem = 'A Flash Drop está fechada hoje.' + (r.proxima_abertura ? ' Abrimos ' + r.proxima_abertura + '.' : '');
    return r;
  }
  if (!r.usando_horario) { r.manual = null; return r; }
  if (cfg.manual === 'fechado') { r.aberto_agora = false; r.motivo = 'fechado_manual'; }
  else if (cfg.manual === 'aberto') { r.aberto_agora = true; r.motivo = 'aberto_manual'; }
  else {
    const ontem = (sp.dia + 6) % 7;
    const dentroHoje = _turnosDoDia(cfg, sp.dia).some(function(t) { return t.fim > t.ini ? (sp.min >= t.ini && sp.min < t.fim) : (sp.min >= t.ini); });
    const dentroOntem = !_ehFeriado(cfg, _somaDiasISO(sp.data, -1)) && _turnosDoDia(cfg, ontem).some(function(t) { return t.fim < t.ini && sp.min < t.fim; });
    if (dentroHoje || dentroOntem) { r.aberto_agora = true; r.motivo = 'dentro_do_horario'; }
    else { r.aberto_agora = false; r.motivo = (cfg.dias && cfg.dias[String(sp.dia)] && cfg.dias[String(sp.dia)].aberto) ? 'fora_do_horario' : 'dia_fechado'; }
  }
  if (!r.aberto_agora && r.motivo !== 'fechado_manual') r.proxima_abertura = _proximaAbertura(cfg, agoraMs);
  r.mensagem = r.aberto_agora ? null : ('A Flash Drop está fechada agora.' + (r.proxima_abertura ? ' Abrimos ' + r.proxima_abertura + '.' : ''));
  return r;
}
let _feriadosTabela = null;
function _garantirTabelaFeriados() {
  if (!_feriadosTabela) _feriadosTabela = pool.query('CREATE TABLE IF NOT EXISTS feriados (data DATE PRIMARY KEY, nome VARCHAR(60), criado_por VARCHAR(80), criado_em TIMESTAMP DEFAULT NOW())').catch(function(e) { _feriadosTabela = null; throw e; });
  return _feriadosTabela;
}
let _feriadosCache = null, _feriadosCacheEm = 0;
async function _listaFeriados() {
  if (_feriadosCache && Date.now() - _feriadosCacheEm < 60000) return _feriadosCache;
  await _garantirTabelaFeriados();
  const r = await pool.query("SELECT to_char(data, 'YYYY-MM-DD') AS data, nome FROM feriados ORDER BY data");
  _feriadosCache = r.rows.map(function(x) { return { data: x.data, nome: x.nome || null }; }); _feriadosCacheEm = Date.now();
  return _feriadosCache;
}
async function _configFuncionamento() {
  let cfg = null;
  try { const r = await pool.query('SELECT funcionamento FROM settings WHERE id=1'); const v = r.rows[0] && r.rows[0].funcionamento; cfg = (typeof v === 'string' ? JSON.parse(v) : v) || null; } catch (e) { cfg = null; }
  // Feriados: se a leitura falhar, segue so com o horario (nunca derruba a decisao)
  try { const fs = await _listaFeriados(); if (fs.length) { cfg = cfg || { ativo: false, dias: {}, manual: null }; cfg.feriados = {}; fs.forEach(function(f) { cfg.feriados[f.data] = f.nome || ''; }); } }
  catch (e) { console.error('[FERIADOS] Erro ao ler:', e.message); }
  return cfg;
}
// Lista publica (o painel da loja mostra no calendario e no aviso); "hoje" no fuso de Brasilia
app.get('/feriados', async (req, res) => {
  try { res.json({ hoje: _relogioSP(Date.now()).data, feriados: await _listaFeriados() }); } catch (e) { res.status(500).json({ error: e.message }); }
});
app.post('/feriados', authMiddleware, async (req, res) => {
  try {
    if (!req.user || req.user.role !== 'admin') return res.status(403).json({ error: 'Apenas o admin pode marcar feriados.' });
    const data = String((req.body && req.body.data) || '').trim();
    const ok = /^\d{4}-\d{2}-\d{2}$/.test(data) && (function() { const d = new Date(data + 'T12:00:00Z'); return !isNaN(d) && d.toISOString().slice(0, 10) === data; })();
    if (!ok) return res.status(400).json({ error: 'Data inválida. Use AAAA-MM-DD.' });
    const nome = String((req.body && req.body.nome) || '').replace(/[<>]/g, '').trim().slice(0, 60) || null;
    await _garantirTabelaFeriados();
    await pool.query('INSERT INTO feriados (data, nome, criado_por) VALUES ($1::date, $2, $3) ON CONFLICT (data) DO UPDATE SET nome=EXCLUDED.nome', [data, nome, String(req.user.username || req.user.id || 'admin')]);
    _feriadosCache = null;
    console.log('[FERIADOS] ' + data + (nome ? ' (' + nome + ')' : '') + ' marcado por ' + (req.user.username || req.user.id));
    res.json({ ok: true, feriados: await _listaFeriados() });
  } catch (e) { res.status(500).json({ error: e.message }); }
});
app.delete('/feriados/:data', authMiddleware, async (req, res) => {
  try {
    if (!req.user || req.user.role !== 'admin') return res.status(403).json({ error: 'Apenas o admin pode remover feriados.' });
    const data = String(req.params.data || '');
    if (!/^\d{4}-\d{2}-\d{2}$/.test(data)) return res.status(400).json({ error: 'Data inválida.' });
    await _garantirTabelaFeriados();
    const r = await pool.query('DELETE FROM feriados WHERE data=$1::date', [data]);
    _feriadosCache = null;
    console.log('[FERIADOS] ' + data + ' removido por ' + (req.user.username || req.user.id));
    res.json({ ok: true, removido: r.rowCount > 0, feriados: await _listaFeriados() });
  } catch (e) { res.status(500).json({ error: e.message }); }
});
function _requisicaoDoAdmin(req) {
  try { const h = req.headers['authorization']; const t = h && h.split(' ')[1]; if (!t) return false; const dec = jwt.verify(t, process.env.JWT_SECRET || 'flashdrop_secret_2024'); return !!(dec && dec.role === 'admin'); } catch (e) { return false; }
}
// Valida e normaliza o que o admin enviou
function _normalizarFuncionamento(b) {
  if (!b || typeof b !== 'object') throw new Error('configuracao invalida');
  const out = { ativo: b.ativo === true, dias: {}, manual: (b.manual === 'fechado' || b.manual === 'aberto') ? b.manual : null };
  for (let d = 0; d < 7; d++) {
    const x = (b.dias && b.dias[String(d)]) || {};
    const turnos = (Array.isArray(x.turnos) ? x.turnos : []).slice(0, 2).map(function(t, i) {
      const ini = String((t && t.ini) || '').trim(), fim = String((t && t.fim) || '').trim();
      if (!ini && !fim) return null;
      if (_minutosHHMM(ini) === null || _minutosHHMM(fim) === null) throw new Error(DIAS_SEMANA[d] + ', turno ' + (i + 1) + ': informe início e fim no formato HH:MM.');
      if (ini === fim) throw new Error(DIAS_SEMANA[d] + ', turno ' + (i + 1) + ': início e fim iguais.');
      return { ini: _hhmm(_minutosHHMM(ini)), fim: _hhmm(_minutosHHMM(fim)) };
    }).filter(Boolean);
    if (x.aberto === true && !turnos.length) throw new Error(DIAS_SEMANA[d] + ' está marcado como aberto: informe pelo menos 1 turno.');
    out.dias[String(d)] = { aberto: x.aberto === true, turnos: turnos };
  }
  return out;
}
app.get('/funcionamento', async (req, res) => {
  try { res.json(estadoFuncionamento(await _configFuncionamento(), Date.now())); } catch (e) { res.status(500).json({ error: e.message }); }
});
app.get('/funcionamento/config', async (req, res) => {
  const cfg = await _configFuncionamento();
  res.json({ config: cfg, estado: estadoFuncionamento(cfg, Date.now()) });
});
app.put('/funcionamento/config', authMiddleware, async (req, res) => {
  try {
    if (!req.user || req.user.role !== 'admin') return res.status(403).json({ error: 'Apenas o admin pode alterar o horário de funcionamento.' });
    let cfg; try { cfg = _normalizarFuncionamento(req.body); } catch (eVal) { return res.status(400).json({ error: eVal.message }); }
    await pool.query('UPDATE settings SET funcionamento=$1 WHERE id=1', [JSON.stringify(cfg)]);
    console.log('[FUNCIONAMENTO] Configuracao salva por ' + (req.user.username || req.user.id) + ': ativo=' + cfg.ativo + ', manual=' + (cfg.manual || '-'));
    res.json({ ok: true, config: cfg, estado: estadoFuncionamento(await _configFuncionamento(), Date.now()) });
  } catch (e) { res.status(500).json({ error: e.message }); }
});
// Bloqueio na criacao de pedido (loja/cliente). O admin (token de admin) pode criar mesmo fechado.
// Pedido que ja chega com pagamento PIX gerado (cardapio/entrega direta) passa: a checagem foi feita antes de gerar o
// pagamento (checkout-pedido no servidor; entrega direta na tela), para o cliente nao pagar e ficar sem pedido.
async function _bloqueioFuncionamento(req) {
  if (_requisicaoDoAdmin(req)) return null;
  if (req.body && req.body.pix_payment_id) return null;
  const est = estadoFuncionamento(await _configFuncionamento(), Date.now());
  return est.aberto_agora ? null : est;
}

// ===== ROBO DE PAGAMENTOS =====
// Ligado pelo admin (settings.robo_pagamentos). Com o robo ligado, Dinheiro e Cartao por aproximacao so ficam
// disponiveis se houver pelo menos 1 motoboy online, nao bloqueado, sem penalidade vigente, cujo saldo disponivel
// cobre o pedido inteiro. Regra igual a trava de aceite do app do motoboy (mesma para dinheiro e cartao por aproximacao):
//   valor a cobrar (produto + tele) <= saldo + custom_credit_limit + credito da loja (loja_motoboy_credito: limite - devido, minimo 0)
const MSG_ROBO_PAGAMENTO = { dinheiro: 'No momento não há motoboy disponível para Dinheiro. Escolha outra forma de pagamento.', cartao_aproximacao: 'No momento não há motoboy disponível para Cartão por aproximação. Escolha outra forma de pagamento.' };
function _saldoDisponivelMotoboy(mb) {
  const credLoja = Math.max(0, (parseFloat(mb.loja_limite) || 0) - (parseFloat(mb.loja_devido) || 0));
  return Math.round(((parseFloat(mb.balance) || 0) + (parseFloat(mb.custom_credit_limit) || 0) + credLoja) * 100) / 100;
}
// Saldo do motoboy cobre o valor? (mesma conta no robo e na trava de aceite do PUT /orders/:id)
function _saldoCobreValor(mb, valor) { return Math.round((parseFloat(valor) || 0) * 100) / 100 <= _saldoDisponivelMotoboy(mb); }
function _motoboyCobrePedido(mb, valor, agoraMs) {
  if (!mb || mb.online !== true || mb.blocked === true) return false;
  if ((parseInt(mb.blocked_until) || 0) > agoraMs) return false;
  return _saldoCobreValor(mb, valor);
}
// Credito do motoboy para aceitar um pedido em dinheiro/cartao por aproximacao: produto + tele <= saldo disponivel
async function _creditoAceiteMotoboy(motoboyId, order) {
  const r = await pool.query('SELECT u.balance, u.custom_credit_limit, lc.limite AS loja_limite, COALESCE(lc.devido,0) AS loja_devido FROM users u LEFT JOIN loja_motoboy_credito lc ON lc.motoboy_id=u.id AND lc.loja_user=$2 WHERE u.id=$1', [motoboyId, order.loja_user || '']);
  const mb = r.rows[0] || {};
  const necessario = Math.round(((parseFloat(order.valor_pedido) || 0) + (parseFloat(order.valor_total) || 0)) * 100) / 100;
  return { ok: _saldoCobreValor(mb, necessario), disponivel: _saldoDisponivelMotoboy(mb), necessario: necessario };
}
// Pedidos em dinheiro/cartao por aproximacao so aparecem (lista, push, Telegram) para quem passaria na verificacao do aceite
function _pedidoExigeSaldo(o) { return !!o && (o.tipo_pagamento === 'dinheiro' || o.tipo_pagamento === 'cartao_aproximacao'); }
// motoboys: linhas com "id"; ref: { orderId } ou o proprio pedido. Devolve so quem tem saldo para aceitar (mesma funcao do aceite).
async function _filtrarSaldoPedido(motoboys, ref) {
  try {
    if (!motoboys || !motoboys.length || !ref) return motoboys || [];
    let o = ref.tipo_pagamento !== undefined ? ref : null;
    if (!o && ref.orderId) { const r = await pool.query('SELECT id, tipo_pagamento, valor_pedido, valor_total, loja_user FROM orders WHERE id=$1', [ref.orderId]); o = r.rows[0] || null; }
    if (!_pedidoExigeSaldo(o)) return motoboys;
    const ok = await Promise.all(motoboys.map(function(mb) { return _creditoAceiteMotoboy(mb.id, o).then(function(c) { return c.ok; }).catch(function() { return true; }); }));
    return motoboys.filter(function(mb, i) { return ok[i]; });
  } catch (e) { console.error('[SALDO] filtro:', e.message); return motoboys; }
}
function _fmtReais(v) { return 'R$ ' + (Math.round((parseFloat(v) || 0) * 100) / 100).toFixed(2).replace('.', ','); }
async function _roboPagamentosLigado() {
  try { const r = await pool.query('SELECT robo_pagamentos FROM settings WHERE id=1'); return !!(r.rows[0] && r.rows[0].robo_pagamentos === true); } catch (e) { return false; }
}
async function disponibilidadePagamento(lojaUser, valor) {
  if (!(await _roboPagamentosLigado())) return { robo_ligado: false, dinheiro_disponivel: true, cartao_aproximacao_disponivel: true };
  const agora = Date.now();
  const r = await pool.query("SELECT u.id, u.online, u.blocked, u.blocked_until, u.balance, u.custom_credit_limit, lc.limite AS loja_limite, COALESCE(lc.devido,0) AS loja_devido FROM users u LEFT JOIN loja_motoboy_credito lc ON lc.motoboy_id=u.id AND lc.loja_user=$1 WHERE u.role='motoboy' AND u.online=true AND u.blocked IS NOT TRUE AND (u.blocked_until IS NULL OR u.blocked_until <= $2)", [lojaUser || '', agora]);
  const algum = r.rows.some(function(mb) { return _motoboyCobrePedido(mb, valor, agora); });
  return { robo_ligado: true, dinheiro_disponivel: algum, cartao_aproximacao_disponivel: algum };
}
async function _lojaUserDe(ref) {
  ref = String(ref || '').trim(); if (!ref) return '';
  const r = await pool.query("SELECT username FROM users WHERE role='loja' AND (username=$1 OR custom_id=$1 OR slug=$1 OR id::text=$1) ORDER BY (username=$1) DESC LIMIT 1", [ref]);
  return r.rows.length ? r.rows[0].username : ref;
}
app.get('/disponibilidade-pagamento', async (req, res) => {
  try {
    const lojaUser = await _lojaUserDe(req.query.loja);
    res.json(await disponibilidadePagamento(lojaUser, parseFloat(req.query.valor) || 0));
  } catch (e) { res.status(500).json({ error: e.message }); }
});
app.get('/settings/robo-pagamentos', async (req, res) => {
  res.json({ robo_pagamentos: await _roboPagamentosLigado() });
});
app.put('/settings/robo-pagamentos', authMiddleware, async (req, res) => {
  try {
    if (!req.user || req.user.role !== 'admin') return res.status(403).json({ error: 'Apenas o admin pode alterar o robo.' });
    if (typeof (req.body && req.body.ligado) !== 'boolean') return res.status(400).json({ error: 'ligado deve ser true ou false' });
    const r = await pool.query('UPDATE settings SET robo_pagamentos=$1 WHERE id=1 RETURNING robo_pagamentos', [req.body.ligado]);
    console.log('[ROBO] Robo de pagamentos ' + (req.body.ligado ? 'LIGADO' : 'desligado') + ' por ' + (req.user.username || req.user.id));
    res.json({ ok: true, robo_pagamentos: !!(r.rows[0] && r.rows[0].robo_pagamentos) });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

app.post('/orders', async (req, res) => {
  const d = req.body;
  // Cardapio com a Flash Drop fechada (chave do admin): o servidor marca so_cardapio e responde por aqui
  // Agendamento (encomendas): confere dia/hora e grava agendado_para no pedido (agendamento.js)
  if (_avisoLoja) { try { _avisoLoja.antesDoPost(req, res); } catch (eAv) { console.error('[AVISO_LOJA]', eAv.message); } }
  if (_minimos && await _minimos.antesDoPost(req, res)) return;
  if (_agend && await _agend.antesDoPost(req, res)) return;
  if (_cf && await _cf.antesDoPost(req, res)) return;
  // Horario de funcionamento: fechado -> nao cria pedido (exceto admin)
  try { const fech = await _bloqueioFuncionamento(req); if (fech) return res.status(403).json({ error: fech.mensagem, fechado: true, proxima_abertura: fech.proxima_abertura }); } catch (eFunc) { console.error('[FUNCIONAMENTO] Erro ao verificar:', eFunc.message); }
  // REGRA DO DONO: o Flash Drop NÃO tem frete grátis. Promoção é só desconto no produto (a loja arca). A tele é sempre cheia. Não reintroduzir.
  // Cardapio (dentro do horario): o servidor confere a tele; se vier menor que a calculada, usa a calculada (a diferenca sai dos produtos).
  if (d && d.plataforma === 'cardapio') { try { await _freteCheioCardapio(d); } catch (eFrete) { console.error('[TELE_CARDAPIO] Erro:', eFrete.message); } }
  // Robo de pagamentos: recusa dinheiro/cartao por aproximacao quando nenhum motoboy cobre o pedido
  if (d && (d.tipo_pagamento === 'dinheiro' || d.tipo_pagamento === 'cartao_aproximacao')) {
    try {
      const disp = await disponibilidadePagamento(d.loja_user, (parseFloat(d.valor_pedido) || 0) + (parseFloat(d.valor_total) || 0));
      const ok = d.tipo_pagamento === 'dinheiro' ? disp.dinheiro_disponivel : disp.cartao_aproximacao_disponivel;
      if (!ok) return res.status(409).json({ error: MSG_ROBO_PAGAMENTO[d.tipo_pagamento], robo_pagamento: true });
    } catch (eRobo) { console.error('[ROBO] Erro ao verificar disponibilidade:', eRobo.message); }
  }
  d.nome_cliente = sanitize(d.nome_cliente);
  d.endereco_entrega = sanitize(d.endereco_entrega);
  d.obs = sanitize(d.obs);
  d.loja_name = sanitize(d.loja_name);
  d.complemento_entrega = sanitize(d.complemento_entrega); if (d.loja_user && d.tipo_pagamento && d.tipo_pagamento !== 'dinheiro' && d.cobrar_cliente !== 'nao') { try { const lojaCreditRes = await pool.query('SELECT credit FROM users WHERE username=$1', [d.loja_user]); if (lojaCreditRes.rows.length > 0) { const creditAtualLoja = parseFloat(lojaCreditRes.rows[0].credit) || 0; const saldoBloqueadoLoja = await getSaldoBloqueadoLoja(d.loja_user); const disponivelParaPedido = creditAtualLoja - saldoBloqueadoLoja; const custoPedidoLoja = parseFloat(d.valor_total) || 0; if (saldoBloqueadoLoja > 0 && disponivelParaPedido < custoPedidoLoja) { return res.status(400).json({ error: 'Saldo insuficiente para criar pedido. Voce tem R$ ' + saldoBloqueadoLoja.toFixed(2) + ' bloqueado (credito concedido a motoboys que ainda nao foi pago) que nao pode ser usado para novos pedidos. Aguarde o motoboy quitar ou adicione saldo.' }); } } } catch (eCheckCredLoja) { console.error('[CREDIT_CHECK_LOJA] Erro:', eCheckCredLoja.message); } } 
  let telefone_loja = null;
  try {
    const lojaRes = await pool.query('SELECT phone FROM users WHERE username=$1', [d.loja_user]);
    if (lojaRes.rows.length > 0) telefone_loja = lojaRes.rows[0].phone;
  } catch(e) {}
  const deliveryCode = String(Math.floor(1000 + Math.random() * 9000));

  // ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ APLICAR TAXAS (CHUVA e NOTURNA) ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ
  let valorMotoboy = parseFloat(d.valor_motoboy) || 0;
  let valorTotal = parseFloat(d.valor_total) || 0;
  let taxa_extra_chuva = 0;
  let taxa_extra_noturna = 0;
  let chuva_desconto_de = 'admin';
  try {
    const cfgRes = await pool.query('SELECT * FROM settings WHERE id=1');
    const cfg = cfgRes.rows[0] || {};
    if (cfg.taxa_noturna_ativa && parseFloat(cfg.taxa_noturna) > 0) {
      const brNow = new Date(Date.now() - 3 * 60 * 60 * 1000);
      const nowH = brNow.toISOString().slice(11,16);
      const dowHoje = brNow.getUTCDay();
      const dowOntem = (dowHoje + 6) % 7;
      let schedule = null;
      try { schedule = cfg.taxa_noturna_horarios ? JSON.parse(cfg.taxa_noturna_horarios) : null; } catch(eSched) { schedule = null; }
      let noturno = false;
      if (schedule) {
        const hoje = schedule[dowHoje];
        const ontem = schedule[dowOntem];
        if (hoje && hoje.inicio && hoje.fim) {
          if (hoje.inicio <= hoje.fim) { if (nowH >= hoje.inicio && nowH < hoje.fim) noturno = true; }
          else { if (nowH >= hoje.inicio) noturno = true; }
        }
        if (!noturno && ontem && ontem.inicio && ontem.fim && ontem.inicio > ontem.fim) {
          if (nowH < ontem.fim) noturno = true;
        }
      } else {
        const ini = cfg.taxa_noturna_hora_inicio || '22:00';
        const fim = cfg.taxa_noturna_hora_fim || '06:00';
        if (ini > fim) { noturno = nowH >= ini || nowH < fim; }
        else { noturno = nowH >= ini && nowH < fim; }
      }
      if (noturno) { taxa_extra_noturna = parseFloat(cfg.taxa_noturna); }
    }
    if (cfg.taxa_chuva_ativa && parseFloat(cfg.taxa_chuva) > 0) {
      const tc = parseFloat(cfg.taxa_chuva);
      taxa_extra_chuva = tc;
      chuva_desconto_de = cfg.taxa_chuva_desconto_de || 'admin';


    }
  } catch(eTaxa) { console.error('[TAXA] Erro ao calcular taxas:', eTaxa.message); }

  // Pedidos de "entrega direta" (avulso, sem loja de verdade por tras) nao tem
  // ninguem que va logar como loja pra "aceitar e colocar em preparo" - a conta
  // flashdrop_entrega_direta fica bloqueada de login de proposito. Por isso,
  // pra esses pedidos, ja entra direto como 'pendente' (disponivel pro motoboy),
  // pulando o 'novo'/'em_preparo' que so faz sentido quando existe uma loja de
  // verdade preparando o pedido.
  const statusInicial = (d.plataforma === 'entrega_direta') ? 'pendente' : 'novo';

  const r = await pool.query(
    `INSERT INTO orders (loja_user,loja_name,plataforma,endereco_coleta,endereco_entrega,bairro_destino,nome_cliente,telefone_cliente,cod_pedido,cobrar_cliente,tipo_pagamento,valor_pedido,valor_total,valor_motoboy,comissao,distancia,previsao,obs,status,pending_until,telefone_loja,launch_at,complemento_coleta,complemento_entrega,obs_coleta,obs_entrega_loja,delivery_code,taxa_extra_chuva,taxa_extra_noturna,chuva_desconto_de,ifood_localizador,ifood_numero_pedido,ifood_nome_cliente,cpf_cliente,desconto_promocao,nome_promocao,coleta_lat,coleta_lng,entrega_lat,entrega_lng,nome_coleta,telefone_coleta,bairro_coleta) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$42,$19,$20,$21,$22,$23,$24,$25,$26,$27,$28,$29,$30,$31,$32,$33,$34,$35,$36,$37,$38,$39,$40,$41,$43) RETURNING *`,
    [d.loja_user,d.loja_name,d.plataforma,d.endereco_coleta,d.endereco_entrega,d.bairro_destino,d.nome_cliente,d.telefone_cliente,d.cod_pedido,d.cobrar_cliente||'nao',d.tipo_pagamento||'dinheiro',d.valor_pedido||0,valorTotal,valorMotoboy,d.comissao,d.distancia,d.previsao,d.obs,Date.now()+15000,telefone_loja,d.launch_at||0,d.complemento_coleta||null,d.complemento_entrega||null,d.obs_coleta||null,d.obs_entrega_loja||null,deliveryCode,taxa_extra_chuva,taxa_extra_noturna,chuva_desconto_de,d.ifood_localizador||null,d.ifood_numero_pedido||null,d.ifood_nome_cliente||null,d.cpf_cliente||null,d.desconto_promocao||0,d.nome_promocao||null,(d.coleta_lat!==undefined&&d.coleta_lat!==null&&d.coleta_lat!=='')?parseFloat(d.coleta_lat):null,(d.coleta_lng!==undefined&&d.coleta_lng!==null&&d.coleta_lng!=='')?parseFloat(d.coleta_lng):null,(d.entrega_lat!==undefined&&d.entrega_lat!==null&&d.entrega_lat!=='')?parseFloat(d.entrega_lat):null,(d.entrega_lng!==undefined&&d.entrega_lng!==null&&d.entrega_lng!=='')?parseFloat(d.entrega_lng):null,d.nome_coleta||null,d.telefone_coleta||null,statusInicial,d.bairro_coleta||null]
  );
  const pedido = r.rows[0];
  if (_cupons && d.cupom_codigo) _cupons.registrarUso(pedido, d);
  if (_cashback && parseFloat(d.cashback_usado) > 0) _cashback.usar(pedido, d); // desconta o cashback usado (nunca mais que o saldo)
  if (_carrinhos) _carrinhos.pedidoFeito(pedido);
  if (_lucro) _lucro.registrarCusto(pedido, d); // guarda o custo dos produtos (relatório de lucro) // tira o carrinho abandonado desse celular // conta o uso do cupom (confere de novo)
  // Notifica loja e cliente via WhatsApp bot
  try {
    const botUrl = process.env.BOT_URL;
    const botSecret = process.env.BOT_SECRET;
    if (botUrl && botSecret) {
      const msgLoja = '\uD83D\uDECE Novo pedido recebido!\n' +
        'Pedido #' + pedido.id + '\n' +
        'Cliente: ' + pedido.nome_cliente + '\n' +
        'Total: R$' + parseFloat(pedido.valor_total).toFixed(2).replace('.', ',') + '\n' +
        'Acesse o painel para aceitar ou recusar.';
      // Buscar telefone da loja para incluir na mensagem do cliente
      let lojaPhone = pedido.telefone_loja || null;
      if (!lojaPhone) {
        try {
          const lRes = await pool.query('SELECT phone FROM users WHERE username=$1', [pedido.loja_user]);
          if (lRes.rows.length > 0) lojaPhone = lRes.rows[0].phone;
        } catch(eLp) {}
      }
      const lojaPhoneLine = lojaPhone ? '\nTelefone da loja: ' + lojaPhone : '';
      const msgCliente = '\u2705 Seu pedido foi recebido!\n' +
        'Pedido #' + pedido.id + ' na loja ' + pedido.loja_name + lojaPhoneLine + '\n' +
        'Aguarde a confirmaÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ§ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ£o da loja.';
      // Envia para a loja
      // Envia para o cliente
    }
  } catch(eBotPedido) { console.error('[BOT] Erro geral pedido:', eBotPedido.message); }
  // Notifica quem esta na coleta (entrega avulsa/direta) que o pedido foi criado
  if (pedido.telefone_coleta) {
    try {
      const botUrlColCriado = process.env.BOT_URL;
      const botSecretColCriado = process.env.BOT_SECRET;
      if (botUrlColCriado && botSecretColCriado) {
        const msgColCriado = '📦 Pedido de coleta criado!\n\n' +
          'Pedido #' + pedido.id + '\n' +
          '📍 Coleta: ' + (pedido.endereco_coleta || '-') + '\n' +
          '🏠 Entrega: ' + (pedido.endereco_entrega || '-') + '\n\n' +
          '⏳ Aguardando um motoboy aceitar a corrida. Voce sera avisado por aqui.';
        _avisoSistema(pedido.id, 'coleta_criada', pedido.telefone_coleta, msgColCriado);
      }
    } catch(eBotColCriado) { console.error('[BOT] Erro geral WhatsApp coleta criado:', eBotColCriado.message); }
  }
  // Premium Confirmacao no WhatsApp: pedido do cardapio -> confirmacao + cobranca pro cliente assim que chega (cobranca_pix.js)
  if (_cobpix && pedido && pedido.plataforma === 'cardapio') { _cobpix.aoChegar(pedido).catch(function () {}); }
  res.json(pedido);
});

// ===== ACEITE ATOMICO E ACOES SO DO DONO DO PEDIDO =====
// Status em que o pedido ainda esta disponivel para um motoboy aceitar (sem motoboy).
const STATUS_PEDIDO_DISPONIVEL = ['pendente', 'em_preparo'];
const MSG_PEDIDO_JA_ACEITO = 'Este pedido já foi aceito por outro motoboy.';
const MSG_PEDIDO_NAO_E_SEU = 'Este pedido não está mais com você.';
// Motoboy que fez a requisicao, quando ela vem com token de motoboy (as telas nativas do app mandam); senao null
function _motoboyDaRequisicao(req) {
  try {
    const h = req.headers['authorization']; const t = h && h.split(' ')[1]; if (!t) return null;
    const dec = jwt.verify(t, process.env.JWT_SECRET || 'flashdrop_secret_2024');
    return dec && dec.role === 'motoboy' && dec.id ? String(dec.id) : null;
  } catch (e) { return null; }
}

app.put('/orders/:id', async (req, res) => {
  try {
    const fields = req.body;
    // Pedido do robo do WhatsApp (WA-...) mexido na mao (horario/status pelo painel): anota pro robo nao desfazer
    if (!req.headers['x-robo-admin'] && (fields.launch_at !== undefined || fields.status !== undefined)) {
      pool.query("UPDATE orders SET robo_manual=true WHERE id=$1 AND cod_pedido LIKE 'WA-%'", [req.params.id]).catch(() => {});
    }
    if (_cf && await _cf.recusarSeSoCardapio(req.params.id, res)) return;
    // Pedido do cardapio ainda nao aceito: a tele nunca fica abaixo da gravada (frete cheio); comissao e motoboy saem dela, pelo servidor
    try { await _aceiteCardapioFreteCheio(req.params.id, fields); } catch (eAcFrete) { console.error('[FRETE_CARDAPIO] aceite:', eAcFrete.message); }
    // Aceite novo: o pedido esta sendo atribuido a um motoboy diferente do atual
    const _ordDono = await pool.query('SELECT motoboy_id, status FROM orders WHERE id=$1', [req.params.id]);
    const _donoAtual = _ordDono.rows.length ? _ordDono.rows[0].motoboy_id : null;
    const _statusAtual = _ordDono.rows.length ? _ordDono.rows[0].status : null;
    const _aceiteNovo = fields.motoboy_id !== undefined && fields.motoboy_id !== null && fields.motoboy_id !== '' && String(_donoAtual) !== String(fields.motoboy_id);
    // Desistencia/cancelamento do motoboy: volta para pendente sem motoboy
    const _desistencia = fields.status === 'pendente' && fields.motoboy_id === null && _donoAtual !== null && _donoAtual !== undefined;
    if (_aceiteNovo && _ordDono.rows.length && (_donoAtual !== null || STATUS_PEDIDO_DISPONIVEL.indexOf(_statusAtual) === -1)) {
      return res.status(403).json({ error: MSG_PEDIDO_JA_ACEITO, ja_aceito: true });
    }
    // Acoes de motoboy (desistir, na loja, coletado, no cliente, entregue) so pelo dono atual do pedido
    const _mbReq = _motoboyDaRequisicao(req);
    if (_mbReq && !_aceiteNovo && (_desistencia || ['aceito', 'na_loja', 'coletado', 'no_cliente', 'entregue'].indexOf(fields.status) !== -1) && String(_donoAtual) !== _mbReq) {
      return res.status(403).json({ error: MSG_PEDIDO_NAO_E_SEU, nao_e_seu: true });
    }
    // Desistencia so enquanto o pedido esta aceito/na loja (como no app); depois de coletado nao volta para o sistema
    if (_desistencia && ['aceito', 'na_loja'].indexOf(_statusAtual) === -1) {
      return res.status(403).json({ error: 'Não é possível desistir deste pedido agora (status: ' + _statusAtual + ').', nao_e_seu: true });
    }
    if (_rota && await _rota.antesDoPut(req, res, fields)) return;
    if (fields.status === 'em_preparo' && !fields.t_em_preparo) { fields.t_em_preparo = new Date().toISOString(); }
    // Marcador interno da chegada agrupada (nao e coluna): evita repropagar a partir dos pedidos irmaos
    const _chegadaAgrupada = fields._chegada_agrupada === true; delete fields._chegada_agrupada;

    // === BLOQUEIO DO ADMIN: motoboy bloqueado nao pode aceitar/ser atribuido a pedido ===
    // So verifica quando o pedido esta sendo atribuido a um motoboy DIFERENTE do atual
    // (aceite novo). Pedidos ja aceitos/em andamento pelo mesmo motoboy seguem normalmente.
    if (fields.motoboy_id !== undefined && fields.motoboy_id !== null && fields.motoboy_id !== '') {
      const ordAtualRes = await pool.query('SELECT motoboy_id FROM orders WHERE id=$1', [req.params.id]);
      const motoboyAtual = ordAtualRes.rows.length > 0 ? ordAtualRes.rows[0].motoboy_id : null;
      if (String(motoboyAtual) !== String(fields.motoboy_id)) {
        const mbBlockRes = await pool.query('SELECT blocked, blocked_until FROM users WHERE id=$1', [fields.motoboy_id]);
        if (mbBlockRes.rows.length > 0 && mbBlockRes.rows[0].blocked === true) {
          return res.status(403).json({ error: 'Conta bloqueada. Fale com o administrador.' });
        }
        // Penalidade vigente (desistencia/timeout): nao pode aceitar pedido novo
        const buAceite = mbBlockRes.rows.length > 0 ? _penalidadeVigente(mbBlockRes.rows[0].blocked_until) : 0;
        if (buAceite) {
          return res.status(403).json({ error: _msgPenalidade(buAceite) });
        }
      }
    }

    // === VERIFICACAO DE CREDITO NO ACEITE (dinheiro e cartao por aproximacao) ===
    // Roda quando o pedido e atribuido a um motoboy DIFERENTE do atual (aceite novo), mesma condicao da trava de bloqueio acima.
    // Regra igual a do app do motoboy e a do robo de pagamentos: produto + tele <= saldo + custom_credit_limit + credito da loja
    // (loja_motoboy_credito: limite - devido, minimo 0). Pedidos ja com este motoboy (coleta, entrega, finalizacao) nao passam aqui.
    if (fields.motoboy_id !== undefined && fields.motoboy_id !== null && fields.motoboy_id !== '') {
      const ordCredRes = await pool.query('SELECT motoboy_id, tipo_pagamento, valor_pedido, valor_total, loja_user FROM orders WHERE id=$1', [req.params.id]);
      if (ordCredRes.rows.length > 0 && String(ordCredRes.rows[0].motoboy_id) !== String(fields.motoboy_id)) {
        const ordCred = ordCredRes.rows[0];
        ['tipo_pagamento', 'valor_pedido', 'valor_total', 'loja_user'].forEach(function(k) { if (fields[k] !== undefined) ordCred[k] = fields[k]; });
        if (ordCred.tipo_pagamento === 'dinheiro' || ordCred.tipo_pagamento === 'cartao_aproximacao') {
          const cred = await _creditoAceiteMotoboy(fields.motoboy_id, ordCred);
          if (!cred.ok) {
            return res.status(403).json({ error: 'Crédito insuficiente para aceitar este pedido. Seu crédito disponível: ' + _fmtReais(cred.disponivel) + '; necessário: ' + _fmtReais(cred.necessario) + '.', credit_blocked: true });
          }
        }
      }
    }

    /* VERIFICACAO DE LIMITE DE PEDIDOS SIMULTANEOS AO ACEITAR CORRIDA */ if (fields.status === 'aceito' && fields.motoboy_id) { try { const mbLimRes = await pool.query('SELECT max_pedidos_individual FROM users WHERE id=$1', [fields.motoboy_id]); const cfgLimRes = await pool.query('SELECT max_per_motoboy FROM settings WHERE id=1'); const individualMax = mbLimRes.rows[0] ? mbLimRes.rows[0].max_pedidos_individual : null; const defaultMax = parseInt(cfgLimRes.rows[0] && cfgLimRes.rows[0].max_per_motoboy) || 2; const effectiveMax = (individualMax !== null && individualMax !== undefined) ? parseInt(individualMax) : defaultMax; if (effectiveMax > 0) { const ativosRes = await pool.query("SELECT COUNT(*) FROM orders WHERE motoboy_id=$1 AND status NOT IN ('pendente','entregue','retornado','cancelado')", [fields.motoboy_id]); const ativos = parseInt(ativosRes.rows[0].count) || 0; if (ativos >= effectiveMax) { return res.status(403).json({ error: 'Voce atingiu o limite de ' + effectiveMax + ' pedido(s) simultaneo(s). Finalize uma entrega para poder aceitar outro.', limit_reached: true }); } } } catch(eLimitePedidos) { console.error('[LIMITE_PEDIDOS] Erro:', eLimitePedidos.message); } }     const sets = Object.keys(fields).map((k,i) => `${k}=$${i+2}`).join(',');
    const vals = Object.values(fields);

    const prevOrderRes = await pool.query('SELECT motoboy_id, motoboy_name, status, delivery_code, valor_total, loja_user, tipo_pagamento, ifood_confirmado_em, ifood_sem_confirmacao_admin FROM orders WHERE id=$1', [req.params.id]);
    const prevMotoboyId = prevOrderRes.rows.length > 0 ? prevOrderRes.rows[0].motoboy_id : null;
    const prevMotoboyName = prevOrderRes.rows.length > 0 ? prevOrderRes.rows[0].motoboy_name : null;

    // Validacao do codigo de entrega ANTES do UPDATE
    // Rota PIX: "deixar com o motoboy" (decisao da loja) e o retorno (codigo ja conferido na rota) finalizam sem este codigo
    if (fields.status === 'entregue' && !req._rotaSemCodigo && prevOrderRes.rows.length > 0 && prevOrderRes.rows[0].delivery_code && prevOrderRes.rows[0].tipo_pagamento !== 'ifood') {
      const obsInformada = (fields.observacao_entrega || '').trim();
      if (obsInformada !== String(prevOrderRes.rows[0].delivery_code)) {
        return res.status(400).json({ error: 'Codigo de entrega incorreto. Verifique o codigo com o cliente e tente novamente.' });
      }
    }
    // Pedidos iFood Entrega Propria: o codigo de entrega comum (acima) nao se
    // aplica a eles - a confirmacao deles e feita pelo robo do iFood (rota
    // /ifood/confirmar-entrega), que so grava ifood_confirmado_em quando a
    // entrega e REALMENTE confirmada no site do iFood. Por isso, bloqueamos
    // aqui no servidor qualquer tentativa de marcar um pedido iFood como
    // entregue sem essa confirmacao real registrada - isso vale para
    // qualquer tela que tente finalizar (app do motoboy, painel admin, etc),
    // fechando a brecha de finalizar um pedido iFood com codigo errado ou
    // sem confirmar de verdade no iFood.
    // O app do motoboy (Android) nao tem a etapa de confirmacao no iFood: ele so manda o codigo do cliente em observacao_entrega.
    // Nesse caso o servidor confirma no iFood aqui mesmo (mesmo robo da pagina web) e so finaliza se o iFood confirmar.
    // Excecao: o admin mandou finalizar sem o iFood ("Finalizar sem iFood", marca ifood_sem_confirmacao_admin antes de chamar aqui)
    if (fields.status === 'entregue' && !req._rotaSemIfood && prevOrderRes.rows.length > 0 && prevOrderRes.rows[0].tipo_pagamento === 'ifood' && !prevOrderRes.rows[0].ifood_confirmado_em && !prevOrderRes.rows[0].ifood_sem_confirmacao_admin) {
      const codIfood = String(fields.observacao_entrega || '').replace(/\D/g, '');
      if (codIfood.length !== 4) {
        return res.status(400).json({ error: 'Este pedido iFood ainda nao teve a entrega confirmada no site do iFood. Confirme a entrega (localizador + codigo do cliente) antes de finalizar.' });
      }
      const locRes = await pool.query('SELECT ifood_localizador FROM orders WHERE id=$1', [req.params.id]);
      const locIfood = locRes.rows.length ? locRes.rows[0].ifood_localizador : null;
      if (!locIfood) {
        return res.status(400).json({ error: 'Este pedido iFood esta sem o localizador cadastrado. Avise a loja/suporte antes de finalizar.' });
      }
      console.log('[iFood] Confirmando no iFood ao finalizar o pedido #' + req.params.id + ' (sem confirmacao previa)');
      const confIfood = await _confirmarEntregaIfoodRobo(locIfood, codIfood, req.params.id);
      if (!confIfood.ok) {
        console.log('[iFood] Pedido #' + req.params.id + ' NAO confirmado no iFood: ' + confIfood.erro);
        return res.status(confIfood.status === 409 ? 409 : 400).json({ error: 'iFood nao confirmou a entrega: ' + confIfood.erro });
      }
    }

    // Para status que tem guarda anti-duplicidade de notificacao (na_loja/coletado/
    // no_cliente), o UPDATE e feito dentro de uma transacao com SELECT ... FOR UPDATE,
    // travando a linha do pedido. Isso serializa duas requisicoes quase simultaneas
    // para o MESMO pedido (ex: motoboy aperta o botao manual no exato momento em que o
    // ping de GPS automatico tambem detecta a chegada) - a segunda requisicao so
    // prossegue depois que a primeira ja commitou, e enxerga o status JA atualizado.
    // Sem isso, as duas podiam ler o status antigo ao mesmo tempo (antes de qualquer
    // UPDATE terminar) e cada uma achava que era a "primeira" a fazer a transicao,
    // disparando a notificacao por WhatsApp em duplicidade (as vezes ate 3x).
    let r;
    // "Em preparo" tambem passa pela trava: duas abas/aparelhos da loja com o contador automatico (ou clique duplo) mandam
    // o mesmo PUT quase juntos. So a primeira transicao para em_preparo avisa motoboys/grupos/cliente (_preparoRepetido).
    const _travaPreparo = fields.status === 'em_preparo' && !_aceiteNovo && !_desistencia;
    if (['na_loja', 'coletado', 'no_cliente'].includes(fields.status) || _travaPreparo) {
      const lockClient = await pool.connect();
      try {
        await lockClient.query('BEGIN');
        const lockRes = await lockClient.query('SELECT status FROM orders WHERE id=$1 FOR UPDATE', [req.params.id]);
        const statusAntesDoLock = lockRes.rows.length > 0 ? lockRes.rows[0].status : null;
        r = await lockClient.query(`UPDATE orders SET ${sets} WHERE id=$1 RETURNING *`, [req.params.id, ...vals]);
        await lockClient.query('COMMIT');
        // Sobrescreve o status "anterior" (lido antes do UPDATE, fora do lock) pelo valor
        // lido DENTRO do lock atomico, para que a guarda de duplicidade mais abaixo
        // compare contra o status realmente vigente no exato momento do UPDATE.
        if (prevOrderRes.rows[0]) prevOrderRes.rows[0].status = statusAntesDoLock;
      } catch (eLock) {
        try { await lockClient.query('ROLLBACK'); } catch (eRollback) {}
        throw eLock;
      } finally {
        lockClient.release();
      }
    } else {
      // Aceite novo: so grava se o pedido ainda estiver livre (2 aceites ao mesmo tempo: so um vence).
      // Desistencia: so grava se o pedido ainda for do mesmo motoboy (a penalidade vai para ele).
      let condAtomica = '';
      if (_aceiteNovo) condAtomica = " AND motoboy_id IS NULL AND status IN ('" + STATUS_PEDIDO_DISPONIVEL.join("','") + "')";
      else if (_desistencia) condAtomica = " AND motoboy_id = " + (parseInt(_donoAtual) || 0) + " AND status IN ('aceito','na_loja')";
      r = await pool.query(`UPDATE orders SET ${sets} WHERE id=$1${condAtomica} RETURNING *`, [req.params.id, ...vals]);
      if (condAtomica && !r.rows.length) {
        if (_aceiteNovo) { console.log('[ACEITE] Pedido #' + req.params.id + ': aceite do motoboy ' + fields.motoboy_id + ' recusado (outro motoboy aceitou antes).'); return res.status(403).json({ error: MSG_PEDIDO_JA_ACEITO, ja_aceito: true }); }
        return res.status(403).json({ error: MSG_PEDIDO_NAO_E_SEU, nao_e_seu: true });
      }
    }
    const order = r.rows[0];
    const _preparoRepetido = _travaPreparo && prevOrderRes.rows[0] && prevOrderRes.rows[0].status === 'em_preparo';
    if (_preparoRepetido) console.log('[PREPARO] Pedido #' + req.params.id + ': ja estava em preparo, aviso nao reenviado.');
    // Loja cancelou: avisa o cliente no WhatsApp (pedidos em que ele recebeu mensagem do robo da loja)
    if (fields.status === 'cancelado' && prevOrderRes.rows[0] && prevOrderRes.rows[0].status !== 'cancelado' && _cobpix && _cobpix.avisarCancelado) { _cobpix.avisarCancelado(order).catch(function () {}); }
    if (fields.status === 'aceito' && fields.motoboy_id) {
      registrarEventoMotoboyPedido(order.id, fields.motoboy_id, fields.motoboy_name || order.motoboy_name, 'aceito', null);
    }
    try { if (fields.valor_total !== undefined && prevOrderRes.rows.length > 0) { const oldValorTotal = parseFloat(prevOrderRes.rows[0].valor_total) || 0; const newValorTotal = parseFloat(fields.valor_total) || 0; const diffValor = newValorTotal - oldValorTotal; const lojaUserAjuste = order.loja_user || prevOrderRes.rows[0].loja_user; if (diffValor > 0 && lojaUserAjuste) { await pool.query('UPDATE users SET credit = credit - $1 WHERE username=$2', [diffValor, lojaUserAjuste]); const lojaEvResAjuste = await pool.query('SELECT id FROM users WHERE username=$1', [lojaUserAjuste]); if (lojaEvResAjuste.rows.length > 0) { await pool.query('INSERT INTO loja_wallet_events (loja_id, tipo, valor, descricao, order_id) VALUES ($1,$2,$3,$4,$5)', [lojaEvResAjuste.rows[0].id, 'ajuste_pedido', diffValor, 'Ajuste de pedido #' + req.params.id + ' (valor de entrega alterado de R$ ' + oldValorTotal.toFixed(2) + ' para R$ ' + newValorTotal.toFixed(2) + ')', req.params.id]); } } } } catch (eAjustePedido) { console.error('[AJUSTE_PEDIDO] Erro:', eAjustePedido.message); }
    // Notificar motoboys quando loja coloca pedido em preparo
    // Encomenda agendada pra longe: nao avisa os motoboys agora (o lancamento automatico avisa perto da hora)
    const _agendLonge = !!(order.agendado_para && (parseInt(order.launch_at, 10) || 0) - Date.now() > 2 * 3600000);
    if (fields.status === 'em_preparo' && bot && !_preparoRepetido && !_agendLonge) {
      try {
        const motoboys = await pool.query("SELECT id, telegram_id FROM users WHERE role='motoboy' AND online=true AND telegram_id IS NOT NULL AND (blocked IS NOT TRUE) AND (blocked_until IS NULL OR blocked_until <= (EXTRACT(EPOCH FROM NOW()) * 1000)::BIGINT)");
        let lojaNome = _txtPuro(order.loja_name);
        if (!lojaNome && order.loja_user) {
          const lojaRes = await pool.query("SELECT name FROM users WHERE username=$1", [order.loja_user]);
          if (lojaRes.rows.length > 0) lojaNome = lojaRes.rows[0].name;
        }
        lojaNome = lojaNome || order.loja_user;
        const pagLabel = ({dinheiro:'Dinheiro',maquina:'Maquina',pix:'PAG online',pix_direto:'PAG online'}[order.tipo_pagamento] || order.tipo_pagamento || '-');
        const precisaSaldoTg = order.tipo_pagamento === 'dinheiro';
        const saldoNecessarioTg = precisaSaldoTg ? (parseFloat(order.valor_pedido||0) + parseFloat(order.comissao||0)).toFixed(2) : '';
        const linhaSaldoTg = precisaSaldoTg ? `\n\n💰 Precisa cobrar o cliente: Sim\n💳 Saldo necessário para aceitar: R$ ${saldoNecessarioTg}` : '';
        const msgPedido = `🔥 Pedido em Preparo! ⏰ Lançamento automático as ${(() => { try { return new Date(parseInt(order.launch_at)).toLocaleTimeString('pt-BR', {timeZone:'America/Sao_Paulo', hour:'2-digit', minute:'2-digit'}); } catch(e) { return ''; } })()}

Pedido #${order.id} - ${lojaNome}

Distancia: ${order.distancia} km

Pagamento: ${pagLabel}${linhaSaldoTg}

Motoboy ganha: R$ ${parseFloat(order.valor_motoboy).toFixed(2)}

📍 Coleta: ${(() => { try { const ec = typeof order.endereco_coleta === 'string' ? JSON.parse(order.endereco_coleta) : order.endereco_coleta; return [ec.rua && ec.num ? ec.rua + ', ' + ec.num : (ec.rua || ec.num || ''), ec.comp || '', ec.bairro, ec.cidade].filter(Boolean).join(', '); } catch(e) { return String(order.endereco_coleta || ''); } })()}

🏠 Entrega: ${[order.endereco_entrega, order.complemento_entrega, order.bairro_destino].filter(Boolean).join(', ')}${order.tipo_pagamento === 'maquina' ? '\n\n🔄 Retorno à loja: Sim' : ''}`;
        const groupId = process.env.TELEGRAM_GROUP_ID;
        if (groupId) bot.sendMessage(groupId, msgPedido).catch(() => {});
        motoboys.rows.forEach(mb => bot.sendMessage(mb.telegram_id, msgPedido).catch(() => {}));
      } catch(eBotPrep) { console.error('[BOT] Erro notif em_preparo:', eBotPrep.message); }
    // Notificar cliente via WhatsApp que pedido esta em preparo
    try {
      const botUrlPrep = process.env.BOT_URL;
      const botSecretPrep = process.env.BOT_SECRET;
    } catch(eBotCliente) { console.error('[BOT] Erro geral WhatsApp em_preparo:', eBotCliente.message); }
        // Notificar grupo WhatsApp quando em preparo
        try {
          const botUrlGroup = process.env.BOT_URL;
          const botSecretGroup = process.env.BOT_SECRET;
          if (botUrlGroup && botSecretGroup) {
            let lojaNomeGroup = _txtPuro(order.loja_name || order.loja_user);
            const pagLabelGroup = ({dinheiro:'Dinheiro',maquina:'Maquina',pix:'PAG online',pix_direto:'PAG online'}[order.tipo_pagamento] || order.tipo_pagamento || '-');
            const precisaSaldoGrp = order.tipo_pagamento === 'dinheiro';
            const saldoNecessarioGrp = precisaSaldoGrp ? (parseFloat(order.valor_pedido||0) + parseFloat(order.comissao||0)).toFixed(2) : '';
            const linhaSaldoGrp = precisaSaldoGrp ? ('\n\n💰 Precisa cobrar o cliente: Sim\n💳 Saldo necessário para aceitar: R$ ' + saldoNecessarioGrp) : '';
            const msgGroup = '🔥 Pedido em Preparo! ⏰ Lançamento automático às ' + (function(){ try { return new Date(parseInt(order.launch_at)).toLocaleTimeString('pt-BR', {timeZone:'America/Sao_Paulo', hour:'2-digit', minute:'2-digit'}); } catch(e){ return ''; } })() + '\n' +
              '\uD83D\uDCE6 Pedido #' + order.id + ' \u2014 ' + lojaNomeGroup + '\n' +
              '\uD83D\uDCCD Coleta: ' + _bairroColeta(order) + '\n' +
              '\uD83C\uDFE0 Entrega: ' + (order.bairro_destino || '') +
              _linhaRetornoWpp(order);
            axios.post(botUrlGroup + '/api/send-group-message',
              { message: msgGroup },
              { headers: { 'x-bot-secret': botSecretGroup } }
            ).catch(e => console.error('[BOT] Erro msg grupo em_preparo:', e.message));
            // Grupo secundario: "Pedido em Preparo" com o horario previsto de lancamento (so quando ha horario no futuro)
            const lancPrev = parseInt(order.launch_at) || 0;
            if (_PREPARO_NO_GRUPO2 && lancPrev > Date.now() && _grupo2Permitido(order)) {
              const horaPrev = new Date(lancPrev).toLocaleTimeString('pt-BR', { timeZone: 'America/Sao_Paulo', hour: '2-digit', minute: '2-digit' });
              axios.post(botUrlGroup + '/api/send-group-message',
                { message: _msgPreparoSecundario(order, lojaNomeGroup, horaPrev), grupo: 'secundario' },
                { headers: { 'x-bot-secret': botSecretGroup } }
              ).catch(e => console.error('[BOT] Erro msg grupo2 em_preparo:', e.message));
            }
          }
        } catch(eGroupPrep) { console.error('[BOT] Erro geral grupo em_preparo:', eGroupPrep.message); }


      // BOT LOJA: envia confirmaÃ§Ã£o de pedido para o cliente
      try {
        const lojaBotUrl = 'https://flashdrop-loja-bot-production.up.railway.app';
        const lojaBotSecret = 'flashdrop-loja-bot-secret';
        // Busca dados da loja (telefone do cliente e dados do pedido)
        const clientePhone = order.telefone_cliente;
        if (clientePhone) {
          // Busca a loja_user para verificar o nÃºmero registrado
            const endereco = _enderecoCliente(order);
            const msgPrep = '📋 Pedido confirmado! #' + order.id + '\n\n' +
              'Seu pedido foi recebido com sucesso e já está em preparação. 🧑‍🍳🍔\n\n' +
              '📍 Endereço de entrega: ' + endereco + '\n' +
              '💰 Forma de pagamento: ' + _nomePagamento(order.tipo_pagamento) + '\n' + '⏱️ Tempo estimado de preparo: 40 a 90 minutos' + '\n\n' + _avisoComprovante(order) +
              '⏳ Agora é só aguardar, em breve seu pedido ficará pronto para envio! 🎉';
            axios.post(lojaBotUrl + '/api/send-message',
              { lojaId: String(order.loja_user), phone: clientePhone, message: msgPrep },
              { headers: { 'x-bot-secret': lojaBotSecret } }
            ).catch(e => console.error('[LOJA BOT] Erro em_preparo cliente:', e.message));
          }
      } catch(eLojaBotPrep) { console.error('[LOJA BOT] Erro geral em_preparo:', eLojaBotPrep.message); }    }
    // Premium Cobranca Pix no WhatsApp: pedido do cardapio no "💸 PIX" -> robo da loja manda valor + copia e cola + QR (cobranca_pix.js)
    if (fields.status === 'em_preparo' && !_preparoRepetido && _cobpix) { _cobpix.aoPreparar(order).catch(function () {}); }
    if (fields.launch_at !== undefined && fields.status === undefined && bot) { try { const motoboysHT = await pool.query("SELECT telegram_id FROM users WHERE role='motoboy' AND online=true AND telegram_id IS NOT NULL AND (blocked IS NOT TRUE) AND (blocked_until IS NULL OR blocked_until <= (EXTRACT(EPOCH FROM NOW()) * 1000)::BIGINT)"); let lojaNomeHT = _txtPuro(order.loja_name || order.loja_user); const horaNovaHT = new Date(parseInt(order.launch_at)).toLocaleTimeString('pt-BR', {timeZone:'America/Sao_Paulo', hour:'2-digit', minute:'2-digit'}); const msgHorarioHT = `🔄 Horario Atualizado! Pedido #${order.id} - ${lojaNomeHT} - Novo lançamento automático: ${horaNovaHT}`; const groupIdHT = process.env.TELEGRAM_GROUP_ID; if (groupIdHT) bot.sendMessage(groupIdHT, msgHorarioHT).catch(() => {}); motoboysHT.rows.forEach(mb => bot.sendMessage(mb.telegram_id, msgHorarioHT).catch(() => {})); } catch(eHorarioBot) { console.error('[HORARIO] Erro:', eHorarioBot.message); } }  if (fields.launch_at !== undefined && fields.status === undefined) { try { const botUrlHT = process.env.BOT_URL; const botSecretHT = process.env.BOT_SECRET; if (botUrlHT && botSecretHT) { let lojaNomeHTW = _txtPuro(order.loja_name || order.loja_user); const horaNovaHTW = new Date(parseInt(order.launch_at)).toLocaleTimeString('pt-BR', {timeZone:'America/Sao_Paulo', hour:'2-digit', minute:'2-digit'}); const msgHorarioHTW = `🔄 Horario Atualizado! Pedido #${order.id} - ${lojaNomeHTW} - Novo lançamento automático: ${horaNovaHTW}`; axios.post(botUrlHT + '/api/send-group-message', { message: msgHorarioHTW, mentionAll: process.env.GRUPO_MARCAR_TODOS === '1' }, { headers: { 'x-bot-secret': botSecretHT } }).catch(e => console.error('[BOT] Erro msg grupo horario:', e.message)); if (_grupo2Permitido(order)) axios.post(botUrlHT + '/api/send-group-message', { message: msgHorarioHTW, grupo: 'secundario' }, { headers: { 'x-bot-secret': botSecretHT } }).catch(e => console.error('[BOT] Erro msg grupo2 horario:', e.message)); } } catch(eHorarioBotW) { console.error('[HORARIO] Erro WhatsApp:', eHorarioBotW.message); } }if (fields.status === 'entregue' && prevOrderRes.rows[0] && prevOrderRes.rows[0].status === 'entregue') { return res.json(order); }
    // Mesma protecao contra reprocessamento duplicado (e reenvio de notificacao ao
    // cliente/loja) quando o mesmo status chega mais de uma vez para o pedido - por
    // exemplo, o motoboy aperta "Cheguei no Cliente" manualmente quase ao mesmo tempo
    // em que o ping de localizacao automatico (verificarChegadaAutomatica) tambem
    // detecta a chegada e dispara a mesma transicao de status.
    if (fields.status === 'na_loja' && prevOrderRes.rows[0] && prevOrderRes.rows[0].status === 'na_loja') { return res.json(order); }
    if (fields.status === 'coletado' && prevOrderRes.rows[0] && prevOrderRes.rows[0].status === 'coletado') { return res.json(order); }
    if (fields.status === 'no_cliente' && prevOrderRes.rows[0] && prevOrderRes.rows[0].status === 'no_cliente') { return res.json(order); }
    if (_rota) await _rota.depoisDoPut(req, order, fields);

    // Chegada agrupada: o motoboy chegou na loja (automatico ou manual) -> marca tambem os outros
    // pedidos ativos dele na MESMA loja que ainda estao 'aceito' sem chegada. Roda em segundo plano.
    if (fields.status === 'na_loja' && !_chegadaAgrupada && order && order.motoboy_id && order.loja_user) {
      marcarChegadaPedidosMesmaLoja(order.motoboy_id, order.loja_user, order.id, fields.chegada_loja_auto === true);
    }

    // Inatividade de clientes: pedido entregue reinicia o contador do cliente (mesmo celular) nesta loja
    if (fields.status === 'entregue' && !req._rotaSemAvisoCliente && order.loja_user && String(order.telefone_cliente || '').replace(/\D/g, '')) {
      try { await pool.query("UPDATE clientes_loja SET contador_desde=$1 WHERE loja_id IN (SELECT id FROM users WHERE username=$2) AND regexp_replace(celular,'[^0-9]','','g')=regexp_replace($3,'[^0-9]','','g')", [Date.now(), order.loja_user, order.telefone_cliente]); } catch(eCliInat) { console.error('[CLIENTE_INATIVIDADE] Erro:', eCliInat.message); }
    }

    if (order && fields.status === 'entregue') (async () => { // cliente ganha o cashback da loja e o prêmio da campanha (avisos pelo robô)
      try {
        const ganhou = _cashback ? await _cashback.creditar(order) : 0;
        if (ganhou > 0 && _atend && _atend.enviarAviso) {
          const lj = (await pool.query('SELECT name FROM users WHERE username=$1', [order.loja_user])).rows[0] || {};
          await _atend.enviarAviso(order.loja_user, order.telefone_cliente, '💰 Você ganhou *R$ ' + ganhou.toFixed(2).replace('.', ',') + ' de cashback* na *' + (lj.name || 'loja') + '* pra usar no próximo pedido. Obrigado pela compra! 😊');
        }
        if (_campanhas) await _campanhas.premiar(order);
      } catch (eCb) { console.error('[CASHBACK/CAMPANHA]', eCb.message); }
    })();
    if (_cashback && order && (fields.status === 'cancelado' || fields.status === 'retornado')) _cashback.estornar(order); // devolve cashback usado
    if (fields.status === 'entregue' && order.loja_user) {
      try { await pool.query('UPDATE users SET loja_total_entregues = loja_total_entregues + 1 WHERE username=$1', [order.loja_user]); } catch(eContadorEntregues) { console.error('[CONTADOR_ENTREGUES] Erro:', eContadorEntregues.message); } if (fields.status === 'entregue' && order.loja_user) { try { const lojaEmpRes = await pool.query('SELECT id FROM users WHERE username=$1', [order.loja_user]); if (lojaEmpRes.rows.length > 0) { const lojaIdEmp = lojaEmpRes.rows[0].id; if (await _descontoEmprestimoPermitido(order)) await _parcelaEmprestimoEntrega(lojaIdEmp, order); } } catch(eEmprestimoParcela) { console.error('[EMPRESTIMO_PARCELA] Erro:', eEmprestimoParcela.message); } }
    }

    if (fields.status === 'entregue' && order.motoboy_id) { try { await pool.query('UPDATE users SET motoboy_total_entregas = motoboy_total_entregas + 1, motoboy_total_valor = motoboy_total_valor + $1, motoboy_total_km = motoboy_total_km + $2, motoboy_ultima_entrega_at = $3 WHERE id=$4', [parseFloat(order.valor_motoboy)||0, parseFloat(order.distancia)||0, Date.now(), order.motoboy_id]); } catch(eContadorMotoboy) { console.error('[CONTADOR_MOTOBOY] Erro:', eContadorMotoboy.message); } } // Cancelamento pelo motoboy: bloquear por 10 minutos
    if (_desistencia && fields.status === 'pendente' && fields.motoboy_id === null && prevMotoboyId && String(prevMotoboyId) === String(_donoAtual)) {
      // Penalidade progressiva (10min / 30min / 1h / 6h / 24h pela contagem do dia)
      let penCancel = null;
      try { penCancel = await aplicarPenalidadeMotoboy(prevMotoboyId, 'Você desistiu de um pedido.'); } catch (ePenCancel) { console.error('[PENALIDADE] Erro desistencia:', ePenCancel.message); }
      registrarEventoMotoboyPedido(order.id, prevMotoboyId, prevMotoboyName, 'cancelado', 'Motoboy cancelou o pedido (' + (_descPenalidade(penCancel) || 'penalidade') + ')');
    }

    // Penalizado com pedido ativo ficou online so para terminar: ao finalizar o ultimo pedido
    // ativo, se a penalidade ainda estiver valendo, fica offline.
    if (['entregue', 'retornado', 'cancelado'].includes(fields.status) && order && order.motoboy_id) {
      try {
        const penFimRes = await pool.query('SELECT blocked_until, online FROM users WHERE id=$1', [order.motoboy_id]);
        if (penFimRes.rows.length > 0 && penFimRes.rows[0].online === true && _penalidadeVigente(penFimRes.rows[0].blocked_until) && !(await _motoboyTemPedidoAtivo(order.motoboy_id))) {
          await pool.query('UPDATE users SET online=false, online_since=NULL WHERE id=$1', [order.motoboy_id]);
        }
      } catch (ePenFim) { console.error('[PENALIDADE] Erro offline apos finalizar:', ePenFim.message); }
    }

    // Estorno para a loja quando loja cancela o pedido (nao-dinheiro e nao-entregue)
    if (fields.status === 'cancelado') {
      try {
        const fullOrderRes = await pool.query('SELECT * FROM orders WHERE id=$1', [req.params.id]);
        if (fullOrderRes.rows.length > 0) {
          const ord = fullOrderRes.rows[0];
          const isDinheiro = ord.tipo_pagamento === 'dinheiro';
          const jaEntregue = ord.status === 'entregue';
          // Pedidos vindos do cardapio virtual só debitam a loja quando ela ACEITA
          // (ver 'debito_cardapio' no painel). Se a loja recusou antes de aceitar,
          // plataforma continua 'cardapio' e nada foi descontado - nao deve gerar estorno.
          const naoFoiDebitadoAinda = ord.plataforma === 'cardapio';
          if (!isDinheiro && !jaEntregue && !naoFoiDebitadoAinda && ord.loja_user) {
            const valorTotal = parseFloat(ord.valor_total) || 0;
            if (valorTotal > 0) {
              await pool.query('UPDATE users SET credit = credit + $1 WHERE username=$2', [valorTotal, ord.loja_user]);
              const lojaEvRes = await pool.query('SELECT id FROM users WHERE username=$1', [ord.loja_user]);
              if (lojaEvRes.rows.length > 0) {
                await pool.query(
                  'INSERT INTO loja_wallet_events (loja_id, tipo, valor, descricao, order_id) VALUES ($1,$2,$3,$4,$5)',
                  [lojaEvRes.rows[0].id, 'estorno', valorTotal, 'Estorno pedido #' + req.params.id + ' (cancelado pela loja)', req.params.id]
                );
              }
            }
          }
        }
      } catch(eEstorno) { console.error('[ESTORNO] Erro ao estornar cancelamento:', eEstorno.message); } if (fields.status === 'cancelado' && fields.cancelado_por === 'loja') { try { const fullOrderRes2 = await pool.query('SELECT * FROM orders WHERE id=$1', [req.params.id]); if (fullOrderRes2.rows.length > 0) { const ord2 = fullOrderRes2.rows[0]; if (ord2.loja_user) { const setRes = await pool.query('SELECT taxa_cancelamento FROM settings WHERE id=1'); const taxaCanc = parseFloat(setRes.rows[0] && setRes.rows[0].taxa_cancelamento) || 0; if (taxaCanc > 0) { await pool.query('UPDATE users SET credit = credit - $1 WHERE username=$2', [taxaCanc, ord2.loja_user]); const lojaEvRes2 = await pool.query('SELECT id FROM users WHERE username=$1', [ord2.loja_user]); if (lojaEvRes2.rows.length > 0) { await pool.query('INSERT INTO loja_wallet_events (loja_id, tipo, valor, descricao, order_id) VALUES ($1,$2,$3,$4,$5)', [lojaEvRes2.rows[0].id, 'taxa_cancelamento', taxaCanc, 'Taxa de cancelamento - pedido #' + req.params.id + ' (cobrada pelo uso de dados e recursos do sistema neste cancelamento)', req.params.id]); } } } } } catch(eTaxaCanc) { console.error('[TAXA_CANCELAMENTO] Erro:', eTaxaCanc.message); } } try { const botUrlGC = process.env.BOT_URL; const botSecretGC = process.env.BOT_SECRET; if (botUrlGC && botSecretGC) { const lojaNomeGC = _txtPuro(order.loja_name || order.loja_user); const msgGC = '\u274c Pedido Cancelado!\nPedido #' + order.id + ' - ' + lojaNomeGC + '\nEste pedido foi cancelado. Motoboys nao precisam mais aguardar por ele.'; if (order.grupo1_avisado) axios.post(botUrlGC + '/api/send-group-message', { message: msgGC }, { headers: { 'x-bot-secret': botSecretGC } }).catch(e => console.error('[BOT] Erro grupo cancelado:', e.message)); if (order.grupo2_avisado && _grupo2Permitido(order)) axios.post(botUrlGC + '/api/send-group-message', { message: msgGC, grupo: 'secundario' }, { headers: { 'x-bot-secret': botSecretGC } }).catch(e => console.error('[BOT] Erro grupo2 cancelado:', e.message)); } } catch(eGroupCancel) { console.error('[BOT] Erro geral grupo cancelado:', eGroupCancel.message); }
    }

    if (fields.status === 'entregue' && order.motoboy_id) {
      // ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ
      const valorMotoboy = parseFloat(order.valor_motoboy) || 0;
      const valorPedido = parseFloat(order.valor_pedido) || 0;
      const comissao = parseFloat(order.comissao) || 0;
      const isDinheiro = order.tipo_pagamento === 'dinheiro';

      if (isDinheiro) {
        // Pedido dinheiro: motoboy cobrou do cliente
        // Debita valor_pedido (dinheiro da loja que ficou com motoboy) + comissao
        const debitoDinheiro = valorPedido + comissao;
        if (debitoDinheiro > 0) {
          await pool.query('UPDATE users SET balance = balance - $1 WHERE id=$2', [debitoDinheiro, order.motoboy_id]);
                // Evento: motoboy cobrou do cliente em dinheiro (valor vai ser debitado do saldo)
                try { await pool.query('INSERT INTO motoboy_wallet_events (motoboy_id, tipo, valor, descricao, order_id) VALUES ($1,$2,$3,$4,$5)', [order.motoboy_id, 'cobranca_cliente', debitoDinheiro, 'Corrida #' + req.params.id + ' - dinheiro cobrado do cliente (debito)', req.params.id]); } catch(eWev1) {}
        }
        // Loja recebe valor_pedido de volta (motoboy vai repassar)
        if (valorPedido > 0) {
          await pool.query("UPDATE users SET credit = credit + $1 WHERE username=$2", [valorPedido, order.loja_user]);
              // ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ REGISTRAR EVENTO DE SALDO DA LOJA (dinheiro entregue) ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ
              if (valorPedido > 0) {
                try {
                  const lojaUserRes = await pool.query('SELECT id FROM users WHERE username=$1', [order.loja_user]);
                  if (lojaUserRes.rows.length > 0) {
                    await pool.query(
                      'INSERT INTO loja_wallet_events (loja_id, tipo, valor, descricao, order_id) VALUES ($1,$2,$3,$4,$5)',
                      [lojaUserRes.rows[0].id, 'recebimento_dinheiro', valorPedido, 'Recebimento pedido #' + req.params.id + ' (dinheiro entregue)', req.params.id]
                    );
                  }
                } catch(eLwe) {}
              }
        }
      } else if (order.tipo_pagamento === 'cartao_aproximacao') {
        // Cartao aprox: motoboy recebe valor_motoboy normal da corrida (loja pagou a corrida)
        // Alem disso: (X+Y) - P% credita loja e debita motoboy (repasse do produto cobrado do cliente)
        if (valorMotoboy > 0) {
          await pool.query('UPDATE users SET balance = balance + $1 WHERE id=$2', [valorMotoboy, order.motoboy_id]);
          try { await pool.query('INSERT INTO motoboy_wallet_events (motoboy_id, tipo, valor, descricao, order_id) VALUES ($1,$2,$3,$4,$5)',
            [order.motoboy_id, 'corrida', valorMotoboy, 'Ganho corrida #' + req.params.id + ' (cartao aprox)', req.params.id]); } catch(eMwCa) {}
        }
        // Calcular repasse do produto: (X+Y) - P%
        try {
          const cfgAproxRes = await pool.query('SELECT perc_cartao_aprox FROM settings WHERE id=1');
          const percAprox = parseFloat(cfgAproxRes.rows[0]?.perc_cartao_aprox) || 5.00;
          const X = valorPedido; // valor do produto informado no campo
          const Y = parseFloat(order.valor_total) || 0; // taxa de entrega
          const valorFinalAprox = Math.round(((X + Y) * (1 - percAprox / 100)) * 100) / 100;
          if (valorFinalAprox > 0) {
            // Creditar loja: recebe o valor cobrado do cliente menos a porcentagem
            await pool.query('UPDATE users SET credit = credit + $1 WHERE username=$2', [valorFinalAprox, order.loja_user]);
            try {
              const lojaResAprox = await pool.query('SELECT id FROM users WHERE username=$1', [order.loja_user]);
              if (lojaResAprox.rows.length > 0) {
                await pool.query('INSERT INTO loja_wallet_events (loja_id, tipo, valor, descricao, order_id) VALUES ($1,$2,$3,$4,$5)',
                  [lojaResAprox.rows[0].id, 'cartao_aproximacao', valorFinalAprox, 'Recebimento pedido #' + req.params.id + ' - produto cobrado do cliente (cartao aprox, ' + percAprox + '% desc)', req.params.id]);
              }
            } catch(eLweAprox) {}
            // Debitar motoboy: cobrou do cliente, repassa ao sistema
            if (order.motoboy_id) {
              await pool.query('UPDATE users SET balance = balance - $1 WHERE id=$2', [valorFinalAprox, order.motoboy_id]);
              try { await pool.query('INSERT INTO motoboy_wallet_events (motoboy_id, tipo, valor, descricao, order_id) VALUES ($1,$2,$3,$4,$5)',
                [order.motoboy_id, 'debito_cartao_aprox', valorFinalAprox, 'Repasse produto corrida #' + req.params.id + ' (cartao aprox, ' + percAprox + '%)', req.params.id]); } catch(eMwAprox) {}
            }
          }
        } catch(eAprox) { console.error('[CARTAO_APROX] Erro repasse:', eAprox.message); }
      } else {
        // PIX ou Maquina: motoboy recebe valor_motoboy
        if (valorMotoboy > 0) {
          await pool.query('UPDATE users SET balance = balance + $1 WHERE id=$2', [valorMotoboy, order.motoboy_id]);
              await pool.query(
                'INSERT INTO motoboy_wallet_events (motoboy_id, tipo, valor, descricao, order_id) VALUES ($1,$2,$3,$4,$5)',
                [order.motoboy_id, 'corrida', valorMotoboy, 'Ganho corrida #' + req.params.id, req.params.id]
              );
        }
      }

      // ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ CAIXA DA PLATAFORMA: creditar comissÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ£o ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ
      if (comissao > 0) {
        try {
          await pool.query(
            `UPDATE platform_wallet SET balance = balance + $1, total_ganho = total_ganho + $1, updated_at=NOW() WHERE id=1`,
            [comissao]
          );
          await pool.query(
            `INSERT INTO platform_events (tipo, valor, descricao, order_id) VALUES ('comissao', $1, $2, $3)`,
            [comissao, 'Comissão pedido #' + req.params.id + ' (' + (order.loja_name || order.loja_user) + ')', req.params.id]
          );
        } catch(ePw) { console.error('Platform wallet error:', ePw.message); }
      }

      // ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ TAXA CHUVA/NOTURNA ao entregar: debitar da caixa da plataforma e creditar motoboy ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ
      try {
        const tc_chuva = parseFloat(order.taxa_extra_chuva || 0);
        const tc_noturna = parseFloat(order.taxa_extra_noturna || 0);
        const total_extra = tc_chuva + tc_noturna;
        if (false && total_extra > 0) { /* desabilitado: taxa chuva/noturna ja embutida no valor_total/comissao desde a criacao do pedido - repasse extra duplicava o valor e causava perda de comissao do admin */
          const fromAdmin = (order.chuva_desconto_de || 'admin') === 'admin';
          if (fromAdmin && tc_chuva > 0) {
            await pool.query(`UPDATE platform_wallet SET balance = balance - $1, total_sacado = total_sacado + $1, updated_at=NOW() WHERE id=1`, [tc_chuva]);
            await pool.query(`INSERT INTO platform_events (tipo, valor, descricao, order_id) VALUES ('taxa_chuva_admin', $1, $2, $3)`, [tc_chuva, 'Taxa chuva repassada ao motoboy pedido #' + req.params.id, req.params.id]);
          }
          if (tc_noturna > 0) {
            await pool.query(`UPDATE platform_wallet SET balance = balance - $1, total_sacado = total_sacado + $1, updated_at=NOW() WHERE id=1`, [tc_noturna]);
            await pool.query(`INSERT INTO platform_events (tipo, valor, descricao, order_id) VALUES ('taxa_noturna', $1, $2, $3)`, [tc_noturna, 'Taxa noturna repassada ao motoboy pedido #' + req.params.id, req.params.id]);
          }
          // Para pedidos em dinheiro: creditar taxa no saldo do motoboy (pois valor_motoboy nao gera balance direto)
          if (order.tipo_pagamento === 'dinheiro') {
            await pool.query('UPDATE users SET balance = balance + $1 WHERE id=$2', [total_extra, order.motoboy_id]);
          }
          await pool.query('INSERT INTO motoboy_wallet_events (motoboy_id, tipo, valor, descricao, order_id) VALUES ($1,$2,$3,$4,$5)', [order.motoboy_id, 'taxa_extra', total_extra, 'Taxa chuva/noturna corrida #' + req.params.id, req.params.id]);
        }
      } catch(eTaxa2) { console.error('[TAXA] Erro ao processar taxa entrega:', eTaxa2.message); } if (isDinheiro && order.loja_user) { try { const balAtualRes = await pool.query('SELECT balance FROM users WHERE id=$1', [order.motoboy_id]); const balAtual = balAtualRes.rows.length ? (parseFloat(balAtualRes.rows[0].balance) || 0) : 0; if (balAtual < 0) { const credRes = await pool.query('SELECT limite, COALESCE(devido,0) as devido FROM loja_motoboy_credito WHERE loja_user=$1 AND motoboy_id=$2', [order.loja_user, order.motoboy_id]); if (credRes.rows.length > 0) { const limiteCred = parseFloat(credRes.rows[0].limite) || 0; const devidoAtual = parseFloat(credRes.rows[0].devido) || 0; const disponivelCred = Math.max(0, Math.round((limiteCred - devidoAtual) * 100) / 100); const cobrir = Math.min(Math.abs(balAtual), disponivelCred); if (cobrir > 0) { await pool.query('UPDATE users SET balance = balance + $1 WHERE id=$2', [cobrir, order.motoboy_id]); await pool.query('UPDATE loja_motoboy_credito SET devido = devido + $1, updated_at = NOW() WHERE loja_user=$2 AND motoboy_id=$3', [cobrir, order.loja_user, order.motoboy_id]); try { await pool.query('INSERT INTO loja_motoboy_credito_eventos (loja_user, motoboy_id, valor, descricao, order_id) VALUES ($1,$2,$3,$4,$5)', [order.loja_user, order.motoboy_id, cobrir, 'Cobertura de saldo negativo via credito da loja - pedido #' + req.params.id, req.params.id]); } catch(eCredEv) {} } } } } catch(eCredCobertura) { console.error('[CREDITO_LOJA_MOTOBOY] Erro ao cobrir saldo negativo:', eCredCobertura.message); } }
      // ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ PROMOÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂES: contabilizar entrega do motoboy ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ
      try {
        if (order.motoboy_id && !order.rota_id) await _promoContarEntrega(order.motoboy_id, req.params.id);
        // Rota iFood: para promocoes/metas a rota conta como UMA entrega por motoboy, quando a rota inteira termina
        if (order.rota_id && fields.status === 'entregue') await _premiacaoRota(order.rota_id);
      } catch(ePromo) { console.error('[PROMO] Erro promocao:', ePromo.message); } try { const bpeRes = await pool.query('SELECT bonus_por_entrega, bonus_por_entrega_tipo FROM users WHERE id=$1', [order.motoboy_id]); const bpeRaw = parseFloat(bpeRes.rows[0] && bpeRes.rows[0].bonus_por_entrega) || 0; const bpeTipo = bpeRes.rows[0] && bpeRes.rows[0].bonus_por_entrega_tipo; const bpe = (bpeTipo === 'percentual') ? (valorMotoboy * bpeRaw / 100) : bpeRaw; if (bpe > 0) { await pool.query('UPDATE users SET balance = balance + $1 WHERE id=$2', [bpe, order.motoboy_id]); await pool.query('INSERT INTO motoboy_wallet_events (motoboy_id, tipo, valor, descricao, order_id) VALUES ($1,$2,$3,$4,$5)', [order.motoboy_id, 'bonus_entrega', bpe, 'Bonus por entrega #' + req.params.id, req.params.id]); await pool.query('UPDATE platform_wallet SET balance = balance - $1, total_sacado = total_sacado + $1, updated_at=NOW() WHERE id=1', [bpe]); await pool.query("INSERT INTO platform_events (tipo, valor, descricao, order_id) VALUES ('bonus_entrega', $1, $2, $3)", [bpe, 'Bonus por entrega - motoboy id ' + order.motoboy_id, req.params.id]); } } catch(eBonusEntrega) { console.error('[BONUS_ENTREGA] Erro:', eBonusEntrega.message); } try { await abaterDevidoAutomatico(order.motoboy_id); } catch(eAbateCall) { console.error('[ABATE_DEVIDO_AUTO] Erro ao chamar:', eAbateCall.message); }
      // ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ
      // ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ
    }

      // ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ COMISSÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂO DE INDICAÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂO POR PEDIDO (automÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¡tico) ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ
      try {
        const refCfg = await pool.query('SELECT * FROM referral_settings WHERE id=1');
        const refSettings = refCfg.rows[0];
        if (refSettings && refSettings.ativo && fields.status === 'entregue') {
          const ord = order; // jÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¡ disponÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ­vel do UPDATE acima
          const now = new Date();

          // 1) ComissÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ£o por indicaÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ§ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ£o de LOJA (por pedido entregue)
          if (ord.loja_user) {
            const lojaUser = await pool.query('SELECT * FROM users WHERE username=$1', [ord.loja_user]);
            if (lojaUser.rows.length > 0) {
              const loja = lojaUser.rows[0];
              const lojaRef = await pool.query(
                `SELECT r.*, rs.comissao_por_pedido_loja, rs.comissao_tipo_loja, rs.comissao_percentual_loja FROM referrals r
                 JOIN referral_settings rs ON rs.id=1
                 WHERE r.referred_id=$1 AND r.referred_role='loja'
                   AND r.status_ref='ativo'
                   AND (r.data_fim IS NULL OR r.data_fim > NOW())`, [loja.id]);
              if (lojaRef.rows.length > 0) {
                const ref = lojaRef.rows[0];
                // Se esta indicacao tem comissao personalizada (comissao_tipo_custom
                // preenchido), ela substitui totalmente a regra geral so para este
                // indicado. Sem personalizacao (NULL), usa a regra geral normalmente.
                const tipoEfetivo = ref.comissao_tipo_custom || ref.comissao_tipo_loja;
                const percEfetivo = ref.comissao_tipo_custom ? ref.comissao_percentual_custom : ref.comissao_percentual_loja;
                const valorFixoEfetivo = ref.comissao_tipo_custom ? ref.comissao_valor_custom : ref.comissao_por_pedido_loja;
                const comLoja = tipoEfetivo === 'percentual'
                  ? Math.round((parseFloat(ord.valor_motoboy || 0) * parseFloat(percEfetivo || 0) / 100) * 100) / 100
                  : parseFloat(valorFixoEfetivo || 0);
                if (comLoja > 0) {
                  await pool.query('UPDATE users SET balance = balance + $1 WHERE id=$2', [comLoja, ref.referrer_id]);
                  await pool.query(`UPDATE platform_wallet SET balance = balance - $1, total_sacado = total_sacado + $1, updated_at=NOW() WHERE id=1`, [comLoja]);
                  await pool.query(
                    `INSERT INTO referral_earnings (referrer_id, referred_id, order_id, valor, tipo)
                     VALUES ($1,$2,$3,$4,'comissao_pedido_loja')`,
                    [ref.referrer_id, loja.id, req.params.id, comLoja]);
                  await pool.query(
                    `UPDATE referrals SET total_pedidos_validos = total_pedidos_validos + 1,
                       total_ganho = total_ganho + $1 WHERE id=$2`, [comLoja, ref.id]);
                  console.log('[REFERRAL] Comissao loja paga: R$' + comLoja + ' ao indicador id=' + ref.referrer_id);
                  await pool.query(
                    'INSERT INTO motoboy_wallet_events (motoboy_id, tipo, valor, descricao, order_id) VALUES ($1,$2,$3,$4,$5)',
                    [ref.referrer_id, 'comissao_indicacao_loja', comLoja, 'Comissao indicacao loja ' + loja.name + ' pedido #' + req.params.id, req.params.id]);
                  await pool.query(
                    `INSERT INTO platform_events (tipo, valor, descricao, order_id) VALUES ('indicacao_loja', $1, $2, $3)`,
                    [comLoja, 'Indicacao loja: ' + loja.name + ' -> motoboy id ' + ref.referrer_id, req.params.id]);
                }
              }
            }
          }

          // 2) Contabilizar pedido do MOTOBOY e pagar bÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ´nus se atingiu meta
          if (ord.motoboy_id && !ord.rota_id) await _indicacaoMotoboyContar(ord.motoboy_id, req.params.id); // rota iFood: conta 1 por rota (_premiacaoRota)
        }
      } catch(eRef) { console.error('[REFERRAL] Erro na comissao de indicacao:', eRef.message); }

    if (fields.status === 'retornado') {
      await pool.query("UPDATE orders SET t_retornado=NOW() WHERE id=$1", [req.params.id]);
    }


    // Notificar cliente via WhatsApp quando motoboy aceita o pedido
  if (fields.status === 'aceito') {
    try {
      const botUrlAceito = process.env.BOT_URL;
      const botSecretAceito = process.env.BOT_SECRET;
    } catch(eBotAceito) { console.error('[BOT] Erro geral WhatsApp aceito:', eBotAceito.message); }
  }
  // Notificar quem esta na coleta (entrega avulsa/direta) que um motoboy aceitou, com nome e telefone dele
  if (fields.status === 'aceito' && order.telefone_coleta && fields.motoboy_id) {
    try {
      const botUrlColAceito = process.env.BOT_URL;
      const botSecretColAceito = process.env.BOT_SECRET;
      if (botUrlColAceito && botSecretColAceito) {
        const mbColRes = await pool.query('SELECT phone FROM users WHERE id=$1', [fields.motoboy_id]);
        const mbColPhone = mbColRes.rows.length > 0 ? mbColRes.rows[0].phone : null;
        const mbColNome = fields.motoboy_name || order.motoboy_name || 'Motoboy';
        const msgColAceito = '🛵 Motoboy a caminho da coleta!\n\n' +
          'Pedido #' + order.id + '\n' +
          'Motoboy: ' + mbColNome + (mbColPhone ? ('\n📞 Telefone: ' + mbColPhone) : '') + '\n\n' +
          'Ele esta indo ate o endereco de coleta buscar a encomenda.';
        _avisoSistema(order.id, 'motoboy_a_caminho_coleta', order.telefone_coleta, msgColAceito);
      }
    } catch(eBotColAceito) { console.error('[BOT] Erro geral WhatsApp coleta aceito:', eBotColAceito.message); }
  }
  // Notificar motoboy via WhatsApp quando aceita pedido cartao_aproximacao
  if (fields.status === 'aceito' && order.tipo_pagamento === 'cartao_aproximacao' && fields.motoboy_id) {
    try {
      const botUrlAproxMb = process.env.BOT_URL;
      const botSecretAproxMb = process.env.BOT_SECRET;
      if (botUrlAproxMb && botSecretAproxMb) {
        const mbPhoneRes = await pool.query('SELECT phone FROM users WHERE id=$1', [fields.motoboy_id]);
        const mbPhone = mbPhoneRes.rows.length > 0 ? mbPhoneRes.rows[0].phone : null;
        if (mbPhone) {
          const valorProd = parseFloat(order.valor_pedido || 0);
          const valorEntrega = parseFloat(order.valor_total || 0);
          const totalCobrarCliente = valorProd + valorEntrega;
          const msgAproxMb = '\uD83D\uDCB3 Aten\u00e7\u00e3o!\n\nEste pedido foi aceito com pagamento via cart\u00e3o de cr\u00e9dito.\n\nPara concluir a entrega, voc\u00ea precisa possuir uma forma de cobran\u00e7a por cart\u00e3o, utilizando sua pr\u00f3pria maquininha ou um sistema de pagamento por aproxima\u00e7\u00e3o (TAP) no celular.\n\n\uD83D\uDCF1 \u00c9 responsabilidade do entregador realizar a cobran\u00e7a do cliente no momento da entrega.' +
            (totalCobrarCliente > 0 ? '\n\n\uD83D\uDCB0 Valor a cobrar do cliente: R$ ' + totalCobrarCliente.toFixed(2) + ' (Produto: R$ ' + valorProd.toFixed(2) + ' + Entrega: R$ ' + valorEntrega.toFixed(2) + ')' : '') +
            '\n\n\u26A0\uFE0F Caso voc\u00ea n\u00e3o possua meios para receber pagamentos por cart\u00e3o, cancele este pedido imediatamente e entre em contato com o suporte para informar a situa\u00e7\u00e3o.\n\n\u2705 Ao continuar com este pedido, voc\u00ea declara possuir os meios necess\u00e1rios para realizar a cobran\u00e7a do cliente.';
          axios.post(botUrlAproxMb + '/api/send-message',
            { phone: mbPhone, message: msgAproxMb },
            { headers: { 'x-bot-secret': botSecretAproxMb } }
          ).catch(e => console.error('[BOT] Erro WhatsApp cartao_aprox motoboy:', e.message));
        }
      }
    } catch(eBotAproxMb) { console.error('[BOT] Erro geral cartao_aprox motoboy:', eBotAproxMb.message); }
  }
  // Notificar cliente e loja via WhatsApp quando motoboy chega na loja
  if (fields.status === 'na_loja') {
    try {
      const botUrlNaLoja = process.env.BOT_URL;
      const botSecretNaLoja = process.env.BOT_SECRET;
      if (botUrlNaLoja && botSecretNaLoja) {
        // Mensagem para o cliente
        // Mensagem para a loja avisando que motoboy chegou
        // Entrega avulsa/direta: avisa quem esta na coleta que o motoboy chegou
        if (order.telefone_coleta) {
          const mbNaLojaNome = order.motoboy_name || 'O motoboy';
          const msgColNaLoja = '📍 ' + mbNaLojaNome + ' chegou no local de coleta!\n\n' +
            'Pedido #' + order.id + '\n' +
            'Ele esta te aguardando para retirar a encomenda.';
          _avisoSistema(order.id, 'motoboy_na_coleta', order.telefone_coleta, msgColNaLoja);
        }
      }
    } catch(eBotNaLoja) { console.error('[BOT] Erro geral WhatsApp na_loja:', eBotNaLoja.message); }
  }
  // Notificar cliente via WhatsApp quando pedido foi coletado (motoboy a caminho)
  if (fields.status === 'coletado' && order.tipo_pagamento !== 'ifood') {
    try {
      const botUrlColetado = process.env.BOT_URL;
      const botSecretColetado = process.env.BOT_SECRET;
      if (botUrlColetado && botSecretColetado && order.telefone_cliente) {
        const delivCode = order.delivery_code || '----'; let lojaPhoneColetado = null; try { const lRes = await pool.query('SELECT phone FROM users WHERE username=$1', [order.loja_user]); if (lRes.rows.length > 0) lojaPhoneColetado = lRes.rows[0].phone; } catch(eLpC) {} const lojaPhoneLineColetado = lojaPhoneColetado ? ('\n\n📞 Qualquer dúvida, entre em contato com a loja: ' + lojaPhoneColetado) : '';
        const msgColetado = _msgColetadoCliente(delivCode, lojaPhoneColetado);
        _avisoSistema(order.id, 'coletado', order.telefone_cliente, msgColetado);
      }
    } catch(eBotColetado) { console.error('[BOT] Erro geral WhatsApp coletado:', eBotColetado.message); }

        // BOT LOJA: envia codigo de entrega ao cliente ao coletar
        try {
            const lojaBotUrlCol = 'https://flashdrop-loja-bot-production.up.railway.app';
            const lojaBotSecretCol = 'flashdrop-loja-bot-secret';
            const delivCode = order.delivery_code || '';
            const clientePhoneCol = order.telefone_cliente;
            if (clientePhoneCol) {
                let telLojaCol = null; try { const lrc = await pool.query('SELECT phone FROM users WHERE username=$1', [order.loja_user]); if (lrc.rows.length) telLojaCol = lrc.rows[0].phone; } catch (eTelCol) {}
                const msgColetadoLoja = _msgColetadoCliente(delivCode, telLojaCol);
                axios.post(lojaBotUrlCol + '/api/send-message',
                  { lojaId: String(order.loja_user), phone: clientePhoneCol, message: msgColetadoLoja },
                  { headers: { 'x-bot-secret': lojaBotSecretCol } }
                ).catch(e => console.error('[LOJA BOT] Erro coletado cliente loja:', e.message));
            }
        } catch(eLojaBotColCliente) { console.error('[LOJA BOT] Erro geral coletado cliente:', eLojaBotColCliente.message); }


      // BOT LOJA: envia dados do pedido para o motoboy ao coletar
      try {
        const lojaBotUrl = 'https://flashdrop-loja-bot-production.up.railway.app';
        const lojaBotSecret = 'flashdrop-loja-bot-secret';
        const mbPhoneRes = await pool.query('SELECT phone FROM users WHERE id=$1', [order.motoboy_id]); const mbPhone = mbPhoneRes.rows.length > 0 ? mbPhoneRes.rows[0].phone : null;
        if (mbPhone) {
            const endereco = [order.endereco_entrega, order.complemento_entrega, order.bairro_destino].filter(Boolean).join(', ');
            const msgColetadoMb = '\uD83D\uDCCB Pedido #' + order.id + '\n\n' +
              '\uD83D\uDCCD Entrega: ' + endereco + '\n' +
              '💳 Pagamento: ' + order.tipo_pagamento;
                      const obsEnt = order.obs_entrega_loja || order.observacao_entrega || '';
                      if (obsEnt) msgColetadoMb += '\u26A0\uFE0F Obs: ' + obsEnt + '\n';
            axios.post(lojaBotUrl + '/api/send-message',
              { lojaId: String(order.loja_user), phone: mbPhone, message: msgColetadoMb },
              { headers: { 'x-bot-secret': lojaBotSecret } }
            ).catch(e => console.error('[LOJA BOT] Erro coletado motoboy:', e.message));
          }
      } catch(eLojaBotCol) { console.error('[LOJA BOT] Erro geral coletado mb:', eLojaBotCol.message); }  }
  // Notificar cliente via WhatsApp quando motoboy chegou no cliente
  if (fields.status === 'no_cliente' && order && order.motoboy_id && !req._rotaRetornoChegada) {
    _enviarPushChegadaCliente(order).catch(function (ePushCh) { console.error('[CHEGADA-CLIENTE] Erro push motoboy:', ePushCh.message); });
  }
  if (fields.status === 'no_cliente' && order.tipo_pagamento !== 'ifood' && !req._rotaRetornoChegada) {
    try {
      const botUrlNoCliente = process.env.BOT_URL;
      const botSecretNoCliente = process.env.BOT_SECRET;
      if (botUrlNoCliente && botSecretNoCliente && order.telefone_cliente) { let lojaPhoneNoCliente = null; let lojaCustomIdNoCliente = null; try { const lResNc = await pool.query('SELECT phone, custom_id FROM users WHERE username=$1', [order.loja_user]); if (lResNc.rows.length > 0) { lojaPhoneNoCliente = lResNc.rows[0].phone; lojaCustomIdNoCliente = lResNc.rows[0].custom_id; } } catch(eLpNc) {} const lojaPhoneLineNoCliente = lojaPhoneNoCliente ? ('\n\n📞 Qualquer dúvida, entre em contato com a loja: ' + lojaPhoneNoCliente) : ''; const avaliarLinkLineNoCliente = lojaCustomIdNoCliente ? ('\n\n⭐ Depois de receber seu pedido, que tal avaliar a loja? Sua opinião ajuda outros clientes!\nhttps://flashdrop-frontend-six.vercel.app/cardapio.html?id=' + lojaCustomIdNoCliente) : '';
        const msgNoCliente = _msgChegouCliente();
        _avisoSistema(order.id, 'motoboy_chegou', order.telefone_cliente, msgNoCliente);
      }
    } catch(eBotNoCliente) { console.error('[BOT] Erro geral WhatsApp no_cliente:', eBotNoCliente.message); }


      // BOT LOJA: avisa cliente que motoboy chegou
      try {
        const lojaBotUrl = 'https://flashdrop-loja-bot-production.up.railway.app';
        const lojaBotSecret = 'flashdrop-loja-bot-secret';
        const clientePhone = order.telefone_cliente;
        if (clientePhone) {
            const msgChegou = _msgChegouCliente();
            axios.post(lojaBotUrl + '/api/send-message',
              { lojaId: String(order.loja_user), phone: clientePhone, message: msgChegou },
              { headers: { 'x-bot-secret': lojaBotSecret } }
            ).catch(e => console.error('[LOJA BOT] Erro chegou cliente:', e.message));
          }
      } catch(eLojaBotChegou) { console.error('[LOJA BOT] Erro geral chegou:', eLojaBotChegou.message); }  }
  // Notificar cliente via WhatsApp quando pedido foi entregue
  if (fields.status === 'entregue' && !req._rotaSemAvisoCliente) {
    try {
      const botUrlEntregue = process.env.BOT_URL;
      const botSecretEntregue = process.env.BOT_SECRET;
    } catch(eBotEntregue) { console.error('[BOT] Erro geral WhatsApp entregue:', eBotEntregue.message); }
  }
  res.json(order);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

/* ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ SAQUES (WITHDRAWALS) ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ */
app.get('/withdrawals', async (req, res) => {
  try {
    // Filtro de periodo opcional (pagina Financeiro): mesmo criterio do relatorio para contador
    // (aprovados pela data do pagamento, recusados pela data do pedido); pendentes sempre aparecem, pois aguardam acao.
    if (req.query.inicio || req.query.fim) {
      const { inicio, fim } = getFinanceiroRange(req);
      const rf = await pool.query("SELECT * FROM withdrawals WHERE status='pendente' OR (status='aprovado' AND updated_at BETWEEN $1 AND $2) OR (status NOT IN ('aprovado','pendente') AND created_at BETWEEN $1 AND $2) ORDER BY created_at DESC", [inicio, fim]);
      return res.json(rf.rows);
    }
    const r = await pool.query("SELECT * FROM withdrawals WHERE created_at >= NOW() - INTERVAL '7 days' ORDER BY created_at DESC");
    res.json(r.rows);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.get('/withdrawals/motoboy/:id', async (req, res) => {
  try {
    const r = await pool.query("SELECT * FROM withdrawals WHERE motoboy_id=$1 AND created_at >= NOW() - INTERVAL '7 days' ORDER BY created_at DESC", [req.params.id]);
    res.json(r.rows);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.get('/withdrawals/loja/:id', async (req, res) => {
  try {
    const r = await pool.query('SELECT * FROM withdrawals WHERE loja_id=$1 ORDER BY created_at DESC', [req.params.id]);
    res.json(r.rows);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

// === MERCADO PAGO CONFIG ===
app.get('/settings/mp-config', async (req, res) => {
  try {
    const r = await pool.query('SELECT mp_access_token, mp_auto FROM settings LIMIT 1');
    const row = r.rows[0] || {};
    res.json({ mp_access_token: row.mp_access_token || '', mp_auto: row.mp_auto || false });
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.post('/settings/mp-config', async (req, res) => {
  try {
    const { mp_access_token, mp_auto } = req.body;
    await pool.query('UPDATE settings SET mp_access_token=$1, mp_auto=$2', [mp_access_token, mp_auto]);
    res.json({ ok: true });
  } catch(e) { res.status(500).json({ error: e.message }); }
});

// === PAGAR VIA MERCADO PAGO ===
app.post('/withdrawals/:id/pagar-mp', async (req, res) => {
  try {
    const wRes = await pool.query('SELECT * FROM withdrawals WHERE id=$1', [req.params.id]);
    if (wRes.rows.length === 0) return res.status(404).json({ error: 'Saque nao encontrado.' });
    const w = wRes.rows[0];
    if (w.status !== 'pendente') return res.status(400).json({ error: 'Este saque ja foi processado.' });

    const cfgRes = await pool.query('SELECT mp_access_token FROM settings LIMIT 1');
    const token = cfgRes.rows[0] && cfgRes.rows[0].mp_access_token;
    if (!token) return res.status(400).json({ error: 'Access Token do Mercado Pago nao configurado.' });

    // Enviar PIX via MP Payments API
    const pixKey = w.pix_key;
    const amount = parseFloat(w.valor);

    const mpRes = await axios.post('https://api.mercadopago.com/v1/payments', {
      transaction_amount: amount,
      payment_method_id: 'pix',
      payer: { email: 'pagamento@flashdrop.com.br' },
      description: 'Pagamento de saque FlashDrop - ' + (w.loja_name || w.motoboy_name || '')
    }, {
      headers: {
        'Authorization': 'Bearer ' + token,
        'Content-Type': 'application/json',
        'X-Idempotency-Key': 'saque-' + w.id + '-' + Date.now()
      }
    });

    const paymentId = mpRes.data.id;
    const paymentStatus = mpRes.data.status;

    // Atualizar o saque como aprovado
    if (w.loja_id) {
      await pool.query('UPDATE users SET credit = credit - $1 WHERE id = $2', [amount, w.loja_id]);
    } else {
      await pool.query('UPDATE users SET balance = balance - $1 WHERE id = $2', [amount, w.motoboy_id]);
    }
    await pool.query("UPDATE withdrawals SET status='aprovado', obs=$1, updated_at=NOW() WHERE id=$2",
      ['Pago via Mercado Pago. Payment ID: ' + paymentId + ' Status: ' + paymentStatus, w.id]);
    if (_admWpp) _admWpp.feito('saque', w, 'aprovado', { nome: 'o painel (Mercado Pago)', tel: '', painel: true });

    res.json({ ok: true, payment_id: paymentId, status: paymentStatus });
  } catch(e) {
    const mpError = e.response && e.response.data ? JSON.stringify(e.response.data) : e.message;
    res.status(500).json({ error: mpError });
  }
});

app.post('/withdrawals', async (req, res) => {
  try {
    const { motoboy_id, motoboy_name, loja_id, loja_name, valor, pix_key } = req.body;
    if ((!motoboy_id && !loja_id) || !valor || !pix_key) return res.status(400).json({ error: 'Dados incompletos.' });
    if (parseFloat(valor) <= 0) return res.status(400).json({ error: 'Valor invalido.' }); if (loja_id) { const horaBR = parseInt(new Intl.DateTimeFormat('en-GB', { timeZone: 'America/Sao_Paulo', hour: '2-digit', hourCycle: 'h23' }).format(new Date())); if (horaBR < 10 || horaBR >= 22) return res.status(400).json({ error: 'Saques disponiveis apenas das 10h as 22h.' }); const hojeBR = new Intl.DateTimeFormat('en-CA', { timeZone: 'America/Sao_Paulo' }).format(new Date()); const jaHoje = await pool.query("SELECT id FROM withdrawals WHERE loja_id=$1 AND status != 'recusado' AND to_char(created_at AT TIME ZONE 'America/Sao_Paulo', 'YYYY-MM-DD') = $2", [loja_id, hojeBR]); if (jaHoje.rows.length > 0) return res.status(400).json({ error: 'Voce ja solicitou um saque hoje. Tente novamente a partir da meia-noite.' }); }
    if (motoboy_id) { const horaBRmb = parseInt(new Intl.DateTimeFormat('en-GB', { timeZone: 'America/Sao_Paulo', hour: '2-digit', hourCycle: 'h23' }).format(new Date())); if (horaBRmb < 10 || horaBRmb >= 22) return res.status(400).json({ error: 'Saques disponiveis apenas das 10h as 22h.' }); const hojeBRmb = new Intl.DateTimeFormat('en-CA', { timeZone: 'America/Sao_Paulo' }).format(new Date()); const jaHojeMb = await pool.query("SELECT id FROM withdrawals WHERE motoboy_id=$1 AND status != 'recusado' AND to_char(created_at - interval '3 hours', 'YYYY-MM-DD') = $2", [motoboy_id, hojeBRmb]); if (jaHojeMb.rows.length > 0) return res.status(400).json({ error: 'Voce ja solicitou um saque hoje. Tente novamente a partir da meia-noite.' }); }
    const mb = await pool.query('SELECT balance, credit, username FROM users WHERE id=$1', [loja_id || motoboy_id]);
    if (mb.rows.length === 0) return res.status(404).json({ error: 'Motoboy nao encontrado.' });
    let saldoDisponivelSaque = parseFloat(loja_id ? mb.rows[0].credit : mb.rows[0].balance); if (loja_id) { const empAtivoSaqueRes = await pool.query("SELECT valor_devido, valor_pago FROM emprestimos_loja WHERE loja_id=$1 AND status='ativo' ORDER BY id LIMIT 1", [loja_id]); if (empAtivoSaqueRes.rows.length > 0) { saldoDisponivelSaque -= Math.max(0, parseFloat(empAtivoSaqueRes.rows[0].valor_devido) - parseFloat(empAtivoSaqueRes.rows[0].valor_pago)); } const saldoBloqueadoSaque = await getSaldoBloqueadoLoja(mb.rows[0].username); saldoDisponivelSaque -= saldoBloqueadoSaque; } if (saldoDisponivelSaque < parseFloat(valor)) return res.status(400).json({ error: 'Saldo insuficiente para saque (parte do credito esta reservada para emprestimo ativo e/ou credito concedido a motoboys ainda nao pago).' });
    const r = await pool.query(
      'INSERT INTO withdrawals (motoboy_id, motoboy_name, loja_id, loja_name, valor, pix_key) VALUES ($1,$2,$3,$4,$5,$6) RETURNING *',
      [motoboy_id || null, motoboy_name || null, loja_id || null, loja_name || null, valor, pix_key]
    );
    if (_admWpp) _admWpp.saqueNovo(r.rows[0]); // avisa os administradores no WhatsApp (com o Pix copia e cola)
    if (bot) bot.sendMessage(ADMIN_ID, '\uD83D\uDCB8 Novo Pedido de Saque!\n\nMotoboy: ' + r.rows[0].motoboy_name + '\nValor: R$ ' + parseFloat(r.rows[0].valor).toFixed(2) + '\nChave PIX: ' + r.rows[0].pix_key + '\n\nAcesse o painel admin para processar.').catch(function(){});
    res.json(r.rows[0]);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.put('/withdrawals/:id', async (req, res) => {
  try {
    const { status, obs } = req.body;
    const wr = await pool.query('SELECT * FROM withdrawals WHERE id=$1', [req.params.id]);
    if (wr.rows.length === 0) return res.status(404).json({ error: 'Saque nao encontrado.' });
    const w = wr.rows[0];
    if (w.status !== 'pendente') return res.status(400).json({ error: 'Este saque ja foi processado.' });
    await pool.query('UPDATE withdrawals SET status=$1, obs=$2, updated_at=NOW() WHERE id=$3', [status, obs || null, req.params.id]);
    if (status === 'aprovado') {
      if (w.loja_id) {
        await pool.query('UPDATE users SET credit = credit - $1 WHERE id = $2', [w.valor, w.loja_id]); await pool.query('INSERT INTO loja_wallet_events (loja_id, tipo, valor, descricao) VALUES ($1,$2,$3,$4)', [w.loja_id, 'saque', w.valor, 'Saque aprovado - PIX ' + (w.pix_key || '')]);
      } else {
        await pool.query('UPDATE users SET balance = balance - $1 WHERE id = $2', [w.valor, w.motoboy_id]);
      }
    }
    const updated = await pool.query('SELECT * FROM withdrawals WHERE id=$1', [req.params.id]);
    if (_admWpp && (status === 'aprovado' || status === 'recusado')) _admWpp.feito('saque', updated.rows[0], status, _admWpp.quemDe(req));
    res.json(updated.rows[0]);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

/* ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ DELETE PEDIDO: corrigido para nao dar estorno em pedidos a dinheiro ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ */
app.delete('/orders/:id', async (req, res) => {
  try {
    if (_cf && await _cf.recusarSeSoCardapio(req.params.id, res)) return;
    const orderRes = await pool.query('SELECT * FROM orders WHERE id=$1', [req.params.id]);
    // Pedido entregue e registro financeiro: nao pode ser apagado
    if (orderRes.rows.length > 0 && orderRes.rows[0].status === 'entregue') {
      return res.status(403).json({ error: 'Pedido entregue e registro financeiro e nao pode ser excluido.' });
    }
    if (orderRes.rows.length > 0) {
      const order = orderRes.rows[0];
      // CORRECAO: pedidos em dinheiro NAO geram estorno para a loja
      // pois o saldo da loja nunca foi descontado no pedido a dinheiro
      // Apenas pedidos PIX/maquina (nao-dinheiro) geram estorno se nao foram entregues
      const isDinheiro = order.tipo_pagamento === 'dinheiro';
      if (!isDinheiro && order.status !== 'entregue' && order.status !== 'cancelado' && order.loja_user) {
        const valorTotal = parseFloat(order.valor_total) || 0;
        if (valorTotal > 0) {
          await pool.query("UPDATE users SET credit = credit + $1 WHERE username=$2", [valorTotal, order.loja_user]);
          // ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ REGISTRAR EVENTO DE SALDO DA LOJA (estorno) ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ
          try {
            const lojaEvRes = await pool.query('SELECT id FROM users WHERE username=$1', [order.loja_user]);
            if (lojaEvRes.rows.length > 0) {
              await pool.query(
                'INSERT INTO loja_wallet_events (loja_id, tipo, valor, descricao, order_id) VALUES ($1,$2,$3,$4,$5)',
                [lojaEvRes.rows[0].id, 'estorno', valorTotal, 'Estorno pedido #' + req.params.id + ' (pedido excluido)', req.params.id]
              );
            }
          } catch(eLweE) {}
        }
      }
    }
    await pool.query('DELETE FROM orders WHERE id=$1', [req.params.id]);
    res.json({ ok: true });
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.post('/users/:id/unblock-penalty', async (req, res) => {
  try {
    await pool.query('UPDATE users SET blocked_until=0 WHERE id=$1', [req.params.id]);
    res.json({ ok: true });
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.get('/settings', async (req, res) => {
  const r = await pool.query('SELECT * FROM settings WHERE id=1');
  res.json(r.rows[0]);
});

/* ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ AJUSTES DA PLATAFORMA (inclui credit_limit) ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ */
app.put('/settings/emprestimo-juros', async (req, res) => { try { const d = _tokenDe(req, 'admin'); if (!d) return res.status(req.headers['authorization'] ? 403 : 401).json({ error: 'Apenas o admin pode mudar os juros do empréstimo.' }); const pct = parseFloat(String((req.body || {}).juros_pct).replace(',', '.')); if (isNaN(pct) || pct < 0 || pct > 100) return res.status(400).json({ error: 'Informe os juros em % (de 0 a 100).' }); const r = await pool.query('UPDATE settings SET emprestimo_juros_pct=$1 WHERE id=1 RETURNING emprestimo_juros_pct', [pct]); res.json({ ok: true, juros_pct: r.rows[0] ? parseFloat(r.rows[0].emprestimo_juros_pct) : pct }); } catch (e) { res.status(500).json({ error: e.message }); } });
app.put('/settings/emprestimo-desconto', async (req, res) => { try { const d = _tokenDe(req, 'admin'); if (!d) return res.status(req.headers['authorization'] ? 403 : 401).json({ error: 'Apenas o admin pode mudar o desconto do empréstimo.' }); const v = Math.round(parseFloat(String((req.body || {}).valor).replace(',', '.')) * 100) / 100; if (isNaN(v) || v <= 0 || v > 1000) return res.status(400).json({ error: 'Informe o desconto em R$ (maior que 0 e até 1000).' }); const r = await pool.query('UPDATE settings SET emprestimo_desconto_entrega=$1 WHERE id=1 RETURNING emprestimo_desconto_entrega', [v]); res.json({ ok: true, valor: r.rows[0] ? parseFloat(r.rows[0].emprestimo_desconto_entrega) : v }); } catch (e) { res.status(500).json({ error: e.message }); } });
app.put('/settings/emprestimo-modo', async (req, res) => { try { const { modo } = req.body; if (modo !== 'automatico' && modo !== 'manual') return res.status(400).json({ error: 'modo deve ser automatico ou manual' }); const r = await pool.query('UPDATE settings SET emprestimo_modo=$1 WHERE id=1 RETURNING emprestimo_modo', [modo]); res.json({ ok: true, emprestimo_modo: r.rows[0] ? r.rows[0].emprestimo_modo : modo }); } catch(e) { res.status(500).json({ error: e.message }); } }); app.put('/settings', async (req, res) => {
    const { min_fee, price_per_km, arrancada, commission, commission_type, max_per_motoboy, launch_delay_minutes, credit_limit,
          taxa_chuva, taxa_chuva_ativa, taxa_chuva_desconto_de,
          taxa_noturna, taxa_noturna_ativa, taxa_noturna_hora_inicio, taxa_noturna_hora_fim, taxa_noturna_horarios,
          perc_cartao_aprox,
          app_link, wpp_link, app_data, taxa_cancelamento, formas_pagamento_novo_pedido,
          price_per_km_acima, km_limite_faixa, commission_min } = req.body;
  const delayVal = (launch_delay_minutes !== null) ? parseInt(launch_delay_minutes) : 60;
  const creditLimitVal = (credit_limit !== null) ? parseFloat(credit_limit) : 20.00;
    const commissionTypeVal = (commission_type === 'percentual') ? 'percentual' : 'valor';
  const r = await pool.query(
    `UPDATE settings SET
      min_fee=$1, price_per_km=$2, arrancada=$3, commission=$4, max_per_motoboy=$5,
      launch_delay_minutes=$6, credit_limit=$7,
      taxa_chuva=$8, taxa_chuva_ativa=$9, taxa_chuva_desconto_de=$10,
      taxa_noturna=$11, taxa_noturna_ativa=$12,
      taxa_noturna_hora_inicio=$13, taxa_noturna_hora_fim=$14,
      app_link=$15, wpp_link=$16, app_data=$17,
      perc_cartao_aprox=$18, taxa_cancelamento=$19, formas_pagamento_novo_pedido=$20,
            taxa_noturna_horarios=$21, commission_type=$22,
            price_per_km_acima=$23, km_limite_faixa=$24, commission_min=$25
      WHERE id=1 RETURNING *`,
    [min_fee, price_per_km, arrancada, commission, max_per_motoboy, delayVal, creditLimitVal,
     taxa_chuva || 0, taxa_chuva_ativa || false, taxa_chuva_desconto_de || 'admin',
     taxa_noturna || 0, taxa_noturna_ativa || false,
     taxa_noturna_hora_inicio || '22:00', taxa_noturna_hora_fim || '06:00',
     app_link || '', wpp_link || '', app_data || '',
     parseFloat(perc_cartao_aprox) || 5.00, parseFloat(taxa_cancelamento) || 0, formas_pagamento_novo_pedido || '',
          taxa_noturna_horarios ? (typeof taxa_noturna_horarios === 'string' ? taxa_noturna_horarios : JSON.stringify(taxa_noturna_horarios)) : null,
          commissionTypeVal,
          parseFloat(price_per_km_acima) || 0, parseFloat(km_limite_faixa) || 0, parseFloat(commission_min) || 0]
  );
  res.json(r.rows[0]);
});

// ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ CAIXA DA PLATAFORMA ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ

// ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ EVENTOS DE SALDO DA LOJA (ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂºltimos 7 dias) ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ
app.get('/loja/:id/wallet-events', async (req, res) => {
  try {
    const days = parseInt(req.query.days) || 7;
    const r = await pool.query(
      `SELECT * FROM loja_wallet_events WHERE loja_id = $1 AND created_at >= NOW() - ($2 || ' days')::INTERVAL ORDER BY created_at DESC LIMIT 200`,
      [req.params.id, days]
    );
    res.json(r.rows);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.post('/loja/:id/wallet-event', async (req, res) => {
  try {
    const { tipo, valor, descricao, order_id } = req.body;
    await pool.query(
      'INSERT INTO loja_wallet_events (loja_id, tipo, valor, descricao, order_id) VALUES ($1,$2,$3,$4,$5)',
      [req.params.id, tipo, valor || 0, descricao || null, order_id || null]
    );
    res.json({ ok: true });
  } catch(e) { res.status(500).json({ error: e.message }); }
});

// ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ EVENTOS DE SALDO DO MOTOBOY (ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂºltimas 24h) ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ
app.get('/users/:id/wallet-events', async (req, res) => {
  try {
    const r = await pool.query(
      `SELECT * FROM motoboy_wallet_events WHERE motoboy_id = $1 AND created_at >= NOW() - INTERVAL '24 hours' ORDER BY created_at DESC`,
      [req.params.id]
    );
    res.json(r.rows);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.get('/platform/wallet', async (req, res) => {
  try {
        const r = await pool.query('SELECT * FROM platform_wallet WHERE id=1');
        const hoje = new Date().toISOString().slice(0, 10);
        const gdRes = await pool.query(
          `SELECT COALESCE(SUM(valor),0) AS ganho_hoje FROM platform_events WHERE tipo='comissao' AND created_at >= $1::date`,
          [hoje]
        );
        const walletRow = r.rows[0] || { balance: 0, total_ganho: 0, total_sacado: 0 };
        walletRow.ganho_hoje = parseFloat(gdRes.rows[0].ganho_hoje || 0);
        res.json(walletRow);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.get('/platform/events', async (req, res) => {
  try {
    const r = await pool.query(
      `SELECT * FROM (SELECT tipo, valor, descricao, created_at, 'plataforma' as origem, NULL::varchar as nome FROM platform_events WHERE created_at >= NOW() - INTERVAL '48 hours' UNION ALL SELECT lwe.tipo, lwe.valor, lwe.descricao, lwe.created_at, 'loja' as origem, u.name as nome FROM loja_wallet_events lwe LEFT JOIN users u ON u.id = lwe.loja_id WHERE lwe.created_at >= NOW() - INTERVAL '48 hours' UNION ALL SELECT mwe.tipo, mwe.valor, mwe.descricao, mwe.created_at, 'motoboy' as origem, u2.name as nome FROM motoboy_wallet_events mwe LEFT JOIN users u2 ON u2.id = mwe.motoboy_id WHERE mwe.created_at >= NOW() - INTERVAL '48 hours') combined ORDER BY created_at DESC LIMIT 300`
    );
    res.json(r.rows);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.get('/platform/saque-config', async (req, res) => {
  try {
    const r = await pool.query(`SELECT c.motoboy_id, c.percentual, u.name, u.username FROM caixa_saque_config c LEFT JOIN users u ON u.id = c.motoboy_id ORDER BY c.ordem ASC, c.id ASC`);
    res.json(r.rows);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.put('/platform/saque-config', async (req, res) => {
  try {
    const lista = Array.isArray(req.body.split) ? req.body.split.filter(function(s){ return s && s.motoboy_id && parseFloat(s.percentual) > 0; }) : [];
    const total = lista.reduce(function(s, x){ return s + parseFloat(x.percentual); }, 0);
    if (total > 100.001) return res.status(400).json({ error: 'A soma dos percentuais nao pode passar de 100%.' });
    await pool.query('DELETE FROM caixa_saque_config');
    for (let i = 0; i < lista.length; i++) {
      await pool.query('INSERT INTO caixa_saque_config (motoboy_id, percentual, ordem) VALUES ($1,$2,$3)', [lista[i].motoboy_id, parseFloat(lista[i].percentual), i]);
    }
    res.json({ ok: true });
  } catch(e) { res.status(500).json({ error: e.message }); }
});

// Despesa manual do admin: desconta direto do saldo do caixa, sem checar saldo
// minimo (pode ficar negativo de proposito, para o admin enxergar prejuizo).
// Diferente do /platform/withdraw: nao tem valor minimo/multiplo de R$10, nao
// faz split para motoboys - e so um registro simples de saida de caixa.
app.post('/platform/despesa', async (req, res) => {
  try {
    const { valor, descricao } = req.body;
    const v = parseFloat(valor);
    if (!v || v <= 0) return res.status(400).json({ error: 'Valor invalido.' });
    if (!descricao || !descricao.trim()) return res.status(400).json({ error: 'Informe o nome/descricao da despesa.' });
    await pool.query(
      `UPDATE platform_wallet SET balance = balance - $1, total_sacado = total_sacado + $1, updated_at=NOW() WHERE id=1`,
      [v]
    );
    await pool.query(
      `INSERT INTO platform_events (tipo, valor, descricao) VALUES ('despesa', $1, $2)`,
      [v, descricao.trim()]
    );
    const updated = await pool.query('SELECT * FROM platform_wallet WHERE id=1');
    res.json({ ok: true, wallet: updated.rows[0] });
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.post('/platform/withdraw', async (req, res) => {
  try {
    const { valor, motivo } = req.body;
    if (!valor || parseFloat(valor) <= 0) return res.status(400).json({ error: 'Valor invalido.' });
    if (!motivo || !motivo.trim()) return res.status(400).json({ error: 'Informe o motivo do saque.' });
    const walletRes = await pool.query('SELECT * FROM platform_wallet WHERE id=1');
    const wallet = walletRes.rows[0];
    if (!wallet || parseFloat(wallet.balance) < parseFloat(valor)) {
      return res.status(400).json({ error: 'Saldo insuficiente na caixa.' });
    }
    const v = parseFloat(valor);
    let lista = Array.isArray(req.body.split) ? req.body.split.filter(function(s){ return s && s.motoboy_id && parseFloat(s.percentual) > 0; }) : null;
    if (!lista) {
      const cfgRes = await pool.query('SELECT motoboy_id, percentual FROM caixa_saque_config ORDER BY ordem ASC, id ASC');
      lista = cfgRes.rows;
    }
    const totalPerc = lista.reduce(function(s, x){ return s + parseFloat(x.percentual); }, 0);
    if (totalPerc > 100.001) return res.status(400).json({ error: 'A soma dos percentuais nao pode passar de 100%.' });
    await pool.query(
      `UPDATE platform_wallet SET balance = balance - $1, total_sacado = total_sacado + $1, updated_at=NOW() WHERE id=1`,
      [v]
    );
    let destinoDesc = '';
    for (const item of lista) {
      const valorMotoboy = Math.round(v * parseFloat(item.percentual) / 100 * 100) / 100;
      if (valorMotoboy <= 0) continue;
      await pool.query('UPDATE users SET balance = balance + $1 WHERE id=$2', [valorMotoboy, item.motoboy_id]);
      const mbRes = await pool.query('SELECT name FROM users WHERE id=$1', [item.motoboy_id]);
      const mbName = mbRes.rows[0] ? mbRes.rows[0].name : ('motoboy #' + item.motoboy_id);
      await pool.query(
        'INSERT INTO motoboy_wallet_events (motoboy_id, tipo, valor, descricao) VALUES ($1,$2,$3,$4)',
        [item.motoboy_id, 'saque_caixa_admin', valorMotoboy, 'Retirada do caixa: ' + motivo.trim() + ' (' + item.percentual + '%)']
      );
      destinoDesc += (destinoDesc ? ', ' : '') + mbName + ' ' + item.percentual + '%';
    }
    await pool.query(
      `INSERT INTO platform_events (tipo, valor, descricao) VALUES ('saque', $1, $2)`,
      [v, 'Saque: ' + motivo.trim() + (destinoDesc ? ' -> ' + destinoDesc : '')]
    );
    const updated = await pool.query('SELECT * FROM platform_wallet WHERE id=1');
    res.json({ ok: true, wallet: updated.rows[0] });
  } catch(e) { res.status(500).json({ error: e.message }); }
});

// ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ


/* PROMOCOES */
app.get('/promotions', async (req, res) => {
  try {
    const r = await pool.query('SELECT * FROM promotions ORDER BY id DESC');
    res.json(r.rows);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.post('/promotions', async (req, res) => {
  try {
    const { nome, meta_entregas, valor_bonus, tipo, repetir, ativa } = req.body;
    const r = await pool.query(
      'INSERT INTO promotions (nome, meta_entregas, valor_bonus, tipo, repetir, ativa) VALUES ($1,$2,$3,$4,$5,$6) RETURNING *',
      [nome, meta_entregas || 25, valor_bonus || 30, tipo || 'dia', repetir || false, ativa !== false]
    );
    res.json(r.rows[0]);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.put('/promotions/:id', async (req, res) => {
  try {
    const { nome, meta_entregas, valor_bonus, tipo, repetir, ativa } = req.body;
    const r = await pool.query(
      'UPDATE promotions SET nome=$1, meta_entregas=$2, valor_bonus=$3, tipo=$4, repetir=$5, ativa=$6 WHERE id=$7 RETURNING *',
      [nome, meta_entregas, valor_bonus, tipo, repetir, ativa, req.params.id]
    );
    res.json(r.rows[0]);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.delete('/promotions/:id', async (req, res) => {
  try {
    await pool.query('DELETE FROM promotions WHERE id=$1', [req.params.id]);
    res.json({ ok: true });
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.get('/promotions/progress', async (req, res) => {
  try {
    const today = new Date(Date.now()-3*60*60*1000).toISOString().slice(0,10);
    const r = await pool.query(
      `SELECT pp.*, p.nome, p.meta_entregas, p.valor_bonus, u.name as motoboy_name
       FROM promotion_progress pp
       JOIN promotions p ON p.id = pp.promotion_id
       JOIN users u ON u.id = pp.motoboy_id
       WHERE pp.data_ref = $1
       ORDER BY pp.contagem DESC`,
      [today]
    );
    res.json(r.rows);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.get('/promotions/motoboy/:id', async (req, res) => {
  try {
    const today = new Date(Date.now()-3*60*60*1000).toISOString().slice(0,10);
    const activePromos = await pool.query('SELECT * FROM promotions WHERE ativa=true');
    const progRes = await pool.query(
      `SELECT * FROM promotion_progress WHERE motoboy_id=$1 AND data_ref=$2`,
      [req.params.id, today]
    );
    const result = activePromos.rows.map(promo => {
      const prog = progRes.rows.find(rr => rr.promotion_id === promo.id);
      return {
        promotion_id: promo.id,
        nome: promo.nome,
        meta_entregas: promo.meta_entregas,
        valor_bonus: promo.valor_bonus,
        tipo: promo.tipo,
        contagem: prog ? prog.contagem : 0,
        pago: prog ? prog.pago : false
      };
    });
    res.json(result);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

// ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ PROMOÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂES DA LOJA (desconto no produto) grÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¡tis / desconto) ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ

// ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ AUTH MIDDLEWARE ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ
function authMiddleware(req, res, next) {
  const authHeader = req.headers['authorization'];
  const token = authHeader && authHeader.split(' ')[1];
  if (!token) return res.status(401).json({ error: 'Token nao fornecido' });
  try {
    const decoded = jwt.verify(token, process.env.JWT_SECRET || 'flashdrop_secret_2024');
    req.user = decoded;
    next();
  } catch(e) {
    return res.status(401).json({ error: 'Token invalido ou expirado' });
  }
}
// ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ

app.get('/loja-promocoes', async (req, res) => {
  const { loja_id } = req.query;
  if (!loja_id) return res.status(400).json({ error: 'loja_id obrigatorio' });
  try {
    const result = await pool.query('SELECT * FROM promocoes_loja WHERE loja_id=$1 AND ativa=true ORDER BY created_at DESC', [loja_id]);
    res.json(result.rows);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.get('/loja-promocoes/all', authMiddleware, async (req, res) => {
  const loja_id = req.user.id;
  try {
    const result = await pool.query('SELECT * FROM promocoes_loja WHERE loja_id=$1 ORDER BY created_at DESC', [loja_id]);
    res.json(result.rows);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

// =====================================================================================================
// REGRA DO DONO: o Flash Drop NÃO tem frete grátis. Promoção é só desconto no produto (a loja arca).
// A tele é sempre cheia. Não reintroduzir.
// Unico tipo: 'desconto_produto'. limite_tele=false -> "Desconto total": min(desconto, subtotal).
// limite_tele=true -> "Nao superar o valor da entrega": min(desconto, tele do pedido, subtotal) (desconto vazio = ate a tele).
// O desconto so reduz o valor_pedido. valor_total/valor_motoboy/comissao/debito da loja usam a tele cheia.
// =====================================================================================================
app.post('/loja-promocoes', authMiddleware, async (req, res) => {
  const loja_id = req.user.id;
  const { nome, valor_minimo, desconto_maximo, formas_pagamento, limite_tele } = req.body;
  try {
    const result = await pool.query(
      `INSERT INTO promocoes_loja (loja_id,nome,tipo,valor_minimo,desconto_maximo,formas_pagamento,ativa,limite_tele) VALUES ($1,$2,'desconto_produto',$3,$4,$5,true,$6) RETURNING *`,
      [loja_id, nome, valor_minimo||0, desconto_maximo||null, formas_pagamento||[], limite_tele === true]
    );
    res.json(result.rows[0]);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.put('/loja-promocoes/:id', authMiddleware, async (req, res) => {
  const loja_id = req.user.id;
  const { id } = req.params;
  const { nome, valor_minimo, desconto_maximo, formas_pagamento, ativa, limite_tele } = req.body;
  try {
    const result = await pool.query(
      // Campo nao enviado (ex.: so ativar/desativar) mantem o valor gravado. O tipo e sempre desconto_produto (sem frete gratis).
      `UPDATE promocoes_loja SET nome=COALESCE($1,nome),tipo='desconto_produto',valor_minimo=COALESCE($2,valor_minimo),desconto_maximo=CASE WHEN $8::boolean THEN $3 ELSE desconto_maximo END,formas_pagamento=COALESCE($4,formas_pagamento),ativa=$5,limite_tele=COALESCE($9,CASE WHEN tipo='frete_gratis' THEN true ELSE limite_tele END) WHERE id=$6 AND loja_id=$7 RETURNING *`,
      [nome !== undefined ? nome : null, valor_minimo !== undefined ? (valor_minimo || 0) : null, desconto_maximo || null, formas_pagamento !== undefined ? (formas_pagamento || []) : null, ativa!==undefined?ativa:true, id, loja_id, desconto_maximo !== undefined, typeof limite_tele === 'boolean' ? limite_tele : null]
    );
    if (!result.rows.length) return res.status(404).json({ error: 'Promocao nao encontrada' });
    res.json(result.rows[0]);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.delete('/loja-promocoes/:id', authMiddleware, async (req, res) => {
  const loja_id = req.user.id;
  const { id } = req.params;
  try {
    await pool.query('DELETE FROM promocoes_loja WHERE id=$1 AND loja_id=$2', [id, loja_id]);
    res.json({ ok: true });
  } catch(e) { res.status(500).json({ error: e.message }); }
});

// Resultado da conversao unica das promocoes antigas de entrega (quantas e os nomes que contem "frete")
app.get('/loja-promocoes/conversao', async (req, res) => {
  try {
    const r = await pool.query('SELECT nome FROM promocoes_conversao_log ORDER BY promo_id');
    const restantes = await pool.query("SELECT COUNT(*)::int AS n FROM promocoes_loja WHERE tipo<>'desconto_produto'");
    const comFrete = await pool.query("SELECT nome FROM promocoes_loja WHERE nome ILIKE '%frete%' ORDER BY id");
    res.json({ convertidas: r.rows.length, restantes_outro_tipo: restantes.rows[0].n, nomes_com_frete: comFrete.rows.map((x) => x.nome) });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

app.post('/loja-promocoes/calcular-desconto', async (req, res) => {
  const { loja_id, subtotal, forma_pagamento, valor_frete, cupom, telefone } = req.body;
  try {
    const result = await pool.query('SELECT * FROM promocoes_loja WHERE loja_id=$1 AND ativa=true ORDER BY created_at DESC', [loja_id]);
    let melhorDesconto = 0, promoAplicada = null;
    for (const promo of result.rows) {
      if (promo.formas_pagamento && promo.formas_pagamento.length > 0) {
        if (!promo.formas_pagamento.includes(forma_pagamento)) continue;
      }
      if (parseFloat(subtotal) < parseFloat(promo.valor_minimo)) continue;
      const desconto = _descontoPromocao(promo, subtotal, valor_frete);
      if (desconto > melhorDesconto) { melhorDesconto = desconto; promoAplicada = promo; }
    }
    // REGRA DO DONO: o desconto e sempre no produto (a loja arca); a tele nunca e descontada.
    if (promoAplicada) promoAplicada = Object.assign({}, promoAplicada, { tipo: 'desconto_produto' });
    // Cupom: não acumula com a promoção; fica o maior desconto
    let cupomInfo = null;
    if (cupom && _cupons) {
      const a = await _cupons.avaliar(loja_id, cupom, subtotal, telefone);
      cupomInfo = { ok: a.ok, motivo: a.motivo || null, desconto: a.desconto || 0, codigo: a.cupom ? a.cupom.codigo : _cupons.limparCodigo(cupom) };
      if (a.ok && a.desconto > melhorDesconto) {
        melhorDesconto = a.desconto; promoAplicada = { nome: 'Cupom ' + a.cupom.codigo, tipo: 'desconto_produto', cupom: a.cupom.codigo };
        cupomInfo.usado = true;
      } else if (a.ok) { cupomInfo.usado = false; cupomInfo.motivo = 'A promoção da loja já dá um desconto maior que esse cupom.'; }
    }
    // Cashback do cliente: soma com a promoção/cupom, mas só até zerar os produtos (a tele nunca)
    let cashInfo = null;
    if (_cashback && telefone) {
      const cb = await _cashback.disponivel(loja_id, telefone);
      if (cb.ativo) {
        cashInfo = { ativo: true, da_cashback: cb.da_cashback, tipo: cb.tipo, pct: cb.pct, valor: cb.valor, max: cb.max, saldo: cb.saldo, usado: 0 };
        if (req.body.usar_cashback && cb.saldo > 0) {
          const usado = Math.round(Math.min(cb.saldo, Math.max(0, (parseFloat(subtotal) || 0) - melhorDesconto)) * 100) / 100;
          if (usado > 0) {
            cashInfo.usado = usado; melhorDesconto = Math.round((melhorDesconto + usado) * 100) / 100;
            promoAplicada = promoAplicada ? Object.assign({}, promoAplicada, { nome: (promoAplicada.nome || 'Promoção') + ' + Cashback' }) : { nome: 'Cashback', tipo: 'desconto_produto' };
          }
        }
      }
    }
    res.json({ desconto: melhorDesconto, promo: promoAplicada, cupom: cupomInfo, cashback: cashInfo });
  } catch(e) { res.status(500).json({ error: e.message }); }
});


app.post('/distance', async (req, res) => {
  try {
    const { origin, destination, lat, lng } = req.body;
    if (!origin || !destination) return res.status(400).json({ error: 'Origin e destination obrigatorios' });
    const apiKey = process.env.GOOGLE_MAPS_KEY;
    if (!apiKey) return res.status(500).json({ error: 'API key nao configurada' });

    // ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ VALIDAR ENDEREÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂO DE DESTINO VIA GEOCODING ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ
    // Garante que o endereÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ§o tem rua e nÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂºmero, nÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ£o apenas bairro/cidade
    if (!lat || !lng) {
    const geoUrl = `https://maps.googleapis.com/maps/api/geocode/json?address=${encodeURIComponent(destination)}&key=${apiKey}`;
    const geoResp = await axios.get(geoUrl);
    const geoData = geoResp.data;
    if (geoData.status === 'OK' && geoData.results.length > 0) {
      const result = geoData.results[0];
      const locType = result.geometry.location_type;
      // GEOMETRIC_CENTER = apenas bairro/cidade/regiÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ£o (impreciso)
      // APPROXIMATE = ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¡rea aproximada
      // ROOFTOP e RANGE_INTERPOLATED = endereÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ§o com nÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂºmero (aceitar)
      if (locType === 'GEOMETRIC_CENTER' || locType === 'APPROXIMATE') {
        const hasStreetNumber = result.address_components.some(c => c.types.includes('street_number'));
        if (!hasStreetNumber) {
          return res.status(400).json({
            error: 'Endereco impreciso. Informe a rua e o numero (ex: Rua das Flores, 123). Apenas bairro ou cidade nao e aceito.'
          });
        }
      }
    }
    // ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ

    }
    const destinationParam = (lat && lng) ? `${lat},${lng}` : encodeURIComponent(destination);
    const url = `https://maps.googleapis.com/maps/api/distancematrix/json?origins=${encodeURIComponent(origin)}&destinations=${destinationParam}&mode=driving&key=${apiKey}`;
    const resp = await axios.get(url);
    const data = resp.data;
    if (data.status !== 'OK' || !data.rows[0] || data.rows[0].elements[0].status !== 'OK') {
      return res.status(400).json({ error: 'Endereco nao encontrado ou rota invalida' });
    }
    const elem = data.rows[0].elements[0];
    const distance_km = parseFloat((elem.distance.value / 1000).toFixed(2));
    const duration_min = Math.ceil(elem.duration.value / 60);
    res.json({ distance_km, duration_min });
  } catch(e) { res.status(500).json({ error: e.message }); }
});

/* ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ AVISOS (NOTICES) ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ */
// ===== AVISOS COM IMAGEM PARA AS LOJAS =====
// Admin cria/lista/pausa/apaga (token de admin). A loja busca os seus pendentes e marca como visto (token da loja:
// o id da loja vem do token, nao do corpo). lojas_alvo NULL = todas as lojas. Expirado ou pausado nao aparece.
const AVISO_IMAGEM_MAX_BYTES = 1024 * 1024;
function _tokenDe(req, papel) {
  if (papel === 'admin') { const a = _adminDe(req); return a.user || null; }
  try { const h = req.headers['authorization']; const t = h && h.split(' ')[1]; if (!t) return null; const d = jwt.verify(t, process.env.JWT_SECRET || 'flashdrop_secret_2024'); return d && d.role === papel && d.id ? d : null; } catch (e) { return null; }
}
// Admin: o mesmo jeito das abas que funcionam (authMiddleware + role === 'admin'), com o motivo quando recusa
function _adminDe(req) {
  const h = req.headers['authorization']; const t = h && h.split(' ')[1];
  if (!t || t === 'undefined' || t === 'null') return { erro: 'sem_token' };
  let d; try { d = jwt.verify(t, process.env.JWT_SECRET || 'flashdrop_secret_2024'); } catch (e) { return { erro: e && e.name === 'TokenExpiredError' ? 'token_expirado' : 'token_invalido' }; }
  if (!d || d.role !== 'admin') return { erro: 'nao_admin' };
  return { user: d };
}
function _somenteAdmin(req, res) { const d = _tokenDe(req, 'admin'); if (!d) { res.status(req.headers['authorization'] ? 403 : 401).json({ error: 'Apenas o admin pode gerenciar os avisos com imagem.' }); return null; } return d; }
app.post('/admin/avisos-loja', async (req, res) => {
  try {
    const adm = _somenteAdmin(req, res); if (!adm) return;
    const b = req.body || {};
    const m = /^data:image\/(jpeg|png|webp);base64,([A-Za-z0-9+/=]+)$/.exec(String(b.imagem || ''));
    if (!m) return res.status(400).json({ error: 'Envie uma imagem JPG, PNG ou WEBP.' });
    const bytes = Math.floor(m[2].length * 3 / 4);
    if (bytes > AVISO_IMAGEM_MAX_BYTES) return res.status(413).json({ error: 'Imagem muito grande (máximo 1 MB).' });
    const titulo = String(b.titulo || '').trim().slice(0, 200) || null;
    let alvo = null;
    if (Array.isArray(b.lojas_alvo)) {
      alvo = Array.from(new Set(b.lojas_alvo.map(function(x) { return parseInt(x); }).filter(function(x) { return x > 0; })));
      if (!alvo.length) return res.status(400).json({ error: 'Escolha pelo menos uma loja ou "Todas as lojas".' });
      const ok = await pool.query("SELECT COUNT(*) AS n FROM users WHERE role='loja' AND id = ANY($1::int[])", [alvo]);
      if (parseInt(ok.rows[0].n) !== alvo.length) return res.status(400).json({ error: 'Alguma loja escolhida não existe.' });
    }
    let expira = null;
    if (b.expira_em) { const d = new Date(b.expira_em); if (isNaN(d.getTime())) return res.status(400).json({ error: 'Data de expiração inválida.' }); if (d.getTime() <= Date.now()) return res.status(400).json({ error: 'A data de expiração já passou.' }); expira = d.toISOString(); }
    const r = await pool.query('INSERT INTO avisos_loja (titulo, imagem, lojas_alvo, expira_em, criado_por, repetir_login, ordem) VALUES ($1,$2,$3,$4,$5,$6,(SELECT COALESCE(MAX(ordem),0)+1 FROM avisos_loja)) RETURNING id, titulo, lojas_alvo, ativo, expira_em, criado_em, repetir_login, ordem', [titulo, b.imagem, alvo, expira, adm.username || String(adm.id), b.repetir_login === true]);
    console.log('[AVISOS_LOJA] Aviso #' + r.rows[0].id + ' criado por ' + (adm.username || adm.id) + ' (' + (alvo ? alvo.length + ' loja(s)' : 'todas as lojas') + ', ' + Math.round(bytes / 1024) + ' KB)');
    res.json(r.rows[0]);
  } catch (e) { res.status(500).json({ error: e.message }); }
});
app.get('/admin/avisos-loja', async (req, res) => {
  try {
    if (!_somenteAdmin(req, res)) return;
    const total = parseInt((await pool.query("SELECT COUNT(*) AS n FROM users WHERE role='loja'")).rows[0].n) || 0;
    const r = await pool.query("SELECT a.id, a.titulo, a.imagem, a.lojas_alvo, a.ativo, a.expira_em, a.criado_em, a.criado_por, a.repetir_login, a.ordem, (SELECT COUNT(*) FROM avisos_loja_vistos v WHERE v.aviso_id=a.id) AS vistos FROM avisos_loja a ORDER BY a.ordem ASC NULLS LAST, a.criado_em ASC");
    const ids = Array.from(new Set([].concat.apply([], r.rows.map(function(x) { return x.lojas_alvo || []; }))));
    const nomes = {}; if (ids.length) (await pool.query("SELECT id, name, custom_id FROM users WHERE id = ANY($1::int[])", [ids])).rows.forEach(function(u) { nomes[u.id] = (u.custom_id ? u.custom_id + ' ' : '') + (u.name || ''); });
    res.json(r.rows.map(function(a) { return Object.assign({}, a, { vistos: parseInt(a.vistos) || 0, total_alvo: a.lojas_alvo ? a.lojas_alvo.length : total, lojas_alvo_nomes: a.lojas_alvo ? a.lojas_alvo.map(function(id) { return nomes[id] || ('#' + id); }) : null, expirado: !!(a.expira_em && new Date(a.expira_em).getTime() <= Date.now()) }); }));
  } catch (e) { res.status(500).json({ error: e.message }); }
});
app.put('/admin/avisos-loja/:id', async (req, res) => {
  try {
    if (!_somenteAdmin(req, res)) return;
    const b = req.body || {};
    if (typeof b.ativo !== 'boolean' && typeof b.repetir_login !== 'boolean') return res.status(400).json({ error: 'ativo ou repetir_login deve ser true ou false' });
    const r = await pool.query('UPDATE avisos_loja SET ativo=COALESCE($1, ativo), repetir_login=COALESCE($2, repetir_login) WHERE id=$3 RETURNING id, ativo, repetir_login', [typeof b.ativo === 'boolean' ? b.ativo : null, typeof b.repetir_login === 'boolean' ? b.repetir_login : null, parseInt(req.params.id) || 0]);
    if (!r.rows.length) return res.status(404).json({ error: 'Aviso não encontrado.' });
    res.json(r.rows[0]);
  } catch (e) { res.status(500).json({ error: e.message }); }
});
// Admin: sobe/desce o aviso na ordem (troca com o vizinho). A loja ve os avisos nessa ordem.
app.put('/admin/avisos-loja/:id/mover', async (req, res) => {
  try {
    if (!_somenteAdmin(req, res)) return;
    const dir = req.body && req.body.direcao;
    if (dir !== 'cima' && dir !== 'baixo') return res.status(400).json({ error: 'direcao deve ser cima ou baixo' });
    const id = parseInt(req.params.id) || 0;
    const lista = (await pool.query('SELECT id FROM avisos_loja ORDER BY ordem ASC NULLS LAST, criado_em ASC')).rows.map(function(x) { return x.id; });
    const i = lista.indexOf(id); if (i < 0) return res.status(404).json({ error: 'Aviso não encontrado.' });
    const j = dir === 'cima' ? i - 1 : i + 1;
    if (j >= 0 && j < lista.length) { const t = lista[i]; lista[i] = lista[j]; lista[j] = t; }
    await pool.query('UPDATE avisos_loja a SET ordem = x.pos FROM unnest($1::int[]) WITH ORDINALITY AS x(id, pos) WHERE a.id = x.id', [lista]);
    res.json({ ok: true, ordem: lista });
  } catch (e) { res.status(500).json({ error: e.message }); }
});
app.delete('/admin/avisos-loja/:id', async (req, res) => {
  try {
    if (!_somenteAdmin(req, res)) return;
    const r = await pool.query('DELETE FROM avisos_loja WHERE id=$1 RETURNING id', [parseInt(req.params.id) || 0]);
    if (!r.rows.length) return res.status(404).json({ error: 'Aviso não encontrado.' });
    res.json({ ok: true });
  } catch (e) { res.status(500).json({ error: e.message }); }
});
// Loja: avisos pendentes (ativos, nao expirados, para todas ou para esta loja, ainda nao vistos por ela)
app.get('/avisos-loja/pendentes', async (req, res) => {
  try {
    const lj = _tokenDe(req, 'loja'); if (!lj) return res.status(401).json({ error: 'Faça login como loja.' });
    const r = await pool.query("SELECT a.id, a.titulo, a.imagem, a.criado_em FROM avisos_loja a WHERE a.ativo = true AND (a.expira_em IS NULL OR a.expira_em > NOW()) AND (a.lojas_alvo IS NULL OR $1 = ANY(a.lojas_alvo)) AND NOT EXISTS (SELECT 1 FROM avisos_loja_vistos v WHERE v.aviso_id=a.id AND v.loja_id=$1 AND (a.repetir_login = false OR v.visto_em > COALESCE((SELECT u.avisos_login_em FROM users u WHERE u.id=$1), 'epoch'::timestamptz))) ORDER BY a.ordem ASC NULLS LAST, a.criado_em ASC", [lj.id]);
    res.json(r.rows);
  } catch (e) { res.status(500).json({ error: e.message }); }
});
app.post('/avisos-loja/:id/visto', async (req, res) => {
  try {
    const lj = _tokenDe(req, 'loja'); if (!lj) return res.status(401).json({ error: 'Faça login como loja.' });
    const id = parseInt(req.params.id) || 0;
    const a = await pool.query("SELECT id FROM avisos_loja WHERE id=$1 AND (lojas_alvo IS NULL OR $2 = ANY(lojas_alvo))", [id, lj.id]);
    if (!a.rows.length) return res.status(404).json({ error: 'Aviso não encontrado.' });
    await pool.query('INSERT INTO avisos_loja_vistos (aviso_id, loja_id) VALUES ($1,$2) ON CONFLICT (aviso_id, loja_id) DO UPDATE SET visto_em=NOW()', [id, lj.id]);
    res.json({ ok: true });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

app.get('/notices', async (req, res) => {
  try {
    const target = req.query.target;
    let r;
    if (target) {
      r = await pool.query("SELECT * FROM notices WHERE target='all' OR target=$1 ORDER BY created_at DESC", [target]);
    } else {
      r = await pool.query("SELECT * FROM notices ORDER BY created_at DESC");
    }
    res.json(r.rows);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.post('/notices', async (req, res) => {
  try {
    const { title, body, target, created_by } = req.body;
    if (!title || !body) return res.status(400).json({ error: 'Titulo e texto obrigatorios.' });
    const r = await pool.query(
      "INSERT INTO notices (title, body, target, created_by) VALUES ($1,$2,$3,$4) RETURNING *",
      [title, body, target || 'all', created_by || 'admin']
    );
    res.json(r.rows[0]);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.delete('/notices/:id', async (req, res) => {
  try {
    await pool.query("DELETE FROM notices WHERE id=$1", [req.params.id]);
    res.json({ ok: true });
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.get('/loja/slug/:slug', async (req, res) => {
  try {
    const r = await pool.query("SELECT id,username,name,address,phone,foto_url,custom_id,slug,loja_online,loja_formas_pagamento,loja_total_entregues FROM users WHERE slug=$1 AND role='loja'", [req.params.slug]);
    if (!r.rows.length) return res.status(404).json({ error: 'Loja nao encontrada' });
    res.json(r.rows[0]);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.get('/users/by-custom-id/:cid', async (req, res) => {
  try {
    const r = await pool.query("SELECT * FROM users WHERE UPPER(custom_id)=UPPER($1)", [req.params.cid]);
    if (r.rows.length === 0) return res.status(404).json({ error: 'Usuario nao encontrado.' });
    res.json(r.rows[0]);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.post('/webhook', (req, res) => res.json({ ok: true }));

const PORT = process.env.PORT || 3000;

const ARRIVE_TIMEOUT_MS = 15 * 60 * 1000;

async function checkLateArrivals() {
  try {
    const cutoff = new Date(Date.now() - ARRIVE_TIMEOUT_MS).toISOString();
    const r = await pool.query(
      "SELECT * FROM orders WHERE status='aceito' AND t_aceito IS NOT NULL AND t_na_loja IS NULL AND t_aceito < $1",
      [cutoff]
    );
    for (const order of r.rows) {
      if (order.rota_id && _rota) { try { await _rota.timeoutRota(order); } catch (eRotaT) { console.error('[ROTA] timeout:', eRotaT.message); } continue; }
      // Protecao: se o mesmo motoboy ja tem chegada registrada em outro pedido ativo da MESMA loja,
      // ele esta na loja -> marca a chegada deste pedido em vez de devolver o pedido e penalizar.
      if (order.motoboy_id && order.loja_user) {
        try {
          const irmaoRes = await pool.query("SELECT id FROM orders WHERE motoboy_id=$1 AND loja_user=$2 AND id<>$3 AND t_na_loja IS NOT NULL AND status IN ('na_loja','coletado','no_cliente') ORDER BY id LIMIT 1", [order.motoboy_id, order.loja_user, order.id]);
          if (irmaoRes.rows.length) {
            await axios.put(`http://localhost:${PORT}/orders/${order.id}`, { status: 'na_loja', t_na_loja: new Date().toISOString(), _chegada_agrupada: true });
            console.log('[JOB] Pedido #' + order.id + ': motoboy ja chegou na loja pelo pedido #' + irmaoRes.rows[0].id + ' -> na_loja (sem timeout/penalidade)');
            continue;
          }
        } catch (eIrmao) {
          // Na duvida nao penaliza: tenta de novo na proxima rodada do job
          console.error('[JOB] Erro ao verificar chegada agrupada do pedido #' + order.id + ':', eIrmao.message);
          continue;
        }
      }
      console.log(`[JOB] Pedido #${order.id}: motoboy ${order.motoboy_name} nao chegou na loja. Resetando para pendente.`);
      await pool.query(
        "UPDATE orders SET status='pendente', motoboy_id=NULL, motoboy_name=NULL, t_aceito=NULL, pending_until=$1 WHERE id=$2",
        [Date.now() + 15000, order.id]
      );
      await _motivoDisponivel(order.id, 'Voltou para disponível (motoboy não chegou na loja em 15 min)');
      // Penalidade progressiva tambem no timeout (mesma contagem do dia da desistencia)
      let penTimeout = null;
      if (order.motoboy_id) { try { penTimeout = await aplicarPenalidadeMotoboy(order.motoboy_id, 'Você não chegou na loja em 15 minutos.'); } catch (ePenTimeout) { console.error('[PENALIDADE] Erro timeout:', ePenTimeout.message); } }
      registrarEventoMotoboyPedido(order.id, order.motoboy_id, order.motoboy_name, 'timeout', 'Motoboy nao chegou na loja em 15 minutos, pedido voltou pro sistema' + (penTimeout ? ' (' + _descPenalidade(penTimeout) + ')' : ''));
      if (bot) {
        const groupId = process.env.TELEGRAM_GROUP_ID;
        let lojaRepostNome = _txtPuro(order.loja_name);
        if (!lojaRepostNome && order.loja_user) {
          const lrRes = await pool.query("SELECT name FROM users WHERE username=$1", [order.loja_user]);
          if (lrRes.rows.length > 0) lojaRepostNome = lrRes.rows[0].name;
        }
        lojaRepostNome = lojaRepostNome || order.loja_user;
        const fmtHoraBR = function(d) { try { return new Date(d).toLocaleTimeString('pt-BR', {timeZone:'America/Sao_Paulo', hour:'2-digit', minute:'2-digit', second:'2-digit'}); } catch(e) { return '-'; } };
        const horaAceitoRepost = order.t_aceito ? fmtHoraBR(order.t_aceito) : '-';
        const horaExpirouRepost = order.t_aceito ? fmtHoraBR(new Date(order.t_aceito).getTime() + ARRIVE_TIMEOUT_MS) : '-';
        const msgRepost = `Pedido #${order.id} disponivel novamente!\n\nLoja: ${lojaRepostNome}\nMotoboy ganha: R$ ${parseFloat(order.valor_motoboy).toFixed(2)}\nDistancia: ${order.distancia} km\n\nPrazo: 15 minutos\nAceito as: ${horaAceitoRepost}\nExpirou as: ${horaExpirouRepost}\n\nMotoboy anterior nao chegou no prazo.`;
        if (groupId) bot.sendMessage(groupId, msgRepost).catch(() => {});
        const motoboys = await pool.query("SELECT id, telegram_id FROM users WHERE role='motoboy' AND online=true AND telegram_id IS NOT NULL AND (blocked IS NOT TRUE) AND (blocked_until IS NULL OR blocked_until <= (EXTRACT(EPOCH FROM NOW()) * 1000)::BIGINT)");
        (await _filtrarSaldoPedido(motoboys.rows, order)).forEach(mb => bot.sendMessage(mb.telegram_id, msgRepost).catch(() => {})); sendPushToOnlineMotoboys('🛵 Pedido disponível novamente!', 'Pedido #' + order.id + ' - ' + lojaRepostNome + ' - R$ ' + parseFloat(order.valor_motoboy).toFixed(2), { orderId: order.id });
        // Notificar grupo WhatsApp tambem (motoboy anterior nao chegou no prazo)
        try {
          const botUrlGroupRepost = process.env.BOT_URL;
          const botSecretGroupRepost = process.env.BOT_SECRET;
          if (botUrlGroupRepost && botSecretGroupRepost) {
            const msgGroupRepost = '🛵 Pedido Disponível Novamente!\n' +
              '\uD83D\uDCE6 Pedido #' + order.id + ' \u2014 ' + lojaRepostNome + '\n' +
              '\uD83D\uDCCD Coleta: ' + _bairroColeta(order) + '\n' +
              '\uD83C\uDFE0 Entrega: ' + (order.bairro_destino || '') +
              _linhaRetornoWpp(order) + '\n\n' +
              'Prazo: 15 minutos\n' +
              'Aceito as: ' + horaAceitoRepost + '\n' +
              'Expirou as: ' + horaExpirouRepost + '\n\n' +
              'Motoboy anterior nao chegou no prazo.';
            axios.post(botUrlGroupRepost + '/api/send-group-message',
              { message: msgGroupRepost, mentionAll: process.env.GRUPO_MARCAR_TODOS === '1' },
              { headers: { 'x-bot-secret': botSecretGroupRepost } }
            ).catch(e => console.error('[BOT] Erro msg grupo repost:', e.message));
            const pagLabelRepost = ({dinheiro:'Dinheiro',maquina:'Maquina',pix:'PAG online',pix_direto:'PAG online'}[order.tipo_pagamento] || order.tipo_pagamento || '-');
            const bairroColetaRepost2 = order.bairro_coleta || (() => { try { const ec = typeof order.endereco_coleta === 'string' ? JSON.parse(order.endereco_coleta) : order.endereco_coleta; return ec.bairro || ''; } catch(e) { return ''; } })();
            const msgGroupRepost2 = '⏰ Pedido Disponível Novamente!\n' +
              '📦 Pedido #' + order.id + ' — ' + lojaRepostNome + '\n' +
              '📍 Coleta: ' + bairroColetaRepost2 + '\n' +
              '🏠 Entrega: ' + (order.bairro_destino || '') + _linhaRetornoWpp(order) + '\n' +
              '⚠️ O motoboy anterior não chegou a tempo na loja, pedido voltou pro sistema.';
            if (_grupo2Permitido(order)) axios.post(botUrlGroupRepost + '/api/send-group-message',
              { message: msgGroupRepost2, grupo: 'secundario' },
              { headers: { 'x-bot-secret': botSecretGroupRepost } }
            ).catch(e => console.error('[BOT] Erro msg grupo2 repost:', e.message));
          }
        } catch (eGroupRepost) { console.error('[BOT] Erro geral msg grupo repost:', eGroupRepost.message); }
      }
    }
  } catch(e) { console.error('[JOB] Erro ao verificar chegadas:', e.message); }
}

app.post('/orders/:id/launch', async (req, res) => {
  try {
    if (_cf && await _cf.recusarSeSoCardapio(req.params.id, res)) return;
    try { const _rl = await pool.query('SELECT rota_id, tipo_pagamento FROM orders WHERE id=$1', [req.params.id]); if (_rl.rows.length && _rl.rows[0].rota_id) return res.status(409).json({ error: (_rl.rows[0].tipo_pagamento === 'pix' ? 'Rota PIX' : 'Rota iFood') + ': marque "Pronto" em cada entrega; a rota é lançada quando a última ficar pronta.' }); } catch (eRl) {}
    const r = await pool.query("UPDATE orders SET status='pendente', launch_at=0, pending_until=$1 WHERE id=$2 AND status='em_preparo' RETURNING *", [Date.now()+15000, req.params.id]);
    if (r.rows.length === 0) return res.status(404).json({ error: 'Pedido nao encontrado ou ja lancado.' });
    const pedido = r.rows[0];
    if (bot) {
      let lojaNome = _txtPuro(pedido.loja_name);
      if (!lojaNome && pedido.loja_user) {
        const lr = await pool.query("SELECT name FROM users WHERE username=$1", [pedido.loja_user]);
        if (lr.rows.length > 0) lojaNome = lr.rows[0].name;
      }
      lojaNome = lojaNome || pedido.loja_user;
      const pagLabel = ({dinheiro:'Dinheiro',maquina:'Maquina',pix:'PAG online',pix_direto:'PAG online'}[pedido.tipo_pagamento] || pedido.tipo_pagamento || '-');
      const msgLancado = `Pedido #${pedido.id} DISPONIVEL AGORA!\n\nLoja: ${lojaNome}\nPagamento: ${pagLabel}\nMotoboy ganha: R$ ${parseFloat(pedido.valor_motoboy).toFixed(2)}\nDistancia: ${pedido.distancia} km\n\nPedido pronto! Aceite agora.`;
      const groupId = process.env.TELEGRAM_GROUP_ID;
      if (groupId) bot.sendMessage(groupId, msgLancado).catch(() => {});
      const motoboys = await pool.query("SELECT id, telegram_id FROM users WHERE role='motoboy' AND online=true AND telegram_id IS NOT NULL AND (blocked IS NOT TRUE) AND (blocked_until IS NULL OR blocked_until <= (EXTRACT(EPOCH FROM NOW()) * 1000)::BIGINT)");
      (await _filtrarSaldoPedido(motoboys.rows, pedido)).forEach(mb => bot.sendMessage(mb.telegram_id, msgLancado).catch(() => {})); sendPushToOnlineMotoboys('🛵 Pedido disponível agora!', 'Pedido #' + pedido.id + ' - ' + lojaNome + ' - R$ ' + parseFloat(pedido.valor_motoboy).toFixed(2), { orderId: pedido.id });
    }
      // Notificar grupo WhatsApp quando pedido fica disponivel (pendente - launch manual)
      try {
        const botUrlGroupL = process.env.BOT_URL;
        const botSecretGroupL = process.env.BOT_SECRET;
        if (botUrlGroupL && botSecretGroupL) {
          let lojaNomePend = _txtPuro(pedido.loja_name || pedido.loja_user);
          const pagLabelPend = ({dinheiro:'Dinheiro',maquina:'Maquina',pix:'PAG online',pix_direto:'PAG online'}[pedido.tipo_pagamento] || pedido.tipo_pagamento || '-');
          const msgGroupPend = '\uD83D\uDEF5 Pedido Dispon\u00EDvel!\n' +
            '\uD83D\uDCE6 Pedido #' + pedido.id + ' \u2014 ' + lojaNomePend + '\n' +
            '\uD83D\uDCCD Coleta: ' + _bairroColeta(pedido) + '\n' +
            '\uD83C\uDFE0 Entrega: ' + (pedido.bairro_destino || '') +
            _linhaRetornoWpp(pedido) + _linhasKmGanho(pedido.distancia, pedido.valor_motoboy);
          axios.post(botUrlGroupL + '/api/send-group-message',
            { message: msgGroupPend, mentionAll: process.env.GRUPO_MARCAR_TODOS === '1' },
            { headers: { 'x-bot-secret': botSecretGroupL } }
          ).catch(e => console.error('[BOT] Erro msg grupo launch:', e.message));
          const msgGroupPend2 = _msgDisponivelSecundario(pedido, lojaNomePend);
          if (_grupo2Permitido(pedido)) axios.post(botUrlGroupL + '/api/send-group-message',
            { message: msgGroupPend2, grupo: 'secundario' },
            { headers: { 'x-bot-secret': botSecretGroupL } }
          ).catch(e => console.error('[BOT] Erro msg grupo2 launch:', e.message));
        }
      } catch(eGroupLaunch) { console.error('[BOT] Erro geral grupo launch:', eGroupLaunch.message); }
  res.json(r.rows[0]);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

// ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ
// MÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂDULO DE INDICAÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂO
// ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ

// GET /referral-settings
app.get('/referral-settings', async (req, res) => {
  try {
    const r = await pool.query('SELECT * FROM referral_settings WHERE id=1');
    res.json(r.rows[0] || {});
  } catch(e) { res.status(500).json({error: e.message}); }
});

// PUT /referral-settings ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ admin atualiza regras
app.put('/referral-settings', async (req, res) => {
  try {
    const { ativo, comissao_por_pedido_loja, bonus_motoboy_meta, meta_pedidos_motoboy, prazo_meta_dias, validade_indicacao_loja_dias, comissao_tipo_loja, comissao_percentual_loja } = req.body;
    const tipo = comissao_tipo_loja === 'percentual' ? 'percentual' : 'fixo';
    await pool.query(`UPDATE referral_settings SET
      ativo=$1, comissao_por_pedido_loja=$2, bonus_motoboy_meta=$3,
      meta_pedidos_motoboy=$4, prazo_meta_dias=$5, validade_indicacao_loja_dias=$6,
      comissao_tipo_loja=$7, comissao_percentual_loja=$8,
      updated_at=NOW() WHERE id=1`,
      [ativo, comissao_por_pedido_loja, bonus_motoboy_meta, meta_pedidos_motoboy, prazo_meta_dias, validade_indicacao_loja_dias, tipo, comissao_percentual_loja || 0]);
    res.json({ok: true});
  } catch(e) { res.status(500).json({error: e.message}); }
});

// GET /referrals ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ admin: todos os registros
app.get('/referrals', async (req, res) => {
  try {
    const r = await pool.query('SELECT * FROM referrals ORDER BY created_at DESC');
    res.json(r.rows);
  } catch(e) { res.status(500).json({error: e.message}); }
});

// GET /referrals/summary ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ ranking de indicadores
app.get('/referrals/summary', async (req, res) => {
  try {
    const r = await pool.query(`
      SELECT r.referrer_id, r.referrer_name,
        COUNT(r.id) AS total_indicados,
        COALESCE(SUM(r.total_ganho),0) AS total_ganhos,
        SUM(CASE WHEN r.bonus_pago THEN 1 ELSE 0 END) AS bonus_pagos,
        SUM(CASE WHEN r.status_ref='ativo' THEN 1 ELSE 0 END) AS indicacoes_ativas
      FROM referrals r
      GROUP BY r.referrer_id, r.referrer_name
      ORDER BY total_ganhos DESC`);
    res.json(r.rows);
  } catch(e) { res.status(500).json({error: e.message}); }
});

// GET /referrals/user/:userId ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ indicados e ganhos de um usuÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¡rio
app.get('/referrals/user/:userId', async (req, res) => {
  try {
    const id = req.params.userId;
    const referred = await pool.query('SELECT * FROM referrals WHERE referrer_id=$1 ORDER BY created_at DESC', [id]);
    const earnings = await pool.query('SELECT * FROM referral_earnings WHERE referrer_id=$1 ORDER BY created_at DESC LIMIT 100', [id]);
        const total = await pool.query("SELECT COALESCE(SUM(valor),0) AS total FROM referral_earnings WHERE referrer_id=$1 AND created_at >= NOW() - INTERVAL '30 days'", [id]);
    res.json({ referred: referred.rows, earnings: earnings.rows, total_ganhos: parseFloat(total.rows[0].total) });
  } catch(e) { res.status(500).json({error: e.message}); }
});

// GET /referral-code/:userId ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ gera/retorna cÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ³digo ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂºnico
app.get('/referral-code/:userId', async (req, res) => {
  try {
    const id = req.params.userId;
    const user = await pool.query('SELECT referral_code, name FROM users WHERE id=$1', [id]);
    if (user.rows.length === 0) return res.status(404).json({error: 'UsuÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¡rio nÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ£o encontrado'});
    let code = user.rows[0].referral_code;
    if (!code) {
      const base = (user.rows[0].name || 'USER').replace(/[^A-Za-z0-9]/g,'').substring(0,4).toUpperCase();
      code = base + String(id).padStart(4,'0');
      await pool.query('UPDATE users SET referral_code=$1 WHERE id=$2', [code, id]);
    }
    res.json({code});
  } catch(e) { res.status(500).json({error: e.message}); }
});

// POST /referrals/apply ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ vincula indicaÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ§ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ£o ao cadastrar
app.post('/referrals/apply', async (req, res) => {
  try {
    const { referred_id, referral_code } = req.body;
    if (!referred_id || !referral_code) return res.status(400).json({error: 'Dados incompletos'});
    const refUser = await pool.query('SELECT * FROM users WHERE referral_code=$1', [referral_code.trim().toUpperCase()]);
    if (refUser.rows.length === 0) return res.status(404).json({error: 'CÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ³digo invÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¡lido'});
    const referrer = refUser.rows[0];
    const newUser = await pool.query('SELECT * FROM users WHERE id=$1', [referred_id]);
    if (newUser.rows.length === 0) return res.status(404).json({error: 'UsuÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¡rio nÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ£o encontrado'});
    const referred = newUser.rows[0];
    const existing = await pool.query('SELECT id FROM referrals WHERE referred_id=$1', [referred_id]);
    if (existing.rows.length > 0) return res.status(409).json({error: 'UsuÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¡rio jÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¡ foi indicado'});
    const cfg = await pool.query('SELECT * FROM referral_settings WHERE id=1');
    const settings = cfg.rows[0] || {};
    if (!settings.ativo) return res.json({ok: true, msg: 'Programa inativo'});
    let dataFim = null;
    let metaPedidos = 0;
    let bonusValor = 0;
    if (referred.role === 'loja') {
      const dias = parseInt(settings.validade_indicacao_loja_dias || 90);
      dataFim = new Date(Date.now() + dias * 86400000);
    } else if (referred.role === 'motoboy') {
      const dias = parseInt(settings.prazo_meta_dias || 30);
      dataFim = new Date(Date.now() + dias * 86400000);
      metaPedidos = parseInt(settings.meta_pedidos_motoboy || 100);
      bonusValor = parseFloat(settings.bonus_motoboy_meta || 150);
    }
    await pool.query(`INSERT INTO referrals
      (referrer_id, referrer_name, referred_id, referred_name, referred_role, data_fim, meta_pedidos, bonus_valor)
      VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`,
      [referrer.id, referrer.name, referred.id, referred.name, referred.role, dataFim, metaPedidos, bonusValor]);
    res.json({ok: true, data_fim: dataFim, meta: metaPedidos, bonus: bonusValor});
  } catch(e) { res.status(500).json({error: e.message}); }
});

// PUT /referrals/:id ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ admin edita uma indicaÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ§ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ£o
app.put('/referrals/:id', async (req, res) => {
  try {
    const { referrer_id, data_fim, meta_pedidos, bonus_valor, status_ref, bonus_pago, total_pedidos_validos, comissao_tipo_custom, comissao_percentual_custom, comissao_valor_custom } = req.body;
    const flds = [];
    const vals = [];
    let i = 1;
    if (referrer_id !== undefined) { flds.push('referrer_id=$' + i++); vals.push(referrer_id); }
    if (data_fim !== undefined) { flds.push('data_fim=$' + i++); vals.push(data_fim || null); }
    if (meta_pedidos !== undefined) { flds.push('meta_pedidos=$' + i++); vals.push(meta_pedidos); }
    if (bonus_valor !== undefined) { flds.push('bonus_valor=$' + i++); vals.push(bonus_valor); }
    if (status_ref !== undefined) { flds.push('status_ref=$' + i++); vals.push(status_ref); }
    if (bonus_pago !== undefined) { flds.push('bonus_pago=$' + i++); vals.push(bonus_pago); }
    // Comissao personalizada desta indicacao: enviar null limpa a personalizacao
    // e volta a usar a regra geral (comportamento padrao).
    if (comissao_tipo_custom !== undefined) { flds.push('comissao_tipo_custom=$' + i++); vals.push(comissao_tipo_custom || null); }
    if (comissao_percentual_custom !== undefined) { flds.push('comissao_percentual_custom=$' + i++); vals.push(comissao_percentual_custom === null ? null : (parseFloat(comissao_percentual_custom) || 0)); }
    if (comissao_valor_custom !== undefined) { flds.push('comissao_valor_custom=$' + i++); vals.push(comissao_valor_custom === null ? null : (parseFloat(comissao_valor_custom) || 0)); }
    if (total_pedidos_validos !== undefined) { flds.push('total_pedidos_validos=$' + i++); vals.push(total_pedidos_validos); }
    if (flds.length === 0) return res.status(400).json({error: 'Nenhum campo'});
    vals.push(req.params.id);
    await pool.query('UPDATE referrals SET ' + flds.join(',') + ' WHERE id=$' + i, vals);
    res.json({ok: true});
  } catch(e) { res.status(500).json({error: e.message}); }
});

// DELETE /referrals/:id ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ admin remove indicaÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ§ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ£o
app.delete('/referrals/:id', async (req, res) => {
  try {
    await pool.query('DELETE FROM referrals WHERE id=$1', [req.params.id]);
    res.json({ok: true});
  } catch(e) { res.status(500).json({error: e.message}); }
});

// POST /referrals/cleanup ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ limpa registros finalizados hÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¡ mais de 20 dias
app.post('/referrals/cleanup', async (req, res) => {
  try {
    const result = await pool.query(`DELETE FROM referrals
      WHERE status_ref IN ('concluido','expirado','cancelado')
        AND COALESCE(data_conclusao, data_fim) < NOW() - INTERVAL '20 days'
        AND bonus_pago = true
      RETURNING id`);
    // referral_earnings sao lancamentos financeiros (bonus pagos): nao sao mais apagados
    res.json({refs_deletados: result.rows.length, earnings_deletados: 0});
  } catch(e) { res.status(500).json({error: e.message}); }
});

// ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ VITRINE / CARDAPIO ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ

app.get('/vitrine/lojas', async (req, res) => {
  try {
    const r = await pool.query(`SELECT u.id, u.username, u.name, u.address, u.phone, vc.descricao_loja, vc.banner_url, vc.categoria_loja, vc.tempo_entrega_min, vc.tempo_entrega_max FROM users u INNER JOIN vitrine_config vc ON vc.loja_id = u.id WHERE u.role='loja' AND u.approved=true AND vc.ativa=true ORDER BY u.name`);
    res.json(r.rows);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.get('/vitrine/lojas/:id', async (req, res) => {
  try {
    const r = await pool.query(`SELECT u.id, u.username, u.name, u.address, u.phone, vc.descricao_loja, vc.banner_url, vc.categoria_loja, vc.tempo_entrega_min, vc.tempo_entrega_max FROM users u LEFT JOIN vitrine_config vc ON vc.loja_id = u.id WHERE u.id=$1 AND u.role='loja'`, [req.params.id]);
    if (!r.rows.length) return res.status(404).json({ error: 'Loja nao encontrada' });
    res.json(r.rows[0]);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.get('/vitrine/lojas/:id/produtos', async (req, res) => {
  try {
    const r = await pool.query('SELECT id, nome, descricao, preco, categoria, foto_url, ordem FROM produtos WHERE loja_id=$1 AND ativo=true ORDER BY categoria, ordem, nome', [req.params.id]);
    res.json(r.rows);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.get('/produtos', async (req, res) => {
  try {
    const { loja_id } = req.query;
    if (!loja_id) return res.status(400).json({ error: 'loja_id obrigatorio' });
    const r = await pool.query('SELECT * FROM produtos WHERE loja_id=$1 ORDER BY categoria, ordem, nome', [loja_id]);
    res.json(r.rows);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.post('/produtos', async (req, res) => {
  try {
    const { loja_id, nome, descricao, preco, categoria, foto_url, ordem, variacoes } = req.body;
    const varJson = variacoes && variacoes.length ? JSON.stringify(variacoes) : null;
    const r = await pool.query('INSERT INTO produtos (loja_id, nome, descricao, preco, categoria, foto_url, ordem, variacoes) VALUES ($1,$2,$3,$4,$5,$6,$7,$8) RETURNING *', [loja_id, nome, descricao||null, preco||0, categoria||null, foto_url||null, ordem||0, varJson]);
    res.json(r.rows[0]);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.put('/produtos/:id', async (req, res) => {
  try {
    const { nome, descricao, preco, categoria, foto_url, ativo, ordem, variacoes, valido_promocao } = req.body;
    const varJsonUp = variacoes !== undefined ? (variacoes && variacoes.length ? JSON.stringify(variacoes) : null) : undefined;
    const r = varJsonUp !== undefined
      ? await pool.query('UPDATE produtos SET nome=$1, descricao=$2, preco=$3, categoria=$4, foto_url=$5, ativo=$6, ordem=$7, variacoes=$8, valido_promocao=$9 WHERE id=$10 RETURNING *', [nome, descricao||null, preco||0, categoria||null, foto_url||null, ativo!==false, ordem||0, varJsonUp, valido_promocao!==false, req.params.id])
      : await pool.query('UPDATE produtos SET nome=$1, descricao=$2, preco=$3, categoria=$4, foto_url=$5, ativo=$6, ordem=$7, valido_promocao=$8 WHERE id=$9 RETURNING *', [nome, descricao||null, preco||0, categoria||null, foto_url||null, ativo!==false, ordem||0, valido_promocao!==false, req.params.id]);
    res.json(r.rows[0]);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.delete('/produtos/:id', async (req, res) => {
  try {
    await pool.query('DELETE FROM produtos WHERE id=$1', [req.params.id]);
    res.json({ ok: true });
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.get('/clientes', async (req, res) => { try { const { loja_id } = req.query; if (!loja_id) return res.status(400).json({ error: 'loja_id obrigatorio' }); const r = await pool.query("SELECT c.*, (SELECT MAX(o.created_at) FROM orders o WHERE o.status='entregue' AND o.loja_user=(SELECT username FROM users WHERE id=c.loja_id) AND regexp_replace(o.telefone_cliente,'[^0-9]','','g')=regexp_replace(c.celular,'[^0-9]','','g')) AS ultimo_pedido_at FROM clientes_loja c WHERE c.loja_id=$1 ORDER BY c.codigo", [loja_id]); res.json(r.rows.map(function(c) { const diasInat = _diasDesdeSP(c.contador_desde); return Object.assign({}, c, { dias_inatividade: diasInat, dias_para_exclusao: _diasParaExclusaoCliente(diasInat) }); })); } catch(e) { res.status(500).json({ error: e.message }); } }); app.get('/clientes/buscar', async (req, res) => { try { const { loja_id, codigo } = req.query; if (!loja_id || !codigo) return res.status(400).json({ error: 'loja_id e codigo obrigatorios' }); const r = await pool.query('SELECT * FROM clientes_loja WHERE loja_id=$1 AND codigo=$2', [loja_id, codigo]); if (!r.rows.length) return res.status(404).json({ error: 'Cliente nao encontrado' }); res.json(r.rows[0]); } catch(e) { res.status(500).json({ error: e.message }); } }); app.post('/clientes', async (req, res) => { try { const { loja_id, codigo, nome, celular, rua, numero, complemento, bairro, cidade, rua2, numero2, complemento2, bairro2, cidade2 } = req.body; if (!loja_id || !nome || !celular) return res.status(400).json({ error: 'loja_id, nome e celular sao obrigatorios' }); const dupCel = await pool.query("SELECT id FROM clientes_loja WHERE loja_id=$1 AND regexp_replace(celular,'[^0-9]','','g')=regexp_replace($2,'[^0-9]','','g')", [loja_id, celular]); if (dupCel.rows.length) return res.status(409).json({ error: 'Ja existe um cliente cadastrado com este numero de celular.' }); let codigoFinal = codigo; if (codigoFinal === undefined || codigoFinal === null || codigoFinal === '') { const m = await pool.query('SELECT COALESCE(MAX(codigo),0)+1 AS next FROM clientes_loja WHERE loja_id=$1', [loja_id]); codigoFinal = m.rows[0].next; } const r = await pool.query('INSERT INTO clientes_loja (loja_id, codigo, nome, celular, rua, numero, complemento, bairro, cidade, rua2, numero2, complemento2, bairro2, cidade2, contador_desde) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15) RETURNING *', [loja_id, codigoFinal, nome, celular, rua||null, numero||null, complemento||null, bairro||null, cidade||null, rua2||null, numero2||null, complemento2||null, bairro2||null, cidade2||null, Date.now()]); res.json(r.rows[0]); } catch(e) { if (e.code === '23505') { if ((e.constraint||'').indexOf('celular') !== -1) return res.status(409).json({ error: 'Ja existe um cliente cadastrado com este numero de celular.' }); return res.status(409).json({ error: 'Este codigo ja esta em uso por outro cliente.' }); } res.status(500).json({ error: e.message }); } }); app.put('/clientes/:id', async (req, res) => { try { const { codigo, nome, celular, rua, numero, complemento, bairro, cidade, rua2, numero2, complemento2, bairro2, cidade2 } = req.body; const existingCli = await pool.query('SELECT loja_id FROM clientes_loja WHERE id=$1', [req.params.id]); if (!existingCli.rows.length) return res.status(404).json({ error: 'Cliente nao encontrado' }); const lojaIdCli = existingCli.rows[0].loja_id; const dupCelPut = await pool.query("SELECT id FROM clientes_loja WHERE loja_id=$1 AND id!=$2 AND regexp_replace(celular,'[^0-9]','','g')=regexp_replace($3,'[^0-9]','','g')", [lojaIdCli, req.params.id, celular]); if (dupCelPut.rows.length) return res.status(409).json({ error: 'Ja existe um cliente cadastrado com este numero de celular.' }); const r = await pool.query('UPDATE clientes_loja SET codigo=$1, nome=$2, celular=$3, rua=$4, numero=$5, complemento=$6, bairro=$7, cidade=$8, rua2=$9, numero2=$10, complemento2=$11, bairro2=$12, cidade2=$13 WHERE id=$14 RETURNING *', [codigo, nome, celular, rua||null, numero||null, complemento||null, bairro||null, cidade||null, rua2||null, numero2||null, complemento2||null, bairro2||null, cidade2||null, req.params.id]); res.json(r.rows[0]); } catch(e) { if (e.code === '23505') { if ((e.constraint||'').indexOf('celular') !== -1) return res.status(409).json({ error: 'Ja existe um cliente cadastrado com este numero de celular.' }); return res.status(409).json({ error: 'Este codigo ja esta em uso por outro cliente.' }); } res.status(500).json({ error: e.message }); } }); app.delete('/clientes/:id', async (req, res) => { try { await pool.query('DELETE FROM clientes_loja WHERE id=$1', [req.params.id]); res.json({ ok: true }); } catch(e) { res.status(500).json({ error: e.message }); } }); app.get('/vitrine/config/:loja_id', async (req, res) => {
  try {
    const r = await pool.query('SELECT * FROM vitrine_config WHERE loja_id=$1', [req.params.loja_id]);
    res.json(r.rows[0] || null);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.put('/vitrine/config/:loja_id', async (req, res) => {
    try {
          const { banner_url, descricao, horario_abertura, horario_fechamento, tempo_entrega_min, tempo_entrega_max } = req.body;
          const lojaId = req.params.loja_id;
          await pool.query(
                  `INSERT INTO vitrine_config (loja_id, banner_url, descricao, horario_abertura, horario_fechamento, tempo_entrega_min, tempo_entrega_max)
                         VALUES ($1,$2,$3,$4,$5,$6,$7)
                                ON CONFLICT (loja_id) DO UPDATE SET
                                         banner_url=EXCLUDED.banner_url, descricao=EXCLUDED.descricao,
                                                  horario_abertura=EXCLUDED.horario_abertura, horario_fechamento=EXCLUDED.horario_fechamento,
                                                           tempo_entrega_min=EXCLUDED.tempo_entrega_min, tempo_entrega_max=EXCLUDED.tempo_entrega_max`,
                  [lojaId, banner_url, descricao, horario_abertura, horario_fechamento, tempo_entrega_min, tempo_entrega_max]
                );
          res.json({ ok: true });
    } catch(e) { res.status(500).json({ error: e.message }); }
});

// ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ PAGAR AO RESTAURANTE ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ
app.get('/orders/:id/pagar-restaurante/info', async (req, res) => {
  try {
    if (_cf && await _cf.recusarSeSoCardapio(req.params.id, res)) return;
    const orderId = parseInt(req.params.id);
    const ord = await pool.query('SELECT * FROM orders WHERE id=$1', [orderId]);
    if (ord.rows.length === 0) return res.status(404).json({ error: 'Pedido nao encontrado' });
    const order = ord.rows[0];
    const lojaU = await pool.query('SELECT credit FROM users WHERE username=$1', [order.loja_user]);
    const lojaCredit = lojaU.rows.length > 0 ? (parseFloat(lojaU.rows[0].credit)||0) : 0;
    const valorPedido = parseFloat(order.valor_pedido)||0;
    const maxValor = valorPedido + lojaCredit;
    const pending = await pool.query("SELECT id FROM pagamento_restaurante WHERE order_id=$1 AND status='pendente' AND expires_at>$2", [orderId, Date.now()]);
    res.json({ max_valor: maxValor, has_pending: pending.rows.length > 0, loja_credit: lojaCredit, valor_pedido: valorPedido });
  } catch(e) { res.status(500).json({ error: e.message }); }
});


app.post('/orders/:id/pagar-restaurante', async (req, res) => {
  try {
    const orderId = parseInt(req.params.id);
    const { motoboy_id, valor } = req.body;
    if (!motoboy_id || !valor || valor <= 0) return res.status(400).json({ error: 'Dados invalidos' });
    const amount = parseFloat(valor);
    const ord = await pool.query('SELECT * FROM orders WHERE id=$1', [orderId]);
    if (ord.rows.length === 0) return res.status(404).json({ error: 'Pedido nao encontrado' });
    const order = ord.rows[0];
    if (order.tipo_pagamento !== 'dinheiro') return res.status(400).json({ error: 'Apenas corridas em dinheiro' });
    if (String(order.motoboy_id) !== String(motoboy_id)) return res.status(403).json({ error: 'Nao autorizado' });
    const lojaU = await pool.query('SELECT credit FROM users WHERE username=$1', [order.loja_user]);
    if (lojaU.rows.length === 0) return res.status(404).json({ error: 'Loja nao encontrada' });
    const lojaCredit = parseFloat(lojaU.rows[0].credit) || 0;
    const valorPedido = parseFloat(order.valor_pedido) || 0;
    const maxValor = valorPedido + lojaCredit;
    if (amount > maxValor) return res.status(400).json({ error: 'Valor excede o maximo permitido', max: maxValor });
    const existing = await pool.query("SELECT id FROM pagamento_restaurante WHERE order_id=$1 AND status='pendente'", [orderId]);
    if (existing.rows.length > 0) return res.status(400).json({ error: 'Ja existe solicitacao pendente' });
    const expiresAt = Date.now() + 10 * 60 * 1000;
    const motU = await pool.query('SELECT name FROM users WHERE id=$1', [motoboy_id]);
    const motName = motU.rows.length > 0 ? motU.rows[0].name : 'Motoboy';
    const ins = await pool.query(
      "INSERT INTO pagamento_restaurante (order_id,motoboy_id,motoboy_name,loja_user,valor,status,expires_at) VALUES ($1,$2,$3,$4,$5,'pendente',$6) RETURNING id",
      [orderId, motoboy_id, motName, order.loja_user, amount, expiresAt]
    );
    const lojaInfo = await pool.query('SELECT telegram_id FROM users WHERE username=$1', [order.loja_user]);
    if (lojaInfo.rows.length > 0 && lojaInfo.rows[0].telegram_id && bot) {
      const msg = String.fromCodePoint(128184) + ' PAGAMENTO AO RESTAURANTE\n\nMotoboy ' + motName + ' quer pagar R$ ' + amount.toFixed(2) + ' ao restaurante.\nPedido #' + orderId + '\n\nAcesse o painel para aceitar ou recusar (10 minutos).';
      bot.sendMessage(lojaInfo.rows[0].telegram_id, msg).catch(()=>{});
    }
    res.json({ ok: true, id: ins.rows[0].id, expires_at: expiresAt, max_valor: maxValor });
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.get('/pagamento-restaurante/loja/:loja_user', async (req, res) => {
  try {
    const r = await pool.query(
      "SELECT * FROM pagamento_restaurante WHERE loja_user=$1 AND status='pendente' AND expires_at > $2 ORDER BY created_at DESC",
      [req.params.loja_user, Date.now()]
    );
    res.json(r.rows);
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.get('/pagamento-restaurante/order/:order_id', async (req, res) => {
  try {
    const r = await pool.query(
      "SELECT * FROM pagamento_restaurante WHERE order_id=$1 ORDER BY created_at DESC LIMIT 1",
      [req.params.order_id]
    );
    res.json(r.rows.length > 0 ? r.rows[0] : { status: 'nenhuma' });
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.post('/pagamento-restaurante/:id/responder', async (req, res) => {
  try {
    const { id } = req.params;
    const { decisao, loja_user } = req.body;
    if (!['aceito','recusado'].includes(decisao)) return res.status(400).json({ error: 'Decisao invalida' });
    const pr = await pool.query("SELECT * FROM pagamento_restaurante WHERE id=$1", [id]);
    if (pr.rows.length === 0) return res.status(404).json({ error: 'Nao encontrado' });
    const pag = pr.rows[0];
    if (pag.loja_user !== loja_user) return res.status(403).json({ error: 'Nao autorizado' });
    if (pag.status !== 'pendente') return res.status(400).json({ error: 'Nao esta pendente' });
    if (Date.now() > pag.expires_at) return res.status(400).json({ error: 'Expirado' });
    await pool.query("UPDATE pagamento_restaurante SET status=$1 WHERE id=$2", [decisao, id]); if (decisao === 'recusado') { try { const lojaIdRes2 = await pool.query('SELECT id FROM users WHERE username=$1', [pag.loja_user]); if (lojaIdRes2.rows.length > 0) { await pool.query('INSERT INTO loja_wallet_events (loja_id, tipo, valor, descricao, order_id) VALUES ($1,$2,$3,$4,$5)', [lojaIdRes2.rows[0].id, 'pagamento_motoboy_recusado', 0, 'Motoboy ' + pag.motoboy_name + ' tentou pagar R$ ' + parseFloat(pag.valor).toFixed(2) + ' em dinheiro (pedido #' + pag.order_id + ') - RECUSADO pela loja', pag.order_id]); } } catch(eWevLoja2) {} }
    if (decisao === 'aceito') {
      const valor = parseFloat(pag.valor);
      await pool.query('UPDATE users SET balance = COALESCE(balance,0) + $1 WHERE id=$2', [valor, pag.motoboy_id]);
                // Evento: motoboy pagou a loja (credito no saldo - valor repassado)
                try { await pool.query('INSERT INTO motoboy_wallet_events (motoboy_id, tipo, valor, descricao, order_id) VALUES ($1,$2,$3,$4,$5)', [pag.motoboy_id, 'pagamento_loja', valor, 'Pagou a loja pedido #' + pag.order_id + ' (credito no saldo)', pag.order_id]); } catch(eWev2) {}
      await pool.query('UPDATE users SET credit = COALESCE(credit,0) - $1 WHERE username=$2', [valor, pag.loja_user]); try { const lojaIdRes = await pool.query('SELECT id FROM users WHERE username=$1', [pag.loja_user]); if (lojaIdRes.rows.length > 0) { await pool.query('INSERT INTO loja_wallet_events (loja_id, tipo, valor, descricao, order_id) VALUES ($1,$2,$3,$4,$5)', [lojaIdRes.rows[0].id, 'pagamento_motoboy', valor, 'Motoboy ' + pag.motoboy_name + ' pagou R$ ' + valor.toFixed(2) + ' em dinheiro (pedido #' + pag.order_id + ') - ACEITO', pag.order_id]); } } catch(eWevLoja) {}
      const motInfo = await pool.query('SELECT telegram_id FROM users WHERE id=$1', [pag.motoboy_id]);
      if (motInfo.rows.length > 0 && motInfo.rows[0].telegram_id && bot) {
        const msg = String.fromCodePoint(9989) + ' Pagamento ACEITO! R$ ' + valor.toFixed(2) + ' creditado no seu saldo.';
        bot.sendMessage(motInfo.rows[0].telegram_id, msg).catch(()=>{});
      }
    }
    res.json({ ok: true, decisao });
  } catch(e) { res.status(500).json({ error: e.message }); }
});

app.get('/pagamento-restaurante/loja/:username', async (req, res) => {
    try {
          const now = Date.now();
          const r = await pool.query(
                  "SELECT * FROM pagamento_restaurante WHERE loja_user=$1 AND status='pendente' AND expires_at > $2 ORDER BY created_at DESC LIMIT 1",
                  [req.params.username, now]
                );
          res.json(r.rows.length > 0 ? r.rows[0] : null);
    } catch(e) { res.status(500).json({ error: e.message }); }
});

async function checkAndLaunchOrders() {
  try {
    const now = Date.now();
    const r = await pool.query("SELECT * FROM orders WHERE status='em_preparo' AND launch_at > 0 AND launch_at <= $1 AND so_cardapio IS NOT TRUE", [now]);
    for (const pedido of r.rows) {
      await pool.query("UPDATE orders SET status='pendente', pending_until=$1 WHERE id=$2", [now + 15000, pedido.id]);
      if (bot) {
        let lojaNome = _txtPuro(pedido.loja_name);
        if (!lojaNome && pedido.loja_user) {
          const lr = await pool.query("SELECT name FROM users WHERE username=$1", [pedido.loja_user]);
          if (lr.rows.length > 0) lojaNome = lr.rows[0].name;
        }
        lojaNome = lojaNome || pedido.loja_user;
        const pagLabel = ({dinheiro:'Dinheiro',maquina:'Maquina',pix:'PAG online',pix_direto:'PAG online'}[pedido.tipo_pagamento] || pedido.tipo_pagamento || '-');
        const msgAuto = `Pedido #${pedido.id} DISPONIVEL - Lancamento Automatico!\n\nLoja: ${lojaNome}\nPagamento: ${pagLabel}\nMotoboy ganha: R$ ${parseFloat(pedido.valor_motoboy).toFixed(2)}\nDistancia: ${pedido.distancia} km\n\nTimer expirou - pedido agora no sistema!`;
        const groupId = process.env.TELEGRAM_GROUP_ID;
        if (groupId) bot.sendMessage(groupId, msgAuto).catch(() => {});
        const motoboys = await pool.query("SELECT id, telegram_id FROM users WHERE role='motoboy' AND online=true AND telegram_id IS NOT NULL AND (blocked IS NOT TRUE) AND (blocked_until IS NULL OR blocked_until <= (EXTRACT(EPOCH FROM NOW()) * 1000)::BIGINT)");
        (await _filtrarSaldoPedido(motoboys.rows, pedido)).forEach(mb => bot.sendMessage(mb.telegram_id, msgAuto).catch(() => {})); sendPushToOnlineMotoboys('🛵 Pedido disponível!', 'Pedido #' + pedido.id + ' - ' + lojaNome + ' - R$ ' + parseFloat(pedido.valor_motoboy).toFixed(2), { orderId: pedido.id });
      }
      console.log(`[JOB] Pedido #${pedido.id} lancado automaticamente.`);
          // Notificar grupo WhatsApp quando pedido fica disponivel (pendente - auto-launch)
          try {
            const botUrlGroupA = process.env.BOT_URL;
            const botSecretGroupA = process.env.BOT_SECRET;
            if (botUrlGroupA && botSecretGroupA) {
              let lojaNomeAuto = _txtPuro(pedido.loja_name || pedido.loja_user);
              const pagLabelAuto = ({dinheiro:'Dinheiro',maquina:'Maquina',pix:'PAG online',pix_direto:'PAG online'}[pedido.tipo_pagamento] || pedido.tipo_pagamento || '-');
              const msgGroupAuto = '\uD83D\uDEF5 Pedido Dispon\u00EDvel!\n' +
                '\uD83D\uDCE6 Pedido #' + pedido.id + ' \u2014 ' + lojaNomeAuto + '\n' +
                '\uD83D\uDCCD Coleta: ' + _bairroColeta(pedido) + '\n' +
                '\uD83C\uDFE0 Entrega: ' + (pedido.bairro_destino || '') +
                _linhaRetornoWpp(pedido) + _linhasKmGanho(pedido.distancia, pedido.valor_motoboy);
              axios.post(botUrlGroupA + '/api/send-group-message',
                { message: msgGroupAuto, mentionAll: process.env.GRUPO_MARCAR_TODOS === '1' },
                { headers: { 'x-bot-secret': botSecretGroupA } }
              ).catch(e => console.error('[BOT] Erro msg grupo auto-launch:', e.message));
              const msgGroupAuto2 = _msgDisponivelSecundario(pedido, lojaNomeAuto);
              if (_grupo2Permitido(pedido)) axios.post(botUrlGroupA + '/api/send-group-message',
                { message: msgGroupAuto2, grupo: 'secundario' },
                { headers: { 'x-bot-secret': botSecretGroupA } }
              ).catch(e => console.error('[BOT] Erro msg grupo2 auto-launch:', e.message));
            }
          } catch(eGroupAuto) { console.error('[BOT] Erro geral grupo auto-launch:', eGroupAuto.message); }
    }
  } catch(e) { console.error('[JOB] Erro ao lancar pedidos:', e.message); }
}

async function checkPendingOrdersAlert() {
  try {
    const rp = await pool.query("SELECT id, loja_name, cod_pedido FROM orders WHERE status='pendente' AND created_at < NOW() - INTERVAL '10 minutes' AND notified_admin IS NOT TRUE");
    for (const ord of rp.rows) {
      if (bot) await bot.sendMessage(ADMIN_ID, '\u23F0 Pedido Pendente +10min!\n\nPedido #' + ord.id + '\nLoja: ' + (ord.loja_name || '-') + '\nCodigo: ' + (ord.cod_pedido || '-') + '\n\nAcesse o painel admin.').catch(function(){});
      await pool.query('UPDATE orders SET notified_admin=true WHERE id=$1', [ord.id]);
    }
  } catch(e) { console.error('[JOB] checkPendingOrders:', e.message); }
}


async function expirePagamentosRestaurante() {
  try {
    await pool.query("UPDATE pagamento_restaurante SET status='expirado' WHERE status='pendente' AND expires_at <= $1", [Date.now()]);
  } catch(e) {}
}
app.get('/migrate-db', async (req, res) => {
  try {
    await pool.query(`CREATE TABLE IF NOT EXISTS pagamento_restaurante (
      id SERIAL PRIMARY KEY,
      order_id INTEGER NOT NULL,
      motoboy_id INTEGER NOT NULL,
      motoboy_name VARCHAR(100),
      loja_user VARCHAR(50) NOT NULL,
      valor DECIMAL NOT NULL,
      status VARCHAR(20) DEFAULT 'pendente',
      expires_at BIGINT NOT NULL,
      created_at TIMESTAMP DEFAULT NOW()
    )`);
    await pool.query(`CREATE TABLE IF NOT EXISTS motoboy_wallet_events (
      id SERIAL PRIMARY KEY,
      motoboy_id INTEGER NOT NULL,
      tipo VARCHAR(30) NOT NULL,
      valor DECIMAL DEFAULT 0,
      descricao TEXT,
      order_id INTEGER,
      created_at TIMESTAMP DEFAULT NOW()
    )`);
    res.json({ ok: true, msg: 'table ok' });
  } catch(e) {
    res.status(500).json({ error: e.message });
  }
});

// ===== ENDPOINT RASTREAMENTO MOTOBOYS =====
app.get('/api/motoboys/localizacoes', async (req, res) => {
    try {
          const result = await pool.query(`SELECT id, name as nome, lat as latitude, lng as longitude, online, last_location_update as atualizado_em FROM users WHERE role = 'motoboy' AND blocked = false AND lat IS NOT NULL AND lng IS NOT NULL ORDER BY online DESC, name ASC`);
          res.json(result.rows);
        } catch (e) {
          res.status(500).json({ error: e.message });
        }
  });

app.post('/api/motoboys/localizacao', async (req, res) => {
    const { motoboy_id, latitude, longitude } = req.body;
    if (!motoboy_id || !latitude || !longitude) return res.status(400).json({ error: 'Dados incompletos' });
    try {
          await pool.query('UPDATE users SET lat=$1, lng=$2, last_location_update=NOW() WHERE id=$3 AND role=$4', [latitude, longitude, motoboy_id, 'motoboy']);
          res.json({ ok: true });
        } catch (e) {
          res.status(500).json({ error: e.message });
        }
  });
// ===== FOTO DA LOJA =====
app.post('/update-foto', async (req, res) => {
  const { username, foto_url } = req.body;
  if (!username) return res.status(400).json({ error: 'username obrigatorio' });
  try {
    await pool.query('UPDATE users SET foto_url=$1 WHERE username=$2', [foto_url || null, username]);
    res.json({ ok: true });
  } catch(e) {
    res.status(500).json({ error: e.message });
  }
});
// ===== CATEGORIAS =====
app.get('/categorias', async (req, res) => {
  const { loja_id } = req.query;
  if (!loja_id) return res.status(400).json({ error: 'loja_id obrigatorio' });
  try {
    const r = await pool.query('SELECT id, nome, ordem FROM categorias_loja WHERE loja_id=$1 ORDER BY ordem ASC, id ASC', [loja_id]);
    res.json(r.rows);
  } catch(e) { res.status(500).json({ error: e.message }); }
});
app.post('/categorias', async (req, res) => {
  const { loja_id, nome } = req.body;
  if (!loja_id || !nome) return res.status(400).json({ error: 'loja_id e nome obrigatorios' });
  try {
    const r = await pool.query('INSERT INTO categorias_loja (loja_id, nome) VALUES ($1, $2) RETURNING id, nome', [loja_id, nome]);
    res.json({ ok: true, categoria: r.rows[0] });
  } catch(e) { res.status(500).json({ error: e.message }); }
});
app.delete('/categorias/:id', async (req, res) => {
  const { id } = req.params;
  const { loja_id } = req.body;
  if (!loja_id) return res.status(400).json({ error: 'loja_id obrigatorio' });
  try {
    await pool.query('DELETE FROM categorias_loja WHERE id=$1 AND loja_id=$2', [id, loja_id]);
    res.json({ ok: true });
  } catch(e) { res.status(500).json({ error: e.message }); }
});
app.put('/categorias/ordem', async (req, res) => {
  const { loja_id, ordem } = req.body;
  if (!loja_id || !Array.isArray(ordem)) return res.status(400).json({ error: 'loja_id e ordem obrigatorios' });
  try {
    for (let i = 0; i < ordem.length; i++) {
      await pool.query('UPDATE categorias_loja SET ordem=$1 WHERE id=$2 AND loja_id=$3', [i, ordem[i], loja_id]);
    }
    res.json({ ok: true });
  } catch(e) { res.status(500).json({ error: e.message }); }
});
// ===== FIM CATEGORIAS =====

// ===== FIM FOTO DA LOJA =====

// ===== FIM ENDPOINT RASTREAMENTO =====
async function checkLojaAutoOffline() {
  try {
    // Horario de Brasilia = UTC-3
    const now = new Date();
    const brOffset = -3 * 60; // minutos
    const brTime = new Date(now.getTime() + brOffset * 60 * 1000);
    const hhmm = brTime.toISOString().slice(11, 16); const hoje = brTime.toISOString().slice(0,10); // HH:MM e data em horario de Brasilia
    const res = await pool.query(
      "SELECT id, loja_horario_offline, loja_fechamento_ultimo_dia FROM users WHERE role='loja' AND loja_online=true AND loja_horario_offline IS NOT NULL"
    );
    for (const row of res.rows) {
      const agendado = row.loja_horario_offline;
      if (agendado && agendado <= hhmm && row.loja_fechamento_ultimo_dia !== hoje) {
        await pool.query(
          "UPDATE users SET loja_online=false, loja_fechamento_ultimo_dia=$2 WHERE id=$1",
          [row.id, hoje]
        );
        console.log('[JOB] Loja id=' + row.id + ' fechada. Agendado=' + agendado + ' HoraBrasilia=' + hhmm);
      }
    }
  } catch(e) { console.error('[JOB] checkLojaAutoOffline:', e.message); }
}

async function checkLojaHorarioSemanal() {
  try {
    const now = new Date();
    const brOffset = -3 * 60; // minutos
    const brTime = new Date(now.getTime() + brOffset * 60 * 1000);
    const nowH = brTime.toISOString().slice(11, 16);
    const dowHoje = brTime.getUTCDay();
    const dowOntem = (dowHoje + 6) % 7;
    const res = await pool.query(
      "SELECT id, loja_online, loja_horarios_semana FROM users WHERE role='loja' AND loja_horario_automatico=true AND loja_horarios_semana IS NOT NULL"
    );
    for (const row of res.rows) {
      let schedule;
      try { schedule = JSON.parse(row.loja_horarios_semana); } catch(eSched) { continue; }
      const hoje = schedule[dowHoje] || [];
      const ontem = schedule[dowOntem] || [];
      let deveAbrir = false;
      for (const t of hoje) {
        if (!t || !t.abertura || !t.fechamento) continue;
        if (t.abertura < t.fechamento) { if (nowH >= t.abertura && nowH < t.fechamento) deveAbrir = true; }
        else { if (nowH >= t.abertura) deveAbrir = true; }
      }
      if (!deveAbrir) {
        for (const t of ontem) {
          if (!t || !t.abertura || !t.fechamento) continue;
          if (t.abertura > t.fechamento && nowH < t.fechamento) deveAbrir = true;
        }
      }
      if (deveAbrir !== !!row.loja_online) {
        if (deveAbrir) {
          const check = await verificarPerfilLojaCompleto(row.id);
          if (!check.ok) {
            console.log('[JOB] Loja id=' + row.id + ' horario diz abrir mas perfil incompleto (' + check.faltando.join('; ') + ') - mantida OFFLINE');
            continue;
          }
        }
        await pool.query("UPDATE users SET loja_online=$2 WHERE id=$1", [row.id, deveAbrir]);
        console.log('[JOB] Loja id=' + row.id + ' horario semanal -> ' + (deveAbrir ? 'ONLINE' : 'OFFLINE') + ' HoraBrasilia=' + nowH);
      }
    }
  } catch(e) { console.error('[JOB] checkLojaHorarioSemanal:', e.message); }
}


// ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ
// MERCADO PAGO - SOLICITAR SALDO (PIX)
// ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ

// Criar tabela de recargas MP
async function initMPTable() {
  try {
    await pool.query(`CREATE TABLE IF NOT EXISTS mp_recargas (
      id SERIAL PRIMARY KEY,
      user_id INTEGER NOT NULL,
      payment_id VARCHAR(100),
      valor DECIMAL NOT NULL,
      status VARCHAR(30) DEFAULT 'pendente',
      pix_code TEXT,
      created_at TIMESTAMP DEFAULT NOW(),
      updated_at TIMESTAMP DEFAULT NOW()
    )`);
  } catch(e) { console.log('[MP] Tabela mp_recargas:', e.message); }
}
const _mpTabelaPronta = initMPTable();

// POST /mercadopago/gerar-pix ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ gera cobranca PIX para recarga de saldo
app.post('/mercadopago/gerar-pix', async (req, res) => {
  try {
    const { valor, userId, userName, userEmail } = req.body;
    const MP_TOKEN = process.env.MP_ACCESS_TOKEN;
    if (!MP_TOKEN) return res.status(500).json({ error: 'MP_ACCESS_TOKEN nao configurado no servidor.' });
    if (!valor || parseFloat(valor) < 10) return res.status(400).json({ error: 'Valor minimo e R$ 10,00' });

    const payload = {
      transaction_amount: parseFloat(valor),
      description: 'Recarga FlashDrop - ' + (userName || 'Loja'),
      payment_method_id: 'pix',
      payer: {
        email: userEmail || (userId + '@flashdrop.app'),
        first_name: (userName || 'Cliente').split(' ')[0],
        last_name: (userName || 'Cliente').split(' ').slice(1).join(' ') || 'FlashDrop',
        identification: { type: 'CPF', number: '00000000000' }
      },
      notification_url: 'https://flashdrop-backend-production.up.railway.app/mercadopago/webhook',
      metadata: { user_id: userId, tipo: 'recarga_saldo' },
      // 30 min no Adicionar Saldo; o robo do WhatsApp manda minutos=10
      date_of_expiration: new Date(Date.now() + Math.min(30, Math.max(5, parseInt((req.body || {}).minutos, 10) || 30)) * 60 * 1000).toISOString()
    };

    const mpRes = await axios.post('https://api.mercadopago.com/v1/payments', payload, {
      headers: {
        'Authorization': 'Bearer ' + MP_TOKEN,
        'Content-Type': 'application/json',
        'X-Idempotency-Key': 'fd-' + userId + '-' + Date.now()
      }
    });

    const payment = mpRes.data;
    const pixData = payment.point_of_interaction?.transaction_data;

    // Salvar no banco
    await pool.query(
      'INSERT INTO mp_recargas (user_id, payment_id, valor, status, pix_code) VALUES ($1,$2,$3,$4,$5)',
      [userId, String(payment.id), parseFloat(valor), payment.status, pixData?.qr_code || null]
    );

    return res.json({
      payment_id: payment.id,
      status: payment.status,
      pix_code: pixData?.qr_code,
      qr_code_base64: pixData?.qr_code_base64,
      expiry: payment.date_of_expiration,
      valor: parseFloat(valor)
    });

  } catch(err) {
    console.error('[MP] Erro gerar PIX:', err.response?.data || err.message);
    const errMsg = err.response?.data?.message || err.response?.data?.cause?.[0]?.description || err.message;
    return res.status(500).json({ error: errMsg });
  }
});

// GET /mercadopago/status/:paymentId ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ verifica status do pagamento
app.get('/mercadopago/status/:paymentId', async (req, res) => {
  try {
    const MP_TOKEN = process.env.MP_ACCESS_TOKEN;
    if (!MP_TOKEN) return res.status(500).json({ error: 'MP_ACCESS_TOKEN nao configurado.' });

    const mpRes = await axios.get('https://api.mercadopago.com/v1/payments/' + req.params.paymentId, {
      headers: { 'Authorization': 'Bearer ' + MP_TOKEN }
    });

    const p = mpRes.data;
    // Polling da loja: se o MP ja aprovou, credita aqui mesmo (funcao unica, nunca duas vezes). Erro aqui nao quebra a resposta.
    if (p.status === 'approved') { try { await _creditarRecarga(String(p.id), 'polling', p); } catch (eCred) { console.error('[MP] Credito pelo polling falhou (' + p.id + '):', eCred.message); } }
    return res.json({ payment_id: p.id, status: p.status, valor: p.transaction_amount });
  } catch(err) {
    return res.status(500).json({ error: err.response?.data?.message || err.message });
  }
});

// POST /mercadopago/webhook ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ recebe notificacao do MP e credita saldo automaticamente
app.post('/mercadopago/webhook', async (req, res) => {
  // Aceita o id no corpo (webhook: {type:'payment', data:{id}}) e na URL (?data.id=..&type=payment ou IPN ?id=..&topic=payment).
  // Invalido/nao relacionado (outro topico, sem id, pagamento que nao e recarga) -> 200. Erro ao processar -> 500 (o MP tenta de novo).
  const b = req.body || {}, q = req.query || {};
  const tipo = String(b.type || b.topic || q.type || q.topic || (String(b.action || '').startsWith('payment') ? 'payment' : '') || '');
  const id = (b.data && b.data.id) || q['data.id'] || (q.data && q.data.id) || (tipo === 'payment' ? (q.id || b.id) : null);
  if (tipo !== 'payment' || !id || !/^\d+$/.test(String(id))) return res.status(200).json({ received: true });
  try {
    const r = await _creditarRecarga(String(id), 'webhook');
    return res.status(200).json({ received: true, resultado: r.resultado });
  } catch (err) {
    console.error('[MP] Webhook error (' + id + '):', err.message);
    return res.status(500).json({ received: false });
  }
});

// ===== CREDITO DA RECARGA: funcao unica (webhook, polling e verificacao periodica) =====
// Confere no MP (aprovado; valor e loja iguais aos gravados na criacao) e, numa transacao, troca pendente -> aprovado com
// UPDATE ... WHERE status pendente RETURNING. So credita o saldo e grava o extrato se essa troca acontecer: nunca duas vezes.
const _MP_PENDENTES = ['pending', 'pendente', 'in_process', 'authorized'];
const _MP_FINAIS_SEM_CREDITO = ['rejected', 'cancelled', 'refunded', 'charged_back', 'expired'];
// Pagamentos aprovados no MP que o admin ja cobriu com ajuste manual: marca aprovado SEM creditar (nunca em dobro).
const _MP_COBERTOS_MANUAL = { '187766074483': 'coberto por ajuste manual do admin em 10/11 11:52' };
async function _marcarCobertoManual(paymentId) {
  const r = await pool.query('UPDATE mp_recargas SET status=$1, obs=$2, updated_at=NOW() WHERE payment_id=$3 AND status = ANY($4::text[]) RETURNING id', ['aprovado', _MP_COBERTOS_MANUAL[paymentId], paymentId, _MP_PENDENTES]);
  if (r.rows.length) console.log('[MP] Recarga ' + paymentId + ' marcada como aprovada SEM credito (' + _MP_COBERTOS_MANUAL[paymentId] + ')');
}
async function _mpMigracoesRecarga() {
  try { await pool.query('ALTER TABLE mp_recargas ADD COLUMN IF NOT EXISTS obs TEXT'); } catch (e) { console.error('[MP] coluna obs:', e.message); }
  for (const pid of Object.keys(_MP_COBERTOS_MANUAL)) { try { await _marcarCobertoManual(pid); } catch (e) { console.error('[MP] marcar coberto ' + pid + ':', e.message); } }
}
let _mpMigracaoPronta = _mpTabelaPronta.then(() => _mpMigracoesRecarga()).catch((e) => console.error('[MP] migracao recarga:', e.message));
setTimeout(() => { _verificarRecargasPendentes(); setInterval(_verificarRecargasPendentes, 3 * 60 * 1000); }, 60 * 1000);
async function _mpPagamento(paymentId) {
  const MP_TOKEN = process.env.MP_ACCESS_TOKEN;
  if (!MP_TOKEN) throw new Error('MP_ACCESS_TOKEN nao configurado');
  const r = await axios.get('https://api.mercadopago.com/v1/payments/' + encodeURIComponent(paymentId), { headers: { 'Authorization': 'Bearer ' + MP_TOKEN }, timeout: 15000 });
  return r.data;
}
async function _creditarRecarga(paymentId, origem, pagamentoJa) {
  await _mpMigracaoPronta;
  const reg = (await pool.query('SELECT * FROM mp_recargas WHERE payment_id=$1 ORDER BY id LIMIT 1', [String(paymentId)])).rows[0];
  if (!reg) return { resultado: 'nao_e_recarga' };
  if (_MP_COBERTOS_MANUAL[String(paymentId)]) { await _marcarCobertoManual(String(paymentId)); return { resultado: 'coberto_manual' }; }
  if (!_MP_PENDENTES.includes(reg.status)) return { resultado: 'ja_processada', status: reg.status };
  const p = pagamentoJa || await _mpPagamento(paymentId);
  if (!p || String(p.id) !== String(paymentId)) throw new Error('resposta do MP sem o pagamento');
  if (p.status !== 'approved') {
    if (_MP_FINAIS_SEM_CREDITO.includes(p.status)) await pool.query('UPDATE mp_recargas SET status=$1, updated_at=NOW() WHERE payment_id=$2 AND status = ANY($3::text[])', [p.status, String(paymentId), _MP_PENDENTES]);
    return { resultado: 'nao_aprovado', status: p.status };
  }
  const valorMp = Math.round((parseFloat(p.transaction_amount) || 0) * 100) / 100;
  const valorReg = Math.round((parseFloat(reg.valor) || 0) * 100) / 100;
  const lojaMp = p.metadata && p.metadata.user_id != null ? String(p.metadata.user_id) : null;
  if (valorMp !== valorReg || lojaMp !== String(reg.user_id)) {
    console.error('[MP] Recarga ' + paymentId + ' DIVERGENTE (nao creditada): valor MP ' + valorMp + ' x gravado ' + valorReg + '; loja MP ' + lojaMp + ' x gravada ' + reg.user_id);
    return { resultado: 'divergente' };
  }
  const cli = await pool.connect();
  try {
    await cli.query('BEGIN');
    const up = await cli.query("UPDATE mp_recargas SET status='aprovado', updated_at=NOW() WHERE payment_id=$1 AND status = ANY($2::text[]) RETURNING user_id, valor", [String(paymentId), _MP_PENDENTES]);
    if (!up.rows.length) { await cli.query('ROLLBACK'); return { resultado: 'ja_processada' }; }
    const userId = up.rows[0].user_id, valor = Math.round(parseFloat(up.rows[0].valor) * 100) / 100;
    await cli.query('UPDATE users SET credit = COALESCE(credit,0) + $1 WHERE id=$2', [valor, userId]);
    await cli.query('INSERT INTO loja_wallet_events (loja_id, tipo, valor, descricao) VALUES ($1,$2,$3,$4)', [userId, 'recarga_mp', valor, 'Recarga via Mercado Pago - R$ ' + valor.toFixed(2)]);
    await cli.query('COMMIT');
    console.log('[MP] Saldo R$ ' + valor + ' creditado para user_id=' + userId + ' (pagamento ' + paymentId + ', via ' + origem + ')');
    return { resultado: 'creditada', valor, user_id: userId };
  } catch (e) { try { await cli.query('ROLLBACK'); } catch (e2) {} throw e; } finally { cli.release(); }
}
// Verificacao periodica: recargas pendentes das ultimas 24h, uma por vez, com intervalo (limite do MP) e sem rodar sobreposta.
let _mpVerificando = false;
async function _verificarRecargasPendentes() {
  if (_mpVerificando || !process.env.MP_ACCESS_TOKEN) return;
  _mpVerificando = true;
  try {
    await _mpMigracaoPronta;
    const r = await pool.query("SELECT payment_id FROM mp_recargas WHERE status = ANY($1::text[]) AND payment_id IS NOT NULL AND created_at >= NOW() - INTERVAL '24 hours' ORDER BY created_at LIMIT 30", [_MP_PENDENTES]);
    for (const row of r.rows) {
      try { const x = await _creditarRecarga(String(row.payment_id), 'verificacao'); if (x.resultado === 'creditada') console.log('[MP] Verificacao periodica creditou ' + row.payment_id); } catch (e) { console.error('[MP] Verificacao ' + row.payment_id + ':', e.message); }
      await new Promise((ok) => setTimeout(ok, 1500));
    }
  } catch (e) { console.error('[MP] Verificacao periodica:', e.message); } finally { _mpVerificando = false; }
}

// ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ

// GET /mercadopago/historico/:userId ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ retorna historico de recargas dos ultimos 7 dias
app.get('/mercadopago/historico/:userId', async (req, res) => {
  try {
    const { userId } = req.params;
    const r = await pool.query(
      `SELECT id, payment_id, valor, status, created_at, updated_at
       FROM mp_recargas
       WHERE user_id = $1 AND created_at >= NOW() - INTERVAL '7 days'
       ORDER BY created_at DESC LIMIT 20`,
      [userId]
    );
    res.json(r.rows);
  } catch(err) {
    res.status(500).json({ error: err.message });
  }
});


// POST /orders/:id/verificar-na-loja ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ valida se motoboy esta a <= 300m da loja
// Rota iFood conta como 1 pedido no desconto do emprestimo (valor do admin, uma vez por rota, na 1a entrega finalizada).
// Trava no banco (uma linha por rota) para nunca descontar duas vezes, mesmo com duas entregas finalizadas juntas.
// Socorro (rota nova paga pela Flash Drop) nao gera desconto.
async function _colunasEmprestimoRota() {
  try {
    await pool.query('CREATE TABLE IF NOT EXISTS emprestimo_rota_desconto (rota_id INTEGER PRIMARY KEY, criado_em TIMESTAMP DEFAULT NOW())');
    // rotas que ja tiveram desconto antes desta regra: nao descontam de novo
    await pool.query("INSERT INTO emprestimo_rota_desconto (rota_id) SELECT DISTINCT o.rota_id FROM loja_wallet_events e JOIN orders o ON o.id = e.order_id WHERE e.tipo='emprestimo_parcela' AND o.rota_id IS NOT NULL ON CONFLICT DO NOTHING");
  } catch (e) { console.error('[EMPRESTIMO] tabela rota:', e.message); }
}
async function _descontoEmprestimoPermitido(order) {
  if (!order || !order.rota_id) return true; // pedido normal: um desconto por pedido, como sempre
  if (order.rota_socorro) return false;
  try { const r = await pool.query('INSERT INTO emprestimo_rota_desconto (rota_id) VALUES ($1) ON CONFLICT DO NOTHING RETURNING rota_id', [order.rota_id]); return r.rows.length > 0; }
  catch (e) { console.error('[EMPRESTIMO] trava rota:', e.message); return false; }
}
// ===== REGRA DE ACESSO AO EMPRESTIMO (pedido do William, 24/11/2026) =====
// A loja so pode SOLICITAR emprestimo se entregou pelo menos EMPRESTIMO_MIN_PEDIDOS_SEMANA pedidos em CADA uma das ultimas
// EMPRESTIMO_SEMANAS semanas FECHADAS (segunda a domingo, horario de Brasilia; a semana atual nao conta).
// Conta quantidade (nao valor), qualquer forma de pagamento, rota = 1 por entrega; cancelados e so_cardapio nao contam.
// Emprestimo ja ativo continua visivel e pagavel. Para mudar os numeros: altere as duas constantes abaixo e publique.
const EMPRESTIMO_MIN_PEDIDOS_SEMANA = 20;
const EMPRESTIMO_SEMANAS = 5;
function _isoDia(d) { return d.toISOString().slice(0, 10); }
// Semanas fechadas (mais antiga primeiro) e a segunda-feira da semana atual, em datas de Brasilia (YYYY-MM-DD)
function _semanasFechadasSP(agoraMs, qtd) {
  const hoje = new Date(new Date(agoraMs).toLocaleDateString('en-CA', { timeZone: 'America/Sao_Paulo' }) + 'T00:00:00Z');
  const segAtual = new Date(hoje.getTime() - ((hoje.getUTCDay() + 6) % 7) * 86400000);
  const semanas = [];
  for (let i = qtd; i >= 1; i--) { const ini = new Date(segAtual.getTime() - i * 7 * 86400000); semanas.push({ inicio: _isoDia(ini), fim: _isoDia(new Date(ini.getTime() + 6 * 86400000)) }); }
  return { semanas, inicioAtual: _isoDia(segAtual) };
}
async function _elegibilidadeEmprestimo(lojaId, agoraMs) {
  const { semanas, inicioAtual } = _semanasFechadasSP(agoraMs || Date.now(), EMPRESTIMO_SEMANAS);
  const u = (await pool.query("SELECT username FROM users WHERE id=$1", [lojaId])).rows[0];
  const porSemana = {};
  if (u && u.username) {
    const r = await pool.query(
      "SELECT to_char(date_trunc('week', (COALESCE(t_entregue, created_at) AT TIME ZONE 'UTC') AT TIME ZONE 'America/Sao_Paulo'), 'YYYY-MM-DD') AS semana, COUNT(*)::int AS pedidos " +
      "FROM orders WHERE loja_user=$1 AND status='entregue' AND so_cardapio IS NOT TRUE " +
      "AND (COALESCE(t_entregue, created_at) AT TIME ZONE 'UTC') AT TIME ZONE 'America/Sao_Paulo' >= $2::timestamp " +
      "AND (COALESCE(t_entregue, created_at) AT TIME ZONE 'UTC') AT TIME ZONE 'America/Sao_Paulo' < $3::timestamp GROUP BY 1",
      [u.username, semanas[0].inicio + ' 00:00:00', inicioAtual + ' 00:00:00']);
    r.rows.forEach((x) => { porSemana[x.semana] = parseInt(x.pedidos) || 0; });
  }
  const lista = semanas.map((s) => { const pedidos = porSemana[s.inicio] || 0; return { inicio: s.inicio, fim: s.fim, pedidos, ok: pedidos >= EMPRESTIMO_MIN_PEDIDOS_SEMANA }; });
  return { elegivel: lista.length === EMPRESTIMO_SEMANAS && lista.every((s) => s.ok), minimo_por_semana: EMPRESTIMO_MIN_PEDIDOS_SEMANA, semanas_exigidas: EMPRESTIMO_SEMANAS, semanas: lista };
}
// Elegibilidade com as contagens: a loja logada ve a dela; o admin passa ?loja_id=
app.get('/emprestimos/elegibilidade', async (req, res) => {
  try {
    const adm = _tokenDe(req, 'admin'), loja = adm ? null : _tokenDe(req, 'loja');
    const lojaId = adm ? parseInt(req.query.loja_id) : (loja && loja.id);
    if (!lojaId) return res.status(adm ? 400 : 401).json({ error: adm ? 'Informe loja_id.' : 'Faça login.' });
    res.json(Object.assign({ loja_id: lojaId }, await _elegibilidadeEmprestimo(lojaId)));
  } catch (e) { res.status(500).json({ error: e.message }); }
});
async function calcularLimiteEmprestimo(lojaId) { const r = await pool.query('SELECT loja_total_entregues, limite_emprestimo_manual FROM users WHERE id=$1', [lojaId]); if (!r.rows.length) return 0; const manual = r.rows[0].limite_emprestimo_manual; if (manual !== null && manual !== undefined && parseFloat(manual) > 0) return parseFloat(manual); const entregues = parseInt(r.rows[0].loja_total_entregues) || 0; return Math.round(entregues * 0.05 * 100) / 100; } app.get('/emprestimos/limite', async (req, res) => { try { const { loja_id } = req.query; if (!loja_id) return res.status(400).json({ error: 'loja_id obrigatorio' }); const limite = await calcularLimiteEmprestimo(loja_id); const uRes = await pool.query('SELECT credit FROM users WHERE id=$1', [loja_id]); const ativoRes = await pool.query("SELECT * FROM emprestimos_loja WHERE loja_id=$1 AND status='ativo' ORDER BY id DESC LIMIT 1", [loja_id]); const creditoEmprestimo = uRes.rows.length ? (parseFloat(uRes.rows[0].credit) || 0) : 0; const emprestimoAtivo = ativoRes.rows[0] || null; const _eleg = await _elegibilidadeEmprestimo(loja_id); res.json({ limite: limite, credito_emprestimo: creditoEmprestimo, emprestimo_ativo: emprestimoAtivo, elegivel: _eleg.elegivel, pode_solicitar: !emprestimoAtivo && creditoEmprestimo >= 0 && _eleg.elegivel, juros_pct: await _jurosEmprestimoPct(), desconto_entrega: await _descontoEmprestimoValor() }); } catch(e) { res.status(500).json({ error: e.message }); } }); app.post('/emprestimos', async (req, res) => { try { const { loja_id, valor } = req.body; if (!loja_id || !valor || parseFloat(valor) <= 0) return res.status(400).json({ error: 'loja_id e valor sao obrigatorios' }); const ativoRes = await pool.query("SELECT id FROM emprestimos_loja WHERE loja_id=$1 AND status='ativo'", [loja_id]); if (ativoRes.rows.length > 0) return res.status(409).json({ error: 'Voce ja tem um emprestimo ativo. Quite-o antes de solicitar outro.' }); const _elegP = await _elegibilidadeEmprestimo(loja_id); if (!_elegP.elegivel) return res.status(403).json({ error: 'Sua loja ainda nao cumpre a regra para solicitar emprestimo (' + EMPRESTIMO_MIN_PEDIDOS_SEMANA + ' pedidos entregues por semana nas ultimas ' + EMPRESTIMO_SEMANAS + ' semanas).', nao_elegivel: true }); const uRes = await pool.query('SELECT credit FROM users WHERE id=$1', [loja_id]); const creditoAtual = uRes.rows.length ? (parseFloat(uRes.rows[0].credit) || 0) : 0; if (creditoAtual < 0) return res.status(409).json({ error: 'Seu saldo de emprestimo esta negativo. Adicione saldo na loja antes de solicitar outro emprestimo.' }); const limite = await calcularLimiteEmprestimo(loja_id); if (parseFloat(valor) > limite) return res.status(400).json({ error: 'Valor solicitado excede seu limite de R$ ' + limite.toFixed(2) }); const jurosPct = await _jurosEmprestimoPct(); const valorDevido = Math.round(parseFloat(valor) * (1 + jurosPct / 100) * 100) / 100; const r = await pool.query("INSERT INTO emprestimos_loja (loja_id, valor_solicitado, valor_devido, status, juros_pct) VALUES ($1,$2,$3,'pendente',$4) RETURNING *", [loja_id, valor, valorDevido, jurosPct]); let empCriado = r.rows[0]; try { const modoRes = await pool.query('SELECT emprestimo_modo FROM settings WHERE id=1'); const modo = modoRes.rows.length ? modoRes.rows[0].emprestimo_modo : 'manual'; if (modo === 'automatico') { await pool.query("UPDATE emprestimos_loja SET status='ativo', decidido_em=NOW() WHERE id=$1", [empCriado.id]); await pool.query('UPDATE users SET credit = COALESCE(credit,0) + $1 WHERE id=$2', [empCriado.valor_solicitado, empCriado.loja_id]); await pool.query('INSERT INTO loja_wallet_events (loja_id, tipo, valor, descricao) VALUES ($1,$2,$3,$4)', [empCriado.loja_id, 'emprestimo_aprovado', empCriado.valor_solicitado, 'Emprestimo aprovado automaticamente - R$ ' + parseFloat(empCriado.valor_solicitado).toFixed(2) + ' (devendo R$ ' + parseFloat(empCriado.valor_devido).toFixed(2) + ')']); const atualizadoRes = await pool.query('SELECT * FROM emprestimos_loja WHERE id=$1', [empCriado.id]); empCriado = atualizadoRes.rows[0]; } } catch(eAutoEmp) { console.error('[EMPRESTIMO_AUTO] Erro:', eAutoEmp.message); } res.json(empCriado); } catch(e) { res.status(500).json({ error: e.message }); } }); app.get('/emprestimos', async (req, res) => { try { const { loja_id, status } = req.query; let query = 'SELECT e.*, u.name as loja_nome, u.username as loja_username FROM emprestimos_loja e LEFT JOIN users u ON u.id = e.loja_id WHERE 1=1'; const params = []; if (loja_id) { params.push(loja_id); query += ' AND e.loja_id=$' + params.length; } if (status) { params.push(status); query += ' AND e.status=$' + params.length; } query += ' ORDER BY e.criado_em DESC'; const r = await pool.query(query, params); res.json(r.rows); } catch(e) { res.status(500).json({ error: e.message }); } }); app.put('/emprestimos/:id/decidir', async (req, res) => { try { const { acao } = req.body; const r = await pool.query('SELECT * FROM emprestimos_loja WHERE id=$1', [req.params.id]); if (!r.rows.length) return res.status(404).json({ error: 'Emprestimo nao encontrado' }); const emp = r.rows[0]; if (emp.status !== 'pendente') return res.status(409).json({ error: 'Este emprestimo ja foi decidido.' }); if (acao === 'aprovar') { await pool.query("UPDATE emprestimos_loja SET status='ativo', decidido_em=NOW() WHERE id=$1", [emp.id]); await pool.query('UPDATE users SET credit = COALESCE(credit,0) + $1 WHERE id=$2', [emp.valor_solicitado, emp.loja_id]); await pool.query('INSERT INTO loja_wallet_events (loja_id, tipo, valor, descricao) VALUES ($1,$2,$3,$4)', [emp.loja_id, 'emprestimo_aprovado', emp.valor_solicitado, 'Emprestimo aprovado - R$ ' + parseFloat(emp.valor_solicitado).toFixed(2) + ' (devendo R$ ' + parseFloat(emp.valor_devido).toFixed(2) + ')']); } else if (acao === 'rejeitar') { await pool.query("UPDATE emprestimos_loja SET status='rejeitado', decidido_em=NOW() WHERE id=$1", [emp.id]); } else { return res.status(400).json({ error: 'acao deve ser aprovar ou rejeitar' }); } const atualizado = await pool.query('SELECT * FROM emprestimos_loja WHERE id=$1', [emp.id]); res.json(atualizado.rows[0]); } catch(e) { res.status(500).json({ error: e.message }); } }); app.put('/users/:id/limite-emprestimo', async (req, res) => { try { const { limite } = req.body; const valorLimite = (limite === null || limite === undefined || limite === '') ? null : parseFloat(limite); await pool.query('UPDATE users SET limite_emprestimo_manual=$1 WHERE id=$2', [valorLimite, req.params.id]); res.json({ ok: true, limite_emprestimo_manual: valorLimite }); } catch(e) { res.status(500).json({ error: e.message }); } }); app.post('/orders/:id/verificar-na-loja', async (req, res) => {
  try {
    const { lat, lng } = req.body;
    if (!lat || !lng) return res.status(400).json({ error: 'Localizacao nao fornecida.' });

    // Busca o endereco de coleta do pedido
    const orderRes = await pool.query('SELECT endereco_coleta, complemento_coleta FROM orders WHERE id=$1', [req.params.id]);
    if (!orderRes.rows.length) return res.status(404).json({ error: 'Pedido nao encontrado.' });
    const { endereco_coleta, complemento_coleta } = orderRes.rows[0];
    if (!endereco_coleta) return res.status(400).json({ error: 'Pedido sem endereco de coleta.' });

    // Geocodifica o endereco de coleta via Google Maps
    const apiKey = process.env.GOOGLE_MAPS_KEY;
    if (!apiKey) return res.status(500).json({ error: 'API key nao configurada.' });

    let enderecoColetaFmt = endereco_coleta; try { const _ecObj = typeof endereco_coleta === 'string' ? JSON.parse(endereco_coleta) : endereco_coleta; if (_ecObj && typeof _ecObj === 'object') { enderecoColetaFmt = [_ecObj.rua && _ecObj.num ? _ecObj.rua + ', ' + _ecObj.num : (_ecObj.rua || _ecObj.num || ''), _ecObj.bairro, _ecObj.cidade].filter(Boolean).join(', '); } } catch(_eEc) {} const enderecoCompleto = enderecoColetaFmt + (complemento_coleta ? ', ' + complemento_coleta : '') + ', Caxias do Sul, RS';
    const geoUrl = `https://maps.googleapis.com/maps/api/geocode/json?address=${encodeURIComponent(enderecoCompleto)}&key=${apiKey}`;
    const geoResp = await axios.get(geoUrl);
    const geoData = geoResp.data;

    if (!geoData.results || geoData.results.length === 0) {
      // Se nao conseguir geocodificar, libera a chegada (nao bloqueia por falha de API)
      return res.json({ ok: true, distancia: null, aviso: 'Nao foi possivel verificar localizacao, chegada liberada.' });
    }

    const lojaLat = geoData.results[0].geometry.location.lat;
    const lojaLng = geoData.results[0].geometry.location.lng;

    // Calcula distancia haversine em metros
    function haversine(lat1, lon1, lat2, lon2) {
      const R = 6371000; // raio da Terra em metros
      const dLat = (lat2 - lat1) * Math.PI / 180;
      const dLon = (lon2 - lon1) * Math.PI / 180;
      const a = Math.sin(dLat/2) * Math.sin(dLat/2) +
                Math.cos(lat1 * Math.PI / 180) * Math.cos(lat2 * Math.PI / 180) *
                Math.sin(dLon/2) * Math.sin(dLon/2);
      return R * 2 * Math.atan2(Math.sqrt(a), Math.sqrt(1-a));
    }

    const distancia = Math.round(haversine(parseFloat(lat), parseFloat(lng), lojaLat, lojaLng));
    const RAIO = 300; // metros

    if (distancia <= RAIO) {
      return res.json({ ok: true, distancia });
    } else {
      return res.status(400).json({ ok: false, distancia, error: `Voce esta a ${distancia}m da loja. Aproxime-se para registrar a chegada (maximo ${RAIO}m).` });
    }
  } catch(err) {
    console.error('[VERIFICAR-NA-LOJA]', err.message);
    // Em caso de erro tecnico, libera para nao prejudicar o motoboy
    return res.json({ ok: true, distancia: null, aviso: 'Erro na verificacao, chegada liberada.' });
  }
});


// ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ
// MERCADO PAGO - CHECKOUT PRO (pagamento de pedido da loja)
// ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ

// POST /mercadopago/checkout-pedido
// Body: { loja_id, itens:[{nome,preco,qtd}], totalItens, taxaEntrega, totalFinal, nomeCliente }
// Retorna: { checkout_url, preference_id }
app.post('/mercadopago/checkout-pedido', async (req, res) => {
try {
try { const fechMp = await _bloqueioFuncionamento(req); if (fechMp) { if (_cf && (await _cf.modoAgora()).modo) return res.status(403).json({ error: 'Esta forma de pagamento n\u00E3o est\u00E1 dispon\u00EDvel agora. Escolha outra.' }); return res.status(403).json({ error: fechMp.mensagem, fechado: true, proxima_abertura: fechMp.proxima_abertura }); } } catch (eFuncMp) { console.error('[FUNCIONAMENTO] Erro ao verificar (MP):', eFuncMp.message); }
const { loja_id, itens, totalItens, taxaEntrega, totalFinal, nomeCliente } = req.body;
if (!loja_id) return res.status(400).json({ error: 'loja_id obrigatorio' });
if (!totalFinal || parseFloat(totalFinal) <= 0) return res.status(400).json({ error: 'Valor invalido' });

// Buscar token MP: usa token da loja se tiver, senao usa o global do .env
const lojaRes = await pool.query('SELECT mp_access_token, name FROM users WHERE id=$1', [loja_id]);
if (!lojaRes.rows.length) return res.status(404).json({ error: 'Loja nao encontrada' });
const loja = lojaRes.rows[0];
const mpToken = (loja.mp_access_token) || process.env.MP_ACCESS_TOKEN;
if (!mpToken) return res.status(400).json({ error: 'Token Mercado Pago nao configurado no servidor' });

const valor = parseFloat(totalFinal);

// Montar itens da preference
const prefItens = [];
if (Array.isArray(itens) && itens.length > 0) {
itens.forEach(function(it) {
prefItens.push({
title: it.nome || 'Produto',
quantity: parseInt(it.qtd) || 1,
unit_price: parseFloat(it.preco) || 0,
currency_id: 'BRL'
});
});
} else {
prefItens.push({
title: 'Pedido ' + (loja.name || 'FlashDrop'),
quantity: 1,
unit_price: valor,
currency_id: 'BRL'
});
}

// 1) Criar preference (Checkout Pro) para obter checkout_url
const prefPayload = {
items: prefItens,
payer: { name: nomeCliente || 'Cliente' },
payment_methods: { excluded_payment_types: [], installments: 1 },
back_urls: {
success: 'https://flashdrop-frontend-six.vercel.app/cardapio/pagamento-sucesso',
failure: 'https://flashdrop-frontend-six.vercel.app/cardapio/pagamento-falha',
pending: 'https://flashdrop-frontend-six.vercel.app/cardapio/pagamento-pendente'
},
auto_return: 'approved',
notification_url: 'https://flashdrop-backend-production.up.railway.app/mercadopago/webhook-pedido/' + loja_id,
metadata: { loja_id: loja_id, tipo: 'pedido_cardapio' },
statement_descriptor: 'FlashDrop Delivery'
};

const prefRes = await axios.post('https://api.mercadopago.com/checkout/preferences', prefPayload, {
headers: {
'Authorization': 'Bearer ' + mpToken,
'Content-Type': 'application/json',
'X-Idempotency-Key': 'fdpedido-' + loja_id + '-' + Date.now()
}
});
const pref = prefRes.data;

// 2) Criar pagamento PIX para gerar copia e cola
let pixCopiaECola = null;
let pixQrCodeBase64 = null;
let pixPaymentId = null;
try {
const pixPayload = {
transaction_amount: valor,
description: 'Pedido ' + (loja.name || 'FlashDrop'),
payment_method_id: 'pix',
payer: {
email: 'cliente@flashdrop.app',
first_name: (nomeCliente || 'Cliente').split(' ')[0],
last_name: (nomeCliente || 'Cliente').split(' ').slice(1).join(' ') || 'FlashDrop',
identification: { type: 'CPF', number: '00000000000' }
},
notification_url: 'https://flashdrop-backend-production.up.railway.app/mercadopago/webhook-pedido/' + loja_id,
metadata: { loja_id: loja_id, preference_id: pref.id, tipo: 'pedido_cardapio' },
date_of_expiration: new Date(Date.now() + 30 * 60 * 1000).toISOString()
};
const pixRes = await axios.post('https://api.mercadopago.com/v1/payments', pixPayload, {
headers: {
'Authorization': 'Bearer ' + mpToken,
'Content-Type': 'application/json',
'X-Idempotency-Key': 'fdpix-' + loja_id + '-' + Date.now()
}
});
const pixData = pixRes.data.point_of_interaction && pixRes.data.point_of_interaction.transaction_data;
if (pixData) {
pixCopiaECola = pixData.qr_code || null;
pixQrCodeBase64 = pixData.qr_code_base64 || null;
}
// Guarda o payment_id do pagamento pix criado diretamente - e ele que permite
// verificar o pagamento de forma confiavel depois (mesmo mecanismo do "adicionar
// saldo": busca direta GET /v1/payments/:id, em vez de busca por preference_id).
pixPaymentId = pixRes.data.id || null;
} catch(pixErr) {
console.error('[MP-CHECKOUT] Erro ao gerar PIX:', pixErr.response ? JSON.stringify(pixErr.response.data) : pixErr.message);
}

res.json({
checkout_url: pref.init_point,
sandbox_url: pref.sandbox_init_point,
preference_id: pref.id,
pix_copia_cola: pixCopiaECola,
pix_qrcode_base64: pixQrCodeBase64,
pix_payment_id: pixPaymentId
});

} catch(err) {
console.error('[MP-CHECKOUT] Erro:', err.response ? JSON.stringify(err.response.data) : err.message);
const errMsg = err.response && err.response.data && err.response.data.message
? err.response.data.message
: (err.message || 'Erro ao criar checkout');
res.status(500).json({ error: errMsg });
}
});

// POST /mercadopago/webhook-pedido/:loja_id ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ¢ÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂÃÂ webhook de pagamento de pedido (futuro)
app.post('/mercadopago/webhook-pedido/:loja_id', async (req, res) => {
  // Apenas confirma recebimento por enquanto
  // A confirmacao de pagamento e feita pelo polling no frontend
  res.status(200).json({ received: true });
});
// GET /mercadopago/verificar-pagamento-pedido?payment_id=xxx&loja_id=xxx  (ou preference_id=xxx, para pedidos antigos)
app.get('/mercadopago/verificar-pagamento-pedido', async (req, res) => {
try {
const { preference_id, loja_id, payment_id } = req.query;
if ((!preference_id && !payment_id) || !loja_id) return res.status(400).json({ error: 'payment_id (ou preference_id) e loja_id obrigatorios' });
const lojaRes = await pool.query('SELECT mp_access_token FROM users WHERE id=$1', [loja_id]);
if (!lojaRes.rows.length) return res.status(400).json({ error: 'Loja nao encontrada' });
const mpToken = (lojaRes.rows[0] && lojaRes.rows[0].mp_access_token) || process.env.MP_ACCESS_TOKEN;
if (!mpToken) return res.status(400).json({ error: 'Token Mercado Pago nao configurado no servidor' });

// Mesmo mecanismo usado no "Adicionar Saldo" da loja (GET /mercadopago/status/:paymentId):
// busca DIRETA do pagamento pelo payment_id. E o jeito confiavel de verificar, porque
// busca exatamente o pagamento que foi criado - nao depende do MP indexar o pagamento
// pelo preference_id (que e o que falhava antes).
if (payment_id) {
try {
const pr = await axios.get('https://api.mercadopago.com/v1/payments/' + payment_id, {
headers: { 'Authorization': 'Bearer ' + mpToken }
});
const p = pr.data;
if (p && p.status === 'approved') {
return res.json({ pago: true, payment_id: p.id, valor: p.transaction_amount, status: p.status });
}
return res.json({ pago: false, status: p ? p.status : null });
} catch(e0) {
console.error('[MP-VER] payment_id lookup err:', e0.response ? JSON.stringify(e0.response.data) : e0.message);
// se der erro na busca direta, cai no fallback por preference_id abaixo (se disponivel)
}
}

// Fallback (pedidos antigos, sem payment_id salvo): busca por preference_id
let aprovado = null;
if (preference_id) {
try {
const sr1 = await axios.get('https://api.mercadopago.com/v1/payments/search', {
headers: { 'Authorization': 'Bearer ' + mpToken },
params: { preference_id: preference_id, sort: 'date_created', criteria: 'desc', limit: 10 }
});
const p1 = sr1.data && sr1.data.results ? sr1.data.results : [];
aprovado = p1.find(p => p.status === 'approved');
} catch(e1) { console.error('[MP-VER] search err:', e1.message); }
}
if (aprovado) {
return res.json({ pago: true, payment_id: aprovado.id, valor: aprovado.transaction_amount, status: aprovado.status });
}
return res.json({ pago: false });
} catch (err) {
console.error('[MP-VER] Erro:', err.response ? JSON.stringify(err.response.data) : err.message);
return res.status(500).json({ error: err.message });
}
});
// ROTAS RASTREAMENTO

// Calcula distancia em metros entre duas coordenadas (formula de haversine)
function haversineMetros(lat1, lon1, lat2, lon2) {
  const R = 6371000; // raio da Terra em metros
  const dLat = (lat2 - lat1) * Math.PI / 180;
  const dLon = (lon2 - lon1) * Math.PI / 180;
  const a = Math.sin(dLat/2) * Math.sin(dLat/2) +
            Math.cos(lat1 * Math.PI / 180) * Math.cos(lat2 * Math.PI / 180) *
            Math.sin(dLon/2) * Math.sin(dLon/2);
  return R * 2 * Math.atan2(Math.sqrt(a), Math.sqrt(1-a));
}

const RAIO_CHEGADA_AUTO = 100; // metros - raio para chegada automatica (coleta e entrega). Aumentado de 50 para 100 para dar mais margem à imprecisão normal do GPS de celular.

// Chegada agrupada: marca como 'na_loja' os outros pedidos do motoboy na mesma loja que ainda
// estao 'aceito' sem chegada. Cada um passa pela rota PUT /orders/:id normal (mesmos campos,
// eventos e notificacoes, uma vez por pedido); o marcador _chegada_agrupada evita repropagar.
async function marcarChegadaPedidosMesmaLoja(motoboyId, lojaUser, pedidoOrigemId, auto) {
  try {
    const r = await pool.query("SELECT id FROM orders WHERE motoboy_id=$1 AND loja_user=$2 AND id<>$3 AND status='aceito' AND t_na_loja IS NULL ORDER BY id", [motoboyId, lojaUser, pedidoOrigemId]);
    for (const o of r.rows) {
      try {
        const body = { status: 'na_loja', t_na_loja: new Date().toISOString(), _chegada_agrupada: true };
        if (auto) body.chegada_loja_auto = true;
        await axios.put(`http://localhost:${PORT}/orders/${o.id}`, body);
        console.log('[CHEGADA-AGRUPADA] Pedido #' + o.id + ' -> na_loja junto com o pedido #' + pedidoOrigemId + ' (mesmo motoboy e mesma loja)');
      } catch (ePut) { console.error('[CHEGADA-AGRUPADA] Erro no pedido #' + o.id + ':', ePut.message); }
    }
  } catch (e) { console.error('[CHEGADA-AGRUPADA] Erro geral:', e.message); }
}

// Verifica se o motoboy chegou perto do ponto de coleta ou de entrega do pedido
// e, se sim, avanca o status automaticamente chamando a mesma rota PUT /orders/:id
// usada pelo botao manual (mesma logica, mesmas notificacoes). Nunca deve derrubar
// o ping de localizacao caso algo de errado aqui - por isso tudo fica em try/catch
// e e chamado sem travar a resposta do ping.
// Chegada automatica para TODOS os pedidos ativos do motoboy (o app manda so um order_id junto com a localizacao).
// aceito -> na_loja (perto da coleta) e coletado -> no_cliente (perto da entrega de CADA pedido), em qualquer ordem.
// Um pedido por vez (evita duas transicoes simultaneas do mesmo pedido); o PUT ja nao repete avisos se o status nao mudou.
const _chegadaEmAndamento = new Set();
async function verificarChegadaAutomaticaMotoboy(motoboyId, lat, lng, orderIdExtra) {
  try {
    const latN = parseFloat(lat), lngN = parseFloat(lng);
    if (isNaN(latN) || isNaN(lngN) || !motoboyId) return;
    const r = await pool.query("SELECT id, status, coleta_lat, coleta_lng, entrega_lat, entrega_lng, rota_retorno FROM orders WHERE motoboy_id=$1 AND status IN ('aceito','coletado') ORDER BY id", [motoboyId]);
    for (const ord of r.rows) {
      let alvo = null, la = null, ln = null;
      if (ord.status === 'aceito') { alvo = 'na_loja'; la = ord.coleta_lat; ln = ord.coleta_lng; }
      else if (ord.status === 'coletado') { alvo = 'no_cliente'; la = ord.rota_retorno === 'pendente' ? ord.coleta_lat : ord.entrega_lat; ln = ord.rota_retorno === 'pendente' ? ord.coleta_lng : ord.entrega_lng; }
      if (!alvo || la === null || la === undefined || ln === null || ln === undefined) continue;
      const dist = haversineMetros(latN, lngN, parseFloat(la), parseFloat(ln));
      if (!(dist <= RAIO_CHEGADA_AUTO)) continue;
      const chave = ord.id + ':' + alvo;
      if (_chegadaEmAndamento.has(chave)) continue;
      _chegadaEmAndamento.add(chave);
      try {
        const corpo = alvo === 'na_loja' ? { status: 'na_loja', t_na_loja: new Date().toISOString(), chegada_loja_auto: true } : { status: 'no_cliente', t_no_cliente: new Date().toISOString(), chegada_cliente_auto: true };
        await axios.put('http://localhost:' + PORT + '/orders/' + ord.id, corpo);
        console.log('[CHEGADA-AUTO] Pedido #' + ord.id + ' -> ' + alvo + ' automatico (' + Math.round(dist) + 'm, motoboy ' + motoboyId + (String(orderIdExtra || '') !== String(ord.id) ? ', sem order_id deste pedido' : '') + ')');
      } catch (ePut) { console.error('[CHEGADA-AUTO] Erro ao avancar #' + ord.id + ' para ' + alvo + ':', ePut.message); }
      finally { _chegadaEmAndamento.delete(chave); }
    }
  } catch (e) { console.error('[CHEGADA-AUTO] Erro geral (motoboy ' + motoboyId + '):', e.message); }
}
async function verificarChegadaAutomatica(orderId, lat, lng) {
  try {
    const latN = parseFloat(lat), lngN = parseFloat(lng);
    if (isNaN(latN) || isNaN(lngN)) return;
    const oRes = await pool.query('SELECT status, coleta_lat, coleta_lng, entrega_lat, entrega_lng FROM orders WHERE id=$1', [orderId]);
    if (!oRes.rows.length) return;
    const ord = oRes.rows[0];

    if (ord.status === 'aceito' && ord.coleta_lat !== null && ord.coleta_lat !== undefined && ord.coleta_lng !== null && ord.coleta_lng !== undefined) {
      const dist = haversineMetros(latN, lngN, parseFloat(ord.coleta_lat), parseFloat(ord.coleta_lng));
      if (dist <= RAIO_CHEGADA_AUTO) {
        try {
          await axios.put(`http://localhost:${PORT}/orders/${orderId}`, { status: 'na_loja', t_na_loja: new Date().toISOString(), chegada_loja_auto: true });
          console.log('[CHEGADA-AUTO] Pedido #' + orderId + ' -> na_loja automatico (' + Math.round(dist) + 'm)');
        } catch (ePut) { console.error('[CHEGADA-AUTO] Erro ao avancar na_loja:', ePut.message); }
      }
    } else if (ord.status === 'coletado' && ord.entrega_lat !== null && ord.entrega_lat !== undefined && ord.entrega_lng !== null && ord.entrega_lng !== undefined) {
      const dist = haversineMetros(latN, lngN, parseFloat(ord.entrega_lat), parseFloat(ord.entrega_lng));
      if (dist <= RAIO_CHEGADA_AUTO) {
        try {
          await axios.put(`http://localhost:${PORT}/orders/${orderId}`, { status: 'no_cliente', t_no_cliente: new Date().toISOString(), chegada_cliente_auto: true });
          console.log('[CHEGADA-AUTO] Pedido #' + orderId + ' -> no_cliente automatico (' + Math.round(dist) + 'm)');
        } catch (ePut) { console.error('[CHEGADA-AUTO] Erro ao avancar no_cliente:', ePut.message); }
      }
    }
  } catch (e) { console.error('[CHEGADA-AUTO] Erro geral:', e.message); }
}

app.post('/motoboys/:id/localizacao', async (req, res) => { try { const mid = parseInt(req.params.id); const { lat, lng, order_id } = req.body; if (!lat || !lng) return res.status(400).json({ error: 'lat/lng obrigatorios' }); await pool.query('INSERT INTO motoboy_localizacao (motoboy_id, order_id, lat, lng, updated_at) VALUES ($1, $2, $3, $4, NOW()) ON CONFLICT (motoboy_id) DO UPDATE SET lat=$3, lng=$4, order_id=$2, updated_at=NOW()', [mid, order_id||null, lat, lng]); res.json({ ok: true }); verificarChegadaAutomaticaMotoboy(mid, lat, lng, order_id); } catch(e) { res.status(500).json({ error: e.message }); } });

// GET /orders/mapa-ativos - pontos de coleta/entrega dos pedidos ativos, para exibir no mapa do admin
app.get('/orders/mapa-ativos', async (req, res) => {
  try {
    const r = await pool.query(
      `SELECT id, loja_name, nome_cliente, status, coleta_lat, coleta_lng, entrega_lat, entrega_lng
       FROM orders
       WHERE status NOT IN ('entregue','cancelado','retornado')
         AND (coleta_lat IS NOT NULL OR entrega_lat IS NOT NULL)
         AND so_cardapio IS NOT TRUE
       ORDER BY id DESC LIMIT 200`
    );
    res.json(r.rows);
  } catch (e) { res.status(500).json({ error: e.message }); }
});
app.get('/motoboys/localizacoes-ativas', async (req, res) => { try { const r = await pool.query("SELECT ml.motoboy_id, ml.order_id, ml.lat, ml.lng, ml.updated_at, u.name AS nome, u.custom_id AS codigo FROM motoboy_localizacao ml JOIN users u ON u.id = ml.motoboy_id WHERE ml.updated_at > NOW() - INTERVAL '2 minutes'"); res.json(r.rows); } catch(e) { res.status(500).json({ error: e.message }); } });

// GET /orders/motoboy-eventos - historico de aceites/cancelamentos/timeouts de motoboy por pedido,
// usado no admin pra mostrar todos os motoboys que passaram por um pedido (nao so o atual)
app.get('/orders/motoboy-eventos', async (req, res) => {
  try {
    const r = await pool.query(
      `SELECT order_id, motoboy_id, motoboy_name, evento, descricao, created_at
       FROM pedido_motoboy_eventos
       ORDER BY created_at DESC LIMIT 3000`
    );
    res.json(r.rows);
  } catch (e) { res.status(500).json({ error: e.message }); }
});
app.get('/rastrear/:order_id', async (req, res) => { try { const oid = parseInt(req.params.order_id); const r = await pool.query("SELECT ml.lat, ml.lng, ml.updated_at, u.name AS nome_motoboy, o.status, o.nome_cliente FROM motoboy_localizacao ml JOIN users u ON u.id = ml.motoboy_id JOIN orders o ON o.id = ml.order_id WHERE ml.order_id = $1", [oid]); if (r.rows.length === 0) return res.status(404).json({ error: 'Rastreio nao disponivel' }); res.json(r.rows[0]); } catch(e) { res.status(500).json({ error: e.message }); } });
initDB().then(() => { _corrigirEntidadesSalvas(); _colunasJurosEmprestimo(); _colunasPagamentoEmprestimo(); _colunasFreteCardapio(); pool.query('ALTER TABLE users ADD COLUMN IF NOT EXISTS last_app_activity BIGINT').catch(function(e) { console.error('[USO-APP] coluna:', e.message); }); _colunasEmprestimoRota(); if (_rota) _rota.criarColunas(); if (_cf) _cf.criarColunas(); _histDisponivel(); _colunasSemIfood(); pool.query('CREATE TABLE IF NOT EXISTS rota_premiacao (rota_id INTEGER NOT NULL, motoboy_id INTEGER NOT NULL, criado_em TIMESTAMP DEFAULT NOW(), PRIMARY KEY (rota_id, motoboy_id))').catch((e) => console.error('[PROMO] tabela rota_premiacao:', e.message)); });
// Historico do pedido: "Motoboy solicitado (disponivel)" com data/hora toda vez que o pedido vira 'pendente'.
// Quem grava e o proprio banco (gatilho na tabela orders), entao vale para todos os caminhos: lancamento manual da loja,
// lancamento automatico pelo tempo de preparo, "Pronto" da rota iFood, pedido criado ja disponivel e volta para o
// sistema (desistencia/atraso do motoboy). Fica em orders.hist_disponivel = [{ ts, tipo: 'solicitado'|'voltou', txt }].
async function _histDisponivel() {
  try {
    await pool.query('ALTER TABLE orders ADD COLUMN IF NOT EXISTS hist_disponivel JSONB DEFAULT NULL');
    await pool.query(`CREATE OR REPLACE FUNCTION fd_hist_disponivel() RETURNS trigger AS $fd$
      DECLARE tipo TEXT := 'solicitado'; txt TEXT := 'Motoboy solicitado (disponível)';
      BEGIN
        IF NEW.status = 'pendente' AND (TG_OP = 'INSERT' OR OLD.status IS DISTINCT FROM 'pendente') THEN
          IF TG_OP = 'UPDATE' THEN
            IF OLD.status = 'em_preparo' AND NEW.rota_id IS NOT NULL THEN txt := 'Motoboy solicitado (disponível) · rota ' || CASE WHEN NEW.tipo_pagamento = 'pix' THEN 'PIX' ELSE 'iFood' END || ' pronta';
            ELSIF OLD.status = 'rota_espera' THEN txt := 'Motoboy solicitado (disponível) · rota ' || CASE WHEN NEW.tipo_pagamento = 'pix' THEN 'PIX' ELSE 'iFood' END;
            ELSIF OLD.status IN ('novo', 'em_preparo') THEN
              IF COALESCE(OLD.launch_at, 0) > 0 AND COALESCE(NEW.launch_at, 0) = COALESCE(OLD.launch_at, 0) AND (OLD.t_em_preparo IS NULL OR OLD.launch_at >= EXTRACT(EPOCH FROM OLD.t_em_preparo) * 1000 + 60000) THEN txt := 'Motoboy solicitado (disponível) · lançamento automático'; END IF;
            ELSE
              tipo := 'voltou';
              txt := CASE WHEN OLD.motoboy_id IS NOT NULL THEN 'Voltou para disponível (motoboy desistiu)' ELSE 'Voltou para disponível' END;
            END IF;
          END IF;
          NEW.hist_disponivel := COALESCE(NEW.hist_disponivel, '[]'::jsonb) || jsonb_build_array(jsonb_build_object('ts', to_char(now() AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"'), 'tipo', tipo, 'txt', txt));
        END IF;
        RETURN NEW;
      END $fd$ LANGUAGE plpgsql`);
    await pool.query('DROP TRIGGER IF EXISTS fd_hist_disponivel ON orders');
    await pool.query('CREATE TRIGGER fd_hist_disponivel BEFORE INSERT OR UPDATE ON orders FOR EACH ROW EXECUTE PROCEDURE fd_hist_disponivel()');
    // Pedidos antigos: so quando da para saber com seguranca. pending_until = momento em que ficou disponivel + 15 s
    // (gravado na criacao e em todo lancamento). Sem desistencia/atraso registrado, esse e o unico momento em que ele
    // ficou disponivel; precisa estar entre a criacao e o aceite. Nos outros casos fica como esta.
    const r = await pool.query(`UPDATE orders o SET hist_disponivel = jsonb_build_array(jsonb_build_object('ts', to_char(GREATEST(to_timestamp((o.pending_until - 15000) / 1000.0) AT TIME ZONE 'UTC', o.created_at), 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"'), 'tipo', 'solicitado', 'txt', 'Motoboy solicitado (disponível)', 'inferido', true))
      WHERE o.hist_disponivel IS NULL AND o.pending_until > 0 AND (o.t_aceito IS NOT NULL OR o.status = 'pendente')
        AND (to_timestamp((o.pending_until - 15000) / 1000.0) AT TIME ZONE 'UTC') >= o.created_at - INTERVAL '5 seconds'
        AND (o.t_aceito IS NULL OR (to_timestamp((o.pending_until - 15000) / 1000.0) AT TIME ZONE 'UTC') <= o.t_aceito + INTERVAL '5 seconds')
        AND NOT EXISTS (SELECT 1 FROM pedido_motoboy_eventos e WHERE e.order_id = o.id AND e.evento IN ('cancelado', 'timeout'))`);
    if (r.rowCount) console.log('[HIST_DISPONIVEL] Pedidos antigos preenchidos: ' + r.rowCount);
  } catch (e) { console.error('[HIST_DISPONIVEL] Erro:', e.message); }
}
// ===== "Finalizar sem iFood" (so admin) =====
// Pedido iFood travado (o robo/iFood nao confirma): o admin finaliza pela MESMA finalizacao normal do servidor
// (PUT /orders/:id status entregue: credito ao motoboy, carteira, contagens, avisos), pulando so a confirmacao no iFood.
const TXT_SEM_IFOOD = 'Entregue — finalizado manualmente pelo admin (sem confirmação no iFood)';
async function _colunasSemIfood() {
  try {
    await pool.query('ALTER TABLE orders ADD COLUMN IF NOT EXISTS ifood_sem_confirmacao_admin TIMESTAMP');
    await pool.query('ALTER TABLE orders ADD COLUMN IF NOT EXISTS ifood_sem_confirmacao_por VARCHAR(100)');
  } catch (e) { console.error('[SEM IFOOD] colunas:', e.message); }
}
async function _finalizarSemIfood(orderId, por) {
  const o = (await pool.query('SELECT id, status, tipo_pagamento, motoboy_id, motoboy_name, ifood_confirmado_em FROM orders WHERE id=$1', [orderId])).rows[0];
  if (!o) return { st: 404, error: 'Pedido não encontrado.' };
  if (o.tipo_pagamento !== 'ifood') return { st: 409, error: 'Só para pedidos iFood.' };
  if (!['coletado', 'no_cliente'].includes(o.status)) return { st: 409, error: 'O pedido precisa estar com o motoboy em entrega (coletado ou no cliente). Status atual: ' + o.status + '.' };
  if (!o.motoboy_id) return { st: 409, error: 'O pedido está sem motoboy.' };
  await pool.query('UPDATE orders SET ifood_sem_confirmacao_admin=NOW(), ifood_sem_confirmacao_por=$2 WHERE id=$1', [o.id, String(por || 'admin').slice(0, 100)]);
  const r = await axios.put('http://localhost:' + PORT + '/orders/' + o.id, { status: 'entregue', t_entregue: new Date().toISOString(), observacao_entrega: TXT_SEM_IFOOD }, { validateStatus: () => true });
  if (r.status >= 300) {
    await pool.query('UPDATE orders SET ifood_sem_confirmacao_admin=NULL, ifood_sem_confirmacao_por=NULL WHERE id=$1', [o.id]);
    return { st: r.status, error: (r.data && r.data.error) || 'Não foi possível finalizar.' };
  }
  registrarEventoMotoboyPedido(o.id, o.motoboy_id, o.motoboy_name, 'entregue', TXT_SEM_IFOOD + ' (' + (por || 'admin') + ')');
  console.log('[SEM IFOOD] Pedido #' + o.id + ' finalizado sem confirmação no iFood por ' + (por || 'admin'));
  return { st: 200, ok: true };
}
app.post('/admin/orders/:id/finalizar-sem-ifood', async (req, res) => {
  try {
    const a = _adminDe(req); if (!a.user) return res.status(a.erro === 'nao_admin' ? 403 : 401).json({ error: 'Só o admin pode finalizar sem o iFood.', motivo: a.erro });
    const r = await _finalizarSemIfood(parseInt(req.params.id) || 0, 'admin ' + (a.user.username || a.user.id));
    res.status(r.st).json(r.ok ? { ok: true } : { error: r.error });
  } catch (e) { res.status(500).json({ error: e.message }); }
});
// Troca o texto da ultima volta para disponivel (ex.: atraso do motoboy em vez de desistencia). Nunca derruba o fluxo.
async function _motivoDisponivel(orderId, txt) {
  try { await pool.query("UPDATE orders SET hist_disponivel = jsonb_set(hist_disponivel, ARRAY[(jsonb_array_length(hist_disponivel) - 1)::text, 'txt'], to_jsonb($2::text)) WHERE id=$1 AND jsonb_typeof(hist_disponivel) = 'array' AND jsonb_array_length(hist_disponivel) > 0 AND hist_disponivel->-1->>'tipo' = 'voltou'", [orderId, txt]); } catch (e) { console.error('[HIST_DISPONIVEL] motivo:', e.message); }
}
async function _colunasJurosEmprestimo() {
  try { await pool.query('ALTER TABLE settings ADD COLUMN IF NOT EXISTS emprestimo_juros_pct DECIMAL DEFAULT 20'); } catch (e) { console.error('[EMPRESTIMO] coluna settings:', e.message); }
  try { await pool.query('ALTER TABLE emprestimos_loja ADD COLUMN IF NOT EXISTS juros_pct DECIMAL DEFAULT NULL'); } catch (e) { console.error('[EMPRESTIMO] coluna emprestimos_loja:', e.message); }
  try { await pool.query('ALTER TABLE settings ADD COLUMN IF NOT EXISTS emprestimo_desconto_entrega DECIMAL DEFAULT 5'); } catch (e) { console.error('[EMPRESTIMO] coluna desconto:', e.message); }
}
// ===== TELE CHEIA NO PEDIDO DO CARDAPIO =====
// REGRA DO DONO: o Flash Drop NÃO tem frete grátis. Promoção é só desconto no produto (a loja arca). A tele é sempre cheia. Não reintroduzir.
// O servidor calcula a tele pela mesma tabela do cardapio (minimo, arrancada + km x preco, faixa acima do limite, taxa noturna e
// de chuva; cartao = ida e volta) e nao confia no valor_total do navegador. Se vier menor (pagina antiga ou alteracao), a tele vira
// a calculada e a diferenca sai do valor dos produtos (valor_pedido): o cliente paga o mesmo total, a loja arca, o motoboy e o
// Flash Drop recebem a tele cheia.
const FRETE_CARDAPIO_TOLERANCIA = 0.5;
// Desconto de uma promocao (sempre no produto). Exportado para teste.
function _descontoPromocao(promo, subtotal, tele) {
  const sub = Math.max(0, parseFloat(subtotal) || 0);
  const t = Math.max(0, parseFloat(tele) || 0);
  const v = parseFloat(promo && promo.desconto_maximo) || 0;
  // "Nao superar o valor da entrega" (inclui as antigas promocoes de entrega convertidas): sem valor = ate a tele
  const limiteTele = !!(promo && (promo.limite_tele === true || promo.tipo === 'frete_gratis'));
  let d = limiteTele ? Math.min(v > 0 ? v : t, t, sub) : Math.min(v, sub);
  d = Math.max(0, Math.round(d * 100) / 100);
  return d;
}
async function _colunasFreteCardapio() {
  try { await pool.query("ALTER TABLE promocoes_loja ALTER COLUMN tipo SET DEFAULT 'desconto_produto'"); } catch (e) { console.error('[PROMO] tipo padrao:', e.message); }
  try { await pool.query('ALTER TABLE promocoes_loja ADD COLUMN IF NOT EXISTS limite_tele BOOLEAN DEFAULT false'); } catch (e) { console.error('[PROMO] coluna limite_tele:', e.message); }
  // Conversao unica: promocoes antigas de entrega viram desconto no produto com "nao superar o valor da entrega".
  // Mantem nome, minimo, maximo e formas de pagamento. O resultado fica em promocoes_conversao_log (consultado em /loja-promocoes/conversao).
  try {
    await pool.query('CREATE TABLE IF NOT EXISTS promocoes_conversao_log (promo_id INTEGER PRIMARY KEY, loja_id INTEGER, nome TEXT, convertida_em TIMESTAMP DEFAULT NOW())');
    const r = await pool.query("UPDATE promocoes_loja SET tipo='desconto_produto', limite_tele=true WHERE tipo='frete_gratis' RETURNING id, loja_id, nome");
    for (const p of r.rows) { await pool.query('INSERT INTO promocoes_conversao_log (promo_id, loja_id, nome) VALUES ($1,$2,$3) ON CONFLICT (promo_id) DO NOTHING', [p.id, p.loja_id, p.nome]); }
    if (r.rows.length) console.log('[PROMO] ' + r.rows.length + ' promocao(oes) convertida(s) para desconto no produto (nao superar a entrega): ' + r.rows.map((p) => p.nome).join(' | '));
  } catch (e) { console.error('[PROMO] conversao:', e.message); }
}
function _kmReta(la1, lo1, la2, lo2) { const R = 6371, rad = (x) => x * Math.PI / 180; const dLa = rad(la2 - la1), dLo = rad(lo2 - lo1); const h = Math.sin(dLa / 2) ** 2 + Math.cos(rad(la1)) * Math.cos(rad(la2)) * Math.sin(dLo / 2) ** 2; return 2 * R * Math.asin(Math.min(1, Math.sqrt(h))); }
// Mesma regra de horario noturno do cardapio
function _noturnoCardapio(s) {
  const br = new Date(Date.now() - 3 * 60 * 60 * 1000), h = br.toISOString().slice(11, 16), dia = br.getUTCDay();
  let sched = null; try { sched = s.taxa_noturna_horarios ? JSON.parse(s.taxa_noturna_horarios) : null; } catch (e) { sched = null; }
  const cfg = sched && sched[dia] ? sched[dia] : null;
  const ini = (cfg && cfg.inicio) || s.taxa_noturna_hora_inicio || '22:00', fim = (cfg && cfg.fim) || s.taxa_noturna_hora_fim || '06:00';
  return ini > fim ? (h >= ini || h < fim) : (h >= ini && h < fim);
}
async function _freteCheioCalculado(d) {
  const s = (await pool.query('SELECT * FROM settings WHERE id=1')).rows[0] || {};
  // km enviado (arredondado a 0,1 pelo cardapio: tira 0,05 para nunca cobrar a mais); piso: linha reta loja -> cliente
  let km = Math.max(0, (parseFloat(d.distancia) || 0) - 0.05);
  try {
    const L = (await pool.query("SELECT lat, lng FROM users WHERE username=$1 AND role='loja'", [d.loja_user])).rows[0] || {};
    const p = [parseFloat(L.lat), parseFloat(L.lng), parseFloat(d.entrega_lat), parseFloat(d.entrega_lng)];
    if (p.every((x) => isFinite(x) && x !== 0)) km = Math.max(km, _kmReta(p[0], p[1], p[2], p[3]) * 0.98);
  } catch (e) {}
  const arr = parseFloat(s.arrancada) || 3, pKm = parseFloat(s.price_per_km) || 1.8, minFee = parseFloat(s.min_fee) || 10;
  const kmLim = parseFloat(s.km_limite_faixa) || 0, pAcima = parseFloat(s.price_per_km_acima) || 0;
  // Maquina de cartao (Flash Drop entregando): uma arrancada + km de ida e volta (km dobrado); taxas ativas uma vez so
  if (d.tipo_pagamento === 'cartao_credito' || d.tipo_pagamento === 'cartao_debito') km = km * 2;
  const pEf = (kmLim > 0 && pAcima > 0 && km > kmLim) ? pAcima : pKm;
  let taxa = Math.ceil(Math.max(minFee, arr + km * pEf));
  if (s.taxa_noturna_ativa && parseFloat(s.taxa_noturna) > 0 && _noturnoCardapio(s)) taxa += parseFloat(s.taxa_noturna);
  if (s.taxa_chuva_ativa && parseFloat(s.taxa_chuva) > 0) taxa += parseFloat(s.taxa_chuva);
  return Math.round(taxa * 100) / 100;
}
// Aplica a tele cheia em d (body do POST /orders). Pura o bastante para teste: recebe a tele calculada.
function _aplicarTeleCheia(d, cheio) {
  const enviado = Math.max(0, parseFloat(d.valor_total) || 0);
  if (enviado >= cheio - FRETE_CARDAPIO_TOLERANCIA) return false;
  const dif = Math.round((cheio - enviado) * 100) / 100;
  d.valor_total = cheio;
  d.valor_motoboy = 0; d.comissao = 0; // definidos no aceite, pela tele gravada
  d.valor_pedido = Math.round(Math.max(0, (parseFloat(d.valor_pedido) || 0) - dif) * 100) / 100;
  d.desconto_promocao = Math.round(((parseFloat(d.desconto_promocao) || 0) + dif) * 100) / 100;
  d.obs_coleta = (d.obs_coleta || '') + ' | Ajuste: entrega cobrada cheia (R$ ' + cheio.toFixed(2) + '); R$ ' + dif.toFixed(2) + ' de desconto nos produtos (loja arca)';
  return true;
}
async function _freteCheioCardapio(d) {
  if (d.entrega_tipo === 'retirada' || d.so_cardapio) return;
  const cheio = await _freteCheioCalculado(d);
  const enviado = Math.max(0, parseFloat(d.valor_total) || 0);
  if (_aplicarTeleCheia(d, cheio)) console.log('[TELE_CARDAPIO] ' + d.loja_user + ': tele ' + enviado.toFixed(2) + ' -> ' + cheio.toFixed(2) + ' (tele cheia); diferenca sai dos produtos (loja arca)');
}
async function _aceiteCardapioFreteCheio(id, fields) {
  const mexe = fields.plataforma === 'cardapio_aceito' || fields.valor_total !== undefined || fields.valor_motoboy !== undefined || fields.comissao !== undefined;
  if (!mexe) return;
  const o = (await pool.query('SELECT plataforma, valor_total, so_cardapio FROM orders WHERE id=$1', [id])).rows[0];
  if (!o || o.plataforma !== 'cardapio' || o.so_cardapio) return;
  const gravado = parseFloat(o.valor_total) || 0;
  let vt = parseFloat(fields.valor_total);
  if (isNaN(vt) || vt < gravado) vt = gravado;
  const s = (await pool.query('SELECT commission, commission_type, commission_min FROM settings WHERE id=1')).rows[0] || {};
  const cRaw = parseFloat(s.commission) || 0;
  const com = s.commission_type === 'percentual' ? Math.max(vt * cRaw / 100, parseFloat(s.commission_min) || 0) : cRaw;
  fields.valor_total = vt;
  fields.comissao = com;
  fields.valor_motoboy = vt > 0 ? Math.max(0, vt - com) : 0;
}
// ===== EMPRESTIMO DA LOJA: parcela por entrega e pagamento pela loja =====
// Os dois mexem na mesma linha do emprestimo e no saldo: sempre numa transacao com trava (FOR UPDATE), para um nunca sobrescrever o outro.
async function _colunasPagamentoEmprestimo() {
  try { await pool.query('CREATE TABLE IF NOT EXISTS emprestimo_pagamentos (id SERIAL PRIMARY KEY, emprestimo_id INTEGER NOT NULL, loja_id INTEGER NOT NULL, valor DECIMAL NOT NULL, chave VARCHAR(80) UNIQUE, credito_depois DECIMAL, quitou BOOLEAN DEFAULT false, criado_em TIMESTAMP DEFAULT NOW())'); } catch (e) { console.error('[EMPRESTIMO] tabela pagamentos:', e.message); }
}
// Parcela automatica por entrega concluida (regra de sempre: valor do admin, limitado ao que falta; quitou -> para de descontar)
async function _parcelaEmprestimoEntrega(lojaIdEmp, order) {
  const cli = await pool.connect();
  try {
    await cli.query('BEGIN');
    const empAtivoRes = await cli.query("SELECT * FROM emprestimos_loja WHERE loja_id=$1 AND status='ativo' ORDER BY id LIMIT 1 FOR UPDATE", [lojaIdEmp]);
    if (empAtivoRes.rows.length > 0) {
      const emp = empAtivoRes.rows[0];
      const restante = Math.round((parseFloat(emp.valor_devido) - parseFloat(emp.valor_pago)) * 100) / 100;
      if (restante > 0) {
        const desconto = Math.min(await _descontoEmprestimoValor(), restante);
        const novoPago = Math.round((parseFloat(emp.valor_pago) + desconto) * 100) / 100;
        const quitado = novoPago >= parseFloat(emp.valor_devido);
        await cli.query("UPDATE emprestimos_loja SET valor_pago=$1, status=$2" + (quitado ? ', quitado_em=NOW()' : '') + " WHERE id=$3", [novoPago, quitado ? 'quitado' : 'ativo', emp.id]);
        await cli.query('UPDATE users SET credit = COALESCE(credit,0) - $1 WHERE id=$2', [desconto, lojaIdEmp]);
        await cli.query('INSERT INTO loja_wallet_events (loja_id, tipo, valor, descricao, order_id) VALUES ($1,$2,$3,$4,$5)', [lojaIdEmp, 'emprestimo_parcela', desconto, 'Parcela do emprestimo (pedido #' + order.id + ')' + (quitado ? ' - EMPRESTIMO QUITADO' : ''), order.id]);
      }
    }
    await cli.query('COMMIT');
  } catch (e) { try { await cli.query('ROLLBACK'); } catch (e2) {} throw e; } finally { cli.release(); }
}
function _erroEmp(msg, status, extra) { const e = new Error(msg); e.status = status; e.extra = extra || {}; return e; }
const _fmtEmp = (v) => (v < 0 ? '-' : '') + 'R$ ' + Math.abs(v).toFixed(2).replace('.', ',');
// Pagamento do emprestimo pela propria loja: sai do CREDITO (pode ficar negativo), soma no "ja pago", quita se for o caso.
// chave: gerada pelo navegador a cada confirmacao. A mesma chave nunca debita duas vezes (clique duplo, reenvio, duas abas).
async function _pagarEmprestimo(lojaId, valorBruto, chave) {
  const valor = Math.round((parseFloat(String(valorBruto).replace(',', '.')) || 0) * 100) / 100;
  const ch = chave ? String(chave).slice(0, 80) : null;
  const cli = await pool.connect();
  try {
    await cli.query('BEGIN');
    const empR = await cli.query("SELECT * FROM emprestimos_loja WHERE loja_id=$1 AND status='ativo' ORDER BY id LIMIT 1 FOR UPDATE", [lojaId]);
    if (ch) {
      const ja = await cli.query('SELECT * FROM emprestimo_pagamentos WHERE chave=$1', [ch]);
      if (ja.rows.length) { await cli.query('ROLLBACK'); const p = ja.rows[0]; return { ok: true, repetido: true, valor: parseFloat(p.valor), credito: parseFloat(p.credito_depois), quitado: !!p.quitou }; }
    }
    if (!empR.rows.length) throw _erroEmp('Você não tem empréstimo ativo para pagar.', 404);
    const emp = empR.rows[0];
    const restante = Math.round((parseFloat(emp.valor_devido) - parseFloat(emp.valor_pago || 0)) * 100) / 100;
    if (restante <= 0) throw _erroEmp('Este empréstimo já está quitado.', 409);
    if (!(valor >= 0.01)) throw _erroEmp('Informe um valor de pelo menos R$ 0,01.', 400);
    if (valor > restante) throw _erroEmp('O valor não pode ser maior que o restante do empréstimo (' + _fmtEmp(restante) + ').', 400, { restante });
    await cli.query('SELECT id FROM users WHERE id=$1 FOR UPDATE', [lojaId]);
    const novoPago = Math.round((parseFloat(emp.valor_pago || 0) + valor) * 100) / 100;
    const quitado = novoPago >= parseFloat(emp.valor_devido);
    await cli.query("UPDATE emprestimos_loja SET valor_pago=$1, status=$2" + (quitado ? ', quitado_em=NOW()' : '') + " WHERE id=$3", [novoPago, quitado ? 'quitado' : 'ativo', emp.id]);
    const uR = await cli.query('UPDATE users SET credit = COALESCE(credit,0) - $1 WHERE id=$2 RETURNING credit', [valor, lojaId]);
    const credito = Math.round((parseFloat(uR.rows[0].credit) || 0) * 100) / 100;
    await cli.query('INSERT INTO loja_wallet_events (loja_id, tipo, valor, descricao, order_id) VALUES ($1,$2,$3,$4,$5)', [lojaId, 'emprestimo_pagamento', valor, 'Pagamento de empréstimo – ' + _fmtEmp(valor) + (quitado ? ' - EMPRESTIMO QUITADO' : ''), null]);
    await cli.query('INSERT INTO emprestimo_pagamentos (emprestimo_id, loja_id, valor, chave, credito_depois, quitou) VALUES ($1,$2,$3,$4,$5,$6)', [emp.id, lojaId, valor, ch, credito, quitado]);
    await cli.query('COMMIT');
    console.log('[EMPRESTIMO] Loja ' + lojaId + ' pagou ' + _fmtEmp(valor) + ' do emprestimo #' + emp.id + (quitado ? ' (QUITADO)' : '') + '; credito ' + _fmtEmp(credito));
    return { ok: true, valor, credito, quitado, restante: Math.max(0, Math.round((parseFloat(emp.valor_devido) - novoPago) * 100) / 100), emprestimo_id: emp.id };
  } catch (e) {
    try { await cli.query('ROLLBACK'); } catch (e2) {}
    if (e && e.code === '23505') { const ja = await pool.query('SELECT * FROM emprestimo_pagamentos WHERE chave=$1', [ch]); if (ja.rows.length) { const p = ja.rows[0]; return { ok: true, repetido: true, valor: parseFloat(p.valor), credito: parseFloat(p.credito_depois), quitado: !!p.quitou }; } }
    throw e;
  } finally { cli.release(); }
}
app.post('/emprestimos/pagar', async (req, res) => {
  const loja = _tokenDe(req, 'loja');
  if (!loja) return res.status(401).json({ error: 'Sessão expirada. Faça login novamente.' });
  try { res.json(await _pagarEmprestimo(loja.id, (req.body || {}).valor, (req.body || {}).chave)); }
  catch (e) { if (e && e.status) return res.status(e.status).json(Object.assign({ error: e.message }, e.extra)); console.error('[EMPRESTIMO] pagar:', e.message); res.status(500).json({ error: 'Erro ao pagar o empréstimo. Nada foi debitado.' }); }
});
// Desconto por entrega no emprestimo (R$), configuravel no admin. Padrao R$ 5. Lido a cada entrega: vale na hora, inclusive para os emprestimos ja abertos.
async function _descontoEmprestimoValor() {
  try { const r = await pool.query('SELECT emprestimo_desconto_entrega FROM settings WHERE id=1'); const v = r.rows.length ? parseFloat(r.rows[0].emprestimo_desconto_entrega) : NaN; return (isNaN(v) || v <= 0) ? 5 : v; } catch (e) { return 5; }
}
// Juros do emprestimo da loja (%), configuravel no admin. Padrao 20%. Vale so para emprestimos NOVOS (cada um grava a sua taxa).
async function _jurosEmprestimoPct() {
  try { const r = await pool.query('SELECT emprestimo_juros_pct FROM settings WHERE id=1'); const v = r.rows.length ? parseFloat(r.rows[0].emprestimo_juros_pct) : NaN; return (isNaN(v) || v < 0 || v > 100) ? 20 : v; } catch (e) { return 20; }
}
// Registros gravados com entidades pelo sanitize antigo (ex.: "Kylian&#x27;s"): volta para o texto puro e registra no log o que mudou
async function _corrigirEntidadesSalvas() {
  const alvos = { orders: ['loja_name', 'nome_cliente', 'endereco_entrega', 'complemento_entrega', 'obs'], users: ['name', 'username', 'vehicle', 'address'] };
  const re = "&(#x27|#39|quot|amp|lt|gt|#x2F);";
  for (const tabela of Object.keys(alvos)) {
    for (const campo of alvos[tabela]) {
      try {
        const r = await pool.query('SELECT id, ' + campo + ' AS v FROM ' + tabela + ' WHERE ' + campo + ' ~* $1', [re]);
        for (const row of r.rows) {
          let novo;
          if (campo === 'address') {
            // endereco e JSON: decodifica cada campo (decodificar o texto inteiro quebraria o JSON com &quot;)
            try { const obj = JSON.parse(row.v); Object.keys(obj).forEach(function(k) { if (typeof obj[k] === 'string') obj[k] = _txtPuro(obj[k]).replace(/[<>]/g, ''); }); novo = JSON.stringify(obj); }
            catch (eJson) { novo = _txtPuro(row.v).replace(/[<>]/g, ''); }
          } else { novo = _txtPuro(row.v).replace(/[<>]/g, ''); }
          if (novo === row.v) continue;
          if (tabela === 'users' && campo === 'username') { const dup = await pool.query('SELECT 1 FROM users WHERE username=$1 AND id<>$2', [novo, row.id]); if (dup.rows.length) { console.log('[ENTIDADES] users #' + row.id + ' username nao alterado (ja existe outro "' + novo + '")'); continue; } }
          await pool.query('UPDATE ' + tabela + ' SET ' + campo + '=$1 WHERE id=$2', [novo, row.id]);
          console.log('[ENTIDADES] ' + tabela + ' #' + row.id + ' ' + campo + ': ' + JSON.stringify(row.v).slice(0, 120) + ' -> ' + JSON.stringify(novo).slice(0, 120));
        }
      } catch (e) { console.error('[ENTIDADES] ' + tabela + '.' + campo + ':', e.message); }
    }
  }
} async function cleanupOldOrders() { try { const s = await pool.query('SELECT historico_limpeza_dias FROM settings WHERE id=1'); const dias = parseInt(s.rows[0] && s.rows[0].historico_limpeza_dias) || 30; const r = await pool.query("DELETE FROM orders WHERE status = 'cancelado' AND created_at < NOW() - ($1 || ' days')::interval RETURNING id", [dias]); /* pedidos entregues sao registros financeiros e nao sao mais apagados */ if (r.rows.length > 0) { console.log('[JOB] Limpeza automatica: ' + r.rows.length + ' pedido(s) removido(s) (prazo: ' + dias + ' dias)'); } } catch (e) { console.error('[JOB] Erro na limpeza automatica de pedidos:', e.message); } } app.put('/settings/cleanup-days', async (req, res) => { try { const dias = parseInt(req.body.historico_limpeza_dias) || 30; await pool.query('UPDATE settings SET historico_limpeza_dias=$1 WHERE id=1', [dias]); res.json({ ok: true, historico_limpeza_dias: dias }); } catch(e) { res.status(500).json({ error: e.message }); } });
  
// ============================================================
// BOT iFOOD ENTREGA PROPRIA
// ============================================================
const puppeteer = require('puppeteer');

let _browser = null;
async function getBrowser() {
  if (!_browser || !_browser.isConnected()) {
    _browser = await puppeteer.launch({
      headless: 'new',
      args: ['--no-sandbox', '--disable-setuid-sandbox', '--disable-dev-shm-usage', '--disable-gpu'],
    });
  }
  return _browser;
}

// POST /ifood/verificar-localizador
// Body: { localizador: "12345678" }
// Retorna: { ok: true, nomeCliente: "TAIANE" }
app.post('/ifood/verificar-localizador', async (req, res) => {
  const { localizador } = req.body;
  if (!localizador || localizador.length !== 8) return res.status(400).json({ ok: false, error: 'Localizador deve ter 8 digitos' });
  try {
    const apiUrl = 'https://merchant-api.ifood.com.br/marketplace-delivery-handshake/order-available/localizers/' + localizador;
    const resp = await axios.get(apiUrl, { timeout: 10000, headers: { 'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36', 'Accept': 'application/json, text/plain, */*', 'Origin': 'https://confirmacao-entrega-propria.ifood.com.br', 'Referer': 'https://confirmacao-entrega-propria.ifood.com.br/' } });
    const data = resp.data;
    const nomeCliente = data.customerName || data.customer_name || data.name || null;
    const numeroPedidoIfood = data.shortId || data.short_id || data.orderNumber || null;
    if (!nomeCliente && !numeroPedidoIfood) return res.status(404).json({ ok: false, error: 'Localizador nao encontrado ou invalido' });
    return res.json({ ok: true, nomeCliente, numeroPedidoIfood });
  } catch (err) {
    if (err.response && err.response.status === 404) return res.status(404).json({ ok: false, error: 'Localizador nao encontrado ou invalido' });
    if (err.response && err.response.status === 422) return res.status(422).json({ ok: false, error: 'Localizador invalido ou pedido ja entregue' });
    console.error('[iFood] verificar erro:', err.message);
    return res.status(500).json({ ok: false, error: 'Erro ao verificar localizador: ' + err.message });
  }
});

// POST /ifood/confirmar-entrega
// Body: { localizador: "12345678", codigoCliente: "1234", orderId: 123 }
// Retorna: { ok: true } ou { ok: false, erro: "..." }
// Confirma a entrega no site do iFood (Entrega Propria) com o robo: localizador (8 digitos) + codigo do cliente (4 digitos).
// Usado pela rota abaixo (pagina web do motoboy) e pelo PUT /orders/:id ao finalizar (app do motoboy, que nao tem essa etapa).
// So grava ifood_confirmado_em quando a confirmacao realmente aconteceu. Um pedido por vez (evita dois robos no mesmo pedido).
const _ifoodConfirmando = new Set();
let _ifoodFila = Promise.resolve();
async function _confirmarEntregaIfoodRobo(localizador, codigoCliente, orderId) {
  localizador = String(localizador || '').replace(/\D/g, ''); codigoCliente = String(codigoCliente || '').replace(/\D/g, '');
  if (localizador.length !== 8) return { ok: false, status: 400, erro: 'Localizador deve ter 8 digitos' };
  if (codigoCliente.length !== 4) return { ok: false, status: 400, erro: 'Codigo do cliente deve ter 4 digitos' };
  const chave = String(orderId || localizador);
  if (_ifoodConfirmando.has(chave)) return { ok: false, status: 409, erro: 'A confirmacao deste pedido no iFood ja esta em andamento. Aguarde alguns segundos.' };
  _ifoodConfirmando.add(chave);
  // Um robo por vez: confirmacoes de pedidos diferentes esperam a anterior terminar
  const vez = _ifoodFila.then(() => _confirmarEntregaIfoodRoboAgora(localizador, codigoCliente, orderId));
  _ifoodFila = vez.catch(() => {});
  try { return await vez; } finally { _ifoodConfirmando.delete(chave); }
}
async function _confirmarEntregaIfoodRoboAgora(localizador, codigoCliente, orderId) {
  let page;
  try {
      const browser = await getBrowser();
      page = await browser.newPage();
      await page.goto('https://confirmacao-entrega-propria.ifood.com.br/numero-pedido', { waitUntil: 'networkidle2', timeout: 30000 });
      // Passo 1: digita localizador
      const inputs1 = await page.$$('input');
      const digits1 = localizador.split('');
      for (let i = 0; i < 8 && i < inputs1.length; i++) {
        await inputs1[i].click();
        await inputs1[i].type(digits1[i]);
        await page.waitForTimeout(100);
      }
      await page.evaluate(() => {
        const btns = Array.from(document.querySelectorAll('button'));
        const btn = btns.find(b => b.textContent.includes('Continuar') || b.type === 'submit');
        if (btn) btn.click();
      });
      await page.waitForNavigation({ waitUntil: 'networkidle2', timeout: 15000 });
      // Passo 2: digita codigo do cliente (4 digitos)
      const inputs2 = await page.$$('input');
      const digits2 = codigoCliente.split('');
      for (let i = 0; i < 4 && i < inputs2.length; i++) {
        await inputs2[i].click();
        await inputs2[i].type(digits2[i]);
        await page.waitForTimeout(100);
      }
      await page.evaluate(() => {
        const btns = Array.from(document.querySelectorAll('button'));
        const btn = btns.find(b => b.textContent.includes('Confirmar') || b.type === 'submit');
        if (btn) btn.click();
      });
      // espera a tela do codigo sair (o site troca de pagina ao confirmar) ou ate 8 s
      const urlCodigo = page.url();
      try { await page.waitForFunction((u) => location.href !== u, { timeout: 8000 }, urlCodigo); } catch (eEspera) {}
      await page.waitForTimeout(1500);
      // Verifica sucesso
      // Obs: palavras genericas como "sucesso"/"confirmado" tambem aparecem em
      // mensagens de ERRO do proprio site do iFood (ex: "pedido ja foi confirmado
      // anteriormente", "nao foi possivel confirmar"). Por isso, so aceitamos essas
      // palavras genericas quando NAO houver nenhum indicio de erro na pagina -
      // caso contrario um erro do iFood poderia ser lido como sucesso e o pedido
      // seria finalizado no FlashDrop sem a entrega ter sido confirmada de verdade.
      const resultadoPagina = await page.evaluate(() => {
        const bodyRaw = document.body.textContent || '';
        const body = bodyRaw.toLowerCase();
        const frasesErro = ['nao foi possivel', 'não foi possível', 'invalido', 'inválido', 'incorreto', 'incorreta', 'nao encontrado', 'não encontrado', 'ja foi confirmado', 'já foi confirmado', 'expirou', 'expirado', 'tente novamente', 'erro ao'];
        const temErro = frasesErro.some(f => body.includes(f));
        // 'finalizada/entregue' (o site pede para "finalizar a entrega") e 'ja foi confirmado/finalizado' (confirmado antes,
        // ex.: tentativa anterior que confirmou no iFood mas caiu antes de finalizar aqui) tambem contam como entrega confirmada
        const fraseForteSucesso = ['entrega confirmada', 'entrega finalizada', 'pedido finalizado', 'pedido entregue', 'entregue com sucesso', 'finalizada com sucesso', 'confirmada com sucesso'].some(f => body.includes(f));
        const jaConfirmadoAntes = ['ja foi confirmad', 'já foi confirmad', 'ja foi finalizad', 'já foi finalizad', 'ja foi entregue', 'já foi entregue'].some(f => body.includes(f));
        const fraseFracaSucesso = body.includes('sucesso') || body.includes('confirmado') || body.includes('finalizad');
        return { temErro, fraseForteSucesso, fraseFracaSucesso, jaConfirmadoAntes, url: location.href, texto: bodyRaw.replace(/\s+/g, ' ').trim().slice(0, 300) };
      });
      // registro para diagnostico (a tela final do iFood nao pode ser vista sem uma entrega real)
      console.log('[iFood bot] resultado pedido #' + (orderId || '-') + ': ' + JSON.stringify(resultadoPagina));
      await page.close();
      const sucesso = resultadoPagina.fraseForteSucesso || resultadoPagina.jaConfirmadoAntes || (resultadoPagina.fraseFracaSucesso && !resultadoPagina.temErro);
      if (sucesso) {
        // Registra no proprio pedido que a confirmacao no iFood realmente aconteceu.
        // Isso e o que a rota PUT /orders/:id exige antes de aceitar finalizar um
        // pedido iFood - assim nenhuma tela (app do motoboy, painel admin, etc)
        // consegue marcar um pedido iFood como entregue sem essa confirmacao real.
        if (orderId) {
          try { await pool.query('UPDATE orders SET ifood_confirmado_em = NOW() WHERE id=$1', [orderId]); }
          catch (eSalvarConf) { console.error('[iFood bot] erro ao salvar confirmacao no pedido:', eSalvarConf.message); }
        }
        return { ok: true, status: 200 };
      }
      return { ok: false, status: 400, erro: 'Nao foi possivel confirmar a entrega no iFood. Verifique o localizador e o codigo do cliente e tente novamente.' };
  } catch (err) {
    if (page) await page.close().catch(() => {});
    console.error('[iFood bot] confirmar erro:', err.message);
    return { ok: false, status: 500, erro: 'Erro ao confirmar entrega: ' + err.message };
  }
}

// POST /ifood/confirmar-entrega
// Body: { localizador: "12345678", codigoCliente: "1234", orderId: 123 }
// Retorna: { ok: true } ou { ok: false, erro: "..." }
app.post('/ifood/confirmar-entrega', async (req, res) => {
  const { localizador, codigoCliente, orderId } = req.body || {};
  const r = await _confirmarEntregaIfoodRobo(localizador, codigoCliente, orderId);
  if (r.ok) return res.json({ ok: true });
  return res.status(r.status || 400).json({ ok: false, erro: r.erro });
});

// ===== MODULO FINANCEIRO (perfil financeiro - relatorios detalhados) =====
// Periodo do filtro em horario de Sao Paulo. As colunas TIMESTAMP do banco guardam a hora em UTC
// (NOW() com o banco em UTC), entao o inicio/fim do dia em SP e convertido para UTC (SP = UTC-3, sem horario de verao).
function _limiteUtcSP(dataStr, fimDoDia) {
  const d = new Date(dataStr + (fimDoDia ? 'T23:59:59.999-03:00' : 'T00:00:00.000-03:00'));
  return d.toISOString().replace('T', ' ').replace('Z', '');
}
function getFinanceiroRange(req) {
  const q = Object.assign({}, req.body || {}, req.query || {});
  const hoje = new Date().toLocaleDateString('en-CA', { timeZone: 'America/Sao_Paulo' });
  const padraoInicio = new Date(Date.now() - 30 * 24 * 60 * 60 * 1000).toLocaleDateString('en-CA', { timeZone: 'America/Sao_Paulo' });
  const valida = function(v, padrao) { v = String(v || '').slice(0, 10); return /^\d{4}-\d{2}-\d{2}$/.test(v) ? v : padrao; };
  const inicioStr = valida(q.inicio, padraoInicio);
  const fimStr = valida(q.fim, hoje);
  return { inicio: _limiteUtcSP(inicioStr, false), fim: _limiteUtcSP(fimStr, true), inicioStr, fimStr };
}

// Resumo geral do periodo. Os numeros saem do mesmo calculo do relatorio para contador (montarRelatorioFinanceiro),
// para a tela bater com o PDF do mesmo periodo. Saldo do caixa: atual (hoje) e no inicio/fim do periodo.
function _somaQtd(lista, campo) { return { total: _num((lista || []).reduce(function(t, x) { return t + (parseFloat(x[campo]) || 0); }, 0)), qtd: (lista || []).length }; }
app.get('/financeiro/resumo', async (req, res) => {
  try {
    const { inicio, fim, inicioStr, fimStr } = getFinanceiroRange(req);
    const d = await montarRelatorioFinanceiro(inicio, fim, inicioStr, fimStr);
    const vendasPromocao = await pool.query("SELECT COALESCE(SUM(valor_pedido),0) AS total_vendido, COALESCE(SUM(desconto_promocao),0) AS total_desconto, COUNT(*) AS qtd FROM orders WHERE status='entregue' AND so_cardapio IS NOT TRUE AND nome_promocao IS NOT NULL AND COALESCE(t_entregue, created_at) BETWEEN $1 AND $2", [inicio, fim]);
    const saldoPlataforma = await pool.query('SELECT * FROM platform_wallet WHERE id=1');
    const pedidos = d.pedidos || [];
    const porPagamento = function(tp) { return _somaQtd(pedidos.filter(function(o) { return o.pagamento === tp; }), 'valor_pedido'); };
    const smAprov = (d.saques_motoboys || []).filter(function(x) { return x.status === 'aprovado'; });
    res.json({
      periodo: { inicio: inicioStr, fim: fimStr },
      depositos_lojas: _somaQtd(d.depositos_lojas, 'valor'),
      saques_lojas: _somaQtd(d.saques_lojas, 'valor'),
      saques_motoboys: _somaQtd(smAprov, 'valor'),
      pedidos_entregues: Object.assign(_somaQtd(pedidos, 'tele'), { total_produtos: _somaQtd(pedidos, 'valor_pedido').total, total_motoboy: _somaQtd(pedidos, 'motoboy_valor').total }),
      vendas_com_promocao: vendasPromocao.rows[0],
      receita_comissao_admin: d.resumo.comissao,
      custo_taxas_chuva_noturna_admin: d.resumo.taxa_chuva_noturna,
      bonus_indicacao_pago_motoboys: d.resumo.bonus_indicacao,
      bonus_promocao_pago_motoboys: d.resumo.bonus_promocao,
      bonus_por_entrega_pago_motoboys: d.resumo.bonus_entrega,
      despesas: d.resumo.despesas,
      estornos: d.resumo.estornos,
      lucro: d.resumo.lucro,
      dinheiro_coletado_motoboys: porPagamento('dinheiro'),
      cartao_aproximacao_coletado_motoboys: porPagamento('cartao_aproximacao'),
      maquina_loja_nao_rastreavel: porPagamento('maquina'),
      caixa_periodo: { saldo_inicio: d.caixa.saldo_inicio, saldo_fim: d.caixa.saldo_fim, entradas: d.caixa.entradas, saidas: d.caixa.saidas, retiradas: _somaQtd(d.retiradas, 'valor') },
      saldo_plataforma: saldoPlataforma.rows[0] || { balance: 0, total_ganho: 0, total_sacado: 0 }
    });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// Detalhamento por loja: depositos, saques, pedidos, vendas com promocao, saldo atual
app.get('/financeiro/lojas', async (req, res) => {
  try {
    const { inicio, fim } = getFinanceiroRange(req);
    const lojas = await pool.query("SELECT id, username, name, credit FROM users WHERE role='loja' ORDER BY name ASC");
    const resultado = [];
    for (const loja of lojas.rows) {
      const deposito = await pool.query("SELECT COALESCE(SUM(valor),0) AS total, COUNT(*) AS qtd FROM loja_wallet_events WHERE loja_id=$1 AND tipo='recarga_mp' AND created_at BETWEEN $2 AND $3", [loja.id, inicio, fim]);
      const saque = await pool.query("SELECT COALESCE(SUM(valor),0) AS total, COUNT(*) AS qtd FROM withdrawals WHERE loja_id=$1 AND status='aprovado' AND updated_at BETWEEN $2 AND $3", [loja.id, inicio, fim]);
      const pedidos = await pool.query("SELECT COALESCE(SUM(valor_total),0) AS total, COALESCE(SUM(valor_pedido),0) AS total_produtos, COUNT(*) AS qtd FROM orders WHERE loja_user=$1 AND status='entregue' AND so_cardapio IS NOT TRUE AND COALESCE(t_entregue, created_at) BETWEEN $2 AND $3", [loja.username, inicio, fim]);
      const promocao = await pool.query("SELECT COALESCE(SUM(valor_pedido),0) AS total_vendido, COALESCE(SUM(desconto_promocao),0) AS total_desconto, COUNT(*) AS qtd FROM orders WHERE loja_user=$1 AND status='entregue' AND so_cardapio IS NOT TRUE AND nome_promocao IS NOT NULL AND COALESCE(t_entregue, created_at) BETWEEN $2 AND $3", [loja.username, inicio, fim]);
      resultado.push({
        id: loja.id, username: loja.username, name: loja.name,
        saldo_atual: loja.credit,
        deposito: deposito.rows[0],
        saque: saque.rows[0],
        pedidos: pedidos.rows[0],
        vendas_com_promocao: promocao.rows[0]
      });
    }
    res.json(resultado);
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// Resumo financeiro de UMA loja especifica (usado pela propria loja para gerar seu relatorio, sem expor dados de outras lojas)
app.get('/financeiro/loja-relatorio', async (req, res) => {
  try {
    const { inicio, fim } = getFinanceiroRange(req);
    const lojaUser = req.query.loja_user;
    if (!lojaUser) return res.status(400).json({ error: 'loja_user obrigatorio' });
    const lojaR = await pool.query("SELECT id, username, name, credit FROM users WHERE role='loja' AND username=$1", [lojaUser]);
    if (!lojaR.rows.length) return res.status(404).json({ error: 'Loja nao encontrada' });
    const loja = lojaR.rows[0];
    const deposito = await pool.query("SELECT COALESCE(SUM(valor),0) AS total, COUNT(*) AS qtd FROM loja_wallet_events WHERE loja_id=$1 AND tipo='recarga_mp' AND created_at BETWEEN $2 AND $3", [loja.id, inicio, fim]);
    const saque = await pool.query("SELECT COALESCE(SUM(valor),0) AS total, COUNT(*) AS qtd FROM withdrawals WHERE loja_id=$1 AND status='aprovado' AND updated_at BETWEEN $2 AND $3", [loja.id, inicio, fim]);
    const pedidos = await pool.query("SELECT COALESCE(SUM(valor_total),0) AS total, COALESCE(SUM(valor_pedido),0) AS total_produtos, COUNT(*) AS qtd FROM orders WHERE loja_user=$1 AND status='entregue' AND so_cardapio IS NOT TRUE AND created_at BETWEEN $2 AND $3", [loja.username, inicio, fim]);
    const promocao = await pool.query("SELECT COALESCE(SUM(valor_pedido),0) AS total_vendido, COALESCE(SUM(desconto_promocao),0) AS total_desconto, COUNT(*) AS qtd FROM orders WHERE loja_user=$1 AND status='entregue' AND so_cardapio IS NOT TRUE AND nome_promocao IS NOT NULL AND created_at BETWEEN $2 AND $3", [loja.username, inicio, fim]);
    res.json({
      id: loja.id, username: loja.username, name: loja.name,
      saldo_atual: loja.credit,
      deposito: deposito.rows[0],
      saque: saque.rows[0],
      pedidos: pedidos.rows[0],
      vendas_com_promocao: promocao.rows[0]
    });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// Detalhamento por motoboy no periodo. Corridas, coletas e bonus vem do mesmo calculo do relatorio para contador
// (secoes 3a/3b/3c), para a tela bater com o PDF. Saldo: posicao atual (hoje).
app.get('/financeiro/motoboys', async (req, res) => {
  try {
    const { inicio, fim, inicioStr, fimStr } = getFinanceiroRange(req);
    const d = await montarRelatorioFinanceiro(inicio, fim, inicioStr, fimStr);
    const pagPorId = {};
    (d.pagamentos_motoboys || []).forEach(function(p) { if (p.motoboy_id) pagPorId[p.motoboy_id] = p; });
    const motoboys = await pool.query("SELECT id, username, name, balance FROM users WHERE role='motoboy' ORDER BY name ASC");
    const resultado = [];
    for (const mb of motoboys.rows) {
      const pag = pagPorId[mb.id] || {};
      const peds = (d.pedidos || []).filter(function(o) { return String(o.motoboy_id) === String(mb.id); });
      const coleta = function(tp) { return _somaQtd(peds.filter(function(o) { return o.pagamento === tp; }), 'valor_pedido'); };
      const qtdMov = function(cat) { return (d.caixa.movimentos || []).filter(function(m) { return m.categoria === cat && String(m.motoboy_id) === String(mb.id); }).length; };
      const lucroSistema = await pool.query("SELECT COALESCE(SUM(valor),0) AS total, COUNT(*) AS qtd FROM motoboy_wallet_events WHERE motoboy_id=$1 AND tipo='saque_caixa_admin' AND created_at BETWEEN $2 AND $3", [mb.id, inicio, fim]);
      const saque = await pool.query("SELECT COALESCE(SUM(valor),0) AS total, COUNT(*) AS qtd FROM withdrawals WHERE motoboy_id=$1 AND status='aprovado' AND updated_at BETWEEN $2 AND $3", [mb.id, inicio, fim]);
      resultado.push({
        id: mb.id, username: mb.username, name: mb.name,
        saldo_atual: mb.balance,
        ganho_corridas: { total: _num(pag.corridas), qtd: pag.corridas_qtd || 0 },
        dinheiro_coletado: coleta('dinheiro'),
        cartao_aproximacao_coletado: coleta('cartao_aproximacao'),
        bonus_indicacao: { total: _num(pag.bonus_indicacao), qtd: qtdMov('bonus_indicacao') },
        bonus_promocao: { total: _num(pag.bonus_promocao), qtd: qtdMov('bonus_promocao') },
        bonus_por_entrega: { total: _num(pag.bonus_entrega), qtd: qtdMov('bonus_entrega') },
        lucro_sistema: lucroSistema.rows[0],
        saque: saque.rows[0]
      });
    }
    res.json(resultado);
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// Listagem detalhada de pedidos no periodo, com filtro opcional por loja ou motoboy
app.get('/financeiro/pedidos', async (req, res) => {
  try {
    const { inicio, fim } = getFinanceiroRange(req);
    const params = [inicio, fim];
    // criterio=relatorio (pagina Financeiro): entregues pela data da entrega, como no relatorio para contador; demais pela data de criacao
    const colData = req.query.criterio === 'relatorio' ? "(CASE WHEN status='entregue' THEN COALESCE(t_entregue, created_at) ELSE created_at END)" : 'created_at';
    let sql = "SELECT id, loja_user, loja_name, motoboy_id, motoboy_name, tipo_pagamento, valor_pedido, valor_total, valor_motoboy, comissao, distancia, nome_promocao, desconto_promocao, status, created_at, " + colData + " AS data_ref FROM orders WHERE so_cardapio IS NOT TRUE AND " + colData + " BETWEEN $1 AND $2";
    if (req.query.loja_user) { params.push(req.query.loja_user); sql += ` AND loja_user=$${params.length}`; }
    if (req.query.motoboy_id) { params.push(req.query.motoboy_id); sql += ` AND motoboy_id=$${params.length}`; }
    sql += ' ORDER BY ' + colData + ' DESC LIMIT 2000';
    const r = await pool.query(sql, params);
    res.json(r.rows);
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// Extrato completo (caixa): todos os eventos financeiros (plataforma, lojas e motoboys) no periodo selecionado, sem limite de 48h
app.get('/financeiro/eventos', async (req, res) => {
  try {
    const { inicio, fim } = getFinanceiroRange(req);
    const r = await pool.query(
      `SELECT * FROM (
        SELECT pe.id, pe.tipo, pe.valor, pe.descricao, pe.created_at, pe.order_id, 'plataforma' as origem, NULL::varchar as nome,
            EXISTS (SELECT 1 FROM financeiro_estornos fe WHERE fe.origem_tabela='platform_events' AND fe.origem_id=pe.id) AS estornado
          FROM platform_events pe WHERE pe.created_at BETWEEN $1 AND $2
        UNION ALL
        SELECT fe2.id, 'estorno' as tipo, fe2.efeito_caixa as valor, ('Estorno de ' || COALESCE(fe2.origem_tipo,'lancamento') || ' #' || fe2.origem_id || ': ' || fe2.motivo) as descricao, fe2.created_at, NULL::integer as order_id, 'plataforma' as origem, fe2.criado_por as nome, false AS estornado
          FROM financeiro_estornos fe2 WHERE fe2.created_at BETWEEN $1 AND $2
        UNION ALL
        SELECT lwe.id, lwe.tipo, lwe.valor, lwe.descricao, lwe.created_at, lwe.order_id, 'loja' as origem, u.name as nome, false AS estornado
          FROM loja_wallet_events lwe LEFT JOIN users u ON u.id = lwe.loja_id WHERE lwe.created_at BETWEEN $1 AND $2
        UNION ALL
        SELECT mwe.id, mwe.tipo, mwe.valor, mwe.descricao, mwe.created_at, mwe.order_id, 'motoboy' as origem, u2.name as nome, false AS estornado
          FROM motoboy_wallet_events mwe LEFT JOIN users u2 ON u2.id = mwe.motoboy_id WHERE mwe.created_at BETWEEN $1 AND $2
      ) combined ORDER BY created_at DESC LIMIT 3000`,
      [inicio, fim]
    );
    res.json(r.rows);
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// ===== RELATORIO FINANCEIRO DETALHADO (contador) =====
// Data/hora em Sao Paulo a partir de uma coluna TIMESTAMP gravada em UTC
function _sqlDataSP(col) { return "to_char((" + col + ") AT TIME ZONE 'UTC' AT TIME ZONE 'America/Sao_Paulo', 'DD/MM/YYYY HH24:MI')"; }
function _num(v) { return Math.round((parseFloat(v) || 0) * 100) / 100; }
// Movimentos do caixa da plataforma (platform_wallet), com sinal: + entra no caixa, - sai do caixa.
// indicacao_loja de platform_events nao entra aqui porque o mesmo valor ja esta em referral_earnings.
const SQL_MOVIMENTOS_CAIXA = `
  SELECT 'platform_events' AS origem_tabela, pe.id, pe.tipo, pe.descricao, pe.order_id, pe.created_at,
         CASE WHEN pe.tipo='comissao' THEN pe.valor ELSE -pe.valor END AS valor_caixa,
         NULL::integer AS ref_ganhou_id, NULL::varchar AS ref_ganhou, NULL::varchar AS ref_indicado
    FROM platform_events pe WHERE pe.tipo <> 'indicacao_loja'
  UNION ALL
  SELECT 'referral_earnings', re.id, 'indicacao_' || COALESCE(re.tipo,''), 'Bonus de indicacao', re.order_id, re.created_at, -re.valor,
         re.referrer_id, ur.name, ud.name
    FROM referral_earnings re LEFT JOIN users ur ON ur.id=re.referrer_id LEFT JOIN users ud ON ud.id=re.referred_id
  UNION ALL
  SELECT 'financeiro_estornos', fe.id, 'estorno', ('Estorno de ' || COALESCE(fe.origem_tipo,'lancamento') || ' #' || fe.origem_id || ': ' || fe.motivo), NULL, fe.created_at, fe.efeito_caixa,
         NULL, NULL, NULL
    FROM financeiro_estornos fe`;
async function montarRelatorioFinanceiro(inicio, fim, inicioStr, fimStr) {
  const P = [inicio, fim];

  // 1) Lancamentos do caixa da plataforma no periodo (fonte unica do resumo, do caixa e dos bonus por motoboy)
  const wallet = (await pool.query('SELECT balance FROM platform_wallet WHERE id=1')).rows[0] || { balance: 0 };
  const depois = (await pool.query("SELECT COALESCE(SUM(valor_caixa),0) AS total FROM (" + SQL_MOVIMENTOS_CAIXA + ") m WHERE m.created_at > $1", [fim])).rows[0];
  const movRes = await pool.query("SELECT m.*, " + _sqlDataSP('m.created_at') + " AS data_hora FROM (" + SQL_MOVIMENTOS_CAIXA + ") m WHERE m.created_at BETWEEN $1 AND $2 ORDER BY m.created_at, m.origem_tabela, m.id", P);

  // Motoboy de cada bonus/taxa: pelo pedido; se o pedido nao existir mais, pelo lancamento da carteira do motoboy do mesmo pedido
  const orderIds = Array.from(new Set(movRes.rows.filter(function(m) { return m.order_id; }).map(function(m) { return m.order_id; })));
  const mbPorPedido = {}; const mbPorPedidoTipo = {};
  if (orderIds.length) {
    (await pool.query('SELECT o.id, o.motoboy_id, COALESCE(u.name, o.motoboy_name) AS nome FROM orders o LEFT JOIN users u ON u.id=o.motoboy_id WHERE o.id = ANY($1::int[])', [orderIds])).rows
      .forEach(function(r) { if (r.motoboy_id || r.nome) mbPorPedido[r.id] = { id: r.motoboy_id, nome: r.nome || '' }; });
    (await pool.query('SELECT DISTINCT ON (mwe.order_id, mwe.tipo) mwe.order_id, mwe.tipo, mwe.motoboy_id, u.name AS nome FROM motoboy_wallet_events mwe LEFT JOIN users u ON u.id=mwe.motoboy_id WHERE mwe.order_id = ANY($1::int[]) ORDER BY mwe.order_id, mwe.tipo, mwe.id', [orderIds])).rows
      .forEach(function(r) { mbPorPedidoTipo[r.order_id + ':' + r.tipo] = { id: r.motoboy_id, nome: r.nome || '' }; });
  }
  const TIPO_MWE = { bonus_entrega: 'bonus_entrega', promocao: 'bonus_promo', taxa_noturna: 'taxa_extra', taxa_chuva_admin: 'taxa_extra' };
  const nomesPorId = {};
  const idsDescricao = movRes.rows.map(function(m) { const x = /motoboy id (\d+)/i.exec(m.descricao || ''); return x ? parseInt(x[1]) : null; }).filter(Boolean);
  if (idsDescricao.length) (await pool.query('SELECT id, name FROM users WHERE id = ANY($1::int[])', [idsDescricao])).rows.forEach(function(r) { nomesPorId[r.id] = r.name; });
  function motoboyDoLancamento(m) {
    if (m.order_id && mbPorPedidoTipo[m.order_id + ':' + TIPO_MWE[m.tipo]]) return mbPorPedidoTipo[m.order_id + ':' + TIPO_MWE[m.tipo]];
    if (m.order_id && mbPorPedido[m.order_id]) return mbPorPedido[m.order_id];
    const x = /motoboy id (\d+)/i.exec(m.descricao || '');
    if (x) return { id: parseInt(x[1]), nome: nomesPorId[parseInt(x[1])] || ('motoboy #' + x[1]) };
    return { id: null, nome: 'Não identificado (pedido não encontrado)' };
  }
  // Descricao legivel (com acentos e nomes) para o anexo do caixa
  function descricaoLancamento(m, mb) {
    const ped = m.order_id ? ' #' + m.order_id : '';
    switch (m.tipo) {
      case 'comissao': return 'Comissão do pedido' + ped;
      case 'bonus_entrega': return 'Bônus por entrega – motoboy ' + mb.nome + (ped ? ' (pedido' + ped + ')' : '');
      case 'promocao': return 'Bônus de promoção – motoboy ' + mb.nome + (m.descricao ? ' (' + m.descricao + ')' : '');
      case 'taxa_noturna': return 'Taxa noturna paga pelo caixa – motoboy ' + mb.nome + (ped ? ' (pedido' + ped + ')' : '');
      case 'taxa_chuva_admin': return 'Taxa de chuva paga pelo caixa – motoboy ' + mb.nome + (ped ? ' (pedido' + ped + ')' : '');
      case 'despesa': return 'Despesa: ' + (m.descricao || '');
      case 'saque': return 'Retirada do caixa: ' + String(m.descricao || '').replace(/^Saque:\s*/, '');
      case 'estorno': return m.descricao || 'Estorno';
      default:
        if (m.origem_tabela === 'referral_earnings') return 'Bônus de indicação – ' + (m.ref_ganhou || '?') + ' por indicar ' + (m.ref_indicado || '?') + (ped ? ' (pedido' + ped + ')' : '');
        return m.descricao || m.tipo;
    }
  }
  const CATEGORIA = { comissao: 'comissao', bonus_entrega: 'bonus_entrega', promocao: 'bonus_promocao', taxa_noturna: 'taxa_chuva_noturna', taxa_chuva_admin: 'taxa_chuva_noturna', despesa: 'despesas', saque: 'retiradas', estorno: 'estornos' };
  const movimentos = movRes.rows.map(function(m) {
    const mb = (TIPO_MWE[m.tipo]) ? motoboyDoLancamento(m) : null;
    const categoria = m.origem_tabela === 'referral_earnings' ? 'bonus_indicacao' : (CATEGORIA[m.tipo] || 'outros');
    return { data_hora: m.data_hora, tipo: m.tipo, categoria: categoria, descricao: descricaoLancamento(m, mb || {}), order_id: m.order_id, origem: m.origem_tabela + '#' + m.id, motoboy_id: mb ? mb.id : (m.origem_tabela === 'referral_earnings' ? m.ref_ganhou_id : null), motoboy: mb ? mb.nome : (m.origem_tabela === 'referral_earnings' ? (m.ref_ganhou || '') : ''), valor: _num(m.valor_caixa) };
  });
  // Composicao do periodo (valores positivos; o sinal esta no nome do item)
  const comp = { comissao: 0, bonus_indicacao: 0, bonus_promocao: 0, bonus_entrega: 0, taxa_chuva_noturna: 0, despesas: 0, retiradas: 0, estornos: 0, outros: 0 };
  const qtd = { comissao: 0, bonus_indicacao: 0, bonus_promocao: 0, bonus_entrega: 0, taxa_chuva_noturna: 0, despesas: 0, retiradas: 0, estornos: 0, outros: 0 };
  movimentos.forEach(function(m) { const k = m.categoria; qtd[k]++; comp[k] += (k === 'comissao' || k === 'estornos' || k === 'outros') ? m.valor : -m.valor; });
  Object.keys(comp).forEach(function(k) { comp[k] = _num(comp[k]); });

  const resumo = {
    comissao: { total: comp.comissao, qtd: qtd.comissao },
    bonus_indicacao: { total: comp.bonus_indicacao, qtd: qtd.bonus_indicacao },
    bonus_promocao: { total: comp.bonus_promocao, qtd: qtd.bonus_promocao },
    bonus_entrega: { total: comp.bonus_entrega, qtd: qtd.bonus_entrega },
    taxa_chuva_noturna: { total: comp.taxa_chuva_noturna, qtd: qtd.taxa_chuva_noturna },
    despesas: { total: comp.despesas, qtd: qtd.despesas },
    estornos: { total: comp.estornos, qtd: qtd.estornos }
  };
  resumo.lucro = _num(comp.comissao - comp.bonus_indicacao - comp.bonus_promocao - comp.bonus_entrega - comp.taxa_chuva_noturna - comp.despesas + comp.estornos + comp.outros);

  const entradas = _num(movimentos.reduce(function(s, m) { return s + (m.valor > 0 ? m.valor : 0); }, 0));
  const saidas = _num(movimentos.reduce(function(s, m) { return s + (m.valor < 0 ? -m.valor : 0); }, 0));
  const saldoFim = _num(_num(wallet.balance) - _num(depois.total));
  const caixa = { saldo_inicio: _num(saldoFim - (entradas - saidas)), entradas: entradas, saidas: saidas, saldo_fim: saldoFim, composicao: comp, movimentos: movimentos };
  const retiradas = movimentos.filter(function(m) { return m.categoria === 'retiradas'; }).map(function(m) { return { data_hora: m.data_hora, descricao: m.descricao, valor: -m.valor }; });

  // 2) Pedidos entregues (data da entrega)
  const pedRes = await pool.query("SELECT id, COALESCE(loja_name, loja_user) AS loja, motoboy_id, motoboy_name, tipo_pagamento, valor_total, valor_motoboy, comissao, valor_pedido, " + _sqlDataSP('COALESCE(t_entregue, created_at)') + " AS data_hora FROM orders WHERE status='entregue' AND so_cardapio IS NOT TRUE AND COALESCE(t_entregue, created_at) BETWEEN $1 AND $2 ORDER BY COALESCE(t_entregue, created_at), id", P);
  const pedidos = pedRes.rows.map(function(o) { return { data_hora: o.data_hora, id: o.id, loja: o.loja || '', motoboy_id: o.motoboy_id, motoboy: o.motoboy_name || '', pagamento: o.tipo_pagamento || '', tele: _num(o.valor_total), motoboy_valor: _num(o.valor_motoboy), comissao: _num(o.comissao), valor_pedido: _num(o.valor_pedido) }; });

  // Valores coletados pelos motoboys (dinheiro e cartao por aproximacao); maquina da loja so informativo
  const coletas = pedidos.filter(function(o) { return o.pagamento === 'dinheiro' || o.pagamento === 'cartao_aproximacao'; })
    .map(function(o) { return { data_hora: o.data_hora, id: o.id, loja: o.loja, motoboy: o.motoboy, pagamento: o.pagamento, valor: o.valor_pedido }; });
  const maquina = pedidos.filter(function(o) { return o.pagamento === 'maquina'; })
    .map(function(o) { return { data_hora: o.data_hora, id: o.id, loja: o.loja, motoboy: o.motoboy, valor: o.valor_pedido }; });

  // Pagamentos por motoboy: corridas dos pedidos + bonus/taxas dos MESMOS lancamentos do caixa usados no resumo
  const pagMap = {};
  const pag = function(id, nome) { const k = id ? 'id' + id : 'n' + (nome || '-'); if (!pagMap[k]) pagMap[k] = { motoboy_id: id || null, motoboy: nome || '', corridas_qtd: 0, corridas: 0, bonus_entrega: 0, bonus_promocao: 0, bonus_indicacao: 0, taxa_chuva_noturna: 0 }; if (nome && !pagMap[k].motoboy) pagMap[k].motoboy = nome; return pagMap[k]; };
  pedidos.forEach(function(o) { if (!o.motoboy_id && !o.motoboy) return; const p = pag(o.motoboy_id, o.motoboy); p.corridas_qtd++; p.corridas += o.motoboy_valor; });
  movimentos.forEach(function(m) { if (['bonus_entrega', 'bonus_promocao', 'bonus_indicacao', 'taxa_chuva_noturna'].indexOf(m.categoria) < 0) return; pag(m.motoboy_id, m.motoboy)[m.categoria] += -m.valor; });
  const pagamentosMotoboys = Object.keys(pagMap).map(function(k) { const p = pagMap[k]; ['corridas', 'bonus_entrega', 'bonus_promocao', 'bonus_indicacao', 'taxa_chuva_noturna'].forEach(function(c) { p[c] = _num(p[c]); }); p.total = _num(p.corridas + p.bonus_entrega + p.bonus_promocao + p.bonus_indicacao + p.taxa_chuva_noturna); return p; })
    .sort(function(a, b) { return String(a.motoboy).localeCompare(String(b.motoboy)); });

  // Indicacoes
  const indRes = await pool.query("SELECT re.id, re.tipo, re.valor, re.order_id, r.name AS ganhou, r.role AS ganhou_tipo, d.name AS indicado, d.role AS indicado_tipo, " + _sqlDataSP('re.created_at') + " AS data_hora FROM referral_earnings re LEFT JOIN users r ON r.id=re.referrer_id LEFT JOIN users d ON d.id=re.referred_id WHERE re.created_at BETWEEN $1 AND $2 ORDER BY re.created_at, re.id", P);
  const indicacoes = indRes.rows.map(function(r) { return { data_hora: r.data_hora, ganhou: r.ganhou || '', ganhou_tipo: r.ganhou_tipo || '', indicado: r.indicado || '', indicado_tipo: r.indicado_tipo || '', tipo: r.tipo || '', order_id: r.order_id, valor: _num(r.valor) }; });

  // Saques dos motoboys (aprovados pela data do pagamento; demais pela data do pedido)
  const smRes = await pool.query("SELECT w.id, COALESCE(u.name, w.motoboy_name) AS motoboy, w.valor, w.status, " + _sqlDataSP("CASE WHEN w.status='aprovado' THEN w.updated_at ELSE w.created_at END") + " AS data_hora FROM withdrawals w LEFT JOIN users u ON u.id=w.motoboy_id WHERE w.motoboy_id IS NOT NULL AND ((w.status='aprovado' AND w.updated_at BETWEEN $1 AND $2) OR (w.status<>'aprovado' AND w.created_at BETWEEN $1 AND $2)) ORDER BY CASE WHEN w.status='aprovado' THEN w.updated_at ELSE w.created_at END, w.id", P);
  const saquesMotoboys = smRes.rows.map(function(w) { return { data_hora: w.data_hora, id: w.id, motoboy: w.motoboy || '', valor: _num(w.valor), status: w.status || '' }; });

  // Lojas: depositos (recarga Mercado Pago) e saques pagos as lojas
  const depRes = await pool.query("SELECT lwe.id, u.name AS loja, lwe.valor, " + _sqlDataSP('lwe.created_at') + " AS data_hora FROM loja_wallet_events lwe LEFT JOIN users u ON u.id=lwe.loja_id WHERE lwe.tipo='recarga_mp' AND lwe.created_at BETWEEN $1 AND $2 ORDER BY lwe.created_at, lwe.id", P);
  const depositosLojas = depRes.rows.map(function(d) { return { data_hora: d.data_hora, id: d.id, loja: d.loja || '', valor: _num(d.valor), meio: 'Mercado Pago' }; });
  const slRes = await pool.query("SELECT w.id, COALESCE(u.name, w.loja_name) AS loja, w.valor, " + _sqlDataSP('w.updated_at') + " AS data_hora FROM withdrawals w LEFT JOIN users u ON u.id=w.loja_id WHERE w.loja_id IS NOT NULL AND w.status='aprovado' AND w.updated_at BETWEEN $1 AND $2 ORDER BY w.updated_at, w.id", P);
  const saquesLojas = slRes.rows.map(function(s) { return { data_hora: s.data_hora, id: s.id, loja: s.loja || '', valor: _num(s.valor) }; });

  // Despesas (com marcacao das que foram estornadas, em qualquer data)
  const despRes = await pool.query("SELECT pe.id, pe.descricao, pe.valor, " + _sqlDataSP('pe.created_at') + " AS data_hora, EXISTS (SELECT 1 FROM financeiro_estornos fe WHERE fe.origem_tabela='platform_events' AND fe.origem_id=pe.id) AS estornada FROM platform_events pe WHERE pe.tipo='despesa' AND pe.created_at BETWEEN $1 AND $2 ORDER BY pe.created_at, pe.id", P);
  const despesas = despRes.rows.map(function(d) { return { data_hora: d.data_hora, id: d.id, descricao: d.descricao || '', valor: _num(d.valor), estornada: !!d.estornada }; });

  // Estornos lancados no periodo
  const estRes = await pool.query("SELECT fe.id, fe.origem_tabela, fe.origem_id, fe.origem_tipo, fe.valor, fe.efeito_caixa, fe.motivo, fe.criado_por, " + _sqlDataSP('fe.created_at') + " AS data_hora FROM financeiro_estornos fe WHERE fe.created_at BETWEEN $1 AND $2 ORDER BY fe.created_at, fe.id", P);
  const estornos = estRes.rows.map(function(e) { return { data_hora: e.data_hora, id: e.id, referencia: (e.origem_tipo || e.origem_tabela) + ' #' + e.origem_id, valor_original: _num(e.valor), efeito_caixa: _num(e.efeito_caixa), motivo: e.motivo || '', criado_por: e.criado_por || '' }; });

  // Saldos de terceiros sob guarda da plataforma (carteiras das lojas e dos motoboys).
  // Nao ha historico completo das carteiras para recalcular inicio/fim do periodo: posicao na data de emissao.
  const sl = (await pool.query("SELECT COUNT(*) AS qtd, COALESCE(SUM(credit),0) AS total, COALESCE(SUM(CASE WHEN credit > 0 THEN credit ELSE 0 END),0) AS positivo, COALESCE(SUM(CASE WHEN credit < 0 THEN credit ELSE 0 END),0) AS negativo FROM users WHERE role='loja'")).rows[0];
  const sm = (await pool.query("SELECT COUNT(*) AS qtd, COALESCE(SUM(balance),0) AS total, COALESCE(SUM(CASE WHEN balance > 0 THEN balance ELSE 0 END),0) AS positivo, COALESCE(SUM(CASE WHEN balance < 0 THEN balance ELSE 0 END),0) AS negativo FROM users WHERE role='motoboy'")).rows[0];
  const saldosTerceiros = {
    posicao: 'emissao',
    lojas: { qtd: parseInt(sl.qtd), total: _num(sl.total), positivo: _num(sl.positivo), negativo: _num(sl.negativo) },
    motoboys: { qtd: parseInt(sm.qtd), total: _num(sm.total), positivo: _num(sm.positivo), negativo: _num(sm.negativo) }
  };

  return {
    versao: 2,
    empresa: { razao_social: String(process.env.EMPRESA_RAZAO_SOCIAL || '').trim(), cnpj: String(process.env.EMPRESA_CNPJ || '').trim() },
    periodo: { inicio: inicioStr, fim: fimStr },
    resumo: resumo,
    caixa: caixa,
    retiradas: retiradas,
    pedidos: pedidos,
    coletas: coletas,
    maquina_loja: maquina,
    pagamentos_motoboys: pagamentosMotoboys,
    indicacoes: indicacoes,
    saques_motoboys: saquesMotoboys,
    depositos_lojas: depositosLojas,
    saques_lojas: saquesLojas,
    despesas: despesas,
    estornos: estornos,
    saldos_terceiros: saldosTerceiros
  };
}

// Emite o relatorio do periodo e arquiva no banco (registro imutavel; o PDF/planilha sao gerados a partir destes dados)
app.post('/financeiro/relatorios', async (req, res) => {
  try {
    const { inicio, fim, inicioStr, fimStr } = getFinanceiroRange(req);
    const dados = await montarRelatorioFinanceiro(inicio, fim, inicioStr, fimStr);
    const idRes = await pool.query("SELECT nextval(pg_get_serial_sequence('relatorios_emitidos','id')) AS id");
    const id = parseInt(idRes.rows[0].id);
    const agora = new Date();
    const emitidoPor = String((req.body && req.body.emitido_por) || '').slice(0, 100) || null;
    dados.relatorio_id = id;
    dados.emitido_em = agora.toLocaleString('pt-BR', { timeZone: 'America/Sao_Paulo' });
    dados.emitido_por = emitidoPor || '';
    const totais = { lucro: dados.resumo.lucro, comissao: dados.resumo.comissao.total, despesas: dados.resumo.despesas.total, saldo_inicio: dados.caixa.saldo_inicio, saldo_fim: dados.caixa.saldo_fim, pedidos: dados.pedidos.length };
    await pool.query('INSERT INTO relatorios_emitidos (id, emitido_em, periodo_inicio, periodo_fim, emitido_por, totais, dados) VALUES ($1,$2,$3,$4,$5,$6,$7)', [id, agora, inicioStr, fimStr, emitidoPor, JSON.stringify(totais), JSON.stringify(dados)]);
    res.json({ id: id, dados: dados });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// Lista dos relatorios ja emitidos (sem os dados completos)
app.get('/financeiro/relatorios', async (req, res) => {
  try {
    // Filtro opcional: relatorios cujo periodo cobre alguma parte do periodo filtrado
    let where = ''; const params = [];
    if (req.query.inicio || req.query.fim) { const { inicioStr, fimStr } = getFinanceiroRange(req); params.push(inicioStr, fimStr); where = ' WHERE periodo_fim >= $1::date AND periodo_inicio <= $2::date'; }
    const r = await pool.query("SELECT id, " + _sqlDataSP('emitido_em') + " AS emitido_em, to_char(periodo_inicio,'DD/MM/YYYY') AS periodo_inicio, to_char(periodo_fim,'DD/MM/YYYY') AS periodo_fim, emitido_por, totais FROM relatorios_emitidos" + where + " ORDER BY id DESC LIMIT 200", params);
    res.json(r.rows);
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// Dados de um relatorio emitido, para baixar de novo exatamente igual
app.get('/financeiro/relatorios/:id', async (req, res) => {
  try {
    const r = await pool.query('SELECT id, dados FROM relatorios_emitidos WHERE id=$1', [parseInt(req.params.id) || 0]);
    if (!r.rows.length) return res.status(404).json({ error: 'Relatorio nao encontrado' });
    res.json({ id: r.rows[0].id, dados: r.rows[0].dados });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

// Estorno de um lancamento do caixa da plataforma (platform_events). Registros financeiros nao sao apagados:
// a correcao e um novo lancamento com referencia ao original e motivo, que ajusta o saldo do caixa.
app.post('/financeiro/estornos', async (req, res) => {
  const client = await pool.connect();
  try {
    const eventoId = parseInt(req.body && req.body.evento_id);
    const motivo = String((req.body && req.body.motivo) || '').trim();
    const criadoPor = String((req.body && req.body.criado_por) || '').slice(0, 100) || null;
    if (!eventoId) return res.status(400).json({ error: 'Lancamento invalido.' });
    if (!motivo) return res.status(400).json({ error: 'Informe o motivo do estorno.' });
    await client.query('BEGIN');
    const evRes = await client.query('SELECT id, tipo, valor FROM platform_events WHERE id=$1 FOR UPDATE', [eventoId]);
    if (!evRes.rows.length) { await client.query('ROLLBACK'); return res.status(404).json({ error: 'Lancamento nao encontrado.' }); }
    const ev = evRes.rows[0];
    const ja = await client.query("SELECT id FROM financeiro_estornos WHERE origem_tabela='platform_events' AND origem_id=$1", [eventoId]);
    if (ja.rows.length) { await client.query('ROLLBACK'); return res.status(409).json({ error: 'Este lancamento ja foi estornado.' }); }
    const v = _num(ev.valor);
    // comissao entrou no caixa -> estorno tira; os demais sairam do caixa -> estorno devolve
    const efeito = ev.tipo === 'comissao' ? -v : v;
    if (ev.tipo === 'comissao') {
      await client.query('UPDATE platform_wallet SET balance = balance - $1, total_ganho = total_ganho - $1, updated_at=NOW() WHERE id=1', [v]);
    } else {
      await client.query('UPDATE platform_wallet SET balance = balance + $1, total_sacado = total_sacado - $1, updated_at=NOW() WHERE id=1', [v]);
    }
    const ins = await client.query('INSERT INTO financeiro_estornos (origem_tabela, origem_id, origem_tipo, valor, efeito_caixa, motivo, criado_por) VALUES ($1,$2,$3,$4,$5,$6,$7) RETURNING *', ['platform_events', eventoId, ev.tipo, v, efeito, motivo, criadoPor]);
    await client.query('COMMIT');
    console.log('[ESTORNO] platform_events #' + eventoId + ' (' + ev.tipo + ', R$ ' + v.toFixed(2) + ') estornado por ' + (criadoPor || '-') + ': ' + motivo);
    res.json({ ok: true, estorno: ins.rows[0] });
  } catch (e) {
    try { await client.query('ROLLBACK'); } catch (eRb) {}
    res.status(500).json({ error: e.message });
  } finally { client.release(); }
});

// ===== AUTO-OFFLINE DE MOTOBOYS (feito pelo servidor, funciona com o app fechado) =====
// Regras (rodam a cada MOTOBOY_JOB_INTERVALO_MIN e ao iniciar). Nenhuma derruba motoboy com pedido em andamento.
// 1) Online ha mais de MOTOBOY_ONLINE_MAX_MIN: conta de online_since; se vazio, da ultima localizacao ou do ultimo login.
// 2) Fantasma: online e sem localizacao (motoboy_localizacao.updated_at) ha mais de MOTOBOY_FANTASMA_MIN,
//    ou que nunca mandou localizacao e esta online ha mais desse tempo.
// Quem esta online sem online_since recebe online_since = agora (depois de aplicar as regras).
// Pedido ativo parado ha mais de MOTOBOY_PEDIDO_PARADO_H horas: so registra no log.
const MOTOBOY_ONLINE_MAX_MIN = 360;
const MOTOBOY_FANTASMA_MIN = 30;
const MOTOBOY_PEDIDO_PARADO_H = 12;
const MOTOBOY_JOB_INTERVALO_MIN = 30;
const SQL_SEM_PEDIDO_ATIVO = "NOT EXISTS (SELECT 1 FROM orders o WHERE o.motoboy_id=u.id AND o.status NOT IN ('pendente','entregue','retornado','cancelado'))";
const _pedidoParadoLogado = {};
async function _derrubarMotoboyOffline(id, motivo) {
  // Confere de novo, na mesma instrucao, que continua online e sem pedido em andamento
  const r = await pool.query("UPDATE users u SET online=false, online_since=NULL WHERE u.id=$1 AND u.role='motoboy' AND u.online=true AND " + SQL_SEM_PEDIDO_ATIVO + " RETURNING u.id, u.name", [id]);
  if (r.rows.length) console.log('[JOB] Motoboy id=' + id + ' (' + (r.rows[0].name || '') + ') colocado offline automaticamente: ' + motivo);
  return r.rows.length > 0;
}
// Ultima rodada do job (para conferencia: GET /motoboys/auto-offline/status)
const _autoOfflineStatus = { ultima_rodada: null, derrubados: [], preenchidos: [], pedidos_parados: [], erros: [] };
async function checkMotoboyAutoOffline() {
  const agora = Date.now();
  const st = { ultima_rodada: new Date(agora).toISOString(), derrubados: [], preenchidos: [], pedidos_parados: [], erros: [] };
  try { await pool.query('ALTER TABLE users ADD COLUMN IF NOT EXISTS last_app_activity BIGINT'); } catch (eCol) {} // garante a coluna mesmo na 1a rodada ao iniciar
  const hm = function(ms) { return _horaSP(ms) + ' ' + new Date(ms).toLocaleDateString('pt-BR', { timeZone: 'America/Sao_Paulo' }); };
  try {
    const r = await pool.query(
      "SELECT u.id, u.online_since, u.ultimo_login, u.last_app_activity, (EXTRACT(EPOCH FROM ml.updated_at) * 1000)::BIGINT AS loc_ms " +
      "FROM users u LEFT JOIN motoboy_localizacao ml ON ml.motoboy_id=u.id " +
      "WHERE u.role='motoboy' AND u.online=true AND " + SQL_SEM_PEDIDO_ATIVO);
    for (const m of r.rows) {
      try {
        const onlineSince = parseInt(m.online_since) || 0;
        const locMs = parseInt(m.loc_ms) || 0;
        const inicio = onlineSince || locMs || parseInt(m.ultimo_login) || 0;
        let motivo = null;
        if (inicio && agora - inicio >= MOTOBOY_ONLINE_MAX_MIN * 60 * 1000) motivo = 'online ha mais de ' + (MOTOBOY_ONLINE_MAX_MIN / 60) + 'h (desde ' + hm(inicio) + (onlineSince ? '' : locMs ? ', pela ultima localizacao' : ', pelo ultimo login') + ')';
        else if (locMs && agora - locMs >= MOTOBOY_FANTASMA_MIN * 60 * 1000) motivo = 'sem enviar localizacao ha mais de ' + MOTOBOY_FANTASMA_MIN + 'min (ultima: ' + hm(locMs) + ')';
        else if (!locMs && onlineSince && agora - onlineSince >= MOTOBOY_FANTASMA_MIN * 60 * 1000) motivo = 'nunca enviou localizacao e esta online ha mais de ' + MOTOBOY_FANTASMA_MIN + 'min (desde ' + hm(onlineSince) + ')';
        else {
          // App fechado: o celular continua mandando localizacao em segundo plano, mas o motoboy nao abre o app ha 30 min.
          // Conta o ultimo uso do app (ou a hora em que ficou online, se for mais recente).
          // Sem registro de uso ainda (ex.: logo depois de publicar): comeca a contar agora, sem derrubar
          if (!parseInt(m.last_app_activity)) { await pool.query('UPDATE users SET last_app_activity=$1 WHERE id=$2 AND last_app_activity IS NULL', [agora, m.id]); continue; }
          const usoMs = Math.max(parseInt(m.last_app_activity) || 0, onlineSince);
          if (usoMs && agora - usoMs >= MOTOBOY_FANTASMA_MIN * 60 * 1000) motivo = 'sem abrir o app ha mais de ' + MOTOBOY_FANTASMA_MIN + 'min (ultimo uso: ' + hm(usoMs) + ')';
        }
        if (motivo && await _derrubarMotoboyOffline(m.id, motivo)) st.derrubados.push({ id: m.id, motivo: motivo });
      } catch (eM) { st.erros.push('motoboy ' + m.id + ': ' + eM.message); console.error('[JOB] auto-offline motoboy ' + m.id + ':', eM.message); }
    }
  } catch (e) { st.erros.push('regras: ' + e.message); console.error('[JOB] checkMotoboyAutoOffline (regras):', e.message); }
  // Quem continua online sem online_since passa a contar a partir de agora
  try {
    const fill = await pool.query("UPDATE users SET online_since=$1 WHERE role='motoboy' AND online=true AND online_since IS NULL RETURNING id", [agora]);
    st.preenchidos = fill.rows.map(function(x) { return x.id; });
    if (fill.rows.length) console.log('[JOB] online_since preenchido (agora) para motoboys online sem registro: ' + st.preenchidos.join(', '));
  } catch (e) { st.erros.push('online_since: ' + e.message); console.error('[JOB] checkMotoboyAutoOffline (online_since):', e.message); }
  // Pedidos ativos parados: so log (no maximo 1x por hora por pedido)
  try {
    const parados = await pool.query("SELECT id, motoboy_id, status FROM orders WHERE motoboy_id IS NOT NULL AND status NOT IN ('pendente','entregue','retornado','cancelado') AND created_at < NOW() - INTERVAL '" + MOTOBOY_PEDIDO_PARADO_H + " hours'");
    parados.rows.forEach(function(o) {
      st.pedidos_parados.push({ id: o.id, motoboy_id: o.motoboy_id, status: o.status });
      if (_pedidoParadoLogado[o.id] && agora - _pedidoParadoLogado[o.id] < 60 * 60 * 1000) return;
      _pedidoParadoLogado[o.id] = agora;
      console.warn('[JOB] Pedido #' + o.id + ' ativo (' + o.status + ') ha mais de ' + MOTOBOY_PEDIDO_PARADO_H + 'h com o motoboy id=' + o.motoboy_id + ' - isso segura o motoboy online. Pedido nao alterado.');
    });
  } catch (e) { st.erros.push('pedidos parados: ' + e.message); console.error('[JOB] checkMotoboyAutoOffline (pedidos parados):', e.message); }
  Object.assign(_autoOfflineStatus, st);
}
// ===== OFFLINE GERAL DIARIO (23:01 SP) =====
// Todo dia as MOTOBOY_OFFLINE_DIARIO_HORA (horario de Brasilia) coloca offline todos os motoboys online SEM pedido em andamento.
// Roda 1x por dia: a data da ultima execucao fica em settings.offline_23h_ultima_data (vale mesmo com reinicio do servidor).
// Se o servidor reiniciar entre 23:01 e 23:59 e ainda nao rodou hoje, roda uma vez; depois da meia-noite, nao.
// Quem estava com pedido continua online e so sai pelas regras normais. Ninguem e reativado.
const MOTOBOY_OFFLINE_DIARIO_HORA = '23:01';
function _dataHoraSP(ms) {
  const d = new Date(ms);
  return { data: d.toLocaleDateString('en-CA', { timeZone: 'America/Sao_Paulo' }), hora: new Intl.DateTimeFormat('en-GB', { timeZone: 'America/Sao_Paulo', hour: '2-digit', minute: '2-digit', hourCycle: 'h23' }).format(d) };
}
async function checkOfflineDiarioMotoboys(agoraMs) {
  const agora = agoraMs || Date.now();
  const sp = _dataHoraSP(agora);
  if (sp.hora < MOTOBOY_OFFLINE_DIARIO_HORA) return null;
  try {
    // Marca o dia antes de agir: so uma execucao por dia, mesmo com reinicio ou mais de uma instancia
    const marca = await pool.query('UPDATE settings SET offline_23h_ultima_data=$1 WHERE id=1 AND offline_23h_ultima_data IS DISTINCT FROM $1 RETURNING id', [sp.data]);
    if (!marca.rows.length) return null;
    const der = await pool.query("UPDATE users u SET online=false, online_since=NULL WHERE u.role='motoboy' AND u.online=true AND " + SQL_SEM_PEDIDO_ATIVO + " RETURNING u.id, u.name");
    const mant = await pool.query("SELECT u.id, u.name FROM users u WHERE u.role='motoboy' AND u.online=true AND NOT " + SQL_SEM_PEDIDO_ATIVO);
    const reg = {
      data: sp.data, hora: sp.hora, executado_em: new Date(agora).toISOString(),
      derrubados: der.rows.map(function(x) { return { id: x.id, nome: x.name || '' }; }),
      mantidos_por_pedido: mant.rows.map(function(x) { return { id: x.id, nome: x.name || '' }; })
    };
    _autoOfflineStatus.offline_23h = reg;
    console.log('[JOB] Offline diario ' + sp.data + ' ' + sp.hora + ' SP: ' + reg.derrubados.length + ' motoboy(s) colocado(s) offline' + (reg.derrubados.length ? ' (' + reg.derrubados.map(function(x) { return x.id + ' ' + x.nome; }).join(', ') + ')' : '') + '; ' + reg.mantidos_por_pedido.length + ' mantido(s) por pedido em andamento' + (reg.mantidos_por_pedido.length ? ' (' + reg.mantidos_por_pedido.map(function(x) { return x.id + ' ' + x.nome; }).join(', ') + ')' : '') + '.');
    return reg;
  } catch (e) { console.error('[JOB] checkOfflineDiarioMotoboys:', e.message); _autoOfflineStatus.offline_23h_erro = e.message; return null; }
}

app.get('/motoboys/auto-offline/status', function(req, res) {
  res.json(Object.assign({ regras: { online_max_min: MOTOBOY_ONLINE_MAX_MIN, fantasma_min: MOTOBOY_FANTASMA_MIN, pedido_parado_h: MOTOBOY_PEDIDO_PARADO_H } }, _autoOfflineStatus));
});

// Mensagem "Pedido confirmado" pro cliente: endereco sem bairro repetido, nome da forma de pagamento e destaque do comprovante no PIX
function _enderecoCliente(o) {
  const base = String(o.endereco_entrega || '');
  const bairro = o.bairro_destino && base.toLowerCase().indexOf(String(o.bairro_destino).toLowerCase()) === -1 ? o.bairro_destino : null;
  return [base, o.complemento_entrega, bairro].filter(Boolean).join(', ');
}
function _nomePagamento(tp) {
  return ({ pix_direto: '💸 PIX', pix: 'Pix / pagamento online', dinheiro: 'Dinheiro', maquina: 'Cartão (maquininha)', cartao_credito: 'Cartão (maquininha)', cartao_debito: 'Cartão (maquininha)', cartao_aproximacao: 'Cartão por aproximação', ifood: 'iFood' })[tp] || tp || '-';
}
function _avisoComprovante(o) {
  return o && o.tipo_pagamento === 'pix_direto' ? '🧾📎 *IMPORTANTE: depois de pagar o PIX, ENVIE O COMPROVANTE AQUI nesta conversa!* 👇\n⚠️ Sem o comprovante a loja não consegue confirmar o seu pagamento.\n\n' : '';
}
// Rota PIX: avisos ao cliente que o PIX normal recebe no PUT /orders ("em preparo" e "coletado" com o codigo de entrega).
// A rota cria e coleta as entregas direto no banco, entao manda por aqui, com os mesmos textos e destinos do PUT /orders.
const _LOJA_BOT_URL_ROTA = 'https://flashdrop-loja-bot-production.up.railway.app', _LOJA_BOT_SECRET_ROTA = 'flashdrop-loja-bot-secret';
function _avisoClienteRotaPreparo(order) {
  try {
    if (!order || !order.telefone_cliente) return;
    const endereco = _enderecoCliente(order);
    const msgPrep = '📋 Pedido confirmado! #' + order.id + '\n\n' +
      'Seu pedido foi recebido com sucesso e já está em preparação. 🧑‍🍳🍔\n\n' +
      '📍 Endereço de entrega: ' + endereco + '\n' +
      '💰 Forma de pagamento: ' + _nomePagamento(order.tipo_pagamento) + '\n' + '⏱️ Tempo estimado de preparo: 40 a 90 minutos' + '\n\n' + _avisoComprovante(order) +
      '⏳ Agora é só aguardar, em breve seu pedido ficará pronto para envio! 🎉';
    axios.post(_LOJA_BOT_URL_ROTA + '/api/send-message', { lojaId: String(order.loja_user), phone: order.telefone_cliente, message: msgPrep }, { headers: { 'x-bot-secret': _LOJA_BOT_SECRET_ROTA } }).catch(e => console.error('[ROTA PIX] em_preparo cliente:', e.message));
  } catch (e) { console.error('[ROTA PIX] aviso preparo cliente:', e.message); }
}
function _avisoSistema(pedidoId, tipo, phone, message) {
  if (_avisosLog) return _avisosLog.enviar(pedidoId, tipo, phone, message);
  const url = process.env.BOT_URL, sec = process.env.BOT_SECRET;
  if (url && sec && phone) return axios.post(url + '/api/send-message', { phone, message }, { headers: { 'x-bot-secret': sec } }).catch(e => console.error('[BOT] aviso ' + tipo + ':', e.message));
}
async function _avisoClienteRotaColetado(order) {
  try {
    if (!order || !order.telefone_cliente) return;
    let telLoja = null; try { const l = await pool.query('SELECT phone FROM users WHERE username=$1', [order.loja_user]); if (l.rows.length) telLoja = l.rows[0].phone; } catch (e) {}
    const url = process.env.BOT_URL, sec = process.env.BOT_SECRET;
    if (url && sec) _avisoSistema(order.id, 'coletado', order.telefone_cliente, _msgColetadoCliente(order.delivery_code || '----', telLoja));
    axios.post(_LOJA_BOT_URL_ROTA + '/api/send-message', { lojaId: String(order.loja_user), phone: order.telefone_cliente, message: _msgColetadoCliente(order.delivery_code || '', telLoja) }, { headers: { 'x-bot-secret': _LOJA_BOT_SECRET_ROTA } }).catch(e => console.error('[LOJA BOT] Erro coletado cliente loja (rota PIX):', e.message));
  } catch (e) { console.error('[ROTA PIX] aviso coletado cliente:', e.message); }
}
_rota = require('./rota_ifood')({ app, pool, axios, bot, PORT, ADMIN_ID, sanitize, txtPuro: _txtPuro, tokenDe: _tokenDe, adminDe: _adminDe, motivoDisponivel: _motivoDisponivel, premiacaoRota: (id) => _premiacaoRota(id), aplicarPenalidadeMotoboy, descPenalidade: _descPenalidade, registrarEvento: registrarEventoMotoboyPedido, bairroColeta: _bairroColeta, msgDisponivelSecundario: _msgDisponivelSecundario, sendPushToOnlineMotoboys, bloqueioFuncionamento: _bloqueioFuncionamento, msgPreparoSecundario: _msgPreparoSecundario, preparoNoGrupo2: _PREPARO_NO_GRUPO2, linhasKmGanho: _linhasKmGanho, grupo2Permitido: _grupo2Permitido, avisoClienteRotaPreparo: _avisoClienteRotaPreparo, avisoClienteRotaColetado: _avisoClienteRotaColetado });
_cf = require('./cardapio_fechado')({ app, pool, axios, calcTele: (d) => _freteCheioCalculado(d), sanitize, tokenDe: _tokenDe, adminDe: _adminDe, estadoFuncionamento, configFuncionamento: _configFuncionamento, requisicaoDoAdmin: _requisicaoDoAdmin, saldoBloqueadoLoja: (u) => getSaldoBloqueadoLoja(u), lojaBotUrl: _LOJA_BOT_URL_ROTA, lojaBotSecret: _LOJA_BOT_SECRET_ROTA, confirmarWhatsapp: (o, op) => (_cobpix ? _cobpix.enviarConfirmacao(o, op) : Promise.reject(new Error('Confirmação indisponível.'))) });
_cobpix = require('./cobranca_pix')({ app, pool, axios, tokenDe: _tokenDe, saldoBloqueadoLoja: (u) => getSaldoBloqueadoLoja(u), lojaBotUrl: _LOJA_BOT_URL_ROTA, lojaBotSecret: _LOJA_BOT_SECRET_ROTA });
_msgcli = require('./mensagens_clientes')({ app, pool, axios, tokenDe: _tokenDe, saldoBloqueadoLoja: (u) => getSaldoBloqueadoLoja(u), lojaBotUrl: _LOJA_BOT_URL_ROTA, lojaBotSecret: _LOJA_BOT_SECRET_ROTA });
_agend = require('./agendamento')({ app, pool, tokenDe: _tokenDe });
_minimos = require('./minimos')({ app, pool, tokenDe: _tokenDe });
_cupons = require('./cupons')({ app, pool, tokenDe: _tokenDe });
require('./sugestao_cardapio')({ app, pool, tokenDe: _tokenDe });
_carrinhos = require('./carrinho_abandonado')({ app, pool, tokenDe: _tokenDe });
_cashback = require('./cashback')({ app, pool, tokenDe: _tokenDe });
_lucro = require('./lucro')({ app, pool, tokenDe: _tokenDe });
// Campanha "Compre e ganhe": o prêmio vai pelo robô da loja (_atend é criado mais abaixo)
_campanhas = require('./campanhas')({ app, pool, tokenDe: _tokenDe, cupons: _cupons, cashback: _cashback, enviarAviso: (l, t, m) => (_atend && _atend.enviarAviso ? _atend.enviarAviso(l, t, m) : false) });
require('./wpp_sistema')({ app, axios, adminDe: _adminDe });
_avisosLog = require('./avisos_log')({ app, pool, axios, adminDe: _adminDe });
try { require('./limpeza_pedidos')({ app, pool, adminDe: _adminDe }); } catch (e) { console.error('[LIMPEZA PEDIDOS] não carregou:', e.message); }
_admWpp = require('./admin_wpp')({ app, pool, axios, adminDe: _adminDe, porta: PORT });
require('./robo_admin')({ app, pool, adminDe: _adminDe, estadoFuncionamento, configFuncionamento: _configFuncionamento, admWpp: _admWpp,
  entrega: require('./robo_entrega')({ pool, axios, geo: () => _atend && _atend.geo, calcTele: (d) => _freteCheioCalculado(d), estadoFuncionamento, configFuncionamento: _configFuncionamento, porta: PORT }) });
_avisoLoja = require('./avisos_loja')({ app, pool, axios, tokenDe: _tokenDe, saldoBloqueadoLoja: (u) => getSaldoBloqueadoLoja(u), lojaBotUrl: _LOJA_BOT_URL_ROTA, lojaBotSecret: _LOJA_BOT_SECRET_ROTA });
_atend = require('./atendente_whatsapp')({ app, pool, axios, tokenDe: _tokenDe, saldoBloqueadoLoja: (u) => getSaldoBloqueadoLoja(u), lojaBotSecret: _LOJA_BOT_SECRET_ROTA, calcTele: (d) => _freteCheioCalculado(d), disponibilidadePagamento, estadoFuncionamento, configFuncionamento: _configFuncionamento, gerarPix: require('./cobranca_pix').gerarPixCopiaCola, minimos: _minimos, lojaBotUrl: _LOJA_BOT_URL_ROTA, porta: PORT });
// Testes automatizados (so com FD_TEST=1): acesso aos jobs para simular o tempo
if (process.env.FD_TEST === '1') global.__fdTest = { autoOffline: checkMotoboyAutoOffline, offlineDiario: checkOfflineDiarioMotoboys, msgDisponivelSecundario: _msgDisponivelSecundario, msgPreparoSecundario: _msgPreparoSecundario, checkLateArrivals, checkAndLaunchOrders, histDisponivel: _histDisponivel, premiacaoRota: _premiacaoRota, rota: () => _rota };
app.listen(PORT, () => console.log(`FlashDrop backend porta ${PORT}`));
  setInterval(checkLateArrivals, 60 * 1000);
  
  
  setInterval(checkAndLaunchOrders, 30 * 1000);
  setInterval(expirePagamentosRestaurante, 30 * 1000);
  // Exclusao de clientes inativos: ao iniciar (apos as migracoes) e diariamente as 03:00 (SP)
  setTimeout(excluirClientesInativos, 60 * 1000); setInterval(agendarExclusaoClientesInativos, 10 * 60 * 1000); console.log('[JOB] Exclusao diaria de clientes inativos iniciada (03:00 SP)');
  setInterval(checkLojaAutoOffline, 60 * 1000); setInterval(cleanupOldOrders, 60 * 60 * 1000); cleanupOldOrders(); setInterval(checkLojaHorarioSemanal, 60 * 1000); checkLojaHorarioSemanal(); console.log('[JOB] Horario semanal automatico de lojas iniciado (60s)'); setInterval(checkMotoboyAutoOffline, MOTOBOY_JOB_INTERVALO_MIN * 60 * 1000); setInterval(function() { checkOfflineDiarioMotoboys(); }, 60 * 1000); setTimeout(function() { checkOfflineDiarioMotoboys(); }, 15 * 1000); console.log('[JOB] Offline diario de motoboys as ' + MOTOBOY_OFFLINE_DIARIO_HORA + ' SP iniciado (checagem a cada 1min)'); checkMotoboyAutoOffline(); console.log('[JOB] Auto-offline de motoboys iniciado (6h online / ' + MOTOBOY_FANTASMA_MIN + 'min sem localizacao, checagem a cada ' + MOTOBOY_JOB_INTERVALO_MIN + 'min)');
  checkLojaAutoOffline();
  console.log('[JOB] Auto-offline de lojas iniciado (60s)');
  console.log('[JOB] Verificador de chegada iniciado (60s)');
  console.log('[JOB] Lancador automatico de pedidos iniciado (30s)');


