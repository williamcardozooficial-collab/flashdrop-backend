'use strict';
// ===== REGISTRO DOS AVISOS DO WHATSAPP DO SISTEMA =====
// Cada aviso pro cliente (coletado com código, motoboy chegou, coleta...) fica anotado: enviado ou falhou, e por quê.
// O admin vê as falhas e reenvia. Pedido já entregue ou cancelado: não reenvia (não adianta mais).
module.exports = function instalarAvisosLog(ctx) {
  const { app, pool, axios, adminDe } = ctx;
  const NOMES = { coletado: '📦 Pedido coletado (código)', motoboy_chegou: '🛵 Motoboy chegou', coleta_criada: '📦 Coleta criada', motoboy_a_caminho_coleta: '🛵 Motoboy a caminho da coleta', motoboy_na_coleta: '📍 Motoboy na coleta' };
  const pronto = (async () => {
    try {
      await pool.query(`CREATE TABLE IF NOT EXISTS avisos_log (id SERIAL PRIMARY KEY, pedido_id INTEGER, tipo VARCHAR(40), telefone VARCHAR(25),
        mensagem TEXT, ok BOOLEAN, erro TEXT, tentativas INTEGER DEFAULT 1, criado_em TIMESTAMP DEFAULT NOW(), atualizado_em TIMESTAMP DEFAULT NOW())`);
      await pool.query('CREATE INDEX IF NOT EXISTS idx_avisos_log_pedido ON avisos_log(pedido_id)');
    } catch (e) { console.error('[AVISOS_LOG] tabela:', e.message); }
  })();
  function motivo(e) {
    const st = e && e.response && e.response.status, msg = (e && e.response && e.response.data && e.response.data.error) || (e && e.message) || 'erro';
    if (st === 503) return 'robô do sistema desconectado';
    if (st === 404) return 'número não encontrado no WhatsApp';
    if (/timeout/i.test(msg)) return 'robô demorou pra responder';
    return msg;
  }
  async function mandar(phone, message) {
    const url = process.env.BOT_URL, sec = process.env.BOT_SECRET;
    if (!url || !sec) throw new Error('BOT_URL não configurado');
    await axios.post(url + '/api/send-message', { phone, message }, { headers: { 'x-bot-secret': sec }, timeout: 150000 });
  }
  // Manda e anota. Nunca lança erro (quem chama não quebra).
  async function enviar(pedidoId, tipo, phone, message) {
    if (!phone || !message) return false;
    await pronto;
    let id = null;
    try { id = (await pool.query('INSERT INTO avisos_log (pedido_id, tipo, telefone, mensagem, ok) VALUES ($1,$2,$3,$4,NULL) RETURNING id', [pedidoId || null, tipo, String(phone), message])).rows[0].id; } catch (e) {}
    try {
      await mandar(phone, message);
      if (id) await pool.query('UPDATE avisos_log SET ok=true, erro=NULL, atualizado_em=NOW() WHERE id=$1', [id]).catch(() => {});
      return true;
    } catch (e) {
      const m = motivo(e);
      console.error('[BOT] Aviso ' + tipo + ' pedido #' + pedidoId + ' falhou: ' + m);
      if (id) await pool.query('UPDATE avisos_log SET ok=false, erro=$2, atualizado_em=NOW() WHERE id=$1', [id, m]).catch(() => {});
      return false;
    }
  }
  const soAdmin = (req, res) => { if (adminDe(req).erro) { res.status(401).json({ error: 'Faça login de novo como admin.' }); return false; } return true; };
  const linha = (r) => Object.assign({}, r, { nome: NOMES[r.tipo] || r.tipo });
  // Avisos de um pedido, ou as falhas das últimas 24h (pedidos ainda não entregues/cancelados)
  app.get('/admin/avisos', async (req, res) => {
    if (!soAdmin(req, res)) return; await pronto;
    try {
      if (req.query.pedido) {
        const r = await pool.query('SELECT * FROM avisos_log WHERE pedido_id=$1 ORDER BY id', [parseInt(req.query.pedido, 10) || 0]);
        return res.json(r.rows.map(linha));
      }
      const r = await pool.query(`SELECT a.*, o.status AS pedido_status, o.loja_name FROM avisos_log a LEFT JOIN orders o ON o.id=a.pedido_id
        WHERE a.ok=false AND a.criado_em > NOW() - INTERVAL '24 hours' AND (o.status IS NULL OR o.status NOT IN ('entregue','cancelado')) ORDER BY a.id DESC LIMIT 50`);
      res.json(r.rows.map(linha));
    } catch (e) { res.status(500).json({ error: e.message }); }
  });
  app.post('/admin/avisos/:id/reenviar', async (req, res) => {
    if (!soAdmin(req, res)) return; await pronto;
    try {
      const a = (await pool.query('SELECT a.*, o.status AS pedido_status FROM avisos_log a LEFT JOIN orders o ON o.id=a.pedido_id WHERE a.id=$1', [parseInt(req.params.id, 10) || 0])).rows[0];
      if (!a) return res.status(404).json({ error: 'Aviso não encontrado.' });
      if (a.pedido_status === 'entregue' || a.pedido_status === 'cancelado') return res.status(409).json({ error: 'O pedido já foi ' + a.pedido_status + ': não adianta mais reenviar.' });
      try {
        await mandar(a.telefone, a.mensagem);
        await pool.query('UPDATE avisos_log SET ok=true, erro=NULL, tentativas=tentativas+1, atualizado_em=NOW() WHERE id=$1', [a.id]);
        res.json({ ok: true });
      } catch (e) {
        const m = motivo(e);
        await pool.query('UPDATE avisos_log SET ok=false, erro=$2, tentativas=tentativas+1, atualizado_em=NOW() WHERE id=$1', [a.id, m]);
        res.status(502).json({ error: 'Não foi: ' + m });
      }
    } catch (e) { res.status(500).json({ error: e.message }); }
  });
  return { enviar, pronto };
};
