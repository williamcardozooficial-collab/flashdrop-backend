'use strict';
// ===== LIMPEZA DE PEDIDOS ANTIGOS =====
// Uma vez por dia (madrugada), apaga os pedidos com mais de 2 anos (pela data de criacao) e o que e so deles
// Cancelados: apagados 7 dias depois do cancelamento (a limpeza anota quando viu o pedido cancelado pela 1a vez).
// (registro de avisos do WhatsApp e eventos do motoboy naquele pedido).
// NAO apaga: extrato de saldo das lojas (loja_wallet_events), financeiro da plataforma (platform_events) e avaliacoes
// (a nota da loja continua a mesma). Esses guardam so o numero do pedido no texto.
module.exports = function instalarLimpezaPedidos(ctx) {
  const { app, pool, adminDe } = ctx;
  const ANOS = 2;
  const DIAS_CANCELADO = 7;
  const LOTE = 2000;

  const pronto = (async () => {
    try { await pool.query('ALTER TABLE orders ADD COLUMN IF NOT EXISTS limpeza_cancelado_em BIGINT'); } catch (e) { console.error('[LIMPEZA PEDIDOS] coluna:', e.message); }
    try { await pool.query("ALTER TABLE settings ADD COLUMN IF NOT EXISTS limpeza_pedidos_em BIGINT, ADD COLUMN IF NOT EXISTS limpeza_pedidos_qtd INTEGER DEFAULT 0, ADD COLUMN IF NOT EXISTS limpeza_pedidos_total INTEGER DEFAULT 0"); }
    catch (e) { console.error('[LIMPEZA PEDIDOS] colunas:', e.message); }
  })();

  const hojeBR = () => new Date(Date.now() - 3 * 3600000).toISOString().slice(0, 10);
  let rodando = false;
  async function limpar() {
    if (rodando) return null; rodando = true;
    let apagados = 0;
    try {
      await pronto;
      // Cancelados: anota a 1a vez que viu; voltou a valer (descancelado), desmarca
      await pool.query("UPDATE orders SET limpeza_cancelado_em=$1 WHERE status LIKE 'cancelado%' AND limpeza_cancelado_em IS NULL", [Date.now()]);
      await pool.query("UPDATE orders SET limpeza_cancelado_em=NULL WHERE status NOT LIKE 'cancelado%' AND limpeza_cancelado_em IS NOT NULL");
      const limiteCanc = Date.now() - DIAS_CANCELADO * 86400000;
      for (let volta = 0; volta < 200; volta++) { // em lotes, pra nao travar o banco
        const r = await pool.query(`SELECT id FROM orders WHERE created_at < NOW() - INTERVAL '${ANOS} years' OR (status LIKE 'cancelado%' AND limpeza_cancelado_em < $1) ORDER BY id LIMIT ${LOTE}`, [limiteCanc]);
        if (!r.rows.length) break;
        const ids = r.rows.map((x) => x.id);
        const tabelas = [['avisos_log', 'pedido_id'], ['pedido_motoboy_eventos', 'order_id']];
        for (const [t, c] of tabelas) { try { await pool.query(`DELETE FROM ${t} WHERE ${c} = ANY($1::int[])`, [ids]); } catch (e) { /* tabela pode nao existir */ } }
        const d = await pool.query('DELETE FROM orders WHERE id = ANY($1::int[])', [ids]);
        apagados += d.rowCount || 0;
        if (r.rows.length < LOTE) break;
      }
      await pool.query('UPDATE settings SET limpeza_pedidos_em=$1, limpeza_pedidos_qtd=$2, limpeza_pedidos_total=COALESCE(limpeza_pedidos_total,0)+$2 WHERE id=1', [Date.now(), apagados]);
      if (apagados) console.log('[LIMPEZA PEDIDOS] ' + apagados + ' pedido(s) apagado(s) (mais de ' + ANOS + ' anos, ou cancelados há mais de ' + DIAS_CANCELADO + ' dias)');
      return apagados;
    } catch (e) { console.error('[LIMPEZA PEDIDOS]', e.message); return null; }
    finally { rodando = false; }
  }

  // Confere de hora em hora; roda uma vez por dia, entre 3h e 6h (horario de Brasilia)
  let ultimoDia = null;
  async function talvezLimpar() {
    const h = new Date(Date.now() - 3 * 3600000).getUTCHours();
    if (h < 3 || h >= 6 || ultimoDia === hojeBR()) return;
    ultimoDia = hojeBR(); await limpar();
  }
  if (process.env.FD_TEST !== '1') { setInterval(() => { talvezLimpar().catch(() => {}); }, 60 * 60 * 1000).unref(); setTimeout(() => { talvezLimpar().catch(() => {}); }, 60 * 1000).unref(); }

  // Uma vez so (pedido do William em 07/12/2026): apaga agora todos os cancelados que ja existiam
  if (process.env.FD_TEST !== '1') setTimeout(async () => {
    try {
      await pronto;
      await pool.query('ALTER TABLE settings ADD COLUMN IF NOT EXISTS limpeza_cancel_inicial BOOLEAN DEFAULT false');
      const f = await pool.query('SELECT limpeza_cancel_inicial FROM settings WHERE id=1');
      if (f.rows[0] && f.rows[0].limpeza_cancel_inicial) return;
      await pool.query('UPDATE settings SET limpeza_cancel_inicial=true WHERE id=1');
      const m = await pool.query("UPDATE orders SET limpeza_cancelado_em=1 WHERE status LIKE 'cancelado%'");
      console.log('[LIMPEZA PEDIDOS] limpeza inicial: ' + (m.rowCount || 0) + ' cancelado(s) marcados pra apagar agora');
      const n = await limpar();
      console.log('[LIMPEZA PEDIDOS] limpeza inicial concluída: ' + n + ' pedido(s) apagado(s)');
    } catch (e) { console.error('[LIMPEZA PEDIDOS] limpeza inicial:', e.message); }
  }, 30 * 1000).unref();

  app.get('/admin/limpeza-pedidos', async (req, res) => {
    try {
      const a = adminDe(req); if (!a || !a.user) return res.status(401).json({ error: 'Faça login de novo.' });
      await pronto;
      const r = await pool.query('SELECT limpeza_pedidos_em, limpeza_pedidos_qtd, limpeza_pedidos_total FROM settings WHERE id=1');
      const x = r.rows[0] || {};
      const prox = await pool.query(`SELECT MIN(created_at) AS mais_antigo FROM orders`);
      res.json({ anos: ANOS, dias_cancelado: DIAS_CANCELADO, ultima_em: parseInt(x.limpeza_pedidos_em, 10) || null, ultima_qtd: parseInt(x.limpeza_pedidos_qtd, 10) || 0, total: parseInt(x.limpeza_pedidos_total, 10) || 0, mais_antigo: (prox.rows[0] || {}).mais_antigo || null });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  return { limpar, pronto };
};
