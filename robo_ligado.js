// Cupom e cashback só valem com o Atendente no WhatsApp (robô) ligado na loja.
const MSG_ROBO_OFF = 'Os cupons e o cashback desta loja não estão disponíveis no momento.';
module.exports = function (pool) {
  async function roboLigado(lojaRef) {
    try {
      const r = await pool.query("SELECT atend_ativo FROM users WHERE role='loja' AND (id::text=$1 OR username=$1)", [String(lojaRef || '')]);
      return !!(r.rows[0] && r.rows[0].atend_ativo);
    } catch (e) { return false; }
  }
  return { roboLigado, MSG_ROBO_OFF };
};
module.exports.MSG_ROBO_OFF = MSG_ROBO_OFF;
