'use strict';
// ===== WHATSAPP DO SISTEMA PELO PAINEL ADMIN =====
// O painel admin conecta, ve o QR, desconecta e escolhe os grupos do robo do sistema (flashdrop-whatsapp-bot)
// sem abrir a pagina do robo. O backend repassa ao robo com o segredo do bot; so admin logado usa.
module.exports = function instalarWppSistema(ctx) {
  const { app, axios, adminDe } = ctx;
  const url = () => process.env.BOT_URL;
  const hdr = () => ({ headers: { 'x-bot-secret': process.env.BOT_SECRET || '' }, timeout: 20000 });
  const h = (fn) => async (req, res) => {
    const a = adminDe(req);
    if (a.erro) return res.status(401).json({ error: 'Faça login de novo como admin.' });
    if (!url()) return res.status(503).json({ error: 'BOT_URL não configurado no servidor.' });
    try { await fn(req, res); }
    catch (e) {
      const st = e.response && e.response.status;
      const msg = (e.response && e.response.data && (e.response.data.error || e.response.data.message)) || e.message;
      res.status(st && st < 500 ? st : 502).json({ error: 'Robô do sistema: ' + msg });
    }
  };
  // Tudo de uma vez pra tela: status, QR (se aguardando), grupos escolhidos e modo teste
  app.get('/admin/wpp-sistema/estado', h(async (req, res) => {
    const [st, qr, g1, g2, mute] = await Promise.all([
      axios.get(url() + '/api/status', hdr()).then((r) => r.data).catch(() => ({ connected: false, state: 'SEM_RESPOSTA' })),
      axios.get(url() + '/api/qrcode', hdr()).then((r) => r.data.qr).catch(() => null),
      axios.get(url() + '/api/group-link?grupo=principal', hdr()).then((r) => r.data.link).catch(() => ''),
      axios.get(url() + '/api/group-link?grupo=secundario', hdr()).then((r) => r.data.link).catch(() => ''),
      axios.get(url() + '/api/groups-mute', hdr()).then((r) => r.data).catch(() => ({}))
    ]);
    res.json({ status: st, qr, grupos: { principal: g1 || '', secundario: g2 || '' }, mute: mute || {} });
  }));
  app.get('/admin/wpp-sistema/grupos', h(async (req, res) => {
    const r = await axios.get(url() + '/api/groups', hdr()); res.json(r.data);
  }));
  app.post('/admin/wpp-sistema/grupo', h(async (req, res) => {
    const b = req.body || {};
    const r = await axios.post(url() + '/api/group-link', { grupo: b.grupo === 'secundario' ? 'secundario' : 'principal', link: String(b.link || '') }, hdr());
    res.json(r.data);
  }));
  app.post('/admin/wpp-sistema/reconectar', h(async (req, res) => {
    const r = await axios.post(url() + '/api/restart', {}, hdr()); res.json(r.data);
  }));
  app.post('/admin/wpp-sistema/desconectar', h(async (req, res) => {
    const r = await axios.post(url() + '/api/logout', {}, hdr()); res.json(r.data);
  }));
  app.get('/admin/wpp-sistema/limpeza', h(async (req, res) => {
    const r = await axios.get(url() + '/api/limpeza', hdr()); res.json(r.data);
  }));
  app.post('/admin/wpp-sistema/limpeza', h(async (req, res) => {
    const b = req.body || {};
    const r = await axios.post(url() + '/api/limpeza', { ativo: b.ativo, dias: b.dias, agora: !!b.agora }, Object.assign(hdr(), { timeout: 600000 })); res.json(r.data);
  }));
  app.post('/admin/wpp-sistema/modo-teste', h(async (req, res) => {
    const r = await axios.post(url() + '/api/groups-mute', { muted: !!(req.body || {}).muted }, hdr()); res.json(r.data);
  }));
};
