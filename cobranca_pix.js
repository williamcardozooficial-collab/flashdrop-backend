// Recurso PREMIUM "Cobranca Pix no WhatsApp" (R$ 49,90/mes, descontado do saldo da loja).
// Quando a loja aceita (em_preparo) um pedido do cardapio pago com "💸 PIX" (pix_direto),
// o robo do WhatsApp DA LOJA manda pro cliente: valor, Pix copia e cola e o QR Code,
// gerados com a chave Pix da propria loja (o dinheiro cai direto na conta dela).
// Tudo automatico: sem saldo na renovacao o recurso fica suspenso e volta sozinho
// na proxima checagem depois que a loja recarregar. Nada depende do admin.
// O valor cobrado e o total salvo no pedido: produtos ja com desconto (valor_pedido) + tele cheia (valor_total).

const PRECO = 49.90;
const TIPO_EVENTO = 'premium_cobranca_pix';
const TIPOS_CHAVE = ['cpf', 'cnpj', 'celular', 'email', 'aleatoria'];

// ---------- Pix copia e cola (BR Code estatico, padrao do Banco Central) ----------
function campo(id, valor) { return id + String(valor.length).padStart(2, '0') + valor; }
function crc16(txt) {
  let crc = 0xFFFF;
  for (let i = 0; i < txt.length; i++) {
    crc ^= txt.charCodeAt(i) << 8;
    for (let b = 0; b < 8; b++) crc = (crc & 0x8000) ? ((crc << 1) ^ 0x1021) & 0xFFFF : (crc << 1) & 0xFFFF;
  }
  return crc.toString(16).toUpperCase().padStart(4, '0');
}
function textoPix(s, max) {
  return String(s || '').normalize('NFD').replace(/[̀-ͯ]/g, '').toUpperCase().replace(/[^A-Z0-9 ]/g, ' ').replace(/\s+/g, ' ').trim().slice(0, max).trim();
}
function cpfValido(c) {
  if (!/^\d{11}$/.test(c) || /^(\d)\1+$/.test(c)) return false;
  for (let t = 9; t < 11; t++) { let s = 0; for (let i = 0; i < t; i++) s += +c[i] * (t + 1 - i); if (((s * 10) % 11) % 10 !== +c[t]) return false; }
  return true;
}
function cnpjValido(c) {
  if (!/^\d{14}$/.test(c) || /^(\d)\1+$/.test(c)) return false;
  const calc = (n) => { let s = 0, p = n - 7; for (let i = 0; i < n; i++) { s += +c[i] * p--; if (p < 2) p = 9; } const r = s % 11; return r < 2 ? 0 : 11 - r; };
  return calc(12) === +c[12] && calc(13) === +c[13];
}
// Devolve a chave no formato que o Pix exige, ou lanca erro com mensagem pra loja
function normalizarChave(tipo, chave) {
  const bruto = String(chave || '').trim();
  const dig = bruto.replace(/\D/g, '');
  if (tipo === 'cpf') { if (!cpfValido(dig)) throw new Error('CPF inválido. Confira os números.'); return dig; }
  if (tipo === 'cnpj') { if (!cnpjValido(dig)) throw new Error('CNPJ inválido. Confira os números.'); return dig; }
  if (tipo === 'celular') {
    let n = dig;
    if (n.length === 10 || n.length === 11) n = '55' + n;
    if (!/^55\d{10,11}$/.test(n)) throw new Error('Celular inválido. Use DDD + número, ex: (54) 99999-9999.');
    return '+' + n;
  }
  if (tipo === 'email') {
    const e = bruto.toLowerCase();
    if (!/^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(e) || e.length > 77) throw new Error('E-mail inválido.');
    return e;
  }
  if (tipo === 'aleatoria') {
    const a = bruto.toLowerCase();
    if (!/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/.test(a)) throw new Error('Chave aleatória inválida. Copie a chave inteira do app do banco (com os tracinhos).');
    return a;
  }
  throw new Error('Escolha o tipo da chave Pix.');
}
function gerarPixCopiaCola({ chave, nome, cidade, valor, txid }) {
  const v = Math.round((parseFloat(valor) || 0) * 100) / 100;
  if (!(v > 0)) throw new Error('Valor do Pix inválido');
  const nm = textoPix(nome, 25) || 'LOJA';
  const cd = textoPix(cidade, 15) || 'CAXIAS DO SUL';
  const tx = String(txid || '***').replace(/[^A-Za-z0-9]/g, '').slice(0, 25) || '***';
  const conta = campo('00', 'br.gov.bcb.pix') + campo('01', chave);
  let payload = campo('00', '01') + campo('26', conta) + campo('52', '0000') + campo('53', '986') +
    campo('54', v.toFixed(2)) + campo('58', 'BR') + campo('59', nm) + campo('60', cd) + campo('62', campo('05', tx)) + '6304';
  return payload + crc16(payload);
}

module.exports = function instalarCobrancaPix(ctx) {
  const { app, pool, axios, tokenDe, saldoBloqueadoLoja, lojaBotUrl, lojaBotSecret } = ctx;

  function maisUmMes(ms) { const d = new Date(ms); d.setMonth(d.getMonth() + 1); return d.getTime(); }
  function dataBR(ms) { return new Date(ms).toLocaleDateString('pt-BR', { timeZone: 'America/Sao_Paulo' }); }
  function reais(v) { return 'R$ ' + (Math.round(v * 100) / 100).toFixed(2).replace('.', ','); }

  async function criarColunas() {
    const alt = [
      "ALTER TABLE users ADD COLUMN IF NOT EXISTS cobpix_ativo BOOLEAN DEFAULT false",
      "ALTER TABLE users ADD COLUMN IF NOT EXISTS cobpix_pago_ate BIGINT DEFAULT 0",
      "ALTER TABLE users ADD COLUMN IF NOT EXISTS cobpix_nome VARCHAR(60)",
      "ALTER TABLE users ADD COLUMN IF NOT EXISTS cobpix_tipo VARCHAR(20)",
      "ALTER TABLE users ADD COLUMN IF NOT EXISTS cobpix_chave TEXT",
      "ALTER TABLE orders ADD COLUMN IF NOT EXISTS cobpix_enviada BOOLEAN DEFAULT false"
    ];
    for (const q of alt) { try { await pool.query(q); } catch (e) { console.error('[COBRANCA PIX] coluna:', e.message); } }
  }
  const pronto = criarColunas();

  function estado(u) {
    const agora = Date.now();
    const pagoAte = parseInt(u.cobpix_pago_ate, 10) || 0;
    const ativo = !!u.cobpix_ativo;
    const valido = pagoAte > agora;
    return {
      preco: PRECO, ativo, automatico: ativo, valido, suspenso: ativo && !valido,
      dias_restantes: valido ? Math.ceil((pagoAte - agora) / 86400000) : 0,
      pago_ate: pagoAte || null, nome: u.cobpix_nome || '', tipo: u.cobpix_tipo || '', chave: u.cobpix_chave || '',
      tem_dados: !!(u.cobpix_nome && u.cobpix_tipo && u.cobpix_chave)
    };
  }
  async function lojaDe(req, res) {
    const lj = tokenDe(req, 'loja');
    if (!lj) { res.status(401).json({ error: 'Faça login de novo na loja.' }); return null; }
    const r = await pool.query("SELECT id, username, name, credit, cobpix_ativo, cobpix_pago_ate, cobpix_nome, cobpix_tipo, cobpix_chave FROM users WHERE id=$1 AND role='loja'", [lj.id]);
    if (!r.rows.length) { res.status(404).json({ error: 'Loja não encontrada.' }); return null; }
    return r.rows[0];
  }

  // Desconta a mensalidade do saldo disponivel (saldo - bloqueado). Devolve o novo pago_ate ou null se faltou saldo.
  async function cobrarMensalidade(u) {
    const bloqueado = await saldoBloqueadoLoja(u.username);
    const r = await pool.query('UPDATE users SET credit = COALESCE(credit,0) - $1 WHERE id=$2 AND COALESCE(credit,0) - $3 >= $1 RETURNING credit', [PRECO, u.id, bloqueado]);
    if (!r.rows.length) return null;
    const base = Math.max(Date.now(), parseInt(u.cobpix_pago_ate, 10) || 0);
    const ate = maisUmMes(base);
    await pool.query('UPDATE users SET cobpix_pago_ate=$1 WHERE id=$2', [ate, u.id]);
    try { await pool.query('INSERT INTO loja_wallet_events (loja_id, tipo, valor, descricao) VALUES ($1,$2,$3,$4)', [u.id, TIPO_EVENTO, PRECO, 'Premium Cobrança Pix no WhatsApp - mensalidade (válido até ' + dataBR(ate) + ')']); } catch (e) {}
    // Caixa do admin: entra como lucro da plataforma (mesmo jeito da taxa do cardapio fechado)
    try {
      await pool.query('UPDATE platform_wallet SET balance = balance + $1, total_ganho = total_ganho + $1, updated_at=NOW() WHERE id=1', [PRECO]);
      await pool.query('INSERT INTO platform_events (tipo, valor, descricao) VALUES ($1,$2,$3)', ['receita_' + TIPO_EVENTO, PRECO, 'Premium Cobrança Pix - mensalidade (' + (u.name || u.username) + ')']);
    } catch (e) { console.error('[COBRANCA PIX] caixa admin:', e.message); }
    console.log('[COBRANCA PIX] Mensalidade cobrada da loja ' + u.username + ' (válido até ' + dataBR(ate) + ')');
    return ate;
  }

  app.get('/cobranca-pix/minha', async (req, res) => {
    try { await pronto; const u = await lojaDe(req, res); if (!u) return; res.json(estado(u)); }
    catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.put('/cobranca-pix/dados', async (req, res) => {
    try {
      await pronto; const u = await lojaDe(req, res); if (!u) return;
      const b = req.body || {};
      const nome = String(b.nome || '').trim().slice(0, 60);
      const tipo = String(b.tipo || '').trim();
      if (!nome) return res.status(400).json({ error: 'Preencha o nome de quem recebe o Pix (igual aparece no banco).' });
      if (TIPOS_CHAVE.indexOf(tipo) === -1) return res.status(400).json({ error: 'Escolha o tipo da chave Pix.' });
      let chave; try { chave = normalizarChave(tipo, b.chave); } catch (eCh) { return res.status(400).json({ error: eCh.message }); }
      const r = await pool.query('UPDATE users SET cobpix_nome=$1, cobpix_tipo=$2, cobpix_chave=$3 WHERE id=$4 RETURNING id, username, credit, cobpix_ativo, cobpix_pago_ate, cobpix_nome, cobpix_tipo, cobpix_chave', [nome, tipo, chave, u.id]);
      res.json(Object.assign({ ok: true }, estado(r.rows[0])));
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  app.post('/cobranca-pix/ativar', async (req, res) => {
    try {
      await pronto; const u = await lojaDe(req, res); if (!u) return;
      if (!(u.cobpix_nome && u.cobpix_tipo && u.cobpix_chave)) return res.status(400).json({ error: 'Salve primeiro os dados da sua chave Pix.' });
      if ((parseInt(u.cobpix_pago_ate, 10) || 0) <= Date.now()) {
        const ate = await cobrarMensalidade(u);
        if (!ate) return res.status(400).json({ error: 'Saldo insuficiente. Você precisa de ' + reais(PRECO) + ' de saldo disponível para ativar. Recarregue e tente de novo.' });
      }
      const r = await pool.query('UPDATE users SET cobpix_ativo=true WHERE id=$1 RETURNING id, username, credit, cobpix_ativo, cobpix_pago_ate, cobpix_nome, cobpix_tipo, cobpix_chave', [u.id]);
      res.json(Object.assign({ ok: true, credit: parseFloat(r.rows[0].credit) || 0 }, estado(r.rows[0])));
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  // Cobrar automatico ligado/desligado. Desligado: continua funcionando ate acabarem os dias pagos e para sozinho.
  // Ligado com os dias ja vencidos: cobra a mensalidade na hora (precisa de saldo).
  async function automatico(req, res, ligado) {
    try {
      await pronto; const u = await lojaDe(req, res); if (!u) return;
      if (ligado && (parseInt(u.cobpix_pago_ate, 10) || 0) <= Date.now()) {
        if (!(u.cobpix_nome && u.cobpix_tipo && u.cobpix_chave)) return res.status(400).json({ error: 'Salve primeiro os dados da sua chave Pix.' });
        const ate = await cobrarMensalidade(u);
        if (!ate) return res.status(400).json({ error: 'Saldo insuficiente. Você precisa de ' + reais(PRECO) + ' de saldo disponível. Recarregue e tente de novo.' });
      }
      const r = await pool.query('UPDATE users SET cobpix_ativo=$2 WHERE id=$1 RETURNING id, username, credit, cobpix_ativo, cobpix_pago_ate, cobpix_nome, cobpix_tipo, cobpix_chave', [u.id, !!ligado]);
      res.json(Object.assign({ ok: true, credit: parseFloat(r.rows[0].credit) || 0 }, estado(r.rows[0])));
    } catch (e) { res.status(500).json({ error: e.message }); }
  }
  app.post('/cobranca-pix/automatico', (req, res) => automatico(req, res, !!(req.body && req.body.ligado)));
  app.post('/cobranca-pix/desativar', (req, res) => automatico(req, res, false));

  // Renovacao automatica: lojas com o recurso ligado e mensalidade vencida. Sem saldo -> fica suspenso
  // (nao envia cobrancas) e tenta de novo na proxima checagem, entao volta sozinho quando a loja recarregar.
  async function renovar() {
    try {
      await pronto;
      const r = await pool.query("SELECT id, username, name, credit, cobpix_pago_ate FROM users WHERE role='loja' AND cobpix_ativo=true AND COALESCE(cobpix_pago_ate,0) <= $1", [Date.now()]);
      for (const u of r.rows) { try { await cobrarMensalidade(u); } catch (e1) { console.error('[COBRANCA PIX] renovar ' + u.username + ':', e1.message); } }
    } catch (e) { console.error('[COBRANCA PIX] renovar:', e.message); }
  }
  setTimeout(renovar, 90 * 1000);
  setInterval(renovar, 10 * 60 * 1000);

  function enviarBot(lojaUser, phone, message, qr) {
    const corpo = { lojaId: String(lojaUser), phone, message };
    if (qr) corpo.qr = qr;
    return axios.post(lojaBotUrl + '/api/send-message', corpo, { headers: { 'x-bot-secret': lojaBotSecret }, timeout: 90000 });
  }

  // Chamado quando a loja coloca o pedido em preparo (primeira vez). So pedido do cardapio pago com "💸 PIX".
  async function aoPreparar(order) {
    try {
      if (!order || order.tipo_pagamento !== 'pix_direto' || order.plataforma !== 'cardapio' || !order.telefone_cliente || order.so_cardapio) return;
      await pronto;
      const lr = await pool.query("SELECT id, username, address, cobpix_ativo, cobpix_pago_ate, cobpix_nome, cobpix_tipo, cobpix_chave FROM users WHERE username=$1 AND role='loja'", [order.loja_user]);
      if (!lr.rows.length) return;
      const loja = lr.rows[0];
      const st = estado(loja);
      if (!st.valido || !st.tem_dados) return;
      const valor = Math.round(((parseFloat(order.valor_pedido) || 0) + (parseFloat(order.valor_total) || 0)) * 100) / 100;
      if (!(valor > 0)) return;
      // Trava: so uma cobranca por pedido, mesmo se o PUT chegar repetido
      const trava = await pool.query('UPDATE orders SET cobpix_enviada=true WHERE id=$1 AND cobpix_enviada IS NOT TRUE RETURNING id', [order.id]);
      if (!trava.rows.length) return;
      let cidade = 'CAXIAS DO SUL'; try { const a = JSON.parse(loja.address || '{}'); if (a && a.cidade) cidade = a.cidade; } catch (eA) {}
      const codigo = gerarPixCopiaCola({ chave: loja.cobpix_chave, nome: loja.cobpix_nome, cidade, valor, txid: 'FD' + order.id });
      const msg = '💸 *Pagamento do pedido #' + order.id + '*\n\n' +
        'Valor: *' + reais(valor) + '*\n' +
        'Recebedor: *' + loja.cobpix_nome + '*\n\n' +
        'Copie o código da próxima mensagem e cole no app do seu banco, em *Pix Copia e Cola*. Ou, se preferir, leia o QR Code.\n\n' +
        '✅ Confira se o nome do recebedor é o mesmo antes de pagar.\n' +
        '📎 Depois de pagar, mande o comprovante aqui. Obrigado!';
      // Espera a mensagem "Pedido confirmado" sair primeiro e manda em ordem
      await new Promise((r) => setTimeout(r, 4000));
      await enviarBot(order.loja_user, order.telefone_cliente, msg);
      await enviarBot(order.loja_user, order.telefone_cliente, codigo);
      await enviarBot(order.loja_user, order.telefone_cliente, 'QR Code do Pix - ' + reais(valor), codigo).catch((eQr) => console.error('[COBRANCA PIX] QR pedido #' + order.id + ':', eQr.message));
      console.log('[COBRANCA PIX] Cobrança enviada ao cliente do pedido #' + order.id + ' (' + reais(valor) + ')');
    } catch (e) {
      console.error('[COBRANCA PIX] pedido #' + (order && order.id) + ':', (e.response && e.response.data && e.response.data.error) || e.message);
    }
  }

  return { aoPreparar, renovar, gerarPixCopiaCola, normalizarChave, PRECO };
};
module.exports.gerarPixCopiaCola = gerarPixCopiaCola;
module.exports.normalizarChave = normalizarChave;
