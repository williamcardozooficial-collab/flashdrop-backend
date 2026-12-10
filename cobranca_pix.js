// Recurso PREMIUM "Confirmacao do pedido no WhatsApp" (R$ 0,50 por pedido confirmado, do saldo da loja;
// 7 dias gratis na primeira vez que a loja liga). O robo do WhatsApp DA LOJA manda pro cliente os itens,
// o endereco e quanto/como pagar. No "💸 PIX" (pix_direto) vai junto o Pix copia e cola + QR Code com a
// chave da propria loja (o dinheiro cai direto na conta dela).
// Quando envia: pedido do cardapio -> automatico assim que chega (se falhar, de novo quando a loja aceita); pedido criado pela loja ->
// caixinha no "Novo pedido" (na hora) ou botao "Enviar confirmacao" no pedido. Nao vale p/ iFood nem rota.
// Cada envio cobrado vira lucro no caixa do admin (platform_wallet/platform_events). Nada depende do admin.

const PRECO_PEDIDO = 0.50;
const DIAS_TESTE = 7;
const TIPO_EVENTO = 'premium_confirmacao_whatsapp';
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

  function dataBR(ms) { return new Date(ms).toLocaleDateString('pt-BR', { timeZone: 'America/Sao_Paulo' }); }
  function reais(v) { return 'R$ ' + (Math.round(v * 100) / 100).toFixed(2).replace('.', ','); }
  const r2 = (v) => Math.round((parseFloat(v) || 0) * 100) / 100;

  async function criarColunas() {
    const alt = [
      "ALTER TABLE users ADD COLUMN IF NOT EXISTS cobpix_ativo BOOLEAN DEFAULT false",
      "ALTER TABLE users ADD COLUMN IF NOT EXISTS cobpix_pago_ate BIGINT DEFAULT 0",
      "ALTER TABLE users ADD COLUMN IF NOT EXISTS cobpix_teste_ate BIGINT",
      "ALTER TABLE users ADD COLUMN IF NOT EXISTS cobpix_nome VARCHAR(60)",
      "ALTER TABLE users ADD COLUMN IF NOT EXISTS cobpix_tipo VARCHAR(20)",
      "ALTER TABLE users ADD COLUMN IF NOT EXISTS cobpix_chave TEXT",
      "ALTER TABLE orders ADD COLUMN IF NOT EXISTS cobpix_enviada BOOLEAN DEFAULT false",
      "ALTER TABLE orders ADD COLUMN IF NOT EXISTS cobpix_valor DECIMAL"
    ];
    for (const q of alt) { try { await pool.query(q); } catch (e) { console.error('[CONFIRMACAO WPP] coluna:', e.message); } }
  }
  const pronto = criarColunas();
  const COLS = 'id, username, name, address, credit, cobpix_ativo, cobpix_teste_ate, cobpix_nome, cobpix_tipo, cobpix_chave';

  function estado(u) {
    const agora = Date.now();
    const teste = parseInt(u.cobpix_teste_ate, 10) || 0;
    const emTeste = teste > agora;
    return {
      preco_pedido: PRECO_PEDIDO, dias_teste: DIAS_TESTE,
      ativo: !!u.cobpix_ativo, em_teste: emTeste, teste_ate: teste || null,
      dias_teste_restantes: emTeste ? Math.ceil((teste - agora) / 86400000) : 0,
      teste_usado: !!teste,
      nome: u.cobpix_nome || '', tipo: u.cobpix_tipo || '', chave: u.cobpix_chave || '',
      tem_dados: !!(u.cobpix_nome && u.cobpix_tipo && u.cobpix_chave)
    };
  }
  async function lojaDe(req, res) {
    const lj = tokenDe(req, 'loja');
    if (!lj) { res.status(401).json({ error: 'Faça login de novo na loja.' }); return null; }
    const r = await pool.query('SELECT ' + COLS + " FROM users WHERE id=$1 AND role='loja'", [lj.id]);
    if (!r.rows.length) { res.status(404).json({ error: 'Loja não encontrada.' }); return null; }
    return r.rows[0];
  }

  app.get('/cobranca-pix/minha', async (req, res) => {
    try { await pronto; const u = await lojaDe(req, res); if (!u) return; res.json(estado(u)); }
    catch (e) { res.status(500).json({ error: e.message }); }
  });

  // Dados da chave Pix (so usados nos pedidos no "💸 PIX"). Chave vazia = apaga.
  app.put('/cobranca-pix/dados', async (req, res) => {
    try {
      await pronto; const u = await lojaDe(req, res); if (!u) return;
      const b = req.body || {};
      const nome = String(b.nome || '').trim().slice(0, 60);
      const tipo = String(b.tipo || '').trim();
      let chave = null;
      if (String(b.chave || '').trim()) {
        if (!nome) return res.status(400).json({ error: 'Preencha o nome de quem recebe o Pix (igual aparece no banco).' });
        if (TIPOS_CHAVE.indexOf(tipo) === -1) return res.status(400).json({ error: 'Escolha o tipo da chave Pix.' });
        try { chave = normalizarChave(tipo, b.chave); } catch (eCh) { return res.status(400).json({ error: eCh.message }); }
      }
      const r = await pool.query('UPDATE users SET cobpix_nome=$1, cobpix_tipo=$2, cobpix_chave=$3 WHERE id=$4 RETURNING ' + COLS, [chave ? nome : null, chave ? tipo : null, chave, u.id]);
      res.json(Object.assign({ ok: true }, estado(r.rows[0])));
    } catch (e) { res.status(500).json({ error: e.message }); }
  });

  // Liga/desliga. Na primeira vez que liga ganha os dias de teste gratis.
  async function ligar(req, res, ligado) {
    try {
      await pronto; const u = await lojaDe(req, res); if (!u) return;
      const r = await pool.query('UPDATE users SET cobpix_ativo=$2, cobpix_teste_ate=CASE WHEN $2 AND cobpix_teste_ate IS NULL THEN $3::bigint ELSE cobpix_teste_ate END WHERE id=$1 RETURNING ' + COLS, [u.id, !!ligado, Date.now() + DIAS_TESTE * 86400000]);
      res.json(Object.assign({ ok: true }, estado(r.rows[0])));
    } catch (e) { res.status(500).json({ error: e.message }); }
  }
  app.post('/cobranca-pix/automatico', (req, res) => ligar(req, res, !!(req.body && req.body.ligado)));
  app.post('/cobranca-pix/ativar', (req, res) => ligar(req, res, true));
  app.post('/cobranca-pix/desativar', (req, res) => ligar(req, res, false));

  // ---------- mensagem ----------
  function itensDoPedido(obs) {
    const raw = String(obs || '').replace(/^Itens:\s*/, '');
    if (!raw.trim()) return [];
    const lista = []; let cur = '', prof = 0;
    for (let i = 0; i < raw.length; i++) {
      const ch = raw[i];
      if (ch === '[') prof++; else if (ch === ']') prof--;
      if (prof === 0 && ch === '|' && raw[i - 1] === ' ' && raw[i + 1] === ' ') { lista.push(cur.trim()); cur = ''; i++; continue; }
      cur += ch;
    }
    if (cur.trim()) lista.push(cur.trim());
    return lista.map((it) => {
      const promo = it.match(/^🎉\s*PROMO[ÇC][ÃA]O:\s*(.+?)\s*-\s*Desconto R\$\s*([\d.,]+)/i);
      if (promo) return '🎉 Promoção ' + promo[1] + ': -' + reais(parseFloat(promo[2].replace(',', '.')));
      return it;
    }).map((it) => it.replace(/\(R\$\s*([\d.]+)\)\s*$/, (m, v) => '- ' + reais(parseFloat(v))).replace(/\s*\[([^\[\]]+)\]/, (m, c) => ' (' + c.split('|').map((x) => x.replace(/^[^:]+:/, '').replace(/\(\+R\$[\d.]+\)/, '').trim()).filter(Boolean).join(', ') + ')'));
  }
  function valorPadrao(o) {
    if (o.cobpix_valor !== null && o.cobpix_valor !== undefined && o.cobpix_valor !== '') return r2(o.cobpix_valor);
    if (o.so_cardapio) return r2((parseFloat(o.valor_pedido) || 0) + (parseFloat(o.so_cardapio_frete) || 0));
    if (o.plataforma === 'cardapio') return r2((parseFloat(o.valor_pedido) || 0) + (parseFloat(o.valor_total) || 0));
    let soma = 0; (String(o.obs_coleta || '').match(/\(R\$([\d.]+)\)/g) || []).forEach((p) => { soma += parseFloat(p.replace('(R$', '').replace(')', '')) || 0; });
    if (!soma) soma = parseFloat(o.valor_pedido) || 0;
    return r2(soma + (parseFloat(o.valor_total) || 0));
  }
  function montarMensagem(o, loja, valor) {
    const retirada = o.entrega_tipo === 'retirada';
    const itens = itensDoPedido(o.obs_coleta);
    const baseEnd = String(o.endereco_entrega || '');
    const end = [baseEnd, o.complemento_entrega, (o.bairro_destino && baseEnd.toLowerCase().indexOf(String(o.bairro_destino).toLowerCase()) === -1) ? o.bairro_destino : null].filter(Boolean).join(', ');
    let m = '✅ *Confira seu pedido #' + o.id + '*' + (loja.name ? ' - ' + loja.name : '') + '\n\n';
    if (itens.length) m += '🛒 *Itens:*\n' + itens.map((i) => '• ' + i).join('\n') + '\n\n';
    m += retirada ? '🏪 *Retirada na loja*\n\n' : '📍 *Endereço de entrega:*\n' + (end || '-') + '\n\n';
    const tp = o.tipo_pagamento;
    const onde = retirada ? 'na retirada' : 'ao motoboy na entrega';
    let pix = false;
    if (tp === 'pix') m += '💳 *Pagamento online* (pelo link de pagamento do pedido)\n';
    else if (!(valor > 0)) m += '💰 Nada a pagar na entrega ✅\n';
    else if (tp === 'pix_direto') {
      if (loja.cobpix_chave && loja.cobpix_nome) { m += '💸 *Pagamento no PIX: ' + reais(valor) + '*\nRecebedor: *' + loja.cobpix_nome + '*\nCopie o código da próxima mensagem e cole no app do banco, em *Pix Copia e Cola* (ou leia o QR Code). Confira o nome do recebedor antes de pagar.\n\n🧾📎 *IMPORTANTE: depois de pagar, ENVIE O COMPROVANTE AQUI nesta conversa!* 👇\n⚠️ Sem o comprovante a loja não consegue confirmar o seu pagamento.\n'; pix = true; }
      else m += '💸 *Pagamento no PIX: ' + reais(valor) + '*\nA loja vai te passar a chave Pix por aqui.\n';
    } else if (tp === 'dinheiro') m += '💵 *Pague ' + reais(valor) + ' em dinheiro* ' + onde + '.\n';
    else if (tp === 'cartao_aproximacao') m += '💳 *Pague ' + reais(valor) + ' no cartão por aproximação* ' + onde + '.\n';
    else if (tp === 'maquina' || tp === 'cartao_credito' || tp === 'cartao_debito') m += '💳 *Pague ' + reais(valor) + ' no cartão (maquininha)* ' + onde + '.\n';
    else m += '💰 *Valor a pagar: ' + reais(valor) + '*\n';
    m += '\nSe algo estiver errado, responda aqui. 😉';
    return { texto: m, pix };
  }

  function enviarBot(lojaUser, phone, message, qr) {
    const corpo = { lojaId: String(lojaUser), phone, message };
    if (qr) corpo.qr = qr;
    return axios.post(lojaBotUrl + '/api/send-message', corpo, { headers: { 'x-bot-secret': lojaBotSecret }, timeout: 90000 });
  }

  // Envia a confirmacao de um pedido. Devolve { ok } ou lanca erro com mensagem pra loja.
  async function enviarConfirmacao(order, opcoes) {
    await pronto;
    const op = opcoes || {};
    if (!order) throw new Error('Pedido não encontrado.');
    if (order.tipo_pagamento === 'ifood' || order.rota_id) throw new Error('A confirmação não vale para pedido do iFood ou da rota.');
    // Cardapio fora do horario: so depois que a loja sabe o valor da entrega (aceito e com a tele definida)
    if (order.so_cardapio && (!order.so_cardapio_aceito_em || order.so_cardapio_frete === null || order.so_cardapio_frete === undefined)) throw new Error('Informe primeiro o valor da entrega deste pedido.');
    if (!order.telefone_cliente) throw new Error('Este pedido não tem o WhatsApp do cliente.');
    if (['cancelado', 'entregue', 'retornado'].indexOf(order.status) !== -1) throw new Error('Este pedido já foi finalizado.');
    const lr = await pool.query('SELECT ' + COLS + " FROM users WHERE username=$1 AND role='loja'", [order.loja_user]);
    if (!lr.rows.length) throw new Error('Loja não encontrada.');
    const loja = lr.rows[0];
    const st = estado(loja);
    if (!st.ativo) throw new Error('Ligue a Confirmação no WhatsApp na tela do robô.');
    let valor = op.valor !== undefined && op.valor !== null && op.valor !== '' ? r2(op.valor) : valorPadrao(order);
    if (valor < 0) valor = 0;
    // Sem saldo nao envia (fora do teste gratis)
    if (!st.em_teste) {
      const bloq = await saldoBloqueadoLoja(loja.username);
      if ((parseFloat(loja.credit) || 0) - bloq < PRECO_PEDIDO) throw new Error('Saldo insuficiente para enviar a confirmação (' + reais(PRECO_PEDIDO) + '). Recarregue seu saldo.');
    }
    // Trava: uma confirmacao por pedido
    const trava = await pool.query('UPDATE orders SET cobpix_enviada=true, cobpix_valor=$2 WHERE id=$1 AND cobpix_enviada IS NOT TRUE RETURNING id', [order.id, valor]);
    if (!trava.rows.length) throw new Error('A confirmação deste pedido já foi enviada.');
    const msg = montarMensagem(order, loja, valor);
    try {
      if (op.espera) await new Promise((r) => setTimeout(r, op.espera));
      await enviarBot(order.loja_user, order.telefone_cliente, msg.texto);
    } catch (eEnv) {
      await pool.query('UPDATE orders SET cobpix_enviada=false WHERE id=$1', [order.id]).catch(() => {});
      const det = (eEnv.response && eEnv.response.data && eEnv.response.data.error) || eEnv.message;
      throw new Error('Não consegui enviar pelo WhatsApp da loja (' + det + '). Confira se o WhatsApp Bot está conectado.');
    }
    // Cobra R$ 0,50 (fora do teste) e lanca como lucro no caixa do admin
    if (!st.em_teste) {
      try {
        await pool.query('UPDATE users SET credit = COALESCE(credit,0) - $1 WHERE id=$2', [PRECO_PEDIDO, loja.id]);
        await pool.query('INSERT INTO loja_wallet_events (loja_id, tipo, valor, descricao) VALUES ($1,$2,$3,$4)', [loja.id, TIPO_EVENTO, PRECO_PEDIDO, 'Confirmação no WhatsApp - Pedido #' + order.id]);
        await pool.query('UPDATE platform_wallet SET balance = balance + $1, total_ganho = total_ganho + $1, updated_at=NOW() WHERE id=1', [PRECO_PEDIDO]);
        await pool.query('INSERT INTO platform_events (tipo, valor, descricao, order_id) VALUES ($1,$2,$3,$4)', ['receita_' + TIPO_EVENTO, PRECO_PEDIDO, 'Confirmação WhatsApp - Pedido #' + order.id + ' (' + (loja.name || loja.username) + ')', order.id]);
      } catch (eCob) { console.error('[CONFIRMACAO WPP] cobrança pedido #' + order.id + ':', eCob.message); }
    }
    if (msg.pix) {
      try {
        let cidade = 'CAXIAS DO SUL'; try { const a = JSON.parse(loja.address || '{}'); if (a && a.cidade) cidade = a.cidade; } catch (eA) {}
        const codigo = gerarPixCopiaCola({ chave: loja.cobpix_chave, nome: loja.cobpix_nome, cidade, valor, txid: 'FD' + order.id });
        await enviarBot(order.loja_user, order.telefone_cliente, codigo);
        await enviarBot(order.loja_user, order.telefone_cliente, 'QR Code do Pix - ' + reais(valor), codigo).catch((eQr) => console.error('[CONFIRMACAO WPP] QR pedido #' + order.id + ':', eQr.message));
      } catch (ePix) { console.error('[CONFIRMACAO WPP] Pix pedido #' + order.id + ':', ePix.message); }
    }
    console.log('[CONFIRMACAO WPP] Pedido #' + order.id + ' confirmado no WhatsApp (' + reais(valor) + (st.em_teste ? ', teste grátis' : ', cobrado ' + reais(PRECO_PEDIDO)) + ')');
    return { ok: true, valor, cobrado: st.em_teste ? 0 : PRECO_PEDIDO };
  }

  // Loja manda (ou o "Novo pedido" com a caixinha marcada manda) a confirmacao de um pedido dela
  app.post('/cobranca-pix/enviar/:id', async (req, res) => {
    try {
      await pronto;
      const lj = tokenDe(req, 'loja'); if (!lj) return res.status(401).json({ error: 'Faça login de novo na loja.' });
      const ur = await pool.query("SELECT username FROM users WHERE id=$1 AND role='loja'", [lj.id]);
      const or = await pool.query('SELECT * FROM orders WHERE id=$1', [parseInt(req.params.id, 10) || 0]);
      if (!ur.rows.length || !or.rows.length || or.rows[0].loja_user !== ur.rows[0].username) return res.status(404).json({ error: 'Pedido não encontrado.' });
      const b = req.body || {};
      const valor = b.valor !== undefined && b.valor !== null && String(b.valor).trim() !== '' ? parseFloat(String(b.valor).replace(',', '.')) : undefined;
      if (valor !== undefined && (isNaN(valor) || valor < 0 || valor > 100000)) return res.status(400).json({ error: 'Valor a cobrar inválido.' });
      res.json(await enviarConfirmacao(or.rows[0], { valor }));
    } catch (e) { res.status(400).json({ error: e.message }); }
  });

  // Pedido do cardapio: automatico assim que chega (aoChegar). Se falhar (ex: robo dormindo), tenta de novo quando a
  // loja aceita (aoPreparar). A trava no pedido garante uma confirmacao so.
  async function aoPreparar(order, espera) {
    try {
      if (!order || order.plataforma !== 'cardapio' || !order.telefone_cliente || order.so_cardapio || order.rota_id || order.tipo_pagamento === 'ifood') return;
      const lr = await pool.query("SELECT cobpix_ativo FROM users WHERE username=$1 AND role='loja'", [order.loja_user]);
      if (!lr.rows.length || !lr.rows[0].cobpix_ativo) return;
      await enviarConfirmacao(order, { espera: espera === undefined ? 4000 : espera });
    } catch (e) { console.error('[CONFIRMACAO WPP] pedido #' + (order && order.id) + ':', e.message); }
  }

  // Pedido criado pelo atendente do WhatsApp ja mandou o resumo e o Pix na conversa: nao confirma de novo
  const aoChegar = (order) => { const k = order && (order.loja_user + '|' + String(order.telefone_cliente || '').replace(/\D/g, '').slice(-10)); if (app.locals && app.locals.atendCriando && app.locals.atendCriando.has(k)) return Promise.resolve(); return aoPreparar(order, 0); };
  // Aviso de pedido cancelado pela loja (sem custo). So pra quem falou com o robo / recebeu a confirmacao no WhatsApp.
  async function avisarCancelado(order) {
    if (!order || !order.loja_user) return;
    const tel = String(order.telefone_cliente || '').replace(/\D/g, '');
    if (tel.length < 10 || order.plataforma === 'ifood') return;
    const falou = order.cobpix_enviada || /atendente do WhatsApp/.test(order.obs_entrega_loja || '') || ['cardapio', 'cardapio_aceito'].indexOf(order.plataforma) !== -1 || order.so_cardapio;
    if (!falou) return;
    const ehPix = order.tipo_pagamento === 'pix_direto' || order.tipo_pagamento === 'pix' || /Cliente vai pagar: PIX/.test(order.obs_entrega_loja || '');
    const msg = '❌ *Seu pedido #' + order.id + ' foi cancelado pela loja.*' + (ehPix ? '\n\nSe você já pagou o Pix, fale com a loja aqui pra combinar a devolução.' : '') + '\n\nQualquer dúvida, é só chamar aqui. 😉';
    try { await enviarBot(order.loja_user, order.telefone_cliente, msg); }
    catch (e) { console.error('[CANCELADO] aviso pedido #' + order.id + ':', e.message); return; }
    // R$ 0,07 pelo aviso (como as mensagens do robo); cobra mesmo sem saldo (fica negativo); gratis no teste do robo atendente
    try {
      const PRECO = 0.07;
      const lr = await pool.query("SELECT id, atend_teste_ate FROM users WHERE username=$1 AND role='loja'", [order.loja_user]);
      const l = lr.rows[0]; if (!l || (parseInt(l.atend_teste_ate, 10) || 0) > Date.now()) return;
      await pool.query('UPDATE users SET credit = COALESCE(credit,0) - $1 WHERE id=$2', [PRECO, l.id]);
      await pool.query('INSERT INTO loja_wallet_events (loja_id, tipo, valor, descricao) VALUES ($1,$2,$3,$4)', [l.id, 'aviso_cancelado_whatsapp', PRECO, 'Aviso de cancelado no WhatsApp - Pedido #' + order.id]);
      await pool.query('UPDATE platform_wallet SET balance = balance + $1, total_ganho = total_ganho + $1, updated_at=NOW() WHERE id=1', [PRECO]);
      await pool.query('INSERT INTO platform_events (tipo, valor, descricao, order_id) VALUES ($1,$2,$3,$4)', ['receita_aviso_cancelado', PRECO, 'Aviso de cancelado WhatsApp - Pedido #' + order.id + ' (' + order.loja_user + ')', order.id]);
    } catch (e) { console.error('[CANCELADO] cobrança aviso pedido #' + order.id + ':', e.message); }
  }
  return { aoChegar, aoPreparar, enviarConfirmacao, montarMensagem, gerarPixCopiaCola, normalizarChave, avisarCancelado };
};
module.exports.gerarPixCopiaCola = gerarPixCopiaCola;
module.exports.normalizarChave = normalizarChave;
module.exports.cpfValido = cpfValido;
module.exports.cnpjValido = cnpjValido;
