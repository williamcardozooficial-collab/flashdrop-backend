'use strict';
// ===== ROBÔ ATENDENTE DO ADMIN (WhatsApp do sistema) =====
// O robô do sistema (flashdrop-whatsapp-bot) repassa aqui as mensagens privadas que recebe e manda as respostas.
// Só funciona com o robô LIGADO no painel admin e dentro do HORÁRIO DO ROBÔ (configurado no admin; padrão 08:00-23:59).
// As entregas seguem o horário do Flash Drop (com feriados): fechado, o robô avisa e deixa agendar.
// "#" ou a opção do atendente: o robô para de responder aquela pessoa (o William vê pelas notificações do celular).
// Se o William responder pelo celular (texto, áudio, foto...), o robô para naquela conversa por 10 min (renova a cada resposta dele).
// CANCELAR / SAIR só encerra a conversa de agora (nada fica gravado).
module.exports = function instalarRoboAdmin(ctx) {
  const { app, pool, adminDe, estadoFuncionamento, configFuncionamento } = ctx;
  const entrega = ctx.entrega || null; // robo_entrega.js (opção 1)
  const admWpp = ctx.admWpp || null;   // admin_wpp.js (modo administrador pros números do painel)
  const BOT_SECRET = () => process.env.BOT_SECRET || '';
  const PAUSA_ATENDENTE_MS = 2 * 3600000;     // chamou atendente: robo fica quieto por 2h (o William assume)
  const PAUSA_RESPOSTA_MS = 10 * 60000;       // William respondeu pelo celular: 10 min, renova a cada mensagem dele; depois o robo volta
  const EXPIRA_MS = 60 * 60000;               // conversa parada por 1h volta pro comeco
  const INATIVO_MS = 10 * 60000;              // parou de responder no meio: encerra e avisa
  const SITE = 'https://flashdrop-frontend-six.vercel.app';
  const LINK_LOJA = SITE + '/register.html?tipo=loja';
  const LINK_MOTOBOY = SITE + '/register.html?tipo=motoboy';
  const NUM = ['0️⃣', '1️⃣', '2️⃣', '3️⃣', '4️⃣', '5️⃣', '6️⃣', '7️⃣', '8️⃣', '9️⃣'];
  const n = (i) => (NUM[i] || i + '.') + ' ';
  const RODAPE = '\n\n🙋 _Pra falar com um atendente a qualquer momento, envie_ *#*';

  const pronto = (async () => {
    const qs = [
      'ALTER TABLE settings ADD COLUMN IF NOT EXISTS robo_admin_ativo BOOLEAN DEFAULT false',
      'ALTER TABLE settings ADD COLUMN IF NOT EXISTS robo_admin_horario JSONB',
      `CREATE TABLE IF NOT EXISTS robo_admin_sessao (telefone VARCHAR(20) PRIMARY KEY, estado JSONB DEFAULT '{}'::jsonb,
         pausado_ate BIGINT DEFAULT 0, atualizado_em BIGINT DEFAULT 0)`,
      // Conserto (05/12): o pino do mapa pausava a conversa por engano; libera quem ficou pausado no meio de um pedido
      `UPDATE robo_admin_sessao SET pausado_ate=0 WHERE pausado_ate > 0 AND COALESCE(estado->>'etapa','') NOT IN ('fim','novo','')`
    ];
    for (const q of qs) { try { await pool.query(q); } catch (e) { console.error('[ROBO_ADMIN] tabela:', e.message); } }
  })();
  const fim10 = (t) => String(t || '').replace(/\D/g, '').slice(-10);

  // ---------- textos ----------
  const MENU = '👋 Olá! Aqui é o *Flash Drop* 🛵⚡\nO que você deseja?\n\n' +
    n(1) + '📦 Pedir uma entrega\n' + n(2) + '🏪 Cadastrar minha loja\n' + n(3) + '🏍️ Quero ser motoboy\n' +
    n(4) + '❓ Como funciona pra lojas\n' + n(5) + '❓ Como funciona pra motoboys\n' + n(6) + '🛵 Vi uma entrega no grupo\n' +
    n(7) + '🙋 Falar com um atendente\n\nResponda com o número da opção.' + RODAPE + '\n❌ _Pra cancelar, envie_ *CANCELAR*';
  // Números de administrador (painel) veem uma opção a mais
  const MENU_ADM = MENU.replace('\n\nResponda com o número da opção.', '\n' + n(8) + '🔐 Modo administrador\n\nResponda com o número da opção.');
  const VOLTAR = '\n\n' + n(0) + 'Voltar ao menu';
  const LOJA_MENU = '🏪 *Como funciona pra lojas* — sobre o que você quer saber?\n\n' +
    n(1) + 'Como pedir um motoboy\n' + n(2) + 'Saldo e recarga por Pix\n' + n(3) + 'Cardápio online\n' +
    n(4) + 'Robô atendente no WhatsApp\n' + n(5) + 'Promoções\n' + n(6) + 'Encomendas e entrega própria\n' + n(7) + 'Tem mensalidade?' + VOLTAR;
  // Regra do dono: nunca falar de taxa noturna nem de chuva; tele "calculada na hora" pelo endereço
  const LOJA_RESP = {
    1: '🛵 *Como pedir um motoboy*\n\nNo painel da loja toque em *+ Novo Pedido*, preencha o nome do cliente e o endereço de entrega e escolha a forma de pagamento. A tele é *calculada na hora* assim que você coloca o endereço. Confirmou, o pedido vai pros motoboys e você acompanha tudo pelo painel.',
    2: '💰 *Saldo e recarga*\n\nAs entregas são pagas com o saldo da loja. Pra recarregar, toque em *💰 Adicionar Saldo*: sai um Pix (QR Code ou copia e cola) e, pagou, o saldo entra sozinho na hora.',
    3: '📋 *Cardápio online*\n\nVocê cadastra seus produtos e manda o link do cardápio pros clientes. Eles montam o pedido sozinhos e ele cai direto no seu painel.',
    4: '🤖 *Robô atendente no WhatsApp*\n\nConecte o WhatsApp da loja no painel e ligue o atendente: ele responde seus clientes sozinho, mostra o cardápio, monta o pedido com endereço e pagamento, e o pedido cai no painel. Tem teste grátis pra você experimentar.',
    5: '🎯 *Promoções*\n\nNa aba *Promoção* você cria descontos nos produtos (ex: a partir de um valor). O desconto vale no cardápio e no robô do WhatsApp. Não quer mais? É só desativar.',
    6: '📅 *Encomendas e entrega própria*\n\nVocê pode marcar produtos que precisam de agendamento (ex: bolo com 1 dia de antecedência): o cliente escolhe o dia e a hora. E pode entregar com seus próprios motoboys ou mandar pro Flash Drop entregar quando quiser.',
    7: '✅ *Não tem mensalidade!*\n\nVocê só paga as entregas que pedir.'
  };
  const MOTO_MENU = '🏍️ *Como funciona pra motoboys* — sobre o que você quer saber?\n\n' +
    n(1) + 'Como pegar um pedido\n' + n(2) + 'Passo a passo da entrega\n' + n(3) + 'Pedido com cobrança (dinheiro/cartão)\n' +
    n(4) + 'Meu saldo e saque\n' + n(5) + 'Retorno pra loja (máquina de cartão)' + VOLTAR;
  const MOTO_RESP = {
    1: '📲 *Como pegar um pedido*\n\nOs pedidos aparecem no *app do Flash Drop* em *Pedidos disponíveis* (e o aviso também vai pro grupo). É só tocar em *Aceitar*. Pedido só pode ser pego pelo app.',
    2: '🛵 *Passo a passo da entrega*\n\n1. *Cheguei na loja*\n2. *Coletei o pedido* (o cliente recebe o aviso com o código)\n3. *Cheguei no cliente*\n4. *Entreguei* e digite o *código de entrega* de 4 dígitos que o cliente te informar.',
    3: '💵 *Pedido com cobrança*\n\nPra aceitar pedido em dinheiro ou cartão por aproximação você precisa ter *crédito no app* que cubra o produto + a tele.\n\n💵 *Dinheiro:* você cobra do cliente o valor que aparece no app e o dinheiro fica com você. Ao finalizar, o app desconta do seu saldo o valor do *produto* (que é da loja) + a comissão. A *tele* já ficou com você.\n\n💳 *Aproximação:* você passa o cartão do cliente na *sua maquininha* e o dinheiro cai na sua conta. Ao finalizar, o app *soma o seu ganho da corrida* e desconta do saldo o que é da loja (já tirando a taxa do cartão).',
    4: '💰 *Saldo e saque*\n\nO que você ganha fica como *saldo no app*. Pra sacar, toque em *💸 Solicitar Saque* e informe sua chave Pix. Os saques podem ser pedidos *das 10h às 22h*.',
    5: '↩️ *Retorno pra loja*\n\nNo pedido com *máquina de cartão* da loja, depois de entregar você volta na loja com a máquina. Chegando, peça o código pra loja e toque em *Finalizar retorno*.'
  };
  const VI_GRUPO = '🛵 As entregas do grupo só podem ser pegas pelo *aplicativo do Flash Drop*.\n\n📝 Ainda não tem cadastro? Faça aqui:\n' + LINK_MOTOBOY +
    '\nAssim que for aprovado, é só abrir o app e tocar em *Aceitar*.\n\n✅ Já tem cadastro? Abra o app, vá em *Pedidos disponíveis* e toque em *Aceitar*.';
  const ATENDENTE = '🙋 Pronto! Já chamei um atendente pra falar com você. Aguarde um pouquinho 😉';

  // ---------- conversa ----------
  async function passo(est, txt, msg, tel, adm) {
    const x = /^\s*\d{1,2}\s*$/.test(txt) ? parseInt(txt, 10) : NaN;
    const out = [];
    const diz = (t, extra) => out.push(Object.assign({ texto: t }, extra || {}));
    // Dentro do "Pedir uma entrega": o robo_entrega cuida da conversa
    if (est.modo === 'entrega' && entrega) {
      const r = await entrega.passo(est, Object.assign({ texto: txt }, msg || {}), tel, diz);
      return { out, pausar: r === 'pausar' };
    }
    switch (est.etapa) {
      case 'menu':
        if (x === 1) {
          if (!entrega) { diz('📦 Já chamei um atendente pra montar sua entrega 😉'); return { out, pausar: true }; }
          est.modo = 'entrega';
          // Flash Drop fechado agora (fora do horario ou feriado): avisa e deixa agendar
          const f = estadoFD();
          if (f && f.aberto_agora === false) diz('🛵 As entregas funcionam só no horário do Flash Drop.\n' + (f.mensagem || 'Estamos fechados agora.') + '\n\nVocê pode montar a entrega agora e *agendar* pra um horário em que estivermos abertos 😉');
          diz(entrega.inicio(est)); return { out };
        }
        if (x === 2) { diz('🏪 Cadastre sua loja aqui:\n' + LINK_LOJA + '\n\nDepois do cadastro a gente aprova e você já pode pedir motoboys pelo painel.' + RODAPE); est.etapa = 'fim'; return { out }; }
        if (x === 3) { diz('🏍️ Faça seu cadastro de motoboy aqui:\n' + LINK_MOTOBOY + '\n\nAssim que for aprovado, é só abrir o app e começar a pegar entregas.' + RODAPE); est.etapa = 'fim'; return { out }; }
        if (x === 4) { est.etapa = 'faq_loja'; diz(LOJA_MENU); return { out }; }
        if (x === 5) { est.etapa = 'faq_moto'; diz(MOTO_MENU); return { out }; }
        if (x === 6) { diz(VI_GRUPO + RODAPE); est.etapa = 'fim'; return { out }; }
        if (x === 7) { diz(ATENDENTE); return { out, pausar: true }; }
        if (x === 8 && adm) return { out, abrirAdm: true };
        diz('Não entendi 😅 Responda só com o *número* da opção.\n\n' + MENU); return { out };
      case 'faq_loja':
      case 'faq_moto': {
        const resp = est.etapa === 'faq_loja' ? LOJA_RESP : MOTO_RESP, menu = est.etapa === 'faq_loja' ? LOJA_MENU : MOTO_MENU;
        if (x === 0) { est.etapa = 'menu'; diz(MENU); return { out }; }
        if (resp[x]) { diz(resp[x] + '\n\n' + menu); return { out }; }
        diz('Não entendi 😅 Responda só com o *número* da opção.\n\n' + menu); return { out };
      }
      default:
        est.etapa = 'menu'; diz(MENU); return { out };
    }
  }
  async function roboLigado() {
    try { const r = await pool.query('SELECT robo_admin_ativo FROM settings WHERE id=1'); return !!(r.rows[0] || {}).robo_admin_ativo; } catch (e) { return false; }
  }
  // ---------- horario do robo (separado do horario das entregas) ----------
  // { todos: true, ini, fim } = mesmo horario todo dia; ou todos:false e dias { '0'..'6': { off, ini, fim } } (0 = domingo)
  const HORARIO_PADRAO = { todos: true, ini: '08:00', fim: '23:59', dias: {} };
  const minHH = (x) => { const m = /^(\d{1,2}):(\d{2})$/.exec(String(x || '')); if (!m) return null; const v = (+m[1]) * 60 + (+m[2]); return v >= 0 && v <= 1440 ? v : null; };
  function limparHorario(h) {
    h = h && typeof h === 'object' ? h : {};
    const ok = (x, pad) => (minHH(x) !== null ? String(x).padStart(5, '0') : pad);
    const out = { todos: h.todos !== false, ini: ok(h.ini, '08:00'), fim: ok(h.fim, '23:59'), dias: {} };
    for (let d = 0; d < 7; d++) { const x = (h.dias || {})[d] || (h.dias || {})[String(d)] || {}; out.dias[d] = { off: !!x.off, ini: ok(x.ini, out.ini), fim: ok(x.fim, out.fim) }; }
    return out;
  }
  let _hCache = null, _hEm = 0;
  async function horarioRobo() {
    if (_hCache && Date.now() - _hEm < 30000) return _hCache;
    try { const r = await pool.query('SELECT robo_admin_horario FROM settings WHERE id=1'); _hCache = limparHorario((r.rows[0] || {}).robo_admin_horario || HORARIO_PADRAO); }
    catch (e) { _hCache = limparHorario(HORARIO_PADRAO); }
    _hEm = Date.now(); return _hCache;
  }
  function relogioSP(ms) { const d = new Date(ms - 3 * 3600000); return { dia: d.getUTCDay(), min: d.getUTCHours() * 60 + d.getUTCMinutes() }; }
  function dentro(ini, fim, min) { const a = minHH(ini), b = minHH(fim); if (a === null || b === null || a === b) return false; return b > a ? (min >= a && min < b) : (min >= a || min < b); }
  async function roboNoHorario(ms) {
    const h = await horarioRobo(); const sp = relogioSP(ms || Date.now());
    if (h.todos) return dentro(h.ini, h.fim === '23:59' ? '24:00' : h.fim, sp.min);
    const d = h.dias[sp.dia]; if (!d || d.off) return false;
    return dentro(d.ini, d.fim === '23:59' ? '24:00' : d.fim, sp.min);
  }
  let _fdCache = null;
  function estadoFD() { return _fdCache; }
  async function fdAberto() {
    try { _fdCache = estadoFuncionamento(await configFuncionamento(), Date.now()); } catch (e) { _fdCache = null; }
    return !(_fdCache && _fdCache.aberto_agora === false);
  }
  // O robo do WhatsApp do sistema pergunta se precisa ficar acordado (sem segredo: so diz sim/nao)
  app.get('/robo-admin/acordado', async (req, res) => {
    try { await pronto; const fd = await fdAberto(); const robo = (await roboLigado()) && (await roboNoHorario()); const adm = admWpp ? await admWpp.precisaAcordado() : false; res.json({ acordado: fd || robo || adm, fd_aberto: fd, robo_no_horario: robo, admin: adm }); }
    catch (e) { res.json({ acordado: true }); }
  });

  // Chamado pelo robô do sistema a cada mensagem privada (já filtrada: sem grupo, sem status, sem aviso do WhatsApp)
  app.post('/robo-admin/mensagem', async (req, res) => {
    if (!BOT_SECRET() || req.headers['x-bot-secret'] !== BOT_SECRET()) return res.status(403).json({ error: 'Acesso negado' });
    try {
      await pronto;
      const b = req.body || {}; const tel = fim10(b.phone); if (tel.length < 10) return res.json({ respostas: [] });
      const agora = Date.now();
      // William respondeu pelo celular: o robô fica quieto naquela conversa por 10 min (cada resposta dele renova)
      if (b.deMim) {
        await pool.query('INSERT INTO robo_admin_sessao (telefone, pausado_ate, atualizado_em) VALUES ($1,$2,$3) ON CONFLICT (telefone) DO UPDATE SET pausado_ate=EXCLUDED.pausado_ate, atualizado_em=EXCLUDED.atualizado_em', [tel, agora + PAUSA_RESPOSTA_MS, agora]);
        return res.json({ respostas: [] });
      }
      await fdAberto(); // atualiza o estado do Flash Drop (pra avisar o horario das entregas)
      const txt = String(b.texto || '').trim();
      // Número de administrador (painel): modo administrador funciona sempre (robô desligado, fora do horário ou pausado)
      const adm = admWpp ? await admWpp.adminDoTel(b.phone) : null;
      if (adm) { const ra = await admWpp.mensagem(b.phone, txt, adm, false); if (ra) return res.json({ respostas: ra }); }
      if (!adm && (!(await roboLigado()) || !(await roboNoHorario(agora)))) return res.json({ respostas: [] });
      const s = (await pool.query('SELECT * FROM robo_admin_sessao WHERE telefone=$1', [tel])).rows[0];
      if (!adm && s && (parseInt(s.pausado_ate, 10) || 0) > agora) return res.json({ respostas: [] });
      let est = (s && s.estado) || {};
      const ultimo = parseInt(s && s.atualizado_em, 10) || 0;
      // Acabou de receber a resposta (link, explicação): "obrigado", "ok" etc. nos próximos 10 min não abrem o menu de novo;
      // um número vale como escolha do menu.
      if (est.etapa === 'fim' && ultimo > agora - 10 * 60000) {
        if (/^\s*\d{1,2}\s*$/.test(txt)) est = { etapa: 'menu' };
        else if (!/^\s*[#*]+\s*$/.test(txt)) return res.json({ respostas: [] });
      }
      if (!est.etapa || est.etapa === 'fim' || ultimo < agora - EXPIRA_MS) est = { etapa: 'novo' };
      let r;
      if (/^\s*[#*]+\s*$/.test(txt)) r = { out: [{ texto: ATENDENTE }], pausar: true };
      else if (/^\s*\*?\s*(cancelar|cancela|sair)\s*\*?\s*[.!]*\s*$/i.test(txt)) {
        r = { out: [{ texto: '❌ Tudo bem, encerrei por aqui. Quando precisar é só mandar um *oi* 😉' }] }; est = { etapa: 'fim' };
        // Pix ainda não pago: cancela também (se pagar depois, não vira pedido)
        await pool.query("UPDATE robo_admin_entregas SET status='cancelado', atualizado_em=NOW() WHERE telefone=$1 AND status='aguardando_pix'", [tel]).catch(() => {});
      }
      else if (/^\s*\*?\s*voltar?\s*\*?\s*[.!]*\s*$/i.test(txt) && est.etapa !== 'novo') {
        // VOLTAR: volta pra pergunta anterior (repete a mensagem dela). Depois do Pix gerado não volta.
        const h = Array.isArray(est.hist) ? est.hist : [];
        if (est.etapa === 'pix') r = { out: [{ texto: '⏳ O Pix já foi gerado. Pra desistir, envie *CANCELAR*.' }] };
        else if (h.length >= 2) { h.pop(); const ant = h[h.length - 1]; est = Object.assign(JSON.parse(ant.e), { hist: h }); r = { out: ant.out }; }
        else if (h.length === 1) r = { out: h[0].out };
        else { est = { etapa: 'menu' }; r = { out: [{ texto: MENU }] }; }
        est._voltou = true;
      }
      else r = await passo(est, txt, { lat: b.lat, lng: b.lng }, tel, adm);
      if (r.abrirAdm) { est = { etapa: 'novo' }; r = { out: await admWpp.mensagem(b.phone, txt, adm, true) }; }
      if (adm && r.out) r.out = r.out.map((o) => (o && typeof o.texto === 'string' && o.texto.indexOf(MENU) !== -1 ? Object.assign({}, o, { texto: o.texto.replace(MENU, MENU_ADM) }) : o));
      const pausa = r.pausar ? agora + PAUSA_ATENDENTE_MS : 0;
      if (r.pausar) est = { etapa: 'fim' };
      // Guarda cada pergunta feita (pra poder VOLTAR). Sem imagem do QR; no máximo as 20 últimas.
      if (est._voltou) delete est._voltou;
      else if (!r.pausar && ['fim', 'novo', 'pix'].indexOf(est.etapa) === -1 && r.out && r.out.length) {
        const h = Array.isArray(est.hist) ? est.hist : []; const sem = Object.assign({}, est); delete sem.hist;
        h.push({ e: JSON.stringify(sem), out: r.out.filter((o) => !o.imagem) });
        est.hist = h.slice(-20);
      }
      await pool.query(`INSERT INTO robo_admin_sessao (telefone, estado, pausado_ate, atualizado_em) VALUES ($1,$2,$3,$4)
        ON CONFLICT (telefone) DO UPDATE SET estado=EXCLUDED.estado, atualizado_em=EXCLUDED.atualizado_em,
        pausado_ate=CASE WHEN robo_admin_sessao.pausado_ate > $4 THEN robo_admin_sessao.pausado_ate ELSE EXCLUDED.pausado_ate END`, [tel, JSON.stringify(est), pausa, agora]); // nao apaga a pausa de quem o William assumiu no meio
      res.json({ respostas: r.out });
    } catch (e) { console.error('[ROBO_ADMIN] erro:', e.message); res.json({ respostas: [] }); }
  });

  // ---------- inatividade: 10 min sem responder no meio da conversa -> encerra e avisa ----------
  // Nao encerra no menu, depois de terminar, com atendente (pausado) nem esperando o Pix (ele vence sozinho e avisa).
  async function encerrarInativos() {
    if (!entrega || !entrega.avisar || !(await roboLigado())) return;
    const agora = Date.now();
    const r = await pool.query(`SELECT telefone, atualizado_em FROM robo_admin_sessao WHERE atualizado_em < $1 AND atualizado_em > $2
      AND COALESCE(pausado_ate,0) = 0 AND COALESCE(estado->>'etapa','') NOT IN ('', 'novo', 'menu', 'fim', 'pix') LIMIT 30`, [agora - INATIVO_MS, agora - EXPIRA_MS]);
    for (const x of r.rows) {
      const up = await pool.query(`UPDATE robo_admin_sessao SET estado='{"etapa":"fim"}'::jsonb WHERE telefone=$1 AND atualizado_em=$2 AND COALESCE(pausado_ate,0)=0 RETURNING telefone`, [x.telefone, x.atualizado_em]);
      if (up.rows.length) await entrega.avisar(x.telefone, '⏱️ Você ficou 10 minutos sem responder e nossa conversa foi encerrada. Quando quiser, é só mandar um *oi* 😉');
    }
  }
  if (process.env.FD_TEST !== '1') setInterval(() => { pronto.then(encerrarInativos).catch((e) => console.error('[ROBO_ADMIN] inatividade:', e.message)); }, 60 * 1000).unref();
  app.locals._roboAdminInativos = encerrarInativos;

  // ---------- painel admin: liga / desliga ----------
  app.get('/admin/robo-admin', async (req, res) => {
    if (adminDe(req).erro) return res.status(401).json({ error: 'Faça login de novo como admin.' });
    await pronto; let lj = null; try { lj = entrega ? await entrega.loja001() : null; } catch (e) {}
    res.json({ ativo: await roboLigado(), fd_aberto: await fdAberto(), no_horario: await roboNoHorario(), horario: await horarioRobo(), loja001: lj ? { nome: lj.name, usuario: lj.username, codigo: lj.custom_id } : null });
  });
  app.post('/admin/robo-admin', async (req, res) => {
    if (adminDe(req).erro) return res.status(401).json({ error: 'Faça login de novo como admin.' });
    await pronto;
    const b = req.body || {};
    if (typeof b.ativo === 'boolean') await pool.query('UPDATE settings SET robo_admin_ativo=$1 WHERE id=1', [b.ativo]);
    if (b.horario) { await pool.query('UPDATE settings SET robo_admin_horario=$1 WHERE id=1', [JSON.stringify(limparHorario(b.horario))]); _hCache = null; }
    res.json({ ativo: await roboLigado(), fd_aberto: await fdAberto(), no_horario: await roboNoHorario(), horario: await horarioRobo() });
  });

  return { passo, MENU, pronto, roboNoHorario, limparHorario };
};
