'use strict';
// ===== ROBÔ DO ADMIN: "PEDIR UMA ENTREGA" (opção 1) =====
// Conversa: coleta (nome, celular, rua, número, bairro, pino, casa/apto, referência, cidade) -> entrega (igual)
// -> quando (agora ou horário) -> resumo com a tele pela ROTA -> Pix (Mercado Pago, mesmo "Adicionar Saldo" da LOJA 001).
// REGRAS: só Pix; o pedido SÓ é criado depois do Pix aprovado; criado pela loja 001 e lançado na hora (ou no horário marcado);
// Pix vence em 10 min. Fora de Caxias do Sul: por enquanto chama o atendente (passo 4 = deslocamento).
module.exports = function instalarRoboEntrega(ctx) {
  const { pool, axios, geo, calcTele, estadoFuncionamento, configFuncionamento, porta } = ctx;
  const urlInterna = 'http://127.0.0.1:' + porta;
  const NUM = ['0️⃣', '1️⃣', '2️⃣', '3️⃣', '4️⃣', '5️⃣', '6️⃣', '7️⃣', '8️⃣', '9️⃣'];
  const n = (i) => (NUM[i] || i + '.') + ' ';
  const r2 = (v) => Math.round((parseFloat(v) || 0) * 100) / 100;
  const reais = (v) => 'R$ ' + r2(v).toFixed(2).replace('.', ',');
  const CIDADE = 'Caxias do Sul';
  const PIX_MIN = 10; // o Pix do robo vence em 10 min
  const dig = (t) => String(t || '').replace(/\D/g, '');
  const telTxt = (t) => { const d = dig(t).replace(/^55(?=\d{10,11}$)/, ''); return d.length === 11 ? '(' + d.slice(0, 2) + ') ' + d.slice(2, 7) + '-' + d.slice(7) : d.length === 10 ? '(' + d.slice(0, 2) + ') ' + d.slice(2, 6) + '-' + d.slice(6) : d; };
  const semAcento = (t) => String(t || '').normalize('NFD').replace(/[̀-ͯ]/g, '').toLowerCase().trim();
  const ehCaxias = (c) => semAcento(c) === 'caxias do sul';
  const g = () => (typeof geo === 'function' ? geo() : geo) || {};

  const pronto = (async () => {
    try {
      await pool.query(`CREATE TABLE IF NOT EXISTS robo_admin_entregas (id SERIAL PRIMARY KEY, telefone VARCHAR(20), dados JSONB,
        valor NUMERIC(10,2), payment_id VARCHAR(40), status VARCHAR(20) DEFAULT 'aguardando_pix', pedido_id INTEGER,
        ultimo_status VARCHAR(30), criado_em TIMESTAMP DEFAULT NOW(), atualizado_em TIMESTAMP DEFAULT NOW())`);
      await pool.query('ALTER TABLE robo_admin_entregas ADD COLUMN IF NOT EXISTS lancar BIGINT');
      await pool.query('ALTER TABLE orders ADD COLUMN IF NOT EXISTS deslocamento_km NUMERIC(10,1)');
      await pool.query('ALTER TABLE orders ADD COLUMN IF NOT EXISTS pedagio NUMERIC(10,2)');
    } catch (e) { console.error('[ROBO_ENTREGA] tabela:', e.message); }
  })();

  // Loja do próprio Flash Drop (código L000001) (ROBO_LOJA_USER no Railway troca, se precisar)
  async function loja001() {
    const u = process.env.ROBO_LOJA_USER;
    const r = u ? await pool.query("SELECT * FROM users WHERE role='loja' AND username=$1", [u])
      : await pool.query("SELECT * FROM users WHERE role='loja' AND custom_id IN ('L000001','000001','00001','L00001','001') ORDER BY id LIMIT 1");
    return r.rows[0] || null;
  }

  // ---------- textos ----------
  const lado = (est) => est.ent ? (est.lado === 'col' ? est.col : est.ent) : est.col;
  const L = (est) => est[est.lado];
  const ond = (est) => est.lado === 'col' ? 'buscar' : 'entregar';
  const txtEnd = (e) => [e.rua && (e.rua + (e.numero ? ', ' + e.numero : '')), e.bairro, e.cidade].filter(Boolean).join(' – ') + (e.compl ? ' (' + e.compl + ')' : '');

  function inicio(est) {
    est.etapa = 'nome'; est.lado = 'col'; est.col = { cidade: CIDADE }; est.ent = null; est.quando = null; est.voltarResumo = false;
    return '📤 Qual o *nome* de quem vai entregar o pacote pro motoboy?';
  }
  function proximoLado(est, diz) {
    if (est.voltarResumo) return irResumo(est, diz);
    if (est.lado === 'col') { est.lado = 'ent'; est.ent = { cidade: CIDADE }; est.etapa = 'nome'; diz('✅ Coleta anotada!\n\n📥 Agora, quem vai *receber*? Qual o *nome*?'); return; }
    est.etapa = 'quando'; diz('🕒 Quando você quer a entrega?\n' + n(1) + 'Agora\n' + n(2) + 'Em outro horário');
  }
  function msgTipo() { return '🏠 É *casa* ou *apartamento*?\n' + n(1) + 'Casa\n' + n(2) + 'Apartamento'; }
  function msgRef() { return '📝 Tem algum *complemento ou ponto de referência*?\n(ex: casa dos fundos, portão verde)\nEscreva aqui ou responda 0️⃣ pra pular.'; }
  function msgCidade(e) { return '🏙️ É em *' + (e.cidade || CIDADE) + '*?\n' + n(1) + 'Sim\n' + n(2) + 'Não, é outra cidade'; }

  async function achar(e) {
    const q = [e.rua, e.numero, e.cidade || CIDADE, 'RS'].filter(Boolean).join(', ');
    const c = g().geocodificar ? await g().geocodificar(q) : null;
    if (!c) return false;
    e.lat = c.lat; e.lng = c.lng;
    const rv = g().reverso ? await g().reverso(c.lat, c.lng) : {};
    e.bairroMapa = rv.bairro || ''; if (rv.cidade) e.cidadeMapa = rv.cidade;
    return true;
  }
  async function km(a, b) {
    let k = g().kmRota ? await g().kmRota(a.lat, a.lng, b.lat, b.lng) : null;
    if (k === null && g().kmGoogle) k = await g().kmGoogle(a.lat, a.lng, b.lat, b.lng);
    return k === null ? null : Math.round(k * 10) / 10;
  }

  // ---------- interurbano (passo 4) ----------
  // Ponto de partida dos motoboys: CENTRO de Caxias do Sul (Praça Dante Alighieri)
  const CENTRO = { lat: -29.1681, lng: -51.1794 };
  // Pedágio: automático pela rota do Google (Routes API, moto). Cobra UMA vez, só no trajeto de ida (nunca a volta).
  async function pedagioRota(a, b) {
    const key = process.env.GOOGLE_MAPS_KEY; if (!key) return 0;
    try {
      const r = await axios.post('https://routes.googleapis.com/directions/v2:computeRoutes', {
        origin: { location: { latLng: { latitude: a.lat, longitude: a.lng } } },
        destination: { location: { latLng: { latitude: b.lat, longitude: b.lng } } },
        travelMode: 'TWO_WHEELER', extraComputations: ['TOLLS'], routeModifiers: { vehicleInfo: { emissionType: 'GASOLINE' } }
      }, { headers: { 'X-Goog-Api-Key': key, 'X-Goog-FieldMask': 'routes.travelAdvisory.tollInfo' }, timeout: 12000 });
      const ti = r.data && r.data.routes && r.data.routes[0] && r.data.routes[0].travelAdvisory && r.data.routes[0].travelAdvisory.tollInfo;
      const p = ti && ti.estimatedPrice && ti.estimatedPrice[0];
      return p ? r2((parseFloat(p.units) || 0) + (parseFloat(p.nanos) || 0) / 1e9) : 0;
    } catch (e) { console.error('[ROBO_ENTREGA] pedágio (Routes API):', (e.response && e.response.data && e.response.data.error && e.response.data.error.message) || e.message); return 0; }
  }
  // Compensa? O cliente tem que pagar no mínimo 50% dos km que o motoboy roda no total
  // (ida do Centro de Caxias até a coleta + a entrega + a volta pra Caxias). Pontas em Caxias não somam ida/volta.
  async function contaInterurbano(est, kmRotaCli) {
    const colCx = ehCaxias(est.col.cidade), entCx = ehCaxias(est.ent.cidade);
    const ida = colCx ? 0 : await km(CENTRO, est.col);
    const volta = entCx ? 0 : await km(est.ent, CENTRO);
    if (ida === null || volta === null) return null;
    const total = ida + kmRotaCli + volta;
    return { ida, volta, total, compensa: total <= 0 || kmRotaCli / total >= 0.5 };
  }

  // ---------- horário ----------
  function brAgora() { return new Date(Date.now() - 3 * 3600000); }
  function fmtHora(ms) { const d = new Date(ms - 3 * 3600000); return String(d.getUTCHours()).padStart(2, '0') + ':' + String(d.getUTCMinutes()).padStart(2, '0'); }
  function fmtDia(ms) {
    const d = new Date(ms - 3 * 3600000), h = brAgora();
    const DS = ['domingo', 'segunda', 'terça', 'quarta', 'quinta', 'sexta', 'sábado'];
    const hoje = d.getUTCDate() === h.getUTCDate() && d.getUTCMonth() === h.getUTCMonth();
    return (hoje ? 'hoje, ' : 'amanhã, ') + DS[d.getUTCDay()] + ' ' + String(d.getUTCDate()).padStart(2, '0') + '/' + String(d.getUTCMonth() + 1).padStart(2, '0');
  }
  async function abertoEm(ms) { try { const f = estadoFuncionamento(await configFuncionamento(), ms); return !(f && f.aberto_agora === false); } catch (e) { return false; } }

  // ---------- resumo e Pix ----------
  async function irResumo(est, diz) {
    est.voltarResumo = false;
    const k = await km(est.col, est.ent);
    if (k === null) { diz('😕 Não consegui calcular a rota agora. Já chamei um atendente pra te ajudar!'); return 'pausar'; }
    est.km = k; est.desloc = 0; est.pedagio = 0;
    const fora = !ehCaxias(est.col.cidade) || !ehCaxias(est.ent.cidade);
    if (fora) {
      const c = await contaInterurbano(est, k);
      if (!c) { diz('😕 Não consegui calcular a rota agora. Já chamei um atendente pra te ajudar!'); return 'pausar'; }
      if (!c.compensa && !est.aceitouDesloc) {
        // Não compensa: oferece cobrando o deslocamento do Centro de Caxias até a coleta
        est.desloc = Math.round(c.ida * 10) / 10;
        est.pedagio = r2((await pedagioRota(CENTRO, est.col)) + (await pedagioRota(est.col, est.ent)));
        const t = r2(await calcTele({ loja_user: '__robo_admin__', distancia: est.desloc + k, entrega_lat: est.ent.lat, entrega_lng: est.ent.lng, tipo_pagamento: 'pix' }));
        est.teleDesloc = r2(t + est.pedagio); est.etapa = 'desloc';
        // Primeiro só avisa que tem deslocamento; o valor total aparece se o cliente quiser ver
        diz('😕 Essa rota fica fora da nossa área.\nPra atender, é cobrado um *deslocamento* do motoboy.\n\n' + n(1) + 'Ver quanto fica com o deslocamento\n' + n(2) + 'Não, obrigado');
        return;
      }
      if (est.aceitouDesloc) { est.desloc = Math.round(c.ida * 10) / 10; est.pedagio = r2((await pedagioRota(CENTRO, est.col)) + (await pedagioRota(est.col, est.ent))); }
      else est.pedagio = r2(await pedagioRota(est.col, est.ent));
    }
    est.tele = r2(r2(await calcTele({ loja_user: '__robo_admin__', distancia: est.desloc + k, entrega_lat: est.ent.lat, entrega_lng: est.ent.lng, tipo_pagamento: 'pix' })) + est.pedagio);
    est.etapa = 'resumo';
    const q = est.quando ? fmtDia(est.quando.lancar) + ' às ' + fmtHora(est.quando.lancar) : 'agora';
    diz('🧾 *Resumo da entrega*\n\n📤 *Coleta:* ' + est.col.nome + ' – ' + telTxt(est.col.tel) + '\n' + txtEnd(est.col) +
      '\n\n📥 *Entrega:* ' + est.ent.nome + ' – ' + telTxt(est.ent.tel) + '\n' + txtEnd(est.ent) +
      '\n\n📅 *Vai pro sistema:* ' + q + '\n🛵 *Tele:* ' + reais(est.tele) + (est.desloc ? ' (já com o deslocamento)' : '') + '\n💸 Pagamento *só por Pix*, antes do motoboy sair.\n\n' +
      n(1) + 'Confirmar e receber o Pix\n' + n(2) + 'Corrigir algo');
  }
  async function gerarPix(est, tel, diz) {
    const lj = await loja001();
    if (!lj) { console.error('[ROBO_ENTREGA] loja 001 não encontrada (ROBO_LOJA_USER ou custom_id L000001)'); diz('😕 Tive um probleminha pra gerar o Pix. Já chamei um atendente!'); return 'pausar'; }
    // Confere de novo o horário (o cliente pode ter demorado no resumo)
    if (est.quando && est.quando.lancar < Date.now()) { est.quando = null; }
    const r = await axios.post(urlInterna + '/mercadopago/gerar-pix', { valor: est.tele, minutos: PIX_MIN, userId: lj.id, userName: 'Robô WhatsApp – ' + String(est.col.nome || '').slice(0, 30) }, { timeout: 30000, validateStatus: () => true });
    if (r.status >= 300 || !r.data || !r.data.pix_code) { console.error('[ROBO_ENTREGA] Pix:', r.data && r.data.error); diz('😕 Não consegui gerar o Pix agora. Já chamei um atendente!'); return 'pausar'; }
    const dados = { col: est.col, ent: est.ent, km: est.km, desloc: est.desloc || 0, pedagio: est.pedagio || 0, tele: est.tele, quando: est.quando, loja_id: lj.id };
    await pool.query('INSERT INTO robo_admin_entregas (telefone, dados, valor, payment_id) VALUES ($1,$2,$3,$4)', [tel, JSON.stringify(dados), est.tele, String(r.data.payment_id)]);
    est.etapa = 'pix';
    diz('💸 *Pix da tele: ' + reais(est.tele) + '*\n\nCopie o código abaixo e pague no app do seu banco 👇');
    diz(r.data.pix_code);
    if (r.data.qr_code_base64) diz('📷 Ou leia o QR Code:', { imagem: r.data.qr_code_base64 });
    diz('⏳ O Pix vale por *' + PIX_MIN + ' minutos*. Assim que o pagamento cair, eu confirmo aqui sozinho — não precisa mandar comprovante.');
  }

  // ---------- conversa (devolve 'pausar' quando chama o atendente) ----------
  async function passo(est, msg, tel, diz) {
    const t = String(msg.texto || '').trim();
    const x = /^\s*\d{1,2}\s*$/.test(t) ? parseInt(t, 10) : null;
    const temLoc = isFinite(parseFloat(msg.lat)) && isFinite(parseFloat(msg.lng));
    const e = L(est) || {};
    switch (est.etapa) {
      case 'nome':
        if (!t || t.length < 2) { diz('Qual o *nome*?'); return; }
        e.nome = t.slice(0, 60); est.etapa = 'tel'; diz('📱 Qual o *celular* ' + 'de ' + e.nome.split(' ')[0] + '?'); return;
      case 'tel': {
        const d = dig(t).replace(/^55(?=\d{10,11}$)/, '');
        if (d.length < 10 || d.length > 11) { diz('📱 Manda o celular com DDD, ex: *54 99999-9999*'); return; }
        e.tel = d; est.etapa = 'rua'; diz('📍 Qual a *rua* onde o motoboy vai ' + ond(est) + '?\n(ou mande a *localização* 📎)'); return;
      }
      case 'rua':
        if (temLoc) return usarLoc(est, msg, diz);
        if (!t || t.length < 3) { diz('📍 Qual o nome da *rua*? (ou mande a *localização* 📎)'); return; }
        e.rua = t.slice(0, 80); est.etapa = 'num'; diz('🔢 Qual o *número*?'); return;
      case 'num':
        if (temLoc) return usarLoc(est, msg, diz);
        if (!t) { diz('🔢 Qual o *número*?'); return; }
        e.numero = t.slice(0, 15);
        if (e.porLoc) { est.etapa = 'tipo'; diz(msgTipo()); return; }
        if (!(await achar(e))) { e.rua = null; est.etapa = 'rua'; diz('😕 Não achei *' + t + '* nessa rua em ' + (e.cidade || CIDADE) + '.\nConfere o nome da rua e escreve de novo, ou mande a *localização* 📎'); return; }
        if (e.bairroMapa) { est.etapa = 'bairro'; diz('🏘️ Achei: *' + e.rua + ', ' + e.numero + '* – bairro *' + e.bairroMapa + '*\nO bairro está certo?\n' + n(1) + 'Sim\n' + n(2) + 'Não, é outro\n\n_Às vezes o mapa sai com outro nome de bairro. O importante é a rua estar certa._ 😉'); return; }
        est.etapa = 'bairro_txt'; diz('🏘️ Qual o *bairro*?'); return;
      case 'bairro':
        if (x === 1) { e.bairro = e.bairroMapa; return pino(est, diz); }
        if (x === 2) { est.etapa = 'bairro_txt'; diz('🏘️ Qual o *bairro*?'); return; }
        diz('Responda ' + n(1) + 'ou ' + n(2).trim()); return;
      case 'bairro_txt':
        if (!t) { diz('🏘️ Qual o *bairro*?'); return; }
        e.bairro = t.slice(0, 50); return pino(est, diz);
      case 'pino':
        if (temLoc) return usarLoc(est, msg, diz);
        if (x === 1) { est.etapa = 'tipo'; diz(msgTipo()); return; }
        if (x === 2) { est.etapa = 'loc'; diz('📎 Manda a *localização* do lugar certo (no clipe 📎 → Localização).'); return; }
        diz('Responda ' + n(1) + 'ou ' + n(2).trim()); return;
      case 'loc':
        if (!temLoc) { diz('📎 Manda a *localização* (no clipe 📎 → Localização).'); return; }
        e.lat = parseFloat(msg.lat); e.lng = parseFloat(msg.lng); est.etapa = 'tipo'; diz('📍 Localização recebida!\n\n' + msgTipo()); return;
      case 'rua_loc':
        if (!t) return; e.rua = t.slice(0, 80);
        if (!e.numero) { est.etapa = 'num'; diz('🔢 Qual o *número*?'); return; }
        est.etapa = 'tipo'; diz(msgTipo()); return;
      case 'loc_conf':
        if (x === 1) { if (!e.numero) { est.etapa = 'num'; diz('🔢 Qual o *número*?'); return; } est.etapa = 'tipo'; diz(msgTipo()); return; }
        if (x === 2) { est.etapa = 'loc'; diz('📎 Manda a *localização* de novo, no lugar certo.'); return; }
        diz('Responda ' + n(1) + 'ou ' + n(2).trim()); return;
      case 'tipo':
        if (x === 1) { e.apto = null; est.etapa = 'ref'; diz(msgRef()); return; }
        if (x === 2) { est.etapa = 'bloco'; diz('🏢 Tem *bloco*? Escreva o bloco ou responda 0️⃣ se não tiver.'); return; }
        diz(msgTipo()); return;
      case 'bloco':
        if (!t) return; e.bloco = t === '0' ? null : t.slice(0, 20); est.etapa = 'apto'; diz('🚪 Qual o número do *apartamento*?'); return;
      case 'apto':
        if (!t) return; e.apto = t.slice(0, 20); est.etapa = 'ref'; diz(msgRef()); return;
      case 'ref':
        if (!t) { diz(msgRef()); return; }
        e.compl = [e.bloco ? 'Bloco ' + e.bloco : '', e.apto ? 'Apto ' + e.apto : '', t === '0' ? '' : t.slice(0, 100)].filter(Boolean).join(', ') || null;
        est.etapa = 'cidade'; diz(msgCidade(e)); return;
      case 'cidade':
        if (x === 1) return proximoLado(est, diz);
        if (x === 2) { est.etapa = 'cidade_txt'; diz('🏙️ Qual a *cidade*?'); return; }
        diz(msgCidade(e)); return;
      case 'cidade_txt':
        if (!t) return; e.cidade = t.slice(0, 40); est.aceitouDesloc = false;
        // Endereço digitado: procura de novo na cidade certa (a localização já tem o ponto certo)
        if (!e.porLoc && !(await achar(e))) { est.etapa = 'loc'; diz('😕 Não achei esse endereço em *' + e.cidade + '*. Manda a *localização* 📎 do lugar.'); return; }
        return proximoLado(est, diz);
      case 'quando':
        if (x === 1) {
          if (!(await abertoEm(Date.now()))) { diz('😕 O Flash Drop está fechado agora. Escolha ' + n(2).trim() + ' pra marcar um horário.'); return; }
          est.quando = null; return irResumo(est, diz);
        }
        if (x === 2) { est.etapa = 'hora'; diz('⏰ Pra que *horário*? Escreva só a hora (ex: *14:30*)'); return; }
        diz('🕒 Quando você quer a entrega?\n' + n(1) + 'Agora\n' + n(2) + 'Em outro horário'); return;
      case 'hora': {
        const m = t.match(/^(\d{1,2})(?:\s*[:hH.]\s*(\d{2}))?\s*(?:h|hs|horas)?$/);
        const hh = m ? parseInt(m[1], 10) : -1, mm = m && m[2] ? parseInt(m[2], 10) : 0;
        if (!m || hh > 23 || mm > 59) { diz('⏰ Escreva só a hora, ex: *14:30*'); return; }
        const h = brAgora(); let ms = Date.UTC(h.getUTCFullYear(), h.getUTCMonth(), h.getUTCDate(), hh + 3, mm);
        if (ms < Date.now() + 10 * 60000) ms += 86400000; // já passou hoje: amanhã
        if (!(await abertoEm(ms))) { diz('😕 Nesse horário (' + fmtDia(ms) + ' às ' + fmtHora(ms) + ') o Flash Drop está fechado. Escolha outro horário.'); return; }
        est.quando = { hora: ms, lancar: ms }; est.etapa = 'antes';
        diz('📅 Entrega *' + fmtDia(ms) + ' às ' + fmtHora(ms) + '* ✅\n\n⏰ Sua entrega vai pro sistema às *' + fmtHora(ms) + '*.\nO motoboy pode levar de *10 a 20 minutos* pra chegar na coleta.\nQuer que ela vá alguns minutos antes?\n' +
          n(1) + 'Não, às ' + fmtHora(ms) + '\n' + n(2) + '15 min antes (' + fmtHora(ms - 15 * 60000) + ')\n' + n(3) + '30 min antes (' + fmtHora(ms - 30 * 60000) + ')');
        return;
      }
      case 'antes': {
        const menos = x === 1 ? 0 : x === 2 ? 15 : x === 3 ? 30 : null;
        if (menos === null) { diz('Responda ' + n(1) + ', ' + n(2) + 'ou ' + n(3).trim()); return; }
        est.quando.lancar = Math.max(Date.now(), est.quando.hora - menos * 60000);
        return irResumo(est, diz);
      }
      case 'desloc':
        if (x === 1) { est.etapa = 'desloc_valor'; diz('🛵 Com o deslocamento, a entrega fica no total *' + reais(est.teleDesloc) + '*.\n\n' + n(1) + 'Aceitar\n' + n(2) + 'Não, obrigado'); return; }
        if (x === 2) { diz('Tudo bem! Quando precisar é só mandar um *oi* 😉'); est.etapa = 'fim'; est.modo = null; return; }
        diz('Responda ' + n(1) + 'pra ver o valor ou ' + n(2) + 'pra desistir.'); return;
      case 'desloc_valor':
        if (x === 1) { est.aceitouDesloc = true; return irResumo(est, diz); }
        if (x === 2) { diz('Tudo bem! Quando precisar é só mandar um *oi* 😉'); est.etapa = 'fim'; est.modo = null; return; }
        diz('Responda ' + n(1) + 'pra aceitar ou ' + n(2) + 'pra desistir.'); return;
      case 'resumo':
        if (x === 1) return gerarPix(est, tel, diz);
        if (x === 2) { est.etapa = 'corrigir'; diz('✏️ O que você quer corrigir?\n' + n(1) + 'Coleta\n' + n(2) + 'Entrega\n' + n(3) + 'Horário\n' + n(0) + 'Voltar ao resumo'); return; }
        diz('Responda ' + n(1) + 'pra confirmar ou ' + n(2) + 'pra corrigir.'); return;
      case 'corrigir':
        if (x === 0) return irResumo(est, diz);
        if (x === 1 || x === 2) { est.lado = x === 1 ? 'col' : 'ent'; est[est.lado] = { cidade: CIDADE }; est.voltarResumo = true; est.aceitouDesloc = false; est.etapa = 'nome'; diz(x === 1 ? '📤 Qual o *nome* de quem vai entregar o pacote pro motoboy?' : '📥 Quem vai *receber*? Qual o *nome*?'); return; }
        if (x === 3) { est.etapa = 'quando'; diz('🕒 Quando você quer a entrega?\n' + n(1) + 'Agora\n' + n(2) + 'Em outro horário'); return; }
        diz('✏️ O que você quer corrigir?\n' + n(1) + 'Coleta\n' + n(2) + 'Entrega\n' + n(3) + 'Horário\n' + n(0) + 'Voltar ao resumo'); return;
      case 'pix':
        diz('⏳ Estou aguardando o pagamento do Pix. Assim que cair, eu te aviso aqui! (pra desistir, envie *CANCELAR*)'); return;
      default:
        diz(inicio(est)); return;
    }
  }
  function pino(est, diz) {
    const e = L(est); est.etapa = 'pino';
    diz('📍 É aqui que o motoboy vai *' + ond(est) + '*?\n' + n(1) + 'Sim\n' + n(2) + 'Não, vou mandar a localização', { loc: { lat: e.lat, lng: e.lng, nome: (e.rua + (e.numero ? ', ' + e.numero : '')).slice(0, 80) } });
  }
  async function usarLoc(est, msg, diz) {
    const e = L(est); e.lat = parseFloat(msg.lat); e.lng = parseFloat(msg.lng); e.porLoc = true;
    const rv = g().reverso ? await g().reverso(e.lat, e.lng) : {};
    if (rv.rua) e.rua = rv.rua; if (rv.bairro) e.bairro = rv.bairro; if (rv.cidade) e.cidade = rv.cidade; if (rv.numero && !e.numero) e.numero = rv.numero;
    if (!e.rua) { est.etapa = 'rua_loc'; diz('📍 Localização recebida! Qual o nome da *rua*?'); return; }
    est.etapa = 'loc_conf';
    diz('📍 Localização recebida! Ela bate na *' + e.rua + '*' + (e.bairro ? ', bairro *' + e.bairro + '*' : '') + '.\n\n_Às vezes o mapa mostra outro nome de bairro. O importante é a rua estar certa._ 😉\n\nEstá certo?\n' + n(1) + 'Sim\n' + n(2) + 'Não, vou mandar de novo');
  }

  // ---------- depois do Pix: confere pagamento, cria o pedido pela loja 001, avisa quem pediu ----------
  async function avisar(tel, texto) {
    const url = process.env.BOT_URL; if (!url) return;
    try { await axios.post(url + '/api/send-message', { phone: tel, message: texto, robo: true }, { headers: { 'x-bot-secret': process.env.BOT_SECRET || '' }, timeout: 30000 }); }
    catch (e) { console.error('[ROBO_ENTREGA] aviso ' + tel + ':', e.message); }
  }
  async function criarPedido(row) {
    const d = row.dados || {}; const col = d.col || {}, ent = d.ent || {};
    const lj = (await pool.query('SELECT * FROM users WHERE id=$1', [d.loja_id])).rows[0];
    if (!lj) throw new Error('loja 001 sumiu');
    const s = (await pool.query('SELECT commission, commission_type, commission_min FROM settings WHERE id=1')).rows[0] || {};
    const tele = r2(row.valor), ped = r2(d.pedagio || 0), tabela = r2(tele - ped);
    const commRaw = parseFloat(s.commission) || 0;
    // Pedágio vai inteiro pro motoboy: a comissão é só sobre a parte da tabela
    const comm = r2(s.commission_type === 'percentual' ? Math.max(tabela * commRaw / 100, parseFloat(s.commission_min) || 0) : commRaw);
    const lancar = d.quando && d.quando.lancar > Date.now() ? d.quando.lancar : Date.now();
    const corpo = {
      loja_user: lj.username, loja_name: lj.name,
      endereco_coleta: [col.rua, col.numero, col.bairro, col.cidade].filter(Boolean).join(', '), bairro_coleta: col.bairro || null,
      complemento_coleta: col.compl || null,
      obs_coleta: '📦 Entrega pedida pelo WhatsApp do Flash Drop | Coletar com: ' + col.nome + ' – ' + telTxt(col.tel) +
        (d.desloc ? ' | 🛵 Inclui deslocamento de ' + String(d.desloc).replace('.', ',') + ' km (Centro de Caxias -> coleta)' : '') +
        (ped > 0 ? ' | 🚧 Pedágio: ' + reais(ped) + ' (já na tele, é do motoboy)' : '') +
        (!ehCaxias(col.cidade) || !ehCaxias(ent.cidade) ? ' | 🛣️ ' + (col.cidade || CIDADE) + ' -> ' + (ent.cidade || CIDADE) : ''),
      endereco_entrega: [ent.rua, ent.numero, ent.bairro, ent.cidade].filter(Boolean).join(', '), bairro_destino: ent.bairro || null,
      complemento_entrega: ent.compl || null, obs_entrega_loja: null,
      // telefone_coleta: quem entrega o pacote recebe 'motoboy a caminho' e 'motoboy chegou na coleta' (igual entrega avulsa)
      telefone_coleta: col.tel,
      nome_cliente: ent.nome, telefone_cliente: ent.tel, cod_pedido: 'WA-' + row.id,
      cobrar_cliente: 'nao', valor_pedido: 0, tipo_pagamento: 'pix', valor_total: tele, valor_motoboy: r2(tele - comm), comissao: comm,
      distancia: r2((d.km || 0) + (d.desloc || 0)), previsao: '', plataforma: 'telegram', launch_at: lancar,
      coleta_lat: col.lat, coleta_lng: col.lng, entrega_lat: ent.lat, entrega_lng: ent.lng
    };
    const r = await axios.post(urlInterna + '/orders', corpo, { timeout: 30000, validateStatus: () => true });
    if (r.status >= 300 || !r.data || !r.data.id) throw new Error('POST /orders: ' + ((r.data && r.data.error) || r.status));
    // Igual ao "Novo pedido" da loja: sai do 'novo' (que espera a loja aceitar e cancela sozinho) direto pro preparo,
    // lançando agora ou no horário marcado
    const pr = await axios.put(urlInterna + '/orders/' + r.data.id, { status: 'em_preparo', launch_at: lancar }, { headers: { 'x-robo-admin': '1' }, timeout: 30000, validateStatus: () => true });
    if (pr.status >= 300) console.error('[ROBO_ENTREGA] em_preparo #' + r.data.id + ':', pr.status, pr.data && pr.data.error);
    if (d.desloc || ped) await pool.query('UPDATE orders SET deslocamento_km=$2, pedagio=$3 WHERE id=$1', [r.data.id, d.desloc || null, ped || null]).catch(() => {});
    // Igual ao "Novo pedido" da loja: a tele sai do saldo da loja 001 (que acabou de receber o Pix)
    await pool.query('UPDATE users SET credit = COALESCE(credit,0) - $1 WHERE id=$2', [tele, lj.id]);
    try { await pool.query('INSERT INTO loja_wallet_events (loja_id, tipo, valor, descricao, order_id) VALUES ($1,$2,$3,$4,$5)', [lj.id, 'debito_pedido', tele, 'Débito pedido #' + r.data.id + ' (robô WhatsApp)', r.data.id]); } catch (e) {}
    return { id: r.data.id, lancar };
  }
  let rodando = false;
  async function verificar() {
    if (rodando) return; rodando = true;
    try {
      await pronto;
      const rs = (await pool.query("SELECT * FROM robo_admin_entregas WHERE status='aguardando_pix' ORDER BY id LIMIT 20")).rows;
      for (const row of rs) {
        try { await axios.get(urlInterna + '/mercadopago/status/' + row.payment_id, { timeout: 20000, validateStatus: () => true }); } catch (e) {}
        const rec = (await pool.query('SELECT status FROM mp_recargas WHERE payment_id=$1 ORDER BY id LIMIT 1', [row.payment_id])).rows[0];
        if (rec && rec.status === 'aprovado') {
          const tr = await pool.query("UPDATE robo_admin_entregas SET status='criando', atualizado_em=NOW() WHERE id=$1 AND status='aguardando_pix' RETURNING *", [row.id]);
          if (!tr.rows.length) continue;
          try {
            const p = await criarPedido(tr.rows[0]);
            await pool.query("UPDATE robo_admin_entregas SET status='criado', pedido_id=$2, lancar=$3, atualizado_em=NOW() WHERE id=$1", [row.id, p.id, p.lancar]);
            await pool.query("UPDATE robo_admin_sessao SET estado='{\"etapa\":\"fim\"}'::jsonb, atualizado_em=$2 WHERE telefone=$1", [row.telefone, Date.now()]).catch(() => {});
            const ag = p.lancar > Date.now() + 60000;
            await avisar(row.telefone, '✅ *Pagamento recebido!*\n📦 Sua entrega *#' + p.id + '* ' + (ag ? 'está agendada: vai pro sistema ' + fmtDia(p.lancar) + ' às ' + fmtHora(p.lancar) + '.' : 'já foi pros motoboys! 🛵') + '\n\nVou te avisando por aqui quando for coletada e entregue.');
            console.log('[ROBO_ENTREGA] pedido #' + p.id + ' criado (entrega ' + row.id + ')');
          } catch (e) {
            console.error('[ROBO_ENTREGA] criar pedido (entrega ' + row.id + '):', e.message);
            await pool.query("UPDATE robo_admin_entregas SET status='erro', atualizado_em=NOW() WHERE id=$1", [row.id]);
            await avisar(row.telefone, '✅ Pagamento recebido! Mas tive um problema pra lançar a entrega 😕 O atendente já vai falar com você.');
          }
          continue;
        }
        const idadeMin = (Date.now() - new Date(row.criado_em).getTime()) / 60000;
        if (idadeMin > PIX_MIN + 0.5) {
          const up = await pool.query("UPDATE robo_admin_entregas SET status='expirado', atualizado_em=NOW() WHERE id=$1 AND status='aguardando_pix' RETURNING id", [row.id]);
          if (up.rows.length) {
            await pool.query("UPDATE robo_admin_sessao SET estado='{\"etapa\":\"fim\"}'::jsonb, atualizado_em=$2 WHERE telefone=$1", [row.telefone, Date.now()]).catch(() => {});
            await avisar(row.telefone, '⏰ O Pix venceu (passaram os ' + PIX_MIN + ' minutos) e o pedido foi cancelado. Se ainda quiser a entrega, é só mandar *oi* de novo 😉');
          }
        }
      }
      // Conferência (primeiros 5 min depois de criado): não pode ficar travado no "Novo pedido" (esperando a loja aceitar)
      // e o horário de chamar o motoboy tem que ser o que o cliente escolheu. Se estiver errado, o robô arruma.
      try {
      const cf = (await pool.query("SELECT e.id, e.pedido_id, e.lancar, o.status, o.launch_at FROM robo_admin_entregas e JOIN orders o ON o.id=e.pedido_id WHERE e.status='criado' AND e.lancar IS NOT NULL AND NOT COALESCE(o.robo_manual,false) AND e.atualizado_em > NOW() - INTERVAL '5 minutes'")).rows;
      for (const c of cf) {
        const quer = Math.max(Date.now(), parseInt(c.lancar, 10) || 0), tem = parseInt(c.launch_at, 10) || 0;
        const travado = c.status === 'novo';
        const horaErrada = c.status === 'em_preparo' && Math.abs(tem - (parseInt(c.lancar, 10) || 0)) > 90000 && (parseInt(c.lancar, 10) || 0) > Date.now();
        if (!travado && !horaErrada) continue;
        console.log('[ROBO_ENTREGA] conferência pedido #' + c.pedido_id + ': ' + (travado ? 'travado no Novo pedido' : 'horário errado') + ' -> arrumando');
        await axios.put(urlInterna + '/orders/' + c.pedido_id, travado ? { status: 'em_preparo', launch_at: quer } : { launch_at: quer }, { headers: { 'x-robo-admin': '1' }, timeout: 30000, validateStatus: () => true }).catch((e) => console.error('[ROBO_ENTREGA] conferência:', e.message));
      }
      } catch (e) { console.error('[ROBO_ENTREGA] conferência:', e.message); }
      // Avisos pra quem pediu: coletado e entregue
      const ps = (await pool.query("SELECT e.id, e.telefone, e.ultimo_status, o.id AS pedido, o.status FROM robo_admin_entregas e JOIN orders o ON o.id=e.pedido_id WHERE e.status='criado' AND e.criado_em > NOW() - INTERVAL '2 days'")).rows;
      for (const p of ps) {
        if (p.status === p.ultimo_status) continue;
        await pool.query('UPDATE robo_admin_entregas SET ultimo_status=$2 WHERE id=$1', [p.id, p.status]);
        if (p.status === 'coletado' || p.status === 'em_rota') await avisar(p.telefone, '📦 Sua entrega *#' + p.pedido + '* foi *coletada* e está a caminho! 🛵');
        else if (p.status === 'entregue') { await avisar(p.telefone, '🎉 Sua entrega *#' + p.pedido + '* foi *entregue*! Obrigado por usar o Flash Drop ⚡'); await pool.query("UPDATE robo_admin_entregas SET status='concluido' WHERE id=$1", [p.id]); }
        else if (p.status === 'cancelado') {
          // Cancelado na mão (admin/loja): alguma coisa aconteceu -> avisa o cliente e deixa o caso pro atendente (Pix pago)
          console.log('[ROBO_ENTREGA] pedido #' + p.pedido + ' CANCELADO manualmente — cliente pagou Pix, resolver com ele');
          await avisar(p.telefone, '❌ A entrega *#' + p.pedido + '* foi cancelada. O atendente vai falar com você.');
          await pool.query("UPDATE robo_admin_entregas SET status='cancelado_manual' WHERE id=$1", [p.id]);
          await pool.query('UPDATE robo_admin_sessao SET pausado_ate=$2 WHERE telefone=$1', [p.telefone, Date.now() + 2 * 3600000]).catch(() => {});
        }
      }
    } catch (e) { console.error('[ROBO_ENTREGA] verificar:', e.message); }
    finally { rodando = false; }
  }
  if (process.env.FD_TEST !== '1') setInterval(verificar, 20000);

  return { inicio, passo, verificar, pronto, loja001, criarPedido, avisar };
};
