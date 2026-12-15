'use strict';
// ===== MODO ADMINISTRADOR NO WHATSAPP DO SISTEMA =====
// Os números de administrador (nome + celular) ficam no painel admin, no cartão do robô do sistema.
// - Quem é administrador vê no menu do robô a opção "🔐 Modo administrador" (ou manda "adm" a qualquer hora).
// - Lá dentro: saques pendentes (com o Pix copia e cola já com o valor; "Paguei" aprova e desconta o saldo, igual
//   ao painel) e cadastros pendentes (aprovar / recusar).
// - Saque novo e cadastro novo chegam sozinhos nos números dos administradores.
// - Saque sem marcar: lembrete a cada 30 min (todos os pendentes juntos), no máximo 4 lembretes por saque.
// - Quando um administrador (ou o painel) resolve algo, os outros recebem o aviso "Fulano fez tal coisa".
// Funciona mesmo com o robô atendente desligado ou fora do horário dele (é coisa do admin, não do cliente).
const pix = require('./cobranca_pix');

module.exports = function instalarAdminWpp(ctx) {
  const { app, pool, axios, adminDe } = ctx;
  const porta = ctx.porta;
  const urlInterna = () => 'http://127.0.0.1:' + porta;
  const LEMBRETE_MS = 30 * 60000, MAX_LEMBRETES = 4, MAX_ADMINS = 10;
  const NUM = ['0️⃣', '1️⃣', '2️⃣', '3️⃣', '4️⃣', '5️⃣', '6️⃣', '7️⃣', '8️⃣', '9️⃣'];
  const n = (i) => (NUM[i] || i + '.') + ' ';
  const fim8 = (t) => String(t || '').replace(/\D/g, '').slice(-8);
  const reais = (v) => 'R$ ' + (Math.round((parseFloat(v) || 0) * 100) / 100).toFixed(2).replace('.', ',');
  const hora = (d) => { try { return new Date(d).toLocaleString('pt-BR', { timeZone: 'America/Sao_Paulo', day: '2-digit', month: '2-digit', hour: '2-digit', minute: '2-digit' }).replace(',', ' às'); } catch (e) { return ''; } };
  const limpo = (s) => String(s == null ? '' : s).replace(/[*_~`]/g, '').trim();

  const pronto = (async () => {
    const qs = [
      "ALTER TABLE settings ADD COLUMN IF NOT EXISTS robo_admin_admins JSONB DEFAULT '[]'::jsonb",
      'CREATE TABLE IF NOT EXISTS adm_wpp_lembrete (saque_id INT PRIMARY KEY, enviados INT DEFAULT 0, ultimo BIGINT DEFAULT 0)',
      'CREATE TABLE IF NOT EXISTS adm_wpp_sessao (telefone VARCHAR(20) PRIMARY KEY, estado JSONB DEFAULT \'{}\'::jsonb, atualizado_em BIGINT DEFAULT 0)'
    ];
    for (const q of qs) { try { await pool.query(q); } catch (e) { console.error('[ADM_WPP] tabela:', e.message); } }
  })();

  // ---------- administradores ----------
  function limparAdmins(lista) {
    const out = [], vistos = new Set();
    for (const a of Array.isArray(lista) ? lista : []) {
      const nome = limpo(a && a.nome).slice(0, 40);
      let tel = String((a && a.telefone) || '').replace(/\D/g, '');
      if (tel.startsWith('55') && tel.length > 11) tel = tel.slice(2);
      if (!nome || tel.length < 10 || tel.length > 11 || vistos.has(fim8(tel))) continue;
      vistos.add(fim8(tel)); out.push({ nome, telefone: tel });
      if (out.length >= MAX_ADMINS) break;
    }
    return out;
  }
  async function admins() {
    await pronto;
    try { const r = await pool.query('SELECT robo_admin_admins FROM settings WHERE id=1'); return limparAdmins((r.rows[0] || {}).robo_admin_admins); }
    catch (e) { return []; }
  }
  async function adminDoTel(tel) { const k = fim8(tel); if (k.length < 8) return null; return (await admins()).find((a) => fim8(a.telefone) === k) || null; }

  // ---------- envio pelo robô do sistema ----------
  // robo:true -> o robô do WhatsApp não trata como "aviso automático" (senão ignoraria a resposta do admin por 1h)
  async function enviar(tel, textos) {
    const url = process.env.BOT_URL; if (!url) return false;
    for (const t of [].concat(textos)) {
      if (!t) continue;
      try { await axios.post(url + '/api/send-message', { phone: tel, message: t, robo: true }, { headers: { 'x-bot-secret': process.env.BOT_SECRET || '' }, timeout: 60000 }); }
      catch (e) { console.error('[ADM_WPP] envio ' + tel + ':', e.message); return false; }
    }
    return true;
  }
  // Conversa de admin guardada à parte (não mistura com a conversa normal do robô atendente)
  async function lerSessao(tel) { await pronto; const r = await pool.query('SELECT estado, atualizado_em FROM adm_wpp_sessao WHERE telefone=$1', [fim8(tel)]); return r.rows[0] || null; }
  async function salvarSessao(tel, est) {
    await pool.query('INSERT INTO adm_wpp_sessao (telefone, estado, atualizado_em) VALUES ($1,$2,$3) ON CONFLICT (telefone) DO UPDATE SET estado=EXCLUDED.estado, atualizado_em=EXCLUDED.atualizado_em',
      [fim8(tel), JSON.stringify(est || {}), Date.now()]);
  }

  // ---------- chave Pix -> copia e cola ----------
  // A chave vem do jeito que a pessoa digitou: descobre o tipo (e-mail, aleatória, CNPJ, CPF ou celular)
  function chaveDe(raw) {
    const s = String(raw || '').trim(); if (!s) return null;
    const tenta = (tipo, v) => { try { return pix.normalizarChave(tipo, v); } catch (e) { return null; } };
    if (s.indexOf('@') > 0) return tenta('email', s);
    if (/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(s)) return tenta('aleatoria', s);
    const d = s.replace(/\D/g, '');
    if (/[a-z]/i.test(s.replace(/^\+/, ''))) return null;
    if (d.length === 14) return tenta('cnpj', d);
    if (/^\+/.test(s) || (d.length >= 12 && d.startsWith('55'))) return tenta('celular', d.startsWith('55') ? d.slice(2) : d);
    if (d.length === 11 && pix.cpfValido && pix.cpfValido(d) && !/[()]/.test(s)) return tenta('cpf', d);
    if (d.length === 10 || d.length === 11) return tenta('celular', d);
    return null;
  }
  function copiaCola(w) {
    const chave = chaveDe(w.pix_key); if (!chave) return null;
    try { return pix.gerarPixCopiaCola({ chave, nome: w.loja_name || w.motoboy_name || 'FLASH DROP', cidade: 'CAXIAS DO SUL', valor: w.valor, txid: 'SAQUE' + w.id }); }
    catch (e) { return null; }
  }

  // ---------- textos ----------
  async function codigoDe(id) { if (!id) return ''; try { const r = await pool.query('SELECT custom_id FROM users WHERE id=$1', [id]); return (r.rows[0] || {}).custom_id || ''; } catch (e) { return ''; } }
  async function quemSaque(w) {
    const cod = await codigoDe(w.loja_id || w.motoboy_id);
    return (w.loja_id ? '🏪 Loja ' : '🏍️ Motoboy ') + '*' + limpo(w.loja_name || w.motoboy_name || '?') + '*' + (cod ? ' (' + cod + ')' : '');
  }
  async function textosSaque(w, titulo, maisDepois) {
    const cc = copiaCola(w);
    const out = [(titulo || '💸 *Saque pendente*') + ' #' + w.id + '\n\n' + (await quemSaque(w)) + '\n💰 Valor: *' + reais(w.valor) + '*\n🔑 Chave Pix: ' + limpo(w.pix_key) +
      (w.created_at ? '\n🕒 Pedido em ' + hora(w.created_at) : '') +
      (cc ? '\n\n👇 Pix copia e cola *já com o valor* na próxima mensagem. É só copiar e colar no app do banco.' : '\n\n⚠️ Não consegui montar o copia e cola dessa chave. Copie a chave acima e digite o valor no banco.')];
    if (cc) out.push(cc);
    out.push('Depois de pagar:\n' + n(1) + '✅ Paguei\n' + n(2) + '❌ Recusar' + (maisDepois ? '\n' + n(3) + '⏭️ Ver o próximo saque' : '') + '\n' + n(0) + 'Voltar');
    return out;
  }
  const ROTULO = { loja: '🏪 Loja', motoboy: '🏍️ Motoboy' };
  // endereço do cadastro vem guardado como JSON ({"rua","num","comp","bairro","cidade"}); mostra igual ao painel
  function enderecoBonito(a) {
    if (!a) return '';
    let o = a;
    if (typeof a === 'string') { const t = a.trim(); if (t[0] !== '{') return a; try { o = JSON.parse(t); } catch (e) { return a; } }
    if (!o || typeof o !== 'object') return String(a);
    const rua = [o.rua, o.num || o.numero].filter(Boolean).join(', ');
    const linha1 = [rua, o.comp || o.compl || o.complemento].filter(Boolean).join(' ');
    return [linha1, o.bairro, o.cidade].filter(Boolean).join(' — ');
  }
  function textoCadastro(u, titulo, maisDepois) {
    const l = (rot, v) => (v ? '\n' + rot + ': ' + limpo(v) : '');
    return (titulo || '📋 *Cadastro pendente*') + ' #' + u.id + '\n\n' + (ROTULO[u.role] || u.role) + ': *' + limpo(u.name) + '*' +
      l('👤 Usuário', u.username) + l('📱 Telefone', u.phone) + l('🪪 CPF', u.cpf) + l('📍 Endereço', enderecoBonito(u.address)) + l('🛵 Veículo', u.role === 'motoboy' ? u.vehicle : '') +
      (u.created_at ? '\n🕒 Cadastrado em ' + hora(u.created_at) : '') +
      '\n\n' + n(1) + '✅ Aprovar\n' + n(2) + '❌ Recusar' + (maisDepois ? '\n' + n(3) + '⏭️ Ver o próximo cadastro' : '') + '\n' + n(0) + 'Voltar';
  }
  async function saquesPendentes() { return (await pool.query("SELECT * FROM withdrawals WHERE status='pendente' ORDER BY created_at ASC, id ASC")).rows; }
  async function cadastrosPendentes() { return (await pool.query('SELECT id,username,role,name,address,phone,vehicle,cpf,created_at FROM users WHERE approved=false ORDER BY created_at ASC, id ASC')).rows; }
  async function menuAdm(adm) {
    const s = await saquesPendentes(), c = await cadastrosPendentes();
    return '🔐 *Modo administrador* — olá, ' + adm.nome + '!\n\n' + n(1) + '💸 Saques pendentes (' + s.length + ')\n' + n(2) + '📋 Cadastros pendentes (' + c.length + ')\n' + n(0) + 'Sair do modo administrador';
  }

  // ---------- aviso pros outros administradores ----------
  async function avisarOutros(exceto, texto) {
    const k = fim8(exceto);
    for (const a of await admins()) if (fim8(a.telefone) !== k) await enviar(a.telefone, texto);
  }

  // ---------- ações (iguais às do painel: usam as mesmas rotas) ----------
  const cab = (adm) => ({ headers: { 'x-adm-wpp': encodeURIComponent(adm.nome), 'x-adm-wpp-tel': fim8(adm.telefone), 'x-bot-secret': process.env.BOT_SECRET || '' }, timeout: 30000 });
  async function acaoSaque(adm, id, status) {
    const r = await axios.put(urlInterna() + '/withdrawals/' + id, { status, obs: status === 'aprovado' ? 'Pago manualmente por ' + adm.nome + ' (WhatsApp)' : 'Recusado por ' + adm.nome + ' (WhatsApp)' }, cab(adm)).catch((e) => e.response || { status: 500, data: {} });
    return r.status >= 200 && r.status < 300 ? null : ((r.data && r.data.error) || 'erro');
  }
  async function acaoCadastro(adm, id, aprovar) {
    const r = aprovar ? await axios.post(urlInterna() + '/users/' + id + '/approve', {}, cab(adm)).catch((e) => e.response || { status: 500, data: {} })
      : await axios.delete(urlInterna() + '/users/' + id, cab(adm)).catch((e) => e.response || { status: 500, data: {} });
    return r.status >= 200 && r.status < 300 ? null : ((r.data && r.data.error) || 'erro');
  }

  // ---------- conversa do modo administrador ----------
  // Devolve as respostas (array de textos). est = estado guardado (adm_wpp_sessao)
  const ABRIR = /^\s*\*?\s*(adm|admin|administrador|modo\s+adm(inistrador)?)\s*\*?\s*[.!]*\s*$/i;
  async function mostrarSaque(est, out, lista, titulo) {
    lista = lista || await saquesPendentes();
    if (!lista.length) { est.etapa = 'menu'; out.push('✅ Nenhum saque pendente.'); return; }
    const w = lista.find((x) => x.id === est.id) || lista[0];
    est.etapa = 'saque'; est.id = w.id;
    (await textosSaque(w, titulo, lista.length > 1)).forEach((t) => out.push(t));
  }
  async function mostrarCadastro(est, out, lista, titulo) {
    lista = lista || await cadastrosPendentes();
    if (!lista.length) { est.etapa = 'menu'; out.push('✅ Nenhum cadastro pendente.'); return; }
    const u = lista.find((x) => x.id === est.id) || lista[0];
    est.etapa = 'cadastro'; est.id = u.id;
    out.push(textoCadastro(u, titulo, lista.length > 1));
  }
  async function proximoDe(lista, idAtual) { const i = lista.findIndex((x) => x.id === idAtual); return lista.length ? lista[(i + 1) % lista.length] : null; }

  async function passo(est, txt, adm) {
    const out = [], x = /^\s*\d{1,2}\s*$/.test(txt) ? parseInt(txt, 10) : NaN;
    const volta = async () => { est.etapa = 'menu'; delete est.id; out.push(await menuAdm(adm)); };
    if (ABRIR.test(txt) || !est.etapa) { await volta(); return { out, est }; }
    const pediuVoltar = /^\s*\*?\s*voltar?\s*\*?\s*[.!]*\s*$/i.test(txt);
    switch (est.etapa) {
      case 'menu':
        if (x === 1) { await mostrarSaque(est, out); if (est.etapa === 'menu') out.push(await menuAdm(adm)); return { out, est }; }
        if (x === 2) { await mostrarCadastro(est, out); if (est.etapa === 'menu') out.push(await menuAdm(adm)); return { out, est }; }
        if (x === 0 || pediuVoltar) { out.push('👋 Saiu do modo administrador.'); return { out, est: null, sair: true }; }
        out.push('Não entendi 😅 Responda só com o *número* da opção.\n\n' + (await menuAdm(adm))); return { out, est };
      case 'saque': {
        const lista = await saquesPendentes(); const w = lista.find((s) => s.id === est.id);
        if (x === 0 || pediuVoltar) { await volta(); return { out, est }; }
        if (!w) { out.push('ℹ️ O saque #' + est.id + ' já foi resolvido.'); delete est.id; await mostrarSaque(est, out, lista); if (est.etapa === 'menu') out.push(await menuAdm(adm)); return { out, est }; }
        if (x === 1) {
          const erro = await acaoSaque(adm, w.id, 'aprovado');
          if (erro) { out.push('⚠️ Não consegui marcar o saque #' + w.id + ' como pago: ' + erro); return { out, est }; }
          out.push('✅ Saque #' + w.id + ' marcado como *pago* (' + reais(w.valor) + ' de ' + limpo(w.loja_name || w.motoboy_name) + '). O saldo já foi descontado.');
          const resto = await saquesPendentes(); delete est.id;
          if (resto.length) await mostrarSaque(est, out, resto, '💸 *Próximo saque pendente*'); else { est.etapa = 'menu'; out.push('🎉 Não tem mais saque pendente.\n\n' + (await menuAdm(adm))); }
          return { out, est };
        }
        if (x === 2) { est.etapa = 'saque_recusar'; out.push('❌ Recusar o saque #' + w.id + ' de *' + limpo(w.loja_name || w.motoboy_name) + '* (' + reais(w.valor) + ')? O saldo não é descontado.\n\n' + n(1) + 'Sim, recusar\n' + n(2) + 'Não'); return { out, est }; }
        if (x === 3 && lista.length > 1) { est.id = (await proximoDe(lista, w.id)).id; await mostrarSaque(est, out, lista); return { out, est }; }
        out.push('Responda só com o *número* da opção.'); await mostrarSaque(est, out, lista); return { out, est };
      }
      case 'saque_recusar': {
        const lista = await saquesPendentes(); const w = lista.find((s) => s.id === est.id);
        if (!w) { out.push('ℹ️ O saque #' + est.id + ' já foi resolvido.'); delete est.id; await mostrarSaque(est, out, lista); if (est.etapa === 'menu') out.push(await menuAdm(adm)); return { out, est }; }
        if (x === 1) {
          const erro = await acaoSaque(adm, w.id, 'recusado');
          if (erro) { out.push('⚠️ Não consegui recusar o saque #' + w.id + ': ' + erro); est.etapa = 'saque'; return { out, est }; }
          out.push('❌ Saque #' + w.id + ' recusado.'); delete est.id;
          const resto = await saquesPendentes();
          if (resto.length) await mostrarSaque(est, out, resto, '💸 *Próximo saque pendente*'); else { est.etapa = 'menu'; out.push(await menuAdm(adm)); }
          return { out, est };
        }
        await mostrarSaque(est, out, lista); return { out, est };
      }
      case 'cadastro': {
        const lista = await cadastrosPendentes(); const u = lista.find((c) => c.id === est.id);
        if (x === 0 || pediuVoltar) { await volta(); return { out, est }; }
        if (!u) { out.push('ℹ️ O cadastro #' + est.id + ' já foi resolvido.'); delete est.id; await mostrarCadastro(est, out, lista); if (est.etapa === 'menu') out.push(await menuAdm(adm)); return { out, est }; }
        if (x === 1) {
          const erro = await acaoCadastro(adm, u.id, true);
          if (erro) { out.push('⚠️ Não consegui aprovar o cadastro #' + u.id + ': ' + erro); return { out, est }; }
          out.push('✅ Cadastro de *' + limpo(u.name) + '* aprovado. Ele(a) já recebeu o login no WhatsApp.'); delete est.id;
          const resto = await cadastrosPendentes();
          if (resto.length) await mostrarCadastro(est, out, resto, '📋 *Próximo cadastro pendente*'); else { est.etapa = 'menu'; out.push(await menuAdm(adm)); }
          return { out, est };
        }
        if (x === 2) { est.etapa = 'cadastro_recusar'; out.push('❌ Recusar o cadastro de *' + limpo(u.name) + '*? Ele é *excluído* do sistema (igual ao painel).\n\n' + n(1) + 'Sim, recusar e excluir\n' + n(2) + 'Não'); return { out, est }; }
        if (x === 3 && lista.length > 1) { est.id = (await proximoDe(lista, u.id)).id; await mostrarCadastro(est, out, lista); return { out, est }; }
        out.push('Responda só com o *número* da opção.'); await mostrarCadastro(est, out, lista); return { out, est };
      }
      case 'cadastro_recusar': {
        const lista = await cadastrosPendentes(); const u = lista.find((c) => c.id === est.id);
        if (!u) { out.push('ℹ️ O cadastro #' + est.id + ' já foi resolvido.'); delete est.id; await mostrarCadastro(est, out, lista); if (est.etapa === 'menu') out.push(await menuAdm(adm)); return { out, est }; }
        if (x === 1) {
          const erro = await acaoCadastro(adm, u.id, false);
          if (erro) { out.push('⚠️ Não consegui recusar o cadastro #' + u.id + ': ' + erro); est.etapa = 'cadastro'; return { out, est }; }
          out.push('❌ Cadastro de *' + limpo(u.name) + '* recusado e excluído.'); delete est.id;
          const resto = await cadastrosPendentes();
          if (resto.length) await mostrarCadastro(est, out, resto, '📋 *Próximo cadastro pendente*'); else { est.etapa = 'menu'; out.push(await menuAdm(adm)); }
          return { out, est };
        }
        await mostrarCadastro(est, out, lista); return { out, est };
      }
      default: await volta(); return { out, est };
    }
  }

  // Chamado pelo robô atendente a cada mensagem de um número de administrador.
  // Devolve null se a mensagem não é do modo administrador (segue a conversa normal do robô).
  const SESSAO_MS = 2 * 3600000;
  async function mensagem(tel, txt, adm, abrirPeloMenu) {
    const s = await lerSessao(tel);
    let est = s && s.estado && (parseInt(s.atualizado_em, 10) || 0) > Date.now() - SESSAO_MS ? s.estado : null;
    if (!est || !est.etapa) { if (!abrirPeloMenu && !ABRIR.test(txt)) return null; est = {}; }
    if (abrirPeloMenu) est = {};
    const r = await passo(est, txt, adm);
    await salvarSessao(tel, r.sair ? {} : r.est);
    return r.out.map((t) => ({ texto: t }));
  }

  // ---------- avisos automáticos ----------
  // Põe todos os administradores na tela daquele saque/cadastro, pra responder 1 / 2 direto
  async function avisarTodos(tipo, item, textosDe) {
    for (const a of await admins()) {
      const t = await textosDe(a);
      if (await enviar(a.telefone, t)) await salvarSessao(a.telefone, { etapa: tipo, id: item.id });
    }
  }
  async function saqueNovo(w) {
    try {
      if (!w || !w.id || !(await admins()).length) return;
      await pool.query('INSERT INTO adm_wpp_lembrete (saque_id, enviados, ultimo) VALUES ($1,0,$2) ON CONFLICT (saque_id) DO NOTHING', [w.id, Date.now()]);
      const lista = await saquesPendentes();
      await avisarTodos('saque', w, () => textosSaque(w, '💸 *Novo pedido de saque!*', lista.length > 1));
    } catch (e) { console.error('[ADM_WPP] saque novo:', e.message); }
  }
  async function cadastroNovo(id) {
    try {
      if (!(await admins()).length) return;
      const u = (await pool.query('SELECT id,username,role,name,address,phone,vehicle,cpf,created_at FROM users WHERE id=$1 AND approved=false', [id])).rows[0]; if (!u) return;
      const lista = await cadastrosPendentes();
      await avisarTodos('cadastro', u, () => [textoCadastro(u, '📋 *Cadastro novo!*', lista.length > 1)]);
    } catch (e) { console.error('[ADM_WPP] cadastro novo:', e.message); }
  }
  // Algo foi resolvido (pelo WhatsApp ou pelo painel): avisa os outros administradores
  function quemDe(req) {
    const nome = req && req.headers && req.headers['x-adm-wpp'];
    if (nome && req.headers['x-bot-secret'] === (process.env.BOT_SECRET || '') && process.env.BOT_SECRET) {
      try { return { nome: decodeURIComponent(nome), tel: String(req.headers['x-adm-wpp-tel'] || '') }; } catch (e) {}
    }
    return { nome: 'o painel', tel: '', painel: true };
  }
  async function feito(tipo, item, acao, quem) {
    try {
      if (!item || !(await admins()).length) return;
      const por = quem.painel ? 'pelo *painel*' : 'por *' + quem.nome + '*';
      let t;
      if (tipo === 'saque') {
        const alvo = limpo(item.loja_name || item.motoboy_name);
        t = (acao === 'aprovado' ? '✅ Saque #' + item.id + ' de *' + alvo + '* (' + reais(item.valor) + ') foi *pago* ' : '❌ Saque #' + item.id + ' de *' + alvo + '* (' + reais(item.valor) + ') foi *recusado* ') + por + '.';
        await pool.query('DELETE FROM adm_wpp_lembrete WHERE saque_id=$1', [item.id]).catch(() => {});
      } else {
        t = (acao === 'aprovado' ? '✅ Cadastro de *' + limpo(item.name) + '* (' + (ROTULO[item.role] || item.role) + ') foi *aprovado* ' : '❌ Cadastro de *' + limpo(item.name) + '* (' + (ROTULO[item.role] || item.role) + ') foi *recusado* ') + por + '.';
      }
      await avisarOutros(quem.tel, t);
    } catch (e) { console.error('[ADM_WPP] aviso feito:', e.message); }
  }

  // ---------- lembrete dos saques não pagos (a cada 30 min, no máx. 4 por saque) ----------
  async function lembrar() {
    await pronto; if (!(await admins()).length) return;
    const agora = Date.now();
    const lista = await saquesPendentes(); if (!lista.length) return;
    // saque pendente que ainda não tem registro (ex.: pedido antes de ter admin cadastrado) conta a partir de agora
    for (const w of lista) await pool.query('INSERT INTO adm_wpp_lembrete (saque_id, enviados, ultimo) VALUES ($1,0,$2) ON CONFLICT (saque_id) DO NOTHING', [w.id, agora]);
    const reg = (await pool.query('SELECT * FROM adm_wpp_lembrete WHERE saque_id = ANY($1)', [lista.map((w) => w.id)])).rows;
    const vence = reg.filter((r) => (parseInt(r.enviados, 10) || 0) < MAX_LEMBRETES && agora - (parseInt(r.ultimo, 10) || 0) >= LEMBRETE_MS);
    if (!vence.length) return;
    const ids = vence.map((r) => r.saque_id);
    await pool.query('UPDATE adm_wpp_lembrete SET enviados=enviados+1, ultimo=$1 WHERE saque_id = ANY($2)', [agora, ids]);
    const primeiro = lista.find((w) => ids.indexOf(w.id) !== -1);
    const resumo = '⏰ *Lembrete:* ' + (lista.length === 1 ? '1 saque esperando pagamento' : lista.length + ' saques esperando pagamento') + '\n\n' +
      (await Promise.all(lista.map(async (w) => '• #' + w.id + ' ' + limpo(w.loja_name || w.motoboy_name) + ' — ' + reais(w.valor)))).join('\n');
    await avisarTodos('saque', primeiro, async () => [resumo].concat(await textosSaque(primeiro, '💸 *Saque pendente*', lista.length > 1)));
  }
  if (process.env.FD_TEST !== '1') setInterval(() => { lembrar().catch((e) => console.error('[ADM_WPP] lembrete:', e.message)); }, 60 * 1000).unref();

  // O robô do WhatsApp fica acordado enquanto tiver saque pendente com lembrete pra mandar (pra o admin conseguir responder)
  async function precisaAcordado() {
    try {
      if (!(await admins()).length) return false;
      const r = await pool.query("SELECT 1 FROM withdrawals w LEFT JOIN adm_wpp_lembrete l ON l.saque_id=w.id WHERE w.status='pendente' AND COALESCE(l.enviados,0) < $1 LIMIT 1", [MAX_LEMBRETES]);
      if (r.rows.length) return true;
      const s = await pool.query("SELECT 1 FROM adm_wpp_sessao WHERE atualizado_em > $1 AND COALESCE(estado->>'etapa','') <> '' LIMIT 1", [Date.now() - 30 * 60000]);
      return s.rows.length > 0;
    } catch (e) { return false; }
  }

  // ---------- painel admin: lista de administradores ----------
  app.get('/admin/wpp-admins', async (req, res) => {
    if (adminDe(req).erro) return res.status(401).json({ error: 'Faça login de novo como admin.' });
    res.json({ admins: await admins(), max: MAX_ADMINS });
  });
  app.post('/admin/wpp-admins', async (req, res) => {
    if (adminDe(req).erro) return res.status(401).json({ error: 'Faça login de novo como admin.' });
    await pronto;
    const lista = (req.body || {}).admins;
    if (!Array.isArray(lista)) return res.status(400).json({ error: 'Lista inválida.' });
    for (const a of lista) {
      const tel = String((a && a.telefone) || '').replace(/\D/g, '').replace(/^55(?=\d{10,11}$)/, '');
      if (!limpo(a && a.nome)) return res.status(400).json({ error: 'Coloque o nome de cada administrador.' });
      if (tel.length < 10 || tel.length > 11) return res.status(400).json({ error: 'Celular inválido: ' + limpo(a.telefone) + '. Use DDD + número, ex: (54) 99999-9999.' });
    }
    const limpos = limparAdmins(lista);
    await pool.query('UPDATE settings SET robo_admin_admins=$1 WHERE id=1', [JSON.stringify(limpos)]);
    res.json({ admins: limpos, max: MAX_ADMINS });
  });

  return { pronto, adminDoTel, mensagem, saqueNovo, cadastroNovo, feito, quemDe, lembrar, precisaAcordado, chaveDe, copiaCola, ABRIR };
};
