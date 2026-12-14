// Campanha "Compre e ganhe" (SO COM O ROBO ATENDENTE LIGADO): a loja escolhe quando vale (dias da
// semana, horario, periodo) e o premio (cupom pro proximo pedido ou cashback). Quando um pedido feito
// nessa janela e ENTREGUE, o robo da loja manda o premio no WhatsApp do cliente. Cupom do premio e
// pessoal (so aquele celular, uma vez). Validade do premio: no maximo 10 dias.
// So pedidos do cardapio ou do robo ganham (nunca o lancado na mao).
const VALIDADE_MAX = 10;
module.exports = function ({ app, pool, tokenDe, cupons, cashback, enviarAviso }) {
  const { roboLigado } = require('./robo_ligado')(pool);
  const ROBO_PAINEL = '🔒 A campanha "Compre e ganhe" só funciona com o Atendente no WhatsApp (robô) ligado. Ligue o robô na tela do 🤖 WhatsApp Bot.';
  async function criar() {
    const qs = [
      `CREATE TABLE IF NOT EXISTS campanhas_loja (id SERIAL PRIMARY KEY, loja_id INTEGER NOT NULL, nome VARCHAR(80),
        dias VARCHAR(20), hora_ini VARCHAR(5), hora_fim VARCHAR(5), data_ini DATE, data_fim DATE,
        premio VARCHAR(10) NOT NULL DEFAULT 'cupom', tipo VARCHAR(12) NOT NULL DEFAULT 'percentual', valor NUMERIC(10,2) NOT NULL,
        desconto_maximo NUMERIC(10,2), pedido_minimo NUMERIC(10,2) DEFAULT 0, validade_dias INTEGER DEFAULT 7,
        ativo BOOLEAN DEFAULT true, created_at TIMESTAMP DEFAULT NOW())`,
      `CREATE TABLE IF NOT EXISTS campanhas_premios (id SERIAL PRIMARY KEY, campanha_id INTEGER NOT NULL, loja_id INTEGER NOT NULL,
        order_id INTEGER NOT NULL UNIQUE, telefone VARCHAR(20), premio VARCHAR(10), codigo VARCHAR(30), valor NUMERIC(10,2),
        enviado BOOLEAN DEFAULT false, created_at TIMESTAMP DEFAULT NOW())`
    ];
    for (const q of qs) { try { await pool.query(q); } catch (e) { console.error('[CAMPANHA] banco:', e.message); } }
  }
  const pronto = criar();
  const r2 = (v) => Math.round((parseFloat(v) || 0) * 100) / 100;
  const reais = (v) => 'R$ ' + r2(v).toFixed(2).replace('.', ',');
  const hora = (h) => /^([01]\d|2[0-3]):[0-5]\d$/.test(String(h || '')) ? String(h) : null;
  const dataOk = (d) => /^\d{4}-\d{2}-\d{2}$/.test(String(d || '')) ? String(d) : null;
  const sp = (dt) => new Date(new Date(dt).getTime() - 3 * 3600000); // horario de Sao Paulo (campos UTC)
  const dataTxt = (dt) => { const d = sp(dt); return String(d.getUTCDate()).padStart(2, '0') + '/' + String(d.getUTCMonth() + 1).padStart(2, '0'); };

  // O pedido (feito em 'quando') cai na janela da campanha?
  function naJanela(c, quando) {
    const d = sp(quando); const ymd = d.toISOString().slice(0, 10);
    const ini = c.data_ini ? new Date(c.data_ini).toISOString().slice(0, 10) : null, fim = c.data_fim ? new Date(c.data_fim).toISOString().slice(0, 10) : null;
    if (ini && ymd < ini) return false; if (fim && ymd > fim) return false;
    const dias = String(c.dias || '').split(',').filter((x) => x !== '').map(Number);
    if (dias.length && dias.indexOf(d.getUTCDay()) === -1) return false;
    if (c.hora_ini && c.hora_fim) {
      const m = d.getUTCHours() * 60 + d.getUTCMinutes();
      const [a1, a2] = c.hora_ini.split(':').map(Number), [b1, b2] = c.hora_fim.split(':').map(Number);
      const ia = a1 * 60 + a2, ib = b1 * 60 + b2;
      if (ia <= ib ? (m < ia || m >= ib) : (m < ia && m >= ib)) return false; // vira a meia-noite
    }
    return true;
  }
  function textoPremio(c) {
    const v = c.tipo === 'percentual' ? (r2(c.valor).toString().replace('.', ',') + '%' + (parseFloat(c.desconto_maximo) > 0 ? ' (até ' + reais(c.desconto_maximo) + ')' : '')) : reais(c.valor);
    return c.premio === 'cashback' ? v + ' de cashback' : 'cupom de ' + v + ' de desconto';
  }

  function dadosDe(b) {
    const premio = b.premio === 'cashback' ? 'cashback' : 'cupom';
    const tipo = b.tipo === 'valor' ? 'valor' : 'percentual';
    const valor = r2(b.valor);
    if (!(valor > 0)) return { erro: 'Coloque o valor do prêmio.' };
    if (tipo === 'percentual' && valor > 90) return { erro: 'O prêmio em % vai até 90%.' };
    const val = parseInt(b.validade_dias, 10);
    if (!(val >= 1 && val <= VALIDADE_MAX)) return { erro: 'A validade do prêmio vai de 1 a ' + VALIDADE_MAX + ' dias.' };
    const hi = hora(b.hora_ini), hf = hora(b.hora_fim);
    if ((hi && !hf) || (!hi && hf) || (hi && hi === hf)) return { erro: 'Coloque o horário de início e de fim (ou deixe os dois vazios pro dia todo).' };
    const dias = (Array.isArray(b.dias) ? b.dias : []).map((x) => parseInt(x, 10)).filter((x) => x >= 0 && x <= 6);
    const di = dataOk(b.data_ini), df = dataOk(b.data_fim);
    if (di && df && df < di) return { erro: 'A data final é antes da inicial.' };
    const dm = r2(b.desconto_maximo);
    return { nome: String(b.nome || '').trim().slice(0, 80) || null, dias: Array.from(new Set(dias)).sort().join(',') || null, hora_ini: hi, hora_fim: hf, data_ini: di, data_fim: df,
      premio, tipo, valor, desconto_maximo: tipo === 'percentual' && dm > 0 ? dm : null, pedido_minimo: premio === 'cupom' ? Math.max(0, r2(b.pedido_minimo)) : 0, validade_dias: val, ativo: b.ativo !== false };
  }
  const lojaDe = (req, res) => { const lj = tokenDe(req, 'loja'); if (!lj) { res.status(401).json({ error: 'Entre de novo na loja.' }); return null; } return lj; };
  const COLS = 'nome,dias,hora_ini,hora_fim,data_ini,data_fim,premio,tipo,valor,desconto_maximo,pedido_minimo,validade_dias,ativo';
  const vals = (d) => [d.nome, d.dias, d.hora_ini, d.hora_fim, d.data_ini, d.data_fim, d.premio, d.tipo, d.valor, d.desconto_maximo, d.pedido_minimo, d.validade_dias, d.ativo];

  app.get('/loja-campanhas', async (req, res) => {
    const lj = lojaDe(req, res); if (!lj) return;
    try {
      await pronto;
      const r = await pool.query(`SELECT c.*, (SELECT COUNT(*)::int FROM campanhas_premios p WHERE p.campanha_id=c.id) AS premios,
          (SELECT COUNT(*)::int FROM cupons_loja k WHERE k.campanha_id=c.id AND k.usos > 0) AS cupons_usados
        FROM campanhas_loja c WHERE c.loja_id=$1 ORDER BY c.ativo DESC, c.created_at DESC`, [lj.id]);
      res.json({ robo_ligado: await roboLigado(lj.id), campanhas: r.rows });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });
  app.post('/loja-campanhas', async (req, res) => {
    const lj = lojaDe(req, res); if (!lj) return;
    if (!(await roboLigado(lj.id))) return res.status(403).json({ error: ROBO_PAINEL, robo_off: true });
    const d = dadosDe(req.body || {}); if (d.erro) return res.status(400).json({ error: d.erro });
    try { await pronto; const r = await pool.query('INSERT INTO campanhas_loja (loja_id,' + COLS + ') VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14) RETURNING *', [lj.id].concat(vals(d))); res.json(r.rows[0]); }
    catch (e) { res.status(500).json({ error: e.message }); }
  });
  app.put('/loja-campanhas/:id', async (req, res) => {
    const lj = lojaDe(req, res); if (!lj) return;
    const b = req.body || {};
    const soDesligar = Object.keys(b).length === 1 && b.ativo === false;
    if (!soDesligar && !(await roboLigado(lj.id))) return res.status(403).json({ error: ROBO_PAINEL, robo_off: true });
    try {
      await pronto;
      if (Object.keys(b).length === 1 && typeof b.ativo === 'boolean') {
        const r = await pool.query('UPDATE campanhas_loja SET ativo=$1 WHERE id=$2 AND loja_id=$3 RETURNING *', [b.ativo, req.params.id, lj.id]);
        return r.rows.length ? res.json(r.rows[0]) : res.status(404).json({ error: 'Campanha não encontrada.' });
      }
      const d = dadosDe(b); if (d.erro) return res.status(400).json({ error: d.erro });
      const set = COLS.split(',').map((c, i) => c + '=$' + (i + 1)).join(',');
      const r = await pool.query('UPDATE campanhas_loja SET ' + set + ' WHERE id=$14 AND loja_id=$15 RETURNING *', vals(d).concat([req.params.id, lj.id]));
      r.rows.length ? res.json(r.rows[0]) : res.status(404).json({ error: 'Campanha não encontrada.' });
    } catch (e) { res.status(500).json({ error: e.message }); }
  });
  app.delete('/loja-campanhas/:id', async (req, res) => {
    const lj = lojaDe(req, res); if (!lj) return;
    try { await pool.query('DELETE FROM campanhas_loja WHERE id=$1 AND loja_id=$2', [req.params.id, lj.id]); res.json({ ok: true }); }
    catch (e) { res.status(500).json({ error: e.message }); }
  });

  // Pedido ENTREGUE: confere as campanhas e manda o premio pelo robo
  async function premiar(order) {
    try {
      await pronto;
      if (!order || !order.id) return null;
      if (!(/^cardapio/.test(String(order.plataforma || '')) || order.so_cardapio)) return null; // so cardapio/robo
      const tel = String(order.telefone_cliente || '').replace(/\D/g, ''); if (tel.slice(-8).length < 8) return null;
      const l = (await pool.query("SELECT id, username, name, atend_ativo FROM users WHERE username=$1 AND role='loja'", [order.loja_user])).rows[0];
      if (!l || !l.atend_ativo) return null;
      const quando = order.created_at || new Date();
      const cs = (await pool.query('SELECT * FROM campanhas_loja WHERE loja_id=$1 AND ativo ORDER BY created_at DESC', [l.id])).rows;
      const c = cs.find((x) => naJanela(x, quando)); if (!c) return null;
      const ins = await pool.query('INSERT INTO campanhas_premios (campanha_id, loja_id, order_id, telefone, premio) VALUES ($1,$2,$3,$4,$5) ON CONFLICT (order_id) DO NOTHING RETURNING id',
        [c.id, l.id, order.id, tel, c.premio]);
      if (!ins.rows.length) return null; // ja premiado
      const ate = new Date(Date.now() + c.validade_dias * 86400000);
      const nome = String(order.nome_cliente || '').trim().split(/\s+/)[0];
      let texto, codigo = null, valor = null;
      if (c.premio === 'cupom') {
        const val = sp(ate).toISOString().slice(0, 10);
        codigo = await cupons.criarPessoal({ lojaId: l.id, prefixo: (l.username || 'CUPOM').slice(0, 5), tipo: c.tipo, valor: c.valor, desconto_maximo: c.desconto_maximo, pedido_minimo: c.pedido_minimo, validade: val, telefone: tel, campanhaId: c.id });
        texto = '🎁 Obrigado pela compra' + (nome ? ', ' + nome : '') + '!\nVocê ganhou um ' + textoPremio(c) + ' pro seu próximo pedido na *' + (l.name || 'loja') + '*' +
          (parseFloat(c.pedido_minimo) > 0 ? ' (pedidos a partir de ' + reais(c.pedido_minimo) + ')' : '') + '.\n\n🎟️ Seu cupom: *' + codigo + '*\nVale até ' + dataTxt(ate) + ', só pra você.\n\nUse no nosso cardápio ou peça por aqui 😉';
      } else {
        valor = c.tipo === 'percentual' ? r2((parseFloat(order.valor_pedido) || 0) * c.valor / 100) : r2(c.valor);
        if (c.tipo === 'percentual' && parseFloat(c.desconto_maximo) > 0) valor = Math.min(valor, r2(c.desconto_maximo));
        valor = await cashback.creditarExtra(l.id, tel, valor, c.validade_dias, order.id);
        if (!(valor > 0)) return null;
        texto = '🎁 Obrigado pela compra' + (nome ? ', ' + nome : '') + '!\nVocê ganhou *' + reais(valor) + ' de cashback* pra usar no seu próximo pedido na *' + (l.name || 'loja') + '*.\nVale até ' + dataTxt(ate) + ' 😉';
      }
      await pool.query('UPDATE campanhas_premios SET codigo=$2, valor=$3 WHERE order_id=$1', [order.id, codigo, valor]);
      const ok = enviarAviso ? await enviarAviso(l.id, tel, texto) : false;
      await pool.query('UPDATE campanhas_premios SET enviado=$2 WHERE order_id=$1', [order.id, !!ok]);
      return { campanha: c.id, premio: c.premio, codigo, valor, enviado: !!ok, texto };
    } catch (e) { console.error('[CAMPANHA] premiar:', e.message); return null; }
  }

  return { pronto, premiar, naJanela, VALIDADE_MAX };
};
