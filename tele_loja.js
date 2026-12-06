'use strict';
// ===== TABELA DE ENTREGA DA LOJA (entrega propria) =====
// A loja que entrega com o motoboy dela escolhe como cobrar:
//   'km'    -> arrancada + km x preco (com taxa minima; opcional: acima de X km, outro preco por km). Igual a do Flash Drop, sem chuva/noturna.
//   'faixa' -> faixas "ate X km = R$ Y"; acima da ultima faixa: km rodado x R$ (ex: 12 km x 2 = 24). Sem preco "acima": vale a ultima faixa.
// O km e sempre o da rota pelas ruas (nunca linha reta). Nao cobra retorno.
const r2 = (v) => Math.round((parseFloat(v) || 0) * 100) / 100;
const num = (v) => { const x = parseFloat(String(v === undefined || v === null ? '' : v).replace(',', '.')); return isFinite(x) ? x : NaN; };

function limparTabela(t) {
  t = t && typeof t === 'object' ? t : {};
  const k = t.km || {};
  const km = { arrancada: r2(Math.max(0, num(k.arrancada) || 0)), preco_km: r2(Math.max(0, num(k.preco_km) || 0)), minima: r2(Math.max(0, num(k.minima) || 0)),
    km_limite: r2(Math.max(0, num(k.km_limite) || 0)), preco_km_acima: r2(Math.max(0, num(k.preco_km_acima) || 0)) };
  const faixas = (Array.isArray(t.faixas) ? t.faixas : []).map((f) => ({ ate: Math.round(Math.max(0, num(f && f.ate) || 0) * 10) / 10, valor: r2(Math.max(0, num(f && f.valor) || 0)) }))
    .filter((f) => f.ate > 0 && f.valor > 0).sort((a, b) => a.ate - b.ate).slice(0, 30);
  return { km, faixas, acima_por_km: r2(Math.max(0, num(t.acima_por_km) || 0)) };
}

// Confere se da pra usar o modo (devolve a mensagem de erro, ou null)
function validar(modo, t) {
  if (modo === 'km') {
    if (!(t.km.preco_km > 0)) return 'Informe o preço por km.';
    if (t.km.arrancada + t.km.preco_km > 500 || t.km.minima > 500) return 'Valores muito altos. Confira a tabela.';
    if ((t.km.km_limite > 0) !== (t.km.preco_km_acima > 0)) return 'Pra cobrar diferente acima de um km, preencha os dois campos (km e preço).';
    return null;
  }
  if (modo === 'faixa') {
    if (!t.faixas.length) return 'Adicione pelo menos uma faixa (até quantos km e o valor).';
    if (t.faixas.some((f) => f.valor > 500) || t.acima_por_km > 100) return 'Valores muito altos. Confira a tabela.';
    return null;
  }
  return null;
}

// Valor da entrega pra esse km (null se a tabela nao serve)
function calcular(modo, t, km) {
  km = Math.max(0, parseFloat(km) || 0);
  if (modo === 'km') {
    const k = t.km; if (!(k.preco_km > 0)) return null;
    const p = (k.km_limite > 0 && k.preco_km_acima > 0 && km > k.km_limite) ? k.preco_km_acima : k.preco_km;
    return Math.ceil(Math.max(k.minima || 0, (k.arrancada || 0) + km * p));
  }
  if (modo === 'faixa') {
    if (!t.faixas.length) return null;
    const kmR = Math.round(km * 10) / 10; // 3,94 km = 3,9 (cai na faixa "ate 3,9")
    for (const f of t.faixas) if (kmR <= f.ate) return f.valor;
    if (t.acima_por_km > 0) return Math.ceil(km * t.acima_por_km);
    return t.faixas[t.faixas.length - 1].valor;
  }
  return null;
}

module.exports = { limparTabela, validar, calcular, MODOS: ['km', 'faixa'] };
