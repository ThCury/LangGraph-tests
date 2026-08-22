import type { Fluxo, Transicao } from "./flow";

/** Layout do grafo de estados em camadas.
 *
 * A ordem das etapas importa. As arestas de retorno são classificadas **antes** de
 * calcular profundidade: com elas dentro do cálculo, um ciclo faz a profundidade não
 * convergir. Depois a profundidade usa o caminho **mais longo** (não o mais curto), que é
 * o que garante que toda aresta para frente aponte para a direita.
 */

export const NO_L = 196;
export const NO_A = 76;
const GAP_COL = 84;
const GAP_LIN = 26;
const PAD = 20;
/** Faixa reservada acima do grafo para as arestas de retorno correrem sem cruzar nós. */
const FAIXA_RETORNO = 34;
const FAIXA_ALTURA = 16;

export interface EstadoPosicionado {
  id: string;
  x: number;
  y: number;
  camada: number;
  linha: number;
}

export interface Layout {
  posicoes: Map<string, EstadoPosicionado>;
  largura: number;
  altura: number;
  /** Índice de faixa de cada aresta de retorno, para não se sobreporem. */
  faixaDeRetorno: Map<string, number>;
}

export function calcularLayout(fluxo: Fluxo): Layout {
  const ids = fluxo.estados.map((estado) => estado.id);
  const indice = new Map(ids.map((id, i) => [id, i]));
  const paraFrente = fluxo.transicoes.filter((t) => t.tipo !== "retorno");

  const camada = profundidades(ids, paraFrente);
  alinharFinais(fluxo, camada);
  const linhas = ordenarDentroDaCamada(ids, paraFrente, camada, indice);

  const maxCamada = Math.max(0, ...camada.values());
  const maxLinha = Math.max(0, ...linhas.values());
  const faixaDeRetorno = distribuirFaixas(fluxo.transicoes, camada);
  const alturaFaixas = faixaDeRetorno.size ? FAIXA_RETORNO : 0;

  const posicoes = new Map<string, EstadoPosicionado>();
  for (const id of ids) {
    const c = camada.get(id) ?? 0;
    const l = linhas.get(id) ?? 0;
    posicoes.set(id, {
      id,
      camada: c,
      linha: l,
      x: PAD + c * (NO_L + GAP_COL),
      y: PAD + alturaFaixas + l * (NO_A + GAP_LIN),
    });
  }

  return {
    posicoes,
    largura: PAD * 2 + (maxCamada + 1) * NO_L + maxCamada * GAP_COL,
    altura: PAD * 2 + alturaFaixas + (maxLinha + 1) * NO_A + maxLinha * GAP_LIN,
    faixaDeRetorno,
  };
}

/** Profundidade por caminho mais longo, via Kahn sobre o grafo sem arestas de retorno. */
function profundidades(ids: string[], arestas: Transicao[]): Map<string, number> {
  const entradas = new Map<string, string[]>();
  const saidas = new Map<string, string[]>();
  const grau = new Map<string, number>();
  for (const id of ids) {
    entradas.set(id, []);
    saidas.set(id, []);
    grau.set(id, 0);
  }
  for (const aresta of arestas) {
    if (!entradas.has(aresta.para) || !saidas.has(aresta.de)) continue;
    if (aresta.de === aresta.para) continue;
    entradas.get(aresta.para)!.push(aresta.de);
    saidas.get(aresta.de)!.push(aresta.para);
    grau.set(aresta.para, (grau.get(aresta.para) ?? 0) + 1);
  }

  const profundidade = new Map<string, number>(ids.map((id) => [id, 0]));
  const fila = ids.filter((id) => (grau.get(id) ?? 0) === 0);
  const processados = new Set<string>();
  while (fila.length) {
    const atual = fila.shift()!;
    if (processados.has(atual)) continue;
    processados.add(atual);
    for (const destino of saidas.get(atual) ?? []) {
      profundidade.set(
        destino,
        Math.max(profundidade.get(destino) ?? 0, (profundidade.get(atual) ?? 0) + 1),
      );
      grau.set(destino, (grau.get(destino) ?? 1) - 1);
      if ((grau.get(destino) ?? 0) === 0) fila.push(destino);
    }
  }
  // Grafo inteiramente cíclico não esvazia a fila de Kahn: os nós restantes ficam na
  // profundidade que já tiverem, o que produz um desenho utilizável em vez de nenhum.
  return profundidade;
}

/** Empurra todo estado final para a última coluna, para os desfechos ficarem lado a lado. */
function alinharFinais(fluxo: Fluxo, camada: Map<string, number>): void {
  const finais = fluxo.estados.filter((estado) => estado.tipo === "final");
  if (!finais.length) return;
  const maior = Math.max(0, ...camada.values());
  for (const final of finais) camada.set(final.id, maior);
}

/** Ordem vertical por baricentro, com desempate estável pela ordem de declaração. */
function ordenarDentroDaCamada(
  ids: string[],
  arestas: Transicao[],
  camada: Map<string, number>,
  indice: Map<string, number>,
): Map<string, number> {
  const porCamada = new Map<number, string[]>();
  for (const id of ids) {
    const c = camada.get(id) ?? 0;
    porCamada.set(c, [...(porCamada.get(c) ?? []), id]);
  }
  for (const [, lista] of porCamada) {
    lista.sort((a, b) => (indice.get(a) ?? 0) - (indice.get(b) ?? 0));
  }

  const predecessores = new Map<string, string[]>();
  const sucessores = new Map<string, string[]>();
  for (const aresta of arestas) {
    predecessores.set(aresta.para, [...(predecessores.get(aresta.para) ?? []), aresta.de]);
    sucessores.set(aresta.de, [...(sucessores.get(aresta.de) ?? []), aresta.para]);
  }

  let posicao = new Map<string, number>();
  const recalcular = () => {
    posicao = new Map();
    for (const [, lista] of porCamada) {
      lista.forEach((id, i) => posicao.set(id, i));
    }
  };
  recalcular();

  const camadasOrdenadas = [...porCamada.keys()].sort((a, b) => a - b);
  // Duas varreduras bastam neste tamanho de grafo, e mais que isso não muda o resultado
  // de forma perceptível. Determinismo importa mais que otimalidade: o layout não pode
  // dançar a cada evento que chega.
  for (const sentido of [1, -1]) {
    const ordem = sentido === 1 ? camadasOrdenadas : [...camadasOrdenadas].reverse();
    for (const c of ordem) {
      const vizinhos = sentido === 1 ? predecessores : sucessores;
      const lista = porCamada.get(c)!;
      const baricentro = new Map<string, number>();
      for (const id of lista) {
        const referencias = (vizinhos.get(id) ?? [])
          .map((outro) => posicao.get(outro))
          .filter((valor): valor is number => valor !== undefined);
        baricentro.set(
          id,
          referencias.length
            ? referencias.reduce((soma, valor) => soma + valor, 0) / referencias.length
            : (posicao.get(id) ?? 0),
        );
      }
      lista.sort((a, b) => {
        const diferenca = (baricentro.get(a) ?? 0) - (baricentro.get(b) ?? 0);
        if (Math.abs(diferenca) > 1e-9) return diferenca;
        return (indice.get(a) ?? 0) - (indice.get(b) ?? 0);
      });
      recalcular();
    }
  }

  const linhas = new Map<string, number>();
  for (const [, lista] of porCamada) lista.forEach((id, i) => linhas.set(id, i));
  return linhas;
}

/** Distribui as arestas de retorno em faixas distintas acima do grafo. */
function distribuirFaixas(
  transicoes: Transicao[],
  camada: Map<string, number>,
): Map<string, number> {
  const retornos = transicoes.filter((t) => t.tipo === "retorno");
  // Retorno mais longo em faixa mais alta: aninhamento sem cruzamento.
  const ordenados = [...retornos].sort((a, b) => {
    const spanA = Math.abs((camada.get(a.de) ?? 0) - (camada.get(a.para) ?? 0));
    const spanB = Math.abs((camada.get(b.de) ?? 0) - (camada.get(b.para) ?? 0));
    return spanA - spanB;
  });
  const faixas = new Map<string, number>();
  ordenados.forEach((aresta, i) => {
    faixas.set(`${aresta.de}→${aresta.para}`, i);
  });
  return faixas;
}

export function yDaFaixa(faixa: number): number {
  return PAD + FAIXA_RETORNO - 10 - faixa * FAIXA_ALTURA;
}

/** Curva para frente, com tangentes horizontais nas duas pontas. */
export function caminhoParaFrente(x1: number, y1: number, x2: number, y2: number): string {
  const dx = Math.max(26, (x2 - x1) * 0.42);
  return `M ${x1} ${y1} C ${x1 + dx} ${y1}, ${x2 - dx} ${y2}, ${x2} ${y2}`;
}

/** Retorno: sobe do topo da origem, corre pela faixa e desce no topo do destino. */
export function caminhoDeRetorno(
  sx: number,
  syTopo: number,
  tx: number,
  tyTopo: number,
  faixaY: number,
): string {
  return `M ${sx} ${syTopo} C ${sx} ${faixaY}, ${tx} ${faixaY}, ${tx} ${tyTopo}`;
}

/** Quebra o rótulo em até duas linhas que cabem na caixa. */
export function quebrarRotulo(rotulo: string, maxChars = 24, maxLinhas = 2): string[] {
  const palavras = rotulo.replaceAll("_", " ").split(/\s+/).filter(Boolean);
  const linhas: string[] = [];
  let atual = "";
  for (const palavra of palavras) {
    const candidato = atual ? `${atual} ${palavra}` : palavra;
    if (candidato.length <= maxChars) {
      atual = candidato;
      continue;
    }
    if (atual) linhas.push(atual);
    atual = palavra;
    if (linhas.length === maxLinhas) break;
  }
  if (atual && linhas.length < maxLinhas) linhas.push(atual);
  if (!linhas.length) return [rotulo.slice(0, maxChars)];
  const ultima = linhas.length - 1;
  const consumido = linhas.join(" ").length;
  if (consumido < rotulo.replaceAll("_", " ").length) {
    linhas[ultima] = `${linhas[ultima].slice(0, maxChars - 1)}…`;
  }
  return linhas;
}
