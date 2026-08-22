import type { NodeAttempt, PipelineEdge, PipelineNode, PipelineRun } from "../types";

export type TipoEstado = "agente" | "verificacao" | "aprovacao_humana" | "final";
export type TipoTransicao = "normal" | "retorno" | "limite";
export type StatusEstado =
  | "inerte"
  | "fila"
  | "ativo"
  | "concluido"
  | "falhou"
  | "aguardando";

export interface Estado {
  id: string;
  rotulo: string;
  tipo: TipoEstado;
  desfecho?: string | null;
  agente?: string | null;
  modelo?: string | null;
  le: string[];
  escreve?: string | null;
  expressao?: string | null;
  visitasMaximas?: number | null;
}

export interface Transicao {
  de: string;
  para: string;
  rotulo?: string | null;
  expressao?: string | null;
  tipo: TipoTransicao;
}

export interface Fluxo {
  estados: Estado[];
  transicoes: Transicao[];
  entrada: string | null;
}

export interface Trilha {
  status: Map<string, StatusEstado>;
  visitas: Map<string, number>;
  percorridas: Map<string, number>;
  arestaAtiva: string | null;
  atuais: Set<string>;
}

export const chaveTransicao = (de: string, para: string): string => `${de}→${para}`;

function tipoDe(node: PipelineNode): TipoEstado {
  const bruto = node.kind;
  if (
    bruto === "agente" ||
    bruto === "verificacao" ||
    bruto === "aprovacao_humana" ||
    bruto === "final"
  ) {
    return bruto;
  }
  // Snapshot sem `kind` (definição antiga): um nó sem saída é tratado como final.
  return node.outcome ? "final" : "agente";
}

export function fluxoDe(
  nodes: PipelineNode[] | undefined,
  edges: PipelineEdge[] | undefined,
): Fluxo {
  const lista = nodes ?? [];
  const arestas = edges ?? [];
  const estados: Estado[] = lista.map((node) => ({
    id: node.name || node.id,
    rotulo: node.name || node.id,
    tipo: tipoDe(node),
    desfecho: node.outcome ?? null,
    agente: node.agent ?? null,
    modelo: node.model ?? null,
    le: node.reads ?? [],
    escreve: node.writes ?? null,
    expressao: node.expression ?? null,
    visitasMaximas: node.max_visits ?? null,
  }));

  const transicoes: Transicao[] = arestas.map((edge) => ({
    de: edge.source,
    para: edge.target,
    expressao: edge.condition?.expression ?? null,
    rotulo: rotuloDaCondicao(edge),
    tipo: "normal",
  }));

  marcarRetornos(estados, transicoes);
  return {
    estados,
    transicoes,
    entrada: estados.length ? estados[0].id : null,
  };
}

function rotuloDaCondicao(edge: PipelineEdge): string | null {
  const condicao = edge.condition;
  if (!condicao) return null;
  if (condicao.expression) {
    // `x.resultado == true` é o formato que o compilador gera para a saída verdadeira de
    // uma verificação; mostrar "sim" na aresta lê muito melhor que a expressão inteira.
    if (/\.resultado\s*==\s*true$/.test(condicao.expression)) return "sim";
    if (/==\s*true$/.test(condicao.expression)) return "sim";
    if (/==\s*false$/.test(condicao.expression)) return "não";
    return "se…";
  }
  if (condicao.field) return `${condicao.field} = ${JSON.stringify(condicao.equals)}`;
  return null;
}

/** Marca as arestas que voltam para trás.
 *
 * DFS iterativa com três cores: uma aresta que chega num nó ainda em exploração (cinza)
 * fecha um ciclo. Iterativa e não recursiva porque a profundidade depende do grafo do
 * usuário, e uma pilha de recursão estourada no navegador derruba a tela inteira.
 */
function marcarRetornos(estados: Estado[], transicoes: Transicao[]): void {
  const saidas = new Map<string, Transicao[]>();
  for (const t of transicoes) {
    const atual = saidas.get(t.de) ?? [];
    atual.push(t);
    saidas.set(t.de, atual);
  }
  const cor = new Map<string, "branco" | "cinza" | "preto">();
  for (const estado of estados) cor.set(estado.id, "branco");

  for (const raiz of estados) {
    if (cor.get(raiz.id) !== "branco") continue;
    const pilha: Array<{ id: string; indice: number }> = [{ id: raiz.id, indice: 0 }];
    cor.set(raiz.id, "cinza");
    while (pilha.length) {
      const topo = pilha[pilha.length - 1];
      const vizinhos = saidas.get(topo.id) ?? [];
      if (topo.indice >= vizinhos.length) {
        cor.set(topo.id, "preto");
        pilha.pop();
        continue;
      }
      const aresta = vizinhos[topo.indice];
      topo.indice += 1;
      const destino = aresta.para;
      const corDestino = cor.get(destino) ?? "branco";
      if (corDestino === "cinza") {
        aresta.tipo = "retorno";
      } else if (corDestino === "branco") {
        cor.set(destino, "cinza");
        pilha.push({ id: destino, indice: 0 });
      }
    }
  }
}

/** Trilha percorrida, derivada dos eventos e das tentativas.
 *
 * O contador da aresta de retorno sai de graça daqui: a sequência de estados executados
 * já diz quantas vezes cada transição foi tomada.
 */
export function trilhaDe(
  run: PipelineRun | undefined,
  attempts: NodeAttempt[],
): Trilha {
  const status = new Map<string, StatusEstado>();
  const visitas = new Map<string, number>();
  const percorridas = new Map<string, number>();
  const atuais = new Set<string>(run?.current_nodes ?? []);

  // Ordem CRONOLÓGICA, não por execution_seq.
  //
  // `execution_seq` é `(visita - 1) * nº de estados + índice do estado`, então um estado
  // final visitado uma única vez recebe um número baixo mesmo tendo rodado por último:
  // num ciclo de três voltas, `aprovado` fica com seq 4 enquanto `monta_produto` da
  // terceira volta fica com 11. Ordenar por seq desenharia a trilha ao contrário.
  const ordenadas = [...attempts].sort((a, b) => {
    const ta = a.started_at ? Date.parse(a.started_at) : Number.NaN;
    const tb = b.started_at ? Date.parse(b.started_at) : Number.NaN;
    if (!Number.isNaN(ta) && !Number.isNaN(tb) && ta !== tb) return ta - tb;
    return (a.execution_seq ?? 0) - (b.execution_seq ?? 0);
  });

  for (const item of ordenadas) {
    visitas.set(item.node, Math.max(visitas.get(item.node) ?? 0, item.visit ?? 1));
    const atual: StatusEstado =
      item.status === "completed"
        ? "concluido"
        : item.status === "failed" || item.status === "invalid_response"
          ? "falhou"
          : "ativo";
    // Uma tentativa completa depois de uma falha (retentativa) manda no resultado final.
    status.set(item.node, atual);
  }

  const sequencia = ordenadas.map((item) => item.node);
  for (let i = 0; i + 1 < sequencia.length; i += 1) {
    const chave = chaveTransicao(sequencia[i], sequencia[i + 1]);
    percorridas.set(chave, (percorridas.get(chave) ?? 0) + 1);
  }

  for (const nome of atuais) status.set(nome, "ativo");
  if (run?.status === "queued") {
    // Nada rodou ainda: o estado inicial fica em "fila" para dar destino ao pulso.
    status.clear();
  }
  if (run?.status === "waiting_approval") {
    for (const nome of atuais) status.set(nome, "aguardando");
  }

  const arestaAtiva =
    sequencia.length > 1 && atuais.size
      ? chaveTransicao(sequencia[sequencia.length - 2], sequencia[sequencia.length - 1])
      : null;

  return { status, visitas, percorridas, arestaAtiva, atuais };
}

/** Descrição textual do fluxo, para leitor de tela e para quem prefere ler. */
export function descreverFluxo(fluxo: Fluxo, trilha: Trilha | null): string {
  const partes = [`${fluxo.estados.length} estados.`];
  if (trilha?.atuais.size) {
    const atual = [...trilha.atuais].join(", ");
    const volta = trilha.visitas.get([...trilha.atuais][0]) ?? 1;
    partes.push(`Atualmente em ${atual}${volta > 1 ? `, ${volta}ª volta` : ""}.`);
  }
  const finais = fluxo.estados.filter((estado) => estado.tipo === "final");
  if (finais.length) {
    partes.push(
      `Desfechos possíveis: ${finais.map((item) => item.desfecho || item.rotulo).join(", ")}.`,
    );
  }
  return partes.join(" ");
}
