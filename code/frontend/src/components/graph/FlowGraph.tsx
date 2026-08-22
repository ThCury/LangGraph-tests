import { useMemo } from "react";

import {
  type Estado,
  type Fluxo,
  type StatusEstado,
  type Trilha,
  chaveTransicao,
  descreverFluxo,
} from "../../domain/flow";
import {
  NO_A,
  NO_L,
  caminhoDeRetorno,
  caminhoParaFrente,
  calcularLayout,
  quebrarRotulo,
  yDaFaixa,
} from "../../domain/graphLayout";

interface Props {
  fluxo: Fluxo;
  trilha?: Trilha | null;
}

/** Ícone por tipo de estado.
 *
 * Forma e ícone carregam a informação junto com a cor: quem não distingue verde de
 * âmbar ainda lê o diagrama.
 */
function Icone({ tipo, x, y }: { tipo: Estado["tipo"]; x: number; y: number }) {
  const comum = { className: "estado__icone", transform: `translate(${x} ${y})` };
  switch (tipo) {
    case "verificacao":
      return (
        <g {...comum}>
          <path d="M0 5 L5 0 L10 5 L5 10 Z" />
          <path d="M3 5 L4.5 6.5 L7 3.5" stroke="currentColor" fill="none" strokeWidth="1.2" />
        </g>
      );
    case "aprovacao_humana":
      return (
        <g {...comum}>
          <circle cx="5" cy="3" r="2.6" />
          <path d="M0 10 C0 6.5 10 6.5 10 10 Z" />
        </g>
      );
    case "final":
      return (
        <g {...comum}>
          <circle cx="5" cy="5" r="5" opacity=".35" />
          <circle cx="5" cy="5" r="2.6" />
        </g>
      );
    default:
      return (
        <g {...comum}>
          <path d="M5 0 L6.6 3.4 L10 5 L6.6 6.6 L5 10 L3.4 6.6 L0 5 L3.4 3.4 Z" />
        </g>
      );
  }
}

const RAIO_POR_TIPO: Record<Estado["tipo"], number> = {
  agente: 10,
  verificacao: 2,
  aprovacao_humana: 18,
  final: NO_A / 2,
};

export function FlowGraph({ fluxo, trilha }: Props) {
  const layout = useMemo(() => calcularLayout(fluxo), [fluxo]);

  if (!fluxo.estados.length) {
    return <p className="empty">Esta pipeline não tem estados para desenhar.</p>;
  }

  const statusDe = (id: string): StatusEstado => trilha?.status.get(id) ?? "inerte";

  return (
    <div className="grafo">
      <div className="grafo__scroll">
        <svg
          role="img"
          aria-labelledby="fluxo-titulo fluxo-descricao"
          width={layout.largura}
          height={layout.altura}
          viewBox={`0 0 ${layout.largura} ${layout.altura}`}
        >
          <title id="fluxo-titulo">Fluxo de estados</title>
          <desc id="fluxo-descricao">{descreverFluxo(fluxo, trilha ?? null)}</desc>
          <defs>
            {["inerte", "ok", "rodando", "aviso", "erro"].map((tom) => (
              <marker
                key={tom}
                id={`seta-${tom}`}
                viewBox="0 0 8 8"
                refX="7"
                refY="4"
                markerWidth="7"
                markerHeight="7"
                orient="auto-start-reverse"
              >
                <path d="M0 0 L8 4 L0 8 z" className={`seta seta--${tom}`} />
              </marker>
            ))}
          </defs>

          {fluxo.transicoes.map((transicao) => {
            const origem = layout.posicoes.get(transicao.de);
            const destino = layout.posicoes.get(transicao.para);
            if (!origem || !destino) return null;
            const chave = chaveTransicao(transicao.de, transicao.para);
            const vezes = trilha?.percorridas.get(chave) ?? 0;
            const ativa = trilha?.arestaAtiva === chave;
            const classes = ["transicao"];
            if (transicao.tipo === "retorno") classes.push("transicao--retorno");
            if (vezes > 0) classes.push("transicao--percorrida");
            if (ativa) classes.push("transicao--ativa");
            const tom = ativa
              ? "rodando"
              : transicao.tipo === "retorno"
                ? "aviso"
                : vezes > 0
                  ? "ok"
                  : "inerte";

            const retorno = transicao.tipo === "retorno";
            const d = retorno
              ? caminhoDeRetorno(
                  origem.x + NO_L / 2,
                  origem.y,
                  destino.x + NO_L / 2,
                  destino.y,
                  yDaFaixa(layout.faixaDeRetorno.get(chave) ?? 0),
                )
              : caminhoParaFrente(
                  origem.x + NO_L,
                  origem.y + NO_A / 2,
                  destino.x,
                  destino.y + NO_A / 2,
                );

            const rotulo = [transicao.rotulo, vezes > 1 ? `${vezes}ª volta` : null]
              .filter(Boolean)
              .join(" · ");
            const meioX = retorno
              ? (origem.x + destino.x) / 2 + NO_L / 2
              : (origem.x + NO_L + destino.x) / 2;
            const meioY = retorno
              ? yDaFaixa(layout.faixaDeRetorno.get(chave) ?? 0) - 4
              : (origem.y + destino.y) / 2 + NO_A / 2;

            return (
              <g key={chave}>
                <path
                  className={classes.join(" ")}
                  d={d}
                  markerEnd={`url(#seta-${tom})`}
                  vectorEffect="non-scaling-stroke"
                >
                  <title>
                    {transicao.de} → {transicao.para}
                    {transicao.expressao ? ` (se ${transicao.expressao})` : ""}
                  </title>
                </path>
                {rotulo ? (
                  <g>
                    <rect
                      className="transicao__fundo"
                      x={meioX - rotulo.length * 2.9 - 5}
                      y={meioY - 8}
                      width={rotulo.length * 5.8 + 10}
                      height={15}
                      rx={7}
                    />
                    <text className="transicao__rotulo" x={meioX} y={meioY + 3} textAnchor="middle">
                      {retorno ? `↺ ${rotulo}` : rotulo}
                    </text>
                  </g>
                ) : null}
              </g>
            );
          })}

          {fluxo.estados.map((estado) => {
            const posicao = layout.posicoes.get(estado.id);
            if (!posicao) return null;
            const status = statusDe(estado.id);
            const visitas = trilha?.visitas.get(estado.id) ?? 0;
            const classes = ["estado", `estado--${status}`];
            if (estado.tipo === "final") {
              classes.push("estado--final", `estado--desfecho-${estado.desfecho ?? "concluido"}`);
            }
            const linhas = quebrarRotulo(estado.rotulo);
            const meta =
              estado.tipo === "final"
                ? (estado.desfecho ?? "fim")
                : estado.tipo === "verificacao"
                  ? "sem LLM"
                  : (estado.modelo ?? estado.agente ?? "agente");

            return (
              <g key={estado.id} className={classes.join(" ")}>
                <rect
                  className="estado__anel"
                  x={posicao.x - 3}
                  y={posicao.y - 3}
                  width={NO_L + 6}
                  height={NO_A + 6}
                  rx={RAIO_POR_TIPO[estado.tipo] + 3}
                />
                <rect
                  className="estado__caixa"
                  x={posicao.x}
                  y={posicao.y}
                  width={NO_L}
                  height={NO_A}
                  rx={RAIO_POR_TIPO[estado.tipo]}
                />
                <Icone tipo={estado.tipo} x={posicao.x + 14} y={posicao.y + 14} />
                {linhas.map((linha, i) => (
                  <text
                    key={i}
                    className="estado__rotulo"
                    x={posicao.x + 32}
                    y={posicao.y + 22 + i * 15}
                  >
                    {linha}
                  </text>
                ))}
                <text className="estado__meta" x={posicao.x + 32} y={posicao.y + NO_A - 14}>
                  {meta}
                </text>
                {visitas > 1 || estado.visitasMaximas ? (
                  <text
                    className="estado__contador"
                    x={posicao.x + NO_L - 10}
                    y={posicao.y + NO_A - 12}
                    textAnchor="end"
                  >
                    {visitas || 0}
                    {estado.visitasMaximas ? `/${estado.visitasMaximas}` : ""}
                  </text>
                ) : null}
                <title>
                  {estado.rotulo} — {estado.tipo}
                  {estado.escreve ? ` · escreve em ${estado.escreve}` : ""}
                  {estado.le.length ? ` · lê ${estado.le.join(", ")}` : ""}
                </title>
              </g>
            );
          })}
        </svg>
      </div>

      <div className="grafo__legenda">
        <span>◆ verificação (sem LLM)</span>
        <span>✦ agente</span>
        <span>◉ final</span>
        <span style={{ color: "var(--c-aviso-txt)" }}>↺ volta</span>
      </div>

      <details className="grafo__texto">
        <summary>Descrição do fluxo em texto</summary>
        <ol>
          {fluxo.estados.map((estado) => {
            const saidas = fluxo.transicoes.filter((item) => item.de === estado.id);
            const status = statusDe(estado.id);
            const visitas = trilha?.visitas.get(estado.id) ?? 0;
            return (
              <li key={estado.id}>
                <strong>{estado.rotulo}</strong>
                <span className="muted">
                  {" "}
                  — {estado.tipo}
                  {status !== "inerte" ? ` · ${status}` : ""}
                  {visitas > 1 ? ` · ${visitas}ª volta` : ""}
                  {estado.desfecho ? ` · desfecho ${estado.desfecho}` : ""}
                </span>
                {saidas.length ? (
                  <ul>
                    {saidas.map((saida) => (
                      <li key={`${saida.de}-${saida.para}`}>
                        {saida.expressao ? (
                          <>
                            se <code>{saida.expressao}</code> vai para {saida.para}
                          </>
                        ) : (
                          <>segue para {saida.para}</>
                        )}
                        {saida.tipo === "retorno" ? " (volta)" : ""}
                      </li>
                    ))}
                  </ul>
                ) : null}
              </li>
            );
          })}
        </ol>
      </details>
    </div>
  );
}
