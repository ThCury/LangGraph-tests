import { useCallback, useEffect, useState } from "react";

export type Tema = "escuro" | "claro" | "auto";

const CHAVE = "ui:tema";

function lerPreferencia(): Tema {
  const bruto = document.documentElement.dataset.temaPref;
  return bruto === "claro" || bruto === "escuro" || bruto === "auto" ? bruto : "escuro";
}

function efetivo(pref: Tema): "claro" | "escuro" {
  if (pref !== "auto") return pref;
  return window.matchMedia("(prefers-color-scheme: light)").matches ? "claro" : "escuro";
}

function aplicar(pref: Tema): void {
  const raiz = document.documentElement;
  const alvo = efetivo(pref);
  raiz.dataset.tema = alvo;
  raiz.dataset.temaPref = pref;
  document
    .querySelector('meta[name="theme-color"]')
    ?.setAttribute("content", alvo === "claro" ? "#f7f9f8" : "#0b0f0e");
}

/** Preferência de tema, sincronizada com o que o script do `index.html` já aplicou. */
export function useTheme(): { tema: Tema; alternar: () => void } {
  const [tema, setTema] = useState<Tema>(lerPreferencia);

  useEffect(() => {
    if (tema !== "auto") return;
    // Só vale escutar o sistema quando a preferência é seguir o sistema.
    const consulta = window.matchMedia("(prefers-color-scheme: light)");
    const aoMudar = () => aplicar("auto");
    consulta.addEventListener("change", aoMudar);
    return () => consulta.removeEventListener("change", aoMudar);
  }, [tema]);

  const alternar = useCallback(() => {
    const ordem: Tema[] = ["escuro", "claro", "auto"];
    const proximo = ordem[(ordem.indexOf(tema) + 1) % ordem.length];
    try {
      localStorage.setItem(CHAVE, proximo);
    } catch {
      /* modo privado: o tema vale só nesta sessão */
    }
    aplicar(proximo);
    setTema(proximo);
  }, [tema]);

  return { tema, alternar };
}
