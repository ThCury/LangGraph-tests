"""Erro de autoria: sempre diz o arquivo, o campo e o que fazer.

Uma mensagem que diz apenas ``KeyError: 'agente'`` obriga quem escreveu o YAML a ler o
código do carregador para descobrir o que faltou. Como a validação acontece no arranque
da API, a mensagem é a única coisa que a pessoa vai ver.
"""

from __future__ import annotations


class ErroDeAutoria(ValueError):
    def __init__(
        self,
        *,
        arquivo: str,
        campo: str | None,
        problema: str,
        correcao: str | None = None,
    ) -> None:
        self.arquivo = arquivo
        self.campo = campo
        self.problema = problema
        self.correcao = correcao
        alvo = f"{arquivo} → {campo}" if campo else arquivo
        mensagem = f"{alvo}: {problema}"
        if correcao:
            mensagem = f"{mensagem}. {correcao}"
        super().__init__(mensagem)
