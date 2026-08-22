"""A camada de autoria não pode vazar para o resto da plataforma.

``app.authoring`` é a única parte do sistema que conhece o vocabulário em português do
YAML. Se o worker, a API ou o repositório passarem a importar dela, o formato de autoria
deixa de ser trocável e o snapshot imutável perde o sentido — foi para isso que a
fronteira existe. Sem um teste, essa regra vaza em alguns meses.
"""

import re
from pathlib import Path

APP = Path(__file__).parents[2] / "app"

#: Único módulo autorizado a importar de app.authoring.
PORTA_DE_ENTRADA = APP / "application" / "configuration" / "catalog.py"

_IMPORTA_AUTORIA = re.compile(r"^\s*(?:from|import)\s+app\.authoring", re.MULTILINE)


def test_somente_o_catalogo_importa_a_camada_de_autoria() -> None:
    infratores = []
    for caminho in sorted(APP.rglob("*.py")):
        if caminho == PORTA_DE_ENTRADA or "authoring" in caminho.parts:
            continue
        if _IMPORTA_AUTORIA.search(caminho.read_text(encoding="utf-8")):
            infratores.append(str(caminho.relative_to(APP)))
    assert not infratores, (
        "estes módulos importam app.authoring e não deveriam: "
        + ", ".join(infratores)
        + ". Só app/application/configuration/catalog.py pode."
    )


def test_a_autoria_nao_importa_infraestrutura_nem_worker() -> None:
    """O caminho inverso também importa: autoria é pura tradução.

    Se ela alcançar Cassandra, RabbitMQ ou o worker, deixa de ser possível compilar um
    catálogo sem subir dependência externa — e é isso que faz a validação de YAML
    poder rodar no arranque e nos testes unitários.
    """
    proibidos = re.compile(
        r"^\s*(?:from|import)\s+app\.(infrastructure|worker|api|application)", re.MULTILINE
    )
    infratores = []
    for caminho in sorted((APP / "authoring").rglob("*.py")):
        if proibidos.search(caminho.read_text(encoding="utf-8")):
            infratores.append(str(caminho.relative_to(APP)))
    assert not infratores, (
        "a camada de autoria não pode depender de infraestrutura: " + ", ".join(infratores)
    )
