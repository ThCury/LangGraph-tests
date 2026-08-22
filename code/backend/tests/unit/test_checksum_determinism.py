"""O checksum de uma definição não pode depender do processo que o calcula.

A API e o worker semeiam o mesmo catálogo em processos separados. Se o checksum
divergir, o segundo a subir falha com "já existe com outro checksum" — sem que ninguém
tenha editado nada. O teste de estabilidade que existia comparava duas cargas no MESMO
processo, e por isso não pegava a causa: ``RetryPolicy.retry_on`` é um ``set``, e a ordem
de iteração de um conjunto de strings muda com a randomização de hash do Python.
"""

import os
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path

from app.application.configuration.seeder import _canonical_json, catalog_seed_records
from app.domain import AgentVersion, RetryPolicy

BACKEND = Path(__file__).parents[2]

SCRIPT = """
import sys
from pathlib import Path
sys.path.insert(0, %r)
from app.application.configuration.catalog import CatalogLoader
from app.application.configuration.seeder import catalog_seed_records
catalog = CatalogLoader(Path(%r)).load()
print(",".join(item.definition.checksum for item in catalog_seed_records(catalog)))
"""


def test_checksum_e_igual_em_processos_com_hash_seed_diferente() -> None:
    config = BACKEND.parent / "config"
    codigo = SCRIPT % (str(BACKEND), str(config))
    saidas = []
    for seed in ("0", "1", "12345"):
        resultado = subprocess.run(  # noqa: S603 - executa o próprio interpretador
            [sys.executable, "-c", codigo],
            capture_output=True,
            text=True,
            env={**os.environ, "PYTHONHASHSEED": seed},
            cwd=str(BACKEND),
            check=True,
        )
        saidas.append(resultado.stdout.strip())
    assert len(set(saidas)) == 1, "o checksum mudou com a semente de hash do processo"


def test_ordem_de_insercao_no_conjunto_nao_muda_o_checksum() -> None:
    def agente(motivos: list[str]) -> AgentVersion:
        return AgentVersion(
            agent_id="a",
            name="A",
            system_prompt="p",
            response_schema={"type": "object"},
            retry_policy=RetryPolicy(max_attempts=2, retry_on=set(motivos)),
            # created_at fixo: o default é o instante da criação, e sem fixá-lo o teste
            # mediria o relógio em lugar da ordem do conjunto.
            created_at=datetime(2000, 1, 1, tzinfo=UTC),
        )

    direto = agente(["invalid_json", "schema_validation_error"])
    invertido = agente(["schema_validation_error", "invalid_json"])
    assert direto.retry_policy.retry_on == invertido.retry_policy.retry_on

    from app.application.configuration.catalog import Catalog

    def checksum(definicao: AgentVersion) -> str:
        catalogo = Catalog(llms={}, agents={("a", 1): definicao}, nodes={}, pipelines={})
        return catalog_seed_records(catalogo)[0].definition.checksum

    assert checksum(direto) == checksum(invertido)


def test_canonicalizacao_ordena_conjuntos() -> None:
    assert _canonical_json({"x": {"b", "a"}}) == _canonical_json({"x": {"a", "b"}})
    assert _canonical_json({"x": {"b", "a"}}) == '{"x":["a","b"]}'
