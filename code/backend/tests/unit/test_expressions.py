import pytest

from app.expressions import AUSENTE, Expressao, ExpressaoInvalida

ESCOPO = {
    "parecer": {"aprovado": True, "motivo": "faltou publico-alvo", "nota": 7},
    "produto": {"itens": ["a", "b", "c"], "titulo": "Seguro"},
    "visitas": {"monta_produto": 2},
    "uso": {"total_tokens": 1200},
    "entrada": {"briefing": "texto longo"},
    "vazio": {},
    "nulo": None,
    "quantidade": 3,
    "sinalizador": False,
}


@pytest.mark.parametrize(
    ("fonte", "esperado"),
    [
        # comparações
        ("parecer.aprovado == true", True),
        ("parecer.aprovado == false", False),
        ("parecer.aprovado != false", True),
        ("parecer.nota >= 7", True),
        ("parecer.nota > 7", False),
        ("parecer.nota < 10", True),
        ("parecer.nota <= 7", True),
        ("parecer.motivo == 'faltou publico-alvo'", True),
        ("nulo == null", True),
        ("vazio.qualquer == null", False),
        # booleanos
        ("parecer.aprovado == true and parecer.nota >= 5", True),
        ("parecer.aprovado == true and parecer.nota >= 50", False),
        ("parecer.aprovado == false or parecer.nota >= 5", True),
        ("not parecer.aprovado", False),
        ("not sinalizador", True),
        ("not (parecer.nota > 100)", True),
        # pertencimento
        ("'b' in produto.itens", True),
        ("'z' in produto.itens", False),
        ("'z' not in produto.itens", True),
        ("parecer.nota in [5, 6, 7]", True),
        ("'titulo' in produto", True),
        # comparação encadeada
        ("5 <= parecer.nota <= 10", True),
        ("8 <= parecer.nota <= 10", False),
        # caminhos
        ("produto.itens[0] == 'a'", True),
        ("produto.itens[-1] == 'c'", True),
        ("produto['titulo'] == 'Seguro'", True),
        ("visitas.monta_produto >= 3", False),
        ("visitas.monta_produto >= 2", True),
        ("uso.total_tokens > 1000", True),
        # pseudo-atributo de tamanho
        ("produto.itens.length >= 3", True),
        ("produto.itens.tamanho >= 4", False),
        ("produto.titulo.length == 6", True),
        # verdade nua de um caminho
        ("parecer.aprovado", True),
        ("sinalizador", False),
        ("quantidade", True),
    ],
)
def test_gramatica_aceita_e_avalia(fonte: str, esperado: bool) -> None:
    assert Expressao.compilar(fonte).avaliar(ESCOPO) is esperado


@pytest.mark.parametrize(
    "fonte",
    [
        '__import__("os").system("echo oi")',
        "().__class__.__bases__",
        "parecer.__class__",
        "parecer['__dict__']",
        "len(produto.itens) > 2",
        "lambda: 1",
        "1 + 1",
        "parecer.nota + 1 > 5",
        "(x := 1)",
        'f"{parecer}"',
        "[item for item in produto.itens]",
        "{'a': 1}",
        "{1, 2}",
        "produto.itens[0:2]",
        "parecer.aprovado if true else false",
        "parecer is null",
        "parecer is not null",
        "produto.itens[parecer.nota]",
        "",
        "   ",
        "parecer.aprovado ==",
        "and or",
    ],
)
def test_gramatica_recusa_na_compilacao(fonte: str) -> None:
    with pytest.raises(ExpressaoInvalida):
        Expressao.compilar(fonte)


class TestAusenteEhTotal:
    """As oito regras de propagação de campo ausente. Nenhuma levanta."""

    @pytest.mark.parametrize(
        ("fonte", "esperado"),
        [
            ("vazio.faltando == 'x'", False),
            ("vazio.faltando == null", False),
            ("vazio.faltando == false", False),
            ("vazio.faltando != 'x'", True),
            ("vazio.faltando > 3", False),
            ("vazio.faltando < 3", False),
            ("vazio.faltando >= 3", False),
            ("vazio.faltando <= 3", False),
            ("not vazio.faltando", True),
            ("vazio.faltando and true", False),
            ("vazio.faltando or true", True),
            ("vazio.faltando or false", False),
            ("'a' in vazio.faltando", False),
            ("vazio.faltando in produto.itens", False),
            ("vazio.faltando", False),
            ("nulo.qualquer == null", False),
            ("desconhecida.campo == 1", False),
        ],
    )
    def test_propagacao(self, fonte: str, esperado: bool) -> None:
        assert Expressao.compilar(fonte).avaliar(ESCOPO) is esperado

    def test_caminhos_ausentes_ficam_auditaveis(self) -> None:
        expressao = Expressao.compilar("vazio.faltando == true and produto.sumiu > 1")
        resultado = expressao.avaliar_detalhado(ESCOPO)
        assert resultado.indefinido
        assert resultado.caminhos_ausentes == ("vazio.faltando",)

    def test_caminho_existente_nao_marca_ausencia(self) -> None:
        resultado = Expressao.compilar("parecer.aprovado == true").avaliar_detalhado(ESCOPO)
        assert not resultado.indefinido
        assert resultado.caminhos_ausentes == ()

    def test_indice_fora_da_lista_e_ausente(self) -> None:
        resultado = Expressao.compilar("produto.itens[9] == 'a'").avaliar_detalhado(ESCOPO)
        assert resultado.valor is False
        assert resultado.caminhos_ausentes == ("produto.itens[9]",)


def test_booleano_nao_se_confunde_com_numero() -> None:
    # bool é subclasse de int: sem guarda explícita, um schema que devolve 1 passaria
    # por uma condição escrita para true.
    escopo = {"a": {"v": 1}, "b": {"v": True}}
    assert Expressao.compilar("a.v == true").avaliar(escopo) is False
    assert Expressao.compilar("b.v == true").avaliar(escopo) is True
    assert Expressao.compilar("a.v == 1").avaliar(escopo) is True


def test_comparacao_de_tipos_incompativeis_nao_levanta() -> None:
    assert Expressao.compilar("produto.titulo > 3").avaliar(ESCOPO) is False


def test_raizes_desconhecidas_falham_na_compilacao() -> None:
    permitidas = frozenset({"parecer", "entrada"})
    Expressao.compilar("parecer.aprovado == true", raizes=permitidas)
    with pytest.raises(ExpressaoInvalida, match="produto"):
        Expressao.compilar("produto.itens.length > 1", raizes=permitidas)


def test_literais_nomeados_nao_contam_como_raiz() -> None:
    expressao = Expressao.compilar("parecer.aprovado == true and nulo == null", raizes=None)
    assert expressao.raizes_usadas() == frozenset({"parecer", "nulo"})


def test_caminhos_expostos_para_validacao_cruzada() -> None:
    expressao = Expressao.compilar("parecer.aprovado == true and produto.itens[0] == 'a'")
    assert expressao.caminhos() == ("parecer.aprovado", "produto.itens[0]")


def test_fonte_sobrevive_ao_ciclo_de_serializacao() -> None:
    fonte = "parecer.aprovado == true"
    original = Expressao.compilar(fonte)
    recompilada = Expressao.compilar(original.fonte)
    assert original == recompilada
    assert str(recompilada) == fonte
    assert recompilada.avaliar(ESCOPO) is True


def test_sentinela_ausente_e_falsy_e_singleton() -> None:
    from app.expressions.ausente import _Ausente

    assert bool(AUSENTE) is False
    assert _Ausente() is AUSENTE
    assert repr(AUSENTE) == "AUSENTE"
