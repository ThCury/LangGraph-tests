"""Pull every Ollama model referenced by the immutable YAML catalog."""

from __future__ import annotations

import asyncio
from pathlib import Path

from ollama import AsyncClient

from app.application.configuration.catalog import CatalogLoader
from app.core.settings import get_settings
from app.domain import LLMProvider


def catalog_ollama_targets() -> list[tuple[str, str]]:
    settings = get_settings()
    config_dir = Path(settings.config_dir)
    if not config_dir.exists():
        config_dir = Path(__file__).resolve().parents[3] / "config"
    catalog = CatalogLoader(config_dir, partition_id=settings.partition_id).load()
    return sorted(
        {
            (definition.endpoint or settings.ollama_base_url, definition.model)
            for definition in catalog.llms.values()
            if definition.provider is LLMProvider.OLLAMA
        }
    )


async def pull_catalog_models(targets: list[tuple[str, str]]) -> None:
    for endpoint, model in targets:
        print(f"Pulling Ollama model {model} from {endpoint}", flush=True)
        await AsyncClient(host=endpoint).pull(model=model)
    print(f"Ollama catalog ready ({len(targets)} model(s))", flush=True)


def main() -> None:
    asyncio.run(pull_catalog_models(catalog_ollama_targets()))


if __name__ == "__main__":
    main()
