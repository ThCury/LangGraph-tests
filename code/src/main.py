import json

from src.agents import AgentFactory
from src.node import NodeFactory
from src.orchestrator import LLMFactory
from src.pipeline import PipelineFactory


# region LLMs
qwen = LLMFactory.create(provider="ollama", model="qwen3:8b")

# endregion


# region Agents
assistant = AgentFactory.create(
    name="assistant",
    system_prompt="Você é um assistente prestativo.",
    extra_prompts=["Responda sempre em português."],
)

# endregion


# region Nodes
assistant_node = NodeFactory.create(
    agent=assistant,
    llm=qwen,
)

# endregion


# region Pipeline
pipeline = PipelineFactory.create_node(assistant_node)

# endregion


# region Terminal
prompt = input("Digite seu prompt: ")
result = pipeline.invoke({"messages": [("user", prompt)]})

output = {
    "responses": result["responses"],
    "usage": result["usage"],
}
print(json.dumps(output, ensure_ascii=False, indent=2))

# endregion
