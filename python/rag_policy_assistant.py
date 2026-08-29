# Retrieve Medicaid policy context with Cortex Search and generate a grounded, source-aware answer with AI_COMPLETE.

import json
from typing import Optional

from snowflake.core import Root
from snowflake.snowpark import Session
from snowflake.snowpark.functions import ai_complete


DATABASE = "MEDICAID_LAB"
SCHEMA = "GOLD"
SEARCH_SERVICE = "MEDICAID_POLICY_SEARCH"
MODEL = "llama3.1-8b"


def search_policy(
    session: Session,
    question: str,
    limit: int = 3,
    topic: Optional[str] = None,
):
    root = Root(session)

    search_service = (
        root
        .databases[DATABASE]
        .schemas[SCHEMA]
        .cortex_search_services[SEARCH_SERVICE]
    )

    search_args = {
        "query": question,
        "columns": [
            "CHUNK_ID",
            "DOCUMENT_NAME",
            "TOPIC",
            "POLICY_TEXT",
        ],
        "limit": limit,
    }

    if topic:
        search_args["filter"] = {
            "@eq": {
                "TOPIC": topic
            }
        }

    response = search_service.search(**search_args)

    return json.loads(response.to_json()).get("results", [])


def build_context(search_results):
    if not search_results:
        return ""

    context_parts = []

    for rank, result in enumerate(search_results, start=1):
        context_parts.append(
            f"Source {rank}\n"
            f"Chunk ID: {result.get('CHUNK_ID', '')}\n"
            f"Document: {result.get('DOCUMENT_NAME', '')}\n"
            f"Topic: {result.get('TOPIC', '')}\n"
            f"Policy Text:\n{result.get('POLICY_TEXT', '')}"
        )

    return "\n\n".join(context_parts)


def build_prompt(question: str, context: str):
    return f"""
You are a Medicaid policy assistant.

Answer the user's question using only the policy context provided below.

POLICY CONTEXT:
{context}

USER QUESTION:
{question}

INSTRUCTIONS:
- Use only information contained in the provided policy context.
- Do not use outside knowledge.
- Do not invent policy rules, dates, limits, requirements, or exceptions.
- If the context directly states the answer, answer it.
- If the context clearly supports the answer even though the wording of the question is different, answer it.
- Paraphrasing the policy text is allowed.
- For a yes-or-no question, begin with "Yes" or "No" when the context supports a clear answer.
- Use only the source or sources that actually support the answer.
- Cite supporting context using labels such as [Source 1].
- Keep the answer concise and clear.
- Do not refuse to answer merely because the question uses different wording from the policy.
- If the provided context truly does not contain enough information to answer the question, respond exactly with:
The information is not available in the provided policy context.

ANSWER:
"""


def generate_answer(
    session: Session,
    prompt: str,
):
    answer = (
        session
        .range(1)
        .select(
            ai_complete(
                MODEL,
                prompt,
            ).alias("ANSWER")
        )
        .collect()[0]["ANSWER"]
    )

    if answer is None:
        return "The information is not available in the provided policy context."

    answer = str(answer).strip()

    if (
        len(answer) >= 2
        and answer.startswith('"')
        and answer.endswith('"')
    ):
        try:
            answer = json.loads(answer)
        except json.JSONDecodeError:
            pass

    return str(answer).strip()


def answer_policy_question(
    session: Session,
    question: str,
    topic: Optional[str] = None,
):
    search_results = search_policy(
        session=session,
        question=question,
        limit=3,
        topic=topic,
    )

    if not search_results:
        return {
            "answer": "No relevant policy context was found.",
            "sources": [],
        }

    context = build_context(search_results)

    prompt = build_prompt(
        question=question,
        context=context,
    )

    answer = generate_answer(
        session=session,
        prompt=prompt,
    )

    return {
        "answer": answer,
        "sources": search_results,
    }