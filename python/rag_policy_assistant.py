# Retrieve Medicaid policy context with Cortex Search and generate a grounded answer with AI_COMPLETE.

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
            f"Document: {result['DOCUMENT_NAME']}\n"
            f"Topic: {result['TOPIC']}\n"
            f"Policy: {result['POLICY_TEXT']}"
        )

    return "\n\n".join(context_parts)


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

    context = build_context(search_results)

    if not context:
        return {
            "answer": "No relevant policy context was found.",
            "sources": [],
        }

    prompt = f"""
Answer the question using only the Medicaid policy context below.

Policy context:
{context}

Question:
{question}

Do not guess or use outside knowledge.
If the answer is not present in the context, say:
The information is not available in the provided policy context.
"""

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

    return {
        "answer": answer,
        "sources": search_results,
    }