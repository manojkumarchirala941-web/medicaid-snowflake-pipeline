# Run the Medicaid RAG assistant with a question supplied from the command line.

import argparse

from snowflake.snowpark import Session

from rag_policy_assistant import answer_policy_question


def main():
    parser = argparse.ArgumentParser(
        description="Ask questions against the Medicaid policy RAG assistant."
    )

    parser.add_argument(
        "question",
        help="Medicaid policy question to ask.",
    )

    parser.add_argument(
        "--topic",
        default=None,
        help="Optional Cortex Search topic filter.",
    )

    args = parser.parse_args()

    session = Session.builder.config(
        "connection_name",
        "medicaid_lab",
    ).create()

    try:
        result = answer_policy_question(
            session=session,
            question=args.question,
            topic=args.topic,
        )

        print("\nQUESTION:")
        print(args.question)

        print("\nANSWER:")
        print(result["answer"])

        print("\nSOURCES:")

        for source in result["sources"]:
            print(
                f"- {source['CHUNK_ID']} | "
                f"{source['DOCUMENT_NAME']} | "
                f"{source['TOPIC']}"
            )

    finally:
        session.close()


if __name__ == "__main__":
    main()