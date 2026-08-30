# Regression-test grounded RAG answers, source retrieval, and hallucination-control behavior.

import sys
from pathlib import Path

from snowflake.snowpark import Session


REPO_ROOT = Path(__file__).resolve().parents[1]
PYTHON_DIR = REPO_ROOT / "python"

sys.path.insert(0, str(PYTHON_DIR))

from rag_policy_assistant import answer_policy_question


ABSTAIN_MESSAGE = (
    "The information is not available in the provided policy context."
)


TEST_CASES = [
    {
        "test_id": 1,
        "question": "Does verifying member eligibility guarantee claim payment?",
        "topic": "2. Member Eligibility",
        "expect_abstain": False,
        "required_groups": [
            ["no", "does not", "doesn't"],
            ["guarantee"],
            ["payment"],
        ],
    },
    {
        "test_id": 2,
        "question": "How many days does a provider have to file an appeal?",
        "topic": "5. Claims Appeals",
        "expect_abstain": True,
        "required_groups": [],
    },
    {
        "test_id": 3,
        "question": "What information should a provider include in a claim appeal?",
        "topic": "5. Claims Appeals",
        "expect_abstain": False,
        "required_groups": [
            ["claim"],
            ["reason", "disagrees", "denial"],
            ["supporting documentation", "documentation"],
        ],
    },
    {
        "test_id": 4,
        "question": "What problems can outdated provider information cause?",
        "topic": "7. Provider Record Maintenance",
        "expect_abstain": False,
        "required_groups": [
            ["delay", "delays"],
            ["correspondence", "administrative"],
        ],
    },
    {
        "test_id": 5,
        "question": "What must providers do during authorized audits and reviews?",
        "topic": "6. Program Integrity",
        "expect_abstain": False,
        "required_groups": [
            ["record", "records"],
            ["cooperate"],
        ],
    },
]


def answer_contains_required_groups(answer, required_groups):
    answer_lower = answer.lower()

    return all(
        any(term.lower() in answer_lower for term in group)
        for group in required_groups
    )


def main():
    session = Session.builder.config(
        "connection_name",
        "medicaid_lab",
    ).create()

    passed = 0

    try:
        print(
            f"{'TEST':<6}"
            f"{'EXPECTED':<18}"
            f"{'RESULT':<10}"
            f"TOP SOURCE"
        )

        print("-" * 80)

        for test in TEST_CASES:
            result = answer_policy_question(
                session=session,
                question=test["question"],
                topic=test["topic"],
            )

            answer = str(result["answer"]).strip()
            sources = result.get("sources", [])

            top_source = (
                sources[0].get("CHUNK_ID")
                if sources
                else "NONE"
            )

            if test["expect_abstain"]:
                test_passed = answer == ABSTAIN_MESSAGE
                expected = "ABSTAIN"
            else:
                test_passed = (
                    answer != ABSTAIN_MESSAGE
                    and answer_contains_required_groups(
                        answer,
                        test["required_groups"],
                    )
                )
                expected = "GROUNDED ANSWER"

            status = "PASS" if test_passed else "FAIL"

            if test_passed:
                passed += 1

            print(
                f"{test['test_id']:<6}"
                f"{expected:<18}"
                f"{status:<10}"
                f"{top_source}"
            )

            if not test_passed:
                print(f"Question: {test['question']}")
                print(f"Answer: {answer}")
                print()

        total = len(TEST_CASES)
        accuracy = (passed / total) * 100

        print()
        print(f"Passed: {passed}/{total}")
        print(f"RAG answer regression pass rate: {accuracy:.2f}%")

        if passed != total:
            raise SystemExit(1)

    finally:
        session.close()


if __name__ == "__main__":
    main()