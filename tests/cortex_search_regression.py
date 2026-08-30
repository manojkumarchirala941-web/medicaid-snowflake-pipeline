# Regression-test Cortex Search by verifying that each Medicaid question retrieves the correct business topic as the top result.

import re
import sys
from pathlib import Path

from snowflake.snowpark import Session


REPO_ROOT = Path(__file__).resolve().parents[1]
PYTHON_DIR = REPO_ROOT / "python"

sys.path.insert(0, str(PYTHON_DIR))

from rag_policy_assistant import search_policy


TEST_CASES = [
    {
        "test_id": 1,
        "question": "What information is required for Medicaid provider enrollment?",
        "expected_topic": "Provider Enrollment",
    },
    {
        "test_id": 2,
        "question": "What information should eligibility verification include?",
        "expected_topic": "Member Eligibility",
    },
    {
        "test_id": 3,
        "question": "What can happen when a claim contains invalid information?",
        "expected_topic": "Claims Submission",
    },
    {
        "test_id": 4,
        "question": "Does prior authorization guarantee claim payment?",
        "expected_topic": "Prior Authorization",
    },
    {
        "test_id": 5,
        "question": "What supporting information should be included in a claim appeal?",
        "expected_topic": "Claims Appeals",
    },
    {
        "test_id": 6,
        "question": "What must providers do during authorized audits and reviews?",
        "expected_topic": "Program Integrity",
    },
    {
        "test_id": 7,
        "question": "What problems can outdated provider information cause?",
        "expected_topic": "Provider Record Maintenance",
    },
]


def normalize_topic(topic):
    if not topic:
        return ""

    topic = re.sub(
        r"^\d+\.\s*",
        "",
        str(topic).strip(),
    )

    return topic.lower()


def main():
    session = Session.builder.config(
        "connection_name",
        "medicaid_lab",
    ).create()

    passed = 0

    try:
        print(
            f"{'TEST':<6}"
            f"{'EXPECTED TOPIC':<30}"
            f"{'ACTUAL TOPIC':<30}"
            f"{'CHUNK':<15}"
            f"{'RESULT':<10}"
        )

        print("-" * 100)

        for test in TEST_CASES:
            results = search_policy(
                session=session,
                question=test["question"],
                limit=1,
            )

            if results:
                actual_chunk_id = results[0].get("CHUNK_ID")
                actual_topic = results[0].get("TOPIC")
            else:
                actual_chunk_id = None
                actual_topic = None

            topic_matches = (
                normalize_topic(actual_topic)
                == normalize_topic(test["expected_topic"])
            )

            result = "PASS" if topic_matches else "FAIL"

            if result == "PASS":
                passed += 1

            print(
                f"{test['test_id']:<6}"
                f"{test['expected_topic']:<30}"
                f"{str(actual_topic):<30}"
                f"{str(actual_chunk_id):<15}"
                f"{result:<10}"
            )

        total = len(TEST_CASES)
        accuracy = (passed / total) * 100

        print()
        print(f"Passed: {passed}/{total}")
        print(f"Top-1 topic retrieval accuracy: {accuracy:.2f}%")

        if passed != total:
            raise SystemExit(1)

    finally:
        session.close()


if __name__ == "__main__":
    main()