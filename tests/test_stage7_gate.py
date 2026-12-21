import json
import subprocess
from pathlib import Path


def test_stage7_gate() -> None:
    # 1. Run reproducible benchmark suite
    subprocess.run(
        ["python3", "benchmarks/run_benchmarks.py"],
        check=True,
    )

    results_path = Path("benchmarks/results.json")
    assert results_path.exists(), "benchmarks/results.json was not generated"
    data = json.loads(results_path.read_text())

    assert "latency_benchmark" in data and "p95_ms" in data["latency_benchmark"]
    assert len(data["throughput_scaling"]) == 3  # 1x, 10x, 100x
    assert len(data["episode_rebuild_cost"]) == 3  # 100, 1000, 20000
    assert set(data["conditional_impact_estimate"].keys()) == {"low", "base", "high"}

    # 2. Verify required documentation deliverables
    for doc in ["docs/ADRS.md", "docs/THREAT_MODEL.md"]:
        p = Path(doc)
        assert p.exists() and p.stat().st_size > 0, f"Missing or empty doc: {doc}"

    print(
        f"PASS Stage 7 Gate: Benchmarks reproduced (p95={data['latency_benchmark']['p95_ms']} ms) "
        "and ADRs + Threat Model verified."
    )


if __name__ == "__main__":
    test_stage7_gate()