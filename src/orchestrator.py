from pathlib import Path
from datetime import datetime, timezone
from time import perf_counter, sleep
import subprocess
import argparse
import hashlib
import json
import uuid
import csv
import sys

ROOT = Path(__file__).resolve().parents[1]

LOGS = ROOT / "logs"
EVIDENCE = ROOT / "Evidence/Ushodaya"
REPORTS = ROOT / "outputs/orchestration"

for folder in [LOGS, EVIDENCE, REPORTS]:
    folder.mkdir(parents=True, exist_ok=True)


def now():
    return datetime.now(timezone.utc).isoformat()


def validate_inputs():

    manifest = json.loads(
        (ROOT / "config/input_manifest.json").read_text()
    )

    total = 0

    for name, metadata in manifest.items():

        path = ROOT / "data/input" / name

        if not path.exists():
            raise FileNotFoundError(name)

        checksum = hashlib.sha256(
            path.read_bytes()
        ).hexdigest()

        if checksum != metadata["sha256"]:
            raise RuntimeError(
                f"Checksum mismatch: {name}"
            )

        total += metadata["rows"]

    return total


def execute_stage(name, command, run_id, retries=1):

    started = now()
    timer = perf_counter()

    status = "FAILED"
    error = ""
    attempts = 0

    print("\n" + "=" * 70)
    print("STAGE:", name)
    print("=" * 70)

    for attempt in range(1, retries + 2):

        attempts = attempt

        print(f"Execution attempt: {attempt}")

        try:
            process = subprocess.run(
                [sys.executable, *command],
                cwd=ROOT,
                capture_output=True,
                text=True,
                timeout=600
            )

            output = process.stdout + "\n" + process.stderr

            log_file = REPORTS / (
                f"{run_id}_{name}_attempt_{attempt}.log"
            )

            log_file.write_text(
                output,
                encoding="utf-8"
            )

            if process.returncode == 0:
                status = "SUCCESS"
                error = ""
                print("Stage completed successfully")
                break

            error = output.strip()[-1000:]

        except Exception as exc:
            error = str(exc)

        print("Stage execution failed")
        print(error)

        if attempt <= retries:
            print("Retrying in 2 seconds...")
            sleep(2)

    duration = round(perf_counter() - timer, 4)

    print("Status:", status)
    print("Duration:", duration, "seconds")

    return {
        "run_id": run_id,
        "stage": name,
        "start_time": started,
        "end_time": now(),
        "status": status,
        "attempts": attempts,
        "duration_seconds": duration,
        "error_summary": error
    }


def save_stage_log(record):

    path = LOGS / "orchestration_stage_log.csv"

    header = not path.exists() or path.stat().st_size == 0

    with path.open(
        "a", newline="", encoding="utf-8"
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=list(record.keys())
        )

        if header:
            writer.writeheader()

        writer.writerow(record)


def run_pipeline(mode):

    run_id = "PIPE_" + uuid.uuid4().hex[:12]

    started = now()
    timer = perf_counter()

    results = []
    status = "SUCCESS"
    error = ""
    input_count = 0

    print("=" * 72)
    print("METROMART - CENTRAL PIPELINE ORCHESTRATOR")
    print("AWS STEP FUNCTIONS - LOCAL SIMULATION")
    print("=" * 72)

    print("Pipeline Run ID:", run_id)
    print("Execution Mode :", mode)
    print("Start Time     :", started)

    try:

        input_count = validate_inputs()

        print("Input Validation: PASSED")
        print(f"Manifest Records: {input_count:,}")

        stages = [
            (
                "Raw_Ingestion",
                ["src/data_lake_setup.py"]
            ),
            (
                "Incremental_Batch_1",
                ["src/incremental_load.py", "--batch", "1"]
            ),
            (
                "Incremental_Batch_2",
                ["src/incremental_load.py", "--batch", "2"]
            ),
            (
                "Replay_Validation",
                ["src/incremental_load.py", "--batch", "replay"]
            ),
            (
                "Recovery_Validation",
                ["src/recovery.py"]
            ),
            (
                "Disaster_Recovery",
                ["src/disaster_recovery.py"]
            ),
            (
                "CloudWatch_Monitoring",
                ["src/monitoring.py"]
            )
        ]

        if mode == "full":
            stages[1:1] = [
                ("Spark_Transformation", ["-m","src.run_jyosthna"]),
                ("Verify_Parquet", ["-m","src.verify_jyosthna"]),
                ("Source_Run_Log", ["-m","src.team_checks","bridge"]),
            ]
            stages.extend([
                ("IAM_Simulation", ["-m","src.security_validation"]),
                ("Curated_Analytics", ["-m","src.analytics","--mode","curated"]),
                ("Acceptance", ["-m","src.team_checks","check"]),
            ])

        for name, command in stages:

            result = execute_stage(
                name,
                command,
                run_id
            )

            results.append(result)
            save_stage_log(result)

            if result["status"] == "FAILED":

                status = "FAILED"
                error = result["error_summary"]

                print("Pipeline stopped at:", name)
                break

    except Exception as exc:

        status = "FAILED"
        error = str(exc)
        print("Pipeline Error:", error)

    successful = sum(
        item["status"] == "SUCCESS"
        for item in results
    )

    failed = sum(
        item["status"] == "FAILED"
        for item in results
    )

    duration = round(perf_counter() - timer, 4)

    summary = {
        "run_id": run_id,
        "mode": mode,
        "start_time": started,
        "end_time": now(),
        "input_count": input_count,
        "stages_executed": len(results),
        "successful_stages": successful,
        "failed_stages": failed,
        "duration_seconds": duration,
        "status": status,
        "error_summary": error
    }

    log_path = LOGS / "orchestration_run_log.csv"

    header = (
        not log_path.exists()
        or log_path.stat().st_size == 0
    )

    with log_path.open(
        "a", newline="", encoding="utf-8"
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=list(summary.keys())
        )

        if header:
            writer.writeheader()

        writer.writerow(summary)

    report = {
        "summary": summary,
        "stages": results
    }

    report_file = EVIDENCE / (
        f"{run_id}_orchestration.json"
    )

    report_file.write_text(
        json.dumps(report, indent=2),
        encoding="utf-8"
    )

    print("\n" + "=" * 72)
    print("PIPELINE EXECUTION SUMMARY")
    print("=" * 72)

    for result in results:

        print(
            f"{result['stage']:28} "
            f"{result['status']:10} "
            f"{result['duration_seconds']} sec"
        )

    print("-" * 72)
    print("Stages Executed  :", len(results))
    print("Successful Stages:", successful)
    print("Failed Stages    :", failed)
    print("Total Duration   :", duration, "seconds")
    print("Pipeline Status  :", status)
    print("Evidence Saved   :", report_file.name)
    print("=" * 72)

    return status


if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--mode",
        choices=["core", "full"],
        default="core"
    )

    args = parser.parse_args()

    result = run_pipeline(args.mode)

    if result != "SUCCESS":
        raise SystemExit(1)
