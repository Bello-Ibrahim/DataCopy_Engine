#!/usr/bin/env python3
import json
import sys
from processor import EnhancedPipelineProcessor
from config import build_config_connection


def main():
    if len(sys.argv) < 4:
        print("Usage: python datacopy_engine.py <jdbc_url> <pipeline_name> <action> [run_id] [comparison_type]")
        print("Actions: run, run_full, run_sequence, remove_duplicates, check_duplicates, validate, analyze_missing")
        print("Examples:")
        print("  python datacopy_engine.py \"jdbc:sqlserver://host;databaseName=db\" my_pipeline run")
        print("  python datacopy_engine.py \"jdbc:sqlserver://host;databaseName=db\" my_pipeline run_full")
        print("  python datacopy_engine.py \"jdbc:sqlserver://host;databaseName=db\" my_pipeline,other_pipeline run_sequence")
        print("  python datacopy_engine.py \"jdbc:sqlserver://host;databaseName=db\" my_pipeline validate")
        print("  python datacopy_engine.py \"jdbc:sqlserver://host;databaseName=db\" my_pipeline analyze_missing bidirectional")
        sys.exit(1)

    jdbc_url = sys.argv[1]
    #jdbc_properties = sys.argv[2]
    pipeline_name = sys.argv[2]
    action = sys.argv[3]
    run_id = sys.argv[4] if len(sys.argv) > 4 else None

    def run_pipeline_sequence(config_connection, pipeline_names, run_id=None):
        pipelines = [name.strip() for name in pipeline_names.split(",") if name.strip()]
        if not pipelines:
            return False

        success = True
        for index, name in enumerate(pipelines, start=1):
            this_run_id = run_id
            if run_id and len(pipelines) > 1:
                this_run_id = f"{run_id}-{index}"
            processor = EnhancedPipelineProcessor(config_connection, name, run_id=this_run_id)
            if not processor.execute_pipeline():
                print(f"Pipeline {name} failed")
                success = False
                break
        return success

    try:
        config_connection = build_config_connection(jdbc_url)
        processor = EnhancedPipelineProcessor(config_connection, pipeline_name, run_id=run_id)

        if action == "run" and "," not in pipeline_name:
            success = processor.execute_pipeline()
        elif action == "run_full" and "," not in pipeline_name:
            success = processor.execute_pipeline_full()
        elif action == "run_sequence" or (action == "run" and "," in pipeline_name):
            success = run_pipeline_sequence(config_connection, pipeline_name, run_id=run_id)
        elif action == "remove_duplicates":
            success = processor.remove_duplicates_from_destination()
        elif action == "check_duplicates":
            result = processor.check_for_duplicates()
            print(json.dumps(result, indent=2))
            success = "error" not in result
        elif action == "validate":
            result = processor.validate_pipeline()
            print(json.dumps(result, indent=2))
            success = result.get("overall_status") != "failed"
        elif action == "analyze_missing":
            comparison_type = sys.argv[5] if len(sys.argv) > 5 else "bidirectional"
            result = processor.analyze_missing_records(comparison_type)
            print(json.dumps(result, indent=2))
            success = "error" not in result
        else:
            print(f"Unsupported action: {action}")
            success = False

        sys.exit(0 if success else 1)
    except Exception as exc:
        print(f"Error: {exc}")
        sys.exit(1)


if __name__ == "__main__":
    main()
