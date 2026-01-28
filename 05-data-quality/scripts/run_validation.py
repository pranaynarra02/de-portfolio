"""
Run Great Expectations Validation

This script runs data quality validations using Great Expectations.
Supports various datasources and outputs.
"""
import sys
import json
import os
from pathlib import Path
from typing import Optional, Dict, Any
import argparse
from datetime import datetime

# Add project root to path
project_root = Path(__file__).parent.parent
sys.path.insert(0, str(project_root))

try:
    import great_expectations as ge
    from great_expectations import get_context
    from great_expectations.checkpoint.types.checkpoint_result import CheckpointResult
except ImportError:
    print("Error: Great Expectations not installed. Run: pip install great_expectations")
    sys.exit(1)


class ValidationRunner:
    """Run Great Expectations validations"""

    def __init__(
        self,
        ge_root_dir: Optional[Path] = None,
        context_name: str = "default"
    ):
        """Initialize the validation runner"""
        if ge_root_dir is None:
            ge_root_dir = project_root / "great_expectations"

        self.ge_root_dir = Path(ge_root_dir)
        self.context = get_context(context_root_dir=str(self.ge_root_dir))

    def run_checkpoint(
        self,
        checkpoint_name: str,
        batch_kwargs: Optional[Dict[str, Any]] = None,
        run_name: Optional[str] = None
    ) -> CheckpointResult:
        """
        Run a checkpoint validation

        Args:
            checkpoint_name: Name of checkpoint to run
            batch_kwargs: Additional batch request parameters
            run_name: Custom run name

        Returns:
            CheckpointResult
        """
        if run_name is None:
            run_name = f"{datetime.now().strftime('%Y%m%d-%H%M%S')}-{checkpoint_name}"

        print(f"Running checkpoint: {checkpoint_name}")
        print(f"Run name: {run_name}")

        try:
            result = self.context.run_checkpoint(
                checkpoint_name=checkpoint_name,
                run_name_at_end=run_name
            )

            self._print_results(result)
            return result

        except Exception as e:
            print(f"Error running checkpoint: {e}")
            raise

    def run_expectation_suite(
        self,
        suite_name: str,
        batch_definition: Dict[str, Any]
    ) -> CheckpointResult:
        """
        Run an expectation suite directly

        Args:
            suite_name: Name of expectation suite
            batch_definition: Batch definition dictionary

        Returns:
            CheckpointResult
        """
        print(f"Running expectation suite: {suite_name}")

        batch_request = self.context.build_batch_request(**batch_definition)

        validator = self.context.get_validator(
            batch_request=batch_request,
            expectation_suite_name=suite_name
        )

        result = validator.validate()

        self._print_results(result)
        return result

    def validate_pandas_dataframe(
        self,
        df,
        expectation_suite_name: str
    ):
        """Validate a pandas DataFrame"""
        import pandas as pd

        # Convert DataFrame to GE batch
        batch = ge.dataset.PandasDataset(df)

        # Get or create expectation suite
        try:
            suite = self.context.get_expectation_suite(expectation_suite_name)
        except ValueError:
            suite = self.context.add_expectation_suite(expectation_suite_name)

        # Create validator
        validator = self.context.get_validator(
            batch=batch,
            expectation_suite=suite
        )

        result = validator.validate()

        self._print_results(result)
        return result

    def validate_sql_query(
        self,
        datasource_name: str,
        query: str,
        expectation_suite_name: str
    ):
        """Validate results of a SQL query"""
        batch_request = {
            "datasource_name": datasource_name,
            "data_connector_name": "runtime_data_connector",
            "data_asset_name": "query_result",
            "batch_identifiers": {"query_id": "default"},
            "runtime_parameters": {"query": query}
        }

        return self.run_expectation_suite(
            suite_name=expectation_suite_name,
            batch_definition=batch_request
        )

    def _print_results(self, result: CheckpointResult):
        """Print validation results"""
        print("\n" + "="*60)
        print("VALIDATION RESULTS")
        print("="*60)

        stats = result.statistics

        print(f"\nStatus: {'✓ PASSED' if result.success else '✗ FAILED'}")
        print(f"\nTotal Expectations: {stats['evaluated_expectations']}")
        print(f"Successful: {stats['successful_expectations']}")
        print(f"Unsuccessful: {stats['unsuccessful_expectations']}")
        print(f"Success Percent: {stats['success_percent']}%")

        if not result.success:
            print("\nFailed Expectations:")
            for run_result in result.run_results:
                if not run_result.success:
                    expectation = run_result.expectation_config
                    print(f"\n  • {expectation.expectation_type}")
                    print(f"    Column: {expectation.kwargs.get('column', 'N/A')}")
                    if run_result.result:
                        print(f"    Element Count: {run_result.result.element_count}")
                        print(f"    Unexpected Count: {run_result.result.unexpected_count}")
                        if hasattr(run_result.result, 'partial_unexpected_list'):
                            unexpected = run_result.result.partial_unexpected_list[:5]
                            print(f"    Sample Unexpected: {unexpected}")

        print("\n" + "="*60)

        # Save results to JSON
        results_file = self.ge_root_dir / "uncommitted" / "validation_results" / f"validation_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
        results_file.parent.mkdir(exist_ok=True)

        with open(results_file, 'w') as f:
            json.dump(result.to_json_dict(), f, indent=2, default=str)

        print(f"\nResults saved to: {results_file}")


def main():
    """Main entry point"""
    parser = argparse.ArgumentParser(
        description="Run Great Expectations Validations"
    )

    parser.add_argument(
        '--checkpoint',
        '-c',
        help='Checkpoint name to run'
    )
    parser.add_argument(
        '--suite',
        '-s',
        help='Expectation suite name to run'
    )
    parser.add_argument(
        '--datasource',
        '-d',
        help='Datasource name'
    )
    parser.add_argument(
        '--table',
        '-t',
        help='Table name to validate'
    )
    parser.add_argument(
        '--query',
        '-q',
        help='SQL query to validate'
    )
    parser.add_argument(
        '--ge-root',
        '-g',
        help='Great Expectations root directory',
        default=None
    )
    parser.add_argument(
        '--run-name',
        '-r',
        help='Custom run name',
        default=None
    )
    parser.add_argument(
        '--fail-on-error',
        action='store_true',
        help='Exit with error code on validation failure'
    )

    args = parser.parse_args()

    runner = ValidationRunner(ge_root_dir=args.ge_root)

    result = None

    if args.checkpoint:
        # Run checkpoint
        result = runner.run_checkpoint(
            checkpoint_name=args.checkpoint,
            run_name=args.run_name
        )

    elif args.suite and args.table:
        # Run suite on table
        batch_definition = {
            "datasource_name": args.datasource or "postgres_datasource",
            "data_connector_name": "default_inferred_data_connector_name",
            "data_asset_name": args.table,
            "batch_identifiers": {"batch_id": "default"}
        }
        result = runner.run_expectation_suite(
            suite_name=args.suite,
            batch_definition=batch_definition
        )

    elif args.suite and args.query:
        # Run suite on query
        result = runner.validate_sql_query(
            datasource_name=args.datasource or "postgres_datasource",
            query=args.query,
            expectation_suite_name=args.suite
        )

    else:
        parser.print_help()
        sys.exit(1)

    # Exit code based on result
    if args.fail_on_error and result and not result.success:
        sys.exit(1)

    return 0 if result is None or result.success else 1


if __name__ == '__main__':
    sys.exit(main())
