import importlib.util
import sys
from pathlib import Path

# lambda/ is not a package name usable as an import (keyword); load the
# runner module under a safe alias for tests.
_runner = Path(__file__).resolve().parents[1] / "lambda" / "runner.py"
_spec = importlib.util.spec_from_file_location("lambda_runner", _runner)
_module = importlib.util.module_from_spec(_spec)
sys.modules.setdefault("lambda_runner", _module)
_spec.loader.exec_module(_module)
