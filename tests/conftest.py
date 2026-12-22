import sys
from pathlib import Path

# Make the `cdebite` package importable the same way PYTHONPATH does in the image.
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "include"))
