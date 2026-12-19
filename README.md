# hackathon-tool

Starter package for the hackathon data engineering problem.

## Install

```bash
pip install dist/hackathon_tool-0.1.0-py3-none-any.whl
```

## Run

```bash
hackathon-tool check --file demo/sample.csv --field name
```

Exit code is `0` on PASS and `1` on FAIL.

## Use in Python / Databricks

```python
from hackathon_tool import run_check

result = run_check([{"id": 1}, {"id": None}], "id")
print(result)
```

## Build the wheel

```bash
pip install build
python -m build
```

The wheel is written to `dist/`.

## Tests

```bash
pip install -e ".[dev]"
pytest
```
