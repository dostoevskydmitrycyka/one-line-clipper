#!/bin/bash
cd "$(dirname "$0")"
if [ -x ".venv/bin/python" ]; then
  .venv/bin/python multi_platform_orchestrator.py "$@"
else
  python3 multi_platform_orchestrator.py "$@"
fi
