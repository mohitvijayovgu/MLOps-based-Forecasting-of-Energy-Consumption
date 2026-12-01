"""Allows `python -m pjm_forecast.ingestion <command>`."""
import sys

from .cli import main

sys.exit(main())
