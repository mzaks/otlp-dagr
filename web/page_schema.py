"""What the page of `dagrobs` reads (Dagr spec/53 §7): the four spools, in TypeScript.

The same declarations as ../schema.py, in a library of their own: the page needs the spools'
readers and nothing else, so the receipt of the other targets does not move with it.
"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from dagr.config import Library, TypeScript  # noqa: E402
from schema import LogRecordLog, MetricLog, SpanLog  # noqa: E402

library = Library(
    "otlp_dagr_page",
    schemas=[SpanLog, MetricLog, LogRecordLog],
    targets=[TypeScript(out="gen")],
    wire_format_version=1,
)
