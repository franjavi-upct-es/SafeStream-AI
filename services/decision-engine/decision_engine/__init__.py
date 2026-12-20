# services/decision-engine/decision_engine/__init__.py
"""SafeStream AI decision engine: the single writer of `content.decisions`.

Joins every content revision's model results (rule 4, ADR-0004), applies the
versioned policy in `policies.yaml`, stores the verdict with everything needed
to reproduce it, and publishes it.
"""

__version__ = "0.1.0"
