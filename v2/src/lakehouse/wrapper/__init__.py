"""The parts of the process wrapper `python -m lakehouse.mask` (local-install spec §5, §8; ADR-021).

Standard library only, every import at module level: the wrapper starts through the install's `current` link and can
run for weeks, so it never imports a release module after its start (spec §5).
"""
