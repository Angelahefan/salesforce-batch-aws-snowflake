"""Compatibility shim: scenario simulator lives in scenarios.py."""

from salesforce_simulator.scenarios import Simulator, seed_population

__all__ = ["Simulator", "seed_population"]
